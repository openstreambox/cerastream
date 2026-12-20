//! The bounded RAM catch-up ring (ADR-0009 §6) — the CONTINUOUSLY-RETAINED
//! shadow window that lets a reconnect resume the stream instead of starting a
//! hole.
//!
//! It is ONE FIFO holding both chunks already handed to `transport.send` and
//! chunks not yet sent (§6.2); the boundary between them is a single sequence
//! cursor, never a second container. That is what makes ordering trivially
//! correct and the memory bound a single number (§7.1).
//!
//! Two roles move media through the ring:
//!   * the appsink producer — [`CatchUpRing::push`], non-blocking, bounded,
//!     drop-oldest, cannot fail (§7.3);
//!   * the ONE exclusive egress worker — [`CatchUpRing::next_unsent`] /
//!     [`CatchUpRing::commit_sent`] / [`CatchUpRing::rewind`] /
//!     [`CatchUpRing::skip_to_live`] (§7.2).
//!
//! The control path preallocates the free list at session start and grows it
//! when a live edit raises the ceiling (§6.1). Neither resets the cursors.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use cerastream_transport::PAYLOAD_FULL;

const NO_PRODUCTION: u64 = u64::MAX;

/// ADR-0009 §6.1 ABSOLUTE CAP on the window, whatever the formula yields. It is a
/// safety net, not an operating limit: it binds only above ≈53.7 Mbps, far
/// outside CeraLive's 4–12 Mbps range.
pub(crate) const RING_ABSOLUTE_CAP_BYTES: u64 = 64 * 1024 * 1024;
/// Lower clamp of `window_secs = clamp(configured SRT latency, 2 s ..= 8 s)`.
pub(crate) const RING_MIN_WINDOW_MS: u64 = 2_000;
/// Upper clamp of the same expression.
pub(crate) const RING_MAX_WINDOW_MS: u64 = 8_000;

/// The 25 % bitrate-overshoot headroom of `window_bytes = window_secs ×
/// max_configured_bitrate × 1.25`, kept as an exact rational so the budget is
/// integer arithmetic with no float rounding: `bps ÷ 8 × 5/4 == bps × 5 ÷ 32`,
/// and with `window` in ms that is `× 5 ÷ 32_000`.
const HEADROOM_NUM: u64 = 5;
const HEADROOM_DEN_MS: u64 = 32_000;

/// `window_secs = clamp(configured SRT latency, 2 s ..= 8 s)`, in ms.
#[must_use]
pub(crate) fn window_ms(srt_latency_ms: u32) -> u64 {
    u64::from(srt_latency_ms).clamp(RING_MIN_WINDOW_MS, RING_MAX_WINDOW_MS)
}

/// `window_bytes = window_secs × max_configured_bitrate × 1.25`, capped at
/// [`RING_ABSOLUTE_CAP_BYTES`] and floored at one full SRT payload so a
/// degenerate config still holds a chunk.
#[must_use]
pub(crate) fn window_bytes(srt_latency_ms: u32, max_bitrate_bps: u64) -> u64 {
    let budget = window_ms(srt_latency_ms)
        .saturating_mul(max_bitrate_bps)
        .saturating_mul(HEADROOM_NUM)
        / HEADROOM_DEN_MS;
    budget.clamp(PAYLOAD_FULL as u64, RING_ABSOLUTE_CAP_BYTES)
}

/// One retained chunk: its monotonic sequence, when it was produced (for the
/// age-based window and skip-to-live), and its bytes.
struct Retained {
    seq: u64,
    produced_ms: u64,
    ceiling_bps: u64,
    bytes: Vec<u8>,
    /// A rewind may cross the missing prefix even after the first retry.
    prefix_removed: bool,
}

/// What the egress worker was handed by [`CatchUpRing::next_unsent`].
pub(crate) struct Pending {
    /// The chunk's sequence, quoted back to [`CatchUpRing::commit_sent`].
    pub(crate) seq: u64,
    /// When the chunk was produced, on the clock of [`CatchUpRing::push`].
    pub(crate) produced_ms: u64,
    /// Whether this chunk is the first after a discard/rewind and must carry the
    /// MPEG-TS `discontinuity_indicator`.
    pub(crate) discontinuous: bool,
}

/// A read-only snapshot of the ring, for telemetry and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RingStats {
    pub(crate) bytes: u64,
    pub(crate) retained_chunks: usize,
    /// Chunks produced but not yet successfully sent.
    pub(crate) backlog_chunks: usize,
    /// Chunks that left the ring WITHOUT having been sent — every one is a real
    /// media gap, and each contiguous run of them is marked exactly once.
    pub(crate) dropped_unsent: u64,
    pub(crate) high_water_bytes: u64,
    /// How many backlogs had chunks abandoned because they were too old (§6.5).
    /// One backlog counts once, however many chunks it lost until it was drained.
    pub(crate) skip_to_live: u64,
}

struct RingInner {
    capacity_bytes: u64,
    max_bitrate_bps: u64,
    chunks: VecDeque<Retained>,
    free: Vec<Vec<u8>>,
    free_cap: usize,
    bytes: u64,
    /// Sequence of `chunks.front()`; equals `next_seq` when empty.
    head_seq: u64,
    /// Sequence the next pushed chunk will carry.
    next_seq: u64,
    /// Sequence of the first chunk NOT yet successfully sent. `head_seq <=
    /// sent_seq <= next_seq` is the ring's whole invariant.
    sent_seq: u64,
    /// The lowest sequence a rewind may return to. It rises past anything this
    /// ring did NOT hand to the socket itself — chunks the disk spool absorbed, or
    /// a backlog skip-to-live abandoned. Replaying those would duplicate content
    /// the deeper tier already replayed, and announce a second discontinuity for
    /// one outage.
    resume_floor_seq: u64,
    /// Set by any discard or rewind; cleared when the chunk that carried the mark
    /// is committed — so one gap is marked exactly once however many chunks it
    /// swallowed.
    discontinuity_pending: bool,
    closed: bool,
    dropped_unsent: u64,
    high_water: u64,
    skip_to_live: u64,
    /// Whether the current backlog is already counted in `skip_to_live`.
    backlog_skipped: bool,
}

impl RingInner {
    /// How old the first unsent chunk is, or `None` without a backlog.
    fn oldest_unsent_ms(&self, now_ms: u64) -> Option<u64> {
        let index = usize::try_from(self.sent_seq - self.head_seq).ok()?;
        let chunk = self.chunks.get(index)?;
        Some(now_ms.saturating_sub(chunk.produced_ms))
    }

    fn note_backlog_drained(&mut self) {
        if self.sent_seq == self.next_seq {
            self.backlog_skipped = false;
        }
    }

    fn take_buf(&mut self, len: usize) -> Vec<u8> {
        match self.free.pop() {
            Some(mut buf) => {
                buf.clear();
                buf.reserve(len);
                buf
            }
            None => Vec::with_capacity(len),
        }
    }

    fn recycle(&mut self, mut buf: Vec<u8>) {
        if self.free.len() < self.free_cap {
            buf.clear();
            self.free.push(buf);
        }
    }

    /// Drop the oldest retained chunk. Dropping one that was ALREADY sent just
    /// shrinks the replay depth; dropping an UNSENT one is a real media gap, so
    /// the sent cursor jumps over it and the next hand-out is marked.
    fn evict_front(&mut self) -> bool {
        let Some(chunk) = self.chunks.pop_front() else {
            return false;
        };
        self.bytes = self.bytes.saturating_sub(chunk.bytes.len() as u64);
        self.head_seq += 1;
        if self.head_seq > self.sent_seq {
            self.sent_seq = self.head_seq;
            self.dropped_unsent += 1;
            self.discontinuity_pending = true;
        }
        self.recycle(chunk.bytes);
        true
    }

    fn front_is_stale(&self, now_ms: u64, window_ms: u64) -> bool {
        match self.chunks.front() {
            // Only an ALREADY-SENT chunk ages out here; abandoning an unsent
            // backlog is skip_to_live's decision, never a side effect of a push.
            Some(front) => {
                front.seq < self.sent_seq && now_ms.saturating_sub(front.produced_ms) > window_ms
            }
            None => false,
        }
    }
}

/// The bounded RAM catch-up ring (see the module note).
pub(crate) struct CatchUpRing {
    window_ms: u64,
    last_produced_ms: AtomicU64,
    inner: Mutex<RingInner>,
    ready: Condvar,
}

impl CatchUpRing {
    /// Build a ring of `capacity_bytes` retaining `window_ms` of media, with its
    /// initial chunk-buffer free list allocated up front (§6.1).
    pub(crate) fn new(window_ms: u64, capacity_bytes: u64) -> Self {
        let slots = (capacity_bytes / PAYLOAD_FULL as u64).max(1) as usize;
        let mut free = Vec::with_capacity(slots);
        for _ in 0..slots {
            free.push(Vec::with_capacity(PAYLOAD_FULL));
        }
        Self {
            window_ms,
            last_produced_ms: AtomicU64::new(NO_PRODUCTION),
            inner: Mutex::new(RingInner {
                capacity_bytes,
                max_bitrate_bps: 0,
                chunks: VecDeque::with_capacity(slots),
                free,
                free_cap: slots,
                bytes: 0,
                head_seq: 0,
                next_seq: 0,
                sent_seq: 0,
                resume_floor_seq: 0,
                discontinuity_pending: false,
                closed: false,
                dropped_unsent: 0,
                high_water: 0,
                skip_to_live: 0,
                backlog_skipped: false,
            }),
            ready: Condvar::new(),
        }
    }

    /// The ring sized for one session from its SRT latency and configured
    /// ceiling bitrate (ADR-0009 §6.1).
    pub(crate) fn for_session(srt_latency_ms: u32, max_bitrate_bps: u64) -> Self {
        let mut ring = Self::new(
            window_ms(srt_latency_ms),
            window_bytes(srt_latency_ms, max_bitrate_bps),
        );
        ring.inner.get_mut().max_bitrate_bps = max_bitrate_bps;
        ring
    }

    /// Live edits are serialized by the session lock. Keep the largest budget
    /// until stop so a reduction cannot evict queued media.
    pub(crate) fn set_max_bitrate(&self, max_bitrate_bps: u64) {
        let capacity = window_bytes(self.window_ms as u32, max_bitrate_bps);
        let slots = (capacity / PAYLOAD_FULL as u64) as usize;
        let old_slots = {
            let mut inner = self.inner.lock();
            if capacity <= inner.capacity_bytes {
                inner.max_bitrate_bps = max_bitrate_bps;
                return;
            }
            inner.free_cap
        };
        // Allocate payload buffers without holding up either media thread.
        let extra: Vec<_> = (old_slots..slots)
            .map(|_| Vec::with_capacity(PAYLOAD_FULL))
            .collect();
        let mut inner = self.inner.lock();
        let chunks = inner.chunks.len();
        let free = inner.free.len();
        inner.chunks.reserve_exact(slots.saturating_sub(chunks));
        inner.free.reserve_exact(slots.saturating_sub(free));
        inner.free.extend(extra);
        inner.free_cap = slots;
        inner.capacity_bytes = capacity;
        inner.max_bitrate_bps = max_bitrate_bps;
    }

    /// Only scan on socket replacement. A lower ceiling cannot shorten the
    /// margin for media already handed to the old socket at a higher rate.
    pub(crate) fn rewind_bitrate_bps(&self) -> u64 {
        let inner = self.inner.lock();
        inner
            .chunks
            .iter()
            .take_while(|chunk| chunk.seq < inner.sent_seq)
            .filter(|chunk| chunk.seq >= inner.resume_floor_seq)
            .fold(inner.max_bitrate_bps, |rate, chunk| {
                rate.max(chunk.ceiling_bps)
            })
    }

    pub(crate) fn capacity_bytes(&self) -> u64 {
        self.inner.lock().capacity_bytes
    }

    /// Producer evidence survives draining or discarding the backlog.
    pub(crate) fn last_produced_ms(&self) -> Option<u64> {
        let last = self.last_produced_ms.load(Ordering::Relaxed);
        (last != NO_PRODUCTION).then_some(last)
    }

    /// Producer side (the appsink streaming thread): retain one chunk. Never
    /// blocks, never fails; at capacity it drops the oldest and continues.
    pub(crate) fn push(&self, chunk: &[u8], now_ms: u64) {
        let need = chunk.len() as u64;
        let mut inner = self.inner.lock();
        if inner.closed {
            return;
        }
        self.last_produced_ms.store(now_ms, Ordering::Relaxed);
        while inner.front_is_stale(now_ms, self.window_ms) {
            inner.evict_front();
        }
        // A single chunk larger than the whole window is dropped rather than
        // wiping the ring for one record (the disk spool makes the same call).
        if need > inner.capacity_bytes {
            inner.dropped_unsent += 1;
            inner.discontinuity_pending = true;
            return;
        }
        while inner.bytes + need > inner.capacity_bytes && inner.evict_front() {}
        let mut buf = inner.take_buf(chunk.len());
        buf.extend_from_slice(chunk);
        let seq = inner.next_seq;
        inner.next_seq += 1;
        inner.bytes += need;
        if inner.bytes > inner.high_water {
            inner.high_water = inner.bytes;
        }
        let ceiling_bps = inner.max_bitrate_bps;
        inner.chunks.push_back(Retained {
            seq,
            ceiling_bps,
            produced_ms: now_ms,
            bytes: buf,
            prefix_removed: false,
        });
        drop(inner);
        self.ready.notify_one();
    }

    /// Worker side: copy the next unsent chunk into `out` and describe it, or
    /// `None` when the ring closed or `timeout` elapsed with nothing to send.
    /// Event-driven — there is no per-iteration chunk budget anywhere (§6.3).
    pub(crate) fn next_unsent(&self, out: &mut Vec<u8>, timeout: Duration) -> Option<Pending> {
        let mut inner = self.inner.lock();
        loop {
            if inner.closed {
                return None;
            }
            if inner.sent_seq < inner.next_seq {
                let index = (inner.sent_seq - inner.head_seq) as usize;
                let chunk = &inner.chunks[index];
                out.clear();
                out.extend_from_slice(&chunk.bytes);
                return Some(Pending {
                    seq: chunk.seq,
                    produced_ms: chunk.produced_ms,
                    discontinuous: inner.discontinuity_pending || chunk.prefix_removed,
                });
            }
            if self.ready.wait_for(&mut inner, timeout).timed_out() {
                return None;
            }
        }
    }

    /// Whether media is missing ahead of the next unsent chunk, so that a marker
    /// may have to go out before it.
    pub(crate) fn next_is_discontinuous(&self) -> bool {
        let inner = self.inner.lock();
        inner.sent_seq < inner.next_seq
            && (inner.discontinuity_pending
                || inner.chunks[(inner.sent_seq - inner.head_seq) as usize].prefix_removed)
    }

    /// Worker side: `seq` was DELIVERED to the transport. A no-op when a
    /// concurrent overflow already moved the cursor past it.
    pub(crate) fn commit_sent(&self, seq: u64) {
        let mut inner = self.inner.lock();
        if inner.sent_seq == seq {
            inner.sent_seq += 1;
            inner.discontinuity_pending = false;
            inner.note_backlog_drained();
        }
    }

    /// Trim only this record, not the rewind window. Earlier records may
    /// still be queued on the socket that is about to be replaced.
    pub(crate) fn commit_prefix(&self, seq: u64, accepted: usize) {
        let mut inner = self.inner.lock();
        if inner.sent_seq == seq {
            let index = (seq - inner.head_seq) as usize;
            inner.chunks[index].bytes.drain(..accepted);
            inner.chunks[index].prefix_removed = true;
            inner.bytes -= accepted as u64;
        }
    }

    /// Worker side: `seq` left the ring's responsibility WITHOUT being delivered —
    /// the disk spool behind the ring took it. The resume floor rises with the
    /// cursor, so a later reconnect never rewinds across the handover and
    /// re-sends what that tier is itself about to replay.
    pub(crate) fn commit_absorbed(&self, seq: u64) {
        let mut inner = self.inner.lock();
        if inner.sent_seq == seq {
            inner.sent_seq += 1;
            inner.discontinuity_pending = false;
            inner.note_backlog_drained();
        }
        inner.resume_floor_seq = inner.sent_seq;
    }

    /// Worker side: move the sent cursor back over `chunks` retained chunks so a
    /// reconnect replays from the `SRTO_SNDDATA` resume point (§6.4). Bounded by
    /// what the window still holds; the first replayed chunk is marked.
    pub(crate) fn rewind(&self, chunks: usize) {
        let mut inner = self.inner.lock();
        let target = inner
            .sent_seq
            .saturating_sub(chunks as u64)
            .max(inner.head_seq)
            .max(inner.resume_floor_seq);
        if target < inner.sent_seq {
            inner.sent_seq = target;
            inner.discontinuity_pending = true;
            drop(inner);
            self.ready.notify_one();
        }
    }

    /// How long the first unsent chunk has been waiting, in ms. 0 without a backlog.
    pub(crate) fn backlog_age_ms(&self, now_ms: u64) -> u64 {
        self.inner.lock().oldest_unsent_ms(now_ms).unwrap_or(0)
    }

    /// [`Self::skip_to_live`]'s test WITHOUT its discard, so the worker can hand
    /// an aged backlog to a deeper tier instead of losing it. Asking
    /// `skip_to_live` is not an option: asking it is what destroys the backlog.
    pub(crate) fn backlog_aged(&self, now_ms: u64) -> bool {
        self.backlog_age_ms(now_ms) > self.window_ms
    }

    /// [`Self::drop_late`] with the whole window as the limit.
    pub(crate) fn skip_to_live(&self, now_ms: u64) -> bool {
        self.drop_late(now_ms, self.window_ms)
    }

    /// Worker side, evaluated every iteration (§6.5): abandon the unsent chunks
    /// older than `limit_ms`, up to the window, and mark the next one
    /// discontinuous. What is younger can still arrive in time, so it stays. Already
    /// sent chunks before them are older still and go with them. ONE atomic
    /// operation on the deque.
    ///
    /// `true` when this is the first loss of the current backlog.
    pub(crate) fn drop_late(&self, now_ms: u64, limit_ms: u64) -> bool {
        let limit_ms = limit_ms.min(self.window_ms);
        let mut inner = self.inner.lock();
        let mut dropped = false;
        while inner
            .oldest_unsent_ms(now_ms)
            .is_some_and(|age| age > limit_ms)
        {
            let late = inner.sent_seq;
            while inner.sent_seq == late && inner.evict_front() {}
            dropped = true;
        }
        let first = dropped && !inner.backlog_skipped;
        if first {
            inner.skip_to_live += 1;
            inner.backlog_skipped = true;
        }
        inner.note_backlog_drained();
        first
    }

    /// Wake every waiter and refuse further pushes — shutdown's first move, so
    /// the worker leaves `next_unsent` at once and the join stays bounded (§7.5).
    pub(crate) fn close(&self) {
        self.inner.lock().closed = true;
        self.ready.notify_all();
    }

    pub(crate) fn stats(&self) -> RingStats {
        let inner = self.inner.lock();
        RingStats {
            bytes: inner.bytes,
            retained_chunks: inner.chunks.len(),
            backlog_chunks: (inner.next_seq - inner.sent_seq) as usize,
            dropped_unsent: inner.dropped_unsent,
            high_water_bytes: inner.high_water,
            skip_to_live: inner.skip_to_live,
        }
    }
}
