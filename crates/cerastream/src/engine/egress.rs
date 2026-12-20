//! The ONE exclusive egress worker (ADR-0009 §7). The signals that arm it — the
//! `SRTO_SNDDATA` detector, the resume point, the edge log — live beside it in
//! [`super::egress_signals`].
//!
//! Concurrency ownership, non-negotiable and load-bearing rather than tidy:
//!
//! * this thread owns ALL of `transport.send` / `start` / `stop`; reconnect,
//!   disk-spool replay and live egress all execute here and nowhere else;
//! * the supervision loop performs NO egress work — a single unpaced `srt_send`
//!   was measured blocking ~2.0 s, and that thread pets `WatchdogSec` and
//!   observes SIGTERM;
//! * ONLY a successful `transport.send` records egress liveness. Retained bytes
//!   and dropped bytes NEVER do, which is what makes the watchdog backstop mean
//!   something again (§9.1);
//! * shutdown joins egress on the retained native worker, not on the control plane.

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
#[cfg(test)]
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use cerastream_core::liveness::FrameLiveness;
use cerastream_ipc::events::Event;
use cerastream_ipc::messages::StartParams;
use cerastream_ipc::EventBus;
use cerastream_transport::reconnect::ReconnectOutcome;
use cerastream_transport::{Transport, PAYLOAD_FULL};

use crate::spool::DiskSpool;

use super::buffering::drain_step;
use super::catchup::{CatchUpRing, Pending};
use super::egress_signals::{
    resume_rewind_chunks, LinkEdgeLog, Release, SendBufferDetector, RECONNECT_POLL_MS,
    STATS_POLL_MS,
};
use super::encode::streaming_status;
use super::pipeline::{egress_chunk_guarded, EgressOutcome};
use super::transport::{DetectorAlarm, EgressReconnectOutcome};
use super::{mark_chunk_discontinuous, Engine, Inner};

/// Upper bound on the shutdown join of the egress worker. It must clear ONE
/// blocking `srt_send` — measured at ~2.0 s on a saturated socket (ADR-0009
/// §3.3) — and still leave room inside the 5 000 ms config-change teardown
/// deadline. An overrun detaches the thread rather than waiting: `TimeoutStopSec`
/// does not forgive.
#[cfg(test)]
pub(crate) const EGRESS_JOIN_DEADLINE_MS: u64 = 2_500;

/// How long the worker parks when there is nothing to send, no reconnect to
/// advance, or the episode is waiting out its backoff.
const WORKER_IDLE_MS: u64 = 20;

/// How long a release waits before it looks again whether the socket has room.
const RELEASE_WAIT_MS: u64 = 5;

/// How often a worker blocked by the §3.5 detector offers the original socket
/// one pending chunk. Without a send nothing tells the receiver that packets
/// went missing, so after a cut that took only the uplink it stays silent and
/// the hold runs to its cap. Arriving behind the gap, a probe makes the receiver
/// report the loss at once, and that answer releases the hold. The probe is
/// media the worker would send next anyway, so nothing is sent twice.
const HOLD_PROBE_MS: u64 = 250;

/// The deepest `SRTO_SNDDATA` a probe may take the held socket to. A send that
/// does not fit the socket's send buffer waits inside libsrt, and a worker waiting
/// there never reaches the hold cap. cerastream leaves `SRTO_SNDBUF` at libsrt's
/// default of 8192 packets, so a probe that would pass half of that is skipped.
/// libsrt drops its own packets older than its drop threshold on every send, so at
/// the shipped bitrates the backlog of a cut stays far below this and the cut keeps
/// its probes.
pub(crate) const HOLD_PROBE_MAX_SND_BUF_PKTS: i32 = 4_096;

/// How long ONE disk-spool replay pass runs before the worker hands the ring's
/// accumulated tail over to it. NOT a chunk budget — nothing inside a slice caps
/// throughput — purely the interleave granularity (see [`drain_spool`]).
const DRAIN_SLICE_MS: u64 = 50;

/// The slice of engine state the egress worker (and the supervision-side
/// `reconnect_tick`/`drain_tick` shims) reach the live session through. It is
/// deliberately NOT an `Engine` handle: the worker owns transport lifecycle, not
/// engine lifecycle.
#[derive(Clone)]
pub(crate) struct EgressCtx {
    pub(crate) inner: Arc<Mutex<Inner>>,
    pub(crate) bus: Option<EventBus>,
    pub(crate) origin: Instant,
    #[cfg(test)]
    pub(crate) clock: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl EgressCtx {
    pub(crate) fn now_ms(&self) -> u64 {
        #[cfg(test)]
        if let Some(clock) = &self.clock {
            return clock.load(Ordering::Relaxed);
        }
        self.origin.elapsed().as_millis() as u64
    }

    /// Return accepted media bytes only. A synthetic marker has its own
    /// send so it never contributes to liveness or a retained byte offset.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn send_media(
        &self,
        transport: &dyn Transport,
        liveness: &FrameLiveness,
        payload: &[u8],
        age: Duration,
        payload_size: usize,
        closed: &AtomicBool,
        marker: Option<&super::types::Marker>,
    ) -> usize {
        send_parts(
            transport,
            payload,
            age,
            payload_size,
            closed,
            marker,
            || {
                liveness.record(self.now_ms());
            },
        )
    }

    pub(crate) fn publish(&self, event: Event) {
        if let Some(bus) = &self.bus {
            bus.publish(event);
        }
    }

    /// The resumed-streaming `Status` for the live session, or `None` if it went
    /// away underneath us.
    fn publish_resumed_status(&self, ring: &Arc<CatchUpRing>) {
        let inner = self.inner.lock();
        let Some(session) = inner.session.as_ref() else {
            return;
        };
        if !Arc::ptr_eq(ring, &session.egress.ring)
            || inner.quarantined()
            || (inner.attempt_owner.is_some()
                && inner.state != cerastream_ipc::messages::StreamState::Streaming)
        {
            return;
        }
        self.publish(
            streaming_status(
                None,
                session.active_profile.clone(),
                session.active_encode(),
                session.preview_encoder_realized(),
                session.audio_report(),
            )
            .with_attempt(inner.attempt_id()),
        );
    }
}

/// Offer `marker`, then `payload` split at the socket's payload size, and return
/// the accepted media bytes. `accepted` runs once per accepted media part.
///
/// `age` is how long ago the payload was produced. The transport stamps the packets
/// with that time, so media that waited here isn't given a second full latency.
fn send_parts(
    transport: &dyn Transport,
    payload: &[u8],
    age: Duration,
    payload_size: usize,
    closed: &AtomicBool,
    marker: Option<&super::types::Marker>,
    accepted: impl Fn(),
) -> usize {
    // A send can block, so each one adds the time since the first.
    let started = Instant::now();
    let send = |part: &[u8]| transport.send_at(part, age + started.elapsed());
    if let Some(marker) = marker {
        if closed.load(Ordering::Acquire) || send(marker) != Ok(marker.len()) {
            return 0;
        }
    }
    let mut sent = 0;
    for part in payload.chunks(part_size(payload_size)) {
        if closed.load(Ordering::Acquire) {
            break;
        }
        let taken = send(part).unwrap_or(0);
        if taken > 0 {
            accepted();
            sent += taken;
        }
        if taken != part.len() {
            break;
        }
    }
    sent
}

/// The most media one transport send carries.
fn part_size(payload_size: usize) -> usize {
    payload_size.clamp(1, cerastream_transport::PAYLOAD_FULL)
}

/// The per-session egress flags the worker, the bus-error classifier and the
/// bounded shutdown all share. Grouped because they are created, cloned and torn
/// down as one unit, and because five parallel `Arc<AtomicBool>` fields on
/// `Session` invite exactly one of them being forgotten at a construction site.
#[derive(Clone)]
pub(crate) struct EgressHandles {
    #[cfg(test)]
    pub(crate) ring_drain_checkpoint: RingDrainCheckpoint,
    /// Closes only the reconnect lane; a healthy worker can still flush media.
    pub(crate) reconnect_cancel: Arc<cerastream_transport::ReconnectCancel>,
    /// The bounded RAM catch-up ring (ADR-0009 §6): the ONE buffer, holding both
    /// already-sent chunks retained for replay and chunks not yet sent, in one
    /// FIFO. The appsink pushes; the egress worker consumes.
    pub(crate) ring: Arc<CatchUpRing>,
    /// Set when reconnect terminates (§9.1); the worker stops sending and the
    /// supervisor withholds watchdog pings.
    pub(crate) terminal: Arc<AtomicBool>,
    /// Whether egress is currently known-down. Read by the bus-error classifier so
    /// an egress-induced pipeline error is not misdiagnosed as a capture fault
    /// (§9.4), and by the buffering telemetry.
    pub(crate) down: Arc<AtomicBool>,
    /// Kept until the worker applies the connect result to its own send state.
    pub(crate) reconnect_in_flight: Arc<AtomicBool>,
    pub(crate) stop: Arc<AtomicBool>,
    pub(crate) sends_closed: Arc<AtomicBool>,
    /// Flipped by the worker as its LAST act, so shutdown can join it under a
    /// deadline instead of parking on a blocking `srt_send` (§7.5).
    pub(crate) finished: Arc<AtomicBool>,
    /// Last `SRTO_SNDDATA` depth the worker observed — the resume point a replay
    /// rewinds to after a reconnect (§6.4).
    pub(crate) snd_buf_pkts: Arc<AtomicI32>,
    /// The bitrate the encoder is set to, in bit/s. A release sizes its steps by
    /// it. The ceiling until a bitrate control sets it.
    pub(crate) target_bps: Arc<AtomicU64>,
}

#[cfg(test)]
type RingDrainCheckpoint = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

impl EgressHandles {
    /// Sized for one `start` request (ADR-0009 §6.1).
    pub(crate) fn for_start(params: &StartParams) -> Self {
        Self::for_session(
            params.srt.latency_ms,
            u64::from(params.bitrate.max_bitrate) * 1_000,
        )
    }

    /// Sized for one session from its SRT latency and configured ceiling bitrate.
    pub(crate) fn for_session(srt_latency_ms: u32, max_bitrate_bps: u64) -> Self {
        Self {
            #[cfg(test)]
            ring_drain_checkpoint: Arc::default(),
            reconnect_cancel: Arc::default(),
            ring: Arc::new(CatchUpRing::for_session(srt_latency_ms, max_bitrate_bps)),
            terminal: Arc::new(AtomicBool::new(false)),
            down: Arc::new(AtomicBool::new(false)),
            reconnect_in_flight: Arc::new(AtomicBool::new(false)),
            stop: Arc::new(AtomicBool::new(false)),
            sends_closed: Arc::new(AtomicBool::new(false)),
            finished: Arc::new(AtomicBool::new(false)),
            snd_buf_pkts: Arc::new(AtomicI32::new(0)),
            target_bps: Arc::new(AtomicU64::new(max_bitrate_bps)),
        }
    }

    /// Follows the encoder: call it with every rate the encoder took, while the
    /// bounds' writer is held.
    pub(crate) fn set_target_kbps(&self, kbps: u32) {
        self.target_bps
            .store(u64::from(kbps) * 1_000, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn reach_ring_drain_checkpoint(&self) {
        let checkpoint = self.ring_drain_checkpoint.lock().take();
        if let Some(checkpoint) = checkpoint {
            checkpoint();
        }
    }
}

impl Engine {
    /// The slice of engine state the egress worker and the `reconnect_tick` /
    /// `drain_tick` shims reach the live session through.
    pub(crate) fn egress_ctx(&self) -> EgressCtx {
        EgressCtx {
            inner: Arc::clone(&self.inner),
            bus: self.bus.get().cloned(),
            origin: self.origin,
            #[cfg(test)]
            clock: None,
        }
    }
}

/// Everything the worker owns for the life of one session.
pub(crate) struct EgressWorker {
    pub(crate) transport: Arc<dyn Transport>,
    pub(crate) spool: Option<Arc<DiskSpool>>,
    pub(crate) liveness: Arc<FrameLiveness>,
    pub(crate) reconnect_request: Arc<AtomicBool>,
    pub(crate) handles: EgressHandles,
    pub(crate) latency_ms: u32,
    pub(crate) payload_size: usize,
    pub(crate) ctx: EgressCtx,
}

impl EgressWorker {
    /// How many packets a full chunk takes: two with a reduced payload or error
    /// correction.
    fn packets_per_chunk(&self) -> usize {
        PAYLOAD_FULL.div_ceil(self.payload_size.max(1))
    }

    pub(super) fn rewind_after_replacement(&self) {
        let rewind = resume_rewind_chunks(
            self.handles.snd_buf_pkts.load(Ordering::Relaxed),
            self.latency_ms,
            self.handles.ring.rewind_bitrate_bps(),
            self.payload_size,
        );
        self.handles.ring.rewind(rewind);
    }

    #[cfg(test)]
    pub(super) fn send_ring_chunk(&self, payload: &[u8]) -> EgressOutcome {
        self.send_pending(payload, Duration::ZERO, None)
    }

    fn age_of(&self, pending: &Pending) -> Duration {
        Duration::from_millis(self.ctx.now_ms().saturating_sub(pending.produced_ms))
    }

    fn send_pending(
        &self,
        payload: &[u8],
        age: Duration,
        marker: Option<&super::types::Marker>,
    ) -> EgressOutcome {
        egress_chunk_guarded(
            payload,
            marker.is_some(),
            self.spool.as_deref(),
            &self.reconnect_request,
            &self.handles.sends_closed,
            || {
                self.ctx.send_media(
                    self.transport.as_ref(),
                    &self.liveness,
                    payload,
                    age,
                    self.payload_size,
                    &self.handles.sends_closed,
                    marker,
                )
            },
        )
    }

    pub(super) fn on_ring_sent(&self, resume_pending: &mut bool) {
        self.handles.down.store(false, Ordering::Release);
        if std::mem::take(resume_pending) {
            self.ctx.publish_resumed_status(&self.handles.ring);
        }
    }
}

/// The worker's side of a [`Release`]: what it knows about the path, and how much
/// the socket may still take in the current step.
pub(super) struct Releasing {
    release: Option<Release>,
    room: i64,
    rtt_ms: f64,
    min_rtt_ms: f64,
}

impl Default for Releasing {
    fn default() -> Self {
        Self {
            release: None,
            room: 0,
            rtt_ms: 0.0,
            min_rtt_ms: f64::INFINITY,
        }
    }
}

impl Releasing {
    /// Whether this dropped the first media of a backlog, as [`Self::drop_late`].
    pub(super) fn begin(&mut self, worker: &EgressWorker, now_ms: u64) -> bool {
        // A disk spool means completeness over liveness, so its backlog isn't
        // thinned out by a release.
        if worker.spool.is_some() {
            return false;
        }
        // The last reading is from before the hold, and the path may have changed.
        // Without a new one the round trip counts as unknown: that drops less.
        self.note_rtt(worker.transport.stats().map_or(0.0, |stats| stats.rtt_ms));
        self.release = Some(Release::starting_at(now_ms, worker.latency_ms));
        // The socket is back, and only a delivered chunk says so (§9.3): one goes
        // out however full the socket is. It must be one that can still arrive in
        // time.
        let dropped = self.drop_late(worker, now_ms, false);
        self.room = Self::next_packets(worker);
        dropped
    }

    /// How many packets the next chunk takes, with the marker of a gap ahead of it.
    fn next_packets(worker: &EgressWorker) -> i64 {
        worker.packets_per_chunk() as i64 + i64::from(worker.handles.ring.next_is_discontinuous())
    }

    /// The socket is in trouble again. What it didn't take may have to be replayed
    /// on a new one, so it's no longer judged by the latency.
    fn end(&mut self) {
        self.release = None;
    }

    /// The socket took a chunk, so it isn't stuck.
    fn accepted(&mut self, now_ms: u64) {
        if let Some(release) = self.release.as_mut() {
            release.moved_on(now_ms);
        }
    }

    pub(super) fn note_rtt(&mut self, rtt_ms: f64) {
        self.rtt_ms = rtt_ms;
        if rtt_ms > 0.0 {
            self.min_rtt_ms = self.min_rtt_ms.min(rtt_ms);
        }
    }

    /// Drop what can't arrive in time: by the latency during a release, by the
    /// catch-up window otherwise, and nothing while a disk spool takes the backlog.
    fn drop_late(&self, worker: &EgressWorker, now_ms: u64, spool_absorbing: bool) -> bool {
        if self.release.is_some() {
            let limit_ms = Release::age_limit_ms(worker.latency_ms, self.rtt_ms);
            worker.handles.ring.drop_late(now_ms, limit_ms)
        } else {
            !spool_absorbing && worker.handles.ring.skip_to_live(now_ms)
        }
    }

    /// Whether the next chunk has to wait until the socket has room for it.
    pub(super) fn must_wait(&mut self, worker: &EgressWorker, now_ms: u64) -> bool {
        let Some(release) = self.release else {
            return false;
        };
        let chunk_room = Self::next_packets(worker);
        let backlog = worker.handles.ring.stats().backlog_chunks as u64;
        if release.is_over(now_ms, backlog) {
            self.release = None;
        } else if self.room < chunk_room {
            match worker.transport.stats().map(|stats| stats.send_buf_pkts) {
                Ok(Some(depth)) => {
                    self.room = Release::room_pkts(
                        worker.handles.target_bps.load(Ordering::Relaxed),
                        self.min_rtt_ms,
                        depth,
                        worker.packets_per_chunk(),
                    );
                    if depth <= 0 {
                        self.room = self.room.max(chunk_room);
                    }
                    if self.room < chunk_room {
                        return true;
                    }
                }
                // The depth is unknown for now: the alarm before this release took
                // one, so the transport has it. One chunk may go: if the socket is
                // broken, sending is what finds out.
                Ok(None) | Err(_) => {
                    self.room = chunk_room;
                    thread::sleep(Duration::from_millis(RELEASE_WAIT_MS));
                }
            }
        }
        false
    }

    /// Charges a chunk, and the marker that goes ahead of it as its own packet.
    pub(super) fn spend(&mut self, bytes: usize, payload_size: usize, marked: bool) {
        if self.release.is_some() {
            self.room -= bytes.div_ceil(payload_size.max(1)) as i64 + i64::from(marked);
        }
    }
}

/// One line per backlog: the ring reports only its first loss.
fn log_backlog_aged() {
    cerastream_core::jlog!(
        Info,
        "egress backlog aged past the catch-up window; resuming at live"
    );
}

/// The worker body. Event-driven throughout: there is deliberately NO per-tick
/// chunk budget anywhere on this path — the 13.47 Mbps replay ceiling the old
/// tick-bound drain imposed is removed by construction, not retuned (§6.3).
pub(crate) fn egress_loop(worker: EgressWorker) {
    let mut buf: Vec<u8> = Vec::with_capacity(worker.payload_size.max(1) * 8);
    let mut detector = SendBufferDetector::default();
    let mut log = LinkEdgeLog::default();
    let mut last_stats = Instant::now();
    let mut last_reconnect_poll = Instant::now();
    let mut resume_pending = false;
    // An episode stays open across many iterations: `reconnect_request` is a
    // one-shot edge that `reconnect_step` consumes, so the worker — not the flag —
    // is what remembers the episode still needs pumping.
    let mut reconnecting = false;
    let mut alarm = None;
    // Distinct from `down`: `down` is the reported FACT that nothing is reaching
    // the receiver; `blocked` is the decision to stop offering the socket bytes.
    // With a disk spool behind the ring the egress is down yet the worker must
    // keep draining the ring INTO that spool — stopping there would let the ring
    // age out and skip-to-live would discard media the operator asked us to keep.
    // So a failure only blocks the worker when nothing can absorb the chunk.
    let blocks_on_failure = worker.spool.is_none();
    let mut blocked = false;
    let idle = Duration::from_millis(WORKER_IDLE_MS);
    let reconnect_poll = Duration::from_millis(RECONNECT_POLL_MS);
    let probe_every = Duration::from_millis(HOLD_PROBE_MS);
    let mut last_probe = Instant::now();
    let mut releasing = Releasing::default();

    while !worker.handles.stop.load(Ordering::Acquire)
        && !worker.handles.sends_closed.load(Ordering::Acquire)
    {
        let now_ms = worker.ctx.now_ms();

        // A disk spool engaged behind the ring changes what the ring IS: a hand-off
        // queue to a deeper tier, not the last line. Keep it emptied into that
        // tier's tail — including right before a connect attempt, which blocks for
        // seconds against a dead endpoint — and do NOT age it out underneath the
        // operator who explicitly chose completeness over liveness.
        //
        // Engaging it on a send FAILURE (`egress_chunk`) is not enough, and the
        // gap is not theoretical: the §3.5 detector declares the egress down from
        // the send-buffer signal alone and BLOCKS the worker, so `egress_chunk`
        // never runs for the whole outage and the only engage site is unreachable.
        // Measured on an Orange Pi 5+ at 4500 kbps, the detector fired 0.361 s
        // after the cut and the spool then absorbed 0 bytes while §6.5 discarded
        // the backlog nine times. So the ring's own "the window ran out" is the
        // engage edge too: that is the moment the backlog must move DOWN a tier.
        //
        // Gated on the egress already being REPORTED DOWN, which is what makes
        // this an outage edge rather than a congestion one. A link that is merely
        // slow — peer answering, RTT fresh, `send()` still returning Ok — also
        // ages its backlog, and engaging there would be a silent disaster: the
        // spool absorbs, `egress_chunk` then diverts every later chunk to disk,
        // the `Absorbed` arm never sets `reconnect_request`, so no episode opens,
        // so `start_drain` never fires and nothing is ever replayed. §6.5's
        // discard is the CORRECT answer to congestion; the disk tier is for a
        // link that is actually down.
        //
        // And gated on `!terminal` for a narrower reason: the ORIGINAL engage
        // site sits below the terminal check, so once §9.1 has latched, nothing
        // could previously start absorbing. This edge must not create an
        // engagement the old one could not — a spent reconnect window can never
        // open the drain session that is the only thing which replays the spool,
        // so a first engagement here would write media nobody can ever read. An
        // already-engaged spool keeps absorbing below, exactly as before.
        let mut spool_absorbing = worker.spool.as_ref().is_some_and(|s| s.is_engaged());
        if !spool_absorbing
            && worker.handles.down.load(Ordering::Acquire)
            && !worker.handles.terminal.load(Ordering::Acquire)
        {
            if let Some(spool) = worker.spool.as_ref() {
                if worker.handles.ring.backlog_aged(now_ms) {
                    spool.set_engaged(true);
                    spool_absorbing = true;
                    cerastream_core::jlog!(
                        Info,
                        "egress backlog aged past the catch-up window; \
                         the disk spool behind the ring is absorbing it"
                    );
                }
            }
        }
        if let (true, Some(spool)) = (spool_absorbing, worker.spool.as_ref()) {
            if !absorb_into_spool_tail(&worker, spool, &mut buf) {
                break;
            }
        }

        // §6.5 — evaluated on EVERY iteration, never on a timer.
        if releasing.drop_late(&worker, now_ms, spool_absorbing) {
            log_backlog_aged();
        }

        // §9.1 — terminal reconnect leaves recovery to the watchdog.
        if worker.handles.terminal.load(Ordering::Acquire) {
            thread::sleep(idle);
            continue;
        }

        if worker.reconnect_request.load(Ordering::Acquire) {
            reconnecting = true;
        }
        if reconnecting
            && (blocked || last_reconnect_poll.elapsed() >= reconnect_poll)
            && worker.handles.reconnect_cancel.check().is_ok()
        {
            last_reconnect_poll = Instant::now();
            worker
                .handles
                .reconnect_in_flight
                .store(true, Ordering::Release);
            match worker
                .ctx
                .reconnect_step(&worker.handles.reconnect_cancel, &mut alarm, || {
                    worker.ctx.now_ms()
                }) {
                Some(EgressReconnectOutcome::Recovered) => {
                    // The original socket kept its queued data: only send the
                    // unsent tail, never rewind already-accepted media into it.
                    detector.rearm();
                    reconnecting = false;
                    blocked = false;
                    worker.handles.down.store(false, Ordering::Release);
                    resume_pending = true;
                    if releasing.begin(&worker, now_ms) {
                        log_backlog_aged();
                    }
                    drain_spool(&worker, &mut buf);
                }
                Some(EgressReconnectOutcome::Finished(ReconnectOutcome::Reconnected {
                    ..
                })) => {
                    worker.rewind_after_replacement();
                    detector.rearm();
                    // A new socket has nothing to repair, and its clock starts
                    // now: the replay is on time whatever its age.
                    releasing = Releasing::default();
                    reconnecting = false;
                    blocked = false;
                    worker.handles.down.store(false, Ordering::Release);
                    log.note_up(now_ms);
                    resume_pending = true;
                    // A disk spool that engaged behind the ring holds the OLDER
                    // content: replay it first, unbounded, on this thread.
                    drain_spool(&worker, &mut buf);
                }
                // Exhausted / Permanent already latched `terminal` and published
                // the honest terminal event inside `reconnect_step`.
                Some(EgressReconnectOutcome::Finished(
                    ReconnectOutcome::Exhausted { .. } | ReconnectOutcome::Permanent { .. },
                )) => {
                    reconnecting = false;
                    blocked = false;
                }
                None => {}
            }
            worker
                .handles
                .reconnect_in_flight
                .store(false, Ordering::Release);
            if worker.handles.sends_closed.load(Ordering::Acquire) {
                break;
            }
            if worker.handles.terminal.load(Ordering::Acquire) {
                continue;
            }
        }
        if blocked {
            if let Some(alarm) = alarm.as_mut() {
                // No probe when a disk spool is configured: a probed chunk counts
                // as sent, so if the cut outlasts the catch-up window the spool
                // takes only the unsent tail and its floor keeps a replacement
                // from replaying the probes. The hold then waits for the peer or
                // the cap. And none once Stop closed the reconnect lane: no poll
                // is left that could read the answer.
                if worker.spool.is_none()
                    && last_probe.elapsed() >= probe_every
                    && worker.handles.reconnect_cancel.check().is_ok()
                {
                    last_probe = Instant::now();
                    probe_held_socket(&worker, alarm, &mut buf);
                }
            }
            thread::sleep(idle);
            continue;
        }

        if last_stats.elapsed() >= Duration::from_millis(STATS_POLL_MS) {
            last_stats = Instant::now();
            if let Ok(stats) = worker.transport.stats() {
                let depth = stats.send_buf_pkts.unwrap_or(0);
                worker.handles.snd_buf_pkts.store(depth, Ordering::Relaxed);
                detector.observe_peer_feedback(stats.peer_feedback_packets);
                releasing.note_rtt(stats.rtt_ms);
                if !reconnecting && detector.observe(depth, stats.rtt_ms) {
                    log.note_down(
                        now_ms,
                        "send backlog elevated (SRTO_SNDDATA) with a stale RTT",
                    );
                    worker.handles.down.store(true, Ordering::Release);
                    // The detector is a SIGNAL, not a send failure, so nothing has
                    // set the session-level request `reconnect_step` needs in order
                    // to `begin()` an episode. Without this the early path detects
                    // the outage in 450 ms and then waits forever on an episode
                    // nobody opened — measured on the board as a 30 s outage that
                    // never recovered and died to the watchdog 73 s later.
                    if worker.handles.sends_closed.load(Ordering::Acquire) {
                        break;
                    }
                    worker.reconnect_request.store(true, Ordering::Release);
                    alarm = Some(DetectorAlarm::new(
                        now_ms,
                        depth,
                        stats.peer_feedback_packets,
                    ));
                    last_probe = Instant::now();
                    releasing.end();
                    reconnecting = true;
                    blocked = true;
                    continue;
                }
            }
        }

        if releasing.must_wait(&worker, now_ms) {
            thread::sleep(Duration::from_millis(RELEASE_WAIT_MS));
            continue;
        }

        let Some(pending) = worker.handles.ring.next_unsent(&mut buf, idle) else {
            continue;
        };
        let marker = if pending.discontinuous {
            mark_chunk_discontinuous(&mut buf)
        } else {
            None
        };
        releasing.spend(buf.len(), worker.payload_size, marker.is_some());
        match worker.send_pending(&buf, worker.age_of(&pending), marker.as_ref()) {
            EgressOutcome::Sent => {
                worker.handles.ring.commit_sent(pending.seq);
                releasing.accepted(now_ms);
                log.note_up(now_ms);
                blocked = false;
                // §9.3 — a handshake alone never announces resumed delivery.
                worker.on_ring_sent(&mut resume_pending);
            }
            // Disk owns the unsent remainder. Any accepted prefix already
            // counted for liveness, but the link still needs recovery.
            EgressOutcome::Absorbed => {
                worker.handles.ring.commit_absorbed(pending.seq);
                log.note_down(
                    now_ms,
                    "transport send failed; the disk spool behind the ring is absorbing",
                );
                releasing.end();
                worker.handles.down.store(true, Ordering::Release);
                reconnecting = true;
            }
            failure @ (EgressOutcome::Failed | EgressOutcome::Partial(_)) => {
                if let EgressOutcome::Partial(accepted) = failure {
                    worker.handles.ring.commit_prefix(pending.seq, accepted);
                }
                releasing.end();
                log.note_down(now_ms, "transport send failed");
                worker.handles.down.store(true, Ordering::Release);
                reconnecting = true;
                blocked = blocks_on_failure;
            }
            EgressOutcome::Stopped => break,
        }
    }
    worker.handles.finished.store(true, Ordering::Release);
}

/// Offer the socket a detector alarm is holding ONE pending chunk (see
/// [`HOLD_PROBE_MS`]).
///
/// A probe is not a resume: it records no liveness, leaves the egress reported
/// down and the worker blocked, and a failed send is left to the hold, which
/// replaces a socket libsrt has broken. What the socket accepted counts as sent,
/// so the ring's cursor stays in step with libsrt, and the rewind depth grows by
/// its packets so a later replacement replays it with the rest of the backlog.
///
/// A probe is sent only while it fits [`HOLD_PROBE_MAX_SND_BUF_PKTS`], judged on
/// a fresh `SRTO_SNDDATA` read. Only this thread adds to the socket's send
/// buffer, so its depth can only fall between that read and the send, and a
/// probe that fits cannot wait inside libsrt. An unknown depth skips the probe.
fn probe_held_socket(worker: &EgressWorker, alarm: &mut DetectorAlarm, buf: &mut Vec<u8>) {
    let Some(pending) = worker.handles.ring.next_unsent(buf, Duration::ZERO) else {
        return;
    };
    let marker = if pending.discontinuous {
        mark_chunk_discontinuous(buf)
    } else {
        None
    };
    let packets = |bytes: usize| {
        i32::try_from(bytes.div_ceil(part_size(worker.payload_size))).unwrap_or(i32::MAX)
    };
    let needed = packets(buf.len()).saturating_add(i32::from(marker.is_some()));
    let fits = worker
        .transport
        .stats()
        .ok()
        .and_then(|stats| stats.send_buf_pkts)
        .is_some_and(|depth| {
            depth >= 0 && depth.saturating_add(needed) <= HOLD_PROBE_MAX_SND_BUF_PKTS
        });
    if !fits {
        return;
    }
    // Any send, an accepted marker included, lets libsrt drop expired packets.
    alarm.probed = true;
    let accepted = send_parts(
        worker.transport.as_ref(),
        buf,
        worker.age_of(&pending),
        worker.payload_size,
        &worker.handles.sends_closed,
        marker.as_ref(),
        || {},
    );
    if accepted == 0 {
        return;
    }
    if accepted == buf.len() {
        worker.handles.ring.commit_sent(pending.seq);
    } else {
        worker.handles.ring.commit_prefix(pending.seq, accepted);
    }
    worker
        .handles
        .snd_buf_pkts
        .fetch_add(packets(accepted), Ordering::Relaxed);
}

/// Replay the engaged disk spool on the worker thread, interleaved with moving
/// whatever the producer queued meanwhile onto that spool's TAIL. A no-op without
/// a spool — the shipped default, where the RAM ring is the whole story.
///
/// The interleave is what keeps store-and-forward's promise. Replaying to
/// completion first would leave everything encoded during the replay sitting
/// unsent in the RAM ring, ageing past `window_secs` — so skip-to-live would then
/// correctly, and uselessly, throw it away. An operator who opted into the disk
/// tier chose completeness over liveness; the tail hand-off is how they get it.
pub(super) fn drain_spool(worker: &EgressWorker, buf: &mut Vec<u8>) {
    let Some(spool) = worker.spool.as_ref() else {
        return;
    };
    let slice = Duration::from_millis(DRAIN_SLICE_MS);
    while spool.is_engaged() && !worker.handles.stop.load(Ordering::Acquire) {
        if !absorb_into_spool_tail(worker, spool, buf) {
            return;
        }
        if !drain_step(
            &worker.ctx,
            &worker.handles.stop,
            Some(slice),
            Some(&worker.handles.ring),
        ) {
            break;
        }
    }
}

/// Move every chunk the ring currently holds unsent onto the engaged spool's
/// tail, preserving FIFO. Non-blocking: it stops as soon as the ring is caught up
/// or the spool disengages under it.
fn absorb_into_spool_tail(worker: &EgressWorker, spool: &DiskSpool, buf: &mut Vec<u8>) -> bool {
    let admit = || !worker.handles.sends_closed.load(Ordering::Acquire);
    while let Some(pending) = worker.handles.ring.next_unsent(buf, Duration::ZERO) {
        if !admit() {
            return false;
        }
        let result = spool.try_spool_while(buf, pending.discontinuous, admit);
        if !admit() {
            return false;
        }
        match result {
            Ok(Some(_)) => worker.handles.ring.commit_absorbed(pending.seq),
            Ok(None) => return true,
            Err(e) => {
                cerastream_core::jlog!(Error, "spool write failed: {e}");
                worker.handles.ring.commit_absorbed(pending.seq);
            }
        }
    }
    admit()
}

/// Join `handle` but never past `deadline`; `false` when the deadline expired and
/// the thread was detached instead (§7.5).
#[cfg(test)]
pub(crate) fn join_bounded(
    handle: JoinHandle<()>,
    finished: &AtomicBool,
    deadline: Duration,
) -> bool {
    let start = Instant::now();
    while !finished.load(Ordering::Acquire) {
        if start.elapsed() >= deadline {
            cerastream_core::jlog!(
                Error,
                "egress worker did not finish within {deadline:?}; detaching"
            );
            return false;
        }
        thread::sleep(Duration::from_millis(2));
    }
    let _ = handle.join();
    true
}
