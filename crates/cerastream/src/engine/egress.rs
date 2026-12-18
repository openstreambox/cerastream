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
//! * shutdown is bounded: [`join_bounded`] never waits past its deadline.

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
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
use super::pipeline::{egress_chunk, EgressOutcome};
use super::transport::{reconnect_step, DetectorAlarm, EgressReconnectOutcome};
use super::{mark_chunk_discontinuous, Engine, Inner};

/// Upper bound on the shutdown join of the egress worker. It must clear ONE
/// blocking `srt_send` — measured at ~2.0 s on a saturated socket (ADR-0009
/// §3.3) — and still leave room inside the 5 000 ms config-change teardown
/// deadline. An overrun detaches the thread rather than waiting: `TimeoutStopSec`
/// does not forgive.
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
}

impl EgressCtx {
    pub(crate) fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    pub(crate) fn publish(&self, event: Event) {
        if let Some(bus) = &self.bus {
            bus.publish(event);
        }
    }

    /// The resumed-streaming `Status` for the live session, or `None` if it went
    /// away underneath us.
    fn resumed_status(&self) -> Option<Event> {
        let inner = self.inner.lock();
        let session = inner.session.as_ref()?;
        Some(streaming_status(
            None,
            session.active_profile.clone(),
            session.active_encode(),
            session.preview_encoder_realized(),
        ))
    }
}

/// The per-session egress flags the worker, the bus-error classifier and the
/// bounded shutdown all share. Grouped because they are created, cloned and torn
/// down as one unit, and because five parallel `Arc<AtomicBool>` fields on
/// `Session` invite exactly one of them being forgotten at a construction site.
#[derive(Clone)]
pub(crate) struct EgressHandles {
    /// The bounded RAM catch-up ring (ADR-0009 §6): the ONE buffer, holding both
    /// already-sent chunks retained for replay and chunks not yet sent, in one
    /// FIFO. The appsink pushes; the egress worker consumes.
    pub(crate) ring: Arc<CatchUpRing>,
    /// Set once the reconnect window is spent (§9.1). While it is set the worker
    /// attempts no sends and records no liveness, so the stall window runs out and
    /// the watchdog/systemd backstop fires instead of a zombie living forever
    /// behind a dead transport.
    pub(crate) terminal: Arc<AtomicBool>,
    /// Whether egress is currently known-down. Read by the bus-error classifier so
    /// an egress-induced pipeline error is not misdiagnosed as a capture fault
    /// (§9.4), and by the buffering telemetry.
    pub(crate) down: Arc<AtomicBool>,
    pub(crate) stop: Arc<AtomicBool>,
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
            ring: Arc::new(CatchUpRing::for_session(srt_latency_ms, max_bitrate_bps)),
            terminal: Arc::new(AtomicBool::new(false)),
            down: Arc::new(AtomicBool::new(false)),
            stop: Arc::new(AtomicBool::new(false)),
            finished: Arc::new(AtomicBool::new(false)),
            snd_buf_pkts: Arc::new(AtomicI32::new(0)),
            target_bps: Arc::new(AtomicU64::new(max_bitrate_bps)),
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
    pub(crate) max_bitrate_bps: u64,
    pub(crate) payload_size: usize,
    pub(crate) ctx: EgressCtx,
}

impl EgressWorker {
    fn age_of(&self, pending: &Pending) -> Duration {
        Duration::from_millis(self.ctx.now_ms().saturating_sub(pending.produced_ms))
    }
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
    let mut release: Option<Release> = None;
    let mut release_room = 0_i64;
    let packets_per_chunk = PAYLOAD_FULL.div_ceil(worker.payload_size.max(1));
    let chunk_room = packets_per_chunk as i64;
    let mut rtt_ms = 0.0_f64;
    let mut min_rtt_ms = f64::INFINITY;

    while !worker.handles.stop.load(Ordering::Acquire) {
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
                    eprintln!(
                        "egress backlog aged past the catch-up window; \
                         the disk spool behind the ring is absorbing it"
                    );
                }
            }
        }
        if let (true, Some(spool)) = (spool_absorbing, worker.spool.as_ref()) {
            absorb_into_spool_tail(&worker, spool, &mut buf);
        }

        // §6.5 — evaluated on EVERY iteration, never on a timer.
        let too_old = if release.is_some() {
            let limit_ms = Release::age_limit_ms(worker.latency_ms, rtt_ms);
            worker.handles.ring.drop_late(now_ms, limit_ms)
        } else {
            !spool_absorbing && worker.handles.ring.skip_to_live(now_ms)
        };
        if too_old {
            eprintln!("egress backlog aged past the catch-up window; resuming at live");
        }

        // §9.1 — the reconnect window is spent. Stop attempting sends and stop
        // touching liveness so the stall window actually runs out and the
        // watchdog/systemd backstop fires for real instead of a zombie sitting
        // forever with a dead transport.
        if worker.handles.terminal.load(Ordering::Acquire) {
            thread::sleep(idle);
            continue;
        }

        if worker.reconnect_request.load(Ordering::Acquire) {
            reconnecting = true;
        }
        if reconnecting && (blocked || last_reconnect_poll.elapsed() >= reconnect_poll) {
            last_reconnect_poll = Instant::now();
            match reconnect_step(&worker.ctx, &mut alarm) {
                Some(EgressReconnectOutcome::Recovered) => {
                    // The original socket kept its queued data: only send the
                    // unsent tail, never rewind already-accepted media into it.
                    detector.rearm();
                    reconnecting = false;
                    blocked = false;
                    resume_pending = true;
                    // A disk spool means completeness over liveness, so its
                    // backlog isn't thinned out by a release.
                    if worker.spool.is_none() {
                        release = Some(Release::starting_at(now_ms, worker.latency_ms));
                        // The socket is back, and only a delivered chunk says
                        // so (§9.3): one goes out however full the socket is.
                        // It must be one that can still arrive in time.
                        release_room = chunk_room;
                        let limit_ms = Release::age_limit_ms(worker.latency_ms, rtt_ms);
                        worker.handles.ring.drop_late(now_ms, limit_ms);
                    }
                    drain_spool(&worker, &mut buf);
                }
                Some(EgressReconnectOutcome::Finished(ReconnectOutcome::Reconnected {
                    ..
                })) => {
                    let rewind = resume_rewind_chunks(
                        worker.handles.snd_buf_pkts.load(Ordering::Relaxed),
                        worker.latency_ms,
                        worker.max_bitrate_bps,
                        worker.payload_size,
                    );
                    worker.handles.ring.rewind(rewind);
                    detector.rearm();
                    // A new socket has nothing to repair, and its clock starts
                    // now: the replay is on time whatever its age.
                    release = None;
                    min_rtt_ms = f64::INFINITY;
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
                    continue;
                }
                None => {}
            }
        }
        if blocked {
            if let Some(alarm) = alarm.as_mut() {
                // No probe when a disk spool is configured: a probed chunk counts
                // as sent, so if the cut outlasts the catch-up window the spool
                // takes only the unsent tail and its floor keeps a replacement
                // from replaying the probes. The hold then waits for the peer or
                // the cap, as it did before probes existed.
                if worker.spool.is_none() && last_probe.elapsed() >= probe_every {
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
                rtt_ms = stats.rtt_ms;
                if rtt_ms > 0.0 {
                    min_rtt_ms = min_rtt_ms.min(rtt_ms);
                }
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
                    worker.reconnect_request.store(true, Ordering::Release);
                    alarm = Some(DetectorAlarm::new(
                        now_ms,
                        depth,
                        stats.peer_feedback_packets,
                    ));
                    last_probe = Instant::now();
                    release = None;
                    reconnecting = true;
                    blocked = true;
                    continue;
                }
            }
        }

        if let Some(current) = release.as_mut() {
            let backlog = worker.handles.ring.stats().backlog_chunks as u64;
            if current.is_over(now_ms, backlog) {
                release = None;
            } else if release_room < chunk_room {
                match worker.transport.stats().map(|stats| stats.send_buf_pkts) {
                    Ok(Some(depth)) => {
                        release_room = Release::room_pkts(
                            worker.handles.target_bps.load(Ordering::Relaxed),
                            min_rtt_ms,
                            depth,
                            packets_per_chunk,
                        );
                        if release_room < chunk_room {
                            thread::sleep(Duration::from_millis(RELEASE_WAIT_MS));
                            continue;
                        }
                        current.moved_on(now_ms);
                    }
                    // The depth is unknown for now: the alarm before this release
                    // took one, so the transport has it. One chunk may go: if the
                    // socket is broken, sending is what finds out.
                    Ok(None) | Err(_) => {
                        release_room = chunk_room;
                        thread::sleep(Duration::from_millis(RELEASE_WAIT_MS));
                    }
                }
            }
        }

        let Some(pending) = worker.handles.ring.next_unsent(&mut buf, idle) else {
            continue;
        };
        if release.is_some() {
            release_room -= buf.len().div_ceil(worker.payload_size.max(1)) as i64;
        }
        if pending.discontinuous {
            mark_chunk_discontinuous(&mut buf);
        }
        let outcome = egress_chunk(
            &buf,
            worker.age_of(&pending),
            worker.transport.as_ref(),
            worker.spool.as_deref(),
            &worker.reconnect_request,
        );
        match outcome {
            EgressOutcome::Sent => {
                worker.handles.ring.commit_sent(pending.seq);
                // §7 — the ONLY place egress liveness is recorded.
                worker.liveness.record(now_ms);
                log.note_up(now_ms);
                blocked = false;
                worker.handles.down.store(false, Ordering::Release);
                if resume_pending {
                    // §9.3 — the resume is announced by a delivered byte, never
                    // by a socket that merely connected.
                    if let Some(status) = worker.ctx.resumed_status() {
                        worker.ctx.publish(status);
                    }
                    resume_pending = false;
                }
            }
            // Absorbed by the disk spool behind the ring: the chunk left the
            // ring's responsibility, but nothing was delivered — so no liveness,
            // and the worker keeps feeding that tier while the reconnect runs.
            EgressOutcome::Absorbed => {
                worker.handles.ring.commit_absorbed(pending.seq);
                log.note_down(
                    now_ms,
                    "transport send failed; the disk spool behind the ring is absorbing",
                );
                worker.handles.down.store(true, Ordering::Release);
                reconnecting = true;
            }
            EgressOutcome::Failed => {
                log.note_down(now_ms, "transport send failed");
                worker.handles.down.store(true, Ordering::Release);
                reconnecting = true;
                blocked = blocks_on_failure;
            }
        }
    }
    worker.handles.finished.store(true, Ordering::Release);
}

/// Offer the socket a detector alarm is holding ONE pending chunk (see
/// [`HOLD_PROBE_MS`]).
///
/// A probe is not a resume: it records no liveness, leaves the egress reported
/// down and the worker blocked, and a failed send is left to the hold, which
/// replaces a socket libsrt has broken. The chunk counts as sent so the ring's
/// cursor stays in step with libsrt, and the rewind depth grows by its packets
/// so a later replacement replays it with the rest of the backlog.
///
/// A probe is sent only while it fits [`HOLD_PROBE_MAX_SND_BUF_PKTS`], judged on
/// a fresh `SRTO_SNDDATA` read. Only this thread adds to the socket's send
/// buffer, so its depth can only fall between that read and the send, and a
/// probe that fits cannot wait inside libsrt. An unknown depth skips the probe.
fn probe_held_socket(worker: &EgressWorker, alarm: &mut DetectorAlarm, buf: &mut Vec<u8>) {
    let Some(pending) = worker.handles.ring.next_unsent(buf, Duration::ZERO) else {
        return;
    };
    let packets = i32::try_from(buf.len().div_ceil(worker.payload_size.max(1))).unwrap_or(i32::MAX);
    let fits = worker
        .transport
        .stats()
        .ok()
        .and_then(|stats| stats.send_buf_pkts)
        .is_some_and(|depth| {
            depth >= 0 && depth.saturating_add(packets) <= HOLD_PROBE_MAX_SND_BUF_PKTS
        });
    if !fits {
        return;
    }
    if pending.discontinuous {
        mark_chunk_discontinuous(buf);
    }
    if worker
        .transport
        .send_at(buf, worker.age_of(&pending))
        .is_err()
    {
        return;
    }
    worker.handles.ring.commit_sent(pending.seq);
    alarm.probed = true;
    worker
        .handles
        .snd_buf_pkts
        .fetch_add(packets, Ordering::Relaxed);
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
fn drain_spool(worker: &EgressWorker, buf: &mut Vec<u8>) {
    let Some(spool) = worker.spool.as_ref() else {
        return;
    };
    let slice = Duration::from_millis(DRAIN_SLICE_MS);
    while spool.is_engaged() && !worker.handles.stop.load(Ordering::Acquire) {
        absorb_into_spool_tail(worker, spool, buf);
        if !drain_step(&worker.ctx, &worker.handles.stop, Some(slice)) {
            break;
        }
    }
}

/// Move every chunk the ring currently holds unsent onto the engaged spool's
/// tail, preserving FIFO. Non-blocking: it stops as soon as the ring is caught up
/// or the spool disengages under it.
fn absorb_into_spool_tail(worker: &EgressWorker, spool: &DiskSpool, buf: &mut Vec<u8>) {
    while let Some(pending) = worker.handles.ring.next_unsent(buf, Duration::ZERO) {
        if pending.discontinuous {
            mark_chunk_discontinuous(buf);
        }
        match spool.try_spool(buf) {
            Ok(Some(_)) => worker.handles.ring.commit_absorbed(pending.seq),
            Ok(None) => return,
            Err(e) => {
                eprintln!("spool write failed: {e}");
                worker.handles.ring.commit_absorbed(pending.seq);
            }
        }
    }
}

/// Join `handle` but never past `deadline`; `false` when the deadline expired and
/// the thread was detached instead (§7.5).
pub(crate) fn join_bounded(
    handle: JoinHandle<()>,
    finished: &AtomicBool,
    deadline: Duration,
) -> bool {
    let start = Instant::now();
    while !finished.load(Ordering::Acquire) {
        if start.elapsed() >= deadline {
            eprintln!("egress worker did not finish within {deadline:?}; detaching");
            return false;
        }
        thread::sleep(Duration::from_millis(2));
    }
    let _ = handle.join();
    true
}
