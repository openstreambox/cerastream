//! ADR-0009 transport survivability (Todo 21).
//!
//! Every test here names the ADR section it locks down. The four groups are the
//! ring's arithmetic and discard policy (§6), the exclusive worker's liveness /
//! resume / terminal semantics (§7, §9.1, §9.3), the truthful status surfaces
//! (§9.2, §9.4), and the concurrency stress cases the design has to survive.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use parking_lot::Mutex;

use cerastream_core::config::Config;
use cerastream_core::liveness::{FrameLiveness, DEFAULT_STALL_MS};
use cerastream_hal::HardwareKind;
use cerastream_ipc::error::ProcessErrorCode;
use cerastream_ipc::events::Event;
use cerastream_ipc::messages::StreamState;
use cerastream_ipc::EventBus;
use cerastream_transport::reconnect::{
    ReconnectEpisode, ReconnectState, ReconnectStep, RECONNECT_DEFAULT_MAX_ATTEMPTS,
};
use cerastream_transport::{
    Transport, TransportConfig, TransportError, TransportStats, PAYLOAD_FULL, PAYLOAD_REDUCED,
};

use super::capture_rebind::bus_error::CaptureErrorRouter;
use super::catchup::{
    window_bytes, window_ms, CatchUpRing, RING_ABSOLUTE_CAP_BYTES, RING_MAX_WINDOW_MS,
    RING_MIN_WINDOW_MS,
};
use super::egress::{
    egress_loop, join_bounded, EgressCtx, EgressWorker, Releasing, EGRESS_JOIN_DEADLINE_MS,
};
use super::egress_signals::{
    resume_rewind_chunks, LinkEdgeLog, Release, SendBufferDetector, RELEASE_MAX_MS,
    RTT_STALE_SAMPLES, SND_BUF_ALARM_PKTS,
};
use super::pipeline::attach_appsink;
use super::{egress_chunk, EgressOutcome, Engine, Session};
use crate::spool::{DiskSpool, FreeSpaceProbe, SpoolBudget};

const TS_DISCONTINUITY_BIT: u8 = 0x80;
const TS_PACKET_LEN: usize = 188;

#[path = "reconnect_deadline.rs"]
mod reconnect_deadline;

#[path = "reconnect_schedule.rs"]
mod reconnect_schedule;

#[path = "skip_to_live.rs"]
mod skip_to_live;

#[path = "watchdog_reconnect.rs"]
mod watchdog_reconnect;

#[path = "watchdog_disk_replay.rs"]
mod watchdog_disk_replay;

#[path = "stop_egress.rs"]
mod stop_egress;

// --------------------------------------------------------------------------
// Test doubles
// --------------------------------------------------------------------------

/// A transport whose link can be toggled mid-test and whose `send` can be made to
/// block, so the shutdown bound is asserted against a real stall rather than a
/// simulated one.
struct LinkTransport {
    up: AtomicBool,
    sent: Mutex<Vec<Vec<u8>>>,
    starts: AtomicUsize,
    stops: AtomicUsize,
    send_block: Mutex<Option<Duration>>,
    snd_buf_pkts: AtomicI32,
    rtt_ms: Mutex<f64>,
    connect_reason: AtomicI32,
    on_start: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    on_send: Mutex<Option<Box<dyn FnMut() -> bool + Send>>>,
    next_acceptance: Mutex<Option<usize>>,
    feedback_active: AtomicBool,
    feedback_counter: AtomicU64,
    /// Whether an active counter moves on each read; a silent peer keeps it put.
    feedback_moving: AtomicBool,
    /// Whether a sent chunk reaches the peer, which then reports the loss in
    /// front of it: one more ACK/NAK on an active counter.
    sends_answered: AtomicBool,
    /// Whether a sent chunk stays in the send buffer until a test empties it.
    sends_buffered: AtomicBool,
    /// Media bytes in one packet, for the depth that `sends_buffered` adds up.
    packet_bytes: AtomicUsize,
    broken: AtomicBool,
    /// Whether the statistics leave out the depth, which is read on its own.
    depth_missing: AtomicBool,
    /// How old each chunk in `sent` was said to be.
    ages: Mutex<Vec<Duration>>,
}

impl LinkTransport {
    fn new(up: bool) -> Self {
        Self {
            up: AtomicBool::new(up),
            sent: Mutex::new(Vec::new()),
            starts: AtomicUsize::new(0),
            stops: AtomicUsize::new(0),
            send_block: Mutex::new(None),
            snd_buf_pkts: AtomicI32::new(0),
            rtt_ms: Mutex::new(5.0),
            connect_reason: AtomicI32::new(-1),
            on_start: Mutex::new(None),
            on_send: Mutex::new(None),
            next_acceptance: Mutex::new(None),
            feedback_active: AtomicBool::new(false),
            feedback_counter: AtomicU64::new(0),
            feedback_moving: AtomicBool::new(true),
            sends_answered: AtomicBool::new(false),
            sends_buffered: AtomicBool::new(false),
            packet_bytes: AtomicUsize::new(PAYLOAD_FULL),
            broken: AtomicBool::new(false),
            depth_missing: AtomicBool::new(false),
            ages: Mutex::new(Vec::new()),
        }
    }
    fn ages(&self) -> Vec<Duration> {
        self.ages.lock().clone()
    }
    fn set_up(&self, up: bool) {
        self.up.store(up, Ordering::Release);
    }
    /// What libsrt does to a socket that heard nothing from its peer for
    /// `SRTO_PEERIDLETIMEO`: bstats fails on it until a new connect succeeds.
    fn break_socket(&self) {
        self.broken.store(true, Ordering::Release);
    }
    fn block_sends_for(&self, how_long: Duration) {
        *self.send_block.lock() = Some(how_long);
    }
    /// Drive the `SRTO_SNDDATA` depth the detector reads. A real socket reaches
    /// this while `send()` is still returning `Ok` — that window is the whole
    /// reason §3.5's detector exists.
    fn set_snd_buf_pkts(&self, pkts: i32) {
        self.snd_buf_pkts.store(pkts, Ordering::Release);
    }
    fn sent(&self) -> Vec<Vec<u8>> {
        self.sent.lock().clone()
    }
    fn sent_len(&self) -> usize {
        self.sent.lock().len()
    }
    fn starts(&self) -> usize {
        self.starts.load(Ordering::SeqCst)
    }
    fn stops(&self) -> usize {
        self.stops.load(Ordering::SeqCst)
    }
}

impl Transport for LinkTransport {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        let on_start = self.on_start.lock().take();
        if let Some(on_start) = on_start {
            on_start();
        }
        if self.up.load(Ordering::Acquire) {
            self.broken.store(false, Ordering::Release);
            Ok(())
        } else {
            Err(TransportError::Connect(
                self.connect_reason.load(Ordering::Acquire),
            ))
        }
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        let block = *self.send_block.lock();
        if let Some(block) = block {
            thread::sleep(block);
        }
        if self.up.load(Ordering::Acquire)
            && self
                .on_send
                .lock()
                .as_mut()
                .is_none_or(|before_send| before_send())
        {
            let accepted = self.next_acceptance.lock().take().unwrap_or(payload.len());
            self.sent.lock().push(payload[..accepted].to_vec());
            if self.sends_answered.load(Ordering::Acquire) {
                self.feedback_counter.fetch_add(1, Ordering::Relaxed);
            }
            if self.sends_buffered.load(Ordering::Acquire) {
                let pkts = accepted.div_ceil(self.packet_bytes.load(Ordering::Acquire)) as i32;
                self.snd_buf_pkts.fetch_add(pkts, Ordering::AcqRel);
            }
            Ok(accepted)
        } else {
            Err(TransportError::Send(-1))
        }
    }
    fn send_at(&self, payload: &[u8], age: Duration) -> Result<usize, TransportError> {
        let sent = self.send(payload)?;
        self.ages.lock().push(age);
        Ok(sent)
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        if self.broken.load(Ordering::Acquire) {
            return Err(TransportError::NotConnected);
        }
        Ok(TransportStats {
            rtt_ms: *self.rtt_ms.lock(),
            send_rate_mbps: 0.0,
            send_buf_pkts: (!self.depth_missing.load(Ordering::Acquire))
                .then(|| self.snd_buf_pkts.load(Ordering::Relaxed)),
            pkt_send_loss: Some(0),
            peer_feedback_packets: self.feedback_active.load(Ordering::Relaxed).then(|| {
                let step = u64::from(self.feedback_moving.load(Ordering::Relaxed));
                self.feedback_counter.fetch_add(step, Ordering::Relaxed)
            }),
            delivery: None,
        })
    }
    fn stop(&self) {
        self.stops.fetch_add(1, Ordering::SeqCst);
    }
}

fn ts_chunk(seed: u8) -> Vec<u8> {
    let mut chunk = vec![seed; TS_PACKET_LEN * 7];
    for i in 0..7u8 {
        let base = usize::from(i) * TS_PACKET_LEN;
        chunk[base] = 0x47;
        chunk[base + 1] = 0x00;
        chunk[base + 2] = 0x21;
        chunk[base + 3] = 0x10 | (seed.wrapping_add(i) & 0x0f);
    }
    chunk
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "cerastream-adr9-{tag}-{}-{:?}",
        std::process::id(),
        thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open_spool(dir: PathBuf, max_bytes: u64) -> DiskSpool {
    let probe: FreeSpaceProbe = Arc::new(|_: &Path| Ok(1 << 30));
    DiskSpool::with_free_space_probe(
        dir,
        SpoolBudget {
            max_bytes,
            data_reserve_bytes: 0,
        },
        probe,
    )
    .expect("open spool")
}

fn gst_ready(test: &str) -> bool {
    if gst::init().is_err() {
        eprintln!("SKIP {test}: gst init failed");
        return false;
    }
    true
}

/// An episode that has consumed its whole bounded window and is exactly one poll
/// away from reporting `Exhausted`, driven on a virtual clock so the ~181 s real
/// window never has to elapse.
fn spent_episode() -> ReconnectEpisode {
    let mut episode = ReconnectEpisode::default();
    episode.begin();
    let mut now = 0u64;
    for _ in 0..RECONNECT_DEFAULT_MAX_ATTEMPTS {
        loop {
            match episode.poll(now) {
                ReconnectStep::Wait => now += 60_000,
                ReconnectStep::Attempt => break,
                ReconnectStep::Exhausted { .. } => panic!("window ended before its last attempt"),
            }
        }
    }
    episode
}

/// The same episode driven ONE step further, so its controller sits in
/// `Failed` — the short-circuit branch the zombie used to live behind.
fn failed_episode() -> ReconnectEpisode {
    let mut episode = spent_episode();
    assert!(matches!(
        episode.poll(u64::from(u32::MAX)),
        ReconnectStep::Exhausted { .. }
    ));
    assert_eq!(episode.state(), ReconnectState::Failed);
    episode
}

/// A live engine holding a fake session, with every worker handle the tests need.
struct Harness {
    engine: Arc<Engine>,
    link: Arc<LinkTransport>,
    ring: Arc<CatchUpRing>,
    liveness: Arc<FrameLiveness>,
    reconnect_request: Arc<AtomicBool>,
    reconnect_cancel: Arc<cerastream_transport::ReconnectCancel>,
    terminal: Arc<AtomicBool>,
    down: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
    events: tokio::sync::broadcast::Receiver<Arc<cerastream_ipc::events::EventEnvelope>>,
}

impl Harness {
    fn new(up: bool, spool: Option<Arc<DiskSpool>>, liveness: Option<Arc<FrameLiveness>>) -> Self {
        let link = Arc::new(LinkTransport::new(up));
        let engine = Engine::new(Config::default(), HardwareKind::Generic);
        let bus = EventBus::new();
        let events = bus.subscribe();
        engine.set_bus(bus);
        let transport: Arc<dyn Transport> = Arc::clone(&link) as Arc<dyn Transport>;
        let mut session = match liveness {
            Some(l) => Session::fake_with_liveness(transport, l),
            None => Session::fake(transport),
        };
        session.spool = spool;
        let handles = Self {
            ring: Arc::clone(&session.egress.ring),
            liveness: Arc::clone(&session.liveness),
            reconnect_request: Arc::clone(&session.reconnect_request),
            reconnect_cancel: Arc::clone(&session.egress.reconnect_cancel),
            terminal: Arc::clone(&session.egress.terminal),
            down: Arc::clone(&session.egress.down),
            stop: Arc::clone(&session.egress.stop),
            finished: Arc::clone(&session.egress.finished),
            link,
            engine: Arc::new(engine),
            events,
        };
        {
            let mut inner = handles.engine.inner.lock();
            inner.session = Some(session);
            inner.state = StreamState::Streaming;
        }
        handles
    }

    fn worker(&self) -> EgressWorker {
        let inner = self.engine.inner.lock();
        let session = inner.session.as_ref().expect("session installed");
        EgressWorker {
            transport: Arc::clone(&session.transport),
            spool: session.spool.clone(),
            liveness: Arc::clone(&session.liveness),
            reconnect_request: Arc::clone(&session.reconnect_request),
            handles: session.egress.clone(),
            latency_ms: 2_000,
            payload_size: PAYLOAD_FULL,
            ctx: EgressCtx {
                inner: Arc::clone(&self.engine.inner),
                bus: None,
                origin: session.origin,
                clock: None,
            },
        }
    }

    fn spawn_worker(&self) -> thread::JoinHandle<()> {
        let worker = self.worker();
        thread::spawn(move || egress_loop(worker))
    }

    /// Spawn the worker and hand its join handle to the session, so
    /// [`Session::teardown`] performs the bounded join for real.
    fn spawn_worker_into_session(&self) {
        let worker = self.worker();
        let handle = thread::spawn(move || egress_loop(worker));
        self.engine
            .inner
            .lock()
            .session
            .as_mut()
            .expect("session")
            .egress_thread = Some(handle);
    }

    fn set_episode(&self, episode: ReconnectEpisode) {
        let mut inner = self.engine.inner.lock();
        inner.session.as_mut().expect("session").reconnect = episode;
    }

    fn shutdown(&self, handle: thread::JoinHandle<()>) -> bool {
        self.stop.store(true, Ordering::Release);
        self.ring.close();
        join_bounded(
            handle,
            &self.finished,
            Duration::from_millis(EGRESS_JOIN_DEADLINE_MS),
        )
    }

    fn drain_events(&mut self) -> Vec<Event> {
        let mut out = Vec::new();
        while let Ok(envelope) = self.events.try_recv() {
            out.push(envelope.params.clone());
        }
        out
    }
}

fn wait_until(deadline: Duration, mut done: impl FnMut() -> bool) -> bool {
    let until = Instant::now() + deadline;
    while Instant::now() < until {
        if done() {
            return true;
        }
        thread::sleep(Duration::from_millis(2));
    }
    done()
}

// --------------------------------------------------------------------------
// §6.1 — sizing
// --------------------------------------------------------------------------

#[test]
fn the_window_bytes_formula_reproduces_the_adr_measured_budget() {
    // ADR-0009 §6.1: at window_secs = 4, 6 Mbps the formula budgets 3 750 000 B
    // against a measured high-water of 3 749 284 B — 0.02 % off. If this row ever
    // moves, the sizing no longer matches the number the spike validated.
    assert_eq!(window_bytes(4_000, 6_000_000), 3_750_000);
    let measured_high_water = 3_749_284u64;
    assert!(
        window_bytes(4_000, 6_000_000) >= measured_high_water,
        "the budget must cover the measured high-water"
    );
    let slack = window_bytes(4_000, 6_000_000) - measured_high_water;
    assert!(
        slack * 10_000 / measured_high_water <= 2,
        "the 4 s / 6 Mbps budget is within 0.02 % of the measurement, got {slack} B of slack"
    );
    // §6.1's second measured pair: 8 s / 6 Mbps budgets 7 500 000 B, measured
    // high-water 4 529 672 B (60 % of budget, zero ring drops).
    assert_eq!(window_bytes(8_000, 6_000_000), 7_500_000);
    assert!(window_bytes(8_000, 6_000_000) > 4_529_672);
}

#[test]
fn the_window_bytes_formula_reproduces_the_declared_contract_table() {
    // ADR-0009 §8, "Numeric baselines the drill can assert against directly".
    for (latency_ms, bps, expected) in [
        (2_000u32, 4_000_000u64, 1_250_000u64),
        (2_000, 6_000_000, 1_875_000),
        (2_000, 12_000_000, 3_750_000),
        (8_000, 4_000_000, 5_000_000),
        (8_000, 6_000_000, 7_500_000),
        (8_000, 12_000_000, 15_000_000),
    ] {
        assert_eq!(
            window_bytes(latency_ms, bps),
            expected,
            "window_bytes({latency_ms} ms, {bps} bps)"
        );
    }
}

#[test]
fn the_window_clamps_the_configured_latency_between_two_and_eight_seconds() {
    assert_eq!(window_ms(0), RING_MIN_WINDOW_MS);
    assert_eq!(window_ms(500), RING_MIN_WINDOW_MS);
    assert_eq!(window_ms(2_000), 2_000);
    assert_eq!(window_ms(4_000), 4_000);
    assert_eq!(window_ms(8_000), 8_000);
    assert_eq!(window_ms(30_000), RING_MAX_WINDOW_MS);
}

#[test]
fn the_absolute_cap_never_binds_inside_the_operating_range() {
    // §6.1: the 64 MiB cap binds only above ≈53.7 Mbps. The worst in-range
    // configuration (8 s, 12 Mbps) yields 15 MB.
    assert_eq!(window_bytes(8_000, 12_000_000), 15_000_000);
    assert!(window_bytes(8_000, 12_000_000) < RING_ABSOLUTE_CAP_BYTES);
    assert!(window_bytes(8_000, 53_000_000) < RING_ABSOLUTE_CAP_BYTES);
    assert_eq!(window_bytes(8_000, 54_000_000), RING_ABSOLUTE_CAP_BYTES);
    assert_eq!(window_bytes(8_000, 500_000_000), RING_ABSOLUTE_CAP_BYTES);
}

// --------------------------------------------------------------------------
// §6.2 / §6.5 / §7.1 — the ring
// --------------------------------------------------------------------------

#[test]
fn overflow_drops_the_oldest_and_never_blocks_the_producer() {
    let ring = CatchUpRing::new(4_000, 20_000);
    let started = Instant::now();
    for i in 0..500u32 {
        ring.push(&ts_chunk((i % 251) as u8), u64::from(i));
    }
    let elapsed = started.elapsed();
    let stats = ring.stats();
    assert!(
        stats.bytes <= ring.capacity_bytes(),
        "drop-oldest keeps the ring inside its byte budget: {} > {}",
        stats.bytes,
        ring.capacity_bytes()
    );
    assert!(stats.dropped_unsent > 0, "the overflow really discarded");
    assert!(
        elapsed < Duration::from_millis(200),
        "the producer never blocks under overflow: {elapsed:?}"
    );
}

#[test]
fn retention_survives_a_successful_send_so_a_reconnect_can_replay_it() {
    // §4: an engage-on-failure ring provably cannot recover the hole, because at
    // engage time those bytes are already inside the socket. The window therefore
    // keeps a copy AFTER a successful send.
    let ring = CatchUpRing::new(4_000, 1 << 20);
    let mut buf = Vec::new();
    for i in 0..10u8 {
        ring.push(&ts_chunk(i), 0);
    }
    for _ in 0..10 {
        let pending = ring
            .next_unsent(&mut buf, Duration::from_millis(50))
            .expect("a chunk is waiting");
        ring.commit_sent(pending.seq);
    }
    assert_eq!(ring.stats().backlog_chunks, 0, "everything was sent");
    assert_eq!(
        ring.stats().retained_chunks,
        10,
        "and every sent chunk is STILL retained for replay"
    );
    ring.rewind(10);
    assert_eq!(
        ring.stats().backlog_chunks,
        10,
        "a reconnect can replay all ten"
    );
}

#[test]
fn backlog_aged_answers_skip_to_lives_question_without_destroying_the_backlog() {
    let ring = CatchUpRing::new(4_000, 1 << 20);
    for i in 0..20u8 {
        ring.push(&ts_chunk(i), 1_000);
    }

    assert!(
        !ring.backlog_aged(1_000 + 4_000),
        "the window edge is not past"
    );
    assert!(ring.backlog_aged(1_000 + 4_001), "one ms past it is");
    assert!(
        ring.backlog_aged(1_000 + 4_001),
        "and asking twice must still be true — the predicate cannot consume the backlog"
    );
    assert_eq!(
        ring.stats().backlog_chunks,
        20,
        "nothing may be abandoned by the question itself"
    );
    assert_eq!(ring.stats().skip_to_live, 0);

    assert!(
        ring.skip_to_live(1_000 + 4_001),
        "the destructive answer agrees"
    );
    assert!(
        !ring.backlog_aged(1_000 + 4_001),
        "and an emptied backlog is no longer aged"
    );
}

#[test]
fn an_aged_backlog_skips_to_live_and_marks_the_next_chunk() {
    let ring = CatchUpRing::new(4_000, 1 << 20);
    for i in 0..20u8 {
        ring.push(&ts_chunk(i), 1_000);
    }
    assert!(
        !ring.skip_to_live(1_000 + 4_000),
        "a backlog exactly at the window edge is still catchable"
    );
    assert!(ring.skip_to_live(1_000 + 4_001), "one ms past it is not");
    let stats = ring.stats();
    assert_eq!(stats.backlog_chunks, 0, "the whole backlog was abandoned");
    assert_eq!(stats.retained_chunks, 0, "in ONE operation, fully");
    assert_eq!(stats.skip_to_live, 1);
    assert_eq!(stats.dropped_unsent, 20);

    ring.push(&ts_chunk(99), 6_000);
    let mut buf = Vec::new();
    let pending = ring
        .next_unsent(&mut buf, Duration::from_millis(50))
        .expect("the live chunk");
    assert!(
        pending.discontinuous,
        "resuming at live marks the next chunk discontinuous"
    );
}

#[test]
fn only_the_part_of_a_backlog_that_is_too_old_is_abandoned() {
    let ring = CatchUpRing::new(4_000, 1 << 20);
    let mut buf = Vec::new();
    let mut take = |ring: &CatchUpRing| {
        let pending = ring
            .next_unsent(&mut buf, Duration::from_millis(50))
            .expect("a chunk is waiting");
        ring.commit_sent(pending.seq);
        pending
    };
    for i in 0..20u8 {
        ring.push(&ts_chunk(i), u64::from(i) * 100);
    }
    // Two chunks went out before the outage. They are older than anything unsent.
    take(&ring);
    take(&ring);
    assert_eq!(ring.backlog_age_ms(2_000), 1_800);

    // At 2000 ms, 1000 ms reach back to the chunk of 1000 ms.
    assert!(ring.drop_late(2_000, 1_000));
    let stats = ring.stats();
    assert_eq!(stats.backlog_chunks, 10, "what is young enough stays");
    assert_eq!(stats.retained_chunks, 10, "older sent chunks go too");
    assert_eq!(stats.dropped_unsent, 8);
    assert_eq!(stats.skip_to_live, 1);

    let pending = take(&ring);
    assert_eq!(pending.produced_ms, 1_000);
    assert!(pending.discontinuous);

    // The same backlog goes on losing chunks: still one skip.
    assert!(!ring.drop_late(2_250, 1_000));
    assert_eq!(ring.stats().dropped_unsent, 10);
    assert_eq!(ring.stats().skip_to_live, 1);
    while ring.stats().backlog_chunks > 0 {
        take(&ring);
    }
    assert_eq!(ring.backlog_age_ms(9_000), 0, "nothing is waiting");

    // The next backlog counts again.
    ring.push(&ts_chunk(30), 3_000);
    assert!(ring.drop_late(4_001, 1_000));
    assert_eq!(ring.stats().skip_to_live, 2);
}

#[test]
fn no_limit_reaches_past_the_window() {
    let ring = CatchUpRing::new(4_000, 1 << 20);
    ring.push(&ts_chunk(1), 0);
    assert!(!ring.drop_late(4_000, u64::MAX));
    assert!(ring.drop_late(4_001, u64::MAX));
}

#[test]
fn a_gap_is_marked_exactly_once_however_many_chunks_it_swallowed() {
    let ring = CatchUpRing::new(4_000, 20_000);
    // Overflow by a wide margin, so many unsent chunks are discarded in one run.
    for i in 0..200u8 {
        ring.push(&ts_chunk(i), 0);
    }
    assert!(ring.stats().dropped_unsent > 1, "more than one chunk went");

    let mut buf = Vec::new();
    let mut marked = 0usize;
    while let Some(pending) = ring.next_unsent(&mut buf, Duration::from_millis(5)) {
        if pending.discontinuous {
            marked += 1;
        }
        ring.commit_sent(pending.seq);
    }
    assert_eq!(
        marked, 1,
        "one contiguous gap is announced exactly once, not once per lost chunk"
    );
}

#[test]
fn a_failed_send_keeps_the_mark_until_the_chunk_is_actually_delivered() {
    let ring = CatchUpRing::new(4_000, 1 << 20);
    ring.push(&ts_chunk(1), 0);
    let mut buf = Vec::new();
    let sent = ring
        .next_unsent(&mut buf, Duration::from_millis(50))
        .expect("chunk");
    ring.commit_sent(sent.seq);
    ring.rewind(1);
    let first = ring
        .next_unsent(&mut buf, Duration::from_millis(50))
        .expect("chunk");
    assert!(first.discontinuous);
    // The send failed: nothing is committed, so the SAME chunk comes back — still
    // carrying the mark. Losing it here would replay a gap unannounced.
    let retry = ring
        .next_unsent(&mut buf, Duration::from_millis(50))
        .expect("chunk");
    assert_eq!(retry.seq, first.seq);
    assert!(retry.discontinuous, "the mark survives a failed attempt");
    ring.commit_sent(retry.seq);
    ring.push(&ts_chunk(2), 0);
    let next = ring
        .next_unsent(&mut buf, Duration::from_millis(50))
        .expect("chunk");
    assert!(!next.discontinuous, "and is cleared once it lands");
}

#[test]
fn closing_the_ring_releases_a_blocked_consumer() {
    let ring = Arc::new(CatchUpRing::new(4_000, 1 << 20));
    let consumer = {
        let ring = Arc::clone(&ring);
        thread::spawn(move || {
            let mut buf = Vec::new();
            ring.next_unsent(&mut buf, Duration::from_secs(30))
                .is_none()
        })
    };
    thread::sleep(Duration::from_millis(20));
    ring.close();
    let started = Instant::now();
    let released = consumer.join().expect("consumer thread");
    assert!(released, "close() ends the wait rather than timing it out");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the wait ends promptly, which is what bounds shutdown"
    );
}

// --------------------------------------------------------------------------
// §3.5 / §6.4 — the early detector and the resume point
// --------------------------------------------------------------------------

#[test]
fn the_send_buffer_detector_fires_once_at_the_measured_threshold() {
    let mut detector = SendBufferDetector::default();
    // Steady state from §3.5: 4–13 packets, RTT moving.
    for depth in [13, 4, 9, 11] {
        assert!(!detector.observe(depth, 4.65));
    }
    // The outage: depth climbs past 200 while the RTT freezes.
    let mut fired = 0;
    for _ in 0..(RTT_STALE_SAMPLES + 20) {
        if detector.observe(SND_BUF_ALARM_PKTS + 34, 4.74) {
            fired += 1;
        }
    }
    assert_eq!(fired, 1, "edge-triggered: one declaration per episode");
    // Recovery clears the latch so the next outage is detected too.
    assert!(!detector.observe(9, 5.10));
    let mut refired = 0;
    for _ in 0..(RTT_STALE_SAMPLES + 5) {
        if detector.observe(1_152, 5.10) {
            refired += 1;
        }
    }
    assert_eq!(refired, 1, "a second outage re-arms");
}

#[test]
fn a_moving_rtt_never_trips_the_detector() {
    // Depth alone is backpressure; depth WITH a frozen RTT is an outage. Without
    // the corroboration a bitrate spike would order a pointless reconnect.
    let mut detector = SendBufferDetector::default();
    let mut rtt = 4.0;
    for _ in 0..200 {
        rtt += 0.01;
        assert!(!detector.observe(1_152, rtt));
    }
}

/// REGRESSION — found by the todo-21 board link-drill.
///
/// A catch-up replay legitimately drives the send buffer deep, and libsrt reports
/// the freshly-handshaked RTT as a constant for longer than the detector's 200 ms
/// staleness run. On the board that made the replay declare its OWN burst a link
/// failure ~280 ms after the reconnect, costing a second reconnect and a second
/// receiver discontinuity for one outage — which contradicts §6.6's "one
/// contiguous gap is announced exactly once".
///
/// Depth and stale RTT alone cannot tell "the far end is gone" from "we are
/// catching up". What separates them is whether the buffer DRAINS: with a dead
/// peer nothing is acked, so depth only ever grows.
#[test]
fn a_draining_send_buffer_never_trips_the_detector_during_a_replay_burst() {
    let mut detector = SendBufferDetector::default();
    let mut depth = SND_BUF_ALARM_PKTS + 600;
    for sample in 0..400 {
        // The burst refills, the socket drains it, and the RTT reading never moves.
        depth += if sample % 2 == 0 { -80 } else { 90 };
        assert!(
            !detector.observe(depth, 4.74),
            "sample {sample}: a draining buffer is catch-up, not a dead link"
        );
    }
}

#[test]
fn a_send_buffer_that_only_grows_still_trips_the_detector() {
    let mut detector = SendBufferDetector::default();
    let mut depth = SND_BUF_ALARM_PKTS;
    for _ in 0..RTT_STALE_SAMPLES {
        assert!(!detector.observe(depth, 4.74));
        depth += 40;
    }
    assert!(
        detector.observe(depth, 4.74),
        "nothing is being acked, so the alarm must still fire"
    );
}

#[test]
fn a_shallow_send_buffer_never_trips_the_detector() {
    let mut detector = SendBufferDetector::default();
    for _ in 0..200 {
        assert!(!detector.observe(SND_BUF_ALARM_PKTS - 1, 4.74));
    }
}

#[test]
fn the_resume_point_is_the_send_buffer_depth_plus_a_latency_margin() {
    // §6.4: resume from `snd_buf_pkts` chunks back, plus `latency_ms` worth of
    // chunks — a packet can leave the send buffer and still be dropped by the
    // receiver's playout deadline, and the sender cannot tell the two apart.
    // At 6 Mbps / 2000 ms the margin is 1 500 000 B ÷ 1316 = 1139 chunks.
    assert_eq!(
        resume_rewind_chunks(1_152, 2_000, 6_000_000, PAYLOAD_FULL),
        1_152 + 1_139
    );
    assert_eq!(resume_rewind_chunks(0, 0, 6_000_000, PAYLOAD_FULL), 0);
    assert_eq!(
        resume_rewind_chunks(-5, 2_000, 6_000_000, PAYLOAD_FULL),
        1_139,
        "a transport that cannot report its depth still gets the margin"
    );
}

#[test]
fn link_failure_logging_is_edge_triggered_and_rate_limited() {
    // §5: under drop-through the per-chunk eprintln would fire ~570×/s at 6 Mbps.
    let mut log = LinkEdgeLog::default();
    assert!(log.note_down(0, "first"), "the down edge is announced");
    let mut repeats = 0;
    for now_ms in 1..5_000u64 {
        if log.note_down(now_ms, "again") {
            repeats += 1;
        }
    }
    assert_eq!(
        repeats, 0,
        "5000 further failures inside the window: silent"
    );
    assert!(log.note_down(5_000, "heartbeat"), "then one heartbeat");
    assert!(log.note_up(5_100), "and the up edge is announced");
    assert!(!log.note_up(5_200), "but only on the edge");
}

/// REGRESSION — found by the todo-21 board link-drill, not by this suite.
///
/// A 30 s all-uplinks-down cell on the real board tripped the §3.5 detector at
/// +2.5 s (rather than the +5.1 s `send()` error the 2 s cell had hit), and the
/// stream then NEVER recovered: skip-to-live fired every 2 s for 71 s and the
/// watchdog killed the process, even though the uplink had healed at +30 s and the
/// SRTLA bond re-formed at +33 s.
///
/// The cause is that the detector is a *signal*, not a send failure, so nothing on
/// that path set the session-level `reconnect_request` that `reconnect_step` needs
/// in order to `begin()` an episode — it polled an episode that was never opened
/// and returned `None` forever. Every existing detector test drove `observe()` in
/// isolation, and every existing recovery test drove the failure through `send()`,
/// so the gap between the two was exactly the untested seam.
#[test]
fn the_early_detector_alone_arms_a_reconnect_and_the_stream_returns() {
    if !gst_ready("the_early_detector_alone_arms_a_reconnect_and_the_stream_returns") {
        return;
    }
    let h = Harness::new(true, None, None);
    // The far end is gone but the socket still accepts bytes — ADR-0009 §3.1's
    // ~5.2 s window. `send()` therefore keeps returning Ok and CANNOT be what
    // declares the outage; only the send-buffer depth can.
    h.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    let handle = h.spawn_worker();
    for seed in 0..8u8 {
        h.ring.push(&ts_chunk(seed), u64::from(seed));
    }

    assert!(
        wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire)),
        "the detector must declare the egress down from the send-buffer signal alone"
    );

    // A connected socket is held past the deadline; libsrt breaks this one
    // once its peer has been silent for the idle timeout.
    h.link.break_socket();
    let starts_at_detection = h.link.starts();
    assert!(
        wait_until(Duration::from_secs(5), || h.link.starts()
            > starts_at_detection),
        "the detector must arm a REAL reconnect episode: the worker has to actually \
         attempt transport.start(), not sit on an episode nobody opened"
    );

    h.link.set_snd_buf_pkts(0);
    assert!(
        wait_until(Duration::from_secs(5), || !h.down.load(Ordering::Acquire)),
        "and once the reconnect lands the egress must come back up"
    );
    assert!(h.shutdown(handle), "bounded shutdown");
}

// --------------------------------------------------------------------------
// §5 — egress_chunk's three decoupled concerns
// --------------------------------------------------------------------------

/// REGRESSION — found by the todo-31 Orange Pi 5+ board drill (finding F3), not
/// by this suite.
///
/// A 200 s all-links-down spool cell on a real HDMI-RX source at 4500 kbps
/// absorbed **0 bytes** into the configured disk spool and discarded the backlog
/// **9 times**, against the ADR's own c4 row of 10.6 MB absorbed and 0 skips.
/// `/data` had 117 MB of effective budget, so the reserve was never the cause.
///
/// The cause is that `egress_chunk` — the only site that engages the spool — is
/// reached only when the worker actually offers the socket a chunk, and the §3.5
/// detector declares the egress down from the send-buffer signal ALONE and then
/// BLOCKS the worker. Measured on the board, the detector fired 0.361 s after the
/// cut, so for the whole outage no `transport.send` was ever attempted, the spool
/// was never engaged, and §6.5 aged the ring out with the disk tier still empty.
/// Rock never reproduced it because its synthetic 155 kbps source cannot reach
/// the 200-packet alarm depth before `send()` itself starts failing.
///
/// Every existing spool test drives engagement through a send failure, and every
/// existing detector test uses no spool — the gap between the two was exactly the
/// untested seam.
#[test]
fn a_detector_blocked_worker_spools_its_aged_backlog_instead_of_discarding_it() {
    if !gst_ready("a_detector_blocked_worker_spools_its_aged_backlog_instead_of_discarding_it") {
        return;
    }
    let dir = temp_dir("detector-aged-spool");
    let spool = Arc::new(open_spool(dir.clone(), 1 << 20));
    let h = Harness::new(true, Some(Arc::clone(&spool)), None);
    // The far end is gone but the socket still accepts bytes, so only the
    // send-buffer depth can declare the outage — ADR-0009 §3.1's ~5.2 s window.
    h.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    let handle = h.spawn_worker();

    assert!(
        wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire)),
        "the detector must declare the egress down from the send-buffer signal alone"
    );
    // The peer is really gone, so every reconnect attempt fails and the worker
    // stays blocked for the whole outage — the board's condition, not a recovery.
    h.link.set_up(false);
    for seed in 0..8u8 {
        h.ring.push(&ts_chunk(seed), 0);
    }

    let absorbed = wait_until(Duration::from_secs(8), || spool.spooled_bytes() > 0);
    let stats = h.ring.stats();
    let sent = h.link.sent_len();
    let terminal = h.terminal.load(Ordering::Acquire);
    let joined = h.shutdown(handle);

    assert!(
        absorbed,
        "the disk tier the operator configured must take the aged backlog"
    );
    assert_eq!(
        stats.skip_to_live, 0,
        "and it must be taken INSTEAD of being discarded, not after"
    );
    assert_eq!(
        sent, 0,
        "nothing reached the receiver, so the anti-zombie backstop must keep running"
    );
    assert!(!terminal, "the bounded reconnect window has not been spent");
    assert!(joined, "bounded worker shutdown");
    std::fs::remove_dir_all(dir).expect("remove test spool");
}

/// REGRESSION — found reviewing the F3 fix above, not on a board.
///
/// The aged-backlog engage edge must be an OUTAGE edge, never a CONGESTION one.
/// A link that is merely slow — peer answering, RTT fresh, send buffer shallow so
/// §3.5's detector cannot fire, and `send()` still returning `Ok` — also ages its
/// backlog past the window. Engaging the disk tier there is a silent disaster and
/// not a lesser one than F3 itself:
///
///   * the spool absorbs the ring, so `egress_chunk` diverts every LATER chunk to
///     disk too and the socket is never offered another byte;
///   * that path returns [`EgressOutcome::Absorbed`], which sets `down` and
///     `reconnecting` but never `reconnect_request` — and `reconnect_step` only
///     `begin()`s an episode when one was REQUESTED, so no episode opens;
///   * `start_drain` needs a `Recovered`/`Reconnected` outcome, so with no episode
///     the spool can never drain and never disengages;
///   * absorbed bytes record no liveness, so §9.1 restarts the engine at 90 s and
///     `Ring::open` clears the segments — the absorbed media is destroyed.
///
/// So the stream goes permanently dark and loses the media, on a link that never
/// failed, where §6.5's discard would have kept it live. `down` is the guard that
/// keeps the two cases apart.
#[test]
fn a_congested_but_alive_link_discards_its_aged_backlog_and_never_engages_the_spool() {
    if !gst_ready(
        "a_congested_but_alive_link_discards_its_aged_backlog_and_never_engages_the_spool",
    ) {
        return;
    }
    let dir = temp_dir("congested-alive");
    let spool = Arc::new(open_spool(dir.clone(), 8 << 20));
    let h = Harness::new(true, Some(Arc::clone(&spool)), None);
    // The peer is ANSWERING: a shallow send buffer means the detector can never
    // fire, and the link stays up so every `send()` succeeds — just slower than
    // the producer. This is congestion, not an outage.
    h.link.set_snd_buf_pkts(0);
    h.link.block_sends_for(Duration::from_millis(400));
    let origin = {
        let inner = h.engine.inner.lock();
        inner.session.as_ref().expect("session").origin
    };
    let handle = h.spawn_worker();

    // Produce faster than the link drains for well past the 2 s window.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut seed = 0u8;
    while Instant::now() < deadline {
        h.ring
            .push(&ts_chunk(seed), origin.elapsed().as_millis() as u64);
        seed = seed.wrapping_add(1);
        thread::sleep(Duration::from_millis(50));
    }

    let engaged = spool.is_engaged();
    let spooled = spool.spooled_bytes();
    let stats = h.ring.stats();
    let delivered = h.link.sent_len();
    assert!(h.shutdown(handle), "bounded worker shutdown");
    std::fs::remove_dir_all(dir).expect("remove test spool");

    assert!(
        !engaged,
        "a slow link is not a down link: the disk tier must stay disengaged"
    );
    assert_eq!(spooled, 0, "and must therefore hold nothing");
    assert!(
        stats.skip_to_live > 0,
        "§6.5's discard is the CORRECT answer to congestion — it is what keeps \
         the stream live"
    );
    assert!(
        delivered > 0,
        "and the stream must still be reaching the receiver, not gone dark"
    );
}

/// REGRESSION — found reviewing the F3 fix, not on a board.
///
/// The aged-backlog engage edge must not create an engagement the ORIGINAL site
/// could not have created. That site is `egress_chunk`, which sits BELOW the §9.1
/// terminal check, so once the bounded reconnect window is spent nothing could
/// previously start absorbing. A first engagement after `terminal` would be
/// write-only media: the drain session is opened solely by a `Recovered`/
/// `Reconnected` outcome, a terminal worker never polls a reconnect again, and
/// `Ring::open` clears the segments when §9.1 restarts the engine.
///
/// An ALREADY-engaged spool keeps absorbing past the latch — that is unchanged
/// pre-existing behaviour and deliberately not touched here.
#[test]
fn a_terminal_session_never_engages_the_spool_it_could_no_longer_drain() {
    if !gst_ready("a_terminal_session_never_engages_the_spool_it_could_no_longer_drain") {
        return;
    }
    let dir = temp_dir("terminal-no-engage");
    let spool = Arc::new(open_spool(dir.clone(), 1 << 20));
    let h = Harness::new(true, Some(Arc::clone(&spool)), None);
    // Trip the detector so the egress is genuinely reported down.
    h.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    let handle = h.spawn_worker();
    assert!(
        wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire)),
        "the detector must declare the egress down"
    );

    // The reconnect window is spent: §9.1 has latched and the honest terminal
    // event is already out. Only THEN does a backlog appear and age.
    h.link.set_up(false);
    h.terminal.store(true, Ordering::Release);
    for seed in 0..8u8 {
        h.ring.push(&ts_chunk(seed), 0);
    }
    // Wait for the EVENT, not a wall-clock guess: §6.5's discard firing is the
    // proof that the backlog aged and the engage edge was actually evaluated.
    // A fixed sleep here would be a CI flake waiting to happen, and — worse —
    // would let the test pass vacuously if the window were never crossed.
    let reached = wait_until(Duration::from_secs(10), || {
        h.ring.stats().skip_to_live > 0 || spool.is_engaged()
    });
    assert!(
        reached,
        "the backlog never aged, so the engage edge was never evaluated and this \
         test proves nothing"
    );

    let engaged = spool.is_engaged();
    let spooled = spool.spooled_bytes();
    let skips = h.ring.stats().skip_to_live;
    assert!(h.shutdown(handle), "bounded worker shutdown");
    std::fs::remove_dir_all(dir).expect("remove test spool");

    assert!(
        !engaged,
        "a terminal session can never open a drain, so it must never start absorbing"
    );
    assert_eq!(spooled, 0, "and must therefore write nothing");
    // Proves the edge was genuinely REACHED and declined, rather than never
    // evaluated: §6.5's discard is what a terminal session does with an aged
    // backlog, exactly as it did before this fix existed.
    assert!(
        skips > 0,
        "the backlog must actually have aged, or this test proves nothing"
    );
}

#[test]
fn recovered_during_detector_backoff_keeps_the_original_socket() {
    check_recovered_during_detector_backoff(None);
}

#[test]
fn recovered_during_detector_backoff_with_spool_keeps_the_original_socket() {
    let dir = temp_dir("recovered-backoff");
    check_recovered_during_detector_backoff(Some(Arc::new(open_spool(dir.clone(), 1 << 20))));
    std::fs::remove_dir_all(dir).expect("remove test spool");
}

fn check_recovered_during_detector_backoff(spool: Option<Arc<DiskSpool>>) {
    // Given: the production worker trips the production detector while sends
    // still succeed, then the original socket drains during its backoff.
    gst::init().expect("host GStreamer initialization");
    let h = Harness::new(true, spool, None);
    h.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    h.ring.push(&ts_chunk(1), 0);
    let handle = h.spawn_worker();
    let alarm = wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire));
    let sent_before_recovery = h.link.sent_len();
    h.link.set_snd_buf_pkts(0);
    h.ring.push(&ts_chunk(2), h.engine.now_ms());

    // When: the existing reconnect deadline is processed by the real worker.
    let resumed = wait_until(Duration::from_secs(5), || {
        !h.down.load(Ordering::Acquire)
            && h.link.sent_len() > sent_before_recovery
            && !h
                .engine
                .inner
                .lock()
                .session
                .as_ref()
                .expect("session")
                .reconnect
                .is_active()
    });
    let joined = h.shutdown(handle);

    // Then: resume the unsent tail without retiring or replaying the live socket.
    assert!(alarm, "the detector must actually arm the reconnect");
    assert!(resumed, "the backoff must end and streaming must resume");
    assert!(joined, "bounded worker shutdown");
    assert_eq!(h.link.stops(), 0, "a recovered socket must not be closed");
    assert_eq!(h.link.starts(), 0, "no replacement socket is needed");
    assert_eq!(h.link.sent(), vec![ts_chunk(1), ts_chunk(2)]);
    assert!(!h.terminal.load(Ordering::Acquire));
    assert!(!h
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .expect("session")
        .reconnect
        .is_active());
}

#[test]
fn dead_during_detector_backoff_still_reconnects() {
    // Given: an alarm whose original socket cannot recover at the deadline.
    gst::init().expect("host GStreamer initialization");
    let h = Harness::new(true, None, None);
    h.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    let handle = h.spawn_worker();
    let alarm = wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire));
    h.link.set_up(false);
    h.link.break_socket();
    h.ring.push(&ts_chunk(3), h.engine.now_ms());

    // When: the first replacement fails, then the endpoint becomes reachable.
    let attempted = wait_until(Duration::from_secs(5), || {
        h.engine
            .inner
            .lock()
            .session
            .as_ref()
            .expect("session")
            .reconnect
            .attempt_count()
            >= 2
    });
    h.link.set_up(true);
    h.link.set_snd_buf_pkts(0);
    let reconnected = wait_until(Duration::from_secs(5), || h.link.starts() >= 2);
    h.ring.push(&ts_chunk(4), h.engine.now_ms());
    let resumed = wait_until(Duration::from_secs(5), || h.link.sent_len() > 0);
    let joined = h.shutdown(handle);

    // Then: a failed first attempt cannot cancel the remaining reconnect budget.
    assert!(alarm, "the detector armed the episode");
    assert!(attempted, "the dead socket spent its first attempt");
    assert!(reconnected && resumed, "a later attempt restored egress");
    assert!(joined, "bounded worker shutdown");
    assert!(h.link.stops() >= 2);
    assert_eq!(h.link.stops(), h.link.starts());
    assert!(!h.terminal.load(Ordering::Acquire));
}

#[test]
fn a_send_failure_with_no_spool_retains_the_chunk_and_asks_for_a_reconnect() {
    let transport = LinkTransport::new(false);
    let request = AtomicBool::new(false);
    let chunk = ts_chunk(0);
    let outcome = egress_chunk(&chunk, None, &request, || transport.send(&chunk).is_ok());
    assert_eq!(outcome, EgressOutcome::Failed);
    assert!(!outcome.disposed(), "the ring keeps it for replay");
    assert!(request.load(Ordering::Acquire), "a reconnect was requested");
}

#[test]
fn a_send_failure_with_a_spool_absorbs_the_chunk_behind_the_ring() {
    let dir = temp_dir("absorb");
    let spool = open_spool(dir.clone(), 1 << 20);
    let transport = LinkTransport::new(false);
    let request = AtomicBool::new(false);
    let chunk = ts_chunk(0);
    let outcome = egress_chunk(&chunk, Some(&spool), &request, || {
        transport.send(&chunk).is_ok()
    });
    assert_eq!(outcome, EgressOutcome::Absorbed);
    assert!(outcome.disposed(), "the disk owns it now");
    assert!(spool.is_engaged());
    assert!(request.load(Ordering::Acquire));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_healthy_send_is_the_only_outcome_that_counts_as_liveness() {
    let transport = LinkTransport::new(true);
    let request = AtomicBool::new(false);
    let chunk = ts_chunk(0);
    assert_eq!(
        egress_chunk(&chunk, None, &request, || transport.send(&chunk).is_ok()),
        EgressOutcome::Sent
    );
    assert!(!request.load(Ordering::Acquire));
    assert_eq!(transport.sent_len(), 1);
}

#[test]
fn the_appsink_only_pushes_and_never_fails_the_pipeline() {
    if !gst_ready("the_appsink_only_pushes_and_never_fails_the_pipeline") {
        return;
    }
    // §5: the callback does ONE thing — a bounded push — and always reports Ok,
    // so `alsasrc`/`v4l2src` never see a flow error from a transport fault.
    let pipeline = gst::Pipeline::new();
    let src = gst::ElementFactory::make("appsrc")
        .build()
        .expect("appsrc is a core element");
    let sink = gst::ElementFactory::make("appsink")
        .build()
        .expect("appsink is a core element");
    pipeline.add_many([&src, &sink]).expect("add");
    src.link(&sink).expect("link");

    let ring = Arc::new(CatchUpRing::new(4_000, 1 << 20));
    let produced = Arc::new(AtomicU64::new(0));
    attach_appsink(
        &sink,
        Arc::clone(&ring),
        Arc::clone(&produced),
        Instant::now(),
    )
    .expect("attach");
    pipeline.set_state(gst::State::Playing).expect("playing");

    let appsrc = src.dynamic_cast::<gst_app::AppSrc>().expect("appsrc casts");
    for i in 0..5u8 {
        let buffer = gst::Buffer::from_slice(ts_chunk(i));
        appsrc
            .push_buffer(buffer)
            .expect("the appsink never returns a flow error");
    }
    assert!(
        wait_until(Duration::from_secs(2), || ring.stats().retained_chunks == 5),
        "every pushed buffer reached the ring, got {:?}",
        ring.stats()
    );
    assert_eq!(
        produced.load(Ordering::Acquire),
        5,
        "the production counter is taken at the appsink, before any link is consulted"
    );
    let _ = pipeline.set_state(gst::State::Null);
}

// --------------------------------------------------------------------------
// §7 / §9.3 — the worker's liveness and resume semantics
// --------------------------------------------------------------------------

#[test]
fn liveness_is_recorded_only_by_a_real_successful_send() {
    if !gst_ready("liveness_is_recorded_only_by_a_real_successful_send") {
        return;
    }
    let harness = Harness::new(false, None, None);
    let worker = harness.spawn_worker();

    for i in 0..20u8 {
        harness.ring.push(&ts_chunk(i), 0);
    }
    assert!(
        wait_until(Duration::from_secs(2), || harness
            .down
            .load(Ordering::Acquire)),
        "the failed sends declared the egress down"
    );
    assert_eq!(
        harness.liveness.count(),
        0,
        "a chunk that never reached the receiver is NOT liveness"
    );
    assert!(
        harness.ring.stats().backlog_chunks > 0,
        "and it stays retained for replay"
    );

    harness.link.set_up(true);
    assert!(
        wait_until(Duration::from_secs(10), || harness.liveness.count() >= 20),
        "once the link is back, every replayed chunk records liveness (count {})",
        harness.liveness.count()
    );
    harness.shutdown(worker);
}

#[test]
fn retention_alone_never_records_liveness() {
    if !gst_ready("retention_alone_never_records_liveness") {
        return;
    }
    let dir = temp_dir("retention-liveness");
    let spool = Arc::new(open_spool(dir.clone(), 1 << 20));
    let harness = Harness::new(false, Some(Arc::clone(&spool)), None);
    let worker = harness.spawn_worker();

    for i in 0..30u8 {
        harness.ring.push(&ts_chunk(i), 0);
    }
    assert!(
        wait_until(Duration::from_secs(3), || spool.spooled_bytes() > 0),
        "the disk tier behind the ring absorbed the outage"
    );
    thread::sleep(Duration::from_millis(100));
    assert_eq!(
        harness.liveness.count(),
        0,
        "buffering to disk is NOT frame liveness — this is the zombie's fuel line"
    );
    harness.shutdown(worker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn resume_status_is_published_only_after_a_real_send() {
    if !gst_ready("resume_status_is_published_only_after_a_real_send") {
        return;
    }
    // §9.3: a reconnect that connects and then immediately fails again must never
    // announce a resume.
    let mut harness = Harness::new(true, None, None);
    harness.reconnect_request.store(true, Ordering::Release);

    // Drive the reconnect with an EMPTY ring: the socket connects, but not one
    // byte is delivered.
    assert!(
        wait_until(Duration::from_secs(5), || {
            harness.engine.reconnect_tick();
            harness.link.starts() > 0
        }),
        "the reconnect attempt ran"
    );
    let statuses = harness
        .drain_events()
        .into_iter()
        .filter(|e| matches!(e, Event::Status { .. }))
        .count();
    assert_eq!(
        statuses, 0,
        "a connected socket alone publishes NO resume (ADR-0009 §9.3)"
    );
}

#[test]
fn the_worker_publishes_the_resume_on_its_first_delivered_chunk() {
    if !gst_ready("the_worker_publishes_the_resume_on_its_first_delivered_chunk") {
        return;
    }
    let harness = Harness::new(false, None, None);
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    let mut worker = harness.worker();
    worker.ctx.bus = Some(bus);
    let handle = thread::spawn(move || egress_loop(worker));

    harness.ring.push(&ts_chunk(0), 0);
    assert!(
        wait_until(Duration::from_secs(3), || harness
            .down
            .load(Ordering::Acquire)),
        "egress went down first"
    );
    assert!(rx.try_recv().is_err(), "nothing is published while down");

    harness.link.set_up(true);
    assert!(
        wait_until(Duration::from_secs(10), || harness.liveness.count() > 0),
        "a chunk was actually delivered"
    );
    let mut resumed = false;
    for _ in 0..50 {
        while let Ok(envelope) = rx.try_recv() {
            if matches!(
                envelope.params,
                Event::Status {
                    streaming: true,
                    ..
                }
            ) {
                resumed = true;
            }
        }
        if resumed {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(resumed, "the delivered chunk is what announces the resume");
    harness.shutdown(handle);
}

// --------------------------------------------------------------------------
// §9.1 — the zombie
// --------------------------------------------------------------------------

#[test]
fn reconnect_exhausted_while_engaged() {
    if !gst_ready("reconnect_exhausted_while_engaged") {
        return;
    }
    // THE case `spool_coordination` never covered: the reconnect window is spent
    // while chunks are still being retained. Before ADR-0009 the retained chunks
    // kept recording frame liveness, so the watchdog never fired and the engine sat
    // forever with a dead transport, `buffering: true` on the bus, and a published
    // error promising a restart that could not happen.
    let dir = temp_dir("zombie");
    let spool = Arc::new(open_spool(dir.clone(), 1 << 20));
    // A 1 ms stall threshold so the REAL `watchdog_healthy()` predicate is
    // asserted in milliseconds instead of the production 3 s.
    let liveness = Arc::new(FrameLiveness::new(1, 0));
    spool.set_engaged(true);
    for i in 0..8u8 {
        spool.write_chunk(&ts_chunk(i)).expect("retain a chunk");
    }
    let mut harness = Harness::new(false, Some(Arc::clone(&spool)), Some(liveness));
    assert!(
        spool.spooled_bytes() > 0,
        "retention is genuinely in progress"
    );

    harness.set_episode(spent_episode());
    let outcome = harness.engine.reconnect_tick();
    assert!(
        matches!(
            outcome,
            Some(cerastream_transport::reconnect::ReconnectOutcome::Exhausted { .. })
        ),
        "the bounded window is spent, got {outcome:?}"
    );
    assert!(
        harness.terminal.load(Ordering::Acquire),
        "an exhausted window latches the terminal flag"
    );
    let errors: Vec<_> = harness
        .drain_events()
        .into_iter()
        .filter_map(|e| match e {
            Event::Error { code, reason, .. } => Some((code, reason.unwrap_or_default())),
            _ => None,
        })
        .collect();
    assert_eq!(errors.len(), 1, "exactly one honest terminal event");
    assert_eq!(errors[0].0, ProcessErrorCode::SrtConnectionLost);
    assert!(
        errors[0].1.contains("no longer records liveness"),
        "the event states what actually happens next, got {:?}",
        errors[0].1
    );

    // Retention keeps going — and keeps NOT counting as liveness.
    let worker = harness.spawn_worker();
    for i in 0..40u8 {
        harness.ring.push(&ts_chunk(i), 0);
    }
    thread::sleep(Duration::from_millis(150));
    assert_eq!(
        harness.liveness.count(),
        0,
        "no chunk reached the receiver, so nothing pets the watchdog"
    );
    assert_eq!(
        harness.link.sent_len(),
        0,
        "a terminal worker attempts no further sends"
    );
    assert!(
        !harness.engine.watchdog_healthy(),
        "watchdog_healthy() goes false, so systemd owns recovery — no zombie"
    );
    harness.shutdown(worker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_failed_episode_still_latches_terminal_without_reopening_the_window() {
    if !gst_ready("a_failed_episode_still_latches_terminal_without_reopening_the_window") {
        return;
    }
    // ADR-0005 constraint: the `Failed` short-circuit is NOT weakened. The
    // escalation is added beside it.
    let harness = Harness::new(false, None, None);
    harness.set_episode(failed_episode());
    harness.reconnect_request.store(true, Ordering::Release);

    assert!(harness.engine.reconnect_tick().is_none());
    assert!(harness.terminal.load(Ordering::Acquire));
    assert_eq!(
        harness.link.starts(),
        0,
        "no further connect attempt is made after exhaustion"
    );
    let inner = harness.engine.inner.lock();
    assert_eq!(
        inner.session.as_ref().expect("session").reconnect.state(),
        ReconnectState::Failed,
        "and the window is not reopened"
    );
}

// --------------------------------------------------------------------------
// §9.2 / §9.4 — truthful surfaces
// --------------------------------------------------------------------------

#[test]
fn pipeline_playing_is_false_on_a_playing_but_frozen_pipeline() {
    if !gst_ready("pipeline_playing_is_false_on_a_playing_but_frozen_pipeline") {
        return;
    }
    let liveness = Arc::new(FrameLiveness::new(1, 0));
    let harness = Harness::new(true, None, Some(Arc::clone(&liveness)));
    {
        let inner = harness.engine.inner.lock();
        let session = inner.session.as_ref().expect("session");
        session
            .pipeline
            .set_state(gst::State::Playing)
            .expect("an empty pipeline reaches PLAYING");
        let (res, state, _) = session.pipeline.state(gst::ClockTime::from_seconds(2));
        assert!(res.is_ok() && state == gst::State::Playing);
    }
    thread::sleep(Duration::from_millis(20));

    let frozen = {
        let inner = harness.engine.inner.lock();
        inner.session.as_ref().expect("session").active_encode()
    };
    assert_eq!(
        frozen.pipeline_playing,
        Some(false),
        "PLAYING elements with no frames is not a producing pipeline (ADR-0009 §9.2)"
    );
    assert_eq!(frozen.frames_emitted, Some(0));

    liveness.record(harness.engine.now_ms());
    let producing = {
        let inner = harness.engine.inner.lock();
        inner.session.as_ref().expect("session").active_encode()
    };
    assert_eq!(
        producing.pipeline_playing,
        Some(true),
        "and a frame makes it true again"
    );
    let inner = harness.engine.inner.lock();
    let _ = inner
        .session
        .as_ref()
        .expect("session")
        .pipeline
        .set_state(gst::State::Null);
}

#[test]
fn an_egress_origin_bus_error_is_classified_as_transport_not_capture() {
    if !gst_ready("an_egress_origin_bus_error_is_classified_as_transport_not_capture") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let router = CaptureErrorRouter::live(Arc::clone(&harness.engine.inner));
    let appsink = gst::ElementFactory::make("appsink")
        .name("appsink")
        .build()
        .expect("appsink is a core element");

    match router.route(
        Some(appsink.upcast_ref::<gst::Object>()),
        "Internal data stream error",
    ) {
        Some(Event::Error { code, .. }) => assert_eq!(
            code,
            ProcessErrorCode::SrtConnectionLost,
            "an appsink-origin error is a TRANSPORT fault, not a capture one"
        ),
        other => panic!("expected a transport error, got {other:?}"),
    }

    // And with no attribution at all, a known-down egress is enough.
    harness.down.store(true, Ordering::Release);
    match router.route(None, "Internal data stream error") {
        Some(Event::Error { code, .. }) => {
            assert_eq!(code, ProcessErrorCode::SrtConnectionLost);
        }
        other => panic!("expected a transport error, got {other:?}"),
    }
}

#[test]
fn an_unattributable_error_with_healthy_egress_keeps_todays_classification() {
    if !gst_ready("an_unattributable_error_with_healthy_egress_keeps_todays_classification") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let router = CaptureErrorRouter::live(Arc::clone(&harness.engine.inner));
    match router.route(None, "some encoder failure") {
        Some(Event::Error { code, .. }) => assert_eq!(
            code,
            ProcessErrorCode::CaptureVideoError,
            "errors that cannot be attributed to egress keep today's behaviour"
        ),
        other => panic!("expected the raw capture error, got {other:?}"),
    }
}

// --------------------------------------------------------------------------
// §7 — concurrency stress
// --------------------------------------------------------------------------

#[test]
fn egress_join_timeout_is_a_journal_error() {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    use std::sync::mpsc;

    // Only the subprocess we launch has this argv[0]; inherited env cannot select it.
    const CHILD: &str = "cerastream-egress-join-stderr-child";
    if std::env::args_os().next().is_some_and(|arg| arg == CHILD) {
        let joined = join_bounded(thread::spawn(|| {}), &AtomicBool::new(true), Duration::ZERO);

        let (release, blocked) = mpsc::channel::<()>();
        let (done, completed) = mpsc::channel();
        let finished = Arc::new(AtomicBool::new(false));
        let worker_finished = Arc::clone(&finished);
        let worker = thread::spawn(move || {
            blocked.recv().expect("release stub egress worker");
            worker_finished.store(true, Ordering::Release);
            done.send(()).expect("acknowledge stub completion");
        });
        let detached = !join_bounded(worker, &finished, Duration::ZERO);
        // The timeout consumed the join handle; acknowledge completion before asserting.
        release.send(()).expect("release detached worker");
        completed.recv().expect("stub worker completed");
        assert!(joined, "a finished worker must join");
        assert!(
            detached,
            "an unfinished worker must detach at zero deadline"
        );
        return;
    }

    // A fresh process exercises real stderr framing without changing the shared journal flag.
    let (_, module) = module_path!().split_once("::").expect("test module");
    let test = format!("{module}::egress_join_timeout_is_a_journal_error");
    for prefix in ["<3>", ""] {
        let stderr = tempfile::NamedTempFile::new().expect("capture stderr");
        let metadata = stderr.as_file().metadata().expect("stat stderr");
        let mut child = Command::new(std::env::current_exe().expect("test executable"));
        child
            .arg0(CHILD)
            .args(["--exact", &test, "--nocapture"])
            .env_remove("JOURNAL_STREAM")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr.reopen().expect("open child stderr")));
        if !prefix.is_empty() {
            child.env(
                "JOURNAL_STREAM",
                format!("{}:{}", metadata.dev(), metadata.ino()),
            );
        }
        let mut child = child.spawn().expect("spawn bounded join test child");
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(5));
                }
                outcome => {
                    let killed = child.kill();
                    let reaped = child.wait();
                    panic!(
                        "egress join child did not exit: {outcome:?}; kill={killed:?}; reap={reaped:?}"
                    );
                }
            }
        };
        let diagnostic = std::fs::read_to_string(stderr.path()).expect("read child stderr");
        assert!(status.success(), "{diagnostic}");
        assert_eq!(
            diagnostic,
            format!("{prefix}egress worker did not finish within 0ns; detaching\n")
        );
        println!("verified stderr (prefix {prefix:?}): {diagnostic:?}");
    }
}

#[test]
fn the_egress_join_detaches_a_worker_blocked_in_send() {
    if !gst_ready("the_egress_join_detaches_a_worker_blocked_in_send") {
        return;
    }
    // §3.3 measured a single unpaced `srt_send` blocking ~2.0 s; §7.5 requires the
    // join to be bounded regardless.
    let harness = Harness::new(true, None, None);
    harness.link.block_sends_for(Duration::from_secs(30));
    let worker = harness.spawn_worker();
    harness.ring.push(&ts_chunk(0), 0);
    thread::sleep(Duration::from_millis(100));

    let started = Instant::now();
    let joined = harness.shutdown(worker);
    let elapsed = started.elapsed();
    assert!(!joined, "the blocked worker was detached, not waited out");
    assert!(
        elapsed < Duration::from_millis(EGRESS_JOIN_DEADLINE_MS + 1_000),
        "shutdown stayed bounded: {elapsed:?}"
    );
}

#[test]
fn direct_teardown_of_the_test_graph_does_not_wait_out_a_blocked_send() {
    if !gst_ready("direct_teardown_of_the_test_graph_does_not_wait_out_a_blocked_send") {
        return;
    }
    let harness = Harness::new(true, None, None);
    harness.link.block_sends_for(Duration::from_secs(30));
    harness.spawn_worker_into_session();
    harness.ring.push(&ts_chunk(0), 0);
    thread::sleep(Duration::from_millis(100));

    let mut session = harness
        .engine
        .inner
        .lock()
        .session
        .take()
        .expect("session installed");
    let started = Instant::now();
    session.teardown();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(EGRESS_JOIN_DEADLINE_MS + 2_000),
        "the ADR-0005 unwind stays bounded through a blocking send: {elapsed:?}"
    );
    assert!(
        harness.link.stops() > 0,
        "and the transport is still closed afterwards"
    );
}

/// A worker whose socket the detector holds, with `chunks` waiting in the
/// ring, and the peer heard again. The socket is `depth` packets deep
/// and keeps what it's given until a test empties it.
fn released_worker(
    harness: &Harness,
    chunks: usize,
    depth: i32,
) -> (thread::JoinHandle<()>, usize) {
    release_to(harness, harness.worker(), chunks, depth)
}

fn release_to(
    harness: &Harness,
    worker: EgressWorker,
    chunks: usize,
    depth: i32,
) -> (thread::JoinHandle<()>, usize) {
    harness.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    harness.link.feedback_active.store(true, Ordering::Release);
    harness.link.feedback_moving.store(false, Ordering::Release);
    let worker = thread::spawn(move || egress_loop(worker));
    assert!(wait_until(Duration::from_secs(5), || {
        harness.down.load(Ordering::Acquire)
    }));
    let produced_ms = harness.engine.egress_ctx().now_ms();
    for _ in 0..chunks {
        harness.ring.push(&ts_chunk(1), produced_ms);
    }
    let probes = harness.link.sent_len();
    harness.link.set_snd_buf_pkts(depth);
    harness.link.sends_buffered.store(true, Ordering::Release);
    harness.link.feedback_moving.store(true, Ordering::Release);
    (worker, probes)
}

/// What a release hands over at 6 Mbit/s and the 5 ms round trip of the tests.
const RELEASE_STEP_PKTS: usize = 145;

#[test]
fn a_backlog_is_released_in_steps_the_line_can_carry() {
    if !gst_ready("a_backlog_is_released_in_steps_the_line_can_carry") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let (worker, probes) = released_worker(&harness, 600, 0);

    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() >= probes + RELEASE_STEP_PKTS
    }));
    thread::sleep(Duration::from_millis(200));
    let first = harness.link.sent_len() - probes;
    // One probe may go out between the count and the peer's answer.
    // Another one says that the socket is back.
    assert!(
        (RELEASE_STEP_PKTS..=RELEASE_STEP_PKTS + 2).contains(&first),
        "a full socket must get no more: {first}"
    );

    // The socket drains, so the next step follows.
    harness.link.set_snd_buf_pkts(0);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() - probes >= 2 * RELEASE_STEP_PKTS
    }));
    harness.shutdown(worker);
}

#[test]
fn a_released_worker_reports_the_socket_back_before_it_has_room() {
    if !gst_ready("a_released_worker_reports_the_socket_back_before_it_has_room") {
        return;
    }
    let harness = Harness::new(true, None, None);
    // Deep from before the cut: the peer answers, but there's no room yet.
    let (worker, probes) = released_worker(&harness, 100, SND_BUF_ALARM_PKTS - 1);
    assert!(wait_until(Duration::from_secs(5), || {
        !harness.down.load(Ordering::Acquire)
    }));
    thread::sleep(Duration::from_millis(100));
    let sent = harness.link.sent_len() - probes;
    assert!(
        (1..=2).contains(&sent),
        "one chunk and maybe a probe: {sent}"
    );
    harness.shutdown(worker);
}

#[test]
fn a_release_drops_what_can_no_longer_arrive_in_time() {
    if !gst_ready("a_release_drops_what_can_no_longer_arrive_in_time") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let (worker, probes) = released_worker(&harness, 600, 0);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() >= probes + RELEASE_STEP_PKTS
    }));

    // The socket stays full until the rest is older than the 2 s latency.
    thread::sleep(Duration::from_millis(2_100));
    let before = harness.link.sent_len();
    harness.link.set_snd_buf_pkts(0);
    let produced_ms = harness.engine.egress_ctx().now_ms();
    harness.ring.push(&ts_chunk(2), produced_ms);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() >= before + 2
    }));
    harness.shutdown(worker);

    let after = harness.link.sent().split_off(before);
    assert_eq!(after.len(), 2, "the old backlog must not follow");
    assert_eq!(after[0].len(), TS_PACKET_LEN);
    assert_eq!(after[0][5], TS_DISCONTINUITY_BIT, "the gap is marked");
    assert_eq!(after[1], ts_chunk(2));
}

#[test]
fn the_first_chunk_after_a_hold_can_still_arrive_in_time() {
    if !gst_ready("the_first_chunk_after_a_hold_can_still_arrive_in_time") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let mut worker = harness.worker();
    worker.latency_ms = 500;
    harness.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    harness.link.feedback_active.store(true, Ordering::Release);
    harness.link.feedback_moving.store(false, Ordering::Release);
    let worker = thread::spawn(move || egress_loop(worker));
    assert!(wait_until(Duration::from_secs(5), || {
        harness.down.load(Ordering::Acquire)
    }));
    let push = |chunks: usize| {
        let produced_ms = harness.engine.egress_ctx().now_ms();
        for _ in 0..chunks {
            harness.ring.push(&ts_chunk(1), produced_ms);
        }
    };
    push(40);
    thread::sleep(Duration::from_millis(700));
    push(40);
    // Right after a probe, so that the next one is far away.
    let probes = harness.link.sent_len();
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() > probes
    }));
    let probes = harness.link.sent_len();
    harness.link.set_snd_buf_pkts(0);
    harness.link.feedback_moving.store(true, Ordering::Release);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() > probes
    }));
    harness.shutdown(worker);

    let after = harness.link.ages().split_off(probes);
    assert!(
        after.iter().all(|age| *age <= Duration::from_millis(500)),
        "the receiver waits 500 ms: {after:?}"
    );
}

#[test]
fn an_unknown_depth_does_not_end_the_release() {
    if !gst_ready("an_unknown_depth_does_not_end_the_release") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let (worker, probes) = released_worker(&harness, 600, 0);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() >= probes + RELEASE_STEP_PKTS
    }));
    harness.link.break_socket();
    assert!(
        wait_until(Duration::from_secs(5), || {
            harness.link.sent_len() >= probes + RELEASE_STEP_PKTS + 5
        }),
        "only sending finds out that a socket is broken"
    );
    harness.link.broken.store(false, Ordering::Release);
    thread::sleep(Duration::from_millis(200));
    let sent = harness.link.sent_len() - probes;
    harness.shutdown(worker);
    assert!(
        sent <= RELEASE_STEP_PKTS + 60,
        "the rest waits for room in the socket: {sent}"
    );
}

#[test]
fn statistics_without_a_depth_do_not_end_the_release() {
    if !gst_ready("statistics_without_a_depth_do_not_end_the_release") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let (worker, probes) = released_worker(&harness, 600, 0);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() >= probes + RELEASE_STEP_PKTS
    }));
    harness.link.depth_missing.store(true, Ordering::Release);
    thread::sleep(Duration::from_millis(200));
    let sent = harness.link.sent_len() - probes;
    harness.shutdown(worker);
    assert!(
        sent <= RELEASE_STEP_PKTS + 60,
        "a missing depth is no reason to send all of it: {sent}"
    );
}

#[test]
fn a_release_leaves_room_for_every_packet_of_a_chunk() {
    if !gst_ready("a_release_leaves_room_for_every_packet_of_a_chunk") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let mut worker = harness.worker();
    worker.payload_size = PAYLOAD_REDUCED;
    harness
        .link
        .packet_bytes
        .store(PAYLOAD_REDUCED, Ordering::Release);
    // Two packets per chunk, and an odd number of packets to start from.
    let (worker, probes) = release_to(&harness, worker, 600, 1);
    let full = 2 * RELEASE_STEP_PKTS as i32;
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() - probes >= RELEASE_STEP_PKTS - 1
    }));
    thread::sleep(Duration::from_millis(100));
    let depth = harness.link.snd_buf_pkts.load(Ordering::Acquire);
    harness.shutdown(worker);
    assert_eq!(depth, full - 1, "one packet of room is none for a chunk");
}

#[test]
fn the_gap_marker_takes_its_place_in_a_step() {
    if !gst_ready("the_gap_marker_takes_its_place_in_a_step") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let (worker, probes) = released_worker(&harness, 600, 0);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() >= probes + RELEASE_STEP_PKTS
    }));

    // The old backlog expires while the socket is full, so the next step starts
    // with the marker, and fresh media keeps the release going.
    thread::sleep(Duration::from_millis(1_800));
    let produced_ms = harness.engine.egress_ctx().now_ms();
    for _ in 0..300 {
        harness.ring.push(&ts_chunk(2), produced_ms);
    }
    thread::sleep(Duration::from_millis(300));
    let before = harness.link.sent_len();
    harness.link.set_snd_buf_pkts(0);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() >= before + RELEASE_STEP_PKTS
    }));
    thread::sleep(Duration::from_millis(100));
    harness.shutdown(worker);

    let step = harness.link.sent().split_off(before);
    assert_eq!(step[0].len(), TS_PACKET_LEN, "the marker goes first");
    assert_eq!(step.len(), RELEASE_STEP_PKTS);
}

/// A step with room for a chunk but not for the marker ahead of it has to wait, and
/// the chunk that says the socket is back goes with its marker however full it is.
#[test]
fn a_step_without_room_for_the_gap_marker_waits() {
    if !gst_ready("a_step_without_room_for_the_gap_marker_waits") {
        return;
    }
    let one_left = RELEASE_STEP_PKTS as i32 - 1;
    for gap in [false, true] {
        let harness = Harness::new(true, None, None);
        let worker = harness.worker();
        let now_ms = harness.engine.egress_ctx().now_ms() + 10_000;
        if gap {
            harness.ring.push(&ts_chunk(1), now_ms - 5_000);
        }
        for _ in 0..40 {
            harness.ring.push(&ts_chunk(2), now_ms);
        }
        harness.link.set_snd_buf_pkts(one_left);
        let mut releasing = Releasing::default();
        releasing.note_rtt(5.0);
        assert_eq!(releasing.begin(&worker, now_ms), gap);
        assert_eq!(harness.ring.next_is_discontinuous(), gap);
        assert!(!releasing.must_wait(&worker, now_ms), "the first one goes");

        releasing.spend(TS_PACKET_LEN * 7, PAYLOAD_FULL, gap);
        assert_eq!(releasing.must_wait(&worker, now_ms), gap);
        harness.link.set_snd_buf_pkts(one_left - 1);
        assert!(!releasing.must_wait(&worker, now_ms));
    }
}

#[test]
fn a_release_without_a_new_round_trip_drops_by_the_latency_alone() {
    if !gst_ready("a_release_without_a_new_round_trip_drops_by_the_latency_alone") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let mut worker = harness.worker();
    worker.latency_ms = 500;
    let now_ms = harness.engine.egress_ctx().now_ms() + 10_000;
    harness.ring.push(&ts_chunk(1), now_ms - 600);
    for _ in 0..40 {
        harness.ring.push(&ts_chunk(2), now_ms - 350);
    }
    let mut releasing = Releasing::default();
    releasing.note_rtt(400.0);
    harness.link.broken.store(true, Ordering::Release);
    assert!(releasing.begin(&worker, now_ms));
    assert_eq!(harness.ring.stats().backlog_chunks, 40);
}

/// What a socket didn't take may be replayed on the next one, so a failure ends
/// the release and with it the limit on the age of the media.
#[test]
fn a_failed_send_during_a_release_keeps_the_backlog() {
    if !gst_ready("a_failed_send_during_a_release_keeps_the_backlog") {
        return;
    }
    for partial in [false, true] {
        let harness = Harness::new(true, None, None);
        let mut worker = harness.worker();
        worker.latency_ms = 500;
        // No room yet, so one chunk goes out and the rest waits.
        let (worker, _) = release_to(&harness, worker, 100, SND_BUF_ALARM_PKTS - 1);
        assert!(wait_until(Duration::from_secs(5), || {
            !harness.down.load(Ordering::Acquire)
        }));
        if partial {
            *harness.link.next_acceptance.lock() = Some(TS_PACKET_LEN);
            let link = Arc::downgrade(&harness.link);
            *harness.link.on_send.lock() = Some(Box::new(move || {
                if let Some(link) = link.upgrade() {
                    link.set_up(false);
                }
                true
            }));
        } else {
            harness.link.set_up(false);
        }
        harness.link.set_snd_buf_pkts(0);
        assert!(wait_until(Duration::from_secs(5), || {
            harness.down.load(Ordering::Acquire)
        }));
        harness.link.on_send.lock().take();

        thread::sleep(Duration::from_millis(700));
        let before = harness.link.sent_len();
        harness.link.set_up(true);
        let replayed = wait_until(Duration::from_secs(10), || {
            harness.link.sent_len() >= before + 99
        });
        harness.shutdown(worker);
        assert!(
            replayed,
            "partial {partial}: only {} of the backlog came back",
            harness.link.sent_len() - before
        );
    }
}

/// The path can change during the hold. What the old round trip would give up can
/// still arrive over a faster one.
#[test]
fn a_release_judges_the_backlog_by_the_round_trip_of_now() {
    if !gst_ready("a_release_judges_the_backlog_by_the_round_trip_of_now") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let mut worker = harness.worker();
    worker.latency_ms = 1_000;
    *harness.link.rtt_ms.lock() = 1_400.0;
    harness.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    harness.link.feedback_active.store(true, Ordering::Release);
    harness.link.feedback_moving.store(false, Ordering::Release);
    let worker = thread::spawn(move || egress_loop(worker));
    assert!(wait_until(Duration::from_secs(5), || {
        harness.down.load(Ordering::Acquire)
    }));
    // The probes of the hold take from the backlog too.
    let sent = harness.link.sent_len();
    let produced_ms = harness.engine.egress_ctx().now_ms();
    for _ in 0..40 {
        harness.ring.push(&ts_chunk(1), produced_ms);
    }
    // Too old for 1000 ms less half of 1400 ms, but not for less half of 40 ms.
    thread::sleep(Duration::from_millis(450));
    *harness.link.rtt_ms.lock() = 40.0;
    harness.link.set_snd_buf_pkts(0);
    harness.link.feedback_moving.store(true, Ordering::Release);
    let all = wait_until(Duration::from_secs(3), || {
        harness.link.sent_len() >= sent + 40
    });
    harness.shutdown(worker);
    assert!(all, "sent {}", harness.link.sent_len() - sent);
}

#[test]
fn a_long_release_with_an_unknown_depth_stays_a_release() {
    if !gst_ready("a_long_release_with_an_unknown_depth_stays_a_release") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let mut worker = harness.worker();
    worker.latency_ms = 8_000;
    let (worker, probes) = release_to(&harness, worker, 600, 0);
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() >= probes + RELEASE_STEP_PKTS
    }));
    harness.link.depth_missing.store(true, Ordering::Release);

    // Live media keeps the backlog long, so that sending all of it would show.
    let started = Instant::now();
    let mut last = harness.link.sent_len();
    let mut largest = 0;
    while started.elapsed() < Duration::from_millis(RELEASE_MAX_MS + 500) {
        let now_ms = harness.engine.egress_ctx().now_ms();
        for _ in 0..25 {
            harness.ring.push(&ts_chunk(1), now_ms);
        }
        thread::sleep(Duration::from_millis(100));
        let sent = harness.link.sent_len();
        largest = largest.max(sent - last);
        last = sent;
    }
    harness.shutdown(worker);
    assert!(
        largest <= 100,
        "one chunk every few ms, not {largest} in a tenth of a second"
    );
}

#[test]
fn a_release_at_a_long_latency_goes_on_while_the_socket_drains() {
    if !gst_ready("a_release_at_a_long_latency_goes_on_while_the_socket_drains") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let mut worker = harness.worker();
    worker.latency_ms = 8_000;
    let (worker, probes) = release_to(&harness, worker, 800, 0);
    let started = Instant::now();
    let mut drained = 0;
    while started.elapsed() < Duration::from_millis(RELEASE_MAX_MS + 500) {
        thread::sleep(Duration::from_millis(250));
        harness.link.snd_buf_pkts.fetch_sub(10, Ordering::AcqRel);
        drained += 10;
        // Live media keeps the backlog long.
        let now_ms = harness.engine.egress_ctx().now_ms();
        for _ in 0..40 {
            harness.ring.push(&ts_chunk(1), now_ms);
        }
    }
    let sent = harness.link.sent_len() - probes;
    harness.shutdown(worker);
    assert!(
        sent <= RELEASE_STEP_PKTS + drained + 2,
        "the line carried {drained} and got {sent}"
    );
}

#[test]
fn a_release_ends_even_if_the_socket_never_drains() {
    let release = Release::starting_at(1_000, 2_000);
    assert!(!release.is_over(1_000 + RELEASE_MAX_MS - 1, 100));
    assert!(release.is_over(1_000 + RELEASE_MAX_MS, 100));
    assert!(
        release.is_over(1_001, 7),
        "a short backlog needs no release"
    );
}

#[test]
fn a_release_lasts_for_the_latency_while_the_socket_takes_media() {
    let mut release = Release::starting_at(1_000, 8_000);
    assert!(release.is_over(1_000 + RELEASE_MAX_MS, 100), "stuck");
    release.moved_on(4_900);
    assert!(!release.is_over(4_900 + RELEASE_MAX_MS - 1, 100));
    release.moved_on(8_000);
    assert!(!release.is_over(8_999, 100));
    assert!(release.is_over(9_000, 100), "what the hold kept is gone");
}

#[test]
fn a_release_sizes_its_steps_by_target_round_trip_and_depth() {
    // 6 Mbit/s for 250 ms + 70 ms is 240 000 bytes.
    assert_eq!(
        Release::room_pkts(6_000_000, 70.0, 0, 1),
        240_000 / PAYLOAD_FULL as i64
    );
    assert_eq!(
        Release::room_pkts(6_000_000, 70.0, 200, 1),
        240_000 / PAYLOAD_FULL as i64 - 200
    );
    // A target too low for a whole chunk still gets one into an empty socket.
    assert_eq!(Release::room_pkts(32_000, 5.0, 0, 1), 1);
    assert_eq!(Release::room_pkts(32_000, 5.0, 0, 2), 2);
    assert!(Release::room_pkts(32_000, 5.0, 1, 2) < 2);
    // No round trip measured yet.
    assert_eq!(
        Release::room_pkts(6_000_000, f64::INFINITY, 0, 1),
        187_500 / PAYLOAD_FULL as i64
    );
    assert_eq!(Release::age_limit_ms(2_000, 300.0), 1_850);
    assert_eq!(Release::age_limit_ms(100, 900.0), 0);
}

#[test]
fn a_chunk_that_waited_is_sent_with_its_age() {
    if !gst_ready("a_chunk_that_waited_is_sent_with_its_age") {
        return;
    }
    let harness = Harness::new(true, None, None);
    harness.ring.push(&ts_chunk(1), 0);
    thread::sleep(Duration::from_millis(300));
    let now_ms = harness.engine.egress_ctx().now_ms();
    harness.ring.push(&ts_chunk(2), now_ms);
    let worker = harness.spawn_worker();
    assert!(wait_until(Duration::from_secs(5), || {
        harness.link.sent_len() == 2
    }));
    harness.shutdown(worker);

    let ages = harness.link.ages();
    assert!(
        ages[0] >= Duration::from_millis(300),
        "the first chunk waited: {ages:?}"
    );
    assert!(
        ages[1] < Duration::from_millis(250),
        "the second one didn't: {ages:?}"
    );
}

#[test]
fn a_probe_of_a_held_socket_carries_its_age() {
    if !gst_ready("a_probe_of_a_held_socket_carries_its_age") {
        return;
    }
    let harness = Harness::new(true, None, None);
    // Deep and silent: the detector holds the socket, so only probes go out.
    harness.link.set_snd_buf_pkts(SND_BUF_ALARM_PKTS + 64);
    harness.link.feedback_active.store(true, Ordering::Release);
    harness.link.feedback_moving.store(false, Ordering::Release);
    let worker = harness.spawn_worker();
    assert!(wait_until(Duration::from_secs(5), || {
        harness.down.load(Ordering::Acquire)
    }));
    let produced_ms = harness.engine.egress_ctx().now_ms();
    harness.ring.push(&ts_chunk(1), produced_ms);
    harness.ring.push(&ts_chunk(2), produced_ms);
    assert!(wait_until(Duration::from_secs(2), || {
        harness.link.sent_len() == 2
    }));
    assert!(harness.down.load(Ordering::Acquire), "still held");
    harness.shutdown(worker);

    let ages = harness.link.ages();
    assert!(
        ages[1] >= Duration::from_millis(200),
        "the second probe waited for its turn: {ages:?}"
    );
}

#[test]
fn repeated_rapid_reconnect_settles_without_leaking_state() {
    if !gst_ready("repeated_rapid_reconnect_settles_without_leaking_state") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let worker = harness.spawn_worker();
    for round in 0..12u8 {
        harness.link.set_up(false);
        harness.ring.push(&ts_chunk(round), 0);
        harness.reconnect_request.store(true, Ordering::Release);
        thread::sleep(Duration::from_millis(10));
        harness.link.set_up(true);
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        wait_until(Duration::from_secs(20), || {
            harness.ring.stats().backlog_chunks == 0
        }),
        "every flap drains, leaving no permanent backlog: {:?}",
        harness.ring.stats()
    );
    assert!(
        harness.ring.stats().bytes <= harness.ring.capacity_bytes(),
        "and the ring never grew past its budget"
    );
    assert!(
        !harness.terminal.load(Ordering::Acquire),
        "transient flapping never escalates to terminal"
    );
    harness.shutdown(worker);
}

#[test]
fn a_producer_faster_than_the_drain_plateaus_instead_of_growing() {
    if !gst_ready("a_producer_faster_than_the_drain_plateaus_instead_of_growing") {
        return;
    }
    // §7.1: ONE bounded deque is the ONLY buffer, so unbounded producer pressure
    // against a dead link is a memory PLATEAU, not a leak.
    let harness = Harness::new(false, None, None);
    let worker = harness.spawn_worker();
    let capacity = harness.ring.capacity_bytes();

    let mut samples = Vec::new();
    for round in 0..20u8 {
        for i in 0..500u32 {
            harness
                .ring
                .push(&ts_chunk((i % 251) as u8), u64::from(round));
        }
        let stats = harness.ring.stats();
        assert!(
            stats.bytes <= capacity,
            "round {round}: {} > {capacity}",
            stats.bytes
        );
        samples.push(stats.bytes);
    }
    let last = *samples.last().expect("samples");
    let midpoint = samples[samples.len() / 2];
    assert!(
        last <= capacity && midpoint <= capacity,
        "memory plateaus at the declared bound"
    );
    assert!(
        harness.ring.stats().dropped_unsent > 0,
        "the plateau is achieved by dropping, and it is counted honestly"
    );
    harness.shutdown(worker);
}

#[test]
fn skip_to_live_races_a_concurrent_append_without_corrupting_the_ring() {
    // §6.5: skip-to-live is a single atomic operation on the deque. There is no
    // intermediate state in which it is half-cleared or the flag is set without
    // the clear having happened.
    let ring = Arc::new(CatchUpRing::new(50, 1 << 20));
    let stop = Arc::new(AtomicBool::new(false));

    let producer = {
        let ring = Arc::clone(&ring);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut now = 0u64;
            while !stop.load(Ordering::Acquire) {
                ring.push(&ts_chunk((now % 251) as u8), now);
                now += 1;
            }
            now
        })
    };
    let skipper = {
        let ring = Arc::clone(&ring);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut skips = 0u64;
            let mut now = 0u64;
            while !stop.load(Ordering::Acquire) {
                now += 200;
                if ring.skip_to_live(now) {
                    skips += 1;
                }
                let stats = ring.stats();
                assert!(
                    stats.bytes <= ring.capacity_bytes(),
                    "the byte count stays coherent across the race"
                );
            }
            skips
        })
    };

    thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::Release);
    let produced = producer.join().expect("producer");
    let skips = skipper.join().expect("skipper");
    assert!(produced > 0, "the producer really ran");
    assert!(skips > 0, "and skip-to-live really fired during it");

    let stats = ring.stats();
    assert!(stats.bytes <= ring.capacity_bytes());
    assert!(stats.retained_chunks <= produced as usize);
}

#[test]
fn a_concurrent_consumer_and_producer_keep_the_ring_invariant() {
    let ring = Arc::new(CatchUpRing::new(4_000, 64 * 1024));
    let stop = Arc::new(AtomicBool::new(false));
    let delivered = Arc::new(AtomicUsize::new(0));

    let consumer = {
        let ring = Arc::clone(&ring);
        let stop = Arc::clone(&stop);
        let delivered = Arc::clone(&delivered);
        thread::spawn(move || {
            let mut buf = Vec::new();
            let mut marks = 0usize;
            while !stop.load(Ordering::Acquire) {
                if let Some(pending) = ring.next_unsent(&mut buf, Duration::from_millis(5)) {
                    if pending.discontinuous {
                        marks += 1;
                    }
                    ring.commit_sent(pending.seq);
                    delivered.fetch_add(1, Ordering::Relaxed);
                }
            }
            marks
        })
    };

    for i in 0..40_000u32 {
        ring.push(&ts_chunk((i % 251) as u8), u64::from(i / 1_000));
    }
    thread::sleep(Duration::from_millis(50));
    stop.store(true, Ordering::Release);
    ring.close();
    let marks = consumer.join().expect("consumer");

    let stats = ring.stats();
    assert!(stats.bytes <= ring.capacity_bytes(), "invariant held");
    assert!(
        delivered.load(Ordering::Relaxed) > 0,
        "work really happened"
    );
    assert!(
        marks as u64 <= stats.dropped_unsent.max(1),
        "a mark is never invented without a discard behind it"
    );
}

#[test]
fn a_replayed_chunk_carries_the_discontinuity_on_the_wire() {
    if !gst_ready("a_replayed_chunk_carries_the_discontinuity_on_the_wire") {
        return;
    }
    let harness = Harness::new(true, None, None);
    let worker = harness.spawn_worker();
    harness.ring.push(&ts_chunk(1), 0);
    assert!(
        wait_until(Duration::from_secs(3), || harness.link.sent_len() == 1),
        "the first chunk went out clean"
    );
    assert_eq!(harness.link.sent()[0], ts_chunk(1), "unmarked live bytes");

    // Wait for commit, not just the transport callback, before rewinding.
    let caught_up = || harness.ring.stats().backlog_chunks == 0;
    assert!(wait_until(Duration::from_secs(3), caught_up));
    harness.ring.rewind(1);
    let replayed_all = wait_until(Duration::from_secs(3), caught_up);
    harness.shutdown(worker);
    assert!(replayed_all);
    let replayed = harness.link.sent();
    assert_eq!(replayed.len(), 3, "live, marker, replay");
    assert_eq!(replayed[1].len(), TS_PACKET_LEN);
    assert_eq!(
        &replayed[1][..6],
        &[0x47, 0, 0x21, 0x20, 183, TS_DISCONTINUITY_BIT]
    );
    assert_eq!(replayed[2], ts_chunk(1));
    assert_eq!(harness.ring.stats().bytes, PAYLOAD_FULL as u64);
}

#[test]
fn the_ring_is_not_aged_out_while_the_disk_tier_absorbs_behind_it() {
    if !gst_ready("the_ring_is_not_aged_out_while_the_disk_tier_absorbs_behind_it") {
        return;
    }
    // A disk spool engaged behind the ring changes what the ring IS: a hand-off
    // queue to a deeper tier, not the last line. Ageing it out there would discard
    // exactly the media the operator opted into keeping — and the reconnect's
    // blocking connect attempt is precisely when a backlog builds up.
    let dir = temp_dir("no-skip-while-spooling");
    let spool = Arc::new(open_spool(dir.clone(), 8 << 20));
    let harness = Harness::new(false, Some(Arc::clone(&spool)), None);
    let worker = harness.spawn_worker();

    // Chunks produced "long ago" — well past the ring's window.
    for i in 0..60u8 {
        harness.ring.push(&ts_chunk(i), 0);
    }
    assert!(
        wait_until(Duration::from_secs(5), || spool.spooled_bytes() > 0),
        "the disk tier engaged"
    );
    assert!(
        wait_until(Duration::from_secs(5), || harness
            .ring
            .stats()
            .backlog_chunks
            == 0),
        "the ring is emptied onto the spool's tail, not left to age: {:?}",
        harness.ring.stats()
    );
    assert_eq!(
        harness.ring.stats().skip_to_live,
        0,
        "skip-to-live must not fire while a deeper tier is absorbing"
    );
    harness.shutdown(worker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_ram_only_outage_does_abandon_a_backlog_older_than_the_window() {
    if !gst_ready("a_ram_only_outage_does_abandon_a_backlog_older_than_the_window") {
        return;
    }
    // The other half of the same rule: with NO deeper tier the ring is the last
    // line, so §6.5 applies and a backlog it can never repay is abandoned.
    let harness = Harness::new(false, None, None);
    let worker = harness.spawn_worker();
    for i in 0..60u8 {
        harness.ring.push(&ts_chunk(i), 0);
    }
    assert!(
        wait_until(Duration::from_secs(10), || harness
            .ring
            .stats()
            .skip_to_live
            > 0),
        "an aged RAM-only backlog is abandoned: {:?}",
        harness.ring.stats()
    );
    harness.shutdown(worker);
}

// --------------------------------------------------------------------------
// §10.2 — the disk spool stays opt-in, behind the ring
// --------------------------------------------------------------------------

#[test]
fn the_disk_spool_is_off_by_default_and_the_ring_is_the_first_line() {
    let cfg = Config::default();
    assert!(
        !cfg.spool.enabled,
        "ADR-0009 §10.2: `spool.enabled` stays false"
    );
    let engine = Engine::new(cfg, HardwareKind::Generic);
    assert!(
        engine.build_spool().expect("build_spool").is_none(),
        "no disk tier by default — survivability comes from the RAM ring alone"
    );
}

#[test]
fn live_ceiling_raise_preserves_the_full_catch_up_window() {
    gst::init().unwrap();
    let h = Harness::new(true, None, None);
    let worker = h.worker();
    let ring = &worker.handles.ring;
    // Keep an unsent record in the original queue across the change.
    ring.push(&ts_chunk(7), 0);
    h.engine
        .set_bitrate_impl(&cerastream_ipc::messages::SetBitrateParams {
            max_bitrate: 12_000,
        })
        .unwrap();
    // 1.8 s at 12 Mbit/s exceeds the allocation made at 6 Mbit/s.
    for i in 0..2_051 {
        ring.push(&ts_chunk(14), 1 + i * 1_316 * 8 / 12_000);
    }
    assert_eq!(ring.stats().dropped_unsent, 0);
    assert_eq!(ring.capacity_bytes(), window_bytes(2_000, 12_000_000));
    let mut buf = Vec::new();
    let first = ring.next_unsent(&mut buf, Duration::ZERO).unwrap();
    assert_eq!(buf, ts_chunk(7));
    assert!(!first.discontinuous);
}

#[tokio::test]
async fn a_higher_encoder_target_never_precedes_its_recovery_budget() {
    use cerastream_ipc::messages::{ReloadBitrate, ReloadConfigParams};

    gst::init().unwrap();
    let h = Harness::new(true, None, None);
    let (encoder, property) = {
        let inner = h.engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        (session.encoder.clone().unwrap(), session.bitrate_property)
    };
    let ring = h.ring.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let notify = encoder.connect_notify(Some(property), move |_, _| {
        ring.push(&ts_chunk(7), 0);
        ring.commit_sent(0);
        tx.send(ring.capacity_bytes()).unwrap();
    });
    h.engine
        .reload_config_impl(ReloadConfigParams {
            bitrate: Some(ReloadBitrate {
                min_bitrate: Some(12_000),
                max_bitrate: Some(12_000),
                balancer: None,
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    encoder.disconnect(notify);
    assert_eq!(rx.try_recv().unwrap(), window_bytes(2_000, 12_000_000));
    h.engine
        .reload_config_impl(ReloadConfigParams {
            bitrate: Some(ReloadBitrate {
                min_bitrate: Some(500),
                max_bitrate: Some(4_000),
                balancer: None,
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(h.ring.rewind_bitrate_bps(), 12_000_000);
}
