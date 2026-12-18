use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use cerastream_core::config::Config;
use cerastream_core::liveness::{FrameLiveness, DEFAULT_STALL_MS};
use cerastream_hal::HardwareKind;
use cerastream_ipc::messages::StreamState;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};

use super::{
    egress_chunk, mark_chunk_discontinuous, streaming_status, Engine, NetworkCodecCell, Session,
};
use crate::spool::{DiskSpool, DrainStep, FreeSpaceProbe, SpoolBudget, SEGMENT_BYTES};

const TS_PACKET_LEN: usize = 188;
const TS_DISCONTINUITY_BIT: u8 = 0x80;

/// Turn the supervision loop until the reconnect episode closes.
///
/// `reconnect_tick` runs AT MOST ONE connect attempt per call and carries the
/// backoff as a deadline rather than sleeping it, so a test has to pump it the
/// way `run` does instead of expecting a single call to finish the episode.
fn pump_reconnect(engine: &Engine) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        engine.reconnect_tick();
        let settled = engine
            .inner
            .lock()
            .session
            .as_ref()
            .is_none_or(|s| !s.reconnect.is_active());
        if settled {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "reconnect episode did not settle within 10s"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A transport whose link can be toggled up/down mid-test: while down, `send`
/// and `start` fail (every link is down); while up, `send` records the payload
/// and `start` succeeds (the reconnect lands).
struct LinkTransport {
    up: AtomicBool,
    sent: Mutex<Vec<Vec<u8>>>,
    starts: AtomicUsize,
    stops: AtomicUsize,
}

impl LinkTransport {
    fn new(up: bool) -> Self {
        Self {
            up: AtomicBool::new(up),
            sent: Mutex::new(Vec::new()),
            starts: AtomicUsize::new(0),
            stops: AtomicUsize::new(0),
        }
    }
    fn set_up(&self, up: bool) {
        self.up.store(up, Ordering::Release);
    }
    fn sent(&self) -> Vec<Vec<u8>> {
        self.sent.lock().clone()
    }
}

impl Transport for LinkTransport {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        if self.up.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(TransportError::Connect(-1))
        }
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        if self.up.load(Ordering::Acquire) {
            self.sent.lock().push(payload.to_vec());
            Ok(payload.len())
        } else {
            Err(TransportError::Send(-1))
        }
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Err(TransportError::NotConnected)
    }
    fn stop(&self) {
        self.stops.fetch_add(1, Ordering::SeqCst);
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "cerastream-task31-{tag}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn fixed_free(bytes: u64) -> FreeSpaceProbe {
    Arc::new(move |_: &Path| Ok(bytes))
}

fn settable_free(bytes: u64) -> (FreeSpaceProbe, Arc<AtomicU64>) {
    let cell = Arc::new(AtomicU64::new(bytes));
    let probe_cell = Arc::clone(&cell);
    let probe: FreeSpaceProbe = Arc::new(move |_: &Path| Ok(probe_cell.load(Ordering::Relaxed)));
    (probe, cell)
}

fn open_spool(dir: PathBuf, max_bytes: u64, reserve: u64, free: u64) -> DiskSpool {
    DiskSpool::with_free_space_probe(
        dir,
        SpoolBudget {
            max_bytes,
            data_reserve_bytes: reserve,
        },
        fixed_free(free),
    )
    .expect("open spool")
}

/// One MPEG-TS chunk of 7 packets (mpegtsmux `alignment=7`, 1316 bytes), each
/// packet a valid sync-byte, payload-only packet so the discontinuity rewrite
/// has a real first packet to edit.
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

/// Replay a spool to a transport exactly as `Engine::drain_tick` does — mark
/// the first packet discontinuous, FIFO-send the rest — but unbounded.
fn drain_to(spool: &DiskSpool, transport: &dyn Transport) {
    let mut first = true;
    while let DrainStep::Chunk(mut chunk) = spool.drain_next().expect("drain read") {
        if first {
            mark_chunk_discontinuous(&mut chunk);
            first = false;
        }
        if transport.send(&chunk).is_err() {
            break;
        }
    }
}

// Scenario 1: uplink loss → ring grows → reconnect → FIFO drain → live resume,
// bytes bounded, no watchdog false-kill (the appsink keeps returning Ok).
#[test]
fn uplink_loss_buffers_then_drains_fifo_and_resumes_live() {
    let dir = temp_dir("uplink-loss");
    let spool = open_spool(dir.clone(), 1 << 20, 0, 1 << 30);
    let transport = LinkTransport::new(false);
    let rr = AtomicBool::new(false);

    let chunks: Vec<Vec<u8>> = (0..50u8).map(ts_chunk).collect();
    for c in &chunks {
        assert!(
            egress_chunk(c, Duration::ZERO, &transport, Some(&spool), &rr).disposed(),
            "the pipeline stays alive (Ok) while every link is down"
        );
    }
    assert!(
        spool.is_engaged(),
        "the first send failure engaged the ring (all-links-down detection)"
    );
    assert!(rr.load(Ordering::Acquire), "a reconnect was requested");
    assert!(transport.sent().is_empty(), "nothing egressed while down");
    let buffered = spool.spooled_bytes();
    assert!(
        buffered > 0 && buffered <= (1 << 20) + SEGMENT_BYTES,
        "the ring grew but stayed within the effective budget: {buffered}"
    );

    transport.set_up(true);
    drain_to(&spool, &transport);

    assert!(!spool.is_engaged(), "the ring caught up → back to live");
    let sent = transport.sent();
    assert_eq!(
        sent.len(),
        50,
        "every buffered chunk replayed in FIFO order"
    );
    assert_eq!(
        sent[0][3] & 0x30,
        0x30,
        "first replayed packet gained adaptation"
    );
    assert_eq!(
        sent[0][5] & TS_DISCONTINUITY_BIT,
        TS_DISCONTINUITY_BIT,
        "only the first replayed packet is marked discontinuous"
    );
    for (i, (got, want)) in sent.iter().zip(chunks.iter()).enumerate().skip(1) {
        assert_eq!(got, want, "chunk {i} replayed byte-for-byte, in order");
    }

    assert!(
        egress_chunk(&chunks[0], Duration::ZERO, &transport, Some(&spool), &rr).disposed(),
        "post-drain egress is live again"
    );
    assert_eq!(
        transport.sent().len(),
        51,
        "the new chunk went straight to the transport"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// Scenario 2: full spool — far more than the budget → oldest dropped, the
// producer returns immediately (never blocks), total bytes stay within budget.
#[test]
fn full_spool_drops_oldest_and_producer_never_blocks() {
    let dir = temp_dir("full-spool");
    let budget = 20_000u64;
    let spool = open_spool(dir.clone(), budget, 0, 1 << 30);
    let transport = LinkTransport::new(false);
    let rr = AtomicBool::new(false);

    let n = 200u32;
    let start = Instant::now();
    for i in 0..n {
        let chunk = vec![(i & 0xff) as u8; 1024];
        assert!(
            egress_chunk(&chunk, Duration::ZERO, &transport, Some(&spool), &rr).disposed(),
            "the producer returns immediately under overflow (never blocks)"
        );
    }
    let per = start.elapsed() / n;
    assert!(
        per < Duration::from_millis(50),
        "drop-oldest must never block the producer: {per:?}/chunk"
    );
    assert!(spool.is_engaged());
    let total = spool.spooled_bytes();
    assert!(
        total <= budget + SEGMENT_BYTES,
        "drop-oldest keeps total within the budget: {total} > {budget}"
    );

    transport.set_up(true);
    drain_to(&spool, &transport);
    let got = transport.sent().len();
    assert!(
        got > 0 && got < n as usize,
        "the oldest segments were evicted (got {got}, produced {n})"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// Scenario 3: the shipped defaults (1 GiB ring + 512 MiB reserve) against the
// 2 GiB /data floor provably cannot fill the partition.
#[test]
fn default_budget_and_reserve_cannot_fill_data() {
    let cfg = Config::default();
    let max_bytes = cfg.spool.max_bytes;
    let reserve = cfg.spool.data_reserve_bytes;
    assert_eq!(max_bytes, 1_073_741_824, "SPOOL_MAX_BYTES default = 1 GiB");
    assert_eq!(
        reserve, 536_870_912,
        "SPOOL_DATA_RESERVE_BYTES default = 512 MiB"
    );

    let data_floor: u64 = 2048 * 1024 * 1024;
    let dir = temp_dir("cannot-fill");
    let spool = open_spool(dir.clone(), max_bytes, reserve, data_floor);

    assert_eq!(
        spool.effective_budget(),
        max_bytes,
        "min(1 GiB, 2 GiB − 512 MiB) = 1 GiB"
    );
    assert!(
        spool.effective_budget() + reserve <= data_floor,
        "a full 1 GiB ring + 512 MiB reserve fits inside the 2 GiB /data floor"
    );
    assert!(
        data_floor - spool.effective_budget() >= reserve,
        "the reserve floor is always preserved"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// Scenario 4: low-space — free(/data) < reserve → incoming dropped (ring does
// not grow), the producer still never blocks, and the backlog keeps draining.
#[test]
fn low_space_drops_incoming_producer_never_blocks_drain_continues() {
    let dir = temp_dir("low-space");
    let (probe, free) = settable_free(1 << 20);
    let spool = DiskSpool::with_free_space_probe(
        dir.clone(),
        SpoolBudget {
            max_bytes: 1 << 20,
            data_reserve_bytes: 4096,
        },
        probe,
    )
    .expect("open spool");
    let transport = LinkTransport::new(false);
    let rr = AtomicBool::new(false);

    for _ in 0..5 {
        assert!(egress_chunk(
            &vec![1u8; 256],
            Duration::ZERO,
            &transport,
            Some(&spool),
            &rr
        )
        .disposed());
    }
    let staged = spool.spooled_bytes();
    assert!(staged > 0);

    free.store(1000, Ordering::Relaxed);
    assert_eq!(spool.effective_budget(), 0, "free < reserve ⇒ budget 0");

    let start = Instant::now();
    for _ in 0..5 {
        assert!(
            egress_chunk(
                &vec![9u8; 256],
                Duration::ZERO,
                &transport,
                Some(&spool),
                &rr
            )
            .disposed(),
            "the producer never blocks on low-space (drops incoming)"
        );
    }
    assert!(start.elapsed() < Duration::from_millis(50));
    assert_eq!(
        spool.spooled_bytes(),
        staged,
        "low-space drops incoming — the ring does not grow"
    );

    transport.set_up(true);
    drain_to(&spool, &transport);
    assert_eq!(
        transport.sent().len(),
        5,
        "the chunks buffered before low-space still drained"
    );
    assert!(!spool.is_engaged());
    let _ = std::fs::remove_dir_all(&dir);
}

// Watchdog distinction. The appsink keeps flowing while every link is down (the
// chunk is disposed of, so the pipeline never dies), but under ADR-0009 §7 that
// is NOT by itself a frame-liveness tick: only a real successful `transport.send`
// records one. Frames arriving keep the watchdog alive; a true frame stall — or a
// link that never comes back — lets liveness lapse and withholds the ping.
#[test]
fn buffering_keeps_watchdog_alive_only_encode_death_withholds() {
    let dir = temp_dir("watchdog");
    let spool = open_spool(dir.clone(), 1 << 20, 0, 1 << 30);
    let transport = LinkTransport::new(false);
    let rr = AtomicBool::new(false);
    let liveness = FrameLiveness::new(DEFAULT_STALL_MS, 0);

    for i in 0..20u64 {
        assert!(
            egress_chunk(
                &ts_chunk(i as u8),
                Duration::ZERO,
                &transport,
                Some(&spool),
                &rr
            )
            .disposed(),
            "buffering keeps the appsink flowing (Ok)"
        );
        liveness.record((i + 1) * 100);
    }
    assert!(
        liveness.advancing_at(20 * 100 + 10),
        "watchdog stays healthy while merely buffering"
    );
    assert!(
        !liveness.advancing_at(20 * 100 + DEFAULT_STALL_MS + 1),
        "a true encode stall (no frames) does withhold the ping"
    );

    // ADR-0009 §9.1: retention on its own must never pet the watchdog. Twenty more
    // chunks absorbed by the ring with NOTHING delivered leave the counter where it
    // was, so the stall window keeps running — this is the zombie's fuel line cut.
    let retained_before = liveness.count();
    for i in 20..40u64 {
        assert!(
            egress_chunk(
                &ts_chunk(i as u8),
                Duration::ZERO,
                &transport,
                Some(&spool),
                &rr
            )
            .disposed(),
            "buffering keeps the appsink flowing (Ok)"
        );
    }
    assert_eq!(
        liveness.count(),
        retained_before,
        "buffered-but-undelivered bytes are not liveness"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// Engine wiring: reconnect_tick opens the drain session, drain_tick replays
// the ring FIFO and disengages, the engine returns to live.
#[test]
fn engine_reconnect_then_drain_tick_replays_and_resumes() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP engine_reconnect_then_drain_tick_replays_and_resumes: gst init failed");
        return;
    }
    let dir = temp_dir("engine-wiring");
    let spool = Arc::new(open_spool(dir.clone(), 1 << 20, 0, 1 << 30));
    spool.set_engaged(true);
    let chunks: Vec<Vec<u8>> = (0..10u8).map(ts_chunk).collect();
    for c in &chunks {
        spool.write_chunk(c).expect("buffer chunk");
    }

    let link = Arc::new(LinkTransport::new(true));
    let transport: Arc<dyn Transport> = link.clone();
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let mut session = Session::fake(transport);
    session.spool = Some(Arc::clone(&spool));
    session.reconnect_request.store(true, Ordering::Release);
    {
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }

    pump_reconnect(&engine);
    assert!(
        engine
            .inner
            .lock()
            .session
            .as_ref()
            .is_some_and(|s| s.draining),
        "a successful reconnect with a buffered ring opens a drain session"
    );

    for _ in 0..100 {
        engine.drain_tick();
        let still = engine
            .inner
            .lock()
            .session
            .as_ref()
            .is_some_and(|s| s.draining);
        if !still {
            break;
        }
    }

    assert!(
        !spool.is_engaged(),
        "drain_tick caught up → spool back to live"
    );
    let sent = link.sent();
    assert_eq!(sent.len(), 10, "the whole ring replayed via drain_tick");
    assert_eq!(
        sent[0][5] & TS_DISCONTINUITY_BIT,
        TS_DISCONTINUITY_BIT,
        "drain_tick marked the first replayed packet discontinuous"
    );
    assert_eq!(
        sent[9], chunks[9],
        "later replayed packets are byte-identical"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// Task 32: buffering_tick emits a buffering Status when the ring engages
// (buffering starts) and a recovery Status when it drains, and rate-limits a
// steady-state tick (no edge → no event).
#[tokio::test]
async fn buffering_tick_publishes_engage_then_recovery_status() {
    use cerastream_ipc::events::Event;
    use cerastream_ipc::EventBus;

    if gstreamer::init().is_err() {
        eprintln!("SKIP buffering_tick_publishes_engage_then_recovery_status: gst init failed");
        return;
    }
    let dir = temp_dir("buffering-tick");
    let spool = Arc::new(open_spool(dir.clone(), 1 << 20, 0, 1 << 30));
    spool.set_engaged(true);
    spool.write_chunk(&ts_chunk(0)).expect("buffer one chunk");

    let transport: Arc<dyn Transport> = Arc::new(LinkTransport::new(true));
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    engine.set_bus(bus);

    let mut session = Session::fake(transport);
    session.spool = Some(Arc::clone(&spool));
    {
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }

    // Buffering starts: the engaged ring yields buffering=true + spooled bytes.
    engine.buffering_tick();
    let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("a buffering status within 2s")
        .expect("event channel open");
    match &env.params {
        Event::Status {
            buffering,
            spooled_bytes,
            streaming,
            ..
        } => {
            assert_eq!(*buffering, Some(true), "engage edge → buffering=true");
            assert!(
                spooled_bytes.unwrap() > 0,
                "engage status carries spooled bytes"
            );
            assert!(*streaming);
        }
        other => panic!("expected a buffering Status, got {other:?}"),
    }

    // Steady state (still engaged, no new edge) is rate-limited: no event.
    engine.buffering_tick();
    assert!(
        rx.try_recv().is_err(),
        "steady buffering must not spam the bus"
    );

    // Recovery: the ring drains and disengages → buffering=false.
    while spool.read_chunk().expect("drain ring").is_some() {}
    spool.set_engaged(false);
    engine.buffering_tick();
    let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("a recovery status within 2s")
        .expect("event channel open");
    match &env.params {
        Event::Status { buffering, .. } => {
            assert_eq!(*buffering, Some(false), "disengage edge → buffering=false");
        }
        other => panic!("expected a recovery Status, got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// Todo 10: a session-bearing streaming Status reports the RESOLVED encode
// (codec/res/fps + transcode decoder) and its active input; the NEXT status
// frame after a switch-input reports the new active input.
#[tokio::test]
async fn streaming_status_reports_resolved_active_encode_and_follows_switch() {
    use cerastream_ipc::events::Event;
    use cerastream_ipc::EventBus;

    if gstreamer::init().is_err() {
        eprintln!("SKIP streaming_status_reports_resolved_active_encode: gst init failed");
        return;
    }
    let dir = temp_dir("active-encode-status");
    let spool = Arc::new(open_spool(dir.clone(), 1 << 20, 0, 1 << 30));
    spool.set_engaged(true);
    for i in 0..4u8 {
        spool.write_chunk(&ts_chunk(i)).expect("buffer chunk");
    }

    let transport: Arc<dyn Transport> = Arc::new(LinkTransport::new(true));
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    engine.set_bus(bus);

    let mut session = Session::fake(transport);
    session.spool = Some(Arc::clone(&spool));
    session.reconnect_request.store(true, Ordering::Release);
    session.encode_codec = "h264".to_string();
    session.encode_resolution = "1920x1080".to_string();
    session.encode_framerate = 29.97;
    session.encode_decoder = Some("mppvideodec".to_string());
    session.active = "a".to_string();
    {
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }

    pump_reconnect(&engine);
    assert!(
        rx.try_recv().is_err(),
        "ADR-0009 §9.3: a connected socket alone publishes no resume"
    );
    // The replay is what delivers bytes, so the replay is what announces the
    // resume. Drain until the ring catches up and the status lands.
    for _ in 0..100 {
        engine.drain_tick();
        let still = engine
            .inner
            .lock()
            .session
            .as_ref()
            .is_some_and(|s| s.draining);
        if !still {
            break;
        }
    }
    let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("a streaming status within 2s")
        .expect("event channel open");
    match &env.params {
        Event::Status {
            streaming,
            active_encode,
            ..
        } => {
            assert!(*streaming);
            let ae = active_encode
                .as_ref()
                .expect("a session-bearing status carries active_encode");
            assert_eq!(ae.codec, "h264", "resolved codec, not the request");
            assert_eq!(ae.resolution, "1920x1080");
            assert!((ae.framerate - 29.97).abs() < f64::EPSILON);
            assert_eq!(
                ae.decoder.as_deref(),
                Some("mppvideodec"),
                "a transcoding session reports its decode element"
            );
            assert_eq!(ae.active_input.as_deref(), Some("a"));
        }
        other => panic!("expected a streaming Status, got {other:?}"),
    }

    {
        let mut inner = engine.inner.lock();
        inner.session.as_mut().unwrap().active = "b".to_string();
    }
    // Re-arm a second replay so there is a NEXT status frame to inspect.
    spool.set_engaged(true);
    for i in 4..8u8 {
        spool.write_chunk(&ts_chunk(i)).expect("buffer chunk");
    }
    {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.draining = true;
        session.drain_first_packet = true;
    }
    let mut switched = None;
    for _ in 0..100 {
        engine.drain_tick();
        while let Ok(env) = rx.try_recv() {
            if let Event::Status {
                active_encode: Some(ae),
                ..
            } = &env.params
            {
                switched = Some(ae.clone());
            }
        }
        let still = engine
            .inner
            .lock()
            .session
            .as_ref()
            .is_some_and(|s| s.draining);
        if !still {
            break;
        }
    }
    let ae = switched.expect("a streaming status after the switch");
    assert_eq!(
        ae.active_input.as_deref(),
        Some("b"),
        "the next status frame follows the switch-input"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// Todo 10: a bare status with no active session (the terminal Idle after stop)
// never reports encode state — active_encode stays None.
#[tokio::test]
async fn idle_status_after_stop_carries_no_active_encode() {
    use cerastream_ipc::engine::EngineControl;
    use cerastream_ipc::events::Event;
    use cerastream_ipc::EventBus;

    if gstreamer::init().is_err() {
        eprintln!("SKIP idle_status_after_stop_carries_no_active_encode: gst init failed");
        return;
    }
    let transport: Arc<dyn Transport> = Arc::new(LinkTransport::new(true));
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    engine.set_bus(bus);

    let mut session = Session::fake(transport);
    session.encode_decoder = Some("mppvideodec".to_string());
    {
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }

    engine.stop(None).await.expect("stop succeeds");

    let mut saw_idle = false;
    while let Ok(env) = rx.try_recv() {
        if let Event::Status {
            state,
            streaming,
            active_encode,
            ..
        } = &env.params
        {
            if *state == StreamState::Idle {
                saw_idle = true;
                assert!(!*streaming);
                assert!(
                    active_encode.is_none(),
                    "an idle status must not carry active_encode"
                );
            }
        }
    }
    assert!(saw_idle, "stop() publishes a terminal Idle status");
}

// T3: a network session's incoming codec resolves AFTER the initial streaming
// status. The resolver records it into the shared session slot and publishes
// exactly ONE fresh status carrying it — self-repairing the late-resolution gap.
#[test]
fn network_input_codec_late_resolution_publishes_once_and_self_repairs() {
    use cerastream_ipc::events::Event;
    use cerastream_ipc::EventBus;

    if gstreamer::init().is_err() {
        eprintln!("SKIP network_input_codec_late_resolution: gst init failed");
        return;
    }

    let bus = EventBus::new();
    let mut rx = bus.subscribe();

    let mut session = Session::fake(Arc::new(LinkTransport::new(true)));
    session.encode_codec = "h265".to_string();
    session.active = "srt".to_string();
    let slot = Arc::clone(&session.input_codec);

    let initial = session.active_encode();
    assert!(
        initial.input_codec.is_none(),
        "initial status has no input_codec before the caps resolve"
    );
    bus.publish(streaming_status(
        Some(session.active.clone()),
        "srt".to_string(),
        initial,
        session.preview_encoder_realized(),
    ));
    let first = rx.try_recv().expect("initial status published");
    match &first.params {
        Event::Status { active_encode, .. } => assert!(
            active_encode.as_ref().unwrap().input_codec.is_none(),
            "the initial status must omit input_codec"
        ),
        other => panic!("expected a status, got {other:?}"),
    }

    let cell = NetworkCodecCell::new(
        Arc::clone(&slot),
        Some(bus),
        Some("srt".to_string()),
        "srt".to_string(),
        session.active_encode(),
        session.preview_encoder_realized(),
    );
    cell.resolve("h264".to_string());

    let mut repairs = Vec::new();
    while let Ok(env) = rx.try_recv() {
        if let Event::Status {
            active_encode: Some(ae),
            ..
        } = &env.params
        {
            repairs.push(ae.clone());
        }
    }
    assert_eq!(repairs.len(), 1, "exactly one self-repair status publish");
    assert_eq!(repairs[0].input_codec.as_deref(), Some("h264"));

    assert_eq!(
        session.active_encode().input_codec.as_deref(),
        Some("h264"),
        "the session slot now reports the resolved incoming codec"
    );

    cell.resolve("h265".to_string());
    assert!(
        rx.try_recv().is_err(),
        "a second resolution must not publish again"
    );
    assert_eq!(slot.lock().clone(), Some("h264".to_string()));
}

// T3 QA-failure guard: a raw (v4l2) capture leaves input_codec absent and
// installs no network resolver, so no self-repair status is ever published.
#[test]
fn raw_capture_reports_no_input_codec_and_no_extra_publish() {
    use cerastream_ipc::events::Event;
    use cerastream_ipc::EventBus;

    if gstreamer::init().is_err() {
        eprintln!("SKIP raw_capture_reports_no_input_codec: gst init failed");
        return;
    }

    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    engine.set_bus(bus);

    let session = Session::fake(Arc::new(LinkTransport::new(true)));
    assert!(
        session.active_encode().input_codec.is_none(),
        "a raw capture must not report an input_codec"
    );
    session.reconnect_request.store(true, Ordering::Release);
    {
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }

    pump_reconnect(&engine);
    assert!(
        rx.try_recv().is_err(),
        "ADR-0009 §9.3: the reconnect itself publishes nothing"
    );
    // Emit one real session status frame so the raw-capture assertion still has a
    // status to inspect — the reconnect no longer produces one (ADR-0009 §9.3).
    let status = {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().expect("session");
        streaming_status(
            Some(session.active.clone()),
            session.active_profile.clone(),
            session.active_encode(),
            session.preview_encoder_realized(),
        )
    };
    engine.publish(status);

    let mut statuses = 0;
    while let Ok(env) = rx.try_recv() {
        if let Event::Status {
            active_encode: Some(ae),
            ..
        } = &env.params
        {
            statuses += 1;
            assert!(
                ae.input_codec.is_none(),
                "a raw capture status must never carry input_codec"
            );
        }
    }
    assert_eq!(
        statuses, 1,
        "only the session status frame — no self-repair publish for a raw capture"
    );
}
