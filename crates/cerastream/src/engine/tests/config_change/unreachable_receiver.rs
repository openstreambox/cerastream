//! A rebuild while the receiver takes no new connection. A rebuild keeps the
//! receiver the stream had, so that is an outage and not a fault of the change:
//! the new graph goes on air and reconnects as it does after any other outage.

use std::sync::atomic::{AtomicBool, AtomicI32};

use cerastream_core::liveness::DEFAULT_STALL_MS;
use cerastream_ipc::events::TransitionKind;

use super::*;

/// libsrt's `SRT_REJ_TIMEOUT`: nobody answered the handshake.
const UNANSWERED: i32 = 16;
/// A relay's refusal while it still holds the stream's previous connection.
const STILL_BUSY: i32 = 1000;
/// `SRT_REJX_UNAUTHORIZED`: the receiver refuses this stream for good.
const UNAUTHORIZED: i32 = 1401;

/// The one receiver every graph of a test dials.
#[derive(Default)]
struct Receiver {
    /// The reason it refuses with; `0` takes the connection.
    refusal: AtomicI32,
    /// Payloads accepted from the graph on air.
    received: AtomicUsize,
}

struct Connection {
    receiver: Arc<Receiver>,
    up: AtomicBool,
}

impl Transport for Connection {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        match self.receiver.refusal.load(Ordering::SeqCst) {
            0 => {
                self.up.store(true, Ordering::SeqCst);
                Ok(())
            }
            reason => Err(TransportError::Connect(reason)),
        }
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        if !self.up.load(Ordering::SeqCst) {
            return Err(TransportError::NotConnected);
        }
        self.receiver.received.fetch_add(1, Ordering::SeqCst);
        Ok(payload.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Err(TransportError::NotConnected)
    }
    fn stop(&self) {
        self.up.store(false, Ordering::SeqCst);
    }
}

/// A graph whose program really reaches its ring for as long as the graph lives.
fn producing_session(receiver: &Arc<Receiver>, origin: Instant) -> Session {
    let produced = Arc::new(AtomicU64::new(0));
    let session = Session::fake_with_gate(
        Arc::new(Connection {
            receiver: Arc::clone(receiver),
            up: AtomicBool::new(false),
        }),
        Arc::clone(&produced),
        Arc::new(FrameLiveness::new(DEFAULT_STALL_MS, 0)),
    );
    let ring = Arc::downgrade(&session.egress.ring);
    std::thread::spawn(move || {
        let packet = [&[0x47, 0x00, 0x21, 0x10][..], &[0xff; 184][..]].concat();
        while let Some(ring) = ring.upgrade() {
            ring.push(&packet, origin.elapsed().as_millis() as u64);
            produced.fetch_add(1, Ordering::SeqCst);
            drop(ring);
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    session
}

struct OnAir {
    engine: Arc<Engine>,
    receiver: Arc<Receiver>,
    builds: Arc<AtomicUsize>,
    events: EventRx,
}

/// A stream that is delivering, with its configuration proven.
async fn on_air() -> OnAir {
    gstreamer::init().expect("GStreamer is required");
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let origin = Instant::now();
    let bus = EventBus::new();
    let events = bus.subscribe();
    engine.set_bus(bus);
    engine.set_change_deadlines(ChangeDeadlines {
        gate_ms: 3_000,
        ..fast_deadlines()
    });
    let receiver = Arc::new(Receiver::default());
    let builds = Arc::new(AtomicUsize::new(0));
    let (dialled, built) = (Arc::clone(&receiver), Arc::clone(&builds));
    engine.set_test_session_factory(Arc::new(move || {
        built.fetch_add(1, Ordering::SeqCst);
        Ok(producing_session(&dialled, origin))
    }));
    engine.start(start_params()).await.expect("Start");
    until("the first configuration proves itself", || {
        engine.known_good_tick();
        engine.known_good_confirmed().is_some()
    })
    .await;
    OnAir {
        engine,
        receiver,
        builds,
        events,
    }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

impl OnAir {
    /// The receiver takes connections again: the graph on air must find it by itself.
    async fn delivers_once_the_receiver_is_back(&self) {
        let before = self.receiver.received.load(Ordering::SeqCst);
        self.receiver.refusal.store(0, Ordering::SeqCst);
        until("the stream reaches the receiver again", || {
            self.receiver.received.load(Ordering::SeqCst) > before
        })
        .await;
        assert_eq!(self.engine.inner.lock().state, StreamState::Streaming);
    }
}

async fn a_change_survives(refusal: i32) {
    let mut stream = on_air().await;
    stream.receiver.refusal.store(refusal, Ordering::SeqCst);

    let result = stream
        .engine
        .change_config(delta_720p())
        .await
        .expect("the transaction ran");

    assert_eq!(result.state, StreamState::Streaming, "{:?}", result.reason);
    assert_eq!(result.phase, ConfigChangePhase::Applied);
    assert_eq!(
        stream.builds.load(Ordering::SeqCst),
        2,
        "an outage must not roll the change back",
    );
    assert_eq!(
        drain_phases(&mut stream.events)
            .into_iter()
            .map(|(_, phase, _)| phase)
            .collect::<Vec<_>>(),
        [ConfigChangePhase::Applying, ConfigChangePhase::Applied],
    );
    stream.delivers_once_the_receiver_is_back().await;
    stream.engine.stop(None).await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_during_an_unanswered_outage_keeps_the_stream() {
    a_change_survives(UNANSWERED).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_the_relay_is_still_too_busy_for_keeps_the_stream() {
    a_change_survives(STILL_BUSY).await;
}

/// The engine's own rebuild, for example when a composition loses its main camera.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_internal_rebuild_during_an_outage_keeps_the_stream() {
    let stream = on_air().await;
    stream.receiver.refusal.store(UNANSWERED, Ordering::SeqCst);

    Engine::request_internal_transition(
        &mut stream.engine.inner.lock(),
        TransitionKind::Suspend,
        start_params(),
    );
    assert!(stream
        .engine
        .internal_transition_tick(&tokio::runtime::Handle::current()));
    until("the rebuild settles", || {
        stream.builds.load(Ordering::SeqCst) >= 2 && !stream.engine.inner.lock().change_in_flight
    })
    .await;

    assert_eq!(stream.engine.inner.lock().state, StreamState::Streaming);
    assert_eq!(
        stream.builds.load(Ordering::SeqCst),
        2,
        "no second rebuild for a receiver that is away",
    );
    stream.delivers_once_the_receiver_is_back().await;
    stream.engine.stop(None).await.expect("cleanup");
}

/// A refusal the receiver means for good still fails the change, with its reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_the_receiver_refuses_for_good_still_fails() {
    let stream = on_air().await;
    stream
        .receiver
        .refusal
        .store(UNAUTHORIZED, Ordering::SeqCst);

    let result = stream
        .engine
        .change_config(delta_720p())
        .await
        .expect("the transaction ran");

    assert_eq!(result.phase, ConfigChangePhase::RollbackFailed);
    assert_eq!(result.state, StreamState::Idle);
    assert!(result.reason.is_some_and(
        |reason| reason.contains("transport connect: SRT connect failed (reason 1401)")
    ));
}

/// A first Start has no stream to keep: it still reports the refusal at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_start_without_a_receiver_still_fails() {
    let stream = on_air().await;
    stream.engine.stop(None).await.expect("stop");
    stream.receiver.refusal.store(UNANSWERED, Ordering::SeqCst);

    let refused = stream
        .engine
        .start(start_params())
        .await
        .expect_err("refused");

    assert!(refused
        .to_string()
        .contains("transport connect: SRT connect failed (reason 16)"));
    assert_eq!(stream.engine.inner.lock().state, StreamState::Idle);
}
