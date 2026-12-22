use std::path::PathBuf;
use std::{
    future::{poll_fn, Future},
    pin::Pin,
    task::Poll,
};

use cerastream_core::config::AudioBackend;
use cerastream_ipc::server::{bind_at, IpcServer};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::UnixStream;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::*;
use crate::engine::probe::NetworkCodecCell;

#[path = "idle_backend_reload.rs"]
mod idle_backend_reload;
#[path = "idle_leave.rs"]
mod idle_leave;
#[path = "previous_stream.rs"]
mod previous_stream;
#[path = "previous_stream_queue.rs"]
mod previous_stream_queue;
#[path = "previous_stream_recovery.rs"]
mod previous_stream_recovery;
#[path = "status_snapshot.rs"]
mod status_snapshot;
#[path = "stop_reconnect.rs"]
mod stop_reconnect;
#[path = "subscriber_history.rs"]
mod subscriber_history;
#[path = "verified_graph.rs"]
mod verified_graph;

struct Server {
    path: PathBuf,
    task: JoinHandle<std::io::Result<()>>,
}

impl Server {
    fn new(engine: Arc<Engine>) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("cs-a-{}-{n}.sock", std::process::id()));
        let server = IpcServer::with_default_handshake(engine.clone());
        engine.set_bus(server.event_bus());
        let task = tokio::spawn(server.serve(bind_at(&path).unwrap()));
        Self { path, task }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
        std::fs::remove_file(&self.path).unwrap();
    }
}

struct Peer {
    read: BufReader<OwnedReadHalf>,
    write: OwnedWriteHalf,
    last: u64,
    history: Option<subscriber_history::SubscriberHistory>,
}

impl Peer {
    async fn connect(server: &Server) -> Self {
        let (read, write) = UnixStream::connect(&server.path)
            .await
            .unwrap()
            .into_split();
        let mut peer = Self {
            read: BufReader::new(read),
            write,
            last: 0,
            history: None,
        };
        assert_eq!(
            peer.call(
                "hello",
                json!({"protocol":"cerastream-ipc/1","client":"attempt-test"})
            )
            .await["result"]["protocol"],
            "cerastream-ipc/1"
        );
        peer
    }

    async fn send(&mut self, method: &str, params: Value) {
        self.last += 1;
        let request = json!({"jsonrpc":"2.0","id":self.last,"method":method,"params":params});
        self.write
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
    }

    async fn next(&mut self) -> Value {
        self.next_with_timeout(Duration::from_secs(5)).await
    }

    async fn next_with_timeout(&mut self, budget: Duration) -> Value {
        let mut line = String::new();
        let received = timeout(budget, self.read.read_line(&mut line))
            .await
            .unwrap_or_else(|elapsed| self.panic_on_timeout("control response", elapsed));
        assert_ne!(received.unwrap(), 0);
        let response = serde_json::from_str(&line).unwrap();
        if let Some(history) = &mut self.history {
            history.receive(&response);
        }
        response
    }

    #[track_caller]
    fn panic_on_timeout(&self, message: &str, elapsed: tokio::time::error::Elapsed) -> ! {
        if let Some(history) = &self.history {
            panic!("{message}: {elapsed:?}\nrecent subscriber events (oldest first): {history}");
        }
        panic!("{message}: {elapsed:?}");
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.send(method, params).await;
        loop {
            let response = self.next().await;
            if response["id"] == self.last {
                return response;
            }
        }
    }

    async fn prepare(&mut self) -> Value {
        self.call("get-capabilities", Value::Null).await;
        let response = self.call("prepare-start", Value::Null).await;
        let id = response["result"]["attempt_id"].clone();
        assert!(
            id.is_string(),
            "producer did not prepare an attempt: {response}"
        );
        id
    }
}

/// The engine's lifecycle facts right now, through a fresh authority snapshot.
async fn authority_view(server: &Server) -> Value {
    let mut peer = Peer::connect(server).await;
    let reply = peer
        .call(
            "subscribe-events",
            json!({"topics":["status"],"snapshot":true,"authority":true}),
        )
        .await;
    assert_eq!(reply["result"]["subscribed"], json!(["status"]), "{reply}");
    let snapshot = peer.next().await["params"].clone();
    assert_eq!(snapshot["snapshot"], true, "{snapshot}");
    snapshot
}

fn setup() -> (Arc<Engine>, LifecycleProbe, Server) {
    gstreamer::init().unwrap();
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let (probe, factory) = lifecycle_probe(Duration::ZERO);
    engine.set_test_session_factory(factory);
    let server = Server::new(engine.clone());
    (engine, probe, server)
}

fn start_with(id: &Value) -> Value {
    let mut params = serde_json::to_value(race_start_params()).unwrap();
    params["attempt_id"] = id.clone();
    params
}

/// A fresh Start held before its session commit holds the lifecycle lock with
/// no session and no claim: the ping continues within twice the published
/// change bound and is withheld past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_stuck_before_its_commit_withholds_the_ping_past_twice_the_bound() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let id = launch.prepare().await;
    let bound = 2 * crate::engine::CHANGE_CONFIG_WORST_CASE_BOUND_MS;
    let (entered, at_commit) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    *engine.start_commit_barrier.lock() = Some((entered, held));
    let locking = engine.now_ms();
    launch.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), at_commit)
        .await
        .expect("the Start never reached its commit")
        .unwrap();
    let locked = engine.now_ms();
    let sessionless = engine.inner.lock().session.is_none();
    let inside = engine.watchdog_healthy_at(locking + bound);
    let stuck = engine.watchdog_healthy_at(locked + bound + 1);
    resume.send(()).unwrap();
    let started = launch.next().await;
    assert_eq!(started["result"]["attempt_id"], id, "{started}");
    assert_eq!(
        (sessionless, inside, stuck),
        (true, true, false),
        "(no session yet, inside the bound, past it)"
    );
}

#[tokio::test]
async fn verified_start_uses_the_same_exact_route_for_probe_and_single_or_mix_open() {
    use crate::engine::mic_routes::tests::{Fixture, FIRST};
    use parking_lot::Mutex;

    gstreamer::init().unwrap();
    for backend in [AudioBackend::Pipewire, AudioBackend::Alsa] {
        for (mix, replace) in [(false, false), (true, false), (false, true), (true, true)] {
            let fixture = Arc::new(Fixture::new());
            let engine = Arc::new(fixture.routed_engine(backend));
            let opens = Arc::new(Mutex::new(Vec::new()));
            let observed = Arc::clone(&opens);
            let fixture_by_source = Arc::clone(&fixture);
            fixture.open_with(&engine, move |spec| {
                let call = {
                    let mut seen = observed.lock();
                    seen.push(spec.clone());
                    seen.len()
                };
                if call == 2 {
                    // Real graph construction has reached its independently
                    // created program source. End here, before network/PLAYING.
                    return Err(EngineError::Internal("synthetic-program-open".into()));
                }
                let source = gst::ElementFactory::make("audiotestsrc")
                    .property("is-live", true)
                    .build()
                    .unwrap();
                if replace {
                    fixture_by_source.replace_after_probe(backend, &source);
                }
                Ok(source)
            });
            let server = Server::new(engine.clone());
            let mut owner = Peer::connect(&server).await;
            let id = owner.prepare().await;
            let mut request = start_with(&id);
            request["video_passthrough"] = json!("off");
            request["audio"] = if mix {
                request["pipeline"] = json!("rtmp");
                json!({"codec":"opus","inputs":[
                    {"input_id":"embedded","tracks":[1]},
                    {"input_id":"source","device":"hw:CARD=Mic4","tracks":[1],"mute":true},
                    {"input_id":"quiet","tracks":[2],"silent":true}
                ]})
            } else {
                json!({"codec":"opus","device":"hw:CARD=Mic4"})
            };
            request["mic_route_proofs"] = json!([FIRST]);
            let reply = owner.call("start-verified", request).await;
            let (code, reason) = if replace {
                (
                    "cerastream.params.invalid",
                    "invalid params: mic-route-proof-unavailable",
                )
            } else {
                (
                    "cerastream.internal",
                    "internal engine error: synthetic-program-open",
                )
            };
            assert_eq!(
                reply["error"]["data"]["code"], code,
                "{backend:?} mix={mix}: {reply}"
            );
            assert_eq!(
                reply["error"]["message"], reason,
                "{backend:?} mix={mix}: {reply}"
            );
            let opens = opens.lock();
            assert_eq!(
                opens.len(),
                if replace { 1 } else { 2 },
                "{backend:?} mix={mix}: {reply}"
            );
            for spec in opens.iter() {
                match backend {
                    AudioBackend::Pipewire => {
                        assert_eq!(spec.factory, "pipewiresrc");
                        assert_eq!(spec.prop_value("target-object"), Some("77"));
                        let props = spec.prop_value("stream-properties").unwrap();
                        for pin in [
                            "node.dont-fallback",
                            "node.dont-move",
                            "node.dont-reconnect",
                        ] {
                            assert!(props.contains(&format!("{pin}=(string)true")));
                        }
                    }
                    AudioBackend::Alsa => {
                        assert_eq!(spec.factory, "alsasrc");
                        assert_eq!(spec.prop_value("device"), Some("hw:4,0"));
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn verified_start_refuses_foreign_or_unavailable_proof_but_keeps_no_audio() {
    use crate::engine::mic_routes::tests::FIRST;

    let (_engine, _, server) = setup();
    let mut owner = Peer::connect(&server).await;
    let mut foreign = Peer::connect(&server).await;
    foreign.call("get-capabilities", Value::Null).await;
    let id = owner.prepare().await;
    let mut local = start_with(&id);
    local["audio"] = json!({"device":"hw:CARD=Mic4"});
    local["mic_route_proofs"] = json!([FIRST]);
    let refused = foreign.call("start-verified", local.clone()).await;
    assert_eq!(
        refused["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    let refused = owner.call("start-verified", local).await;
    assert_eq!(
        refused["error"]["data"]["code"],
        "cerastream.params.invalid"
    );
    assert_eq!(
        refused["error"]["message"],
        "invalid params: mic-route-proof-unavailable"
    );

    let id = owner.prepare().await;
    let mut quiet = start_with(&id);
    quiet["audio"] = json!({"mode":"none"});
    quiet["mic_route_proofs"] = json!([]);
    let started = owner.call("start-verified", quiet).await;
    assert_eq!(started["result"]["attempt_id"], id, "{started}");
    owner.call("stop", Value::Null).await;
}

async fn queue<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(
            future.as_mut().poll(cx).is_pending(),
            "expected a queued lifecycle job"
        );
        Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn round2_socket_exit_reclaims_only_that_sockets_pending_reservations() {
    use cerastream_ipc::constants::MAX_LINE_BYTES;

    for bad_line in [
        None,
        Some(vec![0xff, b'\n']),
        Some(vec![b'x'; MAX_LINE_BYTES + 1]),
    ] {
        let (_engine, _probe, server) = setup();
        let mut closed = Peer::connect(&server).await;
        let mut remaining = Peer::connect(&server).await;
        let pending = remaining.prepare().await;
        let first = closed.prepare().await;
        for _ in 1..63 {
            let prepared = closed.call("prepare-start", Value::Null).await;
            assert!(prepared["result"]["attempt_id"].is_string(), "{prepared}");
        }
        let full = remaining.call("prepare-start", Value::Null).await;
        assert_eq!(full["error"]["code"], -32009);

        if let Some(line) = bad_line {
            closed.write.write_all(&line).await.unwrap();
        } else {
            closed.write.shutdown().await.unwrap();
        }
        let mut line = String::new();
        assert_eq!(
            timeout(Duration::from_secs(5), closed.read.read_line(&mut line))
                .await
                .expect("server closed the socket")
                .unwrap(),
            0,
            "{line}"
        );
        let freed = remaining.call("prepare-start", Value::Null).await;
        assert!(
            freed["result"]["attempt_id"].is_string(),
            "socket terminated but its reservation capacity was not reclaimed: {freed}"
        );
        let expired = remaining
            .call("cancel-start", json!({"attempt_id":first}))
            .await;
        assert_eq!(
            expired["error"]["data"]["code"],
            "cerastream.state.not_owner"
        );
        let retained = remaining
            .call("cancel-start", json!({"attempt_id":pending}))
            .await;
        assert_eq!(retained["result"]["attempt_id"], pending);
    }
}

#[tokio::test]
async fn a_second_socket_can_revoke_but_not_submit_a_prepared_start() {
    let (engine, probe, server) = setup();
    let mut a = Peer::connect(&server).await;
    let mut b = Peer::connect(&server).await;
    let id = a.prepare().await;
    b.call("get-capabilities", Value::Null).await;

    let foreign = b.call("start", start_with(&id)).await;
    assert_eq!(
        foreign["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    let cancelled = b.call("cancel-start", json!({"attempt_id": id})).await;
    assert_eq!(cancelled["result"]["attempt_id"], id);
    let delayed = a.call("start", start_with(&id)).await;

    assert_eq!(
        delayed["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    let inner = engine.inner.lock();
    assert_eq!(inner.state, StreamState::Idle);
    assert_eq!(inner.counter, 0);
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_fresh_socket_cancels_the_committed_graph_after_the_start_reply_is_lost() {
    let (engine, probe, server) = setup();
    let mut a = Peer::connect(&server).await;
    let mut b = Peer::connect(&server).await;
    let id = a.prepare().await;
    b.call("get-capabilities", Value::Null).await;
    b.call("subscribe-events", json!({"topics":["status"]}))
        .await;

    a.send("start", start_with(&id)).await;
    let streaming = loop {
        let event = b.next().await;
        if event["params"]["state"] == "streaming" {
            break event;
        }
    };
    assert_eq!(streaming["params"]["attempt_id"], id);
    drop(a);

    let cancelled = b.call("cancel-start", json!({"attempt_id": id})).await;
    assert_eq!(cancelled["result"]["attempt_id"], id);
    assert_eq!(cancelled["result"].get("state"), None);
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 1);
    assert_eq!(engine.inner.lock().state, StreamState::Idle);
}

struct GatedConnect {
    entered: Arc<Notify>,
    release: parking_lot::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    closed: Arc<AtomicUsize>,
}

impl Transport for GatedConnect {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        let release = self.release.lock().take().expect("only one connect");
        self.entered.notify_one();
        release.blocking_recv().expect("test release");
        Ok(())
    }

    fn send(&self, bytes: &[u8]) -> Result<usize, TransportError> {
        Ok(bytes.len())
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        Err(TransportError::NotConnected)
    }

    fn stop(&self) {
        self.closed.fetch_add(1, Ordering::SeqCst);
    }
}

/// Completes one connect step on the test's cue, then waits to finish.
struct SteppingConnect {
    reached: tokio::sync::mpsc::UnboundedSender<()>,
    cues: parking_lot::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Transport for SteppingConnect {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        let cues = self.cues.lock();
        self.reached.send(()).expect("connect observer");
        cues.recv().expect("test cue");
        cerastream_transport::progress::step();
        self.reached.send(()).expect("step observer");
        cues.recv().expect("test cue");
        Ok(())
    }

    fn send(&self, bytes: &[u8]) -> Result<usize, TransportError> {
        Ok(bytes.len())
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        Err(TransportError::NotConnected)
    }

    fn stop(&self) {}
}

/// A fresh Start whose connect keeps completing steps keeps its ping: each
/// completed resolve or dial renews the lifecycle holder's stamp, so only a
/// step that never returns for twice the bound withholds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_whose_connect_keeps_progressing_keeps_the_ping() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let id = launch.prepare().await;
    let bound = 2 * crate::engine::CHANGE_CONFIG_WORST_CASE_BOUND_MS;
    let (reached, mut at) = tokio::sync::mpsc::unbounded_channel();
    let (cue, cues) = std::sync::mpsc::channel();
    let transport = Arc::new(SteppingConnect {
        reached,
        cues: parking_lot::Mutex::new(cues),
    });
    engine.set_test_session_factory(Arc::new(move || Ok(Session::fake(transport.clone()))));
    launch.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), at.recv())
        .await
        .expect("the Start never began its connect")
        .unwrap();
    let locked = engine.now_ms();
    // The rule counts engine milliseconds: the step must land on a later one.
    let stepping = loop {
        let now = engine.now_ms();
        if now > locked {
            break now;
        }
        std::hint::spin_loop();
    };
    cue.send(()).unwrap();
    timeout(Duration::from_secs(5), at.recv())
        .await
        .expect("the connect never completed its step")
        .unwrap();
    let stepped = engine.now_ms();
    let progressing = engine.watchdog_healthy_at(stepping + bound);
    let stalled = engine.watchdog_healthy_at(stepped + bound + 1);
    cue.send(()).unwrap();
    let started = launch.next().await;
    assert_eq!(started["result"]["attempt_id"], id, "{started}");
    assert_eq!(
        (progressing, stalled),
        (true, false),
        "(a step inside the bound, none past it)"
    );
}

#[tokio::test]
async fn matching_cancel_during_connect_prevents_streaming_commit_and_releases_graph() {
    use cerastream_ipc::dispatch::{handle_method, HandshakeConfig};

    let (engine, _, server) = setup();
    let mut a = Peer::connect(&server).await;
    let mut observer = Peer::connect(&server).await;
    let id = a.prepare().await;
    observer
        .call("subscribe-events", json!({"topics":["status"]}))
        .await;
    let (release, wait) = tokio::sync::oneshot::channel();
    let entered = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(GatedConnect {
        entered: entered.clone(),
        release: parking_lot::Mutex::new(Some(wait)),
        closed: closed.clone(),
    });
    engine.set_test_session_factory(Arc::new(move || Ok(Session::fake(transport.clone()))));
    a.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();

    let hello = HandshakeConfig::default();
    let cancel = handle_method(
        engine.as_ref(),
        &hello,
        true,
        "cancel-start",
        Some(json!({"attempt_id":id})),
    );
    tokio::pin!(cancel);
    tokio::select! {
        biased;
        reply = &mut cancel => panic!("Cancel returned before native connect settled: {reply:?}"),
        () = async {} => {}
    }
    release.send(()).unwrap();

    let start = a.next().await;
    assert_eq!(
        start["error"]["data"]["code"],
        "cerastream.state.start_cancelled"
    );
    timeout(Duration::from_secs(5), cancel)
        .await
        .unwrap()
        .unwrap();
    let starting = observer.next().await;
    let idle = observer.next().await;
    assert_eq!(starting["params"]["state"], "starting");
    assert_eq!(starting["params"]["attempt_id"], id);
    assert_eq!(idle["params"]["state"], "idle");
    assert_eq!(idle["params"].get("attempt_id"), None);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    assert_eq!(engine.inner.lock().counter, 0);
}

async fn cut_blocked_subscriber(engine: &Engine, mut peer: Peer) {
    use cerastream_ipc::error::{ProcessErrorCode, ProcessErrorSource};
    use cerastream_ipc::events::Event;

    let bus = engine.bus.get().unwrap();
    let count_before = bus.subscriber_count();
    // A single frame exceeds the Unix send buffer without a publisher loop.
    bus.publish(Event::Error {
        seq: 0,
        code: ProcessErrorCode::CaptureVideoError,
        source: ProcessErrorSource::Engine,
        reason: Some("x".repeat(512 * 1024)),
        selected: false,
        capture_cause: None,
    });
    assert!(!timeout(Duration::from_secs(5), peer.read.fill_buf())
        .await
        .unwrap()
        .unwrap()
        .is_empty());
    drop(peer);
    timeout(Duration::from_secs(5), async {
        while bus.subscriber_count() == count_before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the held writer's socket task must finish");
}

#[tokio::test]
async fn round3_blocked_writer_disconnect_retires_uncommitted_start() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let mut cleanup = Peer::connect(&server).await;
    let id = launch.prepare().await;
    let unused = launch.prepare().await;
    launch
        .call("subscribe-events", json!({"topics":["error"]}))
        .await;
    cleanup
        .call("subscribe-events", json!({"topics":["status"]}))
        .await;
    let (release, wait) = tokio::sync::oneshot::channel();
    let entered = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(GatedConnect {
        entered: entered.clone(),
        release: parking_lot::Mutex::new(Some(wait)),
        closed: closed.clone(),
    });
    engine.set_test_session_factory(Arc::new(move || Ok(Session::fake(transport.clone()))));
    launch.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let starting = cleanup.next().await;
    assert_eq!(starting["params"]["state"], "starting");
    assert_eq!(starting["params"]["attempt_id"], id);
    cut_blocked_subscriber(&engine, launch).await;
    let revoked = cleanup
        .call("cancel-start", json!({"attempt_id":unused}))
        .await;
    assert_eq!(
        revoked["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    release.send(()).unwrap();

    let terminal = cleanup.next().await;
    engine.shutdown().await;
    assert_eq!(
        terminal["params"]["state"], "idle",
        "closed scoped waiter got a live graph: {terminal}"
    );
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

struct GatedRetire(GatedConnect);

impl Transport for GatedRetire {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }

    fn send(&self, bytes: &[u8]) -> Result<usize, TransportError> {
        self.0.send(bytes)
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        self.0.stats()
    }

    fn stop(&self) {
        let release = self.0.release.lock().take().expect("only one native stop");
        self.0.entered.notify_one();
        release.blocking_recv().expect("test release");
        self.0.stop();
    }
}

#[tokio::test]
async fn a_failed_native_release_leaves_the_attempt_quarantined() {
    struct FailedRelease;

    impl Transport for FailedRelease {
        fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
            Ok(())
        }
        fn send(&self, bytes: &[u8]) -> Result<usize, TransportError> {
            Ok(bytes.len())
        }
        fn stats(&self) -> Result<TransportStats, TransportError> {
            Err(TransportError::NotConnected)
        }
        fn stop(&self) {
            panic!("injected teardown worker failure");
        }
    }

    let (engine, _, server) = setup();
    let mut a = Peer::connect(&server).await;
    let mut b = Peer::connect(&server).await;
    let id = a.prepare().await;
    engine.set_test_session_factory(Arc::new(|| Ok(Session::fake(Arc::new(FailedRelease)))));
    assert_eq!(
        a.call("start", start_with(&id)).await["result"]["attempt_id"],
        id
    );

    let reply = b.call("cancel-start", json!({"attempt_id":id})).await;
    assert_eq!(reply["error"]["data"]["code"], "cerastream.internal");
    assert_eq!(
        reply["error"]["message"],
        "internal engine error: Start attempt release is quarantined"
    );
    let stop = b.call("stop", Value::Null).await;
    assert_eq!(stop["error"]["message"], reply["error"]["message"]);
    let replacement = engine.start(race_start_params()).await;
    assert!(matches!(replacement, Err(EngineError::AlreadyStreaming)));
    assert!(!engine.watchdog_healthy());
}

#[tokio::test]
async fn retirement_returning_failure_keeps_the_meter_barred() {
    let (engine, probe, server) = setup();
    let mut peer = Peer::connect(&server).await;
    let id = peer.prepare().await;
    let mut params = start_with(&id);
    params["pipeline"] = json!("rtmp");
    assert_eq!(peer.call("start", params).await["result"]["attempt_id"], id);
    assert!(engine.audio_meter.lock().barred(AudioBackend::Alsa));

    // A joined worker failure makes teardown return false instead of unwinding
    // the retirement task itself, as the transport panic above does.
    {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        assert!(session.audio_thread.is_none());
        session.audio_thread = Some(std::thread::spawn(|| {
            panic!("injected audio worker failure")
        }));
    }
    let reply = peer.call("cancel-start", json!({"attempt_id": id})).await;
    assert_eq!(
        reply["error"]["message"],
        "internal engine error: Start attempt release is quarantined"
    );
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 1);
    assert!(
        engine.audio_meter.lock().barred(AudioBackend::Alsa),
        "failed retirement must not release the meter barrier"
    );
}

#[tokio::test]
async fn blocked_writer_loses_cancel_waiter_without_releasing_the_admission_fence() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let mut cleanup = Peer::connect(&server).await;
    let id = launch.prepare().await;
    cleanup
        .call("subscribe-events", json!({"topics":["error"]}))
        .await;
    let (release, wait) = tokio::sync::oneshot::channel();
    let entered = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(GatedRetire(GatedConnect {
        entered: entered.clone(),
        release: parking_lot::Mutex::new(Some(wait)),
        closed: closed.clone(),
    }));
    engine.set_test_session_factory(Arc::new(move || Ok(Session::fake(transport.clone()))));
    assert_eq!(
        launch.call("start", start_with(&id)).await["result"]["attempt_id"],
        id
    );
    cleanup
        .send("cancel-start", json!({"attempt_id": id}))
        .await;
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();

    cut_blocked_subscriber(&engine, cleanup).await;
    assert_eq!(closed.load(Ordering::SeqCst), 0);
    assert!(engine.inner.lock().retiring.is_some());
    release.send(()).unwrap();
    engine.shutdown().await;

    assert_eq!(closed.load(Ordering::SeqCst), 1);
    assert!(engine.inner.lock().retiring.is_none());
}

#[tokio::test]
async fn cancellation_cannot_acknowledge_a_still_retiring_graph() {
    use crate::engine::change_policy::ChangeDeadlines;

    let (engine, _, server) = setup();
    engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms: 0,
        ..ChangeDeadlines::PRODUCTION
    });
    let mut a = Peer::connect(&server).await;
    let mut b = Peer::connect(&server).await;
    let id = a.prepare().await;
    let (release, wait) = tokio::sync::oneshot::channel();
    let entered = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(GatedRetire(GatedConnect {
        entered: entered.clone(),
        release: parking_lot::Mutex::new(Some(wait)),
        closed: closed.clone(),
    }));
    engine.set_test_session_factory(Arc::new(move || Ok(Session::fake(transport.clone()))));
    let mut params = start_with(&id);
    params["pipeline"] = json!("rtmp");
    assert_eq!(a.call("start", params).await["result"]["attempt_id"], id);
    assert!(engine.audio_meter.lock().barred(AudioBackend::Alsa));

    let reply = b.call("cancel-start", json!({"attempt_id": id})).await;
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let barred_during_stop = engine.audio_meter.lock().barred(AudioBackend::Alsa);
    assert_eq!(reply["error"]["data"]["code"], "cerastream.internal");
    assert_eq!(closed.load(Ordering::SeqCst), 0);
    let params = serde_json::to_value(race_start_params()).unwrap();
    let another = a.call("start", params).await;
    assert_eq!(
        another["error"]["data"]["code"],
        "cerastream.state.already_streaming"
    );

    release.send(()).unwrap();
    engine.shutdown().await;
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    assert!(engine.inner.lock().retiring.is_none());
    assert!(
        barred_during_stop,
        "the meter barrier must stay up while native Stop is held"
    );
    assert!(
        !engine.audio_meter.lock().barred(AudioBackend::Alsa),
        "verified retirement must release the meter barrier"
    );
}

#[tokio::test]
async fn shutdown_reports_meter_release_only_for_scoped_retirement() {
    for scoped in [true, false] {
        let (engine, probe, server) = setup();
        let mut peer = Peer::connect(&server).await;
        let mut params = if scoped {
            start_with(&peer.prepare().await)
        } else {
            serde_json::to_value(race_start_params()).unwrap()
        };
        params["pipeline"] = json!("rtmp");
        let reply = peer.call("start", params).await;
        assert!(reply.get("result").is_some(), "{reply}");
        assert!(engine.audio_meter.lock().barred(AudioBackend::Alsa));

        timeout(Duration::from_secs(5), engine.shutdown())
            .await
            .expect("shutdown must finish");

        assert_eq!(probe.stopped.load(Ordering::SeqCst), 1);
        assert_eq!(
            engine.audio_meter.lock().barred(AudioBackend::Alsa),
            !scoped,
            "meter barrier after shutdown (scoped={scoped})"
        );
    }
}

#[tokio::test]
async fn round2_stop_cannot_acknowledge_idle_before_native_release() {
    use crate::engine::change_policy::ChangeDeadlines;

    let (engine, _, server) = setup();
    engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms: 0,
        ..ChangeDeadlines::PRODUCTION
    });
    let mut launch = Peer::connect(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = launch.prepare().await;
    let (release, wait) = tokio::sync::oneshot::channel();
    let entered = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(GatedRetire(GatedConnect {
        entered: entered.clone(),
        release: parking_lot::Mutex::new(Some(wait)),
        closed: closed.clone(),
    }));
    engine.set_test_session_factory(Arc::new(move || Ok(Session::fake(transport.clone()))));
    assert_eq!(
        launch.call("start", start_with(&id)).await["result"]["attempt_id"],
        id
    );
    let mut events = engine.bus.get().unwrap().subscribe();

    let reply = operator.call("stop", Value::Null).await;
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let repeated = operator.call("stop", Value::Null).await;
    let closed_before_release = closed.load(Ordering::SeqCst);
    let before_release: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
    release.send(()).unwrap();
    engine.shutdown().await;
    assert_eq!(closed_before_release, 0);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    assert_eq!(
        reply["error"]["data"],
        json!({"code":"cerastream.state.stop_retiring","attempt_id":id}),
        "{reply}"
    );
    assert_eq!(
        repeated["error"]["data"],
        json!({"code":"cerastream.state.stop_retiring","attempt_id":id}),
        "{repeated}"
    );
    assert!(
        matches!(before_release.as_slice(), [event] if matches!(event.params,
        Event::Status { state: StreamState::Stopping, .. }))
    );
    let released = events.try_recv().expect("native release emits Idle");
    assert!(matches!(
        released.params,
        Event::Status {
            state: StreamState::Idle,
            ..
        }
    ));
    assert_eq!(
        events.try_recv().unwrap_err(),
        tokio::sync::broadcast::error::TryRecvError::Empty
    );
}

#[tokio::test]
async fn round3_rebuild_eos_does_not_publish_idle() {
    retirement_eos("change-config", json!({"resolution":"1280x720"})).await;
}

#[tokio::test]
async fn round3_stop_eos_publishes_only_terminal_idle() {
    retirement_eos("stop", Value::Null).await;
}

async fn retirement_eos(method: &str, params: Value) {
    use gstreamer_app::{AppSink, AppSrc};

    let (engine, _, server) = setup();
    let mut operator = Peer::connect(&server).await;
    let id = operator.prepare().await;
    let (_, factory) = lifecycle_probe(Duration::ZERO);
    engine.set_test_session_factory(Arc::new(move || {
        let session = factory()?;
        let source = AppSrc::builder()
            .name("retirement-source")
            .is_live(true)
            .format(gst::Format::Time)
            .caps(&gst::Caps::builder("application/octet-stream").build())
            .build();
        session.program_sink.set_property("async", false);
        session.program_sink.set_property("sync", false);
        session.program_sink.set_property("wait-on-eos", false);
        session
            .pipeline
            .add_many([source.upcast_ref(), &session.program_sink])
            .unwrap();
        source.link(&session.program_sink).unwrap();
        session.produced.store(2, Ordering::Relaxed);
        session.liveness.record(1);
        session.liveness.record(2);
        Ok(session)
    }));
    let started = operator.call("start", start_with(&id)).await;
    assert_eq!(started["result"]["attempt_id"], id, "{started}");

    let (release, held) = tokio::sync::oneshot::channel();
    let (eos_sent, eos_received) = tokio::sync::oneshot::channel();
    let (bus, source, sink) = {
        let mut inner = engine.inner.lock();
        let outgoing = inner.session.as_mut().unwrap();
        // Hold teardown before NULL, so the outgoing bus stays readable.
        outgoing.audio_thread = Some(std::thread::spawn(move || {
            let _ = held.blocking_recv();
        }));
        (
            outgoing.pipeline.bus().unwrap(),
            outgoing
                .pipeline
                .by_name("retirement-source")
                .unwrap()
                .downcast::<AppSrc>()
                .unwrap(),
            outgoing.program_sink.clone().downcast::<AppSink>().unwrap(),
        )
    };
    // Older appsrc versions hold serialized EOS until caps or a buffer flows.
    let mut buffer = gst::Buffer::with_size(1).unwrap();
    buffer.make_mut().set_pts(gst::ClockTime::ZERO);
    source.push_buffer(buffer).unwrap();
    assert!(
        sink.try_pull_sample(gst::ClockTime::from_seconds(5))
            .is_some(),
        "the linked appsink must receive a sample before retirement"
    );
    let eos_sent = parking_lot::Mutex::new(Some(eos_sent));
    bus.set_sync_handler(move |_, message| {
        if matches!(message.view(), gst::MessageView::Eos(_)) {
            let send = eos_sent.lock().take();
            if let Some(send) = send {
                let _ = send.send(message.to_owned());
                return gst::BusSyncReply::Drop;
            }
        }
        gst::BusSyncReply::Pass
    });
    let mut events = engine.bus.get().unwrap().subscribe();
    let mut status = Vec::new();
    operator.send(method, params).await;

    let eos = timeout(Duration::from_secs(5), eos_received)
        .await
        .expect("the linked appsink must emit native EOS during teardown")
        .unwrap();
    bus.unset_sync_handler();
    bus.post(eos).unwrap();
    // The error marker is behind the actual EOS in the same native bus FIFO;
    // reading it proves the bus thread handled EOS while retirement was held.
    bus.post(gst::message::Error::builder(gst::CoreError::Failed, "retirement EOS marker").build())
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            match &events.recv().await.unwrap().params {
                Event::Status {
                    state, attempt_id, ..
                } => status.push((*state, attempt_id.clone())),
                Event::Error {
                    reason: Some(reason),
                    ..
                } if reason == "retirement EOS marker" => break,
                _ => {}
            }
        }
    })
    .await
    .expect("the bus worker processed the EOS and marker");
    release.send(()).unwrap();
    let reply = operator.next().await;
    let attempt: cerastream_ipc::start_attempt::StartAttemptId =
        serde_json::from_value(id).unwrap();
    let expected = if method == "stop" {
        assert_eq!(reply["result"]["state"], "idle", "{reply}");
        vec![
            (StreamState::Stopping, Some(attempt)),
            (StreamState::Idle, None),
        ]
    } else {
        assert_eq!(reply["result"]["phase"], "applied", "{reply}");
        vec![
            (StreamState::Starting, Some(attempt.clone())),
            (StreamState::Streaming, Some(attempt)),
        ]
    };
    let mut all = status.clone();
    all.extend(std::iter::from_fn(|| events.try_recv().ok()).filter_map(
        |frame| match &frame.params {
            Event::Status {
                state, attempt_id, ..
            } => Some((*state, attempt_id.clone())),
            _ => None,
        },
    ));
    if method != "stop" {
        engine.stop(None).await.unwrap();
    }
    assert!(
        !status.iter().any(|(state, _)| *state == StreamState::Idle),
        "{method} published Idle before native release: {all:?}"
    );
    assert_eq!(all, expected, "{method} status sequence");
}

#[tokio::test]
async fn round2_cancel_wins_after_the_last_checkpoint_before_commit() {
    use cerastream_ipc::dispatch::{handle_method, HandshakeConfig};

    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let id = launch.prepare().await;
    let (commit_entered, commit_observed) = tokio::sync::oneshot::channel();
    let (commit_release, commit_resume) = tokio::sync::oneshot::channel();
    *engine.start_commit_barrier.lock() = Some((commit_entered, commit_resume));
    let (release, wait) = tokio::sync::oneshot::channel();
    let retiring = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(GatedRetire(GatedConnect {
        entered: retiring.clone(),
        release: parking_lot::Mutex::new(Some(wait)),
        closed: closed.clone(),
    }));
    engine.set_test_session_factory(Arc::new(move || Ok(Session::fake(transport.clone()))));
    let mut events = engine.bus.get().unwrap().subscribe();

    launch.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), commit_observed)
        .await
        .unwrap()
        .unwrap();
    let cfg = HandshakeConfig::default();
    let cancel = handle_method(
        engine.as_ref(),
        &cfg,
        true,
        "cancel-start",
        Some(json!({"attempt_id":id})),
    );
    tokio::pin!(cancel);
    queue(cancel.as_mut()).await;
    commit_release.send(()).unwrap();
    let start = launch.next().await;
    // Poll Cancel alongside native retirement: a lost final guard would
    // commit first and this Cancel would have to start retirement itself.
    let before_release = tokio::select! {
        result = &mut cancel => Some(result),
        result = timeout(Duration::from_secs(5), retiring.notified()) => {
            result.expect("native retirement reached the transport");
            None
        }
    };
    let closed_before_release = closed.load(Ordering::SeqCst);
    if before_release.is_none() {
        queue(cancel.as_mut()).await;
    }
    release.send(()).unwrap();
    assert!(
        before_release.is_none(),
        "Cancel replied before release: {before_release:?}"
    );
    let cancelled = timeout(Duration::from_secs(5), cancel)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        start["error"]["data"]["code"], "cerastream.state.start_cancelled",
        "{start}"
    );
    assert!(
        matches!(cancelled, cerastream_ipc::Dispatch::Reply(value) if value["attempt_id"] == id)
    );
    assert_eq!(closed_before_release, 0);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    let seen: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
    assert!(
        seen.iter().all(|event| !matches!(
            event.params,
            Event::Status {
                state: StreamState::Streaming,
                ..
            }
        )),
        "{seen:?}"
    );
}

#[tokio::test]
async fn codec_resolution_during_play_is_reported_only_with_the_committed_graph() {
    use cerastream_ipc::events::ActiveEncode;

    let (engine, _, server) = setup();
    let mut a = Peer::connect(&server).await;
    let id = a.prepare().await;
    let bus = engine.bus.get().unwrap().clone();
    let mut events = bus.subscribe();
    let (release, wait) = tokio::sync::oneshot::channel();
    let entered = Arc::new(Notify::new());
    let wait = Arc::new(parking_lot::Mutex::new(Some(wait)));
    let (_, factory) = lifecycle_probe(Duration::ZERO);
    let slot = Arc::new(parking_lot::Mutex::new(None));
    let entered_play = entered.clone();
    let factory_slot = slot.clone();
    engine.set_test_session_factory(Arc::new(move || {
        let mut session = factory()?;
        session.input_codec = factory_slot.clone();
        let wait = wait.clone();
        let entered = entered_play.clone();
        session.pipeline.bus().unwrap().set_sync_handler(move |_, message| {
            if matches!(message.view(), gst::MessageView::StateChanged(change) if change.current() == gst::State::Playing) {
                let release = wait.lock().take();
                if let Some(release) = release {
                    entered.notify_one();
                    release.blocking_recv().expect("test released the PLAYING barrier");
                }
            }
            gst::BusSyncReply::Pass
        });
        Ok(session)
    }));
    a.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    NetworkCodecCell::new(
        slot,
        Some(bus),
        None,
        "test".into(),
        ActiveEncode::new("h264".into(), "1920x1080".into(), 30.0),
        None,
    )
    .for_engine(&engine)
    .resolve("h265".into());
    while let Ok(event) = events.try_recv() {
        assert!(
            !matches!(
                event.params,
                cerastream_ipc::events::Event::Status {
                    state: StreamState::Streaming,
                    ..
                }
            ),
            "codec callback published Streaming before commit"
        );
    }
    release.send(()).unwrap();

    assert_eq!(a.next().await["result"]["attempt_id"], id);
    let event = timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    let value = serde_json::to_value(&event.params).unwrap();
    assert_eq!(value["state"], "streaming");
    assert_eq!(value["attempt_id"], id);
    assert_eq!(value["active_encode"]["input_codec"], "h265");
    engine.stop(None).await.unwrap();
}

#[tokio::test]
async fn wire_invalid_start_can_be_corrected_but_an_engine_decision_consumes_the_id() {
    let (engine, probe, server) = setup();
    let mut peer = Peer::connect(&server).await;
    let id = peer.prepare().await;
    let mut invalid = start_with(&id);
    invalid["srt"]["port"] = json!(0);
    let invalid = peer.call("start", invalid).await;
    assert_eq!(
        invalid["error"]["data"]["code"],
        "cerastream.params.invalid"
    );
    let started = peer.call("start", start_with(&id)).await;
    assert_eq!(started["result"]["attempt_id"], id);
    let replay = peer.call("start", start_with(&id)).await;
    assert_eq!(
        replay["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    engine.stop(None).await.unwrap();
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn engine_invalid_scoped_start_consumes_only_its_id_and_preserves_the_live_stream() {
    let (engine, probe, server) = setup();
    let mut initiator = Peer::connect(&server).await;
    let id = initiator.prepare().await;
    let live = engine.start(race_start_params()).await.unwrap();
    let mut invalid = start_with(&id);
    invalid["codec"] = json!("av1");

    let first = initiator.call("start", invalid).await;
    let replay = initiator.call("start", start_with(&id)).await;
    let cancelled = initiator
        .call("cancel-start", json!({"attempt_id":id}))
        .await;
    let current = engine
        .inner
        .lock()
        .session
        .as_ref()
        .map(|session| session.session_id.clone());
    let stops = probe.stopped.load(Ordering::SeqCst);
    engine.stop(None).await.unwrap();

    assert_eq!(first["error"]["data"]["code"], "cerastream.params.invalid");
    assert_eq!(
        replay["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    assert_eq!(
        cancelled["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    assert_eq!(current.as_deref(), Some(live.session_id.as_str()));
    assert_eq!(stops, 0);
}

async fn cancel_during_start_validation(method: &str, codec: Option<&str>) -> Value {
    let (engine, probe, server) = setup();
    let mut a = Peer::connect(&server).await;
    let mut b = Peer::connect(&server).await;
    let id = a.prepare().await;
    let (entered, observed) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *engine.start_validation_barrier.lock() = Some((entered, resume));
    let mut params = start_with(&id);
    if let Some(codec) = codec {
        params["codec"] = json!(codec);
    }
    if method == "start-verified" {
        params["mic_route_proofs"] = json!([]);
    }
    a.send(method, params).await;
    timeout(Duration::from_secs(5), observed)
        .await
        .expect("Start acquired lifecycle before validating")
        .expect("Start did not drop the barrier");

    let cancelled = b.call("cancel-start", json!({"attempt_id":id})).await;
    release.send(()).unwrap();
    let refused = a.next().await;
    assert_eq!(cancelled["result"]["attempt_id"], id);
    assert_eq!(engine.inner.lock().counter, 0);
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 0);
    refused
}

#[tokio::test]
async fn validation_failure_keeps_its_typed_diagnosis_if_cancel_revokes_during_validation() {
    let refused = cancel_during_start_validation("start", Some("av1")).await;
    assert_eq!(
        refused["error"]["data"]["code"],
        "cerastream.params.invalid"
    );
}

#[tokio::test]
async fn verified_start_validation_failure_keeps_its_typed_diagnosis_after_cancel() {
    let refused = cancel_during_start_validation("start-verified", Some("av1")).await;
    assert_eq!(
        refused["error"]["data"]["code"],
        "cerastream.params.invalid"
    );
}

#[tokio::test]
async fn verified_start_that_validates_cannot_claim_after_cancel() {
    let refused = cancel_during_start_validation("start-verified", None).await;
    assert_eq!(
        refused["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
}

#[tokio::test]
async fn round2_start_validated_after_shutdown_seals_never_builds_a_graph() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let id = launch.prepare().await;
    let (entered, observed) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *engine.start_validation_barrier.lock() = Some((entered, resume));
    let builds = Arc::new(AtomicUsize::new(0));
    let observed_builds = builds.clone();
    let (_, factory) = lifecycle_probe(Duration::ZERO);
    engine.set_test_session_factory(Arc::new(move || {
        observed_builds.fetch_add(1, Ordering::SeqCst);
        factory()
    }));
    launch.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), observed)
        .await
        .unwrap()
        .unwrap();

    let shutdown = engine.shutdown();
    tokio::pin!(shutdown);
    queue(shutdown.as_mut()).await;
    release.send(()).unwrap();
    let reply = launch.next().await;
    timeout(Duration::from_secs(5), shutdown).await.unwrap();

    assert_eq!(
        builds.load(Ordering::SeqCst),
        0,
        "native build began after shutdown sealed: {reply}"
    );
    assert_eq!(
        reply["error"]["message"], "internal engine error: engine is shutting down",
        "{reply}"
    );
}

#[tokio::test]
async fn round3_disconnected_pending_start_never_streams() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let mut observer = Peer::connect(&server).await;
    let id = launch.prepare().await;
    let (entered, observed) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *engine.start_validation_barrier.lock() = Some((entered, resume));
    let mut events = engine.bus.get().unwrap().subscribe();
    launch.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), observed)
        .await
        .unwrap()
        .unwrap();

    launch.write.shutdown().await.unwrap();
    let mut line = String::new();
    let eof = timeout(Duration::from_secs(2), launch.read.read_line(&mut line)).await;
    drop(launch);
    release.send(()).unwrap();
    // Acquire lifecycle after the blocked Start has had its chance to commit.
    drop(engine.lifecycle.lock().await);
    let streaming = std::iter::from_fn(|| events.try_recv().ok()).any(|frame| {
        matches!(
            &frame.params,
            Event::Status {
                state: StreamState::Streaming,
                ..
            }
        )
    });
    let reclaimed = observer
        .call("cancel-start", json!({"attempt_id":id}))
        .await;
    engine.shutdown().await;

    assert!(!streaming, "disconnected pending Start published Streaming");
    assert_eq!(
        eof.expect("peer EOF was not handled during Start").unwrap(),
        0
    );
    assert_eq!(
        reclaimed["error"]["data"]["code"], "cerastream.state.not_owner",
        "{reclaimed}"
    );
}

#[tokio::test]
async fn a_connected_idle_peer_cannot_admit_start_after_shutdown_seals() {
    let (engine, probe, server) = setup();
    let mut peer = Peer::connect(&server).await;
    let mut queued = Peer::connect(&server).await;
    let id = peer.prepare().await;
    let queued_id = queued.prepare().await;
    let lifecycle = engine.lifecycle.lock().await;
    queued.send("start", start_with(&queued_id)).await;
    timeout(Duration::from_secs(5), async {
        while !engine.lifecycle_jobs.has_work() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queued Start was accepted before shutdown");
    let shutdown = engine.shutdown();
    tokio::pin!(shutdown);
    queue(shutdown.as_mut()).await;

    let reply = peer.call("start", start_with(&id)).await;
    assert!(reply.get("error").is_some(), "{reply}");
    drop(lifecycle);
    shutdown.await;
    let pending = queued.next().await;
    assert!(pending.get("error").is_some(), "{pending}");
    assert_eq!(engine.inner.lock().counter, 0);
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn replacement_engine_rejects_old_attempt_without_retiring_its_live_graph() {
    let (_a, _, outer) = setup();
    let mut old_peer = Peer::connect(&outer).await;
    let old_id = old_peer.prepare().await;
    let (replacement, probe, inner) = setup();
    let mut new_peer = Peer::connect(&inner).await;
    let new_id = new_peer.prepare().await;
    let started = new_peer.call("start", start_with(&new_id)).await;
    assert_eq!(started["result"]["attempt_id"], new_id);

    let cancel = new_peer
        .call("cancel-start", json!({"attempt_id":old_id}))
        .await;
    let started = new_peer.call("start", start_with(&old_id)).await;
    let current = replacement.inner.lock().state;
    let stopped_before_operator_stop = probe.stopped.load(Ordering::SeqCst);
    replacement.stop(None).await.unwrap();

    assert_eq!(
        cancel["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    assert_eq!(
        started["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    assert_eq!(current, StreamState::Streaming);
    assert_eq!(stopped_before_operator_stop, 0);
}

#[tokio::test]
async fn reservation_capacity_does_not_evict_and_expired_ids_never_admit() {
    let (engine, probe, server) = setup();
    let mut peer = Peer::connect(&server).await;
    let first = peer.prepare().await;
    for _ in 1..64 {
        let result = peer.call("prepare-start", Value::Null).await;
        assert!(result["result"]["attempt_id"].is_string(), "{result}");
    }
    let exhausted = peer.call("prepare-start", Value::Null).await;
    assert_eq!(
        exhausted["error"]["data"]["code"],
        "cerastream.state.attempt_capacity"
    );

    // Pause only around the clock advance, never while waiting for Unix I/O.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::resume();
    let expired = peer.call("start", start_with(&first)).await;
    assert_eq!(
        expired["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    assert_eq!(engine.inner.lock().counter, 0);
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 0);
    let fresh = peer.prepare().await;
    assert_ne!(fresh, first);
}

#[tokio::test]
async fn queued_change_cannot_apply_its_old_projection_to_a_replacement_stream() {
    use cerastream_ipc::messages::ChangeConfigParams;

    let (engine, probe, _server) = setup();
    let a = engine.start(race_start_params()).await.unwrap();
    let lifecycle = engine.lifecycle.lock().await;
    let stop = engine.stop(None);
    let replacement = engine.start(race_start_params());
    let change = engine.change_config(ChangeConfigParams {
        resolution: Some("1280x720".to_string()),
        ..Default::default()
    });
    tokio::pin!(stop, replacement, change);
    queue(stop.as_mut()).await;
    queue(replacement.as_mut()).await;
    queue(change.as_mut()).await;
    drop(lifecycle);

    stop.await.unwrap();
    let b = replacement.await.unwrap();
    let result = change.await;
    let current_id = engine
        .inner
        .lock()
        .session
        .as_ref()
        .map(|s| s.session_id.clone());
    let stopped_before_cleanup = probe.stopped.load(Ordering::SeqCst);
    engine.stop(None).await.unwrap();

    assert_ne!(a.session_id, b.session_id);
    assert!(
        matches!(result, Err(EngineError::NotStreaming)),
        "{result:?}"
    );
    assert_eq!(current_id.as_deref(), Some(b.session_id.as_str()));
    assert_eq!(stopped_before_cleanup, 1);
}

#[tokio::test]
async fn matched_cancel_can_acknowledge_old_release_without_touching_queued_successor() {
    use cerastream_ipc::dispatch::{handle_method, HandshakeConfig};
    use cerastream_ipc::start_attempt::StartAttemptId;

    let (engine, probe, server) = setup();
    let mut initiator = Peer::connect(&server).await;
    let id = initiator.prepare().await;
    assert_eq!(
        initiator.call("start", start_with(&id)).await["result"]["attempt_id"],
        id
    );

    let mut successor = Peer::connect(&server).await;
    let successor_id = successor.prepare().await;
    assert_ne!(id, successor_id);
    let successor_id = StartAttemptId::try_from(successor_id.as_str().unwrap().to_owned()).unwrap();
    let successor_socket = engine
        .inner
        .lock()
        .reservations
        .connection_for_test(&successor_id);
    let lifecycle = engine.lifecycle.lock().await;
    let stop = engine.stop(None);
    let replacement =
        engine.start_attempt(race_start_params(), successor_id.clone(), successor_socket);
    let cfg = HandshakeConfig::default();
    let cancel = handle_method(
        engine.as_ref(),
        &cfg,
        true,
        "cancel-start",
        Some(json!({"attempt_id":id})),
    );
    tokio::pin!(stop, replacement, cancel);
    queue(stop.as_mut()).await;
    queue(replacement.as_mut()).await;
    queue(cancel.as_mut()).await;
    drop(lifecycle);

    stop.await.unwrap();
    let b = replacement.await.unwrap();
    let cancelled = cancel.await.unwrap();
    assert!(
        matches!(cancelled, cerastream_ipc::Dispatch::Reply(value) if value["attempt_id"] == id)
    );
    let (current, owner) = {
        let inner = engine.inner.lock();
        (
            inner
                .session
                .as_ref()
                .map(|session| session.session_id.clone()),
            inner.attempt_id(),
        )
    };
    assert_eq!(
        current.as_deref(),
        Some(b.session_id.as_str()),
        "Cancel A retired scoped successor B"
    );
    assert_eq!(owner, Some(successor_id));
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 1);
    engine.stop(None).await.unwrap();
}

#[tokio::test]
async fn round2_failed_scoped_rebuild_recovers_to_standby_without_idle() {
    use cerastream_ipc::events::TransitionKind;

    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let id = launch.prepare().await;
    engine.set_test_session_factory(
        crate::engine::internal_transition_tests::standby_recovery_factory(),
    );
    assert_eq!(
        launch.call("start", start_with(&id)).await["result"]["attempt_id"],
        id
    );
    let mut events = engine.bus.get().unwrap().subscribe();

    Engine::request_internal_transition(
        &mut engine.inner.lock(),
        TransitionKind::Suspend,
        race_start_params(),
    );
    assert!(engine.internal_transition_tick(&tokio::runtime::Handle::current()));
    let transition = timeout(Duration::from_secs(5), async {
        let mut sequence = Vec::new();
        loop {
            let frame = events.recv().await.unwrap();
            let Event::Status {
                state,
                attempt_id,
                active_encode,
                ..
            } = &frame.params
            else {
                continue;
            };
            let starting_transition = active_encode.as_ref().is_some_and(|encode| {
                encode
                    .capture
                    .as_ref()
                    .is_some_and(|capture| capture.transition.is_some())
            });
            sequence.push((*state, attempt_id.clone()));
            if *state == StreamState::Streaming && !starting_transition {
                return sequence;
            }
        }
    })
    .await
    .expect("standby graph reached Streaming");
    let lifecycle = engine.lifecycle.lock().await;
    let projected = engine
        .inner
        .lock()
        .current_params
        .as_ref()
        .and_then(|params| params.input_id.clone());
    drop(lifecycle);
    engine.stop(None).await.unwrap();

    let expected = Some(serde_json::from_value(id).unwrap());
    assert_eq!(projected.as_deref(), Some(crate::engine::STANDBY_LEG_ID));
    assert_eq!(
        transition,
        vec![
            (StreamState::Streaming, expected.clone()),
            (StreamState::Streaming, expected)
        ]
    );
}

#[tokio::test]
async fn committed_owner_survives_a_config_rebuild_while_cancel_is_waiting() {
    use cerastream_ipc::dispatch::{handle_method, HandshakeConfig};

    let (engine, probe, server) = setup();
    let mut a = Peer::connect(&server).await;
    let mut b = Peer::connect(&server).await;
    let id = a.prepare().await;
    assert_eq!(
        a.call("start", start_with(&id)).await["result"]["attempt_id"],
        id
    );

    let (release, wait) = tokio::sync::oneshot::channel();
    let entered = Arc::new(Notify::new());
    let transport = Arc::new(GatedConnect {
        entered: entered.clone(),
        release: parking_lot::Mutex::new(Some(wait)),
        closed: probe.stopped.clone(),
    });
    engine.set_test_session_factory(Arc::new(move || {
        let session = Session::fake(transport.clone());
        session.produced.store(2, Ordering::Relaxed);
        session.liveness.record(1);
        session.liveness.record(2);
        Ok(session)
    }));
    b.call("subscribe-events", json!({"topics":["status"]}))
        .await;
    a.send("change-config", json!({"resolution": "1280x720"}))
        .await;
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();

    let cfg = HandshakeConfig::default();
    let cancel = handle_method(
        engine.as_ref(),
        &cfg,
        true,
        "cancel-start",
        Some(json!({"attempt_id": id})),
    );
    tokio::pin!(cancel);
    queue(cancel.as_mut()).await;
    release.send(()).unwrap();
    assert_eq!(a.next().await["result"]["phase"], "applied");
    let cancelled = cancel.await.unwrap();
    assert!(
        matches!(cancelled, cerastream_ipc::Dispatch::Reply(value) if value["attempt_id"] == id)
    );

    let events = [
        b.next().await,
        b.next().await,
        b.next().await,
        b.next().await,
    ];
    for (event, expected) in events
        .iter()
        .zip(["starting", "streaming", "stopping", "idle"])
    {
        assert_eq!(event["params"]["state"], expected);
        if expected != "idle" {
            assert_eq!(event["params"]["attempt_id"], id);
        }
    }
    assert_eq!(engine.inner.lock().counter, 2);
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 2);
}
