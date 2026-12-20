//! E3: a busy audio meter never parks an IPC worker.
//!
//! Each test serves a real `Engine` through a real `IpcServer` on a two-worker
//! runtime of its own, and drives its clients from another runtime. No run loop
//! runs, so no tick takes `inner` or the meter: `authority_tick` and
//! `audio_meter_tick` are called only from `run.rs`, and here only by the test,
//! while nothing is held. Plain threads hold the locks until after the
//! assertions, the way a tick waiting for `inner` (or device work) holds the
//! meter. Every wait is bounded and nothing sleeps.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use cerastream_core::graph::ElementSpec;
use cerastream_core::preview::{build_meter_sidecar_spec, MeterSidecarPipeline};
use cerastream_ipc::messages::AudioBackendWire;
use cerastream_ipc::server::{bind_at, IpcServer};
use cerastream_ipc::{ProcessErrorCode, ProcessErrorSource};
use gstreamer as gst;
use gstreamer::glib::translate::UnsafeFrom;
use gstreamer::prelude::*;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::UnixStream;
use tokio::runtime::Runtime;
use tokio::time::timeout;

use super::*;
use crate::engine::audio_mix_tests::harness::NullTransport;
use crate::engine::meter_bridge::seam;
use crate::engine::start_attempt::LegacyStream;
use crate::engine::{Config, Engine, HardwareKind, Session};

const WAIT: Duration = Duration::from_secs(5);
/// Two opaque ALSA PCMs (`plugin:address`), so the target resolves without a card.
const A: &str = "e3tone:a";
const B: &str = "e3tone:b";
/// A's and B's readings: the retarget reuses the input id, so only these tell them apart.
const A_RMS: f64 = -6.0;
const B_RMS: f64 = -30.0;
/// The cards two `reload-config` calls ask the idle meter to try first.
const PICK_A: &str = "hw:CARD=e3picka";
const PICK_B: &str = "hw:CARD=e3pickb";

type Release = fn(&gst::Pipeline) -> mpsc::Receiver<Option<Instant>>;

struct Rig {
    engine: Arc<Engine>,
    path: PathBuf,
    server: Option<Runtime>,
}

impl Rig {
    fn new() -> Self {
        Self::with_workers(2)
    }

    fn with_workers(workers: usize) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("cs-e3-{}-{n}.sock", std::process::id()));
        // Two blocking threads: one for the meter job that waits, one for other work.
        let server = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .expect("server runtime");
        let _entered = server.enter();
        let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
        let ipc = IpcServer::with_default_handshake(engine.clone());
        engine.set_bus(ipc.event_bus());
        let listener = bind_at(&path).expect("bind the test socket");
        server.spawn(ipc.serve(listener));
        drop(_entered);
        Self {
            engine,
            path,
            server: Some(server),
        }
    }

    fn handle(&self) -> tokio::runtime::Handle {
        self.server
            .as_ref()
            .expect("a live server")
            .handle()
            .clone()
    }

    /// Run the clients on a runtime of their own, so a parked server worker can
    /// never strand the test's own reads and timers.
    fn clients<F: Future<Output = ()>>(&self, body: impl FnOnce(PathBuf) -> F) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("client runtime")
            .block_on(body(self.path.clone()));
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown_background();
        }
        let _ = std::fs::remove_file(&self.path);
    }
}

#[derive(Clone, Copy)]
enum Lock {
    Inner,
    Meter,
    Monitor,
}

/// A lock a plain thread holds until this is dropped.
struct Held {
    release: Option<mpsc::Sender<()>>,
    holder: Option<JoinHandle<()>>,
}

fn hold(engine: &Arc<Engine>, lock: Lock) -> Held {
    let (taken, held) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let engine = Arc::clone(engine);
    let holder = std::thread::spawn(move || match lock {
        Lock::Inner => {
            let _inner = engine.inner.lock();
            taken.send(()).expect("the test waits for the hold");
            let _ = released.recv();
        }
        Lock::Meter => {
            let _meter = engine.audio_meter.lock();
            taken.send(()).expect("the test waits for the hold");
            let _ = released.recv();
        }
        Lock::Monitor => {
            let _monitor = engine.audio_monitor.lock();
            taken.send(()).expect("the test waits for the hold");
            let _ = released.recv();
        }
    });
    held.recv_timeout(WAIT).expect("the holder takes its lock");
    Held {
        release: Some(release),
        holder: Some(holder),
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        drop(self.release.take());
        if let Some(holder) = self.holder.take() {
            let _ = holder.join();
        }
    }
}

struct Peer {
    read: BufReader<OwnedReadHalf>,
    write: OwnedWriteHalf,
    last: u64,
}

impl Peer {
    async fn open(path: &Path) -> Self {
        let (read, write) = UnixStream::connect(path)
            .await
            .expect("connect")
            .into_split();
        Self {
            read: BufReader::new(read),
            write,
            last: 0,
        }
    }

    async fn connect(path: &Path, what: &str) -> Self {
        let mut peer = Self::open(path).await;
        let hello = peer.hello().await;
        peer.reply(hello, what).await;
        peer
    }

    async fn send(&mut self, method: &str, params: Value) -> u64 {
        self.last += 1;
        let request = json!({"jsonrpc":"2.0","id":self.last,"method":method,"params":params});
        self.write
            .write_all(format!("{request}\n").as_bytes())
            .await
            .expect("send");
        self.last
    }

    /// Answered by the dispatcher itself: it takes neither `inner` nor the meter.
    async fn hello(&mut self) -> u64 {
        self.send(
            "hello",
            json!({"protocol":"cerastream-ipc/1","client":"e3-busy-meter"}),
        )
        .await
    }

    async fn next(&mut self) -> Value {
        let mut line = String::new();
        assert_ne!(
            self.read.read_line(&mut line).await.expect("read"),
            0,
            "EOF"
        );
        serde_json::from_str(&line).expect("a JSON line")
    }

    async fn line(&mut self, what: &str) -> Value {
        let line = timeout(WAIT, self.next()).await;
        line.unwrap_or_else(|elapsed| panic!("{what}: {elapsed:?}"))
    }

    /// The next line, which must be the reply to `id`: nothing comes before it.
    async fn reply(&mut self, id: u64, what: &str) -> Value {
        let line = self.line(what).await;
        assert_eq!(line["id"], id, "{what}: {line}");
        line
    }

    /// The lines that come before the reply to a `hello` sent now.
    async fn before_reply(&mut self, what: &str) -> Vec<Value> {
        let hello = self.hello().await;
        let mut lines = Vec::new();
        loop {
            let line = self.line(what).await;
            if line["id"] == hello {
                return lines;
            }
            lines.push(line);
        }
    }

    async fn subscribe_audio(&mut self, what: &str) {
        self.subscribe("audio-level", what).await;
    }

    async fn subscribe(&mut self, topic: &str, what: &str) {
        let id = self
            .send("subscribe-events", json!({"topics":[topic]}))
            .await;
        let reply = self.reply(id, what).await;
        assert_eq!(reply["result"]["subscribed"], json!([topic]));
    }
}

fn error_event(reason: String) -> Event {
    Event::Error {
        seq: 0,
        code: ProcessErrorCode::SrtConnectFailed,
        source: ProcessErrorSource::Engine,
        reason: Some(reason),
        selected: false,
        capture_cause: None,
    }
}

fn wire_target(device: &str) -> WireTarget {
    WireTarget {
        input_id: "mic".into(),
        device: device.into(),
        backend: Some(AudioBackendWire::Alsa),
    }
}

fn reading(line: &Value) -> (Value, Value) {
    let input = &line["params"]["inputs"][0];
    (input["input_id"].clone(), input["rms_db"][0].clone())
}

fn targets(device: &str) -> Value {
    json!({"targets":[{"input_id":"mic","device":device,"backend":"alsa"}]})
}

/// A release that completes at once, as a healthy card's does.
fn released(pipeline: &gst::Pipeline) -> mpsc::Receiver<Option<Instant>> {
    pipeline.set_state(gst::State::Null).expect("NULL");
    let (released, ack) = mpsc::channel();
    released
        .send(Some(Instant::now()))
        .expect("release receiver");
    ack
}

/// A real sidecar pipeline whose `level` posts nothing: the only reading on its bus
/// is the one [`post_reading`] puts there, so A's and B's readings are exact.
fn tone(device: &str, release: Release) -> MeterSidecarPipeline {
    let mut spec = build_meter_sidecar_spec(device);
    spec.elements[0] = ElementSpec::new("audiotestsrc").prop("is-live", "true");
    for element in &mut spec.elements {
        if element.factory == "level" {
            element.props.push(("post-messages".into(), "false".into()));
        }
    }
    let mut sidecar = MeterSidecarPipeline::realize_with_release_for_test(&spec, device, release)
        .expect("a test sidecar realizes");
    assert!(sidecar.open(), "the test sidecar plays");
    sidecar
}

fn post_reading(sidecar: &MeterSidecarPipeline, rms: f64) {
    post_level(sidecar.pipeline(), rms);
}

fn post_level(pipeline: &gst::Pipeline, rms: f64) {
    let mut reading = gst::Structure::new_empty("level");
    for (field, db) in [("rms", rms), ("peak", rms + 3.0)] {
        let array = gst::glib::ValueArray::new([db]).to_value().into_raw();
        // SAFETY: the array owns one plain double that nothing else refers to, so it
        // may move to the bus thread; glib marks every boxed `GValueArray` `!Send`.
        reading.set_value(field, unsafe { gst::glib::SendValue::unsafe_from(array) });
    }
    pipeline
        .bus()
        .expect("a sidecar bus")
        .post(gst::message::Element::builder(reading).build())
        .expect("post the reading");
}

/// Install `sidecar` as the open capture of `device`'s target with one reading
/// queued, as the factory would once that card opened: the engine's factory opens
/// real cards only.
fn open_capture(engine: &Engine, device: &str, rms: f64, release: Release) {
    let sidecar = tone(device, release);
    post_reading(&sidecar, rms);
    let mut meter = engine.audio_meter.lock();
    let capture = meter
        .targets
        .captures
        .iter_mut()
        .find(|capture| capture.device == device)
        .expect("a capture for the target");
    capture.live = Some(Live {
        host: AudioMeterHost::new(sidecar, None),
        route: CaptureRoute::new(AudioBackend::Alsa, &MeterTarget::opaque(device.to_owned())),
        owning_since: None,
        node_answered: None,
        node_stopped: false,
    });
}

/// Oracle 1: with `inner` and the meter both held (the tick holds the meter while
/// it waits for `inner`), an audio-only subscribe is answered with no hydration, a
/// request on its socket that takes neither lock is answered, and a new client is
/// served. No Stop here: a Stop needs `inner`.
#[test]
fn a_busy_meter_and_inner_leave_a_subscriber_and_a_new_client_served() {
    let rig = Rig::new();
    let _inner = hold(&rig.engine, Lock::Inner);
    let _meter = hold(&rig.engine, Lock::Meter);
    rig.clients(|path| async move {
        let mut subscriber = Peer::connect(&path, "the subscriber connects").await;
        subscriber
            .subscribe_audio(
                "an audio-only subscribe is answered while inner and the meter are held",
            )
            .await;
        let hello = subscriber.hello().await;
        subscriber
            .reply(
                hello,
                "with inner and the meter held, the subscriber's next request is answered \
                 and no hydration comes before it",
            )
            .await;
        Peer::connect(
            &path,
            "with inner and the meter held, a new client's hello is answered",
        )
        .await;
    });
}

/// Oracle 2: with only the meter held and the engine idle, a Stop sent after an
/// audio-only subscribe on the same socket is read and answered. An idle Stop has
/// nothing current and nothing retiring, so it takes no meter lock itself.
#[test]
fn a_busy_meter_leaves_an_idle_stop_answered_on_the_subscribers_socket() {
    let rig = Rig::new();
    let _meter = hold(&rig.engine, Lock::Meter);
    rig.clients(|path| async move {
        let mut operator = Peer::connect(&path, "the operator connects").await;
        operator
            .subscribe_audio("an audio-only subscribe is answered while the meter is held")
            .await;
        let stop = operator.send("stop", Value::Null).await;
        let reply = operator
            .reply(
                stop,
                "with the meter held, a Stop sent after an audio subscribe is read and answered",
            )
            .await;
        assert_eq!(reply["result"], json!({"state":"idle"}));
    });
}

/// Oracle 3: after `set-meter-targets` B is acknowledged, no subscriber is ever
/// hydrated with A's reading under the reused id: not while the meter is free and
/// not while it is busy. B's live reading then reaches the subscribers present and
/// holds steady; a subscriber that found the meter busy gets the owed snapshot, B,
/// from a tick that has nothing new of its own to send.
#[test]
fn a_retarget_never_hydrates_the_old_reading_and_the_new_one_follows_a_busy_meter() {
    gst::init().expect("GStreamer");
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    engine.audio_meter.lock().set_targets(&[wire_target(A)]);
    open_capture(&engine, A, A_RMS, released);
    engine.audio_meter_tick();
    rig.clients(|path| async move {
        let mut seeded = Peer::connect(&path, "the first subscriber connects").await;
        seeded
            .subscribe_audio("a subscribe before the retarget is answered")
            .await;
        let hydration = seeded
            .line("a subscriber before the retarget is hydrated with A's reading")
            .await;
        assert_eq!(reading(&hydration), (json!("mic"), json!(A_RMS)));
        let retarget = seeded.send("set-meter-targets", targets(B)).await;
        seeded
            .reply(retarget, "set-meter-targets B is acknowledged")
            .await;

        let mut fresh = Peer::connect(&path, "the second subscriber connects").await;
        fresh
            .subscribe_audio("a subscribe after the retarget is answered")
            .await;
        let hello = fresh.hello().await;
        fresh
            .reply(
                hello,
                "after the retarget's acknowledgement a new subscriber gets no hydration of A's reading",
            )
            .await;

        // B's reading reaches the subscribers present, then holds steady: the meter
        // coalesces it, so from here only an owed snapshot sends it again.
        open_capture(&engine, B, B_RMS, released);
        let now = Instant::now();
        tick::tick_at(&engine, now);
        for (peer, who) in [(&mut fresh, "fresh"), (&mut seeded, "seeded")] {
            let level = peer
                .line("B's live reading reaches every subscriber once the meter is free")
                .await;
            assert_eq!(reading(&level), (json!("mic"), json!(B_RMS)), "{who}: {level}");
        }

        let meter = hold(&engine, Lock::Meter);
        let mut busy = Peer::connect(&path, "the third subscriber connects").await;
        busy.subscribe_audio("a subscribe is answered while the meter is held after the retarget")
            .await;
        let hello = busy.hello().await;
        busy.reply(
            hello,
            "with the meter held after the retarget, the subscriber's next request is answered \
             and no hydration comes before it",
        )
        .await;
        drop(meter);

        // Nothing changed, so the tick itself sends nothing: only the snapshot the busy
        // subscriber was owed reaches it, and it is B, never A.
        tick::tick_at(&engine, now);
        let owed = busy
            .line("the snapshot a busy subscriber was owed follows within the tick")
            .await;
        assert_eq!(reading(&owed), (json!("mic"), json!(B_RMS)), "{owed}");
    });
}

/// Oracles 4 to 6: two `method` calls waiting for a held meter leave the runtime
/// serving other sockets. The first is read behind an older line still blocked on
/// its socket (base would not have read it), the second comes on another socket,
/// then a new client says hello. Run inline, each call parks a server worker; with
/// both parked no socket is served, so the old path fails here whichever worker
/// drove I/O last. The seam proves each call reached the meter wait first.
///
/// The two requests write different values. An `error` line published while the
/// meter is held precedes both replies, the seam counts a finished write for every
/// reply read, and the caller checks the second write landed last. Meanwhile other
/// blocking work still gets a thread: one meter job at a time holds one. `acked`
/// checks each reply's result against its request.
fn waiting_calls_leave_other_sockets_served(
    rig: &Rig,
    method: &'static str,
    requests: [Value; 2],
    property: &'static str,
    acked: fn(&Value, &Value),
) {
    let (mut entered, mut applied) = seam::arm(&rig.engine.audio_meter);
    let engine = Arc::clone(&rig.engine);
    let server = rig.handle();
    let meter = hold(&engine, Lock::Meter);
    let [first_request, second_request] = requests;
    rig.clients(|path| async move {
        let mut first = Peer::connect(&path, "the first caller connects").await;
        first
            .subscribe("error", "the first setter subscribes to errors")
            .await;
        engine.publish(error_event("x".repeat(2 << 20)));
        let started = timeout(WAIT, first.read.fill_buf()).await;
        assert!(
            matches!(&started, Ok(Ok(bytes)) if !bytes.is_empty() && !bytes.contains(&b'\n')),
            "a 2 MiB line is in progress and blocked on the first socket"
        );
        let first_call = first.send(method, first_request.clone()).await;
        timeout(WAIT, entered.recv())
            .await
            .expect("the first call is read behind its blocked line and reaches the meter lock");

        let served = timeout(WAIT, async {
            let mut second = Peer::open(&path).await;
            second.hello().await;
            second.next().await;
            second
                .send("subscribe-events", json!({"topics":["error"]}))
                .await;
            second.next().await;
            let second_call = second.send(method, second_request.clone()).await;
            entered.recv().await;
            let mut third = Peer::open(&path).await;
            let hello = third.hello().await;
            (second, second_call, third.next().await["id"] == hello)
        })
        .await;
        let (mut second, second_call, answered) = served.expect(property);
        assert!(answered, "the new client's first line answers its hello");

        // Published while the meter is held, so before either write: no reply may
        // come before it on either socket. Read while the meter is still held,
        // because a queued reply outranks an event line that has not started.
        engine.publish(error_event("delimiter".into()));
        let line = second.line("the delimiter reaches the second socket").await;
        assert!(delimits(&line), "{ACK_ORDER}: {line}");
        let blocked = first
            .line("the first socket's blocked line completes")
            .await;
        assert_eq!(blocked["params"]["type"], "error");
        let line = first.line("the delimiter reaches the first socket").await;
        assert!(delimits(&line), "{ACK_ORDER}: {line}");
        let (ran, probe) = tokio::sync::oneshot::channel();
        drop(server.spawn_blocking(move || ran.send(())));
        let probed = timeout(WAIT, probe).await;
        assert!(matches!(probed, Ok(Ok(()))), "{BLOCKING}");

        drop(meter);
        let ack = second
            .reply(
                second_call,
                "the second call is answered once the meter is free",
            )
            .await;
        let mut writes = finished(&mut applied);
        assert!(
            writes >= 1,
            "{ACK_ORDER}: {writes} writes before the first reply"
        );
        acked(&ack["result"], &second_request);
        let ack = first
            .reply(
                first_call,
                "the first call is answered after its socket's older line",
            )
            .await;
        writes += finished(&mut applied);
        assert!(
            writes >= 2,
            "{ACK_ORDER}: {writes} writes before the second reply"
        );
        acked(&ack["result"], &first_request);
    });
}

const ACK_ORDER: &str = "a meter call is acknowledged only after its write";
const BLOCKING: &str = "other blocking work gets a thread while meter calls wait";

fn delimits(line: &Value) -> bool {
    line.get("id").is_none() && line["params"]["reason"] == "delimiter"
}

/// The meter writes finished since the last call.
fn finished(applied: &mut tokio::sync::mpsc::UnboundedReceiver<()>) -> usize {
    std::iter::from_fn(|| applied.try_recv().ok()).count()
}

/// Oracle 4: `set-meter-targets`; each acknowledgement echoes its own targets.
#[test]
fn set_meter_targets_waiting_for_a_busy_meter_leave_other_sockets_served() {
    let rig = Rig::new();
    waiting_calls_leave_other_sockets_served(
        &rig,
        "set-meter-targets",
        [targets(A), targets(B)],
        "set-meter-targets calls waiting for a held meter leave the runtime serving other sockets",
        |result, request| assert_eq!(result, request),
    );
    let list = rig.engine.audio_meter.lock().targets.list.clone();
    assert_eq!(list[0].device, B, "the second write lands last");
}

/// Oracle 5: an idle `reload-config` naming the meter's preferred card.
#[test]
fn idle_reload_meter_preferences_waiting_for_a_busy_meter_leave_other_sockets_served() {
    let rig = Rig::new();
    let pick = |device| json!({"audio": {"meter_device": device}});
    waiting_calls_leave_other_sockets_served(
        &rig,
        "reload-config",
        [pick(PICK_A), pick(PICK_B)],
        "idle reload-config meter preferences waiting for a held meter leave the runtime \
         serving other sockets",
        |result, request| {
            assert!(
                result.get("live").is_none(),
                "the idle path answered: {result}"
            );
            assert_eq!(result["applied"]["audio"], request["audio"], "{result}");
        },
    );
    let preferred = rig
        .engine
        .audio_meter
        .lock()
        .preferred_device()
        .map(str::to_owned);
    assert_eq!(
        preferred.as_deref(),
        Some(PICK_B),
        "the second write lands last"
    );
}

/// Oracle 6: the same through a `live_only` reload of the current stream, which
/// sets the preference after its `inner` section.
#[test]
fn live_reload_meter_preferences_waiting_for_a_busy_meter_leave_other_sockets_served() {
    gst::init().expect("GStreamer");
    let rig = Rig::new();
    let legacy = LegacyStream::new().expect("a stream identity");
    let stream = serde_json::to_value(&legacy.id).expect("a wire stream id");
    {
        let mut inner = rig.engine.inner.lock();
        inner.session = Some(Session::fake(Arc::new(NullTransport)));
        inner.legacy_stream = Some(legacy);
    }
    let pick = |device| json!({"live_only": true, "stream_id": stream.clone(), "audio": {"meter_device": device}});
    waiting_calls_leave_other_sockets_served(
        &rig,
        "reload-config",
        [pick(PICK_A), pick(PICK_B)],
        "live reload-config meter preferences waiting for a held meter leave the runtime \
         serving other sockets",
        |result, request| {
            assert_eq!(
                result["live"], "applied",
                "the live path answered: {result}"
            );
            assert_eq!(result["applied"]["audio"], request["audio"], "{result}");
        },
    );
    let preferred = rig
        .engine
        .audio_meter
        .lock()
        .preferred_device()
        .map(str::to_owned);
    assert_eq!(
        preferred.as_deref(),
        Some(PICK_B),
        "the second write lands last"
    );
}

#[path = "busy_meter/tick.rs"]
mod tick;

#[path = "busy_meter/dropped_reload.rs"]
mod dropped_reload;

#[path = "busy_meter/program.rs"]
mod program;

#[path = "busy_meter/joiner.rs"]
mod joiner;

#[path = "busy_meter/handback.rs"]
mod handback;

#[path = "busy_meter/real_stop.rs"]
mod real_stop;

#[path = "busy_meter/ended.rs"]
mod ended;

#[path = "busy_meter/offload.rs"]
mod offload;

#[path = "busy_meter/stalled_open.rs"]
mod stalled_open;
