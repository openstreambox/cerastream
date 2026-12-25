//! Camera recovery against a matched Stop and a held camera (Todos 53, 56,
//! 63, 64, 67, 86 and B-P12), through real GStreamer elements on the host and
//! the real IPC server.
//!
//! Order comes only from held seams and observed events; `BOUND` only limits
//! a wait. A native open of a file-backed camera is counted by the kernel
//! (`IN_OPEN`) as it happens.

use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::path::PathBuf;

use cerastream_core::graph::{ElementSpec, GraphSpec, Resolution};
use cerastream_core::sources::{
    stable_identity, CapsEntry, DeviceRegistry, DiscoveredDevice, NullSink,
};
use cerastream_ipc::error::{CaptureCause, ProcessErrorCode};
use cerastream_ipc::messages::CompositionConfig;
use gst::glib;
use gst::subclass::prelude::*;
use gstreamer as gst;
use rustix::fs::inotify;

use super::*;
use crate::engine::capture::{realize_capture_leg_into, CaptureLegBuild, CaptureLegTarget};
use crate::engine::capture_rebind::bus_error::{
    capture_leg_element_name, name_capture_leg_elements, CaptureErrorRouter,
};
use crate::engine::capture_rebind::{CaptureRebindCtx, PUSH_HELD, REJOIN_SPEC};
use crate::engine::capture_resilience::OwnedCaptureLegBuild;
use crate::engine::composition::geometry::pad_rectangle;
use crate::engine::composition::{CompositionSession, STEP_HELD, WRITE_HELD};
use crate::engine::pipeline::bus_loop;
use crate::engine::start_attempt::LegacyStream;
use crate::engine::stop_ledger::StopRecord;
use crate::engine::{Leg, StreamingLevelTap};

const BOUND: Duration = Duration::from_secs(10);

#[path = "stop_camera/inventory_close.rs"]
mod inventory_close;
#[path = "stop_camera/late_close.rs"]
mod late_close;
#[path = "stop_camera/retirement_handoff.rs"]
mod retirement_handoff;
#[path = "stop_camera/slow_camera.rs"]
mod slow_camera;

/// What the graph saw: a pad request or an added element, with whether the
/// Stop was already accepted when it happened.
type Seen = Arc<parking_lot::Mutex<Vec<(String, bool)>>>;

/// A committed legacy stream composing two cameras on a real `compositor`:
/// the primary live on `sink_0`; the secondary live on `sink_1`, or degraded
/// and back in discovery, its rejoin realizing `rejoin`.
struct Cameras {
    engine: Arc<Engine>,
    server: Server,
    stream: Value,
    record: Arc<StopRecord>,
    pipeline: gst::Pipeline,
    compositor: gst::Element,
    primary: DiscoveredDevice,
    secondary: DiscoveredDevice,
    params: StartParams,
}

/// The runner parked before its next pass, so a matched session stays
/// installed until the test lets it go.
struct Parked {
    _entered: mpsc::Receiver<()>,
    resume: mpsc::Sender<()>,
}

impl Cameras {
    fn new(live_secondary: bool, rejoin: GraphSpec) -> Self {
        Self::composed(live_secondary, rejoin, json!({"layout":"pip-top-right"}))
    }

    fn composed(live_secondary: bool, rejoin: GraphSpec, layout: Value) -> Self {
        Self::on(HardwareKind::Rk3588, live_secondary, rejoin, layout)
    }

    /// The same two cameras on platform `kind`.
    fn on(kind: HardwareKind, live_secondary: bool, rejoin: GraphSpec, layout: Value) -> Self {
        gst::init().unwrap();
        // Each fixture owns ids no sibling test's stand-in shares: an open hold is
        // looked up by element name, so a shared id would let a sibling steal it.
        static INSTANCE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let instance = INSTANCE.fetch_add(1, Ordering::Relaxed);
        let engine = Arc::new(Engine::new(Config::default(), kind));
        let server = Server::new(engine.clone());
        let primary =
            DiscoveredDevice::video("primary", &format!("/dev/video{}", 100 + instance * 2));
        let secondary =
            DiscoveredDevice::video("secondary", &format!("/dev/video{}", 101 + instance * 2));
        discover(&engine, &[&primary, &secondary]);
        let mut config = layout;
        config["secondary_input_id"] = json!(secondary.id);
        let current: CompositionConfig = serde_json::from_value(config).unwrap();
        let mut params = race_start_params();
        params.pipeline = "auto".into();
        params.input_id = Some(primary.id.clone());
        params.composition = Some(current.clone());
        let frame = crate::engine::session::resolve_overrides(&params)
            .unwrap()
            .resolution
            .map_or((640, 480), Resolution::dims);
        let compositor = gst::ElementFactory::make("compositor").build().unwrap();
        let mut session = Session::fake(Arc::new(BuildTransport { fail: false }));
        session.mode = crate::engine::SessionMode::Composition;
        session.switch = None;
        session.pipeline.add(&compositor).unwrap();
        for (device, pad) in [(&primary, 0), (&secondary, 1)] {
            let target = CaptureLegTarget::Compositor {
                element: compositor.clone(),
                pad_index: pad,
                alpha: if pad == 1 { current.alpha } else { None },
                rectangle: pad_rectangle(&current, pad, frame),
            };
            session.capture_targets.insert(device.id.clone(), target);
        }
        let mut live = vec![(&primary, 0)];
        if live_secondary {
            live.push((&secondary, 1));
        } else {
            session.degraded_inputs.push(secondary.id.clone());
        }
        for (device, index) in live {
            let target = session.capture_targets[&device.id].clone();
            let leg = realize_capture_leg_into(
                &session.pipeline,
                &target,
                &named(&device.id, source()),
                index,
            )
            .unwrap();
            session.legs.push(Leg {
                id: device.id.clone(),
                sink_pad: leg.sink_pad,
                elements: leg.elements,
                is_capture: true,
                held_device: None,
                source_mode: None,
            });
        }
        session.composition = Some(CompositionSession::fake(
            compositor.clone(),
            primary.id.clone(),
            current,
            Arc::default(),
        ));
        let mut ctx = CaptureRebindCtx::fake_degraded_selected(&secondary.id);
        ctx.degraded_selected = None;
        ctx.capture_causes.clear();
        let resolved =
            crate::engine::session::resolve_session_encode(engine.platform, &params).unwrap();
        ctx.builds.insert(
            secondary.id.clone(),
            OwnedCaptureLegBuild::from_build(&CaptureLegBuild {
                out_caps: "video/x-raw",
                intent: resolved.intent,
                selected: Some(&secondary.id),
                overrides: &resolved.overrides,
                plan: engine.plan,
                video: resolved.video,
                input_mode: None,
            }),
        );
        session.rebind = Some(ctx);
        let pipeline = session.pipeline.clone();
        REJOIN_SPEC
            .lock()
            .push((pipeline.clone(), named(&secondary.id, rejoin)));
        let mut owner = LegacyStream::new().unwrap();
        owner.mark_committed();
        let stream = json!(owner.id);
        let record = Arc::clone(&owner.record);
        {
            let mut inner = engine.inner.lock();
            inner.state = StreamState::Streaming;
            inner.legacy_stream = Some(owner);
            inner.session = Some(session);
            inner.current_params = Some(params.clone());
            engine.publish_lifecycle(&inner, Event::status(StreamState::Streaming, false, None));
        }
        Self {
            engine,
            server,
            stream,
            record,
            pipeline,
            compositor,
            primary,
            secondary,
            params,
        }
    }

    fn has_leg(&self, id: &str) -> bool {
        self.engine
            .inner
            .lock()
            .session
            .as_ref()
            .is_some_and(|session| session.legs.iter().any(|leg| leg.id == id))
    }

    fn degraded(&self, id: &str) -> bool {
        self.engine
            .inner
            .lock()
            .session
            .as_ref()
            .is_some_and(|session| {
                session
                    .degraded_inputs
                    .iter()
                    .any(|degraded| degraded == id)
            })
    }

    fn source_of(&self, id: &str) -> gst::Element {
        self.engine
            .inner
            .lock()
            .session
            .as_ref()
            .unwrap()
            .legs
            .iter()
            .find(|leg| leg.id == id)
            .unwrap()
            .elements[0]
            .clone()
    }

    /// Hold `step` on this graph at its entry (`false`) or once admitted (`true`).
    fn hold(
        &self,
        step: &'static str,
        admitted: bool,
    ) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered) = oneshot::channel();
        let (resume, resume_rx) = mpsc::channel();
        STEP_HELD.lock().push((
            self.pipeline.clone(),
            step,
            admitted,
            (entered_tx, resume_rx),
        ));
        (entered, resume)
    }

    fn still_held(&self, step: &'static str, admitted: bool) -> bool {
        STEP_HELD
            .lock()
            .iter()
            .any(|(at, name, phase, _)| at == &self.pipeline && *name == step && *phase == admitted)
    }

    fn tick(&self) -> std::thread::JoinHandle<()> {
        let engine = Arc::clone(&self.engine);
        std::thread::spawn(move || engine.capture_rebind_tick())
    }

    fn vanish(&self) {
        let now = std::time::Instant::now();
        let mut registry = self.engine.device_registry_guard();
        registry.observe_removed(&self.secondary.id, now);
        registry.flush(now);
    }

    /// Pad requests on the compositor and elements added to the live graph,
    /// recorded when they happen, each with whether the Stop was accepted then.
    fn watch(&self) -> Seen {
        let seen = Seen::default();
        let (pads, record) = (Arc::clone(&seen), Arc::clone(&self.record));
        self.compositor.connect_pad_added(move |_, pad| {
            pads.lock()
                .push((format!("pad {}", pad.name()), record.accepted()));
        });
        let (elements, record) = (Arc::clone(&seen), Arc::clone(&self.record));
        self.pipeline
            .connect_deep_element_added(move |_, _, element| {
                elements
                    .lock()
                    .push((format!("element {}", element.name()), record.accepted()));
            });
        seen
    }

    fn park_runner(&self) -> Parked {
        let (entered_tx, entered) = mpsc::channel();
        let (resume, resume_rx) = mpsc::channel();
        *self.engine.runner.seams.pass_start.lock() = Some((entered_tx, resume_rx));
        Parked {
            _entered: entered,
            resume,
        }
    }

    /// An operator Stop on this stream over the Unix socket, once its
    /// acceptance published its cause. Its reply comes later.
    async fn matched_stop(&self, observer: &mut Peer) -> Peer {
        let mut stop = Peer::connect(&self.server).await;
        stop.send("stop", json!({"attempt_id":self.stream,"cause":"operator"}))
            .await;
        timeout(
            BOUND,
            until(observer, |frame| frame["stop_cause"] == "operator"),
        )
        .await
        .expect("the operator Stop was never accepted");
        stop
    }

    async fn retire(&self, observer: &mut Peer, parked: Parked) {
        parked.resume.send(()).unwrap();
        until_reaping(&self.engine, observer, |frame| frame["vacant"] == true).await;
    }

    /// A real `Error` from the secondary's source through this graph's real
    /// bus loop. An egress error after it is the barrier: the loop routes in
    /// order, so the transport error it publishes proves the first was routed.
    async fn bus_error(&self) -> Vec<Event> {
        let source = self.source_of(&self.secondary.id);
        let barrier = gst::ElementFactory::make("identity")
            .name("mux")
            .build()
            .unwrap();
        let mut events = self.engine.bus.get().unwrap().subscribe();
        let gst_bus = self.pipeline.bus().unwrap();
        for src in [&source, &barrier] {
            gst_bus
                .post(
                    gst::message::Error::builder(gst::ResourceError::Failed, "camera failed")
                        .src(src)
                        .build(),
                )
                .unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        let router = CaptureErrorRouter::new(Arc::clone(&self.engine.inner), gst_bus.clone());
        let looping = {
            let (stop, bus) = (Arc::clone(&stop), self.engine.bus.get().cloned());
            std::thread::spawn(move || {
                bus_loop(gst_bus, bus, StreamingLevelTap::default(), router, stop);
            })
        };
        let mut published = Vec::new();
        timeout(BOUND, async {
            loop {
                let event = events.recv().await.unwrap().params.clone();
                let barrier = matches!(
                    event,
                    Event::Error {
                        code: ProcessErrorCode::SrtConnectionLost,
                        ..
                    }
                );
                published.push(event);
                if barrier {
                    return;
                }
            }
        })
        .await
        .expect("the bus loop never routed its barrier");
        stop.store(true, Ordering::Release);
        joined(looping);
        published
    }
}

impl Drop for Cameras {
    fn drop(&mut self) {
        REJOIN_SPEC.lock().retain(|(at, _)| at != &self.pipeline);
        STEP_HELD.lock().retain(|(at, ..)| at != &self.pipeline);
    }
}

fn discover(engine: &Engine, devices: &[&DiscoveredDevice]) {
    let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    let now = std::time::Instant::now();
    for device in devices {
        registry.observe_added((*device).clone(), now);
    }
    registry.flush(now);
    *engine.device_registry_guard() = registry;
}

fn source() -> GraphSpec {
    let mut spec = GraphSpec::new();
    spec.push(ElementSpec::new("videotestsrc"));
    spec
}

fn named(id: &str, mut spec: GraphSpec) -> GraphSpec {
    name_capture_leg_elements(&mut spec, id);
    spec
}

/// A camera stand-in opened on `id`, at READY, refusing its next `refusals` closes.
fn camera_stand_in(id: &str, refusals: usize) -> HeldNull {
    let camera: HeldNull = glib::Object::builder()
        .property("name", capture_leg_element_name(id, 0))
        .build();
    camera.imp().refusals.store(refusals, Ordering::Release);
    camera.set_state(gst::State::Ready).unwrap();
    camera
}

/// Leave camera `id` with the release owner after it refused its close, and
/// have it keep refusing every retry until [`settle`].
fn hold_camera(engine: &Engine, id: &str) -> HeldNull {
    let camera = camera_stand_in(id, usize::MAX);
    assert!(
        !engine.kept_capture.close(&camera),
        "a refused close was confirmed"
    );
    camera
}

/// The held camera's refusal passes and its close lands.
fn settle(camera: &HeldNull) {
    camera.imp().refusals.store(0, Ordering::Release);
    camera.set_state(gst::State::Null).unwrap();
}

/// Hold `camera`'s next close inside its native transition.
fn hold_close(camera: &HeldNull) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
    let (entered, at) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    *camera.imp().hold.lock() = Some((entered, wait));
    (at, release)
}

/// The stand-in's element factory, so a capture spec can name it.
const HELD_FACTORY: &str = "cerastreamheldnull";

fn register_held() {
    static REGISTERED: std::sync::Once = std::sync::Once::new();
    REGISTERED.call_once(|| {
        gst::Element::register(None, HELD_FACTORY, gst::Rank::NONE, HeldNull::static_type())
            .unwrap();
    });
}

/// Hold the open (NULL to READY) of the stand-in a spec creates as `name`,
/// inside its native transition, until released.
fn hold_open(name: String) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
    register_held();
    let (entered, at) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    held_null::OPEN_HELD.lock().push((name, (entered, wait)));
    (at, release)
}

async fn reached(entered: oneshot::Receiver<()>, what: &str) {
    timeout(BOUND, entered)
        .await
        .unwrap_or_else(|_| panic!("{what} was never reached"))
        .unwrap();
}

fn joined(thread: std::thread::JoinHandle<()>) {
    tokio::task::block_in_place(|| thread.join()).expect("the thread joins");
}

/// Raw I420 frames in a file: a camera whose every native open the kernel
/// reports (`IN_OPEN`) when it happens.
struct Frames {
    path: PathBuf,
    opens: OwnedFd,
}

impl Frames {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "cerastream-camera-{tag}-{}.i420",
            std::process::id()
        ));
        std::fs::write(&path, vec![0_u8; 64 * 48 * 3 / 2 * 4]).unwrap();
        let opens =
            inotify::init(inotify::CreateFlags::CLOEXEC | inotify::CreateFlags::NONBLOCK).unwrap();
        inotify::add_watch(&opens, &path, inotify::WatchFlags::OPEN).unwrap();
        Self { path, opens }
    }

    fn spec(&self) -> GraphSpec {
        let mut spec = GraphSpec::new();
        let file =
            spec.push(ElementSpec::new("filesrc").prop("location", self.path.to_str().unwrap()));
        let parse = spec.push(
            ElementSpec::new("rawvideoparse")
                .prop("width", "64")
                .prop("height", "48")
                .prop("format", "i420")
                .prop("framerate", "30/1"),
        );
        spec.link(file, parse);
        spec
    }

    /// The opens since the last call, as the kernel queued them.
    fn opens(&self) -> usize {
        let mut buf = [MaybeUninit::uninit(); 1024];
        let mut events = inotify::Reader::new(&self.opens, &mut buf);
        let mut count = 0;
        loop {
            match events.next() {
                Ok(_) => count += 1,
                Err(rustix::io::Errno::AGAIN) => return count,
                Err(error) => panic!("inotify read: {error}"),
            }
        }
    }
}

impl Drop for Frames {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Todo 56, with Todo 64's observation: a matched operator Stop during the
/// rejoin's admitted probe lets that probe finish and release its camera, and
/// no later native step starts: no pad is requested, no source is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_rejoin_starts_no_native_step_after_a_matched_stop() {
    let cameras = Cameras::new(false, source());
    let seen = cameras.watch();
    let parked = cameras.park_runner();
    let (at_probe, probe) = cameras.hold("rejoin-probe", true);
    let tick = cameras.tick();
    reached(at_probe, "the rejoin's admitted probe").await;
    let (mut observer, _) = observe(&cameras.server).await;
    let _stop = cameras.matched_stop(&mut observer).await;
    probe.send(()).unwrap();
    joined(tick);
    let seen = seen.lock().clone();
    assert!(
        seen.is_empty(),
        "a native step started after the matched Stop: {seen:?}"
    );
    assert!(!cameras.has_leg(&cameras.secondary.id));
    assert!(
        !cameras
            .engine
            .kept_capture
            .holds(std::slice::from_ref(&cameras.secondary.id)),
        "the admitted probe never released its camera"
    );
    cameras.retire(&mut observer, parked).await;
}

/// Todo 56, the decide-then-act window: a rejoin past its early Stop read
/// that reaches its attach after an operator Stop matched is refused at that
/// step's admission: no pad is requested, no source is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_rejoin_step_reached_after_a_matched_stop_is_refused() {
    let cameras = Cameras::new(false, source());
    let seen = cameras.watch();
    let parked = cameras.park_runner();
    let (at_attach, attach) = cameras.hold("rejoin-attach", false);
    let tick = cameras.tick();
    reached(at_attach, "the rejoin's attach entry").await;
    let (mut observer, _) = observe(&cameras.server).await;
    let _stop = cameras.matched_stop(&mut observer).await;
    attach.send(()).unwrap();
    joined(tick);
    let seen = seen.lock().clone();
    assert!(
        seen.is_empty(),
        "a native step started after the matched Stop: {seen:?}"
    );
    assert!(!cameras.has_leg(&cameras.secondary.id));
    cameras.retire(&mut observer, parked).await;
}

/// Todo 56's control: with no Stop, the same admitted probe is followed by
/// the attach and the commit, before any Stop exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_rejoin_without_a_stop_attaches_after_its_probe() {
    let cameras = Cameras::new(false, source());
    let seen = cameras.watch();
    let (at_probe, probe) = cameras.hold("rejoin-probe", true);
    let tick = cameras.tick();
    reached(at_probe, "the rejoin's admitted probe").await;
    probe.send(()).unwrap();
    joined(tick);
    assert!(
        cameras.has_leg(&cameras.secondary.id),
        "the rejoin was not committed"
    );
    let seen = seen.lock().clone();
    assert!(
        seen.iter().any(|(event, _)| event == "pad sink_1")
            && seen.iter().all(|(_, accepted)| !accepted),
        "{seen:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_stop_publishes_quarantine_while_camera_rejoin_is_held() {
    let cameras = Cameras::new(false, source());
    let (mut observer, _) = observe(&cameras.server).await;
    let media = cameras
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .egress
        .clone();
    cameras
        .engine
        .set_change_deadlines(crate::engine::change_policy::ChangeDeadlines {
            teardown_ms: 0,
            ..crate::engine::change_policy::ChangeDeadlines::PRODUCTION
        });
    *cameras.engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(1));
    let (at_probe, probe) = cameras.hold("rejoin-probe", true);
    let tick = cameras.tick();
    reached(at_probe, "the admitted rejoin probe").await;
    let mut stop = Peer::connect(&cameras.server).await;
    let reply = stop.call("stop", Value::Null).await;
    assert!(reply.get("error").is_some(), "{reply}");
    assert!(!media.sends_closed.load(Ordering::Acquire));
    let end = timeout(
        Duration::from_secs(3),
        until(&mut observer, |f| {
            f["last_end"]["stream_id"] == cameras.stream
        }),
    )
    .await;
    let closed_at_end = media.sends_closed.load(Ordering::Acquire);
    drop(probe);
    joined(tick);
    let end = end.expect("ordinary Stop did not publish while camera rejoin held");
    assert_end(&end, &cameras.stream, "quarantined", "client");
    assert_view(&end, "stopping", Some(&cameras.stream), false);
    assert!(closed_at_end, "rejoin quarantine left media admission open");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_removal_does_not_block_stop_acceptance() {
    let cameras = Cameras::new(true, source());
    let (mut observer, _) = observe(&cameras.server).await;
    let mut stop = Peer::connect(&cameras.server).await;
    let source = cameras.source_of(&cameras.secondary.id);
    let (entered, at_remove) = oneshot::channel();
    let (release, held) = mpsc::channel::<()>();
    let gate = parking_lot::Mutex::new(Some((entered, held)));
    cameras.pipeline.connect_element_removed(move |_, element| {
        if element == &source {
            let blocked = gate.lock().take();
            if let Some((entered, held)) = blocked {
                let _notified = entered.send(());
                let _released = held.recv();
            }
        }
    });
    cameras.vanish();
    let tick = cameras.tick();
    reached(at_remove, "GStreamer removes the lost camera").await;
    if cameras.engine.inner.try_lock().is_none() {
        drop(release);
        joined(tick);
        panic!("camera removal held the engine lock across native work");
    }
    stop.send(
        "stop",
        json!({"attempt_id":cameras.stream,"cause":"operator"}),
    )
    .await;
    let accepted = timeout(
        Duration::from_secs(2),
        until(&mut observer, |f| f["stop_cause"] == "operator"),
    )
    .await;
    drop(release);
    joined(tick);
    accepted.expect("camera removal held the engine lock across native work");
    let reply = stop.next().await;
    assert_eq!(reply["result"]["outcome"], "released", "{reply}");
}

/// Todo 63: once an operator Stop matched, the supervision tick plans no
/// loss on the still-installed graph; the vanished camera stays in it for
/// the retirement to close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_loss_after_a_matched_stop_is_left_to_retirement() {
    let cameras = Cameras::new(true, source());
    let parked = cameras.park_runner();
    let (mut observer, _) = observe(&cameras.server).await;
    let _stop = cameras.matched_stop(&mut observer).await;
    cameras.vanish();
    joined(cameras.tick());
    let id = &cameras.secondary.id;
    assert!(
        cameras.has_leg(id) && !cameras.degraded(id),
        "the tick closed a camera after the matched Stop"
    );
    assert!(cameras.source_of(id).parent().is_some());
    cameras.retire(&mut observer, parked).await;
}

/// Todo 63's control: with no Stop, the same vanish degrades the camera.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_loss_without_a_stop_degrades_the_camera() {
    let cameras = Cameras::new(true, source());
    cameras.vanish();
    joined(cameras.tick());
    let id = &cameras.secondary.id;
    assert!(!cameras.has_leg(id) && cameras.degraded(id));
}

/// Todo 67: a real bus error on the still-installed graph after an operator
/// Stop matched closes nothing and publishes no capture notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_bus_loss_after_a_matched_stop_closes_nothing() {
    let cameras = Cameras::new(true, source());
    let parked = cameras.park_runner();
    let (mut observer, _) = observe(&cameras.server).await;
    let _stop = cameras.matched_stop(&mut observer).await;
    let published = cameras.bus_error().await;
    let id = &cameras.secondary.id;
    assert!(
        cameras.has_leg(id) && !cameras.degraded(id),
        "a bus error closed a camera after the matched Stop: {published:?}"
    );
    assert_eq!(published.len(), 1, "{published:?}");
    cameras.retire(&mut observer, parked).await;
}

/// Todo 67's control: with no Stop, the same bus error degrades the camera.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_bus_loss_without_a_stop_degrades_the_camera() {
    let cameras = Cameras::new(true, source());
    let published = cameras.bus_error().await;
    let id = &cameras.secondary.id;
    assert!(
        !cameras.has_leg(id) && cameras.degraded(id),
        "{published:?}"
    );
}

/// Todo 67: only the live graph's own bus acts on the live session's cameras.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn camera_bus_loss_from_another_graph_closes_nothing() {
    let cameras = Cameras::new(true, source());
    let source = cameras.source_of(&cameras.secondary.id);
    let other = gst::Pipeline::new().bus().unwrap();
    let routed = CaptureErrorRouter::new(Arc::clone(&cameras.engine.inner), other)
        .route(Some(source.upcast_ref()), "camera failed");
    assert!(
        routed.is_none() && cameras.has_leg(&cameras.secondary.id),
        "another graph's error acted on the live camera: {routed:?}"
    );
}

/// Todo 53, rediscovery: a camera whose earlier close the release owner has
/// not confirmed is not opened by its rejoin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_camera_is_not_reopened_by_its_rejoin() {
    let frames = Frames::new("rejoin-held");
    let cameras = Cameras::new(false, frames.spec());
    let held = hold_camera(&cameras.engine, &cameras.secondary.id);
    joined(cameras.tick());
    assert_eq!(
        frames.opens(),
        0,
        "the rejoin opened a camera still held by an unconfirmed release"
    );
    assert!(!cameras.has_leg(&cameras.secondary.id));
    settle(&held);
}

/// Todo 53's control: an unrelated held camera leaves the rejoin admitted;
/// the returning camera is opened and committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unrelated_held_camera_leaves_the_rejoin_admitted() {
    let frames = Frames::new("rejoin-unrelated");
    let cameras = Cameras::new(false, frames.spec());
    let held = hold_camera(&cameras.engine, "/dev/video9");
    joined(cameras.tick());
    assert!(frames.opens() > 0, "the returning camera was never opened");
    assert!(cameras.has_leg(&cameras.secondary.id));
    settle(&held);
}

/// Todo 53, layout Apply: a live secondary swap to a camera the release owner
/// still holds opens nothing and leaves the old camera in place; the same
/// swap to an unheld camera opens and applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_swap_never_opens_a_held_camera() {
    for held in [true, false] {
        let frames = Frames::new(if held { "swap-held" } else { "swap-free" });
        let cameras = Cameras::new(true, source());
        let replacement = DiscoveredDevice::video("replacement", "/dev/video2");
        discover(
            &cameras.engine,
            &[&cameras.primary, &cameras.secondary, &replacement],
        );
        *cameras.engine.layout_test_spec.lock() = Some(named(&replacement.id, frames.spec()));
        let holding = held.then(|| hold_camera(&cameras.engine, &replacement.id));
        let mut apply = Peer::connect(&cameras.server).await;
        let reply = apply
            .call(
                "change-config",
                json!({"stream_id":cameras.stream,"attempt_id":"swap",
                    "composition":{"secondary_input_id":replacement.id,"layout":"pip-top-right"}}),
            )
            .await;
        let applied = reply["result"]["phase"] == "applied";
        let opens = frames.opens();
        if held {
            assert!(
                !applied && opens == 0,
                "a swap opened a camera still held ({opens} opens): {reply}"
            );
            assert!(cameras.has_leg(&cameras.secondary.id));
        } else {
            assert!(applied && opens > 0, "{reply}");
            assert!(cameras.has_leg(&replacement.id));
        }
        if let Some(camera) = holding {
            settle(&camera);
        }
    }
}

/// Play the composed stream and drain its program appsink as egress does.
/// Wait until both the old camera tail and the program appsink deliver data.
/// Returns the pipeline state that appsink saw its EOS in, once it does.
async fn play_live(
    cameras: &Cameras,
    tail: &gst::Pad,
) -> Arc<parking_lot::Mutex<Option<gst::State>>> {
    let (sources, sink) = {
        let inner = cameras.engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        let sources: Vec<gst::Element> = session
            .legs
            .iter()
            .map(|leg| leg.elements[0].clone())
            .collect();
        (
            sources,
            session
                .program_sink
                .clone()
                .downcast::<gstreamer_app::AppSink>()
                .unwrap(),
        )
    };
    for source in sources {
        source.set_property("is-live", true);
    }
    let (program_sample, first_program_sample) = oneshot::channel();
    let mut program_sample = Some(program_sample);
    let eos_in = Arc::new(parking_lot::Mutex::new(None));
    // Weak: the appsink lives inside this pipeline, so a strong ref would cycle.
    let (seen, pipeline) = (Arc::clone(&eos_in), cameras.pipeline.downgrade());
    sink.set_callbacks(
        gstreamer_app::AppSinkCallbacks::builder()
            .new_sample(move |sink| {
                sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                if let Some(program_sample) = program_sample.take() {
                    let _ = program_sample.send(());
                }
                Ok(gst::FlowSuccess::Ok)
            })
            .eos(move |_| *seen.lock() = pipeline.upgrade().map(|p| p.current_state()))
            .build(),
    );
    cameras.pipeline.add(&sink).unwrap();
    cameras.compositor.link(&sink).unwrap();
    let (streaming, first) = oneshot::channel();
    let streaming = parking_lot::Mutex::new(Some(streaming));
    tail.add_probe(gst::PadProbeType::BUFFER, move |_, _| {
        let streaming = streaming.lock().take();
        if let Some(streaming) = streaming {
            let _ = streaming.send(());
        }
        gst::PadProbeReturn::Remove
    });
    cameras.pipeline.set_state(gst::State::Playing).unwrap();
    let deadline = tokio::time::Instant::now() + BOUND;
    tokio::time::timeout_at(deadline, first)
        .await
        .expect("the old camera never streamed")
        .unwrap();
    // A camera can push upstream while the program is still in preroll.
    tokio::time::timeout_at(deadline, first_program_sample)
        .await
        .expect("the program appsink never delivered a sample")
        .unwrap();
    eos_in
}

/// A live swap of the secondary to a live replacement, held at its first
/// layout write once the old camera is unlinked: the Apply's connection, an
/// observer subscribed before it, and the write's release. A swap that never
/// reaches the write within `BOUND` waits on the old pad's stream lock;
/// stopping `owner`, whose task holds that lock, lets the engine go first.
async fn swap_held_at_layout_write(
    cameras: &Cameras,
    owner: &gst::Element,
) -> (Peer, Peer, mpsc::Sender<()>) {
    let replacement = DiscoveredDevice::video("replacement", "/dev/video2");
    discover(
        &cameras.engine,
        &[&cameras.primary, &cameras.secondary, &replacement],
    );
    let mut live = GraphSpec::new();
    live.push(ElementSpec::new("videotestsrc").prop("is-live", "true"));
    *cameras.engine.layout_test_spec.lock() = Some(named(&replacement.id, live));
    let (entered, at_write) = oneshot::channel();
    let (resume, wait) = mpsc::channel();
    WRITE_HELD
        .lock()
        .push((cameras.compositor.clone(), (entered, wait)));
    let mut observer = Peer::connect(&cameras.server).await;
    observer.history = Some(subscriber_history::SubscriberHistory::new());
    start_observing(&mut observer).await;
    let mut apply = Peer::connect(&cameras.server).await;
    apply
        .send(
            "change-config",
            json!({"stream_id":cameras.stream,"attempt_id":"swap",
                "composition":{"secondary_input_id":replacement.id,"layout":"pip-top-right"}}),
        )
        .await;
    if !matches!(timeout(BOUND, at_write).await, Ok(Ok(()))) {
        resume.send(()).unwrap();
        let owner = owner.clone();
        std::thread::spawn(move || owner.set_state(gst::State::Null));
        panic!("the live swap waited on the running old camera's stream lock");
    }
    (apply, observer, resume)
}

/// The error messages the graph's bus holds from any of `elements`.
fn bus_errors_from(cameras: &Cameras, elements: &[gst::Element]) -> Vec<String> {
    cameras
        .pipeline
        .bus()
        .unwrap()
        .iter()
        .filter(|message| {
            matches!(message.view(), gst::MessageView::Error(_))
                && message.src().is_some_and(|src| {
                    elements
                        .iter()
                        .any(|element| src == element.upcast_ref::<gst::Object>())
                })
        })
        .map(|message| format!("{message:?}"))
        .collect()
}

/// An operator Stop ends the stream `released`, its teardown's EOS reaching the
/// program appsink while the graph is still above NULL.
async fn ends_released_by_operator_stop(
    cameras: &Cameras,
    observer: &mut Peer,
    eos_in: &parking_lot::Mutex<Option<gst::State>>,
) {
    cameras.matched_stop(observer).await;
    let ended = until_reaping(&cameras.engine, observer, |frame| {
        frame["last_end"]["stream_id"] == cameras.stream
    })
    .await;
    assert_eq!(ended["last_end"]["outcome"], "released", "{ended}");
    let at_eos = *eos_in.lock();
    assert!(
        at_eos.is_some_and(|state| state != gst::State::Null)
            && cameras.pipeline.current_state() == gst::State::Null,
        "the program appsink saw no EOS before NULL: {at_eos:?}"
    );
}

/// Todo 47: a live swap on a playing stream. A running camera's streaming task
/// owns its pad's stream lock between pushes, so a splice that took that lock
/// under `inner` would hold every Stop out for as long as the camera ran. With
/// the forward layout write held, the old camera is unlinked and its next push
/// is held at its pad; the swap applies, the old camera closes without a
/// not-linked error, and an operator Stop then releases the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_swap_on_a_playing_stream_never_waits_on_the_old_cameras_task() {
    let cameras = Cameras::new(true, source());
    let old = cameras.source_of(&cameras.secondary.id);
    let old_src = old.static_pad("src").unwrap();
    let eos_in = play_live(&cameras, &old_src).await;
    let (mut apply, mut observer, resume) = swap_held_at_layout_write(&cameras, &old).await;
    let held = (old_src.peer(), old_src.is_blocked());
    resume.send(()).unwrap();
    let applied = apply.next_with_timeout(BOUND).await;
    assert_eq!(
        held,
        (None, true),
        "the old camera's next push was free to reach its unlinked pad"
    );
    assert_eq!(applied["result"]["phase"], "applied", "{applied}");
    let not_linked = bus_errors_from(&cameras, &[old]);
    assert!(
        not_linked.is_empty(),
        "the old camera pushed into its unlinked pad: {not_linked:?}"
    );
    ends_released_by_operator_stop(&cameras, &mut observer, &eos_in).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn camera_swap_does_not_hold_the_engine_mutex_during_the_layout_write() {
    let cameras = Cameras::new(true, source());
    let old = cameras.source_of(&cameras.secondary.id);
    let old_src = old.static_pad("src").unwrap();
    let eos_in = play_live(&cameras, &old_src).await;
    let (mut apply, mut observer, resume) = swap_held_at_layout_write(&cameras, &old).await;
    // Other tasks take the mutex for a few microseconds at a time. A swap that held it
    // would do so until `resume`.
    let lock_available = cameras.engine.inner.try_lock_for(BOUND).is_some();
    resume.send(()).unwrap();
    let applied = apply.next_with_timeout(BOUND).await;
    assert_eq!(applied["result"]["phase"], "applied", "{applied}");
    ends_released_by_operator_stop(&cameras, &mut observer, &eos_in).await;
    assert!(lock_available, "the native swap held the engine mutex");
}

/// Todo 47, the production-shaped tail: every capture leg ends in a `queue`,
/// whose task owns the old pad's stream lock. While the swap's layout write is
/// held, a buffer reaches the held pad and parks there and the queue fills up
/// behind it; the swap applies with nothing reaching the unlinked pad and every
/// old element's close confirmed, none deferred behind the camera's parked push,
/// and the operator Stop's teardown (EOS drain, NULL) ends the stream `released`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_swap_parks_a_full_queue_tail_until_its_close() {
    let cameras = Cameras::new(false, source());
    let (old, tail, tail_src) = queued_secondary(&cameras);
    let eos_in = play_live(&cameras, &tail_src).await;
    let (parked, full) = watch_queue_tail(&tail, &tail_src);
    let (mut apply, mut observer, resume) = swap_held_at_layout_write(&cameras, &tail).await;
    let parked = timeout(BOUND, parked).await.is_ok_and(|sent| sent.is_ok());
    let full = timeout(BOUND, full).await.is_ok_and(|sent| sent.is_ok());
    let depth = tail.property::<u32>("current-level-buffers");
    let held = (tail_src.peer(), tail_src.is_blocked());
    resume.send(()).unwrap();
    let applied = apply.next_with_timeout(BOUND).await;
    assert_eq!(
        (parked, full, depth, held),
        (true, true, 2, (None, true)),
        "the queue's next buffer did not park at the held old pad behind a full queue"
    );
    assert_eq!(applied["result"]["phase"], "applied", "{applied}");
    let deferred = cameras.engine.kept_capture.unconfirmed();
    assert!(
        deferred.is_empty(),
        "the swap left the old camera's close deferred: {deferred:?}"
    );
    let not_linked = bus_errors_from(&cameras, &old);
    assert!(
        not_linked.is_empty(),
        "the old camera pushed into its unlinked pad: {not_linked:?}"
    );
    ends_released_by_operator_stop(&cameras, &mut observer, &eos_in).await;
}

fn queued_secondary(cameras: &Cameras) -> (Vec<gst::Element>, gst::Element, gst::Pad) {
    let mut spec = GraphSpec::new();
    let camera = spec.push(ElementSpec::new("videotestsrc"));
    let queue = spec.push(
        ElementSpec::new("queue")
            .prop("max-size-buffers", "2")
            .prop("max-size-bytes", "0")
            .prop("max-size-time", "0"),
    );
    spec.link(camera, queue);
    let old = {
        let mut inner = cameras.engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        let target = session.capture_targets[&cameras.secondary.id].clone();
        let leg = realize_capture_leg_into(
            &session.pipeline,
            &target,
            &named(&cameras.secondary.id, spec),
            1,
        )
        .unwrap();
        session.degraded_inputs.clear();
        session.legs.push(Leg {
            id: cameras.secondary.id.clone(),
            sink_pad: leg.sink_pad,
            elements: leg.elements.clone(),
            is_capture: true,
            held_device: None,
            source_mode: None,
        });
        leg.elements
    };
    let tail = old[queue].clone();
    let tail_src = tail.static_pad("src").unwrap();
    (old, tail, tail_src)
}

fn watch_queue_tail(
    tail: &gst::Element,
    tail_src: &gst::Pad,
) -> (oneshot::Receiver<()>, oneshot::Receiver<()>) {
    let (parks, parked) = oneshot::channel();
    PUSH_HELD.lock().push((tail_src.clone(), parks));
    let (fills, full) = oneshot::channel();
    let fills = parking_lot::Mutex::new(Some(fills));
    tail.connect("overrun", false, move |_| {
        let fills = fills.lock().take();
        if let Some(fills) = fills {
            let _ = fills.send(());
        }
        None
    });
    (parked, full)
}

/// Todo 53, inventory: `list-devices` reads no camera the release owner still
/// holds, and keeps its row; an unheld camera with range caps is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inventory_never_opens_a_held_camera() {
    gst::init().unwrap();
    let frames = Frames::new("inventory");
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let receiver = DiscoveredDevice::video("receiver", frames.path.to_str().unwrap())
        .with_caps_entries(vec![CapsEntry {
            media_type: "video/x-raw".into(),
            width: Some(0),
            height: Some(0),
            framerates: Vec::new(),
        }]);
    discover(&engine, &[&receiver]);
    let held = hold_camera(&engine, &receiver.id);
    let listed = engine.list_devices_result();
    assert_eq!(frames.opens(), 0, "list-devices opened a camera still held");
    assert_eq!(listed.devices.len(), 1, "the held camera's row was dropped");
    settle(&held);
    engine.list_devices_result();
    assert!(
        frames.opens() > 0,
        "an unheld camera with range caps was never read"
    );
}

/// Todo 86: a rejoin admitted to its probe opens nothing once its discovery
/// row is gone; the probe's native entry refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejoin_whose_row_left_discovery_opens_nothing() {
    let frames = Frames::new("row-gone");
    let cameras = Cameras::new(false, frames.spec());
    let (at_probe, probe) = cameras.hold("rejoin-probe", true);
    let tick = cameras.tick();
    reached(at_probe, "the rejoin's admitted probe").await;
    cameras.vanish();
    probe.send(()).unwrap();
    joined(tick);
    assert_eq!(
        frames.opens(),
        0,
        "the probe opened a camera whose discovery row was gone"
    );
    assert!(!cameras.has_leg(&cameras.secondary.id));
}

/// Todo 86, the wait stage: a returning camera discovery has seen but not
/// committed never reaches the rejoin's first native admission; once its row
/// commits, it is opened and rejoined.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_returning_camera_pending_in_discovery_is_never_opened() {
    let frames = Frames::new("pending");
    let cameras = Cameras::new(false, frames.spec());
    let debounce = Duration::from_secs(3600);
    let start = std::time::Instant::now();
    {
        let mut registry = DeviceRegistry::with_debounce(debounce, Arc::new(NullSink));
        registry.observe_added(cameras.primary.clone(), start);
        registry.flush(start + debounce);
        registry.observe_added(cameras.secondary.clone(), start + debounce);
        *cameras.engine.device_registry_guard() = registry;
    }
    let _entry = cameras.hold("rejoin-prepare", false);
    joined(cameras.tick());
    assert!(
        cameras.still_held("rejoin-prepare", false) && frames.opens() == 0,
        "a camera pending in discovery reached a native step"
    );
    STEP_HELD.lock().retain(|(at, ..)| at != &cameras.pipeline);
    cameras
        .engine
        .device_registry_guard()
        .flush(start + 2 * debounce);
    joined(cameras.tick());
    assert!(frames.opens() > 0 && cameras.has_leg(&cameras.secondary.id));
}

/// B-P12: a rejoin overtaken by an installed layout change is not committed
/// with the rectangle it planned with; the next tick attaches it again with
/// the current one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejoin_overtaken_by_a_layout_change_attaches_with_the_current_rectangle() {
    let cameras = Cameras::composed(
        false,
        source(),
        json!({"layout":"custom","rect":{"x":0.05,"y":0.05,"width":0.4,"height":0.4}}),
    );
    let (at_probe, probe) = cameras.hold("rejoin-probe", true);
    let tick = cameras.tick();
    reached(at_probe, "the rejoin's admitted probe").await;
    let next: CompositionConfig = serde_json::from_value(json!({
        "secondary_input_id":cameras.secondary.id,
        "layout":"custom","rect":{"x":0.5,"y":0.5,"width":0.45,"height":0.45}
    }))
    .unwrap();
    let mut params = cameras.params.clone();
    params.composition = Some(next.clone());
    let changed = tokio::task::block_in_place(|| {
        cameras
            .engine
            .run_live_composition_change("layout", params.clone(), params, next)
    });
    assert_eq!(
        serde_json::to_value(&changed).unwrap()["phase"],
        "applied",
        "{changed:?}"
    );
    let installed = cameras
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .capture_targets[&cameras.secondary.id]
        .rectangle()
        .unwrap();
    probe.send(()).unwrap();
    joined(tick);
    joined(cameras.tick());
    let pad = cameras
        .compositor
        .static_pad("sink_1")
        .expect("the rejoined camera's pad");
    let written = installed
        .properties()
        .map(|(property, _)| (property, pad.property::<i32>(property)));
    assert_eq!(
        written,
        installed.properties(),
        "the rejoined camera kept the rectangle it planned with"
    );
}

/// Todo 53, passthrough probing during a full Apply: the build's GOP probe
/// never opens a camera the release owner still holds; the build is refused
/// with that camera busy. Unheld, the same camera is probed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_gop_probe_never_opens_a_held_camera() {
    gst::init().unwrap();
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let camera =
        DiscoveredDevice::video("camera", "/dev/video0").with_caps_entries(vec![CapsEntry {
            media_type: "video/x-h264".into(),
            width: Some(1920),
            height: Some(1080),
            framerates: vec!["30/1".into()],
        }]);
    discover(&engine, &[&camera]);
    let mut params = race_start_params();
    params.pipeline = "libuvch264".into();
    params.input_id = Some(camera.id.clone());
    params.bitrate.balancer = BalancerAlgorithm::Fixed;
    params.video_passthrough = Some(VideoPassthrough::On);
    let mut value = serde_json::to_value(&params).unwrap();
    value["codec"] = json!("h264");
    let params: StartParams = serde_json::from_value(value).unwrap();
    let mut resolved =
        crate::engine::session::resolve_session_encode(engine.platform, &params).unwrap();
    resolved.overrides.bitrate_overlay = Some(false);
    let held = hold_camera(&engine, &camera.id);
    let refused = engine.resolve_passthrough_decision(&params, &resolved);
    assert!(
        matches!(
            &refused,
            Err(EngineError::CaptureUnavailable { capture_causes, .. })
                if capture_causes.iter().any(|entry| entry.cause == CaptureCause::DeviceBusy)
        ),
        "the GOP probe was not refused for a held camera: {refused:?}"
    );
    settle(&held);
    let probed = engine.resolve_passthrough_decision(&params, &resolved);
    assert!(
        !matches!(probed, Err(EngineError::CaptureUnavailable { .. })),
        "{probed:?}"
    );
}

/// A direct transcode Apply from a test-pattern stream onto two cameras, the
/// first signal-less: what the production session build chose, and the reply.
async fn transcode_apply(input: Option<&str>) -> (Option<String>, Value) {
    gst::init().unwrap();
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    engine.set_test_leg_realizer(Arc::new(|pipeline, switch, id, index| {
        if id == "hdmi" {
            return Ok(None);
        }
        crate::engine::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
            .map(Some)
    }));
    discover(
        &engine,
        &[
            &DiscoveredDevice::video("HDMI", "hdmi"),
            &DiscoveredDevice::video("USB Capture", "usb"),
        ],
    );
    let mut candidate = race_start_params();
    candidate.pipeline = "auto".into();
    candidate.input_id = input.map(str::to_string);
    let chose = Arc::new(parking_lot::Mutex::new(None));
    let (built, owner) = (Arc::clone(&chose), Arc::downgrade(&engine));
    let wanted = candidate.clone();
    engine.set_test_session_factory(Arc::new(move || {
        let engine = owner.upgrade().expect("the engine");
        let mut session = engine.build_session(&wanted)?;
        *built.lock() = Some(session.active.clone());
        let _ = session.pipeline.set_state(gst::State::Null);
        session.teardown();
        let liveness = Arc::new(FrameLiveness::new(0, 0));
        liveness.record(0);
        liveness.record(1);
        Ok(Session::fake_with_gate(
            Arc::new(BuildTransport { fail: false }),
            Arc::new(AtomicU64::new(2)),
            liveness,
        ))
    }));
    let server = Server::new(engine.clone());
    let mut owner = LegacyStream::new().unwrap();
    owner.mark_committed();
    let stream = json!(owner.id);
    {
        let mut inner = engine.inner.lock();
        inner.state = StreamState::Streaming;
        inner.legacy_stream = Some(owner);
        inner.session = Some(Session::fake(Arc::new(BuildTransport { fail: false })));
        inner.current_params = Some(race_start_params());
        engine.publish_lifecycle(&inner, Event::status(StreamState::Streaming, false, None));
    }
    let mut change = json!({"stream_id":stream,"attempt_id":"apply","pipeline":"auto"});
    if let Some(input) = input {
        change["input_id"] = json!(input);
    }
    let mut apply = Peer::connect(&server).await;
    let reply = apply.call("change-config", change).await;
    assert_eq!(
        engine.inner.lock().current_params.as_ref(),
        Some(&candidate),
        "the Apply built other parameters than the candidate's: {reply}"
    );
    let chose = chose.lock().clone();
    (chose, reply)
}

/// Todo 88: a direct transcode Apply with no required capture keeps ordinary
/// selection: the first camera is signal-less, the production build chooses
/// the second, and the Apply commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_implicit_transcode_apply_falls_over_to_the_playable_camera() {
    let (chose, reply) = transcode_apply(None).await;
    assert_eq!(
        (chose.as_deref(), &reply["result"]["phase"]),
        (Some("usb"), &json!("applied")),
        "{reply}"
    );
}

/// Todo 88's control: a required (explicit) signal-less camera is never
/// silently replaced by the playable one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explicit_signal_less_camera_is_never_replaced_by_an_apply() {
    let (chose, reply) = transcode_apply(Some("hdmi")).await;
    assert!(
        chose.is_some() && chose.as_deref() != Some("usb"),
        "{chose:?} {reply}"
    );
}

mod held_null {
    use super::*;

    pub(super) type Hold = (oneshot::Sender<()>, mpsc::Receiver<()>);

    /// Opens (NULL to READY) to hold, by element name: a spec creates the stand-in.
    pub(super) static OPEN_HELD: parking_lot::Mutex<Vec<(String, Hold)>> =
        parking_lot::Mutex::new(Vec::new());

    /// Closes to hold, by element name, one each.
    pub(super) static CLOSE_HELD: parking_lot::Mutex<Vec<(String, Hold)>> =
        parking_lot::Mutex::new(Vec::new());

    fn take_held(held: &parking_lot::Mutex<Vec<(String, Hold)>>, name: &str) -> Option<Hold> {
        let mut held = held.lock();
        let index = held.iter().position(|(at, _)| at == name)?;
        Some(held.remove(index).1)
    }

    #[derive(Default)]
    pub struct HeldNull {
        pub(super) hold: parking_lot::Mutex<Option<Hold>>,
        pub(super) closing: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
        pub(super) closed: parking_lot::Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
        /// Closes still to refuse.
        pub(super) refusals: std::sync::atomic::AtomicUsize,
    }

    #[glib::object_subclass]
    impl ObjectSubclass for HeldNull {
        const NAME: &'static str = "CerastreamStopCameraHeldNull";
        type Type = super::HeldNull;
        type ParentType = gst::Element;
    }
    impl ObjectImpl for HeldNull {}
    impl GstObjectImpl for HeldNull {}
    impl ElementImpl for HeldNull {
        // A registered factory needs its class metadata.
        fn metadata() -> Option<&'static gst::subclass::ElementMetadata> {
            static METADATA: std::sync::LazyLock<gst::subclass::ElementMetadata> =
                std::sync::LazyLock::new(|| {
                    gst::subclass::ElementMetadata::new(
                        "Held camera stand-in",
                        "Source/Video",
                        "A camera stand-in whose open or close a test can hold",
                        "CeraLive",
                    )
                });
            Some(&METADATA)
        }

        fn change_state(
            &self,
            step: gst::StateChange,
        ) -> Result<gst::StateChangeSuccess, gst::StateChangeError> {
            if step == gst::StateChange::NullToReady {
                if let Some((entered, resume)) = take_held(&OPEN_HELD, &self.obj().name()) {
                    let _ = entered.send(());
                    let _ = resume.recv_timeout(BOUND);
                }
            }
            let closing = (step == gst::StateChange::ReadyToNull)
                .then(|| self.closing.lock().take())
                .flatten();
            if let Some(closing) = closing {
                closing();
            }
            let hold = (step == gst::StateChange::ReadyToNull)
                .then(|| {
                    let own = self.hold.lock().take();
                    own.or_else(|| take_held(&CLOSE_HELD, &self.obj().name()))
                })
                .flatten();
            if let Some((entered, resume)) = hold {
                let _ = entered.send(());
                let _ = resume.recv_timeout(BOUND);
            }
            if step == gst::StateChange::ReadyToNull
                && self
                    .refusals
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok()
            {
                return Err(gst::StateChangeError);
            }
            let changed = self.parent_change_state(step);
            if step == gst::StateChange::ReadyToNull {
                if let Some(closed) = self.closed.lock().as_ref() {
                    closed();
                }
            }
            changed
        }
    }
}

glib::wrapper! {
    /// A camera stand-in whose close the test can hold or refuse, and which
    /// reports its close when it lands.
    pub struct HeldNull(ObjectSubclass<held_null::HeldNull>)
        @extends gst::Element, gst::Object;
}

/// Todo 53, the Stop clause: the old secondary's first child's close is held
/// inside the live swap when an operator Stop arrives. The swap closes the
/// later child and installs before the Stop matches; once it matches, no
/// child closes under the Apply, and the held child's close, finished by the
/// release owner, decides the Stop: never `released` while it is in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_child_close_keeps_the_matched_stop_from_reading_released() {
    let frames = Frames::new("swap-held-child");
    let cameras = Cameras::new(false, source());
    cameras.engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms: 300,
        ..ChangeDeadlines::PRODUCTION
    });
    let replacement = DiscoveredDevice::video("replacement", "/dev/video2");
    discover(
        &cameras.engine,
        &[&cameras.primary, &cameras.secondary, &replacement],
    );
    *cameras.engine.layout_test_spec.lock() = Some(named(&replacement.id, frames.spec()));
    let closes = Seen::default();
    let children: Vec<HeldNull> = (0..2)
        .map(|index| {
            let child: HeldNull = glib::Object::builder()
                .property(
                    "name",
                    capture_leg_element_name(&cameras.secondary.id, index),
                )
                .build();
            let (log, record, name) = (
                Arc::clone(&closes),
                Arc::clone(&cameras.record),
                child.name(),
            );
            *child.imp().closed.lock() = Some(Box::new(move || {
                log.lock().push((name.to_string(), record.accepted()));
            }));
            cameras.pipeline.add(&child).unwrap();
            child.set_state(gst::State::Ready).unwrap();
            child
        })
        .collect();
    let (closing, release) = {
        let (entered, at) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        *children[0].imp().hold.lock() = Some((entered, wait));
        (at, release)
    };
    {
        let mut inner = cameras.engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.degraded_inputs.clear();
        session.legs.push(Leg {
            id: cameras.secondary.id.clone(),
            sink_pad: cameras.compositor.request_pad_simple("sink_1").unwrap(),
            elements: children
                .iter()
                .map(|child| child.clone().upcast())
                .collect(),
            is_capture: true,
            held_device: None,
            source_mode: None,
        });
    }
    let (mut observer, _) = observe(&cameras.server).await;
    let mut apply = Peer::connect(&cameras.server).await;
    apply
        .send(
            "change-config",
            json!({"stream_id":cameras.stream,"attempt_id":"swap",
                "composition":{"secondary_input_id":replacement.id,"layout":"pip-top-right"}}),
        )
        .await;
    timeout(BOUND, closing)
        .await
        .expect("the old camera's first close was never reached")
        .unwrap();
    let mut stop = Peer::connect(&cameras.server).await;
    stop.send(
        "stop",
        json!({"attempt_id":cameras.stream,"cause":"operator"}),
    )
    .await;
    let applied = apply.next_with_timeout(BOUND).await;
    assert_eq!(applied["result"]["phase"], "applied", "{applied}");
    timeout(
        BOUND,
        until(&mut observer, |frame| frame["stop_cause"] == "operator"),
    )
    .await
    .expect("the operator Stop was never accepted");
    let reply = stop.next_with_timeout(BOUND).await;
    let at_reply = closes.lock().clone();
    release.send(()).unwrap();
    let ended = until_reaping(&cameras.engine, &mut observer, |frame| {
        frame["last_end"]["stream_id"] == cameras.stream
    })
    .await;
    let closed = closes.lock().clone();
    let (held, later) = (
        capture_leg_element_name(&cameras.secondary.id, 0),
        capture_leg_element_name(&cameras.secondary.id, 1),
    );
    assert_eq!(
        at_reply,
        vec![(later.clone(), false)],
        "a child closed after the Stop matched, or the held one closed early"
    );
    assert_eq!(
        reply["result"]["outcome"], "retiring",
        "the Stop reported an end while a held camera's close was in flight: {reply}"
    );
    assert_eq!(
        (closed, &ended["last_end"]["outcome"]),
        (vec![(later, false), (held, true)], &json!("released")),
        "{ended}"
    );
    assert!(frames.opens() > 0, "the replacement was never opened");
}

/// H1, a refusal that passes: a returning camera whose earlier close was
/// refused is closed again by the next recovery pass, then opened and
/// rejoined, with no Stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_camera_whose_refused_close_passes_rejoins_without_a_stop() {
    let frames = Frames::new("refusal-passes");
    let cameras = Cameras::new(false, frames.spec());
    let held = hold_camera(&cameras.engine, &cameras.secondary.id);
    held.imp().refusals.store(0, Ordering::Release);
    joined(cameras.tick());
    assert!(
        cameras.has_leg(&cameras.secondary.id) && frames.opens() > 0,
        "a camera whose refusal passed stayed out until a Stop"
    );
    assert_eq!(held.current_state(), gst::State::Null);
}

/// H1, a refusal that persists: a close that outlives its wait and is then
/// refused stays with the release owner, so an argumentless Stop ends the
/// stream quarantined, never `released`. Confirmed late, the same close lets
/// it end `released`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_never_confirmed_keeps_an_argumentless_stop_from_reading_released() {
    for refused in [true, false] {
        let cameras = Cameras::new(false, source());
        let camera = camera_stand_in(&cameras.secondary.id, if refused { usize::MAX } else { 0 });
        let (closing, release) = hold_close(&camera);
        let close = {
            let (kept, camera) = (Arc::clone(&cameras.engine.kept_capture), camera.clone());
            std::thread::spawn(move || kept.close(&camera))
        };
        reached(closing, "the camera's close").await;
        let confirmed = tokio::task::block_in_place(|| close.join()).unwrap();
        assert!(!confirmed, "a held close was confirmed within its wait");
        release.send(()).unwrap();
        let (mut observer, _) = observe(&cameras.server).await;
        let mut stop = Peer::connect(&cameras.server).await;
        stop.send("stop", Value::Null).await;
        let ended = until_reaping(&cameras.engine, &mut observer, |frame| {
            frame["last_end"]["stream_id"] == cameras.stream
        })
        .await;
        let outcome = if refused { "quarantined" } else { "released" };
        assert_eq!(
            ended["last_end"]["outcome"], outcome,
            "a Stop read released while its camera's close was never confirmed: {ended}"
        );
        settle(&camera);
    }
}

/// Finding 4: while the release owner closes what it holds at a Stop's
/// handback, `list-devices` reads none of those cameras.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inventory_never_reads_a_camera_the_handback_is_closing() {
    gst::init().unwrap();
    let frames = Frames::new("handback");
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Rk3588));
    let receiver = DiscoveredDevice::video("receiver", frames.path.to_str().unwrap())
        .with_caps_entries(vec![CapsEntry {
            media_type: "video/x-raw".into(),
            width: Some(0),
            height: Some(0),
            framerates: Vec::new(),
        }]);
    discover(&engine, &[&receiver]);
    let camera = hold_camera(&engine, &receiver.id);
    camera.imp().refusals.store(0, Ordering::Release);
    let (closing, release) = hold_close(&camera);
    let releasing = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || engine.kept_capture.release_all())
    };
    reached(closing, "the handback's close").await;
    engine.list_devices_result();
    let read = frames.opens();
    release.send(()).unwrap();
    let released = tokio::task::block_in_place(|| releasing.join()).unwrap();
    assert_eq!(
        (read, released),
        (0, true),
        "list-devices read a camera the handback was still closing"
    );
}

/// Finding 2: a rejoin overtaken by an opacity-only Apply is not committed
/// with the opacity it planned with; the next tick attaches it with the
/// current one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejoin_overtaken_by_an_opacity_change_attaches_with_the_current_opacity() {
    let cameras = Cameras::composed(
        false,
        source(),
        json!({"layout":"pip-top-right","alpha":0.4}),
    );
    let (at_probe, probe) = cameras.hold("rejoin-probe", true);
    let tick = cameras.tick();
    reached(at_probe, "the rejoin's admitted probe").await;
    let next: CompositionConfig = serde_json::from_value(json!({
        "secondary_input_id":cameras.secondary.id,"layout":"pip-top-right","alpha":0.8
    }))
    .unwrap();
    let mut params = cameras.params.clone();
    params.composition = Some(next.clone());
    let changed = tokio::task::block_in_place(|| {
        cameras
            .engine
            .run_live_composition_change("opacity", params.clone(), params, next)
    });
    assert_eq!(
        serde_json::to_value(&changed).unwrap()["phase"],
        "applied",
        "{changed:?}"
    );
    probe.send(()).unwrap();
    joined(tick);
    joined(cameras.tick());
    let pad = cameras
        .compositor
        .static_pad("sink_1")
        .expect("the rejoined camera's pad");
    assert_eq!(
        pad.property::<f64>("alpha"),
        0.8,
        "the rejoined camera kept the opacity it planned with"
    );
}

/// An RK3588 HDMI receiver row (raw caps, `rk_hdmirx`) whose timings read is a
/// counted file open.
fn hdmi_receiver(id: &str, frames: &Frames) -> DiscoveredDevice {
    let mut receiver =
        DiscoveredDevice::video("receiver", id).with_caps_entries(vec![CapsEntry::new(
            "video/x-raw",
        )
        .dims(1920, 1080)
        .framerate("60/1")]);
    receiver.path = Some(frames.path.to_str().unwrap().into());
    receiver.platform_hints.driver = Some("rk_hdmirx".into());
    receiver
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_before_swap_spec_admission_never_reads_hdmi_timings() {
    stop_before_swap_step(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_before_swap_probe_admission_never_opens_the_camera() {
    stop_before_swap_step(true).await;
}

async fn stop_before_swap_step(probe: bool) {
    let tag = if probe {
        "stop-before-probe"
    } else {
        "stop-before-spec"
    };
    let frames = Frames::new(tag);
    let cameras = Cameras::new(true, source());
    let receiver = hdmi_receiver("/dev/video2", &frames);
    discover(
        &cameras.engine,
        &[&cameras.primary, &cameras.secondary, &receiver],
    );
    if probe {
        *cameras.engine.layout_test_spec.lock() = Some(frames.spec());
    }
    let (entered, at_spec) = oneshot::channel();
    let (resume_spec, wait) = mpsc::channel();
    *cameras.engine.layout_probe_barrier.lock() = Some((entered, wait));
    let (mut observer, _) = observe(&cameras.server).await;
    let mut apply = Peer::connect(&cameras.server).await;
    apply
        .send(
            "change-config",
            json!({"stream_id":cameras.stream,"attempt_id":"swap",
                "composition":{"secondary_input_id":receiver.id,"layout":"pip-top-right"}}),
        )
        .await;
    reached(at_spec, "the swap's spec boundary").await;
    let resume = if probe {
        let (entered, at_probe) = oneshot::channel();
        let (resume, wait) = mpsc::channel();
        *cameras.engine.layout_probe_barrier.lock() = Some((entered, wait));
        resume_spec.send(()).unwrap();
        reached(at_probe, "the swap's probe boundary").await;
        resume
    } else {
        resume_spec
    };
    assert_eq!(frames.opens(), 0, "the test missed the {tag} boundary");
    let mut stop = cameras.matched_stop(&mut observer).await;
    resume.send(()).unwrap();
    assert_eq!(
        apply.next_with_timeout(BOUND).await["result"]["reason"],
        "stopped"
    );
    assert_eq!(
        stop.next_with_timeout(BOUND).await["result"]["outcome"],
        "released"
    );
    assert_eq!(frames.opens(), 0, "native open after {tag}");
}

/// Finding 3, rejoin: a held HDMI receiver reads busy before its spec, which
/// on RK3588 reads the receiver's timings. Planning's own read precedes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_hdmi_receivers_rejoin_reads_busy_before_its_spec() {
    let frames = Frames::new("hdmi-rejoin-held");
    let cameras = Cameras::new(false, source());
    REJOIN_SPEC.lock().retain(|(at, _)| at != &cameras.pipeline);
    let receiver = hdmi_receiver(&cameras.secondary.id, &frames);
    discover(&cameras.engine, &[&cameras.primary, &receiver]);
    let held = hold_camera(&cameras.engine, &receiver.id);
    let (at_spec, spec) = cameras.hold("rejoin-prepare", true);
    let tick = cameras.tick();
    reached(at_spec, "the rejoin's admitted spec step").await;
    let planned = frames.opens();
    spec.send(()).unwrap();
    joined(tick);
    let cause = cameras
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .and_then(|session| session.rebind.as_ref())
        .and_then(|ctx| ctx.capture_causes.get(&receiver.id).copied());
    assert_eq!(
        (frames.opens(), cause),
        (0, Some(CaptureCause::DeviceBusy)),
        "the rejoin read a held receiver before refusing it ({planned} planning reads)"
    );
    settle(&held);
}

/// Finding 3, live swap: a swap to a held HDMI receiver is refused before its
/// spec, which on RK3588 reads the receiver's timings.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_swap_to_a_held_hdmi_receiver_is_refused_before_its_spec() {
    let frames = Frames::new("hdmi-swap-held");
    let cameras = Cameras::new(true, source());
    let receiver = hdmi_receiver("/dev/video2", &frames);
    discover(
        &cameras.engine,
        &[&cameras.primary, &cameras.secondary, &receiver],
    );
    let held = hold_camera(&cameras.engine, &receiver.id);
    let (entered, at_spec) = oneshot::channel();
    let (resume, wait) = mpsc::channel();
    *cameras.engine.layout_probe_barrier.lock() = Some((entered, wait));
    let mut apply = Peer::connect(&cameras.server).await;
    apply
        .send(
            "change-config",
            json!({"stream_id":cameras.stream,"attempt_id":"swap",
                "composition":{"secondary_input_id":receiver.id,"layout":"pip-top-right"}}),
        )
        .await;
    reached(at_spec, "the swap's spec").await;
    let planned = frames.opens();
    resume.send(()).unwrap();
    let reply = apply.next_with_timeout(BOUND).await;
    assert!(
        frames.opens() == 0 && reply["result"]["phase"] == "reverted",
        "the swap read a held receiver before refusing it ({planned} planning reads): {reply}"
    );
    assert!(cameras.has_leg(&cameras.secondary.id));
    settle(&held);
}

/// Todo 53, serial identity: a camera that returns under a new node with the
/// serial and vendor ids of one whose close is unconfirmed is not opened.
/// Matching that identity takes the engine lock, which the rejoin does not
/// hold. Held under another id, the same camera is opened and rejoined.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renumbered_camera_is_held_by_its_serial_identity() {
    for same in [true, false] {
        let frames = Frames::new(if same { "serial-held" } else { "serial-other" });
        let cameras = Cameras::new(false, frames.spec());
        let mut returning = DiscoveredDevice::video("secondary", "/dev/video3");
        returning.serial = Some("SN-1".into());
        returning.platform_hints.vendor_id = Some("2ca3".into());
        returning.platform_hints.product_id = Some("0023".into());
        cameras
            .engine
            .inner
            .lock()
            .session
            .as_mut()
            .and_then(|session| session.rebind.as_mut())
            .unwrap()
            .identities
            .insert(cameras.secondary.id.clone(), stable_identity(&returning));
        discover(&cameras.engine, &[&cameras.primary, &returning]);
        let other = "/dev/video9".to_string();
        let held = hold_camera(
            &cameras.engine,
            if same { &cameras.secondary.id } else { &other },
        );
        joined(cameras.tick());
        let (opens, rejoined) = (frames.opens(), cameras.has_leg(&returning.id));
        if same {
            assert_eq!(
                (opens, rejoined),
                (0, false),
                "a camera held under its serial identity was opened under its new node"
            );
        } else {
            assert!(
                opens > 0 && rejoined,
                "the renumbered camera never rejoined"
            );
        }
        settle(&held);
    }
}

/// A full Apply against a recovery probe already inside its native open: the
/// Apply's teardown waits for that camera step, so the replacement, the
/// production session build that admits and probes the same camera, never
/// runs while the old graph's probe still owns it. (The node is a plain file,
/// which `v4l2src` refuses before opening: what the build reached is reported.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_apply_never_reopens_a_camera_an_entered_probe_owns() {
    let frames = Frames::new("entered-probe");
    let mut probe = GraphSpec::new();
    probe.push(ElementSpec::new(HELD_FACTORY));
    probe.push(ElementSpec::new("videotestsrc"));
    let cameras = Cameras::on(
        HardwareKind::Generic,
        false,
        probe,
        json!({"layout":"pip-top-right"}),
    );
    let receiver = hdmi_receiver(&cameras.secondary.id, &frames);
    discover(&cameras.engine, &[&cameras.primary, &receiver]);
    cameras.engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms: 4_000,
        ..ChangeDeadlines::PRODUCTION
    });
    let mut wanted = cameras.params.clone();
    wanted.composition = None;
    wanted.input_id = Some(receiver.id.clone());
    let built = Arc::new(parking_lot::Mutex::new(None));
    let (building, owner) = (Arc::clone(&built), Arc::downgrade(&cameras.engine));
    cameras.engine.set_test_session_factory(Arc::new(move || {
        let engine = owner.upgrade().expect("the engine");
        let outcome = match engine.build_session(&wanted) {
            Ok(mut session) => {
                let _ = session.pipeline.set_state(gst::State::Null);
                session.teardown();
                "built".to_string()
            }
            Err(error) => error.to_string(),
        };
        *building.lock() = Some(outcome);
        let liveness = Arc::new(FrameLiveness::new(0, 0));
        liveness.record(0);
        liveness.record(1);
        Ok(Session::fake_with_gate(
            Arc::new(BuildTransport { fail: false }),
            Arc::new(AtomicU64::new(2)),
            liveness,
        ))
    }));
    let (entered, release) = hold_open(capture_leg_element_name(&cameras.secondary.id, 0));
    let tick = cameras.tick();
    reached(entered, "the recovery probe's native open").await;
    let mut apply = Peer::connect(&cameras.server).await;
    apply
        .send(
            "change-config",
            json!({"stream_id":cameras.stream,"attempt_id":"full","composition":null}),
        )
        .await;
    let reply = apply.next_with_timeout(BOUND).await;
    let replaced = built.lock().clone();
    release.send(()).unwrap();
    joined(tick);
    assert_eq!(
        replaced, None,
        "the replacement opened a camera its old graph's probe still owned: {reply}"
    );
    assert_eq!(
        reply["result"],
        json!({"attempt_id":"full","phase":"rollback_failed","reason":"teardown_timeout","state":"idle"}),
        "the Apply did not end at its teardown deadline: {reply}"
    );
}

/// One recovery pass spends one budget: a close that outlives it leaves the
/// next refused camera for a later pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovery_pass_spends_one_budget_across_refused_closes() {
    gst::init().unwrap();
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let (slow, next) = (
        hold_camera(&engine, "/dev/video5"),
        hold_camera(&engine, "/dev/video6"),
    );
    for camera in [&slow, &next] {
        camera.imp().refusals.store(0, Ordering::Release);
    }
    let (closing, release) = hold_close(&slow);
    tokio::task::block_in_place(|| engine.capture_rebind_tick());
    reached(closing, "the pass's first close").await;
    let after = next.current_state();
    release.send(()).unwrap();
    assert_eq!(
        after,
        gst::State::Ready,
        "a recovery pass closed another camera after its budget was spent"
    );
    settle(&slow);
    settle(&next);
}

/// Across passes: a camera one pass's budget did not reach is tried first by
/// the next, so it recovers while an earlier camera keeps outliving the budget
/// and refusing its close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_camera_the_budget_did_not_reach_recovers_on_the_next_pass() {
    gst::init().unwrap();
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let (slow, next) = (
        hold_camera(&engine, "/dev/video7"),
        hold_camera(&engine, "/dev/video8"),
    );
    next.imp().refusals.store(0, Ordering::Release);
    for pass in ["first", "second"] {
        let (closing, release) = hold_close(&slow);
        tokio::task::block_in_place(|| engine.capture_rebind_tick());
        reached(closing, &format!("the {pass} pass's slow close")).await;
        release.send(()).unwrap();
        tokio::task::block_in_place(|| engine.kept_capture.workers_finished());
    }
    assert_eq!(
        (slow.current_state(), next.current_state()),
        (gst::State::Ready, gst::State::Null),
        "a camera the budget did not reach was never retried"
    );
    settle(&slow);
}

/// The release owner has one closer at a time: a Stop's handback arriving
/// while a recovery pass closes waits for that pass and closes nothing
/// meanwhile, then releases everything once that close lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_handback_closes_nothing_while_a_recovery_pass_closes() {
    gst::init().unwrap();
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Rk3588));
    let (slow, next) = (
        hold_camera(&engine, "/dev/video10"),
        hold_camera(&engine, "/dev/video11"),
    );
    for camera in [&slow, &next] {
        camera.imp().refusals.store(0, Ordering::Release);
    }
    let (closing, release) = hold_close(&slow);
    let pass = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || engine.capture_rebind_tick())
    };
    reached(closing, "the recovery pass's close").await;
    let handback = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || engine.kept_capture.release_all())
    };
    joined(pass);
    let during = next.current_state();
    release.send(()).unwrap();
    let released = tokio::task::block_in_place(|| handback.join()).unwrap();
    assert_eq!(
        (during, released),
        (gst::State::Ready, true),
        "a Stop's handback closed a camera while a recovery pass was closing"
    );
}

#[path = "stop_camera_rejoin.rs"]
mod rejoin;
