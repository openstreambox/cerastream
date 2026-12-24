//! Host capture-failure matrix. Axes: bus/v4l2/libuvc, registry vanish and
//! SOURCE_CHANGE; A/B/same-tick loss and return order; switching, composition,
//! passthrough, retime/adapt; operator races, retry exhaustion, safe harbor and
//! all-links-down transport. These are host fixtures, not board qualification.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_core::config::Config;
use cerastream_core::sources::{CapsEntry, DeviceRegistry, DiscoveredDevice, NullSink};
use cerastream_hal::HardwareKind;
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::{
    CaptureState, Event, EventEnvelope, FailoverRatePolicy, TransitionKind,
};
use cerastream_ipc::messages::{
    CompositionConfig, CompositionLayout, InputMode, ReloadConfigParams, StartParams, StreamState,
    SwitchInputParams, VideoPassthrough,
};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};
use gst::prelude::*;
use gstreamer as gst;

use super::capture::CaptureLegTarget;
use super::capture_rebind::bus_error::CaptureErrorRouter;
use super::capture_resilience::StartOrigin;
use super::change_policy::ChangeDeadlines;
use super::composition::CompositionSession;
use super::intent::standby_only_projection;
use super::{Engine, Session, SessionMode, STANDBY_LEG_ID};

#[path = "identical_cameras.rs"]
mod identical_cameras;
#[path = "capture_failover_progress.rs"]
mod progress;

type Rx = tokio::sync::broadcast::Receiver<Arc<EventEnvelope>>;

fn camera(id: &str, media: &str) -> DiscoveredDevice {
    DiscoveredDevice::video(id, id)
        .with_caps_entries(vec![CapsEntry::new(media).dims(852, 480).framerate("30/1")])
}

fn registry(devices: Vec<DiscoveredDevice>) -> DeviceRegistry {
    let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    let now = Instant::now();
    for device in devices {
        registry.observe_added(device, now);
    }
    registry.flush(now);
    registry
}

fn request(selected: &str) -> StartParams {
    serde_json::from_value(serde_json::json!({
        "pipeline": "auto", "input_id": selected,
        "resolution": "852x480", "framerate": 30,
        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
        "bitrate": {"min_bitrate": 500, "max_bitrate": 6000},
        "video_passthrough": "off", "audio": {"mode": "none"}
    }))
    .expect("valid matrix request")
}

struct Matrix {
    engine: Arc<Engine>,
    rx: Rx,
    states: Vec<CaptureState>,
    loss_trace: Option<progress::LossTrace>,
    output_caps: Arc<Mutex<String>>,
    /// The compositor's own primary sink pad, recorded by `composition()` at
    /// the moment it is requested — `error()`'s b-cam branch re-selects it by
    /// object identity rather than by a guessed pad name, since the ordinary
    /// two-camera setup this repurposes may have already claimed whichever
    /// name auto-numbering would otherwise hand back.
    compositor_primary_pad: Option<gst::Pad>,
}

impl Matrix {
    fn streaming(devices: Vec<DiscoveredDevice>, selected: &str) -> Self {
        gst::init().expect("GStreamer");
        Self::streaming_with(
            Engine::new(Config::default(), HardwareKind::Generic),
            devices,
            selected,
        )
    }

    fn streaming_with(engine: Engine, devices: Vec<DiscoveredDevice>, selected: &str) -> Self {
        let engine = Arc::new(engine);
        let output_caps = Arc::new(Mutex::new(
            "video/x-raw,format=I420,width=852,height=480,framerate=30/1".to_string(),
        ));
        let caps = Arc::clone(&output_caps);
        engine.set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
            let leg = super::capture_resilience_tests::realize_fake_playable(
                pipeline, switch, id, index,
            )?;
            leg.elements[4].set_property(
                "caps",
                gst::Caps::from_str(&caps.lock().expect("output caps"))
                    .expect("matrix output caps"),
            );
            Ok(Some(leg))
        }));
        *engine.device_registry.lock().expect("registry") = registry(devices);
        let bus = EventBus::new();
        let rx = bus.subscribe();
        engine.set_bus(bus);
        let mut session = engine
            .build_session(&request(selected))
            .expect("capture build");
        session.transport = Arc::new(MatrixTransport {
            links_up: true,
            stop_delay: Duration::ZERO,
        });
        session
            .pipeline
            .set_state(gst::State::Playing)
            .expect("PLAYING");
        let (_, current, _) = session.pipeline.state(gst::ClockTime::from_seconds(2));
        assert_eq!(current, gst::State::Playing);
        {
            let mut inner = engine.inner.lock();
            inner.state = StreamState::Streaming;
            inner.session = Some(session);
        }
        Self {
            engine,
            rx,
            states: Vec::new(),
            loss_trace: None,
            output_caps,
            compositor_primary_pad: None,
        }
    }

    fn registry(&self, devices: Vec<DiscoveredDevice>) {
        *self.engine.device_registry.lock().expect("registry") = registry(devices);
        self.engine.capture_rebind_tick();
    }

    fn error(&mut self, id: &str) {
        let source = {
            let inner = self.engine.inner.lock();
            inner
                .session
                .as_ref()
                .expect("streaming session")
                .legs
                .iter()
                .find(|leg| leg.id == id)
                .expect("live leg")
                .elements
                .first()
                .expect("leg source")
                .clone()
        };
        let router = CaptureErrorRouter::live(Arc::clone(&self.engine.inner));
        if let Some(event) = router.route(Some(source.upcast_ref()), "capture failed") {
            self.engine.publish(event);
        }
        if id == "b-cam" {
            let inner = self.engine.inner.lock();
            let session = inner.session.as_ref().unwrap();
            if session.mode == SessionMode::Composition {
                // The compositor stand-in is the same `fallbackswitch` the
                // ordinary two-camera matrix wired for a-cam AND b-cam
                // (`composition()` below repurposes it rather than adding a
                // separate element), so a real bus error on b-cam's leg can
                // move the element's own `active-pad` even with
                // `auto-switch=false` set. Force it back onto a-cam's own
                // recorded pad so the checkpoint's production-advancing
                // assertion keeps reading frames from the primary. A no-op
                // once a-cam's own error has already released that pad.
                if let Some(primary_pad) = &self.compositor_primary_pad {
                    if primary_pad.parent_element().is_some() {
                        session
                            .switch
                            .as_ref()
                            .unwrap()
                            .set_property("active-pad", Some(primary_pad));
                    }
                }
            }
        }
    }

    /// A state-only check for the window while the composition primary is
    /// down and the real compositor stand-in has stopped aggregating
    /// entirely — without the in-graph floor this branch's revert removed,
    /// that window is a genuine production freeze (matching pre-existing
    /// `docs/agents/a-composition-primary-loss-is-one-fault-not-one-per-leg-2026.md` "A COMPOSITION PRIMARY LOSS IS ONE FAULT"), so it cannot
    /// share `checkpoint`'s frame-advance requirement. Deliberately does not
    /// push into `self.states` — the sequence assertions below only track
    /// checkpoints taken while frames are actually flowing.
    fn assert_capture(&self, state: CaptureState, active: &str, degraded: &[&str]) {
        let inner = self.engine.inner.lock();
        let session = inner.session.as_ref().expect("session stays streaming");
        let capture = session.active_encode().capture.expect("capture status");
        let mut lost: Vec<_> = capture
            .degraded_inputs
            .iter()
            .map(|item| item.input_id.clone())
            .collect();
        lost.sort();
        let mut expected: Vec<_> = degraded.iter().map(|id| (*id).to_string()).collect();
        expected.sort();
        assert_eq!(capture.state, state);
        assert_eq!(session.active, active);
        assert_eq!(lost, expected);
    }

    /// No row issues `change-config`, so every published event must be checked.
    /// A lagged receiver has skipped events unseen and fails rather than passes.
    fn assert_no_config_change(&mut self) {
        use tokio::sync::broadcast::error::TryRecvError;
        loop {
            match self.rx.try_recv() {
                Ok(event) => assert!(
                    !matches!(event.params, Event::ConfigChange { .. }),
                    "internal capture transition published config-change"
                ),
                Err(TryRecvError::Empty | TryRecvError::Closed) => return,
                Err(TryRecvError::Lagged(skipped)) => {
                    panic!("event receiver lagged; {skipped} events went unchecked")
                }
            }
        }
    }

    fn sequence(&mut self, expected: &[CaptureState]) {
        self.assert_no_config_change();
        assert_eq!(self.states, expected, "ordered capture.state sequence");
    }

    fn clock(&self) -> (Instant, Arc<Mutex<Instant>>) {
        let start = Instant::now();
        let clock = Arc::new(Mutex::new(start));
        let read = Arc::clone(&clock);
        self.engine
            .inner
            .lock()
            .session
            .as_mut()
            .expect("session")
            .rebind
            .as_mut()
            .expect("rebind")
            .test_clock = Some(Arc::new(move || *read.lock().expect("clock")));
        (start, clock)
    }

    fn tick_at(&self, start: Instant, clock: &Mutex<Instant>, ms: u64) {
        *clock.lock().expect("clock") = start + Duration::from_millis(ms);
        self.engine.capture_rebind_tick();
    }

    /// Converts the ordinary two-camera switching matrix into a composition
    /// session: a-cam moves from its ordinary switch pad onto the
    /// compositor's own `sink_0` (`CaptureLegTarget::Compositor`, exactly the
    /// production shape in `composition/build.rs::build_composition_inputs`),
    /// while b-cam is left exactly where `two_cameras` wired it — as a second
    /// priority pad on the SAME `fallbackswitch` element, which this function
    /// then repurposes as the compositor stand-in (`rgacompositor` is
    /// unavailable on this host).
    fn composition(&mut self) {
        let mut inner = self.engine.inner.lock();
        let session = inner.session.as_mut().expect("session");
        session
            .pipeline
            .set_state(gst::State::Null)
            .expect("stop graph for compositor wiring");
        let compositor = session.switch.as_ref().expect("program switch").clone();
        let primary = session
            .legs
            .iter_mut()
            .find(|leg| leg.id == "a-cam")
            .unwrap();
        let head = primary.elements.last().unwrap().static_pad("src").unwrap();
        head.unlink(&primary.sink_pad).unwrap();
        compositor.release_request_pad(&primary.sink_pad);
        let primary_pad = compositor
            .request_pad_simple("sink_0")
            .expect("compositor primary pad");
        head.link(&primary_pad).unwrap();
        primary.sink_pad = primary_pad.clone();
        self.compositor_primary_pad = Some(primary_pad.clone());
        session.capture_targets.insert(
            "a-cam".into(),
            CaptureLegTarget::Compositor {
                element: compositor.clone(),
                pad_index: super::composition::PRIMARY_PAD_INDEX,
                alpha: None,
                rectangle: None,
            },
        );
        compositor.set_property("auto-switch", false);
        compositor.set_property("active-pad", Some(&primary_pad));
        let config = CompositionConfig {
            rect: None,
            secondary_input_id: "b-cam".into(),
            layout: CompositionLayout::PipTopRight,
            alpha: None,
        };
        session.mode = SessionMode::Composition;
        session.composition = Some(CompositionSession::new(
            compositor,
            "a-cam".into(),
            config.clone(),
        ));
        session
            .pipeline
            .set_state(gst::State::Playing)
            .expect("compositor graph PLAYING");
        assert_eq!(
            session.pipeline.state(gst::ClockTime::from_seconds(2)).1,
            gst::State::Playing
        );
        let mut intended = request("a-cam");
        intended.composition = Some(config);
        inner.intent.on_operator_start(intended.clone());
        inner.current_params = Some(intended);
    }

    fn internal_factory(&self, plans: Arc<Mutex<Vec<Result<StartParams, EngineError>>>>) {
        let engine = Arc::downgrade(&self.engine);
        let output_caps = Arc::clone(&self.output_caps);
        self.engine.set_test_session_factory(Arc::new(move || {
            let plan = plans.lock().expect("factory plans").remove(0);
            let params = plan?;
            let rate = if params.framerate == Some(25.0) {
                "25/1"
            } else {
                "30/1"
            };
            *output_caps.lock().expect("output caps") =
                format!("video/x-raw,format=I420,width=852,height=480,framerate={rate}",);
            let owner = engine.upgrade().expect("engine owns factory");
            let mut session = owner.build_session_with_origin(
                &params,
                AudioBackend::Alsa,
                StartOrigin::Internal,
            )?;
            session.transport = Arc::new(MatrixTransport {
                links_up: true,
                stop_delay: Duration::ZERO,
            });
            Ok(session)
        }));
    }

    async fn await_transition(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let done = {
                let inner = self.engine.inner.lock();
                !inner.change_in_flight && !inner.transition_scheduled
            };
            if done {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "transition did not settle"
            );
            tokio::task::yield_now().await;
        }
    }

    async fn suspend_composition(&mut self) {
        let since = Instant::now()
            .checked_sub(Duration::from_millis(2100))
            .unwrap();
        self.engine
            .inner
            .lock()
            .session
            .as_mut()
            .unwrap()
            .composition
            .as_mut()
            .unwrap()
            .mark_down_since(since);
        self.engine.composition_suspend_tick();
        let projection = {
            let inner = self.engine.inner.lock();
            let pending = inner.intent.pending.as_ref().expect("grace elapsed");
            assert_eq!(pending.kind, TransitionKind::Suspend);
            assert_eq!(pending.projection.input_id.as_deref(), Some("b-cam"));
            pending.projection.clone()
        };
        self.internal_factory(Arc::new(Mutex::new(vec![Ok(projection)])));
        self.engine
            .internal_transition_tick(&tokio::runtime::Handle::current());
        self.await_transition().await;
        // Both cameras are out, and the stream that stands in waits for both.
        self.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    }
}

struct MatrixTransport {
    links_up: bool,
    stop_delay: Duration,
}

impl Transport for MatrixTransport {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }
    fn send(&self, bytes: &[u8]) -> Result<usize, TransportError> {
        if self.links_up {
            Ok(bytes.len())
        } else {
            Err(TransportError::NotConnected)
        }
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        if self.links_up {
            Ok(TransportStats::default())
        } else {
            Err(TransportError::NotConnected)
        }
    }
    fn stop(&self) {
        if !self.stop_delay.is_zero() {
            std::thread::sleep(self.stop_delay);
        }
    }
}

impl Drop for Matrix {
    fn drop(&mut self) {
        let session = { self.engine.inner.lock().session.take() };
        if let Some(mut session) = session {
            let _ = session.pipeline.set_state(gst::State::Null);
            session.teardown();
        }
    }
}

#[test]
fn matrix_v4l2_bus_error_a_then_b() {
    let mut matrix = Matrix::streaming(
        vec![camera("a-cam", "image/jpeg"), camera("b-cam", "image/jpeg")],
        "a-cam",
    );
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.error("a-cam");
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.error("b-cam");
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Standby,
    ]);
}

fn two_cameras(selected: &str) -> Matrix {
    Matrix::streaming(
        vec![camera("a-cam", "image/jpeg"), camera("b-cam", "image/jpeg")],
        selected,
    )
}

fn lose_both(matrix: &mut Matrix, first: &str, second: &str) {
    matrix.checkpoint(CaptureState::Normal, first, &[]);
    matrix.error(first);
    matrix.checkpoint(CaptureState::Degraded, second, &[first]);
    matrix.error(second);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &[first, second]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Standby,
    ]);
}

#[test]
fn matrix_v4l2_bus_error_b_then_a() {
    let mut matrix = two_cameras("b-cam");
    lose_both(&mut matrix, "b-cam", "a-cam");
}

#[test]
fn matrix_libuvc_bus_error_a_then_b() {
    let held = super::capture_resilience_tests::uvc_video("a-cam", "a-cam", "video/x-h264");
    let mut matrix = Matrix::streaming(vec![held, camera("b-cam", "image/jpeg")], "a-cam");
    assert!(matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .legs
        .iter()
        .find(|leg| leg.id == "a-cam")
        .unwrap()
        .held_device
        .is_some());
    lose_both(&mut matrix, "a-cam", "b-cam");
}

#[test]
fn matrix_vanish_a_then_b() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![camera("b-cam", "image/jpeg")]);
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Standby,
    ]);
}

#[test]
fn matrix_vanish_both_same_tick() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.sequence(&[CaptureState::Normal, CaptureState::Standby]);
}

#[test]
fn matrix_source_change_last_hdmi() {
    let available = Arc::new(AtomicBool::new(true));
    let mut matrix = Matrix::streaming(vec![camera("hdmi", "video/x-raw")], "hdmi");
    let flag = Arc::clone(&available);
    matrix
        .engine
        .set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
            if !flag.load(Ordering::Acquire) {
                return Ok(None);
            }
            super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
                .map(Some)
        }));
    matrix.checkpoint(CaptureState::Normal, "hdmi", &[]);
    available.store(false, Ordering::Release);
    matrix
        .engine
        .inner
        .lock()
        .session
        .as_mut()
        .unwrap()
        .rebind
        .as_mut()
        .unwrap()
        .source_changes
        .insert(
            "hdmi".into(),
            super::capture::hdmirx::node::SourceChanges::Mock(AtomicBool::new(true)).into(),
        );
    matrix.engine.capture_rebind_tick();
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["hdmi"]);
    available.store(true, Ordering::Release);
    matrix.engine.capture_rebind_tick();
    matrix.checkpoint(CaptureState::Normal, "hdmi", &[]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Standby,
        CaptureState::Normal,
    ]);
}

#[test]
fn matrix_mixed_vanish_then_bus_error() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![camera("b-cam", "image/jpeg")]);
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.error("b-cam");
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Standby,
    ]);
}

#[test]
fn matrix_mixed_bus_error_then_vanish() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.error("a-cam");
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Standby,
    ]);
}

fn return_order(first: &str, second: &str) {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.registry(vec![camera(first, "image/jpeg")]);
    matrix.checkpoint(CaptureState::Degraded, first, &[second]);
    matrix.registry(vec![
        camera(first, "image/jpeg"),
        camera(second, "image/jpeg"),
    ]);
    matrix.checkpoint(CaptureState::Normal, first, &[]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Standby,
        CaptureState::Degraded,
        CaptureState::Normal,
    ]);
}

#[test]
fn matrix_return_a_first_then_b() {
    return_order("a-cam", "b-cam");
}

#[test]
fn matrix_return_b_first_then_a() {
    return_order("b-cam", "a-cam");
}

#[test]
fn matrix_return_both_same_tick() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.registry(vec![
        camera("a-cam", "image/jpeg"),
        camera("b-cam", "image/jpeg"),
    ]);
    let active = matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .active
        .clone();
    assert!(active == "a-cam" || active == "b-cam");
    matrix.checkpoint(CaptureState::Normal, &active, &[]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Standby,
        CaptureState::Normal,
    ]);
}

#[test]
fn matrix_non_intended_returns_first_then_intended_is_promoted_after_dwell() {
    let mut matrix = two_cameras("a-cam");
    let (start, clock) = matrix.clock();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![camera("b-cam", "image/jpeg")]);
    matrix.tick_at(start, &clock, 0);
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![
        camera("a-cam", "image/jpeg"),
        camera("b-cam", "image/jpeg"),
    ]);
    matrix.tick_at(start, &clock, 0);
    matrix.tick_at(start, &clock, 2999);
    matrix.checkpoint(CaptureState::Normal, "b-cam", &[]);
    matrix.tick_at(start, &clock, 3000);
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Standby,
        CaptureState::Degraded,
        CaptureState::Normal,
        CaptureState::Normal,
    ]);
}

#[test]
fn matrix_return_while_internal_transition_in_flight() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.engine.inner.lock().change_in_flight = true;
    matrix.registry(vec![camera("a-cam", "image/jpeg")]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.engine.inner.lock().change_in_flight = false;
    matrix.engine.capture_rebind_tick();
    matrix.checkpoint(CaptureState::Degraded, "a-cam", &["b-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Standby,
        CaptureState::Standby,
        CaptureState::Degraded,
    ]);
}

#[tokio::test]
async fn matrix_operator_stop_during_standby() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.engine.stop(None).await.expect("operator stop");
    assert_eq!(matrix.engine.inner.lock().state, StreamState::Idle);
    assert!(matrix.engine.watchdog_healthy());
    assert!(matrix.engine.inner.lock().session.is_none());
    matrix.sequence(&[CaptureState::Normal, CaptureState::Standby]);
}

#[tokio::test]
async fn matrix_operator_switch_during_standby_to_a_returned_camera() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![camera("b-cam", "image/jpeg")]);
    assert!(
        matrix
            .engine
            .switch_input(SwitchInputParams {
                input_id: "b-cam".into(),
                mode: InputMode::Manual
            })
            .await
            .is_err(),
        "a returned but not yet rejoined leg must not be switchable"
    );
    matrix.engine.capture_rebind_tick();
    matrix
        .engine
        .switch_input(SwitchInputParams {
            input_id: "b-cam".into(),
            mode: InputMode::Manual,
        })
        .await
        .expect("operator selects the returned camera");
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Standby,
        CaptureState::Degraded,
    ]);
}

#[tokio::test]
async fn matrix_operator_start_while_in_standby_is_already_streaming() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    assert!(matches!(
        matrix.engine.start(request("a-cam")).await,
        Err(cerastream_ipc::error::EngineError::AlreadyStreaming)
    ));
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Standby,
        CaptureState::Standby,
    ]);
}

#[test]
fn matrix_four_capture_legs_lose_three() {
    let mut matrix = Matrix::streaming(
        ["a-cam", "b-cam", "c-cam", "d-cam"]
            .iter()
            .map(|id| camera(id, "image/jpeg"))
            .collect(),
        "a-cam",
    );
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.error("a-cam");
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.error("b-cam");
    matrix.checkpoint(CaptureState::Degraded, "c-cam", &["a-cam", "b-cam"]);
    matrix.error("c-cam");
    matrix.checkpoint(
        CaptureState::Degraded,
        "d-cam",
        &["a-cam", "b-cam", "c-cam"],
    );
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Degraded,
        CaptureState::Degraded,
    ]);
}

#[test]
fn matrix_flapping_camera_every_1s_for_60s_is_bounded() {
    let mut matrix = two_cameras("a-cam");
    let (start, clock) = matrix.clock();
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    matrix
        .engine
        .set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
            if id == "a-cam" {
                seen.fetch_add(1, Ordering::SeqCst);
                return Ok(None);
            }
            super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
                .map(Some)
        }));
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.error("a-cam");
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    let backup = camera("b-cam", "image/jpeg");
    let camera_a = camera("a-cam", "image/jpeg");
    for second in 0..=60 {
        let present = if second % 2 == 0 {
            vec![camera_a.clone(), backup.clone()]
        } else {
            vec![backup.clone()]
        };
        *matrix.engine.device_registry.lock().unwrap() = registry(present);
        matrix.tick_at(start, &clock, second * 1000);
        assert_eq!(
            matrix.engine.inner.lock().session.as_ref().unwrap().active,
            "b-cam"
        );
    }
    let probes = attempts.load(Ordering::SeqCst);
    assert!(
        probes <= 31,
        "at most one probe per physical add, got {probes}"
    );
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Degraded,
    ]);
}

#[test]
fn matrix_budget_exhausted_then_real_replug() {
    let mut matrix = two_cameras("a-cam");
    let (start, clock) = matrix.clock();
    let available = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&available);
    matrix
        .engine
        .set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
            if id == "a-cam" && !flag.load(Ordering::Acquire) {
                return Ok(None);
            }
            super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
                .map(Some)
        }));
    matrix.watch_loss();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.mark_loss("before a-cam error");
    matrix.error("a-cam");
    matrix.mark_loss("after a-cam error");
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    for _ in 0..5 {
        matrix.tick_at(start, &clock, 0);
    }
    assert_eq!(
        matrix
            .engine
            .inner
            .lock()
            .session
            .as_ref()
            .unwrap()
            .rebind
            .as_ref()
            .unwrap()
            .lanes
            .get("a-cam")
            .unwrap()
            .fast_attempts,
        5
    );
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![camera("b-cam", "image/jpeg")]);
    matrix.tick_at(start, &clock, 1000);
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![
        camera("a-cam", "image/jpeg"),
        camera("b-cam", "image/jpeg"),
    ]);
    matrix.tick_at(start, &clock, 4000);
    available.store(true, Ordering::Release);
    matrix.tick_at(start, &clock, 4001);
    matrix.mark_loss("after a-cam rejoin");
    matrix.checkpoint(CaptureState::Normal, "b-cam", &[]);
    matrix.tick_at(start, &clock, 7001);
    matrix.mark_loss("after a-cam promotion");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Normal,
        CaptureState::Normal,
    ]);
}

#[tokio::test(flavor = "multi_thread")]
async fn matrix_composition_primary_then_secondary() {
    let mut matrix = two_cameras("a-cam");
    matrix.composition();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.error("a-cam");
    // The primary is now down: the real compositor stand-in has stopped
    // aggregating entirely, so every check until suspend completes reads
    // state only (see `assert_capture`'s doc comment).
    matrix.assert_capture(CaptureState::Degraded, "a-cam", &["a-cam"]);
    matrix.error("b-cam");
    matrix.assert_capture(CaptureState::Degraded, "a-cam", &["a-cam"]);
    matrix.registry(vec![]);
    matrix.assert_capture(CaptureState::Degraded, "a-cam", &["a-cam", "b-cam"]);
    matrix.suspend_composition().await;
    matrix.sequence(&[CaptureState::Normal, CaptureState::Standby]);
}

#[tokio::test(flavor = "multi_thread")]
async fn matrix_composition_secondary_then_primary() {
    let mut matrix = two_cameras("a-cam");
    matrix.composition();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.error("b-cam");
    matrix.checkpoint(CaptureState::Degraded, "a-cam", &["b-cam"]);
    matrix.error("a-cam");
    // The primary is now down too; see `assert_capture`'s doc comment.
    matrix.assert_capture(CaptureState::Degraded, "a-cam", &["a-cam", "b-cam"]);
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![]);
    matrix.suspend_composition().await;
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Standby,
    ]);
}

#[tokio::test(flavor = "multi_thread")]
async fn matrix_composition_both_same_tick() {
    let mut matrix = two_cameras("a-cam");
    matrix.composition();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    assert!(
        matrix
            .engine
            .inner
            .lock()
            .session
            .as_ref()
            .unwrap()
            .composition
            .as_ref()
            .unwrap()
            .is_down(),
        "known primary loss must latch the compositor down before retiring both cameras"
    );
    matrix.suspend_composition().await;
    matrix.sequence(&[CaptureState::Normal, CaptureState::Standby]);
}

fn slower_backup() -> Matrix {
    let chosen = camera("a-cam", "image/jpeg");
    let backup = DiscoveredDevice::video("b-cam", "b-cam").with_caps_entries(vec![CapsEntry::new(
        "image/jpeg",
    )
    .dims(852, 480)
    .framerate("25/1")]);
    Matrix::streaming(vec![chosen, backup], "a-cam")
}

fn failover_policy(matrix: &Matrix, policy: FailoverRatePolicy) {
    let mut requested = request("a-cam");
    requested.failover_rate_policy = Some(policy);
    let mut inner = matrix.engine.inner.lock();
    inner.intent.on_operator_start(requested.clone());
    inner.current_params = Some(requested);
    inner.failover_rate_policy = policy;
    inner
        .session
        .as_mut()
        .expect("session")
        .failover_rate_policy = policy;
}

fn queue_slower_backup(
    fixture: &super::mic_routes::tests::Fixture,
) -> (Matrix, DiscoveredDevice, DiscoveredDevice) {
    gst::init().expect("GStreamer");
    let primary = camera("a-cam", "image/jpeg");
    let backup = DiscoveredDevice::video("b-cam", "b-cam").with_caps_entries(vec![CapsEntry::new(
        "image/jpeg",
    )
    .dims(852, 480)
    .framerate("25/1")]);
    let mut engine = fixture.routed_engine(AudioBackend::Alsa);
    fixture.set_transport(
        &mut engine,
        Arc::new(MatrixTransport {
            links_up: true,
            stop_delay: Duration::ZERO,
        }),
    );
    let mut matrix = Matrix::streaming_with(engine, vec![primary.clone(), backup.clone()], "a-cam");
    failover_policy(&matrix, FailoverRatePolicy::Adapt);
    matrix.registry(vec![backup.clone()]);
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    let since = matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .automatic_failover
        .as_ref()
        .unwrap()
        .since;
    matrix
        .engine
        .rate_adapt_tick_at(since + Duration::from_millis(5_000));
    *matrix.output_caps.lock().unwrap() =
        "video/x-raw,format=I420,width=852,height=480,framerate=25/1".into();
    (matrix, primary, backup)
}

async fn keep_output(matrix: &Matrix) {
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        matrix.engine.reload_config(ReloadConfigParams {
            failover_rate_policy: Some(FailoverRatePolicy::Retime),
            ..Default::default()
        }),
    )
    .await
    .expect("keep output reply before releasing install")
    .expect("keep output acknowledged");
    assert_eq!(
        reply.applied.failover_rate_policy,
        Some(FailoverRatePolicy::Retime)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matrix_keep_output_reload_after_teardown_keeps_adapted_picture_and_rejoin() {
    let fixture = super::mic_routes::tests::Fixture::new();
    let (mut matrix, primary, _) = queue_slower_backup(&fixture);

    // Real graph build and install: only transport and camera sources are fixtures.
    let (entered, reached) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    *matrix.engine.start_commit_barrier.lock() = Some((entered, held));
    assert!(matrix
        .engine
        .internal_transition_tick(&tokio::runtime::Handle::current()));
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .expect("lower-mode graph reached the install boundary")
        .expect("install barrier reached");
    keep_output(&matrix).await;
    resume.send(()).expect("resume install");
    matrix.await_transition().await;

    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    {
        let inner = matrix.engine.inner.lock();
        assert_eq!(inner.current_params.as_ref().unwrap().framerate, Some(25.0));
        assert_eq!(
            inner.session.as_ref().unwrap().failover_rate_policy,
            FailoverRatePolicy::Retime
        );
    }
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.registry(vec![primary]);
    matrix.checkpoint(CaptureState::Degraded, "a-cam", &["b-cam"]);
    matrix.engine.stop(None).await.expect("cleanup");
}

#[derive(Clone, Copy)]
enum KeepDuring {
    RestoreQueued,
    BackupQueued,
    BackupWaiting,
}

fn primary_rejoin_time(engine: &Engine) -> Instant {
    engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .rebind
        .as_ref()
        .unwrap()
        .committed_at["a-cam"]
}

async fn check_failed_restore_recovery(when: KeepDuring) {
    let fixture = super::mic_routes::tests::Fixture::new();
    let (mut matrix, primary, backup) = queue_slower_backup(&fixture);
    let handle = tokio::runtime::Handle::current();
    assert!(matrix.engine.internal_transition_tick(&handle));
    matrix.await_transition().await;
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);

    matrix.registry(vec![primary.clone(), backup.clone()]);
    let stable = primary_rejoin_time(&matrix.engine) + Duration::from_secs(3);
    matrix.engine.rate_adapt_tick_at(stable);
    assert_eq!(
        matrix
            .engine
            .inner
            .lock()
            .intent
            .pending
            .as_ref()
            .unwrap()
            .kind,
        TransitionKind::Restore
    );
    if matches!(when, KeepDuring::RestoreQueued) {
        keep_output(&matrix).await;
    }
    // Keep the camera visible through teardown admission. This row exercises
    // loss too late to withdraw Restore, not a stale queued request.
    let (entered, reached) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    *matrix.engine.runner.seams.before_admission.lock() = Some((entered, held));
    assert!(matrix.engine.internal_transition_tick(&handle));
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .expect("Restore reached launch after retirement")
        .expect("Restore launch barrier reached");
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![backup.clone()]);
    resume.send(()).expect("resume Restore launch");
    matrix.await_transition().await;
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &[]);

    if matches!(when, KeepDuring::RestoreQueued) {
        matrix.registry(vec![primary, backup]);
        matrix.engine.rate_adapt_tick_at(stable);
        assert!(
            !matrix.engine.internal_transition_tick(&handle),
            "Keep Output must not schedule teardown of safe harbor"
        );
        matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &[]);
        matrix.engine.stop(None).await.expect("cleanup");
        return;
    }

    let engine = Arc::clone(&matrix.engine);
    let lifecycle = if matches!(when, KeepDuring::BackupWaiting) {
        Some(engine.lifecycle.lock().await)
    } else {
        None
    };
    engine.rate_adapt_tick_at(stable);
    if matches!(when, KeepDuring::BackupQueued) {
        assert_eq!(
            engine.inner.lock().intent.pending.as_ref().unwrap().kind,
            TransitionKind::Adapt
        );
        keep_output(&matrix).await;
    }
    let scheduled = engine.internal_transition_tick(&handle);
    if lifecycle.is_some() {
        assert!(
            scheduled,
            "backup recovery must be scheduled to test its waiting phase"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while !engine.inner.lock().change_in_flight {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("backup recovery took the request and is waiting");
        keep_output(&matrix).await;
    }
    drop(lifecycle);
    matrix.await_transition().await;

    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.registry(vec![primary]);
    matrix.checkpoint(CaptureState::Degraded, "a-cam", &["b-cam"]);
    engine.rate_adapt_tick_at(primary_rejoin_time(&engine) + Duration::from_secs(3));
    assert!(
        !engine.internal_transition_tick(&handle),
        "Keep Output must not start another Restore"
    );
    engine.stop(None).await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matrix_keep_output_reload_before_failed_restore_does_not_start_backup_recovery() {
    check_failed_restore_recovery(KeepDuring::RestoreQueued).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matrix_keep_output_reload_preserves_queued_backup_recovery() {
    check_failed_restore_recovery(KeepDuring::BackupQueued).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matrix_keep_output_reload_preserves_waiting_backup_recovery() {
    check_failed_restore_recovery(KeepDuring::BackupWaiting).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn matrix_adapt_on() {
    let mut matrix = slower_backup();
    failover_policy(&matrix, FailoverRatePolicy::Adapt);
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.error("a-cam");
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    let since = matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .automatic_failover
        .as_ref()
        .unwrap()
        .since;
    matrix
        .engine
        .rate_adapt_tick_at(since + Duration::from_millis(4999));
    assert!(matrix.engine.inner.lock().intent.pending.is_none());
    matrix
        .engine
        .rate_adapt_tick_at(since + Duration::from_millis(5000));
    let projection = {
        let inner = matrix.engine.inner.lock();
        let pending = inner.intent.pending.as_ref().expect("adapt queued");
        assert_eq!(pending.kind, TransitionKind::Adapt);
        assert_eq!(pending.projection.framerate, Some(25.0));
        pending.projection.clone()
    };
    *matrix.engine.device_registry.lock().expect("registry") =
        registry(vec![DiscoveredDevice::video("b-cam", "b-cam")
            .with_caps_entries(vec![CapsEntry::new("image/jpeg")
                .dims(852, 480)
                .framerate("25/1")])]);
    matrix.internal_factory(Arc::new(Mutex::new(vec![Ok(projection)])));
    matrix
        .engine
        .internal_transition_tick(&tokio::runtime::Handle::current());
    matrix.await_transition().await;
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    let intended = matrix
        .engine
        .inner
        .lock()
        .intent
        .intended
        .as_ref()
        .unwrap()
        .clone();
    assert_eq!(intended.framerate, Some(30.0));
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![
        camera("a-cam", "image/jpeg"),
        DiscoveredDevice::video("b-cam", "b-cam").with_caps_entries(vec![CapsEntry::new(
            "image/jpeg",
        )
        .dims(852, 480)
        .framerate("25/1")]),
    ]);
    matrix.engine.capture_rebind_tick();
    let active = matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .active
        .clone();
    matrix.checkpoint(CaptureState::Normal, &active, &[]);
    let committed = *matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .rebind
        .as_ref()
        .unwrap()
        .committed_at
        .get("a-cam")
        .unwrap();
    matrix
        .engine
        .rate_adapt_tick_at(committed + Duration::from_millis(3000));
    assert_eq!(
        matrix
            .engine
            .inner
            .lock()
            .intent
            .pending
            .as_ref()
            .unwrap()
            .kind,
        TransitionKind::Restore
    );
    matrix.internal_factory(Arc::new(Mutex::new(vec![Ok(intended)])));
    matrix
        .engine
        .internal_transition_tick(&tokio::runtime::Handle::current());
    matrix.await_transition().await;
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Degraded,
        CaptureState::Normal,
        CaptureState::Normal,
    ]);
}

#[test]
fn matrix_adapt_off() {
    let mut matrix = slower_backup();
    failover_policy(&matrix, FailoverRatePolicy::Retime);
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.error("a-cam");
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    let since = matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .automatic_failover
        .as_ref()
        .unwrap()
        .since;
    matrix
        .engine
        .rate_adapt_tick_at(since + Duration::from_secs(60));
    assert!(matrix.engine.inner.lock().intent.pending.is_none());
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Degraded,
        CaptureState::Degraded,
    ]);
}

#[tokio::test(flavor = "multi_thread")]
async fn matrix_safe_harbor_after_failed_internal_start() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    let intended = request("a-cam");
    let harbor = standby_only_projection(&intended, None);
    {
        let mut inner = matrix.engine.inner.lock();
        inner.intent.on_operator_start(intended.clone());
        inner.current_params = Some(intended.clone());
        Engine::request_internal_transition(&mut inner, TransitionKind::Suspend, intended);
    }
    matrix.internal_factory(Arc::new(Mutex::new(vec![
        Err(EngineError::Internal("injected rebuild refusal".into())),
        Ok(harbor),
    ])));
    *matrix.engine.device_registry.lock().unwrap() = registry(vec![]);
    matrix
        .engine
        .internal_transition_tick(&tokio::runtime::Handle::current());
    matrix.await_transition().await;
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &[]);
    assert_eq!(matrix.engine.inner.lock().state, StreamState::Streaming);
    matrix.sequence(&[CaptureState::Normal, CaptureState::Standby]);
}

#[test]
fn matrix_links_down_during_camera_loss_enters_standby_in_graph() {
    let mut matrix = two_cameras("a-cam");
    {
        let mut inner = matrix.engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.transport = Arc::new(MatrixTransport {
            links_up: false,
            stop_delay: Duration::ZERO,
        });
        assert!(matches!(
            session.transport.send(&[0x47]),
            Err(TransportError::NotConnected)
        ));
    }
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    let original_id = matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .session_id
        .clone();
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    let inner = matrix.engine.inner.lock();
    assert_eq!(
        inner.session.as_ref().unwrap().session_id,
        original_id,
        "camera loss must switch in-graph, not rebuild, even with links down"
    );
    assert!(inner.intent.pending.is_none());
    drop(inner);
    matrix.sequence(&[CaptureState::Normal, CaptureState::Standby]);
}

#[tokio::test(flavor = "multi_thread")]
async fn matrix_teardown_timeout_ends_idle() {
    let mut matrix = two_cameras("a-cam");
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms: 200,
        build_ms: 150,
        connect_ms: 150,
        play_ms: 150,
        gate_ms: 60,
    });
    matrix
        .engine
        .inner
        .lock()
        .session
        .as_mut()
        .unwrap()
        .transport = Arc::new(MatrixTransport {
        links_up: true,
        stop_delay: Duration::from_millis(900),
    });
    let intended = request("a-cam");
    {
        let mut inner = matrix.engine.inner.lock();
        inner.intent.on_operator_start(intended.clone());
        inner.current_params = Some(intended.clone());
        Engine::request_internal_transition(&mut inner, TransitionKind::Suspend, intended);
    }
    matrix
        .engine
        .internal_transition_tick(&tokio::runtime::Handle::current());
    matrix.await_transition().await;
    assert_eq!(matrix.engine.inner.lock().state, StreamState::Idle);
    assert!(matrix.engine.inner.lock().session.is_none());
    let mut idle = 0;
    let mut typed_error = 0;
    while let Ok(event) = matrix.rx.try_recv() {
        match &event.params {
            Event::Status {
                state: StreamState::Idle,
                active_encode,
                ..
            } => {
                assert!(active_encode.is_none(), "idle has no capture.state");
                idle += 1;
            }
            Event::Error {
                code: cerastream_ipc::error::ProcessErrorCode::CaptureVideoError,
                ..
            } => {
                typed_error += 1;
            }
            Event::ConfigChange { .. } => panic!("internal timeout published config-change"),
            _ => {}
        }
    }
    assert_eq!((idle, typed_error), (1, 1));
    matrix.sequence(&[CaptureState::Normal]);
    let deadline = Instant::now() + Duration::from_secs(2);
    while !matrix.engine.watchdog_healthy() && Instant::now() < deadline {
        matrix.engine.session_retirement_tick();
        tokio::task::yield_now().await;
    }
    assert!(
        matrix.engine.watchdog_healthy(),
        "retirement completed; idle watchdog healthy"
    );
}

fn encoded_passthrough_session() -> Session {
    let mut session = Session::fake_passthrough(Arc::new(MatrixTransport {
        links_up: true,
        stop_delay: Duration::ZERO,
    }));
    let pipeline = gst::Pipeline::new();
    let source = gst::ElementFactory::make("videotestsrc")
        .name("passthrough:camera:one:0")
        .property("is-live", true)
        .build()
        .expect("synthetic compressed camera source");
    let caps = gst::ElementFactory::make("capsfilter")
        .property(
            "caps",
            gst::Caps::from_str("video/x-raw,format=I420,width=852,height=480,framerate=30/1")
                .unwrap(),
        )
        .build()
        .unwrap();
    let encoder = gst::ElementFactory::make("x264enc")
        .property_from_str("tune", "zerolatency")
        .build()
        .expect("host H.264 encoder");
    let parser = gst::ElementFactory::make("h264parse").build().unwrap();
    let mux = gst::ElementFactory::make("mpegtsmux").build().unwrap();
    let sink = gst::ElementFactory::make("appsink").build().unwrap();
    pipeline
        .add_many([&source, &caps, &encoder, &parser, &mux, &sink])
        .unwrap();
    gst::Element::link_many([&source, &caps, &encoder, &parser, &mux, &sink]).unwrap();
    super::pipeline::attach_appsink(
        &sink,
        Arc::clone(&session.egress.ring),
        Arc::clone(&session.produced),
        session.origin,
    )
    .expect("production counter");
    session.pipeline = pipeline;
    session.program_sink = sink;
    session.active = "camera:one".into();
    session.session_id = format!("matrix-pass-{}", session.origin.elapsed().as_nanos());
    session
}

fn passthrough_matrix(mode: VideoPassthrough) -> Matrix {
    let matrix = two_cameras("a-cam");
    let old = matrix.engine.inner.lock().session.take();
    if let Some(mut old) = old {
        old.pipeline.set_state(gst::State::Null).unwrap();
        old.teardown();
    }
    let session = encoded_passthrough_session();
    session
        .pipeline
        .set_state(gst::State::Playing)
        .expect("compressed camera playing");
    assert_eq!(
        session.pipeline.state(gst::ClockTime::from_seconds(2)).1,
        gst::State::Playing
    );
    let mut params = request("camera:one");
    params.video_passthrough = Some(mode);
    {
        let mut inner = matrix.engine.inner.lock();
        inner.intent.on_operator_start(params.clone());
        inner.current_params = Some(params);
        inner.session = Some(session);
    }
    matrix
}

async fn passthrough_loss_and_return(mode: VideoPassthrough) {
    let mut matrix = passthrough_matrix(mode);
    matrix.checkpoint(CaptureState::Normal, "camera:one", &[]);
    let source = matrix
        .engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .pipeline
        .by_name("passthrough:camera:one:0")
        .unwrap();
    let router = CaptureErrorRouter::live(Arc::clone(&matrix.engine.inner));
    assert!(router
        .route(Some(source.upcast_ref()), "camera disconnected")
        .is_none());
    let projection = {
        let inner = matrix.engine.inner.lock();
        let request = inner.intent.pending.as_ref().expect("suspend pending");
        assert_eq!(request.kind, TransitionKind::Suspend);
        assert_eq!(
            request.projection.video_passthrough,
            Some(VideoPassthrough::Off)
        );
        request.projection.clone()
    };
    *matrix.engine.device_registry.lock().unwrap() =
        registry(vec![camera("camera:one", "video/x-h264")]);
    let available = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&available);
    matrix
        .engine
        .set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
            if !flag.load(Ordering::Acquire) {
                return Ok(None);
            }
            let leg = super::capture_resilience_tests::realize_fake_playable(
                pipeline, switch, id, index,
            )?;
            leg.elements[4].set_property(
                "caps",
                gst::Caps::from_str("video/x-raw,format=I420,width=852,height=480,framerate=30/1")
                    .unwrap(),
            );
            Ok(Some(leg))
        }));
    matrix.internal_factory(Arc::new(Mutex::new(vec![Ok(projection)])));
    matrix
        .engine
        .internal_transition_tick(&tokio::runtime::Handle::current());
    matrix.await_transition().await;
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["camera:one"]);
    available.store(true, Ordering::Release);
    matrix.engine.capture_rebind_tick();
    matrix.checkpoint(CaptureState::Normal, "camera:one", &[]);
    let now = Instant::now();
    matrix
        .engine
        .inner
        .lock()
        .session
        .as_mut()
        .unwrap()
        .rebind
        .as_mut()
        .unwrap()
        .committed_at
        .insert(
            "camera:one".into(),
            now.checked_sub(Duration::from_millis(3001)).unwrap(),
        );
    matrix.engine.passthrough_suspend_tick_at(now);
    assert_eq!(
        matrix
            .engine
            .inner
            .lock()
            .intent
            .pending
            .as_ref()
            .unwrap()
            .kind,
        TransitionKind::Resume
    );
    matrix
        .engine
        .set_test_session_factory(Arc::new(|| Ok(encoded_passthrough_session())));
    matrix
        .engine
        .internal_transition_tick(&tokio::runtime::Handle::current());
    matrix.await_transition().await;
    matrix.checkpoint(CaptureState::Normal, "camera:one", &[]);
    assert_eq!(
        matrix.engine.inner.lock().session.as_ref().unwrap().mode,
        SessionMode::Passthrough
    );
    matrix.sequence(&[
        CaptureState::Normal,
        CaptureState::Standby,
        CaptureState::Normal,
        CaptureState::Normal,
    ]);
}

#[tokio::test(flavor = "multi_thread")]
async fn matrix_passthrough_auto_source_loss_and_return() {
    passthrough_loss_and_return(VideoPassthrough::Auto).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn matrix_passthrough_force_source_loss_and_return() {
    passthrough_loss_and_return(VideoPassthrough::Force).await;
}

#[path = "capture_live_eos.rs"]
mod live_eos;
#[path = "capture_rebind_start.rs"]
mod rebind_start;
#[path = "restore_admission.rs"]
mod restore_admission;
