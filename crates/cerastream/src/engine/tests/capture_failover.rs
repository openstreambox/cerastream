use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_core::config::Config;
use cerastream_core::graph::{Framerate, Overrides, Resolution, VideoCodec};
use cerastream_core::sources::{
    CapsEntry, DeviceRegistry, DiscoveredDevice, InputKind, NullSink, SourceSpec,
};
use cerastream_hal::HardwareKind;
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::{Event, EventEnvelope};
use cerastream_ipc::messages::{
    BitrateControl, CompositionConfig, CompositionLayout, InputMode, ReloadBitrate,
    ReloadConfigParams, StartParams, StreamState, SwitchInputParams,
};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};
use gstreamer::prelude::*;

use super::bitrate_bounds::BitrateBounds;
use super::capture::source_mode::{SourceMode, SourceModeClass};
use super::capture::{CaptureIntent, CaptureLegBuild};
use super::capture_rebind::bus_error::CaptureErrorRouter;
use super::capture_resilience_tests::teardown_live_session;
use super::composition::CompositionSelection;
use super::held_devices::leg_input_kind;
use super::pipeline::bus_loop;
use super::session::resolve_session_encode;
use super::{Engine, Session, StreamingLevelTap, STANDBY_LEG_ID};

fn camera(id: &str, media: &str, resolution: Resolution, rate: &str) -> DiscoveredDevice {
    let (width, height) = resolution.dims();
    DiscoveredDevice::video(id, id).with_caps_entries(vec![CapsEntry::new(media)
        .dims(width, height)
        .framerate(rate)])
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
    let mut request: StartParams = serde_json::from_value(serde_json::json!({
        "pipeline": "auto",
        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
        "bitrate": {"min_bitrate": 500, "max_bitrate": 6000, "balancer": "adaptive"},
        "video_passthrough": "off", "audio": {"mode": "none"}
    }))
    .expect("valid session request");
    request.input_id = Some(selected.to_string());
    request.resolution = Some("3840x2160".to_string());
    request.framerate = Some(59.94);
    request
}

fn fake_engine(devices: Vec<DiscoveredDevice>, unavailable: Option<&'static str>) -> Engine {
    gstreamer::init().expect("GStreamer");
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    engine.set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
        if unavailable == Some(id) {
            Ok(None)
        } else {
            super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
                .map(Some)
        }
    }));
    *engine.device_registry.lock().expect("registry") = registry(devices);
    engine
}

fn leg_build<'a>(selected: &'a str, overrides: &'a Overrides) -> CaptureLegBuild<'a> {
    CaptureLegBuild {
        out_caps: "video/x-raw,format=I420,width=3840,height=2160,framerate=60000/1001",
        intent: CaptureIntent::Auto,
        selected: Some(selected),
        overrides,
        plan: super::platform_plan::PlatformPlan::new(HardwareKind::Generic),
        video: VideoCodec::X264,
        input_mode: None,
    }
}

fn session_mode() -> Overrides {
    Overrides {
        resolution: Some(Resolution::P2160),
        framerate: Some(Framerate::F5994),
        ..Overrides::default()
    }
}

#[test]
fn an_unconfigured_backup_keeps_its_unconstrained_source() {
    let backup = camera("backup", "image/jpeg", Resolution::P2160, "30/1");
    let overrides = Overrides::default();
    let build = leg_build("chosen", &overrides);
    let (resolved, mode) = build.per_device(&backup);
    assert_eq!(resolved, overrides);
    assert_eq!(mode, None);
}

fn built_session(engine: &Engine, selected: &str) -> Session {
    engine
        .build_session(&request(selected))
        .expect("fake capture session")
}

#[test]
fn a_backup_that_cannot_reach_the_session_rate_opens_at_its_best_rate() {
    let selected = camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001");
    let backup = camera("backup", "image/jpeg", Resolution::P2160, "30/1");
    let engine = fake_engine(vec![selected, backup.clone()], None);
    let overrides = session_mode();
    let (resolved, _) = leg_build("chosen", &overrides).per_device(&backup);

    let kind = leg_input_kind(
        &CaptureLegBuild {
            overrides: &resolved,
            ..leg_build("chosen", &overrides)
        },
        &backup,
    )
    .expect("backup kind");
    assert!(matches!(
        kind,
        InputKind::Mjpeg {
            framerate: Some(Framerate::F30),
            ..
        }
    ));
    let source = SourceSpec::build(kind);
    assert!(source
        .elements
        .iter()
        .flat_map(|element| &element.props)
        .any(|(_, value)| value.contains("framerate=30/1")));
    let session = built_session(&engine, "chosen");
    assert_eq!(
        session
            .legs
            .iter()
            .find(|leg| leg.id == "backup")
            .unwrap()
            .source_mode
            .unwrap()
            .framerate,
        Framerate::F30
    );
}

#[test]
fn a_backup_smaller_than_the_session_opens_at_its_largest_mode() {
    let selected = camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001");
    let backup = camera("backup", "image/jpeg", Resolution::P1080, "30/1");
    let engine = fake_engine(vec![selected, backup.clone()], None);
    let overrides = session_mode();
    let (resolved, _) = leg_build("chosen", &overrides).per_device(&backup);
    let kind = leg_input_kind(
        &CaptureLegBuild {
            overrides: &resolved,
            ..leg_build("chosen", &overrides)
        },
        &backup,
    )
    .expect("backup kind");
    assert!(matches!(
        kind,
        InputKind::Mjpeg {
            resolution: Some(Resolution::P1080),
            ..
        }
    ));
    assert_eq!(
        built_session(&engine, "chosen")
            .legs
            .iter()
            .find(|leg| leg.id == "backup")
            .unwrap()
            .source_mode
            .unwrap()
            .resolution,
        Resolution::P1080
    );
}

#[test]
fn the_selected_leg_keeps_the_exact_session_mode() {
    let selected = camera("chosen", "image/jpeg", Resolution::P1080, "30/1");
    let overrides = session_mode();
    let build = leg_build("chosen", &overrides);
    let (resolved, _) = build.per_device(&selected);
    let expected = leg_input_kind(&build, &selected).expect("original selected kind");
    let actual = leg_input_kind(
        &CaptureLegBuild {
            overrides: &resolved,
            ..build
        },
        &selected,
    )
    .expect("selected kind");
    assert_eq!(resolved, overrides);
    assert_eq!(actual, expected);
    assert_eq!(
        actual,
        InputKind::Mjpeg {
            device: Some("chosen".to_string()),
            resolution: Some(Resolution::P2160),
            framerate: Some(Framerate::F5994)
        }
    );
}

/// The size and rate `device`'s source is asked for in a 480p session.
fn asked_at_480p(
    selected: &str,
    rate: Framerate,
    device: &DiscoveredDevice,
) -> (Resolution, Framerate) {
    let overrides = Overrides {
        resolution: Some(Resolution::P480),
        framerate: Some(rate),
        ..Overrides::default()
    };
    let build = leg_build(selected, &overrides);
    let (resolved, _) = build.per_device(device);
    let kind = leg_input_kind(
        &CaptureLegBuild {
            overrides: &resolved,
            ..build
        },
        device,
    )
    .expect("source kind");
    match kind {
        InputKind::Mjpeg {
            resolution: Some(resolution),
            framerate: Some(framerate),
            ..
        }
        | InputKind::UvcH264 {
            resolution: Some(resolution),
            framerate: Some(framerate),
            ..
        } => (resolution, framerate),
        other => panic!("not a compressed camera: {other:?}"),
    }
}

/// The 480-line sizes real cameras list are 640, 720, 848 or 864 columns wide,
/// never the session's 852: asked for that size none of them delivers a picture.
#[test]
fn a_480p_session_asks_every_usb_camera_for_a_size_it_has() {
    let webcam = |media: &str| {
        DiscoveredDevice::video("webcam", "webcam").with_caps_entries(vec![
            CapsEntry::new(media).dims(640, 480).framerate("30/1"),
            CapsEntry::new(media).dims(864, 480).framerate("30/1"),
            CapsEntry::new(media)
                .dims(1280, 720)
                .framerate("60/1")
                .framerate("30/1"),
            CapsEntry::new(media).dims(1920, 1080).framerate("30/1"),
        ])
    };
    let stick = DiscoveredDevice::video("stick", "stick").with_caps_entries(vec![
        CapsEntry::new("image/jpeg")
            .dims(720, 480)
            .framerate("60/1"),
        CapsEntry::new("image/jpeg")
            .dims(1920, 1080)
            .framerate("30/1"),
    ]);
    for selected in ["webcam", "stick"] {
        for media in ["image/jpeg", "video/x-h264"] {
            for rate in [Framerate::F30, Framerate::F60] {
                assert_eq!(
                    asked_at_480p(selected, rate, &webcam(media)),
                    (Resolution::P720, rate),
                    "{media} webcam at {rate:?}, chosen: {selected}"
                );
            }
        }
        assert_eq!(
            asked_at_480p(selected, Framerate::F30, &stick),
            (Resolution::P1080, Framerate::F30),
            "stick, chosen: {selected}"
        );
    }
}

/// A chosen camera is never slowed down: without the session's rate at any size
/// the Start stays refused, and only as a backup it runs at what it has.
#[test]
fn a_480p_session_never_slows_its_chosen_camera_down() {
    let slow = camera("slow", "image/jpeg", Resolution::P1080, "30/1");
    assert_eq!(
        asked_at_480p("slow", Framerate::F60, &slow),
        (Resolution::P480, Framerate::F60)
    );
    assert_eq!(
        asked_at_480p("other", Framerate::F60, &slow),
        (Resolution::P1080, Framerate::F30)
    );
}

/// A camera that does list 852x480 is still opened at exactly that size.
#[test]
fn a_480p_session_keeps_an_exact_480p_camera() {
    let mut entries = camera("exact", "image/jpeg", Resolution::P480, "30/1").caps_entries;
    entries.extend(camera("exact", "image/jpeg", Resolution::P720, "30/1").caps_entries);
    let exact = DiscoveredDevice::video("exact", "exact").with_caps_entries(entries);
    for selected in ["exact", "other"] {
        assert_eq!(
            asked_at_480p(selected, Framerate::F30, &exact),
            (Resolution::P480, Framerate::F30)
        );
    }
}

#[test]
fn failover_prefers_a_native_backup_over_a_retimed_one() {
    let devices = vec![
        camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001"),
        camera("retimed", "image/jpeg", Resolution::P2160, "30/1"),
        camera("native", "image/jpeg", Resolution::P2160, "60000/1001"),
    ];
    let engine = fake_engine(devices, Some("chosen"));
    let session = built_session(&engine, "chosen");
    assert_eq!(session.select_failover_leg().as_deref(), Some("native"));
}

#[test]
fn failover_prefers_the_higher_rate_retimed_backup() {
    let devices = vec![
        camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001"),
        camera("slow", "image/jpeg", Resolution::P2160, "25/1"),
        camera("fast", "image/jpeg", Resolution::P2160, "30/1"),
    ];
    let engine = fake_engine(devices, Some("chosen"));
    assert_eq!(
        built_session(&engine, "chosen")
            .select_failover_leg()
            .as_deref(),
        Some("fast")
    );
}

#[test]
fn synthetic_patterns_are_never_an_automatic_failover_target() {
    let engine = fake_engine(
        vec![
            camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001"),
            camera("backup", "image/jpeg", Resolution::P1080, "30/1"),
        ],
        None,
    );
    let mut session = built_session(&engine, "chosen");
    session.degrade_capture_leg("chosen");
    assert_eq!(session.select_failover_leg().as_deref(), Some("backup"));
    session.repoint_active_to_first_leg();
    assert_eq!(session.active, "backup");
}

#[test]
fn no_capture_candidate_keeps_the_existing_last_resort() {
    // Todo 7: standby now exists, so the ranked selector's no-candidate case no
    // longer falls back to the historical synthetic `a` — `select_failover_leg`
    // itself still returns `None` (standby is never a RANKED candidate), but
    // `repoint_active_to_first_leg`'s second tier now falls over to standby.
    let engine = fake_engine(
        vec![camera(
            "chosen",
            "image/jpeg",
            Resolution::P2160,
            "60000/1001",
        )],
        None,
    );
    let mut session = built_session(&engine, "chosen");
    session.degrade_capture_leg("chosen");
    assert_eq!(session.select_failover_leg(), None);
    session.repoint_active_to_first_leg();
    assert_eq!(session.active, "standby");
}

#[test]
fn the_switch_roster_reports_each_capture_target_source_mode() {
    let engine = mode_test_engine(vec![
        camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001"),
        camera("backup", "image/jpeg", Resolution::P1080, "30/1"),
    ]);
    let session = built_session(&engine, "chosen");
    set_capture_caps(
        &session,
        "chosen",
        "image/jpeg,width=3840,height=2160,framerate=60000/1001",
    );
    set_capture_caps(
        &session,
        "backup",
        "image/jpeg,width=1920,height=1080,framerate=30/1",
    );
    let targets = session.switch_targets();
    let chosen = targets
        .iter()
        .find(|target| target.input_id == "chosen")
        .unwrap();
    let backup = targets
        .iter()
        .find(|target| target.input_id == "backup")
        .unwrap();
    assert_eq!(
        (
            chosen.source_width,
            chosen.source_height,
            chosen.source_framerate
        ),
        (Some(3840), Some(2160), Some(60_000.0 / 1001.0))
    );
    assert_eq!(
        (
            backup.source_width,
            backup.source_height,
            backup.source_framerate
        ),
        (Some(1920), Some(1080), Some(30.0))
    );
    assert!(targets
        .iter()
        .filter(|target| target.input_id == "a" || target.input_id == "b")
        .all(|target| target.source_width.is_none()));
}

fn mode_test_engine(devices: Vec<DiscoveredDevice>) -> Engine {
    use cerastream_core::graph::{ElementSpec, GraphSpec};

    let engine = fake_engine(devices, None);
    engine.set_test_leg_realizer(Arc::new(|pipeline, switch, _, index| {
        // A passive head accepts a sticky CAPS event without starting a source task.
        let mut spec = GraphSpec::new();
        spec.push(ElementSpec::new("identity"));
        spec.push(ElementSpec::new("queue"));
        spec.link(0, 1);
        super::capture::realize_capture_leg(pipeline, switch, &spec, index).map(Some)
    }));
    engine
}

fn set_capture_caps(session: &Session, id: &str, caps: &str) {
    let leg = session.legs.iter().find(|leg| leg.id == id).unwrap();
    let pad = leg.elements[0].static_pad("src").unwrap();
    pad.set_active(true).unwrap();
    pad.store_sticky_event(&gstreamer::event::StreamStart::new(id))
        .unwrap();
    pad.store_sticky_event(&gstreamer::event::Caps::new(&caps.parse().unwrap()))
        .unwrap();
}

fn unsaved_hdmi_session() -> Session {
    let engine = mode_test_engine(vec![camera(
        "hdmi",
        "video/x-raw",
        Resolution::P720,
        "30/1",
    )]);
    let mut start = request("hdmi");
    start.pipeline = "hdmi".into();
    start.resolution = None;
    start.framerate = None;
    engine.build_session(&start).expect("fake HDMI session")
}

#[test]
fn the_switch_roster_reports_negotiated_hdmi_with_no_saved_resolution() {
    let session = unsaved_hdmi_session();
    set_capture_caps(
        &session,
        "hdmi",
        "video/x-raw,width=1920,height=1080,framerate=60000/1001",
    );

    let targets = session.list_switch_targets().switch_targets;
    let encode = session.active_encode();
    assert_eq!(encode.framerate, 30.0);
    assert_eq!(encode.switch_targets, Some(targets.clone()));
    let target = targets
        .iter()
        .find(|target| target.input_id == "hdmi")
        .unwrap();
    assert_eq!(
        serde_json::to_value(target).unwrap(),
        serde_json::json!({
            "input_id": "hdmi", "kind": "capture",
            "source_width": 1920, "source_height": 1080,
            "source_framerate": 60_000.0 / 1001.0
        })
    );
}

#[test]
fn the_switch_roster_omits_unknown_hdmi_mode() {
    let session = unsaved_hdmi_session();
    for caps in [
        None,
        Some("video/x-raw,width=1920,height=1080,framerate=0/1"),
    ] {
        if let Some(caps) = caps {
            set_capture_caps(&session, "hdmi", caps);
        }

        let targets = session.list_switch_targets().switch_targets;
        let target = targets
            .iter()
            .find(|target| target.input_id == "hdmi")
            .unwrap();
        assert_eq!(
            serde_json::to_value(target).unwrap(),
            serde_json::json!({ "input_id": "hdmi", "kind": "capture" }),
            "{caps:?}",
        );
    }
}

#[test]
fn a_rejoined_backup_recomputes_its_mode() {
    let available = Arc::new(AtomicBool::new(false));
    let engine = fake_engine(
        vec![
            camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001"),
            camera("backup", "image/jpeg", Resolution::P1080, "30/1"),
        ],
        None,
    );
    let flag = Arc::clone(&available);
    engine.set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
        if id == "backup" && !flag.load(Ordering::Relaxed) {
            return Ok(None);
        }
        super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
            .map(Some)
    }));
    let session = built_session(&engine, "chosen");
    assert!(session.degraded_inputs.iter().any(|id| id == "backup"));
    engine.inner.lock().session = Some(session);
    *engine.device_registry.lock().expect("registry") = registry(vec![
        camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001"),
        camera("backup", "image/jpeg", Resolution::P1080, "25/1"),
    ]);
    available.store(true, Ordering::Relaxed);
    engine.capture_rebind_tick();
    let inner = engine.inner.lock();
    let rejoined = inner
        .session
        .as_ref()
        .unwrap()
        .legs
        .iter()
        .find(|leg| leg.id == "backup")
        .expect("rejoined backup");
    assert_eq!(
        rejoined.source_mode,
        Some(SourceMode {
            resolution: Resolution::P1080,
            framerate: Framerate::F25,
            class: SourceModeClass::RetimedRescaled
        })
    );
}

// === Todo 7: standby leg and one loss policy across every trigger ===

struct NoopTransport;

impl Transport for NoopTransport {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        Ok(payload.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Ok(TransportStats::default())
    }
    fn stop(&self) {}
}

/// Build a capture session over `devices`, explicitly select `selected` as the
/// initial active leg, install it as the live streaming session, and wire an
/// event bus so every published notice can be observed.
fn streaming(
    devices: Vec<DiscoveredDevice>,
    selected: &str,
) -> (Engine, tokio::sync::broadcast::Receiver<Arc<EventEnvelope>>) {
    let engine = fake_engine(devices, None);
    let bus = EventBus::new();
    engine.set_bus(bus.clone());
    let rx = bus.subscribe();
    let session = built_session(&engine, selected);
    {
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }
    (engine, rx)
}

/// The head element of a live capture leg — the object a real bus error names as
/// its message's `src`.
fn leg_head_element(engine: &Engine, id: &str) -> gstreamer::Element {
    engine
        .inner
        .lock()
        .session
        .as_ref()
        .expect("a live session")
        .legs
        .iter()
        .find(|leg| leg.id == id)
        .unwrap_or_else(|| panic!("capture leg '{id}' is live"))
        .elements
        .first()
        .expect("a capture leg owns its elements")
        .clone()
}

fn drain_error_reasons(
    rx: &mut tokio::sync::broadcast::Receiver<Arc<EventEnvelope>>,
) -> Vec<String> {
    let mut reasons = Vec::new();
    while let Ok(env) = rx.try_recv() {
        if let Event::Error {
            reason: Some(reason),
            ..
        } = &env.params
        {
            reasons.push(reason.clone());
        }
    }
    reasons
}

/// Post one real GStreamer `Error` message — attributed to `src`, or unattributed
/// when `src` is `None` — through the REAL `bus_loop` + `CaptureErrorRouter`
/// against the engine's live session, returning every error reason published.
/// Mirrors `capture_resilience_tests::route_bus_error`, duplicated here because
/// that helper is private to its own sibling test module.
fn post_bus_error(
    engine: &Engine,
    rx: &mut tokio::sync::broadcast::Receiver<Arc<EventEnvelope>>,
    src: Option<&gstreamer::Element>,
    message: &str,
) -> Vec<String> {
    let gst_bus = engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .pipeline
        .bus()
        .unwrap();
    let mut builder = gstreamer::message::Error::builder(gstreamer::ResourceError::Failed, message);
    if let Some(src) = src {
        builder = builder.src(src);
    }
    gst_bus
        .post(builder.build())
        .expect("post the capture error onto the test bus");
    gst_bus
        .post(gstreamer::message::Eos::new())
        .expect("post the EOS barrier onto the test bus");

    let stop = Arc::new(AtomicBool::new(false));
    let handle = {
        let event_bus = engine.bus.get().cloned();
        let router = CaptureErrorRouter::live(Arc::clone(&engine.inner));
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            bus_loop(
                gst_bus,
                event_bus,
                StreamingLevelTap::default(),
                router,
                stop,
            );
        })
    };

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut reasons = Vec::new();
    let mut reached_barrier = false;
    while !reached_barrier && Instant::now() < deadline {
        match rx.try_recv() {
            Ok(env) => match &env.params {
                Event::Error {
                    reason: Some(reason),
                    ..
                } => reasons.push(reason.clone()),
                Event::Status {
                    streaming: false, ..
                } => reached_barrier = true,
                _ => {}
            },
            Err(_) => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    stop.store(true, Ordering::Release);
    handle.join().expect("the bus loop thread joins");
    assert!(
        reached_barrier,
        "the bus loop never drained the EOS barrier"
    );
    reasons
}

/// The first camera's bus error degrades onto the second (still-live) camera;
/// the second camera's own bus error is then the LAST real capture leg, so it
/// enters standby instead of surfacing raw. Both cameras returning rejoins one
/// of them and exits standby immediately, with no dwell.
#[test]
fn two_cameras_bus_error_in_order_end_in_standby_and_recover() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP two_cameras_bus_error_in_order: gstreamer init failed");
        return;
    }
    let cam1 = camera("cam1", "image/jpeg", Resolution::P2160, "60000/1001");
    let cam2 = camera("cam2", "image/jpeg", Resolution::P2160, "60000/1001");
    let (engine, mut rx) = streaming(vec![cam1.clone(), cam2.clone()], "cam1");

    let head1 = leg_head_element(&engine, "cam1");
    let degrade_reasons = post_bus_error(&engine, &mut rx, Some(&head1), "cam1 crashed");
    assert!(
        degrade_reasons
            .iter()
            .any(|r| r.contains("cam1") && r.contains("streaming continues")),
        "the first camera's crash degrades with the calm notice, got: {degrade_reasons:?}",
    );
    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        assert!(!session.legs.iter().any(|l| l.id == "cam1"));
        assert_eq!(
            session.active, "cam2",
            "the surviving camera takes over after the first degrades",
        );
    }

    let head2 = leg_head_element(&engine, "cam2");
    let standby_reasons = post_bus_error(&engine, &mut rx, Some(&head2), "cam2 crashed");
    assert!(
        standby_reasons
            .iter()
            .any(|r| r.contains("all capture inputs unavailable")),
        "the last camera's crash enters standby, got: {standby_reasons:?}",
    );
    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        assert_eq!(session.active, "standby");
        assert!(session.degraded_inputs.iter().any(|d| d == "cam1"));
        assert!(session.degraded_inputs.iter().any(|d| d == "cam2"));
        assert!(!session.legs.iter().any(|l| l.is_capture));
    }

    // Both cameras return: the rejoin loop brings at least one back and exits
    // standby immediately (no dwell).
    *engine.device_registry.lock().unwrap() = registry(vec![cam1, cam2]);
    engine.capture_rebind_tick();
    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        assert_ne!(
            session.active, "standby",
            "a returning real camera exits standby immediately",
        );
        assert!(session.legs.iter().any(|l| l.is_capture));
    }
    teardown_live_session(&engine);
}

/// Both cameras vanishing in the SAME reconcile tick still ends on standby, with
/// exactly one standby-entry notice (the first teardown only degrades, since the
/// second is still counted live at that point in the loop).
#[test]
fn both_cameras_vanish_in_one_tick_enter_standby() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP both_cameras_vanish_in_one_tick: gstreamer init failed");
        return;
    }
    let cam1 = camera("cam1", "image/jpeg", Resolution::P2160, "60000/1001");
    let cam2 = camera("cam2", "image/jpeg", Resolution::P2160, "60000/1001");
    let (engine, mut rx) = streaming(vec![cam1, cam2], "cam1");

    *engine.device_registry.lock().unwrap() = registry(vec![]);
    engine.capture_rebind_tick();

    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        assert_eq!(session.active, "standby");
        assert!(session.degraded_inputs.iter().any(|d| d == "cam1"));
        assert!(session.degraded_inputs.iter().any(|d| d == "cam2"));
        assert!(!session.legs.iter().any(|l| l.is_capture));
    }
    let reasons = drain_error_reasons(&mut rx);
    let standby_notices = reasons
        .iter()
        .filter(|r| r.contains("all capture inputs unavailable"))
        .count();
    assert_eq!(
        standby_notices, 1,
        "exactly one standby-entry notice, got: {reasons:?}",
    );
    teardown_live_session(&engine);
}

/// A bus error and a hotplug vanish agree on the outcome regardless of which
/// trigger degrades the FIRST camera and which one takes the LAST camera to
/// standby.
#[test]
fn bus_error_then_vanish_and_vanish_then_bus_error_both_enter_standby() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP bus_error_then_vanish_and_vanish_then_bus_error: gstreamer init failed");
        return;
    }
    let cam1 = camera("cam1", "image/jpeg", Resolution::P2160, "60000/1001");
    let cam2 = camera("cam2", "image/jpeg", Resolution::P2160, "60000/1001");

    // Order A: a bus error degrades the first camera, then a hotplug vanish
    // takes the last real camera to standby.
    {
        let (engine, mut rx) = streaming(vec![cam1.clone(), cam2.clone()], "cam1");
        let head1 = leg_head_element(&engine, "cam1");
        post_bus_error(&engine, &mut rx, Some(&head1), "cam1 crashed");
        *engine.device_registry.lock().unwrap() = registry(vec![]);
        engine.capture_rebind_tick();
        assert_eq!(
            engine.inner.lock().session.as_ref().unwrap().active,
            "standby",
            "bus-error-then-vanish must end in standby",
        );
        teardown_live_session(&engine);
    }

    // Order B: a hotplug vanish degrades the first camera, then a bus error on
    // the last real camera enters standby.
    {
        let (engine, mut rx) = streaming(vec![cam1, cam2.clone()], "cam1");
        *engine.device_registry.lock().unwrap() = registry(vec![cam2]);
        engine.capture_rebind_tick();
        let head2 = leg_head_element(&engine, "cam2");
        post_bus_error(&engine, &mut rx, Some(&head2), "cam2 crashed");
        assert_eq!(
            engine.inner.lock().session.as_ref().unwrap().active,
            "standby",
            "vanish-then-bus-error must end in standby",
        );
        teardown_live_session(&engine);
    }
}

/// An HDMI SOURCE_CHANGE on the last real capture leg enters standby through the
/// SAME `plan_capture_loss` bus error and vanish already use. The negotiated
/// mode is made temporarily unavailable so the SAME tick's own rejoin attempt
/// does not immediately re-splice the leg before standby is observed — an HDMI
/// receiver never leaves the device registry on a source change, so without
/// this the tick that degrades it would also rejoin it.
#[test]
fn hdmi_source_change_on_the_last_leg_enters_standby() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP hdmi_source_change_on_the_last_leg: gstreamer init failed");
        return;
    }
    let available = Arc::new(AtomicBool::new(true));
    let engine = fake_engine(
        vec![camera(
            "hdmi",
            "video/x-raw",
            Resolution::P2160,
            "60000/1001",
        )],
        None,
    );
    let flag = Arc::clone(&available);
    engine.set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
        if id == "hdmi" && !flag.load(Ordering::Relaxed) {
            return Ok(None);
        }
        super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
            .map(Some)
    }));
    let bus = EventBus::new();
    engine.set_bus(bus.clone());
    let mut rx = bus.subscribe();
    let session = built_session(&engine, "hdmi");
    {
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }

    available.store(false, Ordering::Relaxed);
    {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.rebind.as_mut().unwrap().source_changes.insert(
            "hdmi".to_string(),
            super::capture::hdmirx::node::SourceChanges::Mock(std::sync::atomic::AtomicBool::new(
                true,
            ))
            .into(),
        );
    }
    engine.capture_rebind_tick();

    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        assert_eq!(session.active, "standby");
        assert!(session.degraded_inputs.iter().any(|d| d == "hdmi"));
    }
    let reasons = drain_error_reasons(&mut rx);
    assert!(
        reasons
            .iter()
            .any(|r| r.contains("all capture inputs unavailable")),
        "the standby-entry notice fires, got: {reasons:?}",
    );

    // The mode is negotiable again: the next tick rejoins and exits standby
    // immediately, with no dwell.
    available.store(true, Ordering::Relaxed);
    engine.capture_rebind_tick();
    assert_ne!(
        engine.inner.lock().session.as_ref().unwrap().active,
        "standby",
        "the returning signal rejoins and exits standby immediately",
    );
    teardown_live_session(&engine);
}

/// The passive standby leg is real and pre-rolled, but it must never be an
/// operator-visible or automatic switch target: it is absent from the roster,
/// `switch_target_pad` refuses it, and an actual `switch-input` RPC answers the
/// SAME typed refusal a genuinely unknown id gets.
#[tokio::test]
async fn standby_is_not_a_switch_target_and_switch_input_to_it_is_refused() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP standby_is_not_a_switch_target: gstreamer init failed");
        return;
    }
    let engine = fake_engine(
        vec![camera("cam", "image/jpeg", Resolution::P2160, "60000/1001")],
        None,
    );
    let session = built_session(&engine, "cam");
    assert!(
        !session
            .switch_targets()
            .iter()
            .any(|target| target.input_id == STANDBY_LEG_ID),
        "standby must never appear in the operator-facing switch roster",
    );
    assert!(
        session.switch_target_pad(STANDBY_LEG_ID).is_none(),
        "standby answers the same refusal as an unknown id",
    );
    engine.inner.lock().session = Some(session);

    let unknown = engine
        .switch_input(SwitchInputParams {
            input_id: "definitely-unknown".to_string(),
            mode: InputMode::default(),
        })
        .await;
    let standby = engine
        .switch_input(SwitchInputParams {
            input_id: STANDBY_LEG_ID.to_string(),
            mode: InputMode::default(),
        })
        .await;
    match (unknown, standby) {
        (
            Err(EngineError::DeviceNotFound(unknown_id)),
            Err(EngineError::DeviceNotFound(standby_id)),
        ) => {
            assert_eq!(unknown_id, "definitely-unknown");
            assert_eq!(standby_id, STANDBY_LEG_ID);
        }
        other => panic!("expected the SAME typed refusal for both, got {other:?}"),
    }
}

/// Entering standby clamps both bitrate bounds to `max(session_min, 300 kbps)`;
/// exiting restores the exact pair standby saved.
#[test]
fn standby_clamps_bitrate_to_the_floor_and_restores_it() {
    gstreamer::init().expect("GStreamer");
    let transport: Arc<dyn Transport> = Arc::new(NoopTransport);
    let mut session = Session::fake(transport);
    session.bounds.set(BitrateBounds::new(100, 6000));

    session.enter_standby_bitrate_floor();
    assert_eq!(
        session.bounds.get(),
        BitrateBounds::new(300, 300),
        "the floor engages at the named constant when the session minimum is below it",
    );

    session.exit_standby_bitrate_floor();
    assert_eq!(
        session.bounds.get(),
        BitrateBounds::new(100, 6000),
        "exiting standby restores the exact saved pair",
    );
}

/// A `reload-config` bitrate edit that arrives WHILE the session is on standby
/// updates only the SAVED pair — the live floor stays clamped — and that
/// reload-adjusted pair is what standby exit restores.
#[tokio::test]
async fn a_reload_during_standby_updates_the_restored_bounds() {
    gstreamer::init().expect("GStreamer");
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let transport: Arc<dyn Transport> = Arc::new(NoopTransport);
    let mut session = Session::fake(transport);
    session.bounds.set(BitrateBounds::new(100, 6000));
    session.active = STANDBY_LEG_ID.to_string();
    session.enter_standby_bitrate_floor();
    engine.inner.lock().session = Some(session);

    let result = engine
        .reload_config_impl(ReloadConfigParams {
            bitrate: Some(ReloadBitrate {
                min_bitrate: Some(200),
                max_bitrate: None,
                balancer: None,
            }),
            ..ReloadConfigParams::default()
        })
        .await
        .expect("a min-only reload during standby is accepted");
    assert_eq!(result.bitrate_control, Some(BitrateControl::Encoder));

    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        assert_eq!(
            session.bounds.get(),
            BitrateBounds::new(300, 300),
            "the live floor stays clamped — a reload during standby never un-clamps it",
        );
        assert_eq!(
            session.standby_saved_bounds,
            Some(BitrateBounds::new(200, 6000)),
            "the SAVED pair absorbs the reload",
        );
    }

    let mut inner = engine.inner.lock();
    let session = inner.session.as_mut().unwrap();
    session.exit_standby_bitrate_floor();
    assert_eq!(
        session.bounds.get(),
        BitrateBounds::new(200, 6000),
        "standby exit restores the RELOAD-ADJUSTED saved pair, not the pre-standby one",
    );
}

/// The standby leg is `is_capture: false`, so it never counts toward
/// `live_capture_ids` — not while idle in the roster, and not even once it
/// becomes the active leg.
#[test]
fn standby_never_counts_as_a_live_capture_leg() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP standby_never_counts_as_a_live_capture_leg: gstreamer init failed");
        return;
    }
    let engine = fake_engine(
        vec![camera("cam", "image/jpeg", Resolution::P2160, "60000/1001")],
        None,
    );
    let mut session = built_session(&engine, "cam");
    let is_live_capture = |session: &Session| {
        session
            .legs
            .iter()
            .any(|leg| leg.id == STANDBY_LEG_ID && leg.is_capture)
    };
    assert!(
        session.legs.iter().any(|leg| leg.id == STANDBY_LEG_ID),
        "a transcode session always builds the standby leg",
    );
    assert!(
        !is_live_capture(&session),
        "the standby leg must never count as a live capture leg",
    );

    let _ = session.enter_standby("cam", None);
    assert_eq!(session.active, STANDBY_LEG_ID);
    assert!(
        !is_live_capture(&session),
        "still never a live capture leg once it is the ACTIVE leg",
    );
}

/// Composition sessions never build the standby leg: `build_composition_inputs`
/// (the composition arm's leg assembly, exercised here with a `fallbackswitch`
/// stand-in for `rgacompositor` since the real element is RK3588-only and
/// unavailable on this host) produces exactly the primary and secondary legs.
#[test]
fn composition_sessions_build_no_standby_leg() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP composition_sessions_build_no_standby_leg: gstreamer init failed");
        return;
    }
    let primary = camera("primary", "image/jpeg", Resolution::P2160, "60000/1001");
    let secondary = camera("secondary", "image/jpeg", Resolution::P1080, "30/1");
    let engine = fake_engine(vec![primary.clone(), secondary.clone()], None);
    let pipeline = gstreamer::Pipeline::new();
    let compositor = gstreamer::ElementFactory::make("fallbackswitch")
        .build()
        .expect("fallbackswitch stands in for the RK3588-only rgacompositor here");
    pipeline
        .add(&compositor)
        .expect("add the stand-in compositor");
    let config = CompositionConfig {
        rect: None,
        secondary_input_id: "secondary".to_string(),
        layout: CompositionLayout::PipTopRight,
        alpha: Some(0.5),
    };
    let selection = CompositionSelection { primary, secondary };
    let resolved = resolve_session_encode(HardwareKind::Rk3588, &request("primary"))
        .expect("a pure Rk3588 encode spec resolves without hardware");

    let inputs = engine
        .build_composition_inputs(&pipeline, compositor, &config, selection, &resolved, None)
        .expect("composition inputs build against fake legs and a stand-in compositor");

    assert!(
        !inputs.legs.iter().any(|leg| leg.id == STANDBY_LEG_ID),
        "composition legs must never include the passive standby leg: {:?}",
        inputs.legs.iter().map(|l| &l.id).collect::<Vec<_>>(),
    );
    assert_eq!(
        inputs.legs.len(),
        2,
        "exactly primary + secondary, nothing else",
    );
}

/// An error not scoped to any capture leg (encoder/mux/transport/audio) still
/// surfaces verbatim, even on a session whose last real camera would otherwise
/// enter standby — proving standby is reached ONLY through an attributed capture
/// leg, never for an unrelated fault.
#[test]
fn unattributable_errors_still_surface_verbatim() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP unattributable_errors_still_surface_verbatim: gstreamer init failed");
        return;
    }
    let (engine, mut rx) = streaming(
        vec![camera("cam", "image/jpeg", Resolution::P2160, "60000/1001")],
        "cam",
    );
    let stray = gstreamer::ElementFactory::make("identity")
        .build()
        .expect("identity is a core GStreamer element");
    let raw = "encoder blew up";
    let reasons = post_bus_error(&engine, &mut rx, Some(&stray), raw);
    assert!(
        reasons.iter().any(|r| r == raw),
        "an unattributable error must surface verbatim, got: {reasons:?}",
    );
    assert!(
        !reasons
            .iter()
            .any(|r| r.contains("all capture inputs unavailable")),
        "an unattributable error must never be read as a capture loss, got: {reasons:?}",
    );
    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        assert_eq!(
            session.active, "cam",
            "an unattributable error must not touch the active leg",
        );
    }
    teardown_live_session(&engine);
}

fn recovery_clock(engine: &Engine) -> (Instant, Arc<std::sync::Mutex<Instant>>) {
    let start = Instant::now();
    let clock = Arc::new(std::sync::Mutex::new(start));
    let read = Arc::clone(&clock);
    engine
        .inner
        .lock()
        .session
        .as_mut()
        .expect("session")
        .rebind
        .as_mut()
        .expect("rebind context")
        .test_clock = Some(Arc::new(move || *read.lock().expect("clock")));
    (start, clock)
}

fn tick_at(engine: &Engine, clock: &std::sync::Mutex<Instant>, start: Instant, ms: u64) {
    *clock.lock().expect("clock") = start + Duration::from_millis(ms);
    engine.capture_rebind_tick();
}

fn recovery_stream() -> Engine {
    let chosen = camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001");
    let backup = camera("backup", "image/jpeg", Resolution::P2160, "60000/1001");
    let (engine, _) = streaming(vec![chosen, backup], "chosen");
    engine
}

fn fail_chosen_and_record(
    engine: &Engine,
    start: Instant,
    clock: &Arc<std::sync::Mutex<Instant>>,
) -> Arc<std::sync::Mutex<Vec<u64>>> {
    let times = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&times);
    let read_clock = Arc::clone(clock);
    engine.set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
        if id == "chosen" {
            recorded.lock().expect("probe times").push(
                read_clock
                    .lock()
                    .expect("clock")
                    .duration_since(start)
                    .as_millis()
                    .try_into()
                    .expect("small offset"),
            );
            Ok(None)
        } else {
            super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
                .map(Some)
        }
    }));
    let mut inner = engine.inner.lock();
    let session = inner.session.as_mut().expect("session");
    session.degrade_capture_leg("chosen");
    session.repoint_active_to_first_leg();
    assert_eq!(*clock.lock().expect("clock"), start);
    times
}

#[test]
fn an_exhausted_camera_moves_to_the_slow_lane_instead_of_being_abandoned() {
    let engine = recovery_stream();
    let (start, clock) = recovery_clock(&engine);
    let times = fail_chosen_and_record(&engine, start, &clock);

    for _ in 0..5 {
        tick_at(&engine, &clock, start, 0);
    }
    for due in [2000, 6000, 14000, 30000, 60000, 90000] {
        tick_at(&engine, &clock, start, due - 1);
        tick_at(&engine, &clock, start, due);
    }
    assert_eq!(
        *times.lock().unwrap(),
        [0, 0, 0, 0, 0, 2000, 6000, 14000, 30000, 60000, 90000]
    );
    teardown_live_session(&engine);
}

#[test]
fn a_real_replug_resets_the_lane_and_rejoins() {
    let engine = recovery_stream();
    let (start, clock) = recovery_clock(&engine);
    let times = fail_chosen_and_record(&engine, start, &clock);
    for _ in 0..5 {
        tick_at(&engine, &clock, start, 0);
    }
    *engine.device_registry.lock().unwrap() = registry(vec![camera(
        "backup",
        "image/jpeg",
        Resolution::P2160,
        "60000/1001",
    )]);
    tick_at(&engine, &clock, start, 1000);
    *engine.device_registry.lock().unwrap() = registry(vec![
        camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001"),
        camera("backup", "image/jpeg", Resolution::P2160, "60000/1001"),
    ]);
    tick_at(&engine, &clock, start, 4000);
    assert_eq!(times.lock().unwrap().len(), 6);
    engine.set_test_leg_realizer(Arc::new(|pipeline, switch, id, index| {
        super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
            .map(Some)
    }));
    tick_at(&engine, &clock, start, 4001);
    assert!(engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .legs
        .iter()
        .any(|l| l.id == "chosen"));
    teardown_live_session(&engine);
}

#[test]
fn a_libuvc_self_release_does_not_reset_the_lane() {
    let engine = recovery_stream();
    let (start, clock) = recovery_clock(&engine);
    let times = fail_chosen_and_record(&engine, start, &clock);
    for _ in 0..5 {
        tick_at(&engine, &clock, start, 0);
    }
    let backup = camera("backup", "image/jpeg", Resolution::P2160, "60000/1001");
    let chosen = camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001");
    for due in [2000, 6000, 14000, 30000, 60000] {
        tick_at(&engine, &clock, start, due);
        *engine.device_registry.lock().unwrap() = registry(vec![backup.clone()]);
        tick_at(&engine, &clock, start, due + 100);
        *engine.device_registry.lock().unwrap() = registry(vec![chosen.clone(), backup.clone()]);
        tick_at(&engine, &clock, start, due + 200);
    }
    assert_eq!(
        *times.lock().unwrap(),
        [0, 0, 0, 0, 0, 2000, 6000, 14000, 30000, 60000]
    );
    teardown_live_session(&engine);
}

#[test]
fn two_degraded_ids_sharing_one_camera_produce_one_rejoin() {
    let engine = recovery_stream();
    let (start, clock) = recovery_clock(&engine);
    {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.degrade_capture_leg("chosen");
        session.repoint_active_to_first_leg();
        session.degraded_inputs.push("alias".into());
        let ctx = session.rebind.as_mut().unwrap();
        let build = ctx.builds.get("chosen").unwrap().clone();
        ctx.builds.insert("alias".into(), build);
        let target = session.capture_targets.get("chosen").unwrap().clone();
        session.capture_targets.insert("alias".into(), target);
    }
    let mut returned = camera("returned", "image/jpeg", Resolution::P2160, "60000/1001");
    returned.platform_hints.vendor_id = Some("camera".into());
    returned.platform_hints.product_id = Some("camera".into());
    let stable = cerastream_core::sources::stable_identity(&returned);
    {
        let mut inner = engine.inner.lock();
        let identities = &mut inner
            .session
            .as_mut()
            .unwrap()
            .rebind
            .as_mut()
            .unwrap()
            .identities;
        identities.insert("chosen".into(), stable.clone());
        identities.insert("alias".into(), stable);
    }
    let probes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = Arc::clone(&probes);
    engine.set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
        if id == "returned" {
            calls.fetch_add(1, Ordering::Relaxed);
        }
        super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
            .map(Some)
    }));
    *engine.device_registry.lock().unwrap() = registry(vec![
        returned,
        camera("backup", "image/jpeg", Resolution::P2160, "60000/1001"),
    ]);
    tick_at(&engine, &clock, start, 0);
    assert_eq!(probes.load(Ordering::Relaxed), 1);
    teardown_live_session(&engine);
}

#[test]
fn a_flapping_intended_camera_is_not_promoted_until_stable_for_3s() {
    let engine = recovery_stream();
    let (start, clock) = recovery_clock(&engine);
    {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.degrade_capture_leg("chosen");
        session.repoint_active_to_first_leg();
    }
    tick_at(&engine, &clock, start, 0);
    tick_at(&engine, &clock, start, 2999);
    assert_eq!(
        engine.inner.lock().session.as_ref().unwrap().active,
        "backup"
    );
    engine
        .inner
        .lock()
        .session
        .as_mut()
        .unwrap()
        .degrade_capture_leg("chosen");
    tick_at(&engine, &clock, start, 3000);
    tick_at(&engine, &clock, start, 5999);
    assert_eq!(
        engine.inner.lock().session.as_ref().unwrap().active,
        "backup"
    );
    tick_at(&engine, &clock, start, 6000);
    assert_eq!(
        engine.inner.lock().session.as_ref().unwrap().active,
        "chosen"
    );
    teardown_live_session(&engine);
}

#[test]
fn a_stable_intended_camera_is_promoted_after_the_dwell() {
    let engine = recovery_stream();
    let (start, clock) = recovery_clock(&engine);
    {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.degrade_capture_leg("chosen");
        session.repoint_active_to_first_leg();
    }
    tick_at(&engine, &clock, start, 0);
    tick_at(&engine, &clock, start, 2999);
    assert_eq!(
        engine.inner.lock().session.as_ref().unwrap().active,
        "backup"
    );
    tick_at(&engine, &clock, start, 3000);
    assert_eq!(
        engine.inner.lock().session.as_ref().unwrap().active,
        "chosen"
    );
    teardown_live_session(&engine);
}

#[test]
fn standby_exit_is_immediate() {
    let cam = camera("chosen", "image/jpeg", Resolution::P2160, "60000/1001");
    let (engine, _) = streaming(vec![cam], "chosen");
    let (start, clock) = recovery_clock(&engine);
    engine
        .inner
        .lock()
        .session
        .as_mut()
        .unwrap()
        .enter_standby("chosen", None);
    tick_at(&engine, &clock, start, 0);
    assert_eq!(
        engine.inner.lock().session.as_ref().unwrap().active,
        "chosen"
    );
    teardown_live_session(&engine);
}
