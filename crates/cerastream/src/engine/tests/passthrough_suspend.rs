use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_core::config::Config;
use cerastream_core::graph::{self, Framerate, Resolution};
use cerastream_core::sources::{DiscoveredDevice, InputKind, SourceSpec};
use cerastream_hal::HardwareKind;
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::error::ProcessErrorCode;
use cerastream_ipc::events::{Event, SuspensionKind, TransitionKind};
use cerastream_ipc::messages::{StartParams, StreamState, VideoPassthrough};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};
use gst::prelude::*;
use gstreamer as gst;

use super::capture_rebind::bus_error::{attribute_bus_error, CaptureErrorRouter};
use super::capture_rebind::CaptureRebindCtx;
use super::capture_resilience::{ActiveIntent, StartOrigin};
use super::intent::suspension_after_success;
use super::intent::Suspension;
use super::passthrough_suspend::{MAX_RESUME_ATTEMPTS, RESUME_STABLE_DWELL_MS};
use super::session::name_passthrough_source_elements;
use super::state::{decide_passthrough, GopProbe, PassthroughDecision};
use super::{Engine, Session, SessionMode};

struct TestTransport;
impl Transport for TestTransport {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }
    fn send(&self, data: &[u8]) -> Result<usize, TransportError> {
        Ok(data.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Ok(TransportStats::default())
    }
    fn stop(&self) {}
}

fn params(mode: VideoPassthrough) -> StartParams {
    let mut params: StartParams = serde_json::from_value(serde_json::json!({
        "pipeline": "libuvch264", "input_id": "camera:one",
        "resolution": "1920x1080", "framerate": 30,
        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
        "bitrate": {"min_bitrate": 500, "max_bitrate": 6000},
        "audio": {"mode": "none"}
    }))
    .expect("valid passthrough intent");
    params.video_passthrough = Some(mode);
    params
}

fn engine_with(session: Session, mode: VideoPassthrough) -> Arc<Engine> {
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    {
        let mut inner = engine.inner.lock();
        inner.intent.on_operator_start(params(mode));
        inner.state = StreamState::Streaming;
        inner.session = Some(session);
    }
    engine
}

fn passthrough() -> Session {
    gst::init().expect("GStreamer");
    let mut session = Session::fake_passthrough(Arc::new(TestTransport));
    session.active = "camera:one".into();
    session
}

fn suspended(committed: Option<Instant>) -> Session {
    gst::init().expect("GStreamer");
    let mut session = Session::fake(Arc::new(TestTransport));
    session.rebind = Some(CaptureRebindCtx::fake_degraded_selected("camera:one"));
    if let Some(committed) = committed {
        session
            .rebind
            .as_mut()
            .expect("rebind")
            .committed_at
            .insert("camera:one".into(), committed);
    }
    session
}

fn named_source() -> gst::Element {
    gst::ElementFactory::make("identity")
        .name("passthrough:camera:one:0")
        .build()
        .expect("identity")
}

fn uvc_kind() -> InputKind {
    InputKind::UvcH264 {
        index: None,
        resolution: Some(Resolution::P1080),
        framerate: Some(Framerate::F30),
        profile_high: false,
    }
}

#[test]
fn a_passthrough_source_error_is_attributed_to_its_input() {
    gst::init().expect("GStreamer");
    let source = SourceSpec::build(uvc_kind());
    let mut graph = graph::build_passthrough(&source).expect("compressed source");
    name_passthrough_source_elements(&mut graph, "camera:one");
    assert!(graph.elements.iter().skip(2).all(|element| element
        .name
        .as_deref()
        .is_some_and(|name| name.starts_with("passthrough:camera:one:"))));
    assert_eq!(graph.elements[0].name.as_deref(), Some("mux"));
    assert_eq!(graph.elements[1].name.as_deref(), Some("appsink"));
    let source = named_source();
    assert_eq!(
        attribute_bus_error(Some(source.upcast_ref())).as_deref(),
        Some("camera:one")
    );
    let pad = source.static_pad("src").expect("pad");
    assert_eq!(
        attribute_bus_error(Some(pad.upcast_ref())).as_deref(),
        Some("camera:one")
    );
}

#[test]
fn a_passthrough_source_loss_suspends_to_standby_transcode() {
    let engine = engine_with(passthrough(), VideoPassthrough::Force);
    let source = named_source();
    let router = CaptureErrorRouter::live(Arc::clone(&engine.inner));
    assert!(router
        .route(Some(source.upcast_ref()), "camera failed")
        .is_none());
    let inner = engine.inner.lock();
    let request = inner.intent.pending.as_ref().expect("Suspend queued");
    assert_eq!(request.kind, TransitionKind::Suspend);
    let mut expected = inner.intent.intended.clone().expect("intent");
    expected.video_passthrough = Some(VideoPassthrough::Off);
    assert_eq!(
        request.projection, expected,
        "only passthrough mode changes"
    );
    assert_eq!(
        inner.session.as_ref().expect("still live").mode,
        SessionMode::Passthrough
    );
}

#[test]
fn a_returned_stable_source_resumes_passthrough() {
    let now = Instant::now();
    let committed = now
        .checked_sub(Duration::from_millis(RESUME_STABLE_DWELL_MS - 1))
        .expect("test clock");
    let engine = engine_with(suspended(Some(committed)), VideoPassthrough::Auto);
    engine.inner.lock().intent.suspension = Some(Suspension {
        kind: TransitionKind::Suspend,
        suspension_kind: SuspensionKind::PassthroughSourceAbsent,
        since_ms: 1,
    });
    engine.passthrough_suspend_tick_at(now);
    assert!(
        engine.inner.lock().intent.pending.is_none(),
        "early rejoin must wait"
    );
    engine.passthrough_suspend_tick_at(now + Duration::from_millis(1));
    let inner = engine.inner.lock();
    let request = inner.intent.pending.as_ref().expect("Resume queued");
    assert_eq!(request.kind, TransitionKind::Resume);
    assert_eq!(
        request.projection,
        inner.intent.intended.clone().expect("intent")
    );
}

#[test]
fn a_resume_that_fails_passthrough_eligibility_three_times_stays_suspended() {
    // The same decision the production builder consumes: `on` answers Transcode
    // for a camera that cannot pass through, even when start succeeds; no mode
    // refuses.
    let kind = uvc_kind();
    assert!(matches!(
        decide_passthrough(VideoPassthrough::On, false, Ok(kind.clone()), || {
            GopProbe::Unknown { duration_ms: 4000 }
        }),
        PassthroughDecision::Transcode {
            log_reason: "gop-unknown",
            ..
        }
    ));
    assert!(matches!(
        decide_passthrough(VideoPassthrough::On, false, Ok(kind), || {
            GopProbe::Ineligible { duration_ms: 4000 }
        }),
        PassthroughDecision::Transcode {
            log_reason: "gop-too-long",
            ..
        }
    ));
    let engine = engine_with(suspended(None), VideoPassthrough::Auto);
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    engine.set_bus(bus);
    for expected in 1..=MAX_RESUME_ATTEMPTS {
        engine.inner.lock().intent.suspension = Some(Suspension {
            kind: TransitionKind::SafeHarbor,
            suspension_kind: SuspensionKind::PassthroughSourceAbsent,
            since_ms: 1,
        });
        engine.passthrough_suspend_tick_at(Instant::now());
        let mut inner = engine.inner.lock();
        assert_eq!(inner.intent.resume_attempts, expected);
        assert_eq!(
            inner.intent.take_pending().expect("retry suspend").kind,
            TransitionKind::Suspend
        );
    }
    let notices: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok())
        .map(|e| e.params.clone())
        .collect();
    assert_eq!(
        notices
            .iter()
            .filter(|e| matches!(
                e,
                Event::Error {
                    code: ProcessErrorCode::CaptureVideoError,
                    ..
                }
            ))
            .count(),
        1
    );
    engine.inner.lock().intent.suspension = Some(Suspension {
        kind: TransitionKind::Suspend,
        suspension_kind: SuspensionKind::PassthroughSourceAbsent,
        since_ms: 1,
    });
    engine.passthrough_suspend_tick_at(
        Instant::now() + Duration::from_millis(RESUME_STABLE_DWELL_MS),
    );
    assert!(
        engine.inner.lock().intent.pending.is_none(),
        "exhaustion must suppress later resumes"
    );
}

#[test]
fn unattributable_passthrough_errors_still_surface() {
    let engine = engine_with(passthrough(), VideoPassthrough::Force);
    let foreign = gst::ElementFactory::make("identity")
        .name("audio-unrelated")
        .build()
        .expect("identity");
    let router = CaptureErrorRouter::live(Arc::clone(&engine.inner));
    match router.route(Some(foreign.upcast_ref()), "unrelated error") {
        Some(Event::Error {
            code: ProcessErrorCode::CaptureVideoError,
            reason: Some(reason),
            ..
        }) => assert_eq!(reason, "unrelated error"),
        other => panic!("expected raw error, got {other:?}"),
    }
    assert!(engine.inner.lock().intent.pending.is_none());
}

#[test]
fn an_auto_selected_passthrough_source_resumes_the_same_input() {
    let mut original = params(VideoPassthrough::Auto);
    original.input_id = None;
    let committed = Instant::now()
        .checked_sub(Duration::from_millis(RESUME_STABLE_DWELL_MS + 1))
        .expect("test clock");
    let engine = engine_with(passthrough(), VideoPassthrough::Auto);
    engine.inner.lock().intent.on_operator_start(original);
    let router = CaptureErrorRouter::live(Arc::clone(&engine.inner));
    assert!(router
        .route(Some(named_source().upcast_ref()), "lost")
        .is_none());
    {
        let mut inner = engine.inner.lock();
        assert_eq!(
            inner
                .intent
                .pending
                .take()
                .expect("suspend")
                .projection
                .input_id
                .as_deref(),
            Some("camera:one")
        );
        inner.session = Some(suspended(Some(committed)));
        inner.intent.suspension = Some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::PassthroughSourceAbsent,
            since_ms: 1,
        });
    }
    engine.passthrough_suspend_tick_at(Instant::now());
    let inner = engine.inner.lock();
    assert_eq!(
        inner
            .intent
            .pending
            .as_ref()
            .expect("resume")
            .projection
            .input_id
            .as_deref(),
        Some("camera:one")
    );
    assert!(inner
        .intent
        .intended
        .as_ref()
        .expect("intent")
        .input_id
        .is_none());
}

#[test]
fn suspended_capture_status_distinguishes_composition_and_passthrough() {
    let mut composition = params(VideoPassthrough::Off);
    composition.composition = serde_json::from_value(
        serde_json::json!({"secondary_input_id":"other", "layout":"pip-top-right"}),
    )
    .expect("composition");
    let cases = [
        (composition, SuspensionKind::CompositionPrimaryAbsent),
        (
            params(VideoPassthrough::Auto),
            SuspensionKind::PassthroughSourceAbsent,
        ),
    ];
    for (intended, kind) in cases {
        let mut session = suspended(None);
        let suspension = suspension_after_success(TransitionKind::Suspend, 42, Some(&intended))
            .expect("suspended");
        session.capture_suspension = Some(suspension.on_wire(2));
        let capture = session.active_encode().capture.expect("capture status");
        let status = capture.suspension.expect("wire suspension");
        assert_eq!(status.kind, kind);
        assert_eq!(status.since_ms, 42);
        assert_eq!(status.resume_attempts, 2);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn auto_transcode_on_resume_is_a_failed_internal_attempt_not_a_success() {
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let builds = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&builds);
    engine.set_test_session_factory(Arc::new(move || {
        let index = observed.fetch_add(1, Ordering::SeqCst);
        let mut session = if index == 0 {
            passthrough()
        } else {
            suspended(None)
        };
        session.active = if index == 0 {
            "camera:one"
        } else {
            super::STANDBY_LEG_ID
        }
        .into();
        session.produced.store(2, Ordering::SeqCst);
        session.liveness.record(1);
        session.liveness.record(2);
        Ok(session)
    }));
    engine
        .start(params(VideoPassthrough::Auto))
        .await
        .expect("initial passthrough");
    let router = CaptureErrorRouter::live(Arc::clone(&engine.inner));
    assert!(router
        .route(Some(named_source().upcast_ref()), "lost")
        .is_none());
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    wait_for_build(&engine, &builds, 2).await;
    {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().expect("suspended session");
        session
            .rebind
            .as_mut()
            .expect("rebind")
            .committed_at
            .insert(
                "camera:one".into(),
                Instant::now()
                    .checked_sub(Duration::from_millis(RESUME_STABLE_DWELL_MS + 1))
                    .expect("test clock"),
            );
    }
    engine.passthrough_suspend_tick_at(Instant::now());
    assert_eq!(
        engine
            .inner
            .lock()
            .intent
            .pending
            .as_ref()
            .expect("resume")
            .kind,
        TransitionKind::Resume
    );
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    wait_for_build(&engine, &builds, 4).await;
    {
        let inner = engine.inner.lock();
        assert_eq!(
            inner.intent.suspension.expect("safe harbor").kind,
            TransitionKind::SafeHarbor
        );
        assert_eq!(
            inner.session.as_ref().expect("streaming").active,
            super::STANDBY_LEG_ID
        );
    }
    engine.passthrough_suspend_tick();
    assert_eq!(engine.inner.lock().intent.resume_attempts, 1);
    engine.stop(None).await.expect("cleanup");
}

async fn wait_for_build(engine: &Engine, builds: &AtomicUsize, count: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if builds.load(Ordering::SeqCst) >= count && !engine.inner.lock().change_in_flight {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "internal transition did not settle"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The engine can end a suspended stream without an operator Stop. What that stream
/// was waiting for is no camera of the next Start.
#[test]
fn a_lost_camera_is_known_to_the_rebuilds_of_its_own_stream_only() {
    let engine = engine_with(suspended(None), VideoPassthrough::On);
    let lost = DiscoveredDevice::video("camera", "camera:one");
    engine.inner.lock().intent.suspended_camera = Some(Box::new(lost));
    for (rebuilding, expected) in [(true, vec!["camera:one"]), (false, vec![])] {
        engine.inner.lock().change_in_flight = rebuilding;
        let cameras = engine.start_cameras(StartOrigin::Internal, None);
        let ids: Vec<_> = cameras.iter().map(|camera| camera.id.as_str()).collect();
        assert_eq!(ids, expected, "rebuilding: {rebuilding}");
    }
}

/// Every unit of a model can report one identity, so it does not tell whether the
/// camera that rejoined the stand-in stream is the one passthrough waits for.
#[test]
fn another_unit_of_the_model_rejoining_does_not_resume_passthrough() {
    let now = Instant::now();
    let engine = engine_with(suspended(None), VideoPassthrough::On);
    {
        let mut inner = engine.inner.lock();
        inner.intent.suspension = Some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::PassthroughSourceAbsent,
            since_ms: 1,
        });
        let ctx = inner.session.as_mut().unwrap().rebind.as_mut().unwrap();
        let identity = Some("usb:2ca3:0023:123456789ABCDEF".to_string());
        ctx.operator_active = Some(ActiveIntent {
            id: "camera:one".into(),
            stable_id: identity.clone(),
        });
        for id in ["camera:one", "camera:two"] {
            ctx.identities.insert(id.into(), identity.clone());
        }
        ctx.committed_at.insert("camera:two".into(), now);
    }
    engine.passthrough_suspend_tick_at(now + Duration::from_millis(RESUME_STABLE_DWELL_MS));
    assert!(engine.inner.lock().intent.pending.is_none());
}
