use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_core::config::{AudioBackend, Config};
use cerastream_core::liveness::FrameLiveness;
use cerastream_core::sources::{CapsEntry, DeviceRegistry, DiscoveredDevice, NullSink};
use cerastream_hal::HardwareKind;
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::error::ProcessErrorCode;
use cerastream_ipc::events::{
    Event, EventEnvelope, FailoverRatePolicy, SuspensionKind, TransitionKind,
};
use cerastream_ipc::messages::{
    ChangeConfigParams, ConfigChangePhase, ReloadConfigParams, StartParams, StreamState,
};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};
use gstreamer::prelude::*;

use super::audio_backend::{AudioMonitorFactory, AudioMonitorHandle};
use super::capture_resilience::StartOrigin;
use super::change_policy::ChangeDeadlines;
use super::intent::{standby_only_projection, Suspension};
use super::{Engine, Session, SessionFactory, STANDBY_LEG_ID};

fn params() -> StartParams {
    serde_json::from_value(serde_json::json!({
        "pipeline": "generic_test_pattern",
        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
        "bitrate": {"min_bitrate": 500, "max_bitrate": 6000},
        "video_passthrough": "off", "audio": {"mode": "none"}
    }))
    .expect("valid params")
}

#[derive(Clone, Copy)]
struct Plan {
    frames: u64,
    connect_fails: bool,
    stop_delay: Duration,
}

impl Plan {
    const fn healthy() -> Self {
        Self {
            frames: 2,
            connect_fails: false,
            stop_delay: Duration::ZERO,
        }
    }
    const fn frozen() -> Self {
        Self {
            frames: 0,
            ..Self::healthy()
        }
    }
    const fn failed() -> Self {
        Self {
            connect_fails: true,
            ..Self::healthy()
        }
    }
}

#[derive(Default)]
struct Counts {
    builds: AtomicUsize,
    teardowns: AtomicUsize,
}

struct GateTransport {
    plan: Plan,
    counts: Arc<Counts>,
}

struct NoopMonitorFactory;
struct NoopMonitorHandle;
impl AudioMonitorHandle for NoopMonitorHandle {
    fn wait_initial_enumeration(&self, _: Duration) -> bool {
        true
    }
    fn stop(&mut self) {}
}
impl AudioMonitorFactory for NoopMonitorFactory {
    fn start(
        &self,
        _: Arc<std::sync::Mutex<DeviceRegistry>>,
        _: AudioBackend,
    ) -> Result<Box<dyn AudioMonitorHandle>, String> {
        Ok(Box::new(NoopMonitorHandle))
    }
}
impl Transport for GateTransport {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        if self.plan.connect_fails {
            Err(TransportError::Connect(-1))
        } else {
            Ok(())
        }
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        Ok(payload.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Err(TransportError::NotConnected)
    }
    fn stop(&self) {
        self.counts.teardowns.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(self.plan.stop_delay);
    }
}

fn planned_factory(plans: Vec<Plan>) -> (Arc<SessionFactory>, Arc<Counts>) {
    let counts = Arc::new(Counts::default());
    let observed = Arc::clone(&counts);
    let factory: Arc<SessionFactory> = Arc::new(move || {
        let index = observed.builds.fetch_add(1, Ordering::SeqCst);
        let plan = *plans
            .get(index)
            .or_else(|| plans.last())
            .expect("nonempty plan");
        let transport: Arc<dyn Transport> = Arc::new(GateTransport {
            plan,
            counts: Arc::clone(&observed),
        });
        let produced = Arc::new(AtomicU64::new(plan.frames));
        let liveness = Arc::new(FrameLiveness::new(0, 0));
        for tick in 0..plan.frames {
            liveness.record(tick);
        }
        Ok(Session::fake_with_gate(transport, produced, liveness))
    });
    (factory, counts)
}

pub(super) fn standby_recovery_factory() -> Arc<SessionFactory> {
    planned_factory(vec![Plan::healthy(), Plan::failed(), Plan::healthy()]).0
}

type Rx = tokio::sync::broadcast::Receiver<Arc<EventEnvelope>>;
async fn streaming(plans: Vec<Plan>) -> (Arc<Engine>, Arc<Counts>, Rx) {
    streaming_with(plans, params()).await
}

async fn streaming_with(plans: Vec<Plan>, start: StartParams) -> (Arc<Engine>, Arc<Counts>, Rx) {
    gstreamer::init().expect("GStreamer");
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let bus = EventBus::new();
    let rx = bus.subscribe();
    engine.set_bus(bus);
    engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms: 800,
        build_ms: 150,
        connect_ms: 150,
        play_ms: 150,
        gate_ms: 60,
    });
    let (factory, counts) = planned_factory(plans);
    engine.set_test_session_factory(factory);
    engine.start(start).await.expect("operator start");
    (engine, counts, rx)
}

async fn settled(engine: &Engine, counts: &Counts, builds: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if counts.builds.load(Ordering::SeqCst) >= builds && !engine.inner.lock().change_in_flight {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "transition never settled"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn claimed(engine: &Engine) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !engine.inner.lock().change_in_flight {
        assert!(
            tokio::time::Instant::now() < deadline,
            "transition never claimed"
        );
        tokio::task::yield_now().await;
    }
}

fn events(rx: &mut Rx) -> Vec<Event> {
    let mut seen = Vec::new();
    while let Ok(envelope) = rx.try_recv() {
        seen.push(envelope.params.clone());
    }
    seen
}

async fn transition(engine: &Arc<Engine>, counts: &Counts, kind: TransitionKind, builds: usize) {
    request(engine, kind, params());
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    settled(engine, counts, builds).await;
}

fn request(engine: &Engine, kind: TransitionKind, projection: StartParams) {
    let mut inner = engine.inner.lock();
    Engine::request_internal_transition(&mut inner, kind, projection);
}

async fn acknowledge_rate_policy(engine: &Engine, policy: FailoverRatePolicy) {
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        engine.reload_config(ReloadConfigParams {
            failover_rate_policy: Some(policy),
            ..Default::default()
        }),
    )
    .await
    .expect("reload reply")
    .expect("rate policy acknowledged");
    assert_eq!(reply.applied.failover_rate_policy, Some(policy));
}

fn request_lower_mode(engine: &Arc<Engine>) {
    let mut lower = params();
    lower.resolution = Some("1280x720".into());
    lower.failover_rate_policy = Some(FailoverRatePolicy::Adapt);
    request(engine, TransitionKind::Adapt, lower);
    assert!(engine.internal_transition_tick(&tokio::runtime::Handle::current()));
}

async fn wait_for_recovery_job(engine: &Engine) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while engine.lifecycle_jobs.has_work() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("internal transition finished");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keep_output_reload_revokes_taken_adaptation_even_if_adapt_is_reenabled() {
    let (engine, counts, _) = streaming(vec![Plan::healthy()]).await;
    acknowledge_rate_policy(&engine, FailoverRatePolicy::Adapt).await;
    let lifecycle = engine.lifecycle.lock().await;
    request_lower_mode(&engine);
    claimed(&engine).await;

    acknowledge_rate_policy(&engine, FailoverRatePolicy::Retime).await;
    acknowledge_rate_policy(&engine, FailoverRatePolicy::Adapt).await;
    drop(lifecycle);
    wait_for_recovery_job(&engine).await;

    assert_eq!(
        counts.builds.load(Ordering::SeqCst),
        1,
        "the taken request rebuilt the stream"
    );
    engine.stop(None).await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_internal_transition_publishes_no_config_change_event() {
    let (engine, counts, mut rx) = streaming(vec![Plan::healthy(); 2]).await;
    transition(&engine, &counts, TransitionKind::Suspend, 2).await;
    assert!(events(&mut rx)
        .iter()
        .all(|e| !matches!(e, Event::ConfigChange { .. })));
    engine.stop(None).await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transition_runs_the_mix_as_it_was_changed_live_since_its_request() {
    let (engine, counts, _rx) = streaming(vec![Plan::healthy()]).await;
    let with_gain = |gain: f64| {
        let mut start = params();
        start.audio = serde_json::from_value(serde_json::json!({"inputs": [
            {"input_id": "silent-source", "silent": true, "tracks": [1], "gain_db": gain}
        ]}))
        .unwrap();
        start
    };
    let (requested, changed) = (with_gain(0.0), with_gain(-6.0));
    request(&engine, TransitionKind::Restore, requested);
    {
        let mut inner = engine.inner.lock();
        inner.current_params = Some(changed.clone());
        inner.intent.intended = Some(changed.clone());
    }
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    settled(&engine, &counts, 2).await;
    let inner = engine.inner.lock();
    assert_eq!(inner.current_params.as_ref(), Some(&changed));
    assert!(!inner.intent.projection_diverged);
}

#[tokio::test(flavor = "multi_thread")]
async fn camera_recovery_keeps_bitrate_applied_after_it_was_queued() {
    use cerastream_ipc::messages::{BitrateControl, SetBitrateParams};

    let (engine, counts, _) = streaming(vec![Plan::healthy(); 2]).await;
    let mut projection = params();
    projection.resolution = Some("1280x720".into());
    let lifecycle = engine.lifecycle.lock().await;
    request(&engine, TransitionKind::Restore, projection);
    assert!(engine.internal_transition_tick(&tokio::runtime::Handle::current()));
    claimed(&engine).await;
    let reply = engine
        .set_bitrate(SetBitrateParams { max_bitrate: 4_000 })
        .await
        .expect("outgoing encoder accepts the ceiling");
    assert_eq!(reply.bitrate_control, Some(BitrateControl::Encoder));
    drop(lifecycle);
    settled(&engine, &counts, 2).await;

    let installed = engine.inner.lock().current_params.clone().unwrap();
    engine.stop(None).await.expect("cleanup");
    assert_eq!(installed.resolution.as_deref(), Some("1280x720"));
    assert_eq!(installed.bitrate.max_bitrate, 4_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_stop_during_an_internal_transition_ends_idle_without_building_a_second_session(
) {
    let (engine, counts, _) = streaming(vec![Plan {
        stop_delay: Duration::from_millis(300),
        ..Plan::healthy()
    }])
    .await;
    request(&engine, TransitionKind::Suspend, params());
    let started = Instant::now();
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    claimed(&engine).await;
    engine.stop(None).await.expect("stop");
    assert_eq!(counts.builds.load(Ordering::SeqCst), 1);
    assert_eq!(engine.inner.lock().state, StreamState::Idle);
    assert!(started.elapsed() <= Duration::from_millis(1100));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_change_config_during_a_suspension_merges_into_the_operator_intent() {
    let (engine, _, _) = streaming(vec![Plan::healthy(); 2]).await;
    let composition = serde_json::from_value(serde_json::json!({
        "secondary_input_id":"camera-b", "layout":"pip-top-right"
    }))
    .expect("composition");
    {
        let mut inner = engine.inner.lock();
        inner
            .intent
            .intended
            .as_mut()
            .expect("operator intent")
            .composition = Some(composition);
        inner.intent.suspension = Some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::CompositionPrimaryAbsent,
            since_ms: 1,
        });
        inner.current_params.as_mut().expect("running").composition = None;
    }
    engine
        .change_config(ChangeConfigParams {
            resolution: Some("1280x720".into()),
            ..Default::default()
        })
        .await
        .expect("change");
    let inner = engine.inner.lock();
    assert!(inner
        .intent
        .intended
        .as_ref()
        .expect("intent")
        .composition
        .is_some());
    assert_eq!(
        inner
            .intent
            .intended
            .as_ref()
            .expect("intent")
            .resolution
            .as_deref(),
        Some("1280x720")
    );
    assert!(
        inner
            .intent
            .merge_base(inner.current_params.as_ref().expect("running"))
            .composition
            .is_some(),
        "the next operator delta must not merge onto the still-projected running session"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reverted_operator_change_keeps_the_previous_intent_for_safe_harbor() {
    let (engine, _, _) = streaming(vec![Plan::healthy(), Plan::frozen(), Plan::healthy()]).await;
    engine.known_good_tick();
    let original = engine.inner.lock().intent.intended.clone();

    let result = engine
        .change_config(ChangeConfigParams {
            resolution: Some("1280x720".into()),
            ..Default::default()
        })
        .await
        .expect("transaction completes with rollback");

    assert_eq!(result.phase, ConfigChangePhase::Reverted);
    assert_eq!(engine.inner.lock().intent.intended, original);
    engine.stop(None).await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unrealizable_operator_change_does_not_replace_intent() {
    let (engine, _, mut rx) = streaming(vec![Plan::healthy()]).await;
    events(&mut rx);
    let original = engine.inner.lock().intent.intended.clone();

    let refused = engine
        .change_config(ChangeConfigParams {
            resolution: Some("1234x567".into()),
            ..Default::default()
        })
        .await;

    assert!(refused.is_err());
    assert_eq!(engine.inner.lock().intent.intended, original);
    assert!(events(&mut rx)
        .iter()
        .all(|e| !matches!(e, Event::ConfigChange { .. })));
    engine.stop(None).await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread")]
async fn known_good_and_capture_geometry_are_untouched_by_internal_transitions() {
    let (engine, counts, _) = streaming(vec![Plan::healthy(); 2]).await;
    engine.known_good_tick();
    let known = engine.known_good_confirmed();
    let geometry = engine.preview_leg.capture_geometry().current();
    let mut requested = params();
    requested.resolution = Some("1280x720".into());
    let built = engine
        .build_session_with_origin(&requested, AudioBackend::Alsa, StartOrigin::Internal)
        .expect("internal graph build");
    assert_eq!(engine.preview_leg.capture_geometry().current(), geometry);
    drop(built);
    request(&engine, TransitionKind::Suspend, requested);
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    settled(&engine, &counts, 2).await;
    engine.known_good_tick();
    assert_eq!(engine.known_good_confirmed(), known);
    assert_eq!(engine.preview_leg.capture_geometry().current(), geometry);
    engine.stop(None).await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_internal_start_lands_in_the_standby_safe_harbor() {
    let (engine, counts, _) =
        streaming(vec![Plan::healthy(), Plan::failed(), Plan::healthy()]).await;
    transition(&engine, &counts, TransitionKind::Suspend, 3).await;
    let inner = engine.inner.lock();
    assert_eq!(inner.state, StreamState::Streaming);
    assert_eq!(
        inner
            .current_params
            .as_ref()
            .and_then(|p| p.input_id.as_deref()),
        Some(STANDBY_LEG_ID)
    );
    assert_eq!(
        inner.intent.intended.as_ref().map(|p| p.pipeline.as_str()),
        Some("generic_test_pattern")
    );
}

/// Safe harbor runs the test pattern, which has no default size of its own: a
/// camera stream that encoded its source default must keep that size on black
/// standby rather than drop to the test pattern's 640x480.
#[tokio::test(flavor = "multi_thread")]
async fn safe_harbor_keeps_the_size_the_camera_stream_encoded() {
    let mut camera_stream = params();
    camera_stream.pipeline = "v4l_mjpeg".into();
    camera_stream.input_id = Some("camera".into());
    let (engine, counts, _) = streaming_with(
        vec![Plan::healthy(), Plan::failed(), Plan::healthy()],
        camera_stream.clone(),
    )
    .await;
    let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    let now = Instant::now();
    registry.observe_added(
        DiscoveredDevice::video("camera", "camera").with_caps_entries(
            [(1280, 720), (640, 480)]
                .map(|(width, height)| {
                    CapsEntry::new("image/jpeg")
                        .dims(width, height)
                        .framerate("30/1")
                })
                .to_vec(),
        ),
        now,
    );
    registry.flush(now);
    *engine.device_registry.lock().expect("registry") = registry;
    request(&engine, TransitionKind::Suspend, camera_stream);
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    settled(&engine, &counts, 3).await;
    let inner = engine.inner.lock();
    let harbor = inner.current_params.as_ref().expect("safe harbor params");
    assert_eq!(harbor.input_id.as_deref(), Some(STANDBY_LEG_ID));
    assert_eq!(harbor.resolution.as_deref(), Some("1280x720"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_safe_harbor_or_teardown_timeout_ends_idle_with_a_typed_notice() {
    for (case, plans) in [
        vec![Plan::healthy(), Plan::frozen(), Plan::failed()],
        vec![Plan {
            stop_delay: Duration::from_secs(2),
            ..Plan::healthy()
        }],
    ]
    .into_iter()
    .enumerate()
    {
        let (engine, counts, mut rx) = streaming(plans).await;
        events(&mut rx);
        request(&engine, TransitionKind::Suspend, params());
        engine.internal_transition_tick(&tokio::runtime::Handle::current());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let observed = tokio::time::timeout_at(deadline, rx.recv())
                .await
                .expect("transition status deadline")
                .expect("event");
            if matches!(&observed.params, Event::Status { active_encode: Some(encoded), .. }
                if encoded.capture.as_ref().and_then(|capture| capture.transition.as_ref()).is_some())
            {
                break;
            }
        }
        while engine.inner.lock().change_in_flight {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(engine.inner.lock().state, StreamState::Idle);
        let seen = events(&mut rx);
        assert_eq!(
            seen.iter()
                .filter(|e| matches!(
                    e,
                    Event::Status {
                        state: StreamState::Idle,
                        ..
                    }
                ))
                .count(),
            1
        );
        assert_eq!(seen.iter().filter(|e| matches!(e, Event::Error { code: ProcessErrorCode::CaptureVideoError, reason: Some(r), .. } if r.starts_with("internal capture transition failed:"))).count(), 1);
        if case == 0 {
            assert_eq!(counts.builds.load(Ordering::SeqCst), 3);
            assert!(
                counts.teardowns.load(Ordering::SeqCst) >= 2,
                "the committed gate-failed candidate was retired before safe harbor"
            );
        } else {
            assert_eq!(
                counts.builds.load(Ordering::SeqCst),
                1,
                "teardown timeout cannot admit a replacement"
            );
        }
    }
}

#[test]
fn an_internal_start_with_no_playable_camera_streams_standby() {
    gstreamer::init().expect("GStreamer");
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    engine.set_test_leg_realizer(Arc::new(|_, _, _, _| Ok(None)));
    let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    let now = Instant::now();
    registry.observe_added(
        DiscoveredDevice::video("camera", "camera").with_caps_entries(vec![CapsEntry::new(
            "image/jpeg",
        )
        .dims(640, 480)
        .framerate("30/1")]),
        now,
    );
    registry.flush(now);
    *engine.device_registry.lock().expect("registry") = registry;
    let mut requested = params();
    requested.pipeline = "auto".into();
    requested.input_id = Some("camera".into());
    assert!(engine
        .build_session_with_origin(&requested, AudioBackend::Alsa, StartOrigin::Operator)
        .is_err());
    let session = engine
        .build_session_with_origin(&requested, AudioBackend::Alsa, StartOrigin::Internal)
        .expect("internal zero-playable starts");
    assert_eq!(session.active, STANDBY_LEG_ID);
    assert!(session.standby_since.is_some());
    assert_eq!(
        session.capture_status().expect("capture report").state,
        cerastream_ipc::events::CaptureState::Standby
    );
    assert_eq!(session.bounds.get().max_kbps, 500);
    let harbor = engine
        .build_session_with_origin(
            &standby_only_projection(&requested, None),
            AudioBackend::Alsa,
            StartOrigin::Internal,
        )
        .expect("safe harbor graph");
    assert_eq!(harbor.active, STANDBY_LEG_ID);
    assert_eq!(
        harbor
            .capture_status()
            .expect("safe harbor capture report")
            .state,
        cerastream_ipc::events::CaptureState::Standby
    );
    *engine.device_registry.lock().expect("registry") =
        DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    requested.input_id = None;
    assert!(
        engine
            .build_session_with_origin(&requested, AudioBackend::Alsa, StartOrigin::Operator)
            .is_err(),
        "an absent camera is still a fatal operator start"
    );
    let no_devices = engine
        .build_session_with_origin(&requested, AudioBackend::Alsa, StartOrigin::Internal)
        .expect("absent capture starts on standby internally");
    assert_eq!(no_devices.active, STANDBY_LEG_ID);
}

#[test]
fn an_internal_start_with_a_missing_audio_device_starts_on_silence() {
    gstreamer::init().expect("GStreamer");
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let requested = serde_json::from_value(
        serde_json::json!({"mode":"device","device":"hw:CARD=missing","codec":"opus"}),
    )
    .expect("audio");
    for backend in [AudioBackend::Alsa, AudioBackend::Pipewire] {
        let pipeline = gstreamer::Pipeline::new();
        let mux = gstreamer::ElementFactory::make("mpegtsmux")
            .build()
            .expect("mux");
        pipeline.add(&mux).expect("add mux");
        let (_, active) = engine
            .build_program_audio(
                &pipeline,
                &mux,
                Some(&requested),
                false,
                backend,
                StartOrigin::Internal,
            )
            .expect("internal missing device must remain live on silence");
        assert_eq!(active.as_deref(), Some("silence"));
        if backend == AudioBackend::Pipewire {
            // Typed appsrc construction need not load its optional factory metadata.
            assert!(
                pipeline
                    .children()
                    .iter()
                    .any(|element| { element.type_() == gstreamer_app::AppSrc::static_type() }),
                "the PipeWire recovery leg must retain its timestamped capture receiver"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_during_an_in_flight_change_waits_and_latest_request_wins() {
    let (engine, counts, _) = streaming(vec![Plan::healthy(); 3]).await;
    engine.inner.lock().change_in_flight = true;
    request(&engine, TransitionKind::Suspend, params());
    let mut latest = params();
    latest.resolution = Some("1280x720".into());
    request(&engine, TransitionKind::Adapt, latest.clone());
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    assert_eq!(counts.builds.load(Ordering::SeqCst), 1);
    engine.inner.lock().change_in_flight = false;
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    settled(&engine, &counts, 2).await;
    assert_eq!(
        engine
            .inner
            .lock()
            .current_params
            .as_ref()
            .and_then(|p| p.resolution.as_deref()),
        Some("1280x720")
    );
}

#[test]
fn two_ticks_before_a_spawned_task_runs_schedule_only_one_transaction() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    request(&engine, TransitionKind::Suspend, params());
    assert!(
        engine.internal_transition_tick(runtime.handle()),
        "first tick schedules the request"
    );
    assert!(
        !engine.internal_transition_tick(runtime.handle()),
        "second tick must not spawn a duplicate before the first task runs"
    );
}

#[test]
fn the_internal_worst_case_bound_is_derived_and_equals_the_ipc_constant() {
    let d = ChangeDeadlines::PRODUCTION;
    assert_eq!(
        super::INTERNAL_TRANSITION_WORST_CASE_BOUND_MS,
        3 * d.teardown_ms + 2 * d.start_bound_ms()
    );
    assert_eq!(
        super::INTERNAL_TRANSITION_WORST_CASE_BOUND_MS,
        cerastream_ipc::constants::INTERNAL_TRANSITION_WORST_CASE_BOUND_MS
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn internal_starts_publish_no_starting_or_idle_frames_until_a_terminal_exit() {
    let (engine, counts, mut rx) = streaming(vec![Plan::healthy(); 2]).await;
    events(&mut rx);
    transition(&engine, &counts, TransitionKind::Suspend, 2).await;
    assert!(events(&mut rx).iter().all(|e| !matches!(
        e,
        Event::Status {
            state: StreamState::Starting | StreamState::Idle,
            ..
        }
    )));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_transition_publishes_one_idle_and_restores_the_audio_backend() {
    let (engine, counts, mut rx) = streaming(vec![Plan {
        stop_delay: Duration::from_millis(250),
        ..Plan::healthy()
    }])
    .await;
    events(&mut rx);
    engine
        .install_test_audio_monitor(Arc::new(NoopMonitorFactory))
        .expect("monitor");
    engine
        .apply_audio_backend(AudioBackend::Alsa)
        .expect("temporary backend");
    assert_eq!(engine.monitor_backend(), Some(AudioBackend::Alsa));
    request(&engine, TransitionKind::Suspend, params());
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    claimed(&engine).await;
    engine.stop(None).await.expect("stop");
    assert_eq!(
        events(&mut rx)
            .iter()
            .filter(|e| matches!(
                e,
                Event::Status {
                    state: StreamState::Idle,
                    ..
                }
            ))
            .count(),
        1
    );
    assert_eq!(counts.builds.load(Ordering::SeqCst), 1);
    assert_eq!(engine.inner.lock().state, StreamState::Idle);
    assert_eq!(engine.monitor_backend(), Some(AudioBackend::Pipewire));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_change_that_claims_first_wins_the_race() {
    let (engine, counts, _) = streaming(vec![Plan::healthy(); 3]).await;
    engine.inner.lock().change_in_flight = true;
    request(&engine, TransitionKind::Suspend, params());
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    assert_eq!(counts.builds.load(Ordering::SeqCst), 1);
    assert!(engine.inner.lock().intent.pending.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_cancels_a_pending_internal_transition() {
    let (engine, counts, _) = streaming(vec![Plan::healthy(); 2]).await;
    request(&engine, TransitionKind::Suspend, params());
    engine.shutdown().await;
    assert!(engine.inner.lock().intent.pending.is_none());
    engine.internal_transition_tick(&tokio::runtime::Handle::current());
    assert_eq!(counts.builds.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_committed_restore_resets_the_rate_adapt_budget() {
    let (engine, counts, _rx) = streaming(vec![Plan::healthy(); 2]).await;
    {
        let mut inner = engine.inner.lock();
        inner.intent.suspension = Some(Suspension {
            kind: TransitionKind::Adapt,
            suspension_kind: SuspensionKind::RateAdapted,
            since_ms: 1,
        });
        inner.rate_adapt_attempts = 2;
        inner.rate_adapt_last_failure = Some(Instant::now());
        inner.intent.resume_attempts = 2;
    }
    transition(&engine, &counts, TransitionKind::Restore, 2).await;
    let inner = engine.inner.lock();
    assert!(inner.intent.suspension.is_none(), "the restore committed");
    assert_eq!(inner.rate_adapt_attempts, 0);
    assert!(inner.rate_adapt_last_failure.is_none());
    assert_eq!(
        inner.intent.resume_attempts, 2,
        "the shared counter is not ours"
    );
}
