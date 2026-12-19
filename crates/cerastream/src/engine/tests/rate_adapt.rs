use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_core::config::Config;
use cerastream_core::graph::{Framerate, Resolution};
use cerastream_core::sources::{CapsEntry, DeviceRegistry, DiscoveredDevice, NullSink};
use cerastream_hal::HardwareKind;
use cerastream_ipc::config_change::ChangeConfigParams;
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::events::{FailoverRatePolicy, SuspensionKind, TransitionKind};
use cerastream_ipc::messages::{
    InputMode, ReloadConfigParams, StartParams, StreamState, SwitchInputParams,
};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};

use super::capture::source_mode::SourceModeClass;
use super::change_policy::merge_delta;
use super::composition::CompositionSession;
use super::intent::Suspension;
use super::rate_adapt::ADAPT_DWELL_MS;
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

fn params(policy: Option<FailoverRatePolicy>) -> StartParams {
    let mut params: StartParams = serde_json::from_value(serde_json::json!({
        "pipeline": "auto", "input_id": "chosen", "resolution": "3840x2160",
        "framerate": 59.94, "video_passthrough": "off",
        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
        "bitrate": {"min_bitrate": 500, "max_bitrate": 6000},
        "audio": {"mode": "none"}
    }))
    .expect("valid intent");
    params.failover_rate_policy = policy;
    params
}

fn camera(id: &str, resolution: Resolution, rate: &str) -> DiscoveredDevice {
    let (width, height) = resolution.dims();
    DiscoveredDevice::video(id, id).with_caps_entries(vec![CapsEntry::new("image/jpeg")
        .dims(width, height)
        .framerate(rate)])
}

fn engine_with_backup(policy: Option<FailoverRatePolicy>) -> Engine {
    gstreamer::init().expect("GStreamer initialized");
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    engine.set_test_leg_realizer(Arc::new(|pipeline, switch, id, index| {
        super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
            .map(Some)
    }));
    let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    let now = Instant::now();
    registry.observe_added(camera("chosen", Resolution::P2160, "60000/1001"), now);
    registry.observe_added(camera("backup", Resolution::P1080, "30/1"), now);
    registry.flush(now);
    *engine.device_registry.lock().expect("registry") = registry;
    let request = params(policy);
    let session = engine
        .build_session(&request)
        .expect("capture session builds");
    {
        let mut inner = engine.inner.lock();
        inner.failover_rate_policy = request.failover_rate_policy.unwrap_or_default();
        inner.intent.on_operator_start(request.clone());
        inner.current_params = Some(request);
        inner.state = StreamState::Streaming;
        inner.session = Some(session);
    }
    engine
}

fn fail_over(engine: &Engine) -> Instant {
    let mut inner = engine.inner.lock();
    let session = inner.session.as_mut().expect("session");
    session.degrade_capture_leg("chosen");
    session.repoint_active_to_first_leg();
    assert_eq!(session.active, "backup");
    session
        .automatic_failover
        .as_ref()
        .expect("automatic switch timestamp")
        .since
}

#[test]
fn retime_policy_never_rebuilds_on_a_slower_backup() {
    let engine = engine_with_backup(None);
    let failover = fail_over(&engine);
    engine.rate_adapt_tick_at(failover + Duration::from_secs(20));
    let inner = engine.inner.lock();
    assert_eq!(inner.failover_rate_policy, FailoverRatePolicy::Retime);
    assert!(inner.intent.pending.is_none());
    assert_eq!(
        inner
            .session
            .as_ref()
            .unwrap()
            .active_encode()
            .capture
            .unwrap()
            .failover_rate_policy,
        FailoverRatePolicy::Retime
    );
}

#[tokio::test]
async fn operator_start_stores_the_requested_or_default_policy() {
    gstreamer::init().expect("GStreamer initialized");
    for (requested, expected) in [
        (None, FailoverRatePolicy::Retime),
        (Some(FailoverRatePolicy::Adapt), FailoverRatePolicy::Adapt),
    ] {
        let engine = Engine::new(Config::default(), HardwareKind::Generic);
        engine.set_test_session_factory(Arc::new(|| Ok(Session::fake(Arc::new(TestTransport)))));
        engine
            .start_impl(params(requested))
            .await
            .expect("fake start");
        let inner = engine.inner.lock();
        assert_eq!(inner.failover_rate_policy, expected);
        assert_eq!(
            inner.session.as_ref().unwrap().failover_rate_policy,
            expected
        );
    }
}

#[test]
fn adapt_rebuilds_at_the_backup_mode_after_5s() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let failover = fail_over(&engine);
    engine.rate_adapt_tick_at(failover + Duration::from_millis(5_000));
    let inner = engine.inner.lock();
    let request = inner.intent.pending.as_ref().expect("adapt queued");
    assert_eq!(request.kind, TransitionKind::Adapt);
    assert_eq!(request.projection.input_id.as_deref(), Some("backup"));
    assert_eq!(request.projection.resolution.as_deref(), Some("1920x1080"));
    assert_eq!(request.projection.framerate, Some(30.0));
    assert_eq!(
        inner
            .intent
            .intended
            .as_ref()
            .unwrap()
            .resolution
            .as_deref(),
        Some("3840x2160")
    );
    assert_eq!(
        inner.intent.intended.as_ref().unwrap().framerate,
        Some(59.94)
    );
}

#[test]
fn adapt_does_not_rebuild_for_a_backup_active_less_than_5s() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let failover = fail_over(&engine);
    engine.rate_adapt_tick_at(failover + Duration::from_millis(4_999));
    assert!(engine.inner.lock().intent.pending.is_none());
}

#[test]
fn adapt_restores_the_operator_mode_when_the_intended_camera_is_stable() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let now = Instant::now();
    {
        let mut inner = engine.inner.lock();
        inner.intent.suspension = Some(Suspension {
            kind: TransitionKind::Adapt,
            suspension_kind: SuspensionKind::RateAdapted,
            since_ms: 1,
        });
        inner
            .session
            .as_mut()
            .unwrap()
            .rebind
            .as_mut()
            .unwrap()
            .committed_at
            .insert("chosen".into(), now);
    }
    engine.rate_adapt_tick_at(now + Duration::from_millis(2_999));
    assert!(engine.inner.lock().intent.pending.is_none());
    engine.rate_adapt_tick_at(now + Duration::from_millis(3_000));
    let inner = engine.inner.lock();
    let request = inner.intent.pending.as_ref().expect("restore queued");
    assert_eq!(request.kind, TransitionKind::Restore);
    assert_eq!(request.projection, *inner.intent.intended.as_ref().unwrap());
}

#[tokio::test]
async fn a_reload_switches_the_policy_live() {
    let engine = engine_with_backup(None);
    let failover = fail_over(&engine);
    let result = engine
        .reload_config_impl(ReloadConfigParams {
            failover_rate_policy: Some(FailoverRatePolicy::Adapt),
            ..Default::default()
        })
        .await
        .expect("reload applied");
    assert_eq!(
        result.applied.failover_rate_policy,
        Some(FailoverRatePolicy::Adapt)
    );
    assert_eq!(
        engine
            .inner
            .lock()
            .session
            .as_ref()
            .unwrap()
            .active_encode()
            .capture
            .unwrap()
            .failover_rate_policy,
        FailoverRatePolicy::Adapt
    );
    engine.rate_adapt_tick_at(failover + Duration::from_millis(5_000));
    assert_eq!(
        engine.inner.lock().intent.pending.as_ref().unwrap().kind,
        TransitionKind::Adapt
    );
}

#[tokio::test]
async fn keep_output_reload_withdraws_queued_adaptation() {
    let engine = Arc::new(engine_with_backup(Some(FailoverRatePolicy::Adapt)));
    let failover = fail_over(&engine);
    engine.rate_adapt_tick_at(failover + Duration::from_millis(ADAPT_DWELL_MS));
    assert_eq!(
        engine.inner.lock().intent.pending.as_ref().unwrap().kind,
        TransitionKind::Adapt
    );

    let ack = engine
        .reload_config(ReloadConfigParams {
            failover_rate_policy: Some(FailoverRatePolicy::Retime),
            ..Default::default()
        })
        .await
        .expect("keep output acknowledged");
    assert_eq!(
        ack.applied.failover_rate_policy,
        Some(FailoverRatePolicy::Retime)
    );
    assert!(
        !engine.internal_transition_tick(&tokio::runtime::Handle::current()),
        "supervision admitted a stale adaptation after keep output was acknowledged"
    );
}

#[tokio::test]
async fn keep_output_reload_preserves_queued_safe_harbor_and_restore() {
    for kind in [TransitionKind::SafeHarbor, TransitionKind::Restore] {
        let engine = Arc::new(engine_with_backup(Some(FailoverRatePolicy::Adapt)));
        Engine::request_internal_transition(&mut engine.inner.lock(), kind, params(None));

        engine
            .reload_config(ReloadConfigParams {
                failover_rate_policy: Some(FailoverRatePolicy::Retime),
                ..Default::default()
            })
            .await
            .expect("keep output acknowledged");
        assert_eq!(
            engine.inner.lock().intent.pending.as_ref().unwrap().kind,
            kind
        );
    }
}

#[tokio::test]
async fn an_operator_switch_to_a_slower_camera_is_never_adapted() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let failover = fail_over(&engine);
    engine
        .switch_input(SwitchInputParams {
            input_id: "backup".into(),
            mode: InputMode::Manual,
        })
        .await
        .expect("operator switch accepted");
    assert!(engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .automatic_failover
        .is_some());
    engine.rate_adapt_tick_at(failover + Duration::from_secs(30));
    assert!(engine.inner.lock().intent.pending.is_none());
}

#[test]
fn change_config_without_the_policy_keeps_it() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let mut inner = engine.inner.lock();
    inner.intent.suspension = Some(Suspension {
        kind: TransitionKind::Adapt,
        suspension_kind: SuspensionKind::RateAdapted,
        since_ms: 1,
    });
    let running = params(Some(FailoverRatePolicy::Retime));
    let merged = merge_delta(
        &inner.intent.merge_base(&running),
        &ChangeConfigParams {
            resolution: Some("1280x720".into()),
            ..Default::default()
        },
    );
    assert_eq!(merged.failover_rate_policy, Some(FailoverRatePolicy::Adapt));
    inner.intent.set_intended(merged, &running);
    assert_eq!(
        inner.intent.intended.as_ref().unwrap().failover_rate_policy,
        Some(FailoverRatePolicy::Adapt)
    );
}

#[test]
fn a_missing_intended_camera_keeps_its_rejoin_route_after_adapt() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let failover = fail_over(&engine);
    engine.rate_adapt_tick_at(failover + Duration::from_millis(ADAPT_DWELL_MS));

    let adapted = {
        let request = engine
            .inner
            .lock()
            .intent
            .pending
            .as_ref()
            .unwrap()
            .projection
            .clone();
        let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        let now = Instant::now();
        registry.observe_added(camera("backup", Resolution::P1080, "30/1"), now);
        registry.flush(now);
        *engine.device_registry.lock().expect("registry") = registry;
        engine
            .build_session(&request)
            .expect("adapted backup session")
    };
    let inner = engine.inner.lock();
    let mut adapted = adapted;
    super::rate_adapt::preserve_intended_route(&inner, &mut adapted);
    assert!(adapted
        .rebind
        .as_ref()
        .unwrap()
        .builds
        .contains_key("chosen"));
    assert!(adapted
        .rebind
        .as_ref()
        .unwrap()
        .identities
        .contains_key("chosen"));
    assert!(adapted.degraded_inputs.contains(&"chosen".to_string()));
    assert_eq!(adapted.active, "backup");
}

#[test]
fn a_new_automatic_actuation_restarts_the_continuous_dwell() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let initial = fail_over(&engine);
    engine.rate_adapt_tick_at(initial + Duration::from_millis(4_999));
    let second = initial + Duration::from_millis(5_000);
    engine
        .inner
        .lock()
        .session
        .as_mut()
        .unwrap()
        .automatic_failover
        .as_mut()
        .unwrap()
        .since = second;
    engine.rate_adapt_tick_at(second);
    assert!(engine.inner.lock().intent.pending.is_none());
    engine.rate_adapt_tick_at(second + Duration::from_millis(5_000));
    assert_eq!(
        engine.inner.lock().intent.pending.as_ref().unwrap().kind,
        TransitionKind::Adapt
    );
}

#[test]
fn a_changed_source_mode_class_restarts_the_continuous_dwell() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let initial = fail_over(&engine);
    engine.rate_adapt_tick_at(initial + Duration::from_millis(4_999));
    let changed = initial + Duration::from_millis(5_000);
    {
        let mut inner = engine.inner.lock();
        let backup = inner
            .session
            .as_mut()
            .unwrap()
            .legs
            .iter_mut()
            .find(|leg| leg.id == "backup")
            .unwrap();
        backup.source_mode.as_mut().unwrap().class = SourceModeClass::Retimed;
    }
    engine.rate_adapt_tick_at(changed);
    assert!(engine.inner.lock().intent.pending.is_none());
    engine.rate_adapt_tick_at(changed + Duration::from_millis(5_000));
    assert_eq!(
        engine.inner.lock().intent.pending.as_ref().unwrap().kind,
        TransitionKind::Adapt
    );
}

#[test]
fn an_inconsistent_mode_above_operator_limits_never_adapts() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let failover = fail_over(&engine);
    {
        let mut inner = engine.inner.lock();
        let backup = inner
            .session
            .as_mut()
            .unwrap()
            .legs
            .iter_mut()
            .find(|leg| leg.id == "backup")
            .unwrap();
        backup.source_mode.as_mut().unwrap().framerate = Framerate::F60;
    }
    engine.rate_adapt_tick_at(failover + Duration::from_secs(30));
    assert!(engine.inner.lock().intent.pending.is_none());
}

#[test]
fn composition_reports_the_real_policy_without_adapting() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let element = gstreamer::ElementFactory::make("identity")
        .build()
        .expect("element");
    let config = serde_json::from_value(serde_json::json!({
        "secondary_input_id": "backup", "layout": "pip-top-right"
    }))
    .expect("composition config");
    {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.mode = SessionMode::Composition;
        session.composition = Some(CompositionSession::new(element, "chosen".into(), config));
    }
    engine.rate_adapt_tick_at(Instant::now() + Duration::from_secs(30));
    let inner = engine.inner.lock();
    assert!(inner.intent.pending.is_none());
    assert_eq!(
        inner
            .session
            .as_ref()
            .unwrap()
            .active_encode()
            .capture
            .unwrap()
            .failover_rate_policy,
        FailoverRatePolicy::Adapt
    );
}

#[test]
fn failed_restores_stop_after_three_attempts_and_keep_the_backup() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let failover = fail_over(&engine);
    engine.rate_adapt_tick_at(failover + Duration::from_millis(ADAPT_DWELL_MS));
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    engine.set_bus(bus);
    for count in 1..=3 {
        {
            let mut inner = engine.inner.lock();
            inner.intent.pending = None;
            inner.intent.suspension = Some(Suspension {
                kind: TransitionKind::SafeHarbor,
                suspension_kind: SuspensionKind::RateAdapted,
                since_ms: 1,
            });
            inner.rate_adapt_restore_pending = true;
        }
        engine.rate_adapt_tick_at(Instant::now());
        let mut inner = engine.inner.lock();
        assert_eq!(inner.rate_adapt_attempts, count);
        assert_eq!(
            inner.intent.pending.take().unwrap().kind,
            TransitionKind::Adapt
        );
    }
    assert_eq!(std::iter::from_fn(|| rx.try_recv().ok()).count(), 1);
    let now = Instant::now();
    {
        let mut inner = engine.inner.lock();
        inner.intent.suspension = Some(Suspension {
            kind: TransitionKind::Adapt,
            suspension_kind: SuspensionKind::RateAdapted,
            since_ms: 1,
        });
        inner
            .session
            .as_mut()
            .unwrap()
            .rebind
            .as_mut()
            .unwrap()
            .committed_at
            .insert("chosen".into(), now);
    }
    engine.rate_adapt_tick_at(now + Duration::from_millis(3_000));
    assert!(engine.inner.lock().intent.pending.is_none());
}

/// One failed rate-adapted restore at `at`: the transaction fell back to the
/// backup, so the engine sits in a `SafeHarbor` with the restore armed.
fn fail_restore(engine: &Engine, at: Instant) {
    {
        let mut inner = engine.inner.lock();
        inner.intent.pending = None;
        inner.intent.suspension = Some(Suspension {
            kind: TransitionKind::SafeHarbor,
            suspension_kind: SuspensionKind::RateAdapted,
            since_ms: 1,
        });
        if inner.rate_adapt_projection.is_none() {
            inner.rate_adapt_projection = inner.intent.intended.clone();
        }
        inner.rate_adapt_restore_pending = true;
    }
    engine.rate_adapt_tick_at(at);
    engine.inner.lock().intent.pending = None;
}

/// Back on the adapted backup with the intended camera committed long ago,
/// so only the restore budget can hold the restore back.
fn adapted_and_stable(engine: &Engine, committed: Instant) {
    let mut inner = engine.inner.lock();
    inner.intent.suspension = Some(Suspension {
        kind: TransitionKind::Adapt,
        suspension_kind: SuspensionKind::RateAdapted,
        since_ms: 1,
    });
    inner
        .session
        .as_mut()
        .unwrap()
        .rebind
        .as_mut()
        .unwrap()
        .committed_at
        .insert("chosen".into(), committed);
}

fn restore_queued(engine: &Engine) -> bool {
    engine
        .inner
        .lock()
        .intent
        .pending
        .as_ref()
        .is_some_and(|request| request.kind == TransitionKind::Restore)
}

#[test]
fn restore_budget_refills_after_ten_minutes() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let start = Instant::now();
    for attempt in 0..3 {
        fail_restore(&engine, start + Duration::from_secs(attempt * 10));
    }
    let last_failure = start + Duration::from_secs(20);
    adapted_and_stable(&engine, start);
    engine.rate_adapt_tick_at(last_failure + Duration::from_secs(599));
    assert!(!restore_queued(&engine), "budget spent: no restore yet");

    engine.rate_adapt_tick_at(last_failure + Duration::from_secs(600));
    assert!(restore_queued(&engine), "one attempt refills after 10 min");
    assert_eq!(engine.inner.lock().rate_adapt_attempts, 2);

    // That attempt fails too: the next one waits another quiet period.
    let refill_failure = last_failure + Duration::from_secs(605);
    fail_restore(&engine, refill_failure);
    assert_eq!(engine.inner.lock().rate_adapt_attempts, 3);
    adapted_and_stable(&engine, start);
    engine.rate_adapt_tick_at(refill_failure + Duration::from_secs(60));
    assert!(!restore_queued(&engine));
    engine.rate_adapt_tick_at(refill_failure + Duration::from_secs(600));
    assert!(restore_queued(&engine));
}

/// Only a committed restore resets the budget (see
/// `internal_transition_tests`): a suspension cleared any other way, such as
/// by an input switch, leaves the failures counted.
#[test]
fn a_suspension_cleared_without_a_restore_keeps_the_spent_budget() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let start = Instant::now();
    for attempt in 0..3 {
        fail_restore(&engine, start + Duration::from_secs(attempt * 10));
    }
    engine.inner.lock().intent.suspension = None;
    engine.rate_adapt_tick_at(start + Duration::from_secs(30));
    {
        let inner = engine.inner.lock();
        assert_eq!(inner.rate_adapt_attempts, 3);
        assert!(inner.rate_adapt_last_failure.is_some());
    }
    adapted_and_stable(&engine, start);
    engine.rate_adapt_tick_at(start + Duration::from_secs(40));
    assert!(!restore_queued(&engine), "still spent");
    engine.rate_adapt_tick_at(start + Duration::from_secs(20 + 600));
    assert!(restore_queued(&engine), "and still refills");
}

/// Passthrough and composition suspension count their own resumes: a counter
/// they spent past the cap neither blocks a rate-adapted restore nor is
/// reported for one.
#[test]
fn other_suspensions_do_not_spend_the_restore_budget() {
    let engine = engine_with_backup(Some(FailoverRatePolicy::Adapt));
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    engine.set_bus(bus);
    engine.inner.lock().intent.resume_attempts = 4;
    let start = Instant::now();
    fail_restore(&engine, start);
    assert_eq!(std::iter::from_fn(|| rx.try_recv().ok()).count(), 0);
    {
        let inner = engine.inner.lock();
        assert_eq!(inner.rate_adapt_attempts, 1);
        assert_eq!(inner.intent.resume_attempts, 4);
        let suspension = inner.intent.suspension.expect("adapted");
        assert_eq!(inner.suspension_on_wire(suspension).resume_attempts, 1);
    }
    adapted_and_stable(&engine, start);
    engine.rate_adapt_tick_at(start + Duration::from_secs(10));
    assert!(restore_queued(&engine));
}
