//! Todo 11b — composition suspend/resume. A local equivalent of
//! `tests/internal_transition.rs`'s fake session-factory harness (that file's
//! own `streaming`/`Plan`/`GateTransport` helpers are private to its module,
//! so per the established precedent — `capture_failover.rs`'s own local
//! `streaming()` — this file reuses the shared engine primitives
//! (`SessionFactory`, `Session::fake_with_gate`, `set_test_session_factory`,
//! `request_internal_transition`, `internal_transition_tick`) rather than the
//! private glue around them).
//!
//! Most tests here drive `Engine::composition_suspend_tick` directly against
//! hand-shaped `Inner`/`Session` state: the tick's whole contract is "snapshot
//! under `inner`, decide, queue `pending`", so that queued decision — and, for
//! the standby/rejoin tests, the real `build_session_with_origin`/
//! `capture_rebind_tick` outcome it feeds into — is what each test proves,
//! without the cost and flakiness of a full real-GStreamer PLAYING cycle.

use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_core::config::{AudioBackend, Config};
use cerastream_core::sources::{CapsEntry, DeviceRegistry, DiscoveredDevice, NullSink};
use cerastream_hal::HardwareKind;
use cerastream_ipc::error::ProcessErrorCode;
use cerastream_ipc::events::{Event, SuspensionKind, TransitionKind};
use cerastream_ipc::messages::{CompositionConfig, CompositionLayout, StartParams, StreamState};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};

use super::capture_rebind::CaptureRebindCtx;
use super::capture_resilience::StartOrigin;
use super::composition::CompositionSession;
use super::composition_suspend::{MAX_RESUME_ATTEMPTS, RESUME_STABLE_DWELL_MS};
use super::intent::Suspension;
use super::{Engine, Session, SessionMode, STANDBY_LEG_ID};

struct StubTransport;

impl Transport for StubTransport {
    fn start(&self, _config: &TransportConfig) -> Result<(), TransportError> {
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

fn composition_params(primary: &str, secondary: &str) -> StartParams {
    let mut params: StartParams = serde_json::from_value(serde_json::json!({
        "pipeline": "auto",
        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
        "bitrate": {"min_bitrate": 500, "max_bitrate": 6000},
        "video_passthrough": "off", "audio": {"mode": "none"}
    }))
    .expect("valid params");
    params.input_id = Some(primary.to_string());
    params.composition = Some(CompositionConfig {
        rect: None,
        secondary_input_id: secondary.to_string(),
        layout: CompositionLayout::PipTopRight,
        alpha: None,
    });
    params
}

/// A fake composition session: `mode = Composition`, a stand-in compositor
/// element, marked down `since`. Mirrors `capture_resilience_
/// tests::make_composition`'s shape, built on the shared `Session::fake` seam.
fn composition_session(primary: &str, secondary: &str, down_since: Instant) -> Session {
    gstreamer::init().expect("GStreamer initializes");
    let mut session = Session::fake(Arc::new(StubTransport));
    session.mode = SessionMode::Composition;
    let compositor = gstreamer::ElementFactory::make("identity")
        .build()
        .expect("identity stands in for the compositor element");
    let mut composition = CompositionSession::new(
        compositor,
        primary.to_string(),
        CompositionConfig {
            rect: None,
            secondary_input_id: secondary.to_string(),
            layout: CompositionLayout::PipTopRight,
            alpha: None,
        },
    );
    composition.mark_down_since(down_since);
    session.composition = Some(composition);
    session
}

/// An ordinary (post-suspend) session on the secondary: `mode = Transcode`, with
/// the primary's rebind `committed_at` entry set to `committed`, if any — the
/// signal `composition_suspend`'s resume check waits for.
fn suspended_session(primary: &str, committed: Option<Instant>) -> Session {
    gstreamer::init().expect("GStreamer initializes");
    let mut session = Session::fake(Arc::new(StubTransport));
    session.mode = SessionMode::Transcode;
    let mut ctx = CaptureRebindCtx::fake_degraded_selected("unused");
    ctx.remember(&DiscoveredDevice::video("BRIO", "secondary-cam"));
    if let Some(committed) = committed {
        ctx.committed_at.insert(primary.to_string(), committed);
    }
    session.rebind = Some(ctx);
    session
}

fn engine_with(state: StreamState, intended: StartParams, session: Session) -> Engine {
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let mut inner = engine.inner.lock();
    inner.intent.on_operator_start(intended);
    inner.state = state;
    inner.session = Some(session);
    drop(inner);
    engine
}

fn pending_kind(engine: &Engine) -> Option<TransitionKind> {
    engine.inner.lock().intent.pending.as_ref().map(|p| p.kind)
}

/// `Instant::now()` minus `ms` milliseconds, checked (clippy's
/// `unchecked_time_subtraction`) — every test fixture below wants "this
/// happened `ms` ago", never a value close enough to `Instant`'s own epoch to
/// underflow.
fn ago(ms: u64) -> Instant {
    Instant::now()
        .checked_sub(Duration::from_millis(ms))
        .expect("test clock has more than a few seconds of headroom")
}

#[test]
fn a_primary_absent_past_the_grace_suspends_to_the_secondary() {
    let (primary, secondary) = ("primary-cam", "secondary-cam");
    let down_since = ago(2_100);
    let engine = engine_with(
        StreamState::Streaming,
        composition_params(primary, secondary),
        composition_session(primary, secondary, down_since),
    );

    engine.composition_suspend_tick();

    let mut inner = engine.inner.lock();
    let pending = inner
        .intent
        .take_pending()
        .expect("grace elapsed, a Suspend request must be queued");
    assert_eq!(pending.kind, TransitionKind::Suspend);
    assert_eq!(pending.projection.input_id.as_deref(), Some(secondary));
    assert!(
        pending.projection.composition.is_none(),
        "the projection must drop composition for the secondary-only stream"
    );
}

#[test]
fn a_primary_back_and_stable_resumes_composition() {
    let (primary, secondary) = ("primary-cam", "secondary-cam");
    let committed = ago(RESUME_STABLE_DWELL_MS + 500);
    let engine = engine_with(
        StreamState::Streaming,
        composition_params(primary, secondary),
        suspended_session(primary, Some(committed)),
    );
    engine.inner.lock().intent.suspension = Some(Suspension {
        kind: TransitionKind::Suspend,
        suspension_kind: SuspensionKind::CompositionPrimaryAbsent,
        since_ms: 1,
    });

    engine.composition_suspend_tick();

    let mut inner = engine.inner.lock();
    let pending = inner
        .intent
        .take_pending()
        .expect("a stable primary must queue a Resume request");
    assert_eq!(pending.kind, TransitionKind::Resume);
    assert!(
        pending.projection.composition.is_some(),
        "Resume's projection is the full operator intent, composition included"
    );
}

#[test]
fn a_primary_flapping_inside_the_dwell_does_not_resume() {
    let (primary, secondary) = ("primary-cam", "secondary-cam");
    // Committed just now — well short of the 3 s stable-dwell bar.
    let committed = ago(500);
    let engine = engine_with(
        StreamState::Streaming,
        composition_params(primary, secondary),
        suspended_session(primary, Some(committed)),
    );
    engine.inner.lock().intent.suspension = Some(Suspension {
        kind: TransitionKind::Suspend,
        suspension_kind: SuspensionKind::CompositionPrimaryAbsent,
        since_ms: 1,
    });

    engine.composition_suspend_tick();

    assert_eq!(
        pending_kind(&engine),
        None,
        "an unstable primary must not queue a resume"
    );
}

/// The composition starts with both cameras or not at all. The other one may be out, or
/// back under another number, where the composition does not find it.
#[test]
fn a_resume_waits_for_the_other_camera_too() {
    let (primary, secondary) = ("primary-cam", "secondary-cam");
    for renumbered in [false, true] {
        let mut session = suspended_session(primary, Some(ago(RESUME_STABLE_DWELL_MS + 500)));
        if renumbered {
            session.rebind.as_mut().unwrap().cameras.clear();
        } else {
            session.degraded_inputs.push(secondary.to_string());
        }
        let params = composition_params(primary, secondary);
        let engine = engine_with(StreamState::Streaming, params, session);
        engine.inner.lock().intent.suspension = Some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::CompositionPrimaryAbsent,
            since_ms: 1,
        });

        engine.composition_suspend_tick();

        assert_eq!(pending_kind(&engine), None, "renumbered: {renumbered}");
    }
}

#[test]
fn three_failed_resumes_stay_suspended_with_one_notice() {
    let (primary, secondary) = ("primary-cam", "secondary-cam");
    let engine = engine_with(
        StreamState::Streaming,
        composition_params(primary, secondary),
        suspended_session(primary, None),
    );
    let bus = EventBus::new();
    let mut rx = bus.subscribe();
    engine.set_bus(bus);

    for attempt in 1..=MAX_RESUME_ATTEMPTS {
        {
            let mut inner = engine.inner.lock();
            inner.intent.pending = None;
            inner.intent.suspension = Some(Suspension {
                kind: TransitionKind::SafeHarbor,
                suspension_kind: SuspensionKind::CompositionPrimaryAbsent,
                since_ms: 1,
            });
        }
        engine.composition_suspend_tick();
        assert_eq!(
            engine.inner.lock().intent.resume_attempts,
            attempt,
            "each observed failure increments the counter exactly once"
        );
        assert_eq!(
            pending_kind(&engine),
            Some(TransitionKind::Suspend),
            "every failure re-requests the secondary-only stream"
        );
    }

    let mut notices = Vec::new();
    while let Ok(envelope) = rx.try_recv() {
        notices.push(envelope.params.clone());
    }
    let failure_notice_count = notices
        .iter()
        .filter(|event| {
            matches!(
                event,
                Event::Error { code: ProcessErrorCode::CaptureVideoError, reason: Some(r), .. }
                    if r == "composition resume failed; streaming the secondary camera"
            )
        })
        .count();
    assert_eq!(
        failure_notice_count, 1,
        "exactly one notice across all three failures, got: {notices:?}"
    );
}

#[test]
fn both_composition_cameras_lost_suspends_into_standby() {
    let (primary, secondary) = ("primary-cam", "secondary-cam");
    let down_since = ago(2_100);
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    {
        let mut inner = engine.inner.lock();
        inner
            .intent
            .on_operator_start(composition_params(primary, secondary));
        inner.state = StreamState::Streaming;
        inner.session = Some(composition_session(primary, secondary, down_since));
    }
    // Neither camera is present in the registry.
    *engine.device_registry.lock().expect("registry") =
        DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));

    engine.composition_suspend_tick();
    let projection = {
        let mut inner = engine.inner.lock();
        inner
            .intent
            .take_pending()
            .expect("Suspend was queued")
            .projection
    };
    assert_eq!(projection.input_id.as_deref(), Some(secondary));

    // The same internal-start admission todo 10 proved: zero playable cameras
    // is not special-cased here, it lands on standby by itself.
    let session = engine
        .build_session_with_origin(&projection, AudioBackend::Alsa, StartOrigin::Internal)
        .expect("an internal start with no playable camera streams standby");
    assert_eq!(session.active, STANDBY_LEG_ID);
}

#[test]
fn the_secondary_returning_first_streams_it_while_suspended() {
    // Given the same secondary-only Suspend projection as the standby case,
    // but the secondary IS present (only the primary that triggered the
    // suspend stays absent),
    gstreamer::init().expect("GStreamer initializes");
    let secondary = "secondary-cam";
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    engine.set_test_leg_realizer(Arc::new(move |pipeline, switch, id, index| {
        super::capture_resilience_tests::realize_fake_playable(pipeline, switch, id, index)
            .map(Some)
    }));
    let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    let now = Instant::now();
    registry.observe_added(
        DiscoveredDevice::video("BRIO", secondary).with_caps_entries(vec![CapsEntry::new(
            "image/jpeg",
        )
        .dims(1920, 1080)
        .framerate("30/1")]),
        now,
    );
    registry.flush(now);
    *engine.device_registry.lock().expect("registry") = registry;
    let mut projection = composition_params("primary-cam", secondary);
    projection.composition = None;
    projection.input_id = Some(secondary.to_string());
    projection.pipeline = "auto".to_string();

    // When the suspended session is built (the same internal-start path the
    // executed Suspend transition drives),
    let session = engine
        .build_session_with_origin(&projection, AudioBackend::Alsa, StartOrigin::Internal)
        .expect("the secondary is present, this must build cleanly");

    // Then it streams the secondary immediately rather than parking on
    // standby — suspension is never an all-or-nothing fallback while one real
    // camera is actually available.
    assert_ne!(session.active, STANDBY_LEG_ID);
    assert_eq!(session.active, secondary);
}

#[test]
fn an_operator_switch_during_suspension_cancels_resume() {
    let (primary, secondary) = ("primary-cam", "secondary-cam");
    let committed = ago(RESUME_STABLE_DWELL_MS + 500);
    let engine = engine_with(
        StreamState::Streaming,
        composition_params(primary, secondary),
        suspended_session(primary, Some(committed)),
    );
    {
        let mut inner = engine.inner.lock();
        inner.intent.suspension = Some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::CompositionPrimaryAbsent,
            since_ms: 1,
        });
        // The operator switches to a third camera mid-suspension.
        inner.intent.on_switch_input("third-cam");
    }

    engine.composition_suspend_tick();

    let inner = engine.inner.lock();
    assert!(
        inner.intent.pending.is_none(),
        "the operator's switch must cancel any queued or future resume"
    );
    assert!(
        inner.intent.suspension.is_none(),
        "on_switch_input already clears the suspension outright"
    );
    assert!(
        inner
            .intent
            .intended
            .as_ref()
            .expect("intent")
            .composition
            .is_none(),
        "the switch drops composition from intent too, so this episode cannot resume"
    );
}

/// Regression guard for the counter helper used by every test above.
#[test]
fn resume_stable_dwell_matches_the_documented_recovery_lanes_constant() {
    assert_eq!(
        RESUME_STABLE_DWELL_MS,
        super::capture_resilience::recovery_lanes::REPROMOTE_DWELL_MS
    );
}
