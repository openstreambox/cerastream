//! Todo 9 (device-quality wave 3) — the `change-config` transaction FSM.
//!
//! Every path through the state machine is exercised here against a fake session
//! factory, so the hard cases (a PLAYING-but-frozen pipeline, no known-good, a
//! rollback that also fails, a teardown that overruns) are deterministic and
//! hardware-free. The gate is driven by pre-recording frames on a `FrameLiveness`
//! the test owns: two frames ⇒ the session proves itself, zero ⇒ it is frozen.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_core::config::Config;
use cerastream_core::liveness::FrameLiveness;
use cerastream_hal::HardwareKind;
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::{Event, EventEnvelope};
use cerastream_ipc::messages::{
    BalancerAlgorithm, BitrateConfig as IpcBitrate, ChangeConfigParams, ConfigChangePhase,
    SrtConfig, StartParams, StreamState, VideoCodec as WireVideoCodec, REASON_TEARDOWN_TIMEOUT,
};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};

use super::change_policy::{
    merge_delta, ChangeDeadlines, GateSample, KnownGood, GATE_MIN_FRAMES, MAX_START_ATTEMPTS,
    MAX_TEARDOWNS, REASON_GATE_TIMEOUT, REASON_NO_KNOWN_GOOD,
};
use super::{Engine, Session, SessionFactory, CHANGE_CONFIG_WORST_CASE_BOUND_MS, GOP_PROBE_MAX};

// ===================== pure policy =====================

#[path = "config_change/capture_defaults.rs"]
mod capture_defaults;
#[path = "config_change/live_settings.rs"]
mod live_settings;
#[path = "config_change/unreachable_receiver.rs"]
mod unreachable_receiver;

#[test]
fn composition_null_clears_only_composition_while_omission_preserves_it() {
    let base: StartParams = serde_json::from_value(serde_json::json!({
        "pipeline": "hdmi",
        "srt": {"host":"127.0.0.1", "port":9000, "latency_ms":2000},
        "bitrate": {"min_bitrate":4500, "max_bitrate":4500},
        "composition": {"secondary_input_id":"camera-b", "layout":"pip-top-right"}
    }))
    .unwrap();
    assert!(base.composition.is_some());
    let clear: ChangeConfigParams = serde_json::from_str(r#"{"composition":null}"#).unwrap();
    let merged = merge_delta(&base, &clear);
    assert!(merged.composition.is_none());
    let mut expected = base.clone();
    expected.composition = None;
    assert_eq!(merged, expected);
    assert_eq!(merge_delta(&base, &ChangeConfigParams::default()), base);
}

/// The DECLARED WORST-CASE TRANSACTION BOUND. CeraUI's orchestrator (todo 12)
/// sizes its own deadline from this number, so it is a published contract: this
/// test is what makes changing a phase deadline a deliberate, visible act.
#[test]
fn declared_worst_case_transaction_bound_is_65_000_ms() {
    let d = ChangeDeadlines::PRODUCTION;
    assert_eq!(d.teardown_ms, 5_000);
    assert_eq!(d.build_ms, 8_000);
    assert_eq!(d.connect_ms, 8_000);
    assert_eq!(d.play_ms, 6_000);
    assert_eq!(d.gate_ms, 3_000);
    assert_eq!(d.start_bound_ms(), 25_000, "build+connect+play+gate");
    assert_eq!(d.attempt_bound_ms(), 30_000, "one teardown + one start");
    // THREE teardowns, not two: the live session, the failed replacement, and the
    // failed rollback session each need an ordered unwind, so the intuitive
    // `attempt * 2` under-declares the bound by a whole teardown.
    assert_eq!(MAX_TEARDOWNS, 3);
    assert_eq!(MAX_START_ATTEMPTS, 2);
    assert_eq!(
        d.worst_case_bound_ms(),
        3 * 5_000 + 2 * 25_000,
        "3 teardowns + 2 start attempts",
    );
    assert_eq!(
        d.worst_case_bound_ms(),
        65_000,
        "the DECLARED bound todo 12's orchestrator sizes its own timeout from",
    );
    assert_eq!(
        CHANGE_CONFIG_WORST_CASE_BOUND_MS, 65_000,
        "the exported constant CeraUI reads must equal the computed bound",
    );
}

/// The bound above is honest only if the transaction really cannot run more
/// teardowns or starts than the model claims. Drive the LONGEST path — a failing
/// change whose rollback also fails — and count both for real.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_longest_path_runs_exactly_the_teardowns_and_starts_the_bound_assumes() {
    let Some((engine, counts, _rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan::frozen(),
        SessionPlan::frozen(),
    ])
    .await
    else {
        eprintln!("SKIP longest_path_teardown_and_start_count: gstreamer init failed");
        return;
    };
    engine.known_good_tick();
    let teardowns_before = counts.teardowns.load(Ordering::SeqCst);

    let result = engine.change_config(delta_720p()).await.expect("ran");

    assert_eq!(result.phase, ConfigChangePhase::RollbackFailed);
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst) - 1,
        usize::try_from(MAX_START_ATTEMPTS).unwrap(),
        "the transaction ran more start attempts than the bound assumes",
    );
    assert_eq!(
        counts.teardowns.load(Ordering::SeqCst) - teardowns_before,
        usize::try_from(MAX_TEARDOWNS).unwrap(),
        "the transaction ran more teardowns than the bound assumes",
    );
}

/// The three phases with no timer of their own are only bounded because the
/// mechanism underneath them is. If one of those budgets ever shrinks past its
/// declared deadline the bound silently stops holding — so assert the domination.
#[test]
fn production_deadlines_dominate_their_mechanisms() {
    use crate::engine::audio::PIPEWIRE_BRIDGE_OPEN_TIMEOUT;
    use crate::engine::mic_routes::{CaptureRelease, BUDGET, RELEASE_WAIT, VERIFIED_PROBE_MAX};

    let d = ChangeDeadlines::PRODUCTION;
    assert!(
        d.build_ms >= GOP_PROBE_MAX.as_millis() as u64,
        "build deadline must dominate the GOP preflight probe",
    );
    let after_gop = std::time::Instant::now();
    let end = after_gop + d.build().saturating_sub(GOP_PROBE_MAX);
    let audio = CaptureRelease::building(end, None);
    // Four mixed inputs can each run preflight, reopen READY independently,
    // move the bridge to PLAYING, wait for first delivery, and need NULL.
    let offered =
        4 * (VERIFIED_PROBE_MAX + BUDGET + 2 * PIPEWIRE_BRIDGE_OPEN_TIMEOUT + 2 * RELEASE_WAIT);
    assert!(
        audio.deadline(offered) <= end,
        "serial guarded audio waits must fit after GOP preflight"
    );
    assert!(
        d.connect_ms >= 6_000,
        "connect deadline must dominate SRTLA_FEED_CONNECT_TIMEOUT_MS",
    );
    assert!(
        d.play_ms >= 5_000,
        "play deadline must dominate the PLAYING state wait in the start path",
    );
    assert!(
        d.gate_ms >= cerastream_core::liveness::DEFAULT_STALL_MS,
        "gate window must be at least the engine's own frames-advancing window",
    );
}

/// PLAYING alone is NOT success — the whole point of the outcome gate.
#[test]
fn gate_requires_playing_and_advancing_frames_not_playing_alone() {
    let frozen = GateSample {
        playing: true,
        frames: 0,
        egress_frames: 0,
        links_down: false,
    };
    assert!(!frozen.satisfied(), "PLAYING with no frames is NOT applied");
    assert!(!frozen.frames_leg());

    let one_frame = GateSample {
        frames: GATE_MIN_FRAMES - 1,
        egress_frames: GATE_MIN_FRAMES - 1,
        ..frozen
    };
    assert!(
        !one_frame.satisfied(),
        "a single buffer can be a state-change flush artefact",
    );

    let advancing = GateSample {
        frames: GATE_MIN_FRAMES,
        egress_frames: GATE_MIN_FRAMES,
        ..frozen
    };
    assert!(advancing.satisfied());

    let not_playing = GateSample {
        playing: false,
        ..advancing
    };
    assert!(
        !not_playing.satisfied(),
        "frames without PLAYING is not success"
    );
}

/// A link outage is not a config fault: with the links down there is no connected
/// transport, so the egress leg does not apply and must not force a rollback.
#[test]
fn egress_leg_is_waived_only_when_no_transport_is_connected() {
    let links_up_advancing = GateSample {
        playing: true,
        frames: GATE_MIN_FRAMES,
        egress_frames: GATE_MIN_FRAMES,
        links_down: false,
    };
    assert!(
        links_up_advancing.egress_leg(),
        "delivered chunks with the links up satisfy the egress leg",
    );

    let links_down_frozen = GateSample {
        playing: true,
        frames: 0,
        egress_frames: 0,
        links_down: true,
    };
    assert!(
        links_down_frozen.egress_leg(),
        "no connected transport ⇒ the egress requirement does not apply",
    );
    assert!(
        !links_down_frozen.satisfied(),
        "but the frame leg still has to pass on its own",
    );
}

/// The finding, at the pure gate: a replacement graph that is PRODUCING normally
/// while every egress link is down can never reach a second successful send. With
/// one fused counter it therefore failed the frame leg too, and a healthy capture
/// configuration was rolled back for a link outage the gate explicitly waives.
#[test]
fn a_producing_session_with_every_link_down_satisfies_the_gate() {
    let producing_offline = GateSample {
        playing: true,
        frames: GATE_MIN_FRAMES,
        egress_frames: 0,
        links_down: true,
    };
    assert!(producing_offline.frames_leg(), "the graph IS producing");
    assert!(
        producing_offline.satisfied(),
        "a link outage is not a bad capture configuration",
    );

    let same_but_links_up = GateSample {
        links_down: false,
        ..producing_offline
    };
    assert!(
        !same_but_links_up.satisfied(),
        "with a connected transport, producing without delivering is NOT success",
    );
}

/// The delta must be able to change the INPUT DEVICE — todo 12 rides source
/// changes through this same transaction rather than through `switch-input`.
#[test]
fn merge_delta_overrides_only_present_fields_including_input_id() {
    let mut base = start_params();
    base.resolution = Some("1920x1080".to_string());
    base.framerate = Some(30.0);
    base.input_id = Some("video0".to_string());

    let merged = merge_delta(
        &base,
        &ChangeConfigParams {
            resolution: Some("3840x2160".to_string()),
            input_id: Some(Some("video1".to_string())),
            ..Default::default()
        },
    );
    assert_eq!(merged.resolution.as_deref(), Some("3840x2160"));
    assert_eq!(merged.input_id.as_deref(), Some("video1"));
    assert_eq!(
        merged.framerate,
        Some(30.0),
        "absent field keeps the live value"
    );
    assert_eq!(merged.pipeline, base.pipeline);

    let untouched = merge_delta(&base, &ChangeConfigParams::default());
    assert_eq!(untouched, base, "an empty delta changes nothing");

    let recodec = merge_delta(
        &base,
        &ChangeConfigParams {
            codec: Some(WireVideoCodec::H265),
            pipeline: Some("other_profile".to_string()),
            ..Default::default()
        },
    );
    assert_eq!(recodec.codec, Some(WireVideoCodec::H265));
    assert_eq!(recodec.pipeline, "other_profile");
}

/// A committed session is a CANDIDATE, not a rollback target, until it proves
/// itself. Promoting on commit is exactly the "blind rollback" the design forbids.
#[test]
fn known_good_promotes_only_a_candidate_that_proved_itself() {
    let mut good = KnownGood::default();
    assert!(good.confirmed().is_none());
    assert!(!good.has_candidate());

    good.propose(start_params(), None);
    assert!(good.has_candidate());
    assert!(
        good.confirmed().is_none(),
        "a freshly committed session is NOT yet a rollback target",
    );

    good.confirm_candidate();
    assert!(!good.has_candidate());
    assert!(good.confirmed().is_some());

    good.propose(start_params(), None);
    good.forget_candidate();
    good.confirm_candidate();
    assert!(
        good.confirmed().is_some(),
        "a forgotten candidate must not clear the previously proven config",
    );
}

// ===================== harness =====================

#[path = "session_retirement.rs"]
mod session_retirement;

/// What one harness observed the engine do. Per-harness rather than global so the
/// counts stay correct under plain `cargo test`, where every test in this file
/// shares one process and runs in parallel.
///
/// `Session::teardown` closes the transport exactly once, so counting `stop()`
/// counts ordered unwinds — which is what makes the declared worst-case bound
/// checkable against real behaviour and not merely against its own arithmetic.
#[derive(Default)]
struct Counts {
    sessions: AtomicUsize,
    teardowns: AtomicUsize,
}

/// A transport whose `stop()` can be made to hang, so a teardown-deadline overrun
/// is reproducible without a real GStreamer pipeline that refuses to go NULL.
struct GateTransport {
    stop_delay: Duration,
    connect_fails: bool,
    counts: Arc<Counts>,
}

impl Transport for GateTransport {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        if self.connect_fails {
            return Err(TransportError::Connect(-1));
        }
        Ok(())
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        Ok(payload.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Err(TransportError::NotConnected)
    }
    fn stop(&self) {
        self.counts.teardowns.fetch_add(1, Ordering::SeqCst);
        if !self.stop_delay.is_zero() {
            std::thread::sleep(self.stop_delay);
        }
    }
}

/// How the Nth session the factory hands out should behave.
#[derive(Clone, Copy)]
struct SessionPlan {
    /// Frames the session records. `>= GATE_MIN_FRAMES` satisfies the gate; `0` is
    /// the PLAYING-but-frozen case.
    frames: u64,
    /// Zero pre-records the frames, so the gate passes on its first poll; non-zero
    /// records them that much later, holding the transaction inside its gate window
    /// so a test can land a concurrent call there deterministically.
    frames_delay: Duration,
    /// Make `transport.start()` fail, so the session never reaches the gate.
    connect_fails: bool,
    /// Make `Session::teardown` block inside `transport.stop()`.
    stop_delay: Duration,
    /// Every egress link is down for this session: it PRODUCES `frames` normally
    /// but delivers none of them, so the ADR-0009 egress-liveness counter never
    /// advances. The case a single fused counter could not express.
    links_down: bool,
}

impl SessionPlan {
    const fn healthy() -> Self {
        Self {
            frames: GATE_MIN_FRAMES,
            frames_delay: Duration::ZERO,
            connect_fails: false,
            stop_delay: Duration::ZERO,
            links_down: false,
        }
    }
    const fn produces_with_every_link_down() -> Self {
        Self {
            links_down: true,
            ..Self::healthy()
        }
    }
    const fn frozen() -> Self {
        Self {
            frames: 0,
            ..Self::healthy()
        }
    }
    const fn hangs_on_teardown(delay: Duration) -> Self {
        Self {
            stop_delay: delay,
            ..Self::healthy()
        }
    }
    const fn proves_itself_slowly(delay: Duration) -> Self {
        Self {
            frames_delay: delay,
            ..Self::healthy()
        }
    }
}

/// Hands out one session per `start`, following `plans` in order and repeating the
/// last entry. `Counts::sessions` records how many were built — the load-bearing
/// assertion for "no second session was spawned".
fn planned_factory(plans: Vec<SessionPlan>) -> (Arc<SessionFactory>, Arc<Counts>) {
    let counts = Arc::new(Counts::default());
    let seen = Arc::clone(&counts);
    let factory: Arc<SessionFactory> = Arc::new(move || {
        let n = seen.sessions.fetch_add(1, Ordering::SeqCst);
        let plan = *plans.get(n).or_else(|| plans.last()).expect("plan present");
        let transport: Arc<dyn Transport> = Arc::new(GateTransport {
            stop_delay: plan.stop_delay,
            connect_fails: plan.connect_fails,
            counts: Arc::clone(&seen),
        });
        let liveness = Arc::new(FrameLiveness::new(0, 0));
        let produced = Arc::new(AtomicU64::new(0));
        let record = {
            let liveness = Arc::clone(&liveness);
            let produced = Arc::clone(&produced);
            move || {
                for tick in 0..plan.frames {
                    produced.fetch_add(1, Ordering::SeqCst);
                    // A chunk that never left records production but no egress
                    // liveness — exactly what the appsink and the worker each see.
                    if !plan.links_down {
                        liveness.record(tick);
                    }
                }
            }
        };
        if plan.frames_delay.is_zero() {
            record();
        } else {
            std::thread::spawn(move || {
                std::thread::sleep(plan.frames_delay);
                record();
            });
        }
        let session = Session::fake_with_gate(transport, produced, liveness);
        if plan.links_down {
            session.reconnect_request.store(true, Ordering::SeqCst);
        }
        Ok(session)
    });
    (factory, counts)
}

fn start_params() -> StartParams {
    StartParams {
        pipeline: "generic_test_pattern".to_string(),
        srt: SrtConfig {
            host: "127.0.0.1".to_string(),
            port: 9000,
            streamid: None,
            latency_ms: 200,
            latency_max_ms: None,
            reduced_packet_size: None,
            fec: None,
            receiver_supports_fec: false,
        },
        bitrate: IpcBitrate {
            min_bitrate: 500,
            max_bitrate: 6000,
            balancer: BalancerAlgorithm::Adaptive,
        },
        input_id: None,
        codec: None,
        resolution: None,
        framerate: None,
        audio: None,
        video_passthrough: None,
        input_mode: None,
        composition: None,
        failover_rate_policy: None,
    }
}

fn delta_720p() -> ChangeConfigParams {
    ChangeConfigParams {
        resolution: Some("1280x720".to_string()),
        ..Default::default()
    }
}

#[test]
fn failover_policy_delta_preserves_absence_and_overrides_explicit_selection() {
    use cerastream_ipc::events::FailoverRatePolicy;

    let mut base = start_params();
    base.failover_rate_policy = Some(FailoverRatePolicy::Retime);
    assert_eq!(
        merge_delta(&base, &ChangeConfigParams::default()).failover_rate_policy,
        Some(FailoverRatePolicy::Retime)
    );
    let delta = ChangeConfigParams {
        failover_rate_policy: Some(FailoverRatePolicy::Adapt),
        ..Default::default()
    };
    assert_eq!(
        merge_delta(&base, &delta).failover_rate_policy,
        Some(FailoverRatePolicy::Adapt)
    );
}

/// Deadlines small enough that the FSM runs in milliseconds. Only `teardown` and
/// `gate` are timer-enforced, so only those two matter for test wall time — and
/// `teardown_ms` must still DOMINATE its mechanism exactly as production's does:
/// the bus reader polls with a 200 ms `timed_pop`, so its join can take that long
/// after the stop flag goes up. A teardown deadline under 200 ms would make every
/// healthy rebuild race a spurious `teardown_timeout`.
const fn fast_deadlines() -> ChangeDeadlines {
    ChangeDeadlines {
        teardown_ms: 800,
        build_ms: 150,
        connect_ms: 150,
        play_ms: 150,
        gate_ms: 200,
    }
}

/// Wait until the factory has handed out `n` sessions, so a test can act at an
/// exact point of the transaction rather than at a guessed sleep.
async fn await_session(counts: &Counts, n: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while counts.sessions.load(Ordering::SeqCst) < n {
        assert!(
            tokio::time::Instant::now() < deadline,
            "session {n} was never built",
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

type PhaseLog = Vec<(String, ConfigChangePhase, Option<String>)>;
type EventRx = tokio::sync::broadcast::Receiver<Arc<EventEnvelope>>;

/// An engine already streaming a proven config, with a bus the test drains.
async fn streaming_engine(plans: Vec<SessionPlan>) -> Option<(Arc<Engine>, Arc<Counts>, EventRx)> {
    if gstreamer::init().is_err() {
        return None;
    }
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let bus = EventBus::new();
    let rx = bus.subscribe();
    engine.set_bus(bus);
    engine.set_change_deadlines(fast_deadlines());
    let (factory, counts) = planned_factory(plans);
    engine.set_test_session_factory(factory);
    engine
        .start(start_params())
        .await
        .expect("the first start commits a session");
    Some((engine, counts, rx))
}

/// Every `config-change` event seen so far, in publish order.
fn drain_phases(rx: &mut EventRx) -> PhaseLog {
    let mut seen = Vec::new();
    while let Ok(envelope) = rx.try_recv() {
        if let Event::ConfigChange {
            attempt_id,
            phase,
            reason,
            ..
        } = &envelope.params
        {
            seen.push((attempt_id.clone(), *phase, reason.clone()));
        }
    }
    seen
}

// ===================== FSM table =====================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composition_disable_replaces_the_session_through_the_outcome_gate() {
    let (engine, counts, mut rx) = streaming_engine(vec![SessionPlan::healthy(); 2])
        .await
        .expect("GStreamer test engine");
    let composition = serde_json::from_value(serde_json::json!({
        "secondary_input_id": "camera-b", "layout": "pip-top-right"
    }))
    .unwrap();
    {
        let mut inner = engine.inner.lock();
        inner.current_params.as_mut().unwrap().composition = Some(composition);
        inner.session.as_mut().unwrap().mode = super::SessionMode::Composition;
    }
    let delta = serde_json::from_str(r#"{"composition":null}"#).unwrap();
    let result = engine
        .change_config(delta)
        .await
        .expect("disable transaction");
    assert_eq!(result.phase, ConfigChangePhase::Applied);
    assert_eq!(counts.sessions.load(Ordering::SeqCst), 2);
    assert!(counts.teardowns.load(Ordering::SeqCst) >= 1);
    {
        let inner = engine.inner.lock();
        assert!(inner.current_params.as_ref().unwrap().composition.is_none());
        assert_eq!(
            inner.session.as_ref().unwrap().mode,
            super::SessionMode::Transcode
        );
    }
    assert_eq!(
        drain_phases(&mut rx)
            .into_iter()
            .map(|(_, phase, _)| phase)
            .collect::<Vec<_>>(),
        [ConfigChangePhase::Applying, ConfigChangePhase::Applied]
    );
    engine.stop(None).await.expect("cleanup");
}

/// HAPPY PATH: the new config proves itself ⇒ `applied`, and it BECOMES the new
/// known-good (so the next change has something honest to fall back to).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_that_proves_itself_is_applied_and_becomes_known_good() {
    let Some((engine, counts, mut rx)) = streaming_engine(vec![SessionPlan::healthy(); 2]).await
    else {
        eprintln!("SKIP change_that_proves_itself_is_applied: gstreamer init failed");
        return;
    };
    engine.known_good_tick();

    let result = engine
        .change_config(delta_720p())
        .await
        .expect("a realizable change runs the transaction");

    assert_eq!(result.phase, ConfigChangePhase::Applied);
    assert_eq!(result.state, StreamState::Streaming);
    assert_eq!(result.reason, None);
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst),
        2,
        "one rebuild, no rollback"
    );
    assert_eq!(
        engine
            .known_good_confirmed()
            .and_then(|p| p.resolution)
            .as_deref(),
        Some("1280x720"),
        "an applied config replaces the rollback target",
    );

    let phases = drain_phases(&mut rx);
    let ids: Vec<_> = phases.iter().map(|(id, ..)| id.clone()).collect();
    assert_eq!(
        phases.iter().map(|(_, p, _)| *p).collect::<Vec<_>>(),
        vec![ConfigChangePhase::Applying, ConfigChangePhase::Applied],
    );
    assert!(
        ids.iter().all(|id| *id == result.attempt_id),
        "every phase echoes the attempt_id the RPC result carries: {ids:?}",
    );
    engine.stop(None).await.expect("stop ok");
}

/// THE OUTAGE CASE: the replacement is producing normally, but the operator's
/// links went down before it started, so no chunk is ever delivered. That is a
/// transport condition, not a bad capture configuration, and the gate documents
/// the egress leg as waived exactly here — yet with production and egress fused
/// into one counter it also failed the FRAME leg, timed out, and rolled a healthy
/// config back for a reason that had nothing to do with the config.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacement_producing_with_every_link_down_is_applied_not_rolled_back() {
    let Some((engine, counts, mut rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan::produces_with_every_link_down(),
    ])
    .await
    else {
        eprintln!("SKIP a_replacement_producing_with_every_link_down: gstreamer init failed");
        return;
    };
    engine.known_good_tick();

    let result = engine
        .change_config(delta_720p())
        .await
        .expect("a realizable change runs the transaction");

    assert_eq!(
        result.phase,
        ConfigChangePhase::Applied,
        "a link outage must not be judged as a bad capture configuration ({:?})",
        result.reason
    );
    assert_eq!(result.state, StreamState::Streaming);
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst),
        2,
        "one rebuild, and NO rollback session"
    );
    assert_eq!(
        drain_phases(&mut rx)
            .iter()
            .map(|(_, p, _)| *p)
            .collect::<Vec<_>>(),
        vec![ConfigChangePhase::Applying, ConfigChangePhase::Applied],
    );
    engine.stop(None).await.expect("stop ok");
}

/// THE FRAME GATE: the replacement reaches PLAYING but never produces a frame.
/// PLAYING alone must NOT be reported as `applied` — the known-good config is
/// restored and the outcome is `reverted`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn playing_but_frozen_replacement_is_not_applied_and_reverts() {
    let Some((engine, counts, mut rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan::frozen(),
        SessionPlan::healthy(),
    ])
    .await
    else {
        eprintln!("SKIP playing_but_frozen_replacement_reverts: gstreamer init failed");
        return;
    };
    engine.known_good_tick();
    let known_good = engine
        .known_good_confirmed()
        .expect("the first session proved itself");

    let result = engine
        .change_config(delta_720p())
        .await
        .expect("the transaction ran");

    assert_eq!(result.phase, ConfigChangePhase::Reverted);
    assert_eq!(result.state, StreamState::Streaming);
    assert_eq!(result.reason.as_deref(), Some(REASON_GATE_TIMEOUT));
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst),
        3,
        "initial start + failed attempt + EXACTLY ONE rollback",
    );
    assert_eq!(
        engine.known_good_confirmed(),
        Some(known_good),
        "the restored config stays the known-good; the frozen one never becomes it",
    );

    let phases: Vec<_> = drain_phases(&mut rx)
        .into_iter()
        .map(|(_, p, _)| p)
        .collect();
    assert_eq!(
        phases,
        vec![ConfigChangePhase::Applying, ConfigChangePhase::Reverted],
    );
    engine.stop(None).await.expect("stop ok");
}

/// NO-KNOWN-GOOD: nothing has ever satisfied the gate this process lifetime, so a
/// failing change goes STRAIGHT to `rollback_failed`. A blind restart against
/// never-proven params is explicitly forbidden — assert no third session is built.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_change_with_no_known_good_never_attempts_a_blind_rollback() {
    let Some((engine, counts, mut rx)) =
        streaming_engine(vec![SessionPlan::healthy(), SessionPlan::frozen()]).await
    else {
        eprintln!("SKIP no_known_good_never_blind_rolls_back: gstreamer init failed");
        return;
    };
    // Deliberately NO `known_good_tick()`: the first session was committed but
    // never promoted, so there is no proven rollback target.
    assert!(engine.known_good_confirmed().is_none());

    let result = engine
        .change_config(delta_720p())
        .await
        .expect("the transaction ran");

    assert_eq!(result.phase, ConfigChangePhase::RollbackFailed);
    assert_eq!(result.state, StreamState::Idle);
    let reason = result
        .reason
        .as_deref()
        .expect("a terminal phase names a cause");
    assert!(
        reason.contains(REASON_NO_KNOWN_GOOD),
        "the honest reason must say there was nothing to roll back to: {reason}",
    );
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst),
        2,
        "initial start + the failed attempt — NO blind rollback session",
    );

    let phases: Vec<_> = drain_phases(&mut rx)
        .into_iter()
        .map(|(_, p, _)| p)
        .collect();
    assert_eq!(
        phases,
        vec![
            ConfigChangePhase::Applying,
            ConfigChangePhase::RollbackFailed
        ],
    );
}

/// ONE ROLLBACK, NEVER A LOOP: the replacement fails AND the restore fails. The
/// engine settles on Idle with an honest event rather than retrying forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_that_also_fails_ends_idle_after_exactly_one_attempt() {
    let Some((engine, counts, mut rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan::frozen(),
        SessionPlan::frozen(),
    ])
    .await
    else {
        eprintln!("SKIP rollback_that_also_fails_ends_idle: gstreamer init failed");
        return;
    };
    engine.known_good_tick();
    assert!(engine.known_good_confirmed().is_some());

    let result = engine
        .change_config(delta_720p())
        .await
        .expect("the transaction ran");

    assert_eq!(result.phase, ConfigChangePhase::RollbackFailed);
    assert_eq!(result.state, StreamState::Idle);
    let reason = result
        .reason
        .as_deref()
        .expect("a terminal phase names a cause");
    assert!(
        reason.contains("rollback:"),
        "the reason must carry BOTH the original failure and the rollback failure: {reason}",
    );
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst),
        3,
        "initial start + failed attempt + ONE rollback — never a retry loop",
    );

    let phases: Vec<_> = drain_phases(&mut rx)
        .into_iter()
        .map(|(_, p, _)| p)
        .collect();
    assert_eq!(
        phases,
        vec![
            ConfigChangePhase::Applying,
            ConfigChangePhase::RollbackFailed
        ],
    );
    // Idle is the truthful terminal state, not a silent dead pipeline.
    assert!(engine.watchdog_healthy(), "an Idle engine is healthy");
}

/// TEARDOWN OVERRUN: the phase that was previously unbounded. It escalates to a
/// TERMINAL `rollback_failed` with the distinct `teardown_timeout` reason, and —
/// the property that matters — NO replacement session is ever built, so two
/// pipelines can never fight over the same capture device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn teardown_overrun_escalates_terminally_and_spawns_no_second_session() {
    let Some((engine, counts, mut rx)) = streaming_engine(vec![
        SessionPlan::hangs_on_teardown(Duration::from_millis(1_600)),
        SessionPlan::healthy(),
    ])
    .await
    else {
        eprintln!("SKIP teardown_overrun_escalates_terminally: gstreamer init failed");
        return;
    };
    engine.known_good_tick();

    let started = Instant::now();
    let result = engine
        .change_config(delta_720p())
        .await
        .expect("the transaction ran");
    let elapsed = started.elapsed();

    assert_eq!(result.phase, ConfigChangePhase::RollbackFailed);
    assert_eq!(result.state, StreamState::Idle);
    assert_eq!(
        result.reason.as_deref(),
        Some(REASON_TEARDOWN_TIMEOUT),
        "a teardown overrun carries its OWN reason, distinct from a rollback failure",
    );
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst),
        1,
        "only the original session was ever built — no second session was spawned",
    );
    assert!(
        elapsed < Duration::from_millis(1_400),
        "the transaction must return at its deadline, not wait out the hung teardown: {elapsed:?}",
    );

    let phases = drain_phases(&mut rx);
    let terminal = phases.last().expect("a terminal phase was published");
    assert_eq!(terminal.1, ConfigChangePhase::RollbackFailed);
    assert_eq!(terminal.2.as_deref(), Some(REASON_TEARDOWN_TIMEOUT));
}

/// A change whose replacement cannot even connect fails before the gate, and is
/// still recovered by the single rollback.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacement_that_cannot_connect_reverts_to_known_good() {
    let Some((engine, counts, _rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan {
            connect_fails: true,
            ..SessionPlan::healthy()
        },
        SessionPlan::healthy(),
    ])
    .await
    else {
        eprintln!("SKIP replacement_that_cannot_connect_reverts: gstreamer init failed");
        return;
    };
    engine.known_good_tick();

    let result = engine
        .change_config(delta_720p())
        .await
        .expect("the transaction ran");

    assert_eq!(result.phase, ConfigChangePhase::Reverted);
    assert_eq!(result.state, StreamState::Streaming);
    assert!(
        result
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("transport connect")),
        "the revert reason names the real failure: {:?}",
        result.reason,
    );
    assert_eq!(counts.sessions.load(Ordering::SeqCst), 3);
    engine.stop(None).await.expect("stop ok");
}

// ===================== rejections (nothing happened) =====================

/// PREVENTION FIRST: an unrealizable request is refused synchronously with the
/// stream STILL RUNNING and NOT ONE `config-change` event published. A typo must
/// never cost a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unrealizable_change_is_refused_without_touching_the_live_session() {
    let Some((engine, counts, mut rx)) = streaming_engine(vec![SessionPlan::healthy()]).await
    else {
        eprintln!("SKIP unrealizable_change_is_refused: gstreamer init failed");
        return;
    };

    let rejected = engine
        .change_config(ChangeConfigParams {
            resolution: Some("not-a-resolution".to_string()),
            ..Default::default()
        })
        .await;

    assert!(
        matches!(rejected, Err(EngineError::ParamsInvalid(_))),
        "expected a typed params.invalid, got {rejected:?}",
    );
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst),
        1,
        "the live session was not rebuilt"
    );
    assert!(
        drain_phases(&mut rx).is_empty(),
        "a pre-transaction rejection publishes NO config-change event",
    );
    engine.stop(None).await.expect("stop ok");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_codec_is_rejected_before_change_config_touches_the_live_session() {
    let Some((engine, counts, mut rx)) = streaming_engine(vec![SessionPlan::healthy()]).await
    else {
        eprintln!("SKIP unsupported_codec_change: gstreamer init failed");
        return;
    };

    let rejected = engine
        .change_config(ChangeConfigParams {
            codec: Some(WireVideoCodec::Av1),
            ..Default::default()
        })
        .await;

    assert!(
        matches!(rejected, Err(EngineError::ParamsInvalid(ref message)) if message.starts_with("codec-unsupported:") && message.contains("av1")),
        "the transaction refusal must name AV1: {rejected:?}"
    );
    assert_eq!(counts.sessions.load(Ordering::SeqCst), 1);
    assert!(drain_phases(&mut rx).is_empty());
    engine.stop(None).await.expect("stop ok");
}

/// An empty delta is a no-op request, and a no-op that restarts the pipeline
/// would be the worst possible outcome — reject it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_delta_is_rejected_before_the_transaction() {
    let Some((engine, counts, _rx)) = streaming_engine(vec![SessionPlan::healthy()]).await else {
        eprintln!("SKIP empty_delta_is_rejected: gstreamer init failed");
        return;
    };
    let rejected = engine.change_config(ChangeConfigParams::default()).await;
    assert!(matches!(rejected, Err(EngineError::ParamsInvalid(_))));
    assert_eq!(counts.sessions.load(Ordering::SeqCst), 1);
    engine.stop(None).await.expect("stop ok");
}

/// `change-config` while Idle is `not_streaming`, never a silent start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_config_while_idle_is_not_streaming() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP change_config_while_idle: gstreamer init failed");
        return;
    }
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let rejected = engine.change_config(delta_720p()).await;
    assert!(
        matches!(rejected, Err(EngineError::NotStreaming)),
        "expected not_streaming, got {rejected:?}",
    );
}

// ===================== concurrency =====================

/// BUSY: a second `change-config` arriving mid-transaction is REFUSED with the
/// existing typed busy error rather than queued. Queueing would double the
/// worst-case bound the orchestrator sizes its own timeout on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_change_is_refused_with_the_typed_busy_error() {
    let Some((engine, counts, _rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan::frozen(),
        SessionPlan::healthy(),
    ])
    .await
    else {
        eprintln!("SKIP concurrent_change_is_refused: gstreamer init failed");
        return;
    };
    engine.known_good_tick();

    let first = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move { engine.change_config(delta_720p()).await })
    };
    // The replacement session exists ⇒ the first change has claimed the transaction
    // and its frozen replacement is now parked in the gate window.
    await_session(&counts, 2).await;

    let second = engine
        .change_config(ChangeConfigParams {
            framerate: Some(30.0),
            ..Default::default()
        })
        .await;
    assert!(
        matches!(second, Err(EngineError::AlreadyStreaming)),
        "a concurrent change must be refused, not queued: {second:?}",
    );

    let first = first.await.expect("first change joined").expect("ran");
    assert_eq!(first.phase, ConfigChangePhase::Reverted);
    engine.stop(None).await.expect("stop ok");
}

/// A Stop without cut-in waits for this replacement to fail and roll back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_stop_runs_after_the_failed_replacement_rolls_back() {
    let Some((engine, counts, _rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan::frozen(),
        SessionPlan::healthy(),
    ])
    .await
    else {
        eprintln!("SKIP ordinary_stop_runs_after_the_failed_replacement_rolls_back: gstreamer init failed");
        return;
    };
    engine.known_good_tick();
    let bound = Duration::from_millis(fast_deadlines().worst_case_bound_ms());

    let change = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move { engine.change_config(delta_720p()).await })
    };
    // The replacement is built and parked in its gate window ⇒ the stop lands
    // squarely inside the `applying` phase.
    await_session(&counts, 2).await;

    let issued = Instant::now();
    let stopped = engine.stop(None).await.expect("stop ok");
    let waited = issued.elapsed();

    assert_eq!(stopped.state, StreamState::Idle);
    assert!(
        waited <= bound,
        "stop waited {waited:?}, beyond this fixture's transaction budget {bound:?}",
    );
    let change = change.await.expect("change joined").expect("ran");
    assert_eq!(
        change.phase,
        ConfigChangePhase::Reverted,
        "the transaction completed on its own terms; stop ran strictly after it",
    );
    assert_eq!(
        counts.sessions.load(Ordering::SeqCst),
        3,
        "stop did not interleave a fourth session into the transaction",
    );
    assert!(engine.known_good_confirmed().is_some());
}

/// STOP DURING THE ROLLBACK specifically: the same serialization must hold when
/// the stop lands after the replacement has already failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_stop_during_a_progressing_rollback_runs_after_it() {
    let Some((engine, counts, _rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan::frozen(),
        // The rollback proves itself only part-way through its gate window, so the
        // stop below provably lands DURING the rollback rather than after it.
        SessionPlan::proves_itself_slowly(Duration::from_millis(120)),
    ])
    .await
    else {
        eprintln!(
            "SKIP ordinary_stop_during_a_progressing_rollback_runs_after_it: gstreamer init failed"
        );
        return;
    };
    engine.known_good_tick();
    let bound = Duration::from_millis(fast_deadlines().worst_case_bound_ms());

    let change = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move { engine.change_config(delta_720p()).await })
    };
    await_session(&counts, 3).await;

    let issued = Instant::now();
    let stopped = engine.stop(None).await.expect("stop ok");
    let waited = issued.elapsed();

    assert_eq!(stopped.state, StreamState::Idle);
    assert!(
        waited <= bound,
        "stop waited {waited:?}, beyond this fixture's transaction budget {bound:?}",
    );
    assert_eq!(
        change.await.expect("change joined").expect("ran").phase,
        ConfigChangePhase::Reverted,
    );
}

/// A `start` issued while a change is in flight gets the existing typed busy
/// error — it never builds a competing pipeline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_issued_during_a_change_gets_the_typed_busy_error() {
    let Some((engine, counts, _rx)) = streaming_engine(vec![
        SessionPlan::healthy(),
        SessionPlan::frozen(),
        SessionPlan::healthy(),
    ])
    .await
    else {
        eprintln!("SKIP start_during_change_gets_busy: gstreamer init failed");
        return;
    };
    engine.known_good_tick();

    let change = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move { engine.change_config(delta_720p()).await })
    };
    await_session(&counts, 2).await;

    let started = engine.start(start_params()).await;
    assert!(
        matches!(started, Err(EngineError::AlreadyStreaming)),
        "expected the existing typed busy error, got {started:?}",
    );
    assert_eq!(
        change.await.expect("change joined").expect("ran").phase,
        ConfigChangePhase::Reverted,
    );
    engine.stop(None).await.expect("stop ok");
}

/// The claim is released on EVERY exit path — a stuck claim would refuse every
/// future change for the life of the process.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finished_transaction_releases_its_claim() {
    let Some((engine, _counts, _rx)) = streaming_engine(vec![SessionPlan::healthy(); 3]).await
    else {
        eprintln!("SKIP finished_transaction_releases_claim: gstreamer init failed");
        return;
    };
    engine.known_good_tick();

    let first = engine.change_config(delta_720p()).await.expect("ran");
    assert_eq!(first.phase, ConfigChangePhase::Applied);
    let second = engine
        .change_config(ChangeConfigParams {
            framerate: Some(30.0),
            ..Default::default()
        })
        .await
        .expect("a second change is accepted once the first released its claim");
    assert_eq!(second.phase, ConfigChangePhase::Applied);
    assert_ne!(
        first.attempt_id, second.attempt_id,
        "each attempt gets its own id",
    );
    engine.stop(None).await.expect("stop ok");
}

/// Known-good promotion is what gives a plain `start` a rollback target, and it
/// must NOT promote a session that has not proved itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_good_tick_promotes_only_a_session_that_satisfied_the_gate() {
    let Some((engine, _counts, _rx)) = streaming_engine(vec![SessionPlan::frozen()]).await else {
        eprintln!("SKIP known_good_tick_promotes_only_proven: gstreamer init failed");
        return;
    };
    engine.known_good_tick();
    assert!(
        engine.known_good_confirmed().is_none(),
        "a frozen session must never become the rollback target",
    );
    engine.stop(None).await.expect("stop ok");
}

/// A stopped engine forgets the candidate but KEEPS the proven config, so a later
/// start+change still has an honest fallback within the same process.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_forgets_the_candidate_but_keeps_the_proven_config() {
    let Some((engine, _counts, _rx)) = streaming_engine(vec![SessionPlan::healthy(); 2]).await
    else {
        eprintln!("SKIP stop_keeps_proven_config: gstreamer init failed");
        return;
    };
    engine.known_good_tick();
    let proven = engine.known_good_confirmed().expect("promoted");
    engine.stop(None).await.expect("stop ok");
    assert_eq!(
        engine.known_good_confirmed(),
        Some(proven),
        "stopping does not un-prove a config that already satisfied the gate",
    );
}

/// The transaction reads the LIVE params, so a delta composes onto whatever the
/// previous change applied rather than onto the original `start`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn successive_deltas_compose_onto_the_live_config() {
    let Some((engine, _counts, _rx)) = streaming_engine(vec![SessionPlan::healthy(); 3]).await
    else {
        eprintln!("SKIP successive_deltas_compose: gstreamer init failed");
        return;
    };
    engine.known_good_tick();

    engine.change_config(delta_720p()).await.expect("ran");
    engine
        .change_config(ChangeConfigParams {
            framerate: Some(30.0),
            ..Default::default()
        })
        .await
        .expect("ran");

    let live = engine
        .known_good_confirmed()
        .expect("applied config is known-good");
    assert_eq!(
        live.resolution.as_deref(),
        Some("1280x720"),
        "the second delta must not discard the first delta's resolution",
    );
    assert_eq!(live.framerate, Some(30.0));
    engine.stop(None).await.expect("stop ok");
}

/// A forced known-good with no live session is still not a licence to change
/// config — the guard is on the LIVE session, not on the rollback target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_known_good_without_a_live_session_does_not_enable_change_config() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP known_good_without_session: gstreamer init failed");
        return;
    }
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    engine.force_known_good(start_params());
    assert!(matches!(
        engine.change_config(delta_720p()).await,
        Err(EngineError::NotStreaming),
    ));
}
