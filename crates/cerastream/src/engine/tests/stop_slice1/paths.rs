//! Round 5: each cut-in mechanism on its own path, the acceptance deadline, and
//! the pass that schedules a restore.

use cerastream_ipc::events::StopCause;
use cerastream_ipc::messages::{
    CompositionConfig, CompositionLayout, ConfigChangePhase, TargetedStopOutcome,
};

use super::*;

/// Opus finding 1 / GPT medium 3 (R2, S2): a client Stop is accepted after a
/// legacy Start's claim and before its graph admission. No rebuild token exists
/// yet, so the admission's own check alone refuses it: the launch never builds,
/// and no frame reads Streaming after the Stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_client_stop_before_admission_never_lets_the_start_stream() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let (at_admission, resume) = barrier(&engine.runner.seams.before_admission);
    let (mut observer, _) = observe(&server).await;
    let (mut watch, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    operator
        .send("start", serde_json::to_value(race_start_params()).unwrap())
        .await;
    timeout(BOUND, at_admission).await.unwrap().unwrap();
    let l = view(&server).await["stream_id"].clone();
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    resume.send(()).unwrap();
    let started = operator.next().await;
    assert!(
        started.get("error").is_some(),
        "the Start streamed after its client Stop: {started}"
    );
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    let frames = statuses(&engine, &mut watch).await;
    assert!(
        frames.iter().all(|frame| frame["state"] != "streaming"),
        "Streaming after the client Stop: {frames:?}"
    );
}

/// Defensive invariant, not a production order: a transaction's rebuild is
/// refused at its claim once a Stop cuts into it, so no Starting edge follows
/// the Stop's acceptance.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_rebuild_claim_refuses_a_stop_that_cuts_in_without_starting() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    let (parked, go) = arm(&engine.runner.seams.pass_start);
    let (mut observer, _) = observe(&server).await;
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    reached(parked).await;
    let refused = engine
        .start_locked(
            race_start_params(),
            crate::engine::capture_resilience::StartOrigin::Operator,
            crate::engine::lifecycle::Launch::Apply,
            None,
        )
        .await;
    assert!(
        matches!(refused, Err(EngineError::StartCancelled)),
        "{refused:?}"
    );
    let frames = statuses(&engine, &mut observer).await;
    assert!(
        frames.iter().all(|frame| frame["state"] != "starting"),
        "Starting after the Stop: {frames:?}"
    );
    resume_until_idle(&engine, go).await;
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
}

/// GPT medium 3 (c) / owner R2: a client Stop accepted on the stream cuts into a
/// live layout write it meets. The write is not admitted, so no property reaches
/// the compositor, and the change ends `stopped`, as an operator Stop's does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_client_stop_refuses_a_live_layout_write() {
    gst::init().unwrap();
    let current = CompositionConfig {
        rect: None,
        secondary_input_id: "secondary-a".into(),
        layout: CompositionLayout::PipTopRight,
        alpha: Some(0.65),
    };
    let next = CompositionConfig {
        layout: CompositionLayout::PbpTopBottom,
        ..current.clone()
    };
    let writes = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let mut session = Session::fake(Arc::new(BuildTransport { fail: false }));
    session.mode = crate::engine::SessionMode::Composition;
    session.switch = None;
    session.composition = Some(crate::engine::composition::CompositionSession::fake(
        gst::ElementFactory::make("identity").build().unwrap(),
        "primary".to_string(),
        current.clone(),
        Arc::clone(&writes),
    ));
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    budget(&engine, 0);
    let legacy = crate::engine::start_attempt::LegacyStream::new().unwrap();
    let id = legacy.id.clone();
    let mut params = race_start_params();
    params.composition = Some(current);
    {
        let mut inner = engine.inner.lock();
        inner.state = StreamState::Streaming;
        inner.legacy_stream = Some(legacy);
        inner.session = Some(session);
        inner.current_params = Some(params.clone());
    }
    // This engine's runner is never installed: the session stays live.
    let replied = engine
        .stop_targeted(id, StopCause::Client, None)
        .await
        .unwrap();
    assert_eq!(replied.outcome, Some(TargetedStopOutcome::Retiring));
    params.composition = Some(next.clone());
    let result = engine.run_live_composition_change("layout", params.clone(), params, next);
    assert_eq!(
        result.phase,
        ConfigChangePhase::RollbackFailed,
        "{result:?}"
    );
    assert_eq!(result.reason.as_deref(), Some("stopped"));
    assert!(
        writes.lock().is_empty(),
        "the layout write was admitted after a client Stop"
    );
}

/// Opus finding 5 / owner (late Stop accepted, deadline at acceptance): the
/// reply's deadline is stamped in the section that accepts the Stop, so time
/// spent before acceptance never shortens its budget. Superseded structural
/// witness (round-7 review): it reads the stamp through a recording seam, so it
/// mirrors the implementation. The wire oracle is
/// `slice1_a_stop_held_before_acceptance_keeps_its_whole_budget` (M66); this one
/// is kept under the owner's test-preservation rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_deadline_runs_from_its_acceptance() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let mut operator = Peer::connect(&server).await;
    let id = start_scoped(&mut operator).await;
    let (at_accept, resume) = barrier(&engine.runner.seams.before_accept);
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": id, "cause": "client"}))
        .await;
    timeout(BOUND, at_accept).await.unwrap().unwrap();
    let before_acceptance = tokio::time::Instant::now();
    resume.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    let deadline = engine
        .runner
        .seams
        .stop_deadline
        .lock()
        .take()
        .expect("the Stop stamped its deadline");
    assert!(
        deadline >= before_acceptance + Duration::from_millis(30_000),
        "the deadline ran from before acceptance"
    );
}

/// Opus finding 4 (M66's wire oracle): the deadline is stamped at acceptance.
/// With a short teardown budget, a targeted Stop is held before its accepting
/// section for longer than that budget, and the native release is let go right
/// after acceptance. The reply waits from acceptance, so it reads released; a
/// deadline stamped at entry would already have passed and read retiring. The
/// one timed wait is the budget itself, the behavior under test.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_held_before_acceptance_keeps_its_whole_budget() {
    const BUDGET_MS: u64 = 5_000;
    let (engine, _, server) = setup();
    budget(&engine, BUDGET_MS);
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = start_scoped(&mut operator).await;
    let (release, held) = oneshot::channel::<()>();
    engine.inner.lock().session.as_mut().unwrap().audio_thread =
        Some(std::thread::spawn(move || {
            let _ = held.blocking_recv();
        }));
    let (at_accept, resume) = barrier(&engine.runner.seams.before_accept);
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": id, "cause": "client"}))
        .await;
    timeout(BOUND, at_accept).await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(BUDGET_MS + 100)).await;
    resume.send(()).unwrap();
    until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    release.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(
        stopped["result"]["outcome"], "released",
        "the reply's budget ran from before acceptance: {stopped}"
    );
}

/// Opus finding 4 / GPT medium (M59's wire oracle): a stale recovery request,
/// queued for an earlier graph, claims the camera path while a fresh legacy
/// Start is held before its admission, so a recovery is in flight without
/// holding this identity. A client Stop of the Start cuts its own launch: the
/// acceptance projects Stopping, the admission refuses, the Start errors and no
/// frame reads streaming. Keying the arm by a recovery in flight would let it
/// stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stale_recovery_claim_never_lets_a_stopped_start_stream() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let (at_admission, resume) = barrier(&engine.runner.seams.before_admission);
    let (mut observer, _) = observe(&server).await;
    let (mut watch, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    operator
        .send("start", serde_json::to_value(race_start_params()).unwrap())
        .await;
    timeout(BOUND, at_admission).await.unwrap().unwrap();
    let l = view(&server).await["stream_id"].clone();
    {
        let mut inner = engine.inner.lock();
        let stale = inner.counter.wrapping_sub(1);
        inner
            .intent
            .set_pending(TransitionKind::Suspend, race_start_params(), stale);
    }
    // The stale recovery runs on a side runtime this test drives: one turn runs
    // its claim section, then it waits for lifecycle, which the Start holds. Its
    // claim names no stream, so no authority frame marks it.
    let side = Side(Some(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap(),
    ));
    let handle = side.0.as_ref().unwrap().handle().clone();
    assert!(engine.internal_transition_tick(&handle));
    std::thread::scope(|scope| {
        scope
            .spawn(|| side.0.as_ref().unwrap().block_on(tokio::task::yield_now()))
            .join()
            .unwrap();
    });
    assert!(
        engine.inner.lock().capture_transition.is_some(),
        "the stale recovery claimed the camera path"
    );
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    let edge = until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    assert_view(&edge, "stopping", Some(&l), false);
    resume.send(()).unwrap();
    let started = operator.next().await;
    assert!(
        started.get("error").is_some(),
        "the Start streamed after its client Stop: {started}"
    );
    // Dropping the waiting recovery returns any lifecycle permit and kicks.
    drop(side);
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    let frames = statuses(&engine, &mut watch).await;
    assert!(
        frames.iter().all(|frame| frame["state"] != "streaming"),
        "Streaming after the client Stop: {frames:?}"
    );
}

/// A side runtime, shut down without blocking even when a test fails.
struct Side(Option<tokio::runtime::Runtime>);

impl Drop for Side {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// Round 5, found by the gate: a Stop is accepted while a pass that changed
/// nothing is unwinding. Its kick lands during that pass, so the requeue serves
/// it with a fresh job instead of parking; the Stop is retired without waiting
/// for a tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_accepted_during_an_unwind_is_served_by_its_requeue() {
    let (engine, _, server) = setup();
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = start_scoped(&mut operator).await;
    let (parked, resume) = hold_after_snapshot(&engine, None);
    engine.runner.kick();
    reached(parked).await;
    let (unwound, go) = arm(&engine.runner.seams.before_requeue);
    // The parked pass's resume is dropped: it panics and unwinds, changing nothing.
    drop(resume);
    reached(unwound).await;
    budget(&engine, 3_000);
    let kicked = record(&engine.runner.seams.kicked_running);
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": id, "cause": "operator"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "operator").await;
    // The authority frame goes out before the acceptance's kick: wait for the
    // kick itself to land on the running pass, then let the unwind requeue.
    reached(kicked).await;
    go.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
}

/// Opus finding 3 (g14): a pass reaps, and so may schedule a restore, in its
/// step-0 section, and takes no later `inner` section unless it has an exit to
/// run. With `inner` held elsewhere right after step 0, a pass with no target
/// still reaches its end: a restore it scheduled never waits on this pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_pass_takes_no_inner_section_after_its_step0() {
    let (engine, _, _server) = setup();
    let commit = install_fence(&engine);
    let (step0, after) = arm(&engine.runner.seams.after_step0);
    let (snapshot, finish) = hold_after_snapshot(&engine, None);
    engine.runner.kick();
    reached(step0).await;
    let (holding, held) = mpsc::channel();
    let (release, wait) = mpsc::channel::<()>();
    let holder = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            let _inner = engine.inner.lock();
            holding.send(()).unwrap();
            let _ = wait.recv();
        })
    };
    held.recv_timeout(BOUND).unwrap();
    after.send(()).unwrap();
    reached(snapshot).await;
    release.send(()).unwrap();
    holder.join().unwrap();
    resume_until_idle(&engine, finish).await;
    drop(commit);
}
