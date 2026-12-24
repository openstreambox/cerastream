//! Apply and recovery transactions: rebuild custody and identity, terminal edges.

use super::*;

/// A legacy stream's terminal (`apply` for an Apply, else a recovery) has set
/// Idle; a Stop is accepted before the identity moves into its slot. The handoff
/// projects Stopping, so a failed release reads quarantined/stopping everywhere.
async fn stop_in_the_terminal_handoff(apply: bool) {
    let (engine, _, server) = setup();
    let mut operator = Peer::connect(&server).await;
    let id = start_legacy(&server, &mut operator).await;
    let (release, held) = oneshot::channel::<()>();
    engine.inner.lock().session.as_mut().unwrap().audio_thread =
        Some(std::thread::spawn(move || {
            if held.blocking_recv().is_ok() {
                panic!("injected teardown worker failure");
            }
        }));
    let (entered, at_handoff) = oneshot::channel();
    let (resume, handoff_held) = oneshot::channel();
    *engine.runner.seams.terminal_handoff.lock() = Some((entered, handoff_held));
    let (mut observer, _) = observe(&server).await;
    budget(&engine, 0);
    if apply {
        operator
            .send("change-config", json!({"resolution":"1280x720"}))
            .await;
    } else {
        request_transition(&engine, TransitionKind::Suspend);
    }
    timeout(BOUND, at_handoff).await.unwrap().unwrap();
    budget(&engine, 30_000);
    let mut stopper = stop_accepted(&server, &mut observer, &id).await;
    resume.send(()).unwrap();
    if apply {
        let change = operator.next().await;
        assert_eq!(change["result"]["phase"], "rollback_failed", "{change}");
    }
    release.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(
        stopped["result"],
        json!({"state":"stopping","attempt_id":id,"outcome":"quarantined"}),
        "{stopped}"
    );
    let seen = view(&server).await;
    assert_view(&seen, "stopping", Some(&id), false);
    assert_end(&seen, &id, "quarantined", "operator");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_in_the_apply_handoff_gap_reads_stopping() {
    stop_in_the_terminal_handoff(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_in_the_recovery_handoff_gap_reads_stopping() {
    stop_in_the_terminal_handoff(false).await;
}

/// Legacy L is build 1; build `gated` (1-based, 0 for none) waits for the test,
/// `failing` builds fail their connect, and `shape(n, session)` shapes build
/// `n`. Every build is a healthy fake that passes the gate.
fn apply_setup(
    gated: usize,
    failing: &'static [usize],
    shape: impl Fn(usize, &mut Session) + Send + Sync + 'static,
) -> (Arc<Engine>, Server, BuildGate) {
    gstreamer::init().unwrap();
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let (healthy, gate) = gated_factory(gated, failing);
    let builds = AtomicUsize::new(0);
    engine.set_test_session_factory(Arc::new(move || {
        let mut session = healthy()?;
        shape(builds.fetch_add(1, Ordering::SeqCst) + 1, &mut session);
        Ok(session)
    }));
    engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms: 30_000,
        build_ms: 10_000,
        connect_ms: 10_000,
        play_ms: 10_000,
        gate_ms: 60,
    });
    let server = Server::new(engine.clone());
    (engine, server, gate)
}

/// A non-RK3588 factory joins after the audit: a pixel-path violation.
pub(super) fn audit_violation(session: &mut Session) {
    let audit = cerastream_core::graph::Rk3588PipelineAudit::install(&session.pipeline);
    let nested = gst::Bin::new();
    session.pipeline.add(&nested).unwrap();
    let software = gst::ElementFactory::make("videoconvert").build().unwrap();
    nested.add(&software).unwrap();
    assert!(
        audit.violation().is_err(),
        "the fixture has to fail its audit"
    );
    session.pixel_audit = Some(audit);
}

/// Every stream id the observer's frames carried since it subscribed.
async fn stream_ids(engine: &Engine, observer: &mut Peer) -> Vec<Value> {
    statuses(engine, observer)
        .await
        .into_iter()
        .filter_map(|frame| frame.get("stream_id").cloned())
        .collect()
}

/// Opus item 1 / model C3: a Stop of `cause` is accepted while a legacy Apply's
/// candidate builds. Either cause cuts in (owner R2): the candidate is cancelled,
/// its graph goes to verified custody, the failed rebuild keeps L, and no
/// identity is created. L ends once, by its Stop; the engine ends vacant.
async fn a_stop_during_a_failing_rebuild(cause: &str) {
    let (engine, server, gate) = apply_setup(2, &[], |build, session| {
        if build == 2 {
            audit_violation(session);
        }
    });
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    let (mut ids, _) = observe(&server).await;
    engine.force_known_good(race_start_params());
    operator
        .send("change-config", json!({"resolution":"1280x720"}))
        .await;
    entered(&gate).await;
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": cause}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == cause).await;
    gate.release.send(()).unwrap();
    // Either cause cuts in and stops the Apply (owner R2): L never streams again.
    let change = operator.next().await;
    assert_eq!(change["result"]["phase"], "rollback_failed", "{change}");
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    let seen = view(&server).await;
    assert_view(&seen, "idle", None, true);
    assert_end(&seen, &l, "released", cause);
    let carried = stream_ids(&engine, &mut ids).await;
    assert!(
        carried.iter().all(|id| *id == l),
        "a new identity streamed after L's Stop: {carried:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_failed_legacy_rebuild_keeps_its_identity_for_a_client_stop() {
    a_stop_during_a_failing_rebuild("client").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_failed_legacy_rebuild_keeps_its_identity_for_an_operator_stop() {
    a_stop_during_a_failing_rebuild("operator").await;
}

/// GPT H1: a legacy Apply's candidate fails its pixel audit and its graph then
/// refuses NULL. The built graph is in verified custody, so the Apply goes
/// terminal on the failed release instead of reverting over it. A Stop of
/// `cause` accepted after that decision ends L quarantined, never released.
async fn a_stop_after_a_rebuild_refused_null(cause: &str) {
    let element = refusing(false);
    let candidate = element.clone();
    let (engine, server, _gate) = apply_setup(0, &[], move |build, session| {
        if build == 2 {
            audit_violation(session);
            session.pipeline.add(&candidate).unwrap();
        }
    });
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    engine.force_known_good(race_start_params());
    let (entered, at_handoff) = oneshot::channel();
    let (resume, handoff_held) = oneshot::channel();
    *engine.runner.seams.terminal_handoff.lock() = Some((entered, handoff_held));
    operator
        .send("change-config", json!({"resolution":"1280x720"}))
        .await;
    timeout(BOUND, at_handoff)
        .await
        .expect("the candidate's failed NULL took the Apply terminal")
        .unwrap();
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": cause}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == cause).await;
    resume.send(()).unwrap();
    let change = operator.next().await;
    assert_eq!(change["result"]["phase"], "rollback_failed", "{change}");
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "quarantined", "{stopped}");
    let seen = view(&server).await;
    assert_view(&seen, "stopping", Some(&l), false);
    assert_end(&seen, &l, "quarantined", cause);
    assert_start_fenced(&mut operator).await;
    element.imp().refuse.store(false, Ordering::Release);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_client_stop_after_a_rebuild_refused_null_is_quarantined() {
    a_stop_after_a_rebuild_refused_null("client").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_an_operator_stop_after_a_rebuild_refused_null_is_quarantined() {
    a_stop_after_a_rebuild_refused_null("operator").await;
}

/// Defensive invariant (R2-alt), not a production order: an Apply's rebuild
/// whose identity has ended never creates one; it is refused instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_transaction_rebuild_never_creates_an_identity() {
    let (engine, _, _server) = setup();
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
    let inner = engine.inner.lock();
    assert!(
        inner.legacy_stream.is_none(),
        "the rebuild created an identity"
    );
    assert!(inner.session.is_none());
}

/// A legacy Apply ends with teardown budget left while a handback is held. With
/// `early`, a client Stop is accepted while the candidate builds (model C1's
/// order): it cuts in (owner R2), the Apply stops and the transfer holds the
/// handback. Otherwise the Stop lands at the terminal handoff (GPT H3). Either
/// way the accepting section cuts the Apply that holds L, so it projects
/// Stopping and its own frame is the edge: the event stream and the IPC snapshot
/// both read stopping during the handback, and no idle frame shows before L's
/// end (round 6: the derived projection never passes through Idle).
async fn a_terminal_handback_reads_stopping(early: bool) {
    let (engine, server, gate) = apply_setup(if early { 2 } else { 0 }, &[2], |_, _| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    let (holding, release) = arm(&engine.runner.seams.handback);
    let (entered_tx, at_handoff) = oneshot::channel();
    let (resume, handoff_held) = oneshot::channel();
    if !early {
        *engine.runner.seams.terminal_handoff.lock() = Some((entered_tx, handoff_held));
    }
    operator
        .send("change-config", json!({"resolution":"1280x720"}))
        .await;
    let mut stopper = Peer::connect(&server).await;
    if early {
        entered(&gate).await;
    } else {
        timeout(BOUND, at_handoff).await.unwrap().unwrap();
    }
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    let accepted = until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    if early {
        gate.release.send(()).unwrap();
    } else {
        resume.send(()).unwrap();
    }
    reached(holding).await;
    assert_view(&accepted, "stopping", Some(&l), false);
    assert_view(&view(&server).await, "stopping", Some(&l), false);
    release.send(()).unwrap();
    let change = operator.next().await;
    assert_eq!(change["result"]["phase"], "rollback_failed", "{change}");
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    let before_end = frames_until_end(&engine, &mut observer, &l).await;
    assert!(
        before_end.iter().all(|frame| frame["state"] != "idle"),
        "an idle frame before L's end: {before_end:?}"
    );
    assert_end(&view(&server).await, &l, "released", "client");
}

/// Every lifecycle frame up to `stream`'s end, that end excluded.
async fn frames_until_end(engine: &Engine, observer: &mut Peer, stream: &Value) -> Vec<Value> {
    let seen = std::cell::RefCell::new(Vec::new());
    until_reaping(engine, observer, |frame| {
        let end = frame["last_end"]["stream_id"] == *stream;
        if !end {
            seen.borrow_mut().push(frame.clone());
        }
        end
    })
    .await;
    seen.into_inner()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_an_early_client_stop_reads_stopping_during_the_handback() {
    a_terminal_handback_reads_stopping(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_stop_at_the_terminal_handoff_reads_stopping_during_the_handback() {
    a_terminal_handback_reads_stopping(false).await;
}

/// Where a client Stop meets a capture recovery's rebuild.
#[derive(Clone, Copy)]
enum RecoveryStop {
    AtAdmission,
    DuringBuild,
}

/// Owner decision for #293: camera paths keep operator-only cut-in. A client
/// Stop accepted while a capture recovery's rebuild is admitted, or while it
/// builds, does not cut that rebuild: it commits as in base, and the recovery
/// then sees the Stop's cancel and retires L with the client cause.
async fn a_client_stop_meets_a_camera_recovery(at: RecoveryStop) {
    let during_build = matches!(at, RecoveryStop::DuringBuild);
    let (engine, server, gate) = apply_setup(if during_build { 2 } else { 0 }, &[], |_, _| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    let committed = engine.inner.lock().counter;
    let (entered_tx, at_admission) = oneshot::channel();
    let (resume, admission_held) = oneshot::channel();
    if !during_build {
        *engine.runner.seams.before_admission.lock() = Some((entered_tx, admission_held));
    }
    request_transition(&engine, TransitionKind::Suspend);
    if during_build {
        entered(&gate).await;
    } else {
        timeout(BOUND, at_admission).await.unwrap().unwrap();
    }
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    if during_build {
        gate.release.send(()).unwrap();
    } else {
        resume.send(()).unwrap();
    }
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    assert_eq!(
        engine.inner.lock().counter,
        committed + 1,
        "the client Stop cut into the camera recovery's rebuild"
    );
    assert_end(&view(&server).await, &l, "released", "client");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_client_stop_at_a_recovery_admission_leaves_the_rebuild() {
    a_client_stop_meets_a_camera_recovery(RecoveryStop::AtAdmission).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_client_stop_during_a_recovery_build_leaves_the_rebuild() {
    a_client_stop_meets_a_camera_recovery(RecoveryStop::DuringBuild).await;
}

/// Opus structural step: the cut-in rule is keyed by the path's kind, never by
/// a recovery being in flight. While a capture recovery's rebuild builds, a
/// client Stop leaves the camera arm unmatched (owner: camera stays
/// operator-only for now) while a launch's, an Apply's and a layout write's
/// check of the same record match; an operator Stop then matches the camera arm.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_the_cut_in_rule_is_keyed_by_path_not_by_a_recovery_in_flight() {
    use crate::engine::authority::CutIn;

    let (engine, server, gate) = apply_setup(2, &[], |_, _| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    request_transition(&engine, TransitionKind::Suspend);
    entered(&gate).await;
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    {
        let inner = engine.inner.lock();
        assert!(
            inner.capture_transition.is_some(),
            "the recovery is in flight"
        );
        assert!(
            !inner.stop_cuts_in(CutIn::Camera),
            "a client Stop cut a camera path"
        );
        for path in [CutIn::Launch, CutIn::Apply, CutIn::Layout] {
            assert!(
                inner.stop_cuts_in(path),
                "{path:?} kept a recovery's exception"
            );
        }
    }
    let operator_stop = Peer::connect(&server)
        .await
        .call("stop", json!({"attempt_id": l, "cause": "operator"}))
        .await;
    assert_eq!(
        operator_stop["result"]["outcome"], "retiring",
        "{operator_stop}"
    );
    assert!(engine.inner.lock().stop_cuts_in(CutIn::Camera));
    gate.release.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
}

/// Stage C review F5: a scoped stream's capture recovery goes terminal after an
/// operator Stop, so its terminal edge reads Stopping. Every Stopping edge goes
/// through the one writer and names the scoped identity: an attempt-scoped
/// subscriber sees its attempt on each one, the terminal edge included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_scoped_recovery_terminal_names_its_attempt_on_stopping() {
    let (engine, _, server) = setup();
    let mut operator = Peer::connect(&server).await;
    let id = start_scoped(&mut operator).await;
    let (release, held) = oneshot::channel::<()>();
    engine.inner.lock().session.as_mut().unwrap().audio_thread =
        Some(std::thread::spawn(move || {
            let _ = held.blocking_recv();
        }));
    let (at_handoff, resume) = barrier(&engine.runner.seams.terminal_handoff);
    let (mut observer, _) = observe(&server).await;
    let (mut watch, _) = observe(&server).await;
    budget(&engine, 0);
    request_transition(&engine, TransitionKind::Suspend);
    timeout(BOUND, at_handoff).await.unwrap().unwrap();
    budget(&engine, 30_000);
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": id, "cause": "operator"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "operator").await;
    resume.send(()).unwrap();
    release.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert!(stopped.get("result").is_some(), "{stopped}");
    let seen = std::cell::RefCell::new(Vec::new());
    until(&mut watch, |frame| {
        if frame["state"] == "stopping" {
            seen.borrow_mut().push(frame.clone());
        }
        frame["last_end"]["stream_id"] == id
    })
    .await;
    let stopping = seen.into_inner();
    assert!(
        stopping.len() >= 2,
        "the acceptance and terminal edges: {stopping:?}"
    );
    assert!(
        stopping.iter().all(|frame| frame["attempt_id"] == id),
        "a Stopping edge without its attempt: {stopping:?}"
    );
}

/// Round 5, the handoff's own projection: a client Stop lands during a capture
/// recovery's teardown. It cuts no camera path, so its acceptance projects
/// nothing, but it cancels the recovery (base), which goes terminal and waits
/// for its handback. The handoff projects Stopping with its edge: while that
/// handback is held, the snapshot reads stopping, never streaming.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_client_stop_cancelling_a_recovery_reads_stopping_at_its_handoff() {
    let (engine, server, _gate) = apply_setup(0, &[], |_, _| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    let (release, held) = oneshot::channel::<()>();
    engine.inner.lock().session.as_mut().unwrap().audio_thread =
        Some(std::thread::spawn(move || {
            let _ = held.blocking_recv();
        }));
    let (at_wait, resume_wait) = barrier(&engine.runner.seams.before_wait);
    let (holding, release_handback) = arm(&engine.runner.seams.handback);
    request_transition(&engine, TransitionKind::Suspend);
    timeout(BOUND, at_wait).await.unwrap().unwrap();
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    let accepted = until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    assert_view(&accepted, "streaming", Some(&l), false);
    resume_wait.send(()).unwrap();
    release.send(()).unwrap();
    reached(holding).await;
    assert_view(&view(&server).await, "stopping", Some(&l), false);
    release_handback.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    assert_end(&view(&server).await, &l, "released", "client");
}

/// GPT HIGH R1 (report 7.3): a legacy Apply's teardown moved L's graph into its
/// slot and set Idle, unpublished; L is still current. A client Stop accepted
/// there projects Stopping with its edge in the accepting section. With the
/// native teardown held and the reply waiting on a positive budget, the event
/// stream and the IPC snapshot both read stopping, never streaming.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_stop_after_the_apply_moved_its_graph_reads_stopping() {
    let (engine, server, _gate) = apply_setup(0, &[], |_, _| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    let (release, held) = oneshot::channel::<()>();
    engine.inner.lock().session.as_mut().unwrap().audio_thread =
        Some(std::thread::spawn(move || {
            let _ = held.blocking_recv();
        }));
    let (at_wait, resume) = barrier(&engine.runner.seams.before_wait);
    operator
        .send("change-config", json!({"resolution":"1280x720"}))
        .await;
    timeout(BOUND, at_wait).await.unwrap().unwrap();
    {
        let inner = engine.inner.lock();
        assert!(inner.session.is_none() && inner.retiring.is_some());
        assert!(inner.current_record().is_some());
    }
    assert_view(&view(&server).await, "streaming", Some(&l), false);
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    let edge = until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    assert_view(&edge, "stopping", Some(&l), false);
    assert_view(&view(&server).await, "stopping", Some(&l), false);
    resume.send(()).unwrap();
    release.send(()).unwrap();
    let change = operator.next().await;
    assert_eq!(change["result"]["reason"], "stopped", "{change}");
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
}

/// GPT HIGH R1, the other order: the Stop matched L before the change moved its
/// graph. The section that moves the graph into retirement projects Stopping
/// with its edge; the change's Idle never shows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_retiring_the_graph_of_a_stopped_change_projects_stopping() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    let (mut observer, _) = observe(&server).await;
    let (parked, go) = arm(&engine.runner.seams.pass_start);
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    reached(parked).await;
    assert_view(&view(&server).await, "streaming", Some(&l), false);
    engine.retire_session();
    let edge = until(&mut observer, |frame| frame["state"] != "streaming").await;
    assert_view(&edge, "stopping", Some(&l), false);
    resume_until_idle(&engine, go).await;
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
}

/// Opus finding 1 (d): a client Stop is accepted after a legacy Apply's
/// candidate passed its last cancel check, so its pixel audit, not the cancel,
/// fails the rebuild with the Stop already accepted. The failed graph refuses
/// NULL and stays in verified custody: the Apply stops, and L ends quarantined,
/// never released over an unproved graph.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_an_audit_failure_after_a_stop_keeps_the_graph_in_custody() {
    let element = refusing(false);
    let candidate = element.clone();
    let (engine, server, _gate) = apply_setup(0, &[], move |build, session| {
        if build == 2 {
            audit_violation(session);
            session.pipeline.add(&candidate).unwrap();
        }
    });
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    engine.force_known_good(race_start_params());
    let (at_playing, resume) = barrier(&engine.runner.seams.after_playing);
    operator
        .send("change-config", json!({"resolution":"1280x720"}))
        .await;
    timeout(BOUND, at_playing).await.unwrap().unwrap();
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    resume.send(()).unwrap();
    let change = operator.next().await;
    assert_eq!(change["result"]["phase"], "rollback_failed", "{change}");
    assert_eq!(change["result"]["reason"], "stopped", "{change}");
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "quarantined", "{stopped}");
    assert_end(&view(&server).await, &l, "quarantined", "client");
    element.imp().refuse.store(false, Ordering::Release);
}

/// Model C1 / GPT HIGH 1: a legacy Apply moved L's graph into an identity-less
/// slot and waits for its release; a client Stop of L is accepted there and
/// projects Stopping. The release completes and the Apply's own wait reaps that
/// slot while L is still current and owed its end: the reap keeps the derived
/// Stopping, so no idle frame shows between the Stop's first Stopping and L's
/// end (base published one, then Stopping again).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_an_intermediate_reap_never_publishes_idle_before_the_owed_end() {
    let (engine, server, _gate) = apply_setup(0, &[], |_, _| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    let (release, held) = oneshot::channel::<()>();
    engine.inner.lock().session.as_mut().unwrap().audio_thread =
        Some(std::thread::spawn(move || {
            let _ = held.blocking_recv();
        }));
    let (at_wait, resume) = barrier(&engine.runner.seams.before_wait);
    operator
        .send("change-config", json!({"resolution":"1280x720"}))
        .await;
    timeout(BOUND, at_wait).await.unwrap().unwrap();
    assert!(
        engine
            .inner
            .lock()
            .retiring
            .as_ref()
            .is_some_and(|slot| slot.retained_id().is_none()),
        "the Apply's slot is identity-less"
    );
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    let first = until(&mut observer, |frame| frame["state"] == "stopping").await;
    assert_view(&first, "stopping", Some(&l), false);
    resume.send(()).unwrap();
    release.send(()).unwrap();
    let change = operator.next().await;
    assert_eq!(change["result"]["reason"], "stopped", "{change}");
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    let before_end = frames_until_end(&engine, &mut observer, &l).await;
    assert!(
        before_end.iter().all(|frame| frame["state"] != "idle"),
        "an idle frame between the Stop's first Stopping and L's end: {before_end:?}"
    );
    assert_end(&view(&server).await, &l, "released", "client");
}

/// Model C2 / GPT HIGH 2: a capture recovery's rebuild claim set Starting
/// without publishing, so the Bus still reads streaming. An operator Stop
/// accepted while the rebuild builds cuts that camera path: its accepting
/// section projects Stopping from Starting and publishes the edge before the
/// rebuild hands over.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_an_operator_stop_during_a_recovery_rebuild_reads_stopping() {
    let (engine, server, gate) = apply_setup(2, &[], |_, _| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    request_transition(&engine, TransitionKind::Suspend);
    entered(&gate).await;
    assert_eq!(engine.inner.lock().state, StreamState::Starting);
    assert_view(&view(&server).await, "streaming", Some(&l), false);
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "operator"}))
        .await;
    let edge = until(&mut observer, |frame| frame["stop_cause"] == "operator").await;
    assert_view(&edge, "stopping", Some(&l), false);
    assert_view(&view(&server).await, "stopping", Some(&l), false);
    gate.release.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    assert_end(&view(&server).await, &l, "released", "operator");
}

/// Model C2, the upgrade: a client Stop accepted first during a recovery
/// rebuild cuts no camera path (operator-only as built), so it projects nothing.
/// The operator Stop that follows is the first acceptance that cuts the rebuild:
/// it projects Stopping with its edge, replies at once, and the first cause
/// stays client.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_an_operator_upgrade_during_a_recovery_rebuild_reads_stopping() {
    let (engine, server, gate) = apply_setup(2, &[], |_, _| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let l = start_legacy(&server, &mut operator).await;
    request_transition(&engine, TransitionKind::Suspend);
    entered(&gate).await;
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    let accepted = until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    assert_view(&accepted, "streaming", Some(&l), false);
    let upgrade = Peer::connect(&server)
        .await
        .call("stop", json!({"attempt_id": l, "cause": "operator"}))
        .await;
    assert_eq!(upgrade["result"]["outcome"], "retiring", "{upgrade}");
    assert_view(&view(&server).await, "stopping", Some(&l), false);
    let edge = until(&mut observer, |frame| frame["state"] != "streaming").await;
    assert_view(&edge, "stopping", Some(&l), false);
    assert_eq!(
        edge["stop_cause"], "client",
        "the first cause changed: {edge}"
    );
    gate.release.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    assert_end(&view(&server).await, &l, "released", "client");
}

/// GPT HIGH 3 / Opus finding 1, the scoped twin of the terminal handback: a
/// scoped stream's Apply goes terminal on a teardown timeout with L's graph
/// still held; a client Stop lands at its handoff. The terminal section's edge
/// reads Stopping while the slot holds L, and it is built like every other edge:
/// an attempt-scoped subscriber sees its attempt on every Stopping frame, the
/// terminal's included. (After a proved release the terminal frame is Idle,
/// which never carries an attempt, so only this order can lose it.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_scoped_apply_terminal_names_its_attempt_on_stopping() {
    let (engine, _, server) = setup();
    let mut operator = Peer::connect(&server).await;
    let id = start_scoped(&mut operator).await;
    let (release, held) = oneshot::channel::<()>();
    engine.inner.lock().session.as_mut().unwrap().audio_thread =
        Some(std::thread::spawn(move || {
            let _ = held.blocking_recv();
        }));
    let (at_handoff, resume) = barrier(&engine.runner.seams.terminal_handoff);
    let (mut observer, _) = observe(&server).await;
    let (mut watch, _) = observe(&server).await;
    budget(&engine, 0);
    operator
        .send("change-config", json!({"resolution":"1280x720"}))
        .await;
    timeout(BOUND, at_handoff).await.unwrap().unwrap();
    budget(&engine, 30_000);
    let mut stopper = Peer::connect(&server).await;
    stopper
        .send("stop", json!({"attempt_id": id, "cause": "client"}))
        .await;
    until(&mut observer, |frame| frame["stop_cause"] == "client").await;
    resume.send(()).unwrap();
    let change = operator.next().await;
    assert_eq!(change["result"]["phase"], "rollback_failed", "{change}");
    release.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    let stopping: Vec<_> = frames_until_end(&engine, &mut watch, &id)
        .await
        .into_iter()
        .filter(|frame| frame["state"] == "stopping")
        .collect();
    assert!(
        stopping.len() >= 2,
        "the acceptance and terminal edges: {stopping:?}"
    );
    assert!(
        stopping.iter().all(|frame| frame["attempt_id"] == id),
        "a Stopping edge without its attempt: {stopping:?}"
    );
}
