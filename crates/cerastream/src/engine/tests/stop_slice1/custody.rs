//! Failed launches: one finish decision, verified custody before handback, and
//! admission while an identity is current.

use super::*;

/// A legacy Start's Stop matches while PLAYING is under way; PLAYING fails and
/// the graph it built refuses NULL. The graph stays in verified custody: the end
/// is quarantined, never released, and the Start fence holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_matched_legacy_launch_never_releases_an_unproved_graph() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let refusing = glib::Object::new::<RefusesNull>();
    refusing.imp().refuse.store(true, Ordering::Release);
    let (prerolling, playing) = mpsc::channel();
    *refusing.imp().prerolling.lock() = Some(prerolling);
    engine.set_test_session_factory(Arc::new({
        let refusing = refusing.clone();
        move || {
            let failed = |error: glib::BoolError| EngineError::Internal(error.to_string());
            let session = Session::fake(Arc::new(Counting::default()));
            // An unfed sink never prerolls, so PLAYING stays under way.
            let source = gst::ElementFactory::make("appsrc")
                .build()
                .map_err(failed)?;
            let sink = gst::ElementFactory::make("appsink")
                .build()
                .map_err(failed)?;
            session
                .pipeline
                .add_many([&source, &sink, refusing.upcast_ref()])
                .map_err(failed)?;
            source.link(&sink).map_err(failed)?;
            Ok(session)
        }
    }));
    let mut operator = Peer::connect(&server).await;
    operator
        .send("start", serde_json::to_value(race_start_params()).unwrap())
        .await;
    // PLAYING began after the launch's last cancellation check.
    reached(playing).await;
    let id = view(&server).await["stream_id"].clone();
    let mut stopper = Peer::connect(&server).await;
    let stopped = stopper
        .call("stop", json!({"attempt_id": id, "cause": "operator"}))
        .await;
    assert_eq!(stopped["result"]["outcome"], "quarantined", "{stopped}");
    let started = operator.next().await;
    assert!(started.get("error").is_some(), "{started}");
    assert_start_fenced(&mut operator).await;
    assert_end(&view(&server).await, &id, "quarantined", "operator");
    refusing.imp().refuse.store(false, Ordering::Release);
}

/// Dials until the test fails it.
struct Dial {
    dialing: parking_lot::Mutex<Option<mpsc::Sender<()>>>,
    fail: parking_lot::Mutex<Option<mpsc::Receiver<()>>>,
}

impl Transport for Dial {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        let dialing = self.dialing.lock().take();
        if let Some(dialing) = dialing {
            let _ = dialing.send(());
        }
        let fail = self.fail.lock().take();
        if let Some(fail) = fail {
            tokio::task::block_in_place(|| {
                let _ = fail.recv_timeout(BOUND);
            });
        }
        Err(TransportError::Connect(-1))
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        Ok(payload.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Err(TransportError::NotConnected)
    }
    fn stop(&self) {}
}

/// Connect site: a Stop is accepted while the legacy dial runs, then the dial
/// fails. The graph it built (READY, refusing NULL) goes to verified custody.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_legacy_connect_failure_keeps_a_matched_graph_in_custody() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let element = refusing(false);
    let (dialing, dial) = mpsc::channel();
    let (fail, failing) = mpsc::channel();
    let transport = Arc::new(Dial {
        dialing: parking_lot::Mutex::new(Some(dialing)),
        fail: parking_lot::Mutex::new(Some(failing)),
    });
    refusing_factory(&engine, &element, transport, |session| {
        // A built graph has opened its elements.
        session
            .pipeline
            .set_state(gst::State::Ready)
            .expect("READY");
    });
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = legacy_start_until(&server, &mut operator, dial).await;
    let mut stopper = stop_accepted(&server, &mut observer, &id).await;
    fail.send(()).unwrap();
    assert_custody(&server, &mut operator, &mut stopper, &id).await;
    element.imp().refuse.store(false, Ordering::Release);
}

#[derive(Clone, Copy)]
enum Unwound {
    Playing,
    Reassert,
    Audit,
}

/// A legacy launch fails on its own at `site`; while the legacy unwind's NULL
/// attempt runs, a Stop is accepted. The unwind's ignored result is not proof:
/// the graph goes to verified custody and its failed NULL quarantines the end.
async fn stop_during_the_legacy_unwind(site: Unwound) {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let element = refusing(matches!(site, Unwound::Playing));
    let (closing, (unwinding, unwind)) = seam();
    *element.imp().closing.lock() = Some(closing);
    let shape: fn(&mut Session) = match site {
        Unwound::Playing => |_| {},
        // The switch has no `active-pad`, so re-asserting the active leg fails.
        Unwound::Reassert => |session| {
            session.legs.push(crate::engine::Leg {
                id: session.active.clone(),
                sink_pad: gst::Pad::builder(gst::PadDirection::Sink).build(),
                elements: Vec::new(),
                is_capture: false,
                held_device: None,
                source_mode: None,
            });
        },
        Unwound::Audit => super::transactions::audit_violation,
    };
    refusing_factory(&engine, &element, Arc::new(Counting::default()), shape);
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = legacy_start_until(&server, &mut operator, unwinding).await;
    let mut stopper = stop_accepted(&server, &mut observer, &id).await;
    unwind.send(()).unwrap();
    assert_custody(&server, &mut operator, &mut stopper, &id).await;
    element.imp().refuse.store(false, Ordering::Release);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_during_the_playing_unwind_keeps_custody() {
    stop_during_the_legacy_unwind(Unwound::Playing).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_legacy_start_without_stop_quarantines_a_returned_null_error() {
    let (engine, _, server) = setup();
    let element = refusing(true);
    let (closing, (entered, release)) = seam();
    *element.imp().closing.lock() = Some(closing);
    refusing_factory(&engine, &element, Arc::new(Counting::default()), |_| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = legacy_start_until(&server, &mut operator, entered).await;
    release.send(()).unwrap();
    assert!(operator.next().await.get("error").is_some());
    let end = until(&mut observer, |frame| frame["last_end"]["stream_id"] == id).await;
    element.imp().refuse.store(false, Ordering::Release);
    assert_end(&end, &id, "quarantined", "engine");
    assert_view(&end, "stopping", Some(&id), false);
    assert_start_fenced(&mut operator).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_legacy_start_unwind_publishes_quarantine_for_its_stop() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    *engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(1));
    let element = refusing(true);
    let (closing, (entered, release)) = seam();
    *element.imp().closing.lock() = Some(closing);
    refusing_factory(&engine, &element, Arc::new(Counting::default()), |_| {});
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = legacy_start_until(&server, &mut operator, entered).await;
    let mut stopper = stop_accepted(&server, &mut observer, &id).await;
    let end = timeout(
        Duration::from_secs(3),
        until(&mut observer, |frame| frame["last_end"]["stream_id"] == id),
    )
    .await;
    drop(release);
    assert_end(
        &end.expect("the blocked legacy unwind withheld its Stop end"),
        &id,
        "quarantined",
        "operator",
    );
    assert_custody(&server, &mut operator, &mut stopper, &id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_during_the_reassert_unwind_keeps_custody() {
    stop_during_the_legacy_unwind(Unwound::Reassert).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_during_the_audit_unwind_keeps_custody() {
    stop_during_the_legacy_unwind(Unwound::Audit).await;
}

/// PLAYING fails on its own and `fail_idle`'s first section finds no Stop; one
/// is accepted before the section that ends the identity, which re-decides.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_stop_between_the_failed_launch_sections_keeps_custody() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let element = refusing(true);
    refusing_factory(&engine, &element, Arc::new(Counting::default()), |_| {});
    let (between, go) = arm(&engine.runner.seams.failed_start_between);
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = legacy_start_until(&server, &mut operator, between).await;
    let mut stopper = stop_accepted(&server, &mut observer, &id).await;
    go.send(()).unwrap();
    assert_custody(&server, &mut operator, &mut stopper, &id).await;
    element.imp().refuse.store(false, Ordering::Release);
}

// ---- Round 4: one finish decision, custody before handback, admission ----

/// Every build sends through a counting transport; the first also carries `element`.
fn first_build_carries(
    engine: &Engine,
    element: &RefusesNull,
) -> Arc<parking_lot::Mutex<Vec<Arc<Counting>>>> {
    let transports: Arc<parking_lot::Mutex<Vec<Arc<Counting>>>> = Arc::default();
    engine.set_test_session_factory(Arc::new({
        let transports = Arc::clone(&transports);
        let element = element.clone();
        move || {
            let transport = Arc::new(Counting::default());
            let first = transports.lock().is_empty();
            transports.lock().push(Arc::clone(&transport));
            let session = Session::fake(transport);
            if first {
                session
                    .pipeline
                    .add(&element)
                    .expect("add the refusing element");
            }
            Ok(session)
        }
    }));
    transports
}

/// Opus item 2 / model N-1: an operator Stop cancels legacy L at its commit,
/// after the graph was built. The cancel exit moves L into its slot at once, so
/// L reads stopping and is never Idle-current. Scoped B, queued while the Stop's
/// pass holds lifecycle after its first section, is refused while L's release
/// is pending; after it L ends once, B streams under its own identity, and a
/// retried Stop for L touches nothing of B's.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slice1_a_cancelled_legacy_start_is_never_shadowed() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let element = glib::Object::new::<RefusesNull>();
    let (closing, (releasing, release)) = seam();
    *element.imp().closing.lock() = Some(closing);
    let transports = first_build_carries(&engine, &element);
    let (commit_entered, at_commit) = oneshot::channel::<()>();
    let (commit_resume, commit_held) = oneshot::channel::<()>();
    *engine.start_commit_barrier.lock() = Some((commit_entered, commit_held));
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    operator
        .send("start", serde_json::to_value(race_start_params()).unwrap())
        .await;
    timeout(BOUND, at_commit).await.unwrap().unwrap();
    let l = view(&server).await["stream_id"].clone();
    // The Stop's pass waits before it decides, so the cancel exit acts alone.
    let (parked, go) = arm(&engine.runner.seams.pass_start);
    let mut stopper = stop_accepted(&server, &mut observer, &l).await;
    reached(parked).await;
    commit_resume.send(()).unwrap();
    let started = operator.next().await;
    assert!(started.get("error").is_some(), "{started}");
    assert_view(&view(&server).await, "stopping", Some(&l), false);
    assert!(
        engine.inner.lock().legacy_stream.is_none(),
        "L stayed current after its cancel exit"
    );
    reached(releasing).await;

    let (decided, resume) = arm(&engine.runner.seams.after_step0);
    go.send(()).unwrap();
    reached(decided).await;
    let mut successor = Peer::connect(&server).await;
    let b = successor.prepare().await;
    successor.send("start", start_with(&b)).await;
    resume.send(()).unwrap();
    let refused = successor.next().await;
    assert_eq!(
        refused["error"]["data"]["code"], "cerastream.state.already_streaming",
        "{refused}"
    );

    release.send(()).unwrap();
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
    let b = start_scoped(&mut successor).await;
    let retry = stopper
        .call("stop", json!({"attempt_id": l, "cause": "operator"}))
        .await;
    assert_eq!(retry["result"]["outcome"], "not_target", "{retry}");
    assert_view(&view(&server).await, "streaming", Some(&b), false);
    let b_transport = transports.lock().last().cloned().unwrap();
    sends_through(&engine, &b_transport).await;
}

/// Model C2 / owner R2: a client Stop accepted while a legacy Start waits at its
/// commit cuts in as an operator Stop does. The Start is cancelled, no frame
/// reads Streaming after the Stop replied `retiring`, and L ends with its cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_client_stop_cuts_into_an_in_flight_start() {
    let (engine, _, server) = setup();
    let (commit_entered, at_commit) = oneshot::channel::<()>();
    let (commit_resume, commit_held) = oneshot::channel::<()>();
    *engine.start_commit_barrier.lock() = Some((commit_entered, commit_held));
    let (mut observer, _) = observe(&server).await;
    let (mut watch, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    operator
        .send("start", serde_json::to_value(race_start_params()).unwrap())
        .await;
    timeout(BOUND, at_commit).await.unwrap().unwrap();
    let l = view(&server).await["stream_id"].clone();
    budget(&engine, 0);
    let mut stopper = Peer::connect(&server).await;
    let replied = stopper
        .call("stop", json!({"attempt_id": l, "cause": "client"}))
        .await;
    assert_eq!(replied["result"]["outcome"], "retiring", "{replied}");
    budget(&engine, 30_000);
    commit_resume.send(()).unwrap();
    let started = operator.next().await;
    assert!(
        started.get("error").is_some(),
        "the Start committed after its Stop replied: {started}"
    );
    let ended = until(&mut observer, |frame| frame["last_end"]["stream_id"] == l).await;
    assert_end(&ended, &l, "released", "client");
    let frames = statuses(&engine, &mut watch).await;
    assert!(
        frames.iter().all(|frame| frame["state"] != "streaming"),
        "Streaming after the Stop replied retiring: {frames:?}"
    );
}

/// GPT medium 3 / model C4: PLAYING fails on its own and the first section finds
/// no Stop; one is accepted before the section that ends the identity. The idle
/// preview was not rearmed ahead of that decision, and the graph's failed NULL
/// keeps its handback from ever rearming it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_the_idle_preview_rearms_only_after_custody() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let element = refusing(true);
    refusing_factory(&engine, &element, Arc::new(Counting::default()), |_| {});
    let (between, go) = arm(&engine.runner.seams.failed_start_between);
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let id = legacy_start_until(&server, &mut operator, between).await;
    assert!(
        engine.preview_leg.session_active(),
        "the idle preview rearmed before the custody decision"
    );
    let mut stopper = stop_accepted(&server, &mut observer, &id).await;
    go.send(()).unwrap();
    assert_custody(&server, &mut operator, &mut stopper, &id).await;
    assert!(
        engine.preview_leg.session_active(),
        "the idle preview rearmed over an unproved graph"
    );
    element.imp().refuse.store(false, Ordering::Release);
}

/// Defensive invariant (S1), not a production order: a current identity alone
/// fences a fresh Start, with no graph, slot or non-Idle state beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_current_identity_alone_fences_a_fresh_start() {
    let (engine, _, server) = setup();
    engine.inner.lock().legacy_stream =
        Some(crate::engine::start_attempt::LegacyStream::new().unwrap());
    let mut operator = Peer::connect(&server).await;
    assert_start_fenced(&mut operator).await;
}

/// Defensive invariant, not a production order (S1 keeps another identity's
/// media from existing beside a retained one): a cutting Stop for a retained
/// identity closes only its slot's media, never the current rebuild's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_cut_in_for_a_retained_identity_touches_only_its_slot() {
    let (engine, _, _server) = setup();
    let _commit = install_fence(&engine);
    let retained = crate::engine::start_attempt::LegacyStream::new().unwrap();
    let id = json!(retained.id);
    let other = Arc::new(cerastream_transport::ReconnectCancel::default());
    {
        let mut inner = engine.inner.lock();
        inner.retiring.as_mut().unwrap().track_legacy(retained);
        inner.rebuild_cancel = Some((Arc::clone(&other), crate::engine::authority::CutIn::Launch));
    }
    let mut stop = Box::pin(engine.stop_impl(targeted(&id, StopCause::Operator)));
    assert!(
        timeout(Duration::ZERO, &mut stop).await.is_err(),
        "the Stop waits for its release"
    );
    assert!(
        engine
            .inner
            .lock()
            .retiring
            .as_ref()
            .and_then(|slot| slot.retained_record())
            .is_some_and(|record| record.accepted()),
        "the Stop matched the retained identity"
    );
    assert!(
        other.check().is_ok(),
        "a retained identity's Stop cut another rebuild"
    );
}

/// Model R6-3 (INV-FS): a scoped Start B fails at connect with its graph built
/// and exits through verified custody; its slot is reaped and B's end published.
/// A legacy Start L is then claimed and held before its own admission, and a
/// client Stop of L is accepted there. B's launch token left with B's failed
/// launch, so L's Stop finds no foreign token to cancel. In this order the stale
/// cancel had no effect to observe: once B's graph was built the token became
/// B's egress reconnect cancel, which B's own retirement already fired.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice1_a_later_stop_never_reaches_a_failed_launchs_token() {
    let (engine, _, server) = setup();
    budget(&engine, 30_000);
    let (dialing, dial) = mpsc::channel();
    let (fail, failing) = mpsc::channel();
    let dialer = Arc::new(Dial {
        dialing: parking_lot::Mutex::new(Some(dialing)),
        fail: parking_lot::Mutex::new(Some(failing)),
    });
    let builds = AtomicUsize::new(0);
    engine.set_test_session_factory(Arc::new(move || {
        let transport: Arc<dyn Transport> = if builds.fetch_add(1, Ordering::SeqCst) == 0 {
            Arc::clone(&dialer) as Arc<dyn Transport>
        } else {
            Arc::new(Counting::default())
        };
        Ok(Session::fake(transport))
    }));
    let (mut observer, _) = observe(&server).await;
    let mut operator = Peer::connect(&server).await;
    let b = operator.prepare().await;
    operator.send("start", start_with(&b)).await;
    reached(dial).await;
    let token = engine
        .inner
        .lock()
        .rebuild_cancel
        .as_ref()
        .map(|(token, _)| Arc::clone(token))
        .expect("B's launch token");
    fail.send(()).unwrap();
    let failed = operator.next().await;
    assert!(failed.get("error").is_some(), "{failed}");
    until_reaping(&engine, &mut observer, |frame| {
        frame["last_end"]["stream_id"] == b
    })
    .await;
    assert!(
        token.check().is_err(),
        "B's retirement fires its egress reconnect cancel, which is the launch token"
    );
    let (at_admission, resume) = barrier(&engine.runner.seams.before_admission);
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
    assert!(
        engine
            .inner
            .lock()
            .rebuild_cancel
            .as_ref()
            .is_none_or(|(installed, _)| !Arc::ptr_eq(installed, &token)),
        "B's failed launch token was still installed when L's Stop was accepted"
    );
    resume.send(()).unwrap();
    let started = operator.next().await;
    assert!(started.get("error").is_some(), "{started}");
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "released", "{stopped}");
}
