use super::*;
use gstreamer_app as gst_app;

mod gated_pipeline {
    use super::*;

    #[derive(Default)]
    pub struct Pipeline {
        pub(in super::super) send: parking_lot::Mutex<Option<(Hold, mpsc::Sender<bool>)>>,
        pub(super) closing: parking_lot::Mutex<Option<Hold>>,
    }

    #[glib::object_subclass]
    impl ObjectSubclass for Pipeline {
        const NAME: &'static str = "CerastreamStopTestGatedPipeline";
        type Type = super::GatedPipeline;
        type ParentType = gst::Pipeline;
    }

    impl ObjectImpl for Pipeline {}
    impl GstObjectImpl for Pipeline {}
    impl BinImpl for Pipeline {}
    impl PipelineImpl for Pipeline {}

    impl ElementImpl for Pipeline {
        fn change_state(
            &self,
            step: gst::StateChange,
        ) -> Result<gst::StateChangeSuccess, gst::StateChangeError> {
            if step == gst::StateChange::ReadyToNull {
                let hold = self.closing.lock().take();
                if let Some((entered, release)) = hold {
                    entered.send(()).unwrap();
                    let _opened = release.recv();
                }
            }
            self.parent_change_state(step)
        }

        fn send_event(&self, event: gst::Event) -> bool {
            if event.type_() != gst::EventType::Eos {
                return self.parent_send_event(event);
            }
            let gate = self.send.lock().take();
            if let Some(((entered, release), exited)) = gate {
                entered.send(()).unwrap();
                let _released = release.recv();
                let sent = self.parent_send_event(event);
                exited.send(sent).unwrap();
                return sent;
            }
            self.parent_send_event(event)
        }
    }
}

glib::wrapper! {
    pub struct GatedPipeline(ObjectSubclass<gated_pipeline::Pipeline>)
        @extends gst::Pipeline, gst::Bin, gst::Element, gst::Object;
}

/// A slot deadline just after the native EOS cutoff: an EOS that is never
/// confirmed is quarantined by the slot, not by the cutoff.
const PAST_EOS_CUTOFF: Duration =
    crate::engine::teardown::NATIVE_EOS_LIMIT.saturating_add(Duration::from_millis(300));

/// The gate lives outside the runtime so ordinary runtime Drop is also tested.
/// On failure the controller still releases the native call and joins the runtime.
#[test]
fn stop_quarantines_a_blocked_eos_send_without_holding_runtime_shutdown() {
    gst::init().unwrap();
    let pipeline: GatedPipeline = glib::Object::new();
    let (gate, (entered, release)) = seam();
    let (exited, send_done) = mpsc::channel();
    *pipeline.imp().send.lock() = Some((gate, exited));
    let (finished, shutdown) = mpsc::channel();
    std::thread::scope(|scope| {
        let runtime = scope.spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let (engine, _, server) = setup();
                *engine.runner.seams.retirement_limit.lock() = Some(PAST_EOS_CUTOFF);
                let (id, _eos) = install_playing(&engine, pipeline.upcast_ref(), false).await;
                let (mut observer, _) = observe(&server).await;
                let mut stop = Peer::connect(&server).await;
                stop.send("stop", json!({"attempt_id": id, "cause": "operator"}))
                    .await;
                reached(entered).await;
                let end = timeout(
                    4 * Duration::from_millis(crate::engine::teardown::DRAIN_EOS_MS),
                    until(&mut observer, |frame| frame["last_end"]["stream_id"] == id),
                )
                .await
                .expect("Stop did not publish an end while native EOS dispatch was blocked");
                assert_end(&end, &id, "quarantined", "operator");
                assert_view(&end, "stopping", Some(&id), false);
                assert_eq!(stop.next().await["result"]["outcome"], "quarantined");
                assert_start_fenced(&mut stop).await;
            });
            drop(runtime);
            finished.send(()).unwrap();
        });
        let stopped_while_held = shutdown.recv_timeout(BOUND);
        drop(release);
        let exited = send_done.recv_timeout(BOUND);
        let result = runtime.join();
        pipeline.set_state(gst::State::Null).unwrap();
        result.unwrap();
        exited.expect("the EOS call exited after the gate opened");
        stopped_while_held.expect("the runtime waited on the blocked EOS call");
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_releases_after_eos_reaches_the_playing_sink() {
    check_release(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_releases_after_a_late_sink_eos_misses_the_drain_deadline() {
    check_release(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnecting_the_stop_caller_does_not_cancel_eos_or_release() {
    check_release(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_quarantines_a_blocked_sink_probe_without_requesting_null() {
    let (engine, _, server) = setup();
    *engine.runner.seams.retirement_limit.lock() = Some(PAST_EOS_CUTOFF);
    let pipeline: GatedPipeline = glib::Object::new();
    let (id, _) = install_playing(&engine, pipeline.upcast_ref(), true).await;
    let (hold, (entered, release)) = seam();
    let sink = engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .program_sink
        .clone();
    crate::engine::teardown::SINK_PROBE_HOLDS
        .lock()
        .push((sink, hold));
    let (closing, (at_null, allow_null)) = seam();
    *pipeline.imp().closing.lock() = Some(closing);
    let (mut observer, _) = observe(&server).await;
    let mut peer = Peer::connect(&server).await;
    peer.send("stop", json!({"attempt_id": id, "cause": "operator"}))
        .await;
    reached(entered).await;
    let end = timeout(
        Duration::from_secs(3),
        until(&mut observer, |f| f["last_end"]["stream_id"] == id),
    )
    .await;
    let null_while_blocked = at_null.try_recv().is_ok();
    drop(release);
    drop(allow_null);
    pipeline.set_state(gst::State::Null).unwrap();
    assert_end(
        &end.expect("blocked sink observation held the end"),
        &id,
        "quarantined",
        "operator",
    );
    assert!(
        !null_while_blocked,
        "NULL raced with the native observation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_quarantine_closes_media_before_the_end_is_observable() {
    let (engine, _, server) = setup();
    *engine.runner.seams.retirement_limit.lock() = Some(PAST_EOS_CUTOFF);
    let pipeline: GatedPipeline = glib::Object::new();
    let (id, _) = install_playing(&engine, pipeline.upcast_ref(), true).await;
    let media = engine.inner.lock().session.as_ref().unwrap().egress.clone();
    let (gate, (entered, release)) = seam();
    let (returned, done) = mpsc::channel();
    *pipeline.imp().send.lock() = Some((gate, returned));
    let (mut observer, _) = observe(&server).await;
    let mut peer = Peer::connect(&server).await;
    peer.send("stop", json!({"attempt_id": id, "cause": "client"}))
        .await;
    reached(entered).await;
    assert!(
        !media.sends_closed.load(Ordering::Acquire),
        "an orderly client Stop may still drain its tail"
    );
    let end = until(&mut observer, |f| f["last_end"]["stream_id"] == id).await;
    let closed_at_end = media.sends_closed.load(Ordering::Acquire);
    release.send(()).unwrap();
    done.recv_timeout(BOUND).unwrap();
    pipeline.set_state(gst::State::Null).unwrap();
    assert_end(&end, &id, "quarantined", "client");
    assert!(closed_at_end, "a quarantined session still admits sends");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_without_a_prior_stop_quarantines_a_blocked_legacy_eos() {
    let (engine, _, server) = setup();
    *engine.runner.seams.retirement_limit.lock() = Some(PAST_EOS_CUTOFF);
    let pipeline: GatedPipeline = glib::Object::new();
    let (id, _) = install_playing(&engine, pipeline.upcast_ref(), true).await;
    let (gate, (entered, release)) = seam();
    let (returned, done) = mpsc::channel();
    *pipeline.imp().send.lock() = Some((gate, returned));
    let (mut observer, _) = observe(&server).await;
    let shutdown = tokio::spawn(async move { engine.shutdown().await });
    reached(entered).await;
    let end = timeout(
        Duration::from_secs(3),
        until(&mut observer, |f| f["last_end"]["stream_id"] == id),
    )
    .await;
    release.send(()).unwrap();
    done.recv_timeout(BOUND).unwrap();
    timeout(BOUND, shutdown).await.unwrap().unwrap();
    pipeline.set_state(gst::State::Null).unwrap();
    assert_end(
        &end.expect("legacy shutdown never published its end"),
        &id,
        "quarantined",
        "engine",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_quarantines_if_program_null_does_not_return() {
    let (engine, _, server) = setup();
    let pipeline: GatedPipeline = glib::Object::new();
    let (id, _) = install_playing(&engine, pipeline.upcast_ref(), false).await;
    *engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(1));
    let (closing, (entered, release)) = seam();
    *pipeline.imp().closing.lock() = Some(closing);
    let (mut observer, _) = observe(&server).await;
    let mut peer = Peer::connect(&server).await;
    peer.send("stop", json!({"attempt_id": id, "cause": "operator"}))
        .await;
    reached(entered).await;
    let end = timeout(
        Duration::from_secs(3),
        until(&mut observer, |f| f["last_end"]["stream_id"] == id),
    )
    .await;
    drop(release);
    pipeline.set_state(gst::State::Null).unwrap();
    assert_end(
        &end.expect("blocked NULL held the end"),
        &id,
        "quarantined",
        "operator",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_quarantines_if_capture_and_preview_handback_never_acknowledges() {
    let (engine, _, server) = setup();
    let mut peer = Peer::connect(&server).await;
    let id = start_legacy(&server, &mut peer).await;
    *engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(1));
    let (entered, release) = arm(&engine.runner.seams.handback);
    let (mut observer, _) = observe(&server).await;
    peer.send("stop", json!({"attempt_id": id, "cause": "operator"}))
        .await;
    reached(entered).await;
    let end = timeout(
        Duration::from_secs(3),
        until(&mut observer, |f| f["last_end"]["stream_id"] == id),
    )
    .await;
    release.send(()).unwrap();
    assert_end(
        &end.expect("blocked handback held the end"),
        &id,
        "quarantined",
        "operator",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_stop_publishes_quarantine_while_preview_rearm_is_held() {
    let (engine, _, server) = setup();
    let mut peer = Peer::connect(&server).await;
    let id = start_legacy(&server, &mut peer).await;
    let (mut observer, _) = observe(&server).await;
    let (gate, (entered, release)) = seam();
    let gate = parking_lot::Mutex::new(Some(gate));
    engine.preview_leg.set_idle_builder(Box::new(move |_| {
        let blocked = gate.lock().take();
        if let Some((entered, release)) = blocked {
            entered.send(()).unwrap();
            let _released = release.recv();
        }
        crate::engine::IdleBuildOutcome::Failed(crate::engine::PreviewSourceFailure::DeviceBusy)
    }));
    engine.preview_leg_control().activate(Some("camera"));
    budget(&engine, 0);
    *engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(1));
    peer.send("stop", Value::Null).await;
    reached(entered).await;
    assert!(
        peer.next().await.get("error").is_some(),
        "unverified release"
    );
    let end = timeout(
        Duration::from_secs(3),
        until(&mut observer, |f| f["last_end"]["stream_id"] == id),
    )
    .await;
    drop(release);
    let end = end.expect("ordinary Stop did not publish while preview rearm held");
    assert_end(&end, &id, "quarantined", "client");
    assert_view(&end, "stopping", Some(&id), false);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn targeted_stop_publishes_quarantine_while_lifecycle_is_held() {
    let (engine, _, server) = setup();
    let mut operator = Peer::connect(&server).await;
    let id = start_legacy(&server, &mut operator).await;
    let (mut observer, _) = observe(&server).await;
    budget(&engine, 50);
    *engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(1));
    let lifecycle = engine.lifecycle.lock().await;
    let mut stopper = stop_accepted(&server, &mut observer, &id).await;
    assert_eq!(stopper.next().await["result"]["outcome"], "retiring");
    let end = timeout(
        Duration::from_secs(3),
        until(&mut observer, |f| f["last_end"]["stream_id"] == id),
    )
    .await;
    drop(lifecycle);
    let end = end.expect("accepted Stop did not publish with lifecycle held");
    assert_end(&end, &id, "quarantined", "operator");
    assert_view(&end, "stopping", Some(&id), false);
    assert_start_fenced(&mut operator).await;
}

async fn check_release(withhold_eos: bool, disconnect: bool) {
    let (engine, _, server) = setup();
    let pipeline: GatedPipeline = glib::Object::new();
    let (id, eos) = install_playing(&engine, pipeline.upcast_ref(), withhold_eos).await;
    let (mut observer, _) = observe(&server).await;
    let (gate, (entered, release)) = seam();
    let (exited, send_done) = mpsc::channel();
    *pipeline.imp().send.lock() = Some((gate, exited));
    let mut stop = Peer::connect(&server).await;
    stop.send("stop", json!({"attempt_id": id, "cause": "operator"}))
        .await;
    reached(entered).await;
    let stop = if disconnect {
        drop(stop);
        None
    } else {
        Some(stop)
    };
    release.send(()).unwrap();
    assert!(
        tokio::task::spawn_blocking(move || send_done.recv_timeout(BOUND))
            .await
            .unwrap()
            .expect("EOS dispatch returned"),
        "the pipeline refused the EOS event"
    );

    let end = until(&mut observer, |frame| frame["last_end"]["stream_id"] == id).await;
    assert_end(&end, &id, "released", "operator");
    assert_view(&end, "idle", None, true);
    assert_eq!(pipeline.current_state(), gst::State::Null);
    if let Some(mut stop) = stop {
        assert_eq!(stop.next().await["result"]["outcome"], "released");
    }
    if withhold_eos {
        assert!(
            eos.try_recv().is_err(),
            "the sink unexpectedly received EOS"
        );
    } else {
        let state = eos.try_recv().expect("EOS reached the sink before release");
        assert_eq!(state, gst::State::Playing, "EOS must precede NULL");
    }
}

pub(super) async fn install_playing(
    engine: &Engine,
    pipeline: &gst::Pipeline,
    withhold_eos: bool,
) -> (Value, mpsc::Receiver<gst::State>) {
    let src = gst::ElementFactory::make("videotestsrc")
        .property("is-live", true)
        .build()
        .unwrap();
    let sink = gst_app::AppSink::builder().sync(false).build();
    pipeline.add_many([&src, sink.upcast_ref()]).unwrap();
    src.link(&sink).unwrap();
    if withhold_eos {
        sink.static_pad("sink")
            .unwrap()
            .add_probe(gst::PadProbeType::EVENT_DOWNSTREAM, |_, info| {
                if info
                    .event()
                    .is_some_and(|event| event.type_() == gst::EventType::Eos)
                {
                    gst::PadProbeReturn::Drop
                } else {
                    gst::PadProbeReturn::Ok
                }
            })
            .expect("install EOS hold");
    }
    let (flowing, sample) = oneshot::channel();
    let (eos, observed) = mpsc::channel();
    let mut flowing = Some(flowing);
    let weak = pipeline.downgrade();
    sink.set_callbacks(
        gst_app::AppSinkCallbacks::builder()
            .new_sample(move |sink| {
                sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                if let Some(flowing) = flowing.take() {
                    let _observer = flowing.send(());
                }
                Ok(gst::FlowSuccess::Ok)
            })
            .eos(move |_| {
                if let Some(pipeline) = weak.upgrade() {
                    let _observer = eos.send(pipeline.current_state());
                }
            })
            .build(),
    );
    pipeline.set_state(gst::State::Playing).unwrap();
    timeout(BOUND, sample).await.expect("first sample").unwrap();
    assert!(!sink.is_eos(), "the program must still be flowing");
    let mut session = Session::fake(Arc::new(Counting::default()));
    session.pipeline = pipeline.clone();
    session.program_sink = sink.upcast();
    let mut owner = crate::engine::start_attempt::LegacyStream::new().unwrap();
    owner.mark_committed();
    let id = json!(owner.id);
    let mut inner = engine.inner.lock();
    inner.state = cerastream_ipc::messages::StreamState::Streaming;
    inner.legacy_stream = Some(owner);
    inner.session = Some(session);
    (id, observed)
}

/// A targeted Stop of a playing stream whose EOS send is held, left until well
/// past the native cutoff. Returns what the test needs to let the send go.
async fn stop_past_the_eos_cutoff(
    engine: &Engine,
    server: &Server,
    pipeline: &GatedPipeline,
) -> (Value, mpsc::Sender<()>, mpsc::Receiver<bool>, Peer) {
    let (id, _) = install_playing(engine, pipeline.upcast_ref(), false).await;
    let media = engine.inner.lock().session.as_ref().unwrap().egress.clone();
    let (gate, (entered, release)) = seam();
    let (returned, done) = mpsc::channel();
    *pipeline.imp().send.lock() = Some((gate, returned));
    let (observer, _) = observe(server).await;
    let mut peer = Peer::connect(server).await;
    peer.send("stop", json!({"attempt_id": id, "cause": "client"}))
        .await;
    reached(entered).await;
    supervised(engine, PAST_EOS_CUTOFF, |engine| {
        assert!(!engine.watchdog_healthy(), "the fence opened on a guess");
    })
    .await;
    assert!(
        media.sends_closed.load(Ordering::Acquire),
        "a Stop past its EOS cutoff still admits sends"
    );
    assert_ne!(
        pipeline.current_state(),
        gst::State::Null,
        "NULL raced the outstanding EOS send"
    );
    (id, release, done, observer)
}

/// Supervision's own tick, as the run loop drives it, with `check` after each.
async fn supervised(engine: &Engine, span: Duration, check: impl Fn(&Engine)) {
    let end = std::time::Instant::now() + span;
    while std::time::Instant::now() < end {
        engine.session_retirement_tick();
        check(engine);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn healthy_again(engine: &Engine) -> bool {
    timeout(BOUND, async {
        while !engine.watchdog_healthy() {
            engine.session_retirement_tick();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_eos_confirmed_after_the_cutoff_releases_the_stream() {
    let (engine, _, server) = setup();
    let pipeline: GatedPipeline = glib::Object::new();
    let (id, release, done, mut observer) =
        stop_past_the_eos_cutoff(&engine, &server, &pipeline).await;
    release.send(()).unwrap();
    assert!(done.recv_timeout(BOUND).expect("the EOS send returned"));
    let lifted = healthy_again(&engine).await;
    let state = pipeline.current_state();
    pipeline.set_state(gst::State::Null).unwrap();
    assert!(
        lifted,
        "a confirmed end of stream left the engine to its watchdog"
    );
    assert_eq!(state, gst::State::Null, "the fence lifted before NULL");
    let end = until(&mut observer, |f| f["last_end"]["stream_id"] == id).await;
    assert_end(&end, &id, "released", "client");
    assert_view(&end, "idle", None, true);
    let mut peer = Peer::connect(&server).await;
    start_legacy(&server, &mut peer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_eos_never_confirmed_stays_fenced_for_the_watchdog() {
    let (engine, _, server) = setup();
    let pipeline: GatedPipeline = glib::Object::new();
    *engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(3));
    let (id, release, done, mut observer) =
        stop_past_the_eos_cutoff(&engine, &server, &pipeline).await;
    let end = until(&mut observer, |f| f["last_end"]["stream_id"] == id).await;
    assert_end(&end, &id, "quarantined", "client");
    assert_view(&end, "stopping", Some(&id), false);
    let fenced = |engine: &Engine| {
        assert!(!engine.watchdog_healthy(), "the fence opened on a guess");
    };
    supervised(&engine, Duration::from_millis(500), fenced).await;
    let state = pipeline.current_state();
    let mut peer = Peer::connect(&server).await;
    assert_start_fenced(&mut peer).await;
    // A published quarantine is final for this process: clients wait for its
    // replacement, so a still later end must not keep the process alive.
    release.send(()).unwrap();
    done.recv_timeout(BOUND).unwrap();
    supervised(&engine, Duration::from_millis(500), fenced).await;
    pipeline.set_state(gst::State::Null).unwrap();
    assert_ne!(
        state,
        gst::State::Null,
        "NULL raced the outstanding EOS send"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_eos_without_a_verified_null_is_not_a_release() {
    let (engine, _, server) = setup();
    let pipeline: GatedPipeline = glib::Object::new();
    *engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(4));
    let (closing, (at_null, allow_null)) = seam();
    *pipeline.imp().closing.lock() = Some(closing);
    let (id, release, done, mut observer) =
        stop_past_the_eos_cutoff(&engine, &server, &pipeline).await;
    release.send(()).unwrap();
    done.recv_timeout(BOUND).unwrap();
    reached(at_null).await;
    let end = until(&mut observer, |f| f["last_end"]["stream_id"] == id).await;
    let healthy = engine.watchdog_healthy();
    drop(allow_null);
    pipeline.set_state(gst::State::Null).unwrap();
    assert_end(&end, &id, "quarantined", "client");
    assert!(!healthy, "the fence opened before NULL was verified");
}
