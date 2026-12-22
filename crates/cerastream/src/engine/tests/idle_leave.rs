//! Leaving for a restart and starting a stream exclude each other: whichever comes
//! first wins, and the other finds an engine that is running or one that is gone.

use super::*;

/// Count the graphs a server's engine builds.
fn count_builds(engine: &Engine) -> Arc<AtomicUsize> {
    let builds = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&builds);
    let (_, factory) = lifecycle_probe(Duration::ZERO);
    engine.set_test_session_factory(Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        factory()
    }));
    builds
}

/// The engine must refuse to leave.
#[track_caller]
fn assert_stays(engine: &Engine, why: &str) {
    assert!(!engine.leave_if_idle(), "left while {why}");
    assert!(!engine.is_idle(), "idle while {why}");
    assert!(!engine.leaving());
}

/// The peer reads the end of the connection, not a reply.
async fn assert_closed_without_a_reply(peer: &mut Peer) {
    let mut line = String::new();
    let read = timeout(Duration::from_secs(5), peer.read.read_line(&mut line));
    assert_eq!(read.await.unwrap().unwrap(), 0, "{line}");
}

fn legacy_start() -> Value {
    serde_json::to_value(race_start_params()).unwrap()
}

#[tokio::test]
async fn a_start_after_the_engine_left_finds_it_gone() {
    let (engine, _, server) = setup();
    let builds = count_builds(&engine);
    let mut peers = Vec::new();
    for _ in 0..4 {
        peers.push(Peer::connect(&server).await);
    }
    peers[0].call("get-capabilities", Value::Null).await;
    assert!(engine.is_idle());
    assert!(engine.leave_if_idle());
    assert!(!engine.leave_if_idle(), "it leaves once");
    let requests = [
        ("prepare-start", Value::Null),
        ("start", legacy_start()),
        ("stop", Value::Null),
        ("change-config", json!({"max_bitrate_kbps": 4000})),
    ];
    for (peer, (method, params)) in peers.iter_mut().zip(requests) {
        peer.send(method, params).await;
        assert_closed_without_a_reply(peer).await;
    }
    // Reading still works until the process ends.
    let mut reader = Peer::connect(&server).await;
    let reply = reader.call("get-capabilities", Value::Null).await;
    assert!(reply["result"].is_object(), "{reply}");
    assert_eq!(builds.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_prepared_start_keeps_the_engine_until_it_has_streamed_and_stopped() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let id = launch.prepare().await;
    assert_stays(&engine, "a Start is prepared");
    let started = launch.call("start", start_with(&id)).await;
    assert_eq!(started["result"]["attempt_id"], id, "{started}");
    assert_stays(&engine, "it streams");
    let stopped = launch.call("stop", Value::Null).await;
    assert_eq!(stopped["result"]["state"], "idle", "{stopped}");
    timeout(Duration::from_secs(5), async {
        while !engine.is_idle() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the engine never became idle again");
    assert!(engine.leave_if_idle());
}

#[tokio::test]
async fn a_cancelled_start_gives_the_engine_back() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let id = launch.prepare().await;
    assert_stays(&engine, "a Start is prepared");
    launch
        .call("cancel-start", json!({ "attempt_id": id }))
        .await;
    assert!(engine.leave_if_idle());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_being_built_keeps_the_engine() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    launch.call("get-capabilities", Value::Null).await;
    let (entered, at_commit) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    *engine.start_commit_barrier.lock() = Some((entered, held));
    launch.send("start", legacy_start()).await;
    timeout(Duration::from_secs(5), at_commit)
        .await
        .expect("the Start never reached its commit")
        .unwrap();
    assert!(!engine.leave_if_idle() && !engine.leaving());
    resume.send(()).unwrap();
    let started = launch.next().await;
    assert!(started["result"].is_object(), "{started}");
}

#[tokio::test]
async fn a_start_still_validating_keeps_the_engine() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    let id = launch.prepare().await;
    let (entered, observed) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *engine.start_validation_barrier.lock() = Some((entered, resume));
    launch.send("start", start_with(&id)).await;
    timeout(Duration::from_secs(5), observed)
        .await
        .unwrap()
        .unwrap();
    assert_stays(&engine, "a Start is validating");
    release.send(()).unwrap();
    let started = launch.next().await;
    assert_eq!(started["result"]["attempt_id"], id, "{started}");
}

/// Either order, decided by the threads: never both, never neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_racing_start_and_restart_have_exactly_one_winner() {
    let mut left_first = 0;
    for round in 0..60 {
        let (engine, _, server) = setup();
        let builds = count_builds(&engine);
        let mut launch = Peer::connect(&server).await;
        launch.call("get-capabilities", Value::Null).await;
        let leaver = Arc::clone(&engine);
        let leaving = tokio::task::spawn_blocking(move || {
            std::thread::sleep(Duration::from_micros(round * 10));
            leaver.leave_if_idle()
        });
        launch.send("start", legacy_start()).await;
        let left = leaving.await.unwrap();
        if left {
            left_first += 1;
            assert_closed_without_a_reply(&mut launch).await;
        } else {
            let started = launch.next().await;
            assert!(started["result"].is_object(), "round {round}: {started}");
        }
        assert_eq!(builds.load(Ordering::SeqCst), usize::from(!left));
    }
    println!("the restart came first in {left_first} of 60 rounds");
}

#[tokio::test]
async fn an_admitted_job_keeps_the_engine() {
    let (engine, _, _server) = setup();
    let job = engine.lifecycle_jobs.admit().unwrap();
    assert!(!engine.leave_if_idle());
    assert!(!engine.leaving());
    drop(job);
    assert!(engine.leave_if_idle());
    assert!(engine.lifecycle_jobs.admit().is_err());
}

#[tokio::test]
async fn work_that_is_no_request_keeps_the_engine() {
    let (engine, _, _server) = setup();
    let lifecycle = engine.lifecycle.lock().await;
    assert!(!engine.leave_if_idle());
    drop(lifecycle);
    assert!(engine.leave_if_idle());
}

#[tokio::test]
async fn an_ordinary_shutdown_still_answers_and_is_not_a_restart() {
    let (engine, _, server) = setup();
    let mut launch = Peer::connect(&server).await;
    launch.call("get-capabilities", Value::Null).await;
    engine.shutdown().await;
    assert!(!engine.leave_if_idle() && !engine.leaving());
    let refused = launch.call("start", legacy_start()).await;
    assert_eq!(
        refused["error"]["message"], "internal engine error: engine is shutting down",
        "{refused}"
    );
}
