//! A camera of the picture in picture is out, and the streamer goes on with the other one
//! alone, in a size it does not play in. The change is taken back, and what was on air
//! before it goes back on air: the picture in picture itself cannot start.

use super::*;
use cerastream_ipc::events::SuspensionKind;

/// `camera` alone in 1280x720. It does not play, so the change is taken back.
async fn alone_in_vain(engine: &Engine, camera: &str) {
    let delta = serde_json::json!(
        {"input_id": camera, "composition": null, "resolution": "1280x720"}
    );
    let applied = engine.change_config(serde_json::from_value(delta).unwrap());
    let applied = applied.await.expect("the Apply runs");
    assert_eq!(applied.phase, ConfigChangePhase::Reverted, "{applied:?}");
    assert_eq!(engine.inner.lock().state, StreamState::Streaming);
}

/// Why the page says the picture in picture is off.
fn reported(engine: &Engine) -> Option<SuspensionKind> {
    let inner = engine.inner.lock();
    let session = inner.session.as_ref().unwrap();
    session.capture_suspension.as_ref().map(|one| one.kind)
}

/// `front` alone in the old size, and the stream waits for `rear`, its main camera.
async fn stands_on_the_other_camera(engine: &Engine) {
    assert_eq!(on_air(engine), air("front", "1920x1080", &["front"]));
    assert_eq!(waiting(engine), Some(("front".into(), vec!["rear".into()])));
    assert_eq!(
        reported(engine),
        Some(SuspensionKind::CompositionPrimaryAbsent)
    );
    list(engine, "rear");
    both_run(engine, "front").await;
    resumes(engine);
}

/// The other camera has carried the stream alone for a while.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_taken_back_leaves_the_other_camera_on_air() {
    let fixture = Fixture::new();
    // The Start opens two legs, the engine's own rebuild one, then the Apply.
    let (engine, _) = main_camera_out(&fixture, &[3]).await;
    alone_in_vain(&engine, "front").await;
    stands_on_the_other_camera(&engine).await;
    engine.stop(None).await.expect("the stream stops");
}

/// The same in the 2 s before the engine goes over to the other camera by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_taken_back_right_after_the_loss_goes_over_to_the_other_camera() {
    let fixture = Fixture::new();
    let (engine, _) = streaming(&fixture, &["front", "rear"], Some("rear"), &[2]).await;
    lose(&engine, "rear", "front").await;
    as_picture_in_picture(&engine);
    alone_in_vain(&engine, "front").await;
    stands_on_the_other_camera(&engine).await;
    engine.stop(None).await.expect("the stream stops");
}

/// The main camera is back in the stream, but has not run for 3 s yet. It proves itself
/// from anew before the picture in picture returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_taken_back_before_the_main_camera_proved_itself() {
    let fixture = Fixture::new();
    // The returned camera is the fourth leg, and the Apply opens both.
    let (engine, _) = main_camera_out(&fixture, &[4, 5]).await;
    list(&engine, "rear");
    both_run(&engine, "front").await;
    alone_in_vain(&engine, "front").await;
    both_run(&engine, "front").await;
    resumes(&engine);
    engine.stop(None).await.expect("the stream stops");
}

/// The camera in the corner is the one that is out: the main one stays on air alone. Nobody
/// lost the main camera, so the page does not say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_taken_back_without_the_corner_camera_leaves_the_main_one_on_air() {
    let fixture = Fixture::new();
    let (engine, _) = streaming(&fixture, &["front", "rear"], Some("rear"), &[2]).await;
    lose(&engine, "front", "rear").await;
    as_picture_in_picture(&engine);
    alone_in_vain(&engine, "rear").await;
    assert_eq!(on_air(&engine), air("rear", "1920x1080", &["rear"]));
    assert_eq!(
        waiting(&engine),
        Some(("rear".into(), vec!["front".into()]))
    );
    assert_eq!(reported(&engine), None);

    let applied = apply_720p(&engine).await;
    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    assert_eq!(on_air(&engine), air("rear", "1280x720", &["rear"]));
    list(&engine, "front");
    both_run(&engine, "rear").await;
    resumes(&engine);
    engine.stop(None).await.expect("the stream stops");
}

/// Before the change, the streamer switched to the other camera by hand. That ended the
/// picture in picture, so it does not return with the main camera.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_taken_back_after_a_switch_by_hand_keeps_the_camera_switched_to() {
    let fixture = Fixture::new();
    let (engine, _) = main_camera_out(&fixture, &[3]).await;
    engine.inner.lock().intent.on_switch_input("front");
    alone_in_vain(&engine, "front").await;
    assert_eq!(on_air(&engine), air("front", "1920x1080", &["front"]));
    assert_eq!(reported(&engine), None);
    list(&engine, "rear");
    both_run(&engine, "front").await;
    proved_itself(&engine);
    assert_eq!(asked_for(&engine), None);
    let intended = engine.inner.lock().intent.intended.clone().unwrap();
    assert_eq!(intended.input_id.as_deref(), Some("front"));
    assert!(intended.composition.is_none());
    engine.stop(None).await.expect("the stream stops");
}

/// A successful Apply during the return dwell confirms a single-camera graph.
/// Rolling back the next change must still resume the requested pair.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_during_resume_dwell_keeps_the_pair_after_a_successful_apply() {
    let fixture = Fixture::new();
    // Two initial legs, suspension, return, two legs at 720p, then the failed Apply.
    let (engine, _) = main_camera_out(&fixture, &[6, 7]).await;
    list(&engine, "rear");
    both_run(&engine, "front").await;
    let applied = apply_720p(&engine).await;
    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    both_run(&engine, "rear").await;

    alone_in_vain(&engine, "front").await;
    both_run(&engine, "rear").await;
    let intended = engine.inner.lock().intent.intended.clone().unwrap();
    assert_eq!(intended.input_id.as_deref(), Some("rear"));
    assert_eq!(intended.composition.unwrap().secondary_input_id, "front");
    assert_eq!(on_air(&engine).unwrap().1, "1280x720");
    assert_eq!(reported(&engine), None);
    resumes(&engine);
    engine.stop(None).await.expect("the stream stops");
}
