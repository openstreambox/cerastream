//! The camera is out, its cable loose or its battery empty, and the stream stands on
//! the black standby picture or on the other camera. The streamer opens the page,
//! changes a setting and presses Apply: the stream has to stay up, and the camera has
//! to come back into it when it returns.

use super::*;
use crate::engine::composition::CompositionSession;
use crate::engine::composition_suspend::RESUME_STABLE_DWELL_MS;
use crate::engine::{SessionMode, LEG_A, STANDBY_LEG_ID};
use cerastream_ipc::messages::{CompositionConfig, CompositionLayout};

mod taken_back;

/// What the stream shows, and which cameras it waits for.
pub(super) fn waiting(engine: &Engine) -> Option<(String, Vec<String>)> {
    let inner = engine.inner.lock();
    let session = inner.session.as_ref()?;
    Some((session.active.clone(), session.degraded_inputs.clone()))
}

pub(super) async fn until(what: &str, mut reached: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !reached() {
        assert!(Instant::now() < end, "never reached: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The camera's own source reports a read error, as it does when the cable goes, and
/// `stand_in` takes its place. This ends once the camera is closed: discovery does not
/// list it again before that.
pub(super) async fn lose(engine: &Engine, id: &str, stand_in: &str) {
    let old_leg = {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        let leg = session.legs.iter().find(|leg| leg.id == id).unwrap();
        let error = gst::message::Error::builder(gst::ResourceError::Read, "camera gone")
            .src(&leg.elements[0])
            .build();
        session.pipeline.bus().unwrap().post(error).unwrap();
        leg.elements.clone()
    };
    until("the picture without the camera", || {
        waiting(engine)
            .is_some_and(|(on_air, out)| on_air == stand_in && out.iter().any(|it| it == id))
            && old_leg.iter().all(|element| element.parent().is_none())
    })
    .await;
}

fn list(engine: &Engine, id: &str) {
    *engine.device_registry_guard() = registry_with_devices(vec![camera(id)]);
}

/// Discovery lists the camera again and the ordinary recovery finds it, in a stream of
/// that size which knows `cameras`.
async fn comes_back(engine: &Engine, id: &str, size: &str, cameras: &[&str]) {
    list(engine, id);
    until("the camera is back on air", || {
        tokio::task::block_in_place(|| engine.capture_rebind_tick());
        on_air(engine) == air(id, size, cameras)
    })
    .await;
}

/// The only camera is lost and stays out until the Apply is over. `stays_listed` says
/// whether discovery still names it, and `refused` which legs are opened on it in vain.
async fn apply_on_standby(stays_listed: bool, refused: &'static [usize]) {
    let fixture = Fixture::new();
    let (engine, opened) =
        streaming_listed(&fixture, &["rear"], Some("rear"), refused, stays_listed).await;
    lose(&engine, "rear", STANDBY_LEG_ID).await;

    let applied = apply_720p(&engine).await;

    assert_eq!(applied.phase, ConfigChangePhase::Reverted, "{applied:?}");
    assert_eq!(engine.inner.lock().state, StreamState::Streaming);
    assert_eq!(
        waiting(&engine),
        Some((STANDBY_LEG_ID.into(), vec!["rear".into()]))
    );
    assert_eq!(
        opened.lock().len(),
        1 + refused.len(),
        "the Start's leg first"
    );
    comes_back(&engine, "rear", "1920x1080", &["rear"]).await;
    engine.stop(None).await.expect("the stream stops");
}

/// An HDMI input without a signal: the Apply opens it in vain, and so does its rollback.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_only_camera_sends_nothing_keeps_the_stream() {
    apply_on_standby(true, &[1, 2]).await;
}

/// A USB camera whose cable is out: there is nothing to open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_only_camera_is_unplugged_keeps_the_stream() {
    apply_on_standby(false, &[]).await;
}

/// The other camera carries the stream meanwhile. The Apply leaves it on air, in the new
/// size, and the stream goes on waiting for the picked one.
async fn apply_on_the_other_camera(stays_listed: bool, refused: &'static [usize]) {
    let fixture = Fixture::new();
    let cameras = ["front", "rear"];
    let (engine, _) =
        streaming_listed(&fixture, &cameras, Some("rear"), refused, stays_listed).await;
    lose(&engine, "rear", "front").await;

    let applied = apply_720p(&engine).await;

    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    assert_eq!(on_air(&engine), air("front", "1280x720", &["front"]));
    assert_eq!(
        waiting(&engine),
        Some(("front".into(), vec!["rear".into()]))
    );
    comes_back(&engine, "rear", "1280x720", &cameras).await;
    engine.stop(None).await.expect("the stream stops");
}

/// An HDMI input without a signal: the Start opens two legs, and the second one of the
/// Apply is opened in vain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_picked_camera_sends_nothing_stays_on_the_other_one() {
    apply_on_the_other_camera(true, &[3]).await;
}

/// A USB camera whose cable is out: only the other one is opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_picked_camera_is_unplugged_stays_on_the_other_one() {
    apply_on_the_other_camera(false, &[]).await;
}

/// The Apply picks another camera, `rear`, and that one sends nothing. The camera on air
/// stays: neither the test picture nor `front`, which nobody picked, takes its place. If it
/// does not play in the new size, the change is taken back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_that_picks_a_silent_camera_stays_on_the_one_on_air() {
    let cases: [(&'static [usize], _, _); 2] = [
        (&[4], ConfigChangePhase::Applied, ("1280x720", true)),
        (&[4, 5], ConfigChangePhase::Reverted, ("1920x1080", false)),
    ];
    for (refused, phase, (size, waits)) in cases {
        let fixture = Fixture::new();
        let cameras = ["front", "rear", "side"];
        let (engine, _) = streaming_listed(&fixture, &cameras, Some("side"), refused, true).await;
        let delta = serde_json::json!({"input_id": "rear", "resolution": "1280x720"});
        let applied = engine.change_config(serde_json::from_value(delta).unwrap());
        let applied = applied.await.expect("the Apply runs");
        assert_eq!(applied.phase, phase, "{applied:?}");
        if waits {
            assert_eq!(on_air(&engine), air("side", size, &["front", "side"]));
            comes_back(&engine, "rear", size, &["front", "side", "rear"]).await;
        } else {
            assert_eq!(on_air(&engine), air("side", size, &cameras));
        }
        engine.stop(None).await.expect("the stream stops");
    }
}

/// The picked camera is on air and does not play in the new size. That the other one does
/// is no reason to take it off air: the change is taken back, as with a single camera.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_the_picked_camera_cannot_follow_is_taken_back() {
    let fixture = Fixture::new();
    let (engine, _) = streaming(&fixture, &["front", "rear"], Some("rear"), &[3]).await;
    let applied = apply_720p(&engine).await;
    assert_eq!(applied.phase, ConfigChangePhase::Reverted, "{applied:?}");
    assert_eq!(
        on_air(&engine),
        air("rear", "1920x1080", &["front", "rear"])
    );
    engine.stop(None).await.expect("the stream stops");
}

/// The picked camera has sent nothing since the Start, so the test picture is on air. The
/// Apply does not put the other camera there either: nobody picked it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_on_the_test_picture_picks_no_camera_by_itself() {
    let fixture = Fixture::new();
    let (engine, _) =
        streaming_listed(&fixture, &["front", "rear"], Some("rear"), &[1, 3], true).await;
    assert_eq!(on_air(&engine), air(LEG_A.0, "1920x1080", &["front"]));
    let applied = apply_720p(&engine).await;
    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    assert_eq!(on_air(&engine), air(LEG_A.0, "1280x720", &["front"]));
    engine.stop(None).await.expect("the stream stops");
}

/// The picked camera is on air and the other one is unplugged. The stream the Apply starts
/// waits for that one as the old stream did: plugged in again, it is there when the picked
/// camera goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_backup_camera_is_unplugged_still_waits_for_it() {
    for picked in [Some("rear"), None] {
        let fixture = Fixture::new();
        let (engine, _) = streaming(&fixture, &["front", "rear"], picked, &[]).await;
        lose(&engine, "front", "rear").await;

        // Twice: the second one knows the camera from the first alone.
        for size in ["1280x720", "1920x1080"] {
            let delta = serde_json::from_value(serde_json::json!({"resolution": size})).unwrap();
            let applied = engine.change_config(delta).await.expect("the Apply runs");
            assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
            assert_eq!(
                waiting(&engine),
                Some(("rear".into(), vec!["front".into()])),
                "picked {picked:?}, {size}"
            );
        }
        list(&engine, "front");
        until("the backup camera is back in the stream", || {
            tokio::task::block_in_place(|| engine.capture_rebind_tick());
            on_air(&engine) == air("rear", "1920x1080", &["rear", "front"])
        })
        .await;
        lose(&engine, "rear", "front").await;
        engine.stop(None).await.expect("the stream stops");
    }
}

/// Without the Apply the same loss is harmless: the control for those above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_camera_that_was_out_comes_back_without_an_apply() {
    let fixture = Fixture::new();
    let (engine, _) = streaming(&fixture, &["rear"], Some("rear"), &[]).await;
    lose(&engine, "rear", STANDBY_LEG_ID).await;
    comes_back(&engine, "rear", "1920x1080", &["rear"]).await;
    engine.stop(None).await.expect("the stream stops");
}

/// The stream of `streaming(["front", "rear"], "rear")` as a picture in picture with `rear`
/// as its main camera, out for more than 2 s, and `front` in the corner. The compositor
/// exists on the box only, so the ordinary switch plays its part.
fn as_picture_in_picture(engine: &Engine) {
    let mut inner = engine.inner.lock();
    let config = CompositionConfig {
        rect: None,
        secondary_input_id: "front".into(),
        layout: CompositionLayout::PipTopRight,
        alpha: None,
    };
    let mut params = inner.current_params.clone().unwrap();
    params.composition = Some(config.clone());
    let session = inner.session.as_mut().unwrap();
    let compositor = session.switch.clone().unwrap();
    let mut composition = CompositionSession::new(compositor, "rear".into(), config);
    composition.mark_down_since(ago(2_100));
    session.mode = SessionMode::Composition;
    session.composition = Some(composition);
    inner.intent.on_operator_start(params.clone());
    inner.current_params = Some(params.clone());
    drop(inner);
    engine.force_known_good(params);
}

fn ago(ms: u64) -> Instant {
    Instant::now()
        .checked_sub(Duration::from_millis(ms))
        .unwrap()
}

/// The engine's own answer to the missing main camera: it rebuilds the stream around the
/// other one.
async fn suspend(engine: &Arc<Engine>) {
    engine.composition_suspend_tick();
    let (ended, end) = tokio::sync::oneshot::channel();
    let (resume, held) = std::sync::mpsc::channel();
    *engine.recovery_clear_barrier.lock() = Some((ended, held));
    assert!(engine.internal_transition_tick(&tokio::runtime::Handle::current()));
    tokio::time::timeout(Duration::from_secs(20), end)
        .await
        .expect("the rebuild ends")
        .unwrap();
    resume.send(()).unwrap();
}

/// A picture in picture whose main camera `rear` was unplugged: `front` alone is on air.
/// `refused` names the legs opened in vain.
async fn main_camera_out(fixture: &Fixture, refused: &'static [usize]) -> (Arc<Engine>, Opened) {
    let (engine, opened) = streaming(fixture, &["front", "rear"], Some("rear"), refused).await;
    lose(&engine, "rear", "front").await;
    as_picture_in_picture(&engine);
    let engine = Arc::new(engine);
    suspend(&engine).await;
    assert_eq!(on_air(&engine), air("front", "1920x1080", &["front"]));
    (engine, opened)
}

/// An Apply in another size, then one that turns the picture in picture off: both still
/// pick the missing `rear`, and leave the stream as it is.
async fn refused_without_the_main_camera(engine: &Engine, opened: &Opened) {
    let stream = || {
        let started = engine.inner.lock().counter;
        (started, opened.lock().len(), on_air(engine))
    };
    let before = stream();
    for delta in [
        serde_json::json!({"resolution": "1280x720"}),
        serde_json::json!({"composition": null}),
    ] {
        let delta = serde_json::from_value(delta).unwrap();
        let refused = engine.change_config(delta).await;
        assert!(
            matches!(&refused, Err(EngineError::DeviceNotFound(id)) if id == "rear"),
            "{refused:?}"
        );
        assert_eq!(engine.inner.lock().state, StreamState::Streaming);
        assert_eq!(stream(), before, "nothing was rebuilt");
    }
}

/// Nothing that needs the main camera can start while it is out, the old picture in picture
/// included. So the Apply is refused before the teardown, and runs once the camera is back in
/// the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_without_the_main_camera_leaves_the_other_one_on_air() {
    let fixture = Fixture::new();
    let (engine, opened) = main_camera_out(&fixture, &[]).await;
    refused_without_the_main_camera(&engine, &opened).await;
    list(&engine, "rear");
    both_run(&engine, "front").await;
    let applied = apply_720p(&engine).await;
    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    // The main camera alone for now: the picture in picture follows by itself.
    both_run(&engine, "rear").await;
    resumes(&engine);
    engine.stop(None).await.expect("the stream stops");
}

/// The same in the 2 s before the engine goes over to the other camera, and for an HDMI
/// input, which stays listed without its signal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_right_after_the_main_camera_went_leaves_the_stream_alone() {
    for listed in [false, true] {
        let fixture = Fixture::new();
        let (engine, opened) = streaming(&fixture, &["front", "rear"], Some("rear"), &[]).await;
        lose(&engine, "rear", "front").await;
        as_picture_in_picture(&engine);
        if listed {
            list(&engine, "rear");
        }
        refused_without_the_main_camera(&engine, &opened).await;
        engine.stop(None).await.expect("the stream stops");
    }
}

/// Both cameras went, one after the other: the standby picture stays on air, and the other
/// camera finds its way back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_without_both_cameras_leaves_the_standby_picture_on_air() {
    let fixture = Fixture::new();
    let (engine, opened) = main_camera_out(&fixture, &[]).await;
    lose(&engine, "front", STANDBY_LEG_ID).await;
    refused_without_the_main_camera(&engine, &opened).await;
    comes_back(&engine, "front", "1920x1080", &["front"]).await;
    engine.stop(None).await.expect("the stream stops");
}

/// The change the engine makes to the stream by itself.
fn asked_for(engine: &Engine) -> Option<(TransitionKind, StartParams)> {
    engine.composition_suspend_tick();
    let inner = engine.inner.lock();
    let pending = inner.intent.pending.as_ref()?;
    Some((pending.kind, pending.projection.clone()))
}

/// Every camera that is back has run for 3 s.
fn proved_itself(engine: &Engine) {
    let mut inner = engine.inner.lock();
    let ctx = inner.session.as_mut().unwrap().rebind.as_mut().unwrap();
    for since in ctx.committed_at.values_mut() {
        *since = ago(RESUME_STABLE_DWELL_MS);
    }
}

/// Both cameras run in the stream, `shown` on air.
async fn both_run(engine: &Engine, shown: &str) {
    until("both cameras run in the stream", || {
        tokio::task::block_in_place(|| engine.capture_rebind_tick());
        on_air(engine).is_some_and(|(active, _, mut cameras)| {
            cameras.sort();
            active == shown && cameras == ["front", "rear"]
        })
    })
    .await;
}

/// The engine goes back to the picture in picture once both cameras have run for 3 s.
fn resumes(engine: &Engine) {
    assert_eq!(
        asked_for(engine),
        None,
        "not before they have proved themselves"
    );
    proved_itself(engine);
    let (kind, picture) = asked_for(engine).expect("the picture in picture is asked for");
    assert_eq!(kind, TransitionKind::Resume);
    assert_eq!(picture.input_id.as_deref(), Some("rear"));
    assert!(picture.composition.is_some());
}

/// The unplugged main camera is plugged in again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_picture_in_picture_comes_back_with_its_main_camera() {
    let fixture = Fixture::new();
    let (engine, _) = main_camera_out(&fixture, &[]).await;
    list(&engine, "rear");
    both_run(&engine, "front").await;
    resumes(&engine);
    engine.stop(None).await.expect("the stream stops");
}

/// A loose cable or an HDMI camera that changes its mode: the picture is gone for a little
/// more than 2 s, and back by the time the engine has gone over to the other camera.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_picture_in_picture_comes_back_after_a_short_gap() {
    for stays_listed in [false, true] {
        let fixture = Fixture::new();
        let cameras = ["front", "rear"];
        let (engine, _) =
            streaming_listed(&fixture, &cameras, Some("rear"), &[], stays_listed).await;
        lose(&engine, "rear", "front").await;
        as_picture_in_picture(&engine);
        if !stays_listed {
            list(&engine, "rear");
        }
        let engine = Arc::new(engine);
        suspend(&engine).await;
        both_run(&engine, "front").await;
        resumes(&engine);
        engine.stop(None).await.expect("the stream stops");
    }
}

/// Both cameras went, as on one hub, for longer than the engine waits. The main one is back
/// first: the picture in picture needs the other one too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_picture_in_picture_comes_back_after_both_cameras_went() {
    let fixture = Fixture::new();
    let (engine, _) = streaming(&fixture, &["front", "rear"], Some("rear"), &[]).await;
    lose(&engine, "rear", "front").await;
    lose(&engine, "front", STANDBY_LEG_ID).await;
    as_picture_in_picture(&engine);
    let engine = Arc::new(engine);
    suspend(&engine).await;
    comes_back(&engine, "rear", "1920x1080", &["rear"]).await;
    proved_itself(&engine);
    assert_eq!(asked_for(&engine), None, "one camera is still out");
    list(&engine, "front");
    both_run(&engine, "rear").await;
    resumes(&engine);
    engine.stop(None).await.expect("the stream stops");
}

/// The way out while the main camera stays away: the other one alone, in the new size.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_that_picks_the_other_camera_ends_the_picture_in_picture() {
    let fixture = Fixture::new();
    let (engine, _) = main_camera_out(&fixture, &[]).await;
    let delta = serde_json::json!(
        {"input_id": "front", "composition": null, "resolution": "1280x720"}
    );
    let applied = engine.change_config(serde_json::from_value(delta).unwrap());
    let applied = applied.await.expect("the Apply runs");
    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    let (input, size, _) = on_air(&engine).unwrap();
    assert_eq!((input.as_str(), size.as_str()), ("front", "1280x720"));
    engine.stop(None).await.expect("the stream stops");
}
