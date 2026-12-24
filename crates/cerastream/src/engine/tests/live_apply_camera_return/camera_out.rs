//! The camera is out, its cable loose or its battery empty, and the stream stands on
//! the black standby picture or on the other camera. The streamer opens the page,
//! changes a setting and presses Apply: the stream has to stay up, and the camera has
//! to come back into it when it returns.

use super::*;
use crate::engine::STANDBY_LEG_ID;

/// What the stream shows, and which cameras it waits for.
fn waiting(engine: &Engine) -> Option<(String, Vec<String>)> {
    let inner = engine.inner.lock();
    let session = inner.session.as_ref()?;
    Some((session.active.clone(), session.degraded_inputs.clone()))
}

async fn until(what: &str, mut reached: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !reached() {
        assert!(Instant::now() < end, "never reached: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The camera's own source reports a read error, as it does when the cable goes, and
/// `stand_in` takes its place.
async fn lose(engine: &Engine, id: &str, stand_in: &str) {
    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        let leg = session.legs.iter().find(|leg| leg.id == id).unwrap();
        let error = gst::message::Error::builder(gst::ResourceError::Read, "camera gone")
            .src(&leg.elements[0])
            .build();
        session.pipeline.bus().unwrap().post(error).unwrap();
    }
    until("the picture without the camera", || {
        waiting(engine) == Some((stand_in.into(), vec![id.into()]))
    })
    .await;
}

fn list(engine: &Engine, id: &str) {
    *engine.device_registry_guard() = registry_with_devices(vec![camera(id)]);
}

/// Discovery lists the camera again and the ordinary recovery finds it, in a stream
/// that knows `cameras`.
async fn comes_back(engine: &Engine, id: &str, cameras: &[&str]) {
    list(engine, id);
    until("the camera is back on air", || {
        tokio::task::block_in_place(|| engine.capture_rebind_tick());
        on_air(engine) == air(id, "1920x1080", cameras)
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
    comes_back(&engine, "rear", &["rear"]).await;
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

/// The other camera carries the stream meanwhile, and goes on carrying it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_picked_camera_is_unplugged_stays_on_the_other_one() {
    let fixture = Fixture::new();
    let (engine, _) = streaming(&fixture, &["front", "rear"], Some("rear"), &[]).await;
    lose(&engine, "rear", "front").await;

    let applied = apply_720p(&engine).await;

    assert_eq!(applied.phase, ConfigChangePhase::Reverted, "{applied:?}");
    assert_eq!(engine.inner.lock().state, StreamState::Streaming);
    assert_eq!(
        waiting(&engine),
        Some(("front".into(), vec!["rear".into()]))
    );
    comes_back(&engine, "rear", &["front", "rear"]).await;
    engine.stop(None).await.expect("the stream stops");
}

/// Without the Apply the same loss is harmless: the control for those above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_camera_that_was_out_comes_back_without_an_apply() {
    let fixture = Fixture::new();
    let (engine, _) = streaming(&fixture, &["rear"], Some("rear"), &[]).await;
    lose(&engine, "rear", STANDBY_LEG_ID).await;
    comes_back(&engine, "rear", &["rear"]).await;
    engine.stop(None).await.expect("the stream stops");
}
