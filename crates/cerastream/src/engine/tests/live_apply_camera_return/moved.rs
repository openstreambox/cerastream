//! The chosen camera went, and came back on another node: plugged into another port, or
//! swapped with a second one. The stream follows it there, but the settings named the old
//! node. An Apply that only changed the size looked for the camera there: the stream
//! ended, or the other camera went on air.

use super::camera_out::{lose, until, waiting};
use super::*;
use crate::engine::intent::Suspension;
use crate::engine::STANDBY_LEG_ID;
use cerastream_core::sources::{stable_identity, PlatformHints};
use cerastream_ipc::events::SuspensionKind;

/// A USB camera as discovery lists it: its model tells it apart, not its node.
fn model(id: &str, product: &str) -> DiscoveredDevice {
    let mut device = camera(id).with_hints(PlatformHints {
        vendor_id: Some("0001".into()),
        product_id: Some(product.into()),
        ..PlatformHints::default()
    });
    device.serial = Some("Example_USB_Video".into());
    device
}

/// The cables of `cameras` go, one after the other, and the next one stands in.
async fn unplug(engine: &Engine, cameras: &[&str]) {
    *engine.device_registry_guard() = registry_with_devices(vec![]);
    for (at, id) in cameras.iter().enumerate() {
        let next = cameras.get(at + 1).copied().unwrap_or(STANDBY_LEG_ID);
        lose(engine, id, next).await;
    }
}

/// Discovery lists `cameras`, and the ordinary recovery brings `node` on air.
async fn plug_in(engine: &Engine, cameras: Vec<DiscoveredDevice>, node: &str) {
    *engine.device_registry_guard() = registry_with_devices(cameras);
    until("the camera is back on air", || {
        tokio::task::block_in_place(|| engine.capture_rebind_tick());
        on_air(engine).is_some_and(|(input, ..)| input == node)
    })
    .await;
}

/// The one camera, chosen as `rear`, is back as `moved`.
async fn moved(
    fixture: &Fixture,
    refused: &'static [usize],
    stays_listed: bool,
) -> (Engine, Opened) {
    let camera = vec![model("rear", "0002")];
    let (engine, opened) =
        streaming_from(fixture, camera, Some("rear"), refused, stays_listed).await;
    unplug(&engine, &["rear"]).await;
    plug_in(&engine, vec![model("moved", "0002")], "moved").await;
    (engine, opened)
}

/// Which camera is on this node, as the stream knows it.
fn camera_on(engine: &Engine, node: &str) -> Option<String> {
    let inner = engine.inner.lock();
    let ctx = inner.session.as_ref()?.rebind.as_ref()?;
    ctx.identities.get(node)?.clone()
}

/// The input in the running settings, and in the ones that proved themselves.
fn settings(engine: &Engine) -> [Option<String>; 2] {
    let running = engine.inner.lock().current_params.clone();
    let known_good = engine.known_good.lock().confirmed();
    [running, known_good].map(|params| params?.input_id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_keeps_the_camera_that_came_back_on_another_node() {
    for stays_listed in [false, true] {
        let fixture = Fixture::new();
        let (engine, _) = moved(&fixture, &[], stays_listed).await;

        let applied = apply_720p(&engine).await;

        assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
        assert_eq!(on_air(&engine), air("moved", "1280x720", &["moved"]));
        engine.stop(None).await.expect("the stream stops");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_stays_on_the_chosen_one_of_two_swapped_cameras() {
    for stays_listed in [false, true] {
        let fixture = Fixture::new();
        let cameras = vec![model("front", "0003"), model("rear", "0002")];
        let (engine, _) = streaming_from(&fixture, cameras, Some("rear"), &[], stays_listed).await;
        unplug(&engine, &["rear", "front"]).await;
        let swapped = vec![model("front", "0002"), model("rear", "0003")];
        plug_in(&engine, swapped, "front").await;

        let applied = apply_720p(&engine).await;

        assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
        assert_eq!(
            on_air(&engine),
            air("front", "1280x720", &["front", "rear"])
        );
        assert_eq!(
            camera_on(&engine, "front"),
            stable_identity(&model("front", "0002"))
        );
        engine.stop(None).await.expect("the stream stops");
    }
}

/// The camera sends nothing in the new mode: the way back finds it as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_apply_restores_the_moved_camera() {
    let fixture = Fixture::new();
    // The Start's leg, the one after the return, then the Apply's.
    let (engine, opened) = moved(&fixture, &[2], false).await;

    let refused = apply_720p(&engine).await;

    assert_eq!(refused.phase, ConfigChangePhase::Reverted, "{refused:?}");
    assert_eq!(on_air(&engine), air("moved", "1920x1080", &["moved"]));
    assert_eq!(*opened.lock(), ["rear", "moved", "moved", "moved"]);
    engine.stop(None).await.expect("the stream stops");
}

/// It is out once more: the Apply is undone, and the stream waits for it where it was last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_moved_camera_is_out_again_keeps_the_stream() {
    let fixture = Fixture::new();
    let (engine, _) = moved(&fixture, &[], false).await;
    unplug(&engine, &["moved"]).await;

    let applied = apply_720p(&engine).await;

    assert_eq!(applied.phase, ConfigChangePhase::Reverted, "{applied:?}");
    assert_eq!(engine.inner.lock().state, StreamState::Streaming);
    assert_eq!(
        waiting(&engine),
        Some((STANDBY_LEG_ID.into(), vec!["moved".into()]))
    );
    plug_in(&engine, vec![model("rear", "0002")], "rear").await;
    engine.stop(None).await.expect("the stream stops");
}

/// An Apply that picks the other camera itself goes to that one. When neither sends a
/// picture in the new mode, the stream returns to the chosen one on its new node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_that_picks_another_camera_can_return_to_the_moved_one() {
    // The Start's two legs, the one after the return, then the Apply's two.
    for (refused, phase, live) in [
        (
            &[][..],
            ConfigChangePhase::Applied,
            air("front", "1280x720", &["front", "moved"]),
        ),
        (
            &[3, 4][..],
            ConfigChangePhase::Reverted,
            air("moved", "1920x1080", &["front", "moved"]),
        ),
    ] {
        let fixture = Fixture::new();
        let cameras = vec![model("front", "0003"), model("rear", "0002")];
        let (engine, opened) =
            streaming_from(&fixture, cameras, Some("rear"), refused, false).await;
        lose(&engine, "rear", "front").await;
        plug_in(&engine, vec![model("moved", "0002")], "moved").await;
        let delta = serde_json::json!({"input_id": "front", "resolution": "1280x720"});
        let delta = serde_json::from_value(delta).unwrap();

        let result = engine.change_config(delta).await.expect("the Apply runs");

        assert_eq!(result.phase, phase, "{result:?}, {:?}", opened.lock());
        assert_eq!(on_air(&engine), live);
        engine.stop(None).await.expect("the stream stops");
    }
}

/// The chosen camera is out and a second one of the same model stands in for it. Nothing
/// tells the two apart but their nodes, so the choice stays where it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_twin_that_stands_in_does_not_become_the_choice() {
    let fixture = Fixture::new();
    let twins = vec![model("front", "0002"), model("rear", "0002")];
    let (engine, _) = streaming_from(&fixture, twins, Some("rear"), &[], false).await;
    lose(&engine, "rear", "front").await;

    let applied = apply_720p(&engine).await;

    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    // The change can use the live backup, but must keep waiting for the pick.
    assert_eq!(on_air(&engine), air("front", "1280x720", &["front"]));
    assert_eq!(
        waiting(&engine),
        Some(("front".into(), vec!["rear".into()]))
    );
    assert_eq!(
        settings(&engine),
        [Some("rear".into()), Some("rear".into())]
    );
    plug_in(&engine, vec![model("rear", "0002")], "rear").await;
    engine.stop(None).await.expect("the stream stops");
}

/// Its own node is still empty when the chosen camera turns up on the other one's. That
/// can be a second one of the model as well, so the settings wait, and the stream goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_between_two_swapped_cameras_keeps_the_stream() {
    let fixture = Fixture::new();
    let cameras = vec![model("front", "0003"), model("rear", "0002")];
    let (engine, _) = streaming_from(&fixture, cameras, Some("rear"), &[], false).await;
    unplug(&engine, &["rear", "front"]).await;
    plug_in(&engine, vec![model("front", "0002")], "front").await;

    let applied = apply_720p(&engine).await;

    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    // The change can use the live backup, but must keep waiting for the pick.
    assert_eq!(on_air(&engine), air("front", "1280x720", &["front"]));
    assert_eq!(
        waiting(&engine),
        Some(("front".into(), vec!["rear".into()]))
    );
    assert_eq!(
        settings(&engine),
        [Some("rear".into()), Some("rear".into())]
    );
    engine.stop(None).await.expect("the stream stops");
}

/// A stream that waits for its passthrough camera has filed it under the old ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suspended_stream_keeps_the_input_it_waits_for() {
    let fixture = Fixture::new();
    let (engine, _) = moved(&fixture, &[], false).await;
    for (suspended, input) in [(true, "rear"), (false, "moved")] {
        let mut inner = engine.inner.lock();
        inner.intent.suspension = suspended.then_some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::PassthroughSourceAbsent,
            since_ms: 1,
        });
        engine.follow_moved_camera(&mut inner);
        drop(inner);
        assert_eq!(settings(&engine), [Some(input.into()), Some(input.into())]);
    }
    engine.stop(None).await.expect("the stream stops");
}
