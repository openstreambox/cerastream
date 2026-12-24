//! The camera that publishes to the box over the network goes away. Nothing arrives on its
//! port then, so the graph of an Apply waits for a first picture until its deadline, and
//! so does the rollback's: the stream ended.

use super::*;
use crate::engine::LEG_A;

const NETWORK_CAMERA: &str = "srt_port_4000";

/// An engine on air with the network camera, `cameras` and `refused` as in [`streaming`].
/// The first of them sends in its name, so no test here opens a port.
async fn streaming_from_the_network(
    fixture: &Fixture,
    cameras: &[&str],
    refused: &'static [usize],
) -> Engine {
    let (engine, _) = streaming(fixture, cameras, None, refused).await;
    let start = {
        let mut inner = engine.inner.lock();
        let mut start = inner.current_params.clone().expect("what it started with");
        start.pipeline = "srt".into();
        start.input_id = None;
        inner.intent.on_operator_start(start.clone());
        inner.current_params = Some(start.clone());
        inner.session.as_mut().expect("a session").active = NETWORK_CAMERA.into();
        start
    };
    engine.force_known_good(start);
    engine
}

/// The camera sends nothing any more, for longer than a short gap.
async fn camera_leaves(engine: &Engine) {
    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().expect("a session");
        session.pipeline.set_state(gst::State::Paused).unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1_200)).await;
}

async fn apply(engine: &Engine, settings: serde_json::Value) -> Result<ConfigChangePhase, String> {
    engine
        .change_config(serde_json::from_value(settings).unwrap())
        .await
        .map(|result| result.phase)
        .map_err(|error| error.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_network_camera_is_away_leaves_the_stream_alone() {
    let fixture = Fixture::new();
    let engine = streaming_from_the_network(&fixture, &["front"], &[]).await;
    let started = engine.inner.lock().counter;
    camera_leaves(&engine).await;

    let applied = apply(&engine, serde_json::json!({"resolution": "1280x720"})).await;

    assert_eq!(
        applied,
        Err(EngineError::DeviceNotFound(NETWORK_CAMERA.into()).to_string())
    );
    {
        let inner = engine.inner.lock();
        assert_eq!(inner.state, StreamState::Streaming);
        assert_eq!(inner.counter, started, "nothing was rebuilt");
    }
    // A camera on the box can take over meanwhile.
    let other = serde_json::json!({"pipeline": "libuvch264", "input_id": "front"});
    assert_eq!(apply(&engine, other).await, Ok(ConfigChangePhase::Applied));
    assert_eq!(on_air(&engine), air("front", "1920x1080", &["front"]));
    engine.stop(None).await.expect("the stream stops");
}

/// The Apply picks one of the cameras on the box, and that one sends nothing. The network
/// camera stays on air: the change is taken back. If it is away too, going back to it would
/// end the stream, so the test picture has to do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_that_picks_a_silent_camera_does_not_drop_the_network_camera() {
    for away in [false, true] {
        let fixture = Fixture::new();
        let cameras = ["front", "rear"];
        let engine = streaming_from_the_network(&fixture, &cameras, &[3]).await;
        // A rollback to the network input would open its port.
        let mut before = engine.inner.lock().current_params.clone().unwrap();
        before.pipeline = "libuvch264".into();
        engine.force_known_good(before);
        if away {
            camera_leaves(&engine).await;
        }

        let other = serde_json::json!({"pipeline": "libuvch264", "input_id": "rear"});
        let applied = apply(&engine, other).await;

        let (phase, active, playing) = if away {
            (ConfigChangePhase::Applied, LEG_A.0, &cameras[..1])
        } else {
            (ConfigChangePhase::Reverted, "front", &cameras[..])
        };
        assert_eq!(applied, Ok(phase), "away: {away}");
        assert_eq!(on_air(&engine), air(active, "1920x1080", playing));
        engine.stop(None).await.expect("the stream stops");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_network_camera_that_sends_is_not_away() {
    let fixture = Fixture::new();
    let engine = streaming_from_the_network(&fixture, &["front"], &[]).await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    {
        let inner = engine.inner.lock();
        let wanted = inner.current_params.as_ref().expect("its settings");
        assert_eq!(inner.absent_network_camera(wanted), None);
    }
    engine.stop(None).await.expect("the stream stops");
}
