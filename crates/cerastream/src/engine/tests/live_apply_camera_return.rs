//! A camera driven through libuvc leaves discovery while it streams, and discovery
//! lists it again only about half a second after it closes. An Apply rebuilds the
//! stream at once, and so does its rollback: both looked for the camera in that gap,
//! found none, and the stream ended. Here the camera is never listed again before
//! the Apply is over, so nothing in these tests waits for it.

use super::*;
use cerastream_core::graph::ElementSpec;
use cerastream_ipc::events::TransitionKind;
use cerastream_ipc::messages::{ChangeConfigResult, ConfigChangePhase};

use crate::engine::capture::realize_capture_leg;
use crate::engine::capture_rebind::bus_error::name_capture_leg_elements;
use crate::engine::devices::capture_video_devices;
use crate::engine::mic_routes::tests::Fixture;

#[path = "live_apply_camera_return/camera_out.rs"]
mod camera_out;
#[path = "live_apply_camera_return/microphone_out.rs"]
mod microphone_out;
#[path = "live_apply_camera_return/moved.rs"]
mod moved;
#[path = "live_apply_camera_return/network_out.rs"]
mod network_out;

/// The legs built so far, as discovery IDs.
type Opened = Arc<parking_lot::Mutex<Vec<String>>>;

/// A USB camera that sends H.264, as discovery lists it.
fn camera(id: &str) -> DiscoveredDevice {
    let entries = [(1280, 720), (1920, 1080)]
        .map(|(width, height)| {
            CapsEntry::new("video/x-h264")
                .dims(width, height)
                .framerate("30/1")
        })
        .to_vec();
    DiscoveredDevice::video(id, id)
        .with_caps(CapsSummary::from_entries(&entries))
        .with_caps_entries(entries)
}

/// An engine streaming from `picked`, or from the first of `cameras`. Each leg takes
/// its camera out of discovery as it opens, and `refused` names the legs, counted
/// from the first, whose camera sends nothing.
async fn streaming(
    fixture: &Fixture,
    cameras: &[&str],
    picked: Option<&str>,
    refused: &'static [usize],
) -> (Engine, Opened) {
    let (engine, opened) = streaming_listed(fixture, cameras, picked, refused, false).await;
    assert!(
        capture_video_devices(&engine.device_registry_guard()).is_empty(),
        "every open camera left discovery"
    );
    (engine, opened)
}

/// The same, but discovery goes on listing an open camera if `stays_listed`, as it does
/// with an HDMI input.
async fn streaming_listed(
    fixture: &Fixture,
    cameras: &[&str],
    picked: Option<&str>,
    refused: &'static [usize],
    stays_listed: bool,
) -> (Engine, Opened) {
    let cameras = cameras.iter().map(|id| camera(id)).collect();
    streaming_from(fixture, cameras, picked, refused, stays_listed).await
}

/// The same, from cameras as discovery lists them.
async fn streaming_from(
    fixture: &Fixture,
    cameras: Vec<DiscoveredDevice>,
    picked: Option<&str>,
    refused: &'static [usize],
    stays_listed: bool,
) -> (Engine, Opened) {
    gst::init().unwrap();
    let mut engine = fixture.routed_engine(AudioBackend::Alsa);
    fixture.set_transport(&mut engine, Arc::new(StubTransport));
    *engine.device_registry_guard() = registry_with_devices(cameras);
    let opened = Opened::default();
    engine.set_test_leg_realizer(Arc::new({
        let (opened, registry) = (Arc::clone(&opened), engine.device_registry());
        move |pipeline, switch, id, index| {
            let leg = {
                let mut opened = opened.lock();
                opened.push(id.to_string());
                opened.len() - 1
            };
            if !stays_listed {
                let mut registry = registry.lock().unwrap();
                let now = Instant::now();
                registry.observe_removed(id, now);
                registry.flush(now);
            }
            if refused.contains(&leg) {
                return Ok(None);
            }
            let mut spec = GraphSpec::new();
            for element in [
                ElementSpec::new("videotestsrc").prop("is-live", "true"),
                ElementSpec::new("videoconvert"),
                ElementSpec::new("videoscale"),
                ElementSpec::new("videorate"),
                ElementSpec::new("queue"),
            ] {
                let at = spec.push(element);
                if at > 0 {
                    spec.link(at - 1, at);
                }
            }
            name_capture_leg_elements(&mut spec, id);
            realize_capture_leg(pipeline, switch, &spec, index).map(Some)
        }
    }));
    let mut start: StartParams = serde_json::from_value(serde_json::json!({
        "pipeline": "libuvch264",
        "codec": "h264",
        "resolution": "1920x1080",
        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
        "bitrate": {"min_bitrate": 500, "max_bitrate": 3000, "balancer": "fixed"},
        "audio": {"mode": "none"}
    }))
    .unwrap();
    start.input_id = picked.map(str::to_owned);
    engine
        .start(start.clone())
        .await
        .expect("the stream starts");
    engine.force_known_good(start);
    (engine, opened)
}

async fn apply_720p(engine: &Engine) -> ChangeConfigResult {
    engine
        .change_config(
            serde_json::from_value(serde_json::json!({"resolution": "1280x720"})).unwrap(),
        )
        .await
        .expect("the Apply runs")
}

/// What is on air: the input, its size, and every camera the stream can switch to.
fn on_air(engine: &Engine) -> Option<(String, String, Vec<String>)> {
    let inner = engine.inner.lock();
    let session = inner.session.as_ref()?;
    let encode = session.active_encode();
    let cameras = session.legs.iter().filter(|leg| leg.is_capture);
    Some((
        encode.active_input?,
        encode.resolution,
        cameras.map(|leg| leg.id.clone()).collect(),
    ))
}

fn air(input: &str, size: &str, cameras: &[&str]) -> Option<(String, String, Vec<String>)> {
    let cameras = cameras.iter().map(|id| (*id).to_string()).collect();
    Some((input.into(), size.into(), cameras))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_apply_keeps_the_cameras_discovery_has_not_listed_again() {
    for (picked, camera) in [(Some("rear"), "rear"), (None, "front")] {
        let fixture = Fixture::new();
        let (engine, opened) = streaming(&fixture, &["front", "rear"], picked, &[]).await;
        let applied = apply_720p(&engine).await;
        let live = on_air(&engine);
        let state = engine.inner.lock().state;
        engine.stop(None).await.expect("the stream stops");
        assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
        assert_eq!(state, StreamState::Streaming);
        assert_eq!(live, air(camera, "1280x720", &["front", "rear"]));
        assert_eq!(
            *opened.lock(),
            ["front", "rear", "front", "rear"],
            "the Start, then the Apply: each opens every camera once"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_live_apply_restores_a_camera_discovery_has_not_listed_again() {
    let fixture = Fixture::new();
    // The Start's leg, then the Apply's: the camera sends nothing in the new mode.
    let (engine, opened) = streaming(&fixture, &["rear"], Some("rear"), &[1]).await;
    let refused = apply_720p(&engine).await;
    let live = on_air(&engine);
    let state = engine.inner.lock().state;
    engine.stop(None).await.expect("the stream stops");
    assert_eq!(refused.phase, ConfigChangePhase::Reverted, "{refused:?}");
    assert_eq!(state, StreamState::Streaming);
    assert_eq!(live, air("rear", "1920x1080", &["rear"]));
    assert_eq!(
        *opened.lock(),
        ["rear", "rear", "rear"],
        "the Start, the Apply, then its rollback"
    );
}

/// The engine rebuilds a live stream on its own too, at a backup camera's frame rate
/// for one, and looks its cameras up just as soon.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_automatic_rebuild_keeps_the_cameras_discovery_has_not_listed_again() {
    let fixture = Fixture::new();
    let (engine, _) = streaming(&fixture, &["front", "rear"], Some("rear"), &[]).await;
    let engine = Arc::new(engine);
    let (ended, end) = tokio::sync::oneshot::channel();
    let (resume, held) = std::sync::mpsc::channel();
    *engine.recovery_clear_barrier.lock() = Some((ended, held));
    {
        let mut inner = engine.inner.lock();
        let params = inner.current_params.clone().unwrap();
        Engine::request_internal_transition(&mut inner, TransitionKind::Adapt, params);
    }
    assert!(engine.internal_transition_tick(&tokio::runtime::Handle::current()));
    tokio::time::timeout(Duration::from_secs(20), end)
        .await
        .expect("the rebuild ends")
        .unwrap();
    resume.send(()).unwrap();
    let live = on_air(&engine);
    engine.stop(None).await.expect("the stream stops");
    assert_eq!(live, air("rear", "1920x1080", &["front", "rear"]));
}

/// The cameras are put back for that change only: once the stream is over, a camera
/// is here only if discovery says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_after_an_apply_asks_discovery_alone() {
    let fixture = Fixture::new();
    let (engine, opened) = streaming(&fixture, &["rear"], Some("rear"), &[]).await;
    let applied = apply_720p(&engine).await;
    assert_eq!(applied.phase, ConfigChangePhase::Applied, "{applied:?}");
    let start = engine.inner.lock().current_params.clone().unwrap();
    engine.stop(None).await.expect("the stream stops");
    opened.lock().clear();
    let refused = engine.start(start).await;
    assert!(
        matches!(&refused, Err(EngineError::CaptureUnavailable { capture_causes, .. })
            if capture_causes.is_empty()),
        "no camera was there to try: {refused:?}"
    );
    assert!(opened.lock().is_empty());
}
