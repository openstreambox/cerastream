//! A camera that needs longer for its first picture than a quick try waits.
//! A Start gives every camera the longer time, so a camera it accepts must
//! also come back after its cable was pulled.

use super::*;
use crate::engine::capture::probe_capture_leg_spec;
use crate::engine::capture_rebind::START_PROBE_TIMEOUT;
use crate::engine::capture_resilience::LegReadiness;

/// A camera whose first picture comes 800 ms after it was opened, every time.
/// It closes at once, so every try really opens it and none is refused as busy.
fn slow_camera() -> GraphSpec {
    let mut spec = GraphSpec::new();
    let camera = spec.push(ElementSpec::new("videotestsrc").prop("is-live", "true"));
    let pace = spec.push(ElementSpec::new("capsfilter").prop("caps", "video/x-raw,framerate=5/4"));
    // The picture at 0 ms carries the discontinuity mark; the next is 800 ms later.
    let first = spec.push(ElementSpec::new("identity").prop("drop-buffer-flags", "discont"));
    spec.link(camera, pace);
    spec.link(pace, first);
    spec
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_camera_a_start_accepts_also_comes_back_live() {
    let cameras = Cameras::new(false, slow_camera());
    assert_eq!(
        probe_capture_leg_spec(&named("at-start", slow_camera()), START_PROBE_TIMEOUT, None)
            .unwrap(),
        LegReadiness::Playable,
        "a Start refused the camera"
    );
    let start = std::time::Instant::now();
    let clock = Arc::new(parking_lot::Mutex::new(start));
    {
        let mut inner = cameras.engine.inner.lock();
        let read = Arc::clone(&clock);
        let session = inner.session.as_mut().unwrap();
        session.rebind.as_mut().unwrap().test_clock = Some(Arc::new(move || *read.lock()));
    }
    // Five quick tries, then every pause the slow lane knows: 90 s in all.
    let mut at = 0;
    for pause in [0, 200, 200, 200, 200, 2000, 4000, 8000, 16000, 30000, 30000] {
        at += pause;
        *clock.lock() = start + Duration::from_millis(at);
        joined(cameras.tick());
        if cameras.has_leg(&cameras.secondary.id) {
            break;
        }
    }
    let cause = {
        let inner = cameras.engine.inner.lock();
        let ctx = inner.session.as_ref().unwrap().rebind.as_ref().unwrap();
        ctx.capture_causes.get(&cameras.secondary.id).copied()
    };
    assert!(
        cameras.has_leg(&cameras.secondary.id),
        "the camera was still away {at} ms after its return ({cause:?})"
    );
    assert!(at <= 2800, "the camera needed {at} ms to come back");
}
