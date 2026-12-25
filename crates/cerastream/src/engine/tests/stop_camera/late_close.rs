//! A USB camera opened through libuvc gives its node back to the kernel while it
//! closes, which took 0.7 s on a real camera. A Start tries every camera first and
//! must wait for that close instead of failing on it.

use super::*;
use crate::engine::capture_resilience::StartOrigin;
use crate::engine::mic_routes::CaptureRelease;
use cerastream_ipc::EngineError;

type Spliced = Result<Vec<Leg>, EngineError>;

/// One H.264 camera, tried by a Start whose first close the test holds.
struct Start {
    cameras: Cameras,
    camera: DiscoveredDevice,
    closing: Option<oneshot::Receiver<()>>,
    release: mpsc::Sender<()>,
    waiting: mpsc::Receiver<()>,
    built: std::thread::JoinHandle<Spliced>,
}

impl Start {
    /// `picked` says whether the Start asks for this camera or for another one.
    fn new(picked: bool) -> Self {
        let cameras = Cameras::new(true, source());
        let mut camera = cameras.secondary.clone();
        camera.caps_summary = dual_codec_device().caps_summary;
        let name = capture_leg_element_name(&camera.id, 0);
        let mut spec = GraphSpec::new();
        // The stand-in has no pads: the source beside it sends the picture.
        spec.push(ElementSpec::new(HELD_FACTORY));
        spec.elements.extend(source().elements);
        let spec = named(&camera.id, spec);
        register_held();
        let (entered, closing) = oneshot::channel();
        let (release, held) = mpsc::channel();
        held_null::CLOSE_HELD.lock().push((name, (entered, held)));
        let owner = Arc::clone(&cameras.engine.kept_capture);
        let (settling, waiting) = mpsc::channel();
        owner.on_settle(settling);
        let built = std::thread::spawn({
            let (engine, camera) = (Arc::clone(&cameras.engine), camera.clone());
            let selected = if picked {
                camera.id.clone()
            } else {
                cameras.primary.id.clone()
            };
            let mut params = cameras.params.clone();
            params.composition = None;
            move || splice(&engine, &params, &spec, &selected, &camera, &owner)
        });
        Self {
            cameras,
            camera,
            closing: Some(closing),
            release,
            waiting,
            built,
        }
    }

    /// The camera is closing and the Start waits for it.
    fn wait_for_close(&mut self) {
        let closing = self.closing.take().unwrap();
        tokio::task::block_in_place(|| {
            closing
                .blocking_recv()
                .expect("the try never closed the camera");
            self.waiting
                .recv_timeout(BOUND)
                .expect("the Start did not wait for the close");
        });
    }

    fn finish(self) -> (Cameras, DiscoveredDevice, Spliced) {
        let built = tokio::task::block_in_place(|| self.built.join().unwrap());
        (self.cameras, self.camera, built)
    }
}

fn splice(
    engine: &Engine,
    params: &StartParams,
    spec: &GraphSpec,
    selected: &str,
    camera: &DiscoveredDevice,
    owner: &CaptureRelease,
) -> Spliced {
    let pipeline = gst::Pipeline::new();
    let switch = gst::ElementFactory::make("fallbackswitch").build().unwrap();
    pipeline.add(&switch).unwrap();
    REJOIN_SPEC.lock().push((pipeline.clone(), spec.clone()));
    let resolved = crate::engine::session::resolve_session_encode(engine.platform, params).unwrap();
    let build = CaptureLegBuild {
        out_caps: "video/x-raw",
        intent: resolved.intent,
        selected: Some(selected),
        overrides: &resolved.overrides,
        plan: engine.plan,
        video: resolved.video,
        input_mode: None,
    };
    let mut legs = Vec::new();
    let spliced = engine.splice_capture_legs(
        StartOrigin::Operator,
        &pipeline,
        &switch,
        &build,
        std::slice::from_ref(camera),
        &mut legs,
        &mut std::collections::BTreeMap::new(),
        Some(owner),
    );
    REJOIN_SPEC.lock().retain(|(at, _)| at != &pipeline);
    let _ = pipeline.set_state(gst::State::Null);
    spliced.map(|lost| {
        assert!(lost.is_empty(), "the camera started as lost: {lost:?}");
        legs
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_waits_for_a_camera_that_comes_back_late() {
    for picked in [true, false] {
        let mut start = Start::new(picked);
        start.wait_for_close();
        start.release.send(()).unwrap();
        let (cameras, camera, built) = start.finish();
        let legs = built.unwrap_or_else(|error| panic!("picked {picked}: {error}"));
        assert_eq!(legs.len(), 1, "picked {picked}");
        assert_eq!(legs[0].id, camera.id);
        assert!(cameras.engine.kept_capture.can_open());
    }
}

/// The kernel may give the camera another number: the Start keeps the one it picked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_camera_back_under_another_node_is_still_the_picked_one() {
    let mut start = Start::new(true);
    start.wait_for_close();
    let mut moved = start.camera.clone();
    moved.id = "/dev/video999".into();
    moved.path = Some("/dev/video999".into());
    discover(&start.cameras.engine, &[&start.cameras.primary, &moved]);
    start.release.send(()).unwrap();
    let (_cameras, camera, built) = start.finish();
    let legs = built.expect("the moved camera failed the Start");
    assert_eq!(legs[0].id, camera.id);
    assert_eq!(
        legs[0].held_device.as_ref().map(|held| &held.id),
        Some(&camera.id)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_camera_that_never_closes_still_fails_the_start() {
    let mut start = Start::new(true);
    start.wait_for_close();
    let release = start.release.clone();
    let (cameras, _, built) = start.finish();
    assert!(built.is_err(), "a camera still open was opened again");
    assert!(!cameras.engine.kept_capture.can_open());
    release.send(()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_during_the_wait_never_opens_the_camera_again() {
    let mut start = Start::new(true);
    start.wait_for_close();
    let (mut observer, _) = observe(&start.cameras.server).await;
    let parked = start.cameras.park_runner();
    let _stop = start.cameras.matched_stop(&mut observer).await;
    let (mut reopened, _hold) = hold_open(capture_leg_element_name(&start.camera.id, 0));
    start.release.send(()).unwrap();
    let (cameras, _, built) = start.finish();
    assert!(
        matches!(built, Err(EngineError::StartCancelled)),
        "{:?}",
        built.err()
    );
    assert!(
        reopened.try_recv().is_err(),
        "the camera was opened after Stop"
    );
    cameras.retire(&mut observer, parked).await;
}

/// A recovery pass takes a refused close off the list while it tries again: the
/// camera is still open then, and the wait must not call it free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_close_being_tried_again_is_not_a_free_camera() {
    gst::init().unwrap();
    let owner = Arc::new(CaptureRelease::default());
    let camera = camera_stand_in("usb-refused", usize::MAX);
    owner.retain_unconfirmed_close(camera.upcast_ref());
    let (retrying, finish) = hold_close(&camera);
    let retry = std::thread::spawn({
        let owner = Arc::clone(&owner);
        move || owner.retry_unconfirmed()
    });
    let free = tokio::task::block_in_place(|| {
        retrying.blocking_recv().expect("no second close");
        let free = owner.settle(std::time::Instant::now() + Duration::from_secs(1));
        finish.send(()).unwrap();
        retry.join().unwrap();
        free
    });
    assert!(!free, "a camera still open was called free");

    owner.workers_finished();
    assert!(
        !owner.settle(std::time::Instant::now()),
        "a refused close was called free"
    );
    camera.imp().refusals.store(0, Ordering::Release);
    assert!(owner.release_all());
}
