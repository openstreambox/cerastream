//! Which camera is the chosen one? Two cameras of one model without a serial of
//! their own share one stable identity; only the input id tells the chosen one
//! from its twin, so the twin's return must leave a chosen camera that is on air
//! alone. A camera of another model on the chosen one's node shares its input id;
//! the identity tells it apart, so the mode chosen for the first is not its own.

use cerastream_core::graph::Framerate;
use cerastream_core::sources::{stable_identity, PlatformHints};

use super::*;

/// A capture stick as udev describes it: `ID_SERIAL` is vendor and model when
/// the device carries no serial, so every unit reads the same.
fn stick(id: &str, product: &str) -> DiscoveredDevice {
    let mut device = camera(id, "image/jpeg").with_hints(PlatformHints {
        vendor_id: Some("0001".into()),
        product_id: Some(product.into()),
        ..PlatformHints::default()
    });
    device.serial = Some("Example_USB_Video".into());
    device
}

fn twins() -> Vec<DiscoveredDevice> {
    vec![stick("a-cam", "0002"), stick("b-cam", "0002")]
}

impl Matrix {
    fn plug(&self, devices: Vec<DiscoveredDevice>) {
        *self.engine.device_registry.lock().expect("registry") = registry(devices);
    }

    fn on_air(&self) -> String {
        let inner = self.engine.inner.lock();
        inner.session.as_ref().expect("session").active.clone()
    }

    /// The rate the leg of `id` asks its camera for.
    fn opened_at(&self, id: &str) -> Framerate {
        let inner = self.engine.inner.lock();
        let legs = &inner.session.as_ref().expect("session").legs;
        let leg = legs.iter().find(|leg| leg.id == id).expect("live leg");
        leg.source_mode.expect("source mode").framerate
    }

    /// The input on air after each 200 ms pass from 3 s to 5 s after the return.
    fn on_air_after_the_dwell(&self, start: Instant, clock: &Mutex<Instant>) -> Vec<String> {
        (0..10)
            .map(|pass| {
                self.tick_at(start, clock, 3000 + 200 * pass);
                self.on_air()
            })
            .collect()
    }
}

#[test]
fn a_replugged_twin_leaves_the_chosen_camera_on_air() {
    let devices = twins();
    assert_eq!(stable_identity(&devices[0]), stable_identity(&devices[1]));
    let mut matrix = Matrix::streaming(devices, "a-cam");
    let (start, clock) = matrix.clock();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![stick("a-cam", "0002")]);
    matrix.checkpoint(CaptureState::Degraded, "a-cam", &["b-cam"]);
    matrix.plug(twins());
    matrix.tick_at(start, &clock, 0);
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    assert_eq!(
        matrix.on_air_after_the_dwell(start, &clock),
        vec!["a-cam"; 10]
    );
}

#[test]
fn twins_back_from_a_hub_reset_do_not_alternate() {
    let mut matrix = Matrix::streaming(twins(), "a-cam");
    let (start, clock) = matrix.clock();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    matrix.plug(twins());
    matrix.tick_at(start, &clock, 0);
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    assert_eq!(
        matrix.on_air_after_the_dwell(start, &clock),
        vec!["a-cam"; 10]
    );
}

#[test]
fn the_chosen_twin_still_returns_to_the_air() {
    let mut matrix = Matrix::streaming(twins(), "a-cam");
    let (start, clock) = matrix.clock();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![stick("b-cam", "0002")]);
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.plug(twins());
    matrix.tick_at(start, &clock, 0);
    matrix.checkpoint(CaptureState::Normal, "b-cam", &[]);
    assert_eq!(
        matrix.on_air_after_the_dwell(start, &clock),
        vec!["a-cam"; 10]
    );
}

#[test]
fn two_models_that_swapped_node_numbers_still_find_the_chosen_one() {
    let mut matrix = Matrix::streaming(
        vec![stick("a-cam", "0002"), stick("b-cam", "0003")],
        "a-cam",
    );
    let (start, clock) = matrix.clock();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.plug(vec![stick("a-cam", "0003"), stick("b-cam", "0002")]);
    matrix.tick_at(start, &clock, 0);
    assert_eq!(
        matrix.on_air_after_the_dwell(start, &clock),
        vec!["b-cam"; 10]
    );
}

#[test]
fn the_chosen_camera_keeps_the_air_when_another_one_turns_up_on_its_node() {
    let mut matrix = Matrix::streaming(
        vec![stick("a-cam", "0002"), stick("b-cam", "0003")],
        "a-cam",
    );
    let (start, clock) = matrix.clock();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);
    // The nodes are swapped, and the chosen one delivers first.
    matrix.plug(vec![stick("b-cam", "0002")]);
    matrix.tick_at(start, &clock, 0);
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    matrix.plug(vec![stick("a-cam", "0003"), stick("b-cam", "0002")]);
    matrix.tick_at(start, &clock, 100);
    matrix.checkpoint(CaptureState::Normal, "b-cam", &[]);
    assert_eq!(
        matrix.on_air_after_the_dwell(start, &clock),
        vec!["b-cam"; 10]
    );
}

#[test]
fn the_chosen_camera_takes_over_from_one_that_stood_in_on_its_node() {
    let mut matrix = Matrix::streaming(
        vec![stick("a-cam", "0002"), stick("b-cam", "0003")],
        "a-cam",
    );
    let (start, clock) = matrix.clock();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![stick("b-cam", "0003")]);
    matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    // A third model on the chosen one's node takes over its input.
    matrix.plug(vec![stick("a-cam", "0004"), stick("b-cam", "0003")]);
    matrix.tick_at(start, &clock, 0);
    matrix.checkpoint(CaptureState::Normal, "b-cam", &[]);
    assert_eq!(
        matrix.on_air_after_the_dwell(start, &clock),
        vec!["a-cam"; 10]
    );
    // The chosen one is back, in the other camera's place.
    matrix.registry(vec![stick("a-cam", "0004")]);
    matrix.plug(vec![stick("a-cam", "0004"), stick("b-cam", "0002")]);
    matrix.tick_at(start, &clock, 5000);
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.tick_at(start, &clock, 9000);
    assert_eq!(matrix.on_air(), "b-cam");
}

#[test]
fn another_camera_on_the_chosen_ones_node_opens_at_a_mode_it_has() {
    let mut matrix = Matrix::streaming(vec![stick("a-cam", "0002")], "a-cam");
    let (start, clock) = matrix.clock();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam"]);
    // The session runs at 30. The camera plugged in instead only does 25.
    let slower = vec![CapsEntry::new("image/jpeg")
        .dims(852, 480)
        .framerate("25/1")];
    matrix.plug(vec![stick("a-cam", "0003").with_caps_entries(slower)]);
    matrix.tick_at(start, &clock, 0);
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    assert_eq!(matrix.opened_at("a-cam"), Framerate::F25);

    // The chosen camera itself still gets the exact mode it was chosen with.
    matrix.registry(vec![]);
    matrix.checkpoint(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam"]);
    matrix.plug(vec![stick("a-cam", "0002")]);
    matrix.tick_at(start, &clock, 5000);
    assert_eq!(matrix.opened_at("a-cam"), Framerate::F30);
}
