//! Devices this engine currently holds open through libuvc, whose v4l2 node is
//! therefore legitimately absent from the hotplug registry.
//!
//! `libuvch264src` does not read `/dev/videoN` — it drives the USB device through
//! libuvc, which detaches the kernel `uvcvideo` driver for the whole session (see
//! `docs/agents/uvc-device-selection-libuvch264src-index-2026-07-27.md` "UVC DEVICE SELECTION"). The node consequently DISAPPEARS the
//! moment the leg opens the camera, and `GstDeviceMonitor` reports that as a
//! device removal — indistinguishable, to the registry, from an unplug.
//!
//! That is a self-inflicted absence, and reading it as a disconnect cost the
//! operator the source twice over: `capture_rebind_tick` tore the leg down as
//! "device vanished mid-stream" seconds after `start` (so the stream failed over
//! to another input), and `list-devices` dropped the camera entirely (so CeraUI
//! showed it as `Lost` / "Device disconnected" while it was in fact streaming).
//!
//! The correct authority for a libuvc-driven leg is the ELEMENT, not the v4l2
//! registry: only the element holds the device, so only its bus error can report
//! a real disconnect — and that path already exists
//! (`capture_rebind::bus_error`). This module is the seam that keeps the registry
//! from overruling it.
//!
//! Scope is deliberately narrow: the suppression lasts exactly as long as the leg
//! does. It is keyed on the leg's own resolved [`InputKind`], never on a vendor,
//! product or model, and a device with NO live leg is reported lost exactly as
//! before — so a genuine unplug of the same camera while it is idle still
//! surfaces immediately.

use cerastream_core::sources::{
    carry_mode_ladders, carry_physical_identity, same_physical_group, stable_identity,
    uvc_device_selector, DiscoveredDevice, InputKind,
};
use cerastream_ipc::error::{CaptureCause, EngineError};
use cerastream_ipc::messages::ListDevicesResult;

use super::capture::{capture_intent_for_device, resolve_input_kind_in_mode, CaptureLegBuild};
use super::capture_resilience::StartOrigin;
use super::devices::{capture_video_devices, map_devices_except};
use super::{Engine, Leg, Session, LEG_A, LEG_B, STANDBY_LEG_ID};

/// Whether a capture leg of this kind drives its device through libuvc, and so
/// releases the v4l2 node for the leg's whole lifetime.
///
/// Every other capture family (`HdmiV4l2`, `Mjpeg`, `Camlink`) opens
/// `/dev/videoN` directly and keeps the node alive, so its absence IS a real
/// disconnect for them.
pub(crate) fn releases_v4l2_node(kind: &InputKind) -> bool {
    matches!(kind, InputKind::UvcH264 { .. } | InputKind::UvcH265 { .. })
}

/// The [`InputKind`] one device resolves to under a build context — the same
/// resolution `capture_leg_spec` performs, factored out so this module can ask
/// what a leg will actually DRIVE the device with (v4l2 node vs libuvc) without
/// rebuilding its spec. Pure.
pub(crate) fn leg_input_kind(
    build: &CaptureLegBuild,
    device: &DiscoveredDevice,
) -> Result<InputKind, EngineError> {
    let intent = capture_intent_for_device(build.intent, build.selected, device);
    resolve_input_kind_in_mode(
        intent,
        device,
        build.overrides,
        build.video,
        build.mode_for(device),
    )
}

/// The snapshot a leg for `device` should hold, when realizing it under `build`
/// means driving the device through libuvc.
///
/// Best-effort by design: a device whose [`InputKind`] cannot be resolved holds
/// nothing. Claiming to hold a device whose leg then fails to build would keep a
/// genuinely absent device listed for the rest of the session, which is the very
/// failure mode this module exists to avoid; the realize path surfaces that error
/// on its own.
pub(crate) fn held_for(
    build: &CaptureLegBuild,
    device: &DiscoveredDevice,
) -> Option<Box<DiscoveredDevice>> {
    leg_input_kind(build, device)
        .ok()
        .filter(releases_v4l2_node)
        .map(|_| Box::new(device.clone()))
}

impl Session {
    /// Every device this session currently holds open through libuvc. Derived
    /// from the live legs, or the passthrough session itself, so it can never
    /// outlive them.
    pub(super) fn held_devices(&self) -> Vec<DiscoveredDevice> {
        self.legs
            .iter()
            .filter_map(|leg: &Leg| leg.held_device.as_deref())
            .chain(self.passthrough_camera.as_deref())
            .cloned()
            .collect()
    }

    /// The cameras this session lost and waits for.
    pub(super) fn lost_cameras(&self) -> Vec<DiscoveredDevice> {
        let Some(ctx) = self.rebind.as_ref() else {
            return Vec::new();
        };
        self.degraded_inputs
            .iter()
            .filter_map(|id| ctx.cameras.get(id))
            .cloned()
            .collect()
    }

    /// The camera on air, one of this box or the one over the network. `None` while a
    /// picture of the engine's own is.
    pub(super) fn camera_on_air(&self) -> Option<String> {
        let own = [LEG_A.0, LEG_B.0, STANDBY_LEG_ID].contains(&self.active.as_str());
        (!own).then(|| self.active.clone())
    }
}

impl Engine {
    /// The whole `list-devices` projection: the registry snapshot PLUS the devices
    /// this engine holds open through libuvc, whose v4l2 node the registry
    /// therefore cannot see. Dropping the held ones is what made CeraUI badge a
    /// camera `Lost` while the engine was streaming from it.
    pub(crate) fn list_devices_result(&self) -> ListDevicesResult {
        self.list_devices_with_dv_probe(cerastream_core::sources::probe_dv_timings)
    }

    pub(super) fn list_devices_with_dv_probe(
        &self,
        probe: impl Fn(&str) -> cerastream_core::sources::DvProbe + Copy,
    ) -> ListDevicesResult {
        let present = self.present_devices();
        let held: Vec<String> = present
            .iter()
            .filter(|device| self.camera_retained(device, super::mic_routes::RELEASE_WAIT))
            .map(|device| device.id.clone())
            .collect();
        ListDevicesResult {
            devices: map_devices_except(&present, &held, |path| {
                self.kept_capture
                    .read_inventory_timings(path, || probe(path))
                    .unwrap_or(cerastream_core::sources::DvProbe::Unsupported)
            }),
        }
    }

    /// Whether the release owner still holds `device`: an element opened on it,
    /// or on a row this session knows by its stable identity, is not confirmed
    /// closed. Every camera open asks this first.
    pub(super) fn camera_held(&self, device: &DiscoveredDevice) -> bool {
        self.kept_capture.holds(&self.release_keys(device))
    }

    /// For discovery admission and `list-devices`: the release owner still keeps
    /// `device` without a verified release. Waits at most `wait`, so a retained
    /// camera whose native state cannot be read never stalls either of them.
    pub(super) fn camera_retained(
        &self,
        device: &DiscoveredDevice,
        wait: std::time::Duration,
    ) -> bool {
        self.kept_capture.retains(&self.release_keys(device), wait)
    }

    fn release_keys(&self, device: &DiscoveredDevice) -> Vec<String> {
        let mut ids = vec![device.id.clone()];
        if let Some(identity) = stable_identity(device) {
            let inner = self.inner.lock();
            if let Some(ctx) = inner
                .session
                .as_ref()
                .and_then(|session| session.rebind.as_ref())
            {
                ids.extend(
                    ctx.identities
                        .iter()
                        .filter(|(_, known)| known.as_deref() == Some(identity.as_str()))
                        .map(|(id, _)| id.clone()),
                );
            }
        }
        ids
    }

    /// Why a camera open is refused at its entry: busy while an earlier close
    /// of it is unconfirmed; a rejoin opens only the discovery row it was
    /// planned from.
    pub(super) fn refuse_open(
        &self,
        device: &DiscoveredDevice,
        rejoin: bool,
    ) -> Result<Option<CaptureCause>, EngineError> {
        if self.camera_held(device) {
            return Ok(Some(CaptureCause::DeviceBusy));
        }
        if rejoin && !self.still_committed(device) {
            return Err(EngineError::Internal(format!(
                "capture rejoin '{}' left discovery before its probe",
                device.id
            )));
        }
        Ok(None)
    }

    /// Whether discovery still commits `device`'s row, with the same identity.
    pub(super) fn still_committed(&self, device: &DiscoveredDevice) -> bool {
        self.device_registry_guard()
            .get(&device.id)
            .is_some_and(|row| stable_identity(row) == stable_identity(device))
    }

    /// The cameras a graph can be built from, in discovery's order: its rows, plus,
    /// when the graph replaces a live one, those that were here before. Only opening
    /// one again can tell whether it is still there.
    pub(super) fn build_cameras(&self) -> Vec<DiscoveredDevice> {
        let present = capture_video_devices(&self.device_registry_guard());
        put_back(present, &self.inner.lock().rebuild_cameras)
    }

    /// The cameras a Start builds its legs from, in discovery's order: [`Self::build_cameras`],
    /// plus the camera this Start's own GOP probe just opened and closed, or, when a
    /// suspended passthrough stream is rebuilt, the one it lost. Only opening that
    /// one again can tell whether it is still there. A rebuild that goes on without
    /// the cameras its stream was waiting for keeps those too.
    pub(super) fn start_cameras(
        &self,
        origin: StartOrigin,
        probed: Option<&DiscoveredDevice>,
    ) -> Vec<DiscoveredDevice> {
        let present = self.build_cameras();
        let known: Vec<DiscoveredDevice> = {
            let inner = self.inner.lock();
            let suspended = inner.intent.suspended_camera.as_deref();
            // A new Start knows nothing of a camera that an ended stream had lost.
            let one = probed.or(suspended.filter(|_| inner.change_in_flight));
            let waiting = (origin == StartOrigin::Internal).then_some(&inner.lost_cameras);
            one.into_iter()
                .chain(waiting.into_iter().flatten())
                .cloned()
                .collect()
        };
        put_back(present, &known)
    }

    /// `cameras` as the IDs of the lost ones and the ones to open. A camera whose loss
    /// suspended passthrough, or that the stream was waiting for, is not opened before
    /// discovery lists it: the stream that stands in starts with it degraded, and the
    /// ordinary rejoin brings it back.
    pub(super) fn split_lost(
        &self,
        origin: StartOrigin,
        cameras: &[DiscoveredDevice],
    ) -> (Vec<String>, Vec<DiscoveredDevice>) {
        let mut waiting: Vec<String> = Vec::new();
        if origin == StartOrigin::Internal {
            let inner = self.inner.lock();
            let suspended = inner.intent.suspended_camera.as_deref();
            let lost = suspended.into_iter().chain(&inner.lost_cameras);
            waiting.extend(lost.map(|camera| camera.id.clone()));
        }
        let (lost, open): (Vec<_>, Vec<_>) = cameras
            .iter()
            .cloned()
            .partition(|camera| waiting.contains(&camera.id) && !self.still_committed(camera));
        (lost.into_iter().map(|camera| camera.id).collect(), open)
    }

    /// A change goes on waiting for the cameras its stream was waiting for: those that
    /// `cameras` does not have join it and `lost`. The `picked` one does not when there is
    /// no camera on air to stay with: then the new graph needs it at once.
    pub(super) fn keep_waiting(
        &self,
        cameras: &mut Vec<DiscoveredDevice>,
        lost: &mut Vec<String>,
        picked: Option<&str>,
    ) {
        let inner = self.inner.lock();
        let needed = picked.filter(|_| inner.on_air_camera.is_none());
        for camera in &inner.lost_cameras {
            let known = cameras
                .iter()
                .any(|row| row.id == camera.id || renumbered(row, camera));
            if !known && needed != Some(camera.id.as_str()) {
                lost.push(camera.id.clone());
                cameras.push(camera.clone());
            }
        }
    }

    /// Shared presence snapshot, before current-signal/capability projection.
    pub(super) fn present_devices(&self) -> Vec<DiscoveredDevice> {
        let present: Vec<DiscoveredDevice> = {
            let registry = self.device_registry_guard();
            registry.list().into_iter().cloned().collect()
        };
        let mut held = self
            .inner
            .lock()
            .session
            .as_ref()
            .map(Session::held_devices)
            .unwrap_or_default();
        // The IDLE preview opens a capture device too, and for a libuvc family it
        // detaches `uvcvideo` exactly like a streaming leg does. It is not a
        // `Session` leg, so `Session::held_devices` cannot see it — without this
        // the camera vanished from `list-devices` for as long as its own preview
        // was on screen, and CeraUI dropped the row.
        held.extend(self.preview_leg.held_device());
        merge_held(present, &held)
    }
}

/// The registry's view of present capture devices, plus the devices this engine
/// itself is holding open through libuvc.
///
/// The registry entry wins on a collision: while a device is held its node is
/// normally gone, but a re-enumeration can bring a node back under the same id
/// mid-session and the fresher record is the registry's.
///
/// Fresher is not more complete, though. That re-enumeration ran while libuvc
/// still had the `uvcvideo` driver detached, so its physical-group walk had no
/// class entry to start from and answered `None` — and letting that win erases
/// the group of the very camera the engine is streaming from, unbinding Auto
/// audio from its ALSA card mid-session.
pub(crate) fn merge_held(
    mut present: Vec<DiscoveredDevice>,
    held: &[DiscoveredDevice],
) -> Vec<DiscoveredDevice> {
    for device in held {
        match present.iter_mut().find(|p| p.id == device.id) {
            Some(fresh) => {
                carry_physical_identity(fresh, device);
                carry_mode_ladders(fresh, device);
            }
            None => present.push(device.clone()),
        }
    }
    present
}

/// Whether `row` is `camera` under a new number.
fn renumbered(row: &DiscoveredDevice, camera: &DiscoveredDevice) -> bool {
    row.id != camera.id
        && same_physical_group(
            row.physical_group_id.as_deref(),
            camera.physical_group_id.as_deref(),
        )
        && uvc_device_selector(row) == uvc_device_selector(camera)
}

/// `present` with the cameras in `known` put back. This engine had them open a moment
/// ago, and discovery lists a camera again only about half a second after its close.
/// A row that is one of them under a new number is that same camera: it goes, so the
/// camera is built once, under the ID the build was asked for.
fn put_back(
    mut present: Vec<DiscoveredDevice>,
    known: &[DiscoveredDevice],
) -> Vec<DiscoveredDevice> {
    present.retain(|row| !known.iter().any(|camera| renumbered(row, camera)));
    let mut cameras = merge_held(present, known);
    cameras.sort_by(|left, right| left.id.cmp(&right.id));
    cameras
}

#[cfg(test)]
mod tests {
    use super::*;
    use cerastream_core::graph::{Framerate, Resolution};
    use cerastream_core::sources::CapsEntry;

    fn uvc_h264() -> InputKind {
        InputKind::UvcH264 {
            index: Some("2ca3:0023".to_string()),
            resolution: Some(Resolution::P1080),
            framerate: Some(Framerate::F30),
            profile_high: false,
        }
    }

    #[test]
    fn libuvc_driven_kinds_release_the_v4l2_node() {
        assert!(releases_v4l2_node(&uvc_h264()));
        assert!(releases_v4l2_node(&InputKind::UvcH265 {
            index: None,
            resolution: None,
            framerate: None,
        }));
    }

    #[test]
    fn v4l2_driven_kinds_keep_their_node() {
        assert!(!releases_v4l2_node(&InputKind::HdmiV4l2 {
            device: "/dev/video0".to_string(),
        }));
        assert!(!releases_v4l2_node(&InputKind::Mjpeg {
            device: Some("/dev/video1".to_string()),
            resolution: None,
            framerate: None,
        }));
        assert!(!releases_v4l2_node(&InputKind::Camlink {
            device: Some("/dev/video2".to_string()),
        }));
        assert!(!releases_v4l2_node(&InputKind::TestPattern {
            resolution: Resolution::P1080,
            framerate: Framerate::F30,
        }));
    }

    #[test]
    fn a_held_device_missing_from_the_registry_is_added_back() {
        let held = DiscoveredDevice::video("DJIPocket3", "/dev/video1");
        let merged = merge_held(
            vec![DiscoveredDevice::video("HDMI", "/dev/video0")],
            &[held],
        );
        let ids: Vec<&str> = merged.iter().map(|d| d.id.as_str()).collect();
        assert_eq!(ids, vec!["/dev/video0", "/dev/video1"]);
    }

    #[test]
    fn a_held_device_still_in_the_registry_is_not_duplicated() {
        let present = vec![
            DiscoveredDevice::video("HDMI", "/dev/video0"),
            DiscoveredDevice::video("DJIPocket3", "/dev/video1"),
        ];
        let merged = merge_held(
            present,
            &[DiscoveredDevice::video("DJIPocket3", "/dev/video1")],
        );
        assert_eq!(merged.len(), 2);
    }

    /// The registry record wins a collision because it is FRESHER — but fresher is
    /// not more complete. A re-enumeration that lands while libuvc still has the
    /// camera's `uvcvideo` driver detached carries no physical group at all, and
    /// letting that win erases the group of the very device the engine is streaming
    /// from — which unbinds Auto audio from the camera's own ALSA card mid-session.
    #[test]
    fn a_group_less_registry_record_never_erases_the_held_devices_group() {
        let held =
            DiscoveredDevice::video("DJIPocket3", "/dev/video1").with_physical_group_id("usb:5-1");
        let merged = merge_held(
            vec![DiscoveredDevice::video("DJIPocket3", "/dev/video1")],
            &[held],
        );

        assert_eq!(merged.len(), 1, "still one row, not a duplicate");
        assert_eq!(merged[0].physical_group_id.as_deref(), Some("usb:5-1"));
    }

    #[test]
    fn holding_nothing_leaves_the_registry_untouched() {
        let present = vec![DiscoveredDevice::video("HDMI", "/dev/video0")];
        assert_eq!(merge_held(present.clone(), &[]), present);
    }

    /// The Osmo's two REAL ladders, one entry per `VIDIOC_ENUM_FMT` format, as
    /// measured on the shipping board (2026-07-31). Only the geometry that
    /// separates them is modelled here; the full ladder lives in
    /// `deliverable.rs`.
    fn dual_format_entries() -> Vec<CapsEntry> {
        vec![
            CapsEntry::new("image/jpeg")
                .dims(3840, 2160)
                .framerate("30/1"),
            CapsEntry::new("video/x-h264")
                .dims(3840, 2160)
                .framerate("30/1"),
        ]
    }

    /// The same failure as the physical-group one directly above, one level up,
    /// and the reason the ladders must be CACHED rather than re-derived.
    ///
    /// Board-measured 2026-07-31: while the engine holds a camera through
    /// libuvc, `uvcvideo` is fully detached — `/dev/video1`, `/dev/video2` and
    /// their `/sys/class/video4linux` entries are all GONE and `v4l2-ctl`
    /// cannot open the node. So a re-enumeration landing in that window can
    /// enumerate NO format at all, and letting that capless record win erases
    /// BOTH mode ladders of the very camera being streamed — the operator's
    /// MJPEG modes disappear mid-session with the device still listed.
    #[test]
    fn a_capless_registry_record_never_erases_the_held_devices_mode_ladders() {
        let held = DiscoveredDevice::video("DJIPocket3", "/dev/video1")
            .with_caps_entries(dual_format_entries());
        let merged = merge_held(
            vec![DiscoveredDevice::video("DJIPocket3", "/dev/video1")],
            &[held],
        );

        assert_eq!(merged.len(), 1, "still one row, not a duplicate");
        assert_eq!(
            merged[0].caps_entries,
            dual_format_entries(),
            "a held camera must keep BOTH ladders across a capless re-observation",
        );
    }

    /// A fresh observation that DID enumerate a media type is the truth for
    /// that media type — the camera really can change what it offers. The rule
    /// may only ever refuse to ERASE, never refuse to UPDATE, or the projection
    /// latches a ladder the hardware no longer has.
    ///
    /// It is applied per media type, so the H.264 half this partial re-read
    /// never answered for is still carried: dropping it would be the same
    /// vanishing-ladder defect as above, only in the other direction.
    #[test]
    fn a_registry_record_that_did_enumerate_wins_for_the_type_it_answered() {
        let narrowed = CapsEntry::new("image/jpeg")
            .dims(1920, 1080)
            .framerate("30/1");
        let merged = merge_held(
            vec![DiscoveredDevice::video("DJIPocket3", "/dev/video1")
                .with_caps_entries(vec![narrowed.clone()])],
            &[DiscoveredDevice::video("DJIPocket3", "/dev/video1")
                .with_caps_entries(dual_format_entries())],
        );

        let by_type = |media_type: &str| {
            merged[0]
                .caps_entries
                .iter()
                .filter(|e| e.media_type == media_type)
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(by_type("image/jpeg"), vec![narrowed], "the fresh read wins");
        assert_eq!(
            by_type("video/x-h264"),
            vec![dual_format_entries()[1].clone()],
            "an unanswered media type is still carried, not erased",
        );
    }

    /// A camera as discovery lists it: its ID, its USB port and its product.
    fn plugged(id: &str, port: &str, product: &str) -> DiscoveredDevice {
        let mut camera = DiscoveredDevice::video(product, id).with_physical_group_id(port);
        camera.platform_hints.vendor_id = Some("2ca3".into());
        camera.platform_hints.product_id = Some(product.into());
        camera
    }

    #[test]
    fn a_camera_put_back_keeps_its_id_and_is_there_once() {
        let known = [
            plugged("/dev/video2", "usb:5-1", "0023"),
            plugged("/dev/video3", "usb:6-1", "0023"),
        ];
        for (case, listed) in [
            ("not listed yet", vec![]),
            ("listed as before", known.to_vec()),
            (
                "listed under a lower number",
                vec![plugged("/dev/video1", "usb:6-1", "0023"), known[0].clone()],
            ),
            (
                "two of one model swapped numbers",
                vec![
                    plugged("/dev/video2", "usb:6-1", "0023"),
                    plugged("/dev/video3", "usb:5-1", "0023"),
                ],
            ),
        ] {
            assert_eq!(put_back(listed, &known), known, "{case}");
        }
    }

    #[test]
    fn only_a_camera_that_was_here_is_put_back() {
        let a = plugged("/dev/video2", "usb:5-1", "0023");
        // Another model on its port, its model on another port, and no USB at all.
        for new in [
            plugged("/dev/video1", "usb:5-1", "0044"),
            plugged("/dev/video1", "usb:7-1", "0023"),
            DiscoveredDevice::video("HDMI", "/dev/video0"),
        ] {
            assert_eq!(
                put_back(vec![new.clone()], std::slice::from_ref(&a)),
                [new, a.clone()]
            );
        }
        let nodes = [a, plugged("/dev/video3", "usb:5-1", "0023")];
        assert_eq!(
            put_back(nodes.to_vec(), &nodes),
            nodes,
            "two nodes of one camera"
        );
    }
}
