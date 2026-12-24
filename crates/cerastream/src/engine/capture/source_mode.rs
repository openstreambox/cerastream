use cerastream_core::graph::{Framerate, Overrides, Resolution};
use cerastream_core::sources::DiscoveredDevice;

pub(crate) const FRAMERATES_DESCENDING: [Framerate; 6] = [
    Framerate::F60,
    Framerate::F5994,
    Framerate::F50,
    Framerate::F30,
    Framerate::F2997,
    Framerate::F25,
];

const RESOLUTIONS_DESCENDING: [Resolution; 5] = [
    Resolution::P2160,
    Resolution::P1440,
    Resolution::P1080,
    Resolution::P720,
    Resolution::P480,
];

pub(crate) fn rate_value(fraction: &str) -> Option<f64> {
    let (num, den) = fraction.split_once('/').unwrap_or((fraction, "1"));
    let num: f64 = num.trim().parse().ok()?;
    let den: f64 = den.trim().parse().ok()?;
    (den != 0.0).then_some(num / den)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceModeClass {
    Native,
    Retimed,
    Rescaled,
    RetimedRescaled,
    Unusable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SourceMode {
    pub(crate) resolution: Resolution,
    pub(crate) framerate: Framerate,
    pub(crate) class: SourceModeClass,
}

pub(crate) fn resolve_source_mode(
    device: &DiscoveredDevice,
    media_type: &str,
    session: &Overrides,
) -> SourceMode {
    let requested = SourceMode {
        resolution: session.resolution.unwrap_or(Resolution::P480),
        framerate: session.framerate.unwrap_or(Framerate::F30),
        class: SourceModeClass::Unusable,
    };
    let (Some(requested_resolution), Some(requested_rate)) =
        (session.resolution, session.framerate)
    else {
        return requested;
    };
    let (max_w, max_h) = requested_resolution.dims();
    let entries: Vec<_> = device
        .caps_entries
        .iter()
        .filter(|entry| entry.media_type == media_type)
        .collect();

    let resolution = RESOLUTIONS_DESCENDING.into_iter().find(|candidate| {
        let (w, h) = candidate.dims();
        w <= max_w
            && h <= max_h
            && entries.iter().any(|entry| {
                (entry.width == Some(w) && entry.height == Some(h))
                    // A width LIST cannot be cached as a scalar. At its known
                    // height, retain the requested width instead of inventing
                    // a lower ceiling from unrelated scalar entries.
                    || (candidate == &requested_resolution
                        && entry.width.is_none()
                        && entry.height == Some(h))
            })
    });
    let Some(resolution) = resolution else {
        return requested;
    };
    let geometry = resolution.dims();
    let scoped: Vec<_> = entries
        .iter()
        .filter(|entry| entry.width == Some(geometry.0) && entry.height == Some(geometry.1))
        .flat_map(|entry| entry.framerates.iter())
        .collect();
    // The scalar cache cannot spell a width list; use the media family's
    // device-wide rates only when the chosen geometry has no scoped ladder.
    let advertised: Vec<_> = if scoped.is_empty() {
        entries
            .iter()
            .flat_map(|entry| entry.framerates.iter())
            .collect()
    } else {
        scoped
    };
    let ceiling = rate_value(requested_rate.fraction());
    let framerate = FRAMERATES_DESCENDING.into_iter().find(|candidate| {
        let candidate_value = rate_value(candidate.fraction());
        candidate_value.is_some_and(|value| ceiling.is_some_and(|limit| value <= limit))
            && advertised
                .iter()
                .any(|rate| rate_value(rate) == candidate_value)
    });
    let Some(framerate) = framerate else {
        return requested;
    };
    let class = match (
        resolution == requested_resolution,
        framerate == requested_rate,
    ) {
        (true, true) => SourceModeClass::Native,
        (true, false) => SourceModeClass::Retimed,
        (false, true) => SourceModeClass::Rescaled,
        (false, false) => SourceModeClass::RetimedRescaled,
    };
    SourceMode {
        resolution,
        framerate,
        class,
    }
}

/// The mode a compressed USB camera is opened at. No such camera lists the
/// session's 852x480, and the 480-line sizes they do list differ (640, 720, 848
/// or 864 columns), so a 480p session opens one at its smallest larger rung and
/// the leg scales the picture down. Everything else keeps the ceiling of
/// [`resolve_source_mode`].
pub(crate) fn camera_source_mode(
    device: &DiscoveredDevice,
    media_type: &str,
    session: &Overrides,
) -> SourceMode {
    let within = resolve_source_mode(device, media_type, session);
    if session.resolution != Some(Resolution::P480) || within.class != SourceModeClass::Unusable {
        return within;
    }
    let larger: Vec<_> = RESOLUTIONS_DESCENDING
        .into_iter()
        .rev()
        .skip(1)
        .filter_map(|resolution| {
            let lifted = Overrides {
                resolution: Some(resolution),
                ..session.clone()
            };
            let mode = resolve_source_mode(device, media_type, &lifted);
            let class = match mode.class {
                SourceModeClass::Native => SourceModeClass::Rescaled,
                SourceModeClass::Retimed => SourceModeClass::RetimedRescaled,
                _ => return None,
            };
            Some(SourceMode { class, ..mode })
        })
        .collect();
    larger
        .iter()
        .find(|mode| mode.class == SourceModeClass::Rescaled)
        .or(larger.first())
        .copied()
        .unwrap_or(within)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cerastream_core::sources::{CapsEntry, DeviceKind};

    fn session(resolution: Resolution, framerate: Framerate) -> Overrides {
        Overrides {
            resolution: Some(resolution),
            framerate: Some(framerate),
            ..Overrides::default()
        }
    }

    fn camera(entries: Vec<CapsEntry>) -> DiscoveredDevice {
        DiscoveredDevice::new(DeviceKind::Video, "Camera", None, None).with_caps_entries(entries)
    }

    fn brio() -> DiscoveredDevice {
        // The width LIST {4096,3840} is not representable by CapsEntry's scalar width.
        camera(vec![CapsEntry {
            media_type: "image/jpeg".to_string(),
            width: None,
            height: Some(2160),
            framerates: ["30/1", "24/1", "20/1", "15/1", "10/1", "15/2", "5/1"]
                .map(str::to_string)
                .to_vec(),
        }])
    }

    #[test]
    fn source_mode_brio_unspelled_width_retimes_without_rescaling() {
        // Given the BRIO's unspellable width list and a 4K59.94 session,
        let device = brio();
        // When resolving its MJPEG source mode,
        let mode = resolve_source_mode(
            &device,
            "image/jpeg",
            &session(Resolution::P2160, Framerate::F5994),
        );
        // Then its 4K30 mode remains possible despite the missing scalar width.
        assert_eq!(
            mode,
            SourceMode {
                resolution: Resolution::P2160,
                framerate: Framerate::F30,
                class: SourceModeClass::Retimed
            }
        );
    }

    #[test]
    fn source_mode_1080p_ceiling_rescales_at_the_same_rate() {
        let device = camera(vec![CapsEntry::new("image/jpeg")
            .dims(1920, 1080)
            .framerate("30/1")]);
        let mode = resolve_source_mode(
            &device,
            "image/jpeg",
            &session(Resolution::P2160, Framerate::F30),
        );
        assert_eq!(
            mode,
            SourceMode {
                resolution: Resolution::P1080,
                framerate: Framerate::F30,
                class: SourceModeClass::Rescaled
            }
        );
    }

    #[test]
    fn source_mode_both_axes_step_down_within_the_selected_media_family() {
        let device = camera(vec![
            CapsEntry::new("image/jpeg")
                .dims(1920, 1080)
                .framerate("25/1"),
            CapsEntry::new("video/x-h264")
                .dims(3840, 2160)
                .framerate("30/1"),
        ]);
        let mode = resolve_source_mode(
            &device,
            "image/jpeg",
            &session(Resolution::P2160, Framerate::F30),
        );
        assert_eq!(
            mode,
            SourceMode {
                resolution: Resolution::P1080,
                framerate: Framerate::F25,
                class: SourceModeClass::RetimedRescaled,
            }
        );
    }

    #[test]
    fn source_mode_exact_session_is_native_and_byte_identical() {
        let device = camera(vec![CapsEntry::new("image/jpeg")
            .dims(1920, 1080)
            .framerate("60000/1001")]);
        let requested = session(Resolution::P1080, Framerate::F5994);
        let mode = resolve_source_mode(&device, "image/jpeg", &requested);
        assert_eq!(
            mode,
            SourceMode {
                resolution: requested.resolution.unwrap(),
                framerate: requested.framerate.unwrap(),
                class: SourceModeClass::Native
            }
        );
        assert_eq!(mode.resolution.dims(), requested.resolution.unwrap().dims());
        assert_eq!(
            mode.framerate.fraction(),
            requested.framerate.unwrap().fraction()
        );
    }

    #[test]
    fn source_mode_unusable_keeps_both_requested_axes() {
        let requested = session(Resolution::P2160, Framerate::F5994);
        for device in [
            camera(vec![]),
            camera(vec![CapsEntry::new("video/x-h264")
                .dims(3840, 2160)
                .framerate("30/1")]),
            camera(vec![CapsEntry::new("image/jpeg")
                .dims(1920, 1080)
                .framerate("24/1")]),
        ] {
            let mode = resolve_source_mode(&device, "image/jpeg", &requested);
            assert_eq!(
                mode,
                SourceMode {
                    resolution: Resolution::P2160,
                    framerate: Framerate::F5994,
                    class: SourceModeClass::Unusable
                }
            );
        }
    }

    #[test]
    fn source_mode_every_session_pair_stays_under_both_ceilings() {
        const RESOLUTIONS: [Resolution; 5] = [
            Resolution::P2160,
            Resolution::P1440,
            Resolution::P1080,
            Resolution::P720,
            Resolution::P480,
        ];
        const RATES: [Framerate; 6] = [
            Framerate::F60,
            Framerate::F5994,
            Framerate::F50,
            Framerate::F30,
            Framerate::F2997,
            Framerate::F25,
        ];
        let ladders = [
            brio(),
            camera(vec![
                CapsEntry::new("image/jpeg")
                    .dims(1920, 1080)
                    .framerate("30/1"),
                CapsEntry::new("image/jpeg")
                    .dims(1280, 720)
                    .framerate("25/1"),
            ]),
            camera(vec![
                CapsEntry::new("image/jpeg")
                    .dims(3840, 2160)
                    .framerate("60/1"),
                CapsEntry::new("image/jpeg")
                    .dims(852, 480)
                    .framerate("25/1"),
            ]),
        ];
        for device in &ladders {
            for resolution in RESOLUTIONS {
                for framerate in RATES {
                    let mode =
                        resolve_source_mode(device, "image/jpeg", &session(resolution, framerate));
                    let (w, h) = mode.resolution.dims();
                    let (max_w, max_h) = resolution.dims();
                    assert!(
                        w <= max_w && h <= max_h,
                        "{resolution:?} {framerate:?}: {mode:?}"
                    );
                    assert!(
                        super::rate_value(mode.framerate.fraction()).unwrap()
                            <= super::rate_value(framerate.fraction()).unwrap(),
                        "{resolution:?} {framerate:?}: {mode:?}"
                    );
                }
            }
        }
    }
}
