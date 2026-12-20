use super::{GraphError, GraphSpec};

static OVERRIDE_WARNING: std::sync::Once = std::sync::Once::new();

pub const RK3588_PIXEL_FACTORIES: &[&str] = &[
    "v4l2src",
    "libuvch264src",
    "videotestsrc",
    "textoverlay",
    "rgaconvert",
    "rgacompositor",
    "mppvideodec",
    "mppjpegdec",
    "mpph264enc",
    "mpph265enc",
    "tee",
    "queue",
    "capsfilter",
    "identity",
    "videorate",
    "fallbackswitch",
    "appsink",
    "h264parse",
    "h265parse",
    "jpegparse",
    "mpegtsmux",
    "valve",
    "appsrc",
    "mp4mux",
    "rtmpsrc",
    "srtsrc",
    "udpsrc",
    "flvdemux",
    "decodebin",
    "typefind",
    "multiqueue",
    "tsdemux",
    "alsasrc",
    "pipewiresrc",
    "audiotestsrc",
    "audioconvert",
    "audiomixer",
    "audioresample",
    "audiorate",
    "audiochannelmix",
    "volume",
    "level",
    "fakesink",
    "voaacenc",
    "avenc_aac",
    "opusenc",
    "aacparse",
    "opusparse",
    "avdec_aac",
    "interaudiosrc",
    "interaudiosink",
];

#[must_use]
pub fn software_pixel_override_enabled() -> bool {
    std::env::var("CERASTREAM_ALLOW_SOFTWARE_PIXEL").as_deref() == Ok("1")
}

pub fn audit_rk3588_graph(spec: &GraphSpec) -> Result<(), GraphError> {
    if software_pixel_override_enabled() {
        OVERRIDE_WARNING.call_once(|| {
            crate::jlog!(Warning, "WARNING: CERASTREAM_ALLOW_SOFTWARE_PIXEL=1 bypasses the RK3588 silicon-only graph audit");
        });
        return Ok(());
    }
    for element in &spec.elements {
        audit_rk3588_factory(&element.factory)?;
    }
    Ok(())
}

pub fn audit_rk3588_factory(factory: &str) -> Result<(), GraphError> {
    audit_rk3588_factory_with_override(factory, false)
}

fn audit_rk3588_factory_with_override(
    factory: &str,
    allow_software_pixel: bool,
) -> Result<(), GraphError> {
    if allow_software_pixel || RK3588_PIXEL_FACTORIES.contains(&factory) {
        Ok(())
    } else {
        Err(GraphError::SoftwarePixelPathRejected {
            factory: factory.to_string(),
        })
    }
}

/// Whether `element` is a `capssetter` that can only relabel audio.
///
/// It never touches a buffer, and with `join` set it leaves caps of another media
/// type alone. So one whose own caps are all audio has no effect on a picture,
/// wherever it is linked. The ALSA drift adapter needs one. It is judged by this
/// and not by [`RK3588_PIXEL_FACTORIES`], so a `capssetter` for video, or one in a
/// [`GraphSpec`], stays refused.
#[cfg(feature = "gst")]
fn relabels_only_audio(element: &gstreamer::Element) -> bool {
    use gstreamer::prelude::*;

    if element
        .factory()
        .is_none_or(|factory| factory.name() != "capssetter")
        || !element.property::<bool>("join")
    {
        return false;
    }
    let Some(caps) = element.property::<Option<gstreamer::Caps>>("caps") else {
        return false;
    };
    !caps.is_any()
        && !caps.is_empty()
        && caps
            .iter()
            .all(|structure| structure.name().starts_with("audio/"))
}

/// Records the violation, keeps `element` from starting, and fails its pipeline.
#[cfg(feature = "gst")]
fn refuse(
    element: &gstreamer::Element,
    factory: &str,
    violation: &parking_lot::Mutex<Option<String>>,
) {
    use gstreamer::prelude::*;

    *violation.lock() = Some(factory.to_string());
    element.set_locked_state(true);
    let message = gstreamer::message::Error::builder(
        gstreamer::CoreError::Failed,
        &format!("software-pixel-path-rejected: factory '{factory}'"),
    )
    .src(element)
    .build();
    let _ = element.post_message(message);
}

#[cfg(feature = "gst")]
pub struct Rk3588PipelineAudit {
    pipeline: gstreamer::Pipeline,
    handler: Option<gstreamer::glib::SignalHandlerId>,
    violation: std::sync::Arc<parking_lot::Mutex<Option<String>>>,
}

#[cfg(feature = "gst")]
impl Rk3588PipelineAudit {
    #[must_use]
    pub fn install(pipeline: &gstreamer::Pipeline) -> Self {
        use gstreamer::prelude::*;

        let violation = std::sync::Arc::new(parking_lot::Mutex::new(None));
        let callback_violation = std::sync::Arc::clone(&violation);
        let bypass = software_pixel_override_enabled();
        let handler = pipeline.connect_deep_element_added(move |_, _, element| {
            if bypass {
                return;
            }
            let Some(factory) = element.factory() else {
                return;
            };
            let name = factory.name();
            // A plain bin only groups elements, and each of those is judged here on
            // its own.
            if name == "bin" {
                return;
            }
            if relabels_only_audio(element) {
                // That holds for as long as its settings do.
                let violation = std::sync::Arc::downgrade(&callback_violation);
                element.connect_notify(None, move |element, _| {
                    if let Some(violation) = violation.upgrade() {
                        if !relabels_only_audio(element) {
                            refuse(element, "capssetter", &violation);
                        }
                    }
                });
                return;
            }
            if audit_rk3588_factory(name.as_str()).is_err() {
                refuse(element, name.as_str(), &callback_violation);
            }
        });
        Self {
            pipeline: pipeline.clone(),
            handler: Some(handler),
            violation,
        }
    }

    pub fn violation(&self) -> Result<(), GraphError> {
        let violation = self.violation.lock().clone();
        match violation {
            Some(factory) => Err(GraphError::SoftwarePixelPathRejected { factory }),
            None => Ok(()),
        }
    }
}

#[cfg(feature = "gst")]
impl Drop for Rk3588PipelineAudit {
    fn drop(&mut self) {
        use gstreamer::prelude::*;

        if let Some(handler) = self.handler.take() {
            self.pipeline.disconnect(handler);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{
        AudioCodec, EncodeSpec, Overrides, PlatformProfile, SourceKind, VideoCodec,
    };

    #[test]
    fn every_rk3588_fixture_graph_passes_the_allow_list() {
        for source in [
            SourceKind::Hdmi,
            SourceKind::LibuvcH264,
            SourceKind::UvcH265,
            SourceKind::UsbMjpeg,
            SourceKind::RtmpLocalhost,
            SourceKind::SrtPort4000,
            SourceKind::TestPattern,
        ] {
            let graph = crate::graph::build(
                PlatformProfile::Rk3588,
                source,
                EncodeSpec::new(VideoCodec::H264, AudioCodec::Aac),
                &Overrides {
                    bitrate_overlay: Some(false),
                    video_device: Some("/dev/test-capture".into()),
                    audio_device: Some("hw:CARD=test-capture".into()),
                    ..Overrides::default()
                },
            )
            .expect("RK3588 fixture graph builds");
            audit_rk3588_graph(&graph).expect("fixture obeys silicon-only policy");
        }
    }

    #[test]
    fn a_dynamically_added_banned_element_fails_the_leg_typed() {
        use gstreamer::prelude::*;

        gstreamer::init().expect("GStreamer init");
        let pipeline = gstreamer::Pipeline::new();
        let audit = Rk3588PipelineAudit::install(&pipeline);
        let banned = gstreamer::ElementFactory::make("videoconvert")
            .build()
            .expect("videoconvert fixture");
        pipeline.add(&banned).expect("inject banned child");
        match audit.violation() {
            Err(GraphError::SoftwarePixelPathRejected { factory }) => {
                assert_eq!(factory, "videoconvert");
            }
            other => panic!("expected typed dynamic rejection, got {other:?}"),
        }
        assert_refused(&pipeline, &banned);
        assert!(
            banned.is_locked_state(),
            "rejected dynamic element cannot stream"
        );
    }

    /// The pipeline has failed with the typed reason, and names `element` as the source.
    fn assert_refused(pipeline: &gstreamer::Pipeline, element: &gstreamer::Element) {
        use gstreamer::prelude::*;

        let message = pipeline
            .bus()
            .and_then(|bus| bus.pop_filtered(&[gstreamer::MessageType::Error]))
            .expect("a violation posts an immediate pipeline error");
        assert_eq!(message.src(), Some(element.upcast_ref()));
        match message.view() {
            gstreamer::MessageView::Error(error) => assert!(
                error
                    .error()
                    .message()
                    .contains("software-pixel-path-rejected"),
                "typed reason is preserved on the bus"
            ),
            other => panic!("expected error message, got {other:?}"),
        }
    }

    /// A `capssetter` with `caps`, added to an audited pipeline inside a bin, as a
    /// capture branch is.
    fn add_capssetter(
        caps: Option<&str>,
        join: bool,
    ) -> (gstreamer::Pipeline, Rk3588PipelineAudit, gstreamer::Element) {
        use gstreamer::prelude::*;

        gstreamer::init().expect("GStreamer init");
        let pipeline = gstreamer::Pipeline::new();
        let audit = Rk3588PipelineAudit::install(&pipeline);
        let setter = gstreamer::ElementFactory::make("capssetter")
            .property("join", join)
            .build()
            .expect("capssetter fixture");
        if let Some(caps) = caps {
            setter.set_property("caps", caps.parse::<gstreamer::Caps>().expect("caps"));
        }
        let branch = gstreamer::Bin::new();
        branch.add(&setter).expect("fill the branch");
        pipeline.add(&branch).expect("add the branch");
        (pipeline, audit, setter)
    }

    #[test]
    fn a_capssetter_for_audio_is_admitted() {
        use gstreamer::prelude::*;

        let (_pipeline, audit, setter) = add_capssetter(Some("audio/x-raw,rate=48000"), true);
        // The drift adapter changes the rate as it goes.
        let caps = "audio/x-raw,rate=48001".parse::<gstreamer::Caps>();
        setter.set_property("caps", caps.expect("caps"));
        audit
            .violation()
            .expect("relabelling audio touches no pixel");
        assert!(!setter.is_locked_state());
    }

    #[test]
    fn an_admitted_capssetter_is_refused_once_it_could_relabel_video() {
        use gstreamer::prelude::*;

        gstreamer::init().expect("GStreamer init");
        let video = "video/x-raw,format=NV12".parse::<gstreamer::Caps>();
        let video = video.expect("caps");
        let changes: [&dyn Fn(&gstreamer::Element); 2] =
            [&|setter| setter.set_property("caps", &video), &|setter| {
                setter.set_property("join", false)
            }];
        for change in changes {
            let (pipeline, audit, setter) = add_capssetter(Some("audio/x-raw,rate=48000"), true);
            audit.violation().expect("admitted at first");
            change(&setter);
            assert!(matches!(
                audit.violation(),
                Err(GraphError::SoftwarePixelPathRejected { factory }) if factory == "capssetter"
            ));
            assert!(setter.is_locked_state());
            assert_refused(&pipeline, &setter);
        }
    }

    #[test]
    fn a_capssetter_that_could_relabel_video_is_refused() {
        use gstreamer::prelude::*;

        for (caps, join) in [
            (Some("video/x-raw,format=NV12"), true),
            (Some("video/x-raw(memory:DMABuf),format=DMA_DRM"), true),
            (Some("audio/x-raw,rate=48000;video/x-raw"), true),
            // Without `join` it forces its caps on any media type.
            (Some("audio/x-raw,rate=48000"), false),
            (Some("ANY"), true),
            (Some("EMPTY"), true),
            (None, true),
        ] {
            let (pipeline, audit, setter) = add_capssetter(caps, join);
            let verdict = audit.violation();
            assert!(
                matches!(
                    &verdict,
                    Err(GraphError::SoftwarePixelPathRejected { factory }) if factory == "capssetter"
                ),
                "{caps:?}, join {join}: {verdict:?}"
            );
            assert!(setter.is_locked_state(), "{caps:?}, join {join}");
            assert_refused(&pipeline, &setter);
        }
    }

    #[test]
    fn a_banned_element_is_refused_at_any_depth_of_plain_bins() {
        use gstreamer::prelude::*;

        gstreamer::init().expect("GStreamer init");
        let pipeline = gstreamer::Pipeline::new();
        let audit = Rk3588PipelineAudit::install(&pipeline);
        let outer = gstreamer::Bin::new();
        pipeline.add(&outer).expect("add the outer bin");
        let inner = gstreamer::Bin::new();
        outer.add(&inner).expect("add the inner bin");
        audit.violation().expect("a plain bin handles no pixel");

        let banned = gstreamer::ElementFactory::make("videoconvert")
            .build()
            .expect("videoconvert fixture");
        inner.add(&banned).expect("inject banned child");
        assert!(matches!(
            audit.violation(),
            Err(GraphError::SoftwarePixelPathRejected { factory }) if factory == "videoconvert"
        ));
        assert!(banned.is_locked_state());
        assert_refused(&pipeline, &banned);
    }

    #[test]
    fn a_capssetter_in_a_graph_description_is_refused() {
        let mut graph = crate::graph::build(
            PlatformProfile::Rk3588,
            SourceKind::Hdmi,
            EncodeSpec::new(VideoCodec::H264, AudioCodec::Aac),
            &Overrides {
                video_device: Some("/dev/test-capture".into()),
                audio_device: Some("hw:CARD=test-capture".into()),
                ..Overrides::default()
            },
        )
        .expect("RK3588 fixture graph builds");
        let mut setter = graph.elements[0].clone();
        setter.factory = "capssetter".into();
        graph.elements.push(setter);
        assert!(matches!(
            audit_rk3588_graph(&graph),
            Err(GraphError::SoftwarePixelPathRejected { factory }) if factory == "capssetter"
        ));
    }

    #[test]
    fn debug_override_permits_an_explicit_software_pixel_factory() {
        assert!(audit_rk3588_factory_with_override("videoconvert", true).is_ok());
        assert!(matches!(
            audit_rk3588_factory_with_override("videoconvert", false),
            Err(GraphError::SoftwarePixelPathRejected { .. })
        ));
    }
}
