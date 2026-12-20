use super::super::{encode::make, platform_plan::PlatformPlan, probe::detect_decoders};
use cerastream_core::graph::VideoCodec;
use cerastream_hal::{select_decoder, DecoderCodec};
use cerastream_ipc::error::EngineError;
use gst::prelude::*;
use gstreamer as gst;

fn plan(caps: &gst::Caps, platform: PlatformPlan) -> Result<(&'static str, String), EngineError> {
    plan_with(caps, platform, detect_decoders)
}

fn plan_with(
    caps: &gst::Caps,
    platform: PlatformPlan,
    detect: impl FnOnce(DecoderCodec) -> Vec<cerastream_hal::DetectedDecoder>,
) -> Result<(&'static str, String), EngineError> {
    let structure = caps
        .structure(0)
        .ok_or_else(|| EngineError::ParamsInvalid("network input has no codec caps".into()))?;
    let (parser, codec) = match structure.name().as_str() {
        name if name == VideoCodec::H264.info().media_type => {
            (VideoCodec::H264.info().parser_factory, DecoderCodec::H264)
        }
        name if name == VideoCodec::H265.info().media_type => {
            (VideoCodec::H265.info().parser_factory, DecoderCodec::H265)
        }
        "image/jpeg" | "video/mjpeg" => ("jpegparse", DecoderCodec::Mjpeg),
        "audio/mpeg" if matches!(structure.get::<i32>("mpegversion"), Ok(2 | 4)) => {
            return Ok(("aacparse", "avdec_aac".into()));
        }
        _ => {
            return Err(EngineError::ParamsInvalid(format!(
                "unsupported network input caps: {caps}"
            )))
        }
    };
    let decoder = select_decoder(codec, &detect(codec), platform.kind)
        .map_err(|error| EngineError::ParamsInvalid(format!("decoder-unavailable: {error}")))?;
    Ok((parser, decoder.element))
}

pub(super) fn link_pad(
    pipeline: &gst::Pipeline,
    pad: &gst::Pad,
    dest: &gst::Pad,
    platform: PlatformPlan,
) -> Result<(), EngineError> {
    let caps = pad.current_caps().unwrap_or_else(|| pad.query_caps(None));
    let (parser, decoder) = plan(&caps, platform)?;
    let parser = make(parser)?;
    let decoder = make(&decoder)?;
    let sink = parser
        .static_pad("sink")
        .ok_or_else(|| EngineError::Internal("declared parser has no sink".into()))?;
    let source = decoder
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("declared decoder has no source".into()))?;
    pipeline
        .add_many([&parser, &decoder])
        .map_err(|error| EngineError::Internal(format!("add declared decode: {error}")))?;
    let result = (|| {
        super::super::encode::link(&parser, &decoder)?;
        source
            .link(dest)
            .map_err(|error| EngineError::Internal(format!("link decoded pad: {error}")))?;
        decoder
            .sync_state_with_parent()
            .map_err(|error| EngineError::Internal(format!("sync decoder: {error}")))?;
        parser
            .sync_state_with_parent()
            .map_err(|error| EngineError::Internal(format!("sync parser: {error}")))?;
        pad.link(&sink)
            .map_err(|error| EngineError::Internal(format!("link encoded pad: {error}")))?;
        Ok(())
    })();
    if result.is_err() {
        let _ = super::pads::close(pipeline, &[decoder, parser]);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use cerastream_hal::HardwareKind;
    use std::str::FromStr;

    #[test]
    fn declared_video_never_falls_back_or_phantom_selects() {
        use cerastream_hal::{DecoderClass, DetectedDecoder};
        gst::init().unwrap();
        for (caps, parser, factory) in [
            ("video/x-h264", "h264parse", "mppvideodec"),
            ("video/x-h265", "h265parse", "mppvideodec"),
            ("image/jpeg", "jpegparse", "mppjpegdec"),
        ] {
            let caps = gst::Caps::from_str(caps).unwrap();
            assert_eq!(
                plan_with(&caps, PlatformPlan::new(HardwareKind::Rk3588), |_| vec![
                    DetectedDecoder::new(factory, DecoderClass::Hardware, 64)
                ])
                .unwrap(),
                (parser, factory.into())
            );
            assert!(matches!(
                plan_with(&caps, PlatformPlan::new(HardwareKind::Rk3588), |_| vec![
                    DetectedDecoder::new("software", DecoderClass::Software, 512)
                ]),
                Err(EngineError::ParamsInvalid(_))
            ));
            assert!(matches!(
                plan_with(&caps, PlatformPlan::new(HardwareKind::Rk3588), |_| vec![]),
                Err(EngineError::ParamsInvalid(_))
            ));
        }
    }

    #[test]
    fn aac_is_explicit_and_other_audio_is_refused() {
        gst::init().unwrap();
        for version in [2, 4] {
            assert_eq!(
                plan(
                    &gst::Caps::from_str(&format!("audio/mpeg,mpegversion={version}")).unwrap(),
                    PlatformPlan::new(HardwareKind::Rk3588)
                )
                .unwrap(),
                ("aacparse", "avdec_aac".into())
            );
        }
        for caps in ["audio/mpeg,mpegversion=1", "audio/x-opus", "audio/x-raw"] {
            assert!(matches!(
                plan(
                    &gst::Caps::from_str(caps).unwrap(),
                    PlatformPlan::new(HardwareKind::Rk3588)
                ),
                Err(EngineError::ParamsInvalid(_))
            ));
        }
    }

    #[test]
    fn only_island_srt_uses_an_explicit_demuxer() {
        gst::init().unwrap();
        let kind = cerastream_core::sources::InputKind::SrtIngest { port: 4001 };
        for platform in [
            HardwareKind::Generic,
            HardwareKind::N100,
            HardwareKind::Jetson,
            HardwareKind::Rk3588,
        ] {
            let (demux, _) = super::super::decode_path(PlatformPlan::new(platform));
            let (source, element) =
                super::super::network_source_elements_with(&kind, demux).unwrap();
            assert_eq!(source.factory().unwrap().name(), "srtsrc");
            assert_eq!(
                element.factory().unwrap().name(),
                match platform {
                    HardwareKind::Rk3588 => "tsdemux",
                    _ => "decodebin",
                }
            );
        }
    }
}
