//! Network-ingest (RTMP/SRT) leg assembly and embedded-audio splicing, extracted
//! from the engine facade (E5, no behavior change).

use std::str::FromStr;
use std::sync::Arc;

use super::encode::property_error;
use cerastream_core::graph::properties::CheckedPropertyExt;
use gstreamer as gst;
use gstreamer::prelude::*;

use cerastream_core::graph::{self, AudioCodec};
use cerastream_core::sources::{srt_ingest_uri, InputKind};
use cerastream_core::switching::DEFAULT_AUDIO_CAPS;
use cerastream_hal::HardwareKind;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::messages::AudioConfig;

use crate::audio::{resolve_audio_plan, AudioPlan};

use super::audio::{make_program_level, resolve_audio_codec};
use super::encode::{link, make};
use super::probe::{network_input_codec_token, NetworkCodecCell};
mod declared;
mod srt_retry;

type PadLinker = fn(&gst::Pipeline, &gst::Pad, &gst::Pad) -> Result<(), EngineError>;

fn decode_path(platform: HardwareKind) -> (&'static str, PadLinker) {
    match platform {
        HardwareKind::Rk3588 => ("tsdemux", declared::link_pad),
        HardwareKind::Generic | HardwareKind::N100 | HardwareKind::Jetson => {
            ("decodebin", link_dynamic_source_pad)
        }
    }
}

/// Whether to route a network source's embedded audio into the program mux — the
/// resolved [`AudioPlan::NetworkEmbedded`] case (network ingest + `default`/omitted
/// mode + no configured device). An explicit device routes the ALSA leg; `none`
/// suppresses audio entirely.
pub(crate) fn network_embedded_audio_enabled(
    kind: &InputKind,
    audio: Option<&AudioConfig>,
) -> bool {
    let is_network = matches!(kind, InputKind::RtmpLocalhost | InputKind::SrtIngest { .. });
    matches!(
        resolve_audio_plan(
            audio.and_then(|a| a.mode),
            audio.and_then(|a| a.device.as_deref()),
            is_network,
        ),
        Ok(AudioPlan::NetworkEmbedded)
    )
}

/// The engine-default audio encode chain for a network embedded-audio branch: the
/// codec's encoder + parser factories, resolved through the same
/// [`graph::builder::audio_encoder_element`] authority the ALSA path uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NetworkAudioBranch {
    pub(crate) encoder: &'static str,
    pub(crate) parser: &'static str,
}

pub(crate) fn resolve_network_audio_branch(audio: Option<&AudioConfig>) -> NetworkAudioBranch {
    let codec = resolve_audio_codec(audio.and_then(|a| a.codec.as_deref()));
    NetworkAudioBranch {
        encoder: graph::builder::audio_encoder_element(codec, false),
        parser: match codec {
            AudioCodec::Opus => "opusparse",
            AudioCodec::Aac => "aacparse",
        },
    }
}

/// Media kind of a demuxer src pad, classified by pad name (flvdemux `video`/
/// `audio`) then by caps (decodebin's caps-typed `src_%u`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NetworkMedia {
    Video,
    Audio,
    Unknown,
}

pub(crate) fn network_pad_media(pad: &gst::Pad) -> NetworkMedia {
    let name = pad.name();
    if name.starts_with("video") {
        return NetworkMedia::Video;
    }
    if name.starts_with("audio") {
        return NetworkMedia::Audio;
    }
    let caps = pad.current_caps().unwrap_or_else(|| pad.query_caps(None));
    match caps.structure(0).map(gst::structure::StructureRef::name) {
        Some(n) if n.starts_with("video/") => NetworkMedia::Video,
        Some(n) if n.starts_with("audio/") => NetworkMedia::Audio,
        _ => NetworkMedia::Unknown,
    }
}

/// Whether the first structure of `caps` is a raw (already-decoded) media type.
pub(crate) fn caps_is_raw(caps: &gst::Caps) -> bool {
    caps.structure(0).is_some_and(|s| {
        let name = s.name();
        name.starts_with("video/x-raw") || name.starts_with("audio/x-raw")
    })
}

/// Build the source + demuxer head for a network ingest kind, mirroring
/// [`SourceSpec`]'s rtmp (`rtmpsrc ! flvdemux`) and srt (`srtsrc ! decodebin`) legs.
/// The SRT leg is an `srtsrc` CALLER pulling the pinned loopback MediaMTX URI —
/// `auto-reconnect` on and `wait-for-connection` off so a down/absent publisher
/// never blocks PLAYING; `decodebin` demuxes the muxed MPEG-TS so embedded audio
/// survives into the program mux.
#[cfg(test)]
pub(crate) fn network_source_elements(
    kind: &InputKind,
) -> Result<(gst::Element, gst::Element), EngineError> {
    network_source_elements_with(kind, "decodebin")
}

fn network_source_elements_with(
    kind: &InputKind,
    srt_demux: &str,
) -> Result<(gst::Element, gst::Element), EngineError> {
    match kind {
        InputKind::RtmpLocalhost => {
            let src = make("rtmpsrc")?;
            src.set_property_from_str_checked("location", "rtmp://127.0.0.1/publish/live")
                .map_err(property_error)?;
            Ok((src, make("flvdemux")?))
        }
        InputKind::SrtIngest { port } => {
            let src = make("srtsrc")?;
            src.set_property_from_str_checked("uri", &srt_ingest_uri(*port))
                .map_err(property_error)?;
            src.set_property_from_str_checked("mode", "caller")
                .map_err(property_error)?;
            src.set_property_from_str_checked("auto-reconnect", "true")
                .map_err(property_error)?;
            src.set_property_from_str_checked("wait-for-connection", "false")
                .map_err(property_error)?;
            Ok((src, make(srt_demux)?))
        }
        _ => Err(EngineError::Internal(
            "network_source_elements called with a non-network kind".to_string(),
        )),
    }
}

/// Pre-build the network video branch into a fresh `fallbackswitch` sink pad
/// (`videoconvert → videoscale → videorate → capsfilter → queue`), returning the
/// branch head's sink pad (where the demux video pad links, after a decode step
/// when compressed) and the switch sink pad (the leg id).
pub(crate) fn build_network_video_branch(
    pipeline: &gst::Pipeline,
    switch: &gst::Element,
    caps: &gst::Caps,
    index: usize,
    platform: HardwareKind,
) -> Result<(gst::Pad, gst::Pad), EngineError> {
    let convert = make(if platform == HardwareKind::Rk3588 {
        "rgaconvert"
    } else {
        "videoconvert"
    })?;
    let scale = (platform != HardwareKind::Rk3588)
        .then(|| make("videoscale"))
        .transpose()?;
    let rate = make("videorate")?;
    let capsfilter = make("capsfilter")?;
    capsfilter
        .set_property_checked("caps", caps)
        .map_err(property_error)?;
    let queue = make("queue")?;

    let mut chain = vec![&convert];
    chain.extend(scale.iter());
    chain.extend([&rate, &capsfilter, &queue]);
    for e in chain {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add network video element: {err}")))?;
    }
    if let Some(scale) = &scale {
        link(&convert, scale)?;
        link(scale, &rate)?;
    } else {
        link(&convert, &rate)?;
    }
    link(&rate, &capsfilter)?;
    link(&capsfilter, &queue)?;

    let sink_pad = switch.request_pad_simple("sink_%u").ok_or_else(|| {
        EngineError::Internal("fallbackswitch denied a network video sink pad".to_string())
    })?;
    sink_pad
        .set_property_checked("priority", u32::try_from(index).unwrap_or(u32::MAX))
        .map_err(property_error)?;
    let queue_src = queue
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("network video queue has no src pad".to_string()))?;
    queue_src
        .link(&sink_pad)
        .map_err(|e| EngineError::Internal(format!("link network video into switch: {e}")))?;

    let head_sink = convert
        .static_pad("sink")
        .ok_or_else(|| EngineError::Internal("videoconvert has no sink pad".to_string()))?;
    Ok((head_sink, sink_pad))
}

/// Splice the embedded-audio encode chain into the program mux when a network
/// source's audio pad appears: `(decode when compressed →) audioconvert →
/// audioresample → capsfilter → level → encoder → parser → mpegtsmux.sink_%d`. Built
/// lazily on pad-added so a video-only publish never leaves the mux a stalled,
/// buffer-less audio request pad. Returns the mux request sink pad.
///
/// The `level` tap is the ADR-0007 §13 `Active` meter source, and it is not optional
/// here: `meter_mode_for` resolves an ingest start to [`MeterMode::ProgramAudio`],
/// which TAKES THE LEASE and releases the idle sidecar for the whole session. Without
/// a tap on this chain nothing then feeds `StreamingLevelTap`, so the meter goes dark
/// from the first frame to the last — exactly what the shared tail's own test warns
/// about, for the one shape that test never covered.
#[cfg(test)]
pub(crate) fn attach_embedded_audio(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    branch: &NetworkAudioBranch,
    src_pad: &gst::Pad,
) -> Result<gst::Pad, EngineError> {
    attach_embedded_audio_with(pipeline, mux, branch, src_pad, link_dynamic_source_pad)
}

fn attach_embedded_audio_with(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    branch: &NetworkAudioBranch,
    src_pad: &gst::Pad,
    link_pad: PadLinker,
) -> Result<gst::Pad, EngineError> {
    let convert = make("audioconvert")?;
    let resample = make("audioresample")?;
    let capsfilter = make("capsfilter")?;
    let caps = gst::Caps::from_str(DEFAULT_AUDIO_CAPS)
        .map_err(|e| EngineError::Internal(format!("audio caps '{DEFAULT_AUDIO_CAPS}': {e}")))?;
    capsfilter
        .set_property_checked("caps", &caps)
        .map_err(property_error)?;
    let level = make_program_level()?;
    let encoder = make(branch.encoder)?;
    let parser = make(branch.parser)?;

    for e in [&convert, &resample, &capsfilter, &level, &encoder, &parser] {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add embedded audio element: {err}")))?;
        e.sync_state_with_parent()
            .map_err(|err| EngineError::Internal(format!("sync embedded audio element: {err}")))?;
    }
    link(&convert, &resample)?;
    link(&resample, &capsfilter)?;
    link(&capsfilter, &level)?;
    link(&level, &encoder)?;
    link(&encoder, &parser)?;

    let mux_sink = mux.request_pad_simple("sink_%d").ok_or_else(|| {
        EngineError::Internal("mpegtsmux denied an embedded audio sink pad".to_string())
    })?;
    let parser_src = parser
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("audio parser has no src pad".to_string()))?;
    parser_src
        .link(&mux_sink)
        .map_err(|e| EngineError::Internal(format!("link embedded audio into mux: {e}")))?;

    let head_sink = convert
        .static_pad("sink")
        .ok_or_else(|| EngineError::Internal("audioconvert has no sink pad".to_string()))?;
    link_pad(pipeline, src_pad, &head_sink)?;
    Ok(mux_sink)
}

/// Link a dynamic demuxer src `pad` into `dest` (a branch head sink pad),
/// inserting a `decodebin` decode step first when the pad carries a compressed
/// format (flvdemux audio/video pads); a raw pad (srt's `decodebin` already
/// decoded) links straight through.
pub(crate) fn link_dynamic_source_pad(
    pipeline: &gst::Pipeline,
    pad: &gst::Pad,
    dest: &gst::Pad,
) -> Result<(), EngineError> {
    let caps = pad.current_caps().unwrap_or_else(|| pad.query_caps(None));
    if caps_is_raw(&caps) {
        pad.link(dest)
            .map_err(|e| EngineError::Internal(format!("link raw source pad: {e}")))?;
        return Ok(());
    }
    let decode = make("decodebin")?;
    pipeline
        .add(&decode)
        .map_err(|e| EngineError::Internal(format!("add audio decodebin: {e}")))?;
    decode
        .sync_state_with_parent()
        .map_err(|e| EngineError::Internal(format!("sync audio decodebin: {e}")))?;
    let decode_sink = decode
        .static_pad("sink")
        .ok_or_else(|| EngineError::Internal("decodebin has no sink pad".to_string()))?;
    pad.link(&decode_sink)
        .map_err(|e| EngineError::Internal(format!("link compressed source pad: {e}")))?;
    let dest = dest.clone();
    decode.connect_pad_added(move |_, decoded| {
        let _ = decoded.link(&dest);
    });
    Ok(())
}

/// Realize a network ingest source (rtmp/srt) onto the program pipeline: add the
/// source + demuxer, pre-build the video branch into a fresh switch sink pad, and
/// install a demuxer `pad-added` handler routing the dynamic video pad into that
/// branch and — in embedded-audio mode — the dynamic audio pad into a lazily-built
/// encode chain terminating in an `mpegtsmux` request pad. Returns the switch sink
/// pad (the leg's id pad). The handler weak-holds the pipeline so the closure never
/// forms a parent-child reference cycle with it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn splice_network_leg(
    pipeline: &gst::Pipeline,
    switch: &gst::Element,
    mux: &gst::Element,
    kind: &InputKind,
    caps: &gst::Caps,
    index: usize,
    audio: Option<NetworkAudioBranch>,
    codec_cell: Option<Arc<NetworkCodecCell>>,
    platform: HardwareKind,
) -> Result<gst::Pad, EngineError> {
    let (srt_demux, link_pad) = decode_path(platform);
    let (source, demux) = network_source_elements_with(kind, srt_demux)?;
    for e in [&source, &demux] {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add network source element: {err}")))?;
    }
    link(&source, &demux)?;
    if matches!(kind, InputKind::SrtIngest { .. }) {
        srt_retry::pace(pipeline);
    }

    // SRT ingest demuxes through `decodebin`, whose pad-added exposes DECODED (raw)
    // pads — the encoded media type is invisible there. Capture it PRE-DECODE via
    // decodebin's `autoplug-continue`, so `input_codec` is the true incoming codec.
    if let Some(cell) = codec_cell.as_ref() {
        if srt_demux == "decodebin" && matches!(kind, InputKind::SrtIngest { .. }) {
            install_predecode_codec_sniffer(&demux, cell);
        }
    }

    let (video_head, switch_pad) =
        build_network_video_branch(pipeline, switch, caps, index, platform)?;

    let pipeline_weak = pipeline.downgrade();
    let mux = mux.clone();
    demux.connect_pad_added(move |_demux, pad| {
        let Some(pipeline) = pipeline_weak.upgrade() else {
            return;
        };
        match network_pad_media(pad) {
            NetworkMedia::Video => {
                // RTMP `flvdemux` exposes the ENCODED video pad directly, so its
                // caps ARE the pre-decode codec — record it here. An SRT raw pad
                // yields None (handled by the autoplug sniffer installed above).
                if let Some(cell) = codec_cell.as_ref() {
                    let pad_caps = pad.current_caps().unwrap_or_else(|| pad.query_caps(None));
                    if let Some(token) = network_input_codec_token(&pad_caps) {
                        cell.resolve(token);
                    }
                }
                if let Err(e) = link_pad(&pipeline, pad, &video_head) {
                    eprintln!("network video pad link failed: {e}");
                    if srt_demux == "tsdemux" {
                        gst::element_error!(pipeline, gst::StreamError::Decode, ("{e}"));
                    }
                }
            }
            NetworkMedia::Audio => {
                if let Some(branch) = audio.as_ref() {
                    if let Err(e) =
                        attach_embedded_audio_with(&pipeline, &mux, branch, pad, link_pad)
                    {
                        eprintln!("embedded audio pad link failed: {e}");
                        if srt_demux == "tsdemux" {
                            gst::element_error!(pipeline, gst::StreamError::Decode, ("{e}"));
                        }
                    }
                }
            }
            NetworkMedia::Unknown => {}
        }
    });

    Ok(switch_pad)
}

/// Hook `decodebin`'s `autoplug-continue` to capture the PRE-DECODE encoded media
/// type of an SRT ingest (decodebin's pad-added exposes only raw pads). The signal
/// fires with each candidate pad's caps as decodebin autoplugs the chain; the first
/// encoded token resolves the cell. Always returns `true` so autoplugging is
/// unchanged.
pub(crate) fn install_predecode_codec_sniffer(demux: &gst::Element, cell: &Arc<NetworkCodecCell>) {
    let cell = Arc::clone(cell);
    demux.connect("autoplug-continue", false, move |args| {
        if let Some(caps) = args.get(2).and_then(|v| v.get::<gst::Caps>().ok()) {
            if let Some(token) = network_input_codec_token(&caps) {
                cell.resolve(token);
            }
        }
        Some(true.to_value())
    });
}
