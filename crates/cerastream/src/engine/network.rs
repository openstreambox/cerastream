//! Network-ingest (RTMP/SRT) leg assembly and embedded-audio splicing, extracted
//! from the engine facade (E5, no behavior change).

use std::str::FromStr;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use super::encode::property_error;
use cerastream_core::graph::properties::{apply_properties, CheckedPropertyExt};
use gstreamer as gst;
use gstreamer::prelude::*;
use parking_lot::Mutex;

use cerastream_core::graph::{self, AudioCodec, ElementSpec};
use cerastream_core::sources::{srt_ingest_uri, InputKind};
use cerastream_core::switching::DEFAULT_AUDIO_CAPS;
use cerastream_hal::platform::{Provider, Slot};
use cerastream_ipc::error::EngineError;
use cerastream_ipc::messages::{AudioConfig, StartParams};

use crate::audio::{resolve_audio_plan, AudioPlan};

use super::audio::{make_program_level, resolve_audio_codec};
use super::capture::{capture_intent_from_pipeline, network_leg};
use super::encode::{link, make, make_from_spec, set_audio_delay_signed};
use super::platform_plan::PlatformPlan;
use super::probe::{network_input_codec_token, NetworkCodecCell};
use super::{Inner, AUDIO_DELAY_ELEMENT};
mod declared;
mod pads;
mod srt_retry;

type PadLinker =
    dyn Fn(&gst::Pipeline, &gst::Pad, &gst::Pad) -> Result<(), EngineError> + Send + Sync;
pub(super) const INGEST_ENDED: &str = "cerastream-ingest-ended";

pub(super) fn decode_path(plan: PlatformPlan) -> (&'static str, Box<PadLinker>) {
    let (demux, declared) = match plan.provider(Slot::NetworkDecode) {
        Ok(Provider::Element(decl)) => (decl.factory, true),
        Ok(Provider::Autoplug) => ("decodebin", false),
        _ => unreachable!("every built-in NetworkDecode slot declares a demuxer or autoplug"),
    };
    let link: Box<PadLinker> = if declared {
        Box::new(move |pipeline, pad, dest| declared::link_pad(pipeline, pad, dest, plan))
    } else {
        Box::new(link_dynamic_source_pad)
    };
    (demux, link)
}

/// How long a network camera may send no picture before a change counts it as away.
const CAMERA_SILENCE: Duration = Duration::from_secs(1);

impl Inner {
    /// The network camera `params` picks, if it is the one on air and has stopped sending.
    /// A new graph would wait for its first picture, and so would the rollback's.
    pub(super) fn absent_network_camera(&self, params: &StartParams) -> Option<&'static str> {
        let (camera, _) = network_leg(capture_intent_from_pipeline(&params.pipeline).ok()?)?;
        let session = self.session.as_ref()?;
        let last_picture = session.metrics.lock().last_buffer;
        let silent = last_picture.is_some_and(|at| at.elapsed() >= CAMERA_SILENCE);
        (silent && session.active == camera.as_str()).then_some(camera.as_str())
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
    if let Some(inputs) = audio.and_then(|audio| audio.inputs.as_ref()) {
        return is_network && inputs.iter().any(super::audio_mix::may_read_embedded);
    }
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

/// What the session shares with the sound of its network input.
#[derive(Clone)]
pub(crate) struct EmbeddedSound {
    pub(crate) branch: NetworkAudioBranch,
    pub(crate) delay_ms: Arc<Mutex<i32>>,
    /// Set while the input's sound is lost: its track ended or cannot be decoded.
    /// An input that never had sound leaves it clear.
    pub(crate) silenced: Arc<AtomicBool>,
}

impl EmbeddedSound {
    pub(crate) fn new(audio: Option<&AudioConfig>) -> Self {
        Self {
            branch: resolve_network_audio_branch(audio),
            delay_ms: Arc::new(Mutex::new(super::audio::initial_audio_delay_ms(audio))),
            silenced: Arc::default(),
        }
    }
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

pub(super) fn network_source_elements_with(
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

pub(crate) fn network_video_branch_plan(caps: &str, plan: PlatformPlan) -> Vec<ElementSpec> {
    let normalize = match plan.provider(Slot::Normalize) {
        Ok(Provider::Element(decl)) => decl,
        _ => unreachable!("every built-in Normalize slot declares an element"),
    };
    let convert = ElementSpec::new(normalize.factory);
    let scale = normalize
        .needs_scaler
        .then(|| ElementSpec::new("videoscale"));
    let mut chain = vec![convert];
    chain.extend(scale);
    chain.extend([
        ElementSpec::new("videorate"),
        ElementSpec::caps(caps),
        ElementSpec::new("queue"),
    ]);
    chain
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
    plan: PlatformPlan,
) -> Result<(gst::Pad, gst::Pad), EngineError> {
    let chain = network_video_branch_plan(&caps.to_string(), plan)
        .iter()
        .map(|spec| {
            let element = make_from_spec(spec)?;
            apply_properties(&element, spec).map_err(property_error)?;
            Ok(element)
        })
        .collect::<Result<Vec<_>, EngineError>>()?;
    for e in &chain {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add network video element: {err}")))?;
    }
    for pair in chain.windows(2) {
        link(&pair[0], &pair[1])?;
    }

    let sink_pad = switch.request_pad_simple("sink_%u").ok_or_else(|| {
        EngineError::Internal("fallbackswitch denied a network video sink pad".to_string())
    })?;
    sink_pad
        .set_property_checked("priority", u32::try_from(index).unwrap_or(u32::MAX))
        .map_err(property_error)?;
    let queue_src = chain[chain.len() - 1]
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("network video queue has no src pad".to_string()))?;
    queue_src
        .link(&sink_pad)
        .map_err(|e| EngineError::Internal(format!("link network video into switch: {e}")))?;
    super::capture_eos::contain(&sink_pad, |pad| {
        if let Some(switch) = pad.parent_element() {
            let message = gst::message::Element::builder(gst::Structure::new_empty(INGEST_ENDED))
                .src(pad)
                .build();
            let _result = switch.post_message(message);
        }
    });

    let head_sink = chain[0]
        .static_pad("sink")
        .ok_or_else(|| EngineError::Internal("videoconvert has no sink pad".to_string()))?;
    Ok((head_sink, sink_pad))
}

/// [`attach_embedded_audio_with`] with the linker of the autoplugging platforms.
#[cfg(test)]
pub(crate) fn attach_embedded_audio(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    branch: &NetworkAudioBranch,
    src_pad: &gst::Pad,
    delay_ms: i32,
) -> Result<gst::Pad, EngineError> {
    attach_embedded_audio_with(
        pipeline,
        mux,
        branch,
        src_pad,
        delay_ms,
        &link_dynamic_source_pad,
    )
}

/// Connects one embedded sound track the way [`pads::IngestPads`] does. Returns the
/// mux request sink pad.
#[cfg(test)]
pub(super) fn attach_embedded_audio_with(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    branch: &NetworkAudioBranch,
    src_pad: &gst::Pad,
    delay_ms: i32,
    link_pad: &PadLinker,
) -> Result<gst::Pad, EngineError> {
    let (head, mux_sink) = match super::audio_mix::embedded_mix_head(pipeline) {
        Some(head) => head.map(|head| (head.clone(), head))?,
        None => build_embedded_audio(pipeline, mux, branch, delay_ms)?,
    };
    pads::release(pipeline, &head, src_pad)?;
    link_pad(pipeline, src_pad, &head)?;
    Ok(mux_sink)
}

/// Splice the embedded-audio encode chain into the program mux when a network
/// source's audio pad appears: `(decode when compressed →) queue → audioconvert →
/// audioresample → capsfilter → level → a_delay → encoder → parser → mpegtsmux.sink_%d`. Built
/// lazily on pad-added so a video-only publish never leaves the mux a stalled,
/// buffer-less audio request pad. Returns the chain's head, which a decoded track
/// links to, and the mux request sink pad.
///
/// The queue keeps the demuxer's only thread out of the mux. After the feed
/// pauses, sound comes back ahead of the picture the demuxer still holds. Without
/// the queue that thread waits in the mux for a picture only it can deliver, and
/// a stop cannot get its EOS into the source either.
///
/// The `level` tap is the ADR-0007 §13 `Active` meter source, and it is not optional
/// here: `meter_mode_for` resolves an ingest start to [`MeterMode::ProgramAudio`],
/// which TAKES THE LEASE and releases the idle sidecar for the whole session. Without
/// a tap on this chain nothing then feeds `StreamingLevelTap`, so the meter goes dark
/// from the first frame to the last — exactly what the shared tail's own test warns
/// about, for the one shape that test never covered.
fn build_embedded_audio(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    branch: &NetworkAudioBranch,
    delay_ms: i32,
) -> Result<(gst::Pad, gst::Pad), EngineError> {
    let queue = make("queue")?;
    queue
        .set_property_checked("max-size-time", 10_000_000_000u64)
        .map_err(property_error)?;
    queue
        .set_property_checked("max-size-buffers", 1000u32)
        .map_err(property_error)?;
    let convert = make("audioconvert")?;
    let resample = make("audioresample")?;
    let capsfilter = make("capsfilter")?;
    let caps = gst::Caps::from_str(DEFAULT_AUDIO_CAPS)
        .map_err(|e| EngineError::Internal(format!("audio caps '{DEFAULT_AUDIO_CAPS}': {e}")))?;
    capsfilter
        .set_property_checked("caps", &caps)
        .map_err(property_error)?;
    let level = make_program_level()?;
    let a_delay = make("identity")?;
    a_delay
        .set_property_checked("name", AUDIO_DELAY_ELEMENT)
        .map_err(property_error)?;
    let encoder = make(branch.encoder)?;
    let parser = make(branch.parser)?;

    // The queue goes last: a second track stops at the fixed names above it,
    // before its queue can start a thread.
    for e in [
        &convert,
        &resample,
        &capsfilter,
        &level,
        &a_delay,
        &encoder,
        &parser,
        &queue,
    ] {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add embedded audio element: {err}")))?;
        e.sync_state_with_parent()
            .map_err(|err| EngineError::Internal(format!("sync embedded audio element: {err}")))?;
    }
    link(&queue, &convert)?;
    link(&convert, &resample)?;
    link(&resample, &capsfilter)?;
    link(&capsfilter, &level)?;
    set_audio_delay_signed(pipeline, delay_ms)?;
    link(&level, &a_delay)?;
    link(&a_delay, &encoder)?;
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

    let head_sink = queue
        .static_pad("sink")
        .ok_or_else(|| EngineError::Internal("audio queue has no sink pad".to_string()))?;
    Ok((head_sink, mux_sink))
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
    if network_pad_media(pad) == NetworkMedia::Audio {
        // The mux waits for a sound branch until it ends.
        let dest = dest.clone();
        decode.connect("unknown-type", false, move |_| {
            pads::end(&dest);
            None
        });
    }
    let dest = dest.clone();
    decode.connect_pad_added(move |_, decoded| {
        let _ = decoded.link(&dest);
    });
    Ok(())
}

/// Realize a network ingest source (rtmp/srt) onto the program pipeline: add the
/// source + demuxer, pre-build the video branch into a fresh switch sink pad, and
/// hand the demuxer's dynamic pads to [`pads::IngestPads`]: video into that branch
/// and — in embedded-audio mode — audio into a lazily-built encode chain terminating
/// in an `mpegtsmux` request pad. Returns the switch sink pad (the leg's id pad).
#[allow(clippy::too_many_arguments)]
pub(crate) fn splice_network_leg(
    pipeline: &gst::Pipeline,
    switch: &gst::Element,
    mux: &gst::Element,
    kind: &InputKind,
    caps: &gst::Caps,
    index: usize,
    sound: Option<EmbeddedSound>,
    codec_cell: Option<Arc<NetworkCodecCell>>,
    plan: PlatformPlan,
) -> Result<gst::Pad, EngineError> {
    splice_network_leg_with(
        pipeline,
        switch,
        mux,
        kind,
        caps,
        index,
        sound,
        codec_cell,
        plan,
        decode_path(plan),
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn splice_network_leg_with(
    pipeline: &gst::Pipeline,
    switch: &gst::Element,
    mux: &gst::Element,
    kind: &InputKind,
    caps: &gst::Caps,
    index: usize,
    sound: Option<EmbeddedSound>,
    codec_cell: Option<Arc<NetworkCodecCell>>,
    plan: PlatformPlan,
    (srt_demux, link_pad): (&'static str, Box<PadLinker>),
) -> Result<gst::Pad, EngineError> {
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

    let (video_head, switch_pad) = build_network_video_branch(pipeline, switch, caps, index, plan)?;

    let sound = sound.map(|sound| pads::SoundOutput::new(mux, sound));
    let pads = pads::IngestPads::new(
        pipeline,
        srt_demux == "tsdemux",
        link_pad,
        video_head,
        sound,
    );
    let weak = Arc::downgrade(&pads);
    demux.connect_pad_removed(move |_, pad| {
        if let Some(pads) = weak.upgrade() {
            pads.removed(pad);
        }
    });
    demux.connect_pad_added(move |_, pad| {
        // RTMP `flvdemux` exposes the ENCODED video pad directly, so its
        // caps ARE the pre-decode codec — record it here. An SRT raw pad
        // yields None (handled by the autoplug sniffer installed above).
        if let Some(cell) = codec_cell
            .as_ref()
            .filter(|_| network_pad_media(pad) == NetworkMedia::Video)
        {
            let pad_caps = pad.current_caps().unwrap_or_else(|| pad.query_caps(None));
            if let Some(token) = network_input_codec_token(&pad_caps) {
                cell.resolve(token);
            }
        }
        pads.added(pad);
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
