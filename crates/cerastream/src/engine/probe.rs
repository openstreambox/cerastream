//! GOP-preflight probe, decoder detection, and the network pre-decode codec cell,
//! extracted from the engine facade (E5, no behavior change).

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use parking_lot::Mutex;

use cerastream_core::graph::{ElementSpec, GraphSpec, RealizedGraph, Role, VideoCodec};
use cerastream_core::sources::{InputKind, SourceSpec};
use cerastream_hal::{select_decoder, DecoderClass, DecoderCodec, DetectedDecoder, HardwareKind};
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::{ActiveEncode, PreviewEncoderRealized};
use cerastream_ipc::EventBus;

use super::capture::input_kind_decoder_codec;
use super::encode::streaming_status;
use super::mic_routes::CaptureRelease;
use super::GopProbe;

/// The passthrough GOP-preflight bound: the probe observes the capture for at most
/// this long, and a keyframe interval up to this is ELIGIBLE. Static `list-devices`
/// caps carry only media type/size/framerate, so keyframe cadence CANNOT be read
/// from caps — it must be MEASURED, fail-closed (`gop-unknown` on any doubt).
pub(crate) const GOP_PROBE_MAX: Duration = Duration::from_secs(4);
pub(crate) const GOP_ELIGIBLE_MAX_INTERVAL_MS: u128 = 2000;
/// How much longer than `RELEASE_WAIT` a video probe waits for its camera to close.
/// libuvc hands the node back to the kernel first: an Anker C200 was back after 0.7 s.
const PROBE_CLOSE_WAIT: Duration = Duration::from_secs(3);

/// Run the bounded, parse-only GOP preflight probe for a compressed UVC capture:
/// build `source → h26xparse(config-interval=-1) → appsink`, pull access units for
/// up to [`GOP_PROBE_MAX`], record keyframe (non-`DELTA_UNIT`) timestamps, and
/// classify. ELIGIBLE when ≥2 keyframes were seen and the widest gap ≤ 2 s;
/// INELIGIBLE (`gop-too-long`) when keyframes are too sparse; UNKNOWN
/// (`gop-unknown`) on any build/timeout/no-keyframe outcome — never a silent pass.
pub(super) fn probe_gop(
    kind: &InputKind,
    owner: Option<&CaptureRelease>,
) -> Result<GopProbe, EngineError> {
    let started = Instant::now();
    let unknown = || {
        Ok(GopProbe::Unknown {
            duration_ms: started.elapsed().as_millis() as u64,
        })
    };

    let parser = match kind {
        InputKind::UvcH264 { .. } => VideoCodec::H264.info().parser_factory,
        InputKind::UvcH265 { .. } => VideoCodec::H265.info().parser_factory,
        _ => return unknown(),
    };

    let source = SourceSpec::build(kind.clone());
    let mut probe = GraphSpec::new();
    let taps = source.push_into(&mut probe);
    let (tap_idx, tap_pad) = match &taps.video {
        Some(t) => (t.element, t.pad.clone()),
        None => (0, None),
    };
    let parse_idx = probe.push(ElementSpec::new(parser).prop("config-interval", "-1"));
    probe.link_pad(tap_idx, tap_pad.as_deref(), parse_idx, None);
    let sink_idx = probe.push(
        ElementSpec::new("appsink")
            .prop("sync", "false")
            .prop("max-buffers", "16")
            .prop("drop", "false")
            .named("gop_probe_sink", Role::ProgramSink),
    );
    probe.link(parse_idx, sink_idx);

    let Ok(realized) = RealizedGraph::realize(&probe) else {
        return unknown();
    };
    let pipeline = realized.pipeline().clone();
    let Some(sink_el) = realized.program_sink().map(|h| h.element().clone()) else {
        return unknown();
    };
    drop(realized);
    let Ok(appsink) = sink_el.dynamic_cast::<gst_app::AppSink>() else {
        return unknown();
    };
    observe_gop(&pipeline, appsink, started, owner)
}

pub(super) fn observe_gop(
    pipeline: &gst::Pipeline,
    appsink: gst_app::AppSink,
    started: Instant,
    owner: Option<&CaptureRelease>,
) -> Result<GopProbe, EngineError> {
    let local = started + GOP_PROBE_MAX;
    let until = owner
        .and_then(CaptureRelease::build_deadline)
        .map_or(local, |end| end.min(local));
    let (observed, released) = observe_then_close(pipeline, owner, move |pipeline| {
        if pipeline.set_state(gst::State::Playing).is_err() {
            return (Vec::new(), false, None);
        }

        let mut keyframe_ns: Vec<u64> = Vec::new();
        let mut seen_any = false;
        let mut mode = None;
        while Instant::now() < until {
            let remaining = until
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(500));
            let timeout = gst::ClockTime::from_nseconds(
                u64::try_from(remaining.as_nanos()).unwrap_or(u64::MAX),
            );
            match appsink.try_pull_sample(timeout) {
                Some(sample) => {
                    seen_any = true;
                    mode = mode.or_else(|| sample.caps().and_then(caps_mode));
                    if let Some(buffer) = sample.buffer() {
                        let is_keyframe = !buffer.flags().contains(gst::BufferFlags::DELTA_UNIT);
                        if is_keyframe {
                            if let Some(pts) = buffer.pts() {
                                keyframe_ns.push(pts.nseconds());
                            }
                        }
                    }
                    if keyframe_ns.len() >= 3 {
                        break;
                    }
                }
                None => {
                    if appsink.is_eos() {
                        break;
                    }
                }
            }
        }
        (keyframe_ns, seen_any, mode)
    })?;
    let duration_ms = started.elapsed().as_millis() as u64;
    if !released {
        // A slow close re-encodes, as a Start did before this probe, once the camera
        // is free for it; a camera still held after that is the Start's real failure.
        return match owner {
            Some(owner) if owner.settle(owner.deadline(GOP_PROBE_MAX)) => {
                Ok(GopProbe::ReleaseLate { duration_ms })
            }
            _ => Err(release_unconfirmed(owner)),
        };
    }
    Ok(classify_gop(
        &observed.0,
        observed.1,
        duration_ms,
        observed.2,
    ))
}

pub(super) fn run_video_probe<T: Send + 'static>(
    pipeline: &gst::Pipeline,
    owner: Option<&CaptureRelease>,
    observe: impl FnOnce(&gst::Element) -> T + Send + 'static,
) -> Result<T, EngineError> {
    match observe_then_close(pipeline, owner, observe)? {
        (result, true) => Ok(result),
        (result, false) => match owner {
            Some(owner) if owner.settle(owner.deadline(PROBE_CLOSE_WAIT)) => {
                owner.admit().map(|()| result)
            }
            _ => Err(release_unconfirmed(owner)),
        },
    }
}

fn release_unconfirmed(owner: Option<&CaptureRelease>) -> EngineError {
    EngineError::Internal(
        if owner.and_then(CaptureRelease::build_deadline).is_some() {
            "guarded video probe release unconfirmed"
        } else {
            "video probe release unconfirmed"
        }
        .into(),
    )
}

/// An armed guard owns the probe even if native PLAYING or NULL takes longer
/// than the graph's remaining budget. Ordinary probes keep their usual unwind.
/// The flag is whether the capture confirmed its close within `RELEASE_WAIT`.
fn observe_then_close<T: Send + 'static>(
    pipeline: &gst::Pipeline,
    owner: Option<&CaptureRelease>,
    observe: impl FnOnce(&gst::Element) -> T + Send + 'static,
) -> Result<(T, bool), EngineError> {
    if let Some(owner) = owner {
        owner.admit()?;
    }
    if let Some((owner, end)) =
        owner.and_then(|owner| owner.build_deadline().map(|end| (owner, end)))
    {
        owner.retain(pipeline);
        let result = owner.transition_until(pipeline, end, observe);
        let released = owner.close(pipeline);
        owner.admit()?;
        if Instant::now() >= end {
            return Err(super::change_policy::build_timeout());
        }
        return result
            .map(|result| (result, released))
            .ok_or_else(|| release_unconfirmed(Some(owner)));
    }
    let result = observe(pipeline.upcast_ref());
    let released = owner.map_or_else(
        || super::mic_routes::request_null(pipeline.upcast_ref()),
        |owner| owner.close(pipeline),
    );
    Ok((result, released))
}

/// Classify observed keyframe timestamps into a [`GopProbe`] (pure, so the cadence
/// decision is unit-testable without a live pipeline). Needs ≥2 keyframes to
/// measure an interval; the widest gap decides eligible (≤2 s) vs `gop-too-long`.
pub(crate) fn classify_gop(
    keyframe_ns: &[u64],
    seen_any: bool,
    duration_ms: u64,
    mode: Option<(u32, u32, f64)>,
) -> GopProbe {
    if keyframe_ns.len() < 2 {
        // Fewer than two keyframes: if we observed frames but no cadence within the
        // window, the GOP is longer than the probe (too long); if we saw nothing at
        // all it is genuinely unknown (build/negotiation gap).
        return if seen_any && duration_ms >= GOP_PROBE_MAX.as_millis() as u64 {
            GopProbe::Ineligible { duration_ms }
        } else {
            GopProbe::Unknown { duration_ms }
        };
    }
    let mut widest_gap_ms: u128 = 0;
    for pair in keyframe_ns.windows(2) {
        let gap_ns = pair[1].saturating_sub(pair[0]);
        widest_gap_ms = widest_gap_ms.max(u128::from(gap_ns) / 1_000_000);
    }
    if widest_gap_ms <= GOP_ELIGIBLE_MAX_INTERVAL_MS {
        GopProbe::Eligible { duration_ms, mode }
    } else {
        GopProbe::Ineligible { duration_ms }
    }
}

/// The width, height and frame rate fixed caps carry, or `None` unless all three
/// are present and positive.
pub(crate) fn caps_mode(caps: &gst::CapsRef) -> Option<(u32, u32, f64)> {
    if !caps.is_fixed() {
        return None;
    }
    let caps = caps.structure(0)?;
    let width = u32::try_from(caps.get::<i32>("width").ok()?).ok()?;
    let height = u32::try_from(caps.get::<i32>("height").ok()?).ok()?;
    let rate = caps.get::<gst::Fraction>("framerate").ok()?;
    let fps = f64::from(rate.numer()) / f64::from(rate.denom());
    (width > 0 && height > 0 && fps > 0.0).then_some((width, height, fps))
}

/// The clean incoming-codec token for a network leg's PRE-DECODE caps — the
/// encoded media type a demuxer exposes before any decode step (RTMP `flvdemux`
/// video pad; SRT `decodebin` autoplug caps). `None` for a raw or unrecognised
/// structure, so the raw-pad path (already-decoded `video/x-raw`) is never
/// mistaken for a codec. Reported as `active_encode.input_codec`.
pub(crate) fn network_input_codec_token(caps: &gst::Caps) -> Option<String> {
    let name = caps.structure(0)?.name();
    if name.starts_with(VideoCodec::H264.info().media_type) {
        return Some(VideoCodec::H264.info().wire_token.to_string());
    }
    if name.starts_with(VideoCodec::H265.info().media_type) {
        return Some(VideoCodec::H265.info().wire_token.to_string());
    }
    if name.starts_with("image/jpeg") || name.starts_with("video/mjpeg") {
        return Some("mjpeg".to_string());
    }
    None
}

/// Session-scoped resolver for a NETWORK leg's incoming (pre-decode) codec.
///
/// A network demux exposes its encoded media type only once the remote publisher
/// connects — possibly AFTER the initial streaming status was already published
/// (`splice_network_leg` only links pads; nothing re-publishes on its own). This
/// cell lets the demux pad handler (a GStreamer streaming thread with no engine
/// handle) record the token ONCE into the shared session-level `input_codec` and
/// publish exactly ONE fresh streaming status carrying it — self-repairing the
/// late-resolution gap. Later status ticks read the same shared slot.
pub(crate) struct NetworkCodecCell {
    input_codec: Arc<Mutex<Option<String>>>,
    published: AtomicBool,
    bus: Option<EventBus>,
    active_input: Option<String>,
    active_profile: String,
    encode: ActiveEncode,
    preview_realized: Option<PreviewEncoderRealized>,
    graph: Option<std::sync::Weak<Mutex<super::Inner>>>,
}

impl NetworkCodecCell {
    pub(crate) fn new(
        input_codec: Arc<Mutex<Option<String>>>,
        bus: Option<EventBus>,
        active_input: Option<String>,
        active_profile: String,
        encode: ActiveEncode,
        preview_realized: Option<PreviewEncoderRealized>,
    ) -> Self {
        Self {
            input_codec,
            published: AtomicBool::new(false),
            bus,
            active_input,
            active_profile,
            encode,
            preview_realized,
            graph: None,
        }
    }

    /// Attach the engine whose CURRENT session a late status is built from. An unscoped
    /// build is the one being assembled until it commits or fails; a scoped build never
    /// reports before its commit, whose own status reads the slot.
    pub(super) fn for_engine(mut self, engine: &super::Engine) -> Self {
        let mut inner = engine.inner.lock();
        inner.assembling = inner
            .attempt_owner
            .is_none()
            .then(|| Arc::clone(&self.input_codec));
        drop(inner);
        self.graph = Some(Arc::downgrade(&engine.inner));
        self
    }

    /// Record `token` as the session's incoming codec and, on the FIRST
    /// resolution, publish exactly one fresh streaming status carrying it.
    /// Idempotent — a later pad is a no-op once the slot is set.
    pub(crate) fn resolve(&self, token: String) {
        {
            let mut slot = self.input_codec.lock();
            if slot.is_some() {
                return;
            }
            *slot = Some(token.clone());
        }
        if self.published.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(bus) = self.bus.as_ref() else {
            return;
        };
        let Some(graph) = self.graph.as_ref() else {
            // No engine built this cell, so it has no session to belong to.
            self.announce(bus, token);
            return;
        };
        let Some(inner) = graph.upgrade() else { return };
        // Held through the publish: a commit or a Stop is wholly before it or after it.
        let inner = inner.lock();
        let mine = |slot: &Arc<Mutex<Option<String>>>| Arc::ptr_eq(slot, &self.input_codec);
        match inner.session.as_ref() {
            Some(session)
                if mine(&session.input_codec)
                    && inner.state == cerastream_ipc::messages::StreamState::Streaming =>
            {
                bus.publish(
                    streaming_status(
                        Some(session.active.clone()),
                        session.active_profile.clone(),
                        session.active_encode(),
                        session.preview_encoder_realized(),
                        session.audio_report(),
                    )
                    .with_attempt(inner.attempt_id()),
                );
            }
            None if inner.assembling.as_ref().is_some_and(mine) => self.announce(bus, token),
            // Retired, replaced, failed or stopping: nobody's status any more.
            _ => {}
        }
    }

    /// What a build knows about itself before it has a session.
    fn announce(&self, bus: &EventBus, token: String) {
        let mut encode = self.encode.clone();
        encode.input_codec = Some(token);
        bus.publish(streaming_status(
            self.active_input.clone(),
            self.active_profile.clone(),
            encode,
            self.preview_realized.clone(),
            Default::default(),
        ));
    }
}

/// Enumerate the GStreamer registry for decoder factories that can sink `codec`,
/// classifying hardware/software by klass metadata and recording rank — the
/// detection input [`select_decoder`] ranks. Runs only while building a real
/// compressed-capture leg (a device-less CI host never reaches it).
pub(crate) fn detect_decoders(codec: DecoderCodec) -> Vec<DetectedDecoder> {
    let Ok(caps) = gst::Caps::from_str(codec.sink_caps()) else {
        return Vec::new();
    };
    gst::ElementFactory::factories_with_type(gst::ElementFactoryType::DECODER, gst::Rank::MARGINAL)
        .into_iter()
        .filter(|factory| factory.can_sink_any_caps(&caps))
        .map(|factory| {
            let class = if factory.klass().contains("Hardware") {
                DecoderClass::Hardware
            } else {
                DecoderClass::Software
            };
            DetectedDecoder::new(factory.name().to_string(), class, i32::from(factory.rank()))
        })
        .collect()
}

pub(crate) fn resolve_leg_decoder(
    kind: &InputKind,
    platform: HardwareKind,
) -> Result<Option<String>, EngineError> {
    let Some(codec) = input_kind_decoder_codec(kind) else {
        return Ok(None);
    };
    let detected = detect_decoders(codec);
    resolve_leg_decoder_from(kind, platform, &detected)
}

pub(crate) fn resolve_leg_decoder_from(
    kind: &InputKind,
    platform: HardwareKind,
    detected: &[DetectedDecoder],
) -> Result<Option<String>, EngineError> {
    let Some(codec) = input_kind_decoder_codec(kind) else {
        return Ok(None);
    };
    let spec = select_decoder(codec, detected, platform)
        .map_err(|e| EngineError::Internal(format!("decoder selection for {}: {e}", kind.tag())))?;
    Ok(Some(spec.element))
}
