//! Capture-source resolution (intent -> `InputKind`) and capture-leg assembly,
//! extracted from the engine facade (E5, no behavior change).

use cerastream_core::graph::properties::CheckedPropertyExt;
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;

use cerastream_core::graph::properties::apply_properties;
use cerastream_core::graph::{
    self, GraphError, GraphSpec, LegNormalization, Overrides, Resolution, SourceKind, VideoCodec,
};
use cerastream_core::sources::{
    CapsEntry, DiscoveredDevice, InputKind, SourceSpec, SRT_INGEST_DEFAULT_PORT,
};
use cerastream_hal::platform::Quirk;
use cerastream_hal::{DecoderCodec, HardwareKind};
use cerastream_ipc::error::{CaptureCause, EngineError};

use super::capture_resilience::LegReadiness;
use super::devices::CaptureFamily;
use super::encode::{link, make_from_spec};
use super::hardware::{source_kind_from_pipeline, TEST_PATTERN_ALIASES};
use super::mic_routes::CaptureRelease;
use super::platform_plan::PlatformPlan;
use super::probe::{resolve_leg_decoder, run_video_probe};

#[cfg(test)]
#[path = "capture/tests/allocation_tests.rs"]
mod allocation_tests;
#[cfg(test)]
#[path = "capture/tests/audit_tests.rs"]
mod capture_source_audit_tests;
/// Which concrete ingest [`InputKind`] a device resolves to under an intent, an
/// output codec and an explicit capture-MODE family.
pub(crate) mod default_resolution;
pub(crate) mod hdmirx;
mod probe_caps;
pub(crate) mod resolve;
pub(crate) mod source_mode;
use source_mode::{camera_source_mode, resolve_source_mode, SourceMode, SourceModeClass};

#[cfg(test)]
pub(crate) use resolve::{auto_input_kind, explicit_input_kind, libuvc_matched_kind};
pub(crate) use resolve::{requested_capture_mode, resolve_input_kind, resolve_input_kind_in_mode};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CaptureIntent {
    TestPattern,
    Auto,
    Explicit(SourceKind),
}

pub(crate) const AUTO_CAPTURE_ALIASES: [&str; 2] = ["usb", "auto"];

#[derive(Debug)]
pub(crate) enum CaptureLegSpecError {
    Engine(EngineError),
    Unavailable(CaptureCause),
}

impl From<EngineError> for CaptureLegSpecError {
    fn from(error: EngineError) -> Self {
        Self::Engine(error)
    }
}

/// Reverse-map a `start.pipeline` id onto a [`CaptureIntent`]: legacy test aliases
/// stay the test program; `usb`/`auto` request auto format resolution; every other
/// id must be a known [`SourceKind`] (a garbage id is a typed reject).
pub(crate) fn capture_intent_from_pipeline(pipeline: &str) -> Result<CaptureIntent, EngineError> {
    if TEST_PATTERN_ALIASES.contains(&pipeline) {
        return Ok(CaptureIntent::TestPattern);
    }
    if AUTO_CAPTURE_ALIASES.contains(&pipeline) {
        return Ok(CaptureIntent::Auto);
    }
    Ok(CaptureIntent::Explicit(source_kind_from_pipeline(
        pipeline,
    )?))
}

pub(crate) fn input_kind_decoder_codec(kind: &InputKind) -> Option<DecoderCodec> {
    match kind {
        InputKind::UvcH264 { .. } => Some(DecoderCodec::H264),
        InputKind::UvcH265 { .. } => Some(DecoderCodec::H265),
        InputKind::Mjpeg { .. } => Some(DecoderCodec::Mjpeg),
        _ => None,
    }
}

/// The clean incoming-codec token (`"h264"`/`"h265"`/`"mjpeg"`) for a compressed
/// capture leg, from the static [`input_kind_decoder_codec`] mapping. `None` for a
/// raw capture (no decode step), reported as `active_encode.input_codec`.
pub(crate) fn capture_input_codec_token(kind: &InputKind) -> Option<String> {
    input_kind_decoder_codec(kind).map(|codec| decoder_codec_token(codec).to_string())
}

pub(crate) fn decoder_codec_token(codec: DecoderCodec) -> &'static str {
    match codec {
        DecoderCodec::H264 => VideoCodec::H264.info().wire_token,
        DecoderCodec::H265 => VideoCodec::H265.info().wire_token,
        DecoderCodec::Mjpeg => "mjpeg",
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HdmiCaptureRoute {
    Hdmirx,
    Generic,
}

pub(crate) fn hdmi_capture_route(plan: PlatformPlan, kind: &InputKind) -> HdmiCaptureRoute {
    if plan.quirk(Quirk::SnpsHdmirx) && matches!(kind, InputKind::HdmiV4l2 { .. }) {
        HdmiCaptureRoute::Hdmirx
    } else {
        HdmiCaptureRoute::Generic
    }
}

pub(crate) fn build_capture_leg_spec(
    kind: &InputKind,
    out_caps: &str,
    plan: PlatformPlan,
) -> Result<GraphSpec, CaptureLegSpecError> {
    if let (HdmiCaptureRoute::Hdmirx, InputKind::HdmiV4l2 { device }) =
        (hdmi_capture_route(plan, kind), kind)
    {
        let current = hdmirx::node::probe(device).map_err(CaptureLegSpecError::Unavailable)?;
        let profile = cerastream_hal::profile(plan.kind);
        return hdmirx::build(device, out_caps, &current, || {
            super::converter_preflight::resolve(profile.capture_normalization())
        })
        .map_err(CaptureLegSpecError::Unavailable);
    }
    build_capture_leg_spec_with(
        plan,
        kind,
        out_caps,
        super::converter_preflight::resolve,
        resolve_leg_decoder,
    )
}

fn build_capture_leg_spec_with(
    plan: PlatformPlan,
    kind: &InputKind,
    out_caps: &str,
    resolve_converter: impl FnOnce(
        cerastream_hal::CaptureNormalization,
    ) -> Result<
        super::converter_preflight::ResolvedCaptureNormalization,
        CaptureCause,
    >,
    resolve_decoder: impl FnOnce(&InputKind, HardwareKind) -> Result<Option<String>, EngineError>,
) -> Result<GraphSpec, CaptureLegSpecError> {
    let source = SourceSpec::build(kind.clone());
    let decoder = resolve_decoder(kind, plan.kind).map_err(|error| {
        if plan.sealed() && input_kind_decoder_codec(kind).is_some() {
            CaptureLegSpecError::Unavailable(CaptureCause::DecoderUnavailable)
        } else {
            CaptureLegSpecError::Engine(error)
        }
    })?;
    let profile = cerastream_hal::profile(plan.kind);
    let normalization = resolve_converter(profile.capture_normalization()).map_err(|cause| {
        let readiness = classify_capture_probe_outcome(CaptureProbeOutcome::NoSiliconConverter);
        let classified = match readiness {
            LegReadiness::Unavailable(classified) => classified,
            LegReadiness::Playable => cause,
        };
        CaptureLegSpecError::Unavailable(classified)
    })?;
    let graph = graph::build_capture_leg(
        &source,
        decoder.as_deref(),
        &LegNormalization {
            converter: &normalization.element,
            converter_properties: normalization.converter_properties,
            source_io_mode: normalization.source_io_mode,
            out_caps,
        },
    );
    if plan.sealed() {
        graph::audit_rk3588_graph(&graph).map_err(|error| match error {
            GraphError::SoftwarePixelPathRejected { .. } => {
                CaptureLegSpecError::Unavailable(CaptureCause::SoftwarePixelPathRejected)
            }
            other => CaptureLegSpecError::Engine(capture_property_error(other)),
        })?;
    }
    Ok(graph)
}

#[cfg(test)]
pub(crate) fn build_capture_leg_spec_with_converter_probe(
    kind: &InputKind,
    out_caps: &str,
    plan: PlatformPlan,
    rgaconvert_ready: bool,
) -> Result<GraphSpec, CaptureCause> {
    build_capture_leg_spec_with(
        plan,
        kind,
        out_caps,
        |preferred| super::converter_preflight::resolve_from_probe(preferred, rgaconvert_ready),
        resolve_leg_decoder,
    )
    .map_err(|error| match error {
        CaptureLegSpecError::Unavailable(cause) => cause,
        CaptureLegSpecError::Engine(error) => {
            panic!("test converter probe reached an unrelated engine error: {error}")
        }
    })
}

#[cfg(test)]
pub(crate) fn build_capture_leg_spec_with_probes(
    kind: &InputKind,
    out_caps: &str,
    plan: PlatformPlan,
    rgaconvert_ready: bool,
    detected: &[cerastream_hal::DetectedDecoder],
) -> Result<GraphSpec, CaptureLegSpecError> {
    build_capture_leg_spec_with(
        plan,
        kind,
        out_caps,
        |preferred| super::converter_preflight::resolve_from_probe(preferred, rgaconvert_ready),
        |kind, platform| super::probe::resolve_leg_decoder_from(kind, platform, detected),
    )
}

/// Map a [`GraphError`] raised while applying a capture-leg element's declared
/// properties onto the engine's typed error.
///
/// `Internal`, deliberately, on every variant: a property the running image's
/// plugin does not expose (or cannot parse) is a claim about the installed
/// packages, never about the operator's request. That routing matters — it makes
/// a drifted NON-selected device a skippable leg while the explicitly selected
/// one still fails the start, which is exactly what the surrounding degrade
/// policy already does with every other leg-build failure.
fn capture_property_error(err: GraphError) -> EngineError {
    EngineError::Internal(format!("capture leg element: {err}"))
}

/// A realized capture leg: the `fallbackswitch` sink pad it feeds plus the leg's
/// own source-subtree elements, retained so a mid-stream teardown can bring them
/// to NULL and drop them from the pipeline on a device vanish.
pub(crate) struct RealizedCaptureLeg {
    pub sink_pad: gst::Pad,
    pub elements: Vec<gst::Element>,
}

/// The live element/pad contract a capture leg feeds. Ordinary switching asks
/// `fallbackswitch` for its next pad and sets priority; composition names one of
/// `rgacompositor`'s two fixed request-pad indices and configures secondary alpha.
#[derive(Clone, PartialEq)]
pub(crate) enum CaptureLegTarget {
    Switch(gst::Element),
    Compositor {
        element: gst::Element,
        pad_index: u32,
        alpha: Option<f64>,
        rectangle: Option<super::composition::geometry::PixelRect>,
    },
}

impl CaptureLegTarget {
    pub(crate) fn element(&self) -> &gst::Element {
        match self {
            Self::Switch(element) | Self::Compositor { element, .. } => element,
        }
    }

    fn request_pad(&self, priority: usize) -> Result<gst::Pad, EngineError> {
        match self {
            Self::Switch(element) => {
                let pad = element.request_pad_simple("sink_%u").ok_or_else(|| {
                    EngineError::Internal("fallbackswitch denied a capture sink pad".to_string())
                })?;
                if let Err(error) = pad
                    .set_property_checked("priority", u32::try_from(priority).unwrap_or(u32::MAX))
                {
                    element.release_request_pad(&pad);
                    return Err(capture_property_error(error));
                }
                Ok(pad)
            }
            Self::Compositor {
                element,
                pad_index,
                alpha,
                rectangle,
            } => {
                let name = format!("sink_{pad_index}");
                let pad = element.request_pad_simple(&name).ok_or_else(|| {
                    EngineError::Internal(format!("rgacompositor denied request pad {name}"))
                })?;
                if *pad_index == super::composition::SECONDARY_PAD_INDEX {
                    if let Err(error) = pad.set_property_checked("alpha", alpha.unwrap_or(1.0)) {
                        element.release_request_pad(&pad);
                        return Err(capture_property_error(error));
                    }
                }
                if let Some(rectangle) = rectangle {
                    for (property, value) in rectangle.properties() {
                        if let Err(error) = pad.set_property_checked(property, value) {
                            element.release_request_pad(&pad);
                            return Err(capture_property_error(error));
                        }
                    }
                }
                Ok(pad)
            }
        }
    }

    pub(crate) fn release_pad(&self, pad: &gst::Pad) {
        self.element().release_request_pad(pad);
    }

    /// The rectangle a compositor pad is configured with, if any.
    pub(crate) fn rectangle(&self) -> Option<super::composition::geometry::PixelRect> {
        match self {
            Self::Compositor { rectangle, .. } => *rectangle,
            Self::Switch(_) => None,
        }
    }
}

/// Realize a linear capture-leg spec into `pipeline` and link its tail into a fresh
/// `fallbackswitch` sink pad (priority `index`). Rejects a spec carrying a
/// named/dynamic pad — the discoverable capture families are all static chains.
#[cfg(test)]
pub(crate) fn realize_capture_leg(
    pipeline: &gst::Pipeline,
    switch: &gst::Element,
    leg: &GraphSpec,
    index: usize,
) -> Result<RealizedCaptureLeg, EngineError> {
    realize_capture_leg_into(
        pipeline,
        &CaptureLegTarget::Switch(switch.clone()),
        leg,
        index,
    )
}

pub(crate) fn realize_capture_leg_into(
    pipeline: &gst::Pipeline,
    target: &CaptureLegTarget,
    leg: &GraphSpec,
    index: usize,
) -> Result<RealizedCaptureLeg, EngineError> {
    prepare_capture_leg(leg)?.attach(pipeline, target, index)
}

pub(super) struct PreparedCaptureLeg {
    elements: Vec<gst::Element>,
    links: Vec<(usize, usize)>,
}

pub(super) fn prepare_capture_leg(leg: &GraphSpec) -> Result<PreparedCaptureLeg, EngineError> {
    let mut elements: Vec<gst::Element> = Vec::with_capacity(leg.elements.len());
    for spec in &leg.elements {
        let element = make_from_spec(spec)?;
        apply_properties(&element, spec).map_err(capture_property_error)?;
        elements.push(element);
    }
    let mut links = Vec::with_capacity(leg.links.len());
    for edge in &leg.links {
        if edge.from_pad.is_some() || edge.to_pad.is_some() {
            return Err(EngineError::Internal(
                "capture leg spec carries a named/dynamic pad link".to_string(),
            ));
        }
        if edge.from >= elements.len() || edge.to >= elements.len() {
            return Err(EngineError::Internal(
                "capture leg link out of range".into(),
            ));
        }
        links.push((edge.from, edge.to));
    }
    Ok(PreparedCaptureLeg { elements, links })
}

impl PreparedCaptureLeg {
    pub(super) fn attach(
        self,
        pipeline: &gst::Pipeline,
        target: &CaptureLegTarget,
        index: usize,
    ) -> Result<RealizedCaptureLeg, EngineError> {
        self.attach_with(pipeline, |tail| {
            let sink = target.request_pad(index)?;
            if let Err(error) = tail.link(&sink) {
                target.release_pad(&sink);
                return Err(EngineError::Internal(format!(
                    "link capture leg into target: {error}"
                )));
            }
            Ok(sink)
        })
    }

    pub(super) fn attach_with(
        self,
        pipeline: &gst::Pipeline,
        link_tail: impl FnOnce(&gst::Pad) -> Result<gst::Pad, EngineError>,
    ) -> Result<RealizedCaptureLeg, EngineError> {
        let Self { elements, links } = self;
        let tail = elements
            .last()
            .ok_or_else(|| EngineError::Internal("empty capture leg spec".to_string()))?;
        let tail_src = tail
            .static_pad("src")
            .ok_or_else(|| EngineError::Internal("capture leg tail has no src pad".to_string()))?;
        super::capture_eos::contain_camera(&tail_src);
        let attached = (|| {
            for element in &elements {
                pipeline
                    .add(element)
                    .map_err(|e| EngineError::Internal(format!("add capture leg element: {e}")))?;
            }
            for (from, to) in links {
                link(&elements[from], &elements[to])?;
            }
            link_tail(&tail_src)
        })();
        match attached {
            Ok(sink_pad) => Ok(RealizedCaptureLeg { sink_pad, elements }),
            Err(error) => {
                for element in &elements {
                    if element.parent().is_some() {
                        let _ = pipeline.remove(element);
                    }
                }
                Err(error)
            }
        }
    }
}

/// Pre-flight whether a capture-leg spec can produce a FRAME, bounded — the video
/// analogue of [`super::audio::probe_alsa_open`]. Realizes the leg's source chain
/// into a throwaway pipeline feeding an `appsink` and drives it to PLAYING: a
/// device with no signal (the HDMI `rk_hdmirx` repro — it negotiates caps and
/// reaches PLAYING yet emits no frames) yields no sample within the bound and is
/// reported [`LegReadiness::SignalLess`] so the caller can degrade it instead of
/// failing the whole start (or freezing the stream on it). A leg that delivers a
/// frame is [`LegReadiness::Playable`]. The probe always tears back to NULL.
pub(crate) fn probe_capture_leg_spec(
    leg: &GraphSpec,
    timeout: std::time::Duration,
    owner: Option<&CaptureRelease>,
) -> Result<LegReadiness, EngineError> {
    let leg = probe_caps::for_sink(leg)?;
    let pipeline = gst::Pipeline::new();
    let mut elements: Vec<gst::Element> = Vec::with_capacity(leg.elements.len() + 1);
    for spec in &leg.elements {
        // The leg's own names: a probe whose release is unconfirmed names its camera.
        let element = make_from_spec(spec)?;
        apply_properties(&element, spec).map_err(capture_property_error)?;
        pipeline
            .add(&element)
            .map_err(|e| EngineError::Internal(format!("add probe element: {e}")))?;
        elements.push(element);
    }
    // Terminate the probe in an `appsink` so readiness is decided on an actual
    // frame, not merely the state transition: a signal-less `rk_hdmirx` v4l2src
    // negotiates its advertised caps and reaches PLAYING while producing NO
    // frames, so "reached PLAYING" alone would mis-classify a dead HDMI input as
    // playable and leave the stream frozen on it. A real frame within the bound is
    // the truthful signal.
    let appsink = gst_app::AppSink::builder()
        .sync(false)
        .max_buffers(1)
        .drop(true)
        .build();
    let sink = appsink.upcast_ref::<gst::Element>().clone();
    pipeline
        .add(&sink)
        .map_err(|e| EngineError::Internal(format!("add probe sink: {e}")))?;
    elements.push(sink);
    for edge in &leg.links {
        let from = elements.get(edge.from).ok_or_else(|| {
            EngineError::Internal(format!("probe link from {} out of range", edge.from))
        })?;
        let to = elements.get(edge.to).ok_or_else(|| {
            EngineError::Internal(format!("probe link to {} out of range", edge.to))
        })?;
        link(from, to)?;
    }
    if let (Some(tail), Some(sink)) = (
        elements.get(elements.len().wrapping_sub(2)),
        elements.last(),
    ) {
        link(tail, sink)?;
    }

    let end = owner.and_then(CaptureRelease::build_deadline);
    run_video_probe(&pipeline, owner, move |pipeline| {
        let reached_playing = pipeline.set_state(gst::State::Playing).is_ok();
        let sample_received = reached_playing && {
            let timeout = end.map_or(timeout, |end| {
                timeout.min(end.saturating_duration_since(std::time::Instant::now()))
            });
            appsink
                .try_pull_sample(gst::ClockTime::from_nseconds(
                    u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX),
                ))
                .is_some()
        };
        let bus_error = pipeline.bus().and_then(|bus| {
            while let Some(message) = bus.pop() {
                if matches!(message.view(), gst::MessageView::Error(_)) {
                    return Some(message);
                }
            }
            None
        });
        let error = bus_error.as_ref().and_then(|message| match message.view() {
            gst::MessageView::Error(error) => Some(error),
            _ => None,
        });
        classify_capture_probe_outcome(CaptureProbeOutcome::Pipeline {
            reached_playing,
            sample_received,
            error,
        })
    })
}

pub(crate) enum CaptureProbeOutcome<'a> {
    Pipeline {
        reached_playing: bool,
        sample_received: bool,
        error: Option<&'a gst::message::Error>,
    },
    NoSiliconConverter,
}

pub(crate) fn classify_capture_probe_outcome(outcome: CaptureProbeOutcome<'_>) -> LegReadiness {
    match outcome {
        CaptureProbeOutcome::NoSiliconConverter => {
            LegReadiness::Unavailable(CaptureCause::NoSiliconConverter)
        }
        CaptureProbeOutcome::Pipeline {
            sample_received: true,
            ..
        } => LegReadiness::Playable,
        CaptureProbeOutcome::Pipeline {
            error: Some(error), ..
        } => LegReadiness::Unavailable(classify_capture_probe_error(error)),
        CaptureProbeOutcome::Pipeline {
            reached_playing: true,
            sample_received: false,
            error: None,
        } => LegReadiness::Unavailable(CaptureCause::NoSignal),
        CaptureProbeOutcome::Pipeline {
            reached_playing: false,
            sample_received: false,
            error: None,
        } => LegReadiness::Unavailable(CaptureCause::NegotiationFailed),
    }
}

fn classify_capture_probe_error(error: &gst::message::Error) -> CaptureCause {
    if error.error().kind::<gst::ResourceError>() == Some(gst::ResourceError::Busy) {
        CaptureCause::DeviceBusy
    } else {
        CaptureCause::NegotiationFailed
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CaptureLegBuild<'a> {
    pub(crate) out_caps: &'a str,
    pub(crate) intent: CaptureIntent,
    pub(crate) selected: Option<&'a str>,
    pub(crate) overrides: &'a Overrides,
    pub(crate) plan: PlatformPlan,
    /// The requested output codec, so the capture codec is codec-matched (layer A).
    pub(crate) video: VideoCodec,
    /// The operator's `start.input_mode` capture-family pick, applied to the
    /// SELECTED device only — a mode names a format of one camera, so forcing it
    /// onto every other discovered device would reject unrelated legs whose
    /// hardware simply does not offer that family.
    pub(crate) input_mode: Option<CaptureFamily>,
}

impl CaptureLegBuild<'_> {
    pub(crate) fn per_device(&self, device: &DiscoveredDevice) -> (Overrides, Option<SourceMode>) {
        let mut overrides = self.overrides.clone();
        let kind = match super::held_devices::leg_input_kind(self, device) {
            Ok(kind) => kind,
            Err(_) => return (overrides, None),
        };
        let mode = match &kind {
            InputKind::HdmiV4l2 { device: path } if self.plan.quirk(Quirk::SnpsHdmirx) => {
                hdmirx::node::probe(path).ok().map(|current| {
                    let observed =
                        device
                            .clone()
                            .with_caps_entries(vec![CapsEntry::new("video/x-raw")
                                .dims(current.width, current.height)
                                .framerate(&current.framerate)]);
                    resolve_source_mode(&observed, "video/x-raw", self.overrides)
                })
            }
            InputKind::HdmiV4l2 { .. } | InputKind::Camlink { .. } => {
                Some(resolve_source_mode(device, "video/x-raw", self.overrides))
            }
            InputKind::Mjpeg { .. } => {
                Some(camera_source_mode(device, "image/jpeg", self.overrides))
            }
            InputKind::UvcH264 { .. } => {
                Some(camera_source_mode(device, "video/x-h264", self.overrides))
            }
            InputKind::UvcH265 { .. } => {
                Some(camera_source_mode(device, "video/x-h265", self.overrides))
            }
            InputKind::RtmpLocalhost
            | InputKind::SrtIngest { .. }
            | InputKind::TestPattern { .. }
            | InputKind::Audio { .. } => None,
        };
        if matches!(kind, InputKind::HdmiV4l2 { .. }) {
            return (overrides, mode);
        }
        if self.overrides.resolution.is_none() || self.overrides.framerate.is_none() {
            return (overrides, None);
        }
        if self.selected == Some(device.id.as_str()) {
            // Only a 480p session scales its chosen camera: see `camera_source_mode`.
            if let Some(larger) = mode.filter(|mode| {
                mode.class == SourceModeClass::Rescaled
                    && self.overrides.resolution == Some(Resolution::P480)
            }) {
                overrides.resolution = Some(larger.resolution);
                return (overrides, mode);
            }
            return (
                overrides,
                mode.map(|resolved| SourceMode {
                    resolution: self.overrides.resolution.unwrap_or(resolved.resolution),
                    framerate: self.overrides.framerate.unwrap_or(resolved.framerate),
                    class: if resolved.class == SourceModeClass::Native {
                        SourceModeClass::Native
                    } else {
                        SourceModeClass::Unusable
                    },
                }),
            );
        }
        if let Some(resolved) = mode {
            overrides.resolution = Some(resolved.resolution);
            overrides.framerate = Some(resolved.framerate);
        }
        (overrides, mode)
    }

    /// The mode override that applies to `device`: the operator's pick when this
    /// IS the selected device, else none.
    pub(crate) fn mode_for(&self, device: &DiscoveredDevice) -> Option<CaptureFamily> {
        match self.selected {
            Some(id) if id == device.id => self.input_mode,
            _ => None,
        }
    }
}

/// Resolve one device's capture-leg [`GraphSpec`] under a build context, ready to
/// probe or realize. The pre-flight probe ([`probe_capture_leg_spec`]) and the
/// real splice ([`realize_capture_leg`]) resolve the SAME spec (Todo 35).
pub(crate) fn capture_leg_spec(
    build: &CaptureLegBuild,
    device: &DiscoveredDevice,
) -> Result<GraphSpec, CaptureLegSpecError> {
    let kind = super::held_devices::leg_input_kind(build, device)?;
    build_capture_leg_spec(&kind, build.out_caps, build.plan)
}

pub(crate) fn capture_intent_for_device(
    request: CaptureIntent,
    selected: Option<&str>,
    device: &DiscoveredDevice,
) -> CaptureIntent {
    match (request, selected) {
        (CaptureIntent::Explicit(_), Some(id)) if id != device.id => CaptureIntent::Auto,
        _ => request,
    }
}

/// The network ingest source of a capture intent, if any: rtmp/srt map to their
/// [`InputKind`] (and the [`SourceKind`] that names the leg); every other intent
/// is `None` (handled by the hardware/test-pattern path).
pub(crate) fn network_leg(intent: CaptureIntent) -> Option<(SourceKind, InputKind)> {
    match intent {
        CaptureIntent::Explicit(kind @ SourceKind::RtmpLocalhost) => {
            Some((kind, InputKind::RtmpLocalhost))
        }
        CaptureIntent::Explicit(kind @ SourceKind::SrtPort4000) => Some((
            kind,
            InputKind::SrtIngest {
                port: SRT_INGEST_DEFAULT_PORT,
            },
        )),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cerastream_core::graph::spec::ElementSpec;

    use super::*;

    /// A one-element leg carrying a property `videotestsrc` will refuse. Both
    /// production paths under test resolve the SAME spec, which is why one fixture
    /// answers for both.
    fn leg_with(property: &str, value: &str) -> GraphSpec {
        let mut leg = GraphSpec::new();
        leg.push(ElementSpec::new("videotestsrc").prop(property, value));
        leg
    }

    fn init() {
        gst::init().expect("gst init");
    }

    /// `set_property_from_str` PANICS on a name the element class does not expose,
    /// and the capture paths reached it directly. A plugin package versioned
    /// independently of this engine is exactly where that name goes missing, so the
    /// panic took the whole daemon down instead of failing one leg.
    #[test]
    fn an_unknown_property_fails_the_capture_probe_instead_of_aborting_the_daemon() {
        init();
        let leg = leg_with("rc-mode", "cbr");
        assert!(matches!(
            probe_capture_leg_spec(&leg, Duration::from_millis(50), None),
            Err(EngineError::Internal(_))
        ));
    }

    #[test]
    fn an_unparseable_value_fails_the_capture_probe_instead_of_aborting_the_daemon() {
        init();
        let leg = leg_with("pattern", "not-a-pattern");
        assert!(matches!(
            probe_capture_leg_spec(&leg, Duration::from_millis(50), None),
            Err(EngineError::Internal(_))
        ));
    }

    /// The realize path is the second, independent copy of the same unchecked loop.
    /// It rejects before it ever asks the switch for a pad, so an `identity` stands
    /// in for the `fallbackswitch` here.
    #[test]
    fn the_realize_path_rejects_a_refused_property_before_touching_the_switch() {
        init();
        let pipeline = gst::Pipeline::new();
        let switch = gst::ElementFactory::make("identity")
            .build()
            .expect("identity is a core GStreamer element");

        for leg in [leg_with("rc-mode", "cbr"), leg_with("pattern", "nope")] {
            assert!(matches!(
                realize_capture_leg(&pipeline, &switch, &leg, 0),
                Err(EngineError::Internal(_))
            ));
        }
        assert!(
            pipeline.children().is_empty()
                || pipeline
                    .children()
                    .iter()
                    .all(|c| c.factory().is_some_and(|f| f.name() != "videotestsrc")),
            "a refused element must never reach the program pipeline"
        );
    }

    /// The negative control: a property the element really does accept still
    /// realizes, so the checked seam narrowed nothing.
    #[test]
    fn an_accepted_property_still_realizes_and_probes() {
        init();
        let leg = leg_with("pattern", "ball");
        assert!(probe_capture_leg_spec(&leg, Duration::from_millis(500), None).is_ok());
    }

    #[test]
    fn successive_capture_probes_spend_only_the_remaining_build_time() {
        init();
        let mut leg = GraphSpec::new();
        let video = leg.push(ElementSpec::new("videotestsrc").prop("num-buffers", "1"));
        let delay = leg.push(ElementSpec::new("identity").prop("sleep-time", "550000"));
        leg.link(video, delay);
        let start = std::time::Instant::now();
        let owner = CaptureRelease::building(start + Duration::from_millis(950), None);
        let wait = Duration::from_secs(2);
        assert!(matches!(
            probe_capture_leg_spec(&leg, wait, Some(&owner)),
            Ok(LegReadiness::Playable)
        ));
        let second = probe_capture_leg_spec(&leg, wait, Some(&owner));
        let elapsed = start.elapsed();
        assert!(
            owner.release_all(),
            "the late capture probe must reach NULL"
        );
        assert_eq!(
            second.unwrap_err().to_string(),
            "internal engine error: guarded build deadline exhausted"
        );
        assert!(
            elapsed < Duration::from_millis(1_080),
            "fresh second frame wait escaped the build budget: {elapsed:?}"
        );
    }
}
