//! Live-session graph assembly extracted from the session concern (E5, no
//! behavior change).
//!
//! Builds the transcode session graph — the field-driven encode tail, the
//! network/capture leg splicing, and the switched program-audio branch. As a
//! child module it reaches the engine's private state and the sibling concern
//! helpers directly; the session facade's `build_session` dispatches here.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;

use cerastream_core::graph::properties::CheckedPropertyExt;
use gstreamer as gst;
use gstreamer::prelude::*;
use parking_lot::Mutex;

#[cfg(test)]
use cerastream_core::config::AudioBackend;
use cerastream_core::graph::RealizedGraph;
use cerastream_core::liveness::{FrameLiveness, DEFAULT_STALL_MS};
use cerastream_core::preview::{splice_preview, PreviewEvent, PreviewLeg, PreviewSourceFailure};
use cerastream_core::switching::{SwitchEngine, SwitchPolicy};
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::ActiveEncode;
#[cfg(test)]
use cerastream_ipc::messages::AudioConfig;
use cerastream_ipc::messages::{PreviewEncodeFallback, PreviewEncodeMode, StartParams};
use cerastream_transport::reconnect::ReconnectEpisode;

use crate::audio::{resolve_audio_plan, AudioPlan, DeviceModeNeedsDevice};

use super::audio::{
    attach_device_audio, attach_device_audio_initial, attach_lost_device_audio,
    attach_silence_audio, audio_device_unavailable, initial_audio_delay_ms, probe_program_audio,
    resolve_selected_audio, DeviceAudioAttach, ProgramAudioBranch, ResolvedAudioDevice,
    AUDIO_SILENCE_LEG_ID,
};
use super::audio_mix::ProgramAudioBuild;
use super::bitrate_bounds::{BitrateBounds, LiveBitrateBounds};
use super::capture::resolve::active_capture_kind;
use super::capture::{
    capture_input_codec_token, network_leg, requested_capture_mode, CaptureIntent, CaptureLegBuild,
    CaptureLegTarget,
};
use super::capture_rebind::CaptureRebindCtx;
use super::capture_resilience::capture_start_policy::{plan_initial_active, InitialActive};
use super::capture_resilience::StartOrigin;
use super::composition::CompositionSelection;
use super::egress::EgressHandles;
use super::encode::{
    build_composition_tail_spec, build_encode_tail_spec, encoder_bitrate_property,
    encoder_bitrate_unit, leg_output_caps, map_graph_error, resolved_encode_wire,
    set_encoder_bitrate, video_codec_label, VIDEO_COMPOSITOR_NAME,
};
use super::encoder_health::EncoderHealth;
use super::hardware::VIDEO_SWITCH_NAME;
use super::network::{
    network_embedded_audio_enabled, resolve_network_audio_branch, splice_network_leg, EmbeddedSound,
};
use super::pipeline::{attach_appsink, attach_switch_metrics, build_leg};
use super::platform_plan::PlatformPlan;
use super::preview_publish::attach_session_preview_publisher;
use super::probe::NetworkCodecCell;
use super::session::ResolvedEncode;
use super::session_switch::failover_leg;
use super::{Engine, Leg, Session, SessionMode, SwitchMetrics, LEG_A, LEG_B, STANDBY_LEG_ID};

type SingleProgramAudio = (Option<Arc<Mutex<ProgramAudioBranch>>>, Option<String>);

#[cfg(test)]
#[path = "tests/live_preview_tail.rs"]
mod live_preview_tail_tests;

fn passive_leg(id: String, sink_pad: gst::Pad) -> Leg {
    Leg {
        id,
        sink_pad,
        elements: Vec::new(),
        is_capture: false,
        held_device: None,
        source_mode: None,
    }
}

fn realized_program_elements(
    graph: &RealizedGraph,
) -> Result<(gst::Element, gst::Element), EngineError> {
    let encoder = graph
        .encoder()
        .ok_or_else(|| EngineError::Internal("realized graph has no encoder".to_string()))?
        .element()
        .clone();
    let sink = graph
        .program_sink()
        .ok_or_else(|| EngineError::Internal("realized graph has no program sink".to_string()))?
        .element()
        .clone();
    Ok((encoder, sink))
}

/// The passive black standby leg (Todo 7): built the same way as LEG_A/LEG_B, so
/// it shares their pipeline-clock synthetic timestamping (`pipeline::build_leg`).
/// It exists only as the `set_active_leg` target while every real capture input
/// is lost; `session_switch.rs::switchable_leg` excludes it from every
/// operator-facing roster and admission surface.
fn build_standby_leg(
    pipeline: &gst::Pipeline,
    switch: &gst::Element,
    caps: gst::Caps,
    index: usize,
    plan: PlatformPlan,
) -> Result<gst::Pad, EngineError> {
    let mut standby_caps = caps;
    standby_caps.make_mut().set("colorimetry", "bt709");
    build_leg(pipeline, switch, &standby_caps, index, "black", plan)
}

fn initial_switch_engine(legs: &[Leg], initial: &str) -> Result<SwitchEngine, EngineError> {
    let mut engine = SwitchEngine::new(SwitchPolicy::default());
    for leg in legs {
        engine
            .add_source(&leg.id)
            .and_then(|_| engine.pre_rolled(&leg.id))
            .map_err(|e| EngineError::Internal(format!("switch engine setup: {e}")))?;
    }
    engine
        .switch_to(initial)
        .map_err(|e| EngineError::Internal(format!("initial switch: {e}")))?;
    Ok(engine)
}

fn finish_standby_start(mut session: Session) -> Session {
    if session.active == STANDBY_LEG_ID {
        session.standby_since = Some(std::time::SystemTime::now());
        session.enter_standby_bitrate_floor();
    }
    session
}

fn select_initial_pad(
    switch: &gst::Element,
    legs: &[Leg],
    initial: &str,
) -> Result<(), EngineError> {
    let pad = legs
        .iter()
        .find(|leg| leg.id == initial)
        .map(|leg| &leg.sink_pad)
        .ok_or_else(|| EngineError::DeviceNotFound(initial.to_string()))?;
    switch
        .set_property_checked("active-pad", pad)
        .map_err(super::encode::property_error)
}

impl Engine {
    /// An operator's Start holds the placeholder when the camera it picked cannot play.
    /// An automatic rebuild is already live, so it goes on as after any camera loss: on
    /// the ranked backup, else on standby. A change with a camera on air keeps that one
    /// there, and fails, to be taken back, when it does not play either.
    fn initial_leg(
        &self,
        origin: StartOrigin,
        has_capture_context: bool,
        legs: &[Leg],
        planned: &InitialActive,
    ) -> Result<String, EngineError> {
        let on_air = self.inner.lock().on_air_camera.clone();
        if let (Some(_), Some(on_air)) = (&planned.degraded_selected, on_air) {
            if legs.iter().any(|leg| leg.is_capture && leg.id == on_air) {
                return Ok(on_air);
            }
            if origin == StartOrigin::Operator {
                return Err(EngineError::CaptureUnavailable {
                    message: "capture-source-unavailable: neither the picked camera nor the one \
                              on air reached PLAYING"
                        .to_string(),
                    capture_causes: Vec::new(),
                });
            }
        }
        if origin == StartOrigin::Internal
            && has_capture_context
            && (planned.degraded_selected.is_some() || !legs.iter().any(|leg| leg.is_capture))
        {
            Ok(failover_leg(legs, None).unwrap_or_else(|| STANDBY_LEG_ID.to_string()))
        } else {
            let active = planned.active.clone();
            Ok(active.unwrap_or_else(|| LEG_A.0.to_string()))
        }
    }

    fn realize_transcode_tail(
        &self,
        tail: &cerastream_core::graph::GraphSpec,
        profile: cerastream_core::graph::PlatformProfile,
        video: cerastream_core::graph::VideoCodec,
    ) -> Result<
        (
            RealizedGraph,
            Option<cerastream_core::graph::Rk3588PipelineAudit>,
        ),
        EngineError,
    > {
        let realized =
            RealizedGraph::realize(tail).map_err(|error| map_graph_error(error, profile, video))?;
        let audit = self
            .plan
            .sealed()
            .then(|| cerastream_core::graph::Rk3588PipelineAudit::install(realized.pipeline()));
        Ok((realized, audit))
    }

    fn prepare_preview_tail(
        &self,
        tail: &mut cerastream_core::graph::GraphSpec,
    ) -> Result<
        (
            Option<tokio::sync::broadcast::Sender<cerastream_core::preview::PreviewEvent>>,
            super::preview_encode::PreviewEncodeResolution,
        ),
        EngineError,
    > {
        let publisher = self.preview_publisher.get();
        let sealed_preview = self.plan.sealed() && publisher.is_some();
        let preview_encode = self.resolve_preview_preference(sealed_preview);
        // A refused hardware encoder leaves the branch out on every plan; a
        // sealed plan also refuses software and a missing RGA scaler.
        let unavailable = match &preview_encode.encode {
            Err(PreviewEncodeFallback::FactoryMissing) => Some("encoder-factory-missing"),
            Err(PreviewEncodeFallback::PropertyFailure { .. }) => Some("encoder-property-rejected"),
            Ok(_) if !sealed_preview => None,
            Ok(_) if !preview_encode.is_hardware() => Some("hardware-not-declared"),
            Ok(_) if gst::ElementFactory::find(preview_encode.scaler).is_none() => {
                Some("scaler-factory-missing")
            }
            Ok(_) => None,
        };
        let leg = preview_encode
            .leg_spec(self.platform)
            .filter(|_| publisher.is_some() && unavailable.is_none());
        if let Some(leg) = &leg {
            splice_preview(tail, leg)
                .map_err(|error| EngineError::Internal(format!("preview leg splice: {error}")))?;
        }
        let spliced = leg.is_some();
        if self.plan.sealed() {
            cerastream_core::graph::audit_rk3588_graph(tail)
                .map_err(|error| EngineError::ParamsInvalid(error.to_string()))?;
        }
        if let Some(publisher) = publisher {
            let (requested, reason) = match preview_encode.requested {
                PreviewEncodeMode::Software => ("software", "software-path-not-permitted"),
                PreviewEncodeMode::Hardware => ("hardware", "hardware-preview-unavailable"),
            };
            let scope = if sealed_preview {
                "rk3588-live-preview"
            } else {
                "live-preview"
            };
            if let Some(detail) = unavailable {
                self.preview_leg.mark_session_preview_unavailable();
                let _ = publisher.send(PreviewEvent::SourceFailed(
                    PreviewSourceFailure::PipelineFailed,
                ));
                let preflight = preview_encode.encode.as_ref().err();
                cerastream_core::jlog!(
                    Warning,
                    "{scope} requested={requested} decision=unavailable reason={reason} detail={detail} preflight={preflight:?}"
                );
            } else if sealed_preview && preview_encode.requested == PreviewEncodeMode::Software {
                cerastream_core::jlog!(
                    Warning,
                    "rk3588-live-preview requested={requested} decision=hardware reason={reason}"
                );
            }
        }
        Ok((
            publisher.filter(|_| spliced).cloned(),
            preview_encode.attached(spliced),
        ))
    }

    pub(super) fn build_transcode_session(
        &self,
        params: &StartParams,
        resolved: ResolvedEncode,
        gop_probe: (&'static str, Option<u64>),
        transcode_reason: Option<&'static str>,
        composition_selection: Option<CompositionSelection>,
        origin: StartOrigin,
    ) -> Result<Session, EngineError> {
        let (gop_probe_outcome, gop_probe_ms) = gop_probe;
        let ResolvedEncode {
            profile,
            video,
            ref overrides,
            ref requested,
            ref base,
            intent,
            ..
        } = resolved;

        // Resolved encode group (reporter-of-record, Todo 10) computed up front so
        // a network leg's codec resolver can snapshot it; reused verbatim below.
        let encode_codec = video_codec_label(video).to_string();
        let (encode_resolution, encode_framerate) = resolved_encode_wire(overrides);
        // Session-level incoming-codec slot (active_encode.input_codec): seeded
        // statically for a compressed capture, resolved asynchronously for a
        // network leg, absent for a raw capture.
        let input_codec: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let embedded = EmbeddedSound::new(params.audio.as_ref());

        let mut tail = match params.composition.as_ref() {
            Some(composition) => {
                build_composition_tail_spec(base, video, composition.layout, overrides)?
            }
            None => build_encode_tail_spec(base, video)?,
        };
        // Splice the on-demand preview tap ONLY when a preview server is bound
        // (`run.rs` set the publisher). The tap is a fixed-H.264 640x360 downscale
        // off the raw video feeding the program encoder — independent of the egress
        // `video` codec (Gap 12). Splice can only fail without a program encoder,
        // which the tail always has, so a failure is a real internal error.
        let (preview_publisher, preview_encode) = self.prepare_preview_tail(&mut tail)?;
        let bitrate_unit = encoder_bitrate_unit(base);
        let bitrate_property = encoder_bitrate_property(self.plan, video);
        let (realized, pixel_audit) = self.realize_transcode_tail(&tail, profile, video)?;
        let pipeline = realized.pipeline().clone();
        let (encoder, appsink) = realized_program_elements(&realized)?;
        drop(realized);
        let mux = pipeline.by_name("mux").ok_or_else(|| {
            EngineError::Internal("realized graph has no program mux".to_string())
        })?;

        let out_caps = leg_output_caps(overrides, self.platform);
        let input_mode = requested_capture_mode(params.input_mode)?;
        let (
            switch,
            composition,
            legs,
            capture_targets,
            degraded,
            rebind,
            initial,
            switch_engine,
            metrics,
        ) = if let (Some(config), Some(selection)) =
            (params.composition.as_ref(), composition_selection)
        {
            let compositor = pipeline.by_name(VIDEO_COMPOSITOR_NAME).ok_or_else(|| {
                EngineError::Internal("realized graph has no video compositor".to_string())
            })?;
            let inputs = self.build_composition_inputs(
                &pipeline, compositor, config, selection, &resolved, input_mode,
            )?;
            *input_codec.lock() = inputs.input_codec;
            (
                None,
                Some(inputs.session),
                inputs.legs,
                inputs.capture_targets,
                inputs.degraded_inputs,
                Some(inputs.rebind),
                inputs.active,
                inputs.switch_engine,
                inputs.metrics,
            )
        } else {
            let switch = pipeline.by_name(VIDEO_SWITCH_NAME).ok_or_else(|| {
                EngineError::Internal("realized graph has no video switch".to_string())
            })?;
            let caps = gst::Caps::from_str(&out_caps)
                .map_err(|e| EngineError::Internal(format!("output caps: {e}")))?;
            let mut legs = Vec::new();
            let mut capture_targets = BTreeMap::new();
            let mut degraded: Vec<String> = Vec::new();
            let mut rebind: Option<CaptureRebindCtx> = None;
            if let Some((source_kind, net_kind)) = network_leg(intent) {
                let sound = network_embedded_audio_enabled(&net_kind, params.audio.as_ref())
                    .then(|| embedded.clone());
                let net_active = params
                    .input_id
                    .clone()
                    .unwrap_or_else(|| source_kind.as_str().to_string());
                let codec_cell = NetworkCodecCell::new(
                    Arc::clone(&input_codec),
                    self.bus.get().cloned(),
                    Some(net_active.clone()),
                    params.pipeline.clone(),
                    ActiveEncode {
                        active_input: Some(net_active),
                        passthrough: Some(false),
                        gop_probe_outcome: Some(gop_probe_outcome.to_string()),
                        gop_probe_ms,
                        route_reason: transcode_reason.map(str::to_owned),
                        ..ActiveEncode::new(
                            encode_codec.clone(),
                            encode_resolution.clone(),
                            encode_framerate,
                        )
                    },
                    preview_encode.realized(),
                );
                match splice_network_leg(
                    &pipeline,
                    &switch,
                    &mux,
                    &net_kind,
                    &caps,
                    legs.len(),
                    sound,
                    Some(Arc::new(codec_cell.for_engine(self))),
                    self.plan,
                ) {
                    Ok(pad) => legs.push(passive_leg(source_kind.as_str().to_string(), pad)),
                    Err(e) => cerastream_core::jlog!(
                        Error,
                        "network ingest '{}' unavailable, skipping: {e}",
                        source_kind.as_str()
                    ),
                }
            } else if !matches!(intent, CaptureIntent::TestPattern) {
                let mut cameras = self.start_cameras(origin, resolved.probed.get());
                let first = cameras.first().map(|device| device.id.clone());
                let selected = params.input_id.clone().or(first);
                let (mut lost, devices) = self.split_lost(origin, &cameras);
                self.keep_waiting(&mut cameras, &mut lost, selected.as_deref());
                let build = CaptureLegBuild {
                    out_caps: &out_caps,
                    intent,
                    selected: selected.as_deref(),
                    overrides: requested,
                    plan: self.plan,
                    video,
                    input_mode,
                };
                let degraded_causes = self.splice_capture_legs(
                    origin,
                    &pipeline,
                    &switch,
                    &build,
                    &devices,
                    &mut legs,
                    &mut capture_targets,
                    resolved.capture_release(),
                )?;
                degraded = degraded_causes
                    .iter()
                    .map(|entry| entry.device.clone())
                    .collect();
                if let Some(kind) = active_capture_kind(&build, &devices, &degraded) {
                    *input_codec.lock() = capture_input_codec_token(&kind);
                }
                for id in lost {
                    capture_targets.insert(id.clone(), CaptureLegTarget::Switch(switch.clone()));
                    degraded.push(id);
                }
                rebind = Some(CaptureRebindCtx::for_start(
                    out_caps.clone(),
                    intent,
                    selected.clone(),
                    requested.clone(),
                    self.plan,
                    video,
                    input_mode,
                    &cameras,
                    params.input_id.as_deref(),
                    &degraded,
                    degraded_causes
                        .into_iter()
                        .map(|entry| (entry.device, entry.cause))
                        .collect(),
                ));
            }
            for ((id, pattern), colorimetry) in [(LEG_A, "bt709"), (LEG_B, "2:4:7:1")] {
                let mut synthetic_caps = caps.clone();
                synthetic_caps.make_mut().set("colorimetry", colorimetry);
                let pad = build_leg(
                    &pipeline,
                    &switch,
                    &synthetic_caps,
                    legs.len(),
                    pattern,
                    self.plan,
                )?;
                legs.push(passive_leg(id.to_string(), pad));
            }
            let standby_pad = build_standby_leg(&pipeline, &switch, caps, legs.len(), self.plan)?;
            legs.push(passive_leg(STANDBY_LEG_ID.to_string(), standby_pad));
            let metrics = Arc::new(Mutex::new(SwitchMetrics::default()));
            attach_switch_metrics(&switch, &metrics)?;
            let initial_active = plan_initial_active(&legs, params.input_id.as_deref(), &degraded);
            let initial = self.initial_leg(origin, rebind.is_some(), &legs, &initial_active)?;
            if let Some(ctx) = rebind.as_mut() {
                ctx.degraded_selected = initial_active
                    .degraded_selected
                    .filter(|_| origin == StartOrigin::Operator);
            }
            select_initial_pad(&switch, &legs, &initial)?;
            let switch_engine = initial_switch_engine(&legs, &initial)?;
            (
                Some(switch),
                None,
                legs,
                capture_targets,
                degraded,
                rebind,
                initial,
                switch_engine,
                metrics,
            )
        };

        let transport = self.make_transport_unconnected()?;
        set_encoder_bitrate(
            &encoder,
            bitrate_property,
            bitrate_unit,
            params.bitrate.max_bitrate,
        )?;
        let liveness = Arc::new(FrameLiveness::new(DEFAULT_STALL_MS, self.now_ms()));
        let reconnect_request = Arc::new(AtomicBool::new(false));
        let spool = self.build_spool()?;
        // ADR-0009 §6.1: initial sizing on the start path, growth on live edits.
        let egress = EgressHandles::for_start(params);
        let produced = Arc::new(AtomicU64::new(0));
        attach_appsink(
            &appsink,
            Arc::clone(&egress.ring),
            Arc::clone(&produced),
            self.origin,
        )?;

        // Recover the spliced preview leg (if the tee splice ran), pump its appsink
        // onto the preview bus (and its sidecar MSE muxer, so an MSE-tier client is
        // served fMP4 mid-stream too — not only while idle), and install it into
        // the shared activation handle. It stays idle (encoder below PLAYING, zero
        // cost) until a WS consumer connects — the server flips `LegControl` then.
        self.attach_built_preview(&pipeline, preview_publisher);

        let audio = self.attach_program_audio(&pipeline, &mux, params, &resolved, origin)?;

        preview_encode.report();
        let session = Session {
            failover_rate_policy: params.failover_rate_policy.unwrap_or_default(),
            automatic_failover: None,
            allocation_router: self.build_allocation_router(&pipeline, &encoder, &out_caps)?,
            pipeline,
            program_sink: appsink,
            mode: SessionMode::transcode(composition.is_some()),
            switch,
            composition,
            native: Default::default(),
            // Seeded against the freshly realized element, so a restart in the
            // PLAYING-to-first-heartbeat window still reads as a rise.
            encoder_health: EncoderHealth::probe(&encoder),
            retime: None,
            duplicated_advanced: false,
            capture_suspension: None,
            encoder: Some(encoder),
            bitrate_unit,
            bitrate_property,
            legs,
            passthrough_camera: None,
            capture_targets,
            transport,
            transport_cfg: self.transport_config(params),
            reconnect: ReconnectEpisode::default(),
            reconnect_watchdog: Default::default(),
            reconnect_request,
            egress,
            egress_thread: None,
            switch_engine,
            metrics,
            liveness,
            produced,
            origin: self.origin,
            audio: audio.legacy,
            audio_mix: audio.mix,
            mic_release: audio.mic_release,
            launch: audio.launch.with_embedded(embedded.silenced),
            audio_delay_ms: embedded.delay_ms,
            audio_stop: Arc::new(AtomicBool::new(false)),
            audio_thread: None,
            input_codec,
            bounds: Arc::new(LiveBitrateBounds::new(BitrateBounds::new(
                params.bitrate.min_bitrate,
                params.bitrate.max_bitrate,
            ))),
            bitrate_stop: Arc::new(AtomicBool::new(false)),
            bitrate_thread: None,
            encoder_request: None,
            bus_stop: Arc::new(AtomicBool::new(false)),
            bus_thread: None,
            session_id: String::new(),
            active: initial,
            active_profile: params.pipeline.clone(),
            encode_codec,
            encode_resolution,
            encode_framerate,
            encode_decoder: None,
            spool,
            draining: false,
            drain_first_packet: false,
            gop_probe_outcome,
            transcode_reason,
            gop_probe_ms,
            degraded_inputs: degraded,
            rebind,
            standby_since: None,
            standby_saved_bounds: None,
            preview_encode,
            pixel_audit,
        };
        Ok(finish_standby_start(session))
    }

    fn attach_built_preview(
        &self,
        pipeline: &gst::Pipeline,
        publisher: Option<tokio::sync::broadcast::Sender<cerastream_core::preview::PreviewEvent>>,
    ) {
        if let Some(publisher) = publisher {
            if let Some(mut leg) = PreviewLeg::from_pipeline(pipeline) {
                let init = self.preview_leg.session_mse_init();
                if let Err(error) = attach_session_preview_publisher(&mut leg, publisher, init)
                    .and_then(|()| self.preview_leg.install(leg))
                {
                    cerastream_core::jlog!(Error, "session preview installation refused: {error}");
                }
            }
        }
    }

    fn build_allocation_router(
        &self,
        pipeline: &gst::Pipeline,
        encoder: &gst::Element,
        caps: &str,
    ) -> Result<Option<super::allocation_router::AllocationRouter>, EngineError> {
        if !self
            .plan
            .quirk(cerastream_hal::platform::Quirk::AllocationRouter)
            || pipeline.by_name(VIDEO_SWITCH_NAME).is_none()
        {
            return Ok(None);
        }
        let caps = caps
            .parse()
            .map_err(|error| EngineError::Internal(format!("allocation route caps: {error}")))?;
        super::allocation_router::AllocationRouter::install(pipeline, encoder, &caps)
            .map(Some)
            .map_err(|error| EngineError::Internal(error.to_string()))
    }

    /// Resolve and attach the program audio branch into `mux` per the wire
    /// [`AudioPlan`]: `device` pre-flights the configured backend open (an
    /// unavailable target is the
    /// typed `audio-device-unavailable` start failure) then attaches a device⇄
    /// silence switch; `default`/silence attaches a silent track; `none` and
    /// network-embedded attach nothing here. Returns the switched-branch handle
    /// (driven by the actuator thread) and the initial active-leg id.
    #[allow(clippy::type_complexity)]
    #[cfg(test)]
    pub(crate) fn build_program_audio(
        &self,
        pipeline: &gst::Pipeline,
        mux: &gst::Element,
        audio: Option<&AudioConfig>,
        is_network: bool,
        backend: AudioBackend,
        origin: StartOrigin,
    ) -> Result<SingleProgramAudio, EngineError> {
        self.build_single_program_audio(&ProgramAudioBuild {
            pipeline,
            mux,
            audio,
            is_network,
            backend,
            origin,
            bound: None,
            safety: &super::audio::AudioSafety::default(),
        })
    }

    pub(super) fn build_single_program_audio(
        &self,
        build: &ProgramAudioBuild<'_>,
    ) -> Result<SingleProgramAudio, EngineError> {
        let ProgramAudioBuild {
            pipeline,
            mux,
            audio,
            is_network,
            backend,
            origin,
            bound,
            safety,
        } = *build;
        let plan = resolve_audio_plan(
            audio.and_then(|a| a.mode),
            audio.and_then(|a| a.device.as_deref()),
            is_network,
        )
        .map_err(|DeviceModeNeedsDevice| {
            EngineError::ParamsInvalid(
                "audio-device-unavailable: audio.mode=device requires an audio.device".to_string(),
            )
        })?;
        let delay_ms = initial_audio_delay_ms(audio);
        let enc = resolve_network_audio_branch(audio);
        match plan {
            AudioPlan::Disabled | AudioPlan::NetworkEmbedded => Ok((None, None)),
            AudioPlan::Silence => match attach_silence_audio(pipeline, mux, &enc, delay_ms) {
                Ok(()) => Ok((None, Some(AUDIO_SILENCE_LEG_ID.to_string()))),
                Err(e) => {
                    cerastream_core::jlog!(
                        Error,
                        "silence audio branch unavailable, streaming video-only: {e}"
                    );
                    Ok((None, None))
                }
            },
            AudioPlan::Device { device } => {
                safety.admit()?;
                let device_id = audio
                    .and_then(|a| a.device.as_deref())
                    .map(str::trim)
                    .filter(|d| !d.is_empty())
                    .unwrap_or(device.as_str())
                    .to_string();
                if let Some(bound) = bound {
                    let (resolved, factory, initially_lost) =
                        bound.source(backend, &device, origin)?;
                    let resolved = resolved.with_safety(safety.clone());
                    let branch = attach_device_audio_initial(
                        pipeline,
                        mux,
                        DeviceAudioAttach {
                            device_id: &device_id,
                            device: &resolved,
                            branch: &enc,
                            delay_ms,
                        },
                        factory,
                        initially_lost,
                    )?;
                    let active = branch.active_id();
                    return Ok((Some(Arc::new(Mutex::new(branch))), Some(active)));
                }
                let resolved_result =
                    resolve_selected_audio(backend, &device, &self.device_registry);
                let missing = resolved_result.is_err()
                    || resolved_result.as_ref().is_ok_and(|(resolved, timeout)| {
                        probe_program_audio(backend, resolved.target(), Some(*timeout), safety)
                            .is_err()
                    });
                if missing && origin == StartOrigin::Operator {
                    return Err(audio_device_unavailable(backend, &device));
                }
                let resolved = resolved_result
                    .map(|(resolved, _)| resolved)
                    .unwrap_or_else(|_| ResolvedAudioDevice::new(backend, &device, &device))
                    .with_safety(safety.clone());
                let branch = if missing {
                    attach_lost_device_audio(pipeline, mux, &device_id, &resolved, &enc, delay_ms)?
                } else {
                    attach_device_audio(pipeline, mux, &device_id, &resolved, &enc, delay_ms)?
                };
                let active = branch.active_id();
                Ok((Some(Arc::new(Mutex::new(branch))), Some(active)))
            }
        }
    }
}
