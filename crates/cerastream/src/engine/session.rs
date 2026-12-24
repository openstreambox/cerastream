//! Session lifecycle concern extracted from the engine facade (E4, no behavior
//! change).
//!
//! Owns the `start`/`stop` lifecycle bodies (the facade's trait methods delegate
//! here) and the whole session-build path — passthrough-vs-transcode resolution,
//! the transcode/passthrough graph assembly, the program-audio branch, and the
//! per-session control-thread spawn. As a child module it reaches the engine's
//! private session state and the graph-wiring helpers that stay in `engine.rs`.

use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;

use gstreamer::prelude::*;
use parking_lot::Mutex;

use cerastream_core::config::AudioBackend;
use cerastream_core::graph::{
    self, config_mapping, AudioCodec, EncodeSpec, Framerate, GraphSpec, Overrides, PlatformProfile,
    RealizedGraph, Resolution, SourceKind, VideoCodec,
};
use cerastream_core::liveness::{FrameLiveness, DEFAULT_STALL_MS};
use cerastream_core::sources::{DiscoveredDevice, InputKind, SourceSpec};
use cerastream_core::switching::{SwitchEngine, SwitchPolicy};
use cerastream_hal::{BitrateUnit, HardwareKind};
use cerastream_ipc::error::{CaptureCause, CaptureCauseEntry, EngineError};
use cerastream_ipc::messages::{
    BalancerAlgorithm, CaptureDeviceKind, StartParams, VideoPassthrough,
};
use cerastream_transport::reconnect::ReconnectEpisode;

use super::audio::initial_audio_delay_ms;
use super::bitrate_bounds::{BitrateBounds, LiveBitrateBounds};
use super::capture::default_resolution::capture_default_resolution;
use super::capture::{
    capture_input_codec_token, capture_intent_from_pipeline, network_leg, requested_capture_mode,
    resolve_input_kind_in_mode, CaptureIntent,
};
use super::capture_resilience::StartOrigin;
use super::egress::EgressHandles;
use super::encode::{map_graph_error, resolved_encode_wire, video_codec_label};
use super::encoder_probe::{ensure_encoder_survives, EncoderProbeRequest};
use super::hardware::{platform_profile, resolve_video_codec, source_kind_from_pipeline};
use super::mic_routes::BoundAudio;
use super::pipeline::attach_appsink;
use super::probe::probe_gop;
#[cfg(test)]
use super::SessionFactory;
use super::{
    decide_passthrough, static_passthrough_eligibility, Engine, GopProbe, PassthroughDecision,
    Session, SessionMode, SwitchMetrics,
};

// === FREE ITEMS ===
pub(super) fn name_passthrough_source_elements(spec: &mut GraphSpec, input_id: &str) {
    for (index, element) in spec.elements.iter_mut().enumerate().skip(2) {
        element.name = Some(format!("passthrough:{input_id}:{index}"));
    }
}

/// Resolve wire resolution/framerate overrides into the graph's [`Overrides`]
/// through the single [`config_mapping`] conversion site, surfacing an
/// unrealizable value as [`EngineError::ParamsInvalid`].
pub(crate) fn resolve_overrides(params: &StartParams) -> Result<Overrides, EngineError> {
    let resolution = match params.resolution.as_deref() {
        Some(wire) => Some(config_mapping::resolution_from_wire(wire).map_err(map_params_invalid)?),
        None => None,
    };
    let framerate = match params.framerate {
        Some(fps) => Some(config_mapping::framerate_from_wire(fps).map_err(map_params_invalid)?),
        None => None,
    };
    Ok(Overrides {
        resolution,
        framerate,
        ..Default::default()
    })
}

fn map_params_invalid(err: config_mapping::ParamsInvalid) -> EngineError {
    EngineError::ParamsInvalid(err.to_string())
}

/// The resolved encode inputs for a `start` request: the platform profile, the
/// graph video codec, the wire-derived overrides, and the graph builder's
/// validated test-pattern spec (the encoder authority `build_session` splices its
/// switch legs onto). Pure — no GStreamer — so the field→encoder resolution is
/// unit-testable without hardware.
#[derive(Debug)]
pub(crate) struct ResolvedEncode {
    pub(crate) profile: PlatformProfile,
    pub(crate) video: VideoCodec,
    pub(crate) overrides: Overrides,
    /// The request's own geometry, before a default resolution fills it: the
    /// CONFIGURED geometry the idle preview records, and the one every capture
    /// leg and the passthrough gate are built from (a default is encode-only).
    pub(crate) requested: Overrides,
    pub(crate) base: GraphSpec,
    pub(crate) intent: CaptureIntent,
    pub(crate) audio_backend: AudioBackend,
    pub(super) bound_audio: Option<Arc<BoundAudio>>,
    pub(super) safety: super::audio::AudioSafety,
    /// The camera the GOP probe opened. That open took its row out of discovery for
    /// longer than the rest of the build takes (see [`super::held_devices`]).
    pub(super) probed: std::cell::OnceCell<DiscoveredDevice>,
}

impl ResolvedEncode {
    pub(super) fn capture_release(&self) -> Option<&super::mic_routes::CaptureRelease> {
        self.bound_audio
            .as_deref()
            .and_then(BoundAudio::capture_release)
            .map(Arc::as_ref)
            .or(self.safety.kept.as_deref())
    }
}

/// Resolve the field-driven encode graph for a `start` request: reverse-map the
/// pipeline id (typed-reject a garbage id), resolve the codec (explicit or
/// platform default) and the resolution/framerate overrides, then build the
/// graph spec — which validates the `(platform, codec)` path (Generic + H.265 is
/// a typed reject). This todo realizes only the test-pattern legs; Todo 8
/// branches recognized real sources.
pub(crate) fn resolve_session_encode(
    platform: HardwareKind,
    params: &StartParams,
) -> Result<ResolvedEncode, EngineError> {
    resolve_session_encode_with_audio_backend(platform, params, AudioBackend::Alsa, None)
}

/// `capture` is the camera the Start selects, whose modes bound a capture
/// source's default resolution; `None` when no camera is known.
pub(crate) fn resolve_session_encode_with_audio_backend(
    platform: HardwareKind,
    params: &StartParams,
    audio_backend: AudioBackend,
    capture: Option<&DiscoveredDevice>,
) -> Result<ResolvedEncode, EngineError> {
    let profile = platform_profile(platform);
    let intent = capture_intent_from_pipeline(&params.pipeline)?;
    let video = resolve_video_codec(params.codec, profile)?;
    let requested = resolve_overrides(params)?;
    let resolution = match requested.resolution {
        Some(resolution) => Some(resolution),
        None => default_resolution(platform, intent, capture, params.input_mode)?,
    };
    let overrides = Overrides {
        resolution,
        ..requested.clone()
    };
    let base = graph::build_with_audio_backend(
        profile,
        SourceKind::TestPattern,
        EncodeSpec::new(video, AudioCodec::Aac),
        &overrides,
        audio_backend,
    )
    .map_err(|e| map_graph_error(e, profile, video))?;
    Ok(ResolvedEncode {
        profile,
        video,
        overrides,
        requested,
        base,
        intent,
        audio_backend,
        bound_audio: None,
        safety: super::audio::AudioSafety::default(),
        probed: std::cell::OnceCell::new(),
    })
}

/// The resolution a Start that carries none encodes: what CeraUI shows for its
/// source. A network ingest takes no size override, so it encodes the resolution
/// its platform advertises for it in `get-capabilities`; a capture source encodes
/// its encoder dialog's default for `capture` ([`capture_default_resolution`]).
/// The test pattern, and a network source the platform does not offer, keep the
/// leg-caps fallback. The frame rate is never filled: it keeps the 30 fps
/// fallback on every source, which is what CeraUI shows even where a source
/// advertises another default.
fn default_resolution(
    platform: HardwareKind,
    intent: CaptureIntent,
    capture: Option<&DiscoveredDevice>,
    input_mode: Option<CaptureDeviceKind>,
) -> Result<Option<Resolution>, EngineError> {
    let advertised = |kind: SourceKind| {
        cerastream_hal::profile(platform)
            .supported_source_kinds()
            .iter()
            .find(|source| source_kind_from_pipeline(source.id).is_ok_and(|id| id == kind))
    };
    let kind = match intent {
        CaptureIntent::TestPattern => return Ok(None),
        CaptureIntent::Auto => {
            return Ok(Some(capture_default_resolution(
                platform, None, capture, input_mode,
            )))
        }
        CaptureIntent::Explicit(kind) => kind,
    };
    match kind {
        SourceKind::RtmpLocalhost | SourceKind::SrtPort4000 => advertised(kind)
            .map(|source| {
                config_mapping::resolution_from_label(source.default_resolution).ok_or_else(|| {
                    EngineError::Internal(format!(
                        "source '{}' advertises an unrealizable default resolution '{}'",
                        source.id, source.default_resolution
                    ))
                })
            })
            .transpose(),
        SourceKind::Hdmi
        | SourceKind::Camlink
        | SourceKind::V4lMjpeg
        | SourceKind::UsbMjpeg
        | SourceKind::LibuvcH264
        | SourceKind::UvcH265 => Ok(Some(capture_default_resolution(
            platform,
            advertised(kind),
            capture,
            input_mode,
        ))),
        SourceKind::TestPattern | SourceKind::AudioOnly | SourceKind::Decklink => Ok(None),
    }
}

// === IMPL ENGINE (methods) ===
impl Engine {
    pub(super) fn attach_program_audio(
        &self,
        pipeline: &gstreamer::Pipeline,
        mux: &gstreamer::Element,
        params: &StartParams,
        resolved: &ResolvedEncode,
        origin: StartOrigin,
    ) -> Result<super::audio_mix::SessionAudio, EngineError> {
        self.build_session_audio(super::audio_mix::ProgramAudioBuild {
            pipeline,
            mux,
            audio: params.audio.as_ref(),
            is_network: network_leg(resolved.intent).is_some(),
            backend: resolved.audio_backend,
            origin,
            bound: resolved.bound_audio.as_ref(),
            safety: &resolved.safety,
        })
    }

    /// The session-build seam `start` goes through. In production it is exactly
    /// `build_session`; under test it can be swapped for a hook that sleeps and
    /// returns a fake session, to exercise the lifecycle race deterministically.
    pub(super) fn make_session(
        &self,
        params: &StartParams,
        audio_backend: AudioBackend,
        origin: StartOrigin,
        bound_audio: Option<Arc<BoundAudio>>,
        safety: super::audio::AudioSafety,
    ) -> Result<Session, EngineError> {
        #[cfg(test)]
        {
            let factory = self.test_session_factory.lock().clone();
            if let Some(factory) = factory {
                return factory();
            }
        }
        self.build_session_bound(params, audio_backend, origin, bound_audio, safety)
    }

    #[cfg(test)]
    pub(crate) fn set_test_session_factory(&self, factory: Arc<SessionFactory>) {
        *self.test_session_factory.lock() = Some(factory);
    }

    /// Build the live session, choosing a same-codec PASSTHROUGH graph or today's
    /// transcode graph per the layer-C decision (mode × adaptive × static gates ×
    /// GOP preflight). A `force`-ineligible request is a typed start failure.
    #[cfg(test)]
    pub(crate) fn build_session_with_audio_backend(
        &self,
        params: &StartParams,
        audio_backend: AudioBackend,
    ) -> Result<Session, EngineError> {
        self.build_session_with_origin(params, audio_backend, StartOrigin::Operator)
    }

    #[cfg(test)]
    pub(crate) fn build_session_with_origin(
        &self,
        params: &StartParams,
        audio_backend: AudioBackend,
        origin: StartOrigin,
    ) -> Result<Session, EngineError> {
        self.build_session_bound(
            params,
            audio_backend,
            origin,
            None,
            super::audio::AudioSafety::default(),
        )
    }

    fn build_session_bound(
        &self,
        params: &StartParams,
        audio_backend: AudioBackend,
        origin: StartOrigin,
        bound_audio: Option<Arc<BoundAudio>>,
        safety: super::audio::AudioSafety,
    ) -> Result<Session, EngineError> {
        let capture = self.selected_capture_device(params, origin);
        let mut resolved = resolve_session_encode_with_audio_backend(
            self.platform,
            params,
            audio_backend,
            capture.as_ref(),
        )?;
        resolved.bound_audio = bound_audio;
        resolved.safety = safety;
        let preflight_encoder = || {
            resolved.safety.admit()?;
            ensure_encoder_survives(
                self.plan,
                EncoderProbeRequest {
                    platform: self.platform,
                    codec: resolved.video,
                    resolution: resolved.overrides.resolution.unwrap_or(Resolution::P1080),
                    framerate: resolved.overrides.framerate.unwrap_or(Framerate::F30),
                },
                resolved.capture_release(),
            )
        };
        // The operator's geometry is now RESOLVED and realizable. Recording it here
        // — rather than after a successful start — is what lets the idle preview
        // follow the configuration even when the stream itself never connects, and
        // it leaves no second fallible resolve for a later caller to swallow.
        if origin == StartOrigin::Operator && !self.inner.lock().change_in_flight {
            self.preview_leg
                .capture_geometry()
                .record(&resolved.requested);
        }
        #[cfg(test)]
        super::composition::reach_ready_trial(self);
        let gate = super::composition::ReadyGate::of(&self.inner.lock());
        if let Some(selection) = self.resolve_composition(
            params.input_id.as_deref(),
            params.composition.as_ref(),
            |_| gate.admit(&self.inner.lock()),
        )? {
            preflight_encoder()?;
            resolved.safety.admit()?;
            return self.build_transcode_session(
                params,
                resolved,
                ("skipped", None),
                None,
                Some(selection),
                origin,
            );
        }
        resolved.safety.admit()?;
        match self.resolve_passthrough_decision(params, &resolved)? {
            PassthroughDecision::Passthrough {
                kind,
                gop_probe_ms,
                mode,
            } => self.build_passthrough_session(
                params,
                &resolved,
                &SourceSpec::build(kind),
                (gop_probe_ms, mode),
                origin,
            ),
            PassthroughDecision::Transcode {
                gop_probe_outcome,
                gop_probe_ms,
                log_reason,
            } => {
                if log_reason != "passthrough-off" {
                    cerastream_core::jlog!(
                        Info,
                        "video passthrough resolved to transcode: {log_reason}"
                    );
                }
                // Only the transcode path has an encoder to survive; a passthrough
                // session never initializes one.
                preflight_encoder()?;
                let route_reason = if origin == StartOrigin::Internal
                    && params.video_passthrough == Some(VideoPassthrough::Off)
                    && self.inner.lock().intent.suspended_input_id.is_some()
                {
                    "passthrough-suspended"
                } else {
                    log_reason
                };
                self.build_transcode_session(
                    params,
                    resolved,
                    (gop_probe_outcome, gop_probe_ms),
                    Some(route_reason),
                    None,
                    origin,
                )
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn build_session(&self, params: &StartParams) -> Result<Session, EngineError> {
        self.build_session_with_audio_backend(params, AudioBackend::Alsa)
    }

    /// Resolve whether this `start` builds a passthrough or transcode session (layer
    /// C). Resolves the active capture device + codec-matched kind, applies the
    /// static gates, then the mode × adaptive × GOP-probe matrix. An error is the
    /// camera itself being unavailable, never an ineligibility.
    pub(super) fn resolve_passthrough_decision(
        &self,
        params: &StartParams,
        resolved: &ResolvedEncode,
    ) -> Result<PassthroughDecision, EngineError> {
        let mode = params.video_passthrough.unwrap_or_default();
        if mode == VideoPassthrough::Off {
            return Ok(PassthroughDecision::Transcode {
                gop_probe_outcome: "skipped",
                gop_probe_ms: None,
                log_reason: "passthrough-off",
            });
        }
        // No Start carries an overlay, and the transcode graph's default one draws no
        // text: only an explicit request has a picture for passthrough to lose.
        let overlay = resolved.overrides.bitrate_overlay.unwrap_or(false);
        let active = self.resolve_active_capture(params, resolved);
        let static_result = static_passthrough_eligibility(
            active.as_ref().map(|(_, k)| k),
            active.as_ref().map(|(d, _)| d),
            resolved.video,
            overlay,
            &resolved.requested,
        );
        let adaptive_active = params.bitrate.balancer != BalancerAlgorithm::Fixed;
        let probe_kind = static_result.as_ref().ok().cloned();
        let mut probe_failure = None;
        let decision = decide_passthrough(mode, adaptive_active, static_result, || {
            if let Some(kind) = &probe_kind {
                if let Some((device, _)) = &active {
                    // The probe opens the camera: never one the release owner still holds.
                    if self.camera_held(device) {
                        probe_failure = Some(EngineError::CaptureUnavailable {
                            message: format!(
                                "capture-source-unavailable: '{}' is still held by an unconfirmed release",
                                device.id
                            ),
                            capture_causes: vec![CaptureCauseEntry {
                                device: device.id.clone(),
                                cause: CaptureCause::DeviceBusy,
                            }],
                        });
                        return GopProbe::Unknown { duration_ms: 0 };
                    }
                    resolved.probed.get_or_init(|| device.clone());
                }
                match probe_gop(kind, resolved.capture_release()) {
                    Ok(gop) => return gop,
                    Err(error) => probe_failure = Some(error),
                }
            }
            GopProbe::Unknown { duration_ms: 0 }
        });
        probe_failure.map_or(Ok(decision), Err)
    }

    /// Resolve the active capture device and its codec-matched [`InputKind`] (layer
    /// A) for a capture `start`: the caller's `input_id`, or the first discovered
    /// device when it names none. `None` for a test-pattern / network intent, an
    /// unlisted `input_id`, an empty registry, or a device whose kind cannot be
    /// resolved (never a passthrough candidate).
    fn resolve_active_capture(
        &self,
        params: &StartParams,
        resolved: &ResolvedEncode,
    ) -> Option<(DiscoveredDevice, InputKind)> {
        if matches!(resolved.intent, CaptureIntent::TestPattern)
            || network_leg(resolved.intent).is_some()
        {
            return None;
        }
        let device = self
            .selected_capture_device(params, StartOrigin::Operator)
            .filter(|device| params.input_id.as_ref().is_none_or(|id| *id == device.id))?;
        let kind = resolve_input_kind_in_mode(
            resolved.intent,
            &device,
            &resolved.requested,
            resolved.video,
            requested_capture_mode(params.input_mode).ok()?,
        )
        .ok()?;
        Some((device, kind))
    }

    /// The capture device a Start selects: its `input_id`, else the first
    /// discovered one.
    fn selected_capture_device(
        &self,
        params: &StartParams,
        origin: StartOrigin,
    ) -> Option<DiscoveredDevice> {
        let devices = self.start_cameras(origin, None);
        params
            .input_id
            .as_deref()
            .and_then(|id| devices.iter().find(|d| d.id == id))
            .or_else(|| devices.first())
            .cloned()
    }

    /// The resolution `params` encodes when it carries none, for a projection
    /// that swaps its source for the test pattern, which has no default.
    pub(super) fn source_default_resolution(
        &self,
        params: &StartParams,
    ) -> Result<Option<Resolution>, EngineError> {
        let capture = self.selected_capture_device(params, StartOrigin::Operator);
        default_resolution(
            self.platform,
            capture_intent_from_pipeline(&params.pipeline)?,
            capture.as_ref(),
            params.input_mode,
        )
    }

    /// Build a same-codec PASSTHROUGH session: the compressed capture muxed straight
    /// into the program with NO decoder, NO encoder, NO fallbackswitch, and NO
    /// test-pattern fallback leg. The adaptive-bitrate thread is never started (the
    /// bus watch still is — see [`Self::spawn_threads`]); a source failure surfaces
    /// as a typed session error, never a silent pattern switch. Streaming preview is
    /// unavailable here (no encoder to tap) — the preview server reports
    /// `passthrough-active`.
    pub(super) fn build_passthrough_session(
        &self,
        params: &StartParams,
        resolved: &ResolvedEncode,
        source: &SourceSpec,
        (gop_probe_ms, mode): (u64, Option<(u32, u32, f64)>),
        origin: StartOrigin,
    ) -> Result<Session, EngineError> {
        let video = resolved.video;
        // Nothing is encoded here: report the mode the GOP probe measured the camera
        // sending, which an unset size leaves to the camera.
        let (encode_resolution, encode_framerate) = mode.map_or_else(
            || resolved_encode_wire(&resolved.requested),
            |(width, height, fps)| (format!("{width}x{height}"), fps),
        );
        let encode_codec = video_codec_label(video).to_string();
        let input_token = capture_input_codec_token(&source.kind);
        let mut spec = graph::build_passthrough(source).ok_or_else(|| {
            EngineError::Internal(format!(
                "passthrough graph builder rejected {} (not a compressed capture)",
                source.kind.tag()
            ))
        })?;
        let camera = resolved.probed.get().ok_or_else(|| {
            EngineError::Internal("passthrough camera was never probed".to_string())
        })?;
        name_passthrough_source_elements(&mut spec, &camera.id);
        let realized = RealizedGraph::realize(&spec)
            .map_err(|e| map_graph_error(e, resolved.profile, video))?;
        let pipeline = realized.pipeline().clone();
        let appsink = realized
            .program_sink()
            .ok_or_else(|| {
                EngineError::Internal("passthrough graph has no program sink".to_string())
            })?
            .element()
            .clone();
        drop(realized);

        // The single passthrough source IS the (only) leg; its id is the applied
        // device id, so `active_encode.active_input` and `list-devices` agree.
        let transport = self.make_transport_unconnected()?;
        let transport_cfg = self.transport_config(params);
        let liveness = Arc::new(FrameLiveness::new(DEFAULT_STALL_MS, self.now_ms()));
        let reconnect_request = Arc::new(AtomicBool::new(false));
        let spool = self.build_spool()?;
        let egress = EgressHandles::for_start(params);
        let produced = Arc::new(AtomicU64::new(0));
        attach_appsink(
            &appsink,
            Arc::clone(&egress.ring),
            Arc::clone(&produced),
            self.origin,
        )?;

        // No preview leg is spliced (there is no encoder to tap): mark the shared
        // preview director so the WS server reports `passthrough-active`.
        self.preview_leg.enter_passthrough();

        // The passthrough graph muxes parse-only video + encoded audio together;
        // the selected ALSA/silence branch feeds the same program `mpegtsmux`, so
        // audio survives a same-codec passthrough exactly as it does a transcode.
        let mux = pipeline.by_name("mux").ok_or_else(|| {
            EngineError::Internal("passthrough graph has no program mux".to_string())
        })?;
        for video in mux.sink_pads().iter().filter_map(|pad| pad.peer()) {
            super::capture_eos::contain_camera(&video);
        }
        let audio = self.attach_program_audio(&pipeline, &mux, params, resolved, origin)?;

        Ok(Session {
            failover_rate_policy: params.failover_rate_policy.unwrap_or_default(),
            automatic_failover: None,
            allocation_router: None,
            pipeline,
            program_sink: appsink,
            mode: SessionMode::Passthrough,
            switch: None,
            composition: None,
            native: Default::default(),
            encoder: None,
            encoder_health: None,
            retime: None,
            duplicated_advanced: false,
            capture_suspension: None,
            bitrate_unit: BitrateUnit::BitsPerSecond,
            bitrate_property: "bitrate",
            legs: Vec::new(),
            passthrough_camera: Some(Box::new(camera.clone())),
            capture_targets: std::collections::BTreeMap::new(),
            transport,
            transport_cfg,
            reconnect: ReconnectEpisode::default(),
            reconnect_watchdog: Default::default(),
            reconnect_request,
            egress,
            egress_thread: None,
            switch_engine: SwitchEngine::new(SwitchPolicy::default()),
            metrics: Arc::new(Mutex::new(SwitchMetrics::default())),
            liveness,
            produced,
            origin: self.origin,
            audio: audio.legacy,
            audio_mix: audio.mix,
            mic_release: audio.mic_release,
            launch: audio.launch,
            audio_delay_ms: Arc::new(Mutex::new(initial_audio_delay_ms(params.audio.as_ref()))),
            audio_stop: Arc::new(AtomicBool::new(false)),
            audio_thread: None,
            input_codec: Arc::new(Mutex::new(input_token)),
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
            active: camera.id.clone(),
            active_profile: params.pipeline.clone(),
            encode_codec,
            encode_resolution,
            encode_framerate,
            encode_decoder: None,
            spool,
            draining: false,
            drain_first_packet: false,
            gop_probe_outcome: "eligible",
            transcode_reason: None,
            gop_probe_ms: Some(gop_probe_ms),
            degraded_inputs: Vec::new(),
            rebind: None,
            standby_since: None,
            standby_saved_bounds: None,
            // A passthrough graph re-encodes nothing, so it splices no preview leg
            // at all — the resolution is the inert software default.
            preview_encode: self.preview_encode_resolution(),
            pixel_audit: None,
        })
    }
}
