//! Stream start/stop lifecycle extracted from the session concern (E5, no
//! behavior change).
//!
//! Owns the `start`/`stop` bodies the facade's trait methods delegate to, plus
//! the per-session control-thread spawn. As a child module it reaches the
//! engine's private session state and the sibling concern helpers directly.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use gstreamer as gst;
use gstreamer::prelude::*;

use cerastream_bitrate::BalancerRunner;
use cerastream_core::graph::VideoCodec;
use cerastream_hal::{platform::Slot, Codec};
use cerastream_ipc::error::{CaptureCause, EngineError};
use cerastream_ipc::events::Event;
use cerastream_ipc::messages::{
    BalancerAlgorithm, StartParams, StartResult, StopResult, StreamState,
};
use cerastream_ipc::start_attempt::{StartAttemptId, StartConnection};

use super::audio::audio_actuator_loop;
use super::audio_meter::mode::meter_mode_for;
use super::authority::CutIn;
use super::capture_rebind::bus_error::CaptureErrorRouter;
use super::capture_resilience::StartOrigin;
use super::capture_resilience::{capture_degraded_notice, capture_degraded_selected_notice};
use super::cut_burst::EncoderRequest;
use super::egress::{egress_loop, EgressWorker};
use super::encode::{codec_str, streaming_status};
use super::hardware::{platform_profile, resolve_video_codec};
use super::mic_routes::BoundAudio;
use super::pipeline::{bitrate_config, bitrate_loop, bus_loop, LinkShape};
use super::preview_leg::CaptureLeaseError;
use super::start_attempt::AttemptOwner;

use super::{reconnect_reject_reason, Engine, Inner, Session};

mod failed_launch;
mod projection;
mod stream_exit;

pub(super) use projection::{LiveProof, Proofs, Step};
pub(super) use stream_exit::RetireFor;

pub(super) fn preview_lease_error(error: CaptureLeaseError) -> EngineError {
    match error {
        CaptureLeaseError::PreviewEncoderBusy => EngineError::ParamsInvalid(
            "preview-encoder-busy: idle preview did not release the hardware encoder \
             within the bounded stream-start handoff"
                .to_string(),
        ),
    }
}

/// The receiver did not answer, or refused in a way the reconnect policy retries.
/// A local error (negative) is a fault of the attempt itself.
fn receiver_is_away(err: &cerastream_transport::TransportError) -> bool {
    let reason = reconnect_reject_reason(err);
    reason > 0 && !cerastream_transport::reconnect::reason_is_permanent(reason)
}

fn record_operator_start(inner: &mut Inner, params: &StartParams) {
    inner.intent.on_operator_start(params.clone());
    inner.failover_rate_policy = params.failover_rate_policy.unwrap_or_default();
    inner.rate_adapt_dwell = None;
    inner.rate_adapt_projection = None;
    inner.rate_adapt_origin = None;
    inner.rate_adapt_restore_pending = false;
    inner.rate_adapt_attempts = 0;
    inner.rate_adapt_last_failure = None;
}

impl Inner {
    pub(super) fn start_fenced(&self) -> bool {
        self.session.is_some() || self.retiring.is_some() || self.state != StreamState::Idle
    }

    /// S1: a fresh Start needs no graph, fence or identity: a current identity
    /// always fences it, a retained one fences it through its slot, and a pending
    /// end is finished first by every admission.
    pub(super) fn check_vacant(&self) -> Result<(), EngineError> {
        if self.start_fenced()
            || self.current_record().is_some()
            || self.stop_ledger.pending.is_some()
        {
            return Err(EngineError::AlreadyStreaming);
        }
        Ok(())
    }
}

/// What a launch owns and which Stop cuts into it, fixed when it is claimed and
/// carried to `launch_graph`. A fresh Start owns the identity it creates and
/// ends it on failure; a transaction's rebuild (an Apply's or a capture
/// recovery's) re-uses the transaction's identity, never creates one, and
/// leaves its end to the transaction (rollback, terminal Idle or the cut-in).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Launch {
    Fresh,
    Apply,
    Recovery,
}

impl Launch {
    pub(super) fn owns_identity(self) -> bool {
        self == Self::Fresh
    }

    pub(super) fn cut_in(self) -> CutIn {
        match self {
            Self::Fresh => CutIn::Launch,
            Self::Apply => CutIn::Apply,
            Self::Recovery => CutIn::Camera,
        }
    }
}

fn start_degradation_reason(cause: Option<CaptureCause>) -> &'static str {
    match cause {
        Some(CaptureCause::UnsupportedFormat) => "unsupported-format at start",
        Some(CaptureCause::InterlacedUnsupported) => "interlaced-unsupported at start",
        Some(CaptureCause::SourceChanged) => "source-changed at start",
        Some(CaptureCause::NegotiationFailed) => "negotiation_failed at start",
        Some(CaptureCause::NoSignal) | None => "no signal at start",
        Some(CaptureCause::DeviceBusy) => "device_busy at start",
        Some(CaptureCause::NoSiliconConverter) => "no_silicon_converter at start",
        Some(CaptureCause::DecoderUnavailable) => "decoder-unavailable at start",
        Some(CaptureCause::SoftwarePixelPathRejected) => "software-pixel-path-rejected at start",
        Some(CaptureCause::CompositionUnsupported) => "composition-unsupported at start",
        Some(CaptureCause::SecondaryUnavailable) => "secondary-unavailable at start",
    }
}

async fn play_graph(
    pipeline: gst::Pipeline,
    verified: Option<Arc<super::mic_routes::CaptureRelease>>,
    cancel: Option<Arc<cerastream_transport::ReconnectCancel>>,
) -> Result<(), EngineError> {
    tokio::task::spawn_blocking(move || {
        let Some(verified) = verified else {
            return super::play_state::start(
                &pipeline,
                gst::ClockTime::from_seconds(5),
                cancel.as_deref(),
            );
        };
        verified.retain(&pipeline);
        verified
            .transition(&pipeline, Duration::from_secs(5), move |pipeline| {
                let pipeline = pipeline.downcast_ref::<gst::Pipeline>().ok_or_else(|| {
                    EngineError::Internal("verified program is not a pipeline".into())
                })?;
                super::play_state::start(
                    pipeline,
                    gst::ClockTime::from_seconds(5),
                    cancel.as_deref(),
                )
            })
            .unwrap_or_else(|| Err(super::mic_routes::unavailable()))
    })
    .await
    .map_err(|error| EngineError::Internal(format!("play task failed: {error}")))?
}

impl Engine {
    pub(crate) async fn start_impl(&self, params: StartParams) -> Result<StartResult, EngineError> {
        // Serialize against stop()/shutdown() for this whole call so neither the
        // build nor the offloaded connect/play can interleave with a teardown
        // (C2/C4). Held until start returns; legal across the spawn_blocking awaits
        // below because it is a tokio (not std) guard.
        let _lifecycle = self.lifecycle.lock().await;
        self.lifecycle_jobs.check_open()?;
        {
            let mut inner = self.inner.lock();
            if inner.session.is_none()
                && inner.retiring.is_none()
                && inner.state == StreamState::Idle
            {
                record_operator_start(&mut inner, &params);
            }
        }
        self.validate_start_config(&params, StartOrigin::Operator, None)?;
        self.lifecycle_jobs
            .while_open(|| self.claim_start(&params, StartOrigin::Operator, Launch::Fresh))?;
        self.launch_graph(params, StartOrigin::Operator, None, None, Launch::Fresh)
            .await
    }

    pub(super) async fn start_attempt_impl(
        &self,
        params: StartParams,
        id: StartAttemptId,
        connection: StartConnection,
        proofs: Option<Vec<String>>,
    ) -> Result<StartResult, EngineError> {
        self.inner.lock().reservations.check(&id, connection)?;
        let _lifecycle = self.lifecycle.lock().await;
        self.lifecycle_jobs.check_open()?;
        self.inner.lock().reservations.check(&id, connection)?;
        #[cfg(test)]
        {
            let barrier = self.start_validation_barrier.lock().take();
            if let Some((entered, resume)) = barrier {
                entered.send(()).expect("validation observer");
                resume.await.expect("resume validation");
            }
        }
        let binding = match proofs {
            Some(proofs) => self.bind_mic_start(&params, proofs).await,
            None => Ok(None),
        };
        // Report validation errors before checking ownership again at claim.
        let binding = match binding.and_then(|binding| {
            self.validate_start_config(&params, StartOrigin::Operator, binding.as_deref())?;
            self.validate_start_encoder(&params)?;
            Ok(binding)
        }) {
            Ok(binding) => binding,
            Err(error) => {
                self.inner.lock().reservations.consume(&id);
                return Err(error);
            }
        };
        let owner = self.lifecycle_jobs.while_open(|| {
            let mut inner = self.inner.lock();
            inner.reservations.check(&id, connection)?;
            inner.reservations.consume(&id);
            self.admit_locked(&mut inner)?;
            let owner = AttemptOwner::new(id, connection);
            inner.attempt_owner = Some(Arc::clone(&owner));
            *self.known_good.lock() = Default::default();
            inner.last_release_deadline = None;
            self.preview_leg.capture_geometry().forget_undo();
            // A new identity clears the previous stream's end.
            inner.last_end = None;
            self.project(&mut inner, StreamState::Starting, Step::Path(CutIn::Launch));
            self.publish_lifecycle(
                &inner,
                Event::status(StreamState::Starting, false, None).with_attempt(inner.attempt_id()),
            );
            Ok(owner)
        })?;
        self.launch_graph(
            params,
            StartOrigin::Operator,
            Some(owner),
            binding,
            Launch::Fresh,
        )
        .await
    }

    /// The `start` body, with the caller ALREADY holding `lifecycle`. Split out so
    /// the config-change transaction can rebuild a session through the same proven
    /// path (device handoff → connect → PLAYING → threads) without re-entering the
    /// mutex it is itself holding. Behaviour is byte-identical to the old inline body.
    pub(super) async fn start_locked(
        &self,
        params: StartParams,
        origin: StartOrigin,
        binding: Option<Arc<BoundAudio>>,
    ) -> Result<StartResult, EngineError> {
        self.validate_start_config(&params, origin, binding.as_deref())?;
        let launch = if origin == StartOrigin::Operator {
            Launch::Apply
        } else {
            Launch::Recovery
        };
        self.claim_start(&params, origin, launch)?;
        self.launch_graph(params, origin, None, binding, launch)
            .await
    }

    /// Every admission (scoped, legacy, rebuild) first finishes an unwound end
    /// publication, then checks vacancy, in the caller's `inner` section.
    fn admit_locked(&self, inner: &mut Inner) -> Result<(), EngineError> {
        self.publish_end(inner);
        inner.check_vacant()
    }

    /// A fresh operator Start creates a legacy identity. A transaction's rebuild
    /// never does: it re-uses the transaction's own identity and is refused once
    /// that has ended or a Stop cuts into it, so no Stop's stream restarts under
    /// a new identity and no Starting follows a Stop's Stopping.
    fn claim_start(
        &self,
        params: &StartParams,
        origin: StartOrigin,
        launch: Launch,
    ) -> Result<(), EngineError> {
        let mut inner = self.inner.lock();
        if launch.owns_identity() {
            self.admit_locked(&mut inner)?;
        } else {
            self.publish_end(&mut inner);
            // A Stop that cuts into the rebuild decides first, whatever the
            // change's projection reads.
            if inner.stop_cuts_in(launch.cut_in()) {
                return Err(EngineError::StartCancelled);
            }
            if inner.start_fenced() {
                return Err(EngineError::AlreadyStreaming);
            }
            // An Apply whose identity has ended goes terminal; recovery's
            // Internal rebuilds never created an identity at base either.
            if launch == Launch::Apply && inner.current_record().is_none() {
                return Err(EngineError::StartCancelled);
            }
        }
        self.validate_start_encoder(params)?;
        if launch.owns_identity() {
            inner.legacy_stream = Some(super::start_attempt::LegacyStream::new()?);
            *self.known_good.lock() = Default::default();
            inner.last_release_deadline = None;
            self.preview_leg.capture_geometry().forget_undo();
            inner.last_end = None;
        }
        self.project(
            &mut inner,
            StreamState::Starting,
            Step::Path(launch.cut_in()),
        );
        if origin == StartOrigin::Operator {
            self.publish_lifecycle(
                &inner,
                Event::status(StreamState::Starting, false, None).with_attempt(inner.attempt_id()),
            );
        }
        Ok(())
    }

    fn validate_start_config(
        &self,
        params: &StartParams,
        origin: StartOrigin,
        binding: Option<&BoundAudio>,
    ) -> Result<(), EngineError> {
        let is_network = super::capture::capture_intent_from_pipeline(&params.pipeline)
            .is_ok_and(|intent| super::capture::network_leg(intent).is_some());
        super::audio_mix::validate(params.audio.as_ref(), is_network)?;
        super::audio_mix::validate_devices(
            params.audio.as_ref(),
            &self.device_registry_guard(),
            origin,
            &|key| {
                binding.map_or_else(
                    || super::audio::can_reprobe(key),
                    |routes| routes.contains(key),
                )
            },
        )?;
        if let Some(composition) = &params.composition {
            super::composition::validate_geometry_support(composition)?;
        }
        Ok(())
    }

    fn validate_start_encoder(&self, params: &StartParams) -> Result<(), EngineError> {
        let codec = match resolve_video_codec(params.codec, platform_profile(self.platform))? {
            VideoCodec::H264 | VideoCodec::X264 => Codec::H264,
            VideoCodec::H265 => Codec::H265,
        };
        self.plan.provider(Slot::Encode(codec)).map_err(|_| {
            EngineError::ParamsInvalid(format!(
                "codec-unsupported: codec '{}' is not available on platform '{}'",
                codec_str(codec),
                self.platform.as_str()
            ))
        })?;
        Ok(())
    }

    /// Awaited straight through: never wrap it in a `timeout`, `select!` or abort.
    async fn launch_graph(
        &self,
        params: StartParams,
        origin: StartOrigin,
        initial: Option<Arc<AttemptOwner>>,
        binding: Option<Arc<BoundAudio>>,
        launch: Launch,
    ) -> Result<StartResult, EngineError> {
        let attempt_id = self.inner.lock().attempt_id();
        let rebuilding = !launch.owns_identity();
        #[cfg(test)]
        self.runner.seams.before_admission().await;
        let cancel = Some(self.claim_graph_admission(launch.cut_in())?);
        let cancelled = || {
            initial
                .as_ref()
                .is_some_and(|owner| owner.cancelled.load(Ordering::Acquire))
                || cancel.as_ref().is_some_and(|token| token.check().is_err())
        };
        let algo = params.bitrate.balancer;
        if cancelled() {
            return Err(self.fail_launch(EngineError::StartCancelled, None, launch));
        }
        // Release the capture device from any idle-preview pipeline BEFORE the
        // program graph opens it (Todo 58 device handoff). A bounded NULL join: if
        // the idle pipeline does not release the device in time we fail the start
        // closed rather than racing into a probable V4L2 EBUSY (Todo 10 items 2+6).
        // Symmetric with the leave_session on stop/shutdown/failure.
        if let Err(error) = self.preview_leg.enter_session() {
            return Err(self.fail_launch(preview_lease_error(error), None, launch));
        }
        if cancelled() {
            return Err(self.fail_launch(EngineError::StartCancelled, None, launch));
        }
        let bound = binding.as_ref().and_then(|plan| plan.backend());
        let audio_backend = match self
            .prepare_audio_backend(params.audio.as_ref(), bound)
            .await
        {
            Ok(backend) => backend,
            Err(error) => return Err(self.fail_launch(error, None, launch)),
        };
        if cancelled() {
            return Err(self.fail_launch(EngineError::StartCancelled, None, launch));
        }
        #[cfg(test)]
        {
            let barrier = self.start_meter_barrier.lock().take();
            if let Some((entered, resume)) = barrier {
                entered.send(()).expect("meter handoff observer");
                resume.await.expect("resume meter handoff");
            }
        }
        if cancelled() {
            return Err(self.fail_launch(EngineError::StartCancelled, None, launch));
        }
        // Before the program opens its cards, every meter capture that cannot share them
        // is released and barred (ADR-0007 §14); a PipeWire capture keeps running beside a
        // PipeWire program (ADR-0010). The meter is told the program's own backend: a
        // `reload-config` may have moved the meter to another since it was fixed above.
        let meter_mode = meter_mode_for(&params);
        if let Err(code) = self.audio_meter_begin_stream(&meter_mode, audio_backend) {
            return Err(self.fail_launch(EngineError::Internal(code.to_string()), None, launch));
        }
        if cancelled() {
            return Err(self.fail_launch(EngineError::StartCancelled, None, launch));
        }
        // Start the graph's budget before video preflight, not at its first
        // audio open. Candidate and rollback each reach this same boundary.
        let capture = binding.as_ref().map(|plan| {
            plan.for_graph(
                std::time::Instant::now() + self.change_deadlines.lock().build(),
                cancel.clone(),
            )
        });
        let release = capture.as_ref().and_then(|plan| plan.capture_owner());
        let build = || {
            self.make_session(
                &params,
                audio_backend,
                origin,
                capture,
                super::audio::AudioSafety {
                    cancel: cancel.clone(),
                    kept: Some(Arc::clone(&self.kept_capture)),
                },
            )
        };
        let result = if rebuilding
            && tokio::runtime::Handle::current().runtime_flavor()
                == tokio::runtime::RuntimeFlavor::MultiThread
        {
            tokio::task::block_in_place(build)
        } else {
            build()
        };
        let mut session = match result {
            Ok(s) => s,
            Err(error) => {
                if let Some(release) = release.or_else(|| {
                    (!self.kept_capture.can_open()).then(|| Arc::clone(&self.kept_capture))
                }) {
                    self.retire_failed_capture(release, launch);
                    return Err(error);
                }
                return Err(self.fail_launch(error, None, launch));
            }
        };
        if let Some(token) = &cancel {
            session.egress.reconnect_cancel = Arc::clone(token);
        }
        if release.as_ref().is_some_and(|owner| !owner.finish_build()) {
            self.retire_failed_start(session, launch);
            return Err(super::mic_routes::unavailable());
        }
        if cancelled() {
            self.retire_failed_start(session, launch);
            return Err(EngineError::StartCancelled);
        }

        // SRT paces at no less than where the bitrate loop's target begins, the
        // ceiling: libsrt's first rate estimate measures what a Start sends first,
        // and a dark HDMI second measured low enough to queue the frames behind
        // it. The loop then moves the floor with the target. Passthrough has no
        // target, so libsrt keeps pacing at its measured rate.
        if session.encoder.is_some() {
            session
                .transport
                .set_input_rate_floor(session.bounds.get().max_kbps);
        }

        // Offload the transport connect off the async worker: the SRT/SRTLA
        // handshake can block for seconds on a flaky link, and every other IPC
        // call (and the watchdog ping) must stay answerable meanwhile. The
        // unconnected transport was made in build_session; we connect it here.
        if let Err(e) = self
            .connect_graph(
                &params,
                Arc::clone(&session.transport),
                cancel.clone().filter(|_| rebuilding),
            )
            .await
        {
            return Err(self.fail_built(e, session, launch).await);
        }
        if cancelled() {
            self.retire_failed_start(session, launch);
            return Err(EngineError::StartCancelled);
        }

        // Offload the PLAYING transition + its up-to-5 s state wait the same way.
        if let Err(e) = play_graph(
            session.pipeline.clone(),
            session.mic_release.clone(),
            cancel.clone(),
        )
        .await
        {
            return Err(self.fail_built(e, session, launch).await);
        }
        if cancelled() {
            self.retire_failed_start(session, launch);
            return Err(EngineError::StartCancelled);
        }
        #[cfg(test)]
        self.runner.seams.after_playing().await;

        // The program is now PLAYING. `fallbackswitch` overwrites its active sink
        // pad with its FIRST sink pad on every `Ready -> Paused` transition, so the
        // `active-pad` the graph was assembled with (written while the element was
        // still NULL/READY) is discarded the moment the pipeline goes to PLAYING.
        // Re-assert the resolved start-time leg here, or a start whose chosen leg is
        // not the first spliced capture device silently streams that first device
        // (an explicit `start.input_id` on the HDMI-RX rendered the USB camera)
        // while status still reports the requested input.
        if let Err(error) = session.reassert_active_pad() {
            return Err(self.fail_built(error, session, launch).await);
        }

        if let Some(audit) = session.pixel_audit.as_ref() {
            if let Err(error) = audit.violation() {
                let error = EngineError::ParamsInvalid(error.to_string());
                return Err(self.fail_built(error, session, launch).await);
            }
        }

        // The program reached PLAYING. ALSA confirms its ownership handoff;
        // PipeWire selects program-tail reporting while its sidecar stays open.
        // Both name the program target so streaming levels are attributed correctly.
        self.audio_meter_set_streaming_device(
            session
                .audio
                .as_ref()
                .map(|branch| branch.lock().device().to_string())
                .or_else(|| {
                    session
                        .audio_mix
                        .as_ref()
                        .and(meter_mode.alsa_device())
                        .map(str::to_string)
                }),
        );
        self.audio_meter_confirm_stream(true);

        // A signal-less leg degraded at start: the stream reached PLAYING on the
        // remaining legs, so surface each dropped input as a non-fatal notice
        // (degraded, not dead) once the streaming status is out.
        let degraded = session.degraded_inputs.clone();
        let degraded_selected = session
            .rebind
            .as_ref()
            .and_then(|c| c.degraded_selected.clone());
        let capture_causes = session
            .rebind
            .as_ref()
            .map(|context| context.capture_causes.clone())
            .unwrap_or_default();
        #[cfg(test)]
        {
            let barrier = self.start_commit_barrier.lock().take();
            if let Some((entered, resume)) = barrier {
                entered.send(()).expect("commit observer");
                resume.await.expect("resume commit");
            }
        }
        let session_id;
        let session_audio;
        {
            let mut inner = self.inner.lock();
            if cancelled() {
                drop(inner);
                self.retire_failed_start(session, launch);
                return Err(EngineError::StartCancelled);
            }
            if initial.is_some() {
                record_operator_start(&mut inner, &params);
                inner.intent.bound_audio.clone_from(&binding);
            }
            if origin == StartOrigin::Internal {
                super::rate_adapt::preserve_intended_route(&inner, &mut session);
            }
            session.failover_rate_policy = inner.failover_rate_policy;
            inner.counter += 1;
            if launch.owns_identity() {
                inner.settled_encode_generation = inner.counter;
            }
            session_id = format!("cs-{}", inner.counter);
            session.session_id = session_id.clone();
            session.launch.seq = inner.counter;
            session_audio = session.audio_report();
            let status = streaming_status(
                Some(session.active.clone()),
                session.active_profile.clone(),
                session.active_encode(),
                session.preview_encoder_realized(),
                session_audio.clone(),
            )
            .with_attempt(attempt_id);
            self.spawn_threads(&mut session, algo);
            inner.assembling = None;
            inner.session = Some(session);
            self.project(
                &mut inner,
                StreamState::Streaming,
                Step::Path(launch.cut_in()),
            );
            inner.current_params = Some(params.clone());
            if let Some(owner) = initial.as_ref() {
                owner.committed.store(true, Ordering::Relaxed);
                owner.mark_committed();
            }
            if let Some(legacy) = inner.legacy_stream.as_mut() {
                legacy.mark_committed();
            }
            inner.rebuild_cancel = None;
            self.publish_lifecycle(&inner, status);
        }
        // The committed params are a CANDIDATE, not yet a rollback target: they
        // become known-good only once the run loop sees this session satisfy the
        // outcome gate (`known_good_tick`).
        if origin == StartOrigin::Operator {
            let input_identity = self.capture_input_identity(&params);
            let mut known_good = self.known_good.lock();
            if let Some(binding) = binding {
                known_good.propose_target(super::change_policy::KnownGoodTarget {
                    params,
                    input_identity,
                    bound_audio: Some(binding),
                });
            } else {
                known_good.propose(params, input_identity);
            }
        }

        for input in &degraded {
            let capture_cause = capture_causes.get(input).copied();
            let why = start_degradation_reason(capture_cause);
            if degraded_selected.as_deref() == Some(input.as_str()) {
                self.publish(capture_degraded_selected_notice(input, why, capture_cause));
            } else {
                self.publish(capture_degraded_notice(input, why, capture_cause));
            }
        }

        Ok(StartResult {
            session_id,
            state: StreamState::Streaming,
            session_audio,
        })
    }

    async fn connect_graph(
        &self,
        params: &StartParams,
        transport: Arc<dyn cerastream_transport::Transport>,
        cancel: Option<Arc<cerastream_transport::ReconnectCancel>>,
    ) -> Result<(), EngineError> {
        let tcfg = self.transport_config(params);
        let rebuilding = cancel.is_some();
        let progress = self.lifecycle.progress();
        progress();
        let connected = tokio::task::spawn_blocking(move || {
            cerastream_transport::progress::reporting(progress, || match cancel.as_deref() {
                Some(cancel) => transport.start_cancellable(&tcfg, cancel),
                None => transport.start(&tcfg),
            })
        })
        .await
        .map_err(|error| EngineError::Internal(format!("connect task failed: {error}")))?;
        match connected {
            // A rebuild keeps the receiver the stream had. That one being away is
            // an outage and no fault of the change: the graph goes on air, and its
            // egress worker reconnects as it does after any other outage.
            Err(error) if rebuilding && receiver_is_away(&error) => {
                cerastream_core::jlog!(
                    Warning,
                    "rebuilt graph goes on air without a connection: {error}"
                );
                Ok(())
            }
            connected => connected
                .map_err(|error| EngineError::Internal(format!("transport connect: {error}"))),
        }
    }
    /// Start the per-session control threads. The BUS watch (error propagation +
    /// EOS handling) always starts; the adaptive-bitrate thread starts ONLY for a
    /// transcode session — a passthrough graph has no encoder to drive, so the loop
    /// would have nothing to adapt and the plan splits the two startups apart.
    #[allow(
        clippy::expect_used,
        reason = "the wire BalancerAlgorithm enum maps exhaustively to supported runner algorithms"
    )]
    pub(crate) fn spawn_threads(&self, session: &mut Session, algo: BalancerAlgorithm) {
        if let Some(encoder) = session.encoder.clone() {
            let cfg = self.cfg.lock().clone();
            let live = session.bounds.get();
            let bitrate_cfg = bitrate_config(&cfg, live.min_kbps, live.max_kbps, algo);
            let link = LinkShape::of(&session.transport_cfg);
            let runner =
                BalancerRunner::new(&bitrate_cfg, None, link.latency_ms, link.packet_bytes)
                    .expect("balancer algorithm is a known kind");

            let transport = Arc::clone(&session.transport);
            let unit = session.bitrate_unit;
            let property = session.bitrate_property;
            let bounds = Arc::clone(&session.bounds);
            let egress = session.egress.clone();
            let bus = self.bus.get().cloned();
            let origin = self.origin;
            let stop = Arc::clone(&session.bitrate_stop);
            let request = EncoderRequest::new(encoder, property, unit, Arc::clone(&bounds), origin);
            session.encoder_request = Some(Arc::clone(&request));
            session.bitrate_thread = Some(thread::spawn(move || {
                bitrate_loop(
                    transport,
                    |step| request.tick(step),
                    || request.target_kbps(),
                    runner,
                    bounds,
                    egress,
                    bus,
                    origin,
                    stop,
                );
            }));
        }

        if let Some(gst_bus) = session.pipeline.bus() {
            let bus = self.bus.get().cloned();
            let levels = self.streaming_levels.clone();
            levels.configure(Some(session));
            // The bus thread's only reach into engine state, and it degrades a leg
            // under the SAME lock the run-loop ticks take — so a bus-error degrade
            // and a hotplug degrade can never double-process one leg.
            let capture_errors = CaptureErrorRouter::new(Arc::clone(&self.inner), gst_bus.clone())
                .with_kept(Arc::clone(&self.kept_capture));
            let stop = Arc::clone(&session.bus_stop);
            session.bus_thread = Some(thread::spawn(move || {
                bus_loop(gst_bus, bus, levels, capture_errors, stop);
            }));
        }

        if let Some(branch) = session.audio.clone() {
            let stop = Arc::clone(&session.audio_stop);
            let registry = self.device_registry();
            session.audio_thread = Some(thread::spawn(move || {
                audio_actuator_loop(branch, registry, stop);
            }));
        }
        if let Some(mix) = session.audio_mix.clone() {
            let stop = Arc::clone(&session.audio_stop);
            let registry = self.device_registry();
            session.audio_thread = Some(thread::spawn(move || {
                super::audio_mix::mix_actuator_loop(mix, registry, stop);
            }));
        }

        // The ONE exclusive egress worker (ADR-0009 §7.2). Everything that touches
        // `transport.send`/`start`/`stop` for this session runs on it — live
        // egress, reconnect, and replay alike — because a single unpaced
        // `srt_send` was measured blocking ~2.0 s and that cannot sit on the
        // thread that pets `WatchdogSec`.
        let worker = EgressWorker {
            transport: Arc::clone(&session.transport),
            spool: session.spool.clone(),
            liveness: Arc::clone(&session.liveness),
            reconnect_request: Arc::clone(&session.reconnect_request),
            handles: session.egress.clone(),
            latency_ms: u32::try_from(LinkShape::of(&session.transport_cfg).latency_ms)
                .unwrap_or_default(),
            payload_size: session.transport_cfg.effective_payload_size(),
            ctx: self.egress_ctx(),
        };
        session.egress_thread = Some(thread::spawn(move || egress_loop(worker)));
    }
}

/// Test seam: Stop signals its lock entry, then reports the saved backend and
/// the live bitrate ceiling it found once it held `inner`, before any change.
#[cfg(test)]
pub(super) struct StopLockWitness {
    pub(super) entering: std::sync::mpsc::Sender<()>,
    pub(super) found: std::sync::mpsc::Sender<(cerastream_core::config::AudioBackend, Option<u32>)>,
}

#[cfg(test)]
impl StopLockWitness {
    fn report(self, engine: &Engine, inner: &Inner) {
        let ceiling = inner.session.as_ref().map(|s| s.bounds.get().max_kbps);
        let backend = engine.cfg.lock().audio.backend;
        self.found.send((backend, ceiling)).expect("stop witness");
    }
}

#[cfg(test)]
impl Engine {
    /// Count one one-shot restore pass.
    fn restore_pass_for_test(&self) {
        self.restore_passes.fetch_add(1, Ordering::SeqCst);
    }

    /// Signal an armed witness that this Stop is about to take `inner`.
    fn stop_lock_entry_for_test(&self) -> Option<StopLockWitness> {
        let witness = self.stop_lock_witness.lock().take()?;
        witness.entering.send(()).expect("stop witness");
        Some(witness)
    }

    /// Publish `frames` lifecycle frames of the current state, as fast as possible.
    pub(crate) fn flood_lifecycle_for_test(&self, frames: usize) {
        let inner = self.inner.lock();
        for _ in 0..frames {
            self.publish_lifecycle(
                &inner,
                Event::status(inner.state, inner.state == StreamState::Streaming, None),
            );
        }
    }
}
