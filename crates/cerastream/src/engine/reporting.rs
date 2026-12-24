//! What a live [`Session`] tells the outside world about itself: the resolved
//! `active_encode` block every session-bearing `Status` carries, and the sample
//! the config-change outcome gate reads.
//!
//! Split out of the engine facade so both readers of session state sit together
//! and the facade stays inside its pure-LOC ceiling. No behaviour change.

use std::sync::atomic::Ordering;

use gstreamer as gst;
use gstreamer::prelude::*;

use cerastream_core::graph::properties::CheckedPropertyExt;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::{ActiveEncode, PreviewEncoderRealized};

use super::change_policy::GateSample;
use super::encode::property_error;
use super::encoder_health::{EncoderHealth, EncoderRestartDelta};
use super::{Session, SessionMode};

impl Session {
    pub(crate) fn leg_pad(&self, id: &str) -> Option<&gst::Pad> {
        self.legs.iter().find(|l| l.id == id).map(|l| &l.sink_pad)
    }

    /// Re-apply the session's active leg to the video switch's `active-pad`.
    ///
    /// `fallbackswitch` resets its active sink pad to the FIRST sink pad on the
    /// `Ready -> Paused` transition, discarding an `active-pad` written while the
    /// element was still NULL/READY. The caller invokes this once the pipeline is
    /// PLAYING so the start-time selection actually drives the switch.
    ///
    /// # Errors
    /// Returns [`EngineError::Internal`] when the element refuses the write. The
    /// write is CHECKED rather than bare (PR #187) because a bare `set_property`
    /// PANICS on a refusal, inside the start path; the caller fails the start
    /// closed, matching `build.rs`'s handling of this property on this element.
    pub(crate) fn reassert_active_pad(&self) -> Result<(), EngineError> {
        let (Some(switch), Some(pad)) = (self.switch.as_ref(), self.leg_pad(&self.active)) else {
            return Ok(());
        };
        switch
            .set_property_checked("active-pad", pad)
            .map_err(property_error)
    }

    /// Whether this session is a same-codec passthrough graph (no encoder/switch).
    pub(crate) fn is_passthrough(&self) -> bool {
        self.mode == SessionMode::Passthrough
    }

    /// The session's RESOLVED runtime encode state for `active_encode` reporting:
    /// the realized codec/resolution/framerate (never the requested params), the
    /// current `active` input, and the transcode decoder when present. Every
    /// session-bearing `Status` carries this (the engine is the reporter of record).
    pub(crate) fn active_encode(&self) -> ActiveEncode {
        // Whatever the last `observe_encoder_health()` read — never a fresh
        // GObject read, because this is built on several paths that already hold
        // the engine mutex, and a counter that is one heartbeat stale is a
        // faithful report of a value that changes a handful of times a year.
        let health = self.encoder_health.as_ref().map(EncoderHealth::latest);
        let route_reason = match self.mode {
            SessionMode::Composition => Some("composition"),
            SessionMode::Passthrough => Some("passthrough"),
            SessionMode::Transcode => self.transcode_reason,
        };
        ActiveEncode {
            codec: self.encode_codec.clone(),
            resolution: self.encode_resolution.clone(),
            framerate: self.encode_framerate,
            active_input: Some(self.active.clone()),
            switch_targets: Some(self.switch_targets()),
            decoder: self.encode_decoder.clone(),
            input_codec: self.input_codec.lock().clone(),
            passthrough: Some(self.is_passthrough()),
            route_reason: route_reason.map(str::to_owned),
            gop_probe_outcome: Some(self.gop_probe_outcome.to_string()),
            gop_probe_ms: self.gop_probe_ms,
            frames_emitted: Some(self.produced.load(Ordering::Relaxed)),
            pipeline_playing: Some(self.is_producing()),
            encoder_restarts: health.map(|h| h.restarts),
            kernel_faults: health.and_then(|h| h.kernel_faults),
            skip_to_live: Some(self.egress.ring.stats().skip_to_live),
            // `capture_status` (switching sessions) explicitly excludes
            // composition; `composition_capture_status` (todo 11) is its
            // sibling. At most one of the two is ever `Some` for a given
            // session mode.
            capture: self
                .capture_status()
                .or_else(|| self.composition_capture_status())
                .map(|mut status| {
                    status.suspension = self.capture_suspension.clone();
                    status
                }),
        }
    }

    /// Re-read the program encoder's counters and report an increase, for the
    /// caller to log. `None` when nothing rose — or when there is no encoder to
    /// ask, which is the ordinary passthrough/software case, not a failure.
    pub(crate) fn observe_encoder_health(&self) -> Option<EncoderRestartDelta> {
        let health = self.encoder_health.as_ref()?;
        health.observe(self.encoder.as_ref()?)
    }

    pub(crate) fn encoder_health_subject(&self) -> Option<&str> {
        self.encoder_health.as_ref().map(EncoderHealth::factory)
    }

    /// What this session's PREVIEW branch resolved its encoder to, for the
    /// `preview_encoder_realized` status field. Read from the resolution recorded
    /// when THIS session's graph was built — never from
    /// `Engine::preview_encode_resolution()`, which answers for the next session
    /// and would report a mid-stream `reload-config` as if it were already live.
    pub(crate) fn preview_encoder_realized(&self) -> Option<PreviewEncoderRealized> {
        self.preview_encode.realized()
    }

    /// `pipeline_playing` means "this pipeline is PRODUCING", not "its elements
    /// are in the PLAYING state" (ADR-0009 §9.2).
    ///
    /// A `FlowError::Error` pauses the streaming task and posts a bus ERROR but
    /// does NOT change element state, so `current_state()` alone reported `true`
    /// on a functionally dead pipeline while `frames_emitted` silently stopped —
    /// the operator's one "is it alive?" flag lying at exactly the moment it
    /// matters. This keeps the shipped egress-liveness gate; unlike supervision,
    /// it does not treat a progressing reconnect as accepted media.
    fn is_producing(&self) -> bool {
        producing(&self.pipeline, &self.liveness, self.origin)
    }

    /// The gate sample this session currently presents (Todo 9): whether it is
    /// PLAYING, how many frames it has produced, and whether its egress links are
    /// down. Read by the config-change outcome gate and by known-good promotion.
    pub(crate) fn gate_sample(&self) -> GateSample {
        GateSample {
            playing: self.pipeline.current_state() == gst::State::Playing,
            frames: self.produced.load(Ordering::Relaxed),
            egress_frames: self.liveness.count(),
            links_down: self.spool.as_ref().is_some_and(|s| s.is_engaged())
                || self.egress.down.load(Ordering::Relaxed)
                || self.reconnect_request.load(Ordering::Relaxed),
        }
    }
}

/// `pipeline_playing`'s one rule, shared by the session's own report and the
/// authority reader's sample, which holds the graph only weakly.
pub(super) fn producing(
    pipeline: &gst::Pipeline,
    liveness: &cerastream_core::liveness::FrameLiveness,
    origin: std::time::Instant,
) -> bool {
    pipeline.current_state() == gst::State::Playing
        && liveness.advancing_at(origin.elapsed().as_millis() as u64)
}
