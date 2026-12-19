//! On-demand H.264 preview leg (Task 27, ADR-0002 §5).
//!
//! A preview tee leg taps the raw program video, downscales it to 640×360, and
//! re-encodes it into Annex-B H.264 access units delivered over a WebSocket to a
//! browser `VideoDecoder` (WebCodecs), with a fragmented-MP4 fallback for MSE. A
//! `level` element on the audio leg emits per-channel RMS/peak telemetry. The leg
//! is a separate encode — never a transcode of the program — and idles at zero
//! cost until a session connects.
//!
//! Layout:
//!   * [`framing`] — Annex-B/avcC codec config + the AU binary wire format (pure).
//!   * [`levels`] — RMS/peak dBFS + a ≤10 Hz throttle (pure; gst adapter gated).
//!   * [`audio_lease`] — the always-on meter's unwired ALSA lease design oracle
//!     (pure; ADR-0007).
//!   * [`meter_types`] — the meter's device seam + value types (pure).
//!   * [`audio_meter`] — the host wiring lease/source routing to a real sidecar
//!     effect, the ≤10 Hz throttle, and meter events.
//!   * [`meter_sidecar`] — the backend-specific idle capture→`level→fakesink`
//!     sidecar pipeline (pure spec + gst-gated live open/close/poll).
//!   * [`session`] — on-demand session registry + shared-leg state (pure).
//!   * [`server`] — the WebSocket media server (tokio).
//!   * [`leg`] — the `GraphSpec` splice (pure) + live activation control (gst).

pub mod audio_lease;
pub mod audio_meter;
mod config_cache;
pub mod framing;
pub mod idle;
pub mod leg;
pub mod leg_control;
pub mod levels;
pub mod meter_emit;
pub mod meter_sidecar;
mod meter_streaming;
pub mod meter_types;
pub mod mpp_tap;
pub mod server;
pub mod session;
pub mod teardown;
pub mod webrtc;

pub use audio_lease::{
    AudioLeaseMachine, LeaseAction, LeaseError, LeaseInput, LeaseState, MeterSource, StartFailure,
};
pub use audio_meter::{
    AudioMeterHost, HandoffResult, MeterObservation, MeterOwner, MeterSidecar, UnavailableReason,
};
pub use framing::{mse_mime_from_init, AccessUnit, CodecConfig, Fmp4Segmenter, Fmp4Unit};
pub use idle::{build_idle_preview_spec, mse_muxer_spec, IdlePreviewSpec};
pub use leg::{
    splice_preview, PreviewEncode, PreviewLegSpec, PREVIEW_BITRATE_BPS, PREVIEW_HEIGHT,
    PREVIEW_WIDTH,
};
pub use leg_control::{LegControl, NoopLeg, PreviewActivation, PreviewSourceFailure};
pub use levels::{AudioLevel, LevelThrottle};
pub use meter_sidecar::{
    build_meter_sidecar_spec, build_meter_sidecar_spec_with_backend,
    build_pinned_meter_sidecar_spec,
};
pub use meter_streaming::ProgramWatchdog;
pub use mpp_tap::{MPP_ENCODERS, MPP_TAP_FORMAT};
pub use server::{preview_bind_port, PreviewEvent, PreviewServer};
pub use session::{LegState, PreviewTier, SessionId, SessionRegistry};
pub use teardown::PreviewTimings;
pub use webrtc::{
    IceCandidate, PreviewFailureReason, RemoteSessionError, RemoteSessionEvent,
    RemoteSessionManager, SignalingAction, SignalingError, SignalingInput, SignalingMachine,
    SignalingState, StunConfig, DEFAULT_MAX_REMOTE_SESSIONS, ICE_FAILURE_TIMEOUT_MS,
};

#[cfg(feature = "gst")]
pub use idle::{IdleMseMuxer, IdlePreviewPipeline, PlayOutcome};

#[cfg(feature = "gst")]
pub use leg::PreviewLeg;

#[cfg(feature = "gst")]
pub use meter_sidecar::{end_open_sources, MeterSidecarPipeline};

#[cfg(feature = "webrtc")]
pub use webrtc::{
    IceConnState, OfferFailure, WebrtcConsumer, WebrtcConsumerError, QUARANTINE_LIMIT,
    WEBRTC_ELEMENT_NAMES,
};
