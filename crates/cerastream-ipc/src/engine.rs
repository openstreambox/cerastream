//! The engine-facing control seam (ADR-0002).
//!
//! [`EngineControl`] is the trait the IPC server dispatches commands into. It is
//! defined **here**, in the public-contract crate, and implemented by the engine
//! (`cerastream-core`, Task 29) or a bin-side adapter — so `cerastream-ipc` never
//! depends on `cerastream-core`. That keeps the dependency edge pointing
//! core → ipc and lets the IPC layer be unit-tested against a mock with no engine.
//!
//! Each method maps 1:1 onto a v1 request. Subscriptions and the binary preview
//! stream are owned by the server/event bus, not the engine — the engine only
//! *produces* events (published through [`crate::EventBus`]).

use async_trait::async_trait;

use crate::config_change::{AckChangeReceiptResult, ChangeReceipt, ChangeReceiptKey};
use crate::error::EngineError;
use crate::messages::{
    ChangeConfigParams, ChangeConfigResult, GetAudioMixResult, GetCapabilitiesResult,
    ListDevicesParams, ListDevicesResult, PreviewSessionParams, PreviewSessionResult,
    ReloadConfigParams, ReloadConfigResult, RequestKeyframeResult, SetAudioMixParams,
    SetAudioMixResult, SetBitrateParams, SetBitrateResult, SetEdidProfileParams,
    SetEdidProfileResult, SetMeterTargetsParams, SetMeterTargetsResult, StartParams, StartResult,
    StopParams, StopResult, SwitchAudioParams, SwitchAudioResult, SwitchInputParams,
    SwitchInputResult,
};

/// The control surface the IPC server drives. Implementations carry the real
/// engine behaviour; the IPC crate stays dispatch-only (no business logic).
///
/// `EngineError` returned by any method is mapped by the server onto the
/// corresponding Tier-1 RPC error (`error.rpc_code`).
#[async_trait]
pub trait EngineControl: Send + Sync + 'static {
    /// Called once when a server is built around this engine, on the runtime that
    /// will serve it. Engines with background supervision start it here.
    fn serving(self: std::sync::Arc<Self>) {}

    /// Read the ordered authority projection. The default is the bus's cached cut,
    /// which never waits for the engine and carries no encode.
    fn authority_snapshot(&self, bus: &crate::EventBus) -> Option<crate::events::EventEnvelope> {
        bus.cached_snapshot()
    }

    /// Keep a graph-changing dispatch admitted until its independent job exits.
    /// Engines without native lifecycle ownership need no permit.
    fn lifecycle_permit(&self) -> Result<Option<Box<dyn Send>>, EngineError> {
        Ok(None)
    }

    /// The engine has decided to leave and be started again. Every request it then
    /// refuses ends its connection without a reply, as if the engine had already
    /// gone, so the peer connects to the next engine instead of reading a refusal
    /// from this one.
    fn leaving(&self) -> bool {
        false
    }

    async fn prepare_start(
        &self,
        _connection: crate::start_attempt::StartConnection,
    ) -> Result<crate::start_attempt::PrepareStartResult, EngineError> {
        Err(EngineError::NotOwner)
    }

    /// Release unconsumed preparations and signal cancellation of any initial,
    /// uncommitted scoped Start on a closed socket. Committed streams survive.
    /// Called only for a connection that dispatched `prepare-start`, `start` or
    /// `start-verified`: no other connection owns state keyed by it.
    fn start_connection_closed(&self, _connection: crate::start_attempt::StartConnection) {}

    /// Every connection's close, whatever it dispatched. It runs on that
    /// connection's worker as the connection ends, so it must not block.
    fn connection_closed(&self) {}

    async fn start_attempt(
        &self,
        _params: StartParams,
        _id: crate::start_attempt::StartAttemptId,
        _connection: crate::start_attempt::StartConnection,
    ) -> Result<StartResult, EngineError> {
        Err(EngineError::NotOwner)
    }

    async fn cancel_start(
        &self,
        _params: crate::start_attempt::CancelStart,
    ) -> Result<crate::start_attempt::CancelStart, EngineError> {
        Err(EngineError::NotOwner)
    }

    /// Change a running mix's gain, mute and delay; refused until mixing is supported.
    async fn set_audio_mix(
        &self,
        _params: SetAudioMixParams,
    ) -> Result<SetAudioMixResult, EngineError> {
        Err(EngineError::ParamsInvalid(
            "audio-mix-inactive: no audio mix is active".to_string(),
        ))
    }

    /// Replace the idle per-input meter targets. Gate on `audio-idle-input-meters` in the
    /// running engine's features (and the `hello` schema version), not on the error code:
    /// an engine older than schema 0.27.0 has no such method and answers
    /// `cerastream.protocol.method_not_found`; one at schema 0.27.0 or later without the
    /// token answers `cerastream.internal` (not supported).
    async fn set_meter_targets(
        &self,
        _params: SetMeterTargetsParams,
    ) -> Result<SetMeterTargetsResult, EngineError> {
        Err(EngineError::Internal(
            "set-meter-targets is not supported by this engine".to_string(),
        ))
    }

    /// Read the running mix session. Gate on `audio-mix-source-follow` in the running
    /// engine's features (and the `hello` schema version), not on the error code: an
    /// engine older than schema 0.27.0 has no such method and answers
    /// `cerastream.protocol.method_not_found`; one at schema 0.27.0 or later without the
    /// token answers `cerastream.internal` (not supported), never `audio-mix-inactive`;
    /// one that advertises it answers `audio-mix-inactive` (`cerastream.params.invalid`)
    /// when no mix runs.
    async fn get_audio_mix(&self) -> Result<GetAudioMixResult, EngineError> {
        Err(EngineError::Internal(
            "get-audio-mix is not supported by this engine".to_string(),
        ))
    }

    /// Read-only observation of the local routes a prospective Start would use.
    async fn check_mic_routes(
        &self,
        _params: crate::mic_routes::CheckMicRoutesParams,
    ) -> Result<crate::mic_routes::CheckMicRoutesResult, EngineError> {
        Ok(crate::mic_routes::CheckMicRoutesResult::Unavailable)
    }

    /// Refuse guarded Start on engines that cannot bind proof to the real open.
    async fn start_verified_attempt(
        &self,
        _params: StartParams,
        _id: crate::start_attempt::StartAttemptId,
        _connection: crate::start_attempt::StartConnection,
        _proofs: Vec<String>,
    ) -> Result<StartResult, EngineError> {
        Err(EngineError::ParamsInvalid(
            "mic-route-proof-unavailable".into(),
        ))
    }

    /// Start the streaming pipeline (encode → bond → SRT).
    async fn start(&self, params: StartParams) -> Result<StartResult, EngineError>;

    /// Stop the streaming pipeline. Idempotent (stopping while idle succeeds).
    async fn stop(&self, params: Option<StopParams>) -> Result<StopResult, EngineError>;

    /// Hot-reload engine config (replaces `SIGHUP`); returns the applied values.
    async fn reload_config(
        &self,
        params: ReloadConfigParams,
    ) -> Result<ReloadConfigResult, EngineError>;

    /// Hot-adjust max bitrate while streaming; returns the post-clamp applied value.
    async fn set_bitrate(&self, params: SetBitrateParams) -> Result<SetBitrateResult, EngineError>;

    /// Ask the running encoder to emit a keyframe with fresh codec headers.
    async fn request_keyframe(&self) -> Result<RequestKeyframeResult, EngineError> {
        Err(EngineError::Internal(
            "request-keyframe is not supported by this engine".to_string(),
        ))
    }

    /// Write, verify and persist the HDMI-RX EDID profile transactionally.
    ///
    /// Refuses while any capture leg is live: rewriting the EDID retrains the
    /// link, so it is a teardown of whatever is currently being captured.
    async fn set_edid_profile(
        &self,
        params: SetEdidProfileParams,
    ) -> Result<SetEdidProfileResult, EngineError> {
        let _ = params;
        Err(EngineError::Internal(
            "hdmirx.setEdidProfile is not supported by this engine".to_string(),
        ))
    }

    /// Switch the active capture source (manual) or hand selection to failover (auto).
    async fn switch_input(
        &self,
        params: SwitchInputParams,
    ) -> Result<SwitchInputResult, EngineError>;

    /// List built, switchable legs of the current session, never idle capabilities.
    async fn list_switch_targets(
        &self,
    ) -> Result<crate::session_switch::ListSwitchTargetsResult, EngineError> {
        Err(EngineError::Internal(
            "list-switch-targets is not supported by this engine".to_string(),
        ))
    }

    /// Switch the active audio source by driving the live audio `fallbackswitch`
    /// `active-pad` (the Task-17 `AudioSwitchGraph`). An unknown audio id returns
    /// [`EngineError::AudioDeviceNotFound`], never the video `DeviceNotFound`.
    async fn switch_audio(
        &self,
        params: SwitchAudioParams,
    ) -> Result<SwitchAudioResult, EngineError>;

    /// Enumerate capture devices (`GstDeviceMonitor`, de-duped by device path).
    async fn list_devices(
        &self,
        params: Option<ListDevicesParams>,
    ) -> Result<ListDevicesResult, EngineError>;

    /// Control a local preview session (WebCodecs binary tier / WebRTC signaling).
    async fn preview_session(
        &self,
        params: PreviewSessionParams,
    ) -> Result<PreviewSessionResult, EngineError>;

    /// Report the static capability contract (Tier-1 platform, Tier-3 encoder, supported sources).
    async fn get_capabilities(&self) -> Result<GetCapabilitiesResult, EngineError>;

    /// Apply a live config change (resolution/framerate/codec/pipeline/input) as
    /// ONE transaction: the live session is replaced under the same lifecycle
    /// serialization `start`/`stop` use, and the new config is committed only
    /// after it proves it is actually producing frames. A failure restores the
    /// last known-good config exactly once.
    ///
    /// `Ok` for every phase the transaction reached — including
    /// `rollback_failed`, an honest terminal outcome. `Err` means the transaction
    /// never started (not streaming / busy / invalid params).
    ///
    /// Additive (Todo 9) with a default that reports the capability is absent, so
    /// a legacy or mock engine opts out without a breaking trait change.
    async fn change_config(
        &self,
        params: ChangeConfigParams,
    ) -> Result<ChangeConfigResult, EngineError> {
        let _ = params;
        Err(EngineError::Internal(
            "change-config is not supported by this engine".to_string(),
        ))
    }

    /// Read one kept Apply terminal by its exact key (`change-receipt`), while
    /// Idle or on a later stream. Read-only: it waits for no change, Stop or
    /// lifecycle. Gate on the running engine's `change-receipt` token: an older
    /// engine answers `cerastream.protocol.method_not_found`, one without the
    /// token `cerastream.internal` (not supported).
    async fn get_change_receipt(
        &self,
        key: ChangeReceiptKey,
    ) -> Result<ChangeReceipt, EngineError> {
        let _ = key;
        Err(EngineError::Internal(
            "get-change-receipt is not supported by this engine".to_string(),
        ))
    }

    /// Retire one settled receipt once its consumer has persisted the outcome.
    /// Cleanup only: idempotent, and never part of a Stop.
    async fn ack_change_receipt(
        &self,
        key: ChangeReceiptKey,
    ) -> Result<AckChangeReceiptResult, EngineError> {
        let _ = key;
        Err(EngineError::Internal(
            "ack-change-receipt is not supported by this engine".to_string(),
        ))
    }

    /// The current always-on audio-meter snapshot (ADR-0007 §8), for hydrating a
    /// late `audio-level` subscriber: the last known level, or an `unavailable`
    /// event when no owner is live. Additive (Todo 21) with a `None` default so a
    /// legacy/mock engine that never produces meter events opts out — the server
    /// then simply sends no hydration frame.
    async fn audio_meter_snapshot(&self) -> Option<crate::events::Event> {
        None
    }
}
