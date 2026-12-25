//! Operator intent, separated from the running projection (Todo 10).
//!
//! Every prior transaction (`start`, `change-config`) conflated two things that
//! this todo pulls apart: what the OPERATOR asked for, and what is actually
//! RUNNING right now. They agree almost all the time — which is exactly why the
//! distinction was invisible until an INTERNAL transition (todo 7's standby leg,
//! and the safe-harbor path this file's sibling `internal_transition.rs` adds)
//! needed to run the session through a temporarily reduced projection without
//! forgetting what the operator actually configured.
//!
//! [`IntentState`] lives on `Inner`:
//!
//! - **Operator transactions** (`start`/`stop`/`change-config`/`switch-input`,
//!   driven from `lifecycle.rs` and `config_change.rs`) write [`Self::intended`]
//!   and always clear [`Self::pending`]/[`Self::suspension`] — an operator action
//!   is a fresh instruction that supersedes whatever an internal transition was
//!   mid-flight on. Only a change applied to a suspended picture in picture
//!   records that suspension again.
//! - **The internal transition executor** (`internal_transition.rs`) writes
//!   [`Self::pending`] (via [`Engine::request_internal_transition`]) and, on a
//!   terminal outcome, [`Self::suspension`] — it NEVER touches [`Self::intended`].
//! - **Acknowledged live writes** update only the applied controls in both
//!   projections and advance their field's write order.
//!
//! [`Self::intended`] is therefore always "what the operator would see running if
//! nothing were suspended", and [`Self::suspension`] (when `Some`) is the honest
//! record of why the RUNNING session currently differs from that.

use cerastream_core::graph::{config_mapping, Resolution};
use cerastream_core::sources::DiscoveredDevice;
use cerastream_ipc::events::{CaptureSuspension, SuspensionKind, TransitionKind};
use cerastream_ipc::messages::StartParams;
use std::sync::Arc;

use super::{mic_routes::BoundAudio, Inner};

impl Inner {
    /// Record a live write in both projections. Call only at the actuator's
    /// commit point, never with fields copied from an RPC's echoed reply.
    pub(super) fn remember_live_params(
        &mut self,
        field: LiveField,
        mut write: impl FnMut(&mut StartParams),
    ) {
        for params in [&mut self.current_params, &mut self.intent.intended]
            .into_iter()
            .flatten()
        {
            write(params);
        }
        self.intent.live_order.note(field);
    }
}

#[derive(Clone, Copy)]
pub(super) enum LiveField {
    Bitrate,
    Audio,
    Policy,
}

#[derive(Debug, Clone, Copy, Default)]
struct LiveOrder {
    bitrate: u64,
    audio: u64,
    policy: u64,
}

impl LiveOrder {
    fn note(&mut self, field: LiveField) {
        let revision = match field {
            LiveField::Bitrate => &mut self.bitrate,
            LiveField::Audio => &mut self.audio,
            LiveField::Policy => &mut self.policy,
        };
        *revision = revision.wrapping_add(1);
    }
}

pub(super) struct LiveSnapshot {
    params: StartParams,
    order: LiveOrder,
}

/// A capture-loss internal transition still queued for execution. Storing a new
/// request OVERWRITES any not-yet-executed prior one — latest-wins, because only
/// the most recent projection reflects the operator's current
/// [`IntentState::intended`] plus the most recent loss/recovery signal.
#[derive(Debug, Clone)]
pub(crate) struct InternalRequest {
    pub(crate) kind: TransitionKind,
    pub(crate) projection: StartParams,
    pub(crate) generation: u64,
    backup_recovery: bool,
    pub(super) restore_input_id: Option<String>,
}

impl InternalRequest {
    pub(super) fn is_quality_adaptation(&self) -> bool {
        self.kind == TransitionKind::Adapt && !self.backup_recovery
    }
}

/// Why the RUNNING session currently deviates from [`IntentState::intended`].
/// Transition phase and operator-visible suspension cause are distinct vocabularies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Suspension {
    pub(crate) kind: TransitionKind,
    pub(crate) suspension_kind: SuspensionKind,
    pub(crate) since_ms: u64,
}

impl Suspension {
    pub(crate) const fn on_wire(self, resume_attempts: u32) -> CaptureSuspension {
        CaptureSuspension {
            kind: self.suspension_kind,
            since_ms: self.since_ms,
            resume_attempts,
        }
    }
}

/// Operator intent vs. the running projection, plus the one internal-transition
/// request slot every internal transaction is driven from.
#[derive(Debug, Default)]
pub(crate) struct IntentState {
    live_order: LiveOrder,
    /// What the operator most recently asked for, via `start` or `change-config`.
    /// `None` only before the first `start` of this process. NEVER written by an
    /// internal transition.
    pub(crate) intended: Option<StartParams>,
    /// Current verified capture bindings stay with intent across internal rebuilds.
    pub(super) bound_audio: Option<Arc<BoundAudio>>,
    /// `Some` while the running session is a REDUCED projection of `intended`
    /// (e.g. the standby safe harbor), cleared the moment it is fully restored.
    pub(crate) suspension: Option<Suspension>,
    /// The latest not-yet-executed internal-transition request. Latest-wins:
    /// [`Self::set_pending`] silently replaces whatever was queued.
    pub(crate) pending: Option<InternalRequest>,
    /// How many internal resume attempts have run since the operator's last
    /// `start`. Reset by every operator transaction; internal-transition callers
    /// (todo 11+) own incrementing it.
    pub(crate) resume_attempts: u32,
    /// The actual device selected when `intended.input_id` was absent. An
    /// internal rebuild must not silently choose a different auto candidate.
    pub(crate) suspended_input_id: Option<String>,
    /// The camera whose loss suspended passthrough, as last seen. Discovery lists it
    /// neither while it is unplugged nor just after the stand-in stream closes it.
    pub(super) suspended_camera: Option<Box<DiscoveredDevice>>,
    /// The operator cleared the suspension with a new command, but its
    /// accepted running projection still differs from `intended`. Keep future
    /// deltas based on intent until a build actually restores that projection.
    pub(crate) projection_diverged: bool,
}

impl IntentState {
    /// A fresh Start cannot inherit the previous session's suspension or writes.
    pub(crate) fn on_operator_start(&mut self, params: StartParams) {
        self.intended = Some(params);
        self.live_order = LiveOrder::default();
        self.bound_audio = None;
        self.pending = None;
        self.suspension = None;
        self.resume_attempts = 0;
        self.suspended_input_id = None;
        self.suspended_camera = None;
        self.projection_diverged = false;
    }

    /// Operator `stop`/`change-config`/`switch-input`: an operator action always
    /// supersedes an in-flight or queued internal transition. `intended` is left
    /// alone here — `stop` does not erase what the operator asked for, it just
    /// means nothing is running right now to deviate from it.
    pub(crate) fn clear_transaction(&mut self) {
        self.pending = None;
        self.suspension = None;
        self.suspended_input_id = None;
        self.suspended_camera = None;
    }

    /// Operator `switch-input`: clears the transaction (as every operator action
    /// does) AND rewrites `intended.input_id` to the new source, dropping any
    /// composition — a manual source switch is a strictly simpler intent than
    /// whatever composition the operator had configured.
    pub(crate) fn on_switch_input(&mut self, input_id: &str) {
        self.clear_transaction();
        if let Some(intended) = self.intended.as_mut() {
            intended.input_id = Some(input_id.to_string());
            intended.composition = None;
            self.projection_diverged = true;
        }
    }

    /// The base a `change-config` delta merges onto: `intended` when one exists
    /// (the normal case, and the only case that matters during a suspension —
    /// merging onto the RUNNING params would bake the suspended projection's
    /// narrowed fields into the operator's next intent), falling back to
    /// `fallback` (the running params) only before any `intended` has ever been
    /// recorded.
    #[must_use]
    pub(crate) fn merge_base(&self, fallback: &StartParams) -> StartParams {
        if self.suspension.is_some() || self.projection_diverged {
            self.intended.clone().unwrap_or_else(|| fallback.clone())
        } else {
            fallback.clone()
        }
    }

    /// Record `merged` as the new intent and clear the transaction — every
    /// operator `change-config` call, successful or not, is a fresh instruction.
    pub(crate) fn set_intended(&mut self, merged: StartParams, applied: &StartParams) {
        self.clear_transaction();
        self.projection_diverged = merged != *applied;
        self.intended = Some(merged);
    }

    pub(super) fn live_snapshot(&self) -> Option<LiveSnapshot> {
        Some(LiveSnapshot {
            params: self.intended.clone()?,
            order: self.live_order,
        })
    }

    /// Carry writes newer than the snapshot, even if they reaffirmed its value.
    pub(super) fn carry_live(&self, before: Option<&LiveSnapshot>, next: &mut StartParams) {
        let Some((before, live)) = before.zip(self.intended.as_ref()) else {
            return;
        };
        if self.live_order.bitrate != before.order.bitrate {
            next.bitrate.clone_from(&live.bitrate);
        }
        if self.live_order.policy != before.order.policy {
            next.failover_rate_policy = live.failover_rate_policy;
        }
        if self.live_order.audio != before.order.audio {
            next.audio = live.audio.clone();
        }
        if (&live.input_id, &live.composition)
            != (&before.params.input_id, &before.params.composition)
        {
            next.input_id = live.input_id.clone();
            next.composition = live.composition.clone();
        }
    }

    /// Latest-wins internal-transition request.
    pub(crate) fn set_pending(
        &mut self,
        kind: TransitionKind,
        projection: StartParams,
        generation: u64,
    ) {
        self.pending = Some(InternalRequest {
            kind,
            projection,
            generation,
            backup_recovery: false,
            restore_input_id: None,
        });
    }

    /// Restore camera delivery from safe harbor, not an optional quality change.
    pub(super) fn set_pending_backup_recovery(&mut self, projection: StartParams, generation: u64) {
        self.pending = Some(InternalRequest {
            kind: TransitionKind::Adapt,
            projection,
            generation,
            backup_recovery: true,
            restore_input_id: None,
        });
    }

    pub(super) fn set_pending_rate_restore(
        &mut self,
        projection: StartParams,
        generation: u64,
        input_id: String,
    ) {
        self.pending = Some(InternalRequest {
            kind: TransitionKind::Restore,
            projection,
            generation,
            backup_recovery: false,
            restore_input_id: Some(input_id),
        });
    }

    /// Take the queued request, if any — the supervision tick's admission read.
    pub(crate) fn take_pending(&mut self) -> Option<InternalRequest> {
        self.pending.take()
    }
}

/// Carry applied tuning across a graph replacement without changing the graph's
/// proven capture or audio bindings. Mix settings follow the logical leg ID.
pub(super) fn copy_live_controls(from: &StartParams, to: &mut StartParams) {
    to.bitrate.min_bitrate = from.bitrate.min_bitrate;
    to.bitrate.max_bitrate = from.bitrate.max_bitrate;
    to.failover_rate_policy = from.failover_rate_policy;
    let Some(audio) = from.audio.as_ref() else {
        return;
    };
    if let Some(delay) = audio.delay_ms {
        to.audio.get_or_insert_with(Default::default).delay_ms = Some(delay);
    }
    let Some((from, to)) = audio
        .inputs
        .as_ref()
        .zip(to.audio.as_mut().and_then(|audio| audio.inputs.as_mut()))
    else {
        return;
    };
    for leg in to {
        if let Some(live) = from.iter().find(|live| live.input_id == leg.input_id) {
            leg.gain_db = live.gain_db;
            leg.mute = live.mute;
            leg.delay_ms = live.delay_ms;
        }
    }
}

#[must_use]
pub(crate) fn project(
    intended: &StartParams,
    suspension: Option<Suspension>,
    source_default: Option<Resolution>,
) -> StartParams {
    match suspension.map(|s| s.kind) {
        None | Some(TransitionKind::Resume | TransitionKind::Restore) => intended.clone(),
        Some(TransitionKind::SafeHarbor) => standby_only_projection(intended, source_default),
        Some(TransitionKind::Suspend) => {
            let mut projection = intended.clone();
            projection.composition = None;
            projection.video_passthrough = Some(cerastream_ipc::messages::VideoPassthrough::Off);
            projection
        }
        Some(TransitionKind::Adapt) => intended.clone(),
    }
}

/// The safe-harbor projection: `intended`'s encode/transport params verbatim,
/// with every capture requirement stripped so the build attempts NO capture leg
/// at all, and the standby leg forced active. Reusing the ordinary
/// `input_id = STANDBY_LEG_ID` admission path (rather than inventing a new one)
/// is what makes this "a transcode switching session with no capture
/// requirement" — the test-pattern pipeline id keeps `capture_intent_from_pipeline`
/// from ever attempting a real device, and `plan_initial_active` resolves an
/// explicit, present `input_id` straight to that leg.
///
/// `source_default` is the resolution `intended` encodes when it carries none.
/// The test pattern has no default of its own, so the projection pins it and the
/// standby keeps the stream's size; pinning opens no camera, as nothing here does.
#[must_use]
pub(crate) fn standby_only_projection(
    intended: &StartParams,
    source_default: Option<Resolution>,
) -> StartParams {
    let mut projection = intended.clone();
    projection.pipeline = super::hardware::TEST_PATTERN_ALIASES[2].to_string();
    projection.input_id = Some(super::STANDBY_LEG_ID.to_string());
    projection.composition = None;
    projection.input_mode = None;
    projection.resolution = intended
        .resolution
        .clone()
        .or_else(|| source_default.map(config_mapping::resolution_to_wire));
    projection
}

/// Whether `kind`'s SUCCESS leaves the session suspended (`Suspend`/`Adapt`,
/// and the safe-harbor fallback) or restored (`Resume`/`Restore`). A resume-class
/// kind that succeeds clears [`IntentState::suspension`] outright rather than
/// recording itself as a new suspension — the whole point of running it.
#[must_use]
pub(crate) fn suspension_after_success(
    kind: TransitionKind,
    since_ms: u64,
    intended: Option<&StartParams>,
) -> Option<Suspension> {
    match kind {
        TransitionKind::Resume | TransitionKind::Restore => None,
        TransitionKind::Suspend | TransitionKind::Adapt | TransitionKind::SafeHarbor => {
            let suspension_kind = if kind == TransitionKind::Adapt {
                SuspensionKind::RateAdapted
            } else if intended.is_some_and(|p| p.composition.is_some()) {
                SuspensionKind::CompositionPrimaryAbsent
            } else if intended.is_some_and(|p| {
                p.video_passthrough
                    .is_none_or(|mode| mode != cerastream_ipc::messages::VideoPassthrough::Off)
            }) {
                SuspensionKind::PassthroughSourceAbsent
            } else {
                SuspensionKind::RateAdapted
            };
            Some(Suspension {
                kind,
                suspension_kind,
                since_ms,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pipeline: &str) -> StartParams {
        let mut base: StartParams = serde_json::from_value(serde_json::json!({
            "pipeline": pipeline,
            "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
            "bitrate": {"min_bitrate": 500, "max_bitrate": 6000},
        }))
        .expect("valid StartParams fixture");
        base.composition = None;
        base
    }

    #[test]
    fn operator_start_resets_every_internal_transition_field() {
        let mut intent = IntentState::default();
        intent.set_pending(TransitionKind::Suspend, params("hdmi"), 0);
        intent.suspension = Some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::RateAdapted,
            since_ms: 10,
        });
        intent.resume_attempts = 3;

        intent.on_operator_start(params("hdmi"));

        assert!(intent.pending.is_none());
        assert!(intent.suspension.is_none());
        assert_eq!(intent.resume_attempts, 0);
        assert_eq!(
            intent.intended.as_ref().map(|p| p.pipeline.clone()),
            Some("hdmi".to_string())
        );
    }

    #[test]
    fn switch_input_rewrites_intended_and_drops_composition() {
        let mut intent = IntentState::default();
        let mut started = params("hdmi");
        started.composition = serde_json::from_value(serde_json::json!({
            "secondary_input_id": "camera-b", "layout": "pip-top-right"
        }))
        .unwrap();
        intent.on_operator_start(started);
        intent.set_pending(TransitionKind::Suspend, params("hdmi"), 0);
        intent.suspension = Some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::RateAdapted,
            since_ms: 5,
        });

        intent.on_switch_input("video1");

        assert!(intent.pending.is_none());
        assert!(intent.suspension.is_none());
        let intended = intent.intended.expect("intended survives");
        assert_eq!(intended.input_id.as_deref(), Some("video1"));
        assert!(intended.composition.is_none());
    }

    #[test]
    fn merge_base_prefers_intended_over_the_running_params() {
        let mut intent = IntentState::default();
        intent.on_operator_start(params("hdmi"));
        intent.suspension = Some(Suspension {
            kind: TransitionKind::Suspend,
            suspension_kind: SuspensionKind::RateAdapted,
            since_ms: 1,
        });
        let running = params("standby-projection");
        assert_eq!(intent.merge_base(&running).pipeline, "hdmi");

        intent.suspension = None;
        assert_eq!(intent.merge_base(&running).pipeline, "standby-projection");
        let empty = IntentState::default();
        assert_eq!(empty.merge_base(&running).pipeline, "standby-projection");
    }

    #[test]
    fn standby_only_projection_strips_capture_and_targets_the_standby_leg() {
        let mut intended = params("hdmi");
        intended.input_id = Some("video0".to_string());
        intended.resolution = Some("1920x1080".to_string());

        let projection = standby_only_projection(&intended, None);

        assert_eq!(projection.pipeline, "test_pattern");
        assert_eq!(
            projection.input_id.as_deref(),
            Some(super::super::STANDBY_LEG_ID)
        );
        assert!(projection.composition.is_none());
        assert_eq!(
            projection.resolution, intended.resolution,
            "encode params are carried verbatim"
        );
        assert_eq!(projection.bitrate, intended.bitrate);
        assert_eq!(projection.srt.host, intended.srt.host);
    }

    #[test]
    fn resume_class_kinds_clear_suspension_on_success() {
        assert_eq!(
            suspension_after_success(TransitionKind::Resume, 1, None),
            None
        );
        assert_eq!(
            suspension_after_success(TransitionKind::Restore, 1, None),
            None
        );
    }

    #[test]
    fn suspend_class_kinds_record_themselves_on_success() {
        assert_eq!(
            suspension_after_success(TransitionKind::Suspend, 7, None),
            Some(Suspension {
                kind: TransitionKind::Suspend,
                suspension_kind: SuspensionKind::RateAdapted,
                since_ms: 7
            })
        );
        assert_eq!(
            suspension_after_success(TransitionKind::SafeHarbor, 9, None),
            Some(Suspension {
                kind: TransitionKind::SafeHarbor,
                suspension_kind: SuspensionKind::RateAdapted,
                since_ms: 9
            })
        );
        assert_eq!(
            suspension_after_success(TransitionKind::Adapt, 3, None),
            Some(Suspension {
                kind: TransitionKind::Adapt,
                suspension_kind: SuspensionKind::RateAdapted,
                since_ms: 3
            })
        );
    }
}
