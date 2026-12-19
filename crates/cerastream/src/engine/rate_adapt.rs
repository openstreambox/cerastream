//! Opt-in adaptation of an automatically selected, slower capture backup.
//! The operator's intent is never rewritten; only an internal session projection
//! changes, and a stable return requests the full original intent.

use std::time::{Duration, Instant};

use cerastream_core::graph::config_mapping::framerate_to_wire;
use cerastream_core::sources::DeviceKind;
use cerastream_ipc::error::{ProcessErrorCode, ProcessErrorSource};
use cerastream_ipc::events::{Event, FailoverRatePolicy, SuspensionKind, TransitionKind};
use cerastream_ipc::messages::{StartParams, StreamState};

use super::capture::source_mode::{SourceMode, SourceModeClass};
use super::capture::CaptureLegTarget;
use super::passthrough_suspend::{MAX_RESUME_ATTEMPTS, RESUME_STABLE_DWELL_MS};
use super::session::resolve_overrides;
use super::{Engine, Inner, Session, SessionMode};

pub(super) const ADAPT_DWELL_MS: u64 = 5_000;
/// After the restore budget is spent, one more attempt is allowed once this
/// long has passed since the last failed restore.
pub(super) const RESTORE_REFILL: Duration = Duration::from_secs(600);

/// Set only by the successful automatic active-pad actuator, never by the
/// operator's `switch-input` path. It is session-scoped and cannot outlive a rebuild.
pub(super) struct AutomaticFailover {
    pub(super) input_id: String,
    pub(super) since: Instant,
}

/// A changed active pad (even to the same id) or changed source-mode class starts
/// a new continuous dwell. The actuator's time, not the first supervision poll,
/// anchors an uninterrupted mode.
pub(super) struct AdaptDwell {
    input_id: String,
    automatic_since: Instant,
    class: SourceModeClass,
    since: Instant,
}

pub(super) fn capture_loss_observed(engine: &Engine, session: &Session, id: &str) -> bool {
    if session.degraded_inputs.iter().any(|lost| lost == id) {
        return true;
    }
    // ALSA discovery can hold this mutex across a native probe. Contention
    // is not evidence of capture loss.
    let Ok(discovery) = engine.device_registry.try_lock() else {
        return false;
    };
    match discovery.get(id) {
        Some(row) => row.kind != DeviceKind::Video,
        // A live libuvc leg hides its own V4L2 node.
        None => session
            .legs
            .iter()
            .find(|leg| leg.is_capture && leg.id == id)
            .is_some_and(|leg| leg.held_device.is_none()),
    }
}

impl Engine {
    pub(crate) fn rate_adapt_tick(&self) {
        self.rate_adapt_tick_at(Instant::now());
    }

    pub(super) fn rate_adapt_tick_at(&self, now: Instant) {
        let mut inner = self.inner.lock();
        let notice = rate_adapt_tick_locked(self, &mut inner, now);
        drop(inner);
        if let Some(notice) = notice {
            self.publish(notice);
        }
    }
}

fn rate_adapt_tick_locked(engine: &Engine, inner: &mut Inner, now: Instant) -> Option<Event> {
    if inner.failover_rate_policy != FailoverRatePolicy::Adapt {
        inner.rate_adapt_dwell = None;
        return None;
    }
    if inner.state != StreamState::Streaming
        || inner.change_in_flight
        || inner.intent.pending.is_some()
        || inner.transition_scheduled
    {
        return None;
    }
    let session = inner.session.as_ref()?;
    if session.mode != SessionMode::Transcode || session.composition.is_some() {
        return None;
    }
    match inner.intent.suspension {
        Some(suspension) if suspension.suspension_kind == SuspensionKind::RateAdapted => {
            inner.rate_adapt_dwell = None;
            match suspension.kind {
                TransitionKind::SafeHarbor if inner.rate_adapt_restore_pending => {
                    inner.intent.resume_attempts += 1;
                    inner.rate_adapt_last_failure = Some(now);
                    // Another feature may already have pushed the shared
                    // counter past the cap; the notice must still go out.
                    let exhausted = inner.intent.resume_attempts >= MAX_RESUME_ATTEMPTS;
                    inner.rate_adapt_restore_pending = false;
                    if let Some(projection) = inner
                        .rate_adapt_projection
                        .clone()
                        .filter(|_| !inner.operator_stop_matched())
                    {
                        inner
                            .intent
                            .set_pending_backup_recovery(projection, inner.counter);
                    }
                    exhausted.then_some(Event::Error {
                        seq: 0,
                        code: ProcessErrorCode::CaptureVideoError,
                        source: ProcessErrorSource::Engine,
                        reason: Some(
                            "failover mode restore failed; streaming the backup camera".into(),
                        ),
                        selected: false,
                        capture_cause: None,
                    })
                }
                TransitionKind::Adapt => {
                    if inner.intent.resume_attempts >= MAX_RESUME_ATTEMPTS {
                        let refill = inner
                            .rate_adapt_last_failure
                            .is_some_and(|at| now.saturating_duration_since(at) >= RESTORE_REFILL);
                        if !refill {
                            return None;
                        }
                        // One more try per quiet period, not a fresh budget.
                        inner.intent.resume_attempts = MAX_RESUME_ATTEMPTS - 1;
                    }
                    let intended = inner.intent.intended.as_ref()?;
                    let id = intended
                        .input_id
                        .as_ref()
                        .or(inner.intent.suspended_input_id.as_ref())?;
                    let committed = session.rebind.as_ref()?.committed_at.get(id)?;
                    if now.saturating_duration_since(*committed)
                        >= Duration::from_millis(RESUME_STABLE_DWELL_MS)
                        && !inner.operator_stop_matched()
                        && !capture_loss_observed(engine, session, id)
                    {
                        inner.rate_adapt_restore_pending = true;
                        inner.intent.set_pending_rate_restore(
                            intended.clone(),
                            inner.counter,
                            id.clone(),
                        );
                    }
                    None
                }
                TransitionKind::SafeHarbor
                | TransitionKind::Suspend
                | TransitionKind::Resume
                | TransitionKind::Restore => None,
            }
        }
        Some(_) => None,
        None => {
            // A projection still set means a rate-adapted suspension just
            // resolved: the original mode is back, so the budget starts over.
            if inner.rate_adapt_projection.is_some() {
                inner.intent.resume_attempts = 0;
                inner.rate_adapt_last_failure = None;
            }
            inner.rate_adapt_restore_pending = false;
            inner.rate_adapt_projection = None;
            inner.rate_adapt_origin = None;
            let Some(failover) = session.automatic_failover.as_ref() else {
                inner.rate_adapt_dwell = None;
                return None;
            };
            let Some(ctx) = session.rebind.as_ref() else {
                inner.rate_adapt_dwell = None;
                return None;
            };
            if failover.input_id != session.active
                || ctx
                    .operator_active
                    .as_ref()
                    .is_none_or(|intent| intent.id == session.active)
            {
                inner.rate_adapt_dwell = None;
                return None;
            }
            let Some(mode) = session
                .legs
                .iter()
                .find(|leg| leg.id == session.active)
                .and_then(|leg| leg.source_mode)
                .filter(|mode| {
                    matches!(
                        mode.class,
                        SourceModeClass::Retimed
                            | SourceModeClass::Rescaled
                            | SourceModeClass::RetimedRescaled
                    )
                })
            else {
                inner.rate_adapt_dwell = None;
                return None;
            };
            let intended = inner.intent.intended.as_ref()?;
            let Some(projection) = backup_projection(intended, &session.active, mode) else {
                inner.rate_adapt_dwell = None;
                return None;
            };
            let dwell = inner.rate_adapt_dwell.get_or_insert_with(|| AdaptDwell {
                input_id: session.active.clone(),
                automatic_since: failover.since,
                class: mode.class,
                since: failover.since,
            });
            if dwell.input_id != session.active
                || dwell.automatic_since != failover.since
                || dwell.class != mode.class
            {
                *dwell = AdaptDwell {
                    input_id: session.active.clone(),
                    automatic_since: failover.since,
                    class: mode.class,
                    since: if dwell.class == mode.class {
                        failover.since
                    } else {
                        now
                    },
                };
            }
            if now.saturating_duration_since(dwell.since) >= Duration::from_millis(ADAPT_DWELL_MS) {
                inner.intent.suspended_input_id =
                    ctx.operator_active.as_ref().map(|intent| intent.id.clone());
                inner.rate_adapt_origin = ctx.operator_active.clone();
                inner.rate_adapt_projection = Some(projection.clone());
                Engine::request_internal_transition(inner, TransitionKind::Adapt, projection);
            }
            None
        }
    }
}

/// A physical unplug removes the intended device from the registry. An adapted
/// rebuild must carry its old identity into the new session's rejoin roster or
/// the returning camera will never be probed, so Restore can never fire.
pub(super) fn preserve_intended_route(inner: &Inner, session: &mut Session) {
    let (Some(projection), Some(origin)) = (
        inner.rate_adapt_projection.as_ref(),
        inner.rate_adapt_origin.as_ref(),
    ) else {
        return;
    };
    if projection.input_id.as_deref() != Some(&session.active) || origin.id == session.active {
        return;
    }
    let Some(ctx) = session.rebind.as_mut() else {
        return;
    };
    if ctx.builds.contains_key(&origin.id) {
        return;
    }
    let Some(build) = ctx.builds.get(&session.active).cloned() else {
        return;
    };
    let Some(switch) = session.switch.as_ref() else {
        return;
    };
    ctx.builds.insert(origin.id.clone(), build);
    ctx.identities
        .insert(origin.id.clone(), origin.stable_id.clone());
    session
        .capture_targets
        .insert(origin.id.clone(), CaptureLegTarget::Switch(switch.clone()));
    session.degraded_inputs.push(origin.id.clone());
}

fn backup_projection(
    intended: &StartParams,
    backup_id: &str,
    mode: SourceMode,
) -> Option<StartParams> {
    let overrides = resolve_overrides(intended).ok()?;
    let requested = overrides.resolution?.dims();
    let actual = mode.resolution.dims();
    if actual.0 > requested.0
        || actual.1 > requested.1
        || framerate_to_wire(mode.framerate) > framerate_to_wire(overrides.framerate?)
    {
        return None;
    }
    let mut projection = intended.clone();
    projection.input_id = Some(backup_id.to_string());
    projection.resolution = Some(format!("{}x{}", actual.0, actual.1));
    projection.framerate = Some(framerate_to_wire(mode.framerate));
    Some(projection)
}
