//! Internal capture transitions: a SEPARATE transaction path from `change-config`
//! (Todo 10).
//!
//! `change-config` is an OPERATOR transaction: it has an RPC caller waiting on
//! the result, and its `run_change`/`rollback`/`terminal_idle` machinery is built
//! around that (an `attempt_id`, a `ConfigChangeResult`, a rollback target that
//! must have PROVEN itself under direct operator observation). An internal
//! transition has none of that — nothing is waiting on it, its trigger is a
//! capture-loss or -recovery signal (todo 7's standby leg, and later todos'
//! composition/passthrough loss policies), and its "rollback" target when it
//! fails is not the last known-good config but a black-screen SAFE HARBOR that
//! keeps the stream itself alive while the operator's real intent stays
//! unreachable. Reusing `run_change`/`rollback`/`terminal_idle` for this would
//! either corrupt the known-good store with a projection the operator never
//! asked for, or silently rely on machinery a `stop` mid-flight was never
//! designed to preempt. So this is a genuinely separate transaction, sharing
//! only the primitives that are safe to share: the SAME `change_in_flight`
//! claim (a concurrent `change-config` must still be refused, and vice versa —
//! there is exactly one `Engine.lifecycle`-guarded transaction at a time), the
//! SAME `Engine.lifecycle` mutex, and the SAME `teardown_bounded`/`start_locked`
//! primitives every other transaction is built from.
//!
//! ## The one invariant that most needs to survive a refactor
//!
//! `start_locked` is called as ONE attempt and its `Result` is awaited straight
//! through — NEVER wrapped in a `timeout`/`select!`. [`super::change_policy`]'s
//! doc already explains why (`build`/`connect`/`play` are declared to DOMINATE
//! their own internal bounds rather than being timer-enforced a second time):
//! abandoning a half-built GStreamer pipeline mid-`start_locked` would leave a
//! PLAYING graph still holding the capture device with nothing left to tear it
//! down — exactly the "the engine keeps a camera open until the operator
//! power-cycles it" failure this whole plan exists to prevent. Cancellation is
//! therefore checked ONLY BETWEEN phases (before the mandatory teardown that
//! always precedes a transition attempt, and again before/after the
//! primary/safe-harbor `start_locked` calls) — never during one.
//!
//! ## The five outcomes
//!
//! - **success**: the projection reached PLAYING and satisfied the outcome
//!   gate. `suspension` is updated from the requested `kind`
//!   ([`super::intent::suspension_after_success`]) and the queued transition
//!   marker is cleared. Only authority subscribers get an additional edge.
//! - **gate failure → safe harbor**: the projection failed (build, connect,
//!   the PLAYING wait, or the outcome gate). The failed candidate is retired
//!   FIRST (a committed-but-ungated session still holds a live pipeline), then
//!   ONE attempt at [`super::intent::standby_only_projection`] — a transcode
//!   session with no capture leg and the standby leg forced active, the same
//!   encode/transport params as `intended`.
//! - **cancelled**: an operator `stop` set the cancellation flag before the
//!   NEXT phase boundary. Anything already committed is retired through the
//!   NORMAL retained-retirement path (`Engine::retire_session` +
//!   `teardown_bounded`) — there is no special stop-during-transition unwind.
//! - **safe-harbor-also-fails**: the standby projection itself failed to reach
//!   or hold PLAYING. Terminal.
//! - **teardown-timeout / no-admission**: a `teardown_bounded` call in this
//!   attempt overran its budget. Terminal.
//!
//! The three non-success terminals each publish EXACTLY ONE `Idle` status and
//! request the persisted-audio-backend restore from the release owner. Idle is
//! not an acknowledgment: retirement may still own the graph after a timeout.
//! The two FAILURE terminals (safe-harbor-also-fails,
//! teardown-timeout/no-admission) additionally publish one
//! `Event::Error { code: capture_video_error, .. }` — reusing the existing
//! code, never inventing a new one. `Event::ConfigChange` is NEVER published
//! from this module, for any outcome — that event belongs exclusively to the
//! operator `change-config` transaction.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use cerastream_ipc::events::{CaptureSuspension, SuspensionKind, TransitionKind};
use cerastream_ipc::messages::{StartParams, StreamState};
use cerastream_ipc::start_attempt::StartAttemptId;
use tokio::time::Instant;

use super::capture_resilience::StartOrigin;
use super::change_policy::ChangeDeadlines;
use super::intent::{
    copy_live_controls, standby_only_projection, suspension_after_success, Suspension,
};
use super::lifecycle::Launch;
use super::{Engine, Inner, Session};

mod status;
use status::{internal_transition_failed_error, publish_terminal_idle, transition_status_event};

/// How often the outcome gate re-samples the session — the same cadence
/// `config_change.rs::await_gate` polls at. Duplicated rather than shared:
/// that function is private to a module this todo may only touch for its
/// "merge base", and the two transactions are deliberately independent
/// machinery (see the module doc).
const GATE_POLL_MS: u64 = 20;

pub(super) struct ActiveTransition {
    stream_id: Option<StartAttemptId>,
    cancel: Arc<AtomicBool>,
    waiting_adaptation: Option<WaitingAdaptation>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WaitingAdaptation {
    Pending,
    Withdrawn,
}

impl Inner {
    /// A suspension as the wire reports it, with the attempt counter of the
    /// feature that owns it.
    pub(super) fn suspension_on_wire(&self, suspension: Suspension) -> CaptureSuspension {
        let attempts = if suspension.suspension_kind == SuspensionKind::RateAdapted {
            self.rate_adapt_attempts
        } else {
            self.intent.resume_attempts
        };
        suspension.on_wire(attempts)
    }

    /// The stream now on air is the outcome of `kind`: what it is suspended from, for the
    /// ticks that end the suspension and for the page. The page names a missing main
    /// camera, so it hears nothing while that one is on air.
    pub(super) fn record_suspension(&mut self, kind: TransitionKind, since_ms: u64) {
        self.intent.suspension =
            suspension_after_success(kind, since_ms, self.intent.intended.as_ref());
        let told = self.intent.suspension.filter(|_| !self.main_camera_alone());
        let capture_suspension = told.map(|s| self.suspension_on_wire(s));
        if let Some(session) = self.session.as_mut() {
            session.capture_suspension = capture_suspension;
        }
        self.begin_resume_dwell();
    }

    /// What a committed transition of `kind` ends: a resume its suspended input, a
    /// restore the spent rate-adapt budget. The operator's mode is back, so the
    /// next failover gets a full restore budget; only a committed restore earns it.
    fn clear_after_commit(&mut self, kind: TransitionKind) {
        match kind {
            TransitionKind::Resume => {
                self.intent.suspended_input_id = None;
                self.intent.suspended_camera = None;
            }
            TransitionKind::Restore => {
                self.rate_adapt_attempts = 0;
                self.rate_adapt_last_failure = None;
            }
            _ => {}
        }
    }

    pub(super) fn withdraw_rate_adaptation(&mut self) {
        self.intent
            .pending
            .take_if(|request| request.is_quality_adaptation());
        if let Some(adaptation) = self
            .capture_transition
            .as_mut()
            .and_then(|transition| transition.waiting_adaptation.as_mut())
        {
            // Re-enabling adaptation must not revive this particular request.
            *adaptation = WaitingAdaptation::Withdrawn;
        }
    }

    pub(super) fn capture_transition_for(&self, id: &StartAttemptId) -> bool {
        self.capture_transition
            .as_ref()
            .and_then(|transition| transition.stream_id.as_ref())
            == Some(id)
    }

    pub(super) fn cancel_capture_transition(&self) {
        if let Some(transition) = &self.capture_transition {
            transition.cancel.store(true, Ordering::SeqCst);
        }
    }
}

/// Releases the in-flight claim on EVERY exit path, including a panic —
/// mirrors `config_change.rs::ChangeClaim` exactly: same `Inner.change_in_flight`
/// field, same all-paths-release contract, so a concurrent operator
/// `change-config` is refused `AlreadyStreaming` identically regardless of which
/// transaction claimed first. A distinct type only because `ChangeClaim` itself
/// is private to `config_change.rs`, which this todo may only touch for its
/// "merge base" — not to widen that struct's visibility.
struct InternalClaim<'a> {
    cancel: Arc<AtomicBool>,
    inner: Arc<parking_lot::Mutex<super::Inner>>,
    bus: Arc<std::sync::OnceLock<cerastream_ipc::EventBus>>,
    lifecycle: Option<super::runner::LifecycleGuard<'a>>,
    #[cfg(test)]
    clear_barrier: Option<RecoveryClearBarrier>,
}

#[cfg(test)]
pub(super) type RecoveryClearBarrier = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

impl Drop for InternalClaim<'_> {
    fn drop(&mut self) {
        let mut inner = self.inner.lock();
        // A queued lifecycle holder can wake here, but cannot change the
        // owner under inner until this claim's ordered clear is published.
        drop(self.lifecycle.take());
        if !inner
            .capture_transition
            .as_ref()
            .is_some_and(|claim| Arc::ptr_eq(&claim.cancel, &self.cancel))
        {
            return;
        }
        inner.capture_transition = None;
        inner.change_in_flight = false;
        inner.rebuild_cameras = Vec::new();
        inner.lost_cameras = Vec::new();
        super::authority::publish_authority(&self.bus, &inner);
        #[cfg(test)]
        {
            drop(inner);
            if let Some((published, resume)) = self.clear_barrier.take() {
                if published.send(()).is_ok() {
                    tokio::task::block_in_place(|| {
                        let _ = resume.recv_timeout(std::time::Duration::from_secs(10));
                    });
                }
            }
        }
    }
}

impl Engine {
    /// Store a capture-loss/-recovery signal for the supervision loop to act on.
    /// ONLY stores `pending` (latest-wins) — no execution, no lock ordering
    /// beyond `inner` itself, so it is safe to call from any context, including
    /// one that already holds `inner`.
    pub(crate) fn request_internal_transition(
        inner: &mut super::Inner,
        kind: TransitionKind,
        projection: StartParams,
    ) {
        if inner.operator_stop_matched() {
            return;
        }
        inner.intent.set_pending(kind, projection, inner.counter);
    }

    /// Supervision-loop tick: promote a queued internal-transition request into
    /// a spawned execution task. Never runs the transaction itself on this
    /// thread and never `block_on`s — `handle` is the run loop's own
    /// `tokio::runtime::Handle`, passed in exactly like
    /// `memory_policy::maintenance::Maintenance::tick` already is.
    pub(crate) fn internal_transition_tick(
        self: &Arc<Self>,
        handle: &tokio::runtime::Handle,
    ) -> bool {
        let mut inner = self.inner.lock();
        if inner.transition_scheduled
            || inner.operator_stop_matched()
            || inner.change_in_flight
            || inner.retiring.is_some()
            || inner.intent.pending.is_none()
        {
            return false;
        }
        inner.transition_scheduled = true;
        drop(inner);
        let Ok(permit) = self.lifecycle_jobs.admit() else {
            self.inner.lock().transition_scheduled = false;
            return false;
        };
        let engine = Arc::clone(self);
        handle.spawn(async move {
            let _permit = permit;
            run_internal_transition(engine).await;
        });
        true
    }
}

/// Poll the live session's outcome gate to its deadline — the same PLAYING +
/// advancing-frames + (waived-when-offline) egress requirement
/// `config_change.rs`'s outcome gate uses, duplicated for the reason
/// [`GATE_POLL_MS`] documents.
async fn await_internal_gate(engine: &Engine, deadlines: ChangeDeadlines) -> bool {
    let deadline = tokio::time::Instant::now() + deadlines.gate();
    loop {
        let sample = {
            let inner = engine.inner.lock();
            if inner.operator_stop_matched() {
                return false;
            }
            inner.session.as_ref().map(Session::gate_sample)
        };
        match sample {
            None => return false,
            Some(sample) if sample.satisfied() => return true,
            Some(_) => {}
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep_until(
            deadline.min(now + tokio::time::Duration::from_millis(GATE_POLL_MS)),
        )
        .await;
    }
}

/// Run `start_locked(projection, Internal)` as ONE attempt and, only if it
/// reaches PLAYING, poll the outcome gate. Never wrapped in a timeout — see
/// the module doc.
async fn attempt_and_gate(
    engine: &Engine,
    projection: StartParams,
    deadlines: ChangeDeadlines,
    require_passthrough: bool,
) -> bool {
    let binding = engine.inner.lock().intent.bound_audio.clone();
    match engine
        .start_locked(projection, StartOrigin::Internal, Launch::Recovery, binding)
        .await
    {
        Ok(_) => {
            if require_passthrough
                && !engine
                    .inner
                    .lock()
                    .session
                    .as_ref()
                    .is_some_and(Session::is_passthrough)
            {
                return false;
            }
            await_internal_gate(engine, deadlines).await
        }
        Err(_) => false,
    }
}

/// Retire whatever session is currently committed (a no-op when there is none)
/// and wait for it under the bound — the SAME retained-retirement path every
/// other transaction's teardown goes through. A clean exit returns the deadline
/// so a terminal restore spends only the remaining teardown time.
async fn retire_and_wait(engine: &Engine, deadlines: ChangeDeadlines) -> Option<Instant> {
    let deadline = Instant::now() + deadlines.teardown();
    engine.known_good.lock().forget_candidate();
    engine.retire_session();
    engine
        .teardown_until(deadline)
        .await
        .ok()
        .map(|()| deadline)
}

async fn finish_terminal(engine: &Engine, deadline: Option<Instant>) {
    #[cfg(test)]
    engine.runner.seams.terminal_handoff().await;
    engine.settle_terminal_audio(deadline).await;
    publish_terminal_idle(engine);
}

/// The spawned execution task. See the module doc for the full outcome table.
async fn run_internal_transition(engine: Arc<Engine>) {
    let cancel = Arc::new(AtomicBool::new(false));
    // Built before the claim and inert until its transition is installed, so an
    // unwind anywhere after the claim drops `inner` first and then releases it.
    let mut claim = InternalClaim {
        cancel: Arc::clone(&cancel),
        inner: Arc::clone(&engine.inner),
        bus: Arc::clone(&engine.bus),
        lifecycle: None,
        #[cfg(test)]
        clear_barrier: None,
    };
    let request = {
        let mut inner = engine.inner.lock();
        inner.transition_scheduled = false;
        if inner.change_in_flight || inner.retiring.is_some() || inner.operator_stop_matched() {
            return;
        }
        let Some(request) = inner.intent.take_pending() else {
            return;
        };
        // Do not attribute a queued request from an earlier graph to a successor.
        let stream_id = if inner.counter == request.generation
            && inner.state == StreamState::Streaming
            && inner.session.is_some()
        {
            inner.current_stream().map(|(id, _)| id)
        } else {
            None
        };
        inner.capture_transition = Some(ActiveTransition {
            stream_id,
            cancel: Arc::clone(&cancel),
            waiting_adaptation: request
                .is_quality_adaptation()
                .then_some(WaitingAdaptation::Pending),
        });
        inner.claim_in_flight();
        engine.publish_authority(&inner);
        #[cfg(test)]
        super::config_change::change_panic(&engine, "internal-claimed");
        request
    };
    #[cfg(test)]
    {
        claim.clear_barrier = engine.recovery_clear_barrier.lock().take();
    }
    claim.lifecycle = Some(engine.lifecycle.lock().await);
    if cancel.load(Ordering::SeqCst) || engine.lifecycle_jobs.check_open().is_err() {
        return;
    }
    // A stop() may have won the lifecycle race while we waited for it.
    {
        let mut inner = engine.inner.lock();
        if inner.state != StreamState::Streaming || inner.counter != request.generation {
            return;
        }
        let Some(session) = inner.session.as_ref() else {
            return;
        };
        if request.restore_input_id.as_deref().is_some_and(|id| {
            // A manual switch clears the suspension even if it selects this camera.
            inner.intent.suspension.is_none()
                || super::rate_adapt::capture_loss_observed(&engine, session, id)
        }) {
            // Nothing ran. Disarm failure accounting, not rejoin or Restore eligibility.
            inner.rate_adapt_restore_pending = false;
            return;
        }
        let held = session.held_devices();
        // The stream that stands in for a picture in picture waits for the cameras it lost.
        let lost = match request.kind {
            TransitionKind::Suspend => session.lost_cameras(),
            _ => Vec::new(),
        };
        // Admit teardown under the same lock as reload. Once admitted, the
        // transaction must finish normally rather than discard its replacement.
        let adaptation = inner
            .capture_transition
            .as_mut()
            .and_then(|transition| transition.waiting_adaptation.take());
        if adaptation == Some(WaitingAdaptation::Withdrawn) {
            return;
        }
        // Every other camera is still in discovery, which must not delay the teardown.
        inner.rebuild_cameras = held;
        inner.lost_cameras = lost;
    }
    let deadlines = *engine.change_deadlines.lock();
    let since_ms = engine.now_ms();
    if let Some(status) = transition_status_event(&engine, request.kind, since_ms) {
        engine.publish(status);
    }

    // Phase boundary: the mandatory teardown of the CURRENT (about to be
    // replaced) session always runs first, whether or not this attempt ends up
    // cancelled or successful.
    let Some(teardown_end) = retire_and_wait(&engine, deadlines).await else {
        if handover(&engine) {
            return;
        }
        finish_terminal(&engine, None).await;
        engine.publish(internal_transition_failed_error("teardown_timeout"));
        return;
    };
    if handover(&engine) {
        return;
    }

    // Phase boundary: between the teardown that just ran and the primary start
    // attempt — the checkpoint the fast stop-during-transition path reaches.
    if cancel.load(Ordering::SeqCst) {
        finish_terminal(&engine, Some(teardown_end)).await;
        return;
    }

    let mut projection = request.projection;
    let require_passthrough = {
        // Lifecycle still owns the same stream; retirement closed live graph writes.
        let inner = engine.inner.lock();
        inner.intent.intended.as_ref().is_some_and(|intended| {
            copy_live_controls(intended, &mut projection);
            projection.audio.clone_from(&intended.audio);
            request.kind == TransitionKind::Resume
                && intended.video_passthrough
                    != Some(cerastream_ipc::messages::VideoPassthrough::Off)
                && intended.composition.is_none()
        })
    };
    let primary_ok = attempt_and_gate(&engine, projection, deadlines, require_passthrough).await;

    if handover(&engine) {
        return;
    }
    if cancel.load(Ordering::SeqCst) {
        // A bounded wait cannot grant release if retirement still owns it.
        let teardown_end = retire_and_wait(&engine, deadlines).await;
        finish_terminal(&engine, teardown_end).await;
        return;
    }

    if primary_ok {
        let Some(mut inner) = commit_recovery(&engine) else {
            return;
        };
        inner.settle_claimed();
        inner.clear_after_commit(request.kind);
        inner.record_suspension(request.kind, since_ms);
        inner.intent.projection_diverged = inner
            .current_params
            .as_ref()
            .zip(inner.intent.intended.as_ref())
            .is_some_and(|(running, intended)| running != intended);
        return;
    }

    // The primary attempt failed (build/connect/play or the outcome gate).
    // Retire whatever it may have committed FIRST — a committed session that
    // failed its gate is still a live pipeline holding the capture device.
    let Some(teardown_end) = retire_and_wait(&engine, deadlines).await else {
        if handover(&engine) {
            return;
        }
        finish_terminal(&engine, None).await;
        engine.publish(internal_transition_failed_error("teardown_timeout"));
        return;
    };
    if handover(&engine) {
        return;
    }
    if cancel.load(Ordering::SeqCst) {
        finish_terminal(&engine, Some(teardown_end)).await;
        return;
    }

    let intended = engine.inner.lock().intent.intended.clone();
    let Some(intended) = intended else {
        finish_terminal(&engine, Some(teardown_end)).await;
        engine.publish(internal_transition_failed_error(
            "no operator intent recorded",
        ));
        return;
    };
    let source_default = match engine.source_default_resolution(&intended) {
        Ok(source_default) => source_default,
        Err(error) => {
            finish_terminal(&engine, Some(teardown_end)).await;
            engine.publish(internal_transition_failed_error(&error.to_string()));
            return;
        }
    };
    let harbor_params = standby_only_projection(&intended, source_default);
    let harbor_ok = attempt_and_gate(&engine, harbor_params, deadlines, false).await;

    if handover(&engine) {
        return;
    }
    if cancel.load(Ordering::SeqCst) {
        let teardown_end = retire_and_wait(&engine, deadlines).await;
        finish_terminal(&engine, teardown_end).await;
        return;
    }

    if harbor_ok {
        let Some(mut inner) = commit_recovery(&engine) else {
            return;
        };
        inner.settle_claimed();
        let previous_cause = inner.intent.suspension.map(|s| s.suspension_kind);
        inner.intent.suspension = suspension_after_success(
            TransitionKind::SafeHarbor,
            since_ms,
            inner.intent.intended.as_ref(),
        )
        .map(|mut suspension| {
            if let Some(kind) = previous_cause {
                suspension.suspension_kind = kind;
            }
            suspension
        });
        let capture_suspension = inner.intent.suspension.map(|s| inner.suspension_on_wire(s));
        if let Some(session) = inner.session.as_mut() {
            session.capture_suspension = capture_suspension;
        }
        inner.intent.projection_diverged = inner
            .current_params
            .as_ref()
            .zip(inner.intent.intended.as_ref())
            .is_some_and(|(running, intended)| running != intended);
        return;
    }

    // The safe harbor also failed its gate. Retire it (a no-op if it never
    // committed) and settle Idle with the typed notice.
    let torn_down = retire_and_wait(&engine, deadlines).await;
    if handover(&engine) {
        return;
    }
    finish_terminal(&engine, torn_down).await;
    engine.publish(internal_transition_failed_error(if torn_down.is_some() {
        "standby safe harbor failed to establish"
    } else {
        "teardown_timeout"
    }));
}

fn handover(engine: &Engine) -> bool {
    commit_recovery(engine).is_none()
}

fn commit_recovery(engine: &Engine) -> Option<parking_lot::MutexGuard<'_, Inner>> {
    let mut inner = engine.inner.lock();
    if inner.operator_stop_matched() {
        engine.leave_to_stop(&mut inner);
        return None;
    }
    Some(inner)
}
