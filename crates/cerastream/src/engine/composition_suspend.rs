//! Composition suspend/resume: when the composition primary has been down
//! (`CompositionSession::mark_down`, latched by `capture_rebind.rs`'s
//! `fault_composition` on a bus error or hotplug vanish) past a grace period,
//! suspend the session to the secondary alone as an ordinary single-source
//! stream; resume picture-in-picture once the primary has rejoined that
//! suspended session and been stable. Rides the internal-transition primitive
//! (`Engine::request_internal_transition`) end to end: evaluated every tick,
//! entirely under one `inner` lock, NEVER acquiring `Engine.lifecycle` — the
//! actual transaction executes later, on `internal_transition_tick`'s own
//! spawned task.
//!
//! **Supersedes the in-graph black primary floor recorded for a board window
//! in this branch's history.** An earlier design additionally spliced a
//! `fallbackswitch` in front of the compositor's `sink_0` so the picture
//! stayed black-with-overlay during the grace period instead of the
//! compositor refusing frames outright. That floor's own board drill (row
//! R-F) was OWED with no board access to run it, and the plan's own floor
//! decision rule requires removing an OWED-or-failed floor rather than
//! shipping it unverified — see this task's evidence and root `AGENTS.md`'s
//! mid-stream capture-loss supersession note. What remains, and is what this
//! module now relies on SOLELY, is the mechanism below: the compositor
//! genuinely refuses frames and GstAggregator flushes every sink pad for the
//! grace window (documented in `docs/agents/a-composition-primary-loss-is-one-fault-not-one-per-leg-2026.md` "A COMPOSITION PRIMARY LOSS IS ONE
//! FAULT"), then this suspend/resume transaction rebuilds a clean
//! secondary-only stream. The grace clock is `CompositionSession::down_since`
//! — the primary-loss latch's own timestamp — rather than a floor-specific
//! signal.
//!
//! The composition primary's identity, for the whole suspended episode, is
//! `IntentState.intended.input_id` — the operator's explicit primary
//! selection at composition start. `intended` is untouched by internal
//! transitions, so it survives the session swap the Suspend/Resume
//! transitions perform. In the suspended session the primary is an ordinary
//! leg if discovery lists it by then. If not, it is a camera that session
//! waits for: the transition hands over those the composition had lost
//! (`Inner::lost_cameras`), and the ordinary rejoin takes them back. Its
//! `CaptureRebindCtx.committed_at` entry is this module's only "has it proven
//! itself" signal — the SAME clock the ordinary re-promotion dwell reads. A
//! rejoin starts that clock; `Inner::begin_resume_dwell` does for a primary
//! that was back before the suspended session was built. A resume waits for a
//! secondary that is out, or back under another ID: the composition cannot
//! start without it.
//!
//! An Apply that still picks the primary is refused while that one is out,
//! that is, until it is back in the stream and not only listed.
//!
//! An Apply that fails puts back what was on air, and the picture in picture
//! cannot start while one of its cameras is out. So the rollback starts a
//! stand-in (`Inner::composition_stand_in`) and records it as a suspension: the
//! resume above brings the picture in picture back. An Apply that succeeds while the
//! picture in picture is suspended keeps the suspension for the same reason.

use std::time::{Duration, Instant};

use cerastream_ipc::error::{ProcessErrorCode, ProcessErrorSource};
use cerastream_ipc::events::{Event, SuspensionKind, TransitionKind};
use cerastream_ipc::messages::StartParams;

use super::{DiscoveredDevice, Engine, Inner, SessionMode};

/// The grace period a composition primary may sit down
/// (`CompositionSession::down_since`) before the session suspends to the
/// secondary alone.
pub(super) const COMPOSITION_SUSPEND_GRACE_MS: u64 = 2_000;

/// How long the composition primary must be committed and stable, as an
/// ordinary leg of the suspended session, before a resume is attempted.
/// Reuses todo 5's re-promotion dwell (`REPROMOTE_DWELL_MS`) — the same "has
/// this leg proven itself" bar every other automatic re-promotion uses.
pub(super) const RESUME_STABLE_DWELL_MS: u64 =
    super::capture_resilience::recovery_lanes::REPROMOTE_DWELL_MS;

/// How many consecutive resume attempts may fail before the session gives up
/// requesting one and stays suspended, streaming the secondary alone.
pub(super) const MAX_RESUME_ATTEMPTS: u32 = 3;

/// What one tick should request about a composition's suspend/resume state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SuspendDecision {
    /// Grace expired: request `Suspend` toward the secondary.
    SuspendToSecondary,
    /// Both cameras are committed and stable in the suspended session: request
    /// `Resume` back to the full composition.
    Resume,
}

/// The state one tick needs to decide, snapshotted under `inner` so the pure
/// planner below never touches a lock or a live `Session` itself.
struct SuspendSnapshot {
    /// The operator's own intent still names a composition — the scope gate
    /// every branch shares. `false` once an operator switch-input or a
    /// composition-dropping change-config has run (todo 10's existing rule).
    composition_intended: bool,
    in_composition_mode: bool,
    down_since: Option<Instant>,
    suspension_kind: Option<TransitionKind>,
    resume_attempts: u32,
    /// Since when both cameras have been in the suspended session. `None` while one is not.
    cameras_committed_at: Option<Instant>,
    session_present: bool,
    pending_present: bool,
    change_in_flight: bool,
}

/// The steady-state decision: suspend on an expired grace, or resume on two
/// proven-stable cameras. Never mutates anything — [`composition_suspend_tick_locked`]
/// is the sole writer.
fn plan_composition_suspend(snapshot: &SuspendSnapshot, now: Instant) -> Option<SuspendDecision> {
    if !snapshot.composition_intended
        || snapshot.pending_present
        || snapshot.change_in_flight
        || !snapshot.session_present
    {
        return None;
    }
    if snapshot.in_composition_mode {
        let since = snapshot.down_since?;
        let elapsed = now.saturating_duration_since(since);
        return (elapsed >= Duration::from_millis(COMPOSITION_SUSPEND_GRACE_MS))
            .then_some(SuspendDecision::SuspendToSecondary);
    }
    if snapshot.suspension_kind != Some(TransitionKind::Suspend) {
        return None;
    }
    if snapshot.resume_attempts >= MAX_RESUME_ATTEMPTS {
        return None;
    }
    let committed = snapshot.cameras_committed_at?;
    let elapsed = now.saturating_duration_since(committed);
    (elapsed >= Duration::from_millis(RESUME_STABLE_DWELL_MS)).then_some(SuspendDecision::Resume)
}

/// Whether the session just fell to the generic internal-transition safe
/// harbor while a composition suspend/resume episode was in progress — the
/// signal a Resume attempt failed and the running session dropped all the way
/// to standby. Split from [`plan_composition_suspend`] because acting on it
/// WRITES `resume_attempts` (a side effect the steady-state planner must stay
/// free of) and its notify decision depends on the value AFTER incrementing.
fn failed_resume_recovery(snapshot: &SuspendSnapshot) -> bool {
    snapshot.composition_intended
        && !snapshot.pending_present
        && !snapshot.change_in_flight
        && snapshot.session_present
        && snapshot.suspension_kind == Some(TransitionKind::SafeHarbor)
}

/// The secondary-only projection: `intended` verbatim, with composition
/// stripped and the secondary named as the explicit target. `None` only if
/// `intended` carries no composition config — every caller already gates on
/// [`SuspendSnapshot::composition_intended`], so this stays honest rather than
/// panicking on a state that should be unreachable.
fn suspend_to_secondary_projection(intended: &StartParams) -> Option<StartParams> {
    let composition = intended.composition.as_ref()?;
    let mut projection = intended.clone();
    projection.input_id = Some(composition.secondary_input_id.clone());
    projection.composition = None;
    Some(projection)
}

impl Inner {
    /// The main camera `params` picks, if it is out and a picture in picture cannot start
    /// without it: the one asked for, or the running one, which a rollback puts back. An
    /// HDMI input stays listed without its signal, but the stream has lost it.
    pub(super) fn missing_composition_primary<'a>(
        &self,
        params: &'a StartParams,
    ) -> Option<&'a str> {
        let primary = params.input_id.as_deref()?;
        let running = self.intent.intended.as_ref().is_some_and(|live| {
            live.composition.is_some() && live.input_id.as_deref() == Some(primary)
        });
        let lists = |cameras: &[DiscoveredDevice]| cameras.iter().any(|one| one.id == primary);
        let out = lists(&self.lost_cameras) || !lists(&self.rebuild_cameras);
        (out && (running || params.composition.is_some())).then_some(primary)
    }

    /// What a rollback to the picture in picture `good` starts instead of it: one camera
    /// alone, while the other one is out or the engine shows that one by itself. An HDMI
    /// input in the corner that has no signal is still listed, and `good` starts without it.
    pub(super) fn composition_stand_in(&self, good: &StartParams) -> Option<StartParams> {
        let secondary = &good.composition.as_ref()?.secondary_input_id;
        let mut main_alone = good.clone();
        main_alone.composition = None;
        if self.missing_composition_primary(good).is_some() {
            return suspend_to_secondary_projection(good);
        }
        if !self.rebuild_cameras.iter().any(|one| one.id == *secondary) {
            return Some(main_alone);
        }
        self.composition_suspended().then_some(())?;
        if self.on_air_camera.is_some() && self.on_air_camera == good.input_id {
            return Some(main_alone);
        }
        suspend_to_secondary_projection(good)
    }

    fn composition_suspended(&self) -> bool {
        self.intent.suspension.map(|s| s.suspension_kind)
            == Some(SuspensionKind::CompositionPrimaryAbsent)
    }

    /// The main camera carries the stream alone, because the one in the corner is out.
    pub(super) fn main_camera_alone(&self) -> bool {
        let running = self.current_params.as_ref();
        self.composition_suspended()
            && running
                .zip(self.intent.intended.as_ref())
                .is_some_and(|(running, intended)| running.input_id == intended.input_id)
    }

    /// A main camera that was back before the stream that stands in was built is a leg of
    /// it from the start, not a returning one: the wait for it to be stable begins here.
    pub(super) fn begin_resume_dwell(&mut self) {
        if self.intent.suspension.map(|s| s.kind) != Some(TransitionKind::Suspend) {
            return;
        }
        let intended = self.intent.intended.as_ref();
        let primary = intended
            .filter(|params| params.composition.is_some())
            .and_then(|params| params.input_id.clone());
        let (Some(primary), Some(session)) = (primary, self.session.as_mut()) else {
            return;
        };
        let live = session.legs.iter().any(|leg| leg.id == primary);
        if let Some(ctx) = session.rebind.as_mut().filter(|_| live) {
            ctx.committed_at.entry(primary).or_insert_with(Instant::now);
        }
    }
}

fn max_resume_attempts_notice() -> Event {
    Event::Error {
        seq: 0,
        code: ProcessErrorCode::CaptureVideoError,
        source: ProcessErrorSource::Engine,
        reason: Some("composition resume failed; streaming the secondary camera".to_string()),
        selected: false,
        capture_cause: None,
    }
}

impl Engine {
    /// Supervision-loop tick: evaluate the live session's composition
    /// suspend/resume state and, if warranted, queue an internal-transition
    /// request. Never executes the transaction itself — that is
    /// `internal_transition_tick`'s job, on its own spawned task — and never
    /// takes `Engine.lifecycle`.
    pub(crate) fn composition_suspend_tick(&self) {
        let mut inner = self.inner.lock();
        let notice = composition_suspend_tick_locked(&mut inner, Instant::now());
        drop(inner);
        if let Some(notice) = notice {
            self.publish(notice);
        }
    }
}

/// The lock-held half of the tick, split out so the decision logic is
/// reachable directly against a fake `Inner` in tests without a full `Engine`.
fn composition_suspend_tick_locked(inner: &mut Inner, now: Instant) -> Option<Event> {
    let snapshot = build_snapshot(inner);

    if failed_resume_recovery(&snapshot) {
        inner.intent.resume_attempts += 1;
        let notify = inner.intent.resume_attempts >= MAX_RESUME_ATTEMPTS;
        request_suspend_to_secondary(inner);
        return notify.then(max_resume_attempts_notice);
    }

    match plan_composition_suspend(&snapshot, now) {
        Some(SuspendDecision::SuspendToSecondary) => request_suspend_to_secondary(inner),
        Some(SuspendDecision::Resume) => {
            if let Some(intended) = inner.intent.intended.clone() {
                Engine::request_internal_transition(inner, TransitionKind::Resume, intended);
            }
        }
        None => {}
    }
    None
}

fn request_suspend_to_secondary(inner: &mut Inner) {
    let Some(projection) = inner
        .intent
        .intended
        .as_ref()
        .and_then(suspend_to_secondary_projection)
    else {
        return;
    };
    Engine::request_internal_transition(inner, TransitionKind::Suspend, projection);
}

fn build_snapshot(inner: &Inner) -> SuspendSnapshot {
    let composition_intended = inner
        .intent
        .intended
        .as_ref()
        .is_some_and(|params| params.composition.is_some());
    let suspension_kind = inner.intent.suspension.map(|suspension| suspension.kind);
    let resume_attempts = inner.intent.resume_attempts;
    let pending_present = inner.intent.pending.is_some();
    let change_in_flight = inner.change_in_flight;
    let Some(session) = inner.session.as_ref() else {
        return SuspendSnapshot {
            composition_intended,
            in_composition_mode: false,
            down_since: None,
            suspension_kind,
            resume_attempts,
            cameras_committed_at: None,
            session_present: false,
            pending_present,
            change_in_flight,
        };
    };
    let in_composition_mode = session.mode == SessionMode::Composition;
    let down_since = session
        .composition
        .as_ref()
        .and_then(super::composition::CompositionSession::down_since);
    let cameras_committed_at = inner.intent.intended.as_ref().and_then(|params| {
        let secondary = &params.composition.as_ref()?.secondary_input_id;
        let ctx = session.rebind.as_ref()?;
        // Out, or back under another number, where the composition would not find it.
        if session.degraded_inputs.contains(secondary) || !ctx.cameras.contains_key(secondary) {
            return None;
        }
        let primary = *ctx.committed_at.get(params.input_id.as_deref()?)?;
        Some(
            ctx.committed_at
                .get(secondary)
                .map_or(primary, |since| primary.max(*since)),
        )
    });
    SuspendSnapshot {
        composition_intended,
        in_composition_mode,
        down_since,
        suspension_kind,
        resume_attempts,
        cameras_committed_at,
        session_present: true,
        pending_present,
        change_in_flight,
    }
}
