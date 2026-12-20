//! Watchdog gating: the READY readiness signal and the per-tick WATCHDOG ping
//! decision, plus the stall-injection debug hook required by boot-parity CHECK 3.
//!
//! `cerastream` is a supervised **control daemon** (systemd `Type=notify`,
//! ADR-0005). `READY=1` is sent once the control plane is bound and the daemon is
//! healthy — **an idle daemon with no stream running is fully ready** (see
//! [`ready`] and `crate::run`, which binds the IPC control socket then notifies).
//! Readiness deliberately does NOT wait for an active stream: a non-streaming
//! device must reach `active` at boot so systemd ordering and the IPC control
//! socket come up. `WATCHDOG=1` is a SEPARATE signal, pet only while frames are
//! advancing during a live stream (the zombie-encode gate from
//! `frame_liveness.c`); an idle daemon is always watchdog-healthy. All decision
//! functions here take injected clock values, so the gating is unit-tested
//! deterministically without systemd or a real clock.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cerastream_core::liveness::FrameLiveness;

/// Default WATCHDOG ping cadence: pet every 30 s, well inside the unit's
/// `WatchdogSec=90` deadline. Capped to `WatchdogSec/2` when systemd reports a
/// shorter window (see [`ping_interval_ms`]).
pub const DEFAULT_PING_INTERVAL_MS: u64 = 30_000;

/// Whether the daemon may signal `READY=1` to the service manager.
///
/// The readiness contract for a supervised control daemon is "the control plane
/// is bound and the daemon is healthy" — NOT "a stream is live". An idle daemon
/// is a valid ready state: `crate::run` sends `READY=1` the moment the IPC
/// control socket is bound, so systemd marks the unit `active` and boot ordering
/// proceeds even when no stream is running. Gating readiness on an active stream
/// would strand a non-streaming device in `activating` forever (ADR-0005;
/// `docs/systemd-interplay.md`).
///
/// The real path (`crate::run`) does not call this predicate — it binds the
/// socket and notifies unconditionally. This pure form is the documented,
/// testable contract the simulated supervisor (`crate::supervise`) drives.
#[must_use]
pub fn ready(control_plane_bound: bool, daemon_healthy: bool) -> bool {
    control_plane_bound && daemon_healthy
}

/// Resolve the WATCHDOG ping cadence: `default_ms`, capped to half the systemd
/// watchdog deadline when supervised with a shorter window. Never returns 0 (a
/// zero cadence would busy-spin), so a tiny `WatchdogSec` still yields a 1 ms
/// floor.
#[must_use]
pub fn ping_interval_ms(default_ms: u64, watchdog_usec: Option<u64>) -> u64 {
    match watchdog_usec {
        Some(usec) if usec > 0 => default_ms.min((usec / 2) / 1000).max(1),
        _ => default_ms.max(1),
    }
}

/// What the engine's state says about a `WATCHDOG=1` ping right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Health {
    /// Idle, or streaming with recent output and sends.
    Healthy,
    /// Not eligible for a ping, but only because a session is being released
    /// and that release is still within its own budget.
    Releasing,
    /// Not eligible: stalled, stuck, or a release that failed or ran late.
    Unhealthy,
}

/// Monotonic watchdog-attempt scheduler.
///
/// Withheld attempts retain the normal cadence so a stalled stream cannot spam
/// the journal. A transition back to an eligible state bypasses that cadence so
/// an acknowledged stop can pet systemd immediately after the engine becomes
/// watchdog-healthy while idle.
///
/// A release that began while the engine was eligible is not judged until it
/// ends or runs late: the attempt that falls due meanwhile waits. A release
/// that began ineligible keeps the cadence of the stall it followed.
#[derive(Debug, Default)]
pub(crate) struct WatchdogSchedule {
    last_attempt: Option<Duration>,
    was_ping_eligible: Option<bool>,
    held_for_release: bool,
}

impl WatchdogSchedule {
    pub(crate) const fn new() -> Self {
        Self {
            last_attempt: None,
            was_ping_eligible: None,
            held_for_release: false,
        }
    }

    /// Whether this tick makes no attempt because a release is under way.
    pub(crate) fn holds_for(&mut self, health: Health) -> bool {
        let hold = health == Health::Releasing && self.was_ping_eligible != Some(false);
        self.held_for_release |= hold;
        hold
    }

    pub(crate) fn should_attempt(
        &mut self,
        now: Duration,
        interval: Duration,
        ping_eligible: bool,
    ) -> bool {
        let held = std::mem::take(&mut self.held_for_release);
        let recovered = (held || self.was_ping_eligible == Some(false)) && ping_eligible;
        self.was_ping_eligible = Some(ping_eligible);

        let cadence_elapsed = match self.last_attempt {
            Some(last_attempt) => now.saturating_sub(last_attempt) >= interval,
            None => true,
        };
        let should_attempt = recovered || cadence_elapsed;
        if should_attempt {
            self.last_attempt = Some(now);
        }
        should_attempt
    }
}

/// Why a WATCHDOG ping was withheld this tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WithholdReason {
    /// The debug stall hook is engaged (test injection / boot-parity CHECK 3).
    StallInjected,
    /// No program-leg frame within the liveness threshold (zombie-encode).
    FramesNotAdvancing,
}

impl WithholdReason {
    /// Stable log token, asserted on by the integration test and the gate.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            WithholdReason::StallInjected => "stall-injected",
            WithholdReason::FramesNotAdvancing => "frames-not-advancing",
        }
    }
}

/// The decision for one watchdog tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tick {
    /// Frames are advancing and no stall is injected: pet `WATCHDOG=1`.
    Ping,
    /// Withhold the ping; systemd times out `WatchdogSec` and restarts us.
    Withhold(WithholdReason),
}

/// A cloneable handle to the stall-injection debug hook — the seam boot-parity
/// CHECK 3 trips to force a watchdog restart without killing the process.
///
/// It is engaged from the `CERASTREAM_DEBUG_STALL` env var at startup and from a
/// runtime signal (`SIGUSR1`) as a stand-in for the IPC debug command (the IPC
/// server lands in a later task and will call [`StallHook::engage`] on the same
/// flag). When engaged it both halts the simulated frame producer and
/// short-circuits [`tick`], so the withhold is immediate and deterministic.
#[derive(Debug, Clone, Default)]
pub struct StallHook(Arc<AtomicBool>);

impl StallHook {
    /// Construct the hook, optionally pre-engaged.
    #[must_use]
    pub fn new(engaged: bool) -> Self {
        Self(Arc::new(AtomicBool::new(engaged)))
    }

    /// The shared flag, for registering a signal handler (`signal_hook::flag`).
    #[must_use]
    pub fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.0)
    }

    /// Engage the stall (the IPC debug command / `SIGUSR1` path).
    pub fn engage(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    /// Whether the stall is currently engaged.
    #[must_use]
    pub fn is_engaged(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// Decide one watchdog tick. This is the exact ceracoder gate — the ping is
/// conditioned on `frame_liveness_advancing_at` — plus the debug stall seam,
/// which takes precedence so an injected stall is observable immediately rather
/// than after the liveness threshold elapses.
#[must_use]
pub fn tick(liveness: &FrameLiveness, stall: &StallHook, now_ms: u64) -> Tick {
    if stall.is_engaged() {
        return Tick::Withhold(WithholdReason::StallInjected);
    }
    if liveness.advancing_at(now_ms) {
        Tick::Ping
    } else {
        Tick::Withhold(WithholdReason::FramesNotAdvancing)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_release_is_held_only_when_it_began_eligible() {
        let interval = Duration::from_secs(30);
        let mut schedule = WatchdogSchedule::new();
        assert!(schedule.should_attempt(Duration::ZERO, interval, true));
        assert!(schedule.holds_for(Health::Releasing));
        assert!(!schedule.holds_for(Health::Unhealthy));
        assert!(schedule.should_attempt(interval, interval, false));
        assert!(!schedule.holds_for(Health::Releasing));
        assert!(!schedule.holds_for(Health::Healthy));
    }

    #[test]
    fn a_withheld_attempt_does_not_delay_the_first_recovery_notification() {
        let interval = Duration::from_secs(30);
        let mut schedule = WatchdogSchedule::new();

        assert!(schedule.should_attempt(Duration::ZERO, interval, true));
        assert!(schedule.should_attempt(interval, interval, false));
        assert!(schedule.should_attempt(interval * 2, interval, false));
        assert!(!schedule.should_attempt(interval * 2 + Duration::from_secs(1), interval, false,));
        assert!(
            schedule.should_attempt(interval * 2 + Duration::from_secs(7), interval, true,),
            "an idle recovery must notify before the withheld attempt's cadence expires",
        );
    }

    #[test]
    fn ready_requires_control_plane_bound_and_healthy() {
        assert!(ready(true, true));
        assert!(!ready(true, false));
        assert!(!ready(false, true));
        assert!(!ready(false, false));
    }

    #[test]
    fn ping_interval_defaults_when_unsupervised() {
        assert_eq!(ping_interval_ms(30_000, None), 30_000);
    }

    #[test]
    fn ping_interval_caps_to_half_watchdog_when_shorter() {
        // WatchdogSec=2s => 2_000_000 us; half is 1s = 1000 ms < 30s default.
        assert_eq!(ping_interval_ms(30_000, Some(2_000_000)), 1_000);
    }

    #[test]
    fn ping_interval_keeps_default_when_watchdog_is_wider() {
        // WatchdogSec=90s => half is 45s; the 30s default is the tighter cadence.
        assert_eq!(ping_interval_ms(30_000, Some(90_000_000)), 30_000);
    }

    #[test]
    fn ping_interval_floors_at_one_ms() {
        assert_eq!(ping_interval_ms(0, None), 1);
        assert_eq!(ping_interval_ms(30_000, Some(1)), 1);
    }

    #[test]
    fn tick_pings_when_advancing_and_no_stall() {
        let fl = FrameLiveness::new(3000, 0);
        fl.record(1000);
        let stall = StallHook::new(false);
        assert_eq!(tick(&fl, &stall, 1100), Tick::Ping);
    }

    #[test]
    fn tick_withholds_when_frames_not_advancing() {
        let fl = FrameLiveness::new(3000, 0);
        fl.record(1000);
        let stall = StallHook::new(false);
        assert_eq!(
            tick(&fl, &stall, 1000 + 3000),
            Tick::Withhold(WithholdReason::FramesNotAdvancing)
        );
    }

    #[test]
    fn injected_stall_withholds_even_while_frames_advance() {
        let fl = FrameLiveness::new(3000, 0);
        fl.record(1000);
        let stall = StallHook::new(true);
        // Frames are fresh (advancing), but the debug hook still withholds.
        assert_eq!(
            tick(&fl, &stall, 1100),
            Tick::Withhold(WithholdReason::StallInjected)
        );
    }

    #[test]
    fn stall_hook_engages_via_shared_flag() {
        let stall = StallHook::new(false);
        assert!(!stall.is_engaged());
        let flag = stall.flag();
        flag.store(true, Ordering::Relaxed);
        assert!(stall.is_engaged());
    }

    #[test]
    fn withhold_reason_tokens_are_stable() {
        assert_eq!(WithholdReason::StallInjected.as_str(), "stall-injected");
        assert_eq!(
            WithholdReason::FramesNotAdvancing.as_str(),
            "frames-not-advancing"
        );
    }
}
