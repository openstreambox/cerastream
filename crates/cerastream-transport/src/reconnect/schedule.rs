//! Tick-driven reconnect scheduling — the non-blocking twin of
//! [`drive_reconnect`](super::drive_reconnect).
//!
//! Cerastream's exclusive egress worker drives reconnect. Backoff uses deadlines
//! so that worker can handle buffered media and Stop between attempts. The
//! separate supervision thread pets the watchdog and observes SIGTERM (ADR-0005).

use super::{ReconnectController, ReconnectState};

/// What a tick-driven reconnect episode should do at this instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconnectStep {
    /// The current attempt's backoff has not elapsed — do nothing this tick and
    /// ask again on the next one.
    Wait,
    /// The backoff elapsed: run exactly ONE connect attempt now.
    Attempt,
    /// The bounded window is spent — escalate to the caller's backstop.
    Exhausted {
        /// Attempts consumed by the episode.
        attempts: i32,
    },
}

/// Cross-tick state for ONE reconnect episode, expressing the [`ReconnectController`]
/// schedule as *deadlines* rather than sleeps.
///
/// [`drive_reconnect`] runs an entire episode inside a single call, parking its
/// caller in `clock.sleep` for the whole window (~181 s of backoff with the
/// shipped defaults). The egress worker instead polls this schedule so each
/// waiting period has a deadline the separate watchdog supervisor can observe.
///
/// Polling this schedule yields the thread between attempts while reproducing the
/// exact same exponential sequence — [`drive_reconnect`] is itself implemented on
/// top of it, so both drivers share one policy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReconnectSchedule {
    next_attempt_at_ms: Option<u64>,
    active: bool,
}

impl ReconnectSchedule {
    /// Whether an episode is currently open.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.active
    }

    /// Open an episode. Idempotent: a request arriving while one is already
    /// running is ignored rather than resetting the attempt budget.
    pub fn begin(&mut self, controller: &mut ReconnectController) {
        if self.active {
            return;
        }
        controller.begin();
        self.active = true;
        self.next_attempt_at_ms = None;
    }

    /// Close the episode. Leaves the controller's lifecycle state untouched.
    pub fn end(&mut self) {
        self.active = false;
        self.next_attempt_at_ms = None;
    }

    /// When the next connect attempt comes due, once scheduled.
    #[must_use]
    pub fn next_attempt_at_ms(&self) -> Option<u64> {
        self.next_attempt_at_ms
    }

    /// Decide what this tick should do. NEVER sleeps.
    ///
    /// The first poll of each attempt asks the controller for the backoff and
    /// arms a deadline; subsequent polls return [`ReconnectStep::Wait`] until
    /// `now_ms` reaches it, then exactly one [`ReconnectStep::Attempt`].
    pub fn poll(&mut self, controller: &mut ReconnectController, now_ms: u64) -> ReconnectStep {
        if !self.active {
            return ReconnectStep::Wait;
        }
        let due_at = match self.next_attempt_at_ms {
            Some(at) => at,
            None => {
                let backoff = controller.next_backoff_ms();
                if backoff < 0 {
                    let attempts = controller.attempt_count();
                    self.end();
                    return ReconnectStep::Exhausted { attempts };
                }
                let at = now_ms.saturating_add(backoff as u64);
                self.next_attempt_at_ms = Some(at);
                at
            }
        };
        if now_ms < due_at {
            return ReconnectStep::Wait;
        }
        self.next_attempt_at_ms = None;
        ReconnectStep::Attempt
    }

    /// Keep an attempt that just came due pending without spending another
    /// backoff step: the next poll returns [`ReconnectStep::Attempt`] again.
    /// For a caller that holds a due attempt back while the old connection may
    /// still recover. Does nothing outside an episode.
    pub fn hold_due(&mut self, now_ms: u64) {
        if self.active {
            self.next_attempt_at_ms = Some(now_ms);
        }
    }

    /// Record a successful connect: closes the episode and re-arms the controller.
    pub fn succeeded(&mut self, controller: &mut ReconnectController) {
        controller.succeeded();
        self.end();
    }
}

/// The cross-tick reconnect state ONE streaming session owns: the ported policy
/// [`ReconnectController`] plus the [`ReconnectSchedule`] that keeps its backoff
/// off the supervision thread. They are always advanced and written back
/// together, so they travel as a single `Copy` unit.
#[derive(Debug, Clone, Copy)]
pub struct ReconnectEpisode {
    controller: ReconnectController,
    schedule: ReconnectSchedule,
}

impl Default for ReconnectEpisode {
    fn default() -> Self {
        Self {
            controller: ReconnectController::with_defaults(),
            schedule: ReconnectSchedule::default(),
        }
    }
}

impl ReconnectEpisode {
    /// The episode of a loopback feed into `srtla_send`; see
    /// [`ReconnectController::local_feed`]. [`Default`] is any other peer's.
    #[must_use]
    pub fn local_feed() -> Self {
        Self {
            controller: ReconnectController::local_feed(),
            schedule: ReconnectSchedule::default(),
        }
    }

    /// Controller lifecycle state (`Failed` means the window is spent).
    #[must_use]
    pub fn state(&self) -> ReconnectState {
        self.controller.state()
    }

    /// Whether an episode is currently open.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.schedule.is_active()
    }

    /// Attempts consumed by the current episode.
    #[must_use]
    pub fn attempt_count(&self) -> i32 {
        self.controller.attempt_count()
    }

    /// The scheduled retry deadline, if the worker is between attempts.
    #[must_use]
    pub fn next_attempt_at_ms(&self) -> Option<u64> {
        self.schedule.next_attempt_at_ms()
    }

    /// Open an episode; idempotent while one is already running.
    pub fn begin(&mut self) {
        self.schedule.begin(&mut self.controller);
    }

    /// Decide what this tick should do. NEVER sleeps.
    pub fn poll(&mut self, now_ms: u64) -> ReconnectStep {
        self.schedule.poll(&mut self.controller, now_ms)
    }

    /// Keep the attempt that just came due pending; see
    /// [`ReconnectSchedule::hold_due`].
    pub fn hold_due(&mut self, now_ms: u64) {
        self.schedule.hold_due(now_ms);
    }

    /// Record why the attempt that just ran failed; see
    /// [`ReconnectController::dial_failed`].
    pub fn dial_failed(&mut self, reason: i32) {
        self.controller.dial_failed(reason);
    }

    /// Record a successful connect and close the episode.
    pub fn succeeded(&mut self) {
        self.schedule.succeeded(&mut self.controller);
    }

    /// Close the episode without recording a success.
    pub fn end(&mut self) {
        self.schedule.end();
    }
}
