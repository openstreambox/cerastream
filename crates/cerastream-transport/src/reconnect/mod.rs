//! In-process SRT reconnect state machine — a faithful port of ceracoder's
//! `src/net/srt_reconnect.c` (ADR-0005 supervision model, ADR-0001 §Consequences).
//!
//! This is the PURE, testable core of the reconnect policy: exponential backoff
//! with a 30 s cap (4 s for the loopback feed into `srtla_send` while nobody
//! answers it), a bounded attempt window that escalates to systemd on exhaustion,
//! and permanent-vs-transient SRT reject classification. It has NO dependency on a
//! live socket — the [`ReconnectController`] is exercised exactly like the cmocka
//! suite, and [`drive_reconnect`] layers an injectable [`Clock`] on top so backoff
//! *timing* is assertable without real sleeps.
//!
//! Retry policy sits above [`Transport`](crate::Transport): the engine drives
//! one `reconnect` operation between backoffs.

use std::time::Duration;

use crate::ffi;

/// First backoff (1 s). `0` passed to [`ReconnectController::new`] means "use this".
pub const RECONNECT_DEFAULT_BASE_MS: u32 = 1000;
/// Backoff cap (30 s) — the "30 s window" the schedule saturates at.
pub const RECONNECT_DEFAULT_MAX_MS: u32 = 30_000;
/// Shipped default bounded window: 10 in-process attempts (~181 s) before a clean
/// exit hands restart authority to systemd (`Restart=on-failure`).
pub const RECONNECT_DEFAULT_MAX_ATTEMPTS: i32 = 10;
/// Backoff cap (4 s) of the loopback feed into `srtla_send` after a dial that
/// nobody answered. Such a dial costs nothing on a link that is down, and every
/// pause that runs on after the links are back is time without a picture. A refusal
/// came over links that work and keeps the default cap: five of them within a minute
/// make `srtla_rec` lock the sender's address out for another minute.
pub const RECONNECT_LOCAL_FEED_UNANSWERED_MAX_MS: u32 = 4_000;
/// Bounded window of that feed. 26 attempts last at least as long as the default
/// window, whichever dials are refused at once and whichever run into their timeout.
pub const RECONNECT_LOCAL_FEED_MAX_ATTEMPTS: i32 = 26;
/// `max_attempts <= 0` means unlimited transient retry (never escalates).
pub const RECONNECT_UNLIMITED: i32 = 0;

/// Reconnect lifecycle, mirroring `ReconnectState` in `srt_reconnect.h`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconnectState {
    /// Healthy, streaming.
    Connected,
    /// A drop occurred; retrying in-process.
    Reconnecting,
    /// Unrecoverable: window exhausted → caller must clean-exit.
    Failed,
}

/// Compute the backoff (ms) for a 1-indexed `attempt`: an overflow-safe
/// `min(base * 2^(attempt-1), max)`. Direct port of
/// `reconnect_backoff_for_attempt`.
#[must_use]
pub fn backoff_for_attempt(mut base_ms: u32, mut max_ms: u32, attempt: i32) -> u32 {
    if base_ms == 0 {
        base_ms = RECONNECT_DEFAULT_BASE_MS;
    }
    if max_ms == 0 {
        max_ms = RECONNECT_DEFAULT_MAX_MS;
    }
    if max_ms < base_ms {
        max_ms = base_ms;
    }

    // attempt is 1-indexed; attempt <= 1 yields the base backoff.
    if attempt <= 1 {
        return base_ms.min(max_ms);
    }

    // Overflow-safe doubling in a wider type: stop as soon as we reach the cap.
    let mut backoff: u64 = u64::from(base_ms);
    let mut i = 1;
    while i < attempt {
        backoff <<= 1;
        if backoff >= u64::from(max_ms) {
            return max_ms;
        }
        i += 1;
    }
    backoff as u32
}

/// The pure reconnect controller — a 1:1 port of `ReconnectController`, plus the
/// shorter cap after an unanswered dial, which only [`Self::local_feed`] sets.
///
/// `next_backoff_ms` advances the state machine one attempt and returns the wait
/// (ms), or `-1` once the bounded window is exhausted (transitioning to
/// [`ReconnectState::Failed`]).
#[derive(Debug, Clone, Copy)]
pub struct ReconnectController {
    state: ReconnectState,
    attempt: i32,
    total_reconnects: i32,
    max_attempts: i32,
    base_backoff_ms: u32,
    max_backoff_ms: u32,
    unanswered_max_ms: u32,
    unanswered: bool,
    last_backoff_ms: u32,
}

impl ReconnectController {
    /// Initialize in the `Connected` state. `base_ms`/`max_ms` of `0` use the
    /// defaults; `max_attempts <= 0` ([`RECONNECT_UNLIMITED`]) is an unbounded
    /// transient window, `> 0` is a bounded window that escalates to systemd.
    #[must_use]
    pub fn new(base_ms: u32, max_ms: u32, max_attempts: i32) -> Self {
        let base_backoff_ms = if base_ms != 0 {
            base_ms
        } else {
            RECONNECT_DEFAULT_BASE_MS
        };
        let mut max_backoff_ms = if max_ms != 0 {
            max_ms
        } else {
            RECONNECT_DEFAULT_MAX_MS
        };
        if max_backoff_ms < base_backoff_ms {
            max_backoff_ms = base_backoff_ms;
        }
        Self {
            state: ReconnectState::Connected,
            attempt: 0,
            total_reconnects: 0,
            max_attempts,
            base_backoff_ms,
            max_backoff_ms,
            unanswered_max_ms: max_backoff_ms,
            unanswered: false,
            last_backoff_ms: 0,
        }
    }

    /// Construct with the shipped defaults (1 s base, 30 s cap, 10-attempt window).
    #[must_use]
    pub fn with_defaults() -> Self {
        Self::new(0, 0, RECONNECT_DEFAULT_MAX_ATTEMPTS)
    }

    /// Construct for the loopback feed into `srtla_send`: the shipped defaults with a
    /// 4 s cap after an unanswered dial and a 26-attempt window.
    #[must_use]
    pub fn local_feed() -> Self {
        Self {
            unanswered_max_ms: RECONNECT_LOCAL_FEED_UNANSWERED_MAX_MS,
            ..Self::new(0, 0, RECONNECT_LOCAL_FEED_MAX_ATTEMPTS)
        }
    }

    /// Begin a new reconnect episode (`Connected`/`Failed` → `Reconnecting`).
    /// Resets the per-episode attempt counter; preserves `total_reconnects`.
    pub fn begin(&mut self) {
        self.state = ReconnectState::Reconnecting;
        self.attempt = 0;
        self.unanswered = false;
        self.last_backoff_ms = 0;
    }

    /// Record why this episode's dial failed: the pause before the next one depends on
    /// whether the peer answered at all.
    pub fn dial_failed(&mut self, reason: i32) {
        self.unanswered = reason == ffi::SRT_REJECT_REASON_SRT_REJ_TIMEOUT as i32;
    }

    /// Advance one attempt; return the wait (ms), or `-1` when the bounded window
    /// is exhausted (→ `Failed`, caller must clean-exit for systemd).
    pub fn next_backoff_ms(&mut self) -> i64 {
        if self.state == ReconnectState::Failed {
            return -1;
        }
        // Bounded window: once every allowed attempt is consumed, escalate.
        // A non-positive max_attempts means "unlimited" and never exhausts.
        if self.max_attempts > 0 && self.attempt >= self.max_attempts {
            self.state = ReconnectState::Failed;
            return -1;
        }
        self.attempt += 1;
        self.state = ReconnectState::Reconnecting;
        let max_ms = if self.unanswered {
            self.unanswered_max_ms
        } else {
            self.max_backoff_ms
        };
        self.last_backoff_ms = backoff_for_attempt(self.base_backoff_ms, max_ms, self.attempt);
        i64::from(self.last_backoff_ms)
    }

    /// Record a successful reconnect: `Reconnecting` → `Connected`, reset the
    /// episode, increment the cumulative reconnect total.
    pub fn succeeded(&mut self) {
        self.state = ReconnectState::Connected;
        self.attempt = 0;
        self.last_backoff_ms = 0;
        // Saturate rather than wrap: with RECONNECT_UNLIMITED on a persistently
        // flapping peer this counter runs unbounded for the process lifetime.
        self.total_reconnects = self.total_reconnects.saturating_add(1);
    }

    /// `true` while in a reconnect episode (health surface, Task 12/13).
    #[must_use]
    pub fn is_reconnecting(&self) -> bool {
        self.state == ReconnectState::Reconnecting
    }

    /// Attempts consumed in the CURRENT episode.
    #[must_use]
    pub fn attempt_count(&self) -> i32 {
        self.attempt
    }

    /// Cumulative SUCCESSFUL reconnects across the process lifetime.
    #[must_use]
    pub fn total_reconnects(&self) -> i32 {
        self.total_reconnects
    }

    /// Current lifecycle state.
    #[must_use]
    pub fn state(&self) -> ReconnectState {
        self.state
    }
}

/// Classify an SRT failure as permanent (exit now) vs transient (retry within the
/// bounded window). Direct port of `reconnect_reason_is_permanent`.
///
/// `reason` is either an `SRT_REJECT_REASON` / `SRT_REJX_*` code from
/// `srt_getrejectreason`, or one of the negative local-setup codes
/// ([`TransportError::Connect`](crate::TransportError::Connect) carries them:
/// `-1` resolve, `-2` socket, `-4` sockopt). Negative/unlisted codes are
/// transient.
#[must_use]
pub fn reason_is_permanent(reason: i32) -> bool {
    // Internal SRT_REJ_* codes that will not self-heal. (SRT_REJ_CRYPTO is
    // omitted to match ceracoder's default build, where it is gated behind
    // ENABLE_AEAD_API_PREVIEW.)
    const PERMANENT_INTERNAL: [ffi::SRT_REJECT_REASON; 9] = [
        ffi::SRT_REJECT_REASON_SRT_REJ_ROGUE,
        ffi::SRT_REJECT_REASON_SRT_REJ_VERSION,
        ffi::SRT_REJECT_REASON_SRT_REJ_RDVCOOKIE,
        ffi::SRT_REJECT_REASON_SRT_REJ_BADSECRET,
        ffi::SRT_REJECT_REASON_SRT_REJ_UNSECURE,
        ffi::SRT_REJECT_REASON_SRT_REJ_MESSAGEAPI,
        ffi::SRT_REJECT_REASON_SRT_REJ_CONGESTION,
        ffi::SRT_REJECT_REASON_SRT_REJ_FILTER,
        ffi::SRT_REJECT_REASON_SRT_REJ_GROUP,
    ];
    // Predefined access-control rejects (the server said no on purpose).
    const PERMANENT_ACCESS: [u32; 7] = [
        ffi::SRT_REJX_BAD_REQUEST,
        ffi::SRT_REJX_UNAUTHORIZED,
        ffi::SRT_REJX_FORBIDDEN,
        ffi::SRT_REJX_NOTFOUND,
        ffi::SRT_REJX_BAD_MODE,
        ffi::SRT_REJX_UNACCEPTABLE,
        ffi::SRT_REJX_CONFLICT,
    ];

    if reason < 0 {
        return false;
    }
    let reason = reason as u32;
    PERMANENT_INTERNAL.contains(&reason) || PERMANENT_ACCESS.contains(&reason)
}

/// Injectable clock for the reconnect driver, so backoff *timing* is assertable.
/// Production uses [`RealClock`]; tests substitute a recording clock to prove the
/// driver waits the exponential schedule without real sleeps.
pub trait Clock {
    /// Wait `dur` before the next connect attempt.
    fn sleep(&self, dur: Duration);
}

/// The production clock: a plain `CLOCK_MONOTONIC` sleep.
#[derive(Debug, Clone, Copy, Default)]
pub struct RealClock;

impl Clock for RealClock {
    fn sleep(&self, dur: Duration) {
        std::thread::sleep(dur);
    }
}

mod schedule;

pub use schedule::{ReconnectEpisode, ReconnectSchedule, ReconnectStep};

/// Outcome of driving one reconnect episode to completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconnectOutcome {
    /// A connect attempt succeeded after `attempts` tries.
    Reconnected { attempts: i32 },
    /// The bounded window was exhausted after `attempts` tries → clean exit.
    Exhausted { attempts: i32 },
    /// A permanent reject (`reason`) was hit → clean exit immediately.
    Permanent { reason: i32 },
}

/// Drive a full reconnect episode against an injectable clock and a `connect`
/// closure (the engine's `stop`+`start`). For each attempt it asks the controller
/// for the backoff, waits it on `clock`, then calls `connect`:
///   * `Ok(())`          → [`ReconnectOutcome::Reconnected`]
///   * `Err(permanent)`  → [`ReconnectOutcome::Permanent`] (no further retries)
///   * `Err(transient)`  → keep retrying until the window is exhausted
///
/// The recorded `clock.sleep` durations are exactly the exponential schedule,
/// which is what the timing test asserts.
///
/// This BLOCKS its caller for the whole window. Callers that must stay responsive
/// (cerastream's single supervision thread — see [`ReconnectSchedule`]) poll the
/// schedule directly instead; both drivers share the one policy implemented here.
pub fn drive_reconnect<C, F>(
    controller: &mut ReconnectController,
    clock: &C,
    mut connect: F,
) -> ReconnectOutcome
where
    C: Clock,
    F: FnMut() -> Result<(), i32>,
{
    let mut schedule = ReconnectSchedule::default();
    schedule.begin(controller);
    let mut now_ms: u64 = 0;
    loop {
        match schedule.poll(controller, now_ms) {
            ReconnectStep::Exhausted { attempts } => {
                return ReconnectOutcome::Exhausted { attempts }
            }
            ReconnectStep::Wait => {
                let wait = schedule
                    .next_attempt_at_ms()
                    .map_or(0, |at| at.saturating_sub(now_ms));
                clock.sleep(Duration::from_millis(wait));
                now_ms = now_ms.saturating_add(wait);
            }
            ReconnectStep::Attempt => match connect() {
                Ok(()) => {
                    let attempts = controller.attempt_count();
                    schedule.succeeded(controller);
                    return ReconnectOutcome::Reconnected { attempts };
                }
                Err(reason) if reason_is_permanent(reason) => {
                    return ReconnectOutcome::Permanent { reason };
                }
                // Keep retrying within the bounded window.
                Err(transient) => controller.dial_failed(transient),
            },
        }
    }
}
