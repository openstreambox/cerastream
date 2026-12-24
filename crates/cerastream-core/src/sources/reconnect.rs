//! Bounded-retry-with-backoff supervision for the SRT loopback ingest pull.
//!
//! The `srtsrc` caller built by [`super::spec::InputKind::SrtIngest`] sets
//! `auto-reconnect=true` + `wait-for-connection=false`, so at the GStreamer level
//! it already keeps dialing MediaMTX, about five times a second (the engine paces
//! it in `engine/network/srt_retry.rs`) — matching the old `udpsrc` passive
//! semantics but as an ACTIVE caller. This module is the supervision layer
//! ABOVE that element-level behaviour: when the pull LEG itself fails to come up
//! (MediaMTX down at start, the `publish/live` path absent, a hard error posted on
//! the bus), the supervisor re-tries bringing it up with exponential backoff and a
//! bounded attempt window, then defers to the outer watchdog restart.
//!
//! It is a PURE state machine — the source-element lifecycle is injected as a
//! closure and the wait is an injectable [`Clock`], so the retry/backoff schedule
//! is asserted with a stubbed lifecycle and no real GStreamer or sleeps. It has no
//! `gst` dependency and mirrors the shape of the egress
//! `cerastream-transport::reconnect` controller without coupling the two crates.

use std::time::Duration;

/// First backoff (500 ms) for the SRT loopback pull supervisor.
pub const SRT_INGEST_RECONNECT_BASE_MS: u32 = 500;
/// Backoff cap (8 s) — the schedule saturates here.
pub const SRT_INGEST_RECONNECT_MAX_MS: u32 = 8_000;
/// Bounded attempt window before the supervisor gives up and hands restart
/// authority to the outer watchdog (systemd `Restart=on-failure`).
pub const SRT_INGEST_RECONNECT_MAX_ATTEMPTS: u32 = 12;

/// One attempt to bring the `srtsrc` pull leg up to a live, data-producing state —
/// the source-element lifecycle step the supervisor retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceStartAttempt {
    /// The leg reached PLAYING and the caller connected — recovered.
    Up,
    /// The leg failed to come up (MediaMTX down / stream absent) — retry.
    Down,
}

/// Outcome of driving one reconnect episode to completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceReconnectOutcome {
    /// The pull leg came up after `attempts` tries (the publisher appeared).
    Recovered { attempts: u32 },
    /// The bounded window was exhausted after `attempts` tries → defer to watchdog.
    Exhausted { attempts: u32 },
}

/// Injectable clock for the reconnect driver, so backoff *timing* is assertable.
/// Production uses [`RealClock`]; tests substitute a recording clock to prove the
/// driver waits the exponential schedule without real sleeps.
pub trait Clock {
    /// Wait `dur` before the next source-start attempt.
    fn sleep(&self, dur: Duration);
}

/// The production clock: a plain monotonic sleep.
#[derive(Debug, Clone, Copy, Default)]
pub struct RealClock;

impl Clock for RealClock {
    fn sleep(&self, dur: Duration) {
        std::thread::sleep(dur);
    }
}

/// The bounded exponential-backoff policy for the SRT ingest pull supervisor.
#[derive(Debug, Clone, Copy)]
pub struct SrtIngestReconnect {
    base_ms: u32,
    max_ms: u32,
    max_attempts: u32,
}

impl SrtIngestReconnect {
    /// Construct with explicit bounds. `max_ms` is clamped up to `base_ms` so the
    /// cap can never sit below the first backoff.
    #[must_use]
    pub fn new(base_ms: u32, max_ms: u32, max_attempts: u32) -> Self {
        Self {
            base_ms,
            max_ms: max_ms.max(base_ms),
            max_attempts,
        }
    }

    /// The shipped defaults (500 ms base, 8 s cap, 12-attempt window).
    #[must_use]
    pub fn with_defaults() -> Self {
        Self::new(
            SRT_INGEST_RECONNECT_BASE_MS,
            SRT_INGEST_RECONNECT_MAX_MS,
            SRT_INGEST_RECONNECT_MAX_ATTEMPTS,
        )
    }

    /// The bounded attempt window.
    #[must_use]
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// Backoff for a 1-indexed `attempt`: overflow-safe `min(base * 2^(n-1), cap)`.
    #[must_use]
    pub fn backoff_for(&self, attempt: u32) -> Duration {
        if attempt <= 1 {
            return Duration::from_millis(u64::from(self.base_ms.min(self.max_ms)));
        }
        let mut backoff = u64::from(self.base_ms);
        let cap = u64::from(self.max_ms);
        for _ in 1..attempt {
            backoff <<= 1;
            if backoff >= cap {
                return Duration::from_millis(cap);
            }
        }
        Duration::from_millis(backoff)
    }
}

/// Drive a full reconnect episode against an injectable `clock` and a
/// `start_source` closure (the engine's tear-down + re-splice of the pull leg).
/// Each iteration waits the exponential backoff on `clock`, then attempts the
/// source-element lifecycle:
///   * [`SourceStartAttempt::Up`]   → [`SourceReconnectOutcome::Recovered`]
///   * [`SourceStartAttempt::Down`] → retry until the bounded window is exhausted
///     ([`SourceReconnectOutcome::Exhausted`]).
pub fn drive_source_reconnect<C, F>(
    policy: &SrtIngestReconnect,
    clock: &C,
    mut start_source: F,
) -> SourceReconnectOutcome
where
    C: Clock,
    F: FnMut() -> SourceStartAttempt,
{
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        clock.sleep(policy.backoff_for(attempt));
        match start_source() {
            SourceStartAttempt::Up => {
                return SourceReconnectOutcome::Recovered { attempts: attempt }
            }
            SourceStartAttempt::Down => {
                if attempt >= policy.max_attempts() {
                    return SourceReconnectOutcome::Exhausted { attempts: attempt };
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[derive(Default)]
    struct RecordingClock {
        waits_ms: RefCell<Vec<u64>>,
    }

    impl Clock for RecordingClock {
        fn sleep(&self, dur: Duration) {
            self.waits_ms.borrow_mut().push(dur.as_millis() as u64);
        }
    }

    impl RecordingClock {
        fn recorded(&self) -> Vec<u64> {
            self.waits_ms.borrow().clone()
        }
    }

    #[test]
    fn backoff_is_exponential_and_capped() {
        let policy = SrtIngestReconnect::with_defaults();
        assert_eq!(policy.backoff_for(1), Duration::from_millis(500));
        assert_eq!(policy.backoff_for(2), Duration::from_millis(1000));
        assert_eq!(policy.backoff_for(3), Duration::from_millis(2000));
        assert_eq!(policy.backoff_for(4), Duration::from_millis(4000));
        assert_eq!(policy.backoff_for(5), Duration::from_millis(8000));
        assert_eq!(policy.backoff_for(6), Duration::from_millis(8000));
        assert_eq!(policy.backoff_for(99), Duration::from_millis(8000));
    }

    #[test]
    fn recovers_when_publisher_appears_after_a_few_attempts() {
        let policy = SrtIngestReconnect::with_defaults();
        let clock = RecordingClock::default();
        let mut seen = 0u32;
        let outcome = drive_source_reconnect(&policy, &clock, || {
            seen += 1;
            if seen < 4 {
                SourceStartAttempt::Down
            } else {
                SourceStartAttempt::Up
            }
        });
        assert_eq!(outcome, SourceReconnectOutcome::Recovered { attempts: 4 });
        assert_eq!(clock.recorded(), vec![500, 1000, 2000, 4000]);
    }

    #[test]
    fn recovers_on_the_first_attempt_when_publisher_is_already_up() {
        let policy = SrtIngestReconnect::with_defaults();
        let clock = RecordingClock::default();
        let outcome = drive_source_reconnect(&policy, &clock, || SourceStartAttempt::Up);
        assert_eq!(outcome, SourceReconnectOutcome::Recovered { attempts: 1 });
        assert_eq!(clock.recorded(), vec![500]);
    }

    #[test]
    fn exhausts_bounded_window_when_publisher_never_appears() {
        let policy = SrtIngestReconnect::new(500, 8_000, 5);
        let clock = RecordingClock::default();
        let outcome = drive_source_reconnect(&policy, &clock, || SourceStartAttempt::Down);
        assert_eq!(outcome, SourceReconnectOutcome::Exhausted { attempts: 5 });
        assert_eq!(clock.recorded(), vec![500, 1000, 2000, 4000, 8000]);
    }

    #[test]
    fn cap_is_never_below_base() {
        let policy = SrtIngestReconnect::new(2_000, 500, 3);
        assert_eq!(policy.backoff_for(1), Duration::from_millis(2000));
        assert_eq!(policy.backoff_for(2), Duration::from_millis(2000));
    }
}
