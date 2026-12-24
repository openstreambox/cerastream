//! SRT reconnect state-machine parity tests.
//!
//! The eight cmocka cases in `ceracoder/tests/test_reconnect.c` (ADR-0005) are
//! transcribed 1:1 below; the C asserts and the Rust asserts line up
//! statement-for-statement so the ported [`ReconnectController`] is provably the
//! same machine. Three Rust-only cases drive the controller through
//! [`drive_reconnect`] against an injectable [`Clock`] to assert backoff *timing*
//! (the test-header requirement) without real sleeps.
//!
//! cmocka test (C)                              → cargo test (Rust)
//! --------------------------------------------------------------------------
//! test_backoff_exponential_progression         → backoff_exponential_progression
//! test_controller_backoff_sequence             → controller_backoff_sequence
//! test_transient_failure_then_success          → transient_failure_then_success
//! test_window_exhaustion_signals_clean_exit     → window_exhaustion_signals_clean_exit
//! test_unlimited_never_exhausts                → unlimited_never_exhausts
//! test_success_resets_bounded_window           → success_resets_bounded_window
//! test_reason_classification                   → reason_classification
//! test_custom_backoff_bounds                   → custom_backoff_bounds
//! (Rust-only, injectable clock)                → driver_waits_exponential_schedule_with_injectable_clock
//! (Rust-only, injectable clock)                → driver_exhausts_bounded_window_then_signals_exit
//! (Rust-only, injectable clock)                → driver_permanent_reject_exits_immediately

use std::sync::Mutex;
use std::time::Duration;

use cerastream_transport::{
    backoff_for_attempt, drive_reconnect, reason_is_permanent, Clock, ReconnectController,
    ReconnectEpisode, ReconnectOutcome, ReconnectSchedule, ReconnectState, ReconnectStep,
    SrtTransport, Transport, RECONNECT_DEFAULT_BASE_MS, RECONNECT_DEFAULT_MAX_ATTEMPTS,
    RECONNECT_DEFAULT_MAX_MS, RECONNECT_UNLIMITED,
};

// SRT reject-reason wire values (mirror `<srt/srt.h>` enum + `<srt/access_control.h>`
// `#define`s). Named here so the classification test reads like the C original
// rather than a wall of magic numbers.
const SRT_REJ_UNKNOWN: i32 = 0;
const SRT_REJ_SYSTEM: i32 = 1;
const SRT_REJ_PEER: i32 = 2;
const SRT_REJ_RESOURCE: i32 = 3;
const SRT_REJ_VERSION: i32 = 8;
const SRT_REJ_BADSECRET: i32 = 10;
const SRT_REJ_TIMEOUT: i32 = 16;
const SRT_REJX_BAD_REQUEST: i32 = 1400;
const SRT_REJX_UNAUTHORIZED: i32 = 1401;
const SRT_REJX_FORBIDDEN: i32 = 1403;
const SRT_REJX_CONFLICT: i32 = 1409;

/// `test_backoff_exponential_progression`: 1s → 2s → 4s → … saturating at 30s,
/// never overflowing.
#[test]
fn backoff_exponential_progression() {
    let base = RECONNECT_DEFAULT_BASE_MS; // 1000
    let cap = RECONNECT_DEFAULT_MAX_MS; // 30000

    assert_eq!(backoff_for_attempt(base, cap, 1), 1000);
    assert_eq!(backoff_for_attempt(base, cap, 2), 2000);
    assert_eq!(backoff_for_attempt(base, cap, 3), 4000);
    assert_eq!(backoff_for_attempt(base, cap, 4), 8000);
    assert_eq!(backoff_for_attempt(base, cap, 5), 16000);
    // 32000 would exceed the cap -> saturates at 30000
    assert_eq!(backoff_for_attempt(base, cap, 6), 30000);
    assert_eq!(backoff_for_attempt(base, cap, 7), 30000);
    // A large attempt count must stay clamped, never overflow
    assert_eq!(backoff_for_attempt(base, cap, 1000), 30000);
}

/// `test_controller_backoff_sequence`: the live controller hands out the same
/// schedule; the per-episode attempt counter advances monotonically.
#[test]
fn controller_backoff_sequence() {
    let mut rc = ReconnectController::new(0, 0, RECONNECT_UNLIMITED);
    rc.begin();

    let expected = [1000i64, 2000, 4000, 8000, 16000, 30000, 30000];
    for (i, exp) in expected.iter().enumerate() {
        let backoff = rc.next_backoff_ms();
        assert_eq!(backoff, *exp);
        assert_eq!(rc.attempt_count(), (i + 1) as i32);
        assert!(rc.is_reconnecting());
    }
}

/// `test_transient_failure_then_success`: drop → back off → reconnect → reset
/// episode, bump the cumulative reconnect counter across episodes.
#[test]
fn transient_failure_then_success() {
    let mut rc = ReconnectController::new(0, 0, RECONNECT_UNLIMITED);
    assert_eq!(rc.state(), ReconnectState::Connected);
    assert!(!rc.is_reconnecting());
    assert_eq!(rc.total_reconnects(), 0);

    // Transient drop -> begin reconnecting
    rc.begin();
    assert!(rc.is_reconnecting());

    // First attempt backs off 1s (simulate fail), second backs off 2s (success)
    assert_eq!(rc.next_backoff_ms(), 1000);
    assert_eq!(rc.next_backoff_ms(), 2000);
    rc.succeeded();

    // Back to healthy, episode reset, total incremented
    assert_eq!(rc.state(), ReconnectState::Connected);
    assert!(!rc.is_reconnecting());
    assert_eq!(rc.attempt_count(), 0);
    assert_eq!(rc.total_reconnects(), 1);

    // A later, independent drop restarts the backoff from the base; the
    // cumulative counter keeps climbing across episodes.
    rc.begin();
    assert_eq!(rc.next_backoff_ms(), 1000);
    rc.succeeded();
    assert_eq!(rc.total_reconnects(), 2);
}

/// `test_window_exhaustion_signals_clean_exit`: a bounded window hands out exactly
/// N backoffs then returns -1 and transitions to FAILED (caller clean-exits).
#[test]
fn window_exhaustion_signals_clean_exit() {
    let max_attempts = 3;
    let mut rc = ReconnectController::new(0, 0, max_attempts);
    rc.begin();

    // Exactly max_attempts non-negative backoffs (each a failed connect)
    for _ in 0..max_attempts {
        let backoff = rc.next_backoff_ms();
        assert!(backoff >= 0);
        assert_ne!(rc.state(), ReconnectState::Failed);
    }

    // Window exhausted -> -1 and FAILED
    assert_eq!(rc.next_backoff_ms(), -1);
    assert_eq!(rc.state(), ReconnectState::Failed);
    assert!(!rc.is_reconnecting());

    // Once FAILED, the machine stays terminal
    assert_eq!(rc.next_backoff_ms(), -1);
    assert_eq!(rc.state(), ReconnectState::Failed);
}

/// `test_unlimited_never_exhausts`: an unlimited policy absorbs a persistently
/// flaky link in-process rather than exiting.
#[test]
fn unlimited_never_exhausts() {
    let mut rc = ReconnectController::new(0, 0, RECONNECT_UNLIMITED);
    rc.begin();

    for _ in 0..1000 {
        let backoff = rc.next_backoff_ms();
        assert!(backoff >= 0);
        assert!(backoff <= i64::from(RECONNECT_DEFAULT_MAX_MS));
    }
    assert_ne!(rc.state(), ReconnectState::Failed);
    assert!(rc.is_reconnecting());
}

/// `test_success_resets_bounded_window`: a success inside a bounded window resets
/// the attempt budget, so a later drop gets the full window again.
#[test]
fn success_resets_bounded_window() {
    let mut rc = ReconnectController::new(0, 0, 2); // tiny window: 2 attempts
    rc.begin();

    // Burn one attempt, then succeed
    assert_eq!(rc.next_backoff_ms(), 1000);
    rc.succeeded();
    assert_eq!(rc.attempt_count(), 0);

    // New episode still gets the full 2-attempt window
    rc.begin();
    assert!(rc.next_backoff_ms() >= 0); // attempt 1
    assert!(rc.next_backoff_ms() >= 0); // attempt 2
    assert_eq!(rc.next_backoff_ms(), -1); // exhausted
    assert_eq!(rc.state(), ReconnectState::Failed);
}

/// `test_reason_classification`: permanent rejects exit immediately; transient
/// ones (and negative local-setup codes) keep retrying.
#[test]
fn reason_classification() {
    // Permanent: server/peer rejected on purpose, will not self-heal
    assert!(reason_is_permanent(SRT_REJX_FORBIDDEN));
    assert!(reason_is_permanent(SRT_REJX_CONFLICT));
    assert!(reason_is_permanent(SRT_REJX_UNAUTHORIZED));
    assert!(reason_is_permanent(SRT_REJX_BAD_REQUEST));
    assert!(reason_is_permanent(SRT_REJ_VERSION));
    assert!(reason_is_permanent(SRT_REJ_BADSECRET));

    // Transient: keep retrying within the bounded window
    assert!(!reason_is_permanent(SRT_REJ_TIMEOUT));
    assert!(!reason_is_permanent(SRT_REJ_PEER));
    assert!(!reason_is_permanent(SRT_REJ_RESOURCE));
    assert!(!reason_is_permanent(SRT_REJ_SYSTEM));
    assert!(!reason_is_permanent(SRT_REJ_UNKNOWN));
    // srt_client_connect()'s local-setup negative codes are transient
    assert!(!reason_is_permanent(-1)); // DNS resolve
    assert!(!reason_is_permanent(-2)); // socket open
    assert!(!reason_is_permanent(-4)); // sockopt
}

/// `test_custom_backoff_bounds`: a non-default schedule is honored end to end.
#[test]
fn custom_backoff_bounds() {
    let mut rc = ReconnectController::new(500, 4000, RECONNECT_UNLIMITED); // 0.5s base, 4s cap
    rc.begin();

    assert_eq!(rc.next_backoff_ms(), 500);
    assert_eq!(rc.next_backoff_ms(), 1000);
    assert_eq!(rc.next_backoff_ms(), 2000);
    assert_eq!(rc.next_backoff_ms(), 4000);
    assert_eq!(rc.next_backoff_ms(), 4000); // capped
}

/// A clock that records every requested sleep instead of waiting — lets the
/// backoff *schedule* the driver enforces be asserted deterministically.
#[derive(Default)]
struct RecordingClock {
    sleeps: Mutex<Vec<Duration>>,
}

impl Clock for RecordingClock {
    fn sleep(&self, dur: Duration) {
        self.sleeps.lock().unwrap().push(dur);
    }
}

/// Injectable-clock timing: three transient failures then success must make the
/// driver wait exactly 1s, 2s, 4s, 8s in order before the 4th (successful) try.
#[test]
fn driver_waits_exponential_schedule_with_injectable_clock() {
    let mut rc = ReconnectController::new(0, 0, RECONNECT_UNLIMITED);
    let clock = RecordingClock::default();

    let mut remaining_failures = 3;
    let outcome = drive_reconnect(&mut rc, &clock, || {
        if remaining_failures > 0 {
            remaining_failures -= 1;
            Err(SRT_REJ_TIMEOUT) // transient
        } else {
            Ok(())
        }
    });

    assert_eq!(outcome, ReconnectOutcome::Reconnected { attempts: 4 });
    assert_eq!(
        *clock.sleeps.lock().unwrap(),
        vec![
            Duration::from_millis(1000),
            Duration::from_millis(2000),
            Duration::from_millis(4000),
            Duration::from_millis(8000),
        ]
    );
    assert_eq!(rc.total_reconnects(), 1);
}

/// Injectable-clock timing: a never-recovering link exhausts a 3-attempt window,
/// waiting 1s, 2s, 4s, then signals a clean exit (FAILED).
#[test]
fn driver_exhausts_bounded_window_then_signals_exit() {
    let mut rc = ReconnectController::new(0, 0, 3);
    let clock = RecordingClock::default();

    let outcome = drive_reconnect(&mut rc, &clock, || Err(SRT_REJ_TIMEOUT));

    assert_eq!(outcome, ReconnectOutcome::Exhausted { attempts: 3 });
    assert_eq!(rc.state(), ReconnectState::Failed);
    assert_eq!(
        *clock.sleeps.lock().unwrap(),
        vec![
            Duration::from_millis(1000),
            Duration::from_millis(2000),
            Duration::from_millis(4000),
        ]
    );
}

/// Injectable-clock timing: a permanent reject exits after a single backoff with
/// no further retries (window untouched).
#[test]
fn driver_permanent_reject_exits_immediately() {
    let mut rc = ReconnectController::new(0, 0, RECONNECT_UNLIMITED);
    let clock = RecordingClock::default();

    let outcome = drive_reconnect(&mut rc, &clock, || Err(SRT_REJX_FORBIDDEN));

    assert_eq!(
        outcome,
        ReconnectOutcome::Permanent {
            reason: SRT_REJX_FORBIDDEN
        }
    );
    assert_eq!(clock.sleeps.lock().unwrap().len(), 1);
    assert_eq!(rc.total_reconnects(), 0);
}

/// REGRESSION (dead-receiver watchdog SIGABRT): the bounded window's CUMULATIVE
/// backoff is ~181 s, far past the unit's `WatchdogSec=90` and the default 90 s
/// `TimeoutStopSec`. cerastream drives reconnect from its single supervision
/// thread — the same thread that pets the watchdog and observes SIGTERM — so
/// sleeping the window out inside one call made systemd SIGABRT the engine
/// mid-window (no `WATCHDOG withheld` was ever logged, because the ping branch
/// was never reached) and turned `systemctl stop` into a 90 s stop-sigterm
/// timeout + SIGKILL. Polling the schedule must return on EVERY tick instead.
#[test]
fn schedule_never_blocks_a_window_that_outlives_the_watchdog() {
    const WATCHDOG_MS: u64 = 90_000;
    const SUPERVISION_TICK_MS: u64 = 200;

    let mut rc = ReconnectController::with_defaults();
    let mut schedule = ReconnectSchedule::default();
    schedule.begin(&mut rc);

    let mut now = 0;
    let mut attempts = 0;
    let mut turns = 0u64;
    let exhausted_at = loop {
        turns += 1;
        assert!(turns < 10_000, "schedule must terminate");
        match schedule.poll(&mut rc, now) {
            ReconnectStep::Exhausted { attempts: a } => {
                assert_eq!(a, RECONNECT_DEFAULT_MAX_ATTEMPTS);
                break now;
            }
            // Every transient attempt keeps the episode open.
            ReconnectStep::Attempt => attempts += 1,
            ReconnectStep::Wait => {}
        }
        now += SUPERVISION_TICK_MS;
    };

    assert_eq!(attempts, RECONNECT_DEFAULT_MAX_ATTEMPTS);
    assert!(
        exhausted_at > WATCHDOG_MS,
        "window ({exhausted_at} ms) must really outlive WatchdogSec, else this \
         test would not exercise the regression"
    );
    // The loop turned once per supervision tick for the whole window: control
    // came back ~900 times where the blocking driver returned exactly once.
    assert_eq!(turns, exhausted_at / SUPERVISION_TICK_MS + 1);
}

/// One `poll` yields AT MOST one connect attempt: the supervision loop can never
/// be made to run a second attempt without first getting control back.
#[test]
fn schedule_yields_at_most_one_attempt_per_poll() {
    let mut rc = ReconnectController::with_defaults();
    let mut schedule = ReconnectSchedule::default();
    schedule.begin(&mut rc);

    assert_eq!(schedule.poll(&mut rc, 0), ReconnectStep::Wait);
    assert_eq!(schedule.next_attempt_at_ms(), Some(1_000));
    assert_eq!(schedule.poll(&mut rc, 999), ReconnectStep::Wait);
    assert_eq!(schedule.poll(&mut rc, 1_000), ReconnectStep::Attempt);
    // The attempt is consumed: the next poll re-arms for the 2 s backoff.
    assert_eq!(schedule.poll(&mut rc, 1_000), ReconnectStep::Wait);
    assert_eq!(schedule.next_attempt_at_ms(), Some(3_000));
    assert_eq!(rc.attempt_count(), 2);
}

/// A reconnect request arriving mid-episode must not reset the attempt budget.
#[test]
fn schedule_begin_is_idempotent_within_an_episode() {
    let mut rc = ReconnectController::with_defaults();
    let mut schedule = ReconnectSchedule::default();
    schedule.begin(&mut rc);

    assert_eq!(schedule.poll(&mut rc, 0), ReconnectStep::Wait);
    assert_eq!(schedule.poll(&mut rc, 1_000), ReconnectStep::Attempt);
    schedule.begin(&mut rc);

    assert_eq!(rc.attempt_count(), 1, "budget preserved");
    assert!(schedule.is_active());
}

/// A due attempt held back stays due on later polls without spending another
/// backoff step, and outside an episode the hold changes nothing.
#[test]
fn schedule_hold_keeps_the_due_attempt_without_spending_the_budget() {
    let mut rc = ReconnectController::with_defaults();
    let mut schedule = ReconnectSchedule::default();
    schedule.hold_due(0);
    assert_eq!(schedule.next_attempt_at_ms(), None);
    schedule.begin(&mut rc);

    assert_eq!(schedule.poll(&mut rc, 0), ReconnectStep::Wait);
    assert_eq!(schedule.poll(&mut rc, 1_000), ReconnectStep::Attempt);
    schedule.hold_due(1_000);
    assert_eq!(schedule.poll(&mut rc, 1_020), ReconnectStep::Attempt);
    schedule.hold_due(1_020);
    assert_eq!(schedule.poll(&mut rc, 1_040), ReconnectStep::Attempt);

    assert_eq!(rc.attempt_count(), 1, "holding spends no attempt");
    // Once the held attempt is consumed, the schedule backs off as before.
    assert_eq!(schedule.poll(&mut rc, 1_040), ReconnectStep::Wait);
    assert_eq!(schedule.next_attempt_at_ms(), Some(3_040));
    assert_eq!(rc.attempt_count(), 2);
}

/// How long a dial takes and why it fails: nobody answers it within the feed's connect
/// timeout, or the receiver is busy and refuses it at once.
const UNANSWERED: (u64, i32) = (6_000, SRT_REJ_TIMEOUT);
const REFUSED: (u64, i32) = (0, 1000);

/// Run one episode in which a dial fails as `failure` says for the moment it starts.
/// Returns when each dial started and when the episode gave up, in ms after it opened.
fn dials_of(mut episode: ReconnectEpisode, failure: impl Fn(u64) -> (u64, i32)) -> (Vec<u64>, u64) {
    let (mut now, mut dials) = (0, Vec::new());
    episode.begin();
    loop {
        match episode.poll(now) {
            ReconnectStep::Wait => now = episode.next_attempt_at_ms().expect("a due attempt"),
            ReconnectStep::Attempt => {
                dials.push(now);
                let (dial_ms, reason) = failure(now);
                now += dial_ms;
                episode.dial_failed(reason);
            }
            ReconnectStep::Exhausted { .. } => return (dials, now),
        }
    }
}

fn srtla_feed() -> ReconnectEpisode {
    SrtTransport::srtla_feed()
        .expect("feed")
        .reconnect_episode()
}

/// The links under `srtla_send` can be back at any moment, so while nobody answers the
/// next dial is never far away.
#[test]
fn an_unanswered_srtla_feed_is_dialled_again_within_seconds() {
    let (dials, _) = dials_of(srtla_feed(), |_| UNANSWERED);
    let pauses = dials
        .windows(2)
        .map(|pair| pair[1] - pair[0] - UNANSWERED.0);
    assert_eq!(pauses.max(), Some(4_000), "dials at {dials:?} ms");
}

/// Five refusals within a minute make `srtla_rec` lock the sender's address out for
/// another minute, so a refused feed is asked no more often than any other receiver.
#[test]
fn a_refused_srtla_feed_keeps_the_default_pauses() {
    let (dials, _) = dials_of(srtla_feed(), |_| REFUSED);
    let (default_dials, _) = dials_of(ReconnectEpisode::default(), |_| REFUSED);
    assert_eq!(dials[..default_dials.len()], default_dials);
}

/// Whether the receiver refuses first and falls silent, or the other way round, and
/// whenever it changes: the feed is given up no earlier than under the default schedule.
#[test]
fn the_srtla_feed_is_given_up_no_earlier_than_by_default() {
    for change_ms in (0..=300_000).step_by(500) {
        for (first, then) in [(REFUSED, UNANSWERED), (UNANSWERED, REFUSED)] {
            let failure = |now| if now < change_ms { first } else { then };
            let (_, gave_up) = dials_of(srtla_feed(), failure);
            let (_, default_gave_up) = dials_of(ReconnectEpisode::default(), failure);
            assert!(
                gave_up >= default_gave_up,
                "{first:?} until {change_ms} ms, then {then:?}: gave up at {gave_up} ms, \
                 the default at {default_gave_up} ms"
            );
        }
    }
}

/// A receiver dialled directly keeps the long pauses whether it answers or not.
#[test]
fn a_direct_receiver_keeps_the_default_schedule() {
    for reason in [SRT_REJ_TIMEOUT, REFUSED.1] {
        let direct = SrtTransport::srt_direct()
            .expect("direct")
            .reconnect_episode();
        assert_eq!(
            dials_of(direct, |_| (0, reason)),
            (
                vec![
                    1_000, 3_000, 7_000, 15_000, 31_000, 61_000, 91_000, 121_000, 151_000, 181_000
                ],
                181_000
            )
        );
    }
}
