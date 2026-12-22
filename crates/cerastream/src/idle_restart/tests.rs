use super::*;
use crate::pipewire_watch::Steady;

const TICK: Duration = Duration::from_millis(200);
const MINUTE: u64 = 60;
const HOUR: u64 = 60 * MINUTE;

/// One engine on a simulated clock, whose seconds count from the engine's start.
struct Clock {
    policy: Policy,
    start: Instant,
    at: Duration,
}

impl Clock {
    fn new(in_a_row: u32) -> Self {
        let start = Instant::now();
        Self {
            policy: Policy::new(start, SPACING, in_a_row),
            start,
            at: Duration::ZERO,
        }
    }

    fn at(&self, seconds: u64) -> Instant {
        self.start + Duration::from_secs(seconds)
    }

    /// Lost at a second, and answered every second since another one.
    fn seen(&self, lost: u64, answered: Option<u64>) -> Seen {
        self.lost(Loss::Restarted, lost, answered)
    }

    fn lost(&self, loss: Loss, lost: u64, answered: Option<u64>) -> Seen {
        let steady = answered.map(|first| Steady {
            first: self.at(first),
            last: self.at(first),
        });
        Seen {
            lost: Some((loss, self.at(lost))),
            steady,
        }
    }

    /// Tick up to `until` seconds and return the first restart with its second.
    fn run(&mut self, until: u64, seen: Seen, idle: bool) -> Option<(u64, Restart)> {
        while self.at < Duration::from_secs(until) {
            let now = self.start + self.at;
            let mut seen = seen;
            seen.steady =
                seen.steady
                    .filter(|run| run.first <= now)
                    .map(|Steady { first, .. }| Steady {
                        first,
                        last: first + Duration::from_secs((now - first).as_secs()),
                    });
            if let Some(restart) = self.policy.decide(now, seen, || idle) {
                return Some((self.at.as_secs(), restart));
            }
            self.at += TICK;
        }
        None
    }
}

const fn restart(loss: Loss, in_a_row: u32) -> Restart {
    Restart { loss, in_a_row }
}

#[test]
fn an_engine_that_kept_pipewire_never_restarts() {
    let mut clock = Clock::new(0);
    let seen = Seen {
        lost: None,
        ..clock.seen(0, Some(0))
    };
    assert_eq!(clock.run(2 * HOUR, seen, true), None);
}

/// A stall that no connection ended, while the engine is live: Stop finds nothing to do.
#[test]
fn a_late_answer_during_a_stream_restarts_nothing_after_it() {
    let mut clock = Clock::new(0);
    let answered = |clock: &Clock, since| Seen {
        lost: None,
        ..clock.seen(0, since)
    };
    assert_eq!(clock.run(400, answered(&clock, Some(0)), false), None);
    assert_eq!(clock.run(410, answered(&clock, None), false), None);
    assert_eq!(clock.run(420, answered(&clock, Some(410)), false), None);
    assert_eq!(clock.run(2 * HOUR, answered(&clock, Some(410)), true), None);
}

#[test]
fn it_waits_for_fifteen_steady_seconds() {
    let mut clock = Clock::new(0);
    assert_eq!(clock.run(400, clock.seen(350, None), true), None);
    assert_eq!(
        clock.run(500, clock.seen(350, Some(400)), true),
        Some((415, restart(Loss::Restarted, 1)))
    );
}

#[test]
fn an_unsteady_pipewire_starts_the_fifteen_seconds_again() {
    let mut clock = Clock::new(0);
    for from in (400..600).step_by(16) {
        assert_eq!(clock.run(from + 14, clock.seen(20, Some(from)), true), None);
        assert_eq!(clock.run(from + 16, clock.seen(20, None), true), None);
    }
}

/// The question asked in the fourteenth second is still open.
#[test]
fn fifteen_seconds_without_the_last_answer_are_not_steady() {
    let mut clock = Clock::new(0);
    let first = clock.at(400);
    let lost = Some((Loss::Restarted, clock.at(20)));
    let mut due = |now, answered| {
        let last = first + Duration::from_secs(answered);
        let steady = Some(Steady { first, last });
        let now = first + Duration::from_secs(now);
        let seen = Seen { lost, steady };
        clock.policy.decide(now, seen, || true).is_some()
    };
    assert!(!due(0, 0));
    assert!(!due(15, 14));
    assert!(!due(16, 14));
    assert!(due(16, 15));
}

#[test]
fn a_busy_engine_never_restarts_and_an_idle_one_waits_five_more_seconds() {
    let mut clock = Clock::new(0);
    let seen = clock.seen(10, Some(20));
    assert_eq!(clock.run(4000, seen, false), None);
    assert_eq!(clock.run(4003, seen, true), None);
    assert_eq!(clock.run(4010, seen, false), None);
    assert_eq!(
        clock.run(4100, seen, true),
        Some((4015, restart(Loss::Restarted, 1)))
    );
}

/// Whatever the loss was and whatever happened before, a steady PipeWire is worth it.
#[test]
fn every_loss_restarts_an_engine_of_every_age() {
    for loss in [Loss::Restarted, Loss::Absent, Loss::Unanswered] {
        for (in_a_row, minutes) in [(0, 5), (1, 10), (2, 20), (3, 40), (4, 60), (5, 60)] {
            let mut clock = Clock::new(in_a_row);
            let seen = clock.lost(loss, 3, Some(4));
            assert_eq!(
                clock.run(2 * HOUR, seen, true),
                Some((minutes * MINUTE, restart(loss, in_a_row + 1)))
            );
        }
    }
}

/// Until which second PipeWire answers steadily since which one.
type Part = (u64, Option<u64>);

/// A loss counts whatever PipeWire does after it: the plugin may hang on a daemon that
/// is long gone, and no answer to the watch says otherwise.
#[test]
fn nothing_after_a_loss_takes_it_back() {
    let sequences: [(&str, Loss, &[Part]); 5] = [
        (
            "PipeWire thaws after the providers gave up, and is restarted later",
            Loss::Unanswered,
            &[(20, None), (40, Some(20)), (50, None), (HOUR, Some(50))],
        ),
        (
            "PipeWire never answers, dies, and another one comes",
            Loss::Unanswered,
            &[(200, None), (HOUR, Some(200))],
        ),
        (
            "the watch connected too late to see the plugin's daemon die",
            Loss::Unanswered,
            &[(3, None), (HOUR, Some(3))],
        ),
        (
            "PipeWire was absent, came, and is restarted twice",
            Loss::Absent,
            &[(30, Some(9)), (40, None), (60, Some(40)), (HOUR, Some(65))],
        ),
        (
            "PipeWire is restarted twice",
            Loss::Restarted,
            &[(40, Some(9)), (50, None), (HOUR, Some(50))],
        ),
    ];
    for (name, loss, parts) in sequences {
        for (in_a_row, spacing) in [(0, 300), (1, 600), (4, HOUR)] {
            let mut clock = Clock::new(in_a_row);
            let left = parts.iter().find_map(|&(until, answered)| {
                clock.run(until + 1, clock.lost(loss, 2, answered), true)
            });
            let expected = Some((spacing, restart(loss, in_a_row + 1)));
            assert_eq!(left, expected, "{name}, restart {in_a_row}");
        }
    }
}

#[test]
fn the_spacing_has_a_cap_and_no_overflow() {
    for in_a_row in [31, 32, u32::MAX] {
        let mut clock = Clock::new(in_a_row);
        let seen = clock.seen(3, Some(4));
        assert_eq!(
            clock.run(2 * HOUR, seen, true),
            Some((HOUR, restart(Loss::Restarted, in_a_row.saturating_add(1))))
        );
    }
}

#[test]
fn an_engine_that_kept_pipewire_for_its_spacing_ends_the_row() {
    for (lost, in_a_row) in [(20 * MINUTE, 3), (20 * MINUTE + 1, 1)] {
        let mut clock = Clock::new(2);
        let seen = clock.seen(lost, Some(lost + 5));
        assert_eq!(
            clock.run(HOUR, seen, true),
            Some((lost + 20, restart(Loss::Restarted, in_a_row)))
        );
    }
}

/// How long the row was counts at the loss, not at the restart that a stream put off.
#[test]
fn a_stream_does_not_end_the_row() {
    let mut clock = Clock::new(1);
    let seen = clock.seen(MINUTE, Some(2 * MINUTE));
    assert_eq!(clock.run(3 * HOUR, seen, false), None);
    assert_eq!(
        clock.run(4 * HOUR, seen, true),
        Some((3 * HOUR + 5, restart(Loss::Restarted, 2)))
    );
}

/// PipeWire comes and goes for a day: `up` seconds there, 5 s away. Returns how long
/// each engine ran, over the marker between two of them.
fn flap(up: u64) -> Vec<u64> {
    let dir = tempfile::tempdir().expect("a directory");
    let marker = dir.path().join("engine").with_extension(MARKER);
    let boot = Instant::now();
    let period = up + 5;
    let mut engines = Vec::new();
    let mut start = 0;
    while start < 24 * HOUR {
        let since_boot = Duration::from_secs(start);
        let mut policy = Policy::new(boot + since_boot, SPACING, take_marker(&marker, since_boot));
        let mut seen = Seen::default();
        let left = (start..start + 2 * HOUR).find_map(|second| {
            let now = boot + Duration::from_secs(second);
            let phase = second % period;
            if phase >= up {
                seen.steady = None;
                seen.lost.get_or_insert((Loss::Restarted, now));
            } else {
                let first = seen.steady.map_or(now, |run| run.first);
                seen.steady = Some(Steady { first, last: now });
            }
            let restart = policy.decide(now, seen, || true)?;
            Some((second, restart.in_a_row))
        });
        let (second, in_a_row) = left.expect("an engine that never restarts");
        write_marker(&marker, Duration::from_secs(second), in_a_row).expect("a marker");
        engines.push(second - start);
        start = second + 6;
    }
    engines
}

#[test]
fn a_flapping_pipewire_restarts_the_engine_ever_less_often_down_to_once_an_hour() {
    for up in [16, 25, 60, 200] {
        let engines = flap(up);
        let minutes = |seconds: u64| seconds * MINUTE;
        let expected = [5, 10, 20, 40, 60, 60, 60].map(minutes);
        assert!(engines.len() > expected.len());
        for (at, ran) in engines.iter().enumerate() {
            let least = *expected.get(at).unwrap_or(&HOUR);
            assert!(
                (least..least + up + 20).contains(ran),
                "every {up} s, engine {at}: {engines:?}"
            );
        }
    }
    // Too short to be steady, so nothing is won by a restart.
    let mut clock = Clock::new(0);
    assert_eq!(clock.run(HOUR, clock.seen(14, None), true), None);
}

/// One loss an hour is no flapping: the meter is back within seconds each time.
#[test]
fn single_losses_are_answered_at_once_every_time() {
    let engines = flap(HOUR);
    for ran in engines {
        assert!(ran.abs_diff(HOUR) <= 20, "{ran}");
    }
}

#[test]
fn only_an_engine_that_left_leaves_a_count() {
    let dir = tempfile::tempdir().expect("a directory");
    let marker = dir.path().join("engine").with_extension(MARKER);
    let mut count = Count {
        marker: marker.clone(),
        told: false,
    };
    assert!(!count.hand_over(3, false, || false));
    assert!(!marker.exists(), "a Start came first");
    let counted_before = || take_marker(&marker, uptime()) == 3;
    assert!(count.hand_over(3, false, counted_before));
    assert!(count.hand_over(4, false, || true));
    assert_eq!(take_marker(&marker, uptime()), 4);
}

/// Otherwise every engine would be the first in its row, with the shortest spacing.
#[test]
fn a_restart_that_cannot_be_counted_waits_for_the_longest_spacing() {
    let dir = tempfile::tempdir().expect("a directory");
    let marker = dir.path().join("missing").join("engine");
    let mut count = Count {
        marker: marker.clone(),
        told: false,
    };
    assert!(!count.hand_over(1, false, || panic!("the engine was closed")));
    assert!(count.told);
    std::fs::create_dir(dir.path().join("missing")).expect("a directory");
    assert!(count.hand_over(2, false, || true), "it can be by now");
    assert_eq!(take_marker(&marker, uptime()), 2);
    std::fs::remove_dir(dir.path().join("missing")).expect("an empty directory");
    assert!(count.hand_over(1, true, || true));
    assert!(!count.hand_over(1, true, || false));

    let clock = Clock::new(0);
    assert!(!clock.policy.may_go_uncounted(clock.at(HOUR - 1)));
    assert!(clock.policy.may_go_uncounted(clock.at(HOUR)));
}

#[test]
fn the_marker_counts_once_and_only_for_the_next_start() {
    let dir = tempfile::tempdir().expect("a directory");
    let marker = dir.path().join("engine").with_extension(MARKER);
    let written = Duration::from_secs(1000);
    let take = |now| {
        let taken = take_marker(&marker, now);
        assert!(!marker.exists());
        assert_eq!(take_marker(&marker, now), 0, "used up");
        taken
    };
    for (now, count) in [
        (written, 3),
        (written + RESPAWN, 3),
        // A later start is another engine's, an earlier one from another boot.
        (written + RESPAWN + Duration::from_secs(1), 0),
        (Duration::from_secs(999), 0),
    ] {
        write_marker(&marker, written, 3).expect("a marker");
        assert_eq!(take(now), count, "{now:?}");
    }
    for damaged in ["", "1000000", "1000000 ", "soon 3", "-1 3", "1000000 -3"] {
        std::fs::write(&marker, damaged).expect("the test's own setup");
        assert_eq!(take(written), 0, "{damaged}");
    }
}
