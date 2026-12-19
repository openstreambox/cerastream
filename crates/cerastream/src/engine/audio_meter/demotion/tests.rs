//! An HDMI input whose signal goes away and comes back while the meter is idle.
//!
//! The fake models what a board showed after a DPMS gap: PipeWire delivers again
//! once the signal returns, but a `pipewiresrc` that lived through the gap gives one
//! level and then nothing. Only a sidecar realized after the gap keeps delivering.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_core::preview::audio_lease::{REACQUIRE_TIMEOUT, RELEASE_TIMEOUT};
use cerastream_core::preview::{AudioLevel, MeterSidecar};
use cerastream_core::sources::DeviceRegistry;
use cerastream_ipc::events::Event;

use super::super::tests::{registry, TICK};
use super::super::{AudioMeter, SidecarFactory};
use super::{PREFERENCE_PROBE_MAX, SILENT_PROBE_WINDOW, SILENT_RETRY_WINDOW};

const HDMI: &str = "hw:CARD=hdmirx";
const ANALOG: &str = "hw:CARD=es8316";

/// Every open the factory was asked for: the card, and when.
type Opens = Vec<(String, Option<Instant>)>;

#[derive(Default)]
struct Bench {
    signal: Rc<Cell<bool>>,
    opened: Rc<RefCell<Opens>>,
    alive: Rc<Cell<usize>>,
    most_alive: Rc<Cell<usize>>,
    now: Cell<Option<Instant>>,
    /// Every release needs a second poll, as a live pipeline's NULL transition does.
    slow_release: Cell<bool>,
    /// The HDMI pipeline never reaches NULL.
    hdmi_release_stuck: Cell<bool>,
    /// The factory cannot realize the HDMI pipeline.
    hdmi_open_fails: Cell<bool>,
    /// How long a failing HDMI open holds the meter's loop before it gives up.
    /// The bench clock advances by this much inside the open.
    hdmi_open_stall: Cell<Duration>,
    /// How long the open in this tick held the meter's loop.
    stalled: Cell<Duration>,
    /// Every release reaches NULL this long after it began, on the bench clock,
    /// and the sidecar reports when it did.
    release_takes: Cell<Option<Duration>>,
}

struct Factory(Rc<Bench>);

struct Sidecar {
    bench: Rc<Bench>,
    hdmi: bool,
    open: bool,
    lived_through_gap: bool,
    gave_stale_level: bool,
    release_polled: bool,
    /// When this sidecar's release began and when it reaches NULL, under
    /// `release_takes`.
    release: Option<(Instant, Instant)>,
}

fn level() -> AudioLevel {
    AudioLevel::new(0, vec![-24.0, -25.0], vec![-11.0, -12.0])
}

impl MeterSidecar for Sidecar {
    fn open(&mut self) -> bool {
        self.open = true;
        true
    }

    fn close(&mut self) -> bool {
        self.open = false;
        true
    }

    fn poll_release(&mut self) -> bool {
        self.open = false;
        if self.hdmi && self.bench.hdmi_release_stuck.get() {
            return false;
        }
        if let Some(takes) = self.bench.release_takes.get() {
            let now = self.bench.now.get().expect("the bench clock runs");
            let (_, done) = *self.release.get_or_insert((now, now + takes));
            return now >= done;
        }
        let first = !std::mem::replace(&mut self.release_polled, true);
        !(first && self.bench.slow_release.get())
    }

    fn poll_level(&mut self) -> Option<AudioLevel> {
        if !self.open {
            return None;
        }
        if !self.hdmi {
            return Some(level());
        }
        if !self.bench.signal.get() {
            self.lived_through_gap = true;
            return None;
        }
        if !self.lived_through_gap {
            return Some(level());
        }
        // A pipeline from before the reconnect: one level, then nothing.
        if self.gave_stale_level {
            None
        } else {
            self.gave_stale_level = true;
            Some(level())
        }
    }

    fn is_open(&self) -> bool {
        self.open
    }

    fn released_at(&self) -> Option<Instant> {
        let now = self.bench.now.get()?;
        self.release
            .map(|(_, done)| done)
            .filter(|done| now >= *done)
    }
}

impl Drop for Sidecar {
    fn drop(&mut self) {
        self.bench.alive.set(self.bench.alive.get() - 1);
    }
}

impl SidecarFactory for Factory {
    type Sidecar = Sidecar;

    fn open(&mut self, _: AudioBackend, device: &str) -> Result<Sidecar, Option<Sidecar>> {
        let bench = &self.0;
        bench
            .opened
            .borrow_mut()
            .push((device.to_string(), bench.now.get()));
        if device == HDMI && bench.hdmi_open_fails.get() {
            let stall = bench.hdmi_open_stall.get();
            bench.now.set(bench.now.get().map(|now| now + stall));
            bench.stalled.set(stall);
            return Err(None);
        }
        bench.alive.set(bench.alive.get() + 1);
        bench
            .most_alive
            .set(bench.most_alive.get().max(bench.alive.get()));
        Ok(Sidecar {
            bench: Rc::clone(bench),
            hdmi: device == HDMI,
            open: true,
            lived_through_gap: false,
            gave_stale_level: false,
            release_polled: false,
            release: None,
        })
    }
}

struct Run {
    meter: AudioMeter<Factory>,
    bench: Rc<Bench>,
    registry: DeviceRegistry,
    now: Instant,
    /// Every published level: when, and from which card.
    levels: Vec<(Instant, Option<String>)>,
}

/// The longest pause between two levels of a card that is metering; the fake
/// delivers on every poll, so anything longer is a meter that stopped.
const MAX_LEVEL_GAP: Duration = Duration::from_millis(600);

impl Run {
    fn new(backend: AudioBackend, cards: &[(&str, &str)], preferred: Option<&str>) -> Self {
        let bench = Rc::new(Bench::default());
        bench.signal.set(true);
        let now = Instant::now();
        let mut meter = AudioMeter::with_factory(backend, Factory(Rc::clone(&bench)));
        meter.set_preferred_device(preferred.map(str::to_string));
        Self {
            meter,
            bench,
            registry: registry(cards, now),
            now,
            levels: Vec::new(),
        }
    }

    fn two_cards(backend: AudioBackend) -> Self {
        Self::new(
            backend,
            &[("a-analog", "es8316"), ("b-hdmi", "hdmirx")],
            Some(HDMI),
        )
    }

    /// Tick for `span`, returning the card of every published level and whether
    /// anything reported unavailable.
    fn ticks(&mut self, span: Duration) -> (Vec<Option<String>>, bool) {
        let mut cards = Vec::new();
        let mut unavailable = false;
        let end = self.now + span;
        while self.now < end {
            self.now += TICK;
            self.bench.now.set(Some(self.now));
            for event in self.meter.tick(&self.registry, self.now) {
                if let Event::AudioLevel {
                    source,
                    channels,
                    unavailable: gone,
                    ..
                } = event
                {
                    unavailable |= gone == Some(true);
                    if channels.is_some() {
                        let card = source.and_then(|source| source.identity);
                        self.levels.push((self.now, card.clone()));
                        cards.push(card);
                    }
                }
            }
            self.now += self.bench.stalled.take();
        }
        (cards, unavailable)
    }

    /// The signal goes off for `gap`, then comes back.
    fn gap(&mut self, gap: Duration) {
        self.bench.signal.set(false);
        self.ticks(gap);
        self.bench.signal.set(true);
    }

    /// How long after the signal returns the meter shows HDMI and keeps showing it,
    /// with no level from any other card, no `unavailable` and no pause longer
    /// than [`MAX_LEVEL_GAP`], for `hold`.
    fn time_to_sustained_hdmi(&mut self, watch: Duration, hold: Duration) -> Option<Duration> {
        let started = self.now;
        let mut held_since: Option<Instant> = None;
        let mut last_hdmi: Option<Instant> = None;
        while self.now.duration_since(started) < watch {
            let tick_start = self.now;
            let (cards, unavailable) = self.ticks(TICK);
            let hdmi_only = !unavailable
                && !cards.is_empty()
                && cards
                    .iter()
                    .all(|card| card.as_deref() == Some("card:hdmirx"));
            if hdmi_only {
                if last_hdmi.is_some_and(|at| self.now.duration_since(at) > MAX_LEVEL_GAP) {
                    held_since = None;
                }
                last_hdmi = Some(self.now);
                let since = *held_since.get_or_insert(tick_start);
                if self.now.duration_since(since) >= hold {
                    return Some(since.duration_since(started));
                }
            } else if !cards.is_empty()
                || unavailable
                || last_hdmi.is_none_or(|at| self.now.duration_since(at) > MAX_LEVEL_GAP)
            {
                held_since = None;
            }
        }
        None
    }

    /// The longest stretch without any published level since `from`.
    fn longest_silence_since(&self, from: Instant) -> Duration {
        let mut previous = from;
        let mut longest = Duration::ZERO;
        for (at, _) in self.levels.iter().filter(|(at, _)| *at > from) {
            longest = longest.max(at.duration_since(previous));
            previous = *at;
        }
        longest.max(self.now.duration_since(previous))
    }

    fn opens(&self) -> usize {
        self.bench.opened.borrow().len()
    }

    /// When each open of `device` was attempted after `from`.
    fn opens_of(&self, device: &str, from: Instant) -> Vec<Instant> {
        self.bench
            .opened
            .borrow()
            .iter()
            .filter_map(|(opened, at)| at.filter(|at| opened == device && *at > from))
            .collect()
    }
}

fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// One HDMI input on the PipeWire backend, idle, through a 10 s gap: the meter
/// held its retried sidecar open through the gap and that pipeline gives one
/// level after the reconnect, then stalls. The return earns a fresh sidecar.
#[test]
fn a_sole_pipewire_hdmi_meter_realizes_a_fresh_sidecar_after_a_reconnect() {
    let mut run = Run::new(AudioBackend::Pipewire, &[("a-hdmi", "hdmirx")], Some(HDMI));
    run.ticks(secs(5));
    run.gap(secs(10));
    let opens_through_gap = run.opens();
    assert_eq!(
        opens_through_gap, 2,
        "the gap costs one fresh-proxy retry, then the silent sidecar is held"
    );

    let back = run.time_to_sustained_hdmi(secs(40), secs(10));

    let back = back.expect("the meter must show HDMI again after the reconnect");
    assert!(
        back <= SILENT_PROBE_WINDOW + secs(1),
        "the stalled pipeline is replaced within one probe window, took {back:?}"
    );
    assert_eq!(
        run.opens(),
        opens_through_gap + 1,
        "exactly one fresh sidecar for the reconnect"
    );
    assert_eq!(run.bench.most_alive.get(), 1, "never two pipelines at once");
}

/// The one level a held pipeline gives after the reconnect counts even when the
/// next tick comes a whole probe window later (a busy engine thread).
#[test]
fn a_returning_level_seen_on_a_late_tick_still_earns_a_fresh_sidecar() {
    let mut run = Run::new(AudioBackend::Pipewire, &[("a-hdmi", "hdmirx")], Some(HDMI));
    run.ticks(secs(5));
    run.gap(secs(10));
    let opens_through_gap = run.opens();
    let (returned, _) = run.ticks(TICK);
    assert_eq!(returned.len(), 1, "the held pipeline's one level");

    run.now += SILENT_PROBE_WINDOW + secs(1);

    assert!(
        run.time_to_sustained_hdmi(secs(40), secs(10)).is_some(),
        "the late tick must still see the return"
    );
    assert_eq!(run.opens(), opens_through_gap + 1);
}

/// A long gap costs nothing beyond the first retry: the silent sidecar is held,
/// not reopened every window, until the source comes back.
#[test]
fn a_sole_pipewire_hdmi_meter_does_not_reopen_while_the_signal_stays_off() {
    let mut run = Run::new(AudioBackend::Pipewire, &[("a-hdmi", "hdmirx")], Some(HDMI));
    run.ticks(secs(5));
    run.gap(secs(300));
    assert_eq!(run.opens(), 2);

    assert!(run.time_to_sustained_hdmi(secs(40), secs(10)).is_some());
    assert_eq!(run.opens(), 3);
}

/// Two cards, the operator's pick is the HDMI input (the bench ROCK row): during
/// a 10 s gap the meter stands in with the analog jack, and once the signal is
/// back it returns to HDMI within one retry cycle instead of never.
#[test]
fn a_demoted_preferred_hdmi_card_wins_the_meter_back_after_a_reconnect() {
    for backend in [AudioBackend::Pipewire, AudioBackend::Alsa] {
        let mut run = Run::two_cards(backend);
        let (before, _) = run.ticks(secs(5));
        assert_eq!(
            before.last().cloned().flatten().as_deref(),
            Some("card:hdmirx")
        );
        let gap_start = run.now;
        run.gap(secs(10));

        let back = run.time_to_sustained_hdmi(secs(60), secs(10));

        let back = back.unwrap_or_else(|| panic!("{backend:?}: the meter never returned to HDMI"));
        assert!(
            back <= SILENT_RETRY_WINDOW + SILENT_PROBE_WINDOW * 2 + secs(1),
            "{backend:?}: back within one retry cycle, took {back:?}"
        );
        let retries = usize::from(backend == AudioBackend::Pipewire);
        assert_eq!(
            run.opens_of(ANALOG, gap_start).len(),
            1,
            "{backend:?}: the analog jack stood in once"
        );
        assert_eq!(
            run.opens_of(HDMI, gap_start).len(),
            1 + retries,
            "{backend:?}: one probe brought HDMI back"
        );
        assert_eq!(
            run.bench.most_alive.get(),
            1,
            "{backend:?}: never two pipelines at once"
        );
    }
}

/// While the preferred card stays off, each probe costs one open of each card,
/// and each probe that stays silent doubles the wait before the next, up to
/// [`PREFERENCE_PROBE_MAX`]. The analog jack meters between probes.
#[test]
fn a_preferred_card_that_stays_off_is_reprobed_on_a_backed_off_cadence() {
    let mut run = Run::two_cards(AudioBackend::Pipewire);
    run.ticks(secs(5));
    let off = run.now;
    run.bench.signal.set(false);
    run.ticks(secs(600));

    // The first HDMI open after the signal went is the fresh-proxy retry.
    let probes = run.opens_of(HDMI, off)[1..].to_vec();
    let analog = run.opens_of(ANALOG, off);
    assert!(
        (5..=600 / 60 + 4).contains(&probes.len()),
        "probes over 600 s: {}",
        probes.len()
    );
    let mut previous_wait = Duration::ZERO;
    for pair in probes.windows(2) {
        let wait = pair[1].duration_since(pair[0]);
        assert!(
            wait + TICK >= previous_wait,
            "the wait never shrinks: {wait:?}"
        );
        assert!(wait <= PREFERENCE_PROBE_MAX + SILENT_PROBE_WINDOW + secs(1));
        assert_eq!(
            analog
                .iter()
                .filter(|at| (pair[0]..pair[1]).contains(at))
                .count(),
            1,
            "one analog open per cycle"
        );
        previous_wait = wait;
    }
    assert!(
        previous_wait >= PREFERENCE_PROBE_MAX,
        "the wait reaches the cap"
    );
    assert!(
        run.longest_silence_since(probes[0]) <= SILENT_PROBE_WINDOW + secs(1),
        "the analog jack meters between probes"
    );
    assert_eq!(run.bench.most_alive.get(), 1);
}

/// Stand in with the analog jack, then let a probe find HDMI still off.
fn stand_in(backend: AudioBackend) -> Run {
    let mut run = Run::two_cards(backend);
    run.ticks(secs(5));
    run.bench.signal.set(false);
    run.ticks(secs(30));
    run
}

/// A probe's HDMI pipeline that never reaches NULL blocks the next probe. The
/// analog jack keeps metering instead of being retired for a probe that cannot
/// open.
#[test]
fn a_preferred_card_blocked_by_its_own_release_leaves_the_stand_in_metering() {
    for backend in [AudioBackend::Pipewire, AudioBackend::Alsa] {
        let mut run = stand_in(backend);
        run.bench.hdmi_release_stuck.set(true);
        run.ticks(secs(60));

        let watched = run.now;
        run.ticks(secs(180));

        assert!(run.opens_of(HDMI, watched).is_empty(), "{backend:?}");
        assert!(
            run.opens_of(ANALOG, watched).is_empty(),
            "{backend:?}: the stand-in is never retired"
        );
        assert!(
            run.longest_silence_since(watched) <= MAX_LEVEL_GAP,
            "{backend:?}: the analog jack meters throughout"
        );
    }
}

/// A probe the factory cannot open leaves HDMI demoted: the analog jack is back
/// on the same tick and the next attempt waits for the backed-off cadence.
#[test]
fn a_preferred_card_that_fails_to_open_returns_the_meter_to_the_stand_in() {
    for backend in [AudioBackend::Pipewire, AudioBackend::Alsa] {
        let mut run = stand_in(backend);
        run.bench.hdmi_open_fails.set(true);
        let watched = run.now;
        run.ticks(secs(180));

        let attempts = run.opens_of(HDMI, watched).len();
        assert!(
            (2..=180 / 20).contains(&attempts),
            "{backend:?}: backed-off attempts, got {attempts}"
        );
        assert!(
            run.longest_silence_since(watched) <= MAX_LEVEL_GAP,
            "{backend:?}: the analog jack meters throughout"
        );
    }
}

/// A probe whose HDMI start runs out its bound holds the meter's loop that long,
/// and the analog jack retired for it reaches NULL meanwhile. That release was
/// prompt: it must not count against the jack just because the loop could only
/// look once the start gave up, or three such probes lock out the only card that
/// works.
#[test]
fn a_stand_in_released_during_a_timed_out_probe_keeps_metering_between_probes() {
    let mut run = stand_in(AudioBackend::Pipewire);
    run.bench.slow_release.set(true);
    run.bench.hdmi_open_fails.set(true);
    run.bench.hdmi_open_stall.set(REACQUIRE_TIMEOUT);
    let watched = run.now;
    run.ticks(secs(400));

    let probes = run.opens_of(HDMI, watched).len();
    assert!(
        probes >= 5,
        "HDMI is probed on its cadence: {probes} probes"
    );
    assert!(
        run.opens_of(ANALOG, watched).len() >= probes,
        "the analog jack is reopened after every probe"
    );
    assert!(
        run.longest_silence_since(watched) <= REACQUIRE_TIMEOUT + MAX_LEVEL_GAP,
        "the analog jack meters between probes"
    );
}

/// A probe whose HDMI open fails only after both of its bounds (the PLAYING
/// request, then the state wait) holds the meter's loop for twice the start
/// bound. The analog jack retired for each probe releases `release` after
/// retirement, on the clock that runs inside that open.
fn stand_in_with_slow_probes(release: Duration) -> Run {
    let run = stand_in(AudioBackend::Pipewire);
    run.bench.release_takes.set(Some(release));
    run.bench.hdmi_open_fails.set(true);
    run.bench.hdmi_open_stall.set(2 * REACQUIRE_TIMEOUT);
    run
}

/// A jack release that reaches NULL early in a long probe open was prompt, even
/// though the loop sees it only once the open gives up, past the release bound.
#[test]
fn a_prompt_release_during_a_long_probe_open_stays_clean() {
    let mut run = stand_in_with_slow_probes(RELEASE_TIMEOUT / 3);
    let watched = run.now;
    run.ticks(secs(400));

    let probes = run.opens_of(HDMI, watched).len();
    assert!(
        probes >= 5,
        "HDMI is probed on its cadence: {probes} probes"
    );
    assert!(
        run.opens_of(ANALOG, watched).len() >= probes,
        "the analog jack is reopened after every probe"
    );
    assert!(
        run.longest_silence_since(watched) <= 2 * REACQUIRE_TIMEOUT + MAX_LEVEL_GAP,
        "the analog jack meters between probes"
    );
}

/// A jack release that overruns its bound fails, even when it ends inside the
/// same probe open and the loop first sees it then. Three in a row back the
/// jack off for five minutes.
#[test]
fn an_over_budget_release_during_a_long_probe_open_counts_toward_the_backoff() {
    let mut run = stand_in_with_slow_probes(RELEASE_TIMEOUT + Duration::from_millis(500));
    let watched = run.now;
    run.ticks(secs(600));

    let hdmi = run.opens_of(HDMI, watched);
    let analog = run.opens_of(ANALOG, watched);
    assert!(hdmi.len() >= 4, "HDMI is probed on its cadence: {hdmi:?}");
    let reopened_between =
        |from: Instant, to: Instant| analog.iter().any(|at| *at > from && *at < to);
    assert!(
        reopened_between(hdmi[0], hdmi[1]) && reopened_between(hdmi[1], hdmi[2]),
        "the jack is reopened after its first two failed releases"
    );
    // The five-minute backoff, less a few seconds of slack.
    let backoff = secs(295);
    assert!(
        !reopened_between(hdmi[2], hdmi[2] + backoff),
        "the third failed release backs the jack off: {analog:?}"
    );
    assert!(
        run.longest_silence_since(watched) >= backoff,
        "the jack stays closed for the backoff window"
    );
}

/// A live pipeline's release always needs a second poll. Routine swaps between
/// the two cards over a long gap must not trip the release backoff, which would
/// lock both cards out for five minutes and leave nothing metering.
#[test]
fn routine_releases_over_many_probe_cycles_never_lock_a_card_out() {
    let mut run = Run::two_cards(AudioBackend::Pipewire);
    run.bench.slow_release.set(true);
    run.ticks(secs(5));
    run.bench.signal.set(false);
    run.ticks(secs(60));
    let watched = run.now;
    run.ticks(secs(540));

    assert!(
        run.longest_silence_since(watched) <= SILENT_PROBE_WINDOW + secs(1),
        "the analog jack meters between probes"
    );
    let probes = run.opens_of(HDMI, watched).len();
    assert!(
        probes >= 540 / 62 - 1,
        "HDMI is still probed on its cadence, not locked out: {probes} probes"
    );
    assert!(
        run.opens_of(ANALOG, watched).len() >= probes,
        "and the analog jack is reopened after each"
    );
    run.bench.signal.set(true);
    assert!(
        run.time_to_sustained_hdmi(PREFERENCE_PROBE_MAX + secs(15), secs(10))
            .is_some(),
        "HDMI comes back at the next probe"
    );
}
