//! An HDMI input whose signal goes away and comes back while the meter is idle.
//!
//! The fake models what a board showed after a DPMS gap: PipeWire delivers again
//! once the signal returns, but a `pipewiresrc` that lived through the gap gives one
//! level and then nothing. Only a sidecar realized after the gap keeps delivering.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_core::preview::{AudioLevel, MeterSidecar};
use cerastream_core::sources::DeviceRegistry;
use cerastream_ipc::events::Event;

use super::super::tests::{registry, TICK};
use super::super::{AudioMeter, SidecarFactory};
use super::{SILENT_PROBE_WINDOW, SILENT_RETRY_WINDOW};

const HDMI: &str = "hw:CARD=hdmirx";
const ANALOG: &str = "hw:CARD=es8316";

#[derive(Default)]
struct Bench {
    signal: Rc<Cell<bool>>,
    opened: Rc<RefCell<Vec<String>>>,
    alive: Rc<Cell<usize>>,
    most_alive: Rc<Cell<usize>>,
}

struct Factory(Rc<Bench>);

struct Sidecar {
    bench: Rc<Bench>,
    hdmi: bool,
    open: bool,
    lived_through_gap: bool,
    gave_stale_level: bool,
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
        bench.opened.borrow_mut().push(device.to_string());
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
        })
    }
}

struct Run {
    meter: AudioMeter<Factory>,
    bench: Rc<Bench>,
    registry: DeviceRegistry,
    now: Instant,
}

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
        }
    }

    /// Tick for `span`, returning the card of every published level and whether
    /// anything reported unavailable.
    fn ticks(&mut self, span: Duration) -> (Vec<Option<String>>, bool) {
        let mut cards = Vec::new();
        let mut unavailable = false;
        let end = self.now + span;
        while self.now < end {
            self.now += TICK;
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
                        cards.push(source.and_then(|source| source.identity));
                    }
                }
            }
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
    /// with no level from any other card or `unavailable`, for `hold`.
    fn time_to_sustained_hdmi(&mut self, watch: Duration, hold: Duration) -> Option<Duration> {
        let started = self.now;
        let mut held_since: Option<Instant> = None;
        while self.now.duration_since(started) < watch {
            let tick_start = self.now;
            let (cards, unavailable) = self.ticks(TICK);
            let hdmi_only = !unavailable
                && !cards.is_empty()
                && cards
                    .iter()
                    .all(|card| card.as_deref() == Some("card:hdmirx"));
            if hdmi_only {
                let since = *held_since.get_or_insert(tick_start);
                if self.now.duration_since(since) >= hold {
                    return Some(since.duration_since(started));
                }
            } else if !cards.is_empty() || unavailable {
                held_since = None;
            }
        }
        None
    }

    fn opens(&self) -> usize {
        self.bench.opened.borrow().len()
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
        let mut run = Run::new(
            backend,
            &[("a-analog", "es8316"), ("b-hdmi", "hdmirx")],
            Some(HDMI),
        );
        let (before, _) = run.ticks(secs(5));
        assert_eq!(
            before.last().cloned().flatten().as_deref(),
            Some("card:hdmirx")
        );
        run.gap(secs(10));

        let back = run.time_to_sustained_hdmi(secs(60), secs(10));

        let back = back.unwrap_or_else(|| panic!("{backend:?}: the meter never returned to HDMI"));
        assert!(
            back <= SILENT_RETRY_WINDOW + SILENT_PROBE_WINDOW * 2 + secs(1),
            "{backend:?}: back within one retry cycle, took {back:?}"
        );
        assert!(
            run.bench
                .opened
                .borrow()
                .iter()
                .any(|device| device == ANALOG),
            "{backend:?}: the analog jack stood in during the gap"
        );
        assert_eq!(
            run.bench.most_alive.get(),
            1,
            "{backend:?}: never two pipelines at once"
        );
    }
}

/// While the preferred card stays off, the re-probe costs a bounded number of
/// opens: one of each card per retry cycle, never one per tick.
#[test]
fn a_preferred_card_that_stays_off_is_reprobed_on_the_retry_cadence_only() {
    let mut run = Run::new(
        AudioBackend::Pipewire,
        &[("a-analog", "es8316"), ("b-hdmi", "hdmirx")],
        Some(HDMI),
    );
    run.ticks(secs(5));
    run.bench.signal.set(false);
    let (cards, _) = run.ticks(secs(120));

    let hdmi_probes = run
        .bench
        .opened
        .borrow()
        .iter()
        .filter(|device| *device == HDMI)
        .count();
    let cycle = SILENT_RETRY_WINDOW + SILENT_PROBE_WINDOW;
    let most = usize::try_from(secs(120).as_millis() / cycle.as_millis()).unwrap_or(0) + 3;
    assert!(
        (5..=most).contains(&hdmi_probes),
        "HDMI re-probed every cycle, at most {most}, got {hdmi_probes}"
    );
    assert!(
        cards
            .iter()
            .any(|card| card.as_deref() == Some("card:es8316")),
        "the analog jack still meters between probes"
    );
    assert_eq!(run.bench.most_alive.get(), 1);
}
