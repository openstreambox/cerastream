//! Todo 11 acceptance: idle metering of every named local input (ADR-0007 §14),
//! driven by fake devices and an injected clock. No test sleeps: every window is
//! crossed by advancing the clock one engine tick at a time.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::fs::File;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_core::preview::{AudioLevel, MeterSidecar, StartFailure};
use cerastream_core::sources::{DeviceRegistry, DiscoveredDevice, NullSink, PipeWireNodeIdentity};
use cerastream_ipc::events::{
    Event, MeterInputState, MeterOwner as WireOwner, MeterUnavailableReason,
};
use cerastream_ipc::messages::{AudioBackendWire, MeterTarget as WireTarget};

use super::super::demotion::SILENT_PROBE_WINDOW;
use super::super::mode::MeterMode;
use super::super::tests::{open_fd_count, registry, Card, FakeFactory, TICK};
use super::super::{AudioMeter, SidecarFactory};

mod hydration;
mod lease;
mod ownership;
mod release;
mod session;

const USB: &str = "hw:CARD=usbaudio";
const MINI: &str = "hw:CARD=MINI";
const CODEC: &str = "hw:CARD=es8316";
const HDMI: &str = "hw:CARD=HDMIIN";

fn target(input_id: &str, device: &str) -> WireTarget {
    WireTarget {
        input_id: input_id.to_string(),
        device: device.to_string(),
        backend: None,
    }
}

fn alsa_target(input_id: &str, device: &str) -> WireTarget {
    WireTarget {
        backend: Some(AudioBackendWire::Alsa),
        ..target(input_id, device)
    }
}

/// The injected clock: `run` advances it one engine tick per step.
/// It prints every change of the observed states, for a `--no-capture` run.
struct Clock {
    t0: Instant,
    ticks: u32,
    shown: Vec<(String, MeterInputState)>,
}

impl Clock {
    fn new() -> Self {
        Self {
            t0: Instant::now(),
            ticks: 0,
            shown: Vec::new(),
        }
    }

    fn now(&self) -> Instant {
        self.t0 + TICK * self.ticks
    }

    fn run<F: SidecarFactory>(
        &mut self,
        meter: &mut AudioMeter<F>,
        devices: &DeviceRegistry,
        steps: u32,
    ) -> Vec<Event> {
        let mut events = Vec::new();
        for _ in 0..steps {
            let tick = meter.tick(devices, self.now());
            for event in &tick {
                let observed = states(event);
                if !observed.is_empty() && observed != self.shown {
                    let at = self.now().saturating_duration_since(self.t0);
                    println!(
                        "t={at:?} input_states={observed:?} inputs={:?}",
                        inputs(event)
                    );
                    self.shown = observed;
                }
            }
            events.extend(tick);
            self.ticks += 1;
        }
        events
    }
}

fn states(event: &Event) -> Vec<(String, MeterInputState)> {
    match event {
        Event::AudioLevel { input_states, .. } => input_states
            .iter()
            .map(|state| (state.input_id.clone(), state.state))
            .collect(),
        _ => Vec::new(),
    }
}

fn inputs(event: &Event) -> Vec<String> {
    match event {
        Event::AudioLevel { inputs, .. } => inputs.iter().map(|i| i.input_id.clone()).collect(),
        _ => Vec::new(),
    }
}

/// The last event that reported per-target states.
fn last_targets_event(events: &[Event]) -> &Event {
    events
        .iter()
        .rev()
        .find(|event| !states(event).is_empty())
        .expect("a targets event")
}

fn expect_states(events: &[Event], expected: &[(&str, MeterInputState)]) {
    let expected: Vec<(String, MeterInputState)> = expected
        .iter()
        .map(|(id, state)| ((*id).to_string(), *state))
        .collect();
    assert_eq!(states(last_targets_event(events)), expected);
}

fn held_set(devices: &[&str]) -> BTreeSet<String> {
    devices.iter().map(|device| (*device).to_string()).collect()
}

#[test]
fn two_idle_targets_with_signal_each_report_under_their_own_id() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio"), ("b-mini", "MINI")], clock.t0);
    let factory = FakeFactory::default()
        .with(USB, Card::Producing)
        .with(MINI, Card::Producing);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("mic", USB), target("cam", MINI)]);

    let events = clock.run(&mut meter, &devices, 10);

    expect_states(
        &events,
        &[
            ("mic", MeterInputState::Level),
            ("cam", MeterInputState::Level),
        ],
    );
    assert_eq!(inputs(last_targets_event(&events)), ["mic", "cam"]);
}

#[test]
fn a_target_without_signal_appears_only_in_input_states() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio"), ("b-mini", "MINI")], clock.t0);
    let factory = FakeFactory::default()
        .with(USB, Card::Producing)
        .with(MINI, Card::NeverTriggers);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("mic", USB), target("cam", MINI)]);

    let events = clock.run(&mut meter, &devices, 20);

    expect_states(
        &events,
        &[
            ("mic", MeterInputState::Level),
            ("cam", MeterInputState::NoSignal),
        ],
    );
    assert_eq!(inputs(last_targets_event(&events)), ["mic"]);
    assert!(
        events
            .iter()
            .all(|event| !inputs(event).contains(&"cam".to_string())),
        "a target that never delivered never carries a reading"
    );
}

#[test]
fn two_targets_naming_one_device_and_backend_share_one_capture() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    let factory = FakeFactory::default().with(USB, Card::Producing);
    let opened = Rc::clone(&factory.opened);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("a", USB), target("b", "plughw:CARD=usbaudio,DEV=0")]);

    let events = clock.run(&mut meter, &devices, 10);

    assert_eq!(
        *opened.borrow(),
        [USB],
        "one capture for one device and backend"
    );
    expect_states(
        &events,
        &[("a", MeterInputState::Level), ("b", MeterInputState::Level)],
    );
    let Event::AudioLevel { inputs, .. } = last_targets_event(&events) else {
        panic!("an audio-level event");
    };
    assert_eq!(inputs.len(), 2);
    assert_eq!(inputs[0].input_id, "a");
    assert_eq!(inputs[1].input_id, "b");
    assert_eq!(
        inputs[0].rms_db, inputs[1].rms_db,
        "both report the shared level"
    );
}

#[test]
fn targets_with_the_same_label_stay_distinct_by_device_and_backend() {
    let mut clock = Clock::new();
    // Two cards that present the same name to the operator.
    let mut devices = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    for card in ["usbaudio", "usbaudio2"] {
        devices.observe_added(
            DiscoveredDevice::audio("USB Audio", card)
                .with_alsa_card_id(card)
                .with_pipewire_node(PipeWireNodeIdentity {
                    node_name: Some(format!("hw:CARD={card}")),
                    alsa_card_id: Some(card.to_string()),
                    ..PipeWireNodeIdentity::default()
                }),
            clock.t0,
        );
    }
    devices.flush(clock.t0);
    let twin = "hw:CARD=usbaudio2";
    let factory = FakeFactory::default()
        .with(USB, Card::Producing)
        .with(twin, Card::Producing);
    let routes = Rc::clone(&factory.routes);
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[
        target("shared", USB),
        alsa_target("direct", USB),
        target("twin", twin),
    ]);

    let events = clock.run(&mut meter, &devices, 10);

    let routes = routes.borrow();
    assert_eq!(routes.len(), 3, "{routes:?}");
    for route in [
        (AudioBackend::Pipewire, USB),
        (AudioBackend::Alsa, USB),
        (AudioBackend::Pipewire, twin),
    ] {
        assert_eq!(
            routes
                .iter()
                .filter(|(backend, device)| *backend == route.0 && device == route.1)
                .count(),
            1,
            "{route:?} opens through its own backend once: {routes:?}"
        );
    }
    expect_states(
        &events,
        &[
            ("shared", MeterInputState::Level),
            ("direct", MeterInputState::Level),
            ("twin", MeterInputState::Level),
        ],
    );
}

#[test]
fn a_pinned_target_without_frames_reports_no_signal_and_never_another_cards_level() {
    let mut clock = Clock::new();
    // The working card enumerates FIRST: substituting it is the easy mistake.
    let devices = registry(&[("a-usb", "usbaudio"), ("b-mini", "MINI")], clock.t0);
    let factory = FakeFactory::default()
        .with(USB, Card::Producing)
        .with(MINI, Card::NeverTriggers);
    let opened = Rc::clone(&factory.opened);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("cam", MINI)]);

    let mut first_no_signal = None;
    let mut all = Vec::new();
    for _ in 0..25 {
        let now = clock.now();
        let events = clock.run(&mut meter, &devices, 1);
        let no_signal = events
            .iter()
            .any(|event| states(event) == [("cam".to_string(), MeterInputState::NoSignal)]);
        if no_signal && first_no_signal.is_none() {
            first_no_signal = Some(now);
        }
        all.extend(events);
    }

    assert_eq!(
        *opened.borrow(),
        [MINI],
        "only the pinned card is ever opened"
    );
    assert_eq!(
        states(&all[0]),
        [("cam".to_string(), MeterInputState::Stale)],
        "unknown until the freshness window decides"
    );
    let decided = first_no_signal
        .expect("no_signal within the freshness window")
        .saturating_duration_since(clock.t0);
    assert!(
        decided >= SILENT_PROBE_WINDOW && decided <= SILENT_PROBE_WINDOW + TICK * 2,
        "decided after {decided:?}"
    );
    for event in &all {
        assert!(inputs(event).is_empty(), "no reading under the pinned id");
        assert!(
            matches!(
                event,
                Event::AudioLevel {
                    unavailable: Some(true),
                    rms_db: None,
                    ..
                }
            ),
            "the top level never carries another card's level: {event:?}"
        );
    }
}

#[test]
fn under_pipewire_an_alsa_hdmi_target_is_released_before_start_opens_it() {
    let mut clock = Clock::new();
    // HDMI-IN has no PipeWire node (the Rock's GAP-1 shape), so no registry row.
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    let factory = FakeFactory::default()
        .with(HDMI, Card::Producing)
        .with(USB, Card::Producing);
    let held = Rc::clone(&factory.held);
    let routes = Rc::clone(&factory.routes);
    let hdmi_opens = || {
        routes
            .borrow()
            .iter()
            .filter(|(backend, device)| *backend == AudioBackend::Alsa && device == HDMI)
            .count()
    };
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[alsa_target("source", HDMI), target("mic", USB)]);
    let events = clock.run(&mut meter, &devices, 5);
    expect_states(
        &events,
        &[
            ("source", MeterInputState::Level),
            ("mic", MeterInputState::Level),
        ],
    );
    assert_eq!(*held.borrow(), held_set(&[HDMI, USB]));

    meter
        .begin_stream(
            &MeterMode::Device(HDMI.to_string()),
            AudioBackend::Pipewire,
            clock.now(),
        )
        .expect("the barrier releases the HDMI-IN lease");
    // The program's ALSA open of HDMI-IN now finds the card free: no `busy`.
    assert_eq!(
        *held.borrow(),
        held_set(&[USB]),
        "a PipeWire capture keeps running beside the program"
    );
    for step in 0..45 {
        if step == 15 {
            meter.confirm_stream(true, clock.now());
        }
        if step == 30 {
            meter.stream_stopping(clock.now());
        }
        clock.run(&mut meter, &devices, 1);
        assert!(
            !held.borrow().contains(HDMI),
            "step {step}: never re-acquired during launch, session or teardown"
        );
    }
    assert_eq!(hdmi_opens(), 1);

    meter.stream_released(clock.now());
    clock.run(&mut meter, &devices, 1);
    assert!(
        held.borrow().contains(HDMI),
        "re-acquired once the engine reports the program gone"
    );
    assert_eq!(hdmi_opens(), 2);
}

#[test]
fn under_alsa_the_barrier_releases_every_lease_and_reacquires_none_before_teardown() {
    let mut clock = Clock::new();
    let devices = registry(
        &[
            ("a-usb", "usbaudio"),
            ("b-mini", "MINI"),
            ("c-codec", "es8316"),
        ],
        clock.t0,
    );
    let factory = FakeFactory::default()
        .with(USB, Card::Producing)
        .with(MINI, Card::Producing)
        .with(CODEC, Card::Producing);
    let held = Rc::clone(&factory.held);
    let opened = Rc::clone(&factory.opened);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("a", USB), target("b", MINI)]);
    clock.run(&mut meter, &devices, 5);
    assert_eq!(*held.borrow(), held_set(&[USB, MINI]));

    meter
        .begin_stream(
            &MeterMode::Device(USB.to_string()),
            AudioBackend::Alsa,
            clock.now(),
        )
        .expect("every lease is released");
    assert!(
        held.borrow().is_empty(),
        "released before the program opens"
    );
    for step in 0..60 {
        if step == 10 {
            // A target added mid-launch waits for teardown like the others.
            meter.set_targets(&[target("a", USB), target("b", MINI), target("c", CODEC)]);
        }
        if step == 20 {
            meter.confirm_stream(true, clock.now());
        }
        if step == 40 {
            meter.stream_stopping(clock.now());
        }
        let events = clock.run(&mut meter, &devices, 1);
        assert!(
            held.borrow().is_empty(),
            "step {step}: no lease re-acquired before the engine reports the program gone"
        );
        // Nothing fed the program tap after Playing at step 20. This is a
        // program stall, not an idle roster update during the reservation.
        let stall =
            (step == 30).then(|| Event::audio_level_unavailable(MeterUnavailableReason::NoDevice));
        assert_eq!(
            events.as_slice(),
            stall.as_slice(),
            "step {step}: only the program's genuine stall may publish"
        );
    }
    assert_eq!(opened.borrow().len(), 2);

    meter.stream_released(clock.now());
    let events = clock.run(&mut meter, &devices, 2);
    assert_eq!(*held.borrow(), held_set(&[USB, MINI, CODEC]));
    expect_states(
        &events,
        &[
            ("a", MeterInputState::Level),
            ("b", MeterInputState::Level),
            ("c", MeterInputState::Level),
        ],
    );
}

#[test]
fn a_failed_launch_hands_every_lease_back() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio"), ("b-mini", "MINI")], clock.t0);
    let factory = FakeFactory::default()
        .with(USB, Card::Producing)
        .with(MINI, Card::Producing);
    let held = Rc::clone(&factory.held);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("a", USB), target("b", MINI)]);
    clock.run(&mut meter, &devices, 5);

    meter
        .begin_stream(
            &MeterMode::Device(USB.to_string()),
            AudioBackend::Alsa,
            clock.now(),
        )
        .expect("every lease is released");
    assert!(held.borrow().is_empty());
    meter.confirm_stream(false, clock.now());
    clock.run(&mut meter, &devices, 1);

    assert_eq!(*held.borrow(), held_set(&[USB, MINI]));
}

/// A capture whose release never completes, counting its live instances.
struct Unreleasable {
    live: Rc<Cell<usize>>,
}

impl MeterSidecar for Unreleasable {
    fn open(&mut self) -> bool {
        true
    }

    fn close(&mut self) -> bool {
        false
    }

    fn poll_release(&mut self) -> bool {
        false
    }

    fn poll_level(&mut self) -> Option<AudioLevel> {
        Some(AudioLevel::new(0, vec![-20.0], vec![-10.0]))
    }

    fn is_open(&self) -> bool {
        true
    }
}

impl Drop for Unreleasable {
    fn drop(&mut self) {
        self.live.set(self.live.get() - 1);
    }
}

#[derive(Default)]
struct UnreleasableFactory {
    live: Rc<Cell<usize>>,
}

impl SidecarFactory for UnreleasableFactory {
    type Sidecar = Unreleasable;

    fn open(
        &mut self,
        _backend: AudioBackend,
        _device: &str,
    ) -> Result<Unreleasable, Option<Unreleasable>> {
        self.live.set(self.live.get() + 1);
        Ok(Unreleasable {
            live: Rc::clone(&self.live),
        })
    }
}

#[test]
fn a_lease_that_will_not_release_fails_the_start_closed_and_is_retained() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    let factory = UnreleasableFactory::default();
    let live = Rc::clone(&factory.live);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("a", USB)]);
    clock.run(&mut meter, &devices, 3);
    assert_eq!(live.get(), 1);

    // The barrier cannot know every card a mix will open, so it fails closed.
    let refusal = meter
        .begin_stream(
            &MeterMode::Device(MINI.to_string()),
            AudioBackend::Alsa,
            clock.now(),
        )
        .unwrap_err();

    assert_eq!(refusal, StartFailure::DeviceBusy.as_str());
    assert_eq!(
        live.get(),
        1,
        "quarantined, never dropped with its release open"
    );
}

/// A failed open whose realized pipeline holds a REAL descriptor until released.
struct FailedOpen {
    handle: Option<File>,
    wedged: bool,
    abandoned: Rc<RefCell<Vec<File>>>,
}

impl MeterSidecar for FailedOpen {
    fn open(&mut self) -> bool {
        false
    }

    fn close(&mut self) -> bool {
        if !self.wedged {
            self.handle = None;
        }
        !self.wedged
    }

    fn poll_level(&mut self) -> Option<AudioLevel> {
        None
    }

    fn is_open(&self) -> bool {
        false
    }
}

impl Drop for FailedOpen {
    fn drop(&mut self) {
        // Only a caller that abandons an unreleased pipeline reaches this with a handle.
        if let Some(handle) = self.handle.take() {
            self.abandoned.borrow_mut().push(handle);
        }
    }
}

struct FailingFactory {
    node: PathBuf,
    wedged: bool,
    attempts: Rc<Cell<usize>>,
    abandoned: Rc<RefCell<Vec<File>>>,
}

impl SidecarFactory for FailingFactory {
    type Sidecar = FailedOpen;

    fn open(
        &mut self,
        _backend: AudioBackend,
        _device: &str,
    ) -> Result<FailedOpen, Option<FailedOpen>> {
        self.attempts.set(self.attempts.get() + 1);
        Err(Some(FailedOpen {
            handle: File::open(&self.node).ok(),
            wedged: self.wedged,
            abandoned: Rc::clone(&self.abandoned),
        }))
    }
}

struct FailingRig {
    meter: AudioMeter<FailingFactory>,
    node: PathBuf,
    dir: PathBuf,
    attempts: Rc<Cell<usize>>,
    abandoned: Rc<RefCell<Vec<File>>>,
}

fn failing_rig(tag: &str, wedged: bool) -> FailingRig {
    let dir = std::env::temp_dir().join(format!(
        "cerastream-meter-targets-{tag}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    let node = dir.join("pcm-capture");
    std::fs::write(&node, b"pcm").expect("scratch capture node");
    let node = node.canonicalize().expect("canonical scratch path");
    let attempts = Rc::new(Cell::new(0));
    let abandoned = Rc::new(RefCell::new(Vec::new()));
    let meter = AudioMeter::with_factory(
        AudioBackend::Alsa,
        FailingFactory {
            node: node.clone(),
            wedged,
            attempts: Rc::clone(&attempts),
            abandoned: Rc::clone(&abandoned),
        },
    );
    FailingRig {
        meter,
        node,
        dir,
        attempts,
        abandoned,
    }
}

#[test]
fn fifty_failed_opens_of_one_target_keep_the_descriptor_count_constant() {
    let mut rig = failing_rig("released", false);
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    rig.meter.set_targets(&[target("mic", USB)]);
    let baseline = open_fd_count(&rig.node);

    let mut events = Vec::new();
    for _ in 0..500 {
        events.extend(clock.run(&mut rig.meter, &devices, 1));
        assert_eq!(
            open_fd_count(&rig.node),
            baseline,
            "a failed open never keeps its descriptor"
        );
    }

    assert_eq!(
        rig.attempts.get(),
        50,
        "one bounded retry per window, not one per tick"
    );
    assert!(
        rig.abandoned.borrow().is_empty(),
        "every failed pipeline was released, none dropped unreleased"
    );
    expect_states(&events, &[("mic", MeterInputState::Busy)]);
    std::fs::remove_dir_all(&rig.dir).ok();
}

#[test]
fn a_failed_open_whose_release_hangs_is_quarantined_not_retried() {
    let mut rig = failing_rig("wedged", true);
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    rig.meter.set_targets(&[target("mic", USB)]);
    let baseline = open_fd_count(&rig.node);

    for _ in 0..500 {
        clock.run(&mut rig.meter, &devices, 1);
        assert!(
            open_fd_count(&rig.node) <= baseline + 1,
            "at most one outstanding release"
        );
    }

    assert_eq!(
        rig.attempts.get(),
        1,
        "no fresh pipeline while its release is outstanding"
    );
    assert_eq!(
        open_fd_count(&rig.node),
        baseline + 1,
        "retained in quarantine"
    );
    assert!(rig.abandoned.borrow().is_empty());
    drop(rig.meter);
    std::fs::remove_dir_all(&rig.dir).ok();
}

#[test]
fn clearing_the_targets_returns_to_the_single_preference_meter() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio"), ("b-mini", "MINI")], clock.t0);
    let factory = FakeFactory::default()
        .with(USB, Card::Producing)
        .with(MINI, Card::Producing);
    let opened = Rc::clone(&factory.opened);
    let held = Rc::clone(&factory.held);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_preferred_device(Some(MINI.to_string()));
    meter.set_targets(&[target("mic", USB)]);
    clock.run(&mut meter, &devices, 5);
    assert_eq!(
        *opened.borrow(),
        [USB],
        "targets replace the single preference"
    );

    meter.set_targets(&[]);
    let events = clock.run(&mut meter, &devices, 5);

    assert_eq!(opened.borrow().last().map(String::as_str), Some(MINI));
    assert_eq!(
        *held.borrow(),
        held_set(&[MINI]),
        "the target capture closed first"
    );
    assert!(!events.is_empty());
    assert!(
        events.iter().all(|event| states(event).is_empty()),
        "the single-preference meter reports no input_states"
    );
}

#[test]
fn a_quiet_input_that_delivers_reads_quiet_never_no_signal() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    let factory = FakeFactory::default().with(USB, Card::Quiet);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("mic", USB)]);

    let events = clock.run(&mut meter, &devices, 20);

    expect_states(&events, &[("mic", MeterInputState::Quiet)]);
    assert_eq!(inputs(last_targets_event(&events)), ["mic"]);
}

/// A named PipeWire input whose node never started (suspended or in error) still
/// receives zero-filled buffers through the `pipewire.dummy` group. It reads
/// `no_signal`, not `quiet`, and reads quiet again once its node runs.
#[test]
fn a_pipewire_input_whose_node_never_started_reads_no_signal_not_quiet() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    let factory = FakeFactory::default().with(USB, Card::DigitalSilence);
    let running = Rc::clone(&factory.node_running);
    running.borrow_mut().insert(USB.to_string(), false);
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[target("mic", USB)]);

    let events = clock.run(&mut meter, &devices, 60);
    expect_states(&events, &[("mic", MeterInputState::NoSignal)]);

    running.borrow_mut().insert(USB.to_string(), true);
    let events = clock.run(&mut meter, &devices, 75);
    expect_states(&events, &[("mic", MeterInputState::Quiet)]);
}

/// Review finding: four named PipeWire inputs whose nodes never started share one
/// node-state query in flight, and each answer takes half a second. Every input
/// still reads `no_signal` (none is starved of an answer while its zero-filled
/// buffers count as quiet), and every one reads quiet again once its node runs.
#[test]
fn every_stopped_pipewire_input_reads_no_signal_with_a_slow_shared_probe() {
    let mut clock = Clock::new();
    let devices = registry(
        &[
            ("a-usb", "usbaudio"),
            ("b-mini", "MINI"),
            ("c-codec", "es8316"),
            ("d-hdmi", "HDMIIN"),
        ],
        clock.t0,
    );
    let mut factory = FakeFactory::default();
    for device in [USB, MINI, CODEC, HDMI] {
        factory = factory.with(device, Card::DigitalSilence);
        factory
            .node_running
            .borrow_mut()
            .insert(device.to_string(), false);
    }
    let (factory, asked) = factory.with_node_delay(Duration::from_millis(500));
    let running = Rc::clone(&factory.node_running);
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[
        target("a", USB),
        target("b", MINI),
        target("c", CODEC),
        target("d", HDMI),
    ]);

    let events = clock.run(&mut meter, &devices, 60);
    expect_states(
        &events,
        &[
            ("a", MeterInputState::NoSignal),
            ("b", MeterInputState::NoSignal),
            ("c", MeterInputState::NoSignal),
            ("d", MeterInputState::NoSignal),
        ],
    );
    for device in [USB, MINI, CODEC, HDMI] {
        assert!(
            asked.borrow().iter().any(|target| target == device),
            "{device} never asked: {:?}",
            asked.borrow()
        );
        running.borrow_mut().insert(device.to_string(), true);
    }
    let events = clock.run(&mut meter, &devices, 75);
    expect_states(
        &events,
        &[
            ("a", MeterInputState::Quiet),
            ("b", MeterInputState::Quiet),
            ("c", MeterInputState::Quiet),
            ("d", MeterInputState::Quiet),
        ],
    );
}

#[test]
fn an_unplugged_target_reads_absent_and_a_network_device_unsupported() {
    let mut clock = Clock::new();
    let present = registry(&[("a-usb", "usbaudio")], clock.t0);
    let gone = registry(&[], clock.t0);
    let factory = FakeFactory::default().with(USB, Card::Producing);
    let held = Rc::clone(&factory.held);
    let opened = Rc::clone(&factory.opened);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("mic", USB), target("net", "embedded")]);

    let events = clock.run(&mut meter, &present, 3);
    expect_states(
        &events,
        &[
            ("mic", MeterInputState::Level),
            ("net", MeterInputState::Unsupported),
        ],
    );
    let events = clock.run(&mut meter, &gone, 2);
    expect_states(
        &events,
        &[
            ("mic", MeterInputState::Absent),
            ("net", MeterInputState::Unsupported),
        ],
    );
    assert!(
        held.borrow().is_empty(),
        "an unplugged card's capture is closed"
    );
    let events = clock.run(&mut meter, &present, 3);
    expect_states(
        &events,
        &[
            ("mic", MeterInputState::Level),
            ("net", MeterInputState::Unsupported),
        ],
    );
    assert_eq!(
        *opened.borrow(),
        [USB, USB],
        "reopened on return, never for `embedded`"
    );
}

#[test]
fn resending_the_targets_keeps_open_captures_and_a_changed_device_moves_the_capture() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio"), ("b-mini", "MINI")], clock.t0);
    let factory = FakeFactory::default()
        .with(USB, Card::Producing)
        .with(MINI, Card::Producing);
    let opened = Rc::clone(&factory.opened);
    let held = Rc::clone(&factory.held);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("mic", USB)]);
    clock.run(&mut meter, &devices, 3);
    meter.set_targets(&[target("mic", USB)]);
    clock.run(&mut meter, &devices, 3);
    assert_eq!(
        *opened.borrow(),
        [USB],
        "an unchanged target keeps its capture"
    );

    meter.set_targets(&[target("mic", MINI)]);
    let events = clock.run(&mut meter, &devices, 3);

    assert_eq!(*opened.borrow(), [USB, MINI]);
    assert_eq!(*held.borrow(), held_set(&[MINI]));
    expect_states(&events, &[("mic", MeterInputState::Level)]);
}

#[test]
fn program_levels_are_published_while_a_targets_session_plays() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    let factory = FakeFactory::default().with(USB, Card::Producing);
    let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, factory);
    meter.set_targets(&[target("mic", USB)]);
    clock.run(&mut meter, &devices, 3);
    let level = || AudioLevel::new(0, vec![-20.0, -21.0], vec![-9.0, -10.0]);

    meter
        .begin_stream(
            &MeterMode::Device(USB.to_string()),
            AudioBackend::Alsa,
            clock.now(),
        )
        .expect("released");
    assert!(
        meter.note_streaming_level(level(), clock.now()).is_empty(),
        "nothing before the program plays"
    );
    meter.confirm_stream(true, clock.now());
    let published = meter.note_streaming_level(level(), clock.now());

    assert!(
        matches!(
            published.as_slice(),
            [Event::AudioLevel {
                source: Some(source),
                input_states,
                ..
            }] if source.owner == WireOwner::Streaming && input_states.is_empty()
        ),
        "{published:?}"
    );
    meter.stream_stopping(clock.now());
    assert!(meter
        .note_streaming_level(level(), clock.now() + TICK)
        .is_empty());
}
