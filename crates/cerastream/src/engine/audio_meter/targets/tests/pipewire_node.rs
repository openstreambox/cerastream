//! Named PipeWire inputs whose source node never started, or whose node state is
//! answered slowly: zero-filled buffers are no proof that the input delivers.
use super::*;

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

/// Four healthy inputs behind one slow probe never read no signal and are never
/// reopened, whether they were silent from the start or fell silent later.
fn healthy_inputs_behind_a_slow_shared_probe_stay_quiet(card: Card, steps: u32) {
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
        factory = factory.with(device, card);
        factory
            .node_running
            .borrow_mut()
            .insert(device.to_string(), true);
    }
    let (factory, _) = factory.with_node_delay(Duration::from_millis(700));
    let opened = Rc::clone(&factory.opened);
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[
        target("a", USB),
        target("b", MINI),
        target("c", CODEC),
        target("d", HDMI),
    ]);

    let events = clock.run(&mut meter, &devices, steps);
    let shown: Vec<_> = events.iter().flat_map(states).collect();
    assert!(
        shown
            .iter()
            .all(|(_, state)| *state != MeterInputState::NoSignal),
        "{shown:?}"
    );
    expect_states(
        &events,
        &[
            ("a", MeterInputState::Quiet),
            ("b", MeterInputState::Quiet),
            ("c", MeterInputState::Quiet),
            ("d", MeterInputState::Quiet),
        ],
    );
    assert_eq!(opened.borrow().len(), 4, "reopened: {:?}", opened.borrow());
}

/// The last input is first answered after a probe window from its opening has run
/// out: its window starts with that answer, not with its opening.
#[test]
fn silent_pipewire_inputs_wait_for_their_first_answer() {
    healthy_inputs_behind_a_slow_shared_probe_stay_quiet(Card::DigitalSilence, 40);
}

/// After more than a minute of signal the opening answers are forgotten, but the
/// signal showed these nodes running, so their silence counts while the next
/// question about each waits its turn.
#[test]
fn pipewire_inputs_that_fall_silent_count_until_a_stopped_answer() {
    const SIGNAL: u32 = 400;
    healthy_inputs_behind_a_slow_shared_probe_stay_quiet(
        Card::SignalThenSilence(SIGNAL),
        SIGNAL + 40,
    );
}

/// Only held-back silence waits for an answer. A capture that received no buffer
/// at all is judged after the plain probe window, answered or not.
#[test]
fn a_pipewire_input_without_any_buffer_does_not_wait_for_an_answer() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    let factory = FakeFactory::default().with(USB, Card::NeverTriggers);
    let (factory, _) = factory.with_node_delay(Duration::from_secs(60));
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[target("a", USB)]);

    let steps = u32::try_from(SILENT_PROBE_WINDOW.as_millis() / TICK.as_millis()).unwrap() + 2;
    let events = clock.run(&mut meter, &devices, steps);
    expect_states(&events, &[("a", MeterInputState::NoSignal)]);
}

/// Review finding: a stopped answer from before the signal came back once that
/// signal faded, and reopened a running input while its next query was queued.
#[test]
fn older_stopped_answer_cannot_overrule_signal_while_refresh_queues() {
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
    let mut factory = FakeFactory::default().with(USB, Card::PulseOnPoll(5));
    let running = Rc::clone(&factory.node_running);
    running.borrow_mut().insert(USB.into(), false);
    for device in [MINI, CODEC, HDMI] {
        factory = factory.with(device, Card::DigitalSilence);
        running.borrow_mut().insert(device.into(), true);
    }
    let (factory, asked) = factory.with_node_delay(Duration::from_millis(500));
    let opened = Rc::clone(&factory.opened);
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[target("a", USB)]);

    // Polls at 0.2 through 0.8 s. The stopped answer is collected at 0.8 s.
    clock.run(&mut meter, &devices, 5);
    assert_eq!(*asked.borrow(), [USB]);
    running.borrow_mut().insert(USB.into(), true);
    let pulse = clock.run(&mut meter, &devices, 1);
    expect_states(&pulse, &[("a", MeterInputState::Level)]);
    let quiet = clock.run(&mut meter, &devices, 7);
    expect_states(&quiet, &[("a", MeterInputState::Quiet)]);

    // Open three more inputs at 2.6 s. They queue at 2.8 s, before USB
    // needs a fresh observation at 3.0 s. All four nodes are running.
    meter.set_targets(&[
        target("a", USB),
        target("b", MINI),
        target("c", CODEC),
        target("d", HDMI),
    ]);
    let events = clock.run(&mut meter, &devices, 16);
    let seen: Vec<_> = events.iter().flat_map(states).collect();
    assert!(
        !seen
            .iter()
            .any(|(id, state)| id == "a" && *state == MeterInputState::NoSignal),
        "a stopped answer predating the pulse displaced real signal: {seen:?}, opens={opened:?}"
    );
    assert_eq!(opened.borrow().len(), 4);
}

/// The node is asked before the levels of a tick are read, so a query sent in the
/// tick that brings the signal may have read the node before it ran. That answer
/// must not stop a running input once the signal fades.
#[test]
fn stopped_answer_asked_in_the_signals_own_tick_cannot_overrule_it() {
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
    let mut factory = FakeFactory::default().with(USB, Card::PulseOnPoll(1));
    let running = Rc::clone(&factory.node_running);
    running.borrow_mut().insert(USB.into(), false);
    for device in [MINI, CODEC, HDMI] {
        factory = factory.with(device, Card::DigitalSilence);
        running.borrow_mut().insert(device.into(), true);
    }
    let (factory, asked) = factory.with_node_delay(Duration::from_millis(500));
    let opened = Rc::clone(&factory.opened);
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[target("a", USB)]);

    // Opened at 0 s. The tick at 0.2 s asks, reads "stopped", then polls the pulse.
    clock.run(&mut meter, &devices, 1);
    assert!(asked.borrow().is_empty());
    let pulse = clock.run(&mut meter, &devices, 1);
    expect_states(&pulse, &[("a", MeterInputState::Level)]);
    assert_eq!(*asked.borrow(), [USB]);
    running.borrow_mut().insert(USB.into(), true);
    clock.run(&mut meter, &devices, 7);

    // Three more inputs open at 1.8 s and queue at 2.0 s, just before the pulse
    // fades and USB needs an answer again. All four nodes are running.
    meter.set_targets(&[
        target("a", USB),
        target("b", MINI),
        target("c", CODEC),
        target("d", HDMI),
    ]);
    let events = clock.run(&mut meter, &devices, 20);
    let seen: Vec<_> = events.iter().flat_map(states).collect();
    assert!(
        !seen
            .iter()
            .any(|(id, state)| id == "a" && *state == MeterInputState::NoSignal),
        "a stopped answer asked before the pulse displaced real signal: {seen:?}, opens={opened:?}"
    );
    assert_eq!(opened.borrow().len(), 4, "{opened:?}");
}

/// A named input whose PipeWire node failed gets a fresh capture on the slow retry
/// cadence, because only a capture opened after the fault cleared starts the node
/// again. Its neighbour, running and silent, keeps the capture it has.
#[test]
fn a_stopped_pipewire_input_is_reopened_slowly_until_it_runs() {
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio"), ("b-mini", "MINI")], clock.t0);
    let factory = FakeFactory::default()
        .with(USB, Card::DigitalSilence)
        .with(MINI, Card::DigitalSilence);
    let running = Rc::clone(&factory.node_running);
    running.borrow_mut().insert(USB.to_string(), false);
    running.borrow_mut().insert(MINI.to_string(), true);
    let opened = Rc::clone(&factory.opened);
    let opens = |device: &str| opened.borrow().iter().filter(|o| *o == device).count();
    let mut meter = AudioMeter::with_factory(AudioBackend::Pipewire, factory);
    meter.set_targets(&[target("mic", USB), target("line", MINI)]);

    clock.run(&mut meter, &devices, 300);
    let failed = opens(USB);
    assert!((5..=7).contains(&failed), "{failed} opens in 60 s");

    // The fault clears, but the capture that is open stays dead.
    let mut waited = 0;
    while opens(USB) == failed {
        waited += 1;
        assert!(waited < 75, "never reopened");
        clock.run(&mut meter, &devices, 1);
    }
    running.borrow_mut().insert(USB.to_string(), true);
    let events = clock.run(&mut meter, &devices, 300);
    let mut last = events.iter().flat_map(states).filter(|(id, _)| id == "mic");
    assert_eq!(
        last.next_back().map(|(_, state)| state),
        Some(MeterInputState::Quiet)
    );
    assert_eq!((opens(USB), opens(MINI)), (failed + 1, 1));
}
