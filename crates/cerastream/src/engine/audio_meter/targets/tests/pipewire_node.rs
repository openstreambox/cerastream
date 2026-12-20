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
