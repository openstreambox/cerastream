use std::sync::atomic::AtomicBool;

use cerastream_core::config::AudioBackend;
use cerastream_core::sources::{DeviceRegistry, DiscoveredDevice, NullSink, PipeWireNodeIdentity};
use cerastream_ipc::error::EngineError;
use gst::prelude::*;

use super::super::super::audio_meter::node_state::Observation;
use super::super::super::encode::make;
use super::super::{
    attach_device_audio_with_factory, AudioSourceFactory, DeviceAudioAttach, NetworkAudioBranch,
    ProgramAudioBranch, ResolvedAudioDevice,
};
use super::*;
use crate::audio::{AudioAction, AudioActuator, AudioLeg};

mod card;

const HDMI: &str = "alsa_input.hdmi";
const TICK: Duration = Duration::from_millis(250);
/// More than a step of the actuator needs, also on a busy machine.
const LIMIT: Duration = Duration::from_secs(15);

/// A node whose state the test sets; every query is answered on the next tick.
#[derive(Clone, Default)]
struct FakeNode {
    running: Arc<Mutex<Option<bool>>>,
    asked: Arc<AtomicU64>,
}

impl FakeNode {
    fn reading(running: Option<bool>) -> Self {
        let node = Self::default();
        node.set(running);
        node
    }

    fn set(&self, running: Option<bool>) {
        *self.running.lock() = running;
    }

    fn asked(&self) -> u64 {
        self.asked.load(Ordering::Relaxed)
    }

    fn probe(&self) -> Box<dyn Probe + Send> {
        Box::new(FakeProbe {
            node: self.clone(),
            answer: None,
        })
    }
}

struct FakeProbe {
    node: FakeNode,
    answer: Option<Observation>,
}

impl Probe for FakeProbe {
    fn ask(&mut self, _target: &str, now: Instant) -> bool {
        self.node.asked.fetch_add(1, Ordering::Relaxed);
        self.answer = Some((now, *self.node.running.lock()));
        true
    }

    fn answer(&mut self, _now: Instant) -> Option<Observation> {
        self.answer.take()
    }
}

/// The verdict on every tick from `from` for `ticks`, the capture delivering `silent`
/// buffers all the time.
fn verdicts(
    watch: &mut SourceWatch,
    delivery: &Delivery,
    from: Instant,
    ticks: u32,
    silent: bool,
) -> Vec<bool> {
    (0..ticks)
        .map(|tick| {
            let now = from + TICK * tick;
            delivery.note(silent, now);
            watch.stopped(HDMI, delivery, now)
        })
        .collect()
}

#[test]
fn a_silent_source_that_runs_is_never_stopped() {
    let node = FakeNode::reading(Some(true));
    let t0 = Instant::now();
    let mut watch = SourceWatch::with_probe(node.probe(), t0);
    let seen = verdicts(&mut watch, &Delivery::default(), t0, 2400, true);
    assert!(seen.iter().all(|stopped| !stopped));
    assert!(!watch.needs_reopen());
    // Ten minutes of silence: one query per running answer's lifetime.
    assert!((50..=70).contains(&node.asked()), "{}", node.asked());
}

#[test]
fn a_silent_source_nobody_can_judge_is_never_stopped() {
    let node = FakeNode::reading(None);
    let t0 = Instant::now();
    let mut watch = SourceWatch::with_probe(node.probe(), t0);
    let seen = verdicts(&mut watch, &Delivery::default(), t0, 400, true);
    assert!(seen.iter().all(|stopped| !stopped));
    assert!(node.asked() > 0);
}

#[test]
fn a_capture_with_sound_is_never_asked_about() {
    let node = FakeNode::reading(Some(false));
    let t0 = Instant::now();
    let mut watch = SourceWatch::with_probe(node.probe(), t0);
    let seen = verdicts(&mut watch, &Delivery::default(), t0, 400, false);
    assert!(seen.iter().all(|stopped| !stopped));
    assert_eq!(node.asked(), 0);
}

#[test]
fn a_source_gets_time_to_start_before_it_is_judged() {
    let node = FakeNode::reading(Some(false));
    let t0 = Instant::now();
    let mut watch = SourceWatch::with_probe(node.probe(), t0);
    let delivery = Delivery::default();
    assert!(verdicts(&mut watch, &delivery, t0, 4, true)
        .iter()
        .all(|stopped| !stopped));
    assert_eq!(node.asked(), 0, "not asked while it starts");
    assert_eq!(
        verdicts(&mut watch, &delivery, t0 + SETTLE, 2, true),
        [false, true]
    );
    assert!(watch.needs_reopen());
}

/// A reopened capture delivers zeros from its first buffer, like before. It must not
/// count as working until its node was read, nor be reopened again before that.
#[test]
fn a_reopened_capture_stays_stopped_until_its_own_node_runs() {
    let node = FakeNode::reading(Some(false));
    let t0 = Instant::now();
    let mut watch = SourceWatch::with_probe(node.probe(), t0);
    let delivery = Delivery::default();
    assert_eq!(
        verdicts(&mut watch, &delivery, t0, 8, true).last(),
        Some(&true)
    );
    let reopened = t0 + TICK * 8;
    watch.note_opened(reopened);
    node.set(Some(true));
    assert_eq!(
        verdicts(&mut watch, &delivery, reopened, 6, true),
        [true, true, true, true, true, false]
    );
    assert!(!watch.needs_reopen());
}

#[test]
fn sound_ends_the_verdict_at_once() {
    let node = FakeNode::reading(Some(false));
    let t0 = Instant::now();
    let mut watch = SourceWatch::with_probe(node.probe(), t0);
    let delivery = Delivery::default();
    verdicts(&mut watch, &delivery, t0, 8, true);
    assert!(watch.needs_reopen());
    let back = t0 + TICK * 8;
    assert_eq!(
        verdicts(&mut watch, &delivery, back, 1, false),
        [false],
        "a source that recovered by itself is left alone"
    );
    assert!(!watch.needs_reopen());
}

/// Review finding: the zeros after a short sound hid it from a verdict that only
/// looked at the last buffer of each tick, so a source with pauses stayed failed.
#[test]
fn a_short_sound_between_two_ticks_ends_the_verdict() {
    let node = FakeNode::reading(Some(false));
    let t0 = Instant::now();
    let mut watch = SourceWatch::with_probe(node.probe(), t0);
    let delivery = Delivery::default();
    verdicts(&mut watch, &delivery, t0, 8, true);
    let reopened = t0 + TICK * 8;
    watch.note_opened(reopened);
    let asked = node.asked();
    let tick = reopened + TICK;
    for (ms, silent) in [(0, true), (20, false), (40, false), (60, true), (80, true)] {
        delivery.note(silent, reopened + Duration::from_millis(ms));
    }
    assert!(!watch.stopped(HDMI, &delivery, tick));
    assert_eq!(node.asked(), asked, "sound needs no answer");
    // Sound from before the source was seen stopped proves nothing about it now.
    assert_eq!(
        verdicts(&mut watch, &delivery, tick, 12, true).last(),
        Some(&true)
    );
}

/// Review finding: an unknown answer cleared the verdict, so the program went back to
/// the dead capture as soon as the node could not be read.
#[test]
fn an_unknown_answer_does_not_clear_a_stopped_source() {
    let node = FakeNode::reading(Some(false));
    let t0 = Instant::now();
    let mut watch = SourceWatch::with_probe(node.probe(), t0);
    let delivery = Delivery::default();
    verdicts(&mut watch, &delivery, t0, 8, true);
    node.set(None);
    let unknown = t0 + TICK * 8;
    assert!(verdicts(&mut watch, &delivery, unknown, 40, true)
        .iter()
        .all(|stopped| *stopped));
    assert!(watch.needs_reopen(), "the reopen still stands");
    let reopened = unknown + TICK * 40;
    watch.note_opened(reopened);
    assert!(verdicts(&mut watch, &delivery, reopened, 40, true)
        .iter()
        .all(|stopped| *stopped));
    node.set(Some(true));
    let runs = reopened + TICK * 40;
    assert_eq!(
        verdicts(&mut watch, &delivery, runs, 8, true).last(),
        Some(&false)
    );
}

#[test]
fn only_a_buffer_of_zeros_is_digital_silence() {
    gst::init().expect("GStreamer");
    let buffer = |bytes: &[u8]| gst::Buffer::from_slice(bytes.to_vec());
    assert!(digital_silence(&buffer(&[0; 64])));
    let mut quiet = [0; 64];
    quiet[62] = 1;
    assert!(
        !digital_silence(&buffer(&quiet)),
        "the lowest bit is a signal"
    );
}

/// A program with a capture bridge that delivers zeros, and how often it was opened.
struct Program {
    pipeline: gst::Pipeline,
    branch: ProgramAudioBranch,
    opens: Arc<AtomicU64>,
    encoded: Arc<AtomicU64>,
    /// Buffers with sound that reached the encoder.
    heard: Arc<AtomicU64>,
    registry: DeviceRegistry,
}

impl Program {
    fn new(node: &FakeNode, sound: &Arc<AtomicBool>) -> Self {
        let sound = Arc::clone(sound);
        Self::with_source(node, move || {
            let source = make("audiotestsrc")?;
            source.set_property("is-live", true);
            if !sound.load(Ordering::Relaxed) {
                source.set_property_from_str("wave", "silence");
            }
            Ok(source)
        })
    }

    fn with_source(
        node: &FakeNode,
        open: impl Fn() -> Result<gst::Element, EngineError> + Send + Sync + 'static,
    ) -> Self {
        gst::init().expect("GStreamer");
        let opens = Arc::new(AtomicU64::new(0));
        let factory: Arc<AudioSourceFactory> = {
            let opens = Arc::clone(&opens);
            Arc::new(move |_| {
                opens.fetch_add(1, Ordering::Relaxed);
                open()
            })
        };
        let pipeline = gst::Pipeline::new();
        let mux = make("mpegtsmux").expect("mux");
        let sink = make("fakesink").expect("sink");
        pipeline.add_many([&mux, &sink]).expect("add program");
        mux.link(&sink).expect("link program");
        let encoded = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&encoded);
        sink.static_pad("sink").expect("sink pad").add_probe(
            gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
            move |_, _| {
                counted.fetch_add(1, Ordering::Relaxed);
                gst::PadProbeReturn::Ok
            },
        );
        let device = ResolvedAudioDevice::new(AudioBackend::Pipewire, HDMI, HDMI);
        let encoder = NetworkAudioBranch {
            encoder: "opusenc",
            parser: "opusparse",
        };
        let attach = DeviceAudioAttach {
            device_id: "hdmi",
            device: &device,
            branch: &encoder,
            delay_ms: 0,
        };
        let mut branch =
            attach_device_audio_with_factory(&pipeline, &mux, attach, factory).expect("branch");
        branch.source_watch = SourceWatch::with_probe(node.probe(), Instant::now());
        let heard = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&heard);
        let opus = pipeline
            .iterate_all_by_element_factory_name("opusenc")
            .next()
            .expect("iterate")
            .expect("encoder");
        opus.static_pad("sink").expect("sink pad").add_probe(
            gst::PadProbeType::BUFFER,
            move |_, info| {
                if info.buffer().is_some_and(|buffer| !digital_silence(buffer)) {
                    counted.fetch_add(1, Ordering::Relaxed);
                }
                gst::PadProbeReturn::Ok
            },
        );
        pipeline.set_state(gst::State::Playing).expect("playing");
        let now = Instant::now();
        let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        registry.observe_added(
            DiscoveredDevice::audio("HDMI", HDMI).with_pipewire_node(PipeWireNodeIdentity {
                node_name: Some(HDMI.into()),
                ..PipeWireNodeIdentity::default()
            }),
            now,
        );
        registry.flush(now);
        Self {
            pipeline,
            branch,
            opens,
            encoded,
            heard,
            registry,
        }
    }

    /// Run the actuator for `span` as its loop does; the actions it took.
    fn actuate(
        &mut self,
        actuator: &mut AudioActuator,
        t0: Instant,
        span: Duration,
    ) -> Vec<AudioAction> {
        self.actuate_until(actuator, t0, span, |_| false)
    }

    /// The same, but no further than the first action `last` names.
    fn actuate_until(
        &mut self,
        actuator: &mut AudioActuator,
        t0: Instant,
        span: Duration,
        last: impl Fn(AudioAction) -> bool,
    ) -> Vec<AudioAction> {
        let end = Instant::now() + span;
        let mut actions = Vec::new();
        while Instant::now() < end && !actions.last().copied().is_some_and(&last) {
            std::thread::sleep(TICK);
            let healthy = self.branch.observed_healthy(&self.registry);
            let now_ms = u64::try_from(t0.elapsed().as_millis()).expect("ms");
            let action = actuator.poll(healthy, now_ms);
            match action {
                AudioAction::None => continue,
                AudioAction::SelectSilence => self.branch.select(AudioLeg::Silence),
                AudioAction::SelectDevice => self.branch.select(AudioLeg::Device),
                AudioAction::RebuildDevice => self.branch.rebuild(),
            }
            .expect("action");
            actions.push(action);
        }
        actions
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

/// The fault: the source's start failed, PipeWire delivers zeros in its place and the
/// program called that a healthy input until the next Start.
#[test]
fn a_program_fails_over_from_a_stopped_source_and_takes_it_back() {
    let node = FakeNode::reading(Some(false));
    let sound = Arc::new(AtomicBool::new(false));
    let mut program = Program::new(&node, &sound);
    let mut actuator = AudioActuator::new();
    let t0 = Instant::now();
    let failed = program.actuate(&mut actuator, t0, Duration::from_millis(3500));
    assert_eq!(failed, [AudioAction::SelectSilence]);
    assert_eq!(program.branch.active_id(), "silence");
    assert_eq!(program.opens.load(Ordering::Relaxed), 1);
    assert_eq!(program.heard.load(Ordering::Relaxed), 0);

    // The source works again. Only a new capture of it carries its sound.
    sound.store(true, Ordering::Relaxed);
    let encoded = program.encoded.load(Ordering::Relaxed);
    let mut recovered = program.actuate_until(&mut actuator, t0, LIMIT, |action| {
        action == AudioAction::SelectDevice
    });
    recovered.extend(program.actuate(&mut actuator, t0, Duration::from_secs(1)));
    assert_eq!(
        recovered,
        [AudioAction::RebuildDevice, AudioAction::SelectDevice]
    );
    assert_eq!(program.opens.load(Ordering::Relaxed), 2, "reopened once");
    assert_eq!(program.branch.active_id(), "hdmi");
    assert!(
        program.encoded.load(Ordering::Relaxed) > encoded,
        "the program keeps running"
    );
    assert!(
        program.heard.load(Ordering::Relaxed) > 0,
        "the sound is back in the program"
    );
}

#[test]
fn a_program_leaves_a_healthy_silent_source_alone() {
    let node = FakeNode::reading(Some(true));
    let mut program = Program::new(&node, &Arc::default());
    let mut actuator = AudioActuator::new();
    let actions = program.actuate(&mut actuator, Instant::now(), Duration::from_secs(5));
    assert_eq!(actions, []);
    assert!(node.asked() > 0, "it was asked about");
    assert_eq!(program.opens.load(Ordering::Relaxed), 1);
    assert_eq!(program.branch.active_id(), "hdmi");
}

/// An HDMI input times its own PipeWire node, so that clock stands still while the
/// signal is away. A capture on it would stamp everything after the gap as late as the
/// gap was long. The program drops sound that old, so it would stay silent for good.
#[test]
fn sound_returns_by_itself_after_the_hdmi_signal_was_away() {
    gst::init().expect("GStreamer");
    let card = card::Card::new();
    let source = card.clone();
    let node = FakeNode::reading(Some(true));
    let mut program = Program::with_source(&node, move || source.source());
    let mut actuator = AudioActuator::new();
    let t0 = Instant::now();
    assert_eq!(
        program.actuate(&mut actuator, t0, Duration::from_secs(1)),
        []
    );
    assert!(program.heard.load(Ordering::Relaxed) > 0, "sound at first");

    // Away for longer than the engine waits before it tries to reopen an input.
    card.unplug();
    let encoded = program.encoded.load(Ordering::Relaxed);
    assert_eq!(
        program.actuate_until(&mut actuator, t0, LIMIT, |action| action
            == AudioAction::RebuildDevice),
        [AudioAction::SelectSilence, AudioAction::RebuildDevice]
    );
    assert!(
        program.encoded.load(Ordering::Relaxed) > encoded,
        "the stream goes on without the input"
    );

    // One more attempt to reopen it may fall into the moment before its first sound.
    card.plug_in();
    let back = program.actuate_until(&mut actuator, t0, LIMIT, |action| {
        action == AudioAction::SelectDevice
    });
    assert_eq!(back.last(), Some(&AudioAction::SelectDevice), "{back:?}");
    let heard = program.heard.load(Ordering::Relaxed);
    assert_eq!(
        program.actuate(&mut actuator, t0, Duration::from_secs(1)),
        []
    );
    assert!(
        program.heard.load(Ordering::Relaxed) > heard,
        "the sound is back in the program"
    );
    assert_eq!(program.opens.load(Ordering::Relaxed), 1, "never reopened");
}
