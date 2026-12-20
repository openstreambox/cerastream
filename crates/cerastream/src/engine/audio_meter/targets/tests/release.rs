//! A Start against a REAL sidecar pipeline whose release ended without a positive
//! acknowledgement: the worker reported `false`, or was lost. Neither is a release.
use std::sync::mpsc::{channel, Receiver};
use std::time::Instant;

use cerastream_core::graph::ElementSpec;
use cerastream_core::preview::{build_meter_sidecar_spec, MeterSidecarPipeline};
use gstreamer as gst;
use gstreamer::prelude::*;

use super::*;

type Release = fn(&gst::Pipeline) -> Receiver<Option<Instant>>;

fn reports_failure(_: &gst::Pipeline) -> Receiver<Option<Instant>> {
    let (tx, rx) = channel();
    tx.send(None).expect("the receiver is alive");
    rx
}

fn vanishes(_: &gst::Pipeline) -> Receiver<Option<Instant>> {
    channel().1
}

/// Returns the pipeline to NULL whatever the test's outcome.
#[derive(Clone, Default)]
struct Tone(Rc<RefCell<Option<gst::Pipeline>>>);

impl Tone {
    fn stop(&self) {
        if let Some(pipeline) = self.0.borrow().as_ref() {
            pipeline.set_state(gst::State::Null).expect("NULL");
        }
    }
}

impl Drop for Tone {
    fn drop(&mut self) {
        if Rc::strong_count(&self.0) == 1 {
            self.stop();
        }
    }
}

struct ScriptedFactory {
    release: Release,
    tone: Tone,
}

impl SidecarFactory for ScriptedFactory {
    type Sidecar = MeterSidecarPipeline;

    fn open(
        &mut self,
        _backend: AudioBackend,
        device: &str,
    ) -> Result<MeterSidecarPipeline, Option<MeterSidecarPipeline>> {
        let mut spec = build_meter_sidecar_spec(device);
        spec.elements[0] = ElementSpec::new("audiotestsrc").prop("is-live", "true");
        let mut sidecar =
            MeterSidecarPipeline::realize_with_release_for_test(&spec, device, self.release)
                .map_err(|_| None)?;
        self.tone.0.borrow_mut().replace(sidecar.pipeline().clone());
        if sidecar.open() {
            Ok(sidecar)
        } else {
            Err(Some(sidecar))
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Holder {
    LiveTarget,
    JustRemovedTarget,
    QuarantinedTarget,
    Preference,
}

fn start_is_refused_until_null_is_verified(release: Release, holder: Holder) {
    gst::init().expect("GStreamer");
    let mut clock = Clock::new();
    let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
    let tone = Tone::default();
    let mut meter = AudioMeter::with_factory(
        AudioBackend::Alsa,
        ScriptedFactory {
            release,
            tone: tone.clone(),
        },
    );
    if holder != Holder::Preference {
        meter.set_targets(&[target("mic", USB)]);
    }
    clock.run(&mut meter, &devices, 3);
    let pipeline = tone.0.borrow().clone().expect("a sidecar was opened");
    assert_eq!(pipeline.current_state(), gst::State::Playing);
    if matches!(
        holder,
        Holder::JustRemovedTarget | Holder::QuarantinedTarget
    ) {
        meter.set_targets(&[target("net", "embedded")]);
    }
    if holder == Holder::QuarantinedTarget {
        clock.run(&mut meter, &devices, 2);
    }

    for attempt in 0..3 {
        let refusal = meter.begin_stream(
            &MeterMode::Device(USB.to_string()),
            AudioBackend::Alsa,
            clock.now(),
        );
        assert_eq!(
            refusal.err(),
            Some(StartFailure::DeviceBusy.as_str()),
            "start {attempt} while the pipeline is {:?}",
            pipeline.current_state()
        );
        meter.confirm_stream(false, clock.now());
        meter.poll_quarantine(clock.now());
    }

    tone.stop();
    assert!(
        meter
            .begin_stream(
                &MeterMode::Device(USB.to_string()),
                AudioBackend::Alsa,
                clock.now()
            )
            .is_ok(),
        "a release verified at NULL no longer refuses"
    );
}

macro_rules! unconfirmed_release {
    ($($name:ident: $release:ident, $holder:ident;)*) => {$(
        #[test]
        fn $name() {
            start_is_refused_until_null_is_verified($release, Holder::$holder);
        }
    )*};
}

unconfirmed_release! {
    a_failed_release_of_a_live_target_refuses_start: reports_failure, LiveTarget;
    a_failed_release_of_a_just_removed_target_refuses_start: reports_failure, JustRemovedTarget;
    a_failed_release_of_a_quarantined_target_refuses_start: reports_failure, QuarantinedTarget;
    a_failed_release_of_the_preference_refuses_start: reports_failure, Preference;
    a_lost_release_of_a_live_target_refuses_start: vanishes, LiveTarget;
    a_lost_release_of_a_just_removed_target_refuses_start: vanishes, JustRemovedTarget;
    a_lost_release_of_a_quarantined_target_refuses_start: vanishes, QuarantinedTarget;
    a_lost_release_of_the_preference_refuses_start: vanishes, Preference;
}

/// A single-preference sidecar that neither releases nor reopens: the host parks, and
/// a parked host takes no release step of its own on the next start (ADR-0007 section 4).
struct ParkedUnreleased {
    open: bool,
}

impl MeterSidecar for ParkedUnreleased {
    fn open(&mut self) -> bool {
        false
    }

    fn close(&mut self) -> bool {
        self.open = false;
        false
    }

    fn poll_level(&mut self) -> Option<AudioLevel> {
        None
    }

    fn is_open(&self) -> bool {
        self.open
    }

    fn may_hold_device(&self) -> bool {
        true
    }
}

struct ParkedUnreleasedFactory;

impl SidecarFactory for ParkedUnreleasedFactory {
    type Sidecar = ParkedUnreleased;

    fn open(
        &mut self,
        _backend: AudioBackend,
        _device: &str,
    ) -> Result<ParkedUnreleased, Option<ParkedUnreleased>> {
        Ok(ParkedUnreleased { open: true })
    }
}

#[test]
fn a_parked_preference_that_never_released_refuses_the_next_start_too() {
    // MINI is not the sidecar's card, so no card-specific check can be what refuses it.
    for device in [USB, MINI] {
        let mut clock = Clock::new();
        let devices = registry(&[("a-usb", "usbaudio")], clock.t0);
        let mut meter = AudioMeter::with_factory(AudioBackend::Alsa, ParkedUnreleasedFactory);
        clock.run(&mut meter, &devices, 2);

        for attempt in 0..3 {
            assert_eq!(
                meter
                    .begin_stream(
                        &MeterMode::Device(device.to_string()),
                        AudioBackend::Alsa,
                        clock.now()
                    )
                    .err(),
                Some(StartFailure::DeviceBusy.as_str()),
                "{device}: start {attempt}"
            );
            meter.confirm_stream(false, clock.now());
        }
    }
}

#[tokio::test]
async fn non_mix_meter_bridge_keeps_program_hydration_when_the_idle_sidecar_errors() {
    use crate::engine::audio_mix_tests::harness::NullTransport;
    use crate::engine::{Config, Engine, HardwareKind, Session, PROGRAM_LEVEL_ELEMENT};
    use cerastream_ipc::{engine::EngineControl, messages::StreamState, EventBus};
    use tokio::sync::broadcast::error::TryRecvError;

    use super::super::super::{AudioMeterHost, CaptureRoute, Live, MeterTarget};

    gst::init().expect("GStreamer");
    let mut factory = ScriptedFactory {
        tone: Tone::default(),
        release: |pipeline| {
            pipeline.set_state(gst::State::Null).expect("NULL");
            let (tx, rx) = channel();
            tx.send(Some(Instant::now())).expect("release receiver");
            rx
        },
    };
    let backend = AudioBackend::Pipewire;
    let sidecar = factory
        .open(backend, USB)
        .unwrap_or_else(|_| panic!("synthetic sidecar must open"));
    let sidecar_bus = sidecar.pipeline().bus().expect("sidecar bus");
    let timeout = gst::ClockTime::from_seconds(2);
    let tone_level = sidecar_bus
        .timed_pop_filtered(timeout, &[gst::MessageType::Element])
        .expect("synthetic tone level");
    let reading = tone_level.structure().expect("level payload");
    let level = AudioLevel::from_structure(reading).expect("valid tone reading");
    let tap = gst::ElementFactory::make("level")
        .name(PROGRAM_LEVEL_ELEMENT)
        .build()
        .expect("program level tap");
    let message = gst::message::Element::builder(reading.to_owned())
        .src(&tap)
        .build();
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let bus = EventBus::new();
    let mut subscriber = bus.subscribe();
    engine.set_bus(bus);
    {
        let mut meter = engine.audio_meter.lock();
        meter.reconfigure_backend(backend);
        meter.live = Some(Live {
            host: AudioMeterHost::new(sidecar, None),
            route: CaptureRoute::new(backend, &MeterTarget::opaque(USB.to_owned())),
            owning_since: None,
            node_answered: None,
            node_stopped: false,
        });
        let now = Instant::now();
        meter
            .begin_stream(&MeterMode::ProgramAudio, backend, now)
            .expect("compatible launch");
        meter.confirm_stream(true, now);
        // Keep the legacy host; this target cannot realize a capture on the workstation.
        meter.set_targets(&[target("net", "embedded")]);
    }

    let levels = &engine.streaming_levels;
    {
        let mut inner = engine.inner.lock();
        let session = Session::fake(Arc::new(NullTransport));
        levels.configure(Some(&session));
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }
    levels.note_message(&message);
    engine.audio_meter_tick();
    let program = Event::audio_level(WireOwner::Streaming, None, &level.rms_db, &level.peak_db);
    assert_eq!(subscriber.try_recv().unwrap().params, program);

    sidecar_bus
        .post(gst::message::Error::builder(gst::ResourceError::Read, "idle capture failed").build())
        .expect("post idle sidecar error");
    engine.audio_meter_tick();

    assert_eq!(
        (subscriber.try_recv(), engine.audio_meter_snapshot().await),
        (Err(TryRecvError::Empty), Some(program)),
        "existing and fresh subscribers must not see the idle error as a program gap"
    );

    engine.audio_meter_stream_stopping();
    let mut stopped =
        Event::audio_level_unavailable(cerastream_ipc::events::MeterUnavailableReason::NoDevice);
    if let Event::AudioLevel { seq, .. } = &mut stopped {
        *seq = 1;
    }
    assert_eq!(subscriber.try_recv().unwrap().params, stopped);
    engine.audio_meter_stream_released();
    assert_eq!(engine.audio_meter_snapshot().await, None);
    assert_eq!(subscriber.try_recv(), Err(TryRecvError::Empty));

    // The just-retired bus can have left an unconsumed sample, but the next
    // program has not delivered any level yet.
    levels.note_message(&message);
    engine
        .audio_meter_begin_stream(&MeterMode::ProgramAudio, backend)
        .expect("replacement launch");
    engine.audio_meter_confirm_stream(true);
    engine.audio_meter_tick();
    assert_eq!(
        (subscriber.try_recv(), engine.audio_meter_snapshot().await),
        (Err(TryRecvError::Empty), None)
    );
}

#[tokio::test]
async fn fresh_mix_tail_at_the_deadline_waits_for_all_inputs_without_a_stall() {
    use crate::engine::audio_mix_tests::harness::Harness;
    use crate::engine::PROGRAM_LEVEL_ELEMENT;
    use cerastream_ipc::messages::StreamState;
    use cerastream_ipc::{audio_level::AudioInputLevel, engine::EngineControl, EventBus};
    use serde_json::json;
    use tokio::sync::broadcast::error::TryRecvError;

    let h = Harness::new(json!({"inputs": [
        {"input_id": "source", "device": "hw:CARD=A", "tracks": [1], "gain_db": -12.0},
        {"input_id": "hw:CARD=B", "tracks": [2]}
    ]}));
    let engine = &h.engine;
    let bus = EventBus::new();
    let mut subscriber = bus.subscribe();
    engine.set_bus(bus);
    let levels = &engine.streaming_levels;
    {
        let session = h.session();
        levels.configure(Some(&session));
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.state = StreamState::Streaming;
    }
    let gst_bus = h.pipeline.bus().expect("mix has a bus");
    h.play();
    let mut measured = std::collections::BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(3);
    while measured.len() < 3 {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let message = gst_bus
            .timed_pop_filtered(
                gst::ClockTime::from_nseconds(u64::try_from(remaining.as_nanos()).unwrap()),
                &[gst::MessageType::Element],
            )
            .expect("both inputs and the program tail posted a level");
        let source = message.src().unwrap().name();
        let name = match source.as_str() {
            "a_in_level_0" => "a_in_level_0",
            "a_in_level_1" => "a_in_level_1",
            PROGRAM_LEVEL_ELEMENT => PROGRAM_LEVEL_ELEMENT,
            _ => continue,
        };
        let structure = message.structure().unwrap();
        if structure.get::<u64>("running-time").unwrap() >= 200_000_000 {
            measured.entry(name).or_insert_with(|| {
                let reading = AudioLevel::from_structure(structure).unwrap();
                (message.clone(), reading)
            });
        }
    }
    let (tail_msg, tail) = measured.remove(PROGRAM_LEVEL_ELEMENT).unwrap();
    let (second_msg, second) = measured.remove("a_in_level_1").unwrap();
    let (primary_msg, primary) = measured.remove("a_in_level_0").unwrap();
    assert!(primary.rms_db[0] < second.rms_db[0]);

    let started = Instant::now();
    let timeout = Duration::from_secs(2);
    {
        let mut meter = engine.audio_meter.lock();
        meter
            .begin_stream(&MeterMode::ProgramAudio, AudioBackend::Alsa, started)
            .expect("program launch");
        meter.confirm_stream(true, started);
    }
    // Hold the primary's already measured message back from the tap at the deadline.
    levels.note_message(&tail_msg);
    levels.note_message(&second_msg);
    engine.advance_audio_meter(levels.take(), started + timeout);
    assert_eq!(
        subscriber.try_recv(),
        Err(TryRecvError::Empty),
        "fresh tail delivery with an incomplete mix must not publish a stall or a level"
    );
    assert_eq!(engine.audio_meter_snapshot().await, None);

    engine.advance_audio_meter(levels.take(), started + 2 * timeout);
    let stall = subscriber
        .try_recv()
        .expect("no fresh tail at the next deadline");
    assert!(matches!(
        stall.params,
        Event::AudioLevel {
            reason: Some(MeterUnavailableReason::NoDevice),
            unavailable: Some(true),
            ..
        }
    ));
    assert!(engine.audio_meter_snapshot().await.is_some());
    levels.note_message(&primary_msg);
    engine.advance_audio_meter(levels.take(), started + 2 * timeout);
    assert_eq!(
        subscriber.try_recv(),
        Err(TryRecvError::Empty),
        "a late input cannot rearm the tail"
    );

    levels.note_message(&tail_msg);
    engine.advance_audio_meter(levels.take(), started + 2 * timeout);
    let actual = subscriber.try_recv().expect("complete mix publishes");
    let inputs = [("source", primary), ("hw:CARD=B", second)].map(|(id, level)| AudioInputLevel {
        input_id: id.to_owned(),
        channels: u8::try_from(level.rms_db.len().max(level.peak_db.len())).unwrap(),
        rms_db: level.rms_db,
        peak_db: level.peak_db,
    });
    let mut expected = Event::audio_level(
        WireOwner::Streaming,
        Some("card:A".to_owned()),
        &tail.rms_db,
        &tail.peak_db,
    );
    if let Event::AudioLevel { inputs: slot, .. } = &mut expected {
        *slot = inputs.to_vec();
    }
    if let Event::AudioLevel { seq, .. } = &mut expected {
        *seq = 1;
    }
    assert_eq!(actual.params, expected);
    if let Event::AudioLevel { seq, .. } = &mut expected {
        *seq = 0;
    }
    assert_eq!(engine.audio_meter_snapshot().await, Some(expected));
}
