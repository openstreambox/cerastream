use super::*;
use std::sync::mpsc;
use std::thread::JoinHandle;

use cerastream_core::sources::{DiscoveredDevice, NullSink};
use gstreamer_app as gst_app;

#[path = "../../../tests/alsa_drift/source.rs"]
mod skew_source;

struct RunningProgram {
    pipeline: gst::Pipeline,
    stop: Arc<AtomicBool>,
    actuator: Option<JoinHandle<()>>,
}

impl Drop for RunningProgram {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(actuator) = self.actuator.take() {
            actuator.join().unwrap();
        }
        self.pipeline.set_state(gst::State::Null).unwrap();
    }
}

#[test]
fn alsa_program_source_disables_native_skew_and_device_clock() {
    gst::init().unwrap();
    let spec = program_audio_source_spec(AudioBackend::Alsa, "hw:CARD=fixture");
    let source = realize_audio_source(&spec).unwrap();
    assert!(!source.property::<bool>("provide-clock"));
    assert_eq!(
        source
            .property_value("slave-method")
            .serialize()
            .unwrap()
            .as_str(),
        "none"
    );
}

#[test]
fn initial_and_rebuilt_alsa_sources_compensate_the_capture_clock() {
    gst::init().unwrap();
    for rebuild in [false, true] {
        let clock = gstreamer_check::TestClock::with_start_time(gst::ClockTime::ZERO);
        let capture_clock = clock.clone();
        let program = gst::Pipeline::new();
        let device =
            ResolvedAudioDevice::new(AudioBackend::Alsa, "hw:CARD=fixture", "hw:CARD=fixture");
        let mut branch = build_device_audio_source(
            &program,
            "fixture",
            &device,
            Arc::new(move |spec| {
                let source = skew_source::source(550, &capture_clock);
                source.set_property("num-buffers", 2402i32);
                assert_eq!(spec.prop_value("provide-clock"), Some("false"));
                assert_eq!(spec.prop_value("slave-method"), Some("none"));
                Ok(source.upcast())
            }),
            false,
            "alsa-wiring",
        )
        .unwrap();
        if rebuild {
            branch.rebuild().unwrap();
        }
        let source = branch.source.clone();
        source.unlink(&branch.device_head);
        program.remove(&source).unwrap();
        drop(branch);
        drop(program);

        // Isolate the actual constructed source from the live silence companion.
        let pipeline = gst::Pipeline::new();
        pipeline.use_clock(Some(&clock));
        pipeline.set_start_time(gst::ClockTime::NONE);
        pipeline.set_base_time(gst::ClockTime::ZERO);
        let resample = make("audioresample").unwrap();
        let sink = gst_app::AppSink::builder()
            .sync(false)
            .async_(false)
            .caps(
                &"audio/x-raw,format=F32LE,rate=48000,channels=2"
                    .parse::<gst::Caps>()
                    .unwrap(),
            )
            .build();
        let frames = Arc::new(AtomicU64::new(0));
        let delivered = Arc::clone(&frames);
        sink.set_callbacks(
            gst_app::AppSinkCallbacks::builder()
                .new_sample(move |sink| {
                    let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                    delivered.fetch_add(
                        u64::try_from(sample.buffer().unwrap().size() / 8).unwrap(),
                        Ordering::Relaxed,
                    );
                    Ok(gst::FlowSuccess::Ok)
                })
                .build(),
        );
        pipeline
            .add_many([&source, &resample, sink.upcast_ref()])
            .unwrap();
        source.link(&resample).unwrap();
        resample.link(&sink).unwrap();
        pipeline.set_state(gst::State::Playing).unwrap();
        let message = pipeline.bus().unwrap().timed_pop_filtered(
            gst::ClockTime::from_seconds(30),
            &[gst::MessageType::Eos, gst::MessageType::Error],
        );
        pipeline.set_state(gst::State::Null).unwrap();
        assert!(matches!(message.unwrap().view(), gst::MessageView::Eos(_)));
        let delivered_ns = u128::from(frames.load(Ordering::Relaxed)) * 1_000_000_000 / 48000;
        let delta = delivered_ns.abs_diff(u128::from(clock.time().nseconds()));
        assert!(clock.time() >= gst::ClockTime::from_seconds(240));
        assert!(
            delta <= 80_000_000,
            "rebuild={rebuild}: constructed source drifted by {delta} ns"
        );
    }
}

/// The clock compensation brings a `capssetter`. An audited RK3588 program has to
/// start with it, and to get a lost device back.
#[test]
fn initial_and_rebuilt_alsa_sources_pass_the_silicon_audit() {
    gst::init().unwrap();
    let program = gst::Pipeline::new();
    let audit = cerastream_core::graph::Rk3588PipelineAudit::install(&program);
    let device = ResolvedAudioDevice::new(AudioBackend::Alsa, "hw:CARD=fixture", "hw:CARD=fixture");
    let mut branch = build_device_audio_source(
        &program,
        "fixture",
        &device,
        Arc::new(|_| make("audiotestsrc")),
        false,
        "alsa-audit",
    )
    .unwrap();
    audit.violation().expect("the first source");
    branch.rebuild().unwrap();
    audit.violation().expect("the rebuilt source");
}

#[test]
fn alsa_device_loss_keeps_black_video_silence_and_program_clock_running() {
    gst::init().unwrap();
    let pipeline = gst::Pipeline::new();
    let stop = Arc::new(AtomicBool::new(false));
    let mut program = RunningProgram {
        pipeline: pipeline.clone(),
        stop: Arc::clone(&stop),
        actuator: None,
    };
    let source = make("audiotestsrc").unwrap();
    source.set_property("is-live", true);
    source.set_property("samplesperbuffer", 480i32);
    let captured_source = source.clone();
    let device = ResolvedAudioDevice::new(AudioBackend::Alsa, "hw:CARD=fixture", "hw:CARD=fixture");
    let branch = build_device_audio_source(
        &pipeline,
        "fixture",
        &device,
        Arc::new(move |_| Ok(captured_source.clone())),
        false,
        "alsa-loss",
    )
    .unwrap();

    let audio_sink = gst_app::AppSink::builder()
        .sync(false)
        .async_(false)
        .build();
    let (audio_tx, audio_rx) = mpsc::channel();
    audio_sink.set_callbacks(
        gst_app::AppSinkCallbacks::builder()
            .new_sample(move |sink| {
                let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                let buffer = sample.buffer().unwrap();
                let map = buffer.map_readable().unwrap();
                let silent = map
                    .as_slice()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .all(|bytes| i16::from_le_bytes(*bytes).unsigned_abs() <= 1);
                let _ = audio_tx.send((buffer.pts().unwrap(), silent));
                Ok(gst::FlowSuccess::Ok)
            })
            .build(),
    );
    pipeline.add(&audio_sink).unwrap();
    branch.output().link(&audio_sink).unwrap();

    let video = make("videotestsrc").unwrap();
    video.set_property("is-live", true);
    video.set_property_from_str("pattern", "black");
    let video_sink = gst_app::AppSink::builder()
        .sync(false)
        .async_(false)
        .caps(
            &"video/x-raw,format=GRAY8,width=16,height=16,framerate=30/1"
                .parse::<gst::Caps>()
                .unwrap(),
        )
        .build();
    let (video_tx, video_rx) = mpsc::channel();
    video_sink.set_callbacks(
        gst_app::AppSinkCallbacks::builder()
            .new_sample(move |sink| {
                let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                let buffer = sample.buffer().unwrap();
                let black = buffer
                    .map_readable()
                    .unwrap()
                    .as_slice()
                    .iter()
                    .all(|v| *v <= 16);
                let _ = video_tx.send((buffer.pts().unwrap(), black));
                Ok(gst::FlowSuccess::Ok)
            })
            .build(),
    );
    pipeline
        .add_many([&video, video_sink.upcast_ref()])
        .unwrap();
    video.link(&video_sink).unwrap();
    pipeline.set_state(gst::State::Playing).unwrap();
    let (before_audio, silent) = audio_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(
        !silent,
        "the real compensated device leg must deliver a tone first"
    );
    let (before_video, black) = video_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(black);
    let clock = pipeline.clock().unwrap();
    assert!(clock.is::<gst::SystemClock>());
    let before_clock = clock.time();

    let branch = Arc::new(Mutex::new(branch));
    let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    let now = Instant::now();
    registry.observe_added(
        DiscoveredDevice::audio("fixture", "hw:CARD=fixture").with_alsa_card_id("fixture"),
        now,
    );
    registry.flush(now);
    let registry = Arc::new(std::sync::Mutex::new(registry));
    let (selected_tx, selected_rx) = mpsc::channel();
    let switch = branch.lock().switch.clone();
    let handler = switch.connect_notify(Some("active-pad"), move |switch, _| {
        if switch
            .property::<gst::Pad>("active-pad")
            .property::<u32>("priority")
            == 1
        {
            let _ = selected_tx.send(());
        }
    });
    let actuator_branch = Arc::clone(&branch);
    let actuator_registry = Arc::clone(&registry);
    program.actuator = Some(thread::spawn(move || {
        audio_actuator_loop(actuator_branch, actuator_registry, stop);
    }));
    let now = Instant::now();
    {
        let mut registry = registry.lock().unwrap();
        registry.observe_removed("hw:CARD=fixture", now);
        registry.flush(now);
    }
    source.set_state(gst::State::Null).unwrap();
    selected_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    switch.disconnect(handler);
    assert_eq!(branch.lock().active_id(), AUDIO_SILENCE_LEG_ID);

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let (pts, silent) = audio_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap();
        if pts > before_audio + gst::ClockTime::from_mseconds(500) && silent {
            break;
        }
    }
    loop {
        let (pts, black) = video_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap();
        assert!(black);
        if pts > before_video + gst::ClockTime::from_mseconds(500) {
            break;
        }
    }
    assert_eq!(pipeline.clock().unwrap(), clock);
    assert!(clock.time() > before_clock + gst::ClockTime::from_mseconds(500));
}
