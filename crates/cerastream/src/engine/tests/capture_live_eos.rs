use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_ipc::events::CaptureState;
use gst::prelude::*;
use gstreamer as gst;

use super::{camera, Matrix, STANDBY_LEG_ID};
use crate::audio::AudioLeg;
use crate::engine::{audio, network, teardown};

const BOUND: Duration = Duration::from_secs(3);

#[path = "capture_live_ingest_eos.rs"]
mod ingest;
#[path = "capture_live_ingest_layout.rs"]
mod ingest_layout;
#[path = "capture_live_ingest_stall.rs"]
mod ingest_stall;
#[path = "capture_live_stop_eos.rs"]
mod stop;

#[test]
fn live_eos_from_libuvc_keeps_program_live() {
    camera_eos("video/x-h264");
}

#[test]
fn live_eos_from_v4l2_keeps_program_live() {
    camera_eos("image/jpeg");
}

#[test]
fn live_eos_from_hdmi_keeps_program_live() {
    camera_eos("video/x-raw");
}

fn camera_eos(media: &str) {
    let devices = || vec![camera("a-cam", media), camera("b-cam", "image/jpeg")];
    let mut matrix = Matrix::streaming(devices(), "a-cam");
    let (switch, sink, tail, standby, survivor, bus) = {
        let inner = matrix.engine.inner.lock();
        let s = inner.session.as_ref().unwrap();
        (
            s.switch.clone().unwrap(),
            s.program_sink
                .clone()
                .downcast::<gstreamer_app::AppSink>()
                .unwrap(),
            s.legs[0].sink_pad.peer().unwrap(),
            s.legs
                .iter()
                .find(|leg| leg.id == STANDBY_LEG_ID)
                .unwrap()
                .sink_pad
                .clone(),
            s.legs[1].sink_pad.clone(),
            s.pipeline.bus().unwrap(),
        )
    };
    let sink_pad = sink.static_pad("sink").unwrap();
    wait_for_output(&sink_pad);

    let escaped = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&escaped);
    let program_pad = switch.static_pad("src").unwrap();
    let _events = program_pad.add_probe(gst::PadProbeType::EVENT_DOWNSTREAM, move |_, info| {
        if info
            .event()
            .is_some_and(|e| e.type_() == gst::EventType::Eos)
        {
            observed.store(true, Ordering::Release);
        }
        gst::PadProbeReturn::Ok
    });
    // GstBaseSrc's error path queues a serialized EOS independently of its
    // error message. Keep the bus unrouted until the event clears the queue.
    assert!(tail.push_event(gst::event::Eos::new()));
    if escaped.load(Ordering::Acquire) {
        let ended =
            bus.timed_pop_filtered(gst::ClockTime::from_seconds(3), &[gst::MessageType::Eos]);
        assert!(
            ended.is_some() && sink.is_eos(),
            "{media}: real program did not drain"
        );
    }
    matrix.error("a-cam");
    assert_eq!(switch.property::<gst::Pad>("active-pad"), survivor);
    assert!(
        !sink.is_eos(),
        "{media}: program ended before native failover"
    );
    wait_for_output(&sink_pad);
    matrix.assert_capture(CaptureState::Degraded, "b-cam", &["a-cam"]);

    matrix.error("b-cam");
    assert_eq!(switch.property::<gst::Pad>("active-pad"), standby);
    wait_for_output(&sink_pad);
    matrix.assert_capture(CaptureState::Standby, STANDBY_LEG_ID, &["a-cam", "b-cam"]);

    matrix.registry(Vec::new());
    matrix.registry(devices());
    wait_for_output(&sink_pad);
    matrix.assert_capture(CaptureState::Normal, "a-cam", &[]);
    let (pipeline, program) = {
        let inner = matrix.engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        (session.pipeline.clone(), session.program_sink.clone())
    };
    assert!(matches!(
        teardown::drain_pipeline_eos(&pipeline, &program, Instant::now() + BOUND,).unwrap(),
        teardown::DrainOutcome::Complete
    ));
}

#[test]
fn live_eos_from_alsa_keeps_silence_and_mpegts_flowing() {
    let matrix = super::two_cameras("a-cam");
    let (pipeline, mux, program) = {
        let inner = matrix.engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        (
            session.pipeline.clone(),
            session.pipeline.by_name("mux").unwrap(),
            session.program_sink.static_pad("sink").unwrap(),
        )
    };
    pipeline.set_state(gst::State::Null).unwrap();
    let source = gst::ElementFactory::make("audiotestsrc")
        .property("is-live", true)
        .build()
        .unwrap();
    let src = source.clone();
    let mut audio = audio::attach_device_audio_with_factory(
        &pipeline,
        &mux,
        audio::DeviceAudioAttach {
            device_id: "synthetic",
            device: &audio::ResolvedAudioDevice::new(AudioBackend::Alsa, "synthetic", "synthetic"),
            branch: &network::NetworkAudioBranch {
                encoder: "opusenc",
                parser: "opusparse",
            },
            delay_ms: 0,
        },
        Arc::new(move |_| Ok(src.clone())),
    )
    .unwrap();
    let capture = source.parent().unwrap().downcast::<gst::Bin>().unwrap();
    let capture_output = capture.static_pad("src").unwrap();
    let encoder = pipeline
        .iterate_elements()
        .into_iter()
        .find_map(|element| {
            let element = element.unwrap();
            (element.factory()?.name() == "opusenc").then_some(element)
        })
        .unwrap();
    let encoder_sink = encoder.static_pad("sink").unwrap();
    let escaped = Arc::new(AtomicBool::default());
    watch_eos(&capture_output.peer().unwrap(), Arc::clone(&escaped));
    let (sent, ended) = mpsc::sync_channel(1);
    encoder_sink
        .add_probe(gst::PadProbeType::EVENT_DOWNSTREAM, move |_, info| {
            if info
                .event()
                .is_some_and(|event| event.type_() == gst::EventType::Eos)
            {
                let _ = sent.try_send(());
            }
            gst::PadProbeReturn::Ok
        })
        .unwrap();
    pipeline.set_state(gst::State::Playing).unwrap();
    wait_for_output(&encoder_sink);
    wait_for_output(&program);

    assert!(capture_output.push_event(gst::event::Eos::new()));
    if escaped.load(Ordering::Acquire) {
        ended.recv_timeout(BOUND).expect("EOS forwarded to encoder");
    }
    audio.select(AudioLeg::Silence).unwrap();
    assert!(
        !escaped.load(Ordering::Acquire),
        "device EOS reached the live audio encoder"
    );
    wait_for_output(&encoder_sink);
    wait_for_output(&program);
}

fn watch_eos(pad: &gst::Pad, seen: Arc<AtomicBool>) {
    pad.add_probe(gst::PadProbeType::EVENT_DOWNSTREAM, move |_, info| {
        if info
            .event()
            .is_some_and(|e| e.type_() == gst::EventType::Eos)
        {
            seen.store(true, Ordering::Release);
        }
        gst::PadProbeReturn::Ok
    })
    .unwrap();
}

#[test]
fn live_eos_after_program_switch_requires_fresh_output_at_checkpoint() {
    let mut matrix = super::two_cameras("a-cam");
    matrix.watch_loss();
    matrix.checkpoint(CaptureState::Normal, "a-cam", &[]);
    let (switch, sink, bus) = {
        let inner = matrix.engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        (
            session.switch.clone().unwrap(),
            session
                .program_sink
                .clone()
                .downcast::<gstreamer_app::AppSink>()
                .unwrap(),
            session.pipeline.bus().unwrap(),
        )
    };
    wait_for_output(&sink.static_pad("sink").unwrap());
    // Bypass the capture protection to inject an already-dead program. That
    // last normal packet must not satisfy the next checkpoint.
    assert!(switch
        .static_pad("src")
        .unwrap()
        .push_event(gst::event::Eos::new()));
    assert!(bus
        .timed_pop_filtered(gst::ClockTime::from_seconds(3), &[gst::MessageType::Eos])
        .is_some());
    assert!(sink.is_eos());
    matrix.error("a-cam");
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        matrix.checkpoint(CaptureState::Degraded, "b-cam", &["a-cam"]);
    }))
    .expect_err("a dead program passed on output counted before the switch");
    let reason = failure.downcast::<String>().unwrap();
    assert!(
        reason.contains("checkpoint 1: program froze at b-cam"),
        "{reason}"
    );
    assert!(
        reason.contains("EOS program sink") && reason.contains("appsink.is_eos=true"),
        "{reason}"
    );
}

fn wait_for_output(sink: &gst::Pad) {
    let (sent, frame) = mpsc::sync_channel(1);
    let _probe = sink.add_probe(
        gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
        move |_, _| {
            let _ = sent.try_send(());
            gst::PadProbeReturn::Remove
        },
    );
    frame.recv_timeout(BOUND).expect("MPEG-TS program output");
}
