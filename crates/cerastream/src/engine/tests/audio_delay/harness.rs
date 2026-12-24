use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};
use gst::prelude::*;
use gstreamer as gst;

use super::super::audio::{
    attach_device_audio_with_factory, build_program_audio_tail, DeviceAudioAttach,
    ResolvedAudioDevice,
};
use super::super::network::{attach_embedded_audio, NetworkAudioBranch};
use super::super::AUDIO_DELAY_ELEMENT;

pub(super) struct PipelineStop(pub gst::Pipeline);

impl Drop for PipelineStop {
    fn drop(&mut self) {
        let pipeline = self.0.clone();
        bounded_teardown(
            self.0.clone(),
            move || {
                if pipeline.current_state() != gst::State::Null {
                    pipeline.send_event(gst::event::FlushStart::new());
                    pipeline.set_state(gst::State::Ready).unwrap();
                }
                pipeline.set_state(gst::State::Null).unwrap();
            },
            Duration::from_secs(5),
        );
    }
}

fn bounded_teardown<T>(
    quarantine: T,
    teardown: impl FnOnce() + Send + 'static,
    timeout: Duration,
) -> bool {
    let (done, finished) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        teardown();
        let _ = done.send(());
    });
    match finished.recv_timeout(timeout) {
        Ok(()) => {
            worker
                .join()
                .expect("audio_delay PipelineStop worker panicked");
            true
        }
        Err(mpsc::RecvTimeoutError::Timeout) => {
            eprintln!("WARNING audio_delay PipelineStop teardown timed out after {timeout:?}; quarantining native pipeline and worker");
            // Keep native references alive while the blocked transition still owns them.
            std::mem::forget(quarantine);
            std::mem::forget(worker);
            false
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            worker
                .join()
                .expect("audio_delay PipelineStop worker panicked");
            unreachable!("audio_delay PipelineStop worker exited without acknowledgement");
        }
    }
}

#[test]
fn pipeline_stop_quarantines_a_native_transition_that_never_returns() {
    struct FakePipeline(mpsc::Sender<()>);
    impl FakePipeline {
        fn set_state(&self) {
            self.0.send(()).unwrap();
            loop {
                std::thread::park();
            }
        }
    }
    let (entered, started) = mpsc::channel();
    let pipeline = Arc::new(FakePipeline(entered));
    let retained = Arc::downgrade(&pipeline);
    let blocked = pipeline.clone();
    let (returned, result) = mpsc::channel();
    std::thread::spawn(move || {
        let completed = bounded_teardown(
            pipeline,
            move || blocked.set_state(),
            Duration::from_millis(1),
        );
        returned.send(completed).unwrap();
    });
    started.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(!result.recv_timeout(Duration::from_secs(1)).unwrap());
    assert_eq!(retained.strong_count(), 2);
}

pub(super) fn make(factory: &str) -> gst::Element {
    gst::ElementFactory::make(factory).build().unwrap()
}

pub(super) fn live_source() -> gst::Element {
    let source = make("audiotestsrc");
    source.set_property("is-live", true);
    source.set_property_from_str("wave", "ticks");
    source.set_property("samplesperbuffer", 960i32);
    source
}

pub(super) struct Harness {
    pub pipeline: gst::Pipeline,
    observer: Observer,
    _stop: PipelineStop,
}

impl Harness {
    pub fn tail() -> Self {
        gst::init().unwrap();
        let pipeline = gst::Pipeline::new();
        let mux = make("mpegtsmux");
        let sink = make("fakesink");
        sink.set_property("sync", false);
        let source = live_source();
        pipeline.add_many([&mux, &sink, &source]).unwrap();
        mux.link(&sink).unwrap();
        let audio = make("opusenc");
        let parse = make("opusparse");
        let pad = build_program_audio_tail(&pipeline, &mux, &source, &audio, &parse).unwrap();
        let observer = Observer::new(&pipeline, &pad);
        Self {
            _stop: PipelineStop(pipeline.clone()),
            pipeline,
            observer,
        }
    }

    pub fn embedded(delay: i32) -> Self {
        gst::init().unwrap();
        let pipeline = gst::Pipeline::new();
        let mux = make("mpegtsmux");
        let sink = make("fakesink");
        sink.set_property("sync", false);
        let source = live_source();
        pipeline.add_many([&mux, &sink, &source]).unwrap();
        mux.link(&sink).unwrap();
        let branch = NetworkAudioBranch {
            encoder: "opusenc",
            parser: "opusparse",
        };
        let pad = attach_embedded_audio(
            &pipeline,
            &mux,
            &branch,
            &source.static_pad("src").unwrap(),
            delay,
        )
        .unwrap();
        let observer = Observer::new(&pipeline, &pad);
        Self {
            _stop: PipelineStop(pipeline.clone()),
            pipeline,
            observer,
        }
    }

    pub fn play(&self) {
        self.pipeline.set_state(gst::State::Playing).unwrap();
    }

    pub fn wait_delay(&self, expected: i32, bound: Duration) {
        self.observer.wait_delay(expected, bound);
    }

    pub fn drain(&self) {
        while self.observer.samples.try_recv().is_ok() {}
        while self.observer.segments.try_recv().is_ok() {}
    }

    pub fn wait_segment_delay(&self, expected: i32) {
        let started = Instant::now();
        let bound = Duration::from_secs(2);
        self.observer
            .segments
            .recv_timeout(bound)
            .expect("new mux audio segment after live delay write");
        self.wait_delay(expected, bound.saturating_sub(started.elapsed()));
    }

    pub fn assert_no_error(&self) {
        assert!(
            self.pipeline
                .bus()
                .unwrap()
                .pop_filtered(&[gst::MessageType::Error])
                .is_none(),
            "live delay must not post a bus error"
        );
    }
}

pub(super) fn audio_mux_pad(pipeline: &gst::Pipeline) -> gst::Pad {
    let delay = pipeline
        .by_name(AUDIO_DELAY_ELEMENT)
        .expect("audio delay anchor");
    let encoder = delay
        .static_pad("src")
        .unwrap()
        .peer()
        .unwrap()
        .parent_element()
        .unwrap();
    let parser = encoder
        .static_pad("src")
        .unwrap()
        .peer()
        .unwrap()
        .parent_element()
        .unwrap();
    parser.static_pad("src").unwrap().peer().unwrap()
}

fn running_time(pad: &gst::Pad) -> u64 {
    let event = pad
        .sticky_event::<gst::event::Segment>(0)
        .expect("sticky segment");
    let segment = event.segment().downcast_ref::<gst::ClockTime>().unwrap();
    segment
        .to_running_time(gst::ClockTime::from_seconds(5))
        .unwrap()
        .nseconds()
}

pub(super) struct Observer {
    samples: mpsc::Receiver<i64>,
    segments: mpsc::Receiver<()>,
    pad: gst::Pad,
    probe: Option<gst::PadProbeId>,
}

impl Observer {
    pub fn new(pipeline: &gst::Pipeline, mux_pad: &gst::Pad) -> Self {
        let delay = pipeline
            .by_name(AUDIO_DELAY_ELEMENT)
            .expect("audio delay anchor");
        let input = delay.static_pad("sink").unwrap();
        let (tx, samples) = mpsc::channel();
        let (segment_tx, segments) = mpsc::channel();
        let probe = mux_pad.add_probe(
            gst::PadProbeType::BUFFER | gst::PadProbeType::EVENT_DOWNSTREAM,
            move |pad, info| {
                if let Some(event) = info.event() {
                    if matches!(event.view(), gst::EventView::Segment(..))
                        && segment_tx.send(()).is_err()
                    {
                        return gst::PadProbeReturn::Remove;
                    }
                    return gst::PadProbeReturn::Ok;
                }
                let measured = i64::try_from(running_time(pad)).unwrap()
                    - i64::try_from(running_time(&input)).unwrap();
                if tx.send(measured).is_err() {
                    return gst::PadProbeReturn::Remove;
                }
                gst::PadProbeReturn::Ok
            },
        );
        Self {
            samples,
            segments,
            pad: mux_pad.clone(),
            probe,
        }
    }

    pub fn next_delay(&self, bound: Duration) -> i64 {
        self.samples
            .recv_timeout(bound)
            .expect("audio buffer at mux within bound")
    }

    pub fn wait_delay(&self, expected: i32, bound: Duration) {
        let deadline = Instant::now() + bound;
        let mut measured = self.next_delay(bound);
        while measured.abs_diff(i64::from(expected) * 1_000_000) > 1_000_000 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match self.samples.recv_timeout(remaining) {
                Ok(next) => measured = next,
                Err(_) => break,
            }
        }
        assert_delay(measured, expected);
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        if let Some(probe) = self.probe.take() {
            self.pad.remove_probe(probe);
        }
    }
}

pub(super) fn assert_delay(measured: i64, expected: i32) {
    eprintln!("audio_delay requested={expected}ms measured={measured}ns");
    assert!(
        measured.abs_diff(i64::from(expected) * 1_000_000) <= 1_000_000,
        "requested {expected}ms, measured {measured}ns"
    );
}

pub(super) struct Capture {
    pub first_audio_minus_video_ms: f64,
    pub interior_tick_ms: f64,
    pub video_packets: usize,
}

struct CaptureFile(PathBuf);

impl Drop for CaptureFile {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).unwrap();
    }
}

pub(super) fn capture(delay: i32, live_delay: Option<u32>) -> Capture {
    gst::init().unwrap();
    let path = std::env::temp_dir().join(format!("audio-delay-{}-{delay}.ts", std::process::id()));
    std::fs::File::create(&path).unwrap();
    let _file = CaptureFile(path.clone());
    let pipeline = gst::Pipeline::new();
    let _stop = PipelineStop(pipeline.clone());
    let mux = make("mpegtsmux");
    let sink = make("filesink");
    sink.set_property("location", path.to_str().unwrap());
    sink.set_property("sync", false);
    pipeline.add_many([&mux, &sink]).unwrap();
    mux.link(&sink).unwrap();
    add_picture(&pipeline, &mux).set_property("num-buffers", 120i32);

    let source = live_source();
    let (change_tx, change_rx) = mpsc::channel();
    source
        .static_pad("src")
        .unwrap()
        .add_probe(gst::PadProbeType::BUFFER, move |_, info| {
            if info.buffer().unwrap().pts().unwrap() >= gst::ClockTime::from_mseconds(1500) {
                if change_tx.send(()).is_err() {
                    return gst::PadProbeReturn::Remove;
                }
                return gst::PadProbeReturn::Remove;
            }
            gst::PadProbeReturn::Ok
        });
    let stop_pipeline = pipeline.downgrade();
    // End on the source's 4 s timestamp, before the silence companion can extend it.
    source
        .static_pad("src")
        .unwrap()
        .add_probe(gst::PadProbeType::BUFFER, move |_, info| {
            if info.buffer().unwrap().pts().unwrap() >= gst::ClockTime::from_seconds(4) {
                let pipeline = stop_pipeline.upgrade().unwrap();
                pipeline.call_async(|p| {
                    p.send_event(gst::event::Eos::new());
                });
                return gst::PadProbeReturn::Remove;
            }
            gst::PadProbeReturn::Ok
        });
    let device = ResolvedAudioDevice::new(AudioBackend::Alsa, "synthetic", "synthetic");
    let branch = NetworkAudioBranch {
        encoder: "opusenc",
        parser: "opusparse",
    };
    let injected = source;
    let _audio = attach_device_audio_with_factory(
        &pipeline,
        &mux,
        DeviceAudioAttach {
            device_id: "synthetic",
            device: &device,
            branch: &branch,
            delay_ms: delay,
        },
        Arc::new(move |_| Ok(injected.clone())),
    )
    .unwrap();
    let engine = super::engine_for_pipeline(&pipeline, super::params("test", delay));
    let _drain = crate::engine::capture_eos::Drain::begin(&pipeline);
    pipeline.set_state(gst::State::Playing).unwrap();
    if let Some(delay) = live_delay {
        change_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("source reached live update point");
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(engine.reload_config_impl(super::reload(delay)))
            .unwrap();
    }
    let message = pipeline
        .bus()
        .unwrap()
        .timed_pop_filtered(
            gst::ClockTime::from_seconds(10),
            &[gst::MessageType::Eos, gst::MessageType::Error],
        )
        .expect("4 s capture completes");
    assert!(
        matches!(message.view(), gst::MessageView::Eos(..)),
        "{message:?}"
    );
    pipeline.set_state(gst::State::Null).unwrap();
    probe_capture(&path)
}

fn add_picture(pipeline: &gst::Pipeline, mux: &gst::Element) -> gst::Element {
    let video = make("videotestsrc");
    video.set_property("is-live", true);
    let caps = make("capsfilter");
    caps.set_property(
        "caps",
        "video/x-raw,format=I420,width=320,height=180,framerate=30/1"
            .parse::<gst::Caps>()
            .unwrap(),
    );
    let encoder = make("x264enc");
    encoder.set_property("name", "venc_kbps");
    encoder.set_property_from_str("tune", "zerolatency");
    encoder.set_property_from_str("speed-preset", "ultrafast");
    let parser = make("h264parse");
    let queue = make("queue");
    pipeline
        .add_many([&video, &caps, &encoder, &parser, &queue])
        .unwrap();
    gst::Element::link_many([&video, &caps, &encoder, &parser, &queue, mux]).unwrap();
    video
}

/// Sound missing between the packets of a microphone behind the real PipeWire hand-over,
/// which drops what comes too late instead of waiting.
pub(super) fn missing_microphone_sound(delay: i32, run: Duration) -> Duration {
    gst::init().unwrap();
    let pipeline = gst::Pipeline::new();
    let _stop = PipelineStop(pipeline.clone());
    let mux = make("mpegtsmux");
    let sink = make("fakesink");
    sink.set_property("sync", false);
    pipeline.add_many([&mux, &sink]).unwrap();
    mux.link(&sink).unwrap();
    add_picture(&pipeline, &mux);
    let _audio = attach_device_audio_with_factory(
        &pipeline,
        &mux,
        DeviceAudioAttach {
            device_id: "synthetic",
            device: &ResolvedAudioDevice::new(AudioBackend::Pipewire, "synthetic", "synthetic"),
            branch: &NetworkAudioBranch {
                encoder: "opusenc",
                parser: "opusparse",
            },
            delay_ms: delay,
        },
        Arc::new(|_| Ok(live_source())),
    )
    .unwrap();
    let (tx, packets) = mpsc::channel();
    audio_mux_pad(&pipeline).add_probe(gst::PadProbeType::BUFFER, move |_, info| {
        let packet = info.buffer().unwrap();
        if let Some(packet) = packet.pts().zip(packet.duration()) {
            let _ = tx.send(packet);
        }
        gst::PadProbeReturn::Ok
    });
    pipeline.set_state(gst::State::Playing).unwrap();
    std::thread::sleep(run);
    let packets: Vec<_> = packets.try_iter().collect();
    let missing = packets
        .windows(2)
        .map(|pair| pair[1].0.saturating_sub(pair[0].0 + pair[0].1))
        .sum::<gst::ClockTime>();
    let last = packets.last().expect("microphone sound at the mux").0;
    eprintln!(
        "audio_delay microphone delay={delay}ms packets={} last={last} missing={missing}",
        packets.len()
    );
    missing.into()
}

fn probe_capture(path: &Path) -> Capture {
    let output = Command::new("ffprobe")
        .args(["-v", "error", "-show_packets", "-of", "json"])
        .arg(path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let data: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let packets = data["packets"].as_array().unwrap();
    let times = |kind| {
        packets
            .iter()
            .filter(|p| p["codec_type"] == kind)
            .map(|p| p["pts_time"].as_str().unwrap().parse::<f64>().unwrap())
            .collect::<Vec<_>>()
    };
    let video = times("video");
    let audio = times("audio");
    let decoded = Command::new("ffmpeg")
        .args(["-v", "error", "-i"])
        .arg(path)
        .args([
            "-map", "0:a:0", "-ac", "1", "-ar", "48000", "-f", "s16le", "-",
        ])
        .output()
        .unwrap();
    assert!(decoded.status.success(), "{:?}", decoded.stderr);
    // The tick near 2 s is clear of codec priming and either signed start cut.
    let samples: Vec<i16> = decoded
        .stdout
        .as_chunks::<2>()
        .0
        .iter()
        .map(|s| i16::from_le_bytes([s[0], s[1]]))
        .collect();
    let index = (72_000..samples.len())
        .find(|&i| samples[i].unsigned_abs() > 6_000)
        .expect("decoded interior tick");
    let frames_output = Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "a:0",
            "-show_frames",
            "-show_entries",
            "frame=pts_time,nb_samples",
            "-of",
            "json",
        ])
        .arg(path)
        .output()
        .unwrap();
    assert!(frames_output.status.success());
    let frames: serde_json::Value = serde_json::from_slice(&frames_output.stdout).unwrap();
    let mut cursor = 0;
    let tick_time = frames["frames"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|frame| {
            let count = usize::try_from(frame["nb_samples"].as_u64().unwrap()).unwrap();
            let local = index.checked_sub(cursor);
            cursor += count;
            local.filter(|&local| local < count).map(|local| {
                frame["pts_time"].as_str().unwrap().parse::<f64>().unwrap()
                    + f64::from(u32::try_from(local).unwrap()) / 48_000.0
            })
        })
        .expect("decoded tick frame timestamp");
    Capture {
        first_audio_minus_video_ms: (audio[0] - video[0]) * 1_000.0,
        interior_tick_ms: (tick_time - video[0]) * 1_000.0,
        video_packets: video.len(),
    }
}

pub(super) struct NoopTransport;
impl Transport for NoopTransport {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }
    fn send(&self, bytes: &[u8]) -> Result<usize, TransportError> {
        Ok(bytes.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Ok(TransportStats::default())
    }
    fn stop(&self) {}
}

pub(super) struct SrtReceiver {
    pub port: u16,
    child: Option<Child>,
    status: Option<std::thread::JoinHandle<()>>,
}

impl SrtReceiver {
    pub fn new() -> Self {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        drop(socket);
        // Preserve the receiver graph, but isolate its potentially blocking native shutdown.
        let mut child = Command::new("gst-launch-1.0")
            .args(["-m", "srtsrc", "name=audio_delay_receiver"])
            .arg(format!("uri=srt://127.0.0.1:{port}?mode=listener"))
            .args([
                "wait-for-connection=false",
                "keep-listening=true",
                "!",
                "fakesink",
                "sync=false",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("audio_delay SrtReceiver: start isolated listener");
        let (ready, listening) = mpsc::channel();
        let output = child.stdout.take().unwrap();
        let status = std::thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                let line = line.expect("audio_delay SrtReceiver: read listener status");
                if line.contains("from element \"audio_delay_receiver\"")
                    && line.contains("new-state=(GstState)playing")
                {
                    let _ = ready.send(());
                }
            }
        });
        let receiver = Self {
            port,
            child: Some(child),
            status: Some(status),
        };
        listening
            .recv_timeout(Duration::from_secs(5))
            .expect("audio_delay SrtReceiver: listener did not reach PLAYING within 5 s");
        receiver
    }
}

impl Drop for SrtReceiver {
    fn drop(&mut self) {
        let mut child = self.child.take().unwrap();
        if child.try_wait().unwrap().is_none() {
            child
                .kill()
                .expect("audio_delay SrtReceiver: kill listener");
        }
        let (done, finished) = mpsc::channel();
        let status = self.status.take().unwrap();
        let worker = std::thread::spawn(move || {
            let result = child.wait();
            status
                .join()
                .expect("audio_delay SrtReceiver status worker panicked");
            let _ = done.send(result);
        });
        finished
            .recv_timeout(Duration::from_secs(5))
            .expect("audio_delay SrtReceiver teardown: killed listener was not reaped within 5 s")
            .expect("audio_delay SrtReceiver teardown: reap listener");
        worker
            .join()
            .expect("audio_delay SrtReceiver teardown worker panicked");
    }
}
