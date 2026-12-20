//! One demuxer thread feeds both halves of a network input. A feed that pauses
//! must neither park that thread behind the muxer nor hold the stop's EOS.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use cerastream_hal::HardwareKind;
use gst::prelude::*;
use gstreamer as gst;
use gstreamer_app::{AppSink, AppSrc};

use crate::engine::{network, platform_plan::PlatformPlan, teardown, InputKind};

const STALL: Duration = Duration::from_secs(2);
/// Picture has to be back within this long of the feed returning.
const RECOVERY: Duration = Duration::from_secs(5);
pub(super) const ONE_SECOND: u64 = 30;

#[test]
fn picture_and_sound_resume_after_a_two_second_feed_stall() {
    let Some(ingest) = Ingest::start() else {
        return;
    };
    ingest.expect_program("before the stall", 2 * ONE_SECOND);
    ingest.feed.pause();
    thread::sleep(STALL);
    ingest.feed.resume();
    // The rate stage fills the two seconds without picture, so ask for more than
    // that: the rest can only be frames sent after the stall.
    ingest.expect_program("after the stall", 4 * ONE_SECOND);
}

#[test]
fn stop_drains_while_the_feed_is_silent() {
    let Some(ingest) = Ingest::start() else {
        return;
    };
    ingest.expect_program("before the stall", 2 * ONE_SECOND);
    ingest.feed.pause();
    thread::sleep(STALL);
    ingest.expect_drained_stop();
}

#[test]
fn stop_drains_after_the_feed_returns() {
    let Some(ingest) = Ingest::start() else {
        return;
    };
    ingest.expect_program("before the stall", 2 * ONE_SECOND);
    ingest.feed.pause();
    thread::sleep(STALL);
    ingest.feed.resume();
    thread::sleep(STALL);
    ingest.expect_drained_stop();
}

#[test]
fn a_refused_second_sound_track_leaves_no_queue_running() {
    gst::init().unwrap();
    for factory in ["audiotestsrc", "mpegtsmux", "avenc_aac"] {
        if gst::ElementFactory::find(factory).is_none() {
            eprintln!("SKIP second sound track: '{factory}' unavailable");
            return;
        }
    }
    let pipeline = gst::Pipeline::new();
    let mux = gst::ElementFactory::make("mpegtsmux").build().unwrap();
    pipeline.add(&mux).unwrap();
    let attach = || {
        let track = gst::ElementFactory::make("audiotestsrc").build().unwrap();
        pipeline.add(&track).unwrap();
        network::attach_embedded_audio(
            &pipeline,
            &mux,
            &network::resolve_network_audio_branch(None),
            &track.static_pad("src").unwrap(),
            0,
        )
    };
    let queues = || {
        pipeline
            .iterate_recurse()
            .into_iter()
            .flatten()
            .filter(|element| element.factory().is_some_and(|f| f.name() == "queue"))
            .count()
    };
    attach().unwrap();
    assert_eq!(queues(), 1);
    assert!(attach().is_err(), "the program carries one sound track");
    assert_eq!(queues(), 1, "the refused track left its queue behind");
    pipeline.set_state(gst::State::Null).unwrap();
}

pub(super) struct Ingest {
    pub(super) feed: Feed,
    pub(super) pipeline: gst::Pipeline,
    pub(super) program: gst::Element,
    pub(super) source: gst::Element,
    pub(super) frames: Arc<AtomicU64>,
    pub(super) sound: Arc<AtomicU64>,
    pub(super) output: Arc<AtomicU64>,
    pub(super) _matrix: super::super::Matrix,
}

impl Ingest {
    /// The session's own switch, encoder, muxer and sink, fed by a transport
    /// stream the way the RK3588 path splices it. The sound joins while picture
    /// is running: the muxer works out its latency again at the first sound, and
    /// by then it knows how far behind the picture path is. If the sound path
    /// cannot hold that much, the muxer waits for both tracks without a limit.
    /// Joining earlier can leave it with a limit, depending on timing.
    fn start() -> Option<Self> {
        gst::init().unwrap();
        for factory in [
            "srtsrc",
            "srtsink",
            "tsdemux",
            "x264enc",
            "avenc_aac",
            "avdec_aac",
            "avdec_h264",
        ] {
            if gst::ElementFactory::find(factory).is_none() {
                eprintln!("SKIP ingest stall: '{factory}' unavailable");
                return None;
            }
        }
        let matrix = super::super::two_cameras("a-cam");
        let (pipeline, switch, program) = {
            let inner = matrix.engine.inner.lock();
            let session = inner.session.as_ref().unwrap();
            (
                session.pipeline.clone(),
                session.switch.clone().unwrap(),
                session.program_sink.clone(),
            )
        };
        pipeline.set_state(gst::State::Null).unwrap();
        let mux = pipeline.by_name("mux").unwrap();
        let frames = count(&mux.sink_pads()[0]);
        let output = count(&program.static_pad("sink").unwrap());
        let (head, input) = network::build_network_video_branch(
            &pipeline,
            &switch,
            &matrix.output_caps.lock().unwrap().parse().unwrap(),
            9,
            PlatformPlan::new(HardwareKind::Generic),
        )
        .unwrap();
        let feed = Feed::start(record());
        // This has to be the engine's real source: an appsrc would accept the
        // stop's EOS without reaching the stuck thread.
        let (source, demux) = network::network_source_elements_with(
            &InputKind::SrtIngest { port: feed.port },
            "tsdemux",
        )
        .unwrap();
        pipeline.add_many([&source, &demux]).unwrap();
        source.link(&demux).unwrap();
        let sound = Arc::new(Mutex::new(None));
        let found = Arc::clone(&sound);
        let weak = pipeline.downgrade();
        demux.connect_pad_added(move |_, pad| {
            let pipeline = weak.upgrade().unwrap();
            if network::network_pad_media(pad) == network::NetworkMedia::Video {
                return decode_video(&pipeline, pad, &head);
            }
            *found.lock().unwrap() = Some(pad.clone());
        });
        pipeline.set_state(gst::State::Playing).unwrap();
        let mut ingest = Self {
            feed,
            pipeline,
            program,
            source,
            frames,
            sound: Arc::default(),
            output,
            _matrix: matrix,
        };
        // The switch forgets a choice made before it runs.
        let (settled, ..) = ingest.pipeline.state(gst::ClockTime::from_seconds(5));
        settled.unwrap();
        switch.set_property("active-pad", &input);
        let active = switch.property::<Option<gst::Pad>>("active-pad");
        assert_eq!(active.as_ref(), Some(&input), "the feed must be on air");
        ingest.expect_frames("before the sound joins", ONE_SECOND);
        let pad = sound.lock().unwrap().take().expect("the feed has sound");
        let (_, link_pad) = network::decode_path(PlatformPlan::new(HardwareKind::Rk3588));
        let mux_sink = network::attach_embedded_audio_with(
            &ingest.pipeline,
            &mux,
            &network::resolve_network_audio_branch(None),
            &pad,
            0,
            &link_pad,
        )
        .unwrap();
        ingest.sound = count(&mux_sink);
        Some(ingest)
    }

    /// Picture and sound both reach the muxer, and the muxer sends.
    pub(super) fn expect_program(&self, when: &str, wanted: u64) {
        let sound = self.sound.load(Ordering::Relaxed);
        let output = self.output.load(Ordering::Relaxed);
        self.expect_frames(when, wanted);
        let sound = self.sound.load(Ordering::Relaxed) - sound;
        // AAC makes 47 buffers a second, so a second's worth is little to ask.
        assert!(
            sound >= ONE_SECOND,
            "{when}: only {sound} sound buffers arrived"
        );
        assert!(
            self.output.load(Ordering::Relaxed) > output,
            "{when}: frames reached the muxer but nothing left it"
        );
    }

    /// The stop's EOS leaves the source and comes out of the program.
    pub(super) fn expect_drained_stop(self) {
        let left = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&left);
        self.source.static_pad("src").unwrap().add_probe(
            gst::PadProbeType::EVENT_DOWNSTREAM,
            move |_, info| {
                if info
                    .event()
                    .is_some_and(|e| e.type_() == gst::EventType::Eos)
                {
                    seen.store(true, Ordering::Relaxed);
                }
                gst::PadProbeReturn::Ok
            },
        );
        // The software encoder alone holds 0.8 s of picture, more than the
        // engine's own budget. A blocked source never finishes, whatever we allow.
        let drained = teardown::drain_pipeline_eos(
            &self.pipeline,
            &self.program,
            Instant::now() + Duration::from_secs(3),
        );
        let left = left.load(Ordering::Relaxed);
        if drained.is_err() {
            // Nothing can stop this graph any more, and dropping it would try to.
            std::mem::forget(self);
            panic!("the session would stay fenced: {drained:?}, EOS left the source: {left}");
        }
        assert!(
            left && matches!(drained, Ok(teardown::DrainOutcome::Complete)),
            "{drained:?}, EOS left the source: {left}"
        );
    }

    pub(super) fn expect_frames(&self, when: &str, wanted: u64) {
        let before = self.frames();
        let deadline = Instant::now() + RECOVERY;
        while Instant::now() < deadline && self.frames() < before + wanted {
            thread::sleep(Duration::from_millis(10));
        }
        let got = self.frames() - before;
        assert!(got >= wanted, "{when}: {got} of {wanted} frames arrived");
    }

    fn frames(&self) -> u64 {
        self.frames.load(Ordering::Relaxed)
    }
}

/// The platform's hardware decoder is not available to a test.
pub(super) fn decode_video(pipeline: &gst::Pipeline, pad: &gst::Pad, head: &gst::Pad) {
    let chain = ["h264parse", "avdec_h264"].map(|factory| {
        let element = gst::ElementFactory::make(factory).build().unwrap();
        pipeline.add(&element).unwrap();
        element
    });
    chain[0].link(&chain[1]).unwrap();
    chain[1].static_pad("src").unwrap().link(head).unwrap();
    for element in chain.iter().rev() {
        element.sync_state_with_parent().unwrap();
    }
    pad.link(&chain[0].static_pad("sink").unwrap()).unwrap();
}

pub(super) fn count(pad: &gst::Pad) -> Arc<AtomicU64> {
    let seen = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&seen);
    pad.add_probe(
        gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
        move |_, _| {
            counter.fetch_add(1, Ordering::Relaxed);
            gst::PadProbeReturn::Ok
        },
    );
    seen
}

/// A publisher that sends a recorded stream at its own pace. Pausing it stops the
/// stream, and resuming carries on from the same place, as a publisher does when
/// its process is suspended: every later packet arrives late by the pause, so the
/// demuxer moves its clock while one picture is still half received.
pub(super) struct Feed {
    paused: Arc<AtomicBool>,
    held: Arc<AtomicBool>,
    publisher: gst::Pipeline,
    sender: Option<thread::JoinHandle<()>>,
    pub(super) port: u16,
}

impl Feed {
    pub(super) fn start(recording: Vec<(Duration, Vec<u8>)>) -> Self {
        let port = std::net::UdpSocket::bind("127.0.0.1:0")
            .and_then(|socket| socket.local_addr())
            .unwrap()
            .port();
        let publisher = gst::parse::launch(&format!(
            "appsrc name=in format=time is-live=true do-timestamp=true \
             caps=video/mpegts,systemstream=true,packetsize=188 \
             ! srtsink localaddress=127.0.0.1 localport={port} mode=listener wait-for-connection=false sync=false",
        ))
        .unwrap()
        .downcast::<gst::Pipeline>()
        .unwrap();
        let target = publisher
            .by_name("in")
            .unwrap()
            .downcast::<AppSrc>()
            .unwrap();
        publisher.set_state(gst::State::Playing).unwrap();
        let paused = Arc::new(AtomicBool::new(false));
        let hold = Arc::clone(&paused);
        let held = Arc::new(AtomicBool::new(false));
        let holding = Arc::clone(&held);
        let sender = Some(thread::spawn(move || {
            let mut start = Instant::now();
            for (at, data) in recording {
                while hold.load(Ordering::Relaxed) {
                    let since = Instant::now();
                    holding.store(true, Ordering::Relaxed);
                    thread::sleep(Duration::from_millis(5));
                    start += since.elapsed();
                }
                holding.store(false, Ordering::Relaxed);
                thread::sleep((start + at).saturating_duration_since(Instant::now()));
                if target.push_buffer(gst::Buffer::from_slice(data)).is_err() {
                    return;
                }
            }
        }));
        Self {
            paused,
            held,
            publisher,
            sender,
            port,
        }
    }

    /// Returns once the sender has stopped, however late it was running.
    fn pause(&self) {
        self.paused.store(true, Ordering::Relaxed);
        let deadline = Instant::now() + RECOVERY;
        while !self.held.load(Ordering::Relaxed) {
            assert!(Instant::now() < deadline, "the feed did not pause");
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn resume(&self) {
        self.paused.store(false, Ordering::Relaxed);
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        // A stopped publisher refuses the next packet, which ends the sender.
        let _ = self.publisher.set_state(gst::State::Null);
        self.resume();
        if let Some(sender) = self.sender.take() {
            let _ = sender.join();
        }
    }
}

/// Transport stream packets with the time each one is due, laid out as MediaMTX
/// sends a phone or OBS publish: the clock travels with the audio, and a picture
/// does not say how long it is, so it stays in the demuxer until the next one.
/// After a pause the audio therefore jumps ahead while the picture is held.
fn record() -> Vec<(Duration, Vec<u8>)> {
    let pipeline = gst::parse::launch(
        "videotestsrc num-buffers=600 ! video/x-raw,format=I420,width=320,height=240,framerate=30/1 \
         ! x264enc tune=zerolatency speed-preset=ultrafast key-int-max=30 ! h264parse ! queue ! mux.sink_65 \
         audiotestsrc num-buffers=940 ! audioconvert ! audio/x-raw,rate=48000,channels=2 \
         ! avenc_aac ! aacparse ! queue ! mux.sink_66 \
         mpegtsmux name=mux alignment=7 prog-map=program_map,sink_65=1,sink_66=1,PCR_1=sink_66 ! appsink name=out sync=false",
    )
    .unwrap()
    .downcast::<gst::Pipeline>()
    .unwrap();
    let out = pipeline
        .by_name("out")
        .unwrap()
        .downcast::<AppSink>()
        .unwrap();
    pipeline.set_state(gst::State::Playing).unwrap();
    let mut packets = Vec::new();
    let mut first = None;
    let mut due = Duration::ZERO;
    while let Ok(sample) = out.pull_sample() {
        let buffer = sample.buffer().unwrap();
        if let Some(pts) = buffer.pts() {
            let first = *first.get_or_insert(pts);
            due = due.max(Duration::from_nanos(pts.saturating_sub(first).nseconds()));
        }
        let mut data = buffer.map_readable().unwrap().to_vec();
        data.chunks_exact_mut(188).for_each(open_ended_picture);
        packets.push((due, data));
    }
    pipeline.set_state(gst::State::Null).unwrap();
    assert!(
        due > Duration::from_secs(15),
        "recording is only {due:?} long"
    );
    packets
}

/// Clear the length of a video PES header, which the standard allows.
fn open_ended_picture(packet: &mut [u8]) {
    let starts_unit = packet[1] & 0x40 != 0;
    let payload = match packet[3] & 0x20 {
        0 => 4,
        _ => 5 + usize::from(packet[4]),
    };
    if starts_unit && packet.len() > payload + 6 && packet[payload..].starts_with(&[0, 0, 1, 0xe0])
    {
        packet[payload + 4..payload + 6].fill(0);
    }
}
