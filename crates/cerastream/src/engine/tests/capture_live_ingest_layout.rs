//! A publisher that changes its program layout without reconnecting. The demuxer
//! then replaces every pad, the picture's as well as the sound's.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use cerastream_hal::HardwareKind;
use gst::prelude::*;
use gstreamer as gst;
use gstreamer_app::AppSink;
use parking_lot::Mutex;

use super::ingest_stall::{count, decode_video, Feed, Ingest, ONE_SECOND};
use crate::engine::{audio_mix::SessionLaunch, network, platform_plan::PlatformPlan, InputKind};

const AAC: &str = "avenc_aac ! aacparse";
const OPUS: &str = "opusenc";
const FIRST: Layout = Layout {
    seconds: 6,
    sound: &[(66, AAC)],
};

#[test]
fn picture_and_sound_move_to_a_replaced_sound_track() {
    let next = Layout {
        seconds: 10,
        sound: &[(67, AAC)],
    };
    let Some(ingest) = spliced(HardwareKind::Rk3588, &[FIRST, next]) else {
        return;
    };
    ingest.expect_program("before the new layout", ONE_SECOND);
    let elements = ingest.pipeline.children().len();
    ingest.expect_layout(2);
    ingest.expect_program("after the new layout", 3 * ONE_SECOND);
    assert_eq!(ingest.pipeline.children().len(), elements, "left behind");
    ingest.expect_sound_reported(true);
    ingest.expect_untroubled();
    ingest.session.expect_drained_stop();
}

#[test]
fn picture_stays_while_sound_goes_away_and_sound_returns() {
    let silent = Layout {
        seconds: 4,
        sound: &[],
    };
    let Some(ingest) = spliced(
        HardwareKind::Rk3588,
        &[
            FIRST,
            silent,
            Layout {
                seconds: 8,
                ..FIRST
            },
        ],
    ) else {
        return;
    };
    ingest.expect_program("before the sound goes", ONE_SECOND);
    ingest.expect_layout(2);
    ingest.expect_picture("without sound", 2 * ONE_SECOND);
    ingest.expect_sound_reported(false);
    ingest.expect_layout(3);
    ingest.expect_program("after the sound returns", 3 * ONE_SECOND);
    ingest.expect_sound_reported(true);
    ingest.expect_untroubled();
    ingest.session.expect_drained_stop();
}

#[test]
fn picture_stays_when_the_new_sound_cannot_be_decoded() {
    let next = Layout {
        seconds: 10,
        sound: &[(67, OPUS)],
    };
    let Some(ingest) = spliced(HardwareKind::Rk3588, &[FIRST, next]) else {
        return;
    };
    ingest.expect_program("before the new layout", ONE_SECOND);
    ingest.expect_layout(2);
    ingest.expect_picture("after the new layout", 3 * ONE_SECOND);
    ingest.expect_sound_reported(false);
    ingest.expect_untroubled();
    ingest.session.expect_drained_stop();
}

/// One of the new tracks can be decoded. It need not be the first.
#[test]
fn sound_moves_to_the_new_track_that_can_be_decoded() {
    for sound in [&[(67, OPUS), (68, AAC)], &[(67, AAC), (68, OPUS)]] {
        let next = Layout { seconds: 10, sound };
        let Some(ingest) = spliced(HardwareKind::Rk3588, &[FIRST, next]) else {
            return;
        };
        ingest.expect_program("before the new layout", ONE_SECOND);
        ingest.expect_layout(2);
        ingest.expect_program("after the new layout", 3 * ONE_SECOND);
        ingest.expect_sound_reported(true);
        ingest.expect_untroubled();
        ingest.session.expect_drained_stop();
    }
}

#[test]
fn a_second_sound_track_is_left_out() {
    let both = Layout {
        seconds: 10,
        sound: &[(66, AAC), (67, AAC)],
    };
    let Some(ingest) = spliced(HardwareKind::Rk3588, &[both]) else {
        return;
    };
    ingest.expect_program("with two tracks", 3 * ONE_SECOND);
    let mux = ingest.pipeline.by_name("mux").unwrap();
    assert_eq!(mux.sink_pads().len(), 2, "picture and one sound track");
    let demux = ingest.source.static_pad("src").unwrap().peer().unwrap();
    let tracks = demux.parent_element().unwrap().src_pads();
    let played = tracks.iter().filter(|pad| {
        network::network_pad_media(pad) == network::NetworkMedia::Audio && pad.is_linked()
    });
    let played: Vec<_> = played.map(|pad| pad.name()).collect();
    assert!(
        matches!(&played[..], [name] if name.ends_with("_0042")),
        "not the first track: {played:?}"
    );
    ingest.expect_sound_reported(true);
    ingest.expect_untroubled();
    ingest.session.expect_drained_stop();
}

/// A first track that cannot be decoded is an error the user is told about. The
/// muxer must not wait for it.
#[test]
fn picture_runs_when_the_first_sound_cannot_be_decoded() {
    let only = Layout {
        seconds: 10,
        sound: &[(66, OPUS)],
    };
    let Some(ingest) = spliced(HardwareKind::Rk3588, &[only]) else {
        return;
    };
    ingest.expect_picture("with unknown sound", 3 * ONE_SECOND);
    ingest.expect_sound_reported(false);
    let error = ingest
        .pipeline
        .bus()
        .unwrap()
        .pop_filtered(&[gst::MessageType::Error]);
    assert!(error.is_some(), "nobody is told that the sound is missing");
    ingest.session.expect_drained_stop();
}

/// The autoplugging demuxer removes the old pads first, and does not end them.
#[test]
fn autoplugged_sound_goes_away_and_returns_on_another_track() {
    let silent = Layout {
        seconds: 4,
        sound: &[],
    };
    let next = Layout {
        seconds: 8,
        sound: &[(67, AAC)],
    };
    let Some(ingest) = spliced(HardwareKind::Generic, &[FIRST, silent, next]) else {
        return;
    };
    ingest.expect_program("before the sound goes", ONE_SECOND);
    ingest.expect_layout(2);
    ingest.expect_picture("without sound", 2 * ONE_SECOND);
    ingest.expect_sound_reported(false);
    ingest.expect_layout(3);
    ingest.expect_program("after the sound returns", 3 * ONE_SECOND);
    ingest.expect_sound_reported(true);
    ingest.expect_untroubled();
    ingest.session.expect_drained_stop();
}

/// The engine's own network leg, with the platform's demuxer and sound path.
struct Spliced {
    session: Ingest,
    layouts: Arc<AtomicU64>,
}

impl std::ops::Deref for Spliced {
    type Target = Ingest;
    fn deref(&self) -> &Ingest {
        &self.session
    }
}

fn spliced(platform: HardwareKind, layouts: &[Layout]) -> Option<Spliced> {
    gst::init().unwrap();
    for factory in [
        "srtsrc",
        "srtsink",
        "tsdemux",
        "x264enc",
        "opusenc",
        "avenc_aac",
        "avdec_aac",
        "avdec_h264",
    ] {
        if gst::ElementFactory::find(factory).is_none() {
            eprintln!("SKIP ingest layout: '{factory}' unavailable");
            return None;
        }
    }
    let matrix = super::super::two_cameras("a-cam");
    let (pipeline, switch, program, silenced) = {
        let mut inner = matrix.engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.launch.kind = Some(SessionLaunch::Single("embedded".into()));
        (
            session.pipeline.clone(),
            session.switch.clone().unwrap(),
            session.program_sink.clone(),
            Arc::clone(&session.launch.embedded_silenced),
        )
    };
    pipeline.set_state(gst::State::Null).unwrap();
    let mux = pipeline.by_name("mux").unwrap();
    let frames = count(&mux.sink_pads()[0]);
    let output = count(&program.static_pad("sink").unwrap());
    let sound = Arc::<AtomicU64>::default();
    let counter = Arc::clone(&sound);
    mux.connect_pad_added(move |_, pad| {
        let counter = Arc::clone(&counter);
        pad.add_probe(gst::PadProbeType::BUFFER, move |_, _| {
            counter.fetch_add(1, Ordering::Relaxed);
            gst::PadProbeReturn::Ok
        });
    });
    let feed = Feed::start(record(layouts));
    let (demux, link) = network::decode_path(PlatformPlan::new(platform));
    let input = network::splice_network_leg_with(
        &pipeline,
        &switch,
        &mux,
        &InputKind::SrtIngest { port: feed.port },
        &matrix.output_caps.lock().unwrap().parse().unwrap(),
        9,
        Some(network::EmbeddedSound {
            branch: network::resolve_network_audio_branch(None),
            delay_ms: Arc::new(Mutex::new(0)),
            silenced,
        }),
        None,
        PlatformPlan::new(HardwareKind::Generic),
        (
            demux,
            Box::new(move |pipeline, pad, dest| {
                // The platform's hardware decoder is not available to a test.
                if demux == "tsdemux"
                    && network::network_pad_media(pad) == network::NetworkMedia::Video
                {
                    decode_video(pipeline, pad, dest);
                    return Ok(());
                }
                link(pipeline, pad, dest)
            }),
        ),
    )
    .unwrap();
    let element = |factory: &str| {
        pipeline
            .iterate_elements()
            .into_iter()
            .flatten()
            .find(|element| element.factory().is_some_and(|f| f.name() == factory))
            .unwrap()
    };
    if demux == "decodebin" {
        // Which hardware decoder a test machine has must not matter.
        element(demux).set_property("force-sw-decoders", true);
    }
    let source = element("srtsrc");
    let layouts = Arc::<AtomicU64>::default();
    let seen = Arc::clone(&layouts);
    element(demux).connect_no_more_pads(move |_| {
        seen.fetch_add(1, Ordering::Relaxed);
    });
    pipeline.set_state(gst::State::Playing).unwrap();
    let session = Ingest {
        feed,
        pipeline,
        program,
        source,
        frames,
        sound,
        output,
        _matrix: matrix,
    };
    let (settled, ..) = session.pipeline.state(gst::ClockTime::from_seconds(5));
    settled.unwrap();
    switch.set_property("active-pad", &input);
    Some(Spliced { session, layouts })
}

impl Spliced {
    fn expect_layout(&self, wanted: u64) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.layouts.load(Ordering::Relaxed) < wanted {
            assert!(Instant::now() < deadline, "layout {wanted} never arrived");
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// Picture reaches the muxer and the muxer sends.
    fn expect_picture(&self, when: &str, wanted: u64) {
        let output = self.output.load(Ordering::Relaxed);
        self.expect_frames(when, wanted);
        assert!(
            self.output.load(Ordering::Relaxed) > output,
            "{when}: frames reached the muxer but nothing left it"
        );
    }

    fn expect_sound_reported(&self, plays: bool) {
        let inner = self.session._matrix.engine.inner.lock();
        let report = inner.session.as_ref().unwrap().audio_report();
        assert_eq!(report.audio_silenced, Some(!plays));
    }

    /// No error on the bus, and the input did not leave the program.
    fn expect_untroubled(&self) {
        let bus = self.pipeline.bus().unwrap();
        while let Some(message) = bus.pop() {
            match message.view() {
                gst::MessageView::Error(error) => {
                    panic!("pipeline error: {} {:?}", error.error(), error.debug())
                }
                gst::MessageView::Element(element) => assert!(
                    element
                        .structure()
                        .is_none_or(|s| s.name() != network::INGEST_ENDED),
                    "the input was given up"
                ),
                _ => {}
            }
        }
    }
}

/// What a publisher sends for a while: one picture at PID 65, and these sound
/// tracks by PID and encoder.
#[derive(Clone, Copy)]
struct Layout {
    seconds: u64,
    sound: &'static [(u16, &'static str)],
}

/// One continuous transport stream. Each layout has its own version of the program map.
fn record(layouts: &[Layout]) -> Vec<(Duration, Vec<u8>)> {
    let mut packets = Vec::new();
    let mut start = 0;
    for (version, layout) in (0u8..).zip(layouts) {
        let offset = start * 1_000_000_000;
        let mut sound = String::new();
        let mut programs = String::new();
        for (pid, encoder) in layout.sound {
            sound += &format!(
                "audiotestsrc num-buffers={} timestamp-offset={offset} ! audioconvert \
                 ! audio/x-raw,rate=48000,channels=2 ! {encoder} ! queue ! mux.sink_{pid} ",
                layout.seconds * 47
            );
            programs += &format!(",sink_{pid}=1");
        }
        let pipeline = gst::parse::launch(&format!(
            "videotestsrc num-buffers={} timestamp-offset={offset} \
             ! video/x-raw,format=I420,width=320,height=240,framerate=30/1 \
             ! x264enc tune=zerolatency speed-preset=ultrafast key-int-max=30 ! h264parse ! queue ! mux.sink_65 \
             {sound} mpegtsmux name=mux alignment=7 prog-map=program_map,sink_65=1{programs},PCR_1=sink_65 \
             ! appsink name=out sync=false",
            layout.seconds * ONE_SECOND
        ))
        .unwrap()
        .downcast::<gst::Pipeline>()
        .unwrap();
        let out = pipeline
            .by_name("out")
            .unwrap()
            .downcast::<AppSink>()
            .unwrap();
        pipeline.set_state(gst::State::Playing).unwrap();
        let begin = Duration::from_secs(start);
        let mut due = begin;
        let mut first = None;
        while let Ok(sample) = out.pull_sample() {
            let buffer = sample.buffer().unwrap();
            if let Some(pts) = buffer.pts() {
                let first = *first.get_or_insert(pts);
                due = due.max(begin + Duration::from_nanos(pts.saturating_sub(first).nseconds()));
            }
            let mut data = buffer.map_readable().unwrap().to_vec();
            for packet in data.chunks_exact_mut(188) {
                set_program_map_version(packet, version);
            }
            packets.push((due, data));
        }
        pipeline.set_state(gst::State::Null).unwrap();
        start += layout.seconds;
    }
    packets
}

/// A demuxer reads a program map again only when its version differs.
fn set_program_map_version(packet: &mut [u8], version: u8) {
    const PROGRAM_MAP: u8 = 2;
    if packet[1] & 0x40 == 0 {
        return;
    }
    let payload = match packet[3] & 0x20 {
        0 => 4,
        _ => 5 + usize::from(packet[4]),
    };
    if packet.get(payload) != Some(&0) || packet.get(payload + 1) != Some(&PROGRAM_MAP) {
        return;
    }
    let table = payload + 1;
    let length = usize::from(packet[table + 1] & 0x0f) << 8 | usize::from(packet[table + 2]);
    let crc = table + 3 + length - 4;
    packet[table + 5] = packet[table + 5] & 0xc1 | version << 1;
    let sum = packet[table..crc].iter().fold(u32::MAX, |sum, byte| {
        (0..8).fold(sum ^ u32::from(*byte) << 24, |sum, _| {
            sum << 1 ^ (if sum >> 31 == 1 { 0x04c1_1db7 } else { 0 })
        })
    });
    packet[crc..crc + 4].copy_from_slice(&sum.to_be_bytes());
}
