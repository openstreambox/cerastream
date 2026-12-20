use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use gstreamer as gst;
use gstreamer::glib;
use gstreamer::prelude::*;
use gstreamer::subclass::prelude::*;
use parking_lot::Mutex;

use super::super::{link_dynamic_source_pad, resolve_network_audio_branch, PadLinker};
use super::{EmbeddedSound, IngestPads, SoundOutput};
use crate::engine::teardown::verified_null;
use cerastream_ipc::error::EngineError;

const RAW: &str = "audio/x-raw,format=S16LE,layout=interleaved,rate=48000,channels=2";
const PICTURE: &str = "video/x-raw,format=I420,width=16,height=16,framerate=30/1";

/// A decoder whose close fails while it is told to.
mod decoder {
    use super::*;

    #[derive(Default)]
    pub struct Decoder {
        pub(super) stuck: AtomicBool,
    }

    #[glib::object_subclass]
    impl ObjectSubclass for Decoder {
        const NAME: &'static str = "CerastreamIngestPadsDecoder";
        type Type = super::Decoder;
        type ParentType = gst::Element;
    }
    impl ObjectImpl for Decoder {
        fn constructed(&self) {
            self.parent_constructed();
            for (name, direction) in [
                ("sink", gst::PadDirection::Sink),
                ("src", gst::PadDirection::Src),
            ] {
                let pad = gst::Pad::builder(direction).name(name).build();
                self.obj().add_pad(&pad).unwrap();
            }
        }
    }
    impl GstObjectImpl for Decoder {}
    impl ElementImpl for Decoder {
        fn change_state(
            &self,
            step: gst::StateChange,
        ) -> Result<gst::StateChangeSuccess, gst::StateChangeError> {
            if step == gst::StateChange::ReadyToNull && self.stuck.load(Ordering::Relaxed) {
                return Err(gst::StateChangeError);
            }
            self.parent_change_state(step)
        }
    }
}

glib::wrapper! {
    pub struct Decoder(ObjectSubclass<decoder::Decoder>) @extends gst::Element, gst::Object;
}

/// A demuxer whose tracks a test adds, feeds, ends and removes.
struct Publisher {
    pipeline: gst::Pipeline,
    demux: gst::Bin,
    pads: Arc<IngestPads>,
    silenced: Arc<AtomicBool>,
}

impl Publisher {
    fn new(link: Box<PadLinker>) -> Self {
        gst::init().unwrap();
        let pipeline = gst::Pipeline::new();
        let demux = gst::Bin::new();
        let mux = gst::ElementFactory::make("mpegtsmux").build().unwrap();
        let [program, picture] = [(); 2].map(|()| {
            gst::ElementFactory::make("fakesink")
                .property("async", false)
                .build()
                .unwrap()
        });
        pipeline.add(&demux).unwrap();
        pipeline.add_many([&mux, &program, &picture]).unwrap();
        mux.link(&program).unwrap();
        let sound = EmbeddedSound {
            branch: resolve_network_audio_branch(None),
            delay_ms: Arc::default(),
            silenced: Arc::default(),
        };
        let silenced = Arc::clone(&sound.silenced);
        let pads = IngestPads::new(
            &pipeline,
            true,
            link,
            picture.static_pad("sink").unwrap(),
            Some(SoundOutput::new(&mux, sound)),
        );
        pipeline.set_state(gst::State::Playing).unwrap();
        Self {
            pipeline,
            demux,
            pads,
            silenced,
        }
    }

    fn add(&self, name: &str, caps: &str) -> gst::Pad {
        let pad = gst::Pad::builder(gst::PadDirection::Src).name(name).build();
        pad.set_active(true).unwrap();
        self.demux.add_pad(&pad).unwrap();
        // Nothing is linked yet: the pad keeps them for its peer.
        pad.push_event(gst::event::StreamStart::new(name));
        pad.push_event(gst::event::Caps::new(&caps.parse().unwrap()));
        pad.push_event(gst::event::Segment::new(&gst::FormattedSegment::<
            gst::ClockTime,
        >::new()));
        self.pads.added(&pad);
        pad
    }

    fn silenced(&self) -> bool {
        self.silenced.load(Ordering::Relaxed)
    }

    fn error_posted(&self) -> bool {
        let bus = self.pipeline.bus().unwrap();
        bus.pop_filtered(&[gst::MessageType::Error]).is_some()
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

fn feed(pad: &gst::Pad) {
    let mut buffer = gst::Buffer::from_slice([0u8; 1920]);
    buffer.get_mut().unwrap().set_pts(gst::ClockTime::ZERO);
    let _ = pad.push(buffer);
}

fn end(pad: &gst::Pad) {
    pad.push_event(gst::event::Eos::new());
}

/// Puts `chain` between the pad and the branch, the way a declared decoder goes in.
fn insert(
    pipeline: &gst::Pipeline,
    pad: &gst::Pad,
    dest: &gst::Pad,
    chain: &[gst::Element],
) -> Result<(), EngineError> {
    pipeline.add_many(chain).unwrap();
    gst::Element::link_many(chain).unwrap();
    for element in chain {
        element.sync_state_with_parent().unwrap();
    }
    let last = chain.last().unwrap().static_pad("src").unwrap();
    last.link(dest).unwrap();
    pad.link(&chain[0].static_pad("sink").unwrap()).unwrap();
    Ok(())
}

fn identity() -> gst::Element {
    gst::ElementFactory::make("identity").build().unwrap()
}

/// A decoder that cannot be closed still holds its hardware. Nothing may open a
/// second one, and the session's release must not count as verified without it.
#[test]
fn a_decoder_that_does_not_close_keeps_its_place_and_the_fence() {
    for (media, caps) in [("audio", RAW), ("video", PICTURE)] {
        let decoders = Arc::<Mutex<Vec<Decoder>>>::default();
        let opened = Arc::clone(&decoders);
        let publisher = Publisher::new(Box::new(move |pipeline, pad, dest| {
            let decoder: Decoder = glib::Object::new();
            opened.lock().push(decoder.clone());
            insert(pipeline, pad, dest, &[identity(), decoder.upcast()])
        }));
        let first = publisher.add(&format!("{media}_0"), caps);
        publisher.add(&format!("{media}_1"), caps);
        let decoder = decoders.lock()[0].clone();
        decoder.imp().stuck.store(true, Ordering::Relaxed);

        end(&first);

        assert_eq!(decoders.lock().len(), 1, "{media}: a second decoder opened");
        let parent = decoder.parent();
        assert_eq!(parent.as_ref(), Some(publisher.pipeline.upcast_ref()));
        assert_eq!(publisher.silenced(), media == "audio");
        // Lost sound is in the report. A lost picture is an error.
        assert_eq!(publisher.error_posted(), media == "video");
        assert!(!verified_null(&publisher.pipeline), "{media}");
        decoder.imp().stuck.store(false, Ordering::Relaxed);
        assert!(verified_null(&publisher.pipeline), "{media}");
    }
}

#[test]
fn sound_returns_once_the_previous_decoder_closes() {
    let decoders = Arc::<Mutex<Vec<Decoder>>>::default();
    let opened = Arc::clone(&decoders);
    let publisher = Publisher::new(Box::new(move |pipeline, pad, dest| {
        let decoder: Decoder = glib::Object::new();
        opened.lock().push(decoder.clone());
        insert(pipeline, pad, dest, &[decoder.upcast()])
    }));
    let first = publisher.add("audio_0", RAW);
    let elements = publisher.pipeline.children().len();
    publisher.add("audio_1", RAW);
    let decoder = decoders.lock()[0].clone();
    decoder.imp().stuck.store(true, Ordering::Relaxed);
    end(&first);
    decoder.imp().stuck.store(false, Ordering::Relaxed);

    let third = publisher.add("audio_2", RAW);
    assert!(third.is_linked());
    assert_eq!(decoders.lock().len(), 2);
    assert_eq!(decoder.parent(), None);
    assert_eq!(publisher.pipeline.children().len(), elements);
}

#[test]
fn a_replaced_track_leaves_no_element_behind() {
    let publisher = Publisher::new(Box::new(|pipeline, pad, dest| {
        insert(pipeline, pad, dest, &[identity(), identity()])
    }));
    let mut live = publisher.add("audio_0", RAW);
    let elements = publisher.pipeline.children().len();
    for index in 1..5 {
        let next = publisher.add(&format!("audio_{index}"), RAW);
        end(&live);
        publisher.pads.removed(&live);
        publisher.demux.remove_pad(&live).unwrap();
        feed(&next);
        assert!(!publisher.silenced());
        assert_eq!(publisher.pipeline.children().len(), elements);
        live = next;
    }
}

/// A program may carry a track this box cannot decode next to one it can.
#[test]
fn a_playable_track_is_found_behind_one_that_is_not() {
    for next in [["bad", "good"], ["good", "bad"]] {
        for live in [true, false] {
            let publisher = Publisher::new(Box::new(|pipeline, pad, dest| {
                if pad.name().ends_with("bad") {
                    return Err(EngineError::ParamsInvalid("no decoder".into()));
                }
                insert(pipeline, pad, dest, &[identity()])
            }));
            let first = live.then(|| publisher.add("audio_first", RAW));
            let tracks = next.map(|name| publisher.add(&format!("audio_{name}"), RAW));
            if let Some(first) = &first {
                end(first);
            }
            for (name, track) in next.iter().zip(&tracks) {
                assert_eq!(track.is_linked(), *name == "good", "{next:?} {live}");
                feed(track);
            }
            assert!(!publisher.silenced(), "{next:?} {live}");
        }
    }
}

/// Sound is back when it is heard, not when a track is announced.
#[test]
fn only_decoded_sound_ends_the_silence() {
    let publisher = Publisher::new(Box::new(link_dynamic_source_pad));
    let first = publisher.add("audio_0", RAW);
    feed(&first);
    assert!(!publisher.silenced());
    publisher.pads.removed(&first);
    publisher.demux.remove_pad(&first).unwrap();
    assert!(publisher.silenced());

    let second = publisher.add("audio_1", RAW);
    assert!(publisher.silenced(), "nothing was heard yet");
    feed(&second);
    assert!(!publisher.silenced());
}

/// The muxer waits for every branch that has not ended.
#[test]
fn autoplugged_sound_without_a_decoder_ends_its_branch() {
    let publisher = Publisher::new(Box::new(link_dynamic_source_pad));
    let track = publisher.add("audio", "audio/x-cerastream-unknown");
    feed(&track);
    assert!(publisher.silenced());
    let head = publisher.pads.sound.as_ref().unwrap().head.lock().clone();
    assert!(head.unwrap().sticky_event::<gst::event::Eos>(0).is_some());
}
