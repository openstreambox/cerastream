//! Which demuxer pads feed the program. A publisher may change its program layout
//! without reconnecting, and the demuxer then replaces every pad, also that of a
//! track that stays the same.
//!
//! `tsdemux` adds the new pads first and ends the old ones after that, so a new pad
//! waits as a spare until the pad in use ends. `decodebin` removes the old pads
//! first and does not end them.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use cerastream_ipc::error::EngineError;
use gst::prelude::*;
use gstreamer as gst;
use parking_lot::Mutex;

use super::super::{audio_mix::embedded_mix_head, capture_eos};
use super::{build_embedded_audio, network_pad_media, EmbeddedSound, NetworkMedia, PadLinker};

/// The demuxer pads of one kind of media.
#[derive(Default)]
struct Track {
    live: Option<gst::Pad>,
    spare: Vec<gst::Pad>,
    /// A pad of this kind was connected before, now or earlier.
    played: bool,
}

pub(super) struct SoundOutput {
    mux: gst::Element,
    shared: EmbeddedSound,
    track: Mutex<Track>,
    /// Built with the first sound, so a picture-only publish never leaves the mux
    /// waiting for a sound pad, and kept for every later one.
    head: Mutex<Option<gst::Pad>>,
}

impl SoundOutput {
    pub(super) fn new(mux: &gst::Element, shared: EmbeddedSound) -> Self {
        Self {
            mux: mux.clone(),
            shared,
            track: Mutex::default(),
            head: Mutex::default(),
        }
    }

    fn head(&self, pipeline: &gst::Pipeline) -> Result<gst::Pad, EngineError> {
        // A re-bind may replace the head of a mix.
        if let Some(head) = embedded_mix_head(pipeline) {
            return head;
        }
        let mut head = self.head.lock();
        if let Some(head) = head.as_ref() {
            return Ok(head.clone());
        }
        let delay_ms = self.shared.delay_ms.lock();
        let (built, _) = build_embedded_audio(pipeline, &self.mux, &self.shared.branch, *delay_ms)?;
        Ok(head.insert(built).clone())
    }

    fn silenced(&self, silenced: bool) {
        self.shared.silenced.store(silenced, Ordering::Relaxed);
    }
}

pub(super) struct IngestPads {
    pipeline: gst::glib::WeakRef<gst::Pipeline>,
    /// The demuxer hands out encoded pads that only a declared decoder may take. A
    /// refusal is then reported on the bus.
    declared: bool,
    link: Box<PadLinker>,
    video_head: gst::Pad,
    video: Mutex<Track>,
    /// The picture ended and its leg has left the session.
    video_ended: AtomicBool,
    sound: Option<SoundOutput>,
}

impl IngestPads {
    pub(super) fn new(
        pipeline: &gst::Pipeline,
        declared: bool,
        link: Box<PadLinker>,
        video_head: gst::Pad,
        sound: Option<SoundOutput>,
    ) -> Arc<Self> {
        Arc::new(Self {
            pipeline: pipeline.downgrade(),
            declared,
            link,
            video_head,
            video: Mutex::default(),
            video_ended: AtomicBool::new(false),
            sound,
        })
    }

    fn track(&self, media: NetworkMedia) -> Option<&Mutex<Track>> {
        match media {
            NetworkMedia::Video => Some(&self.video),
            NetworkMedia::Audio => self.sound.as_ref().map(|sound| &sound.track),
            NetworkMedia::Unknown => None,
        }
    }

    pub(super) fn added(self: &Arc<Self>, pad: &gst::Pad) {
        let media = network_pad_media(pad);
        let Some(track) = self.track(media) else {
            return;
        };
        let weak = Arc::downgrade(self);
        pad.add_probe(gst::PadProbeType::EVENT_DOWNSTREAM, move |pad, info| {
            let ends = info
                .event()
                .is_some_and(|event| event.type_() == gst::EventType::Eos);
            if ends && take_over(&weak, media, pad) {
                return gst::PadProbeReturn::Drop;
            }
            gst::PadProbeReturn::Ok
        });
        {
            let mut track = track.lock();
            if track.live.is_some() {
                track.spare.push(pad.clone());
                return;
            }
            track.live = Some(pad.clone());
        }
        self.connect(media, pad);
    }

    pub(super) fn removed(&self, pad: &gst::Pad) {
        for media in [NetworkMedia::Video, NetworkMedia::Audio] {
            let Some(track) = self.track(media) else {
                continue;
            };
            let was_live = {
                let mut track = track.lock();
                track.spare.retain(|spare| spare != pad);
                track.live.take_if(|live| live == pad).is_some()
            };
            // Nothing says that the sound is over, and the mux would wait for it.
            if was_live && media == NetworkMedia::Audio {
                self.sound_lost();
            }
        }
    }

    /// The pad in use ended. Connects the pad that replaces it, if there is one.
    fn ended(&self, media: NetworkMedia, pad: &gst::Pad) -> bool {
        let Some(track) = self.track(media) else {
            return false;
        };
        let draining = self
            .pipeline
            .upgrade()
            .is_none_or(|pipeline| capture_eos::is_draining(&pipeline));
        let next = {
            let mut track = track.lock();
            if track.live.as_ref() != Some(pad) {
                return false;
            }
            let next = track
                .spare
                .iter()
                .position(|spare| spare.sticky_event::<gst::event::Eos>(0).is_none())
                .filter(|_| !draining)
                .map(|index| track.spare.remove(index));
            track.live.clone_from(&next);
            next
        };
        match (&next, media) {
            (Some(next), _) => self.connect(media, next),
            (None, _) if draining => {}
            (None, NetworkMedia::Video) => self.video_ended.store(true, Ordering::Relaxed),
            (None, _) => {
                if let Some(sound) = &self.sound {
                    sound.silenced(true);
                }
            }
        }
        next.is_some()
    }

    fn connect(&self, media: NetworkMedia, pad: &gst::Pad) {
        let (Some(pipeline), Some(track)) = (self.pipeline.upgrade(), self.track(media)) else {
            return;
        };
        let replaces = std::mem::replace(&mut track.lock().played, true);
        let head = match (&self.sound, media) {
            (Some(sound), NetworkMedia::Audio) => sound.head(&pipeline),
            _ if self.video_ended.load(Ordering::Relaxed) => Err(EngineError::Internal(
                "the picture of this input has ended".into(),
            )),
            _ => Ok(self.video_head.clone()),
        };
        let linked = head.as_ref().map_err(ToString::to_string).and_then(|head| {
            release(&pipeline, head, pad);
            (self.link)(&pipeline, pad, head).map_err(|error| error.to_string())
        });
        let name = match media {
            NetworkMedia::Audio => "sound",
            _ => "picture",
        };
        let Err(error) = linked else {
            if let Some(sound) = self.sound.as_ref().filter(|_| media == NetworkMedia::Audio) {
                sound.silenced(false);
            }
            if replaces {
                cerastream_core::jlog!(Info, "network input: {name} moved to {}", pad.name());
            }
            return;
        };
        if let (NetworkMedia::Audio, true) = (media, replaces) {
            // The picture goes on. The loss is in the session's audio report.
            cerastream_core::jlog!(Warning, "network input: new sound refused: {error}");
        } else {
            cerastream_core::jlog!(Error, "network input: {name} refused: {error}");
            if self.declared {
                gst::element_error!(pipeline, gst::StreamError::Decode, ("{error}"));
            }
        }
        match media {
            NetworkMedia::Audio => self.sound_lost(),
            _ => end(&self.video_head),
        }
    }

    fn sound_lost(&self) {
        let Some(sound) = &self.sound else {
            return;
        };
        sound.silenced(true);
        let head =
            self.pipeline
                .upgrade()
                .and_then(|pipeline| match embedded_mix_head(&pipeline) {
                    Some(head) => head.ok(),
                    None => sound.head.lock().clone(),
                });
        if let Some(head) = head {
            end(&head);
        }
    }
}

fn take_over(pads: &Weak<IngestPads>, media: NetworkMedia, pad: &gst::Pad) -> bool {
    pads.upgrade().is_some_and(|pads| pads.ended(media, pad))
}

/// Tells a branch that no more data follows. A later track starts it again.
fn end(head: &gst::Pad) {
    if head.sticky_event::<gst::event::StreamStart>(0).is_none() {
        head.send_event(gst::event::StreamStart::new("ended"));
    }
    if head.sticky_event::<gst::event::Eos>(0).is_none() {
        head.send_event(gst::event::Eos::new());
    }
}

/// Takes the decode step of the previous track away from `head`, back to the demuxer
/// that owns `next`.
pub(super) fn release(pipeline: &gst::Pipeline, head: &gst::Pad, next: &gst::Pad) {
    let demux = next.parent_element();
    let mut sink = head.clone();
    while let Some(src) = sink.peer() {
        let _ = src.unlink(&sink);
        let Some(element) = src.parent_element().filter(|e| Some(e) != demux.as_ref()) else {
            break;
        };
        // The pipeline may be changing state at the same time.
        element.set_locked_state(true);
        let upstream = element.static_pad("sink");
        let _ = element.set_state(gst::State::Null);
        let _ = pipeline.remove(&element);
        let Some(upstream) = upstream else {
            break;
        };
        sink = upstream;
    }
}
