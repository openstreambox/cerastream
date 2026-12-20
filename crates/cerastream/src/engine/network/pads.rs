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
    /// The head whose data says whether the sound plays.
    watched: Mutex<Option<gst::Pad>>,
}

impl SoundOutput {
    pub(super) fn new(mux: &gst::Element, shared: EmbeddedSound) -> Self {
        Self {
            mux: mux.clone(),
            shared,
            track: Mutex::default(),
            head: Mutex::default(),
            watched: Mutex::default(),
        }
    }

    fn watched_head(&self, pipeline: &gst::Pipeline) -> Result<gst::Pad, EngineError> {
        let head = self.head(pipeline)?;
        let mut watched = self.watched.lock();
        if watched.as_ref() != Some(&head) {
            watch(&head, pipeline, &self.shared.silenced);
            *watched = Some(head.clone());
        }
        Ok(head)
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
        let replaces = {
            let mut track = track.lock();
            if track.live.is_some() {
                track.spare.push(pad.clone());
                return;
            }
            track.live = Some(pad.clone());
            std::mem::replace(&mut track.played, true)
        };
        if let Err(error) = self.connect(media, pad, replaces) {
            if media == NetworkMedia::Audio {
                // The program may still bring a track that plays.
                track.lock().live.take_if(|live| live == pad);
            }
            self.refused(media, &error, replaces);
        }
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

    /// The pad in use ended. Connects the first waiting pad that can replace it.
    /// Returns false when the end is the end of this media.
    fn ended(&self, media: NetworkMedia, pad: &gst::Pad) -> bool {
        let Some(track) = self.track(media) else {
            return false;
        };
        if track.lock().live.as_ref() != Some(pad) {
            return false;
        }
        let draining = self
            .pipeline
            .upgrade()
            .is_none_or(|pipeline| capture_eos::is_draining(&pipeline));
        let mut refusal = None;
        loop {
            let next = {
                let mut track = track.lock();
                let next = track
                    .spare
                    .iter()
                    .position(|spare| spare.sticky_event::<gst::event::Eos>(0).is_none())
                    .filter(|_| !draining)
                    .map(|index| track.spare.remove(index));
                track.live.clone_from(&next);
                next
            };
            let Some(next) = next else {
                break;
            };
            match self.connect(media, &next, true) {
                Ok(()) => return true,
                Err(error) => refusal = Some(error),
            }
        }
        if let Some(error) = refusal {
            self.refused(media, &error, true);
            return true;
        }
        if media == NetworkMedia::Video && !draining {
            self.video_ended.store(true, Ordering::Relaxed);
        }
        false
    }

    fn connect(
        &self,
        media: NetworkMedia,
        pad: &gst::Pad,
        replaces: bool,
    ) -> Result<(), EngineError> {
        let Some(pipeline) = self.pipeline.upgrade() else {
            return Ok(());
        };
        let head = match (&self.sound, media) {
            (Some(sound), NetworkMedia::Audio) => sound.watched_head(&pipeline)?,
            _ if self.video_ended.load(Ordering::Relaxed) => {
                return Err(EngineError::Internal(
                    "the picture of this input has ended".into(),
                ))
            }
            _ => self.video_head.clone(),
        };
        release(&pipeline, &head, pad)?;
        (self.link)(&pipeline, pad, &head)?;
        if replaces {
            let name = name(media);
            cerastream_core::jlog!(Info, "network input: {name} moved to {}", pad.name());
        }
        Ok(())
    }

    /// No pad of this media could be connected.
    fn refused(&self, media: NetworkMedia, error: &EngineError, replaces: bool) {
        if let (NetworkMedia::Audio, true) = (media, replaces) {
            // The picture goes on. The loss is in the session's audio report.
            cerastream_core::jlog!(Warning, "network input: new sound refused: {error}");
        } else {
            let name = name(media);
            cerastream_core::jlog!(Error, "network input: {name} refused: {error}");
            if let Some(pipeline) = self.pipeline.upgrade().filter(|_| self.declared) {
                gst::element_error!(pipeline, gst::StreamError::Decode, ("{error}"));
            }
        }
        if media == NetworkMedia::Audio {
            self.sound_lost();
        } else {
            self.video_ended.store(true, Ordering::Relaxed);
            end(&self.video_head);
        }
    }

    fn sound_lost(&self) {
        let Some(sound) = &self.sound else {
            return;
        };
        let head =
            self.pipeline
                .upgrade()
                .and_then(|pipeline| match embedded_mix_head(&pipeline) {
                    Some(head) => head.ok(),
                    None => sound.head.lock().clone(),
                });
        // The end itself is what the report goes by.
        match head {
            Some(head) => end(&head),
            None => sound.shared.silenced.store(true, Ordering::Relaxed),
        }
    }
}

fn name(media: NetworkMedia) -> &'static str {
    match media {
        NetworkMedia::Audio => "sound",
        _ => "picture",
    }
}

/// Reports the sound by what reaches its branch: decoded data, or the end of it.
fn watch(head: &gst::Pad, pipeline: &gst::Pipeline, silenced: &Arc<AtomicBool>) {
    let (pipeline, silenced) = (pipeline.downgrade(), Arc::clone(silenced));
    let data = gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST;
    head.add_probe(
        data | gst::PadProbeType::EVENT_DOWNSTREAM,
        move |_, info| {
            match info.event().map(|event| event.type_()) {
                None => silenced.store(false, Ordering::Relaxed),
                // The end of the whole program is no loss.
                Some(gst::EventType::Eos) => {
                    let draining = pipeline
                        .upgrade()
                        .is_none_or(|pipeline| capture_eos::is_draining(&pipeline));
                    if !draining {
                        silenced.store(true, Ordering::Relaxed);
                    }
                }
                Some(_) => {}
            }
            gst::PadProbeReturn::Ok
        },
    );
}

fn take_over(pads: &Weak<IngestPads>, media: NetworkMedia, pad: &gst::Pad) -> bool {
    pads.upgrade().is_some_and(|pads| pads.ended(media, pad))
}

/// Tells a branch that no more data follows. A later track starts it again.
pub(super) fn end(head: &gst::Pad) {
    if head.sticky_event::<gst::event::StreamStart>(0).is_none() {
        head.send_event(gst::event::StreamStart::new("ended"));
    }
    if head.sticky_event::<gst::event::Eos>(0).is_none() {
        head.send_event(gst::event::Eos::new());
    }
}

/// Takes the decode step of the previous track away from `head`, back to the demuxer
/// that owns `next`. On an error the step keeps its place.
pub(super) fn release(
    pipeline: &gst::Pipeline,
    head: &gst::Pad,
    next: &gst::Pad,
) -> Result<(), EngineError> {
    let demux = next
        .parent_element()
        .ok_or_else(|| EngineError::Internal("the new pad has left its demuxer".into()))?;
    let mut step = Vec::new();
    let mut src = head.peer();
    while let Some(element) = src.and_then(|src| src.parent_element()) {
        if element == demux {
            break;
        }
        src = element.static_pad("sink").and_then(|sink| sink.peer());
        step.push(element);
    }
    close(pipeline, &step)?;
    if let Some(src) = head.peer() {
        let _ = src.unlink(head);
    }
    Ok(())
}

/// Closes a decode step and takes it out of the pipeline. An element that does not
/// close may still hold its hardware. The step then stays in the pipeline, whose own
/// release is not complete before that element is closed.
pub(super) fn close(pipeline: &gst::Pipeline, step: &[gst::Element]) -> Result<(), EngineError> {
    let mut open = None;
    for element in step {
        // The pipeline may be changing state at the same time.
        element.set_locked_state(true);
        if element.set_state(gst::State::Null).is_err()
            || element.current_state() != gst::State::Null
        {
            open = Some(element.name());
        }
    }
    if let Some(name) = open {
        for element in step {
            element.set_locked_state(false);
        }
        return Err(EngineError::Internal(format!("{name} does not close")));
    }
    for element in step {
        let _ = pipeline.remove(element);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
