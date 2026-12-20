//! Only retirement can end the program. A live capture leg may end without it.

use gst::prelude::*;
use gstreamer as gst;
use parking_lot::Mutex;

// The drain runs on its own native worker, after the session has been detached.
// Track the exact graph, not an operator-wide flag or a seqnum a demuxer can replace.
static STATE: Mutex<State> = Mutex::new(State {
    draining: Vec::new(),
    held: Vec::new(),
});

struct State {
    draining: Vec<gst::Pipeline>,
    held: Vec<HeldEos>,
}

struct HeldEos {
    pipeline: gst::glib::WeakRef<gst::Pipeline>,
    src: gst::glib::WeakRef<gst::Pad>,
    sink: gst::glib::WeakRef<gst::Pad>,
    seqnum: gst::Seqnum,
}

impl HeldEos {
    fn replay(self) -> bool {
        let (Some(src), Some(sink)) = (self.src.upgrade(), self.sink.upgrade()) else {
            return false;
        };
        // Rebind may have replaced the peer or restarted the stream on this link.
        // The old EOS can only finish the stream that actually stored it.
        src.peer().as_ref() == Some(&sink)
            && src
                .sticky_event::<gst::event::Eos>(0)
                .filter(|event| event.seqnum() == self.seqnum)
                .is_some_and(|event| sink.send_event(event))
    }
}

pub(super) struct Drain<'a> {
    pipeline: &'a gst::Pipeline,
    held: Vec<HeldEos>,
}

impl<'a> Drain<'a> {
    pub(super) fn begin(pipeline: &'a gst::Pipeline) -> Self {
        let mut state = STATE.lock();
        state.draining.push(pipeline.clone());
        let held = state
            .held
            .extract_if(.., |eos| eos.pipeline.upgrade().as_ref() == Some(pipeline))
            .collect();
        Self { pipeline, held }
    }

    pub(super) fn replay(&mut self) -> bool {
        // Sending EOS from the bin cannot get a second event through a pad that
        // already stored sticky EOS. Finish those links from the receiving side.
        let mut accepted = false;
        for eos in self.held.drain(..) {
            accepted |= eos.replay();
        }
        accepted
    }
}

impl Drop for Drain<'_> {
    fn drop(&mut self) {
        let mut state = STATE.lock();
        if let Some(index) = state
            .draining
            .iter()
            .position(|pipeline| pipeline == self.pipeline)
        {
            state.draining.swap_remove(index);
        }
    }
}

/// Whether the session that owns this pipeline is ending its program.
pub(super) fn is_draining(pipeline: &gst::Pipeline) -> bool {
    STATE.lock().draining.contains(pipeline)
}

pub(super) fn contain(pad: &gst::Pad, on_end: impl Fn(&gst::Pad) + Send + Sync + 'static) {
    pad.add_probe(gst::PadProbeType::EVENT_DOWNSTREAM, move |pad, info| {
        let Some(event) = info
            .event()
            .filter(|event| event.type_() == gst::EventType::Eos)
        else {
            return gst::PadProbeReturn::Ok;
        };
        let mut parent = pad.parent();
        while let Some(object) = parent {
            parent = object.parent();
            if let Ok(pipeline) = object.downcast::<gst::Pipeline>() {
                let peer = pad.peer();
                let link = peer.as_ref().map(|peer| {
                    if pad.direction() == gst::PadDirection::Src {
                        (pad, peer)
                    } else {
                        (peer, pad)
                    }
                });
                {
                    let mut state = STATE.lock();
                    if state.draining.contains(&pipeline) {
                        return gst::PadProbeReturn::Ok;
                    }
                    if let Some((src, sink)) = link {
                        // A restarted input can reuse the same sink pad.
                        state.held.retain(|eos| {
                            eos.src.upgrade().is_some()
                                && eos.sink.upgrade().is_some_and(|old| &old != sink)
                        });
                        state.held.push(HeldEos {
                            pipeline: pipeline.downgrade(),
                            src: src.downgrade(),
                            sink: sink.downgrade(),
                            seqnum: event.seqnum(),
                        });
                    }
                }
                on_end(pad);
                break;
            }
        }
        gst::PadProbeReturn::Drop
    });
}

pub(super) fn contain_camera(pad: &gst::Pad) {
    contain(pad, |pad| {
        // Use the normal bus path even for EOS with no preceding source error.
        // The streaming task must not try to select or tear down its own leg.
        if let Some(tail) = pad.parent_element() {
            gst::element_error!(tail, gst::ResourceError::Read, ("Live capture ended"));
        }
    });
}
