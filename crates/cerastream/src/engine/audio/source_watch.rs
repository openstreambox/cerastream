//! Whether a program capture's PipeWire source still works while it delivers silence.
//!
//! A capture in the `pipewire.dummy` group keeps receiving zero-filled buffers when
//! its source failed to start or stopped later, exactly like a healthy input nobody
//! is making sound on. While a capture delivers only digital silence, its source node
//! is asked ([`node_state`](super::super::audio_meter::node_state)). Only a node seen
//! stopped fails the capture, and only one seen running or fresh sound clears it: an
//! unknown, missing or late answer changes nothing. A capture with sound is never
//! asked about.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use gstreamer as gst;
use parking_lot::Mutex;

use super::super::audio_meter::node_state::{NodeStates, Probe, PwDump};
use super::super::audio_meter::SourceNode;

/// How long a capture must have been open and silent before its node is asked: a
/// source that is still starting must not read as stopped.
const SETTLE: Duration = Duration::from_secs(1);

/// What a capture has delivered, counted on its streaming thread.
#[derive(Default)]
pub(super) struct Delivery {
    buffers: AtomicU64,
    heard: Mutex<Heard>,
}

#[derive(Clone, Copy, Default)]
struct Heard {
    /// Since when every buffer was digital silence; `None` after one with sound.
    silent_since: Option<Instant>,
    /// The last buffer with sound, kept through the silence after it.
    sound_at: Option<Instant>,
}

impl Delivery {
    pub(super) fn buffers(&self) -> u64 {
        self.buffers.load(Ordering::Relaxed)
    }

    fn heard(&self) -> Heard {
        *self.heard.lock()
    }

    fn note(&self, silent: bool, now: Instant) {
        let mut heard = self.heard.lock();
        if silent {
            heard.silent_since.get_or_insert(now);
        } else {
            *heard = Heard {
                silent_since: None,
                sound_at: Some(now),
            };
        }
        drop(heard);
        self.buffers.fetch_add(1, Ordering::Relaxed);
    }

    /// Count `pad`'s buffers.
    pub(super) fn watch(pad: &impl gst::prelude::IsA<gst::Pad>) -> Arc<Self> {
        use gst::prelude::PadExtManual;
        let delivery = Arc::new(Self::default());
        let counted = Arc::clone(&delivery);
        pad.add_probe(gst::PadProbeType::BUFFER, move |_, info| {
            let silent = info.buffer().is_some_and(|buffer| digital_silence(buffer));
            counted.note(silent, Instant::now());
            gst::PadProbeReturn::Ok
        });
        delivery
    }
}

/// Whether `buffer` holds zeros only. A buffer that cannot be read counts as sound.
fn digital_silence(buffer: &gst::BufferRef) -> bool {
    buffer
        .map_readable()
        .is_ok_and(|data| data.iter().all(|byte| *byte == 0))
}

/// The verdict on one branch's PipeWire source, kept across its reopens.
pub(super) struct SourceWatch {
    nodes: NodeStates<Box<dyn Probe + Send>>,
    /// When the capture now in use was opened.
    opened: Instant,
    /// The source was seen stopped, and nothing since says it works again.
    stopped: bool,
    /// It was seen stopped under the capture now in use, so that one must go.
    reopen: bool,
    /// Only sound after this clears `stopped`: the open of the capture now in use or
    /// the last time its source was seen stopped.
    sound_counts_after: Instant,
}

impl SourceWatch {
    pub(super) fn new(now: Instant) -> Self {
        Self::with_probe(Box::<PwDump>::default(), now)
    }

    pub(super) fn with_probe(probe: Box<dyn Probe + Send>, now: Instant) -> Self {
        Self {
            nodes: NodeStates::with_probe(probe),
            opened: now,
            stopped: false,
            reopen: false,
            sound_counts_after: now,
        }
    }

    /// Whether the source of the open capture of `target` is seen stopped at `now`.
    /// Never waits: a node query runs on its own thread.
    pub(super) fn stopped(&mut self, target: &str, delivery: &Delivery, now: Instant) -> bool {
        let was = self.stopped;
        let heard = delivery.heard();
        if heard
            .sound_at
            .is_some_and(|at| at > self.sound_counts_after)
        {
            self.judge(false);
        }
        if let Some(silent) = heard.silent_since {
            let since = silent.max(self.opened) + SETTLE;
            if now >= since {
                match self.nodes.state(target, since, now) {
                    SourceNode::Stopped => {
                        self.judge(true);
                        self.sound_counts_after = now;
                    }
                    SourceNode::Running => self.judge(false),
                    SourceNode::Unknown | SourceNode::Unanswered => {}
                }
            }
        }
        match (was, self.stopped) {
            (false, true) => cerastream_core::jlog!(
                Error,
                "audio source {target:?} is not running in PipeWire: sending silence and reopening it"
            ),
            (true, false) => {
                cerastream_core::jlog!(Info, "audio source {target:?} is running again");
            }
            _ => {}
        }
        self.stopped
    }

    fn judge(&mut self, stopped: bool) {
        self.stopped = stopped;
        self.reopen = stopped;
    }

    /// Whether the capture now in use belongs to a stopped source.
    pub(super) fn needs_reopen(&self) -> bool {
        self.reopen
    }

    /// A new capture opened. Its source counts as stopped until an answer or sound
    /// from this capture says otherwise.
    pub(super) fn note_opened(&mut self, now: Instant) {
        self.opened = now;
        self.reopen = false;
        self.sound_counts_after = now;
    }
}

#[cfg(test)]
mod tests;
