//! Paces `srtsrc`'s own reconnect.
//!
//! A caller with `auto-reconnect` closes a broken socket and dials again at
//! once, for as long as the publisher is away. The on-device gateway refuses a
//! read of a path nobody publishes within milliseconds, so the element dials it
//! 60 to 90 times a second on an RK3588. It posts a warning from its streaming thread
//! before each new dial and has no property for a pause, so the pause is here,
//! in the bus sync handler, which runs in that thread.

use std::thread;
use std::time::{Duration, Instant};

use gstreamer as gst;
use gstreamer::prelude::*;
use parking_lot::Mutex;

/// Least time between two redials. A publisher that returns during a pause is
/// found at its end, and so is a stop: at most this much later than without it.
const DIAL_INTERVAL: Duration = Duration::from_millis(200);

/// Space the redials of the one `srtsrc` in `pipeline`. The first redial after a
/// connection that lasted longer than the interval goes out at once.
pub(super) fn pace(pipeline: &gst::Pipeline) {
    let Some(bus) = pipeline.bus() else {
        return;
    };
    let last = Mutex::new(None::<Instant>);
    bus.set_sync_handler(move |_, message| {
        if is_reconnect(message) {
            let mut last = last.lock();
            if let Some(due) = last.map(|at| at + DIAL_INTERVAL) {
                thread::sleep(due.saturating_duration_since(Instant::now()));
            }
            *last = Some(Instant::now());
        }
        gst::BusSyncReply::Pass
    });
}

/// In caller mode `srtsrc` warns only before it dials again.
fn is_reconnect(message: &gst::Message) -> bool {
    message.type_() == gst::MessageType::Warning
        && message
            .src()
            .and_then(|source| source.downcast_ref::<gst::Element>())
            .and_then(gst::Element::factory)
            .is_some_and(|factory| factory.name() == "srtsrc")
}
