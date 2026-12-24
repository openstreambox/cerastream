//! The queue where sound that a delay moves later waits for its picture.

use cerastream_core::graph::properties::CheckedPropertyExt;
use cerastream_ipc::constants::AUDIO_DELAY_MAX_MS;
use cerastream_ipc::error::EngineError;
use gstreamer as gst;

use super::super::encode::{make, property_error};

/// Room for the longest delay plus one second. Behind a full queue a microphone's
/// bridge drops its sound, so time is the only limit.
pub(super) fn make_delay_queue() -> Result<gst::Element, EngineError> {
    let queue = make("queue")?;
    queue
        .set_property_checked(
            "max-size-time",
            (u64::from(AUDIO_DELAY_MAX_MS) + 1000) * 1_000_000,
        )
        .map_err(property_error)?;
    queue
        .set_property_checked("max-size-buffers", 0u32)
        .map_err(property_error)?;
    queue
        .set_property_checked("max-size-bytes", 0u32)
        .map_err(property_error)?;
    Ok(queue)
}
