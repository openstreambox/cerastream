//! The always-on meter's device seam and value types (ADR-0007/ADR-0010): the
//! [`MeterSidecar`] capture effect, the confirmed-owner /
//! unavailable-reason mirrors of the wire enums, and the [`MeterObservation`] the
//! host hands to the IPC layer.
//!
//! Split out of [`super::audio_meter`] so that module holds only the host's
//! behaviour; every name here is re-exported from it, so import paths are unchanged.

use super::audio_lease::{MeterSource, StartFailure};
use super::levels::AudioLevel;

/// The meter's capture sidecar. ALSA arbitrates it as a single-open handle
/// (ADR-0007 §5); PipeWire permits it to stay open beside the program consumer.
/// Tests inject a fake that records lifecycle calls.
pub trait MeterSidecar {
    /// Open the device and start sampling. `true` iff the handle is now held.
    fn open(&mut self) -> bool;
    /// Stop sampling and close the handle within the bound. `true` iff it reached
    /// a closed state (device released); `false` means the release is unknown.
    fn close(&mut self) -> bool;
    /// Resume (or start) release WITHOUT blocking, for a caller that must retain
    /// (never abandon) a sidecar whose release previously timed out — a periodic
    /// coordinator tick that called the bounded `close()` instead would stall for
    /// up to that bound on every quarantined entry, every tick. `true` iff NULL is
    /// now positively confirmed. The default delegates to `close()`, which is safe
    /// for a fake that models release as instantaneous; the live pipeline overrides
    /// it with a genuinely non-blocking poll.
    fn poll_release(&mut self) -> bool {
        self.close()
    }
    /// When the release that [`Self::poll_release`] or [`Self::close`] confirmed
    /// actually reached NULL, if the sidecar knows. A caller that could not poll
    /// while a release finished (its loop was blocked) judges the release by this
    /// rather than by when it looked. `None` for a fake that does not model it.
    fn released_at(&self) -> Option<std::time::Instant> {
        None
    }
    /// The latest level sample since the last poll, if any (meaningful only open).
    fn poll_level(&mut self) -> Option<AudioLevel>;
    /// Whether this sidecar currently holds the handle.
    fn is_open(&self) -> bool;
    /// Whether this sidecar could still hold the handle: open, or closed without a
    /// confirmed release.
    fn may_hold_device(&self) -> bool {
        self.is_open()
    }
    /// Whether the sidecar reported a fatal device error since the last call
    /// (draining it). An `alsasrc` whose device node is removed posts an ERROR on
    /// its own bus, so this is the in-band "the device is gone" signal — it arrives
    /// without waiting for the 1 s `/proc/asound` presence poll to withdraw the
    /// card. Defaults to `false` for fakes that model no error path.
    fn take_device_error(&mut self) -> bool {
        false
    }
}

/// Which confirmed owner produced a level (mirrors the wire `MeterOwner`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeterOwner {
    Sidecar,
    Streaming,
}

/// Why the meter reports no real level (mirrors the wire `MeterUnavailableReason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnavailableReason {
    DeviceBusy,
    NoDevice,
    ModeNone,
    Handoff,
}

/// One meter output the host hands to the IPC layer — a real level from the current
/// owner, or an `unavailable` marker. Never a fabricated silence level.
#[derive(Debug, Clone, PartialEq)]
pub enum MeterObservation {
    Level {
        owner: MeterOwner,
        rms_db: Vec<f64>,
        peak_db: Vec<f64>,
    },
    Unavailable {
        reason: UnavailableReason,
    },
}

/// The result of asking the host to begin a stream-start handoff: the sidecar has
/// positively released the device (`Ok`, the caller may open the program graph) or
/// it could not, typed [`StartFailure`] (`Err`, the caller fails the start).
pub type HandoffResult = Result<(), StartFailure>;

pub(super) fn owner_of(source: MeterSource) -> Option<MeterOwner> {
    match source {
        MeterSource::Sidecar => Some(MeterOwner::Sidecar),
        MeterSource::StreamingLeg => Some(MeterOwner::Streaming),
        MeterSource::Unavailable => None,
    }
}

pub(super) fn reason_of(failure: StartFailure) -> UnavailableReason {
    match failure {
        StartFailure::DeviceBusy => UnavailableReason::DeviceBusy,
        StartFailure::StartFailed => UnavailableReason::Handoff,
    }
}
