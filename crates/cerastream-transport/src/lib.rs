//! cerastream-transport — the encoder ↔ transport boundary (ADR-0001).
//!
//! One [`Transport`] trait (`start`/`send`/`stats`/`stop`), one concrete
//! `appsink → libsrt FFI` egress ([`SrtTransport`], reached as the named
//! [`SrtRole::Direct`]/[`SrtRole::SrtlaFeed`] configurations), an [`Rtmp`]
//! TS→FLV egress via `rtmp2sink` (Task 26), and an uninhabited [`Rist`] seam
//! (`rist-support`). The encoder and the 20 ms bitrate loop only ever see
//! `dyn Transport`.
//!
//! Reconnect/backoff sits ABOVE the trait ([`reconnect`]): a faithful port of
//! ceracoder's `srt_reconnect.c` with an injectable [`Clock`].
//!
//! The hand-rolled `bindgen` libsrt FFI (generated in `build.rs` from
//! `pkg-config srt`, SONAME `libsrt.so.1.5`) lives in the private `ffi` module;
//! the only module that touches it is the private `srt` module via its safe wrappers.

mod ffi;
#[cfg(feature = "rist")]
mod rist_ffi;
mod srt;
mod srt_transport;

pub mod progress;
pub mod reconnect;
pub mod rist;
pub mod rtmp;
pub mod transport;

pub use reconnect::{
    backoff_for_attempt, drive_reconnect, reason_is_permanent, Clock, RealClock,
    ReconnectController, ReconnectEpisode, ReconnectOutcome, ReconnectSchedule, ReconnectState,
    ReconnectStep, RECONNECT_DEFAULT_BASE_MS, RECONNECT_DEFAULT_MAX_ATTEMPTS,
    RECONNECT_DEFAULT_MAX_MS, RECONNECT_UNLIMITED,
};
pub use rist::{make_rtmp, make_transport, Rist};
pub use rtmp::{Rtmp, RtmpConfig};
pub use srt_transport::{SrtRole, SrtTransport};
pub use transport::{
    DeliveryStats, ReconnectCancel, RelayProtocol, Transport, TransportConfig, TransportError,
    TransportStats, DEFAULT_LATENCY_MS, PAYLOAD_FULL, PAYLOAD_REDUCED,
};

/// Crate version (CalVer). Kept so the `cerastream` bin can report a coherent
/// build string (the scaffold banner names every crate).
#[must_use]
pub fn version() -> &'static str {
    let _core = cerastream_core::version();
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_calver() {
        assert!(version().starts_with("2026."));
    }
}
