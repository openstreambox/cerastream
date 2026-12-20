// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! cerastream-bitrate — the 20 ms bitrate-control loop.
//!
//! A port of ceracoder's C bitrate controller: the `adaptive` and `fixed` balancers,
//! the runner that selects between them, and the Kbps→bps config conversion. The math
//! follows the original; the deliberate `adaptive` deviations are listed in this
//! crate's `README.md` with the parity contract. `aimd` keeps its name and its config
//! section, but is a controller of its own.
//!
//! The crate is decoupled from libsrt: [`LinkStats`] is the transport-facing input type,
//! adapted to the parity [`BalancerInput`] via [`LinkStats::into_balancer_input`].

mod adaptive;
mod aimd;
mod balancer;
mod clock;
mod config;
mod constants;
mod fill;
mod fixed;
mod runner;
mod stats;

pub use adaptive::Adaptive;
pub use aimd::Aimd;
pub use balancer::{Balancer, BalancerInput, BalancerKind, BalancerOutput, Delivery};
pub use clock::{Clock, ManualClock, MonotonicClock};
pub use config::{kbps_to_bps, AdaptiveConfig, AimdConfig, BalancerConfig, Config};
pub use constants::BITRATE_UPDATE_INTERVAL_MS;
pub use fixed::Fixed;
pub use runner::{BalancerRunner, RunnerError};
pub use stats::{LinkStats, StatsWarning};

/// Crate version (CalVer). Kept so the `cerastream` bin can report a coherent build
/// string (the scaffold banner names every crate).
#[must_use]
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
