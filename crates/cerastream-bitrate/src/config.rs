// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! Configuration types ported from ceracoder `config.{h,c}` and `balancer.h`.
//!
//! Two layers mirror the C split:
//! - [`Config`] is the user-facing config (bitrates in **Kbps**, like `BelacoderConfig`).
//! - [`BalancerConfig`] is what an algorithm sees (bitrates in **bps**), produced by the
//!   runner exactly as `balancer_runner_init` does via `config_bitrate_bps`.

use crate::balancer::BalancerKind;

#[must_use]
pub fn kbps_to_bps(kbps: i32) -> i32 {
    kbps.saturating_mul(1000)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AdaptiveConfig {
    pub incr_step: i32,
    pub decr_step: i32,
    pub incr_interval: i32,
    pub decr_interval: i32,
    pub loss_threshold: f64,
}

impl Default for AdaptiveConfig {
    fn default() -> Self {
        Self {
            incr_step: 30,
            decr_step: 100,
            incr_interval: 500,
            decr_interval: 200,
            loss_threshold: 0.5,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AimdConfig {
    pub incr_step: i32,
    pub decr_mult: f64,
    pub incr_interval: i32,
    pub decr_interval: i32,
    /// Scale the send-buffer threshold with rate x RTT. Off keeps ceracoder's fixed
    /// 100 packets.
    pub bdp_threshold: bool,
}

impl Default for AimdConfig {
    fn default() -> Self {
        Self {
            incr_step: 50,
            decr_mult: 0.75,
            incr_interval: 500,
            decr_interval: 200,
            bdp_threshold: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Config {
    pub min_bitrate: i32,
    pub max_bitrate: i32,
    pub balancer: BalancerKind,
    pub srt_latency: i32,
    pub adaptive: AdaptiveConfig,
    pub aimd: AimdConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            min_bitrate: 300,
            max_bitrate: 6000,
            balancer: BalancerKind::Adaptive,
            srt_latency: 2000,
            adaptive: AdaptiveConfig::default(),
            aimd: AimdConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BalancerConfig {
    pub min_bitrate: i32,
    pub max_bitrate: i32,
    pub srt_latency: i32,
    pub srt_pkt_size: i32,

    pub adaptive_incr_step: i32,
    pub adaptive_decr_step: i32,
    pub adaptive_incr_interval: i32,
    pub adaptive_decr_interval: i32,

    pub aimd_incr_step: i32,
    pub aimd_decr_mult: f64,
    pub aimd_incr_interval: i32,
    pub aimd_decr_interval: i32,
    /// See [`AimdConfig::bdp_threshold`].
    pub aimd_bdp_threshold: bool,
}
