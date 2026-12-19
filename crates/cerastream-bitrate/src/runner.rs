// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! Runner: port of ceracoder `balancer_runner.c`. Selects the algorithm, converts the
//! user config (Kbps) into a [`BalancerConfig`] (bps) exactly as `balancer_runner_init`
//! does, and drives one balancer instance.

use crate::adaptive::Adaptive;
use crate::aimd::Aimd;
use crate::balancer::{Balancer, BalancerInput, BalancerKind, BalancerOutput};
use crate::config::{kbps_to_bps, BalancerConfig, Config};
use crate::fixed::Fixed;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunnerError {
    UnknownAlgorithm(String),
}

impl core::fmt::Display for RunnerError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::UnknownAlgorithm(name) => write!(f, "unknown balancer algorithm: {name}"),
        }
    }
}

impl std::error::Error for RunnerError {}

#[derive(Debug, Clone)]
enum BalancerState {
    Adaptive(Adaptive),
    Fixed(Fixed),
    Aimd(Aimd),
}

impl BalancerState {
    fn new(kind: BalancerKind, config: &BalancerConfig) -> Self {
        match kind {
            BalancerKind::Adaptive => Self::Adaptive(Adaptive::new(config)),
            BalancerKind::Fixed => Self::Fixed(Fixed::new(config)),
            BalancerKind::Aimd => Self::Aimd(Aimd::new(config)),
        }
    }

    fn step(&mut self, input: &BalancerInput) -> BalancerOutput {
        match self {
            Self::Adaptive(b) => b.step(input),
            Self::Fixed(b) => b.step(input),
            Self::Aimd(b) => b.step(input),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BalancerRunner {
    kind: BalancerKind,
    config: BalancerConfig,
    state: BalancerState,
    /// [`Aimd::set_send_path`], reapplied whenever the controller is rebuilt.
    send_path: Option<(i32, i32)>,
}

impl BalancerRunner {
    /// Mirrors `balancer_runner_init`: a valid `algo_override` wins over `cfg.balancer`;
    /// an unrecognised override is an error (the C falls back to the config default only
    /// when no override is given, which here is statically valid).
    pub fn new(
        cfg: &Config,
        algo_override: Option<&str>,
        srt_latency: i32,
        srt_pkt_size: i32,
    ) -> Result<Self, RunnerError> {
        let kind = match algo_override {
            Some(name) => BalancerKind::from_name(name)
                .ok_or_else(|| RunnerError::UnknownAlgorithm(name.to_owned()))?,
            None => cfg.balancer,
        };

        let config = BalancerConfig {
            min_bitrate: kbps_to_bps(cfg.min_bitrate),
            max_bitrate: kbps_to_bps(cfg.max_bitrate),
            srt_latency,
            srt_pkt_size,
            adaptive_incr_step: kbps_to_bps(cfg.adaptive.incr_step),
            adaptive_decr_step: kbps_to_bps(cfg.adaptive.decr_step),
            adaptive_incr_interval: cfg.adaptive.incr_interval,
            adaptive_decr_interval: cfg.adaptive.decr_interval,
            aimd_incr_step: kbps_to_bps(cfg.aimd.incr_step),
            aimd_decr_mult: cfg.aimd.decr_mult,
            aimd_incr_interval: cfg.aimd.incr_interval,
            aimd_decr_interval: cfg.aimd.decr_interval,
            aimd_bdp_threshold: cfg.aimd.bdp_threshold,
        };

        Ok(Self {
            kind,
            state: BalancerState::new(kind, &config),
            config,
            send_path: None,
        })
    }

    pub fn step(&mut self, input: &BalancerInput) -> BalancerOutput {
        self.state.step(input)
    }

    /// Change the limits of a running controller without discarding its
    /// congestion history, unrounded target or update deadlines.
    pub fn retune(&mut self, min: i32, max: i32) {
        self.config.min_bitrate = min;
        self.config.max_bitrate = max;
        match &mut self.state {
            BalancerState::Adaptive(b) => b.retune(min, max),
            BalancerState::Aimd(b) => b.retune(min, max),
            BalancerState::Fixed(b) => *b = Fixed::new(&self.config),
        }
    }

    /// Mirrors `balancer_runner_update_bounds`: re-init with new bps bounds (drops state).
    /// The baselines of SRT's cumulative loss and retransmit totals are kept: they
    /// belong to the socket, and a rebuilt controller reading them from zero would
    /// take the socket's whole loss history for loss in its first interval.
    pub fn update_bounds(&mut self, min_bitrate_bps: i32, max_bitrate_bps: i32) {
        self.config.min_bitrate = min_bitrate_bps;
        self.config.max_bitrate = max_bitrate_bps;
        let old = std::mem::replace(&mut self.state, BalancerState::new(self.kind, &self.config));
        if let (BalancerState::Adaptive(new), BalancerState::Adaptive(old)) =
            (&mut self.state, &old)
        {
            new.keep_counter_baselines(old);
        }
        self.apply_send_path();
    }

    /// The session's applied latency and mean bytes per SRT packet, for AIMD's
    /// send-buffer threshold. The other controllers keep the configured values.
    pub fn set_send_path(&mut self, latency_ms: i32, mean_pkt_bytes: i32) {
        self.send_path = Some((latency_ms, mean_pkt_bytes));
        self.apply_send_path();
    }

    fn apply_send_path(&mut self) {
        if let (Some((latency, bytes)), BalancerState::Aimd(b)) = (self.send_path, &mut self.state)
        {
            b.set_send_path(latency, bytes);
        }
    }

    /// Leave standby: new bounds and fresh congestion state, starting from the last
    /// rate the link carried rather than from the ceiling.
    pub fn resume(&mut self, min_bps: i32, max_bps: i32, seed_bps: Option<i32>, ts: u64) {
        self.update_bounds(min_bps, max_bps);
        let Some(bps) = seed_bps else { return };
        match &mut self.state {
            BalancerState::Adaptive(b) => b.seed(bps, ts),
            BalancerState::Aimd(b) => b.seed(bps, ts),
            BalancerState::Fixed(_) => {}
        }
    }

    #[must_use]
    pub fn name(&self) -> &'static str {
        self.kind.name()
    }
}
