//! Runner: port of ceracoder `balancer_runner.c`. Selects the algorithm, converts the
//! user config (Kbps) into a [`BalancerConfig`] (bps) exactly as `balancer_runner_init`
//! does, and drives one balancer instance.

use crate::adaptive::Adaptive;
use crate::aimd::Aimd;
use crate::balancer::{Balancer, BalancerInput, BalancerKind, BalancerOutput, Delivery};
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

    fn step(&mut self, input: &BalancerInput, delivery: Option<&Delivery>) -> BalancerOutput {
        match self {
            Self::Adaptive(b) => b.step(input),
            Self::Fixed(b) => b.step(input),
            Self::Aimd(b) => b.step_with_delivery(input, delivery),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BalancerRunner {
    kind: BalancerKind,
    config: BalancerConfig,
    state: BalancerState,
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
        };

        Ok(Self {
            kind,
            state: BalancerState::new(kind, &config),
            config,
        })
    }

    pub fn step(&mut self, input: &BalancerInput) -> BalancerOutput {
        self.state.step(input, None)
    }

    /// [`Self::step`] with the sender's account of its packets. Only `aimd` reads it.
    pub fn step_with_delivery(
        &mut self,
        input: &BalancerInput,
        delivery: Option<&Delivery>,
    ) -> BalancerOutput {
        self.state.step(input, delivery)
    }

    /// Mirrors `balancer_runner_update_bounds`: re-init with new bps bounds (drops
    /// state). `aimd` keeps what it knows about the line.
    pub fn update_bounds(&mut self, min_bitrate_bps: i32, max_bitrate_bps: i32) {
        self.config.min_bitrate = min_bitrate_bps;
        self.config.max_bitrate = max_bitrate_bps;
        match &mut self.state {
            BalancerState::Aimd(aimd) => aimd.set_bounds(min_bitrate_bps, max_bitrate_bps),
            state => *state = BalancerState::new(self.kind, &self.config),
        }
    }

    #[must_use]
    pub fn name(&self) -> &'static str {
        self.kind.name()
    }
}
