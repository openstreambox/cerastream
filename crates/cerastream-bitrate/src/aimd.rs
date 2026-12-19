// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! AIMD balancer: port of ceracoder `balancer_aimd.c`. Additive increase,
//! multiplicative decrease, with an RTT-baseline congestion signal.

use crate::balancer::{Balancer, BalancerInput, BalancerOutput};
use crate::config::BalancerConfig;
use crate::constants::*;

#[derive(Debug, Clone, Copy)]
pub struct Aimd {
    min_bitrate: i32,
    max_bitrate: i32,
    cur_bitrate: i32,
    srt_latency: i32,

    incr_step: i32,
    decr_mult: f64,
    incr_interval: i32,
    decr_interval: i32,

    rtt_baseline: f64,

    bdp_threshold: bool,
    /// Latency and mean bytes per SRT packet the send-buffer threshold uses; the
    /// configured values until [`Self::set_send_path`] gives the session's.
    bdp_latency: i32,
    bdp_pkt_bytes: i32,
    /// Path RTT without queueing: follows a lower sample at once, drifts up slowly.
    rtt_min: f64,

    next_incr: u64,
    next_decr: u64,
}

impl Aimd {
    pub(crate) fn retune(&mut self, min: i32, max: i32) {
        self.min_bitrate = min;
        self.max_bitrate = max;
        self.cur_bitrate = self.cur_bitrate.min(max).max(min);
    }

    /// Start from `bps` instead of the ceiling. No additive step in this tick or
    /// before one full interval, so growth cannot undo the seed. Min-then-max, so an
    /// inverted range does not panic.
    pub(crate) fn seed(&mut self, bps: i32, ts: u64) {
        self.cur_bitrate = bps.min(self.max_bitrate).max(self.min_bitrate);
        self.next_incr = ts.saturating_add(self.incr_interval.max(0) as u64);
    }

    /// The session's applied latency and mean bytes per SRT packet, for the
    /// send-buffer threshold only (`aimd_bdp_threshold`). `SRTO_SNDDATA` counts
    /// packets, and a reduced or FEC payload splits each mux buffer into more of them.
    pub fn set_send_path(&mut self, latency_ms: i32, mean_pkt_bytes: i32) {
        self.bdp_latency = latency_ms;
        self.bdp_pkt_bytes = mean_pkt_bytes;
    }

    #[must_use]
    pub fn new(config: &BalancerConfig) -> Self {
        Self {
            min_bitrate: config.min_bitrate,
            max_bitrate: config.max_bitrate,
            cur_bitrate: config.max_bitrate,
            srt_latency: config.srt_latency,

            incr_step: if config.aimd_incr_step > 0 {
                config.aimd_incr_step
            } else {
                AIMD_DEF_INCR_RATE
            },
            decr_mult: if config.aimd_decr_mult > 0.0 {
                config.aimd_decr_mult
            } else {
                AIMD_DEF_DECR_MULT
            },
            incr_interval: if config.aimd_incr_interval > 0 {
                config.aimd_incr_interval
            } else {
                AIMD_DEF_INCR_INTERVAL
            },
            decr_interval: if config.aimd_decr_interval > 0 {
                config.aimd_decr_interval
            } else {
                AIMD_DEF_DECR_INTERVAL
            },

            rtt_baseline: 0.0,
            bdp_threshold: config.aimd_bdp_threshold,
            bdp_latency: config.srt_latency,
            bdp_pkt_bytes: config.srt_pkt_size,
            rtt_min: 0.0,
            next_incr: 0,
            next_decr: 0,
        }
    }

    /// RTT above which a sample counts as congestion: 1.5 x the baseline, but at
    /// least [`AIMD_RTT_MIN_MARGIN_MS`] above it. ceracoder truncates `1.5 x baseline`
    /// to whole ms, which under a 2 ms baseline puts the threshold at or below the
    /// baseline itself, so a LAN path reads congested on every sample.
    fn rtt_threshold(&self) -> f64 {
        (self.rtt_baseline * AIMD_RTT_MULT).max(self.rtt_baseline + AIMD_RTT_MIN_MARGIN_MS)
    }

    /// Send-buffer packets past which the buffer counts as a queue. `SRTO_SNDDATA`
    /// includes the packets in flight, about rate x RTT, so ceracoder's fixed 100
    /// reads any path above roughly 1 Mbit in flight as congested.
    fn bs_threshold(&self) -> i32 {
        if !self.bdp_threshold {
            return AIMD_BS_THRESHOLD;
        }
        let pkt_bits = 8.0 * f64::from(self.bdp_pkt_bytes.max(1));
        let rate = f64::from(self.cur_bitrate.max(0));
        let in_flight = rate * (self.rtt_min.max(0.0) / 1000.0) / pkt_bits;
        // Never more than the emergency line (latency / 3) worth of data.
        let ceiling = rate * (f64::from(self.bdp_latency.max(0) / 3) / 1000.0) / pkt_bits;
        let headroom = AIMD_BDP_HEADROOM.max(1.0 / self.decr_mult.max(0.1) + 0.1);
        // Every term is finite and `as` saturates.
        ((in_flight * headroom).min(ceiling) as i32).max(AIMD_BS_THRESHOLD)
    }
}

impl Balancer for Aimd {
    // Port of `aimd_step`; the `rtt_baseline == 0.0` first-sample sentinel and the
    // bitrate truncations mirror the C. The RTT threshold and the optional send-buffer
    // threshold are deliberate deviations (README).
    #[allow(clippy::float_cmp)]
    fn step(&mut self, input: &BalancerInput) -> BalancerOutput {
        let rtt = input.rtt;

        // C keeps the first-sample init and the downward-adaptation case as separate
        // branches with the same body; merged here (identical result) to satisfy clippy.
        if self.rtt_baseline == 0.0 || rtt < self.rtt_baseline {
            self.rtt_baseline = rtt;
        } else {
            self.rtt_baseline =
                self.rtt_baseline * AIMD_RTT_BASELINE_EMA + rtt * (1.0 - AIMD_RTT_BASELINE_EMA);
        }

        if self.rtt_min == 0.0 || rtt < self.rtt_min {
            self.rtt_min = rtt;
        } else {
            self.rtt_min *= AIMD_RTT_MIN_DRIFT;
        }

        let mut congested = false;
        let rtt_threshold = self.rtt_threshold();
        let bs_threshold = self.bs_threshold();

        if rtt >= f64::from(self.srt_latency / 3) {
            self.cur_bitrate = self.min_bitrate;
            self.next_decr = input.timestamp + self.decr_interval as u64;
            congested = true;
        } else if rtt > rtt_threshold || input.buffer_size > bs_threshold {
            congested = true;
        }

        if congested && input.timestamp > self.next_decr {
            self.cur_bitrate = (f64::from(self.cur_bitrate) * self.decr_mult) as i32;
            self.next_decr = input.timestamp + self.decr_interval as u64;
        } else if !congested && input.timestamp > self.next_incr {
            self.cur_bitrate = self.cur_bitrate.saturating_add(self.incr_step);
            self.next_incr = input.timestamp + self.incr_interval as u64;
        }

        self.cur_bitrate = self.max_bitrate.min(self.cur_bitrate).max(self.min_bitrate);

        let rounded_br = self.cur_bitrate / BITRATE_ROUNDING_BPS * BITRATE_ROUNDING_BPS;

        BalancerOutput {
            new_bitrate: rounded_br,
            throughput: 0.0,
            rtt: rtt as i32,
            rtt_th_min: self.rtt_baseline as i32,
            rtt_th_max: rtt_threshold as i32,
            bs: input.buffer_size,
            bs_th1: bs_threshold,
            bs_th2: bs_threshold,
            bs_th3: bs_threshold,
        }
    }
}
