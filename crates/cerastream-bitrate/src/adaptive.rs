// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! Adaptive balancer: a port of ceracoder `bitrate_control.c` +
//! `balancer_adaptive.c`. Every arithmetic step mirrors the C, including the
//! `int`/`double` truncation points, with four exceptions: the previous RTT sample
//! keeps its fraction, a light cut does not delay a heavy one, and no increase happens
//! while a decrease condition holds or while the stream does not fill the target (see
//! "Deliberate semantic deviations" in the crate README).

use crate::balancer::{Balancer, BalancerInput, BalancerOutput};
use crate::config::BalancerConfig;
use crate::constants::*;

#[derive(Debug, Clone)]
pub struct Adaptive {
    min_bitrate: i32,
    max_bitrate: i32,
    srt_latency: i32,
    srt_pkt_size: i32,

    incr_step: i32,
    decr_step: i32,
    incr_interval: i32,
    decr_interval: i32,
    decr_fast_interval: i32,

    cur_bitrate: i32,

    bs_avg: f64,
    bs_jitter: f64,
    prev_bs: i32,

    rtt_avg: f64,
    rtt_min: f64,
    rtt_jitter: f64,
    rtt_avg_delta: f64,
    prev_rtt: f64,

    throughput: f64,
    /// The target as handed out, averaged as `throughput` is, so both lag alike.
    asked: f64,
    /// The last target a stream filled up to the next increase, or the current one
    /// where that is less.
    proven: i32,

    prev_pkt_loss: i64,
    prev_pkt_retrans: i64,
    loss_rate: f64,

    next_bitrate_incr: u64,
    /// Gates the light cut. Every cut moves it.
    next_bitrate_decr: u64,
    /// Gates the heavy cut. Only heavy cuts and the floor move it, so a light cut's
    /// cooldown cannot hold back an escalation. Never later than `next_bitrate_decr`.
    next_heavy_decr: u64,
}

impl Adaptive {
    pub(crate) fn retune(&mut self, min: i32, max: i32) {
        self.min_bitrate = min;
        self.max_bitrate = max;
        self.cur_bitrate = self.cur_bitrate.min(max).max(min);
    }

    /// Take over the last cumulative loss and retransmit totals `old` saw.
    pub(crate) fn keep_counter_baselines(&mut self, old: &Self) {
        self.prev_pkt_loss = old.prev_pkt_loss;
        self.prev_pkt_retrans = old.prev_pkt_retrans;
    }

    /// Start from `bps` instead of the ceiling. No additive step in this tick or
    /// before one full interval, so growth cannot undo the seed. Min-then-max, so an
    /// inverted range does not panic.
    pub(crate) fn seed(&mut self, bps: i32, ts: u64) {
        self.cur_bitrate = bps.min(self.max_bitrate).max(self.min_bitrate);
        self.next_bitrate_incr = ts.saturating_add(self.incr_interval.max(0) as u64);
        // The throughput estimate starts at zero in a rebuilt controller, which puts
        // the heavy-cut buffer limit (`rtt_to_bs`) at zero: every in-flight packet
        // would read as congestion. Start it at the seeded rate, in the units `step`
        // accumulates (bps / 1024).
        self.throughput = f64::from(self.cur_bitrate.max(0)) / 1024.0;
        self.asked = self.throughput;
        self.proven = self.cur_bitrate;
    }

    /// The target as it is handed out.
    const fn rounded(&self) -> i32 {
        self.cur_bitrate / BITRATE_ROUNDING_BPS * BITRATE_ROUNDING_BPS
    }

    /// What the line is known to carry.
    pub(crate) fn proven_bps(&self) -> i32 {
        self.proven
    }

    #[must_use]
    pub fn new(config: &BalancerConfig) -> Self {
        Self {
            min_bitrate: config.min_bitrate,
            max_bitrate: config.max_bitrate,
            srt_latency: config.srt_latency,
            srt_pkt_size: config.srt_pkt_size,

            incr_step: pick(config.adaptive_incr_step, BITRATE_INCR_MIN),
            decr_step: pick(config.adaptive_decr_step, BITRATE_DECR_MIN),
            incr_interval: pick(config.adaptive_incr_interval, BITRATE_INCR_INT),
            decr_interval: pick(config.adaptive_decr_interval, BITRATE_DECR_INT),
            decr_fast_interval: BITRATE_DECR_FAST_INT,

            cur_bitrate: config.max_bitrate,

            bs_avg: 0.0,
            bs_jitter: 0.0,
            prev_bs: 0,

            rtt_avg: 0.0,
            rtt_min: RTT_MIN_INITIAL,
            rtt_jitter: 0.0,
            rtt_avg_delta: 0.0,
            prev_rtt: f64::from(RTT_INITIAL),

            throughput: 0.0,
            asked: 0.0,
            proven: config.max_bitrate,

            prev_pkt_loss: 0,
            prev_pkt_retrans: 0,
            loss_rate: 0.0,

            next_bitrate_incr: 0,
            next_bitrate_decr: 0,
            next_heavy_decr: 0,
        }
    }
}

fn pick(configured: i32, default: i32) -> i32 {
    if configured > 0 {
        configured
    } else {
        default
    }
}

impl Balancer for Adaptive {
    // Parity port of `bitrate_update`. `f64 == 0.0` sentinels and the int/double
    // truncations below are intentional: they reproduce the C controller. The
    // deviations are `prev_rtt`, which is not truncated, the separate heavy-cut
    // deadline, and the two vetoes on increases: congestion and an unfilled target.
    #[allow(clippy::float_cmp)]
    #[allow(
        clippy::suspicious_operation_groupings,
        reason = "each timestamp is intentionally compared with its independent increase/decrease deadline"
    )]
    fn step(&mut self, input: &BalancerInput) -> BalancerOutput {
        let bs = input.buffer_size;
        let rtt = input.rtt;
        let rtt_int = rtt as i32;

        let loss_delta = input.pkt_loss_total.saturating_sub(self.prev_pkt_loss);
        let retrans_delta = input
            .pkt_retrans_total
            .saturating_sub(self.prev_pkt_retrans);
        self.prev_pkt_loss = input.pkt_loss_total;
        self.prev_pkt_retrans = input.pkt_retrans_total;

        if loss_delta > 0 || retrans_delta > 0 {
            let new_loss = (loss_delta + retrans_delta) as f64;
            self.loss_rate = self.loss_rate * EMA_LOSS + new_loss * EMA_LOSS_NEW;
        } else {
            self.loss_rate *= EMA_LOSS;
        }
        let pkt_loss_congestion = self.loss_rate > LOSS_RATE_THRESHOLD;

        self.bs_avg = self.bs_avg * EMA_SLOW + f64::from(bs) * EMA_FAST;

        self.bs_jitter *= EMA_SLOW;
        let delta_bs = bs - self.prev_bs;
        if f64::from(delta_bs) > self.bs_jitter {
            self.bs_jitter = f64::from(delta_bs);
        }
        self.prev_bs = bs;

        if self.rtt_avg == 0.0 {
            self.rtt_avg = rtt;
        } else {
            self.rtt_avg = self.rtt_avg * EMA_SLOW + EMA_FAST * rtt;
        }

        // Both samples must have the same precision: subtracting a truncated previous
        // sample leaves the fraction of a steady RTT behind as a constant rise, which
        // keeps `rtt_avg_delta` above `RTT_STABLE_DELTA` and blocks every increase.
        let delta_rtt = rtt - self.prev_rtt;
        self.rtt_avg_delta = self.rtt_avg_delta * EMA_RTT_DELTA + delta_rtt * EMA_RTT_DELTA_NEW;
        self.prev_rtt = rtt;

        self.rtt_min *= RTT_MIN_DRIFT;
        if rtt_int != RTT_IGNORE_VALUE && rtt < self.rtt_min && self.rtt_avg_delta < 1.0 {
            self.rtt_min = rtt;
        }

        self.rtt_jitter *= EMA_SLOW;
        if delta_rtt > self.rtt_jitter {
            self.rtt_jitter = delta_rtt;
        }

        self.throughput *= EMA_THROUGHPUT;
        self.throughput += (input.send_rate_mbps * 1000.0 * 1000.0 / 1024.0) * EMA_THROUGHPUT_NEW;
        self.asked *= EMA_THROUGHPUT;
        self.asked += f64::from(self.rounded()) / 1024.0 * EMA_THROUGHPUT_NEW;
        // A transport that measures no round trip has no current send rate either.
        let filled = rtt <= 0.0 || self.throughput >= self.asked * FILLED_FROM;

        let bs_th3 = ((self.bs_avg + self.bs_jitter) * BS_TH3_MULT) as i32;

        let bs_th2_val = self.bs_avg + f64::max(self.bs_jitter * BS_TH2_JITTER_MULT, self.bs_avg);
        let mut bs_th2 = f64::max(BS_TH_MIN, bs_th2_val) as i32;
        let half_latency = self.srt_latency / 2;
        let rtt_to_bs =
            (self.throughput / 8.0) * f64::from(half_latency) / f64::from(self.srt_pkt_size);
        bs_th2 = bs_th2.min(rtt_to_bs as i32);

        let bs_th1 = f64::max(BS_TH_MIN, self.bs_avg + self.bs_jitter * BS_TH1_JITTER_MULT) as i32;

        let rtt_th_max = (self.rtt_avg
            + f64::max(
                self.rtt_jitter * RTT_JITTER_MULT,
                self.rtt_avg * RTT_AVG_PERCENT / 100.0,
            )) as i32;
        let rtt_th_min = (self.rtt_min + f64::max(RTT_MIN_JITTER, self.rtt_jitter * 2.0)) as i32;

        let floor_congestion = rtt_int >= self.srt_latency / 3 || bs > bs_th3;
        let heavy_congestion = rtt_int > self.srt_latency / 5 || bs > bs_th2 || pkt_loss_congestion;
        let light_congestion = rtt_int > rtt_th_max || bs > bs_th1;

        let mut bitrate = i64::from(self.cur_bitrate);

        if bitrate > i64::from(self.min_bitrate) && floor_congestion {
            bitrate = i64::from(self.min_bitrate);
            self.next_bitrate_decr = input.timestamp + self.decr_interval as u64;
            self.next_heavy_decr = self.next_bitrate_decr;
        } else if input.timestamp > self.next_heavy_decr && heavy_congestion {
            bitrate -= i64::from(self.decr_step) + bitrate / BITRATE_DECR_SCALE;
            self.next_bitrate_decr = input.timestamp + self.decr_fast_interval as u64;
            self.next_heavy_decr = self.next_bitrate_decr;
        } else if input.timestamp > self.next_bitrate_decr && light_congestion {
            // The C controller has one deadline, so this cut also held back a heavy cut
            // for `decr_interval`, long enough for a short loss burst to decay unseen.
            bitrate -= i64::from(self.decr_step);
            self.next_bitrate_decr = input.timestamp + self.decr_interval as u64;
        } else if input.timestamp > self.next_bitrate_incr
            // The C controller only reaches this branch when the decrease deadline is
            // closed, so it can raise the rate while a decrease condition still holds.
            && !floor_congestion
            && !heavy_congestion
            && !light_congestion
            // It also raises the rate while the encoder sends almost nothing. The
            // line then looks empty at any target.
            && filled
            && rtt_int < rtt_th_min
            && self.rtt_avg_delta < RTT_STABLE_DELTA
        {
            // The stream has filled this target, but not the next one.
            self.proven = self.cur_bitrate;
            bitrate += i64::from(self.incr_step) + bitrate / BITRATE_INCR_SCALE;
            self.next_bitrate_incr = input.timestamp + self.incr_interval as u64;
        }

        bitrate = bitrate
            .min(i64::from(self.max_bitrate))
            .max(i64::from(self.min_bitrate));
        self.cur_bitrate = bitrate as i32;
        self.proven = self.proven.min(self.cur_bitrate);

        BalancerOutput {
            new_bitrate: self.rounded(),
            throughput: self.throughput,
            rtt: rtt_int,
            rtt_th_min,
            rtt_th_max,
            bs,
            bs_th1,
            bs_th2,
            bs_th3,
        }
    }
}
