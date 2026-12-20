// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! The `aimd` balancer: raises the rate while the line keeps up, and cuts it to
//! what the line delivers when a queue builds.
//!
//! The name, the config section and the shape (careful increase, proportional
//! decrease) come from ceracoder. The signals don't. ceracoder's `aimd` takes every
//! full send buffer for a full line, so it cuts four times a second while a link is
//! away and goes on until the backlog of the cut is gone, and needs about half a
//! minute to come back. This one separates the two:
//!
//! - **A queue** shows as a round trip above the lowest one of the last 30 s. The
//!   rate goes to what the peer acknowledged, and the next cut waits until the
//!   first one can have had an effect.
//! - **An interruption** shows as no answer at all. It says nothing about the line,
//!   so the rate stays, and neither the backlog nor its repairs count afterwards.
//!   The same goes for a pause of the input, which leaves the line empty and ends
//!   with a burst.

use std::collections::VecDeque;

use crate::balancer::{Balancer, BalancerInput, BalancerOutput, Delivery};
use crate::config::BalancerConfig;
use crate::constants::{
    AIMD_DEF_INCR_INTERVAL, AIMD_DEF_INCR_RATE, BITRATE_ROUNDING_BPS, FILLED_FROM,
};

/// The lowest round trip of this time stands for the empty line. Long enough to
/// outlive a queue, short enough to accept a new route.
const BASE_WINDOW_MS: u64 = 30_000;
/// How much queueing delay is too much: this, or the share of the round trip
/// below where that is more, but never over a third of the latency.
const QUEUE_LIMIT_MS: f64 = 150.0;
const QUEUE_LIMIT_OF_BASE: f64 = 0.6;
/// Share of the queue limit under which the rate may grow.
const QUEUE_CLEAR: f64 = 0.6;
/// How long congestion has to last before a cut.
const CONGESTED_FOR_MS: u64 = 60;

/// Share of repairs among all packets above which the line is too full. A radio's
/// own loss stays far below it.
const REPAIR_LIMIT: f64 = 0.30;
const REPAIR_SPARE_MS: f64 = 60.0;
const REPAIR_WINDOW_MS: u64 = 1_000;
/// How old the oldest undelivered packet may be beyond the round trip, and the
/// share of the latency it may use up.
const LATE_MARGIN_MS: f64 = 450.0;
const LATE_OF_LATENCY: f64 = 0.8;
/// An acknowledgement takes up to a round trip and the peer's reporting period,
/// so no line can be held to less.
const LATE_MIN_MARGIN_MS: f64 = 100.0;

/// Silence beyond the round trip that counts as an interruption.
const SILENT_AFTER_MS: f64 = 200.0;
/// Having nothing on the way for this long counts as one as well.
const IDLE_AFTER_MS: u64 = 200;
/// A longer break between two steps is one too.
const STEP_GAP_MS: u64 = 200;
/// How long the backlog of an interruption may take to drain before it counts. It
/// only shrinks by what the line carries beyond the live media.
const DRAIN_MAX_MS: u64 = 10_000;
/// How long the repairs of an interruption may take.
const REPAIRED_AFTER_MS: u64 = 3_000;
/// How long after it the round trip is still the one of the interruption.
const SETTLE_MS: f64 = 300.0;

/// Time over which delivery is measured, and what is kept for it.
const DELIVERY_WINDOW_MS: u64 = 600;
const HISTORY_MS: u64 = 2_500;
/// A cut without a reliable measurement lands between these shares of the rate.
const UNSURE_LOW: f64 = 0.75;
const UNSURE_HIGH: f64 = 0.95;
/// Least share of the rate before the cuts at which fast growth ends when no cut
/// was measured.
const UNSURE_CEILING: f64 = 0.65;
/// Cuts closer together than this belong to one event.
const ONE_EVENT_MS: u64 = 3_000;
/// Pause after a cut, on top of a round trip.
const CUT_PAUSE_MS: u64 = 700;
/// A queue or buffer below this share of its size at the last cut is draining.
const DRAINING_QUEUE: f64 = 0.95;
const DRAINING_BUFFER: f64 = 0.8;
const DRAINING_BUFFER_LATE: f64 = 0.9;

/// Pause between the last cut and the first increase.
const GROW_AFTER_CUT_MS: u64 = 1_000;
/// Up to this share of the known ceiling the rate grows by `RAMP` a step.
const NEAR_CEILING: f64 = 0.95;
const RAMP: f64 = 1.5;
const RAMP_PAUSE_MS: u64 = 300;
/// Beyond it each step grows by this factor, from `Care::grow_first` to
/// `Care::grow_max`.
const GROW_FASTER: f64 = 1.5;

/// How far the rate may go before a missing packet is late for good.
#[derive(Debug, Clone, Copy)]
struct Care {
    /// The rate grows while the oldest packet is younger than this share of the way
    /// to late.
    clear: f64,
    /// The cut when packets are late though no queue shows: one of several links
    /// died, or a short queue loses what doesn't fit.
    late_cut: f64,
    /// Growth beyond the known ceiling, as a share of the rate.
    grow_first: f64,
    grow_max: f64,
}

/// The latency that gives a missing packet several repairs.
const ROOMY_LATENCY_MS: i32 = 2_000;
const ROOMY: Care = Care {
    clear: 1.0,
    late_cut: 0.7,
    grow_first: 0.06,
    grow_max: 0.25,
};
/// With less, overshooting a line with a short queue costs pictures each time.
const TIGHT: Care = Care {
    clear: 0.2,
    late_cut: 0.55,
    grow_first: 0.03,
    grow_max: 0.03,
};

/// Fewer packets than this in the buffer don't need an answer.
const IDLE_PKTS: i32 = 8;

#[derive(Debug, Clone, Copy)]
struct Sample {
    at: u64,
    acked: u64,
    sent: u64,
    retransmitted: u64,
    /// Everything that can hold acknowledgements back: reported losses and packets
    /// the sender dropped.
    holes: u64,
    /// What the targets handed out so far add up to, in bits.
    asked: f64,
}

/// What happened between two samples.
#[derive(Debug, Clone, Copy)]
struct Span {
    acked_bps: f64,
    /// The mean target, and what the encoder made of it.
    asked_bps: f64,
    sent_bps: f64,
    repairs: f64,
    /// Acknowledgements are cumulative. They only measure delivery while no packet
    /// is missing.
    whole: bool,
}

impl Span {
    /// Whether the encoder sent about what it was asked for.
    fn is_filled(&self) -> bool {
        self.sent_bps >= self.asked_bps * FILLED_FROM
    }
}

/// The readings an answer of the peer changes, and when they last did.
#[derive(Debug, Clone, Copy)]
struct Alive {
    connection: u64,
    at: u64,
    acked: u64,
    rtt: f64,
    loss: i64,
}

/// When packets were last on the way, and the count of the delivered then.
#[derive(Debug, Clone, Copy)]
struct Busy {
    at: u64,
    acked: u64,
}

/// The last cut, and the state it was made in.
#[derive(Debug, Clone, Copy)]
struct Cut {
    at: u64,
    queue_ms: f64,
    depth: i32,
}

#[derive(Debug, Clone)]
pub struct Aimd {
    min: f64,
    max: f64,
    latency_ms: f64,
    pkt_bits: f64,
    incr_step: f64,
    incr_pause: u64,
    cut_pause: u64,
    care: Care,

    rate: f64,
    /// The last rate a stream filled, or the current one where that is less.
    proven: f64,
    /// See [`Sample::asked`].
    asked: f64,
    /// What the line last proved to carry, infinite until a cut measured it.
    /// Growth is fast below it.
    ceiling: f64,
    grow: f64,
    /// The rate before the current series of cuts.
    top: f64,

    history: VecDeque<Sample>,
    /// Falling minima of the round trip: the front is the lowest in the window.
    floor: VecDeque<(u64, f64)>,

    last_step: Option<u64>,
    /// The last sign of life.
    alive: Option<Alive>,
    busy: Option<Busy>,
    interrupted: Option<u64>,
    draining: bool,
    congested_since: Option<u64>,
    cut: Option<Cut>,
    next_cut: u64,
    next_grow: u64,
}

impl Aimd {
    #[must_use]
    pub fn new(config: &BalancerConfig) -> Self {
        let max = f64::from(config.max_bitrate);
        let positive = |value: i32, default: i32| if value > 0 { value } else { default };
        let mut care = if config.srt_latency < ROOMY_LATENCY_MS {
            TIGHT
        } else {
            ROOMY
        };
        if config.aimd_decr_mult > 0.0 {
            care.late_cut = care.late_cut.min(config.aimd_decr_mult);
        }
        Self {
            min: f64::from(config.min_bitrate),
            max,
            latency_ms: f64::from(config.srt_latency),
            pkt_bits: f64::from(config.srt_pkt_size) * 8.0,
            incr_step: f64::from(positive(config.aimd_incr_step, AIMD_DEF_INCR_RATE)),
            incr_pause: positive(config.aimd_incr_interval, AIMD_DEF_INCR_INTERVAL) as u64,
            cut_pause: CUT_PAUSE_MS.max(config.aimd_decr_interval.max(0) as u64),

            rate: max,
            proven: max,
            asked: 0.0,
            ceiling: f64::INFINITY,
            grow: care.grow_first,
            care,
            top: max,

            history: VecDeque::new(),
            floor: VecDeque::new(),

            last_step: None,
            alive: None,
            busy: None,
            interrupted: None,
            draining: false,
            congested_since: None,
            cut: None,
            next_cut: 0,
            next_grow: 0,
        }
    }

    /// New bounds for the running stream. What is known about the line stays, so
    /// a raised maximum is approached and not jumped to.
    pub fn set_bounds(&mut self, min_bitrate_bps: i32, max_bitrate_bps: i32) {
        self.min = f64::from(min_bitrate_bps);
        self.max = f64::from(max_bitrate_bps);
        self.rate = self.bounded(self.rate);
    }

    /// Leaves standby. The round trip and the signs of life belong to the socket and
    /// stay. Cuts and deliveries at the standby rate say nothing about the line. A
    /// `seed` is what the line last carried, so growth beyond it is careful. Without
    /// one the rate starts at the maximum.
    pub(crate) fn resume(&mut self, seed_bps: Option<i32>, now: u64) {
        self.history.clear();
        self.congested_since = None;
        self.cut = None;
        self.next_cut = 0;
        self.grow = self.care.grow_first;
        self.rate = self.bounded(seed_bps.map_or(self.max, f64::from));
        self.proven = self.rate;
        self.top = self.rate;
        self.ceiling = seed_bps.map_or(f64::INFINITY, |_| self.rate);
        self.next_grow = seed_bps.map_or(0, |_| now.saturating_add(self.incr_pause));
    }

    /// One control step. Without `delivery` the queueing delay is the only signal.
    /// `held` says that the stream is held back because the peer doesn't answer. It
    /// comes on its own, as a broken account is no sign of a live line.
    pub fn step_with_delivery(
        &mut self,
        input: &BalancerInput,
        delivery: Option<&Delivery>,
        held: bool,
    ) -> BalancerOutput {
        let last_step = self.last_step.replace(input.timestamp);
        if let Some(last) = last_step {
            self.asked +=
                f64::from(self.rounded()) * input.timestamp.saturating_sub(last) as f64 / 1_000.0;
        }
        let output = self.control(input, delivery, held, last_step);
        self.proven = match self.span(DELIVERY_WINDOW_MS) {
            _ if delivery.is_none() => self.rate,
            // The mean, as an increase of this moment is not filled yet.
            Some(span) if span.is_filled() => self.rate.min(span.asked_bps),
            _ => self.proven.min(self.rate),
        };
        output
    }

    /// The target as it is handed out.
    const fn rounded(&self) -> i32 {
        self.rate as i32 / BITRATE_ROUNDING_BPS * BITRATE_ROUNDING_BPS
    }

    /// The last rate that a stream filled, or the current one where that is less.
    pub(crate) fn proven_bps(&self) -> i32 {
        self.proven as i32
    }

    fn control(
        &mut self,
        input: &BalancerInput,
        delivery: Option<&Delivery>,
        held: bool,
        last_step: Option<u64>,
    ) -> BalancerOutput {
        let now = input.timestamp;
        let rtt = input.rtt;
        if rtt <= 0.0 {
            if held {
                self.interrupt(now);
            } else if delivery.is_none() {
                // A transport that measures nothing gives no reason to stay low.
                self.raise(now, 0);
            }
            return self.output(input, 0.0, 0.0, 0.0);
        }

        let replaced = delivery
            .zip(self.alive)
            .is_some_and(|(d, alive)| d.connection != alive.connection);
        if replaced {
            // Another socket, and maybe another route.
            self.floor.clear();
            self.alive = None;
            self.busy = None;
        }
        let paused = last_step.is_some_and(|last| now.saturating_sub(last) > STEP_GAP_MS);
        let silent = self.is_silent(input, delivery);
        let idle = self.is_idle(input, delivery);
        if replaced || paused || silent || idle || held {
            self.interrupt(now);
            return self.output(input, self.base_ms(), 0.0, 0.0);
        }

        self.remember(input, delivery);
        let base = self.base_ms();
        let queue = rtt - base;
        let limit = QUEUE_LIMIT_MS
            .max(base * QUEUE_LIMIT_OF_BASE)
            .min(self.latency_ms / 3.0);
        let oldest = delivery.map_or(0, |d| d.oldest_unacked_ms) as f64;
        let backlog = delivery.map_or(0, |d| d.backlog_ms) as f64;

        let since_interruption = self.interrupted.map(|at| now.saturating_sub(at));
        let within = |ms: f64| since_interruption.is_some_and(|since| (since as f64) < ms);
        if oldest.max(backlog) < base + limit || !within(DRAIN_MAX_MS as f64) {
            self.draining = false;
        }
        let repairing = self.draining || within(REPAIRED_AFTER_MS as f64);
        let repairs = if repairing {
            0.0
        } else {
            self.span(REPAIR_WINDOW_MS).map_or(0.0, |s| s.repairs)
        };
        let lossy = repairs > REPAIR_LIMIT;
        let late_after = (base + LATE_MARGIN_MS)
            .min(self.latency_ms * LATE_OF_LATENCY)
            .max(base + LATE_MIN_MARGIN_MS);
        // The age at the last answer: without one it grows by itself, and that says
        // nothing about the line.
        let quiet = self.alive.map_or(0, |alive| now.saturating_sub(alive.at)) as f64;
        let late = !repairing && oldest.max(backlog) - quiet > late_after;
        // A short queue loses what doesn't fit and adds little to the round trip. The
        // repairs that pile up show in the age first.
        // One repair takes another round trip, which any radio needs now and then.
        let behind = oldest.max(backlog)
            > base + ((late_after - base) * self.care.clear).max(base + REPAIR_SPARE_MS);
        let queued = queue > limit;

        let congested = (queued || lossy || late) && !within(base + SETTLE_MS);
        if congested {
            let since = *self.congested_since.get_or_insert(now);
            if now.saturating_sub(since) >= CONGESTED_FOR_MS && now >= self.next_cut {
                self.relieve(input, queue, queued, lossy);
            }
        } else {
            self.congested_since = None;
            if !self.draining
                && !behind
                && queue < limit * QUEUE_CLEAR
                && repairs < REPAIR_LIMIT / 2.0
                // An empty line shows no queue at any rate.
                && (delivery.is_none()
                    || self
                        .span(DELIVERY_WINDOW_MS)
                        .is_some_and(|span| span.is_filled()))
            {
                self.raise(now, base as u64);
            }
        }

        let acked_bps = self.span(DELIVERY_WINDOW_MS).map_or(0.0, |s| s.acked_bps);
        self.output(input, base, base + limit, acked_bps)
    }

    /// What was measured so far says nothing about the line from here on.
    fn interrupt(&mut self, now: u64) {
        self.interrupted = Some(now);
        self.draining = true;
        self.congested_since = None;
        self.history.clear();
    }

    /// Whether nothing has come back for longer than an answer takes.
    fn is_silent(&mut self, input: &BalancerInput, delivery: Option<&Delivery>) -> bool {
        // Without an account of packets a steady round trip could be a live link.
        let Some(d) = delivery else {
            return false;
        };
        let now = input.timestamp;
        let alive = match self.alive {
            // The count can read a little low, and going back is no answer.
            Some(alive)
                if d.acked_pkts <= alive.acked
                    && (alive.rtt, alive.loss) == (input.rtt, input.pkt_loss_total)
                    && input.buffer_size >= IDLE_PKTS =>
            {
                alive
            }
            last => Alive {
                connection: d.connection,
                at: now,
                acked: last.map_or(0, |alive| alive.acked).max(d.acked_pkts),
                rtt: input.rtt,
                loss: input.pkt_loss_total,
            },
        };
        self.alive = Some(alive);
        now.saturating_sub(alive.at) as f64 > input.rtt + SILENT_AFTER_MS
    }

    /// Whether there has been nothing to send for a while. A burst that follows waits
    /// for its turn in the socket, and the delivery of the pause would set the cut.
    fn is_idle(&mut self, input: &BalancerInput, delivery: Option<&Delivery>) -> bool {
        let Some(d) = delivery else {
            return false;
        };
        let now = input.timestamp;
        let waiting = input.buffer_size > 0 || d.oldest_unacked_ms > 0 || d.backlog_ms > 0;
        let busy = match self.busy {
            Some(busy) if !waiting && d.acked_pkts <= busy.acked => busy,
            last => Busy {
                at: now,
                acked: last.map_or(0, |busy| busy.acked).max(d.acked_pkts),
            },
        };
        self.busy = Some(busy);
        now.saturating_sub(busy.at) > IDLE_AFTER_MS
    }

    fn remember(&mut self, input: &BalancerInput, delivery: Option<&Delivery>) {
        let now = input.timestamp;
        if let Some(d) = delivery {
            self.history.push_back(Sample {
                at: now,
                acked: d.acked_pkts,
                sent: d.sent_pkts,
                retransmitted: d.retransmitted_pkts,
                holes: d
                    .dropped_pkts
                    .saturating_add(u64::try_from(input.pkt_loss_total).unwrap_or(0)),
                asked: self.asked,
            });
        }
        while self
            .history
            .front()
            .is_some_and(|s| now.saturating_sub(s.at) > HISTORY_MS)
        {
            self.history.pop_front();
        }
        while self.floor.back().is_some_and(|(_, rtt)| *rtt >= input.rtt) {
            self.floor.pop_back();
        }
        self.floor.push_back((now, input.rtt));
        while self
            .floor
            .front()
            .is_some_and(|(at, _)| now.saturating_sub(*at) > BASE_WINDOW_MS)
        {
            self.floor.pop_front();
        }
    }

    fn base_ms(&self) -> f64 {
        self.floor.front().map_or(0.0, |(_, rtt)| *rtt)
    }

    /// The last `window_ms`, or nothing while the history is shorter.
    fn span(&self, window_ms: u64) -> Option<Span> {
        let last = self.history.back()?;
        let first = self
            .history
            .iter()
            .rev()
            .find(|s| last.at.saturating_sub(s.at) >= window_ms)?;
        let repairs = last.retransmitted.saturating_sub(first.retransmitted) as f64;
        let sent = last.sent.saturating_sub(first.sent) as f64;
        let acked = last.acked.saturating_sub(first.acked) as f64;
        let ms = last.at.saturating_sub(first.at).max(1) as f64;
        Some(Span {
            acked_bps: acked * self.pkt_bits * 1_000.0 / ms,
            asked_bps: (last.asked - first.asked) * 1_000.0 / ms,
            sent_bps: sent * self.pkt_bits * 1_000.0 / ms,
            repairs: repairs / (sent + repairs + 1.0),
            whole: last.holes == first.holes,
        })
    }

    /// Cuts the rate, unless the last cut is still taking effect.
    fn relieve(&mut self, input: &BalancerInput, queue: f64, queued: bool, lossy: bool) {
        let now = input.timestamp;
        let last = self
            .cut
            .filter(|cut| now.saturating_sub(cut.at) < ONE_EVENT_MS);
        if last.is_none() {
            self.top = self.rate;
        }
        let buffer_share = if queued {
            DRAINING_BUFFER
        } else {
            DRAINING_BUFFER_LATE
        };
        let draining = last.is_some_and(|cut| {
            (queued && !lossy && queue < cut.queue_ms * DRAINING_QUEUE)
                || f64::from(input.buffer_size) < f64::from(cut.depth) * buffer_share
        });

        let mut at = self.cut.map_or(now, |cut| cut.at);
        if !draining {
            let measured = self
                .span(DELIVERY_WINDOW_MS)
                .filter(|s| s.whole && s.acked_bps > 0.0)
                .map(|s| s.acked_bps.min(self.rate));
            let carried = measured.unwrap_or_else(|| self.best_guess());
            self.ceiling = match measured {
                Some(bps) => bps.max(self.min),
                None => carried.max(self.top * UNSURE_CEILING),
            };
            let share = if queued {
                // Below what the line carries, so the queue drains, and further
                // the longer it is.
                (0.9 - queue / 2_000.0).clamp(0.5, 0.85)
            } else if lossy {
                0.9
            } else {
                self.care.late_cut
            };
            self.rate = self.bounded(self.rate.min(carried * share));
            self.grow = self.care.grow_first;
            at = now;
        }
        self.cut = Some(Cut {
            at,
            queue_ms: queue,
            depth: input.buffer_size,
        });
        self.next_cut = now
            .saturating_add(input.rtt as u64)
            .saturating_add(self.cut_pause);
    }

    /// What the line carries while packets are missing. Acknowledgements stall at
    /// the first hole and catch up at once, so the best of three windows counts.
    fn best_guess(&self) -> f64 {
        [1, 2, 4]
            .into_iter()
            .filter_map(|n| self.span(DELIVERY_WINDOW_MS * n))
            .map(|s| s.acked_bps)
            .fold(0.0, f64::max)
            .clamp(self.rate * UNSURE_LOW, self.rate * UNSURE_HIGH)
    }

    fn raise(&mut self, now: u64, base: u64) {
        let settled = self
            .cut
            .is_none_or(|cut| now.saturating_sub(cut.at) >= GROW_AFTER_CUT_MS);
        if now < self.next_grow || !settled {
            return;
        }
        let known = self.ceiling.min(self.max) * NEAR_CEILING;
        if self.rate < known {
            self.rate = (self.rate * RAMP).min(known);
            self.next_grow = now.saturating_add(RAMP_PAUSE_MS.max(base));
        } else {
            let before = self.rate;
            self.rate = self.bounded(before + (before * self.grow).max(self.incr_step));
            // Time at the maximum proves nothing about a higher one.
            self.grow = if self.rate > before {
                (self.grow * GROW_FASTER).min(self.care.grow_max)
            } else {
                self.care.grow_first
            };
            self.next_grow = now.saturating_add(self.incr_pause.max(base));
        }
        self.rate = self.bounded(self.rate);
    }

    fn bounded(&self, rate: f64) -> f64 {
        rate.min(self.max).max(self.min)
    }

    fn output(
        &self,
        input: &BalancerInput,
        base: f64,
        rtt_limit: f64,
        acked_bps: f64,
    ) -> BalancerOutput {
        BalancerOutput {
            new_bitrate: self.rounded(),
            throughput: acked_bps,
            rtt: input.rtt as i32,
            rtt_th_min: base as i32,
            rtt_th_max: rtt_limit as i32,
            bs: input.buffer_size,
            bs_th1: 0,
            bs_th2: 0,
            bs_th3: 0,
        }
    }
}

impl Balancer for Aimd {
    fn step(&mut self, input: &BalancerInput) -> BalancerOutput {
        self.step_with_delivery(input, None, false)
    }
}
