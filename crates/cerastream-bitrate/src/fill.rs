// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 CERALIVE
//! Whether the stream fills the target it was given. A line looks empty at any
//! target while the encoder sends almost nothing, as it does on a dark picture.
//! Such a target says nothing about the line: it is no reason to grow, and no
//! rate to come back to.

use std::collections::VecDeque;

use crate::balancer::Delivery;

/// The share of its target a stream has to send to fill it. An encoder stays above
/// it with a picture, and far below it without one.
const FILLED_FROM: f64 = 0.75;
/// The time this is judged over, or less while there is less.
const WINDOW_MS: u64 = 600;
/// How long a raised target has to be filled before it counts as carried.
const PROOF_MS: u64 = 300;

/// Running totals since the last [`Fill::restart`].
#[derive(Debug, Clone, Copy, Default)]
struct Sample {
    /// Time in which the stream was neither held back nor between connections.
    ms: u64,
    /// What the targets add up to, and what was sent of it, in bits.
    asked: f64,
    sent: f64,
}

/// The last reading of the sender's account.
#[derive(Debug, Clone, Copy)]
struct Reading {
    at: u64,
    connection: u64,
    sent_pkts: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct Fill {
    pkt_bits: f64,
    /// Whether the transport has given an account to measure by. Without one every
    /// target may grow, and every target counts as carried.
    measured: bool,
    last: Option<Reading>,
    /// Never empty: the newest is at the back.
    samples: VecDeque<Sample>,
    target: i32,
    /// When the target was last raised, on the clock of [`Sample::ms`].
    raised_at: u64,
    proven: i32,
}

impl Fill {
    /// Starts at `target`. Nothing better is known then, so it stands in for a rate
    /// that was carried until the stream shows one or a cut goes below it.
    pub(crate) fn new(srt_pkt_size: i32, target: i32) -> Self {
        Self {
            pkt_bits: f64::from(srt_pkt_size) * 8.0,
            measured: false,
            last: None,
            samples: VecDeque::from([Sample::default()]),
            target,
            raised_at: 0,
            proven: target,
        }
    }

    /// Starts over at `target`, which the line has carried.
    pub(crate) fn restart(&mut self, target: i32) {
        self.last = None;
        self.samples = VecDeque::from([Sample::default()]);
        self.target = target;
        self.raised_at = 0;
        self.proven = target;
    }

    /// Takes in what was sent since the last reading.
    pub(crate) fn observe(&mut self, now: u64, delivery: Option<&Delivery>, held: bool) {
        // A single missing account is made up for by the next one.
        let Some(d) = delivery else { return };
        let reading = Reading {
            at: now,
            connection: d.connection,
            sent_pkts: d.sent_pkts,
        };
        // It takes two readings to tell anything.
        let Some(last) = self.last.replace(reading) else {
            return;
        };
        self.measured = true;
        // While the stream is held back, the encoder may well fill its target.
        if held || last.connection != d.connection {
            return;
        }
        let ms = now.saturating_sub(last.at);
        let newest = self.newest();
        self.samples.push_back(Sample {
            ms: newest.ms + ms,
            asked: newest.asked + f64::from(self.target) * ms as f64 / 1_000.0,
            sent: newest.sent + d.sent_pkts.saturating_sub(last.sent_pkts) as f64 * self.pkt_bits,
        });
        let start = self.newest().ms.saturating_sub(WINDOW_MS);
        // The last one at or before the start of the window stays.
        while self.samples.get(1).is_some_and(|s| s.ms <= start) {
            self.samples.pop_front();
        }
        if self.newest().ms - self.raised_at >= PROOF_MS && self.is_filled_since(self.raised_at) {
            self.proven = self.target;
        }
    }

    /// Takes the target of this step, which the stream follows from now on.
    pub(crate) fn hand_out(&mut self, target: i32) {
        if target > self.target {
            self.raised_at = self.newest().ms;
        }
        self.target = target;
        self.proven = if self.measured {
            self.proven.min(target)
        } else {
            target
        };
    }

    /// Whether the line can be judged by the stream, so that the target may grow.
    pub(crate) fn may_grow(&self) -> bool {
        !self.measured || self.is_filled_since(0)
    }

    /// The last target the stream filled, or the current one where that is less.
    pub(crate) const fn proven_bps(&self) -> i32 {
        self.proven
    }

    fn newest(&self) -> Sample {
        self.samples.back().copied().unwrap_or_default()
    }

    /// Over the window, or the part of it after `ms`. Nothing is filled in no time.
    fn is_filled_since(&self, ms: u64) -> bool {
        let last = self.newest();
        self.samples
            .iter()
            .find(|s| s.ms >= ms)
            .is_some_and(|first| {
                last.ms > first.ms
                    && last.sent - first.sent >= (last.asked - first.asked) * FILLED_FROM
            })
    }
}
