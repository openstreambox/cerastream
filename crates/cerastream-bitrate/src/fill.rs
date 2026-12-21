// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 CERALIVE
//! Whether the stream fills the target it was given. A line looks empty at any
//! target while the encoder sends almost nothing, as it does on a dark picture.
//! Such a target says nothing about the line: it is no reason to grow, and no
//! rate to come back to.

use std::collections::VecDeque;

use crate::balancer::Delivery;

/// The share of its target a stream has to send to fill it. An encoder stays above
/// it with a picture, and far below it without one. H.265 codes a still picture at
/// a little over half its target, so the share sits at a half.
const FILLED_FROM: f64 = 0.5;
/// The time this is judged over, or less while there is less.
const WINDOW_MS: u64 = 600;
/// How long a target has to be filled before it counts as carried.
const PROOF_MS: u64 = 300;

/// Running totals since the last [`Fill::restart`].
#[derive(Debug, Clone, Copy, Default)]
struct Sample {
    /// Time in which the stream was neither held back nor between connections.
    ms: u64,
    /// What the targets add up to, and what was sent of it, in bits.
    asked: f64,
    sent: f64,
    /// The target since the sample before.
    target: i32,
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
    proven: i32,
    /// Whether the media is held back, so that the line is not being tried at all.
    held: bool,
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
            proven: target,
            held: false,
        }
    }

    /// Starts over at `target`, which the line has carried.
    pub(crate) fn restart(&mut self, target: i32) {
        self.last = None;
        self.samples = VecDeque::from([Sample::default()]);
        self.target = target;
        self.proven = target;
    }

    /// Takes in what was sent since the last reading.
    pub(crate) fn observe(&mut self, now: u64, delivery: Option<&Delivery>, held: bool) {
        self.held = held;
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
            target: self.target,
        });
        let start = self.newest().ms.saturating_sub(WINDOW_MS);
        // The last one at or before the start of the window stays.
        while self.samples.get(1).is_some_and(|s| s.ms <= start) {
            self.samples.pop_front();
        }
        if let Some(carried) = self.carried() {
            self.proven = carried;
        }
    }

    /// Takes the target of this step, which the stream follows from now on.
    pub(crate) fn hand_out(&mut self, target: i32) {
        self.target = target;
        self.proven = if self.measured {
            self.proven.min(target)
        } else {
            target
        };
    }

    /// Whether the line can be judged by the stream, so that the target may grow.
    pub(crate) fn may_grow(&self) -> bool {
        !self.held && (!self.measured || self.is_filled_from(0))
    }

    /// The last target the stream filled, or the current one where that is less.
    pub(crate) const fn proven_bps(&self) -> i32 {
        self.proven
    }

    /// The lowest target of the last [`PROOF_MS`], where the stream filled them. The
    /// lowest, as increases may follow each other faster than that.
    fn carried(&self) -> Option<i32> {
        let start = self.newest().ms.checked_sub(PROOF_MS)?;
        let first = self.samples.iter().rposition(|s| s.ms <= start)?;
        if !self.is_filled_from(first) {
            return None;
        }
        self.samples.range(first + 1..).map(|s| s.target).min()
    }

    fn newest(&self) -> Sample {
        self.samples.back().copied().unwrap_or_default()
    }

    /// Since the sample at `index`. Nothing is filled in no time.
    fn is_filled_from(&self, index: usize) -> bool {
        let last = self.newest();
        self.samples.get(index).is_some_and(|first| {
            last.ms > first.ms && last.sent - first.sent >= (last.asked - first.asked) * FILLED_FROM
        })
    }
}
