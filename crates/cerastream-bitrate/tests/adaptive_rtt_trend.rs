// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! The `adaptive` RTT trend at fractional RTTs.
//!
//! libsrt reports `msRTT` with microsecond resolution, so a steady link almost never sits on
//! a whole millisecond. The increase gate needs a smoothed RTT change below 0.01 ms per step.
//!
//! Without the false rise the controller can increase in states where the C controller never
//! did, so this file also pins the two guards that keep that from happening under congestion:
//! no increase while a decrease condition holds, and no light cut that holds back a heavy one.

use cerastream_bitrate::{BalancerInput, BalancerRunner, Config, BITRATE_UPDATE_INTERVAL_MS};

const MIN_BPS: i32 = 300_000;
const MAX_BPS: i32 = 6_000_000;

/// One controller on a link with a short send queue and no background loss.
struct Link {
    runner: BalancerRunner,
    input: BalancerInput,
}

impl Link {
    fn new(rtt: f64) -> Self {
        Self::with_config(&Config::default(), rtt)
    }

    fn with_config(cfg: &Config, rtt: f64) -> Self {
        Self {
            runner: BalancerRunner::new(cfg, Some("adaptive"), 2000, 1316).expect("adaptive"),
            input: BalancerInput {
                buffer_size: 10,
                rtt,
                send_rate_mbps: 6.0,
                timestamp: 0,
                pkt_loss_total: 0,
                pkt_retrans_total: 0,
            },
        }
    }

    fn step(&mut self) -> i32 {
        self.input.timestamp += BITRATE_UPDATE_INTERVAL_MS;
        self.runner.step(&self.input).new_bitrate
    }

    /// One step at the given send-queue depth and RTT.
    fn step_with(&mut self, buffer_size: i32, rtt: f64) -> i32 {
        self.input.buffer_size = buffer_size;
        self.input.rtt = rtt;
        self.step()
    }

    /// Run for `seconds` with the RTT moving by `rtt_per_step` each step; the last bitrate.
    fn run(&mut self, seconds: u64, rtt_per_step: f64) -> i32 {
        let mut bitrate = 0;
        for _ in 0..seconds * 1000 / BITRATE_UPDATE_INTERVAL_MS {
            self.input.rtt += rtt_per_step;
            bitrate = self.step();
        }
        bitrate
    }

    /// Lose a packet on every step until the controller reaches its floor.
    fn lose_packets_until_floor(&mut self) {
        for _ in 0..1000 {
            self.input.pkt_loss_total += 1;
            if self.step() == MIN_BPS {
                return;
            }
        }
        panic!("sustained loss never reached the floor");
    }
}

#[test]
fn recovers_from_the_floor_at_any_steady_rtt() {
    for rtt in [47.0, 47.02, 47.5, 47.98] {
        let mut link = Link::new(rtt);
        link.run(10, 0.0);
        link.lose_packets_until_floor();

        assert_eq!(link.run(40, 0.0), MAX_BPS, "steady RTT of {rtt} ms");
    }
}

#[test]
fn does_not_increase_while_the_rtt_climbs() {
    let mut link = Link::new(47.5);
    link.run(10, 0.0);
    link.lose_packets_until_floor();

    // 2.5 ms per second, as when a queue on the path starts to fill. Checked on every step,
    // not only at the end: the gate lets a rise below 0.01 ms per step through, never this one.
    let mut prev = MIN_BPS;
    for tick in 0..20 * 1000 / BITRATE_UPDATE_INTERVAL_MS {
        link.input.rtt += 0.05;
        let bitrate = link.step();
        assert!(
            bitrate <= prev,
            "rose from {prev} to {bitrate} on step {tick} of a climbing RTT"
        );
        prev = bitrate;
    }
    assert_eq!(prev, MIN_BPS);
}

/// The first case of the review: a deep queue cuts once, and the next step, still above the
/// heavy threshold with the heavy cut on cooldown, must not raise the rate.
#[test]
fn does_not_increase_while_the_queue_stays_above_the_heavy_threshold() {
    let mut link = Link::new(47.5);
    // Steady through 10,300 ms.
    while link.input.timestamp < 10_300 {
        assert_eq!(link.step(), MAX_BPS);
    }
    // 10,320 to 10,380 ms: the queue fills but stays below the heavy threshold (50).
    for depth in [20, 30, 40, 50] {
        assert_eq!(link.step_with(depth, 47.5), MAX_BPS, "depth {depth}");
    }
    // 10,400 ms: depth 60 is above it; heavy cut, 6000 - (100 + 600) = 5300.
    assert_eq!(link.step_with(60, 47.52), 5_300_000);
    // 10,420 ms: depth 70 is still above it. The heavy cut waits for its 250 ms cooldown, the
    // increase deadline has passed and the RTT trend is 0.0072 ms, below the 0.01 gate.
    assert_eq!(link.input.timestamp, 10_400);
    assert_eq!(link.step_with(70, 47.54), 5_300_000);
    // The queue stays deep until the cooldown ends: nothing rises, and the next cut is heavy.
    let mut prev = 5_300_000;
    while link.input.timestamp < 10_660 {
        let bitrate = link.step_with(70, 47.54);
        assert!(
            bitrate <= prev,
            "rose to {bitrate} at {} ms",
            link.input.timestamp
        );
        prev = bitrate;
    }
    assert!(prev < 5_300_000, "no second cut after the cooldown");
}

/// The second case of the review: an RTT rise causes a light cut, and a loss burst on the next
/// step must cut at once instead of waiting out the light cut's 200 ms cooldown.
#[test]
fn a_light_cut_does_not_hold_back_a_heavy_cut() {
    let mut link = Link::new(10.9);
    link.run(10, 0.0);
    assert_eq!(link.step(), MAX_BPS);

    // Five steps of +0.45 ms: at 13.15 ms the RTT is above the upper threshold (12), light cut.
    let mut bitrate = MAX_BPS;
    for _ in 0..5 {
        link.input.rtt += 0.45;
        bitrate = link.step();
    }
    assert_eq!(bitrate, 5_900_000, "light cut at 13.15 ms");

    // Six packets lost in the next step: the loss rate (0.6) is above its threshold (0.5) for
    // two steps. The C controller would cut to 5300 here if it had not just made the light cut.
    link.input.pkt_loss_total += 6;
    bitrate = link.step();
    // 5900 - (100 + 590) = 5210, rounded to 5200: one heavy cut, not a plunge to the floor.
    assert_eq!(bitrate, 5_200_000, "heavy cut held back or overshot");

    for _ in 0..20 {
        let next = link.step();
        assert!(next <= bitrate, "rose from {bitrate} to {next}");
        bitrate = next;
    }
}

/// The fix-check case: at the floor the emergency queue threshold (`bs_th3`) can be crossed
/// while both ordinary thresholds are clear, and that must still veto an increase.
#[test]
fn does_not_increase_from_the_floor_while_the_queue_is_above_the_emergency_threshold() {
    let cfg = Config {
        min_bitrate: 3000,
        ..Config::default()
    };
    let mut link = Link::with_config(&cfg, 47.5);
    // An empty queue through 10,300 ms.
    while link.input.timestamp < 10_300 {
        assert_eq!(link.step_with(0, 47.5), MAX_BPS);
    }
    // 10,320 to 10,380 ms: depths 1 to 4, at or below every threshold.
    for depth in 1..=4 {
        assert_eq!(link.step_with(depth, 47.5), MAX_BPS, "depth {depth}");
    }
    // 10,400 ms: depth 5 is above the emergency threshold (4); straight to the floor.
    assert_eq!(link.step_with(5, 47.5), 3_000_000);
    // 10,420 ms: depth 6 is still above it, the increase deadline has passed and the RTT is
    // flat. The ordinary thresholds (50) are clear, so only the emergency one stops a rise.
    assert_eq!(link.input.timestamp, 10_400);
    assert_eq!(link.step_with(6, 47.5), 3_000_000);
}
