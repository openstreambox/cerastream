// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! Property test: across 10k random stat sequences, every balancer's output stays inside
//! the configured `[min, max]` bps window and is always rounded to a 100 Kbps multiple.
//!
//! Bounds are generated as 100 Kbps multiples (the natural config granularity) so the
//! `floor`-to-100-Kbps rounding can never dip a clamped-to-min result below `min`.

use cerastream_bitrate::{BalancerInput, BalancerKind, BalancerRunner, Config, Delivery};
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(10_000))]

    #[test]
    fn output_within_bounds_and_rounded(
        a in 1i32..=300,
        b in 1i32..=300,
        kind in prop_oneof![
            Just(BalancerKind::Adaptive),
            Just(BalancerKind::Fixed),
            Just(BalancerKind::Aimd),
        ],
        latency in 100i32..=10_000,
        pkt_size in 200i32..=1500,
        steps in prop::collection::vec(
            (
                (0i32..=10_000_000, 0.0f64..5000.0, 0.0f64..100.0, 0i64..=1000, 0i64..=1000, 1u64..=1000),
                // Totals, not steps: a replaced socket starts again at any lower value.
                prop::option::of((
                    any::<bool>(),
                    0u64..=20_000,
                    0u64..=20_000,
                    0u64..=1_000_000,
                    0u64..=1_000_000,
                    0u64..=1_000_000,
                    0u64..=1_000,
                )),
            ),
            1..=50,
        ),
    ) {
        let min_kbps = a.min(b) * 100;
        let max_kbps = a.max(b) * 100;

        let cfg = Config {
            min_bitrate: min_kbps,
            max_bitrate: max_kbps,
            balancer: kind,
            ..Config::default()
        };
        let mut runner = BalancerRunner::new(&cfg, None, latency, pkt_size).expect("runner init");

        let min_bps = min_kbps * 1000;
        let max_bps = max_kbps * 1000;

        let mut timestamp = 0u64;
        let mut loss_total = 0i64;
        let mut retrans_total = 0i64;

        for ((buffer_size, rtt, send_rate_mbps, loss_inc, retrans_inc, dt), delivery) in steps {
            timestamp += dt;
            loss_total += loss_inc;
            retrans_total += retrans_inc;

            let input = BalancerInput {
                buffer_size,
                rtt,
                send_rate_mbps,
                timestamp,
                pkt_loss_total: loss_total,
                pkt_retrans_total: retrans_total,
            };
            let delivery = delivery.map(
                |(held, backlog_ms, oldest_unacked_ms, sent, retransmitted, acked, dropped)| Delivery {
                    connection: timestamp / 5_000,
                    held,
                    backlog_ms,
                    oldest_unacked_ms,
                    sent_pkts: sent,
                    retransmitted_pkts: retransmitted,
                    acked_pkts: acked,
                    dropped_pkts: dropped,
                },
            );
            let out = runner.step_with_delivery(&input, delivery.as_ref());

            prop_assert!(
                out.new_bitrate >= min_bps,
                "{} below min {min_bps}",
                out.new_bitrate
            );
            prop_assert!(
                out.new_bitrate <= max_bps,
                "{} above max {max_bps}",
                out.new_bitrate
            );
            prop_assert_eq!(out.new_bitrate % 100_000, 0);
        }
    }
}
