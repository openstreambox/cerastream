// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! Parity tests transcribed 1:1 from ceracoder `tests/test_balancer.c`.
//!
//! The cmocka cases in that file for the ported balancers are reproduced here against the
//! Rust port, preserving the exact network-condition sequences and assertions. The map below
//! is the coverage proof. Of the 8 registered cases (see `test_balancer.c`
//! `main()`/`cmocka_unit_test`) the two for `aimd` are missing: that balancer is no port any
//! more, and `aimd.rs` covers it.
//!
//! | cmocka case (test_balancer.c)            | cargo test (this file)             |
//! |------------------------------------------|------------------------------------|
//! | test_adaptive_recovers_on_good_network   | adaptive_recovers_on_good_network  |
//! | test_adaptive_decreases_on_congestion    | adaptive_decreases_on_congestion   |
//! | test_fixed_maintains_constant_bitrate    | fixed_maintains_constant_bitrate   |
//! | test_balancer_respects_bounds            | balancer_respects_bounds           |
//! | test_packet_loss_triggers_reduction      | packet_loss_triggers_reduction     |
//! | test_min_equals_max_fixed_range          | min_equals_max_fixed_range         |

use cerastream_bitrate::{BalancerInput, BalancerKind, BalancerRunner, Config};

fn runner(cfg: &Config) -> BalancerRunner {
    BalancerRunner::new(cfg, None, 2000, 1316).expect("balancer_runner_init")
}

#[test]
fn adaptive_recovers_on_good_network() {
    let cfg = Config {
        min_bitrate: 500,
        max_bitrate: 6000,
        balancer: BalancerKind::Adaptive,
        ..Config::default()
    };
    let mut runner = runner(&cfg);

    let mut input = BalancerInput {
        buffer_size: 300,
        rtt: 600.0,
        send_rate_mbps: 2.0,
        timestamp: 1000,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    };

    for _ in 0..10 {
        input.timestamp += 250;
        runner.step(&input);
    }

    let reduced = runner.step(&input);
    let reduced_bitrate = reduced.new_bitrate;

    input.buffer_size = 10;
    input.rtt = 30.0;
    input.send_rate_mbps = 5.0;

    let mut final_bitrate = 0;
    for _ in 0..30 {
        input.timestamp += 500;
        final_bitrate = runner.step(&input).new_bitrate;
    }

    assert!(final_bitrate > reduced_bitrate);
    assert!(final_bitrate <= cfg.max_bitrate * 1000);
}

#[test]
fn adaptive_decreases_on_congestion() {
    let cfg = Config {
        min_bitrate: 500,
        max_bitrate: 6000,
        balancer: BalancerKind::Adaptive,
        ..Config::default()
    };
    let mut runner = runner(&cfg);

    let mut input = BalancerInput {
        buffer_size: 10,
        rtt: 30.0,
        send_rate_mbps: 5.0,
        timestamp: 1000,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    };

    for _ in 0..10 {
        input.timestamp += 500;
        runner.step(&input);
    }

    let high_bitrate = runner.step(&input).new_bitrate;

    input.buffer_size = 200;
    input.rtt = 500.0;

    let mut output = runner.step(&input);
    for _ in 0..10 {
        input.timestamp += 250;
        output = runner.step(&input);
    }

    assert!(output.new_bitrate < high_bitrate);
    assert!(output.new_bitrate >= cfg.min_bitrate * 1000);
}

#[test]
fn fixed_maintains_constant_bitrate() {
    let cfg = Config {
        max_bitrate: 4000,
        balancer: BalancerKind::Fixed,
        ..Config::default()
    };
    let mut runner = runner(&cfg);

    let mut input = BalancerInput {
        buffer_size: 10,
        rtt: 30.0,
        send_rate_mbps: 4.0,
        timestamp: 1000,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    };

    let expected_bitrate = 4_000_000;

    input.timestamp += 1000;
    input.buffer_size = 5;
    input.rtt = 20.0;
    assert_eq!(runner.step(&input).new_bitrate, expected_bitrate);

    input.timestamp += 1000;
    input.buffer_size = 200;
    input.rtt = 600.0;
    assert_eq!(runner.step(&input).new_bitrate, expected_bitrate);
}

#[test]
fn balancer_respects_bounds() {
    let cfg = Config {
        min_bitrate: 1000,
        max_bitrate: 3000,
        balancer: BalancerKind::Adaptive,
        ..Config::default()
    };
    let mut runner = runner(&cfg);

    let mut input = BalancerInput {
        buffer_size: 500,
        rtt: 800.0,
        send_rate_mbps: 0.5,
        timestamp: 1000,
        pkt_loss_total: 100,
        pkt_retrans_total: 50,
    };

    for _ in 0..20 {
        input.timestamp += 250;
        let output = runner.step(&input);
        assert!(output.new_bitrate >= cfg.min_bitrate * 1000);
    }

    input.buffer_size = 0;
    input.rtt = 10.0;
    input.send_rate_mbps = 10.0;
    input.pkt_loss_total = 0;
    input.pkt_retrans_total = 0;

    for _ in 0..50 {
        input.timestamp += 500;
        let output = runner.step(&input);
        assert!(output.new_bitrate <= cfg.max_bitrate * 1000);
    }
}

#[test]
fn packet_loss_triggers_reduction() {
    let cfg = Config {
        min_bitrate: 500,
        max_bitrate: 6000,
        balancer: BalancerKind::Adaptive,
        ..Config::default()
    };
    let mut runner = runner(&cfg);

    let mut input = BalancerInput {
        buffer_size: 10,
        rtt: 30.0,
        send_rate_mbps: 5.0,
        timestamp: 1000,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    };

    for _ in 0..15 {
        input.timestamp += 500;
        runner.step(&input);
    }

    let stable_bitrate = runner.step(&input).new_bitrate;

    input.pkt_loss_total = 50;
    input.pkt_retrans_total = 30;

    for _ in 0..10 {
        input.timestamp += 250;
        input.pkt_loss_total += 5;
        input.pkt_retrans_total += 3;
        runner.step(&input);
    }

    let loss_output = runner.step(&input);

    assert!(loss_output.new_bitrate < stable_bitrate);
}

#[test]
fn min_equals_max_fixed_range() {
    let cfg = Config {
        min_bitrate: 3000,
        max_bitrate: 3000,
        balancer: BalancerKind::Adaptive,
        ..Config::default()
    };
    let mut runner = runner(&cfg);

    let mut input = BalancerInput {
        buffer_size: 10,
        rtt: 30.0,
        send_rate_mbps: 5.0,
        timestamp: 0,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    };

    for _ in 0..10 {
        input.timestamp += 500;
        assert_eq!(runner.step(&input).new_bitrate, 3_000_000);
    }
}
