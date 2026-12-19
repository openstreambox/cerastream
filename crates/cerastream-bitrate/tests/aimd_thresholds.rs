// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 CERALIVE
//! AIMD's congestion thresholds: the RTT margin that replaces ceracoder's truncated
//! `1.5 x baseline`, and the optional send-buffer threshold scaled by rate x RTT
//! (`aimd_bdp_threshold`). Both are deliberate deviations, listed in the README.

use cerastream_bitrate::{Aimd, Balancer, BalancerConfig, BalancerInput, BalancerOutput};

const PKT: i32 = 1316;
const LATENCY: i32 = 2000;
const STEP_MS: u64 = 20;

fn config(bdp_threshold: bool, min_bps: i32, max_bps: i32, decr_mult: f64) -> BalancerConfig {
    BalancerConfig {
        min_bitrate: min_bps,
        max_bitrate: max_bps,
        srt_latency: LATENCY,
        srt_pkt_size: PKT,
        adaptive_incr_step: 0,
        adaptive_decr_step: 0,
        adaptive_incr_interval: 0,
        adaptive_decr_interval: 0,
        aimd_incr_step: 0,
        aimd_decr_mult: decr_mult,
        aimd_incr_interval: 0,
        aimd_decr_interval: 0,
        aimd_bdp_threshold: bdp_threshold,
    }
}

/// Packets of `PKT` bytes in flight at `bps` over `rtt_ms`.
fn in_flight(bps: i32, rtt_ms: f64) -> f64 {
    f64::from(bps) * rtt_ms / 1000.0 / (8.0 * f64::from(PKT))
}

fn input(timestamp: u64, rtt: f64, buffer_size: i32) -> BalancerInput {
    BalancerInput {
        buffer_size,
        rtt,
        send_rate_mbps: 0.0,
        timestamp,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    }
}

/// Run `steps` 20 ms steps from t = 20 ms; `drive(step, current_bps)` gives the RTT and
/// the send-buffer size. Returns every output.
fn run(
    aimd: &mut Aimd,
    start_bps: i32,
    steps: u64,
    mut drive: impl FnMut(u64, i32) -> (f64, i32),
) -> Vec<BalancerOutput> {
    let mut current = start_bps;
    (1..=steps)
        .map(|step| {
            let (rtt, bs) = drive(step, current);
            let out = aimd.step(&input(step * STEP_MS, rtt, bs));
            current = out.new_bitrate;
            out
        })
        .collect()
}

fn decreases(start_bps: i32, outputs: &[BalancerOutput]) -> usize {
    let mut previous = start_bps;
    outputs
        .iter()
        .filter(|out| {
            let fell = out.new_bitrate < previous;
            previous = out.new_bitrate;
            fell
        })
        .count()
}

const MBPS: i32 = 1_000_000;

/// ceracoder truncates `1.5 x baseline` to whole ms. At a sub-2 ms baseline that puts the
/// threshold at or below the baseline, so a quiet LAN path reads congested on almost
/// every sample and AIMD sits at its floor.
#[test]
fn a_quiet_lan_path_is_not_congested() {
    let mut aimd = Aimd::new(&config(false, MBPS, 6 * MBPS, 0.0));
    let jitter = [0.3, 0.9, 1.4, 0.6, 1.9, 0.4, 1.1];
    let outputs = run(&mut aimd, 6 * MBPS, 500, |step, _| {
        (jitter[step as usize % jitter.len()], 10)
    });
    assert_eq!(decreases(6 * MBPS, &outputs), 0, "{:?}", &outputs[..5]);
    assert_eq!(outputs.last().map(|o| o.new_bitrate), Some(6 * MBPS));
}

/// The margin does not hide a real rise on a short path.
#[test]
fn a_lan_rtt_rise_past_the_margin_still_cuts() {
    let mut aimd = Aimd::new(&config(false, MBPS, 6 * MBPS, 0.0));
    let outputs = run(&mut aimd, 6 * MBPS, 50, |step, _| {
        (if step < 25 { 1.0 } else { 5.0 }, 10)
    });
    assert_eq!(decreases(6 * MBPS, &outputs[..24]), 0);
    assert!(outputs[24].new_bitrate < 6 * MBPS, "{:?}", outputs[24]);
}

/// Above a 6 ms baseline the threshold is ceracoder's `1.5 x baseline`, unrounded.
#[test]
fn a_long_path_keeps_one_and_a_half_times_the_baseline() {
    let mut aimd = Aimd::new(&config(false, MBPS, 6 * MBPS, 0.0));
    let out = aimd.step(&input(20, 30.0, 10));
    assert_eq!(out.rtt_th_max, 45);
    // The baseline follows to 30.85 ms, so the threshold is 46.3 ms.
    let out = aimd.step(&input(40, 47.0, 10));
    assert!(
        out.new_bitrate < 6 * MBPS,
        "47 ms is past 1.5 x the baseline: {out:?}"
    );
}

/// Flag off: ceracoder's fixed 100 packets, whatever the rate and RTT.
#[test]
fn parity_vectors_unchanged_with_flag_off() {
    let mut aimd = Aimd::new(&config(false, MBPS, 10 * MBPS, 0.0));
    let outputs = run(&mut aimd, 10 * MBPS, 50, |_, bps| {
        (300.0, (in_flight(bps, 300.0) * 1.1) as i32)
    });
    assert!(outputs
        .iter()
        .all(|o| (o.bs_th1, o.bs_th2, o.bs_th3) == (100, 100, 100)));
    assert!(
        decreases(10 * MBPS, &outputs) > 0,
        "the fixed threshold reads a steady 300 ms path as congested"
    );
}

/// Flag on: a steady path whose buffer holds only what is in flight never backs off.
#[test]
fn holds_at_steady_in_flight() {
    let mut aimd = Aimd::new(&config(true, MBPS, 10 * MBPS, 0.0));
    let outputs = run(&mut aimd, 10 * MBPS, 500, |_, bps| {
        (300.0, (in_flight(bps, 300.0) * 1.1) as i32)
    });
    assert_eq!(decreases(10 * MBPS, &outputs), 0, "{:?}", &outputs[..3]);
    assert_eq!(outputs.last().map(|o| o.new_bitrate), Some(10 * MBPS));
}

/// Flag on: a buffer three times the in-flight data is a queue, cut at once.
#[test]
fn backs_off_on_a_real_queue() {
    let mut aimd = Aimd::new(&config(true, MBPS, 10 * MBPS, 0.0));
    let outputs = run(&mut aimd, 10 * MBPS, 10, |_, bps| {
        (300.0, (in_flight(bps, 300.0) * 3.0) as i32)
    });
    let first = outputs
        .iter()
        .position(|o| o.new_bitrate < 10 * MBPS)
        .expect("a decrease");
    assert!(
        (first as u64 + 1) * STEP_MS <= 200,
        "first decrease at step {first}"
    );
}

/// One cut and the buffer still holding the in-flight data from before it: the
/// threshold at the lower rate still clears it, so the cut does not chain.
fn one_cut_then_old_in_flight(decr_mult: f64) -> usize {
    let mut aimd = Aimd::new(&config(true, MBPS, 10 * MBPS, decr_mult));
    let old = in_flight(10 * MBPS, 300.0);
    let outputs = run(&mut aimd, 10 * MBPS, 16, |step, _| {
        (
            300.0,
            if step == 1 {
                (old * 3.0) as i32
            } else {
                old as i32
            },
        )
    });
    decreases(10 * MBPS, &outputs)
}

#[test]
fn one_cut_clears_steady_in_flight() {
    assert_eq!(one_cut_then_old_in_flight(0.75), 1);
}

/// At `decr_mult = 0.5` the 1.5 headroom would not clear the old in-flight data after
/// one cut; the headroom widens to `1 / decr_mult + 0.1`.
#[test]
fn low_decr_mult_widens_headroom() {
    assert_eq!(one_cut_then_old_in_flight(0.5), 1);
}

/// The threshold never allows more than latency / 3 worth of data.
#[test]
fn threshold_never_passes_the_latency_line() {
    let mut aimd = Aimd::new(&config(true, MBPS, 10 * MBPS, 0.0));
    let out = aimd.step(&input(20, 600.0, 10));
    let ceiling = (in_flight(10 * MBPS, f64::from(LATENCY / 3))) as i32;
    assert!(in_flight(10 * MBPS, 600.0) * 1.5 > f64::from(ceiling));
    assert_eq!(out.bs_th1, ceiling);
}

/// No NaN or zero from a zero RTT or packet size: the threshold falls back to 100.
#[test]
fn zero_rtt_and_zero_pkt_size_fall_back_to_100() {
    let mut cfg = config(true, MBPS, 10 * MBPS, 0.0);
    cfg.srt_pkt_size = 0;
    let mut aimd = Aimd::new(&cfg);
    let out = aimd.step(&input(20, 0.0, 10));
    assert_eq!(out.bs_th1, 100);
    let out = aimd.step(&input(240, 0.0, 101));
    assert!(
        out.new_bitrate < 10 * MBPS,
        "101 packets is still past 100: {out:?}"
    );
}

/// The threshold follows the path RTT, not a standing queue's: while the RTT climbs
/// from 100 to 400 ms the minimum-RTT tracker only drifts (0.1 % per step), so the
/// threshold implies far less than 400 ms.
#[test]
fn standing_queue_does_not_raise_its_own_threshold() {
    let mut aimd = Aimd::new(&config(true, 5 * MBPS, 10 * MBPS, 0.0));
    let mut implied = Vec::new();
    let mut previous = 10 * MBPS;
    for step in 1..=500u64 {
        let rtt = 100.0 + 300.0 * step as f64 / 500.0;
        let out = aimd.step(&input(
            step * STEP_MS,
            rtt,
            (in_flight(previous, rtt) * 2.0) as i32,
        ));
        // The threshold's implied RTT at the rate it was computed for.
        implied.push(f64::from(out.bs_th1) / 1.5 / in_flight(previous, 1.0));
        previous = out.new_bitrate;
    }
    let drift = 100.0 * 1.001f64.powi(500);
    let last = *implied.last().expect("steps ran");
    assert!(
        last < drift * 1.05,
        "implied {last:.0} ms, drift allows {drift:.0}"
    );
    assert!(
        last < 200.0,
        "implied {last:.0} ms against a 400 ms standing RTT"
    );
}

/// Reduced mode sends each 1316-byte mux buffer as a 1128- and a 188-byte packet,
/// 658 bytes per packet on average: twice the packets in flight that full-size
/// packets would mean. With the send path set, that steady path holds.
#[test]
fn reduced_packets_count_against_their_real_size() {
    const REDUCED_MEAN: i32 = 658;
    let packets = |bps: i32| in_flight(bps, 300.0) * f64::from(PKT) / f64::from(REDUCED_MEAN);

    let mut full_size = Aimd::new(&config(true, MBPS, 10 * MBPS, 0.0));
    let outputs = run(&mut full_size, 10 * MBPS, 50, |_, bps| {
        (300.0, (packets(bps) * 1.1) as i32)
    });
    assert!(
        decreases(10 * MBPS, &outputs) > 0,
        "full-size accounting reads a steady reduced-mode path as congested"
    );

    let mut aimd = Aimd::new(&config(true, MBPS, 10 * MBPS, 0.0));
    aimd.set_send_path(LATENCY, REDUCED_MEAN);
    let outputs = run(&mut aimd, 10 * MBPS, 500, |_, bps| {
        (300.0, (packets(bps) * 1.1) as i32)
    });
    assert_eq!(decreases(10 * MBPS, &outputs), 0, "{:?}", &outputs[..3]);
}

/// The latency line follows the session's latency, not the config file's.
#[test]
fn the_latency_line_follows_the_session_latency() {
    let mut aimd = Aimd::new(&config(true, MBPS, 10 * MBPS, 0.0));
    aimd.set_send_path(900, PKT);
    let out = aimd.step(&input(20, 400.0, 10));
    assert_eq!(out.bs_th1, in_flight(10 * MBPS, 300.0) as i32);
}

/// A bounds change rebuilds the controller; the send path survives it.
#[test]
fn the_send_path_survives_a_bounds_change() {
    use cerastream_bitrate::{BalancerKind, BalancerRunner, Config};
    let mut cfg = Config {
        balancer: BalancerKind::Aimd,
        min_bitrate: 1_000,
        max_bitrate: 10_000,
        ..Config::default()
    };
    cfg.aimd.bdp_threshold = true;
    let mut runner = BalancerRunner::new(&cfg, None, LATENCY, PKT).expect("aimd runner");
    runner.set_send_path(900, PKT);
    runner.update_bounds(MBPS, 10 * MBPS);
    let out = runner.step(&input(20, 400.0, 10));
    assert_eq!(out.bs_th1, in_flight(10 * MBPS, 300.0) as i32);
}
