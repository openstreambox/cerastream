//! Leaving standby resumes from the last live rate instead of the ceiling.

use cerastream_bitrate::{BalancerInput, BalancerKind, BalancerRunner, Config};

const INTERVAL_MS: u64 = 500;

fn runner(balancer: BalancerKind) -> BalancerRunner {
    let cfg = Config {
        balancer,
        min_bitrate: 300,
        max_bitrate: 10_000,
        ..Config::default()
    };
    BalancerRunner::new(&cfg, None, 2_000, 1_316).unwrap()
}

fn quiet(timestamp: u64) -> BalancerInput {
    BalancerInput {
        timestamp,
        buffer_size: 0,
        rtt: 20.0,
        send_rate_mbps: 4.0,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    }
}

/// Drive the controller down to about `target` bps with a congested link. `aimd`
/// measures the queue against the empty link, so it has to see that one first.
fn run_down(control: &mut BalancerRunner, balancer: BalancerKind, target: i32, ts: &mut u64) {
    if balancer == BalancerKind::Aimd {
        *ts += 20;
        control.step(&quiet(*ts));
    }
    for _ in 0..10_000 {
        *ts += 20;
        let out = control.step(&BalancerInput {
            buffer_size: 600,
            rtt: 300.0,
            ..quiet(*ts)
        });
        if out.new_bitrate <= target {
            return;
        }
    }
    panic!("never reached {target} bps");
}

#[test]
fn standby_exit_resumes_at_previous_rate() {
    for balancer in [BalancerKind::Adaptive, BalancerKind::Aimd] {
        let mut control = runner(balancer);
        let mut ts = 0;
        run_down(&mut control, balancer, 4_000_000, &mut ts);
        // Standby: floor and ceiling at the standby rate.
        control.update_bounds(300_000, 300_000);
        ts += 20;
        control.step(&quiet(ts));

        ts += 20;
        control.resume(1_000_000, 10_000_000, Some(4_000_000), ts);
        let first = control.step(&quiet(ts)).new_bitrate;
        assert!(first <= 4_000_000, "{balancer:?}: first step at {first}");
        assert!(
            first >= 3_900_000,
            "{balancer:?}: seed lost, first step at {first}"
        );

        // No growth inside one interval of the seed. `aimd` may grow on its last tick.
        let mut last = first;
        let aimd = balancer == BalancerKind::Aimd;
        let deadline = ts + INTERVAL_MS - if aimd { 20 } else { 0 };
        while ts + 20 <= deadline {
            ts += 20;
            let out = control.step(&quiet(ts)).new_bitrate;
            assert!(
                out <= first,
                "{balancer:?}: grew to {out} inside the interval"
            );
            last = out;
        }
        // Afterwards at most one step per interval.
        let mut raises = 0;
        let start = ts;
        while ts < start + 10 * INTERVAL_MS {
            ts += 20;
            let out = control.step(&quiet(ts)).new_bitrate;
            if out > last {
                raises += 1;
            }
            // `aimd` can be back at the ceiling by then, but not in one jump.
            assert!(
                !aimd || f64::from(out) <= f64::from(last) * 1.25 + 100_000.0,
                "{balancer:?}: jumped from {last} to {out}"
            );
            last = out;
        }
        assert!(
            raises <= 10,
            "{balancer:?}: {raises} raises in 10 intervals"
        );
        assert!(
            aimd || last < 10_000_000,
            "{balancer:?}: jumped to the ceiling"
        );
    }
}

#[test]
fn long_standby_restarts_fresh() {
    // Without a seed the rebuilt controller starts at the ceiling, as before.
    for balancer in [BalancerKind::Adaptive, BalancerKind::Aimd] {
        let mut control = runner(balancer);
        let mut ts = 0;
        run_down(&mut control, balancer, 4_000_000, &mut ts);
        control.update_bounds(300_000, 300_000);
        ts += 61_000;
        control.resume(1_000_000, 10_000_000, None, ts);
        assert_eq!(
            control.step(&quiet(ts)).new_bitrate,
            10_000_000,
            "{balancer:?}"
        );
    }
}

#[test]
fn seed_is_clamped_to_new_bounds() {
    for balancer in [BalancerKind::Adaptive, BalancerKind::Aimd] {
        let mut control = runner(balancer);
        control.resume(1_000_000, 5_000_000, Some(8_000_000), 1_000);
        assert_eq!(
            control.step(&quiet(1_000)).new_bitrate,
            5_000_000,
            "{balancer:?}"
        );

        let mut control = runner(balancer);
        control.resume(1_000_000, 5_000_000, Some(200_000), 1_000);
        assert_eq!(
            control.step(&quiet(1_000)).new_bitrate,
            1_000_000,
            "{balancer:?}"
        );

        // An inverted range must not panic.
        let mut control = runner(balancer);
        control.resume(5_000_000, 1_000_000, Some(3_000_000), 1_000);
        control.step(&quiet(1_000));

        // Nor may a timestamp at the end of the clock.
        let mut control = runner(balancer);
        control.resume(1_000_000, 5_000_000, Some(3_000_000), u64::MAX);
        control.step(&quiet(u64::MAX));
    }
}

#[test]
fn fixed_balancer_ignores_seed() {
    let mut control = runner(BalancerKind::Fixed);
    control.resume(1_000_000, 5_000_000, Some(2_000_000), 1_000);
    let mut plain = runner(BalancerKind::Fixed);
    plain.update_bounds(1_000_000, 5_000_000);
    assert_eq!(control.step(&quiet(1_000)), plain.step(&quiet(1_000)));
}

#[test]
fn seeded_adaptive_does_not_cut_on_its_own_warmup() {
    // A rebuilt adaptive controller starts its throughput estimate at zero, so
    // its buffer limit reads zero and the in-flight packets of a quiet link look
    // like heavy congestion. A seeded one must not cut on that.
    let mut control = runner(BalancerKind::Adaptive);
    control.resume(300_000, 10_000_000, Some(4_000_000), 1_000);
    let mut ts = 1_000;
    let mut lowest = i32::MAX;
    while ts < 3_000 {
        let out = control.step(&BalancerInput {
            buffer_size: 20,
            ..quiet(ts)
        });
        lowest = lowest.min(out.new_bitrate);
        ts += 20;
    }
    assert!(lowest >= 3_900_000, "cut to {lowest} on a quiet link");
}

/// SRT's loss and retransmit totals are cumulative for the socket. A controller
/// rebuilt for standby or its exit must not read the whole history as fresh loss
/// and cut the seeded rate on its first step.
#[test]
fn standby_exit_keeps_the_cumulative_loss_baseline() {
    for balancer in [BalancerKind::Adaptive, BalancerKind::Aimd] {
        let mut control = runner(balancer);
        let lossy = |timestamp| BalancerInput {
            pkt_loss_total: 6,
            pkt_retrans_total: 0,
            ..quiet(timestamp)
        };
        let mut ts = 0;
        // Six packets lost long ago; the loss estimate has decayed since.
        for _ in 0..500 {
            ts += 20;
            control.step(&lossy(ts));
        }
        control.update_bounds(300_000, 300_000);
        ts += 20;
        control.step(&lossy(ts));

        ts += 20;
        control.resume(1_000_000, 10_000_000, Some(4_000_000), ts);
        for _ in 0..10 {
            let rate = control.step(&lossy(ts)).new_bitrate;
            assert!(
                rate >= 3_900_000,
                "{balancer:?}: old loss cut the seed to {rate}"
            );
            ts += 20;
        }
    }
}
