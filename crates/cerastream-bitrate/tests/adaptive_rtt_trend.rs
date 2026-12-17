//! The `adaptive` RTT trend at fractional RTTs.
//!
//! libsrt reports `msRTT` with microsecond resolution, so a steady link almost never sits on
//! a whole millisecond. The increase gate needs a smoothed RTT change below 0.01 ms per step.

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
        let cfg = Config::default();
        Self {
            runner: BalancerRunner::new(&cfg, Some("adaptive"), 2000, 1316).expect("adaptive"),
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

    // 2.5 ms per second, as when a queue on the path starts to fill.
    assert_eq!(link.run(20, 0.05), MIN_BPS);
}
