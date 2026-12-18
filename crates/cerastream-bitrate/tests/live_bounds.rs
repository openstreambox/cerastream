use cerastream_bitrate::{BalancerInput, BalancerKind, BalancerRunner, Config};

#[test]
fn widening_an_inactive_ceiling_preserves_feedback_and_deadlines() {
    for balancer in [BalancerKind::Adaptive, BalancerKind::Aimd] {
        let cfg = Config {
            balancer,
            ..Config::default()
        };
        let mut control = BalancerRunner::new(&cfg, None, 2_000, 1_316).unwrap();
        let mut sample = BalancerInput {
            timestamp: 0,
            buffer_size: 150,
            rtt: 40.0,
            send_rate_mbps: 2.0,
            pkt_loss_total: 0,
            pkt_retrans_total: 0,
        };
        for step in 0..100 {
            sample.timestamp += 20;
            sample.pkt_loss_total += 1;
            // A queue builds after the empty line has been seen.
            sample.rtt = if step < 10 { 40.0 } else { 400.0 };
            control.step(&sample);
        }
        let mut edited = control.clone();
        edited.retune(300_000, 8_000_000);
        sample.buffer_size = 1;
        sample.rtt = 40.0;
        for _ in 0..100 {
            sample.timestamp += 20;
            let expected = control.step(&sample);
            assert!(expected.new_bitrate < 6_000_000);
            assert_eq!(edited.step(&sample), expected, "{balancer:?}");
        }
    }
}
