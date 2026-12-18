use super::*;
use crate::engine::bitrate_bounds::BitrateBounds;
use crate::engine::egress::EgressHandles;
use crate::engine::encode::set_encoder_bitrate;
use crate::engine::pipeline::{delivery_reading, LinkShape};
use cerastream_bitrate::Delivery;
use cerastream_hal::BitrateUnit;
use cerastream_transport::{
    DeliveryStats, TransportConfig, TransportError, TransportStats, PAYLOAD_FULL,
};

struct SimulatedTransport(Mutex<TransportStats>);

fn pressure() -> TransportStats {
    TransportStats {
        rtt_ms: 300.0,
        send_buf_pkts: Some(1_000),
        send_rate_mbps: 2.0,
        pkt_send_loss: Some(0),
        peer_feedback_packets: Some(1_000),
        delivery: None,
    }
}

impl Transport for SimulatedTransport {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }

    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        Ok(payload.len())
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        Ok(self.0.lock().clone())
    }

    fn stop(&self) {}
}

#[test]
fn encoder_bitrate_falls_when_transport_pressure_is_sustained() {
    // Given: the real adaptive runner and encoder, with a congested local socket.
    let transport = Arc::new(SimulatedTransport(Mutex::new(pressure())));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));

    // When: production's 20 ms loop consumes 100 transport snapshots.
    let applied = run_loop(transport, bounds, |values| values.len() == 100);

    // Then: pressure lowers the encoder without crossing either configured bound.
    let final_kbps = applied.last().unwrap();
    eprintln!("sustained transport pressure: 6000 -> {final_kbps} kbps");
    assert!(
        *final_kbps < 6_000,
        "transport pressure never lowered the encoder"
    );
    assert!(applied.iter().all(|kbps| (1_000..=6_000).contains(kbps)));
}

#[test]
fn encoder_bitrate_recovers_when_transport_pressure_clears() {
    // Given: the same session experiences pressure, then a drained send buffer.
    let transport = Arc::new(SimulatedTransport(Mutex::new(pressure())));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));

    // When: the running controller gets 100 pressured samples then 200 healthy ones.
    let applied = run_loop(Arc::clone(&transport), bounds, |values| {
        if values.len() == 100 {
            *transport.0.lock() = TransportStats {
                rtt_ms: 20.0,
                send_buf_pkts: Some(0),
                send_rate_mbps: 6.0,
                pkt_send_loss: Some(0),
                peer_feedback_packets: Some(2_000),
                delivery: None,
            };
        }
        values.len() == 300
    });

    // Then: the real encoder recovers upward without a restart or bounds reset.
    let pressured = applied[99];
    let recovered = applied.last().unwrap();
    eprintln!("transport recovery: {pressured} -> {recovered} kbps");
    assert!(pressured < 6_000, "pressure phase did not lower bitrate");
    assert!(*recovered > pressured, "encoder never recovered upward");
    assert!(applied.iter().all(|kbps| (1_000..=6_000).contains(kbps)));
}

#[test]
fn encoder_bitrate_honors_live_bounds_under_transport_pressure() {
    // Given: pressure is driving an adaptive session with a 1000..6000 Kbps range.
    let transport = Arc::new(SimulatedTransport(Mutex::new(pressure())));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));

    // When: one atomic update installs a non-round floor and a lower ceiling.
    let applied = run_loop(transport, Arc::clone(&bounds), |values| {
        if values.len() == 50 {
            bounds.set(BitrateBounds::new(2_550, 4_050));
        }
        values.len() == 150
    });

    // Then: every subsequent encoder write respects the complete new pair.
    assert!(applied[50..]
        .iter()
        .all(|kbps| (2_550..=4_050).contains(kbps)));
    assert_eq!(*applied.last().unwrap(), 2_550);
}

/// The same link, noting every rate it was told to expect.
struct PacedTransport {
    link: SimulatedTransport,
    rates: Mutex<Vec<u64>>,
}

impl Transport for PacedTransport {
    fn start(&self, cfg: &TransportConfig) -> Result<(), TransportError> {
        self.link.start(cfg)
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        self.link.send(payload)
    }
    fn set_target_rate(&self, bits_per_second: u64) {
        self.rates.lock().push(bits_per_second);
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        self.link.stats()
    }
    fn stop(&self) {}
}

#[test]
fn the_transport_and_the_egress_worker_follow_the_encoder_target() {
    let transport = Arc::new(PacedTransport {
        link: SimulatedTransport(Mutex::new(pressure())),
        rates: Mutex::new(Vec::new()),
    });
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));
    let egress = EgressHandles::for_session(2_000, 6_000_000);

    let applied = run_loop_with(
        transport.clone(),
        BalancerAlgorithm::Adaptive,
        bounds,
        egress.clone(),
        |values| values.len() == 100,
    );

    let mut steps = applied.clone();
    steps.dedup();
    assert!(steps.len() > 1, "the pressure must move the target");
    let expected: Vec<u64> = steps.iter().map(|kbps| u64::from(*kbps) * 1_100).collect();
    assert_eq!(
        *transport.rates.lock(),
        expected,
        "once per change, plus 10 %"
    );
    assert_eq!(
        egress.target_bps.load(Ordering::Relaxed),
        u64::from(*applied.last().unwrap()) * 1_000
    );
}

#[test]
fn the_balancer_is_told_what_became_of_the_media() {
    let egress = EgressHandles::for_session(2_000, 6_000_000);
    egress.ring.push(&[0x47; 1_316], 1_000);
    egress.down.store(true, Ordering::Relaxed);
    let packets = DeliveryStats {
        connection: 6,
        sent_pkts: 1,
        retransmitted_pkts: 2,
        acked_pkts: 3,
        dropped_pkts: 4,
        oldest_unacked_ms: 5,
    };
    let mut stats = TransportStats {
        delivery: Some(packets),
        ..pressure()
    };

    assert_eq!(
        delivery_reading(&stats, &egress, 1_750),
        Some(Delivery {
            connection: 6,
            held: true,
            backlog_ms: 750,
            oldest_unacked_ms: 5,
            sent_pkts: 1,
            retransmitted_pkts: 2,
            acked_pkts: 3,
            dropped_pkts: 4,
        })
    );
    stats.delivery = None;
    assert_eq!(delivery_reading(&stats, &egress, 1_750), None);
}

#[test]
fn a_dead_link_costs_no_bitrate_and_a_slow_one_does() {
    // Nothing is acknowledged and the oldest packet is two seconds old, which reads
    // the same for a cut and for a line that can't keep up. The held egress is what
    // tells them apart.
    let waiting = || {
        Arc::new(SimulatedTransport(Mutex::new(TransportStats {
            rtt_ms: 20.0,
            send_buf_pkts: Some(1_000),
            delivery: Some(DeliveryStats {
                sent_pkts: 5_000,
                acked_pkts: 4_000,
                oldest_unacked_ms: 2_000,
                ..DeliveryStats::default()
            }),
            ..pressure()
        })))
    };
    let last_after = |held: bool| {
        let egress = EgressHandles::for_session(2_000, 6_000_000);
        egress.down.store(held, Ordering::Relaxed);
        let applied = run_loop_with(
            waiting(),
            BalancerAlgorithm::Aimd,
            Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000))),
            egress,
            |values| values.len() == 100,
        );
        *applied.last().unwrap()
    };

    assert_eq!(last_after(true), 6_000, "the egress holds the media back");
    assert!(last_after(false) < 6_000, "the link is too slow");
}

#[test]
fn the_link_shape_is_the_one_the_session_connects_with() {
    let cfg = TransportConfig::loopback(9_000).with_latency_ms(4_000);
    assert_eq!(
        LinkShape::of(&cfg),
        LinkShape {
            latency_ms: 4_000,
            packet_bytes: PAYLOAD_FULL as i32
        }
    );
    // The muxer's 1316 bytes leave as 1128 and 188, so a packet counts for half.
    let reduced = cfg.with_latency_max_ms(2_500).reduced_packet_size();
    assert_eq!(
        LinkShape::of(&reduced),
        LinkShape {
            latency_ms: 2_500,
            packet_bytes: 658
        }
    );
}

#[test]
fn a_packet_is_counted_as_small_as_error_correction_makes_it() {
    let mut cfg = TransportConfig::loopback(9_000);
    cfg.fec = Some("fec,cols:10,rows:5".to_owned());
    cfg.receiver_supports_fec = true;
    assert!(cfg.effective_payload_size() < PAYLOAD_FULL);
    assert_eq!(LinkShape::of(&cfg).packet_bytes, 658);
}

fn run_loop(
    transport: Arc<SimulatedTransport>,
    bounds: Arc<LiveBitrateBounds>,
    finished: impl FnMut(&[u32]) -> bool,
) -> Vec<u32> {
    let egress = EgressHandles::for_session(2_000, 6_000_000);
    run_loop_with(
        transport,
        BalancerAlgorithm::Adaptive,
        bounds,
        egress,
        finished,
    )
}

fn run_loop_with(
    transport: Arc<dyn Transport>,
    algo: BalancerAlgorithm,
    bounds: Arc<LiveBitrateBounds>,
    egress: EgressHandles,
    mut finished: impl FnMut(&[u32]) -> bool,
) -> Vec<u32> {
    gst::init().unwrap();
    let encoder = gst::ElementFactory::make("x264enc")
        .property("bitrate", 6_000_u32)
        .build()
        .unwrap();
    let cfg = bitrate_config(&Config::default(), 1_000, 6_000, algo);
    let runner = BalancerRunner::new(&cfg, None, 2_000, PAYLOAD_FULL as i32).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut applied = Vec::new();

    bitrate_loop(
        transport,
        |kbps| {
            set_encoder_bitrate(&encoder, "bitrate", BitrateUnit::KilobitsPerSecond, kbps)?;
            applied.push(encoder.property::<u32>("bitrate"));
            if finished(&applied) {
                stop.store(true, Ordering::Release);
            }
            Ok(())
        },
        runner,
        bounds,
        egress,
        None,
        Instant::now(),
        Arc::clone(&stop),
    );

    applied
}
