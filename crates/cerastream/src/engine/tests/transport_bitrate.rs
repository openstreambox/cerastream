use super::*;
use crate::engine::bitrate_bounds::{BitrateBounds, STANDBY_BITRATE_FLOOR_KBPS};
use crate::engine::egress::EgressHandles;
use crate::engine::encode::set_encoder_bitrate;
use crate::engine::pipeline::{delivery_reading, LinkShape};
use cerastream_bitrate::Delivery;
use cerastream_hal::BitrateUnit;
use cerastream_transport::{
    DeliveryStats, TransportConfig, TransportError, TransportStats, PAYLOAD_FULL,
};

/// A local socket whose congestion the test sets, and which records every SRT
/// pacing floor the loop hands it.
struct SimulatedTransport {
    stats: Mutex<TransportStats>,
    floors: Mutex<Vec<u32>>,
    pacing: Option<std::sync::mpsc::SyncSender<std::sync::mpsc::Sender<()>>>,
    /// Every stats read fails while set, as during a reconnect.
    unreadable: AtomicBool,
}

impl SimulatedTransport {
    fn new(stats: TransportStats) -> Self {
        Self {
            stats: Mutex::new(stats),
            floors: Mutex::default(),
            pacing: None,
            unreadable: AtomicBool::new(false),
        }
    }
}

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
        if self.unreadable.load(Ordering::Relaxed) {
            return Err(TransportError::Stats(-1));
        }
        Ok(self.stats.lock().clone())
    }

    fn set_input_rate_floor(&self, kbps: u32) {
        self.floors.lock().push(kbps);
        if let Some(pacing) = &self.pacing {
            let (resume, wait) = std::sync::mpsc::channel();
            pacing.send(resume).unwrap();
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
        }
    }

    fn stop(&self) {}
}

/// The floor each applied rate asks for: the encoder's target plus 10 % for audio
/// and the MPEG-TS packaging.
fn pacing_floors(applied: &[u32]) -> Vec<u32> {
    applied.iter().map(|kbps| kbps * 11 / 10).collect()
}

/// The distinct consecutive values.
fn changes(ticks: &[u32]) -> Vec<u32> {
    let mut changes = ticks.to_vec();
    changes.dedup();
    changes
}

#[test]
fn resolved_encoder_bitrate_property_writes_the_real_encoder() {
    gst::init().unwrap();
    let encoder = gst::ElementFactory::make("x264enc").build().unwrap();
    let property = crate::engine::encode::encoder_bitrate_property(
        PlatformPlan::new(cerastream_hal::HardwareKind::Generic),
        cerastream_core::graph::VideoCodec::H264,
    );

    set_encoder_bitrate(&encoder, property, BitrateUnit::KilobitsPerSecond, 2_550)
        .expect("the resolved bitrate property must be writable");

    assert_eq!(encoder.property::<u32>("bitrate"), 2_550);
}

#[test]
fn encoder_bitrate_falls_when_transport_pressure_is_sustained() {
    // Given: the real adaptive runner and encoder, with a congested local socket.
    let transport = Arc::new(SimulatedTransport::new(pressure()));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));

    // When: production's 20 ms loop consumes 100 transport snapshots.
    let applied = run_loop(BalancerAlgorithm::Adaptive, transport, bounds, |values| {
        values.len() == 100
    });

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
    let transport = Arc::new(SimulatedTransport::new(pressure()));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));

    // When: the running controller gets 100 pressured samples then 200 healthy ones.
    let applied = run_loop(
        BalancerAlgorithm::Adaptive,
        Arc::clone(&transport),
        bounds,
        |values| {
            if values.len() == 100 {
                *transport.stats.lock() = TransportStats {
                    rtt_ms: 20.0,
                    send_buf_pkts: Some(0),
                    send_rate_mbps: 6.0,
                    pkt_send_loss: Some(0),
                    peer_feedback_packets: Some(2_000),
                    delivery: None,
                };
            }
            values.len() == 300
        },
    );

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
    let transport = Arc::new(SimulatedTransport::new(pressure()));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));

    // When: one atomic update installs a non-round floor and a lower ceiling.
    let applied = run_loop(
        BalancerAlgorithm::Adaptive,
        transport,
        Arc::clone(&bounds),
        |values| {
            if values.len() == 50 {
                bounds.set(BitrateBounds::new(2_550, 4_050));
            }
            values.len() == 150
        },
    );

    // Then: every subsequent encoder write respects the complete new pair.
    assert!(applied[50..]
        .iter()
        .all(|kbps| (2_550..=4_050).contains(kbps)));
    assert_eq!(*applied.last().unwrap(), 2_550);
}

#[test]
fn srt_pacing_floor_follows_the_adaptive_target_down() {
    // Given: the adaptive controller on a congested bond.
    let transport = Arc::new(SimulatedTransport::new(pressure()));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));

    // When: pressure steps the encoder down over 100 ticks.
    let applied = run_loop(
        BalancerAlgorithm::Adaptive,
        Arc::clone(&transport),
        bounds,
        |values| values.len() == 100,
    );

    // Then: the floor took every step in the target's own tick. After the cut
    // libsrt paces at 1.2 x the cut target, as it did before the floor existed, not
    // at 1.2 x the Start's ceiling with the difference left to retransmission
    // bursts.
    let floors = transport.floors.lock().clone();
    assert_eq!(floors, pacing_floors(&applied));
    assert!(
        *floors.last().unwrap() < 6_000,
        "the floor never followed the controller's cut: {floors:?}"
    );
}

#[test]
fn srt_pacing_floor_tracks_the_ceiling_and_standby_with_adaptive_off() {
    // Given: the fixed balancer (adaptive off), which ignores the congestion.
    let transport = Arc::new(SimulatedTransport::new(pressure()));
    let standby = STANDBY_BITRATE_FLOOR_KBPS;
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(standby, 6_000)));

    // When: a live max-bitrate change, standby's clamp, then standby's exit.
    let applied = run_loop(
        BalancerAlgorithm::Fixed,
        Arc::clone(&transport),
        Arc::clone(&bounds),
        |values| {
            match values.len() {
                50 => bounds.set(BitrateBounds::new(standby, 4_000)),
                100 => bounds.set(BitrateBounds::new(standby, standby)),
                150 => bounds.set(BitrateBounds::new(standby, 6_000)),
                _ => {}
            }
            values.len() == 200
        },
    );

    // Then: the floor starts from the ceiling at Live and moves only with the target.
    assert_eq!(changes(&applied), [6_000, 4_000, 300, 6_000]);
    assert_eq!(*transport.floors.lock(), pacing_floors(&applied));
}

#[test]
fn the_egress_worker_follows_the_encoder_target() {
    let transport = Arc::new(SimulatedTransport::new(pressure()));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000)));
    let egress = EgressHandles::for_session(2_000, 6_000_000);

    let applied = run_loop_with(
        BalancerAlgorithm::Adaptive,
        transport,
        bounds,
        egress.clone(),
        |values| values.len() == 100,
    );

    assert!(
        changes(&applied).len() > 1,
        "the pressure must move the target"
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
        Arc::new(SimulatedTransport::new(TransportStats {
            rtt_ms: 20.0,
            send_buf_pkts: Some(1_000),
            delivery: Some(DeliveryStats {
                sent_pkts: 5_000,
                acked_pkts: 4_000,
                oldest_unacked_ms: 2_000,
                ..DeliveryStats::default()
            }),
            ..pressure()
        }))
    };
    let last_after = |held: bool| {
        let egress = EgressHandles::for_session(2_000, 6_000_000);
        egress.down.store(held, Ordering::Relaxed);
        let applied = run_loop_with(
            BalancerAlgorithm::Aimd,
            waiting(),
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
fn a_dead_link_costs_no_bitrate_without_an_account_of_the_packets() {
    let last_after = |held: bool| {
        let transport = Arc::new(SimulatedTransport::new(TransportStats {
            rtt_ms: 20.0,
            send_buf_pkts: Some(1),
            ..pressure()
        }));
        let egress = EgressHandles::for_session(2_000, 6_000_000);
        let down = Arc::clone(&egress.down);
        let applied = run_loop_with(
            BalancerAlgorithm::Aimd,
            Arc::clone(&transport),
            Arc::new(LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000))),
            egress,
            |values| {
                if values.len() == 5 {
                    // The last reading of the link, which stays as it is from here.
                    let mut stats = transport.stats.lock();
                    stats.rtt_ms = 900.0;
                    stats.send_buf_pkts = Some(1_000);
                    down.store(held, Ordering::Relaxed);
                }
                values.len() == 100
            },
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

#[test]
fn a_packet_size_outside_the_usual_range_still_gives_a_shape() {
    for (payload_size, packet_bytes) in [(188, 188), (0, 1), (4_096, 1_316)] {
        let mut cfg = TransportConfig::loopback(9_000);
        cfg.payload_size = payload_size;
        assert_eq!(
            LinkShape::of(&cfg).packet_bytes,
            packet_bytes,
            "{payload_size}"
        );
    }
}

/// Production's loop with the real runner and an `x264enc`, both started at the
/// bounds the test installs, exactly as `spawn_threads` seeds them.
fn run_loop(
    algorithm: BalancerAlgorithm,
    transport: Arc<SimulatedTransport>,
    bounds: Arc<LiveBitrateBounds>,
    finished: impl FnMut(&[u32]) -> bool,
) -> Vec<u32> {
    let egress = EgressHandles::for_session(2_000, 6_000_000);
    run_loop_with(algorithm, transport, bounds, egress, finished)
}

fn run_loop_with(
    algorithm: BalancerAlgorithm,
    transport: Arc<SimulatedTransport>,
    bounds: Arc<LiveBitrateBounds>,
    egress: EgressHandles,
    mut finished: impl FnMut(&[u32]) -> bool,
) -> Vec<u32> {
    gst::init().unwrap();
    let start = bounds.get();
    let encoder = gst::ElementFactory::make("x264enc")
        .property("bitrate", start.max_kbps)
        .build()
        .unwrap();
    let cfg = bitrate_config(
        &Config::default(),
        start.min_kbps,
        start.max_kbps,
        algorithm,
    );
    let runner = BalancerRunner::new(&cfg, None, 2_000, PAYLOAD_FULL as i32).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut applied = Vec::new();
    // `x264enc` takes no QP floor: the request writes the target as it is.
    let request = crate::engine::cut_burst::EncoderRequest::new(
        encoder.clone(),
        "bitrate",
        BitrateUnit::KilobitsPerSecond,
        Arc::clone(&bounds),
        Instant::now(),
    );

    bitrate_loop(
        transport,
        |step| {
            request.tick(step)?;
            applied.push(encoder.property::<u32>("bitrate"));
            if finished(&applied) {
                stop.store(true, Ordering::Release);
            }
            Ok(())
        },
        || request.target_kbps(),
        runner,
        bounds,
        egress,
        None,
        Instant::now(),
        Arc::clone(&stop),
    );

    applied
}

/// A reconnect fails stats reads for seconds. The encoder's burst guard must keep
/// seeing ticks meanwhile, at the last target inside the bounds now in force. A
/// standby during the reconnect clamps those ticks to its floor, and its end
/// brings the last target back: the clamp is never taken for a new target.
#[test]
fn ticks_without_stats_keep_the_last_target_inside_the_live_bounds() {
    let transport = Arc::new(SimulatedTransport::new(pressure()));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(300, 6_000)));
    let egress = EgressHandles::for_session(2_000, 6_000_000);
    let mut last = 0;
    let applied = run_loop_with(
        BalancerAlgorithm::Fixed,
        Arc::clone(&transport),
        Arc::clone(&bounds),
        egress.clone(),
        |applied| {
            match applied.len() {
                10 => {
                    last = applied[9];
                    transport.unreadable.store(true, Ordering::Relaxed);
                }
                20 => bounds.standby(STANDBY_BITRATE_FLOOR_KBPS.max(300), 6_000),
                30 => bounds.set(BitrateBounds::new(300, 6_000)),
                _ => {}
            }
            applied.len() == 40
        },
    );
    assert_eq!(last, 6_000);
    assert!(
        applied[10..20].iter().all(|kbps| *kbps == last),
        "{applied:?}"
    );
    let floor = STANDBY_BITRATE_FLOOR_KBPS.max(300);
    assert!(
        applied[21..30].iter().all(|kbps| *kbps == floor),
        "{applied:?}"
    );
    assert!(
        applied[31..].iter().all(|kbps| *kbps == last),
        "{applied:?}"
    );
    assert_eq!(
        egress.target_bps.load(Ordering::Relaxed),
        u64::from(last) * 1_000
    );
}

/// A healthy link: the adaptive controller keeps its ceiling.
fn healthy() -> TransportStats {
    TransportStats {
        rtt_ms: 40.0,
        send_buf_pkts: Some(1),
        send_rate_mbps: 6.0,
        pkt_send_loss: Some(0),
        peer_feedback_packets: None,
        delivery: None,
    }
}

/// Production's loop on a fake session's encoder, through its burst guard as
/// `spawn_threads` wires it, with commands reaching it through the engine.
struct CommandedLoop {
    engine: crate::engine::Engine,
    transport: Arc<SimulatedTransport>,
    applied: Arc<Mutex<Vec<u32>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl CommandedLoop {
    fn start(algorithm: BalancerAlgorithm, fixed_intent: bool) -> Self {
        use crate::engine::cut_burst::EncoderRequest;
        use crate::engine::{Engine, Session};

        gst::init().unwrap();
        let transport = Arc::new(SimulatedTransport::new(healthy()));
        let engine = Engine::new(Config::default(), cerastream_hal::HardwareKind::Generic);
        let mut session = Session::fake(transport.clone());
        let bounds = session.bounds.clone();
        let egress = session.egress.clone();
        let request = EncoderRequest::new(
            session.encoder.clone().unwrap(),
            session.bitrate_property,
            session.bitrate_unit,
            Arc::clone(&bounds),
            Instant::now(),
        );
        session.encoder_request = Some(Arc::clone(&request));
        {
            let mut inner = engine.inner.lock();
            inner.session = Some(session);
            if fixed_intent {
                inner.current_params = Some(
                    serde_json::from_value(serde_json::json!({
                        "pipeline": "auto", "input_id": "chosen", "resolution": "1920x1080",
                        "framerate": 30, "video_passthrough": "off",
                        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
                        "bitrate": {"min_bitrate": 500, "max_bitrate": 6000, "balancer": "fixed"},
                        "audio": {"mode": "none"}
                    }))
                    .expect("valid intent"),
                );
            }
        }
        let start = bounds.get();
        let cfg = bitrate_config(
            &Config::default(),
            start.min_kbps,
            start.max_kbps,
            algorithm,
        );
        let runner = BalancerRunner::new(&cfg, None, 2_000, PAYLOAD_FULL as i32).unwrap();
        let applied = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (transport, applied, stop): (Arc<dyn Transport>, _, _) =
                (transport.clone(), Arc::clone(&applied), Arc::clone(&stop));
            thread::spawn(move || {
                bitrate_loop(
                    transport,
                    |step| {
                        request.tick(step)?;
                        applied.lock().push(step.kbps());
                        Ok(())
                    },
                    || request.target_kbps(),
                    runner,
                    bounds,
                    egress,
                    None,
                    Instant::now(),
                    stop,
                );
            })
        };
        Self {
            engine,
            transport,
            applied,
            stop,
            handle: Some(handle),
        }
    }

    /// Waits for `more` ticks after the ones so far; returns the count before.
    fn ticks(&self, more: usize) -> usize {
        let before = self.applied.lock().len();
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.applied.lock().len() < before + more {
            assert!(Instant::now() < deadline, "the loop stopped ticking");
            thread::sleep(Duration::from_millis(5));
        }
        before
    }

    /// The ticks from `from` on.
    fn applied_from(&self, from: usize) -> Vec<u32> {
        self.applied.lock()[from..].to_vec()
    }

    /// The encoder's request and the transport's target.
    fn rates(&self) -> (u32, u64) {
        let inner = self.engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        let encoder = session.encoder.as_ref().unwrap();
        (
            crate::engine::encode::encoder_bitrate_kbps(
                encoder,
                session.bitrate_property,
                session.bitrate_unit,
            ),
            session.egress.target_bps.load(Ordering::Relaxed) / 1_000,
        )
    }
}

impl Drop for CommandedLoop {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// A Fixed reload raises the target while stats are unreadable: the ticks that
/// follow keep the raise, not the last target a readable tick set.
#[tokio::test]
async fn a_fixed_raise_during_unreadable_stats_holds() {
    let run = CommandedLoop::start(BalancerAlgorithm::Fixed, true);
    run.ticks(5);
    assert_eq!(*run.applied.lock().last().unwrap(), 6_000);
    run.transport.unreadable.store(true, Ordering::Relaxed);
    run.ticks(5);
    run.engine
        .reload_config_impl(cerastream_ipc::messages::ReloadConfigParams {
            bitrate: Some(cerastream_ipc::messages::ReloadBitrate {
                min_bitrate: None,
                max_bitrate: Some(8_000),
                balancer: None,
            }),
            ..cerastream_ipc::messages::ReloadConfigParams::default()
        })
        .await
        .unwrap();
    let from = run.ticks(10);
    let after = run.applied_from(from);
    assert!(after.iter().all(|kbps| *kbps == 8_000), "{after:?}");
    assert_eq!(run.rates(), (8_000, 8_000));
}

/// An adaptive ceiling cut, then widened again, while stats are unreadable: the
/// running target stays at the cut, as the widening left it, rather than going
/// back to the last target a readable tick set.
#[test]
fn an_adaptive_cut_then_widened_during_unreadable_stats_stays_cut() {
    use cerastream_ipc::messages::SetBitrateParams;

    let run = CommandedLoop::start(BalancerAlgorithm::Adaptive, false);
    let deadline = Instant::now() + Duration::from_secs(5);
    while run.applied.lock().last().is_none_or(|kbps| *kbps <= 2_000) {
        assert!(
            Instant::now() < deadline,
            "the target never rose above 2000"
        );
        thread::sleep(Duration::from_millis(5));
    }
    run.transport.unreadable.store(true, Ordering::Relaxed);
    run.ticks(5);
    run.engine
        .set_bitrate_impl(&SetBitrateParams { max_bitrate: 2_000 })
        .unwrap();
    run.engine
        .set_bitrate_impl(&SetBitrateParams { max_bitrate: 6_000 })
        .unwrap();
    let from = run.ticks(10);
    let after = run.applied_from(from);
    assert!(after.iter().all(|kbps| *kbps == 2_000), "{after:?}");
    assert_eq!(run.rates(), (2_000, 2_000));
}

#[test]
fn live_ceiling_edits_preserve_backoff() {
    for algorithm in [BalancerAlgorithm::Adaptive, BalancerAlgorithm::Aimd] {
        // Given: an empty line whose round trip the controller has seen.
        let mut stats = pressure();
        stats.rtt_ms = 40.0;
        stats.send_buf_pkts = Some(1);
        let transport = Arc::new(SimulatedTransport::new(stats));
        let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(300, 6_000)));
        let mut cut_at = None;

        // When: a queue forces a cut, and the bounds are edited three times while
        // that cut is still in effect.
        let applied = run_loop(
            algorithm,
            Arc::clone(&transport),
            Arc::clone(&bounds),
            |values| {
                if values.len() == 5 {
                    let mut stats = transport.stats.lock();
                    stats.rtt_ms = 700.0;
                    stats.send_buf_pkts = Some(1_000);
                }
                if cut_at.is_none() && values.last() < Some(&4_000) {
                    cut_at = Some(values.len());
                    transport.stats.lock().rtt_ms = 300.0;
                }
                match cut_at.map(|at| values.len() - at) {
                    Some(0) => bounds.set(BitrateBounds::new(300, 4_000)),
                    Some(1) => bounds.set(BitrateBounds::new(300, 8_000)),
                    Some(2) => bounds.set(BitrateBounds::new(4_000, 8_000)),
                    _ => {}
                }
                // Without a cut the loop ends as well, and the test fails below.
                cut_at.is_some_and(|at| values.len() == at + 3) || values.len() == 500
            },
        );

        // Then: no edit undoes the cut, and only the raised minimum lifts the rate.
        let cut = cut_at.unwrap_or_else(|| panic!("{algorithm:?} never cut: {applied:?}"));
        let rate = applied[cut - 1];
        assert!(rate < 4_000);
        assert_eq!(applied[cut..], [rate, rate, 4_000], "{algorithm:?}");
        assert_eq!(*transport.floors.lock(), pacing_floors(&applied));
    }
}

#[test]
fn restoring_the_ceiling_between_ticks_keeps_the_intervening_clamp() {
    use crate::engine::{Engine, Session};
    use cerastream_ipc::messages::SetBitrateParams;

    gst::init().unwrap();
    for algorithm in [BalancerAlgorithm::Adaptive, BalancerAlgorithm::Aimd] {
        let (pacing, paused) = std::sync::mpsc::sync_channel(0);
        let mut transport = SimulatedTransport::new(pressure());
        transport.pacing = Some(pacing);
        let transport = Arc::new(transport);
        let engine = Engine::new(Config::default(), cerastream_hal::HardwareKind::Generic);
        let session = Session::fake(transport.clone());
        let encoder = session.encoder.clone().unwrap();
        let property = session.bitrate_property;
        encoder.set_property(property, 6_000_u32);
        let bounds = session.bounds.clone();
        let egress = session.egress.clone();
        let target_bps = Arc::clone(&egress.target_bps);
        engine.inner.lock().session = Some(session);
        let handle = thread::spawn(move || {
            run_loop_with(algorithm, transport, bounds, egress, |values| {
                values.len() == 2
            })
        });
        let resume = paused.recv_timeout(Duration::from_secs(3)).unwrap();
        for max_bitrate in [1_000, 6_000] {
            engine
                .set_bitrate_impl(&SetBitrateParams { max_bitrate })
                .unwrap();
        }
        assert_eq!(encoder.property::<u32>(property), 1_000);
        // A release sizes its steps by this, and the loop's next tick may be far.
        assert_eq!(target_bps.load(Ordering::Relaxed), 1_000_000);
        resume.send(()).unwrap();
        paused
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .send(())
            .unwrap();
        let applied = handle.join().unwrap();
        assert!(applied[0] > 1_000);
        assert_eq!(applied[1], 1_000, "{algorithm:?}");
    }
}

#[test]
fn only_temporary_standby_restarts_the_controller_at_the_ceiling() {
    for standby in [false, true] {
        let transport = Arc::new(SimulatedTransport::new(TransportStats {
            rtt_ms: 40.0,
            send_buf_pkts: Some(1),
            send_rate_mbps: 6.0,
            pkt_send_loss: Some(0),
            peer_feedback_packets: None,
            delivery: None,
        }));
        let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(300, 6_000)));
        let applied = run_loop(
            BalancerAlgorithm::Adaptive,
            transport,
            Arc::clone(&bounds),
            |values| {
                match values.len() {
                    1 if standby => bounds.standby(300, 6_000),
                    1 => bounds.set(BitrateBounds::new(300, 300)),
                    2 => bounds.set(BitrateBounds::new(300, 6_000)),
                    _ => {}
                }
                values.len() == 3
            },
        );
        assert_eq!(applied[1], 300);
        if standby {
            assert!(applied[2] >= 5_000);
        } else {
            assert_eq!(applied[2], 300);
        }
    }
}

#[test]
fn a_delayed_pacing_call_cannot_publish_an_old_ceiling_after_an_edit() {
    check_published_ceiling(false);
}

#[test]
fn standby_ticks_report_the_edited_ceiling_not_the_temporary_floor() {
    check_published_ceiling(true);
}

fn check_published_ceiling(standby: bool) {
    use crate::engine::{Engine, Session};
    use cerastream_ipc::messages::SetBitrateParams;

    gst::init().unwrap();
    let (pacing, paused) = std::sync::mpsc::sync_channel(0);
    let mut transport = SimulatedTransport::new(pressure());
    transport.pacing = Some(pacing);
    let transport: Arc<dyn Transport> = Arc::new(transport);
    let engine = Engine::new(Config::default(), cerastream_hal::HardwareKind::Generic);
    let mut session = Session::fake(transport.clone());
    if standby {
        session.enter_standby_bitrate_floor();
    }
    let bounds = session.bounds.clone();
    engine.inner.lock().session = Some(session);
    let bus = EventBus::new();
    let mut events = bus.subscribe();
    engine.set_bus(bus.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let stopping = stop.clone();
    let cfg = bitrate_config(&Config::default(), 500, 6_000, BalancerAlgorithm::Fixed);
    let runner = BalancerRunner::new(&cfg, None, 2_000, PAYLOAD_FULL as i32).unwrap();
    let handle = thread::spawn(move || {
        bitrate_loop(
            transport,
            |_| Ok(()),
            || None,
            runner,
            bounds,
            EgressHandles::for_session(2_000, 6_000_000),
            Some(bus),
            Instant::now(),
            stopping,
        );
    });

    // Hold each pacing call across an actual command. The periodic event
    // must describe the latest committed limit regardless of which tick fires.
    let mut limit = 6_000;
    let mut periodic = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while !periodic {
        assert!(Instant::now() < deadline, "no periodic bitrate update");
        let resume = paused.recv_timeout(Duration::from_secs(3)).unwrap();
        while let Ok(event) = events.try_recv() {
            match event.params {
                Event::SrtStats { .. } => {
                    let Event::Bitrate {
                        current_bitrate,
                        max_bitrate,
                        ..
                    } = events.try_recv().unwrap().params
                    else {
                        panic!("missing periodic bitrate event");
                    };
                    assert_eq!(max_bitrate, limit);
                    if standby {
                        assert_eq!(current_bitrate, 500);
                    }
                    periodic = true;
                }
                Event::Bitrate { max_bitrate, .. } => assert_eq!(max_bitrate, limit),
                _ => {}
            }
        }
        limit = if standby || limit == 6_000 {
            4_000
        } else {
            6_000
        };
        engine
            .set_bitrate_impl(&SetBitrateParams { max_bitrate: limit })
            .unwrap();
        stop.store(periodic, Ordering::Release);
        resume.send(()).unwrap();
    }
    handle.join().unwrap();
}

/// A link that carries `capacity_kbps`: above it the queue overflows past the
/// latency line, below it the path is quiet.
fn link_at(applied_kbps: u32, capacity_kbps: u32) -> TransportStats {
    if applied_kbps > capacity_kbps {
        TransportStats {
            rtt_ms: 700.0,
            send_buf_pkts: Some(2_000),
            send_rate_mbps: f64::from(capacity_kbps) / 1000.0,
            pkt_send_loss: Some(0),
            peer_feedback_packets: None,
            delivery: None,
        }
    } else {
        TransportStats {
            rtt_ms: 40.0,
            send_buf_pkts: Some(1),
            send_rate_mbps: f64::from(applied_kbps) / 1000.0,
            pkt_send_loss: Some(0),
            peer_feedback_packets: None,
            delivery: None,
        }
    }
}

/// Run a loop that sits near 3800 kbps on a 6000 kbps link under an 8000 kbps
/// ceiling, and enters and leaves standby on the schedule `standby_at(tick)`.
/// Returns the applied rates and whether each tick was in standby.
fn flapping_loop(
    algorithm: BalancerAlgorithm,
    ticks: usize,
    mut standby_at: impl FnMut(usize, &LiveBitrateBounds) -> Option<bool>,
) -> (Vec<u32>, Vec<bool>) {
    let transport = Arc::new(SimulatedTransport::new(link_at(3_800, 6_000)));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(300, 3_800)));
    let mut phases = vec![false];
    let mut in_standby = false;
    let applied = run_loop(
        algorithm,
        Arc::clone(&transport),
        Arc::clone(&bounds),
        |values| {
            let tick = values.len();
            *transport.stats.lock() = link_at(*values.last().unwrap(), 6_000);
            if tick == 1 {
                // Raise the ceiling past what the link carries; the controller
                // keeps its rate and only grows additively.
                bounds.set(BitrateBounds::new(300, 8_000));
            } else if let Some(enter) = standby_at(tick, &bounds) {
                in_standby = enter;
            }
            phases.push(in_standby);
            tick == ticks
        },
    );
    (applied, phases)
}

#[test]
fn standby_flap_does_not_sawtooth() {
    for algorithm in [BalancerAlgorithm::Adaptive, BalancerAlgorithm::Aimd] {
        // Five flaps: 5 ticks in standby, 25 ticks live.
        let (applied, phases) = flapping_loop(algorithm, 160, |tick, bounds| match tick % 30 {
            0 => {
                bounds.standby(300, 8_000);
                Some(true)
            }
            5 => {
                bounds.set(BitrateBounds::new(300, 8_000));
                Some(false)
            }
            _ => None,
        });
        let live_min = applied
            .iter()
            .zip(&phases)
            .filter(|(_, standby)| !**standby)
            .map(|(kbps, _)| *kbps)
            .min()
            .unwrap();
        assert!(
            live_min >= 3_000,
            "{algorithm:?}: live rate fell to {live_min} kbps: {:?}",
            changes(&applied)
        );
        assert!(phases.iter().filter(|s| **s).count() >= 20, "{algorithm:?}");
    }
}

/// Standby begins on the tick of an increase, so no stream has filled that target.
#[test]
fn standby_resumes_at_a_rate_the_stream_has_filled() {
    let mut raised = None;
    let mut sent_bits = 0.0;
    let mut since = Instant::now();
    let transport = Arc::new(SimulatedTransport::new(link_at(3_000, 6_000)));
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(300, 3_000)));
    let applied = run_loop(
        BalancerAlgorithm::Adaptive,
        Arc::clone(&transport),
        Arc::clone(&bounds),
        |values| {
            let tick = values.len();
            // The encoder follows the target of the last tick.
            let ms = since.elapsed().as_secs_f64() * 1_000.0;
            since = Instant::now();
            sent_bits += f64::from(values[tick.saturating_sub(2)]) * ms;
            let sent_pkts = (sent_bits / 8.0 / PAYLOAD_FULL as f64) as u64;
            *transport.stats.lock() = TransportStats {
                delivery: Some(DeliveryStats {
                    connection: 1,
                    sent_pkts,
                    acked_pkts: sent_pkts,
                    ..DeliveryStats::default()
                }),
                ..link_at(values[tick - 1], 6_000)
            };
            match raised {
                _ if tick == 1 => bounds.set(BitrateBounds::new(300, 8_000)),
                None if values[tick - 1] > values[tick - 2] => {
                    raised = Some(tick);
                    bounds.standby(300, 8_000);
                }
                Some(at) if tick == at + 5 => bounds.set(BitrateBounds::new(300, 8_000)),
                _ => {}
            }
            raised.is_some_and(|at| tick == at + 6) || tick == 500
        },
    );
    let at = raised.expect("an increase");
    assert_eq!(applied[at + 5], applied[at - 2], "{:?}", changes(&applied));
}

#[test]
fn edit_during_standby_keeps_the_seed() {
    for algorithm in [BalancerAlgorithm::Adaptive, BalancerAlgorithm::Aimd] {
        let (applied, phases) = flapping_loop(algorithm, 30, |tick, bounds| match tick {
            10 => {
                bounds.standby(300, 8_000);
                Some(true)
            }
            // The operator edits the ceiling while the box is in standby.
            13 => {
                bounds.standby(300, 7_000);
                Some(true)
            }
            16 => {
                bounds.set(BitrateBounds::new(300, 7_000));
                Some(false)
            }
            _ => None,
        });
        let before = applied[9];
        let exit = phases.iter().rposition(|standby| *standby).unwrap() + 1;
        assert!(phases[10..exit].iter().all(|standby| *standby));
        let resumed = applied[exit];
        assert!(
            (3_000..=before).contains(&resumed),
            "{algorithm:?}: resumed at {resumed}, was {before}: {:?}",
            changes(&applied)
        );
    }
}

#[test]
fn a_long_standby_restarts_fresh() {
    let since = Some(1_000);
    assert_eq!(
        standby_seed(Some(4_000_000), since, 61_000),
        Some(4_000_000)
    );
    assert_eq!(standby_seed(Some(4_000_000), since, 61_001), None);
    assert_eq!(standby_seed(None, since, 2_000), None);
    assert_eq!(standby_seed(Some(4_000_000), None, 2_000), None);
    // A clock that reads earlier than the entry stamp is not a long standby.
    assert_eq!(standby_seed(Some(4_000_000), since, 0), Some(4_000_000));
}

#[test]
fn standby_is_stamped_once_from_its_first_tick() {
    let mut since = None;
    note_standby_entry(&mut since, false, 1_000);
    assert_eq!(since, None);
    note_standby_entry(&mut since, true, 2_000);
    // A later tick, such as the first whose stats read succeeds, keeps it.
    note_standby_entry(&mut since, true, 40_000);
    assert_eq!(since, Some(2_000));
    assert_eq!(standby_seed(Some(4_000_000), since, 62_001), None);
}
