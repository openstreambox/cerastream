//! Trait-object usability: the encoder side sees ONLY `dyn Transport`, so a
//! concrete transport can be swapped for a mock with NO change at the call site
//! (ADR-0001 — the appsink callback and the 20 ms loop are transport-blind).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cerastream_transport::{
    SrtTransport, Transport, TransportConfig, TransportError, TransportStats,
};

/// A fake transport recording sends and replaying canned stats — the test double
/// that stands in for `SrtTransport` behind the trait.
#[derive(Default)]
struct MockTransport {
    started: AtomicBool,
    sent: Mutex<Vec<Vec<u8>>>,
    canned: TransportStats,
}

impl MockTransport {
    fn with_stats(canned: TransportStats) -> Self {
        Self {
            canned,
            ..Self::default()
        }
    }
}

impl Transport for MockTransport {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        self.started.store(true, Ordering::Release);
        Ok(())
    }

    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        if !self.started.load(Ordering::Acquire) {
            return Err(TransportError::NotConnected);
        }
        self.sent.lock().unwrap().push(payload.to_vec());
        Ok(payload.len())
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        if !self.started.load(Ordering::Acquire) {
            return Err(TransportError::NotConnected);
        }
        Ok(self.canned.clone())
    }

    fn stop(&self) {
        self.started.store(false, Ordering::Release);
    }
}

/// The transport-blind consumer shaped like cerastream-core's wiring: it names no
/// concrete transport, only `&dyn Transport`. Swapping the implementation behind
/// it requires changing nothing here — that is the seam under test.
fn run_egress(
    tx: &dyn Transport,
    cfg: &TransportConfig,
    frame: &[u8],
) -> Result<(usize, TransportStats), TransportError> {
    tx.start(cfg)?;
    let n = tx.send(frame)?;
    let stats = tx.stats()?;
    tx.stop();
    Ok((n, stats))
}

#[test]
fn mock_drives_through_the_transport_seam() {
    let mock = MockTransport::with_stats(TransportStats {
        rtt_ms: 12.5,
        send_rate_mbps: 5.0,
        send_buf_pkts: Some(3),
        pkt_send_loss: Some(0),
        peer_feedback_packets: None,
        delivery: None,
    });
    let cfg = TransportConfig::loopback(9000);

    let (n, stats) = run_egress(&mock, &cfg, b"mpeg-ts-frame").unwrap();

    assert_eq!(n, b"mpeg-ts-frame".len());
    assert_eq!(stats.rtt_ms, 12.5);
    assert_eq!(stats.send_buf_pkts, Some(3));
    assert_eq!(mock.sent.lock().unwrap().len(), 1);
}

#[test]
fn srt_and_mock_are_interchangeable_trait_objects() {
    // The same call site accepts every concrete transport. Before `start`, each
    // reports `NotConnected` from `stats()` — uniform trait behavior independent
    // of the concrete type, so the core can swap them freely.
    let transports: Vec<Box<dyn Transport>> = vec![
        Box::new(SrtTransport::srt_direct().expect("reaper thread must spawn")),
        Box::new(SrtTransport::srtla_feed().expect("reaper thread must spawn")),
        Box::new(MockTransport::default()),
    ];

    for tx in &transports {
        assert!(matches!(tx.stats(), Err(TransportError::NotConnected)));
        assert!(matches!(tx.send(b"x"), Err(TransportError::NotConnected)));
        tx.stop(); // safe from any state
    }
}

#[test]
fn arc_dyn_transport_is_shared_by_send_and_stats_threads() {
    // Mirrors ADR-0001's wiring: one `Arc<dyn Transport>` shared by the appsink
    // send thread and the 20 ms stats thread, proving the seam is `Send + Sync`
    // and concurrently callable.
    let tx: Arc<dyn Transport> = Arc::new(MockTransport::with_stats(TransportStats::default()));
    let cfg = TransportConfig::loopback(9001);
    tx.start(&cfg).unwrap();

    let tx_send = Arc::clone(&tx);
    let sender = std::thread::spawn(move || {
        for _ in 0..1000 {
            tx_send.send(b"ts").unwrap();
        }
    });

    for _ in 0..1000 {
        let _ = tx.stats();
    }
    sender.join().unwrap();
    tx.stop();
}
