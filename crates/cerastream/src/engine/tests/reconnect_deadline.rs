use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::engine::egress_signals::{SendBufferDetector, RTT_STALE_SAMPLES};
use crate::engine::transport::{EgressReconnectOutcome, ReconnectArm};
use cerastream_transport::reconnect::{ReconnectEpisode, ReconnectOutcome, ReconnectStep};
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};

#[test]
fn peer_loss_reports_keep_a_live_recovery_from_becoming_a_backlog_alarm() {
    // Given: the board trace's elevated, non-draining queue and frozen RTT.
    let mut detector = SendBufferDetector::default();
    let mut feedback = 14;
    // When: the peer keeps requesting retransmissions at 60 ms intervals.
    for tick in 0..60 {
        if tick % 3 == 0 {
            feedback += 1;
        }
        detector.observe_peer_feedback(Some(feedback));
        // Then: live feedback is not an unresponsive transport, even past 1 s.
        assert!(!detector.observe(450, 22.641), "false alarm at tick {tick}");
    }
}

#[test]
fn feedback_that_stops_does_not_hide_a_later_real_outage() {
    // Given: a live peer's last known feedback counter.
    let mut detector = SendBufferDetector::default();
    detector.observe_peer_feedback(Some(37));
    assert!(!detector.observe(450, 22.641));
    // When: feedback and RTT both stop changing while backlog stays elevated.
    let mut alarms = 0;
    for _ in 0..=RTT_STALE_SAMPLES {
        detector.observe_peer_feedback(Some(37));
        alarms += usize::from(detector.observe(450, 22.641));
    }
    // Then: the unchanged early-outage detector still fires exactly once.
    assert_eq!(alarms, 1);
}

#[test]
fn the_worker_consumes_peer_feedback_before_judging_a_stale_rtt() {
    // Given: the production worker and a deep queue with continuing peer feedback.
    gstreamer::init().expect("host GStreamer initialization");
    let h = super::Harness::new(true, None, None);
    h.link.set_snd_buf_pkts(450);
    h.link.feedback_active.store(true, Ordering::Relaxed);
    let handle = h.spawn_worker();
    // When: it processes more than two full stale-RTT windows.
    let observed = super::wait_until(std::time::Duration::from_secs(3), || {
        h.link.feedback_counter.load(Ordering::Relaxed) >= 25
    });
    let down = h.down.load(Ordering::Acquire);
    let joined = h.shutdown(handle);
    // Then: the engine neither pauses the live transport nor replaces its socket.
    assert!(observed, "worker stopped polling during live loss recovery");
    assert!(joined);
    assert!(!down);
    assert_eq!(h.link.stops(), 0);
    assert_eq!(h.link.starts(), 0);
}

#[test]
fn missing_or_reset_feedback_does_not_count_as_peer_progress() {
    for feedback in [None, Some(0)] {
        let mut detector = SendBufferDetector::default();
        detector.observe_peer_feedback(Some(37));
        assert!(!detector.observe(450, 22.641));
        let mut alarms = 0;
        for _ in 0..=RTT_STALE_SAMPLES {
            detector.observe_peer_feedback(feedback);
            alarms += usize::from(detector.observe(450, 22.641));
        }
        assert_eq!(alarms, 1);
    }
}

struct DeadlineTransport {
    snapshot: Mutex<Result<TransportStats, TransportError>>,
    reads: AtomicUsize,
    starts: AtomicUsize,
    stops: AtomicUsize,
}

impl Transport for DeadlineTransport {
    fn stats(&self) -> Result<TransportStats, TransportError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.snapshot.lock().unwrap().clone()
    }

    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn stop(&self) {
        self.stops.fetch_add(1, Ordering::SeqCst);
    }

    fn send(&self, _: &[u8]) -> Result<usize, TransportError> {
        panic!("the deadline decision must not probe by sending")
    }
}

fn check_deadline(snapshot: Result<TransportStats, TransportError>, recovered: bool) {
    // Given: an episode armed by the real detector, driven on a virtual clock.
    let spy = Arc::new(DeadlineTransport {
        snapshot: Mutex::new(snapshot),
        reads: AtomicUsize::new(0),
        starts: AtomicUsize::new(0),
        stops: AtomicUsize::new(0),
    });
    let transport: Arc<dyn Transport> = spy.clone();
    let cfg = TransportConfig::loopback(9000);
    let mut episode = ReconnectEpisode::default();
    let mut detector = SendBufferDetector::default();
    let mut alarm_depth = None;
    for _ in 0..=RTT_STALE_SAMPLES {
        if detector.observe(264, 5.0) {
            alarm_depth = Some(264);
            episode.begin();
        }
    }
    assert_eq!(alarm_depth, Some(264));
    // A peer that stays silent keeps the socket in place until the deadline.
    let at_deadline = std::mem::replace(
        &mut *spy.snapshot.lock().unwrap(),
        Ok(TransportStats {
            send_buf_pkts: Some(264),
            ..Default::default()
        }),
    );
    for now_ms in [0, 999] {
        assert_eq!(
            (ReconnectArm {
                transport: &transport,
                cfg: &cfg,
                episode: &mut episode
            })
            .poll(now_ms, &mut alarm_depth),
            None
        );
    }
    assert_eq!(spy.stops.load(Ordering::SeqCst), 0);
    let reads_before_deadline = spy.reads.load(Ordering::SeqCst);
    *spy.snapshot.lock().unwrap() = at_deadline;

    // When: the original 1000 ms deadline arrives, not one poll later.
    let outcome = ReconnectArm {
        transport: &transport,
        cfg: &cfg,
        episode: &mut episode,
    }
    .poll(1000, &mut alarm_depth);

    // Then: one fresh observation either retains the socket or replaces it now.
    let expected = if recovered {
        EgressReconnectOutcome::Recovered
    } else {
        EgressReconnectOutcome::Finished(ReconnectOutcome::Reconnected { attempts: 1 })
    };
    assert_eq!(outcome, Some(expected));
    assert_eq!(spy.reads.load(Ordering::SeqCst), reads_before_deadline + 1);
    assert_eq!(spy.stops.load(Ordering::SeqCst), usize::from(!recovered));
    assert_eq!(spy.starts.load(Ordering::SeqCst), usize::from(!recovered));
    assert_eq!(alarm_depth, None);
    assert!(!episode.is_active());
}

#[test]
fn connected_and_draining_at_deadline_retains_the_socket() {
    for depth in [0, 100, 263] {
        check_deadline(
            Ok(TransportStats {
                send_buf_pkts: Some(depth),
                ..Default::default()
            }),
            true,
        );
    }
}

#[test]
fn connected_but_stalled_or_unknown_at_deadline_replaces_the_socket() {
    for depth in [Some(264), Some(300), Some(-1), None] {
        check_deadline(
            Ok(TransportStats {
                send_buf_pkts: depth,
                ..Default::default()
            }),
            false,
        );
    }
}

#[test]
fn broken_or_unreadable_at_deadline_replaces_the_socket() {
    for error in [TransportError::NotConnected, TransportError::Stats(-1)] {
        check_deadline(Err(error), false);
    }
}

#[test]
fn send_failure_without_detector_evidence_still_replaces_the_socket() {
    // Given: a hard send failure, even if a later stats read would look empty.
    let spy = Arc::new(DeadlineTransport {
        snapshot: Mutex::new(Ok(TransportStats {
            send_buf_pkts: Some(0),
            ..Default::default()
        })),
        reads: AtomicUsize::new(0),
        starts: AtomicUsize::new(0),
        stops: AtomicUsize::new(0),
    });
    let transport: Arc<dyn Transport> = spy.clone();
    let cfg = TransportConfig::loopback(9000);
    let mut episode = ReconnectEpisode::default();
    episode.begin();
    assert_eq!(episode.poll(0), ReconnectStep::Wait);
    assert_eq!(
        (ReconnectArm {
            transport: &transport,
            cfg: &cfg,
            episode: &mut episode,
        })
        .poll(500, &mut None),
        None
    );

    // When: its unchanged retry deadline is due.
    let outcome = ReconnectArm {
        transport: &transport,
        cfg: &cfg,
        episode: &mut episode,
    }
    .poll(1000, &mut None);

    // Then: detector-only cancellation cannot suppress a hard-failure reconnect.
    assert_eq!(
        outcome,
        Some(EgressReconnectOutcome::Finished(
            ReconnectOutcome::Reconnected { attempts: 1 }
        ))
    );
    assert_eq!(spy.reads.load(Ordering::SeqCst), 0);
    assert_eq!(spy.stops.load(Ordering::SeqCst), 1);
    assert_eq!(spy.starts.load(Ordering::SeqCst), 1);
}

/// Drive one armed episode against a fixed observation, up to `until_ms`, and
/// return the first outcome with the time it came.
fn first_outcome(
    snapshot: Result<TransportStats, TransportError>,
    until_ms: u64,
) -> (Option<(u64, EgressReconnectOutcome)>, usize) {
    let spy = Arc::new(DeadlineTransport {
        snapshot: Mutex::new(snapshot),
        reads: AtomicUsize::new(0),
        starts: AtomicUsize::new(0),
        stops: AtomicUsize::new(0),
    });
    let transport: Arc<dyn Transport> = spy.clone();
    let cfg = TransportConfig::loopback(9000);
    let mut episode = ReconnectEpisode::default();
    episode.begin();
    let mut alarm_depth = Some(264);
    let outcome = (0..=until_ms).step_by(20).find_map(|now_ms| {
        ReconnectArm {
            transport: &transport,
            cfg: &cfg,
            episode: &mut episode,
        }
        .poll(now_ms, &mut alarm_depth)
        .map(|outcome| (now_ms, outcome))
    });
    (outcome, spy.stops.load(Ordering::SeqCst))
}

#[test]
fn a_peer_that_acknowledges_again_releases_the_egress_before_the_deadline() {
    // Given: a short stall. Nothing is queued while the egress is blocked, so a
    // backlog below the alarm depth means the peer is acknowledging again.
    for depth in [0, 263] {
        let (outcome, stops) = first_outcome(
            Ok(TransportStats {
                send_buf_pkts: Some(depth),
                ..Default::default()
            }),
            100,
        );
        // Then: the very next poll releases it, on the same socket.
        assert_eq!(outcome, Some((0, EgressReconnectOutcome::Recovered)));
        assert_eq!(stops, 0);
    }
}

#[test]
fn a_silent_unknown_or_broken_socket_still_waits_for_the_deadline() {
    let depth = |send_buf_pkts| {
        Ok(TransportStats {
            send_buf_pkts,
            ..Default::default()
        })
    };
    for snapshot in [
        depth(Some(264)),
        depth(Some(300)),
        depth(Some(-1)),
        depth(None),
        Err(TransportError::NotConnected),
    ] {
        assert_eq!(first_outcome(snapshot.clone(), 980), (None, 0));
        assert_eq!(
            first_outcome(snapshot, 1000),
            (
                Some((
                    1000,
                    EgressReconnectOutcome::Finished(ReconnectOutcome::Reconnected { attempts: 1 })
                )),
                1
            )
        );
    }
}

#[test]
fn the_worker_resumes_soon_after_a_short_stall_on_the_same_socket() {
    use std::time::{Duration, Instant};
    gstreamer::init().expect("host GStreamer initialization");
    let h = super::Harness::new(true, None, None);
    // Given: the production worker, blocked by the backlog alarm.
    h.link.set_snd_buf_pkts(264);
    let handle = h.spawn_worker();
    let alarmed = super::wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire));
    // When: the peer acknowledges the backlog and media is waiting.
    h.link.set_snd_buf_pkts(0);
    let released = Instant::now();
    h.ring.push(&super::ts_chunk(1), 0);
    let resumed = super::wait_until(Duration::from_secs(3), || h.link.sent_len() > 0);
    let held = released.elapsed();
    let joined = h.shutdown(handle);
    // Then: it sends again well before the 1 s reconnect deadline.
    assert!(alarmed && resumed && joined);
    assert!(held < Duration::from_millis(500), "held for {held:?}");
    assert_eq!(h.link.stops(), 0);
}

#[test]
fn a_later_waiting_poll_releases_the_egress_after_a_stall_and_a_failed_read() {
    // Given: one detector-armed episode whose first two polls prove nothing.
    let spy = Arc::new(DeadlineTransport {
        snapshot: Mutex::new(Ok(TransportStats {
            send_buf_pkts: Some(264),
            ..Default::default()
        })),
        reads: AtomicUsize::new(0),
        starts: AtomicUsize::new(0),
        stops: AtomicUsize::new(0),
    });
    let transport: Arc<dyn Transport> = spy.clone();
    let cfg = TransportConfig::loopback(9000);
    let mut episode = ReconnectEpisode::default();
    episode.begin();
    let mut alarm_depth = Some(264);
    let observations = [
        Ok(TransportStats {
            send_buf_pkts: Some(264),
            ..Default::default()
        }),
        Err(TransportError::Stats(-1)),
        Ok(TransportStats {
            send_buf_pkts: Some(263),
            ..Default::default()
        }),
    ];
    let mut outcomes = Vec::new();
    // When: the backlog stays put at 0 ms, the read fails at 20 ms and the peer
    // acknowledges one packet by 40 ms.
    for (now_ms, observation) in [0, 20, 40].into_iter().zip(observations) {
        *spy.snapshot.lock().unwrap() = observation;
        outcomes.push(
            ReconnectArm {
                transport: &transport,
                cfg: &cfg,
                episode: &mut episode,
            }
            .poll(now_ms, &mut alarm_depth),
        );
    }
    // Then: the 40 ms poll releases it, on the same socket, and nothing earlier does.
    assert_eq!(
        outcomes,
        [None, None, Some(EgressReconnectOutcome::Recovered)]
    );
    assert_eq!(spy.reads.load(Ordering::SeqCst), 3);
    assert_eq!(alarm_depth, None);
    assert!(!episode.is_active());
    assert_eq!(spy.stops.load(Ordering::SeqCst), 0);
    assert_eq!(spy.starts.load(Ordering::SeqCst), 0);
}
