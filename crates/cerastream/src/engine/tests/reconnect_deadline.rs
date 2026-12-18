use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::engine::egress_signals::{SendBufferDetector, RTT_STALE_SAMPLES};
use crate::engine::transport::{
    DetectorAlarm, EgressReconnectOutcome, ReconnectArm, DETECTOR_HOLD_CAP_MS,
};
use cerastream_transport::reconnect::{ReconnectEpisode, ReconnectOutcome, ReconnectStep};
use cerastream_transport::{
    ReconnectCancel, Transport, TransportConfig, TransportError, TransportStats,
};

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
    /// Whether a connect attempt fails with a retryable rejection.
    refuse_connect: AtomicBool,
    reads: AtomicUsize,
    starts: AtomicUsize,
    stops: AtomicUsize,
}

impl DeadlineTransport {
    fn new(snapshot: Result<TransportStats, TransportError>) -> Arc<Self> {
        Arc::new(Self {
            snapshot: Mutex::new(snapshot),
            refuse_connect: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            starts: AtomicUsize::new(0),
            stops: AtomicUsize::new(0),
        })
    }

    fn set(&self, snapshot: Result<TransportStats, TransportError>) {
        *self.snapshot.lock().unwrap() = snapshot;
    }
}

impl Transport for DeadlineTransport {
    fn stats(&self) -> Result<TransportStats, TransportError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.snapshot.lock().unwrap().clone()
    }

    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        if self.refuse_connect.load(Ordering::SeqCst) {
            // -1: no SRT rejection reason, so the episode retries.
            return Err(TransportError::Connect(-1));
        }
        Ok(())
    }

    fn stop(&self) {
        self.stops.fetch_add(1, Ordering::SeqCst);
    }

    fn send(&self, _: &[u8]) -> Result<usize, TransportError> {
        panic!("the deadline decision must not probe by sending")
    }
}

/// A connected socket's read with this backlog and peer ACK/NAK count.
fn connected(depth: Option<i32>, feedback: Option<u64>) -> Result<TransportStats, TransportError> {
    Ok(TransportStats {
        send_buf_pkts: depth,
        peer_feedback_packets: feedback,
        ..Default::default()
    })
}

/// Engine clock at the detector's alarm. Not zero, so a check that compared
/// the clock itself with the hold cap, rather than the time since the alarm,
/// would fail here.
const T0: u64 = 30_000;

/// The detector's alarm at `T0`: 264 packets queued, 37 peer reports so far.
const ALARM: DetectorAlarm = DetectorAlarm {
    at_ms: T0,
    depth: 264,
    feedback: Some(37),
    holding: false,
    probed: false,
};

fn poll(
    transport: &Arc<dyn Transport>,
    episode: &mut ReconnectEpisode,
    now_ms: u64,
    alarm: &mut Option<DetectorAlarm>,
) -> Option<EgressReconnectOutcome> {
    ReconnectArm {
        transport,
        cfg: &TransportConfig::loopback(9000),
        episode,
    }
    .poll(now_ms, alarm, &ReconnectCancel::default())
}

const REPLACED: EgressReconnectOutcome =
    EgressReconnectOutcome::Finished(ReconnectOutcome::Reconnected { attempts: 1 });

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AtDeadline {
    Retained,
    Held,
    Replaced,
}

fn check_deadline(snapshot: Result<TransportStats, TransportError>, expected: AtDeadline) {
    // Given: an episode armed by the real detector, driven on a virtual clock.
    let spy = DeadlineTransport::new(connected(Some(264), Some(37)));
    let transport: Arc<dyn Transport> = spy.clone();
    let mut episode = ReconnectEpisode::default();
    let mut detector = SendBufferDetector::default();
    let mut alarm = None;
    for _ in 0..=RTT_STALE_SAMPLES {
        if detector.observe(264, 5.0) {
            alarm = Some(ALARM);
            episode.begin();
        }
    }
    assert_eq!(alarm, Some(ALARM));
    // A peer that stays silent keeps the socket in place until the deadline.
    for now_ms in [T0, T0 + 999] {
        assert_eq!(poll(&transport, &mut episode, now_ms, &mut alarm), None);
    }
    assert_eq!(spy.stops.load(Ordering::SeqCst), 0);
    let reads_before_deadline = spy.reads.load(Ordering::SeqCst);
    spy.set(snapshot);

    // When: the original 1000 ms deadline arrives, not one poll later.
    let outcome = poll(&transport, &mut episode, T0 + 1000, &mut alarm);

    // Then: one fresh observation retains, holds or replaces the socket now.
    assert_eq!(spy.reads.load(Ordering::SeqCst), reads_before_deadline + 1);
    let replaced = usize::from(expected == AtDeadline::Replaced);
    assert_eq!(spy.stops.load(Ordering::SeqCst), replaced);
    assert_eq!(spy.starts.load(Ordering::SeqCst), replaced);
    match expected {
        AtDeadline::Retained => {
            assert_eq!(outcome, Some(EgressReconnectOutcome::Recovered));
            assert_eq!(alarm, None);
            assert!(!episode.is_active());
        }
        AtDeadline::Held => {
            assert_eq!(outcome, None);
            assert!(alarm.is_some_and(|alarm| alarm.holding));
            assert!(episode.is_active());
            assert_eq!(episode.attempt_count(), 1);
        }
        AtDeadline::Replaced => {
            assert_eq!(outcome, Some(REPLACED));
            assert_eq!(alarm, None);
            assert!(!episode.is_active());
        }
    }
}

#[test]
fn connected_and_draining_at_deadline_retains_the_socket() {
    for depth in [0, 100, 263] {
        check_deadline(connected(Some(depth), Some(37)), AtDeadline::Retained);
    }
}

#[test]
fn connected_and_answered_at_deadline_retains_the_socket() {
    check_deadline(connected(Some(264), Some(38)), AtDeadline::Retained);
}

#[test]
fn connected_but_silent_or_unknown_at_deadline_holds_the_socket() {
    for depth in [Some(264), Some(300), Some(-1), None] {
        for feedback in [Some(37), Some(0), None] {
            check_deadline(connected(depth, feedback), AtDeadline::Held);
        }
    }
}

#[test]
fn broken_or_unreadable_at_deadline_replaces_the_socket() {
    for error in [TransportError::NotConnected, TransportError::Stats(-1)] {
        check_deadline(Err(error), AtDeadline::Replaced);
    }
}

#[test]
fn send_failure_without_detector_evidence_still_replaces_the_socket() {
    // Given: a hard send failure, even if a later stats read would look empty
    // and the peer were still answering.
    let spy = DeadlineTransport::new(connected(Some(0), Some(1_000)));
    let transport: Arc<dyn Transport> = spy.clone();
    let mut episode = ReconnectEpisode::default();
    episode.begin();
    assert_eq!(episode.poll(0), ReconnectStep::Wait);
    assert_eq!(poll(&transport, &mut episode, 500, &mut None), None);

    // When: its unchanged retry deadline is due.
    let outcome = poll(&transport, &mut episode, 1000, &mut None);

    // Then: detector-only cancellation or hold cannot suppress a hard-failure
    // reconnect.
    assert_eq!(outcome, Some(REPLACED));
    assert_eq!(spy.reads.load(Ordering::SeqCst), 0);
    assert_eq!(spy.stops.load(Ordering::SeqCst), 1);
    assert_eq!(spy.starts.load(Ordering::SeqCst), 1);
}

#[test]
fn retirement_cancels_backoff_and_hold_without_touching_the_original_socket() {
    // Given: an episode whose next poll is a waiting one, a due one, or one that
    // is already being held past the deadline.
    for (due_ms, holding) in [(500, false), (1000, false), (2000, true)] {
        let spy = DeadlineTransport::new(connected(Some(0), Some(38)));
        let transport: Arc<dyn Transport> = spy.clone();
        let mut episode = ReconnectEpisode::default();
        episode.begin();
        assert_eq!(episode.poll(T0), ReconnectStep::Wait);
        if holding {
            assert_eq!(episode.poll(T0 + 1000), ReconnectStep::Attempt);
            episode.hold_due(T0 + 1000);
        }
        // When: Stop cancels the reconnect lane first.
        let cancel = ReconnectCancel::default();
        cancel.cancel();
        let outcome = ReconnectArm {
            transport: &transport,
            cfg: &TransportConfig::loopback(9000),
            episode: &mut episode,
        }
        .poll(
            T0 + due_ms,
            &mut Some(DetectorAlarm { holding, ..ALARM }),
            &cancel,
        );
        // Then: the episode ends there, even with a peer that answers again.
        assert_eq!(outcome, None);
        assert!(!episode.is_active());
        assert_eq!(spy.reads.load(Ordering::SeqCst), 0);
        assert_eq!(spy.stops.load(Ordering::SeqCst), 0);
        assert_eq!(spy.starts.load(Ordering::SeqCst), 0);
    }
}

/// What one detector-armed episode did, polled every 20 ms like the blocked
/// worker.
#[derive(Debug, PartialEq, Eq)]
struct Run {
    first: Option<(u64, EgressReconnectOutcome)>,
    stops: usize,
    starts: usize,
}

/// Drive one armed episode against the observation `script` gives for each
/// poll time, up to `until_ms` after the alarm, and return the first outcome
/// with its time since the alarm. An outcome must have closed the episode and
/// dropped the alarm; without one, both must still stand.
fn drive(script: impl Fn(u64) -> Result<TransportStats, TransportError>, until_ms: u64) -> Run {
    let spy = DeadlineTransport::new(script(0));
    let transport: Arc<dyn Transport> = spy.clone();
    let mut episode = ReconnectEpisode::default();
    episode.begin();
    let mut alarm = Some(ALARM);
    let first = (0..=until_ms).step_by(20).find_map(|since_ms| {
        spy.set(script(since_ms));
        poll(&transport, &mut episode, T0 + since_ms, &mut alarm).map(|outcome| (since_ms, outcome))
    });
    assert_eq!(alarm.is_none(), first.is_some(), "alarm after {first:?}");
    assert_eq!(
        episode.is_active(),
        first.is_none(),
        "episode after {first:?}"
    );
    Run {
        first,
        stops: spy.stops.load(Ordering::SeqCst),
        starts: spy.starts.load(Ordering::SeqCst),
    }
}

fn first_outcome(
    snapshot: Result<TransportStats, TransportError>,
    until_ms: u64,
) -> (Option<(u64, EgressReconnectOutcome)>, usize) {
    let run = drive(|_| snapshot.clone(), until_ms);
    (run.first, run.stops)
}

#[test]
fn a_peer_that_acknowledges_again_releases_the_egress_before_the_deadline() {
    // Given: a short stall. Nothing is queued while the egress is blocked, so a
    // backlog below the alarm depth, or a new ACK or NAK, means the peer is
    // answering again.
    for snapshot in [
        connected(Some(0), Some(37)),
        connected(Some(263), Some(37)),
        connected(Some(264), Some(38)),
        connected(None, Some(38)),
    ] {
        let (outcome, stops) = first_outcome(snapshot, 100);
        // Then: the very next poll releases it, on the same socket.
        assert_eq!(outcome, Some((0, EgressReconnectOutcome::Recovered)));
        assert_eq!(stops, 0);
    }
}

#[test]
fn a_silent_or_unknown_connected_socket_is_held_up_to_the_cap() {
    for snapshot in [
        connected(Some(264), Some(37)),
        connected(Some(300), Some(37)),
        connected(Some(-1), Some(37)),
        connected(None, None),
        // A counter below its baseline is a reset, not an answer.
        connected(Some(264), Some(0)),
    ] {
        // Past the 1 s deadline, the socket libsrt still calls connected stays.
        assert_eq!(
            first_outcome(snapshot.clone(), DETECTOR_HOLD_CAP_MS - 20),
            (None, 0)
        );
        // At the cap it is replaced, as the first attempt of the episode.
        assert_eq!(
            first_outcome(snapshot, DETECTOR_HOLD_CAP_MS),
            (Some((DETECTOR_HOLD_CAP_MS, REPLACED)), 1)
        );
    }
}

#[test]
fn a_broken_socket_still_waits_for_the_deadline_and_is_replaced_there() {
    for error in [TransportError::NotConnected, TransportError::Stats(-1)] {
        assert_eq!(first_outcome(Err(error.clone()), 980), (None, 0));
        assert_eq!(first_outcome(Err(error), 1000), (Some((1000, REPLACED)), 1));
    }
}

#[test]
fn a_cut_that_ends_after_the_deadline_keeps_the_socket() {
    // Given: a 2 s cut. The peer is silent past the 1 s deadline; libsrt keeps
    // the session, and the receiver repeats its last ACK once the line is back.
    let run = drive(
        |now_ms| {
            if now_ms < 2_000 {
                connected(Some(264), Some(37))
            } else {
                connected(Some(264), Some(38))
            }
        },
        DETECTOR_HOLD_CAP_MS,
    );
    // Then: the first answer releases the egress on the same socket.
    assert_eq!(
        run,
        Run {
            first: Some((2_000, EgressReconnectOutcome::Recovered)),
            stops: 0,
            starts: 0,
        }
    );
}

#[test]
fn a_held_socket_that_breaks_is_replaced_at_the_next_poll() {
    // Given: a held socket that libsrt or the receiver closes before the cap,
    // so bstats fails on it.
    let run = drive(
        |now_ms| {
            if now_ms < 2_300 {
                connected(Some(264), Some(37))
            } else {
                Err(TransportError::NotConnected)
            }
        },
        DETECTOR_HOLD_CAP_MS,
    );
    // Then: it is replaced at that poll, still as the episode's first attempt.
    assert_eq!(
        run,
        Run {
            first: Some((2_300, REPLACED)),
            stops: 1,
            starts: 1,
        }
    );
}

#[test]
fn a_backlog_that_falls_while_held_releases_the_socket() {
    // Given: a held socket past the 1 s deadline whose peer stays silent until
    // 2.4 s, then acknowledges part of the backlog without a new report.
    let run = drive(
        |since_ms| {
            if since_ms < 2_400 {
                connected(Some(264), Some(37))
            } else {
                connected(Some(120), Some(37))
            }
        },
        DETECTOR_HOLD_CAP_MS,
    );
    // Then: the smaller backlog releases it on the same socket.
    assert_eq!(
        run,
        Run {
            first: Some((2_400, EgressReconnectOutcome::Recovered)),
            stops: 0,
            starts: 0,
        }
    );
}

#[test]
fn a_replacement_that_fails_after_a_hold_resumes_the_backoff() {
    // Given: a socket held to the cap, and a relay that refuses the new
    // connection at the cap with a retryable reason.
    let spy = DeadlineTransport::new(connected(Some(264), Some(37)));
    spy.refuse_connect.store(true, Ordering::SeqCst);
    let transport: Arc<dyn Transport> = spy.clone();
    let mut episode = ReconnectEpisode::default();
    episode.begin();
    let mut alarm = Some(ALARM);
    let mut attempts_at = Vec::new();
    // When: the worker keeps polling every 20 ms for 6 s past the cap.
    for since_ms in (0..=DETECTOR_HOLD_CAP_MS + 6_000).step_by(20) {
        let starts = spy.starts.load(Ordering::SeqCst);
        assert_eq!(
            poll(&transport, &mut episode, T0 + since_ms, &mut alarm),
            None
        );
        if spy.starts.load(Ordering::SeqCst) > starts {
            attempts_at.push(since_ms);
        }
    }
    // Then: the failed attempt drops the alarm, the hold does not come back,
    // and the episode retries on its own backoff (2 s, then 4 s, from the
    // poll after each failure).
    assert_eq!(alarm, None);
    assert!(episode.is_active());
    assert_eq!(
        attempts_at,
        [DETECTOR_HOLD_CAP_MS, DETECTOR_HOLD_CAP_MS + 20 + 2_000,]
    );
    assert_eq!(episode.attempt_count(), 3);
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
fn the_worker_keeps_the_socket_through_a_cut_longer_than_the_deadline() {
    use std::time::Duration;
    gstreamer::init().expect("host GStreamer initialization");
    let h = super::Harness::new(true, None, None);
    // Given: the production worker, blocked by the backlog alarm of a cut: the
    // peer's ACK/NAK count stands still and the backlog cannot drain.
    h.link.feedback_active.store(true, Ordering::Relaxed);
    h.link.feedback_moving.store(false, Ordering::Relaxed);
    h.link.set_snd_buf_pkts(264);
    let handle = h.spawn_worker();
    let alarmed = super::wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire));
    // When: the cut outlasts the 1 s reconnect deadline.
    std::thread::sleep(Duration::from_millis(1_500));
    let replaced_during_cut = h.link.stops() + h.link.starts();
    let down_during_cut = h.down.load(Ordering::Acquire);
    // And: the line comes back and the receiver repeats its last ACK.
    h.link.feedback_moving.store(true, Ordering::Relaxed);
    h.ring.push(&super::ts_chunk(1), h.engine.now_ms());
    let resumed = super::wait_until(Duration::from_secs(3), || h.link.sent_len() > 0);
    let joined = h.shutdown(handle);
    // Then: the original socket carries the stream again; nothing replaced it.
    assert!(alarmed && down_during_cut && resumed && joined);
    assert_eq!(replaced_during_cut, 0);
    assert_eq!(h.link.stops(), 0);
    assert_eq!(h.link.starts(), 0);
}

#[test]
fn a_later_waiting_poll_releases_the_egress_after_a_stall_and_a_failed_read() {
    // Given: one detector-armed episode whose first two polls prove nothing.
    let spy = DeadlineTransport::new(connected(Some(264), Some(37)));
    let transport: Arc<dyn Transport> = spy.clone();
    let mut episode = ReconnectEpisode::default();
    episode.begin();
    let mut alarm = Some(ALARM);
    let observations = [
        connected(Some(264), Some(37)),
        Err(TransportError::Stats(-1)),
        connected(Some(263), Some(37)),
    ];
    let mut outcomes = Vec::new();
    // When: the backlog stays put at 0 ms, the read fails at 20 ms and the peer
    // acknowledges one packet by 40 ms.
    for (now_ms, observation) in [T0, T0 + 20, T0 + 40].into_iter().zip(observations) {
        spy.set(observation);
        outcomes.push(poll(&transport, &mut episode, now_ms, &mut alarm));
    }
    // Then: the 40 ms poll releases it, on the same socket, and nothing earlier does.
    assert_eq!(
        outcomes,
        [None, None, Some(EgressReconnectOutcome::Recovered)]
    );
    assert_eq!(spy.reads.load(Ordering::SeqCst), 3);
    assert_eq!(alarm, None);
    assert!(!episode.is_active());
    assert_eq!(spy.stops.load(Ordering::SeqCst), 0);
    assert_eq!(spy.starts.load(Ordering::SeqCst), 0);
}

#[test]
fn after_a_probe_only_the_peer_answering_releases_the_hold() {
    // Given: a held episode whose socket the worker has probed, so libsrt may
    // have dropped expired packets from the backlog on its own.
    let probed = DetectorAlarm {
        probed: true,
        ..ALARM
    };
    for (observation, expected) in [
        (connected(Some(100), Some(37)), None),
        (connected(Some(0), Some(37)), None),
        (
            connected(Some(100), Some(38)),
            Some(EgressReconnectOutcome::Recovered),
        ),
    ] {
        let spy = DeadlineTransport::new(observation);
        let transport: Arc<dyn Transport> = spy.clone();
        let mut episode = ReconnectEpisode::default();
        episode.begin();
        let mut alarm = Some(probed);
        // When: the backlog shrinks, with or without an answer from the peer.
        let outcome = poll(&transport, &mut episode, T0 + 20, &mut alarm);
        // Then: only the answer counts; a smaller backlog alone keeps the hold.
        assert_eq!(outcome, expected);
        assert_eq!(alarm.is_none(), expected.is_some());
        assert_eq!(spy.stops.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn a_probe_reveals_an_uplink_that_came_back_without_waiting_for_the_cap() {
    use std::time::{Duration, Instant};
    gstreamer::init().expect("host GStreamer initialization");
    let h = super::Harness::new(true, None, None);
    // Given: the production worker, blocked by the backlog alarm of a cut that
    // took only the uplink: the receiver hears nothing, so it reports nothing.
    h.link.feedback_active.store(true, Ordering::Relaxed);
    h.link.feedback_moving.store(false, Ordering::Relaxed);
    h.link.set_snd_buf_pkts(264);
    let handle = h.spawn_worker();
    let alarmed = super::wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire));
    // And: media keeps arriving through a cut that outlasts the 1 s deadline.
    let cut = Instant::now();
    let mut seed = 0u8;
    while cut.elapsed() < Duration::from_millis(1_500) {
        h.ring.push(&super::ts_chunk(seed), h.engine.now_ms());
        seed = seed.wrapping_add(1);
        std::thread::sleep(Duration::from_millis(50));
    }
    let probes = h.link.sent_len();
    let down_during_cut = h.down.load(Ordering::Acquire);
    let replaced_during_cut = h.link.stops() + h.link.starts();
    // When: the uplink comes back, so the next probe reaches the receiver.
    h.link.sends_answered.store(true, Ordering::Release);
    let back = Instant::now();
    let resumed = super::wait_until(Duration::from_secs(2), || !h.down.load(Ordering::Acquire));
    let held = back.elapsed();
    // An answering peer empties the send buffer, and the backlog follows.
    h.link.set_snd_buf_pkts(0);
    let pushed = usize::from(seed);
    let drained = super::wait_until(Duration::from_secs(1), || h.link.sent_len() >= pushed);
    let joined = h.shutdown(handle);
    // Then: the cut was probed a few times, never resumed or replaced, and the
    // first answered probe resumed the original socket long before the 3 s cap.
    assert!(alarmed && down_during_cut && resumed && drained && joined);
    assert!((3..=8).contains(&probes), "{probes} probes in a 1.5 s cut");
    assert_eq!(replaced_during_cut, 0);
    assert!(held < Duration::from_millis(600), "held for {held:?}");
    assert_eq!(h.link.stops(), 0);
    assert_eq!(h.link.starts(), 0);
}

#[test]
fn a_probe_is_sent_only_while_it_fits_the_send_buffer_bound() {
    use crate::engine::egress::HOLD_PROBE_MAX_SND_BUF_PKTS;
    use std::time::{Duration, Instant};
    gstreamer::init().expect("host GStreamer initialization");
    // One TS chunk is one SRT packet at the full payload size.
    for (depth, probed) in [
        (HOLD_PROBE_MAX_SND_BUF_PKTS - 1, true),
        (HOLD_PROBE_MAX_SND_BUF_PKTS, false),
    ] {
        let h = super::Harness::new(true, None, None);
        // Given: the production worker, held by the alarm of a silent cut whose
        // backlog stands at `depth` packets. On a real socket a send that does
        // not fit the buffer waits inside libsrt, before the hold cap.
        h.link.feedback_active.store(true, Ordering::Relaxed);
        h.link.feedback_moving.store(false, Ordering::Relaxed);
        h.link.set_snd_buf_pkts(depth);
        let handle = h.spawn_worker();
        let alarmed = super::wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire));
        // When: media keeps arriving through a cut that outlasts the 1 s deadline.
        let cut = Instant::now();
        let mut seed = 0u8;
        while cut.elapsed() < Duration::from_millis(1_500) {
            h.ring.push(&super::ts_chunk(seed), h.engine.now_ms());
            seed = seed.wrapping_add(1);
            std::thread::sleep(Duration::from_millis(50));
        }
        let probes = h.link.sent_len();
        let down_during_cut = h.down.load(Ordering::Acquire);
        let replaced_during_cut = h.link.stops() + h.link.starts();
        let joined = h.shutdown(handle);
        // Then: the hold runs either way, and it probes only while one more
        // packet keeps the backlog within the bound.
        assert!(alarmed && down_during_cut && joined);
        assert_eq!(replaced_during_cut, 0);
        assert_eq!(probes > 0, probed, "{probes} probes at depth {depth}");
    }
}

#[test]
fn a_held_socket_is_not_probed_when_a_disk_spool_is_configured() {
    use std::time::{Duration, Instant};
    gstreamer::init().expect("host GStreamer initialization");
    let dir = super::temp_dir("held-spool-unprobed");
    let spool = Arc::new(super::open_spool(dir.clone(), 1 << 20));
    let h = super::Harness::new(true, Some(Arc::clone(&spool)), None);
    // Given: the production worker with a disk spool, held by the alarm of a cut
    // that took only the uplink: the socket accepts sends, the peer is silent.
    h.link.feedback_active.store(true, Ordering::Relaxed);
    h.link.feedback_moving.store(false, Ordering::Relaxed);
    h.link.set_snd_buf_pkts(264);
    let handle = h.spawn_worker();
    let alarmed = super::wait_until(Duration::from_secs(3), || h.down.load(Ordering::Acquire));
    // When: twenty chunks arrive during the cut and their backlog ages past the
    // 2 s catch-up window, so the spool engages before the 3 s hold cap.
    for seed in 0..20u8 {
        h.ring.push(&super::ts_chunk(seed), h.engine.now_ms());
    }
    let aged = Instant::now();
    let engaged = super::wait_until(Duration::from_secs(3), || spool.is_engaged());
    let to_engage = aged.elapsed();
    let sent_before_engage = h.link.sent_len();
    // The worker reports the engagement before it moves the backlog to disk, and
    // shutdown closes the ring, so let the handoff finish first.
    let handed_off = super::wait_until(Duration::from_secs(1), || {
        h.ring.stats().backlog_chunks == 0
    });
    let replaced = h.link.stops() + h.link.starts();
    let joined = h.shutdown(handle);
    let mut spooled = 0;
    while spool.read_chunk().expect("read the test spool").is_some() {
        spooled += 1;
    }
    // Then: nothing went into the cut as a probe, so the spool holds every chunk
    // and a later replacement or drain can deliver all of them.
    assert!(
        alarmed && engaged && handed_off && joined,
        "engaged after {to_engage:?}"
    );
    assert_eq!(replaced, 0, "the cap must not have replaced the socket yet");
    assert_eq!(sent_before_engage, 0);
    assert_eq!(spooled, 20);
    std::fs::remove_dir_all(dir).expect("remove test spool");
}

/// The production worker, held by the backlog alarm of a cut that took only the
/// uplink: the socket accepts sends and the peer's ACK/NAK count stands still.
fn held_worker() -> (super::Harness, std::thread::JoinHandle<()>) {
    gstreamer::init().expect("host GStreamer initialization");
    let h = super::Harness::new(true, None, None);
    h.link.feedback_active.store(true, Ordering::Relaxed);
    h.link.feedback_moving.store(false, Ordering::Relaxed);
    h.link.set_snd_buf_pkts(264);
    let handle = h.spawn_worker();
    assert!(super::wait_until(std::time::Duration::from_secs(3), || h
        .down
        .load(Ordering::Acquire)));
    (h, handle)
}

#[test]
fn a_probe_the_socket_takes_in_part_leaves_the_rest_for_the_next_send() {
    use std::time::Duration;
    let (h, handle) = held_worker();
    // Given: a socket that takes only the first two TS packets of a probe.
    let first = 2 * super::TS_PACKET_LEN;
    *h.link.next_acceptance.lock() = Some(first);
    let chunk = super::ts_chunk(1);
    h.ring.push(&chunk, h.engine.now_ms());
    // When: the next probe offers the chunk again.
    let probed = super::wait_until(Duration::from_secs(2), || h.link.sent_len() >= 3);
    let sends = h.liveness.count();
    let down = h.down.load(Ordering::Acquire);
    let joined = h.shutdown(handle);
    // Then: it carries only the rest, behind a discontinuity marker, so no byte is
    // sent twice and none is skipped. Neither probe counts as delivery.
    assert!(probed && down && joined);
    let sent = h.link.sent();
    assert_eq!(sent.len(), 3, "part, marker, rest");
    assert_eq!(sent[0], chunk[..first]);
    assert_eq!(sent[1].len(), super::TS_PACKET_LEN);
    assert_ne!(sent[1][5] & super::TS_DISCONTINUITY_BIT, 0);
    assert_eq!(sent[2], chunk[first..]);
    assert_eq!(sends, 0);
}

#[test]
fn a_stop_that_closes_the_reconnect_lane_ends_the_probes() {
    use std::time::Duration;
    let (h, handle) = held_worker();
    for seed in 0..20 {
        h.ring.push(&super::ts_chunk(seed), h.engine.now_ms());
    }
    // Given: a held socket that is being probed.
    let probed = super::wait_until(Duration::from_secs(2), || h.link.sent_len() > 0);
    // When: Stop cancels the reconnect lane while the worker still runs.
    h.reconnect_cancel.cancel();
    // One probe may already be past its check.
    std::thread::sleep(Duration::from_millis(50));
    let at_cancel = h.link.sent_len();
    std::thread::sleep(Duration::from_millis(800));
    let after = h.link.sent_len();
    let joined = h.shutdown(handle);
    // Then: nothing more goes into a socket no poll will judge again.
    assert!(probed && joined);
    assert_eq!(after, at_cancel);
    assert_eq!(h.link.stops() + h.link.starts(), 0);
}
