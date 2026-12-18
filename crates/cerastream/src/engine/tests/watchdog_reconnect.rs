use super::*;
use crate::engine::reconnect_watchdog::RECONNECT_IO_PROGRESS_MS;
use crate::engine::transport::{DetectorAlarm, EgressReconnectOutcome, DETECTOR_HOLD_CAP_MS};
use crate::notify::{Notifier, State};
use crate::watchdog::{WatchdogSchedule, DEFAULT_PING_INTERVAL_MS};
use cerastream_transport::reconnect::ReconnectOutcome;

const CUT_MS: u64 = 22_577;
const DIAL_MS: u64 = 6_000;
const TICK_MS: u64 = 200;
const MANAGER_TIMEOUT_MS: u64 = 90_000;
const SRT_TIMEOUT: i32 = 16;
const SRT_UNAUTHORIZED: i32 = 1401;

#[derive(Default)]
pub(super) struct Manager {
    pub(super) clock: Arc<AtomicU64>,
    schedule: Mutex<WatchdogSchedule>,
    pub(super) received: Mutex<Vec<u64>>,
}

impl Notifier for Manager {
    fn notify(&self, state: State) -> std::io::Result<()> {
        assert_eq!(state, State::Watchdog);
        self.received.lock().push(self.now());
        Ok(())
    }
}

impl Manager {
    fn now(&self) -> u64 {
        self.clock.load(Ordering::Relaxed)
    }

    pub(super) fn tick(&self, engine: &Engine, now: u64) {
        self.clock.store(now, Ordering::Relaxed);
        let eligible = engine.watchdog_healthy_at(now);
        if self.schedule.lock().should_attempt(
            Duration::from_millis(now),
            Duration::from_millis(DEFAULT_PING_INTERVAL_MS),
            eligible,
        ) && eligible
        {
            self.notify(State::Watchdog).expect("record watchdog ping");
        }
    }
}

fn fail_send(h: &Harness, now: u64) {
    h.ring.push(&ts_chunk(7), now);
    h.link.set_up(false);
    assert_eq!(
        h.worker().send_ring_chunk(&ts_chunk(7)),
        EgressOutcome::Failed
    );
}

#[test]
fn watchdog_does_not_end_a_producing_stream_during_bounded_receiver_retries() {
    gst::init().expect("host GStreamer initialization");
    let mut h = Harness::new(true, None, None);
    let manager = Arc::new(Manager::default());
    let mut ctx = h.engine.egress_ctx();
    ctx.clock = Some(Arc::clone(&manager.clock));
    let worker = EgressWorker { ctx, ..h.worker() };
    let mut resume_pending = false;
    let payload = ts_chunk(7);
    h.link.connect_reason.store(SRT_TIMEOUT, Ordering::Relaxed);
    for now in (0..=22_400).step_by(200) {
        h.ring.push(&payload, now);
        manager.clock.store(now, Ordering::Relaxed);
        assert_eq!(worker.send_ring_chunk(&payload), EgressOutcome::Sent);
        worker.on_ring_sent(&mut resume_pending);
        manager.tick(&h.engine, now);
    }
    let accepted_before_cut = h.link.sent_len();
    fail_send(&h, CUT_MS);
    assert!(worker
        .ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || CUT_MS)
        .is_none());
    for now in (22_600..=90_200).step_by(200) {
        if now <= manager.now() {
            continue; // Already observed by the supervisor inside the fake dial.
        }
        h.ring.push(&payload, now);
        manager.clock.store(now, Ordering::Relaxed);
        let (engine, ring, during_dial) = (
            Arc::clone(&h.engine),
            Arc::clone(&h.ring),
            Arc::clone(&manager),
        );
        *h.link.on_start.lock() = Some(Box::new(move || {
            for offset in (TICK_MS..=DIAL_MS).step_by(200) {
                ring.push(&ts_chunk(7), now + offset);
                during_dial.tick(&engine, now + offset);
            }
        }));
        assert!(worker
            .ctx
            .reconnect_step(&h.reconnect_cancel, &mut None, || manager.now())
            .is_none());
        drop(h.link.on_start.lock().take());
        if manager.now() == now {
            manager.tick(&h.engine, now);
        }
    }
    assert_eq!(h.link.starts(), 5, "receiver was absent during five dials");
    assert_eq!(h.link.sent_len(), accepted_before_cut);
    assert!(
        h.drain_events().is_empty(),
        "no false resume or terminal event"
    );
    let mut watchdog_deadlines = manager.received.lock().clone();
    watchdog_deadlines.push(90_200);
    assert!(
        watchdog_deadlines
            .windows(2)
            .all(|p| p[1] - p[0] < MANAGER_TIMEOUT_MS),
        "the manager times out at 90 s without another notification"
    );
    assert_eq!(*manager.received.lock(), [0, 30_000, 60_000, 90_000]);

    h.link.set_up(true);
    let recovered_at = (90_400..=130_000)
        .step_by(200)
        .find(|&now| {
            h.ring.push(&payload, now);
            worker
                .ctx
                .reconnect_step(&h.reconnect_cancel, &mut None, || now)
                == Some(EgressReconnectOutcome::Finished(
                    ReconnectOutcome::Reconnected { attempts: 6 },
                ))
        })
        .expect("same session reconnects on the next scheduled attempt");
    assert!(h.engine.watchdog_healthy_at(recovered_at));
    assert_eq!(h.liveness.last_frame_ms(), 22_400);
    assert!(
        h.drain_events().is_empty(),
        "handshake is not resumed delivery"
    );

    manager.clock.store(recovered_at, Ordering::Relaxed);
    assert_eq!(worker.send_ring_chunk(&payload), EgressOutcome::Sent);
    resume_pending = true;
    worker.on_ring_sent(&mut resume_pending);
    assert_eq!(h.link.sent_len(), accepted_before_cut + 1);
    assert!(matches!(
        h.drain_events().as_slice(),
        [Event::Status {
            streaming: true,
            ..
        }]
    ));
}

#[test]
fn watchdog_withholds_when_production_stops_during_a_progressing_retry() {
    gst::init().expect("host GStreamer initialization");
    let h = Harness::new(true, None, None);
    let ctx = h.engine.egress_ctx();
    fail_send(&h, CUT_MS);
    assert!(ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || CUT_MS)
        .is_none());
    assert!(h.engine.watchdog_healthy_at(CUT_MS));
    assert!(ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || CUT_MS + 1_000)
        .is_none());
    assert!(ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || CUT_MS + 1_200)
        .is_none());
    assert!(!h.engine.watchdog_healthy_at(CUT_MS + 3_000));
    h.ring.push(&ts_chunk(9), CUT_MS + 3_000);
    assert!(h.engine.watchdog_healthy_at(CUT_MS + 3_000));
}

#[test]
fn watchdog_expires_a_stuck_attempt_even_while_the_program_keeps_producing() {
    gst::init().expect("host GStreamer initialization");
    let h = Harness::new(true, None, None);
    let ctx = h.engine.egress_ctx();
    fail_send(&h, CUT_MS);
    let later = CUT_MS + 1_000;
    assert!(ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || CUT_MS)
        .is_none());
    let (engine, ring) = (Arc::clone(&h.engine), Arc::clone(&h.ring));
    *h.link.on_start.lock() = Some(Box::new(move || {
        let expires = later + RECONNECT_IO_PROGRESS_MS;
        ring.push(&ts_chunk(5), expires - 1);
        assert!(engine.watchdog_healthy_at(expires - 1));
        ring.push(&ts_chunk(6), expires);
        assert!(!engine.watchdog_healthy_at(expires));
    }));
    assert!(ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || later)
        .is_none());
    assert_eq!(h.link.starts(), 1);
}

#[test]
fn stale_backoff_and_link_down_flag_do_not_keep_the_watchdog_eligible() {
    gst::init().expect("host GStreamer initialization");
    let h = Harness::new(true, None, None);
    let ctx = h.engine.egress_ctx();
    fail_send(&h, CUT_MS);
    h.down.store(true, Ordering::Release);
    assert!(ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || CUT_MS)
        .is_none());
    let stale_at = CUT_MS + 4_000;
    h.ring.push(&ts_chunk(9), stale_at);
    assert!(!h.engine.watchdog_healthy_at(stale_at));
    assert_eq!(h.link.starts(), 0);
}

#[test]
fn a_detector_hold_feeds_the_watchdog_up_to_its_cap_and_then_replaces_the_socket() {
    gst::init().expect("host GStreamer initialization");
    let h = Harness::new(true, None, None);
    let ctx = h.engine.egress_ctx();
    // Given: a producing session whose detector alarmed on a connected socket
    // that accepts sends while its peer stays silent.
    h.link.feedback_active.store(true, Ordering::Relaxed);
    h.link.feedback_moving.store(false, Ordering::Relaxed);
    h.link.set_snd_buf_pkts(264);
    h.reconnect_request.store(true, Ordering::Release);
    let mut alarm = Some(DetectorAlarm::new(CUT_MS, 264, Some(0)));
    // When: the episode is polled from the alarm to just before the hold cap.
    for now in (CUT_MS..CUT_MS + DETECTOR_HOLD_CAP_MS).step_by(20) {
        h.ring.push(&ts_chunk(7), now);
        assert_eq!(
            ctx.reconnect_step(&h.reconnect_cancel, &mut alarm, || now),
            None
        );
        assert!(h.engine.watchdog_healthy_at(now), "at {}", now - CUT_MS);
    }
    // Then: the socket is held, and the watchdog evidence is the fixed cap plus
    // one stall window, however often the hold was polled.
    assert!(alarm.is_some_and(|alarm| alarm.holding));
    assert_eq!(h.link.starts(), 0);
    let expires = CUT_MS + DETECTOR_HOLD_CAP_MS + DEFAULT_STALL_MS;
    h.ring.push(&ts_chunk(7), expires);
    assert!(h.engine.watchdog_healthy_at(expires - 1));
    assert!(!h.engine.watchdog_healthy_at(expires));
    // And: the poll at the cap replaces the socket as the first attempt.
    assert_eq!(
        ctx.reconnect_step(&h.reconnect_cancel, &mut alarm, || CUT_MS
            + DETECTOR_HOLD_CAP_MS),
        Some(EgressReconnectOutcome::Finished(
            ReconnectOutcome::Reconnected { attempts: 1 }
        ))
    );
    assert_eq!(alarm, None);
    assert_eq!(h.link.starts(), 1);
}

#[test]
fn a_waiting_poll_that_hears_the_peer_closes_the_session_episode() {
    gst::init().expect("host GStreamer initialization");
    let h = Harness::new(true, None, None);
    let ctx = h.engine.egress_ctx();
    h.link.set_snd_buf_pkts(264);
    h.reconnect_request.store(true, Ordering::Release);
    let mut alarm = Some(DetectorAlarm::new(CUT_MS, 264, None));
    h.ring.push(&ts_chunk(7), CUT_MS);
    assert_eq!(
        ctx.reconnect_step(&h.reconnect_cancel, &mut alarm, || CUT_MS),
        None
    );
    // When: the backlog falls on the next poll, long before the 1 s deadline.
    h.link.set_snd_buf_pkts(100);
    assert_eq!(
        ctx.reconnect_step(&h.reconnect_cancel, &mut alarm, || CUT_MS + 20),
        Some(EgressReconnectOutcome::Recovered)
    );
    // Then: the session's own episode is closed, so no later poll replaces the
    // socket, and keeping it buys only the finite first-send allowance.
    assert_eq!(alarm, None);
    assert_eq!(
        ctx.reconnect_step(&h.reconnect_cancel, &mut alarm, || CUT_MS + 2_000),
        None
    );
    assert_eq!(h.link.starts(), 0);
    let expires = CUT_MS + 20 + DEFAULT_STALL_MS;
    h.ring.push(&ts_chunk(7), expires);
    assert!(h.engine.watchdog_healthy_at(expires - 1));
    assert!(!h.engine.watchdog_healthy_at(expires));
}

#[test]
fn a_second_handshake_without_an_accepted_payload_cannot_renew_watchdog_eligibility() {
    gst::init().expect("host GStreamer initialization");
    let h = Harness::new(true, None, None);
    let ctx = h.engine.egress_ctx();
    for at in [CUT_MS, CUT_MS + 1_500] {
        fail_send(&h, at);
        assert!(ctx
            .reconnect_step(&h.reconnect_cancel, &mut None, || at)
            .is_none());
        h.link.set_up(true);
        assert!(matches!(
            ctx.reconnect_step(&h.reconnect_cancel, &mut None, || at + 1_000),
            Some(EgressReconnectOutcome::Finished(
                ReconnectOutcome::Reconnected { .. }
            ))
        ));
    }
    let expires = CUT_MS + 4_000;
    h.ring.push(&ts_chunk(8), expires - 1);
    assert!(h.engine.watchdog_healthy_at(expires - 1));
    assert!(!h.engine.watchdog_healthy_at(expires));
    assert_eq!(h.link.sent_len(), 0);
}

#[test]
fn permanent_rejection_and_a_spent_budget_end_watchdog_eligibility_and_retries() {
    gst::init().expect("host GStreamer initialization");
    for (reject, attempts) in [(SRT_UNAUTHORIZED, 1), (SRT_TIMEOUT, 10)] {
        let mut h = Harness::new(true, None, None);
        let ctx = h.engine.egress_ctx();
        h.link.connect_reason.store(reject, Ordering::Relaxed);
        fail_send(&h, CUT_MS);
        assert!(ctx
            .reconnect_step(&h.reconnect_cancel, &mut None, || CUT_MS)
            .is_none());
        let outcome = (CUT_MS + TICK_MS..=CUT_MS + 200_000)
            .step_by(200)
            .find_map(|now| {
                h.ring.push(&ts_chunk(1), now);
                assert!(h.engine.watchdog_healthy_at(now));
                ctx.reconnect_step(&h.reconnect_cancel, &mut None, || now)
                    .map(|outcome| (now, outcome))
            });
        let (ended, outcome) = outcome.expect("terminal reconnect outcome");
        let expected = if reject == SRT_UNAUTHORIZED {
            ReconnectOutcome::Permanent { reason: reject }
        } else {
            ReconnectOutcome::Exhausted { attempts: 10 }
        };
        assert_eq!(outcome, EgressReconnectOutcome::Finished(expected));
        assert!(!h.engine.watchdog_healthy_at(ended));
        h.reconnect_request.store(true, Ordering::Release);
        assert!(ctx
            .reconnect_step(&h.reconnect_cancel, &mut None, || ended + 200)
            .is_none());
        assert_eq!(h.link.starts(), attempts);
        assert!(matches!(
            h.drain_events().as_slice(),
            [Event::Error {
                code: ProcessErrorCode::SrtConnectionLost,
                ..
            }]
        ));
    }
}

#[test]
fn cancelling_a_dial_revokes_its_watchdog_allowance_before_it_returns() {
    gst::init().expect("host GStreamer initialization");
    let mut h = Harness::new(true, None, None);
    let ctx = h.engine.egress_ctx();
    fail_send(&h, CUT_MS);
    let due = CUT_MS + 1_000;
    let during_dial = due + DIAL_MS;
    assert!(ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || CUT_MS)
        .is_none());
    let (engine, ring, cancel) = (
        Arc::clone(&h.engine),
        Arc::clone(&h.ring),
        Arc::clone(&h.reconnect_cancel),
    );
    *h.link.on_start.lock() = Some(Box::new(move || {
        ring.push(&ts_chunk(7), during_dial);
        assert!(engine.watchdog_healthy_at(during_dial));
        cancel.cancel();
        assert!(!engine.watchdog_healthy_at(during_dial));
    }));
    assert!(ctx
        .reconnect_step(&h.reconnect_cancel, &mut None, || due)
        .is_none());
    assert!(!h.engine.watchdog_healthy_at(during_dial));
    assert!(
        h.drain_events().is_empty(),
        "cancellation is not terminal rejection"
    );
}
