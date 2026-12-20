//! What the supervision loop reports while a Stop releases its stream.

use super::eos::{install_playing, GatedPipeline};
use super::*;
use crate::engine::change_policy::ChangeDeadlines;
use crate::notify::{Notifier, State};
use crate::run::{pet_watchdog, WatchdogTick};
use crate::watchdog::{Tick, WatchdogSchedule, WithholdReason};

const CADENCE: Duration = Duration::from_secs(30);
const PING: Option<Tick> = Some(Tick::Ping);
const NOT_ADVANCING: Option<Tick> = Some(Tick::Withhold(WithholdReason::FramesNotAdvancing));

#[derive(Default)]
struct Pings(parking_lot::Mutex<usize>);

impl Notifier for Pings {
    fn notify(&self, state: State) -> std::io::Result<()> {
        assert_eq!(state, State::Watchdog);
        *self.0.lock() += 1;
        Ok(())
    }
}

/// The run loop's watchdog over one engine, on a clock the test moves. The
/// engine's own clock stays real.
struct Supervision {
    engine: Arc<Engine>,
    server: Server,
    pipeline: GatedPipeline,
    id: Value,
    pings: Pings,
    schedule: WatchdogSchedule,
}

impl Supervision {
    /// A playing stream that the first tick finds healthy.
    async fn streaming() -> Self {
        let (engine, _, server) = setup();
        let pipeline: GatedPipeline = glib::Object::new();
        let (id, _eos) = install_playing(&engine, pipeline.upcast_ref(), false).await;
        let mut this = Self {
            engine,
            server,
            pipeline,
            id,
            pings: Pings::default(),
            schedule: WatchdogSchedule::new(),
        };
        assert_eq!(this.tick(Duration::ZERO), PING);
        this
    }

    fn tick(&mut self, elapsed: Duration) -> Option<Tick> {
        self.engine.session_retirement_tick();
        let sent = *self.pings.0.lock();
        let attempt = pet_watchdog(
            &self.engine,
            &self.pings,
            &mut self.schedule,
            WatchdogTick {
                elapsed,
                interval: CADENCE,
                stalled: false,
            },
        );
        let sent = *self.pings.0.lock() - sent;
        assert_eq!(sent, usize::from(attempt == PING), "{attempt:?}");
        attempt
    }

    /// A Stop whose native EOS send stays held until the sender is dropped. The
    /// receiver takes the send's result.
    async fn stop(&self) -> (mpsc::Sender<()>, mpsc::Receiver<bool>) {
        let (gate, (entered, release)) = seam();
        let (returned, done) = mpsc::channel();
        *self.pipeline.imp().send.lock() = Some((gate, returned));
        let mut peer = Peer::connect(&self.server).await;
        peer.send("stop", json!({"attempt_id": self.id, "cause": "operator"}))
            .await;
        reached(entered).await;
        assert!(
            self.engine.inner.lock().retiring.is_some(),
            "the Stop is releasing its stream"
        );
        (release, done)
    }

    /// Tick at `elapsed` until something is attempted.
    async fn next_attempt(&mut self, elapsed: Duration) -> Option<Tick> {
        timeout(BOUND, async {
            loop {
                if let Some(attempt) = self.tick(elapsed) {
                    break attempt;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .ok()
    }

    async fn stalled(&self) {
        timeout(2 * BOUND, async {
            while self.engine.watchdog_healthy() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the stream never counted as stalled");
    }
}

impl Drop for Supervision {
    fn drop(&mut self) {
        let _state = self.pipeline.set_state(gst::State::Null);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_in_progress_is_not_reported_as_a_stalled_stream() {
    let mut run = Supervision::streaming().await;
    let (release, _done) = run.stop().await;
    for elapsed in [CADENCE, CADENCE + CADENCE / 2, 2 * CADENCE] {
        assert_eq!(run.tick(elapsed), None, "judged at {elapsed:?}");
    }
    drop(release);
    assert_eq!(run.next_attempt(2 * CADENCE).await, PING);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_tick_after_a_stop_still_notifies_ahead_of_the_cadence() {
    let mut run = Supervision::streaming().await;
    let (release, _done) = run.stop().await;
    assert_eq!(run.tick(CADENCE / 4), None);
    drop(release);
    assert_eq!(run.next_attempt(CADENCE / 2).await, PING);
    assert_eq!(run.tick(CADENCE), None, "the cadence restarts at the ping");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_that_stalled_before_its_stop_is_still_reported() {
    let mut run = Supervision::streaming().await;
    run.stalled().await;
    assert_eq!(run.tick(CADENCE / 2), None, "the cadence is not due");
    let (release, _done) = run.stop().await;
    assert_eq!(run.tick(CADENCE), NOT_ADVANCING);
    assert_eq!(run.tick(CADENCE + CADENCE / 2), None);
    assert_eq!(run.tick(2 * CADENCE), NOT_ADVANCING);
    drop(release);
    assert_eq!(run.next_attempt(2 * CADENCE).await, PING);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_past_its_own_budget_is_reported() {
    let mut run = Supervision::streaming().await;
    run.engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms: 1_000,
        ..ChangeDeadlines::PRODUCTION
    });
    let (release, _done) = run.stop().await;
    assert_eq!(run.tick(CADENCE), None, "the Stop is within its budget");
    assert_eq!(run.next_attempt(CADENCE).await, NOT_ADVANCING);
    assert!(
        !run.engine.retirement_failed(),
        "reported before the quarantine"
    );
    assert_eq!(run.tick(CADENCE + CADENCE / 2), None);
    assert_eq!(run.tick(2 * CADENCE), NOT_ADVANCING);
    drop(release);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quarantined_stop_is_reported_at_once() {
    let mut run = Supervision::streaming().await;
    *run.engine.runner.seams.retirement_limit.lock() = Some(Duration::from_secs(1));
    let (release, _done) = run.stop().await;
    assert_eq!(run.tick(CADENCE), None, "the Stop is within its budget");
    assert_eq!(run.next_attempt(CADENCE).await, NOT_ADVANCING);
    assert!(run.engine.retirement_failed());
    assert_eq!(run.tick(2 * CADENCE), NOT_ADVANCING);
    drop(release);
}
