//! Stop slice one, stage A: end publication, the runner, failed launches and
//! transactions, through the real IPC server. Barriers order each schedule;
//! clocks only bound replies. Shared helpers live here; each child module holds
//! one family of proofs.

use std::sync::mpsc;

use cerastream_ipc::events::StopOutcome;
use gst::glib;
use gst::subclass::prelude::*;
use gstreamer as gst;
use tokio::sync::oneshot;

use super::*;
use crate::engine::runner::seams::Hold;
use crate::engine::stop_ledger::StopRecord;

#[path = "stop_slice1/close.rs"]
mod close;
#[path = "stop_slice1/custody.rs"]
mod custody;
#[path = "stop_slice1/ends.rs"]
mod ends;
#[path = "stop_slice1/eos.rs"]
mod eos;
#[path = "stop_slice1/paths.rs"]
mod paths;
#[path = "stop_slice1/scheduling.rs"]
mod scheduling;
#[path = "stop_slice1/status.rs"]
mod status;
#[path = "stop_slice1/transactions.rs"]
mod transactions;
#[path = "stop_slice1/watchdog.rs"]
mod watchdog;

const BOUND: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Counting {
    sent: Notify,
}

impl Transport for Counting {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        self.sent.notify_waiters();
        Ok(payload.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Ok(TransportStats::default())
    }
    fn stop(&self) {}
}

/// Every session this engine builds sends through its own counting transport.
fn counted(engine: &Engine) -> Arc<parking_lot::Mutex<Vec<Arc<Counting>>>> {
    let transports: Arc<parking_lot::Mutex<Vec<Arc<Counting>>>> = Arc::default();
    engine.set_test_session_factory(Arc::new({
        let transports = Arc::clone(&transports);
        move || {
            let transport = Arc::new(Counting::default());
            transports.lock().push(Arc::clone(&transport));
            Ok(Session::fake(transport))
        }
    }));
    transports
}

/// The live session hands one payload to `transport` within the bound.
async fn sends_through(engine: &Engine, transport: &Counting) {
    let sent = transport.sent.notified();
    engine
        .inner
        .lock()
        .session
        .as_ref()
        .expect("a live session")
        .egress
        .ring
        .push(&[0x47; 188], 0);
    timeout(BOUND, sent)
        .await
        .expect("the live stream stopped sending");
}

async fn reached(entered: mpsc::Receiver<()>) {
    tokio::task::spawn_blocking(move || entered.recv_timeout(BOUND))
        .await
        .unwrap()
        .expect("the runner did not reach its seam");
}

/// A runner seam's hold, and the test's ends of it: entered, then resume.
fn seam() -> (Hold, (mpsc::Receiver<()>, mpsc::Sender<()>)) {
    let (entered, reached) = mpsc::channel();
    let (resume, held) = mpsc::channel();
    ((entered, held), (reached, resume))
}

/// Park the next runner pass whose step-1 snapshot targets exactly `target`.
fn hold_after_snapshot(
    engine: &Engine,
    target: Option<&Value>,
) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let target = target.map(|id| serde_json::from_value(id.clone()).unwrap());
    let (hold, ends) = seam();
    *engine.runner.seams.after_snapshot.lock() = Some((target, hold));
    ends
}

/// Arm one async barrier seam: the next task that reaches it parks there.
fn barrier(
    slot: &parking_lot::Mutex<Option<crate::engine::lifecycle_jobs::TestBarrier>>,
) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (entered, at) = oneshot::channel();
    let (resume, held) = oneshot::channel();
    *slot.lock() = Some((entered, held));
    (at, resume)
}

/// Arm one runner seam: `slot` parks the next pass that reaches it.
fn arm(slot: &parking_lot::Mutex<Option<Hold>>) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (hold, ends) = seam();
    *slot.lock() = Some(hold);
    ends
}

/// Arm one recording seam: it sends what it saw and never parks.
fn record<T>(slot: &parking_lot::Mutex<Option<mpsc::Sender<T>>>) -> mpsc::Receiver<T> {
    let (sent, seen) = mpsc::channel();
    *slot.lock() = Some(sent);
    seen
}

/// An identity-less backend fence whose apply completes when `commit` fires.
fn install_fence(engine: &Engine) -> oneshot::Sender<()> {
    let (commit, committed) = oneshot::channel::<()>();
    let backend = engine.cfg.lock().audio.backend;
    let _receipt = engine.install_idle_audio_reload(backend, async move {
        let _ = committed.await;
    });
    commit
}

/// Resume a parked pass, then wait until the runner has gone idle.
async fn resume_until_idle(engine: &Engine, resume: mpsc::Sender<()>) {
    let idle = engine.runner.acked.notified();
    tokio::pin!(idle);
    idle.as_mut().enable();
    resume.send(()).unwrap();
    timeout(BOUND, idle)
        .await
        .expect("the runner went idle after the parked pass");
}

fn budget(engine: &Engine, teardown_ms: u64) {
    engine.set_change_deadlines(ChangeDeadlines {
        teardown_ms,
        ..ChangeDeadlines::PRODUCTION
    });
}

fn settlements(frames: &[Value], id: &Value) -> usize {
    frames
        .iter()
        .filter(|frame| frame["stop_settlement"]["attempt_id"] == *id)
        .count()
}

// ---- Shared fixtures for failed launches ----

mod refuses_null {
    use super::*;

    /// Signals when PLAYING begins and may fail it; may park in, and refuse, NULL.
    #[derive(Default)]
    pub struct Element {
        pub(super) prerolling: parking_lot::Mutex<Option<mpsc::Sender<()>>>,
        pub(super) fail_preroll: AtomicBool,
        pub(super) closing: parking_lot::Mutex<Option<Hold>>,
        pub(super) refuse: AtomicBool,
    }

    #[glib::object_subclass]
    impl ObjectSubclass for Element {
        const NAME: &'static str = "CerastreamTestSlice1RefusesNull";
        type Type = super::RefusesNull;
        type ParentType = gst::Element;
    }
    impl ObjectImpl for Element {}
    impl GstObjectImpl for Element {}
    impl ElementImpl for Element {
        fn change_state(
            &self,
            step: gst::StateChange,
        ) -> Result<gst::StateChangeSuccess, gst::StateChangeError> {
            if step == gst::StateChange::ReadyToPaused {
                let prerolling = self.prerolling.lock().take();
                if let Some(prerolling) = prerolling {
                    let _ = prerolling.send(());
                }
                if self.fail_preroll.load(Ordering::Acquire) {
                    return Err(gst::StateChangeError);
                }
            }
            if step == gst::StateChange::ReadyToNull {
                let closing = self.closing.lock().take();
                if let Some((entered, resume)) = closing {
                    tokio::task::block_in_place(|| {
                        let _ = entered.send(());
                        let _ = resume.recv_timeout(BOUND);
                    });
                }
                if self.refuse.load(Ordering::Acquire) {
                    return Err(gst::StateChangeError);
                }
            }
            self.parent_change_state(step)
        }
    }
}

glib::wrapper! {
    pub struct RefusesNull(ObjectSubclass<refuses_null::Element>)
        @extends gst::Element, gst::Object;
}

/// A built graph that refuses NULL until the test lets it go.
fn refusing(fail_preroll: bool) -> RefusesNull {
    let element = glib::Object::new::<RefusesNull>();
    element.imp().refuse.store(true, Ordering::Release);
    element
        .imp()
        .fail_preroll
        .store(fail_preroll, Ordering::Release);
    element
}

/// Every legacy build carries `element` on `transport`, shaped by `shape`.
fn refusing_factory(
    engine: &Engine,
    element: &RefusesNull,
    transport: Arc<dyn Transport>,
    shape: fn(&mut Session),
) {
    engine.set_test_session_factory(Arc::new({
        let element = element.clone();
        move || {
            let mut session = Session::fake(Arc::clone(&transport));
            session
                .pipeline
                .add(&element)
                .expect("add the refusing element");
            shape(&mut session);
            Ok(session)
        }
    }));
}

/// A legacy Start is running; returns its engine id once `ready` is reached.
async fn legacy_start_until(
    server: &Server,
    operator: &mut Peer,
    ready: mpsc::Receiver<()>,
) -> Value {
    operator
        .send("start", serde_json::to_value(race_start_params()).unwrap())
        .await;
    reached(ready).await;
    view(server).await["stream_id"].clone()
}

/// A targeted operator Stop for `id`, sent and seen accepted.
async fn stop_accepted(server: &Server, observer: &mut Peer, id: &Value) -> Peer {
    let mut stopper = Peer::connect(server).await;
    stopper
        .send("stop", json!({"attempt_id": id, "cause": "operator"}))
        .await;
    until(observer, |frame| frame["stop_cause"] == "operator").await;
    stopper
}

/// The failed legacy launch's graph stayed in verified custody: its failed NULL
/// quarantines the end, the Start failed and stays fenced.
async fn assert_custody(server: &Server, operator: &mut Peer, stopper: &mut Peer, id: &Value) {
    let stopped = stopper.next_with_timeout(BOUND).await;
    assert_eq!(stopped["result"]["outcome"], "quarantined", "{stopped}");
    let started = operator.next().await;
    assert!(started.get("error").is_some(), "{started}");
    assert_start_fenced(operator).await;
    assert_end(&view(server).await, id, "quarantined", "operator");
}
