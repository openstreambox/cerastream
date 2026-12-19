//! E3 r2: the meter tick does its device work without `inner` or the registry, and
//! what the meter coalesced reaches a subscriber that found it busy and survives a
//! Stop that fenced the tick. No run loop runs: each test calls the production tick
//! itself, on a plain thread where it must be held mid-work.

use std::sync::{Mutex as StdMutex, PoisonError};
use std::time::Instant;

use cerastream_ipc::messages::StreamState;

use super::*;

const OWED: &str = "the snapshot a fenced tick coalesced is owed to the next open tick";

/// The armed gate's (entered, open) ends. Process-wide, so its tests run one at a time.
static GATE: StdMutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>> = StdMutex::new(None);
pub(super) static GATED_TESTS: StdMutex<()> = StdMutex::new(());

/// A release that, once the gate is armed, reports it was entered and waits for
/// the gate to open: native device work the tick is held in. A failing test drops
/// its end of the gate, which lets the tick go.
pub(super) fn gated(pipeline: &gst::Pipeline) -> mpsc::Receiver<Option<Instant>> {
    let armed = GATE.lock().unwrap_or_else(PoisonError::into_inner).take();
    if let Some((entered, open)) = armed {
        let _ = entered.send(());
        let _ = open.recv_timeout(2 * WAIT);
    }
    released(pipeline)
}

/// Arm the gate for the next gated release; dropping the second end opens it.
pub(super) fn arm_gate() -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (entered, entering) = mpsc::channel();
    let (open, opening) = mpsc::channel();
    *GATE.lock().unwrap_or_else(PoisonError::into_inner) = Some((entered, opening));
    (entering, open)
}

pub(super) fn tick_at(engine: &Engine, now: Instant) {
    engine.advance_audio_meter(engine.streaming_levels.take(), now);
}

/// A publishes its reading, then the roster moves to B with B's reading queued: the
/// next tick releases A through the gate, then reads B.
pub(super) fn a_then_b(engine: &Engine, now: Instant) {
    engine.audio_meter.lock().set_targets(&[wire_target(A)]);
    open_capture(engine, A, A_RMS, gated);
    tick_at(engine, now);
    engine.audio_meter.lock().set_targets(&[wire_target(B)]);
    open_capture(engine, B, B_RMS, released);
}

/// Oracle 7: a steady unavailable state is published once. A subscriber that found
/// the meter busy got no hydration, and the next tick has nothing new to publish, so
/// only the owed snapshot gets the state to it, within that tick.
#[test]
fn a_subscriber_that_found_the_meter_busy_gets_the_steady_state_within_one_tick() {
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    engine.audio_meter.lock().set_targets(&[WireTarget {
        input_id: "net".into(),
        device: "embedded".into(),
        backend: Some(AudioBackendWire::Alsa),
    }]);
    engine.audio_meter_tick();
    rig.clients(|path| async move {
        let meter = hold(&engine, Lock::Meter);
        let mut late = Peer::connect(&path, "the late subscriber connects").await;
        late.subscribe_audio("a subscribe is answered while the meter is held")
            .await;
        let hello = late.hello().await;
        late.reply(
            hello,
            "with the meter held the subscriber gets no hydration",
        )
        .await;
        drop(meter);
        engine.audio_meter_tick();
        let state = late
            .line("the steady state a busy subscriber missed arrives within one tick")
            .await;
        assert_eq!(
            state["params"]["input_states"],
            json!([{"input_id": "net", "state": "unsupported"}]),
            "{state}"
        );
    });
}

/// Oracle 8: while the production tick is held in native device work (A's release),
/// it holds neither `inner` nor the registry: an untargeted Stop on a new client is
/// answered. The single-section tick held `inner` across that work.
#[test]
fn a_stop_and_a_new_client_are_served_while_the_tick_does_device_work() {
    let _serial = GATED_TESTS.lock().unwrap_or_else(PoisonError::into_inner);
    gst::init().expect("GStreamer");
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    a_then_b(&engine, Instant::now());
    let (entered, open) = arm_gate();
    let ticking = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || engine.audio_meter_tick())
    };
    entered
        .recv_timeout(WAIT)
        .expect("the tick reaches A's release");
    assert!(
        engine.device_registry.try_lock().is_ok(),
        "the tick's device work does not hold the registry"
    );
    rig.clients(|path| async move {
        let mut operator = Peer::connect(
            &path,
            "a new client is served while the tick does device work",
        )
        .await;
        let stop = operator.send("stop", Value::Null).await;
        let reply = operator
            .reply(
                stop,
                "an untargeted Stop is answered while the tick does device work",
            )
            .await;
        assert_eq!(reply["result"], json!({"state":"idle"}));
    });
    drop(open);
    ticking
        .join()
        .expect("the tick finishes once A is released");
}

/// Oracle 9: a Stop that lands while the tick does device work fences what that tick
/// coalesced. It is owed, and the next open tick publishes it: B's state does not
/// change again, so a tick that dropped it unowed would have lost B's reading.
#[test]
fn a_tick_a_stop_fenced_owes_what_it_coalesced_to_the_next_open_tick() {
    let _serial = GATED_TESTS.lock().unwrap_or_else(PoisonError::into_inner);
    gst::init().expect("GStreamer");
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    // One instant for every tick, so B's reading never ages into another state.
    let now = Instant::now();
    a_then_b(&engine, now);
    rig.clients(|path| async move {
        let mut subscriber = Peer::connect(&path, "the subscriber connects").await;
        subscriber
            .subscribe_audio("a subscribe after the retarget is answered")
            .await;
        let (entered, open) = arm_gate();
        let ticking = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || tick_at(&engine, now))
        };
        entered
            .recv_timeout(WAIT)
            .expect("the tick reaches A's release");
        engine
            .inner
            .try_lock_for(WAIT)
            .expect("`inner` is free while the tick does device work")
            .state = StreamState::Stopping;
        drop(open);
        ticking.join().expect("the fenced tick finishes");
        let hello = subscriber.hello().await;
        subscriber
            .reply(hello, "a tick a Stop fenced publishes nothing")
            .await;

        engine.inner.lock().state = StreamState::Idle;
        tick_at(&engine, now);
        let owed = subscriber.line(OWED).await;
        assert_eq!(reading(&owed), (json!("mic"), json!(B_RMS)), "{owed}");
    });
}
