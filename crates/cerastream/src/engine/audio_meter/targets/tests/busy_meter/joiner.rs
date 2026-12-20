//! E3 r4: a subscriber that joins after a tick a Stop fenced is never told a state
//! the subscribers already present were not sent, on the idle host and on targets.

use std::sync::PoisonError;
use std::time::Instant;

use cerastream_core::sources::{DiscoveredDevice, PipeWireNodeIdentity};
use cerastream_ipc::messages::StreamState;

use super::tick::{a_then_b, arm_gate, gated, tick_at, GATED_TESTS};
use super::*;
use crate::engine::audio_meter::MeterCandidates;

const JOINED: &str =
    "a subscriber joining after a fenced tick is never told a state the others were not sent";
const QUIET: &str = "a tick a Stop fenced publishes nothing";
pub(super) const HOST_RMS: f64 = -18.0;
const CARD_ID: &str = "e3-card";

/// The single-preference host metering a registered card through `release`, its
/// level (`HOST_RMS`) published by one tick at `now`. Returns the card's pipeline,
/// whose bus takes the next reading.
pub(super) fn idle_card(engine: &Engine, release: Release, now: Instant) -> gst::Pipeline {
    card_host(engine, release, Some(HOST_RMS), now)
}

/// The same host on a card that opens and delivers nothing: its tick publishes nothing.
pub(super) fn silent_card(engine: &Engine, release: Release, now: Instant) {
    card_host(engine, release, None, now);
}

/// A silent host on a card PipeWire does not list, so PipeWire has no idle source.
pub(super) fn silent_alsa_card(engine: &Engine, release: Release, now: Instant) {
    let card = DiscoveredDevice::audio("E3 card", CARD_ID).with_alsa_card_id("e3card");
    install_card(engine, card, release, None, now);
}

fn card_host(
    engine: &Engine,
    release: Release,
    reading: Option<f64>,
    now: Instant,
) -> gst::Pipeline {
    let card = DiscoveredDevice::audio("E3 card", CARD_ID)
        .with_alsa_card_id("e3card")
        .with_pipewire_node(PipeWireNodeIdentity {
            node_name: Some("e3node".to_owned()),
            object_serial: Some("4242".to_owned()),
            alsa_card_id: Some("e3card".to_owned()),
            ..PipeWireNodeIdentity::default()
        });
    install_card(engine, card, release, reading, now)
}

fn install_card(
    engine: &Engine,
    card: DiscoveredDevice,
    release: Release,
    reading: Option<f64>,
    now: Instant,
) -> gst::Pipeline {
    {
        let mut registry = engine.device_registry_guard();
        registry.observe_added(card, now);
        let settled = now + registry.debounce();
        registry.flush(settled);
    }
    let backend = engine.audio_meter.lock().backend;
    let target = MeterCandidates::read(&engine.device_registry_guard())
        .of(backend)
        .remove(0);
    let sidecar = tone(&target.device, release);
    if let Some(rms) = reading {
        post_reading(&sidecar, rms);
    }
    let pipeline = sidecar.pipeline().clone();
    engine.audio_meter.lock().live = Some(Live {
        host: AudioMeterHost::new(sidecar, None),
        route: CaptureRoute::new(backend, &target),
        owning_since: None,
        node_answered: None,
        node_stopped: false,
    });
    tick_at(engine, now);
    pipeline
}

pub(super) fn remove_card(engine: &Engine, now: Instant) {
    let mut registry = engine.device_registry_guard();
    registry.observe_removed(CARD_ID, now);
    let settled = now + registry.debounce();
    registry.flush(settled);
}

/// Hold the next tick in its native work while a Stop projects, then let it finish.
fn fence_next_tick(engine: &Arc<Engine>, now: Instant) {
    let (entered, open) = arm_gate();
    let ticking = {
        let engine = Arc::clone(engine);
        std::thread::spawn(move || tick_at(&engine, now))
    };
    entered
        .recv_timeout(WAIT)
        .expect("the tick reaches its native work");
    engine
        .inner
        .try_lock_for(WAIT)
        .expect("`inner` is free while the tick does device work")
        .state = StreamState::Stopping;
    drop(open);
    ticking.join().expect("the fenced tick finishes");
}

/// Oracle 14: the single-preference host. Its card's level is on the wire; the card
/// is removed, and the tick that closes it is fenced by a Stop. A subscriber joining
/// then is told nothing the subscriber already present was not sent; once the fence
/// lifts, both get `no_device` from the same tick.
#[test]
fn a_subscriber_joining_after_a_fenced_host_tick_is_told_only_what_others_were_sent() {
    let _serial = GATED_TESTS.lock().unwrap_or_else(PoisonError::into_inner);
    gst::init().expect("GStreamer");
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    let now = Instant::now();
    idle_card(&engine, gated, now);
    rig.clients(|path| async move {
        let mut present = Peer::connect(&path, "the present subscriber connects").await;
        present
            .subscribe_audio("the present subscriber subscribes")
            .await;
        let level = present
            .line("the present subscriber is hydrated with the card's level")
            .await;
        assert_eq!(level["params"]["rms_db"], json!([HOST_RMS]), "{level}");
        remove_card(&engine, now);
        fence_next_tick(&engine, now);
        let mut joiner = Peer::connect(&path, "the joiner connects").await;
        joiner
            .subscribe_audio("the joiner subscribes after the fenced tick")
            .await;
        for line in joiner.before_reply("the joiner's hello is answered").await {
            let told = (&line["params"]["rms_db"], &line["params"]["reason"]);
            let sent = (&level["params"]["rms_db"], &level["params"]["reason"]);
            assert_eq!(told, sent, "{JOINED}: {line}");
        }
        let fenced = present
            .before_reply("the present subscriber's hello is answered")
            .await;
        assert!(fenced.is_empty(), "{QUIET}: {fenced:?}");
        engine.inner.lock().state = StreamState::Idle;
        tick_at(&engine, now);
        for (peer, who) in [(&mut present, "present"), (&mut joiner, "joiner")] {
            let removed = peer
                .line("the removed card reaches every subscriber from one tick")
                .await;
            assert_eq!(removed["params"]["reason"], "no_device", "{who}: {removed}");
        }
    });
}

/// Oracle 15: targets. A's reading is on the wire; the roster moves to B, and the tick
/// that releases A and reads B is fenced by a Stop. A subscriber joining then is told
/// nothing (A was replaced, B was never sent); once the fence lifts, both get B from
/// the same tick.
#[test]
fn a_subscriber_joining_after_a_fenced_targets_tick_is_told_only_what_others_were_sent() {
    let _serial = GATED_TESTS.lock().unwrap_or_else(PoisonError::into_inner);
    gst::init().expect("GStreamer");
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    let now = Instant::now();
    rig.clients(|path| async move {
        let mut present = Peer::connect(&path, "the present subscriber connects").await;
        present
            .subscribe_audio("the present subscriber subscribes")
            .await;
        a_then_b(&engine, now);
        let a = present
            .line("the present subscriber gets A's reading")
            .await;
        assert_eq!(reading(&a), (json!("mic"), json!(A_RMS)), "{a}");
        fence_next_tick(&engine, now);
        let mut joiner = Peer::connect(&path, "the joiner connects").await;
        joiner
            .subscribe_audio("the joiner subscribes after the fenced tick")
            .await;
        let told = joiner.before_reply("the joiner's hello is answered").await;
        assert!(told.is_empty(), "{JOINED}: {told:?}");
        let fenced = present
            .before_reply("the present subscriber's hello is answered")
            .await;
        assert!(fenced.is_empty(), "{QUIET}: {fenced:?}");
        engine.inner.lock().state = StreamState::Idle;
        tick_at(&engine, now);
        for (peer, who) in [(&mut present, "present"), (&mut joiner, "joiner")] {
            let b = peer.line("B reaches every subscriber from one tick").await;
            assert_eq!(reading(&b), (json!("mic"), json!(B_RMS)), "{who}: {b}");
        }
    });
}
