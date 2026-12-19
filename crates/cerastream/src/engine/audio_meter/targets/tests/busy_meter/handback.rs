//! E3 r5: a meter path that drains host observations without publishing them either
//! marks the snapshot owed or replaces them when the program hands the meter back, so a
//! subscriber is never told a state the subscribers already present were not sent.

use std::time::Instant;

use super::joiner::{idle_card, remove_card, HOST_RMS};
use super::real_stop::{legacy_session, stop};
use super::tick::tick_at;
use super::*;
use crate::engine::audio_meter::mode::MeterMode;

const TOLD: &str = "a subscriber is never told a meter state the subscribers present were not sent";
const LEARNS: &str = "a subscriber present at the handback learns the card was removed";
const SAME: &str = "the next tick sends every subscriber the same state";
const REACHES: &str = "the next tick sends both subscribers the meter's state";

/// What a meter line says, without its sequence number.
pub(super) fn state(line: &Value) -> (Value, Value) {
    (
        line["params"]["rms_db"].clone(),
        line["params"]["reason"].clone(),
    )
}

/// A release the device never acknowledges, so the card cannot be handed over.
pub(super) fn unacknowledged(_: &gst::Pipeline) -> mpsc::Receiver<Option<Instant>> {
    let (acknowledged, ack) = mpsc::channel();
    acknowledged.send(None).expect("release receiver");
    ack
}

/// A PipeWire program plays beside the idle host and has reported nothing yet. The
/// idle card is removed: an open tick parks the host, and the program's ownership of
/// the topic keeps its `no_device` private. Then `hand_back` returns the meter.
fn program_keeps_a_removal_private(hand_back: impl FnOnce(&Arc<Engine>) + Send + 'static) {
    gst::init().expect("GStreamer");
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    let now = Instant::now();
    assert_eq!(
        engine.audio_meter.lock().backend,
        AudioBackend::Pipewire,
        "the idle meter shares its card with the program"
    );
    idle_card(&engine, released, now);
    rig.clients(|path| async move {
        let mut present = Peer::connect(&path, "the present subscriber connects").await;
        present
            .subscribe_audio("the present subscriber subscribes")
            .await;
        let level = present
            .line("the present subscriber is hydrated with the card's level")
            .await;
        assert_eq!(level["params"]["rms_db"], json!([HOST_RMS]), "{level}");
        engine
            .audio_meter_begin_stream(&MeterMode::ProgramAudio, AudioBackend::Pipewire)
            .expect("a PipeWire program shares the card");
        engine.audio_meter_confirm_stream(true);
        remove_card(&engine, now);
        tick_at(&engine, Instant::now());
        let kept = present
            .before_reply("the tick while the program owns the topic")
            .await;
        assert!(kept.is_empty(), "the program owns the topic: {kept:?}");
        hand_back(&engine);
        let mut joiner = Peer::connect(&path, "the joiner connects").await;
        joiner
            .subscribe_audio("the joiner subscribes after the handback")
            .await;
        let told = joiner.before_reply("the joiner's hello is answered").await;
        let sent = present
            .before_reply("the present subscriber's hello is answered")
            .await;
        let shows = state(sent.last().unwrap_or(&level));
        let told: Vec<_> = told.iter().map(state).collect();
        assert_eq!(told, std::slice::from_ref(&shows), "{TOLD}");
        assert_eq!(shows.1, json!("no_device"), "{LEARNS}: {sent:?}");
    });
}

/// Oracle 17 (GPT r4 HIGH 2): the private removal, then a real untargeted Stop, run on
/// a thread with its own runtime as oracle 11 does, hands the meter back. No tick runs
/// during the Stop, so no fence owes anything.
#[test]
fn a_stop_hands_back_the_idle_state_a_program_that_never_reported_kept_private() {
    program_keeps_a_removal_private(|engine| {
        legacy_session(engine, false);
        let stopped = stop(engine).recv_timeout(WAIT).expect("the Stop finishes");
        assert!(stopped, "the Stop succeeds");
    });
}

/// Oracle 18: the same private removal when the program is reported gone with no
/// stopping step first. No production caller does that today (every release follows
/// `stream_stopping`); both handback sites follow the same rule.
#[test]
fn a_release_with_no_stopping_step_hands_back_the_idle_state_kept_private() {
    program_keeps_a_removal_private(|engine| engine.audio_meter_stream_released());
}

/// Oracle 19 (Opus r4 N2): the ALSA idle meter's card is on the wire when a START
/// cannot get it back, because its release is never acknowledged. The refused handoff
/// drained the host's markers and returns none of them. A subscriber joining after the
/// refusal is told only what the present one was sent, and the next tick sends both
/// the same state.
#[test]
fn a_refused_start_never_tells_a_new_subscriber_a_state_the_others_were_not_sent() {
    gst::init().expect("GStreamer");
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    let now = Instant::now();
    engine.audio_meter.lock().backend = AudioBackend::Alsa;
    idle_card(&engine, unacknowledged, now);
    rig.clients(|path| async move {
        let mut present = Peer::connect(&path, "the present subscriber connects").await;
        present
            .subscribe_audio("the present subscriber subscribes")
            .await;
        let level = present
            .line("the present subscriber is hydrated with the card's level")
            .await;
        assert_eq!(level["params"]["rms_db"], json!([HOST_RMS]), "{level}");
        let refused = engine.audio_meter_begin_stream(&MeterMode::ProgramAudio, AudioBackend::Alsa);
        assert_eq!(refused, Err("audio.device_busy"), "the START is refused");
        let mut joiner = Peer::connect(&path, "the joiner connects").await;
        joiner
            .subscribe_audio("the joiner subscribes after the refusal")
            .await;
        let told = joiner.before_reply("the joiner's hello is answered").await;
        let sent = present
            .before_reply("the present subscriber's hello is answered")
            .await;
        let shows = state(sent.last().unwrap_or(&level));
        for line in &told {
            assert_eq!(state(line), shows, "{TOLD}: {line}");
        }
        tick_at(&engine, Instant::now());
        let to_present = present
            .before_reply("the present subscriber after the tick")
            .await;
        let to_joiner = joiner.before_reply("the joiner after the tick").await;
        assert!(
            !to_present.is_empty() && !to_joiner.is_empty(),
            "{REACHES}: {to_present:?} / {to_joiner:?}"
        );
        assert_eq!(
            to_joiner.last().map(state),
            to_present.last().map(state),
            "{SAME}: {to_present:?} / {to_joiner:?}"
        );
    });
}
