use super::*;
use crate::engine::mic_routes::tests::{Fixture, FIRST, SECOND};
use parking_lot::Mutex;
use std::sync::atomic::AtomicBool;
use tokio::sync::{oneshot, Notify};

#[derive(Default)]
pub(super) struct Output(Notify);

impl Transport for Output {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }

    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        self.0.notify_one();
        Ok(payload.len())
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        Err(TransportError::NotConnected)
    }

    fn stop(&self) {}
}

pub(super) fn test_engine(fixture: &Fixture, backend: AudioBackend) -> (Engine, Arc<Output>) {
    gst::init().unwrap();
    let mut engine = fixture.routed_engine(backend);
    let output = Arc::new(Output::default());
    fixture.set_transport(&mut engine, output.clone());
    (engine, output)
}

pub(super) fn tone() -> gst::Element {
    gst::ElementFactory::make("audiotestsrc")
        .property("is-live", true)
        .build()
        .unwrap()
}

pub(super) async fn launch(peer: &mut Peer, audio: Value, proof: &str) -> Value {
    launch_proofs(peer, audio, &[proof]).await
}

async fn launch_proofs(peer: &mut Peer, audio: Value, proofs: &[&str]) -> Value {
    let id = peer.prepare().await;
    let mut args = start_with(&id);
    args["video_passthrough"] = json!("off");
    args["resolution"] = json!("852x480");
    args["framerate"] = json!(25);
    args["audio"] = audio;
    args["mic_route_proofs"] = json!(proofs);
    peer.call("start-verified", args).await
}

pub(super) fn started(value: &Value) {
    assert_eq!(value["result"]["state"], "streaming", "{value}");
}

#[tokio::test]
async fn serial_guarded_mix_spends_one_build_budget_on_four_distinct_legs() {
    let fixture = Fixture::new();
    let (engine, _) = test_engine(&fixture, AudioBackend::Pipewire);
    fixture.add_second_pipewire_card();
    // Use live native observation for the exact PCM aliases on both cards.
    engine.cfg.lock().audio.backend = AudioBackend::Alsa;
    engine.apply_audio_backend(AudioBackend::Alsa).unwrap();
    engine.change_deadlines.lock().build_ms = 2_000;
    let opens = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&opens);
    fixture.open_with(&engine, move |spec| {
        let source = tone();
        let mut opens = observed.lock();
        opens.push((
            spec.prop_value("target-object").unwrap().to_owned(),
            source.clone(),
        ));
        if opens.len() % 2 == 0 {
            source
                .static_pad("src")
                .unwrap()
                .add_probe(gst::PadProbeType::BUFFER, |_, _| {
                    // The latency is the input under test: each bridge delivers
                    // within its own timeout, but four such legs exceed the build.
                    std::thread::sleep(Duration::from_millis(750));
                    gst::PadProbeReturn::Remove
                });
        }
        Ok(source)
    });
    let engine = Arc::new(engine);
    let server = Server::new(engine.clone());
    let mut peer = Peer::connect(&server).await;
    let audio = json!({"codec":"opus","backend":"pipewire","inputs":[
        {"input_id":"source","device":"hw:4,0","tracks":[1]},
        {"input_id":"second","device":"hw:5,1","tracks":[2]},
        {"input_id":"third","device":"plughw:4,0","tracks":[1]},
        {"input_id":"fourth","device":"plughw:5,1","tracks":[2]}
    ]});
    let proofs = [FIRST, SECOND, FIRST, SECOND];
    let checked = peer
        .call(
            "check-mic-routes",
            json!({
                "audio":audio, "network":false,
                "operation":{"kind":"verify","expected":proofs}
            }),
        )
        .await;
    assert_eq!(
        checked["result"],
        json!({"status":"checked","proofs":proofs})
    );
    let start = std::time::Instant::now();
    let reply = launch_proofs(&mut peer, audio, &proofs).await;
    let elapsed = start.elapsed();
    if reply["result"]["state"] == "streaming" {
        stop(&mut peer).await;
    }
    assert_eq!(
        reply["error"]["data"]["code"], "cerastream.params.invalid",
        "{reply}"
    );
    assert_eq!(reply["error"]["message"], "invalid params: audio-device-unavailable: PipeWire capture device '77' is busy or unavailable", "{reply}");
    assert!(
        elapsed < Duration::from_millis(2_650),
        "wait escaped the build budget"
    );
    assert_eq!(
        opens
            .lock()
            .iter()
            .map(|(target, _)| target.as_str())
            .collect::<Vec<_>>(),
        ["77", "77", "78", "78", "77", "77"],
        "the fourth leg must not open"
    );
    engine
        .teardown_bounded(Duration::from_secs(3))
        .await
        .unwrap();
    assert!(opens
        .lock()
        .iter()
        .all(|(_, source)| source.current_state() == gst::State::Null));
    assert_eq!(engine.monitor_backend(), Some(AudioBackend::Alsa));
}

async fn stop(peer: &mut Peer) {
    let response = peer.call("stop", Value::Null).await;
    assert_eq!(response["result"]["state"], "idle", "{response}");
}

#[tokio::test]
async fn unchanged_pipewire_roster_keeps_serial_and_recycled_row_refuses_rebuild() {
    let fixture = Fixture::new();
    let (engine, _) = test_engine(&fixture, AudioBackend::Pipewire);
    let targets = Arc::new(Mutex::new(Vec::new()));
    let opened = Arc::clone(&targets);
    fixture.open_with(&engine, move |spec| {
        opened
            .lock()
            .push(spec.prop_value("target-object").unwrap().to_owned());
        Ok(tone())
    });
    let engine = Arc::new(engine);
    let server = Server::new(engine.clone());
    let mut peer = Peer::connect(&server).await;
    started(
        &launch(
            &mut peer,
            json!({"device":"hw:CARD=Mic4","codec":"opus"}),
            FIRST,
        )
        .await,
    );

    let (branch, actuator) = {
        let mut inner = engine.inner.lock();
        let session = inner.session.as_mut().unwrap();
        session.audio_stop.store(true, Ordering::Release);
        (
            session.audio.as_ref().unwrap().clone(),
            session.audio_thread.take().unwrap(),
        )
    };
    actuator.join().unwrap();

    let observe = || {
        branch
            .lock()
            .observed_healthy(&engine.device_registry_guard())
    };
    observe();
    branch.lock().rebuild().unwrap();
    assert_eq!(
        &*targets.lock(),
        &["77", "77"],
        "no rebuild on a name-only comparison"
    );

    branch.lock().end_capture_bridge();
    assert!(
        !observe(),
        "an exact, pinned source still needs error recovery"
    );
    branch.lock().rebuild().unwrap();
    assert_eq!(&*targets.lock(), &["77", "77", "77"]);

    fixture.repoint_pipewire_roster(&engine); // A is still in the synthetic daemon.
    let reply = peer
        .call(
            "check-mic-routes",
            json!({
                "audio":{"device":"hw:CARD=Mic4"},
                "network":false,
                "operation":{"kind":"verify","expected":[SECOND]}
            }),
        )
        .await;
    assert_eq!(
        reply["result"],
        json!({"status":"checked","proofs":[SECOND]})
    );
    assert!(!observe(), "the new roster row must not count as A");
    let error = branch.lock().rebuild().unwrap_err();
    assert_eq!(
        error.to_string(),
        "invalid params: mic-route-proof-unavailable"
    );
    assert_eq!(
        &*targets.lock(),
        &["77", "77", "77"],
        "B must never reach source creation"
    );
    stop(&mut peer).await;
}

#[tokio::test]
async fn verified_mix_rebind_after_silence_keeps_the_binding_and_refuses_recycled_attachment() {
    for backend in [AudioBackend::Alsa, AudioBackend::Pipewire] {
        let fixture = Fixture::new();
        let (engine, _) = test_engine(&fixture, backend);
        let targets = Arc::new(Mutex::new(Vec::new()));
        let opened = Arc::clone(&targets);
        let (property, exact) = match backend {
            AudioBackend::Alsa => ("device", "hw:4,0"),
            AudioBackend::Pipewire => ("target-object", "77"),
        };
        fixture.open_with(&engine, move |spec| {
            opened
                .lock()
                .push(spec.prop_value(property).unwrap().to_owned());
            Ok(tone())
        });
        let server = Server::new(Arc::new(engine));
        let mut owner = Peer::connect(&server).await;
        let audio = json!({"codec":"opus","inputs":[
            {"input_id":"source","device":"hw:CARD=Mic4","tracks":[1]}
        ]});
        started(&launch(&mut owner, audio, FIRST).await);
        drop(owner);
        let mut peer = Peer::connect(&server).await;
        for binding in ["silence", "hw:CARD=Mic4", "silence"] {
            let reply = peer
                .call(
                    "switch-audio",
                    json!({"input_id":"source","audio_input_id":binding}),
                )
                .await;
            assert_eq!(
                reply["result"]["bound_device"], binding,
                "{backend:?}: {reply}"
            );
        }
        assert_eq!(
            &*targets.lock(),
            &[exact; 4],
            "both verified probes and opens must be pinned"
        );
        fixture.next_usb_address(); // Same selector, proof and udev row; a different attachment.
        let reply = peer
            .call(
                "switch-audio",
                json!({"input_id":"source","audio_input_id":"hw:CARD=Mic4"}),
            )
            .await;
        assert_eq!(
            reply["error"]["message"], "invalid params: mic-route-proof-unavailable",
            "{backend:?}: {reply}"
        );
        assert_eq!(&*targets.lock(), &[exact; 4]);
        stop(&mut peer).await;
    }
}

#[tokio::test]
async fn change_config_rolls_back_with_confirmed_as_binding_not_unconfirmed_bs() {
    for recycled in [false, true] {
        let fixture = Fixture::new();
        let (engine, output) = test_engine(&fixture, AudioBackend::Alsa);
        let miss = Arc::new(AtomicBool::new(false));
        let fail_candidate = Arc::clone(&miss);
        let targets = Arc::new(Mutex::new(Vec::new()));
        let opened = Arc::clone(&targets);
        fixture.open_with(&engine, move |spec| {
            opened
                .lock()
                .push(spec.prop_value("device").unwrap().to_owned());
            if fail_candidate.swap(false, Ordering::AcqRel) {
                return Err(EngineError::Internal("fixture-config-candidate".into()));
            }
            Ok(tone())
        });
        let engine = Arc::new(engine);
        let server = Server::new(engine.clone());
        let mut peer = Peer::connect(&server).await;
        let audio = |device| json!({"device":device,"codec":"opus"});
        started(&launch(&mut peer, audio("hw:CARD=Mic4"), FIRST).await);
        timeout(Duration::from_secs(3), async {
            while engine.known_good_confirmed().is_none() {
                output.0.notified().await;
                engine.known_good_tick();
            }
        })
        .await
        .expect("A must satisfy the real outcome gate");
        let confirmed = engine.known_good.lock().confirmed_target().unwrap();
        stop(&mut peer).await;

        let (selection, target) = if recycled {
            fixture.recycle_first_card();
            ("hw:CARD=Mic4", "hw:4,0")
        } else {
            fixture.add_second_card(&engine);
            ("hw:CARD=Mic5", "hw:5,1")
        };
        started(&launch(&mut peer, audio(selection), SECOND).await);
        // Exercise rollback from an unproven graph to a prior graph of the
        // same stream. Seeding the confirmed receipt here preserves the exact
        // native binding assertions without treating an ended stream as proof.
        engine.known_good.lock().confirm(confirmed);
        miss.store(true, Ordering::Release);
        let reply = peer.call("change-config", json!({"framerate": 30})).await;
        assert_eq!(reply["result"]["phase"], "reverted", "{reply}");
        if recycled {
            assert_eq!(
                &*targets.lock(),
                &["hw:4,0"; 5],
                "B's still-valid binding must not reopen recycled A"
            );
            let sound = engine.inner.lock().session.as_ref().unwrap().audio.clone();
            assert_eq!(sound.unwrap().lock().active_id(), "silence");
        } else {
            assert_eq!(
                &*targets.lock(),
                &["hw:4,0", "hw:4,0", target, target, target, "hw:4,0", "hw:4,0"]
            );
        }
        stop(&mut peer).await;
    }
}

/// The microphone is out while a change runs: the rollback keeps the stream, in silence,
/// and the sound is back by itself once the microphone is.
#[tokio::test]
async fn a_microphone_that_was_out_during_a_change_is_heard_again() {
    let fixture = Fixture::new();
    let (engine, output) = test_engine(&fixture, AudioBackend::Alsa);
    let out = Arc::new(AtomicBool::new(false));
    let unplugged = Arc::clone(&out);
    fixture.open_with(&engine, move |_| {
        if unplugged.load(Ordering::Acquire) {
            return Err(EngineError::Internal("fixture-microphone-out".into()));
        }
        Ok(tone())
    });
    let engine = Arc::new(engine);
    let server = Server::new(engine.clone());
    let mut peer = Peer::connect(&server).await;
    let audio = json!({"device":"hw:CARD=Mic4","codec":"opus"});
    started(&launch(&mut peer, audio, FIRST).await);
    timeout(Duration::from_secs(3), async {
        while engine.known_good_confirmed().is_none() {
            output.0.notified().await;
            engine.known_good_tick();
        }
    })
    .await
    .expect("the stream proves itself");
    let heard = || {
        let sound = engine.inner.lock().session.as_ref().unwrap().audio.clone();
        let id = sound.unwrap().lock().active_id();
        id
    };
    assert_eq!(heard(), "hw:CARD=Mic4");

    out.store(true, Ordering::Release);
    let reply = peer.call("change-config", json!({"framerate": 30})).await;
    assert_eq!(reply["result"]["phase"], "reverted", "{reply}");
    assert_eq!(heard(), "silence");

    out.store(false, Ordering::Release);
    timeout(Duration::from_secs(20), async {
        while heard() != "hw:CARD=Mic4" {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the sound comes back");
    stop(&mut peer).await;
}

#[tokio::test]
async fn retained_backend_check_and_start_work_against_opposite_defaults() {
    for (retained, default, wire, factory) in [
        (
            AudioBackend::Alsa,
            AudioBackend::Pipewire,
            "alsa",
            "alsasrc",
        ),
        (
            AudioBackend::Pipewire,
            AudioBackend::Alsa,
            "pipewire",
            "pipewiresrc",
        ),
    ] {
        let fixture = Fixture::new();
        let (engine, _) = test_engine(&fixture, retained);
        engine.cfg.lock().audio.backend = default;
        engine.apply_audio_backend(default).unwrap();
        let factories = Arc::new(Mutex::new(Vec::new()));
        let opened = Arc::clone(&factories);
        fixture.open_with(&engine, move |spec| {
            opened.lock().push(spec.factory.clone());
            Ok(tone())
        });
        let engine = Arc::new(engine);
        let server = Server::new(engine.clone());
        let mut peer = Peer::connect(&server).await;
        let audio = json!({"device":"hw:CARD=Mic4","codec":"opus","backend":wire});
        let reply = peer
            .call(
                "check-mic-routes",
                json!({
                    "audio":audio,"network":false,"operation":{"kind":"verify","expected":[FIRST]}
                }),
            )
            .await;
        assert_eq!(
            reply["result"],
            json!({"status":"checked","proofs":[FIRST]}),
            "{retained:?}: {reply}"
        );
        assert!(factories.lock().is_empty(), "Check cannot open capture");
        assert_eq!(
            engine.monitor_backend(),
            Some(default),
            "Check cannot switch the monitor"
        );

        started(&launch(&mut peer, audio, FIRST).await);
        assert_eq!(&*factories.lock(), &[factory, factory]);
        assert_eq!(engine.monitor_backend(), Some(retained));
        assert_eq!(engine.cfg.lock().audio.backend, default);
        stop(&mut peer).await;
        assert_eq!(engine.monitor_backend(), Some(default));
    }
}

#[path = "verified_graph_release.rs"]
mod release;
