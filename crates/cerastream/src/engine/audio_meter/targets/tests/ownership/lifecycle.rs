use super::*;
use cerastream_core::preview::audio_lease::RELEASE_TIMEOUT;
use cerastream_ipc::events::MeterUnavailableReason;

const ALIAS: &str = "plughw:CARD=DJIPocket3,DEV=0";

#[test]
fn a_recycled_live_address_waits_for_release_in_either_roster_order() {
    for usb_first in [true, false] {
        let (mut rig, ack) = Rig::new();
        rig.meter.set_targets(&[target("mic", CARD)]);
        rig.tick(2);
        rig.assert_routes(&[(PW, OLD)]);

        rig.refresh_dji(NEW);
        rig.observe(node("audio1", "usbaudio", None, OLD));
        let mut roster = [target("usb", USB), target("mic", CARD)];
        let mut pending_states = [
            ("usb", MeterInputState::Busy),
            ("mic", MeterInputState::Busy),
        ];
        if !usb_first {
            roster.reverse();
            pending_states.reverse();
        }
        rig.meter.set_targets(&roster);
        let pending = rig.tick(2);
        assert!(rig.first_held.get(), "before positive release");
        rig.assert_routes(&[(PW, OLD)]);
        expect_states(&pending, &pending_states);
        assert!(inputs(last_targets_event(&pending)).is_empty());

        ack.send(true).expect("retiring owner retains the reply");
        let recovered = rig.tick(4);
        assert!(!rig.first_held.get(), "verified release was consumed");
        let routes = &rig.meter.factory.routes;
        assert_eq!(routes.len(), 3, "one replacement per endpoint: {routes:?}");
        assert!(routes[1..].contains(&(PW, NEW.to_owned())), "{routes:?}");
        assert!(routes[1..].contains(&(PW, OLD.to_owned())), "{routes:?}");
        assert_eq!(
            inputs(last_targets_event(&recovered)),
            roster.map(|target| target.input_id)
        );
    }
}

#[test]
fn an_open_that_succeeds_or_returns_ownership_fences_the_next_same_tick_claim() {
    for failed_open in [false, true] {
        let (mut rig, ack) = Rig::new();
        rig.observe(node("audio1", "usbaudio", None, OLD));
        rig.meter.factory.fail_first_open = failed_open;
        rig.meter.set_targets(&[
            target("mic", CARD),
            target("usb", USB),
            alsa_target("direct", OLD),
        ]);

        let pending = rig.tick(2);
        assert!(rig.first_held.get(), "first open owned its native address");
        rig.assert_routes(&[(PW, OLD), (AudioBackend::Alsa, OLD)]);
        expect_states(
            &pending,
            &[
                (
                    "mic",
                    if failed_open {
                        MeterInputState::Busy
                    } else {
                        MeterInputState::Level
                    },
                ),
                ("usb", MeterInputState::Busy),
                ("direct", MeterInputState::Level),
            ],
        );
        assert_eq!(
            inputs(last_targets_event(&pending)),
            if failed_open {
                vec!["direct"]
            } else {
                vec!["mic", "direct"]
            },
        );

        rig.meter
            .set_targets(&[target("usb", USB), alsa_target("direct", OLD)]);
        let pending = rig.tick(1);
        assert_eq!(inputs(last_targets_event(&pending)), ["direct"]);
        ack.send(true).expect("the first sidecar was retained");
        let recovered = rig.tick(3);
        rig.assert_routes(&[(PW, OLD), (AudioBackend::Alsa, OLD), (PW, OLD)]);
        assert_eq!(inputs(last_targets_event(&recovered)), ["usb", "direct"]);
    }
}

#[test]
fn a_parked_preference_releases_only_on_positive_ack_while_program_levels_continue() {
    for reply in [Some(true), Some(false), None] {
        let (mut rig, ack) = Rig::new();
        rig.tick(2);
        rig.meter
            .begin_stream(&MeterMode::Device(CARD.to_owned()), PW, rig.clock.now())
            .expect("PipeWire program shares with the preference");
        rig.meter.confirm_stream(true, rig.clock.now());
        rig.refresh_dji(NEW);
        rig.meter.set_targets(&[target("mic", CARD)]);
        rig.tick(2);
        let program = assert_program_level(&mut rig);

        rig.meter.factory.device_error.set(true);
        let parking = rig.tick(1);
        assert_eq!(
            (parking, rig.meter.snapshot()),
            (vec![], Some(program)),
            "idle parking must not publish or hydrate over the last program sample"
        );
        rig.tick(2);
        assert!(rig.first_held.get(), "parking and timeout are not release");
        rig.assert_routes(&[(PW, OLD)]);
        assert_program_level(&mut rig);

        if let Some(reply) = reply {
            ack.send(reply).expect("parked host still owns the reply");
        }
        drop(ack);
        rig.tick(4);
        if reply == Some(true) {
            assert!(
                !rig.first_held.get(),
                "consumed the delayed release while Playing"
            );
            rig.assert_routes(&[(PW, OLD), (PW, NEW)]);
        } else {
            assert!(rig.first_held.get(), "no verified release");
            rig.assert_routes(&[(PW, OLD)]);
        }
        assert_program_level(&mut rig);

        let now = rig.clock.now();
        let unavailable = Event::audio_level_unavailable(MeterUnavailableReason::NoDevice);
        assert_eq!(
            rig.meter.stream_stopping(now).as_slice(),
            std::slice::from_ref(&unavailable)
        );
        assert_eq!(rig.meter.snapshot(), Some(unavailable));
        rig.meter.stream_released(now);
        assert_eq!(
            rig.meter.snapshot(),
            None,
            "do not hydrate the ended program"
        );
        if reply == Some(true) {
            let idle = rig.tick(1);
            expect_states(&idle, &[("mic", MeterInputState::Level)]);
            assert_eq!(inputs(last_targets_event(&idle)), ["mic"]);
        }
    }
}

#[test]
fn a_shared_program_stall_reports_no_device_even_when_the_idle_sidecar_delivers() {
    let (mut rig, _ack) = Rig::new();
    rig.tick(2);
    rig.meter
        .begin_stream(&MeterMode::Device(CARD.to_owned()), PW, rig.clock.now())
        .expect("PipeWire program shares with the preference");
    rig.meter.confirm_stream(true, rig.clock.now());
    let program = assert_program_level(&mut rig);

    // A 200 ms tick from the sample through 1.8 s; the next tick is exactly 2 s.
    assert_eq!(rig.tick(10), []);
    assert_eq!(rig.meter.snapshot(), Some(program));
    let unavailable = Event::audio_level_unavailable(MeterUnavailableReason::NoDevice);
    assert_eq!(
        rig.tick(1).as_slice(),
        std::slice::from_ref(&unavailable),
        "program watchdog expiry"
    );
    assert_eq!(rig.meter.snapshot(), Some(unavailable));
    assert_program_level(&mut rig);
}

fn assert_program_level(rig: &mut Rig) -> Event {
    let expected = Event::audio_level(WireOwner::Streaming, None, &[-32.0], &[-19.0]);
    let events = rig.meter.note_streaming_level(
        AudioLevel::new(0, vec![-32.0], vec![-19.0]),
        rig.clock.now(),
    );
    assert_eq!(events.as_slice(), std::slice::from_ref(&expected));
    assert_eq!(rig.meter.snapshot().as_ref(), Some(&expected));
    expected
}

#[test]
fn release_backoff_follows_the_endpoint_across_address_changes_not_address_reuse() {
    // Each release is confirmed only after the bound a blocking close would have
    // waited: slow, not routine, so the streak counts.
    let overran = (RELEASE_TIMEOUT.as_millis() / TICK.as_millis()) as u32 + 1;
    let (mut rig, first_ack) = Rig::new();
    let mut first_ack = Some(first_ack);
    for _ in 0..3 {
        let ack = first_ack.take().unwrap_or_else(|| {
            let (tx, rx) = channel();
            rig.meter.factory.first_release = Some((rx, Rc::clone(&rig.first_held)));
            tx
        });
        rig.meter.set_targets(&[target("mic", CARD)]);
        rig.tick(2);
        assert!(rig.first_held.get(), "DJI opened before retirement");
        rig.meter
            .set_targets(&[target("unused", "hw:CARD=not-present")]);
        rig.tick(1 + overran);
        assert!(
            rig.first_held.get(),
            "retirement did not verify release yet"
        );
        ack.send(true).expect("retired owner retains the reply");
        rig.tick(1);
        assert!(!rig.first_held.get(), "consumed a positive release");
    }
    rig.assert_routes(&[(PW, OLD), (PW, OLD), (PW, OLD)]);

    rig.refresh_dji(NEW);
    rig.observe(node("audio1", "usbaudio", None, OLD));
    rig.meter.set_targets(&[
        target("usb", USB),
        target("rekeyed", ALIAS),
        alsa_target("direct", CARD),
    ]);
    let events = rig.tick(2);
    assert_eq!(
        inputs(last_targets_event(&events)),
        ["usb", "direct"],
        "only the same stable endpoint and backend inherit release backoff",
    );
    expect_states(
        &events,
        &[
            ("usb", MeterInputState::Level),
            ("rekeyed", MeterInputState::Busy),
            ("direct", MeterInputState::Level),
        ],
    );
    rig.assert_routes(&[
        (PW, OLD),
        (PW, OLD),
        (PW, OLD),
        (PW, OLD),
        (AudioBackend::Alsa, CARD),
    ]);
}

#[test]
fn equivalent_target_rekey_keeps_the_open_capture_and_replaces_the_reported_id() {
    let (mut rig, _ack) = Rig::new();
    rig.meter.set_targets(&[target("mic", CARD)]);
    rig.tick(2);

    rig.meter.set_targets(&[target("rekeyed", ALIAS)]);
    let events = rig.tick(2);
    rig.assert_routes(&[(PW, OLD)]);
    assert!(rig.first_held.get());
    assert_eq!(inputs(last_targets_event(&events)), ["rekeyed"]);
}
