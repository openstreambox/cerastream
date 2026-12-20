//! End-to-end wiring tests for the always-on audio meter (Todo 21): the pure
//! [`AudioLeaseMachine`] (Todo 18) driven through [`AudioMeterHost`] against a
//! **fake ALSA device** that models the single shared capture handle.
//!
//! The fake ([`FakeAlsa`]) tracks which party (sidecar OR streaming program) holds
//! the one handle and PANICS on a double-open — so every test proves the no-double-
//! open invariant structurally, not by inspection. The streaming side opens the
//! handle when the host says the program may start (a successful handoff) and
//! releases it on stop, mirroring the real program pipeline's ALSA leg.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use cerastream_core::preview::audio_lease::{LeaseState, StartFailure};
use cerastream_core::preview::levels::AudioLevel;
use cerastream_core::preview::{
    AudioMeterHost, MeterObservation, MeterOwner, MeterSidecar, UnavailableReason,
};

/// Who currently holds the single ALSA capture handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holder {
    None,
    Sidecar,
    Streaming,
}

/// The one physical capture handle, shared by the fake sidecar and the fake
/// streaming program. Any open while already held by another party is a
/// double-open — the exact `EBUSY` race the lease exists to prevent.
struct FakeAlsa {
    holder: Holder,
    /// `false` simulates the device hot-unplugged: a sidecar/streaming open fails.
    present: bool,
    /// Peak concurrent holders seen (must never exceed 1).
    max_concurrent: u32,
    sidecar_opens: u32,
}

impl FakeAlsa {
    fn new(present: bool) -> Self {
        Self {
            holder: Holder::None,
            present,
            max_concurrent: 0,
            sidecar_opens: 0,
        }
    }

    fn take(&mut self, who: Holder) -> bool {
        if !self.present {
            return false;
        }
        // The same party re-confirming its own handle (e.g. a cancel whose release
        // never completed) is idempotent — the double-open race is TWO DIFFERENT
        // parties holding at once.
        if self.holder == who {
            return true;
        }
        assert_eq!(
            self.holder,
            Holder::None,
            "double-open: {who:?} tried to open while held by {:?}",
            self.holder
        );
        self.holder = who;
        self.max_concurrent = self.max_concurrent.max(1);
        if who == Holder::Sidecar {
            self.sidecar_opens += 1;
        }
        true
    }

    fn release(&mut self, who: Holder) -> bool {
        if self.holder == who {
            self.holder = Holder::None;
        }
        true
    }
}

/// A [`MeterSidecar`] backed by the shared [`FakeAlsa`]. `open`/`close` acquire and
/// release the single handle as the sidecar party.
struct FakeSidecar {
    dev: Rc<RefCell<FakeAlsa>>,
    open: bool,
    /// A canned level to hand back on `poll_level` while open (idle-meter samples).
    level: Option<AudioLevel>,
}

impl FakeSidecar {
    fn new(dev: Rc<RefCell<FakeAlsa>>, start_open: bool) -> Self {
        if start_open {
            assert!(dev.borrow_mut().take(Holder::Sidecar), "initial open");
        }
        Self {
            dev,
            open: start_open,
            level: Some(AudioLevel::new(0, vec![-20.0], vec![-12.0])),
        }
    }
}

impl MeterSidecar for FakeSidecar {
    fn open(&mut self) -> bool {
        self.open = self.dev.borrow_mut().take(Holder::Sidecar);
        self.open
    }

    fn close(&mut self) -> bool {
        self.dev.borrow_mut().release(Holder::Sidecar);
        self.open = false;
        true
    }

    fn poll_level(&mut self) -> Option<AudioLevel> {
        if self.open {
            self.level.clone()
        } else {
            None
        }
    }

    fn is_open(&self) -> bool {
        self.open
    }
}

/// The fake streaming program: opens the shared handle when a stream starts (after
/// a positive handoff) and releases it on stop. Its open FAILS if the sidecar has
/// not released — which the fake device turns into a double-open panic, so a
/// missing release can never pass silently.
fn program_open(dev: &Rc<RefCell<FakeAlsa>>) -> bool {
    dev.borrow_mut().take(Holder::Streaming)
}
fn program_close(dev: &Rc<RefCell<FakeAlsa>>) {
    dev.borrow_mut().release(Holder::Streaming);
}

fn host(dev: &Rc<RefCell<FakeAlsa>>) -> AudioMeterHost<FakeSidecar> {
    AudioMeterHost::new(
        FakeSidecar::new(Rc::clone(dev), true),
        Some("usb:1:2:SN".into()),
    )
}

fn t0() -> Instant {
    Instant::now()
}

// ---- QA (i): a go-live handoff preserves single-open ----

#[test]
fn go_live_handoff_preserves_single_open() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    assert_eq!(h.state(), LeaseState::IdleMeter);

    // Start: the sidecar releases, then the program opens the freed device.
    h.begin_stream_handoff(t0()).expect("release acked");
    assert_eq!(h.state(), LeaseState::Acquiring);
    assert!(program_open(&dev), "program opens the released device");
    h.confirm_stream_started(true, t0());
    assert_eq!(h.state(), LeaseState::Active);

    // At NO point were two parties holding the handle.
    assert_eq!(
        dev.borrow().max_concurrent,
        1,
        "exactly one party ever holds the ALSA handle"
    );
    // The meter owner is the streaming leg during Active.
    let mut streaming = h;
    streaming.note_streaming_level(AudioLevel::new(0, vec![-6.0], vec![-3.0]), t0());
    let obs = streaming.drain();
    assert!(
        obs.iter().any(|o| matches!(
            o,
            MeterObservation::Level {
                owner: MeterOwner::Streaming,
                ..
            }
        )),
        "Active meter samples the streaming leg, got {obs:?}"
    );
}

#[test]
fn stop_returns_ownership_to_the_sidecar_single_open() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    h.begin_stream_handoff(t0()).unwrap();
    program_open(&dev);
    h.confirm_stream_started(true, t0());
    assert_eq!(h.state(), LeaseState::Active);

    // Stop: begin teardown, the program releases the device, THEN the sidecar
    // reacquires it on the confirmed release.
    h.on_stream_stopping(t0());
    assert_eq!(h.state(), LeaseState::Restoring);
    program_close(&dev);
    h.on_stream_released(t0());
    assert_eq!(
        h.state(),
        LeaseState::IdleMeter,
        "sidecar owns the device again"
    );
    assert_eq!(dev.borrow().holder, Holder::Sidecar);
    assert_eq!(dev.borrow().max_concurrent, 1);
    // The meter resumes sampling the sidecar after the return.
    h.tick(t0());
    let obs = h.drain();
    assert!(
        obs.iter().any(|o| matches!(
            o,
            MeterObservation::Level {
                owner: MeterOwner::Sidecar,
                ..
            }
        )),
        "idle meter resumes on the sidecar, got {obs:?}"
    );
}

// ---- the meter must stay ALIVE for the whole live session (FU-41-A) ----

/// The board defect this suite failed to catch (30-min RØDE soak, 2026-07-26): the
/// meter went dark the instant the stream started and stayed dark for the entire
/// session. `go_live_handoff_preserves_single_open` above proves `Active` ROUTES the
/// streaming leg, but a route nothing ever feeds emits nothing at all — the engine
/// published zero `audio-level` frames for 9m38s while `status` flowed normally.
///
/// Sustained delivery, not one sample, is the contract: the operator needs level
/// monitoring for as long as they are live.
#[test]
fn the_meter_keeps_delivering_streaming_levels_for_the_whole_session() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    h.begin_stream_handoff(t0()).expect("release acked");
    program_open(&dev);
    h.confirm_stream_started(true, t0());
    assert_eq!(h.state(), LeaseState::Active);
    let _ = h.drain();

    // 30 s of a live session at the program tap's 10 Hz, sampled every 100 ms.
    let origin = Instant::now();
    let mut levels = 0;
    let mut gaps = 0;
    for i in 0..300 {
        let now = origin + Duration::from_millis(i * 100);
        h.note_streaming_level(
            AudioLevel::new(0, vec![-18.0, -20.0], vec![-9.0, -11.0]),
            now,
        );
        h.tick(now);
        for obs in h.drain() {
            match obs {
                MeterObservation::Level {
                    owner: MeterOwner::Streaming,
                    ..
                } => levels += 1,
                MeterObservation::Unavailable { .. } => gaps += 1,
                MeterObservation::Level { .. } => {}
            }
        }
    }

    assert_eq!(
        gaps, 0,
        "a continuously-delivering streaming leg must never report a gap"
    );
    assert!(
        levels >= 250,
        "the meter must keep publishing throughout the session (≈10 Hz over 30 s), got {levels}"
    );
    assert_eq!(h.state(), LeaseState::Active, "still live");
}

/// A live session whose program graph delivers NO audio level (audio disabled, or
/// embedded in a network ingest leg) must say so. Emitting nothing is what made the
/// board defect invisible: the UI cannot tell "no audio" apart from a hung feed.
#[test]
fn a_streaming_leg_that_delivers_nothing_reports_unavailable_never_silence() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    h.begin_stream_handoff(t0()).expect("release acked");
    program_open(&dev);
    h.confirm_stream_started(true, t0());
    let _ = h.drain();

    let origin = Instant::now();
    let mut observed = Vec::new();
    for i in 0..60 {
        h.tick(origin + Duration::from_millis(i * 100));
        observed.extend(h.drain());
    }

    assert!(
        observed
            .iter()
            .any(|o| matches!(o, MeterObservation::Unavailable { .. })),
        "a streaming leg that never delivers must report unavailable, got {observed:?}"
    );
    assert!(
        !observed
            .iter()
            .any(|o| matches!(o, MeterObservation::Level { .. })),
        "and it must never fabricate a level, got {observed:?}"
    );
}

/// A sample that arrives after the stream released the device belongs to nobody: the
/// sidecar owns the meter again, and publishing program audio against its identity
/// would mislabel the reading.
#[test]
fn a_streaming_level_after_the_stop_handoff_is_ignored() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    h.begin_stream_handoff(t0()).expect("release acked");
    program_open(&dev);
    h.confirm_stream_started(true, t0());
    h.on_stream_stopping(t0());
    program_close(&dev);
    h.on_stream_released(t0());
    assert_eq!(h.state(), LeaseState::IdleMeter);
    let _ = h.drain();

    h.note_streaming_level(AudioLevel::new(0, vec![-3.0], vec![-1.0]), t0());
    assert!(
        !h.drain().iter().any(|o| matches!(
            o,
            MeterObservation::Level {
                owner: MeterOwner::Streaming,
                ..
            }
        )),
        "the streaming leg no longer owns the meter"
    );
}

// ---- device vanish mid-idle ⇒ unavailable + reopen on return ----

#[test]
fn device_vanish_mid_idle_emits_unavailable_then_reopens_on_return() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    let _ = h.drain();

    // Unplug: the device is gone; the meter parks unavailable (no fake level).
    dev.borrow_mut().present = false;
    dev.borrow_mut().holder = Holder::None;
    h.on_device_removed(t0());
    assert_eq!(h.state(), LeaseState::Unavailable);
    let obs = h.drain();
    assert_eq!(
        obs.last(),
        Some(&MeterObservation::Unavailable {
            reason: UnavailableReason::NoDevice
        }),
        "vanish ⇒ unavailable(no_device), got {obs:?}"
    );
    // No level flows while gone.
    h.tick(t0());
    assert!(h.drain().is_empty(), "no meter while the device is absent");

    // Return: the sidecar reopens and the meter resumes on the sidecar.
    dev.borrow_mut().present = true;
    h.on_device_returned(t0());
    assert_eq!(h.state(), LeaseState::IdleMeter, "reopened on return");
    assert_eq!(dev.borrow().holder, Holder::Sidecar);
    let _ = h.drain();
    h.tick(t0());
    let obs = h.drain();
    assert!(
        obs.iter().any(|o| matches!(
            o,
            MeterObservation::Level {
                owner: MeterOwner::Sidecar,
                ..
            }
        )),
        "meter resumes on return, got {obs:?}"
    );
}

// ---- Todo-18 extended table, driven end-to-end through real device effects ----

#[test]
fn cancel_before_the_release_ack_reacquires_the_sidecar_no_start_failure() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    // Enter Releasing (the sidecar is being torn down) but cancel BEFORE the
    // release ack: no streaming ever starts; the sidecar reacquires cleanly.
    h.on_stream_starting(t0());
    assert_eq!(h.state(), LeaseState::Releasing);
    h.cancel_stream_handoff(t0());
    assert_eq!(
        h.state(),
        LeaseState::IdleMeter,
        "sidecar reacquired on cancel"
    );
    assert_eq!(dev.borrow().holder, Holder::Sidecar);
    assert_eq!(dev.borrow().max_concurrent, 1);
}

#[test]
fn cancel_after_the_release_ack_reacquires_the_sidecar_single_open() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    // Release acked (Acquiring — the device is free, program not yet started), then
    // cancel: the sidecar reacquires the freed device with no double-open.
    h.begin_stream_handoff(t0()).unwrap();
    assert_eq!(h.state(), LeaseState::Acquiring);
    h.cancel_stream_handoff(t0());
    assert_eq!(h.state(), LeaseState::IdleMeter);
    assert_eq!(dev.borrow().holder, Holder::Sidecar);
    assert_eq!(dev.borrow().max_concurrent, 1);
}

#[test]
fn post_ack_acquisition_failure_returns_ownership_to_the_sidecar() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    h.begin_stream_handoff(t0()).unwrap();
    assert_eq!(h.state(), LeaseState::Acquiring);
    // The program failed to reach PLAYING (post-ack acquisition failure): ownership
    // returns to the sidecar, which re-holds the handle.
    h.confirm_stream_started(false, t0());
    assert_eq!(h.state(), LeaseState::IdleMeter);
    assert_eq!(dev.borrow().holder, Holder::Sidecar);
    assert_eq!(dev.borrow().max_concurrent, 1);
}

#[test]
fn release_timeout_fails_device_busy_then_reconfirms_ownership() {
    // A sidecar that cannot release (close returns false) ⇒ the release is unknown.
    struct StuckSidecar {
        dev: Rc<RefCell<FakeAlsa>>,
        open: bool,
    }
    impl MeterSidecar for StuckSidecar {
        fn open(&mut self) -> bool {
            self.open = self.dev.borrow_mut().take(Holder::Sidecar);
            self.open
        }
        fn close(&mut self) -> bool {
            false
        }
        fn poll_level(&mut self) -> Option<AudioLevel> {
            None
        }
        fn is_open(&self) -> bool {
            self.open
        }
    }
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    dev.borrow_mut().take(Holder::Sidecar);
    let mut h = AudioMeterHost::new(
        StuckSidecar {
            dev: Rc::clone(&dev),
            open: true,
        },
        None,
    );
    // The handoff fails typed device_busy; the machine re-confirms ownership by
    // reopening the sidecar (which succeeds here) ⇒ back to IdleMeter, single-open.
    dev.borrow_mut().holder = Holder::None; // the stuck close left it "unknown"; reopen re-takes
    let err = h.begin_stream_handoff(t0()).unwrap_err();
    assert_eq!(err, StartFailure::DeviceBusy);
    assert_eq!(err.as_str(), "audio.device_busy");
    assert_eq!(h.state(), LeaseState::IdleMeter, "ownership re-confirmed");
    // The device_busy reason surfaced on the meter during the failure.
    let obs = h.drain();
    assert!(
        obs.contains(&MeterObservation::Unavailable {
            reason: UnavailableReason::DeviceBusy
        }),
        "device_busy meter marker during the failed handoff, got {obs:?}"
    );
}

#[test]
fn restoring_release_timeout_parks_unavailable() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    h.begin_stream_handoff(t0()).unwrap();
    program_open(&dev);
    h.confirm_stream_started(true, t0());
    assert_eq!(h.state(), LeaseState::Active);
    let _ = h.drain();

    // Stop begins (→ Restoring) but the release confirmation NEVER arrives (the
    // program teardown wedged): the bounded timeout parks Unavailable rather than
    // reopening into a possible double-open — NEVER a bare revert.
    let now = t0();
    h.on_stream_stopping(now);
    assert_eq!(h.state(), LeaseState::Restoring);
    let later = now + Duration::from_millis(2000);
    h.tick(later);
    assert_eq!(h.state(), LeaseState::Unavailable);
    let obs = h.drain();
    assert!(
        obs.iter()
            .any(|o| matches!(o, MeterObservation::Unavailable { .. })),
        "restoring timeout parks unavailable, got {obs:?}"
    );
}

#[test]
fn reopen_failure_parks_unavailable_then_recovery_reopens() {
    // A device that returns but whose reopen fails once, then succeeds on recovery.
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    let _ = h.drain();

    // Unplug and mark absent so the reopen attempt on return fails.
    dev.borrow_mut().present = false;
    dev.borrow_mut().holder = Holder::None;
    h.on_device_removed(t0());
    assert_eq!(h.state(), LeaseState::Unavailable);

    // Return signal arrives but the device is STILL absent ⇒ reopen fails ⇒ parked.
    h.on_device_returned(t0());
    assert_eq!(
        h.state(),
        LeaseState::Unavailable,
        "reopen failure stays parked"
    );
    let obs = h.drain();
    assert!(
        obs.iter()
            .any(|o| matches!(o, MeterObservation::Unavailable { .. })),
        "reopen failure re-parks unavailable, got {obs:?}"
    );

    // Recovery trigger with the device now present ⇒ reopen succeeds ⇒ IdleMeter.
    dev.borrow_mut().present = true;
    h.on_device_returned(t0());
    assert_eq!(h.state(), LeaseState::IdleMeter, "recovery reopens");
    assert_eq!(dev.borrow().holder, Holder::Sidecar);
}

// ---- ≤10 Hz throttle (rate-limiting, proven with real time) ----

#[test]
fn idle_meter_is_throttled_to_at_most_ten_hz() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    let _ = h.drain();

    // Tick 100 times across a simulated 1 s window (every 10 ms). The ≤10 Hz gate
    // must cap emitted levels at 10.
    let origin = Instant::now();
    let mut levels = 0;
    for i in 0..100 {
        h.tick(origin + Duration::from_millis(i * 10));
        levels += h
            .drain()
            .iter()
            .filter(|o| matches!(o, MeterObservation::Level { .. }))
            .count();
    }
    assert!(levels <= 10, "emitted {levels} levels in 1 s > 10 Hz");
    assert!(levels >= 8, "expected ~10 levels across 1 s, got {levels}");
}

// ---- audio.mode = none/silence ⇒ unavailable, never a fake level ----

#[test]
fn mode_none_host_never_emits_a_fake_level() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = AudioMeterHost::parked(FakeSidecar::new(Rc::clone(&dev), false), None, true);
    assert_eq!(h.state(), LeaseState::Unavailable);
    assert_eq!(
        h.snapshot(),
        MeterObservation::Unavailable {
            reason: UnavailableReason::ModeNone
        }
    );
    // Ticking never fabricates a level for a none/silence source.
    for i in 0..20 {
        h.tick(Instant::now() + Duration::from_millis(i * 10));
    }
    let obs = h.drain();
    assert!(
        obs.iter()
            .all(|o| matches!(o, MeterObservation::Unavailable { .. })),
        "none/silence must never emit a level, got {obs:?}"
    );
}

// ---- a stopped source's zero-filled buffers are not a delivery ----

#[test]
fn a_stopped_source_drops_digital_silence_but_never_signal() {
    /// A sidecar whose reading the test changes while the host owns it.
    struct Reading(Rc<RefCell<AudioLevel>>);
    impl MeterSidecar for Reading {
        fn open(&mut self) -> bool {
            true
        }
        fn close(&mut self) -> bool {
            true
        }
        fn poll_level(&mut self) -> Option<AudioLevel> {
            Some(self.0.borrow().clone())
        }
        fn is_open(&self) -> bool {
            true
        }
    }
    let zeros = AudioLevel::new(0, vec![f64::NEG_INFINITY; 2], vec![f64::NEG_INFINITY; 2]);
    let reading = Rc::new(RefCell::new(zeros));
    let mut h = AudioMeterHost::new(Reading(Rc::clone(&reading)), Some("usb:1:2:SN".into()));
    let _ = h.drain();
    let origin = Instant::now();

    // A running source that is silent is still metered and counts as a delivery.
    h.tick(origin);
    assert!(
        h.drain()
            .iter()
            .any(|o| matches!(o, MeterObservation::Level { .. })),
        "a running silent source keeps its level"
    );
    assert_eq!(h.last_sidecar_delivery(), Some(origin));
    assert_eq!(h.last_sidecar_signal(), None, "zeros are no signal");

    // The caller learned the source node never started: its zero-filled buffers
    // are neither emitted nor counted, so demotion sees no delivery.
    h.set_source_stopped(true);
    let later = origin + Duration::from_millis(500);
    h.tick(later);
    assert!(
        h.drain().is_empty(),
        "no level from a stopped source's zeros"
    );
    assert_eq!(
        h.last_sidecar_delivery(),
        Some(origin),
        "zeros are no delivery"
    );

    // Real signal is never dropped, whatever the caller believes.
    *reading.borrow_mut() = AudioLevel::new(0, vec![-30.0; 2], vec![-24.0; 2]);
    let signal = origin + Duration::from_millis(1_000);
    h.tick(signal);
    assert!(
        h.drain()
            .iter()
            .any(|o| matches!(o, MeterObservation::Level { .. })),
        "signal from a source believed stopped is still metered"
    );
    assert_eq!(h.last_sidecar_delivery(), Some(signal));
    assert_eq!(h.last_sidecar_signal(), Some(signal));
}

// ---- hydration snapshot for a late subscriber ----

#[test]
fn snapshot_hydrates_a_late_subscriber_with_the_last_level() {
    let dev = Rc::new(RefCell::new(FakeAlsa::new(true)));
    let mut h = host(&dev);
    h.tick(Instant::now());
    let _ = h.drain();
    // A late subscriber's snapshot is the last known level (sidecar owner).
    match h.snapshot() {
        MeterObservation::Level {
            owner: MeterOwner::Sidecar,
            ..
        } => {}
        other => panic!("expected a sidecar level snapshot, got {other:?}"),
    }
}
