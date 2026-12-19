//! The PipeWire probe's PLAYING -> NULL teardown against a source that keeps
//! `pipewiresrc`'s unlock contract.
//!
//! The device image's `pipewiresrc` cannot run here (no daemon, no node), and the
//! race it loses depends on thread timing that a real daemon only hits about once
//! in a few hundred starts. The seam is therefore a real `GstPushSrc` subclass
//! that copies the three parts of `pipewiresrc` that matter and makes the losing
//! order certain instead of likely:
//!
//! * `create` waits untimed and leaves only on `flushing` or `eos`, like the
//!   `pw_thread_loop_wait` loop in `gst_pipewire_src_create`;
//! * `unlock` sets `flushing`, `unlock_stop` clears it, and an EOS sent to the
//!   element sets a sticky `eos` that only `stop` clears;
//! * the `unlock_stop` that `GstBaseSrc` defers from PAUSED -> PLAYING to the
//!   streaming thread is held until both teardown `unlock`s have run, which is the
//!   order that strands the real element.
//!
//! Without the EOS the probe sends before NULL, the streaming thread re-enters
//! `create` with `flushing` cleared and the teardown blocks in
//! `gst_pad_stop_task` for good.
//!
//! The source can also hold READY -> PAUSED until the test lets it go, so a
//! verified probe's deadline lapses while its worker is still opening: that
//! worker then goes PLAYING and NULL on its own, after the caller gave up.

use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use gstreamer as gst;
use gstreamer::glib;
use gstreamer::prelude::*;
use gstreamer::subclass::prelude::*;
use gstreamer_base as gst_base;

use cerastream_core::config::AudioBackend;

use super::{
    probe_audio_open_with_factory, probe_verified_audio, AudioSourceFactory, CaptureRelease,
};

mod imp {
    use std::str::FromStr;
    use std::sync::{Condvar, LazyLock, Mutex, MutexGuard};
    use std::time::{Duration, Instant};

    use gstreamer as gst;
    use gstreamer::glib;
    use gstreamer_base as gst_base;
    use gstreamer_base::prelude::*;
    use gstreamer_base::subclass::base_src::CreateSuccess;
    use gstreamer_base::subclass::prelude::*;

    use cerastream_core::switching::DEFAULT_AUDIO_CAPS;

    /// How long one staging wait may take before the source stops forcing the
    /// order and lets the scheduler decide. Generous against a loaded CI host;
    /// the untimed wait in `create` is the only unbounded one, as in the original.
    const STAGE_WAIT: Duration = Duration::from_secs(5);

    /// The longest the source holds READY -> PAUSED for a test that asked it to.
    const HOLD_WAIT: Duration = Duration::from_secs(30);

    #[derive(Default)]
    pub struct Gate {
        flushing: bool,
        eos: bool,
        /// Set before PAUSED -> PLAYING: from here on `GstBaseSrc` has a
        /// deferred `unlock_stop` pending for the streaming thread.
        armed: bool,
        /// The streaming thread is inside that deferred `unlock_stop`.
        resume_entered: bool,
        /// `unlock` calls since `armed`.
        unlocks: u32,
        /// `create` was entered after both teardown unlocks with `flushing`
        /// cleared: the stranding order really happened.
        pub(super) staged: bool,
        /// Hold READY -> PAUSED until [`StrandingSrc::release_ready`].
        pub(super) hold_ready: bool,
        /// READY -> PAUSED was entered while `hold_ready` was set.
        pub(super) held: bool,
    }

    #[derive(Default)]
    pub struct StrandingSrc {
        gate: Mutex<Gate>,
        cond: Condvar,
    }

    impl StrandingSrc {
        pub(super) fn gate(&self) -> MutexGuard<'_, Gate> {
            self.gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }

        pub(super) fn release_ready(&self) {
            self.gate().hold_ready = false;
            self.cond.notify_all();
        }

        fn wait_until<'a>(
            &'a self,
            gate: MutexGuard<'a, Gate>,
            done: impl Fn(&Gate) -> bool,
        ) -> MutexGuard<'a, Gate> {
            self.wait_for(gate, STAGE_WAIT, done)
        }

        fn wait_for<'a>(
            &'a self,
            mut gate: MutexGuard<'a, Gate>,
            limit: Duration,
            done: impl Fn(&Gate) -> bool,
        ) -> MutexGuard<'a, Gate> {
            let deadline = Instant::now() + limit;
            while !done(&gate) {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    break;
                }
                gate = self
                    .cond
                    .wait_timeout(gate, left)
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .0;
            }
            gate
        }
    }

    #[glib::object_subclass]
    impl ObjectSubclass for StrandingSrc {
        const NAME: &'static str = "CerastreamTestStrandingSrc";
        type Type = super::StrandingSrc;
        type ParentType = gst_base::PushSrc;
    }

    impl ObjectImpl for StrandingSrc {
        fn constructed(&self) {
            self.parent_constructed();
            let obj = self.obj();
            obj.set_live(true);
            obj.set_format(gst::Format::Time);
        }
    }

    impl GstObjectImpl for StrandingSrc {}

    impl ElementImpl for StrandingSrc {
        fn pad_templates() -> &'static [gst::PadTemplate] {
            static TEMPLATES: LazyLock<Vec<gst::PadTemplate>> = LazyLock::new(|| {
                let caps = gst::Caps::from_str(DEFAULT_AUDIO_CAPS).expect("audio caps parse");
                vec![gst::PadTemplate::new(
                    "src",
                    gst::PadDirection::Src,
                    gst::PadPresence::Always,
                    &caps,
                )
                .expect("src pad template")]
            });
            TEMPLATES.as_ref()
        }

        fn change_state(
            &self,
            transition: gst::StateChange,
        ) -> Result<gst::StateChangeSuccess, gst::StateChangeError> {
            if transition == gst::StateChange::ReadyToPaused {
                let mut gate = self.gate();
                if gate.hold_ready {
                    gate.held = true;
                    drop(self.wait_for(gate, HOLD_WAIT, |gate| !gate.hold_ready));
                }
            }
            if transition == gst::StateChange::PausedToPlaying {
                self.gate().armed = true;
            }
            let result = self.parent_change_state(transition)?;
            if transition == gst::StateChange::PausedToPlaying {
                // Return PLAYING only once the streaming thread sits in its
                // deferred `unlock_stop`, so the probe's teardown always starts
                // inside the window instead of before it.
                drop(self.wait_until(self.gate(), |gate| gate.resume_entered));
            }
            Ok(result)
        }

        fn send_event(&self, event: gst::Event) -> bool {
            if let gst::EventView::Eos(_) = event.view() {
                // `gst_pipewire_src_send_event`: set `eos` and wake `create`,
                // without going through `GstBaseSrc`'s flushing EOS path.
                self.gate().eos = true;
                self.cond.notify_all();
                return true;
            }
            self.parent_send_event(event)
        }
    }

    impl BaseSrcImpl for StrandingSrc {
        fn stop(&self) -> Result<(), gst::ErrorMessage> {
            // `gst_pipewire_src_stop` is where `eos` is cleared; `staged` is the
            // test's record and outlives the element's stop.
            let mut gate = self.gate();
            *gate = Gate {
                staged: gate.staged,
                held: gate.held,
                ..Gate::default()
            };
            Ok(())
        }

        fn unlock(&self) -> Result<(), gst::ErrorMessage> {
            let mut gate = self.gate();
            gate.flushing = true;
            if gate.armed {
                gate.unlocks += 1;
            }
            self.cond.notify_all();
            Ok(())
        }

        fn unlock_stop(&self) -> Result<(), gst::ErrorMessage> {
            let mut gate = self.gate();
            if gate.armed && !gate.resume_entered {
                gate.resume_entered = true;
                self.cond.notify_all();
                gate = self.wait_until(gate, |gate| gate.unlocks >= 2);
            }
            gate.flushing = false;
            Ok(())
        }
    }

    impl PushSrcImpl for StrandingSrc {
        fn create(
            &self,
            _buffer: Option<&mut gst::BufferRef>,
        ) -> Result<CreateSuccess, gst::FlowError> {
            let mut gate = self.gate();
            if gate.unlocks >= 2 && !gate.flushing {
                gate.staged = true;
            }
            loop {
                if gate.flushing {
                    return Err(gst::FlowError::Flushing);
                }
                if gate.eos {
                    return Err(gst::FlowError::Eos);
                }
                gate = self
                    .cond
                    .wait(gate)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
    }
}

glib::wrapper! {
    pub struct StrandingSrc(ObjectSubclass<imp::StrandingSrc>)
        @extends gst_base::PushSrc, gst_base::BaseSrc, gst::Element, gst::Object;
}

#[test]
fn a_pipewire_probe_torn_down_inside_the_deferred_unlock_stop_window_still_returns() {
    if gst::init().is_err()
        || ["audioconvert", "audioresample", "capsfilter", "fakesink"]
            .into_iter()
            .any(|factory| gst::ElementFactory::find(factory).is_none())
    {
        eprintln!("SKIP PipeWire probe teardown: GStreamer factories unavailable");
        return;
    }
    // Given a source that strands its streaming thread the way pipewiresrc does
    // when the probe's teardown overtakes the deferred unlock_stop.
    let made = Arc::new(std::sync::Mutex::new(None::<StrandingSrc>));
    let made_by_factory = Arc::clone(&made);
    let factory: Arc<AudioSourceFactory> = Arc::new(move |_spec| {
        let source = glib::Object::new::<StrandingSrc>();
        *made_by_factory
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(source.clone());
        Ok(source.upcast())
    });

    // When the production PipeWire preflight opens and tears it down.
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let outcome = probe_audio_open_with_factory(
            AudioBackend::Pipewire,
            "present",
            Duration::from_secs(1),
            factory,
        );
        let _ = tx.send(outcome);
    });

    // Then the probe returns within seconds (the stuck thread of a failing run is
    // left behind; the test process ends with it), and its verdict is a pass.
    let outcome = rx.recv_timeout(Duration::from_secs(30)).expect(
        "probe teardown must return: a source whose late unlock_stop cleared \
         flushing stays parked in create unless it was sent EOS first",
    );
    outcome.expect("a source that reached PLAYING passes preflight");

    // And the stranding order was really replayed, so the pass is the fix's doing.
    let source = made
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .expect("the probe built the source");
    assert!(
        source.imp().gate().staged,
        "create must have been re-entered after both teardown unlocks with flushing cleared"
    );
}

#[test]
fn a_verified_pipewire_probe_whose_deadline_lapses_while_opening_still_releases() {
    if gst::init().is_err()
        || ["audioconvert", "audioresample", "capsfilter", "fakesink"]
            .into_iter()
            .any(|factory| gst::ElementFactory::find(factory).is_none())
    {
        eprintln!("SKIP verified PipeWire probe teardown: GStreamer factories unavailable");
        return;
    }
    // Given a stranding source that holds READY -> PAUSED until released.
    let made = Arc::new(std::sync::Mutex::new(None::<StrandingSrc>));
    let made_by_factory = Arc::clone(&made);
    let factory: Arc<AudioSourceFactory> = Arc::new(move |_spec| {
        let source = glib::Object::new::<StrandingSrc>();
        source.imp().gate().hold_ready = true;
        *made_by_factory
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(source.clone());
        Ok(source.upcast())
    });
    let release = Arc::new(CaptureRelease::default());

    // When the verified probe's deadline lapses while the source is still at READY.
    let (tx, rx) = mpsc::channel();
    let probing = Arc::clone(&release);
    std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_millis(500);
        let outcome = probe_verified_audio(
            AudioBackend::Pipewire,
            "present",
            deadline,
            factory,
            &probing,
        );
        let _ = tx.send(outcome);
    });
    let outcome = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the caller returns at its deadline");
    assert!(outcome.is_err(), "a probe that did not open in time fails");
    let source = made
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .expect("the probe built the source");
    assert!(
        source.imp().gate().held,
        "the deadline lapsed inside READY -> PAUSED"
    );
    assert!(
        !release.can_open(),
        "the abandoned worker still owns the probe"
    );

    // And the worker, let go, reaches PLAYING and tears down inside the window.
    source.imp().release_ready();

    // Then its NULL transition completes and the release frees the device.
    let freed = std::time::Instant::now() + Duration::from_secs(30);
    while !release.can_open() {
        assert!(
            std::time::Instant::now() < freed,
            "the abandoned worker must finish its NULL transition: a source whose late \
             unlock_stop cleared flushing stays parked in create unless it was sent EOS first"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        source.imp().gate().staged,
        "create must have been re-entered after both teardown unlocks with flushing cleared"
    );
}
