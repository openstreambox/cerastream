//! The meter sidecar's PLAYING -> NULL release against a source that keeps
//! `pipewiresrc`'s unlock contract.
//!
//! The engine's PipeWire probe loses a race on its teardown (see the engine's
//! `preflight/pipewire_teardown_tests.rs`), and the sidecar's release worker drives
//! the same kind of pipeline to NULL the same way. `pipewiresrc` cannot run here (no
//! daemon, no node), so the seam is a real `GstPushSrc` subclass that copies the
//! parts of `pipewiresrc` that matter and makes the losing order certain:
//!
//! * `create` waits untimed and leaves only on `flushing` or `eos`, like the
//!   `pw_thread_loop_wait` loop in `gst_pipewire_src_create`;
//! * `unlock` sets `flushing`, `unlock_stop` clears it, and an EOS sent to the
//!   element sets a sticky `eos` that only `stop` clears;
//! * the `unlock_stop` that `GstBaseSrc` defers from PAUSED -> PLAYING to the
//!   streaming thread is held until both teardown `unlock`s have run.
//!
//! Without an EOS before NULL, the streaming thread re-enters `create` with
//! `flushing` cleared, the release worker blocks in `gst_pad_stop_task` for good,
//! and both threads stay behind: the source's streaming thread and the worker.

use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use gstreamer as gst;
use gstreamer::glib;
use gstreamer::prelude::*;
use gstreamer::subclass::prelude::*;
use gstreamer_base as gst_base;

use super::super::{build_meter_sidecar_spec_with_backend, names};
use super::MeterSidecarPipeline;
use crate::config::AudioBackend;
use crate::graph::spec::{ElementSpec, GraphSpec};
use crate::preview::audio_meter::MeterSidecar;

const FACTORY: &str = "cerastreamcoreteststrandingsrc";
const DEVICE: &str = "present";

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

    use crate::switching::DEFAULT_AUDIO_CAPS;

    /// How long one staging wait may take before the source stops forcing the
    /// order and lets the scheduler decide. Generous against a loaded CI host;
    /// the untimed wait in `create` is the only unbounded one, as in the original.
    const STAGE_WAIT: Duration = Duration::from_secs(5);

    #[derive(Default)]
    pub struct Gate {
        /// Do not force the stranding order: the source then behaves like a
        /// `pipewiresrc` that is torn down well after PLAYING.
        pub(super) bypass: bool,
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
        /// The streaming thread has reached `create`.
        pub(super) created: bool,
        /// EOS events the element received.
        pub(super) eos_events: u32,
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

        fn wait_until<'a>(
            &'a self,
            mut gate: MutexGuard<'a, Gate>,
            done: impl Fn(&Gate) -> bool,
        ) -> MutexGuard<'a, Gate> {
            let deadline = Instant::now() + STAGE_WAIT;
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
        const NAME: &'static str = "CerastreamCoreTestStrandingSrc";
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
        fn metadata() -> Option<&'static gst::subclass::ElementMetadata> {
            static METADATA: LazyLock<gst::subclass::ElementMetadata> = LazyLock::new(|| {
                gst::subclass::ElementMetadata::new(
                    "Stranding test source",
                    "Source/Audio",
                    "Replays the pipewiresrc unlock contract for teardown tests",
                    "cerastream",
                )
            });
            Some(&*METADATA)
        }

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
            let arming = transition == gst::StateChange::PausedToPlaying && !self.gate().bypass;
            if arming {
                self.gate().armed = true;
            }
            let result = self.parent_change_state(transition)?;
            if arming {
                // Return PLAYING only once the streaming thread sits in its
                // deferred `unlock_stop`, so the sidecar's release always starts
                // inside the window instead of before it.
                drop(self.wait_until(self.gate(), |gate| gate.resume_entered));
            }
            Ok(result)
        }

        fn send_event(&self, event: gst::Event) -> bool {
            if let gst::EventView::Eos(_) = event.view() {
                // `gst_pipewire_src_send_event`: set `eos` and wake `create`,
                // without going through `GstBaseSrc`'s flushing EOS path.
                let mut gate = self.gate();
                gate.eos = true;
                gate.eos_events += 1;
                self.cond.notify_all();
                return true;
            }
            self.parent_send_event(event)
        }
    }

    impl BaseSrcImpl for StrandingSrc {
        fn stop(&self) -> Result<(), gst::ErrorMessage> {
            // `gst_pipewire_src_stop` is where `eos` is cleared; the test's
            // records outlive the element's stop.
            let mut gate = self.gate();
            *gate = Gate {
                bypass: gate.bypass,
                staged: gate.staged,
                created: gate.created,
                eos_events: gate.eos_events,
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
            gate.created = true;
            if gate.unlocks >= 2 && !gate.flushing {
                gate.staged = true;
            }
            self.cond.notify_all();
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

/// Whether GStreamer, the mock and every other element of the sidecar graphs are
/// available.
fn ready() -> bool {
    static REGISTERED: OnceLock<bool> = OnceLock::new();
    if gst::init().is_err() {
        return false;
    }
    let registered = *REGISTERED.get_or_init(|| {
        gst::Element::register(None, FACTORY, gst::Rank::NONE, StrandingSrc::static_type()).is_ok()
    });
    assert!(registered, "the stranding source registers as '{FACTORY}'");
    let missing = [
        "audioconvert",
        "audioresample",
        "capsfilter",
        "level",
        "fakesink",
    ]
    .into_iter()
    .find(|factory| gst::ElementFactory::find(factory).is_none());
    if let Some(factory) = missing {
        crate::jlog!(
            Warning,
            "SKIP meter sidecar teardown: '{factory}' is not installed"
        );
    }
    missing.is_none()
}

/// The production sidecar graph for `backend` with its capture source swapped for
/// the mock. Every other element and link is the shipped one.
fn spec_for(backend: AudioBackend) -> GraphSpec {
    let mut spec = build_meter_sidecar_spec_with_backend(backend, DEVICE);
    let src = spec
        .elements
        .iter_mut()
        .find(|element| element.name.as_deref() == Some(names::SRC))
        .expect("the sidecar has a capture source");
    *src = ElementSpec::new(FACTORY).with_name(names::SRC);
    spec
}

fn source_of(sidecar: &MeterSidecarPipeline) -> StrandingSrc {
    sidecar
        .pipeline()
        .by_name(names::SRC)
        .expect("the sidecar holds its source")
        .downcast::<StrandingSrc>()
        .expect("the source is the mock")
}

/// This process's threads, by id: name and kernel wait channel.
fn threads() -> BTreeMap<u32, String> {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return BTreeMap::new();
    };
    tasks
        .flatten()
        .filter_map(|task| {
            let tid = task.file_name().to_str()?.parse().ok()?;
            let read = |file: &str| {
                std::fs::read_to_string(task.path().join(file))
                    .map(|text| text.trim().to_string())
                    .unwrap_or_default()
            };
            Some((tid, format!("{} ({})", read("comm"), read("wchan"))))
        })
        .collect()
}

#[test]
fn a_pipewire_meter_closed_inside_the_deferred_unlock_stop_window_still_releases() {
    if !ready() {
        return;
    }
    // Given a PipeWire meter whose source strands its streaming thread the way
    // pipewiresrc does when a release overtakes the deferred unlock_stop.
    let before = threads();
    let mut sidecar = MeterSidecarPipeline::realize_spec(
        AudioBackend::Pipewire,
        &spec_for(AudioBackend::Pipewire),
        DEVICE,
    )
    .expect("realize the PipeWire meter")
    .confirm_initial_open()
    .expect("the mock reaches PLAYING");
    let source = source_of(&sidecar);

    // When the meter closes right after it opened.
    let closed = sidecar.close();

    // Then the release reaches NULL within its bound and nothing is left running.
    let left: Vec<String> = threads()
        .into_iter()
        .filter(|(tid, _)| !before.contains_key(tid))
        .map(|(tid, thread)| format!("{tid} {thread}"))
        .collect();
    assert!(
        closed,
        "the meter release must reach NULL: a source whose late unlock_stop cleared \
         flushing stays parked in create unless it was sent EOS first. Threads \
         started by the open and still alive: {left:?}"
    );
    assert!(!sidecar.may_hold_device());

    // And the stranding order was really replayed, so the pass is the fix's doing.
    assert!(
        source.imp().gate().staged,
        "create must have been re-entered after both teardown unlocks with flushing cleared"
    );
}

#[test]
fn an_alsa_meter_release_sends_no_eos() {
    if !ready() {
        return;
    }
    // Given an ALSA meter, opened and streaming. `GstBaseSrc`'s own EOS handling
    // waits for `create` to return, which an `alsasrc` stuck in its read retry loop
    // never does, so its release must stay a plain NULL transition.
    let mut sidecar = MeterSidecarPipeline::realize_spec(
        AudioBackend::Alsa,
        &spec_for(AudioBackend::Alsa),
        DEVICE,
    )
    .expect("realize the ALSA meter");
    let source = source_of(&sidecar);
    source.imp().gate().bypass = true;
    assert!(sidecar.open(), "the mock reaches PLAYING");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !source.imp().gate().created {
        assert!(
            Instant::now() < deadline,
            "the streaming thread enters create, so the release has a running source to end"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // When it closes.
    assert!(sidecar.close(), "the ALSA meter release reaches NULL");

    // Then the source never saw an EOS.
    assert_eq!(source.imp().gate().eos_events, 0);
}
