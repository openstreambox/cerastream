//! A capture source whose start stalls must not stall the caller of `open`.
//!
//! `pipewiresrc` waits up to 30 s inside its READY to PAUSED change for a stream
//! that cannot connect, and the engine opens the meter from its supervision thread
//! while it holds the meter. So `open` has to come back within its own bound with
//! the sidecar still fenced as holding the device, and the stalled start has to be
//! taken to NULL once it ends.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use gstreamer as gst;
use gstreamer::prelude::*;

use super::super::names;
use super::{build_meter_sidecar_spec, MeterSidecarPipeline, REACQUIRE_TIMEOUT};
use crate::config::AudioBackend;
use crate::graph::spec::ElementSpec;
use crate::preview::audio_meter::MeterSidecar;

/// How long the stand-in holds its start: far past the bound `open` keeps.
const STALL: Duration = Duration::from_secs(6);

/// Scheduling slack on top of the bound.
const SLACK: Duration = Duration::from_secs(1);

/// The production sidecar with its capture source swapped for a stand-in whose
/// READY to PAUSED change sleeps `hold` and then fails or succeeds.
///
/// `None` only when a stock element the sidecar needs is not installed; any other
/// failure to build the fixture fails the test rather than passing it unexercised.
fn stalling_sidecar(hold: Duration, fail: bool) -> Option<MeterSidecarPipeline> {
    gst::init().expect("GStreamer initializes");
    stalling::register();
    let mut spec = build_meter_sidecar_spec("unused");
    spec.elements[0] = ElementSpec::new(stalling::FACTORY)
        .with_name(names::SRC)
        .prop("hold-ms", hold.as_millis().to_string())
        .prop("fail", fail.to_string());
    if spec
        .elements
        .iter()
        .any(|e| gst::ElementFactory::find(&e.factory).is_none())
    {
        return None;
    }
    Some(
        MeterSidecarPipeline::realize_spec(AudioBackend::Alsa, &spec, "stalling")
            .unwrap_or_else(|e| panic!("the stalling sidecar realizes: {e:?}")),
    )
}

fn raised(sidecar: &MeterSidecarPipeline) -> Vec<String> {
    let mut raised = Vec::new();
    let mut elements = sidecar.pipeline().iterate_elements();
    while let Ok(Some(element)) = elements.next() {
        if element.current_state() != gst::State::Null {
            raised.push(element.name().to_string());
        }
    }
    raised
}

/// The failing start the device shows: the source holds its start for many
/// seconds and then fails. `open` gives up at its bound, still fenced as holding
/// the device, and the start is taken to NULL once it has ended.
#[test]
fn a_stalled_failing_start_returns_within_the_bound_and_is_released_later() {
    let Some(mut sidecar) = stalling_sidecar(STALL, true) else {
        return;
    };
    let began = Instant::now();
    let opened = sidecar.open();
    let took = began.elapsed();

    assert!(!opened, "a start that never comes up is not an open");
    assert!(
        took < REACQUIRE_TIMEOUT + SLACK,
        "open came back after {took:?}, past its {REACQUIRE_TIMEOUT:?} bound"
    );
    assert!(!sidecar.is_open());
    assert!(
        sidecar.may_hold_device(),
        "a start still in progress may hold the device"
    );
    assert!(
        !sidecar.poll_release(),
        "the start has not ended, so nothing has been released yet"
    );

    let deadline = began + STALL + Duration::from_secs(10);
    while !sidecar.poll_release() {
        assert!(
            Instant::now() < deadline,
            "the stalled start is never released"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(!sidecar.may_hold_device());
    assert!(
        raised(&sidecar).is_empty(),
        "elements left above NULL: {:?}",
        raised(&sidecar)
    );
}

/// A start that stalls past the bound and then succeeds is still refused, and the
/// pipeline it brought up is taken back to NULL rather than left playing unowned.
#[test]
fn a_stalled_start_that_later_succeeds_is_refused_and_taken_to_null() {
    let Some(mut sidecar) = stalling_sidecar(STALL, false) else {
        return;
    };
    let began = Instant::now();
    assert!(!sidecar.open(), "a start past the bound is not an open");
    assert!(began.elapsed() < REACQUIRE_TIMEOUT + SLACK);
    assert!(sidecar.may_hold_device());

    let deadline = began + STALL + Duration::from_secs(10);
    while !sidecar.poll_release() {
        assert!(
            Instant::now() < deadline,
            "the late start is never released"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(raised(&sidecar).is_empty());
}

/// The control: a start that takes a little while but lands within the bound
/// still opens, closes and reopens.
#[test]
fn a_slow_start_within_the_bound_still_opens() {
    let Some(mut sidecar) = stalling_sidecar(Duration::from_millis(200), false) else {
        return;
    };
    assert!(sidecar.open(), "a start inside the bound opens");
    assert!(sidecar.is_open());
    assert!(sidecar.close());
    assert!(!sidecar.may_hold_device());
    assert!(sidecar.open(), "and it reopens");
    assert!(sidecar.close());
}

/// A failing start that ends within the bound is refused at once and released
/// inside the call, as before.
#[test]
fn a_quick_failing_start_is_refused_and_released_inside_the_call() {
    let Some(mut sidecar) = stalling_sidecar(Duration::from_millis(100), true) else {
        return;
    };
    assert!(!sidecar.open());
    assert!(!sidecar.may_hold_device(), "the failed start was released");
    assert!(raised(&sidecar).is_empty());
}

static RELEASES: AtomicUsize = AtomicUsize::new(0);

fn counted_release(pipeline: &gst::Pipeline) -> std::sync::mpsc::Receiver<Option<Instant>> {
    RELEASES.fetch_add(1, Ordering::SeqCst);
    MeterSidecarPipeline::spawn_release(pipeline)
}

/// With no thread to start on, nothing was requested: `open` fails at once, the
/// pipeline never left NULL, and no release (which would need a thread too) runs.
#[test]
fn a_start_with_no_starter_thread_is_refused_without_a_release() {
    let Some(mut sidecar) = stalling_sidecar(Duration::from_millis(100), false) else {
        return;
    };
    sidecar.release = counted_release;
    super::REFUSE_STARTER.with(|refuse| refuse.set(true));
    let opened = sidecar.open();
    super::REFUSE_STARTER.with(|refuse| refuse.set(false));

    assert!(!opened, "a start that was never requested is not an open");
    assert!(!sidecar.may_hold_device(), "nothing was acquired");
    assert!(raised(&sidecar).is_empty());
    assert_eq!(RELEASES.load(Ordering::SeqCst), 0, "no release was started");

    assert!(sidecar.open(), "with a starter thread it opens");
    assert!(sidecar.close());
}

mod stalling {
    use gstreamer as gst;
    use gstreamer::prelude::*;

    /// The stand-in's element factory, so a spec can name it.
    pub(super) const FACTORY: &str = "cerastreamstallingsrc";

    pub(super) fn register() {
        static REGISTERED: std::sync::Once = std::sync::Once::new();
        REGISTERED.call_once(|| {
            gst::Element::register(None, FACTORY, gst::Rank::NONE, Stalling::static_type())
                .expect("the stand-in registers");
        });
    }

    mod imp {
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
        use std::sync::LazyLock;
        use std::time::Duration;

        use gstreamer::{self as gst, glib, prelude::*, subclass::prelude::*};

        #[derive(Default)]
        pub struct Stalling {
            hold_ms: AtomicU32,
            fail: AtomicBool,
        }

        #[glib::object_subclass]
        impl ObjectSubclass for Stalling {
            const NAME: &'static str = "CerastreamMeterStallingSrc";
            type Type = super::Stalling;
            type ParentType = gst::Element;
        }

        impl ObjectImpl for Stalling {
            fn properties() -> &'static [glib::ParamSpec] {
                static PROPS: LazyLock<Vec<glib::ParamSpec>> = LazyLock::new(|| {
                    vec![
                        glib::ParamSpecUInt::builder("hold-ms").build(),
                        glib::ParamSpecBoolean::builder("fail").build(),
                    ]
                });
                &PROPS
            }

            fn set_property(&self, _id: usize, value: &glib::Value, pspec: &glib::ParamSpec) {
                match pspec.name() {
                    "hold-ms" => self
                        .hold_ms
                        .store(value.get().expect("a uint"), Ordering::Relaxed),
                    "fail" => self
                        .fail
                        .store(value.get().expect("a bool"), Ordering::Relaxed),
                    other => panic!("unexpected write: {other}"),
                }
            }

            fn property(&self, _id: usize, pspec: &glib::ParamSpec) -> glib::Value {
                match pspec.name() {
                    "hold-ms" => self.hold_ms.load(Ordering::Relaxed).to_value(),
                    "fail" => self.fail.load(Ordering::Relaxed).to_value(),
                    other => panic!("unexpected read: {other}"),
                }
            }

            fn constructed(&self) {
                self.parent_constructed();
                let templ = self.obj().pad_template("src").expect("the src template");
                let pad = gst::Pad::builder_from_template(&templ).build();
                self.obj().add_pad(&pad).expect("the src pad");
            }
        }

        impl GstObjectImpl for Stalling {}

        impl ElementImpl for Stalling {
            fn metadata() -> Option<&'static gst::subclass::ElementMetadata> {
                static METADATA: LazyLock<gst::subclass::ElementMetadata> = LazyLock::new(|| {
                    gst::subclass::ElementMetadata::new(
                        "Stalling capture stand-in",
                        "Source/Audio",
                        "A capture source whose start holds, then fails or succeeds",
                        "CeraLive",
                    )
                });
                Some(&METADATA)
            }

            fn pad_templates() -> &'static [gst::PadTemplate] {
                static TEMPLATES: LazyLock<Vec<gst::PadTemplate>> = LazyLock::new(|| {
                    vec![gst::PadTemplate::new(
                        "src",
                        gst::PadDirection::Src,
                        gst::PadPresence::Always,
                        &gst::Caps::new_any(),
                    )
                    .expect("the src template")]
                });
                &TEMPLATES
            }

            fn change_state(
                &self,
                step: gst::StateChange,
            ) -> Result<gst::StateChangeSuccess, gst::StateChangeError> {
                if step != gst::StateChange::ReadyToPaused {
                    return self.parent_change_state(step);
                }
                std::thread::sleep(Duration::from_millis(u64::from(
                    self.hold_ms.load(Ordering::Relaxed),
                )));
                if self.fail.load(Ordering::Relaxed) {
                    return Err(gst::StateChangeError);
                }
                self.parent_change_state(step)?;
                Ok(gst::StateChangeSuccess::NoPreroll)
            }
        }
    }

    gstreamer::glib::wrapper! {
        pub struct Stalling(ObjectSubclass<imp::Stalling>)
            @extends gst::Element, gst::Object;
    }
}
