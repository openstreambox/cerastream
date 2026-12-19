//! A meter open whose capture start stalls holds the meter only for the open's own
//! bound, so a control request that needs the meter is still answered.
//!
//! The tick opens a capture through the factory while it holds the meter, and
//! `pipewiresrc` can sit up to 30 s in its start when the stream cannot connect.
//! Here a plain thread takes the meter and runs the factory's open step on a
//! sidecar whose capture start stalls, as the tick would, while a client sends an
//! idle `reload-config` naming the meter's card.

use super::*;
use crate::engine::audio_meter::opened;

/// How long the stand-in holds its start: far past the open's bound.
const STALL: Duration = Duration::from_secs(8);
/// How long the reply may take: the open's 1.5 s bound plus slack.
const ANSWERED: Duration = Duration::from_secs(3);

#[test]
fn a_stalled_meter_open_leaves_reload_config_answered() {
    gst::init().expect("GStreamer");
    stalling::register();
    let rig = Rig::new();
    let engine = Arc::clone(&rig.engine);
    let (opening, open_started) = mpsc::channel();
    let opener = std::thread::spawn(move || {
        let mut spec = build_meter_sidecar_spec("stalling");
        spec.elements[0] =
            ElementSpec::new(stalling::FACTORY).prop("hold-ms", STALL.as_millis().to_string());
        let sidecar =
            MeterSidecarPipeline::realize_with_release_for_test(&spec, "stalling", released);
        let meter = engine.audio_meter.lock();
        opening.send(()).expect("the test waits for the open");
        let outcome = opened(sidecar);
        drop(meter);
        // The refused sidecar, handed back for the retirement the tick would do.
        outcome.err().flatten()
    });
    open_started
        .recv_timeout(WAIT)
        .expect("the opener takes the meter");

    rig.clients(|path| async move {
        let mut peer = Peer::connect(&path, "a client while the meter opens").await;
        let id = peer
            .send("reload-config", json!({"audio": {"meter_device": PICK_A}}))
            .await;
        let reply = timeout(ANSWERED, peer.next()).await.unwrap_or_else(|_| {
            panic!("reload-config is unanswered {ANSWERED:?} into a stalled meter open")
        });
        assert_eq!(reply["id"], id, "{reply}");
        assert_eq!(
            reply["result"]["applied"]["audio"]["meter_device"], PICK_A,
            "{reply}"
        );
    });

    let refused = opener.join().expect("the opener");
    let Some(mut sidecar) = refused else {
        panic!("a start that never comes up is refused, with the sidecar handed back");
    };
    assert!(
        sidecar.may_hold_device(),
        "the stalled start is fenced until it is released"
    );
    let deadline = Instant::now() + STALL + WAIT;
    while !sidecar.poll_release() {
        assert!(
            Instant::now() < deadline,
            "the stalled start is never released"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A capture source whose READY to PAUSED change sleeps `hold-ms` and then fails,
/// as `pipewiresrc` does on a stream that never connects.
mod stalling {
    use gstreamer as gst;
    use gstreamer::prelude::*;

    /// The stand-in's element factory, so a spec can name it.
    pub(super) const FACTORY: &str = "cerastreamenginestallingsrc";

    pub(super) fn register() {
        static REGISTERED: std::sync::Once = std::sync::Once::new();
        REGISTERED.call_once(|| {
            gst::Element::register(None, FACTORY, gst::Rank::NONE, Stalling::static_type())
                .expect("the stand-in registers");
        });
    }

    mod imp {
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::sync::LazyLock;
        use std::time::Duration;

        use gstreamer::{self as gst, glib, prelude::*, subclass::prelude::*};

        #[derive(Default)]
        pub struct Stalling {
            hold_ms: AtomicU32,
        }

        #[glib::object_subclass]
        impl ObjectSubclass for Stalling {
            const NAME: &'static str = "CerastreamEngineMeterStallingSrc";
            type Type = super::Stalling;
            type ParentType = gst::Element;
        }

        impl ObjectImpl for Stalling {
            fn properties() -> &'static [glib::ParamSpec] {
                static PROPS: LazyLock<Vec<glib::ParamSpec>> =
                    LazyLock::new(|| vec![glib::ParamSpecUInt::builder("hold-ms").build()]);
                &PROPS
            }

            fn set_property(&self, _id: usize, value: &glib::Value, _pspec: &glib::ParamSpec) {
                self.hold_ms
                    .store(value.get().expect("a uint"), Ordering::Relaxed);
            }

            fn property(&self, _id: usize, _pspec: &glib::ParamSpec) -> glib::Value {
                self.hold_ms.load(Ordering::Relaxed).to_value()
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
                        "A capture source whose start holds, then fails",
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
                if step == gst::StateChange::ReadyToPaused {
                    std::thread::sleep(Duration::from_millis(u64::from(
                        self.hold_ms.load(Ordering::Relaxed),
                    )));
                    return Err(gst::StateChangeError);
                }
                self.parent_change_state(step)
            }
        }
    }

    gstreamer::glib::wrapper! {
        pub struct Stalling(ObjectSubclass<imp::Stalling>)
            @extends gst::Element, gst::Object;
    }
}
