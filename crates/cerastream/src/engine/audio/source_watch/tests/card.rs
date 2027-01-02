//! A capture card with a clock of its own that stands still while the signal is away,
//! as an HDMI input's does. The source offers that clock the way `pipewiresrc` does.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use cerastream_ipc::error::EngineError;
use gst::glib;
use gst::prelude::*;
use gst::subclass::prelude::*;
use gstreamer as gst;
use parking_lot::Mutex;

use super::make;

#[derive(Clone, Copy, Default)]
struct Stood {
    /// The card's time when the signal went away.
    since: Option<gst::ClockTime>,
    /// How long it has stood still in all.
    total: gst::ClockTime,
}

#[derive(Default)]
pub struct CardClock(Mutex<Stood>);

#[glib::object_subclass]
impl ObjectSubclass for CardClock {
    const NAME: &'static str = "CerastreamCardClock";
    type Type = Clock;
    type ParentType = gst::SystemClock;
}

impl ObjectImpl for CardClock {}
impl GstObjectImpl for CardClock {}
impl SystemClockImpl for CardClock {}
impl ClockImpl for CardClock {
    fn internal_time(&self) -> gst::ClockTime {
        let stood = *self.0.lock();
        stood
            .since
            .unwrap_or_else(|| self.parent_internal_time() - stood.total)
    }
}

glib::wrapper! {
    pub struct Clock(ObjectSubclass<CardClock>)
        @extends gst::SystemClock, gst::Clock, gst::Object;
}

#[derive(Default)]
pub struct CardSource(OnceLock<Clock>);

#[glib::object_subclass]
impl ObjectSubclass for CardSource {
    const NAME: &'static str = "CerastreamCardSource";
    type Type = Source;
    type ParentType = gst::Bin;
}

impl ObjectImpl for CardSource {}
impl GstObjectImpl for CardSource {}
impl BinImpl for CardSource {}
impl ElementImpl for CardSource {
    fn provide_clock(&self) -> Option<gst::Clock> {
        self.0.get().map(|clock| clock.clone().upcast())
    }
}

glib::wrapper! {
    pub struct Source(ObjectSubclass<CardSource>)
        @extends gst::Bin, gst::Element, gst::Object;
}

#[derive(Clone)]
pub struct Card {
    clock: Clock,
    away: Arc<AtomicBool>,
}

impl Card {
    pub fn new() -> Self {
        Self {
            clock: glib::Object::new(),
            away: Arc::default(),
        }
    }

    /// A live tone from the card. Nothing arrives while the signal is away.
    pub fn source(&self) -> Result<gst::Element, EngineError> {
        let tone = make("audiotestsrc")?;
        tone.set_property("is-live", true);
        let pad = tone.static_pad("src").expect("tone pad");
        let away = Arc::clone(&self.away);
        pad.add_probe(gst::PadProbeType::BUFFER, move |_, _| {
            if away.load(Ordering::Relaxed) {
                gst::PadProbeReturn::Drop
            } else {
                gst::PadProbeReturn::Ok
            }
        });
        let source: Source = glib::Object::new();
        source.imp().0.set(self.clock.clone()).expect("one clock");
        source.set_element_flags(gst::ElementFlags::PROVIDE_CLOCK);
        source.add(&tone).expect("add tone");
        source
            .add_pad(&gst::GhostPad::with_target(&pad).expect("ghost pad"))
            .expect("source pad");
        Ok(source.upcast())
    }

    pub fn unplug(&self) {
        let now = self.clock.internal_time();
        self.clock.imp().0.lock().since = Some(now);
        self.away.store(true, Ordering::Relaxed);
    }

    /// The clock goes on where it stood.
    pub fn plug_in(&self) {
        let now = gst::SystemClock::obtain().internal_time();
        let mut stood = self.clock.imp().0.lock();
        if let Some(since) = stood.since.take() {
            stood.total = now - since;
        }
        drop(stood);
        self.away.store(false, Ordering::Relaxed);
    }
}
