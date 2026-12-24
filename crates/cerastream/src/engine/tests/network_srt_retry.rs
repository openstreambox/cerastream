//! While the publisher is away the gateway refuses every read of its path at
//! once. The engine must keep asking, but not as fast as the refusals come.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

use super::*;
use crate::engine::{network::splice_network_leg, platform_plan::PlatformPlan};

const AWAY: Duration = Duration::from_secs(2);
/// What `srt_retry` promises. Written out, so that a change there shows here.
const DIAL_INTERVAL: Duration = Duration::from_millis(200);

#[test]
fn an_absent_srt_publisher_is_asked_for_a_few_times_a_second_and_found_again() {
    let Some(gate) = Gate::start() else {
        return;
    };
    let session = session(gate.port);
    session.0.set_state(gst::State::Playing).unwrap();
    wait_for("the first refused dial", || gate.refused() > 0);

    let (before, since) = (gate.refused(), Instant::now());
    thread::sleep(AWAY);
    let (dials, away) = (gate.refused() - before, since.elapsed());
    // Measured, not `AWAY`: a busy machine wakes this thread late. One more dial
    // can fall on each edge of the count.
    let most = away.as_millis() / DIAL_INTERVAL.as_millis() + 2;
    assert!(
        (3..=most).contains(&u128::from(dials)),
        "{dials} dials in {away:?}"
    );

    let returned = Instant::now();
    gate.open.store(true, Ordering::Relaxed);
    wait_for("the publisher's return", || {
        gate.accepted.load(Ordering::Relaxed) > 0
    });
    let found = returned.elapsed();
    assert!(found < Duration::from_secs(1), "found after {found:?}");
}

#[test]
fn a_stop_does_not_wait_for_an_absent_srt_publisher() {
    let Some(gate) = Gate::start() else {
        return;
    };
    let session = session(gate.port);
    session.0.set_state(gst::State::Playing).unwrap();
    wait_for("a second refused dial", || gate.refused() > 1);
    let stop = Instant::now();
    session.0.set_state(gst::State::Null).unwrap();
    let took = stop.elapsed();
    assert!(took < Duration::from_secs(1), "stopped after {took:?}");
}

/// Reaches NULL on a failed assertion too, so that no reader outlives its test.
struct Session(gst::Pipeline);

impl Drop for Session {
    fn drop(&mut self) {
        let _ = self.0.set_state(gst::State::Null);
    }
}

/// The production SRT leg on a bare program pipeline.
fn session(port: u16) -> Session {
    let pipeline = gst::Pipeline::new();
    let make = |factory: &str| {
        let element = gst::ElementFactory::make(factory).build().unwrap();
        pipeline.add(&element).unwrap();
        element
    };
    let (switch, mux, sink) = (make("fallbackswitch"), make("mpegtsmux"), make("fakesink"));
    sink.set_property("async", false);
    switch.link(&sink).unwrap();
    splice_network_leg(
        &pipeline,
        &switch,
        &mux,
        &InputKind::SrtIngest { port },
        &"video/x-raw,width=1920,height=1080,framerate=30/1"
            .parse()
            .unwrap(),
        0,
        None,
        None,
        PlatformPlan::new(HardwareKind::Generic),
    )
    .unwrap();
    Session(pipeline)
}

/// A listener that turns callers away until it is opened.
struct Gate {
    port: u16,
    open: Arc<AtomicBool>,
    refused: Arc<AtomicU64>,
    accepted: Arc<AtomicU64>,
    pipeline: gst::Pipeline,
}

impl Gate {
    fn start() -> Option<Self> {
        gst::init().unwrap();
        for factory in [
            "srtsrc",
            "srtsink",
            "decodebin",
            "mpegtsmux",
            "fallbackswitch",
        ] {
            if gst::ElementFactory::find(factory).is_none() {
                eprintln!("SKIP SRT retry: '{factory}' unavailable");
                return None;
            }
        }
        // A free port can be taken before the listener binds it, so pick again.
        let gate = (0..5).find_map(|_| Self::listen());
        Some(gate.expect("no UDP port for the listener"))
    }

    fn listen() -> Option<Self> {
        let port = std::net::UdpSocket::bind("127.0.0.1:0")
            .and_then(|socket| socket.local_addr())
            .unwrap()
            .port();
        let pipeline = gst::Pipeline::new();
        let source = gst::ElementFactory::make("appsrc").build().unwrap();
        let sink = gst::ElementFactory::make("srtsink")
            .property("uri", format!("srt://127.0.0.1:{port}?mode=listener"))
            .property("authentication", true)
            .property("wait-for-connection", false)
            .property("async", false)
            .build()
            .unwrap();
        pipeline.add_many([&source, &sink]).unwrap();
        source.link(&sink).unwrap();
        let open = Arc::<AtomicBool>::default();
        let refused = Arc::<AtomicU64>::default();
        let accepted = Arc::<AtomicU64>::default();
        let (gate, turned_away) = (Arc::clone(&open), Arc::clone(&refused));
        let last = parking_lot::Mutex::new(None);
        sink.connect("caller-connecting", false, move |args| {
            let open = gate.load(Ordering::Relaxed);
            // SRT can ask twice about one dial. Each dial has its own port.
            let caller = args[1].get::<gst::glib::Object>().unwrap();
            let dial = Some(caller.property::<u32>("port"));
            if std::mem::replace(&mut *last.lock(), dial) != dial && !open {
                turned_away.fetch_add(1, Ordering::Relaxed);
            }
            Some(open.to_value())
        });
        let callers = Arc::clone(&accepted);
        sink.connect("caller-added", false, move |_| {
            callers.fetch_add(1, Ordering::Relaxed);
            None
        });
        let gate = Self {
            port,
            open,
            refused,
            accepted,
            pipeline,
        };
        gate.pipeline.set_state(gst::State::Playing).ok()?;
        Some(gate)
    }

    fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

fn wait_for(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "{what} never came");
        thread::sleep(Duration::from_millis(5));
    }
}
