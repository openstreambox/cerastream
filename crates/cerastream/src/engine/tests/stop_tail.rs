//! The stop tail — the three bounded drains that make a teardown end on an
//! access-unit boundary instead of wherever the unwind happened to land.
//!
//! What is provable WITHOUT hardware, and is proven here: that EOS actually
//! travels the graph and reaches the program sink before anything is torn down,
//! that the muxer flushes bytes it was holding when it does, and that each drain
//! is bounded, short-circuits when there is nothing to wait for, and never turns a
//! stop into an unbounded wait. What is NOT provable here is the decoder-visible
//! consequence — a real recording whose final access unit is complete — which is a
//! media property and is proven on the board with `ffmpeg -xerror`.

use std::sync::atomic::{AtomicI32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;

use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};

use crate::engine::egress::EgressHandles;
use crate::engine::teardown::{
    drain_egress_ring, drain_pipeline_eos, drain_send_buffer, DrainOutcome, DRAIN_EOS_MS,
    DRAIN_RING_MS, DRAIN_SEND_BUFFER_MS,
};

fn init_gst() {
    let _ = gst::init();
}

fn have(factory: &str) -> bool {
    init_gst();
    gst::ElementFactory::find(factory).is_some()
}

/// A transport whose reported send-buffer depth the test owns outright.
struct DepthTransport {
    depth: Arc<AtomicI32>,
    reports_depth: bool,
    stats_ok: bool,
    polls: Arc<AtomicUsize>,
}

impl DepthTransport {
    fn draining(from: i32) -> (Self, Arc<AtomicI32>, Arc<AtomicUsize>) {
        let depth = Arc::new(AtomicI32::new(from));
        let polls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                depth: Arc::clone(&depth),
                reports_depth: true,
                stats_ok: true,
                polls: Arc::clone(&polls),
            },
            depth,
            polls,
        )
    }
}

impl Transport for DepthTransport {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }

    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        Ok(payload.len())
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        self.polls.fetch_add(1, Ordering::Relaxed);
        if !self.stats_ok {
            return Err(TransportError::NotConnected);
        }
        Ok(TransportStats {
            rtt_ms: 1.0,
            send_rate_mbps: 1.0,
            send_buf_pkts: self
                .reports_depth
                .then(|| self.depth.load(Ordering::Relaxed)),
            pkt_send_loss: None,
            peer_feedback_packets: None,
            delivery: None,
        })
    }

    fn stop(&self) {}
}

// ---------------------------------------------------------------------------
// Stage 3 — the SRT send buffer
// ---------------------------------------------------------------------------

#[test]
fn the_send_buffer_drain_returns_as_soon_as_the_peer_has_acknowledged_everything() {
    let (transport, depth, polls) = DepthTransport::draining(4);
    let drop_to_zero = {
        let depth = Arc::clone(&depth);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            depth.store(0, Ordering::Relaxed);
        })
    };
    let started = Instant::now();
    let outcome = drain_send_buffer(&transport, Duration::from_millis(DRAIN_SEND_BUFFER_MS));
    let elapsed = started.elapsed();
    drop_to_zero.join().expect("helper thread");

    assert_eq!(outcome, DrainOutcome::Complete);
    assert!(
        polls.load(Ordering::Relaxed) > 1,
        "a non-empty send buffer must actually be polled, not assumed drained"
    );
    assert!(
        elapsed < Duration::from_millis(DRAIN_SEND_BUFFER_MS),
        "the drain must return on the condition, not on its deadline (took {elapsed:?})"
    );
}

#[test]
fn the_send_buffer_drain_is_bounded_when_the_peer_never_acknowledges() {
    let (transport, _depth, _polls) = DepthTransport::draining(9);
    let deadline = Duration::from_millis(60);
    let started = Instant::now();
    let outcome = drain_send_buffer(&transport, deadline);
    let elapsed = started.elapsed();

    assert_eq!(outcome, DrainOutcome::TimedOut);
    assert!(
        elapsed >= deadline && elapsed < deadline * 6,
        "a stuck send buffer must cost its deadline and no more (took {elapsed:?})"
    );
}

#[test]
fn a_transport_with_no_send_buffer_signal_is_skipped_rather_than_waited_on() {
    // RTMP and RIST both report `send_buf_pkts: None` — there is nothing to wait
    // for, and spending the deadline on them would slow every non-SRT stop.
    let transport = DepthTransport {
        depth: Arc::new(AtomicI32::new(7)),
        reports_depth: false,
        stats_ok: true,
        polls: Arc::new(AtomicUsize::new(0)),
    };
    let started = Instant::now();
    let outcome = drain_send_buffer(&transport, Duration::from_millis(DRAIN_SEND_BUFFER_MS));
    assert_eq!(
        outcome,
        DrainOutcome::Skipped("transport reports no send-buffer depth")
    );
    assert!(started.elapsed() < Duration::from_millis(50));
}

#[test]
fn an_already_dead_socket_is_skipped_rather_than_waited_on() {
    let transport = DepthTransport {
        depth: Arc::new(AtomicI32::new(7)),
        reports_depth: true,
        stats_ok: false,
        polls: Arc::new(AtomicUsize::new(0)),
    };
    let started = Instant::now();
    let outcome = drain_send_buffer(&transport, Duration::from_millis(DRAIN_SEND_BUFFER_MS));
    assert_eq!(
        outcome,
        DrainOutcome::Skipped("transport stats unavailable")
    );
    assert!(started.elapsed() < Duration::from_millis(50));
}

// ---------------------------------------------------------------------------
// Stage 2 — the catch-up ring's unsent tail
// ---------------------------------------------------------------------------

#[test]
fn the_ring_drain_waits_for_the_queued_tail_and_returns_when_it_is_gone() {
    let handles = EgressHandles::for_session(2_000, 6_000_000);
    handles.ring.push(&[0u8; 512], 0);
    handles.ring.push(&[1u8; 512], 0);
    assert_eq!(handles.ring.stats().backlog_chunks, 2);

    let worker = {
        let handles = handles.clone();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            std::thread::sleep(Duration::from_millis(15));
            while let Some(pending) = handles.ring.next_unsent(&mut buf, Duration::from_millis(5)) {
                handles.ring.commit_sent(pending.seq);
            }
        })
    };

    let started = Instant::now();
    let outcome = drain_egress_ring(&handles, Duration::from_millis(DRAIN_RING_MS));
    let elapsed = started.elapsed();
    handles.ring.close();
    worker.join().expect("worker thread");

    assert_eq!(outcome, DrainOutcome::Complete);
    assert_eq!(handles.ring.stats().backlog_chunks, 0);
    assert!(
        elapsed >= Duration::from_millis(10),
        "the drain must have actually waited for the tail (took {elapsed:?})"
    );
    assert!(elapsed < Duration::from_millis(DRAIN_RING_MS));
}

#[test]
fn the_ring_drain_is_bounded_when_nothing_is_consuming() {
    let handles = EgressHandles::for_session(2_000, 6_000_000);
    handles.ring.push(&[0u8; 512], 0);
    let deadline = Duration::from_millis(60);
    let started = Instant::now();
    let outcome = drain_egress_ring(&handles, deadline);
    let elapsed = started.elapsed();

    assert_eq!(outcome, DrainOutcome::TimedOut);
    assert!(
        elapsed >= deadline && elapsed < deadline * 6,
        "a stalled ring must cost its deadline and no more (took {elapsed:?})"
    );
}

#[test]
fn a_stop_during_an_outage_is_not_slowed_by_the_ring_drain() {
    // Nothing is leaving the socket while egress is down or the reconnect window
    // is spent, so waiting only spends the budget — this is what keeps a stop
    // during an outage exactly as fast as it was before the drain existed.
    for (label, arm) in [
        ("egress is down", "down"),
        ("reconnect window spent", "terminal"),
    ] {
        let handles = EgressHandles::for_session(2_000, 6_000_000);
        handles.ring.push(&[0u8; 512], 0);
        match arm {
            "down" => handles.down.store(true, Ordering::Release),
            _ => handles.terminal.store(true, Ordering::Release),
        }
        let started = Instant::now();
        let outcome = drain_egress_ring(&handles, Duration::from_millis(DRAIN_RING_MS));
        assert_eq!(outcome, DrainOutcome::Skipped(label));
        assert!(started.elapsed() < Duration::from_millis(50));
    }
}

#[test]
fn the_ring_drain_does_not_skip_a_pending_reconnect_result() {
    let handles = EgressHandles::for_session(2_000, 6_000_000);
    handles.ring.push(&[0u8; 512], 0);
    handles.down.store(true, Ordering::Release);
    handles.reconnect_in_flight.store(true, Ordering::Release);
    assert_eq!(
        drain_egress_ring(&handles, Duration::ZERO),
        DrainOutcome::TimedOut,
        "a socket can already be usable while egress still reports down"
    );
}

// ---------------------------------------------------------------------------
// Stage 1 — the EOS flush
// ---------------------------------------------------------------------------

struct EosFixture {
    pipeline: gst::Pipeline,
    sink: gst::Element,
    bytes: Arc<AtomicUsize>,
}

impl EosFixture {
    /// `videotestsrc → x264enc → mpegtsmux → appsink`: the shape of the real
    /// program tail, so the muxer and the encoder both hold state that ONLY an
    /// EOS makes them release.
    fn muxed() -> Option<Self> {
        if !have("videotestsrc") || !have("x264enc") || !have("mpegtsmux") || !have("appsink") {
            return None;
        }
        let pipeline = gst::parse::launch(
            "videotestsrc is-live=false ! video/x-raw,width=64,height=64,framerate=30/1 \
             ! x264enc key-int-max=30 ! mpegtsmux name=mux ! appsink name=sink sync=false",
        )
        .ok()?
        .downcast::<gst::Pipeline>()
        .ok()?;
        let sink = pipeline.by_name("sink")?;
        let appsink = sink.clone().downcast::<gst_app::AppSink>().ok()?;
        let bytes = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&bytes);
        appsink.set_property("emit-signals", false);
        appsink.set_callbacks(
            gst_app::AppSinkCallbacks::builder()
                .new_sample(move |s| {
                    let sample = s.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                    if let Some(buffer) = sample.buffer() {
                        counter.fetch_add(buffer.size(), Ordering::Relaxed);
                    }
                    Ok(gst::FlowSuccess::Ok)
                })
                .build(),
        );
        Some(Self {
            pipeline,
            sink,
            bytes,
        })
    }

    fn play_until_flowing(&self) -> bool {
        if self.pipeline.set_state(gst::State::Playing).is_err() {
            return false;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if self.bytes.load(Ordering::Relaxed) > 0 {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }
}

impl Drop for EosFixture {
    fn drop(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

#[test]
fn the_eos_flush_reaches_the_program_sink_and_releases_what_the_mux_was_holding() {
    let Some(fixture) = EosFixture::muxed() else {
        eprintln!("skipping: videotestsrc/x264enc/mpegtsmux/appsink not installed");
        return;
    };
    if !fixture.play_until_flowing() {
        eprintln!("skipping: fixture pipeline never produced a sample");
        return;
    }

    let appsink = fixture
        .sink
        .clone()
        .downcast::<gst_app::AppSink>()
        .expect("fixture sink is an appsink");
    assert!(
        !appsink.is_eos(),
        "a live pipeline must not already be at EOS — the fixture would prove nothing"
    );

    let before = fixture.bytes.load(Ordering::Relaxed);
    let outcome = drain_pipeline_eos(
        &fixture.pipeline,
        &fixture.sink,
        Instant::now() + Duration::from_millis(DRAIN_EOS_MS),
    )
    .expect("dispatch EOS");
    let after = fixture.bytes.load(Ordering::Relaxed);

    assert_eq!(
        outcome,
        DrainOutcome::Complete,
        "EOS must reach the program sink inside the flush budget"
    );
    assert!(appsink.is_eos());
    assert!(
        after > before,
        "the EOS flush must release the bytes the encoder and muxer were holding \
         ({before} -> {after}); without it they are discarded by the NULL transition"
    );
}

#[test]
fn the_eos_flush_is_bounded_when_the_graph_cannot_complete_it() {
    init_gst();
    // A pipeline that is not even PLAYING cannot carry an EOS to its sink; the
    // drain must give up on its deadline rather than park the whole teardown.
    let Some(sink) = gst::ElementFactory::make("appsink").build().ok() else {
        eprintln!("skipping: appsink not installed");
        return;
    };
    let src = gst::ElementFactory::make("fakesrc")
        .property("num-buffers", 0i32)
        .build()
        .expect("fakesrc is a core element");
    let pipeline = gst::Pipeline::new();
    pipeline.add_many([&src, &sink]).expect("add");
    src.link(&sink).expect("link");

    let appsink = sink
        .clone()
        .downcast::<gst_app::AppSink>()
        .expect("appsink downcast");
    // An unstarted appsink answers `is_eos()` truthfully only once it has run, so
    // pin the precondition rather than assuming it.
    if appsink.is_eos() {
        let outcome =
            drain_pipeline_eos(&pipeline, &sink, Instant::now() + Duration::from_millis(40))
                .expect("dispatch EOS");
        assert_eq!(
            outcome,
            DrainOutcome::Skipped("program sink already at EOS"),
            "a sink that can produce nothing is skipped, never waited on"
        );
        return;
    }
    let deadline = Duration::from_millis(40);
    let started = Instant::now();
    let outcome = drain_pipeline_eos(&pipeline, &sink, started + deadline).expect("dispatch EOS");
    let elapsed = started.elapsed();
    assert!(
        matches!(outcome, DrainOutcome::TimedOut | DrainOutcome::Skipped(_)),
        "unexpected outcome {outcome:?}"
    );
    assert!(elapsed < deadline * 6, "took {elapsed:?}");
    let _ = pipeline.set_state(gst::State::Null);
}

#[test]
fn a_program_sink_that_is_not_an_appsink_is_skipped_rather_than_waited_on() {
    init_gst();
    let pipeline = gst::Pipeline::new();
    let sink = gst::ElementFactory::make("fakesink")
        .build()
        .expect("fakesink is a core element");
    let started = Instant::now();
    let outcome = drain_pipeline_eos(
        &pipeline,
        &sink,
        started + Duration::from_millis(DRAIN_EOS_MS),
    )
    .expect("dispatch EOS");
    assert_eq!(
        outcome,
        DrainOutcome::Skipped("program sink is not an appsink")
    );
    assert!(started.elapsed() < Duration::from_millis(50));
}

// ---------------------------------------------------------------------------
// The budgets themselves
// ---------------------------------------------------------------------------

#[test]
fn the_three_drain_budgets_stay_inside_the_measured_live_switch_time() {
    // A live source switch / composition disable runs this same unwind and was
    // measured end to end at 1.991 s on real hardware. The three ceilings bound
    // what a PATHOLOGICAL stop adds to that; the healthy path returns on its
    // condition and costs a fraction of it (measured: 136-304 ms total, all of it
    // the EOS flush, with the ring and send-buffer stages at 0 ms). The sum must
    // stay far enough below 1.991 s that even the worst case is not a regression.
    let total = DRAIN_EOS_MS + DRAIN_RING_MS + DRAIN_SEND_BUFFER_MS;
    assert!(
        total <= 1_100,
        "the worst-case stop tail grew to {total} ms; that is a live-switch regression"
    );
}

#[test]
fn the_configured_tail_waits_and_egress_join_fit_the_teardown_budget() {
    // The same unwind runs inside `teardown_bounded`, whose budget CeraUI's
    // orchestrator sizes its own timeout from. The egress join already spends most
    // of it, so the drains must fit in what is left or an overrun becomes a
    // terminal transaction instead of a slower one.
    let declared = crate::engine::change_policy::ChangeDeadlines::PRODUCTION.teardown_ms;
    let worst = crate::engine::egress::EGRESS_JOIN_DEADLINE_MS
        + DRAIN_EOS_MS
        + DRAIN_RING_MS
        + DRAIN_SEND_BUFFER_MS;
    assert!(
        worst < declared,
        "configured waits sum to {worst} ms against the {declared} ms teardown budget"
    );
}
