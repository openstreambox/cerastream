//! Session teardown in ADR-0005 order. The retirement slot owns the native
//! worker and the deadline for acknowledging release.
//!
//! # The stop tail
//!
//! The unwind additionally ends the stream ON AN ACCESS-UNIT BOUNDARY. Three
//! stages of this path used to discard already-encoded bytes at whatever offset
//! the teardown happened to land on, and a decoder reading the result reports the
//! final access unit as damaged (`corrupt input packet` under `ffmpeg -xerror`;
//! `error while decoding MB <x> <y>` from the H.264 decoder, silence from HEVC's).
//! A truncation that lands ON an access-unit boundary decodes clean, so the
//! requirement is a boundary, not byte-for-byte delivery:
//!
//! 1. **the muxer** — `set_state(Null)` with no EOS discards whatever `mpegtsmux`
//!    had not yet pushed, mid-packet;
//! 2. **the catch-up ring** — `close()` makes the worker leave `next_unsent` at
//!    once, dropping any chunk still queued;
//! 3. **the SRT socket** — libsrt's LIVE-mode `SRTO_LINGER` default is `{0, 0}`
//!    (`srtcore/socketconfig.h`), so `srt_close()` skips the drain loop at
//!    `srtcore/core.cpp::closeInternal` entirely and discards the send buffer.
//!
//! Each is now preceded by a BOUNDED drain ([`DRAIN_EOS_MS`], [`DRAIN_RING_MS`],
//! [`DRAIN_SEND_BUFFER_MS`]). Bounded is the whole design: an unbounded EOS wait
//! parks teardown forever behind one wedged capture element, and this same unwind
//! is what a live config change (a source switch, a composition disable) runs
//! inside a deadline the orchestrator has published.
//!
//! **`SRTO_LINGER` is deliberately NOT set**, and the explicit
//! [`drain_send_buffer`] poll is what replaces it. Three reasons, in order of
//! weight: `l_linger` is an integer **seconds** field, so the smallest non-zero
//! value is 1 s — an order of magnitude past the budget this path has; it applies
//! to EVERY `srt_close`, including the reconnect path, where discarding the
//! buffer is CORRECT (the ring replays it) and a stall is actively harmful; and it
//! waits on exactly the same `m_pSndBuffer->getCurrBufSize()` counter that
//! `SRTO_SNDDATA` reports, which the transport already exposes as
//! [`TransportStats::send_buf_pkts`](cerastream_transport::TransportStats) — so
//! polling it costs nothing new and buys millisecond granularity plus a deadline
//! this module owns. (cerastream reaches libsrt through its own FFI, never a
//! GStreamer `srtsink`, so there is no element property in play here at all.)

use std::io;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;

use cerastream_transport::Transport;

use super::egress::EgressHandles;
use super::Session;

/// How long to wait for EOS to travel the graph and leave `mpegtsmux` with a
/// complete final access unit in the appsink.
///
/// This is the one budget the engine actually spends, because the wait IS the
/// hardware encoder handing back the frames it was holding — exactly the frames
/// the old NULL transition threw away. Measured on a Rock 5B+ over ten sessions
/// spanning 1080p30/60 and 2160p30/60, H.264 and H.265, the whole stage costs
/// **136–304 ms**, so the ceiling is ~2x the worst observed case. It is a
/// CEILING, not a delay: the common path returns the moment the sink reports EOS,
/// and the ceiling only binds when a wedged element means EOS is never coming.
///
/// It is deliberately the largest of the three. Sizing it at the typical cost
/// instead would re-truncate precisely the configurations that are slowest to
/// drain, which is the defect this exists to fix.
pub(crate) const DRAIN_EOS_MS: u64 = 600;

/// Allow native dispatch/observation more time than the media flush target.
/// The 304 ms Rock 5B+ maximum was not measured under representative load.
pub(in crate::engine) const NATIVE_EOS_LIMIT: Duration = Duration::from_millis(1_500);

/// How long to let the egress worker finish the chunks the EOS flush just handed
/// it. Short by construction: these are the last few kilobytes of one access
/// unit, and a link that cannot take them in this window is a link the longer
/// wait would not have saved either.
pub(crate) const DRAIN_RING_MS: u64 = 150;

/// How long to wait for libsrt's send buffer to empty before `srt_close`.
///
/// `SRTO_SNDDATA` counts packets the sender still holds, and a packet leaves that
/// buffer when the RECEIVER acknowledges it — so reaching zero is a delivery
/// receipt, not a hand-off to the kernel, and the floor is one ACK round trip
/// (SRT's ACK period is 10 ms). This is the largest of the three budgets for that
/// reason, and still inside "low hundreds of milliseconds".
pub(crate) const DRAIN_SEND_BUFFER_MS: u64 = 300;

/// Poll cadence shared by all three drains. Two milliseconds keeps the common
/// path's overshoot under the granularity of anything that measures it.
const DRAIN_POLL_MS: u64 = 2;

#[cfg(test)]
pub(in crate::engine) static SINK_PROBE_HOLDS: parking_lot::Mutex<
    Vec<(gst::Element, super::runner::seams::Hold)>,
> = parking_lot::Mutex::new(Vec::new());

/// What one bounded drain achieved. Carried (rather than a bare `bool`) so the
/// teardown log distinguishes "there was nothing to wait for" from "we gave up",
/// which are the two readings an operator needs to tell apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainOutcome {
    /// The condition was reached inside the deadline.
    Complete,
    /// The deadline expired with the condition unmet.
    TimedOut,
    /// There was nothing to drain, for a stated reason.
    Skipped(&'static str),
}

impl DrainOutcome {
    fn label(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::TimedOut => "TIMEOUT",
            Self::Skipped(reason) => reason,
        }
    }
}

/// Why [`drain_pipeline_eos`] returned without an outcome.
#[derive(Debug)]
pub(crate) enum EosUnconfirmed {
    /// The native work never started, or its thread ended without an outcome.
    Failed(io::Error),
    /// The native work is still under way and answers here when it returns.
    Late(mpsc::Receiver<DrainOutcome>),
}

impl From<io::Error> for EosUnconfirmed {
    fn from(error: io::Error) -> Self {
        Self::Failed(error)
    }
}

/// A teardown that did not prove release inside the caller's wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TeardownTimeout;

/// Poll for a drain outcome every [`DRAIN_POLL_MS`] until the budget elapses.
///
/// The outcome is checked BEFORE the first sleep, so a condition that is already
/// satisfied costs nothing — which is the common case for all three drains.
fn wait_until(
    deadline: Duration,
    mut outcome: impl FnMut() -> Option<DrainOutcome>,
    mut pause: impl FnMut(Duration),
) -> DrainOutcome {
    let start = Instant::now();
    let poll = Duration::from_millis(DRAIN_POLL_MS);
    loop {
        if let Some(outcome) = outcome() {
            return outcome;
        }
        if start.elapsed() >= deadline {
            return DrainOutcome::TimedOut;
        }
        pause(poll);
    }
}

/// Stage 1 — push EOS into the graph and wait, bounded, for the program appsink
/// to report it.
///
/// EOS is a DOWNSTREAM event, so `gst_bin_send_event` delivers it to the bin's
/// SOURCE elements and it then travels the whole graph. That is what makes
/// `mpegtsmux` flush a complete final access unit instead of leaving a partial
/// one behind when the NULL transition tears its pads down.
///
/// The appsink — not the bus — is the thing asked. The session's own `bus_loop`
/// owns that bus and is the only party allowed to pop it (the audio-level tap
/// rides the same drain), so a second reader here would race it for the message;
/// and `gst_app_sink_is_eos` answers the stronger question anyway, since it is
/// true only once no further sample can be pulled.
pub(crate) fn drain_pipeline_eos(
    pipeline: &gst::Pipeline,
    program_sink: &gst::Element,
    deadline: Instant,
) -> Result<DrainOutcome, EosUnconfirmed> {
    let Ok(appsink) = program_sink.clone().downcast::<gst_app::AppSink>() else {
        return Ok(DrainOutcome::Skipped("program sink is not an appsink"));
    };
    if Instant::now() >= deadline {
        return Ok(DrainOutcome::TimedOut);
    }
    let pipeline = pipeline.clone();
    let (complete, receipt) = mpsc::sync_channel(1);
    // Dispatch and every probe share native custody. Only the receipt can
    // authorize NULL; timeout must never start a state change on that graph.
    let _worker = thread::Builder::new()
        .name("program-eos".into())
        .spawn(move || {
            let mut drain = super::capture_eos::Drain::begin(&pipeline);
            let outcome = dispatch_eos(&pipeline, &appsink, &mut drain)
                .unwrap_or_else(|| observe_eos(&appsink, deadline));
            drop(drain);
            drop((pipeline, appsink));
            let _retirement = complete.send(outcome);
        })?;
    let extra = NATIVE_EOS_LIMIT.saturating_sub(Duration::from_millis(DRAIN_EOS_MS));
    match receipt.recv_timeout((deadline + extra).saturating_duration_since(Instant::now())) {
        Ok(outcome) => Ok(outcome),
        Err(mpsc::RecvTimeoutError::Timeout) => Err(EosUnconfirmed::Late(receipt)),
        Err(error) => Err(io::Error::other(error).into()),
    }
}

fn observe_eos(appsink: &gst_app::AppSink, deadline: Instant) -> DrainOutcome {
    while Instant::now() < deadline {
        #[cfg(test)]
        {
            let hold = {
                let mut holds = SINK_PROBE_HOLDS.lock();
                holds
                    .iter()
                    .position(|(sink, _)| sink == appsink.upcast_ref::<gst::Element>())
                    .map(|index| holds.swap_remove(index).1)
            };
            super::runner::seams::park(hold);
        }
        if appsink.is_eos() {
            return DrainOutcome::Complete;
        }
        thread::sleep(
            Duration::from_millis(DRAIN_POLL_MS)
                .min(deadline.saturating_duration_since(Instant::now())),
        );
    }
    DrainOutcome::TimedOut
}

fn dispatch_eos(
    pipeline: &gst::Pipeline,
    appsink: &gst_app::AppSink,
    drain: &mut super::capture_eos::Drain<'_>,
) -> Option<DrainOutcome> {
    if appsink.is_eos() {
        return Some(DrainOutcome::Skipped("program sink already at EOS"));
    }
    let sent = pipeline.send_event(gst::event::Eos::new());
    let replayed = drain.replay();
    (!(sent || replayed)).then_some(DrainOutcome::Skipped("pipeline refused the EOS event"))
}

/// Stage 2 — let the egress worker send the chunks the EOS flush just produced,
/// before [`CatchUpRing::close`](super::catchup::CatchUpRing::close) makes it
/// abandon them.
///
/// A pending result can rewind retained bytes, even with zero unsent chunks.
/// Do not treat the link or the backlog as settled until the worker applies it.
pub(crate) fn drain_egress_ring(handles: &EgressHandles, deadline: Duration) -> DrainOutcome {
    wait_until(
        deadline,
        || {
            // Clearing the flag publishes both the link decision and any rewind.
            if handles.finished.load(Ordering::Acquire) {
                Some(DrainOutcome::Complete)
            } else if handles.reconnect_in_flight.load(Ordering::Acquire) {
                None
            } else if handles.terminal.load(Ordering::Acquire) {
                Some(DrainOutcome::Skipped("reconnect window spent"))
            } else if handles.down.load(Ordering::Acquire) {
                Some(DrainOutcome::Skipped("egress is down"))
            } else {
                (handles.ring.stats().backlog_chunks == 0).then_some(DrainOutcome::Complete)
            }
        },
        |poll| {
            #[cfg(test)]
            handles.reach_ring_drain_checkpoint();
            thread::sleep(poll);
        },
    )
}

/// Stage 3 — wait, bounded, for libsrt to have the peer's acknowledgement for
/// everything it accepted, so `srt_close` has nothing left to discard.
///
/// A transport that reports no send-buffer depth (RTMP and RIST both do; the
/// field is SRT-specific) has no equivalent signal to wait on, and an errored
/// `stats()` means the socket is already gone — both are `Skipped`, never a spent
/// deadline.
pub(crate) fn drain_send_buffer(transport: &dyn Transport, deadline: Duration) -> DrainOutcome {
    wait_until(
        deadline,
        || match transport.stats() {
            Ok(stats) => match stats.send_buf_pkts {
                Some(depth) => (depth <= 0).then_some(DrainOutcome::Complete),
                None => Some(DrainOutcome::Skipped(
                    "transport reports no send-buffer depth",
                )),
            },
            Err(_) => Some(DrainOutcome::Skipped("transport stats unavailable")),
        },
        thread::sleep,
    )
}

impl Session {
    /// Fixture-only unwind for graphs not installed into the engine.
    #[cfg(test)]
    pub(crate) fn teardown(&mut self) {
        self.cancel_reconnect();
        let _ = self.unwind(None);
    }

    /// Tear the session down in the ADR-0005 order: stop the bitrate loop, bring
    /// the pipeline to NULL (which ends the appsink → transport sends), then close
    /// the transport, then stop the bus reader.
    ///
    /// Each of the three discard points is preceded by its bounded drain, so the
    /// stream ends on an access-unit boundary (see the module header).
    pub(super) fn teardown_retained(&mut self, kept: &super::mic_routes::CaptureRelease) -> bool {
        self.unwind(Some(kept))
    }

    fn unwind(&mut self, kept: Option<&super::mic_routes::CaptureRelease>) -> bool {
        let retain_egress = kept.is_some();
        let eos_started = Instant::now();
        let eos_budget = eos_started + Duration::from_millis(DRAIN_EOS_MS);
        let mut released = true;
        // First: no native step opens on this graph, and every admitted one ends.
        self.native.retire(retain_egress);
        // Before anything else: a re-bind in flight opens nothing more on this graph and
        // ends its waits while the steps below run.
        if let Some(mix) = &self.audio_mix {
            mix.retire();
            #[cfg(test)]
            mix.reach("before-program-eos");
        }
        // FIRST, while the graph is still whole: flush the encoder/muxer tail. The
        // control threads below feed no media — they drive properties and pads —
        // but the allocation router and the NULL transition both tear down the
        // very pads EOS has to travel, so the flush cannot come after them.
        let eos = match drain_pipeline_eos(&self.pipeline, &self.program_sink, eos_budget)
            .or_else(|unconfirmed| self.await_late_eos(unconfirmed, retain_egress))
        {
            Ok(outcome) => outcome,
            Err(error) => {
                // NULL would contend for the same native lock. Return the
                // still-owned session to its retirement slot for quarantine.
                cerastream_core::jlog!(
                    Error,
                    "teardown: native EOS work unconfirmed ({error}); skipping pipeline NULL"
                );
                return false;
            }
        };
        let eos_ms = eos_started.elapsed().as_millis();
        #[cfg(test)]
        if let Some(mix) = &self.audio_mix {
            mix.reach("after-program-eos");
        }

        if let Some(router) = self.allocation_router.as_ref() {
            router.close();
        }
        self.audio_stop.store(true, Ordering::Release);
        if let Some(h) = self.audio_thread.take() {
            released &= h.join().is_ok();
        }
        self.bitrate_stop.store(true, Ordering::Release);
        if let Some(h) = self.bitrate_thread.take() {
            released &= h.join().is_ok();
        }
        // The bus stop flag goes up BEFORE the NULL transition so the flush a
        // NULL transition produces cannot be re-published as a spurious
        // runtime_error after a clean stop; the join still happens last.
        self.bus_stop.store(true, Ordering::Release);
        // An open under way would add a capture to a graph already at NULL.
        if let Some(mix) = &self.audio_mix {
            mix.wait_opened();
        }
        if let Some(capture) = &self.mic_release {
            released &= capture.join_native();
        }
        let null_requested = if let Some(kept) = kept {
            kept.closing_camera_nodes(self.pipeline.upcast_ref(), |_| {
                verified_null(&self.pipeline)
            })
        } else {
            self.pipeline.set_state(gst::State::Null).is_ok()
        };
        if retain_egress && !null_requested {
            return false;
        }
        released &= null_requested;
        if let Some(mix) = &self.audio_mix {
            mix.close(&self.pipeline);
        }
        // The producer is stopped; retire the egress worker BEFORE closing the
        // transport. Order is load-bearing twice over: `transport.stop()` closes a
        // socket whose `SRTO_LINGER` is libsrt's LIVE-mode `{0, 0}` default and
        // DISCARDS whatever it still had buffered, so calling it under a live
        // worker throws away bytes the worker was about to account for; and the
        // join cannot keep the slot pending. The slot owns that deadline.
        // Closing the ring is what
        // makes the worker leave `next_unsent` at once — hence the drain first.
        let ring_started = Instant::now();
        let ring = drain_egress_ring(&self.egress, Duration::from_millis(DRAIN_RING_MS));
        let ring_ms = ring_started.elapsed().as_millis();
        self.egress.stop.store(true, Ordering::Release);
        self.egress.ring.close();
        #[cfg(test)]
        self.egress.reach_ring_drain_checkpoint();
        if let Some(h) = self.egress_thread.take() {
            #[cfg(test)]
            if !retain_egress {
                super::egress::join_bounded(
                    h,
                    &self.egress.finished,
                    Duration::from_millis(super::egress::EGRESS_JOIN_DEADLINE_MS),
                );
            } else {
                released &= h.join().is_ok();
            }
            #[cfg(not(test))]
            {
                released &= h.join().is_ok();
            }
        }
        let sndbuf_started = Instant::now();
        let sndbuf = drain_send_buffer(
            self.transport.as_ref(),
            Duration::from_millis(DRAIN_SEND_BUFFER_MS),
        );
        let sndbuf_ms = sndbuf_started.elapsed().as_millis();
        cerastream_core::jlog!(
            Info,
            "teardown: stop tail  eos={}/{eos_ms}ms  ring={}/{ring_ms}ms  sndbuf={}/{sndbuf_ms}ms",
            eos.label(),
            ring.label(),
            sndbuf.label()
        );
        self.transport.stop();
        if let Some(h) = self.bus_thread.take() {
            released &= h.join().is_ok();
        }
        released
    }

    /// EOS work past [`NATIVE_EOS_LIMIT`] holds the native locks NULL needs, so
    /// only its own receipt may continue this teardown. The wait runs on the
    /// slot's native thread. The slot's deadline does not end it: it publishes
    /// the quarantine, and a receipt after that no longer releases anything.
    fn await_late_eos(
        &self,
        unconfirmed: EosUnconfirmed,
        owned_by_slot: bool,
    ) -> io::Result<DrainOutcome> {
        let receipt = match unconfirmed {
            EosUnconfirmed::Failed(error) => return Err(error),
            EosUnconfirmed::Late(_) if !owned_by_slot => {
                return Err(io::ErrorKind::TimedOut.into());
            }
            EosUnconfirmed::Late(receipt) => receipt,
        };
        // The flush had its time. A stream asked to stop sends nothing more
        // while a wedged element decides when this returns.
        super::authority::StopMedia::from_session(self).close();
        cerastream_core::jlog!(
            Warning,
            "teardown: native EOS work still under way; media closed, waiting for its receipt"
        );
        receipt.recv().map_err(io::Error::other)
    }
}

/// Returning from the native request is not evidence that the graph released.
pub(super) fn verified_null(pipeline: &gst::Pipeline) -> bool {
    if pipeline.set_state(gst::State::Null).is_err() {
        return false;
    }
    let (result, current, _) = pipeline.state(gst::ClockTime::ZERO);
    result.is_ok() && current == gst::State::Null
}
