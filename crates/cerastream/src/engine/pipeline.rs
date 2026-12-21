//! Program-leg builder, appsink egress callback, switch-gap metering, and the
//! bitrate/bus control loops, extracted from the engine facade (E5, no behavior
//! change).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use parking_lot::Mutex;

use super::encode::property_error;
use cerastream_bitrate::{
    AdaptiveConfig, AimdConfig, BalancerKind, BalancerRunner, Config as BitrateConfig, Delivery,
    LinkStats,
};
use cerastream_core::config::Config;
use cerastream_core::graph::properties::{apply_properties, CheckedPropertyExt};
use cerastream_core::graph::ElementSpec;
use cerastream_hal::platform::{Provider, Slot};
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::Event;
use cerastream_ipc::messages::BalancerAlgorithm;
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportStats, PAYLOAD_FULL};

use crate::spool::DiskSpool;

use super::bitrate_bounds::LiveBitrateBounds;
use super::capture_rebind::bus_error::CaptureErrorRouter;
use super::catchup::CatchUpRing;
use super::egress::EgressHandles;
use super::encode::{floor_bitrate_kbps, link, make_from_spec};
use super::meter_bridge::StreamingLevelTap;
use super::platform_plan::PlatformPlan;
use super::SwitchMetrics;

#[cfg(test)]
#[path = "tests/fallback_timing.rs"]
mod fallback_timing;

#[cfg(test)]
#[path = "tests/transport_bitrate.rs"]
mod transport_bitrate;

pub(crate) fn synthetic_leg_plan(
    caps: &str,
    pattern: &str,
    plan: PlatformPlan,
) -> Vec<ElementSpec> {
    let src = ElementSpec::new("videotestsrc")
        .prop("is-live", "true")
        .prop("pattern", pattern);
    let normalize = match plan.provider(Slot::Normalize) {
        Ok(Provider::Element(decl)) => decl,
        _ => unreachable!("every built-in Normalize slot declares an element"),
    };
    let convert = ElementSpec::new(normalize.factory);
    let scale = normalize
        .needs_scaler
        .then(|| ElementSpec::new("videoscale"));
    let mut chain = vec![src, convert];
    chain.extend(scale);
    chain.extend([
        ElementSpec::new("videorate"),
        ElementSpec::caps(caps),
        ElementSpec::new("queue"),
    ]);
    chain
}

pub(crate) fn build_leg(
    pipeline: &gst::Pipeline,
    switch: &gst::Element,
    caps: &gst::Caps,
    index: usize,
    pattern: &str,
    plan: PlatformPlan,
) -> Result<gst::Pad, EngineError> {
    let chain = synthetic_leg_plan(&caps.to_string(), pattern, plan)
        .iter()
        .map(|spec| {
            let element = make_from_spec(spec)?;
            apply_properties(&element, spec).map_err(property_error)?;
            Ok(element)
        })
        .collect::<Result<Vec<_>, EngineError>>()?;
    let rate = &chain[chain.len() - 3];
    let clock = pipeline.downgrade();
    rate.static_pad("sink")
        .ok_or_else(|| EngineError::Internal("videorate has no sink pad".to_string()))?
        .add_probe(gst::PadProbeType::BUFFER, move |pad, probe| {
            let timestamp = clock.upgrade().and_then(|pipeline| {
                let now = pipeline.current_running_time()?;
                let event = pad.sticky_event::<gst::event::Segment>(0)?;
                event
                    .segment()
                    .downcast_ref::<gst::ClockTime>()?
                    .position_from_running_time(now)
            });
            if let (Some(timestamp), Some(buffer)) = (timestamp, probe.buffer_mut()) {
                // Synthetic frame-count PTS falls behind after backpressure or slow
                // rendering. Stamp ready time before videorate restores cadence;
                // changing the buffer header retains the converter's pixel memory.
                let buffer = buffer.make_mut();
                buffer.set_pts(timestamp);
                buffer.set_dts(gst::ClockTime::NONE);
            }
            gst::PadProbeReturn::Ok
        });
    for e in &chain {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add leg element: {err}")))?;
    }
    for pair in chain.windows(2) {
        link(&pair[0], &pair[1])?;
    }

    let sink_pad = switch
        .request_pad_simple("sink_%u")
        .ok_or_else(|| EngineError::Internal("fallbackswitch denied a sink pad".to_string()))?;
    sink_pad
        .set_property_checked("priority", u32::try_from(index).unwrap_or(u32::MAX))
        .map_err(property_error)?;
    let queue_src = chain[chain.len() - 1]
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("queue has no src pad".to_string()))?;
    queue_src
        .link(&sink_pad)
        .map_err(|e| EngineError::Internal(format!("link leg into switch: {e}")))?;
    Ok(sink_pad)
}

/// Meter the ≤2-frame switch gap: a buffer probe on the realized switcher's src
/// pad records the inter-buffer gap across a pending manual switch (the same
/// probe the hand-built terminal installed).
pub(crate) fn attach_switch_metrics(
    switch: &gst::Element,
    metrics: &Arc<Mutex<SwitchMetrics>>,
) -> Result<(), EngineError> {
    let switch_src = switch
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("fallbackswitch has no src pad".to_string()))?;
    let meter = Arc::clone(metrics);
    switch_src.add_probe(gst::PadProbeType::BUFFER, move |_, _| {
        let now = Instant::now();
        let mut m = meter.lock();
        if let Some((target, pre)) = m.pending.take() {
            let _ = target;
            m.last_gap_ms = Some(now.duration_since(pre).as_secs_f64() * 1000.0);
        }
        m.last_buffer = Some(now);
        gst::PadProbeReturn::Ok
    });
    Ok(())
}

/// Wire the program appsink to the session's catch-up ring.
///
/// ADR-0009 §5: the callback does ONE thing — a non-blocking bounded push onto
/// the ring — and always reports `Ok`. It never calls `transport.send`, never
/// observes a transport error, and never decides watchdog eligibility, so a transport fault
/// can no longer pause the streaming task, kill the pipeline, or trigger the 3 s
/// `audio_actuator_loop` rebuild storm that came with it. Survivability is now
/// unconditional rather than a property of whether a disk spool happened to
/// exist.
///
/// `produced` is the session's PRODUCTION counter, and this boundary is the only
/// place it can honestly be taken: everything downstream of here has already been
/// filtered by whether the link happened to be up. It is deliberately NOT
/// [`cerastream_core::liveness::FrameLiveness`], the ADR-0009 egress signal.
/// The ring also timestamps the producer push for watchdog supervision.
pub(crate) fn attach_appsink(
    sink: &gst::Element,
    ring: Arc<CatchUpRing>,
    produced: Arc<AtomicU64>,
    origin: Instant,
) -> Result<(), EngineError> {
    let appsink = sink
        .clone()
        .dynamic_cast::<gst_app::AppSink>()
        .map_err(|_| EngineError::Internal("program sink is not an AppSink".to_string()))?;
    appsink
        .set_property_checked("emit-signals", false)
        .map_err(property_error)?;
    appsink
        .set_property_checked("sync", false)
        .map_err(property_error)?;

    appsink.set_callbacks(
        gst_app::AppSinkCallbacks::builder()
            .new_sample(move |sink| {
                let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                if let Some(buffer) = sample.buffer() {
                    if let Ok(map) = buffer.map_readable() {
                        produced.fetch_add(1, Ordering::Relaxed);
                        ring.push(map.as_slice(), origin.elapsed().as_millis() as u64);
                    }
                }
                Ok(gst::FlowSuccess::Ok)
            })
            .build(),
    );
    Ok(())
}

/// What one chunk's trip through the egress seam actually achieved. The three
/// concerns `egress_chunk` used to fuse into one `bool` are now distinct
/// (ADR-0009 §5): survivability is unconditional, retention belongs to the ring,
/// and only bytes accepted by the transport count for liveness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EgressOutcome {
    /// The live send completed.
    Sent,
    /// Disk took responsibility for the unsent bytes, possibly after a live prefix.
    Absorbed,
    /// Neither delivered nor absorbed: the chunk stays retained in the ring and is
    /// replayed once the reconnect lands.
    Failed,
    /// No disk tier: keep the unaccepted suffix at the RAM cursor.
    Partial(usize),
    /// Stop closed admission; this is not a link outage.
    Stopped,
}

impl EgressOutcome {
    /// The historical boolean this function returned before ADR-0009 §5 split the
    /// three fused concerns apart: `true` iff the chunk left the ring's
    /// responsibility. The disk-spool coordination tests assert exactly the
    /// property they always did through it; production reads the variant.
    #[cfg(test)]
    pub(crate) fn disposed(self) -> bool {
        matches!(self, Self::Sent | Self::Absorbed)
    }
}

/// Egress ONE encoded MPEG-TS chunk, from the exclusive egress worker.
///
/// Never blocking on disk I/O beyond a single synchronous segment write (sub-ms
/// for the tens-of-KB chunks mpegtsmux emits to eMMC — and the worker is the only
/// writer, so the ordering is trivially correct):
///
///   * online: send live and track the accepted prefix for disk handoff;
///   * disk spool engaged (`is_engaged`) — divert the chunk to `/data` via
///     [`DiskSpool::try_spool`], the opt-in tier BEHIND the RAM ring;
///   * a live send that fails — engage that deeper tier if it exists, and signal
///     a reconnect either way.
///
/// The caller (never the GStreamer streaming thread any more) decides what a
/// [`EgressOutcome::Failed`] means for retention; the pipeline is unaffected
/// by any of the three.
pub(crate) fn egress_chunk_guarded(
    chunk: &[u8],
    gap: bool,
    spool: Option<&DiskSpool>,
    reconnect_request: &AtomicBool,
    closed: &AtomicBool,
    send: impl FnOnce() -> usize,
) -> EgressOutcome {
    let admit = || !closed.load(Ordering::Acquire);
    if !admit() {
        return EgressOutcome::Stopped;
    }
    if let Some(s) = spool {
        if s.is_engaged() {
            let stored = s.try_spool_while(chunk, gap, admit);
            if !admit() {
                return EgressOutcome::Stopped;
            }
            match stored {
                Ok(Some(_)) => return EgressOutcome::Absorbed,
                // Disengaged between the fast-path load and the lock (a drain just
                // caught up): the ring is empty, so fall through and send live.
                Ok(None) => {}
                Err(e) => {
                    cerastream_core::jlog!(Error, "spool write failed: {e}");
                    return EgressOutcome::Absorbed;
                }
            }
        }
    }
    if !admit() {
        return EgressOutcome::Stopped;
    }
    let sent = send();
    if sent == 0 || sent < chunk.len() {
        if !admit() {
            return EgressOutcome::Stopped;
        }
        if let Some(s) = spool {
            s.set_engaged(true);
            let result = s.try_spool_while(&chunk[sent..], gap, admit);
            if !admit() {
                return EgressOutcome::Stopped;
            }
            if let Err(e) = result {
                cerastream_core::jlog!(Error, "spool write failed: {e}");
            }
            reconnect_request.store(true, Ordering::Release);
            return EgressOutcome::Absorbed;
        }
        reconnect_request.store(true, Ordering::Release);
        return if sent == 0 {
            EgressOutcome::Failed
        } else {
            EgressOutcome::Partial(sent)
        };
    }
    EgressOutcome::Sent
}

#[cfg(test)]
pub(crate) fn egress_chunk(
    chunk: &[u8],
    spool: Option<&DiskSpool>,
    reconnect_request: &AtomicBool,
    send: impl FnOnce() -> bool,
) -> EgressOutcome {
    egress_chunk_guarded(
        chunk,
        false,
        spool,
        reconnect_request,
        &AtomicBool::new(false),
        || if send() { chunk.len() } else { 0 },
    )
}
/// Wait briefly for the post-switch buffer so the switch gap is measured before
/// the IPC reply returns (the gap is reported on stderr for the E2E gate).
pub(crate) fn wait_switch_gap(metrics: &Arc<Mutex<SwitchMetrics>>) -> Option<f64> {
    let deadline = Instant::now() + Duration::from_millis(500);
    loop {
        {
            let m = metrics.lock();
            if m.pending.is_none() {
                return m.last_gap_ms;
            }
        }
        if Instant::now() >= deadline {
            return metrics.lock().last_gap_ms;
        }
        thread::sleep(Duration::from_millis(2));
    }
}

/// A rate saved before standby is trusted for this long; past it the link may
/// have changed and the controller starts at the ceiling, as before.
const STANDBY_SEED_TTL_MS: u64 = 60_000;

/// The rate to resume from on leaving standby: the saved live rate, if standby
/// began at most [`STANDBY_SEED_TTL_MS`] ago.
fn standby_seed(
    last_live_bps: Option<i32>,
    standby_since_ms: Option<u64>,
    now_ms: u64,
) -> Option<i32> {
    let fresh =
        standby_since_ms.is_some_and(|since| now_ms.saturating_sub(since) <= STANDBY_SEED_TTL_MS);
    last_live_bps.filter(|_| fresh)
}

/// Stamp the start of a standby the first time a tick sees it; later ticks keep
/// the first stamp.
fn note_standby_entry(since_ms: &mut Option<u64>, standby: bool, now_ms: u64) {
    if standby {
        since_ms.get_or_insert(now_ms);
    }
}
/// The input rate the transport may count on, in percent of the encoder's target.
/// The other 10 % are audio and the MPEG-TS packaging. libsrt adds its overhead
/// for retransmissions on top.
///
/// Without this floor libsrt paces by the input of the last second. After a cut
/// or a rate step the encoder is ahead of that for a while, and the difference
/// waits in the send buffer.
const PACING_FLOOR_PERCENT: u64 = 110;

pub(crate) fn pacing_floor_kbps(target_kbps: u32) -> u32 {
    let kbps = u64::from(target_kbps) * PACING_FLOOR_PERCENT / 100;
    u32::try_from(kbps).unwrap_or(u32::MAX)
}

/// What the bitrate control has to know about one session's connection. It comes
/// from the start request: the config file only holds the defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LinkShape {
    /// The latency the connection asks for, after the receiver's ceiling.
    pub(crate) latency_ms: i32,
    /// Media bytes in one packet, on average.
    pub(crate) packet_bytes: i32,
}

impl LinkShape {
    pub(crate) fn of(cfg: &TransportConfig) -> Self {
        Self {
            latency_ms: cfg.resolve_latency().applied,
            packet_bytes: (PAYLOAD_FULL / cfg.packets_per_chunk()) as i32,
        }
    }
}

/// What became of the media so far: the transport's account of its packets, and
/// the backlog ahead of it. Nothing while the transport has no account.
pub(crate) fn delivery_reading(
    stats: &TransportStats,
    egress: &EgressHandles,
    now_ms: u64,
) -> Option<Delivery> {
    let packets = stats.delivery?;
    Some(Delivery {
        connection: packets.connection,
        backlog_ms: egress.ring.backlog_age_ms(now_ms),
        oldest_unacked_ms: packets.oldest_unacked_ms,
        sent_pkts: packets.sent_pkts,
        retransmitted_pkts: packets.retransmitted_pkts,
        acked_pkts: packets.acked_pkts,
        dropped_pkts: packets.dropped_pkts,
    })
}

/// What one tick of the bitrate loop hands the encoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// The controller's new target.
    Target(u32),
    /// A tick without stats: the target in force, clamped to the bounds of the
    /// moment. It is not a new target, so a standby clamp ends with the standby.
    Reapply(u32),
}

impl Step {
    pub(crate) fn kbps(self) -> u32 {
        match self {
            Self::Target(kbps) | Self::Reapply(kbps) => kbps,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn bitrate_loop(
    transport: Arc<dyn Transport>,
    mut apply_bitrate: impl FnMut(Step) -> Result<(), EngineError>,
    running_target: impl Fn() -> Option<u32>,
    mut runner: BalancerRunner,
    bounds: Arc<LiveBitrateBounds>,
    egress: EgressHandles,
    bus: Option<EventBus>,
    origin: Instant,
    stop: Arc<AtomicBool>,
) {
    let interval = Duration::from_millis(20);
    let mut next = Instant::now() + interval;
    let mut last_pub = Instant::now();
    // BOTH halves are re-read every tick from the one shared word: a min-only
    // reload used to update the session and never reach the running balancer,
    // because the floor was copied in once at spawn time (see `bitrate_bounds`).
    let mut live = None;
    // The last rate the stream filled outside standby, and when the current standby began
    // (ms since `origin`). Leaving standby resumes from that rate, so a short
    // standby does not restart the controller at the ceiling and collapse it.
    let mut last_live_bps: Option<i32> = None;
    let mut standby_since_ms: Option<u64> = None;
    while !stop.load(Ordering::Relaxed) {
        let now = Instant::now();
        if next > now {
            thread::sleep(next - now);
        }
        next += interval;

        // Before the stats read: a failed read skips the tick, and an entry first
        // seen at the next readable tick would make the saved rate look younger
        // than it is.
        note_standby_entry(
            &mut standby_since_ms,
            bounds.snapshot().1.is_some(),
            origin.elapsed().as_millis() as u64,
        );
        let Ok(ts) = transport.stats() else {
            // A reconnect can fail reads for seconds while the encoder still codes:
            // its burst guard must keep watching the picture. The controller does
            // not step without stats, so the target in force goes on: the last one
            // this loop or a live command set, read under the writer lock so a
            // command's newer target is never overwritten. It stays inside the
            // bounds now in force (standby's floor included).
            let writer = bounds.writer.lock();
            if let Some(last) = running_target() {
                let (current, _) = bounds.snapshot();
                let target = floor_bitrate_kbps(last.min(current.max_kbps), current.min_kbps);
                if let Err(error) = apply_bitrate(Step::Reapply(target)) {
                    cerastream_core::jlog!(Error, "bitrate control disabled: {error}");
                    break;
                }
                egress.set_target_kbps(target);
            }
            drop(writer);
            continue;
        };
        let stats = LinkStats {
            rtt_ms: ts.rtt_ms,
            snd_buf: ts.send_buf_pkts.unwrap_or(0).max(0) as u64,
            send_rate_mbps: ts.send_rate_mbps,
            loss: ts.pkt_send_loss,
            // Acknowledged packets reach the controller as `Delivery` below.
            ack_total: 0,
        };
        let now_ms = origin.elapsed().as_millis() as u64;
        let (input, _warnings) = stats.into_balancer_input(now_ms);
        let delivery = delivery_reading(&ts, &egress, now_ms);
        let mut writer = bounds.writer.lock();
        let pending = writer.take();
        let (current, standby_ceiling) = bounds.snapshot();
        let standby = standby_ceiling.is_some();
        if pending.is_some() || live != Some((current, standby)) {
            let min = current.min_bps_i32();
            let max = current.max_bps_i32();
            match live {
                Some((_, false)) if !standby => {
                    if let Some(clamp) = pending.filter(|range| *range != current) {
                        runner.retune(clamp.min_bps_i32(), clamp.max_bps_i32());
                    }
                    runner.retune(min, max);
                }
                Some((_, true)) if !standby => {
                    let seed = standby_seed(last_live_bps, standby_since_ms, input.timestamp);
                    runner.resume(min, max, seed, input.timestamp);
                }
                _ => {
                    // Initial snapshot, standby entry and edits made during standby
                    // start a fresh run.
                    note_standby_entry(&mut standby_since_ms, standby, input.timestamp);
                    runner.update_bounds(min, max);
                }
            }
            live = Some((current, standby));
        }
        if !standby {
            // Also drops the stamp of a standby that ended before any tick
            // could read stats during it.
            standby_since_ms = None;
        }
        let min_kbps = current.min_kbps;
        let held = egress.down.load(Ordering::Relaxed);
        let out = runner.step_with_delivery(&input, delivery.as_ref(), held);
        let target_kbps = floor_bitrate_kbps((out.new_bitrate / 1000).max(0) as u32, min_kbps);
        if !standby {
            // The camera is dark for seconds before the program leaves it. What the
            // target did meanwhile was never tried.
            last_live_bps = Some(kbps_to_bps_i32(target_kbps).min(runner.proven_bps()));
        }
        if let Err(error) = apply_bitrate(Step::Target(target_kbps)) {
            cerastream_core::jlog!(Error, "bitrate control disabled: {error}");
            break;
        }
        egress.set_target_kbps(target_kbps);
        // A live edit can publish its own event as soon as the writer is
        // released. Publish this tick first, before potentially slow pacing.
        if now.duration_since(last_pub) >= Duration::from_millis(1000) {
            last_pub = now;
            if let Some(bus) = &bus {
                bus.publish(Event::SrtStats {
                    seq: 0,
                    rtt_ms: ts.rtt_ms,
                    send_buffer: i64::from(ts.send_buf_pkts.unwrap_or(0)),
                    pkt_loss: ts.pkt_send_loss.unwrap_or(0) as f64,
                });
                bus.publish(Event::Bitrate {
                    seq: 0,
                    current_bitrate: target_kbps,
                    max_bitrate: standby_ceiling.unwrap_or(current.max_kbps),
                });
            }
        }
        drop(writer);
        // SRT paces at 1.2 x max(floor, measured input). Following the target down
        // keeps a weak bond's retransmissions within what the controller allows.
        transport.set_input_rate_floor(pacing_floor_kbps(target_kbps));
    }
}

pub(crate) fn bus_loop(
    gst_bus: gst::Bus,
    bus: Option<EventBus>,
    levels: StreamingLevelTap,
    capture_errors: CaptureErrorRouter,
    stop: Arc<AtomicBool>,
) {
    while !stop.load(Ordering::Acquire) {
        let Some(msg) = gst_bus.timed_pop(gst::ClockTime::from_mseconds(200)) else {
            continue;
        };
        match msg.view() {
            // An error scoped to ONE capture leg, while another capture leg is
            // still live, degrades through the same teardown/tracking/notice path
            // the hotplug rebind uses (Todo 35) instead of alarming the operator
            // with a raw GStreamer string they can do nothing about. Everything
            // else — including a leg that is the only remaining real source —
            // still surfaces the generic error unchanged.
            gst::MessageView::Error(err) => {
                cerastream_core::jlog!(
                    Error,
                    "pipeline error: {} ({:?})",
                    err.error(),
                    err.debug()
                );
                let publish = capture_errors.route(msg.src(), &err.error().to_string());
                if let (Some(bus), Some(event)) = (&bus, publish) {
                    bus.publish(event);
                }
            }
            // A program EOS that was not contained by a capture boundary is
            // terminal. Ignore it if the graph has already lost authority.
            gst::MessageView::Eos(_) => {
                cerastream_core::jlog!(Info, "pipeline EOS");
                if let Some(bus) = &bus {
                    capture_errors.publish_eos(&gst_bus, bus);
                }
            }
            // The program-audio `level` tap (ADR-0007 §4's `Active` meter source).
            // This loop already owns the session bus, so it is the only place those
            // element messages can be read without a second, competing popper.
            gst::MessageView::Element(message) => {
                if message
                    .structure()
                    .is_some_and(|s| s.has_name(super::network::INGEST_ENDED))
                {
                    if let Some(event) = capture_errors.route_ingest_end(msg.src()) {
                        if let Some(bus) = &bus {
                            bus.publish(event);
                        }
                    }
                }
                levels.note_message(&msg);
            }
            _ => {}
        }
    }
}

pub(crate) fn kbps_to_bps_i32(kbps: u32) -> i32 {
    i32::try_from(u64::from(kbps) * 1000).unwrap_or(i32::MAX)
}

pub(crate) fn bitrate_config(
    cfg: &Config,
    min_kbps: u32,
    max_kbps: u32,
    algo: BalancerAlgorithm,
) -> BitrateConfig {
    BitrateConfig {
        min_bitrate: min_kbps as i32,
        max_bitrate: max_kbps as i32,
        balancer: match algo {
            BalancerAlgorithm::Adaptive => BalancerKind::Adaptive,
            BalancerAlgorithm::Fixed => BalancerKind::Fixed,
            BalancerAlgorithm::Aimd => BalancerKind::Aimd,
        },
        srt_latency: cfg.srt.latency as i32,
        adaptive: AdaptiveConfig {
            incr_step: cfg.adaptive.incr_step as i32,
            decr_step: cfg.adaptive.decr_step as i32,
            incr_interval: cfg.adaptive.incr_interval as i32,
            decr_interval: cfg.adaptive.decr_interval as i32,
            loss_threshold: cfg.adaptive.loss_threshold,
        },
        aimd: AimdConfig {
            incr_step: cfg.aimd.incr_step as i32,
            decr_mult: cfg.aimd.decr_mult,
            incr_interval: cfg.aimd.incr_interval as i32,
            decr_interval: cfg.aimd.decr_interval as i32,
        },
    }
}
