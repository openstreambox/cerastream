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
use cerastream_core::graph::properties::CheckedPropertyExt;
use cerastream_core::preview::AudioLevel;
use cerastream_hal::HardwareKind;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::Event;
use cerastream_ipc::messages::{BalancerAlgorithm, StreamState};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportStats, PAYLOAD_FULL};

use crate::spool::DiskSpool;

use super::bitrate_bounds::LiveBitrateBounds;
use super::capture_rebind::bus_error::CaptureErrorRouter;
use super::catchup::CatchUpRing;
use super::egress::EgressHandles;
use super::encode::{floor_bitrate_kbps, link, make};
use super::meter_bridge::StreamingLevelTap;
use super::SwitchMetrics;

#[cfg(test)]
#[path = "tests/fallback_timing.rs"]
mod fallback_timing;

#[cfg(test)]
#[path = "tests/transport_bitrate.rs"]
mod transport_bitrate;

pub(crate) fn build_leg(
    pipeline: &gst::Pipeline,
    switch: &gst::Element,
    caps: &gst::Caps,
    index: usize,
    pattern: &str,
    platform: HardwareKind,
) -> Result<gst::Pad, EngineError> {
    let src = make("videotestsrc")?;
    src.set_property_checked("is-live", true)
        .map_err(property_error)?;
    src.set_property_from_str_checked("pattern", pattern)
        .map_err(property_error)?;
    let convert = make(if platform == HardwareKind::Rk3588 {
        "rgaconvert"
    } else {
        "videoconvert"
    })?;
    let scale = (platform != HardwareKind::Rk3588)
        .then(|| make("videoscale"))
        .transpose()?;
    let rate = make("videorate")?;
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
    let capsfilter = make("capsfilter")?;
    capsfilter
        .set_property_checked("caps", caps)
        .map_err(property_error)?;
    let queue = make("queue")?;

    let mut chain = vec![&src, &convert];
    chain.extend(scale.iter());
    chain.extend([&rate, &capsfilter, &queue]);
    for e in chain {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add leg element: {err}")))?;
    }
    link(&src, &convert)?;
    if let Some(scale) = &scale {
        link(&convert, scale)?;
        link(scale, &rate)?;
    } else {
        link(&convert, &rate)?;
    }
    link(&rate, &capsfilter)?;
    link(&capsfilter, &queue)?;

    let sink_pad = switch
        .request_pad_simple("sink_%u")
        .ok_or_else(|| EngineError::Internal("fallbackswitch denied a sink pad".to_string()))?;
    sink_pad
        .set_property_checked("priority", u32::try_from(index).unwrap_or(u32::MAX))
        .map_err(property_error)?;
    let queue_src = queue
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
/// observes a transport error, and never decides liveness, so a transport fault
/// can no longer pause the streaming task, kill the pipeline, or trigger the 3 s
/// `audio_actuator_loop` rebuild storm that came with it. Survivability is now
/// unconditional rather than a property of whether a disk spool happened to
/// exist.
///
/// `produced` is the session's PRODUCTION counter, and this boundary is the only
/// place it can honestly be taken: everything downstream of here has already been
/// filtered by whether the link happened to be up. It is deliberately NOT
/// [`cerastream_core::liveness::FrameLiveness`], which stays exclusively the
/// ADR-0009 egress/watchdog signal that only a delivered chunk advances.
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
/// and ONLY [`EgressOutcome::Sent`] is liveness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EgressOutcome {
    /// Delivered to the transport. The one outcome that records egress liveness.
    Sent,
    /// Absorbed by the disk spool sitting behind the RAM ring. The chunk left the
    /// ring's responsibility, but nothing reached the receiver — so it is NOT
    /// liveness, and the watchdog window keeps running.
    Absorbed,
    /// Neither delivered nor absorbed: the chunk stays retained in the ring and is
    /// replayed once the reconnect lands.
    Failed,
}

impl EgressOutcome {
    /// The historical boolean this function returned before ADR-0009 §5 split the
    /// three fused concerns apart: `true` iff the chunk left the ring's
    /// responsibility. The disk-spool coordination tests assert exactly the
    /// property they always did through it; production reads the variant, because
    /// only `Sent` is liveness.
    #[cfg(test)]
    pub(crate) fn disposed(self) -> bool {
        !matches!(self, Self::Failed)
    }
}

/// Egress ONE encoded MPEG-TS chunk, from the exclusive egress worker.
///
/// Never blocking on disk I/O beyond a single synchronous segment write (sub-ms
/// for the tens-of-KB chunks mpegtsmux emits to eMMC — and the worker is the only
/// writer, so the ordering is trivially correct):
///
///   * online (or no spool) — the common case, a single relaxed atomic load then
///     the unchanged `transport.send`;
///   * disk spool engaged (`is_engaged`) — divert the chunk to `/data` via
///     [`DiskSpool::try_spool`], the opt-in tier BEHIND the RAM ring;
///   * a live send that fails — engage that deeper tier if it exists, and signal
///     a reconnect either way.
///
/// `age` is how long ago the chunk was produced. The transport stamps the packets
/// with that time, so media that waited here isn't given a second full latency.
///
/// The caller (never the GStreamer streaming thread any more) decides what a
/// [`EgressOutcome::Failed`] means for retention; the pipeline is unaffected
/// by any of the three.
pub(crate) fn egress_chunk(
    chunk: &[u8],
    age: Duration,
    transport: &dyn Transport,
    spool: Option<&DiskSpool>,
    reconnect_request: &AtomicBool,
) -> EgressOutcome {
    if let Some(s) = spool {
        if s.is_engaged() {
            match s.try_spool(chunk) {
                Ok(Some(_)) => return EgressOutcome::Absorbed,
                // Disengaged between the fast-path load and the lock (a drain just
                // caught up): the ring is empty, so fall through and send live.
                Ok(None) => {}
                Err(e) => {
                    eprintln!("spool write failed: {e}");
                    return EgressOutcome::Absorbed;
                }
            }
        }
    }
    if let Err(e) = transport.send_at(chunk, age) {
        reconnect_request.store(true, Ordering::Release);
        if let Some(s) = spool {
            s.set_engaged(true);
            let _ = s.try_spool(chunk);
            return EgressOutcome::Absorbed;
        }
        let _ = e;
        return EgressOutcome::Failed;
    }
    EgressOutcome::Sent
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

/// The input rate the transport may count on, in percent of the encoder's target.
/// The other 10 % are audio and the MPEG-TS packaging. libsrt adds its overhead
/// for retransmissions on top.
///
/// Without this floor libsrt paces by the input of the last second. After a cut
/// or a rate step the encoder is ahead of that for a while, and the difference
/// waits in the send buffer.
const PACING_FLOOR_PERCENT: u64 = 110;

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
/// what the egress holds back. Nothing for a transport that keeps no account.
pub(crate) fn delivery_reading(
    stats: &TransportStats,
    egress: &EgressHandles,
    now_ms: u64,
) -> Option<Delivery> {
    let packets = stats.delivery?;
    Some(Delivery {
        connection: packets.connection,
        held: egress.down.load(Ordering::Relaxed),
        backlog_ms: egress.ring.backlog_age_ms(now_ms),
        oldest_unacked_ms: packets.oldest_unacked_ms,
        sent_pkts: packets.sent_pkts,
        retransmitted_pkts: packets.retransmitted_pkts,
        acked_pkts: packets.acked_pkts,
        dropped_pkts: packets.dropped_pkts,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn bitrate_loop(
    transport: Arc<dyn Transport>,
    mut apply_bitrate: impl FnMut(u32) -> Result<(), EngineError>,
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
    let mut live = bounds.get();
    let mut paced_kbps = 0;
    while !stop.load(Ordering::Relaxed) {
        let now = Instant::now();
        if next > now {
            thread::sleep(next - now);
        }
        next += interval;

        let current = bounds.get();
        if current != live {
            runner.update_bounds(current.min_bps_i32(), current.max_bps_i32());
            live = current;
        }
        let min_kbps = live.min_kbps;
        let cur_max = live.max_bps_i32();

        let Ok(ts) = transport.stats() else {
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
        let out = runner.step_with_delivery(&input, delivery.as_ref());
        let target_kbps = floor_bitrate_kbps((out.new_bitrate / 1000).max(0) as u32, min_kbps);
        if let Err(error) = apply_bitrate(target_kbps) {
            eprintln!("bitrate control disabled: {error}");
            break;
        }
        if target_kbps != paced_kbps {
            paced_kbps = target_kbps;
            let target_bps = u64::from(target_kbps) * 1_000;
            egress.target_bps.store(target_bps, Ordering::Relaxed);
            transport.set_target_rate(target_bps * PACING_FLOOR_PERCENT / 100);
        }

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
                    max_bitrate: (cur_max / 1000).max(0) as u32,
                });
            }
        }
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
                eprintln!("pipeline error: {} ({:?})", err.error(), err.debug());
                let publish = capture_errors.route(msg.src(), &err.error().to_string());
                if let (Some(bus), Some(event)) = (&bus, publish) {
                    bus.publish(event);
                }
            }
            // End-of-stream: the active source ended (capture unplugged, ingest
            // drained, upstream EOS). Surface it as a terminal status so subscribers
            // stop waiting on a feed that produces no further frames. Emit-only —
            // teardown/reconnect stays the supervisor's call (ADR-0002).
            gst::MessageView::Eos(_) => {
                eprintln!("pipeline EOS: active source ended");
                if let Some(bus) = &bus {
                    bus.publish(Event::status(StreamState::Idle, false, None));
                }
            }
            // The program-audio `level` tap (ADR-0007 §4's `Active` meter source).
            // This loop already owns the session bus, so it is the only place those
            // element messages can be read without a second, competing popper.
            gst::MessageView::Element(_) => {
                if let Some(level) = msg.structure().and_then(AudioLevel::from_structure) {
                    levels.note(level);
                }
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
