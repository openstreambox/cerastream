//! `Rtmp` — RTMP(S) egress (Task 26). Remuxes the encoded MPEG-TS stream to FLV and
//! publishes it to an RTMP server, behind the [`Transport`] trait (ADR-0001 §c).
//!
//! RTMP is reached via a separate output knob ([`crate::make_rtmp`]), NOT through
//! `relay_protocol` (whose enum is exactly `srtla | srt | rist`), so it is not wired into
//! [`make_transport`](crate::make_transport).
//!
//! # Pipeline
//!
//! `send()` pushes encoded MPEG-TS buffers into an `appsrc`; an internal GStreamer graph
//! demuxes and remuxes them to FLV and publishes via `rtmp2sink`:
//!
//! ```text
//! appsrc(video/mpegts) → tsdemux ┬─ queue → h264parse → flvmux ┬→ rtmp2sink
//!                                └─ queue → aacparse  ─────────┘   (or fakesink, mock)
//! ```
//!
//! `tsdemux` exposes its elementary streams on request pads, so the parser branches are
//! wired in a `pad-added` handler. `rtmp2sink` (gst-plugins-bad) owns the RTMP/RTMPS
//! handshake and FLV-tag framing; the appsink callback that drives `send()` stays
//! transport-blind, exactly as ADR-0001 requires ("framing is the impl's responsibility").
//!
//! # Codec limitation (honest)
//!
//! RTMP transports an **FLV** stream. FLV's standardised video codec is **H.264** (with
//! **AAC** audio); there is no portable, broadly-interoperable way to carry **H.265/HEVC**
//! over plain RTMP — the "enhanced RTMP" HEVC extensions are not universally accepted by
//! ingest servers. cerastream therefore publishes **H.264 + AAC only** over RTMP and does
//! not attempt an H.265-over-RTMP hack. H.265 egress stays on the SRT/SRTLA path.
//!
//! # TLS (RTMPS)
//!
//! An `rtmps://` URL selects TLS: `rtmp2sink` parses the scheme from the location URI and
//! performs the handshake. [`RtmpConfig::new`] records the `tls` flag from the URL scheme
//! for callers that want to introspect it; the URL scheme remains the source of truth.
//!
//! # Congestion signals
//!
//! RTMP rides TCP and exposes none of SRT's `CBytePerfMon` fields, so [`Transport::stats`]
//! reports an application-side egress-rate estimate only (`send_buf_pkts`/`pkt_send_loss`
//! are `None`, `rtt_ms` is `0.0`). The estimate is lock-free, honouring the ADR-0001
//! constraint that `stats()` never stalls the `send` thread that shares the transport.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use cerastream_core::graph::properties::CheckedPropertyExt;
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;

use crate::transport::{Transport, TransportConfig, TransportError, TransportStats};

/// RTMP(S) connection parameters. RTMP addresses an endpoint by a full stream URL
/// (`rtmp(s)://host[:port]/app/streamkey`), not the SRT host/port/stream-id triple, so it
/// carries its own config rather than reusing [`TransportConfig`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RtmpConfig {
    /// Full publish URL, e.g. `rtmp://host:1935/live/streamkey` or `rtmps://...`.
    pub url: String,
    /// TLS (RTMPS). Derived from the URL scheme by [`RtmpConfig::new`]; the URL scheme is
    /// authoritative — this flag is for caller introspection only.
    pub tls: bool,
}

impl RtmpConfig {
    /// Build a config from a publish URL, inferring `tls` from an `rtmps://` scheme.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        let url = url.into();
        let tls = url.starts_with("rtmps://");
        Self { url, tls }
    }
}

/// Where the remuxed FLV goes. `Fake` swaps `rtmp2sink` for a `fakesink`, exercising the
/// identical demux/remux graph with no network — used by the conformance harness and the
/// self-contained remux test.
#[derive(Clone, Debug)]
enum SinkKind {
    Rtmp(RtmpConfig),
    Fake,
}

const STATE_IDLE: u8 = 0;
const STATE_RUNNING: u8 = 1;
const STATE_STOPPED: u8 = 2;

struct Running {
    pipeline: gst::Pipeline,
    appsrc: gst_app::AppSrc,
}

/// RTMP(S) egress behind the [`Transport`] trait. One instance owns one GStreamer
/// pipeline; `send`/`stats` are safe to call concurrently (`send` pushes buffers, `stats`
/// reads atomics only).
pub struct Rtmp {
    sink: SinkKind,
    inner: Mutex<Option<Running>>,
    state: AtomicU8,
    bytes_sent: AtomicU64,
    /// Nanoseconds (relative to [`base`]) at which `start` last succeeded; `0` = unset.
    start_ns: AtomicU64,
}

/// Monotonic base so `stats()` can compute an egress rate without locking.
fn base() -> Instant {
    static BASE: OnceLock<Instant> = OnceLock::new();
    *BASE.get_or_init(Instant::now)
}

impl Rtmp {
    /// An RTMP(S) transport publishing to `cfg.url`. Lazy: it does not open the pipeline
    /// until [`Transport::start`], so the reconnect controller can `stop`/`start` it.
    #[must_use]
    pub fn new(cfg: RtmpConfig) -> Self {
        Self::with_sink(SinkKind::Rtmp(cfg))
    }

    /// A transport whose FLV output terminates in a `fakesink` (no network). Exercises the
    /// full demux/remux graph for conformance and remux tests.
    #[must_use]
    pub fn mock() -> Self {
        Self::with_sink(SinkKind::Fake)
    }

    fn with_sink(sink: SinkKind) -> Self {
        Self {
            sink,
            inner: Mutex::new(None),
            state: AtomicU8::new(STATE_IDLE),
            bytes_sent: AtomicU64::new(0),
            start_ns: AtomicU64::new(0),
        }
    }

    fn build_pipeline(&self) -> Result<Running, TransportError> {
        gst::init().map_err(|_| TransportError::Connect(-1))?;

        let make = |factory: &str| -> Result<gst::Element, TransportError> {
            gst::ElementFactory::make(factory)
                .build()
                .map_err(|_| TransportError::Connect(-2))
        };

        let caps = gst::Caps::builder("video/mpegts")
            .field("systemstream", true)
            .field("packetsize", 188i32)
            .build();
        let appsrc = gst_app::AppSrc::builder()
            .caps(&caps)
            .is_live(false)
            .block(true)
            .format(gst::Format::Bytes)
            .build();

        let tsdemux = make("tsdemux")?;
        let flvmux = make("flvmux")?;
        let property_error =
            |error: cerastream_core::graph::GraphError| TransportError::Property(error.to_string());
        flvmux
            .set_property_checked("streamable", true)
            .map_err(property_error)?;

        let sink = match &self.sink {
            SinkKind::Rtmp(cfg) => {
                let s = make("rtmp2sink")?;
                s.set_property_checked("location", cfg.url.as_str())
                    .map_err(property_error)?;
                if cfg.tls {
                    // URL scheme is authoritative; set explicitly for clarity.
                    s.set_property_from_str_checked("scheme", "rtmps")
                        .map_err(property_error)?;
                }
                s
            }
            SinkKind::Fake => {
                let s = make("fakesink")?;
                s.set_property_checked("sync", false)
                    .map_err(property_error)?;
                s.set_property_checked("async", false)
                    .map_err(property_error)?;
                s
            }
        };

        let pipeline = gst::Pipeline::with_name("rtmp-egress");
        pipeline
            .add_many([
                appsrc.upcast_ref::<gst::Element>(),
                &tsdemux,
                &flvmux,
                &sink,
            ])
            .map_err(|_| TransportError::Connect(-3))?;
        gst::Element::link_many([appsrc.upcast_ref::<gst::Element>(), &tsdemux])
            .map_err(|_| TransportError::Connect(-4))?;
        gst::Element::link_many([&flvmux, &sink]).map_err(|_| TransportError::Connect(-5))?;

        // tsdemux exposes elementary streams on request pads; wire each to the matching
        // parser → flvmux request pad as it appears.
        let flvmux_weak = flvmux.downgrade();
        let pipeline_weak = pipeline.downgrade();
        tsdemux.connect_pad_added(move |_demux, pad| {
            let (Some(flvmux), Some(pipeline)) = (flvmux_weak.upgrade(), pipeline_weak.upgrade())
            else {
                return;
            };
            let caps = pad.current_caps().unwrap_or_else(|| pad.query_caps(None));
            let Some(structure) = caps.structure(0) else {
                return;
            };
            let media = structure.name();
            let (parser_factory, flv_pad) = if media.starts_with("video") {
                ("h264parse", "video")
            } else if media.starts_with("audio") {
                ("aacparse", "audio")
            } else {
                return; // ignore non-A/V elementary streams
            };

            let (Ok(queue), Ok(parser)) = (
                gst::ElementFactory::make("queue").build(),
                gst::ElementFactory::make(parser_factory).build(),
            ) else {
                return;
            };
            if pipeline.add_many([&queue, &parser]).is_err() {
                return;
            }
            for e in [&queue, &parser] {
                let _ = e.sync_state_with_parent();
            }
            let Some(queue_sink) = queue.static_pad("sink") else {
                return;
            };
            if pad.link(&queue_sink).is_err() {
                return;
            }
            if gst::Element::link_many([&queue, &parser]).is_err() {
                return;
            }
            let (Some(parser_src), Some(mux_sink)) =
                (parser.static_pad("src"), flvmux.request_pad_simple(flv_pad))
            else {
                return;
            };
            let _ = parser_src.link(&mux_sink);
        });

        pipeline
            .set_state(gst::State::Playing)
            .map_err(|_| TransportError::Connect(-6))?;

        Ok(Running { pipeline, appsrc })
    }
}

impl Transport for Rtmp {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        // RTMP addressing comes from RtmpConfig; the SRT-shaped TransportConfig is unused
        // here (kept for trait uniformity). Idempotent: a second start is a no-op.
        let mut guard = self.inner.lock().expect("rtmp inner poisoned");
        if guard.is_some() {
            return Ok(());
        }
        let running = self.build_pipeline()?;
        *guard = Some(running);
        self.bytes_sent.store(0, Ordering::Relaxed);
        self.start_ns
            .store(base().elapsed().as_nanos() as u64, Ordering::Release);
        self.state.store(STATE_RUNNING, Ordering::Release);
        Ok(())
    }

    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        if self.state.load(Ordering::Acquire) != STATE_RUNNING {
            return Err(TransportError::NotConnected);
        }
        let appsrc = {
            let guard = self.inner.lock().expect("rtmp inner poisoned");
            match guard.as_ref() {
                Some(r) => r.appsrc.clone(),
                None => return Err(TransportError::NotConnected),
            }
        };
        let buffer = gst::Buffer::from_slice(payload.to_vec());
        appsrc
            .push_buffer(buffer)
            .map_err(|_| TransportError::Send(-1))?;
        self.bytes_sent
            .fetch_add(payload.len() as u64, Ordering::Relaxed);
        Ok(payload.len())
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        // Lock-free: RTMP/TCP exposes no SRT-style buffer/loss/RTT signals, so the only
        // live signal is an application-side egress-rate estimate from bytes pushed.
        if self.state.load(Ordering::Acquire) != STATE_RUNNING {
            return Err(TransportError::NotConnected);
        }
        let start_ns = self.start_ns.load(Ordering::Acquire);
        let bytes = self.bytes_sent.load(Ordering::Relaxed);
        let now_ns = base().elapsed().as_nanos() as u64;
        let send_rate_mbps = if now_ns > start_ns {
            let secs = (now_ns - start_ns) as f64 / 1e9;
            (bytes as f64 * 8.0) / secs / 1e6
        } else {
            0.0
        };
        Ok(TransportStats {
            rtt_ms: 0.0,
            send_rate_mbps,
            send_buf_pkts: None,
            pkt_send_loss: None,
            peer_feedback_packets: None,
            delivery: None,
        })
    }

    fn stop(&self) {
        let running = {
            let mut guard = self.inner.lock().expect("rtmp inner poisoned");
            guard.take()
        };
        self.state.store(STATE_STOPPED, Ordering::Release);
        if let Some(Running { pipeline, appsrc }) = running {
            // Drain: EOS lets flvmux finalize and rtmp2sink flush before teardown. Bounded
            // wait so stop() never blocks indefinitely.
            let _ = appsrc.end_of_stream();
            if let Some(bus) = pipeline.bus() {
                let _ = bus.timed_pop_filtered(
                    gst::ClockTime::from_seconds(5),
                    &[gst::MessageType::Eos, gst::MessageType::Error],
                );
            }
            let _ = pipeline.set_state(gst::State::Null);
        }
    }
}

impl Drop for Rtmp {
    fn drop(&mut self) {
        if self.state.load(Ordering::Acquire) == STATE_RUNNING {
            self.stop();
        }
    }
}
