//! The `Transport` trait and its data types — the single encoder↔transport seam
//! (ADR-0001 §c). The encoder side (the appsink callback) and the bitrate
//! controller (the 20 ms loop) only ever see `dyn Transport`; they never name a
//! concrete transport.

use std::fmt;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use crate::reconnect::ReconnectEpisode;

/// Full SRT payload: 7 MPEG-TS packets (188 × 7). ceracoder's default chunk.
pub const PAYLOAD_FULL: usize = 1316;
/// Reduced SRT payload: 6 MPEG-TS packets (188 × 6). ceracoder's `-r` mode.
pub const PAYLOAD_REDUCED: usize = 1128;
/// One MPEG-TS packet. The SRT payload stays a whole multiple of this so a TS
/// packet is never split across two SRT packets.
pub const TS_PACKET_BYTES: usize = 188;
/// SRT FEC packet-filter header overhead, in bytes. The FEC filter's
/// `extraSize()` returns 4 (count of 32-bit words) — 16 bytes — which `libsrt`
/// subtracts from the allowed `SRTO_PAYLOADSIZE` when a packet filter is set
/// (`srt/docs/features/packet-filtering-and-fec.md` §828-837).
pub const FEC_OVERHEAD_BYTES: usize = 16;
/// Default SRT latency, matching ceracoder's `-l` default.
pub const DEFAULT_LATENCY_MS: i32 = 2000;

/// The operator-requested SRT latency resolved against the receiver-advertised
/// maximum (`min(requested, latency_max_ms)`). `clamped` is `true` when the
/// request exceeded the cap, so the connect path can report the negotiation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedLatency {
    /// The operator-requested latency (ms).
    pub requested: i32,
    /// The latency actually applied to `SRTO_LATENCY` (ms), post-clamp.
    pub applied: i32,
    /// `true` when the request was clamped down to the receiver max.
    pub clamped: bool,
}

/// Distilled congestion snapshot the bitrate controller consumes. Modelled on the
/// SRT `CBytePerfMon` (`SRT_TRACEBSTATS`) fields ceracoder's balancers already use;
/// a field a transport cannot supply is `None` (e.g. RTMP has no SRT send buffer).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TransportStats {
    /// SRT `msRTT`.
    pub rtt_ms: f64,
    /// SRT `mbpsSendRate`.
    pub send_rate_mbps: f64,
    /// `SRTO_SNDDATA` — the primary send-buffer-depth signal.
    pub send_buf_pkts: Option<i32>,
    /// SRT `pktSndLossTotal` (delta, `srt_bstats(clear=1)`).
    pub pkt_send_loss: Option<i64>,
    /// Cumulative received SRT ACK + NAK packets; peer activity, not delivery proof.
    pub peer_feedback_packets: Option<u64>,
    /// What became of the packets handed over so far. `None` when the transport
    /// doesn't account for individual packets.
    pub delivery: Option<DeliveryStats>,
}

/// Packet accounting of one socket. Every counter starts at 0 with the socket.
///
/// The counters are read one after the other while packets move. They are read in
/// an order that makes `acked_pkts` err low, so it never claims a delivery that
/// hasn't happened. It can go back by a few packets from one reading to the next
/// for the same reason. Only `connection` tells that the socket was replaced.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeliveryStats {
    /// Which socket this is about. Another value means another socket.
    pub connection: u64,
    /// Original packets put on the wire, without retransmissions.
    pub sent_pkts: u64,
    /// Retransmitted packets put on the wire.
    pub retransmitted_pkts: u64,
    /// Packets the peer acknowledged: accepted ones that neither wait in the send
    /// buffer nor were dropped there.
    pub acked_pkts: u64,
    /// Packets the sender gave up on because they were too late.
    pub dropped_pkts: u64,
    /// How long ago the oldest packet without an acknowledgement was produced, in
    /// ms. 0 when nothing is outstanding.
    pub oldest_unacked_ms: u64,
}

/// Connection parameters shared by every SRT-family transport.
///
/// `payload_size` selects ceracoder's full (`1316`, 7 TS) or reduced (`1128`,
/// 6 TS, `-r`) chunking. `stream_id` maps to `SRTO_STREAMID` and is stable across
/// reconnects (see `docs/notes/cloud-obs-compat.md` §5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportConfig {
    pub host: String,
    pub port: u16,
    pub stream_id: Option<String>,
    pub latency_ms: i32,
    /// Receiver-advertised latency ceiling (ms). When `Some`, `latency_ms` is
    /// clamped to it before reaching `SRTO_LATENCY` (see [`Self::resolve_latency`]).
    /// `None` ⇒ no cap (the operator value is used verbatim).
    pub latency_max_ms: Option<u32>,
    pub payload_size: usize,
    /// SRT FEC packet-filter config string (the sender full config, e.g.
    /// `fec,layout:staircase,rows:10,cols:10,arq:onreq`). `None` ⇒ FEC off.
    /// Applied to `SRTO_PACKETFILTER` ONLY when [`Self::receiver_supports_fec`]
    /// is also `true` (see [`Self::fec_filter`]).
    pub fec: Option<String>,
    /// Whether the receiver is affirmatively known to support FEC. The device is
    /// the SRT initiator, so a packet filter set against an unknown/manual
    /// receiver risks a hard `SRT_REJ_FILTER` reject — FEC is therefore gated on
    /// this capability flag (G2). Default `false`.
    pub receiver_supports_fec: bool,
}

impl TransportConfig {
    /// A config aimed at `host:port` with ceracoder's defaults (2000 ms latency,
    /// full 1316-byte payload, no stream id).
    #[must_use]
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            stream_id: None,
            latency_ms: DEFAULT_LATENCY_MS,
            latency_max_ms: None,
            payload_size: PAYLOAD_FULL,
            fec: None,
            receiver_supports_fec: false,
        }
    }

    /// A loopback config — `127.0.0.1:port` — the exact endpoint shape
    /// `SrtlaFeed` aims at `srtla_send`'s listen port (ADR-0001 §b).
    #[must_use]
    pub fn loopback(port: u16) -> Self {
        Self::new("127.0.0.1", port)
    }

    /// Set `SRTO_STREAMID`.
    #[must_use]
    pub fn with_stream_id(mut self, stream_id: impl Into<String>) -> Self {
        self.stream_id = Some(stream_id.into());
        self
    }

    /// Set `SRTO_LATENCY` (ms).
    #[must_use]
    pub fn with_latency_ms(mut self, latency_ms: i32) -> Self {
        self.latency_ms = latency_ms;
        self
    }

    /// Set the receiver-advertised latency ceiling (ms). A configured
    /// `latency_ms` above this is clamped down to it at connect time.
    #[must_use]
    pub fn with_latency_max_ms(mut self, max_ms: u32) -> Self {
        self.latency_max_ms = Some(max_ms);
        self
    }

    /// Resolve the operator-requested `latency_ms` against `latency_max_ms`.
    ///
    /// Latency is a CONTINUOUS value (not a discrete bucket): any `latency_ms`
    /// passes through unchanged unless a receiver cap is set and the request
    /// exceeds it, in which case it is clamped to the cap. This is the single
    /// place the clamp decision is made, so both the connect path and tests read
    /// the same result.
    #[must_use]
    pub fn resolve_latency(&self) -> ResolvedLatency {
        let requested = self.latency_ms;
        match self.latency_max_ms {
            Some(max) if requested > max as i32 => ResolvedLatency {
                requested,
                applied: max as i32,
                clamped: true,
            },
            _ => ResolvedLatency {
                requested,
                applied: requested,
                clamped: false,
            },
        }
    }

    /// Use the reduced 1128-byte payload (6 TS packets) — ceracoder's `-r`.
    #[must_use]
    pub fn reduced_packet_size(mut self) -> Self {
        self.payload_size = PAYLOAD_REDUCED;
        self
    }

    /// Set the SRT FEC packet-filter config (the sender full config string).
    #[must_use]
    pub fn with_fec(mut self, filter: impl Into<String>) -> Self {
        self.fec = Some(filter.into());
        self
    }

    /// Mark the receiver as affirmatively FEC-capable, unlocking the FEC gate.
    #[must_use]
    pub fn with_receiver_supports_fec(mut self, supported: bool) -> Self {
        self.receiver_supports_fec = supported;
        self
    }

    /// `true` only when a FEC filter is configured AND the receiver is known to
    /// support FEC. This is the single G2 gate: FEC is never applied against an
    /// unknown/manual receiver, where the device-as-initiator would be hard
    /// `SRT_REJ_FILTER`-rejected.
    #[must_use]
    pub fn fec_active(&self) -> bool {
        self.fec.is_some() && self.receiver_supports_fec
    }

    /// The FEC filter string to hand `SRTO_PACKETFILTER`, or `None` when FEC is
    /// off or gated (receiver not known FEC-capable).
    #[must_use]
    pub fn fec_filter(&self) -> Option<&str> {
        if self.fec_active() {
            self.fec.as_deref()
        } else {
            None
        }
    }

    /// The `srt_send` chunk size (and `SRTO_PAYLOADSIZE`) to use. With FEC active
    /// the payload is reduced to the largest whole-TS-packet size that still
    /// leaves room for the FEC extra header within the configured budget
    /// (`packet-filtering-and-fec.md` §828-837); otherwise it is the configured
    /// [`Self::payload_size`] unchanged (the non-FEC path is byte-identical).
    #[must_use]
    pub fn effective_payload_size(&self) -> usize {
        if self.fec_active() {
            let budget = self.payload_size.saturating_sub(FEC_OVERHEAD_BYTES);
            ((budget / TS_PACKET_BYTES) * TS_PACKET_BYTES).max(TS_PACKET_BYTES)
        } else {
            self.payload_size
        }
    }

    /// How many packets one chunk of the muxer ([`PAYLOAD_FULL`] bytes) takes. The
    /// muxer's chunks don't follow the payload size, so a reduced packet is followed
    /// by one with the rest of the chunk.
    #[must_use]
    pub fn packets_per_chunk(&self) -> usize {
        PAYLOAD_FULL.div_ceil(self.effective_payload_size().max(1))
    }
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self::new("127.0.0.1", 0)
    }
}

/// A session's one-way reconnect cancellation, independent of its final send.
#[derive(Debug, Default)]
pub struct ReconnectCancel {
    cancelled: Mutex<bool>,
    wake: Condvar,
}

impl ReconnectCancel {
    /// Prevent any further reconnect publication and wake a waiting handshake.
    pub fn cancel(&self) {
        *self.cancelled.lock() = true;
        self.wake.notify_all();
    }

    /// Check for retirement before starting more work.
    pub fn check(&self) -> Result<(), TransportError> {
        self.while_active(|| ())
    }

    /// Wait up to `duration`, returning an error if retirement cancels the wait.
    pub fn wait(&self, duration: Duration) -> Result<(), TransportError> {
        let mut cancelled = self.cancelled.lock();
        if !*cancelled {
            self.wake.wait_for(&mut cancelled, duration);
        }
        if *cancelled {
            return Err(TransportError::ReconnectCancelled);
        }
        Ok(())
    }

    /// Order a short, nonblocking state change against cancellation. No native
    /// calls or engine locks may run inside `publish`.
    pub(crate) fn while_active<T>(&self, publish: impl FnOnce() -> T) -> Result<T, TransportError> {
        let cancelled = self.cancelled.lock();
        if *cancelled {
            return Err(TransportError::ReconnectCancelled);
        }
        Ok(publish())
    }
}

/// Transport-agnostic egress for the encoded TS stream.
///
/// `send` and `stats` run on SEPARATE threads and MUST be safe to call
/// concurrently on one instance — the proven ceracoder / PoC-B model where
/// `srt_send` and `srt_bstats` hit the same socket from two threads (libsrt locks
/// internally):
///   * `send`  — appsink streaming thread, once per encoded buffer.
///   * `stats` — 20 ms absolute-deadline bitrate-control thread (non-blocking).
///
/// Lifecycle (`start`/`stop`) lives behind interior mutability so one
/// `Arc<dyn Transport>` is shared by both threads.
pub trait Transport: Send + Sync {
    /// Connect / open the egress. Failure is reported, never panicked.
    fn start(&self, cfg: &TransportConfig) -> Result<(), TransportError>;

    /// Dial for a rebuild. A backend without an interruptible handshake still
    /// closes a late success before handing control back to the caller.
    fn start_cancellable(
        &self,
        cfg: &TransportConfig,
        cancel: &ReconnectCancel,
    ) -> Result<(), TransportError> {
        cancel.check()?;
        let result = self.start(cfg);
        if let Err(error) = cancel.check() {
            if result.is_ok() {
                self.stop();
            }
            return Err(error);
        }
        result
    }

    /// Replace a failed connection on the egress worker. Implementations that
    /// cannot interrupt `start` must finish the call and close any late success.
    fn reconnect(
        &self,
        cfg: &TransportConfig,
        cancel: &ReconnectCancel,
    ) -> Result<(), TransportError> {
        cancel.check()?;
        self.stop();
        self.start_cancellable(cfg, cancel)
    }

    /// The retry policy a session follows when this connection drops. The transport
    /// names it, because only it knows what a dial costs its peer.
    fn reconnect_episode(&self) -> ReconnectEpisode {
        ReconnectEpisode::default()
    }

    /// Hand one encoded payload to the transport. The impl owns its OWN framing
    /// (SRT → 1316/1128-byte `srt_send` chunks), so the appsink callback stays
    /// transport-blind. Returns bytes accepted.
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError>;
    /// [`Self::send`] for a payload produced `age` ago. A transport whose receiver
    /// plays by the sender's clock keeps the payload in its place in time, so one
    /// that waited in a buffer plays when it was due and not `age` later.
    fn send_at(&self, payload: &[u8], age: Duration) -> Result<usize, TransportError> {
        let _ = age;
        self.send(payload)
    }

    /// Snapshot congestion signals for the controller. Cheap + non-blocking.
    /// Called every 20 ms; `Err` means "skip this tick".
    fn stats(&self) -> Result<TransportStats, TransportError>;

    /// Floor the send pacing at `kbps` from now on. This only records the value, so
    /// it returns at once from any thread, even while a `send` is blocked: the next
    /// `send` applies it to the live connection, and so does every later connect, a
    /// reconnect included. A transport without a send pacer ignores it.
    fn set_input_rate_floor(&self, _kbps: u32) {}

    /// Tear down the egress. Safe from any state.
    fn stop(&self);
}

/// Errors surfaced across the `Transport` boundary.
///
/// `Connect(reason)` carries the SRT reject reason (or a negative local-setup
/// code) so the reconnect controller can classify permanent vs transient
/// (see [`crate::reconnect::reason_is_permanent`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    /// The session retired while a replacement was pending.
    #[error("reconnect cancelled by session retirement")]
    ReconnectCancelled,
    #[error("transport property rejected: {0}")]
    Property(String),
    /// Connect/handshake failed; `i32` is the SRT reject reason or a negative
    /// local-setup code (`-1` resolve, `-2` socket, `-4` sockopt).
    #[error("SRT connect failed (reason {0})")]
    Connect(i32),
    /// `srt_send` failed; `i32` is the libsrt error code.
    #[error("SRT send failed (code {0})")]
    Send(i32),
    /// A stats read failed this tick; the 20 ms loop treats it as "skip".
    #[error("SRT stats read failed (code {0})")]
    Stats(i32),
    /// Address resolution failed for `host:port`.
    #[error("failed to resolve {0}")]
    Resolve(String),
    /// `send`/`stats` called before `start` (or after `stop`).
    #[error("transport not connected")]
    NotConnected,
    /// The selected transport is a reserved seam, not yet implemented
    /// (e.g. `"rist"`). Mirrors CeraUI's runtime resolver rejecting `rist`.
    #[error("transport not implemented: {0}")]
    NotImplemented(&'static str),
}

/// CeraUI's `relay_protocol` enum — byte-for-byte `relay.schema.ts`
/// (`RELAY_PROTOCOLS = ['srtla', 'srt', 'rist']`). `srtla` is the active default,
/// `srt` is direct single-link, `rist` round-trips the schema but is rejected by
/// the runtime resolver until implemented (ADR-0001 §c).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayProtocol {
    /// Bonded loopback feed into `srtla_send` (default).
    Srtla,
    /// Direct single-link SRT.
    Srt,
    /// Reserved RIST seam — see [`crate::rist::Rist`].
    Rist,
}

impl fmt::Display for RelayProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Srtla => "srtla",
            Self::Srt => "srt",
            Self::Rist => "rist",
        })
    }
}
