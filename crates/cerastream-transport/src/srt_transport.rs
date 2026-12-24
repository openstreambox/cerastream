//! `SrtTransport` — the one concrete `appsink → libsrt FFI` egress (ADR-0001 §a).
//!
//! It is reached only through `dyn Transport`. `SrtDirect` (single-link) and
//! `SrtlaFeed` (loopback into `srtla_send`) are the two named [`SrtRole`]
//! configurations of this single type — `SrtlaFeed` stays a NAMED variant because
//! it is the exact seam a future in-process Rust bond slots into (ADR-0001 Oracle
//! caution 2). The two differ only in endpoint + intent, never in send/stats.
//!
//! The live `SRTSOCKET` is held behind a `RwLock<Option<Arc<SrtHandle>>>`:
//! `send`/`stats` take the read guard only long enough to clone the owning `Arc`
//! (then release it before any FFI), while `start`/`stop` take the write guard only
//! to swap the slot — `srt_connect` (which blocks for hundreds of ms) runs OUTSIDE
//! the lock, so it never stalls the 20 ms stats loop. Normally the reaper closes
//! retired sockets after the last send/stats clone drops. If its channel is gone,
//! the last owner closes instead. Unpublished candidates close inline on failure.

use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread::{JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};

use crate::ffi;
use crate::reconnect::ReconnectEpisode;
use crate::srt;
use crate::transport::{
    DeliveryStats, ReconnectCancel, Transport, TransportConfig, TransportError, TransportStats,
};

/// How long the reaper sleeps between strong-count polls while waiting for the last
/// send/stats clone of a retired socket to drop. A send is a handful of synchronous
/// `srt_send` calls, so this wait is microseconds in practice.
const REAP_POLL: Duration = Duration::from_micros(100);

/// Negative local-setup code carried by [`TransportError::Connect`] when the
/// reaper thread fails to spawn — distinct from the SRT connect codes (`-1`
/// resolve, `-2` socket, `-4` sockopt) so operator logs name the failing step.
pub(crate) const ERR_REAPER_SPAWN: i32 = -20;

/// `SRTO_CONNTIMEO` for [`SrtRole::Direct`] (ms) — libsrt's own caller default,
/// pinned here so the budget is ours rather than a library default that can move
/// under us. A direct connect waits on nothing but the ingest server: libsrt
/// re-sends the induction request every 250 ms inside the window, so 3 s is a
/// dozen attempts. Keeping it short is deliberate — an unreachable ingest host
/// must still surface to the operator quickly.
const DIRECT_CONNECT_TIMEOUT_MS: i32 = 3_000;

/// `SRTO_CONNTIMEO` for [`SrtRole::SrtlaFeed`] (ms).
///
/// The loopback socket does not hand-shake with `srtla_send`'s local listener; it
/// hand-shakes end-to-end with the SRT socket `srtla_rec` creates on the far side,
/// and that socket does not exist until the SRTLA group is registered. Measured on
/// hardware against three correlated logs (`ceralive.service`, `cerastream.service`,
/// `srtla_rec` stdout): the first registration attempt ALWAYS fails (`No group
/// found`), a retry ~1 s later succeeds, and the downstream `Created SRT socket`
/// lands a consistent 2.6–2.7 s after the first attempt. libsrt's 3000 ms caller
/// default therefore left the real handshake ~300 ms of margin, and roughly half of
/// all stream starts died on `SRT_REJ_TIMEOUT` (reason 16).
///
/// The budget is bounded from BOTH ends, which is what picks 6 s:
///
/// * **Floor** — the measured 2.7 s registration plus ~3 s, enough to absorb one
///   further ~1 s registration retry under loss AND a handshake over a lossy
///   high-RTT bond. That is ~11× the margin the 3000 ms default allowed.
/// * **Ceiling** — CeraUI abandons the `start` JSON-RPC call after 10 s (the
///   `@ceraui/cerastream` client default, which the streaming backend does not
///   override). A budget at or near that deadline would make the CLIENT time out
///   first on every failed connect, replacing the real SRT reject reason with an
///   opaque RPC timeout — strictly worse observability than the bug being fixed.
///
/// The only cost is on failure, and it stays inside both limits: an unreachable
/// `srtla_send` is reported in 6 s instead of 3 s, still ~4 s inside CeraUI's
/// deadline. The egress worker uses the same handshake budget on reconnect
/// unless session retirement cancels it.
const SRTLA_FEED_CONNECT_TIMEOUT_MS: i32 = 6_000;

/// Which named configuration of [`SrtTransport`] this is. Behaviourally identical
/// SRT senders; the variant preserves the `SrtlaFeed` seam (ADR-0001 §c).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SrtRole {
    /// `SrtDirect` — direct single-link SRT to an ingest endpoint.
    Direct,
    /// `SrtlaFeed` — SRT over loopback into `srtla_send`'s listen port. The swap
    /// point for a future in-process Rust bond.
    SrtlaFeed,
}

impl SrtRole {
    /// The CeraUI-facing name (`"SrtDirect"` / `"SrtlaFeed"`).
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Direct => "SrtDirect",
            Self::SrtlaFeed => "SrtlaFeed",
        }
    }

    /// The `SRTO_CONNTIMEO` budget (ms) this role's `srt_connect` runs under.
    ///
    /// The ROLE is the authority, not the config: only `SrtlaFeed` sits behind the
    /// SRTLA registration handshake, so only it needs to outlast it. Deriving the
    /// budget here — rather than from the endpoint or a `TransportConfig` field —
    /// makes it impossible for the timeout and the transport actually in use to
    /// drift apart.
    pub(crate) fn connect_timeout_ms(self) -> i32 {
        match self {
            Self::Direct => DIRECT_CONNECT_TIMEOUT_MS,
            Self::SrtlaFeed => SRTLA_FEED_CONNECT_TIMEOUT_MS,
        }
    }

    /// The retry policy after a lost connection, decided by the role as well. A
    /// direct peer across the network is dialled ever more rarely. The loopback
    /// feed waits for links that can be back at any moment, so while nobody answers
    /// it is dialled again within seconds.
    pub(crate) fn reconnect_episode(self) -> ReconnectEpisode {
        match self {
            Self::Direct => ReconnectEpisode::default(),
            Self::SrtlaFeed => ReconnectEpisode::local_feed(),
        }
    }
}

#[derive(Default)]
struct PacingFloor {
    applied: AtomicU32,
    refused: Mutex<Option<(u32, Instant)>>,
}

/// One owned SRT socket lifecycle: the live `SRTSOCKET` and the chunk size it was
/// connected with, closed exactly once on `Drop`. The sender holds it as an
/// `Arc<SrtHandle>`, so the send/stats threads clone an OWNING reference for the
/// duration of a call — the socket cannot be closed under them. The `Test` variant
/// swaps the FFI for a sentinel so the lifecycle (send-vs-close ordering, which
/// thread runs the close) is assertable without libsrt.
enum SrtHandle {
    Live {
        socket: ffi::SRTSOCKET,
        /// Chunk size of one SRT packet (1316 full / 1128 reduced).
        payload_size: usize,
        floor: PacingFloor,
        /// When the socket was connected, on the SRT clock in µs: the earliest
        /// origin time libsrt accepts.
        connected_us: i64,
        /// Packets libsrt accepted on this socket.
        accepted: AtomicU64,
        /// Origin time of the newest accepted packet, on the SRT clock in µs.
        newest_origin_us: AtomicI64,
    },
    #[cfg(test)]
    Test(Arc<TestSock>),
}

impl SrtHandle {
    /// Take over a socket that was just connected.
    ///
    /// # Safety
    /// `socket` must be a live SRT socket that nothing else owns.
    unsafe fn live(socket: ffi::SRTSOCKET, payload_size: usize) -> Self {
        let connected_us = srt::connection_time_us(socket);
        Self::Live {
            socket,
            payload_size,
            floor: PacingFloor::default(),
            connected_us,
            accepted: AtomicU64::new(0),
            newest_origin_us: AtomicI64::new(connected_us),
        }
    }

    /// Ship one encoded payload produced `age` ago, segmenting it into SRT packets.
    /// The impl owns its framing exactly as ceracoder's appsink callback does. Runs
    /// through whichever backend this handle owns.
    fn send(&self, payload: &[u8], age: Duration) -> Result<usize, TransportError> {
        match self {
            Self::Live {
                socket,
                payload_size,
                connected_us,
                accepted,
                newest_origin_us,
                ..
            } => {
                let chunk = (*payload_size).max(1);
                let mut sent = 0usize;
                let age_us = i64::try_from(age.as_micros()).unwrap_or(i64::MAX);
                // Only the egress thread sends, so load and store need no CAS.
                let origin_us = origin_time_us(
                    srt::now_us(),
                    age_us,
                    *connected_us,
                    newest_origin_us.load(Ordering::Acquire),
                );
                for part in payload.chunks(chunk) {
                    // SAFETY: `socket` is live for this whole call — the caller holds
                    // an `Arc<SrtHandle>` clone and the reaper never closes a socket
                    // whose strong_count > 1.
                    match unsafe { srt::send(*socket, part, origin_us) } {
                        Ok(n) => {
                            newest_origin_us.store(origin_us, Ordering::Release);
                            accepted.fetch_add(1, Ordering::Release);
                            sent += n as usize;
                        }
                        Err(code) => return Err(TransportError::Send(code)),
                    }
                }
                Ok(sent)
            }
            #[cfg(test)]
            Self::Test(ctx) => {
                ctx.record_send();
                Ok(payload.len())
            }
        }
    }

    /// Snapshot the live socket's congestion counters (`srt_bistats(clear=1)` +
    /// `SRTO_SNDDATA`). Unlike RIST/RTMP, SRT's stats are POLLED from the socket, so
    /// this call touches the FFI and the caller must keep an owning `Arc` clone
    /// alive across it.
    fn stats(&self) -> Result<TransportStats, TransportError> {
        match self {
            Self::Live {
                socket,
                connected_us,
                accepted,
                newest_origin_us,
                ..
            } => {
                // `accepted` before the depth, the depth before the drops: a packet
                // that moves on between two reads is then counted as outstanding or
                // not at all, never as acknowledged.
                let accepted = accepted.load(Ordering::Acquire);
                // SAFETY: `socket` is kept live by the caller's `Arc` clone; these are
                // cheap non-blocking reads. A racing close cannot happen — the reaper
                // waits for strong_count == 1 — but libsrt would surface one as Err.
                let snd = unsafe { srt::snd_data(*socket) }.ok();
                let perf = unsafe { srt::bstats(*socket) }.map_err(TransportError::Stats)?;
                let since_newest_us =
                    srt::now_us().saturating_sub(newest_origin_us.load(Ordering::Acquire));
                Ok(TransportStats {
                    rtt_ms: perf.msRTT,
                    send_rate_mbps: perf.mbpsSendRate,
                    send_buf_pkts: snd,
                    pkt_send_loss: Some(i64::from(perf.pktSndLossTotal)),
                    peer_feedback_packets: u64::try_from(perf.pktRecvACKTotal)
                        .ok()
                        .zip(u64::try_from(perf.pktRecvNAKTotal).ok())
                        .map(|(acks, naks)| acks + naks),
                    delivery: snd.map(|depth| {
                        delivery_stats(*connected_us, accepted, depth, &perf, since_newest_us)
                    }),
                })
            }
            #[cfg(test)]
            Self::Test(_) => Ok(TransportStats {
                rtt_ms: 1.0,
                send_rate_mbps: 0.0,
                send_buf_pkts: Some(0),
                pkt_send_loss: Some(0),
                peer_feedback_packets: None,
                delivery: None,
            }),
        }
    }

    /// Give this socket the `kbps` pacing floor unless it already has it. Only the
    /// thread that sends on the socket may call this, or whoever still owns it
    /// unpublished (see [`srt::set_input_rate_floor`]). A refusal is logged and
    /// never costs the stream: the socket keeps its previous pacing, and one that
    /// is really broken fails the next send.
    fn apply_input_rate_floor(&self, kbps: u32) {
        let floor = match self {
            Self::Live { floor, .. } => floor,
            #[cfg(test)]
            Self::Test(ctx) => &ctx.floor,
        };
        if floor.applied.load(Ordering::Relaxed) == kbps {
            return;
        }
        // Keep steady-state sends lock-free here. A persistent refusal should
        // not turn every packet into a socket option call and a journal write.
        let mut refused = floor.refused.lock();
        if refused
            .is_some_and(|(target, at)| target == kbps && at.elapsed() < Duration::from_secs(1))
        {
            return;
        }
        let result = match self {
            // SAFETY: as for `send`, the caller's owning reference keeps the
            // socket open, and no other thread can be sending on it.
            Self::Live { socket, .. } => unsafe { srt::set_input_rate_floor(*socket, kbps) },
            #[cfg(test)]
            Self::Test(ctx) => ctx.record_floor(kbps),
        };
        if let Err(code) = result {
            *refused = Some((kbps, Instant::now()));
            cerastream_core::jlog!(
                Warning,
                "SRT pacing floor of {kbps} kbps not applied (libsrt {code})"
            );
        } else {
            floor.applied.store(kbps, Ordering::Relaxed);
            *refused = None;
        }
    }
}

/// The origin time for a payload produced `age_us` ago. Never before the socket was
/// connected, which libsrt refuses, and never before the packet sent last, so the
/// receiver's clock doesn't run backwards.
fn origin_time_us(now_us: i64, age_us: i64, connected_us: i64, newest_us: i64) -> i64 {
    now_us
        .saturating_sub(age_us.max(0))
        .max(connected_us)
        .max(newest_us)
}

fn delivery_stats(
    connected_us: i64,
    accepted: u64,
    depth: i32,
    perf: &ffi::SRT_TRACEBSTATS,
    since_newest_us: i64,
) -> DeliveryStats {
    let count = |n: i64| u64::try_from(n).unwrap_or(0);
    let dropped = count(i64::from(perf.pktSndDropTotal));
    let outstanding = count(i64::from(depth));
    DeliveryStats {
        connection: count(connected_us),
        sent_pkts: count(perf.pktSentUniqueTotal),
        retransmitted_pkts: count(i64::from(perf.pktRetransTotal)),
        acked_pkts: accepted.saturating_sub(outstanding).saturating_sub(dropped),
        dropped_pkts: dropped,
        // `msSndBuf` spans the oldest to the newest packet in the buffer.
        oldest_unacked_ms: if outstanding == 0 {
            0
        } else {
            count(i64::from(perf.msSndBuf)) + count(since_newest_us / 1_000)
        },
    }
}

impl Drop for SrtHandle {
    fn drop(&mut self) {
        match self {
            // SAFETY: `socket` was produced by `srt::connect` and is owned solely by
            // this handle (dropped exactly once). `srt::close` tolerates an invalid
            // handle and runs when the last owner drops.
            Self::Live { socket, .. } => {
                let _ = unsafe { srt::close(*socket) };
            }
            #[cfg(test)]
            Self::Test(ctx) => ctx.record_destroy(),
        }
    }
}

/// Closes retired [`SrtHandle`]s off the hot path. `start`/`stop` hand the previous
/// handle here; the reaper waits until it holds the SOLE reference (no send/stats
/// clone is mid-FFI) and only then drops it — so `srt_close` runs on the reaper
/// thread for handles successfully handed to it and never races a `srt_send`.
struct Reaper {
    tx: Mutex<Option<mpsc::Sender<Arc<SrtHandle>>>>,
    join: Mutex<Option<JoinHandle<()>>>,
    // Read only by the test seam's `reaper_thread_id()` to prove `srt_close` runs
    // here; the production lifecycle never needs the id.
    #[cfg_attr(not(test), allow(dead_code))]
    thread_id: ThreadId,
}

impl Reaper {
    fn new() -> Result<Self, std::io::Error> {
        let (tx, rx) = mpsc::channel::<Arc<SrtHandle>>();
        let join = std::thread::Builder::new()
            .name("srt-reaper".into())
            .spawn(move || reap_loop(&rx))?;
        let thread_id = join.thread().id();
        Ok(Self {
            tx: Mutex::new(Some(tx)),
            join: Mutex::new(Some(join)),
            thread_id,
        })
    }

    /// Hand a retired handle to the reaper. Only after shutdown (teardown) is the
    /// channel gone, in which case the handle drops here as a last resort.
    fn retire(&self, handle: Arc<SrtHandle>) {
        let guard = self.tx.lock();
        if let Some(tx) = guard.as_ref() {
            let _ = tx.send(handle);
        }
    }

    /// Close the channel and join the thread, so every pending `srt_close` has
    /// completed before this returns.
    fn shutdown(&self) {
        drop(self.tx.lock().take());
        let join = self.join.lock().take();
        if let Some(join) = join {
            let _ = join.join();
        }
    }
}

fn reap_loop(rx: &mpsc::Receiver<Arc<SrtHandle>>) {
    while let Ok(handle) = rx.recv() {
        // Spin (gently) until we are the only owner: a send/stats clone may still be
        // mid-FFI through this socket. Dropping it here runs `srt_close` on the
        // reaper thread, after the last send/stats has returned.
        while Arc::strong_count(&handle) > 1 {
            std::thread::sleep(REAP_POLL);
        }
        drop(handle);
    }
}

/// The concrete SRT transport. Construct via [`SrtTransport::srt_direct`] or
/// [`SrtTransport::srtla_feed`]; drive via the [`Transport`] trait.
pub struct SrtTransport {
    role: SrtRole,
    state: RwLock<Option<Arc<SrtHandle>>>,
    /// The latest pacing floor (kbps) the engine asked for. `send` brings the live
    /// socket toward it, and each new socket attempts it before publication.
    /// A reconnect uses the latest target, not the Start's. `0` leaves libsrt's
    /// default untouched, as ceracoder did.
    input_floor_kbps: AtomicU32,
    reaper: Reaper,
}

impl std::fmt::Debug for SrtTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Lock-free Debug: report the static role only, so formatting can never
        // contend with (or deadlock against) a concurrent start/stop write guard.
        f.debug_struct("SrtTransport")
            .field("role", &self.role)
            .finish_non_exhaustive()
    }
}

impl SrtTransport {
    fn new(role: SrtRole) -> Result<Self, std::io::Error> {
        Ok(Self {
            role,
            state: RwLock::new(None),
            input_floor_kbps: AtomicU32::new(0),
            reaper: Reaper::new()?,
        })
    }

    /// `SrtDirect` — a direct single-link SRT sender (CeraUI `relay_protocol = srt`).
    ///
    /// # Errors
    /// Returns the [`std::io::Error`] from spawning the dedicated reaper thread
    /// (e.g. resource exhaustion) — the only fallible step in construction.
    pub fn srt_direct() -> Result<Self, std::io::Error> {
        Self::new(SrtRole::Direct)
    }

    /// `SrtlaFeed` — an SRT sender aimed at `srtla_send` over loopback (CeraUI
    /// `relay_protocol = srtla`, the active default). Byte-for-byte the stream
    /// `srtla_send` already consumes; `srtla` itself is untouched (ADR-0001 §b).
    ///
    /// # Errors
    /// Returns the [`std::io::Error`] from spawning the dedicated reaper thread
    /// (e.g. resource exhaustion) — the only fallible step in construction.
    pub fn srtla_feed() -> Result<Self, std::io::Error> {
        Self::new(SrtRole::SrtlaFeed)
    }

    /// This transport's named role.
    #[must_use]
    pub fn role(&self) -> SrtRole {
        self.role
    }

    /// `true` while a live SRT socket is held.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.state.read().is_some()
    }

    /// Build the new handle with NO guard held (the `build` step performs the
    /// blocking `srt_connect`), then take the write guard ONLY to swap the slot and
    /// hand the previous handle to the reaper — destruction never runs under the
    /// lock or on this thread.
    fn start_inner(
        &self,
        build: impl FnOnce() -> Result<SrtHandle, TransportError>,
        cancel: Option<&ReconnectCancel>,
    ) -> Result<(), TransportError> {
        let handle = Arc::new(build()?);
        // Best effort before publication. Sends retry a refused target.
        handle.apply_input_rate_floor(self.input_floor_kbps.load(Ordering::Relaxed));
        let old = match cancel {
            Some(cancel) => {
                match cancel.while_active(|| self.state.write().replace(Arc::clone(&handle))) {
                    Ok(old) => old,
                    Err(error) => {
                        self.reaper.retire(handle);
                        return Err(error);
                    }
                }
            }
            None => self.state.write().replace(handle),
        };
        if let Some(old) = old {
            self.reaper.retire(old);
        }
        Ok(())
    }
}

impl Transport for SrtTransport {
    fn reconnect_episode(&self) -> ReconnectEpisode {
        self.role.reconnect_episode()
    }

    fn start_cancellable(
        &self,
        cfg: &TransportConfig,
        cancel: &ReconnectCancel,
    ) -> Result<(), TransportError> {
        self.reconnect(cfg, cancel)
    }

    fn start(&self, cfg: &TransportConfig) -> Result<(), TransportError> {
        // FEC reduces the per-packet payload to leave room for its extra header;
        // the chunk size must match what `connect` hands SRTO_PAYLOADSIZE. With
        // FEC off this is the configured `payload_size` unchanged.
        let payload_size = cfg.effective_payload_size();
        let connect_timeout_ms = self.role.connect_timeout_ms();
        self.start_inner(
            || {
                let socket = srt::connect(cfg, connect_timeout_ms)?;
                // SAFETY: `connect` just returned this live socket and nothing else
                // holds it yet.
                Ok(unsafe { SrtHandle::live(socket, payload_size) })
            },
            None,
        )
    }

    fn reconnect(
        &self,
        cfg: &TransportConfig,
        cancel: &ReconnectCancel,
    ) -> Result<(), TransportError> {
        // Don't remove the old socket if retirement won before this attempt.
        let old = cancel.while_active(|| self.state.write().take())?;
        if let Some(old) = old {
            self.reaper.retire(old);
        }
        self.start_inner(
            || {
                let socket = srt::connect_replacement(cfg, self.role.connect_timeout_ms(), cancel)?;
                // SAFETY: as in `start`.
                Ok(unsafe { SrtHandle::live(socket, cfg.effective_payload_size()) })
            },
            Some(cancel),
        )
    }

    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        self.send_at(payload, Duration::ZERO)
    }

    fn send_at(&self, payload: &[u8], age: Duration) -> Result<usize, TransportError> {
        // Clone the owning handle under the read guard, then RELEASE the guard
        // before any FFI: the clone keeps the socket alive for the whole send, even
        // if stop()/start() retire it concurrently.
        let handle = {
            let guard = self.state.read();
            match guard.as_ref() {
                Some(handle) => Arc::clone(handle),
                None => return Err(TransportError::NotConnected),
            }
        };
        handle.apply_input_rate_floor(self.input_floor_kbps.load(Ordering::Relaxed));
        handle.send(payload, age)
    }

    fn stats(&self) -> Result<TransportStats, TransportError> {
        // Same discipline as send: keep an owning clone alive across the bstats /
        // snd_data FFI, so a concurrent stop()/start() cannot close the socket
        // mid-read.
        let handle = {
            let guard = self.state.read();
            match guard.as_ref() {
                Some(handle) => Arc::clone(handle),
                None => return Err(TransportError::NotConnected),
            }
        };
        handle.stats()
    }

    fn set_input_rate_floor(&self, kbps: u32) {
        self.input_floor_kbps.store(kbps, Ordering::Relaxed);
    }

    fn stop(&self) {
        // Pull the handle under the write guard, release it, then retire the old
        // handle to the reaper — never close under the lock or on this thread.
        let old = self.state.write().take();
        if let Some(old) = old {
            self.reaper.retire(old);
        }
    }
}

impl Drop for SrtTransport {
    fn drop(&mut self) {
        self.stop();
        // Signal the reaper to drain and join it, so any in-flight `srt_close`
        // completes before this sender is gone.
        self.reaper.shutdown();
    }
}

/// A one-shot rendezvous run inside the sentinel's first send, used by
/// `srt_lifecycle_race` to land a `stop()` between the send's `Arc` clone and its
/// write to the socket.
#[cfg(test)]
type SendGate = Box<dyn FnOnce() + Send>;

/// Sentinel that stands in for an SRT socket so the lifecycle is assertable without
/// libsrt: it records whether any send landed AFTER the close and on WHICH thread
/// the close ran. A test keeps its own `Arc<TestSock>`, so the sentinel survives the
/// handle's destruction to be inspected — modelling a closed socket that, in the
/// pre-fix code, a racing send would have touched.
#[cfg(test)]
pub(crate) struct TestSock {
    destroyed: std::sync::atomic::AtomicBool,
    sends_after_destroy: std::sync::atomic::AtomicUsize,
    destroy_thread: Mutex<Option<ThreadId>>,
    on_first_send: Mutex<Option<SendGate>>,
    floor: PacingFloor,
    floors: Mutex<Vec<u32>>,
    refuses_floors: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl TestSock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            destroyed: std::sync::atomic::AtomicBool::new(false),
            sends_after_destroy: std::sync::atomic::AtomicUsize::new(0),
            destroy_thread: Mutex::new(None),
            on_first_send: Mutex::new(None),
            floor: PacingFloor::default(),
            floors: Mutex::default(),
            refuses_floors: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn record_floor(&self, kbps: u32) -> Result<(), i32> {
        self.floors.lock().push(kbps);
        if self.refuses_floors.load(Ordering::Relaxed) {
            return Err(-1);
        }
        Ok(())
    }

    fn set_send_gate(&self, gate: SendGate) {
        *self.on_first_send.lock() = Some(gate);
    }

    fn record_send(&self) {
        use std::sync::atomic::Ordering;
        // Run the one-shot rendezvous (lock released first) before observing the
        // destroyed flag, so the test can interleave stop()+retire here.
        let gate = self.on_first_send.lock().take();
        if let Some(gate) = gate {
            gate();
        }
        if self.destroyed.load(Ordering::Acquire) {
            self.sends_after_destroy.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_destroy(&self) {
        use std::sync::atomic::Ordering;
        // Record the FIRST closer's thread (idempotent): the fix closes exactly
        // once, on the reaper; a pre-fix inline close would pin the caller thread.
        let mut slot = self.destroy_thread.lock();
        if slot.is_none() {
            *slot = Some(std::thread::current().id());
        }
        self.destroyed.store(true, Ordering::Release);
    }

    fn sends_after_destroy(&self) -> usize {
        self.sends_after_destroy
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn destroy_thread(&self) -> Option<ThreadId> {
        *self.destroy_thread.lock()
    }
}

#[cfg(test)]
impl SrtTransport {
    /// Install a sentinel-backed handle through the SAME slot production uses, so
    /// `send`/`stats`/`stop`/`Drop` exercise the real guard + reaper path.
    fn install_test_handle(&self, ctx: Arc<TestSock>) {
        let handle = Arc::new(SrtHandle::Test(ctx));
        let old = self.state.write().replace(handle);
        if let Some(old) = old {
            self.reaper.retire(old);
        }
    }

    /// Drive the real `start` swap path with a `connect` step that runs `block`
    /// (e.g. waits on a barrier) instead of `srt_connect`, so a test can prove the
    /// blocking connect happens OUTSIDE the write guard.
    fn start_blocking(
        &self,
        ctx: Arc<TestSock>,
        block: impl FnOnce(),
    ) -> Result<(), TransportError> {
        self.start_inner(
            || {
                block();
                Ok(SrtHandle::Test(ctx))
            },
            None,
        )
    }

    fn reaper_thread_id(&self) -> ThreadId {
        self.reaper.thread_id
    }

    /// The live `SRTSOCKET`, so a test can read back a sockopt the real connect
    /// path applied through the real slot.
    fn live_socket(&self) -> Option<ffi::SRTSOCKET> {
        match self.state.read().as_deref() {
            Some(SrtHandle::Live { socket, .. }) => Some(*socket),
            _ => None,
        }
    }
}

#[cfg(test)]
mod connect_timeout_tests {
    use super::*;
    use crate::srt::read_flag;
    use crate::srt::test_listener::Listener;
    use crate::transport::TransportConfig;

    /// The SRTLA registration latency measured on hardware: `srtla_rec` creates the
    /// downstream SRT socket a consistent 2.6–2.7 s after `srtla_send`'s first
    /// (always-failing) group-registration attempt.
    const MEASURED_SRTLA_REGISTRATION_MS: i32 = 2_700;

    /// Slack the handshake needs ON TOP of registration: one further ~1 s
    /// registration retry under loss, plus a handshake over a lossy high-RTT bond.
    const HANDSHAKE_HEADROOM_MS: i32 = 3_000;

    /// CeraUI abandons the `start` JSON-RPC call at this deadline (the
    /// `@ceraui/cerastream` client default, not overridden by its streaming
    /// backend). A connect budget that reaches it makes the client time out first,
    /// hiding the real SRT reject reason behind an opaque RPC timeout.
    const CERAUI_START_RPC_DEADLINE_MS: i32 = 10_000;

    #[test]
    fn srtla_feed_budget_is_bounded_at_both_ends() {
        let budget = SrtRole::SrtlaFeed.connect_timeout_ms();
        assert!(
            budget >= MEASURED_SRTLA_REGISTRATION_MS + HANDSHAKE_HEADROOM_MS,
            "SrtlaFeed budget {budget} ms leaves too little margin over the measured \
             {MEASURED_SRTLA_REGISTRATION_MS} ms SRTLA registration — libsrt's 3000 ms \
             default is exactly what made stream starts fail on SRT_REJ_TIMEOUT"
        );
        assert!(
            budget < CERAUI_START_RPC_DEADLINE_MS,
            "SrtlaFeed budget {budget} ms reaches CeraUI's {CERAUI_START_RPC_DEADLINE_MS} ms \
             start deadline — the client would time out before the engine can report why"
        );
    }

    #[test]
    fn direct_keeps_the_fast_fail_budget() {
        assert_eq!(
            SrtRole::Direct.connect_timeout_ms(),
            3_000,
            "a direct connect waits on no registration step; it must keep failing fast"
        );
        assert!(SrtRole::Direct.connect_timeout_ms() < SrtRole::SrtlaFeed.connect_timeout_ms());
    }

    /// End-to-end proof that the role's budget reaches the socket: connect each role
    /// to a real in-process SRT listener through the real `Transport::start`, then
    /// read `SRTO_CONNTIMEO` back off the live socket. Before the fix both roles read
    /// libsrt's 3000 ms default because the option was never set.
    #[test]
    fn each_role_applies_its_connect_timeout_to_the_live_socket() {
        for role in [SrtRole::SrtlaFeed, SrtRole::Direct] {
            // Tear the pair down BEFORE asserting: the listener's drain thread only
            // unblocks once the sender's socket is closed, so a failed assertion
            // between the two would deadlock instead of reporting.
            let applied = {
                let listener = Listener::bind();
                let transport = SrtTransport::new(role).expect("reaper thread must spawn");
                let cfg = TransportConfig::loopback(listener.port).with_latency_ms(200);
                transport
                    .start(&cfg)
                    .expect("connect to in-process listener");
                let sock = transport.live_socket().expect("a live socket after start");
                let applied = read_flag::<i32>(sock, ffi::SRT_SOCKOPT_SRTO_CONNTIMEO)
                    .expect("SRTO_CONNTIMEO is readable on a live socket");
                drop(transport);
                drop(listener);
                applied
            };

            assert_eq!(
                applied,
                role.connect_timeout_ms(),
                "{} connected with SRTO_CONNTIMEO={applied} ms, not its {} ms budget",
                role.name(),
                role.connect_timeout_ms()
            );
        }
    }
}

#[cfg(test)]
mod delivery_tests {
    use super::*;
    use crate::srt::test_listener::{Listener, Received};
    use std::time::Instant;

    const LATENCY_MS: i32 = 200;

    fn connected(listener: &Listener) -> SrtTransport {
        let transport = SrtTransport::srt_direct().expect("reaper thread must spawn");
        let cfg = TransportConfig::loopback(listener.port).with_latency_ms(LATENCY_MS);
        transport
            .start(&cfg)
            .expect("connect to in-process listener");
        transport
    }

    /// Wait until `listener` has `n` packets or 3 s went by.
    fn wait_received(listener: &Listener, n: usize) -> Vec<Received> {
        let started = Instant::now();
        loop {
            let got = listener.received();
            if got.len() >= n || started.elapsed() > Duration::from_secs(3) {
                return got;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn origin_time_is_the_production_time_within_what_libsrt_accepts() {
        assert_eq!(origin_time_us(10_000, 4_000, 1_000, 2_000), 6_000);
        assert_eq!(
            origin_time_us(10_000, 9_500, 1_000, 0),
            1_000,
            "never before the connection"
        );
        assert_eq!(
            origin_time_us(10_000, 4_000, 1_000, 7_000),
            7_000,
            "never before the packet sent last"
        );
        assert_eq!(origin_time_us(10_000, i64::MAX, 1_000, 0), 1_000);
        assert_eq!(origin_time_us(10_000, -5, 1_000, 0), 10_000);
    }

    /// Media that waited 150 ms keeps its place in time at the receiver. Stamped on
    /// hand-over, both packets would carry the same origin and the receiver would
    /// play the older one 150 ms late.
    #[test]
    fn a_payload_that_waited_keeps_its_place_in_time() {
        let received = {
            let listener = Listener::bind();
            let transport = connected(&listener);
            // The origin may not lie before the connection.
            std::thread::sleep(Duration::from_millis(250));
            transport
                .send_at(&[0x47; 1316], Duration::from_millis(150))
                .expect("send");
            transport.send(&[0x47; 1316]).expect("send");
            let received = wait_received(&listener, 2);
            drop(transport);
            drop(listener);
            received
        };
        assert_eq!(received.len(), 2);
        assert!(received.iter().all(|packet| packet.bytes == 1316));
        let apart_ms = (received[1].origin_us - received[0].origin_us) / 1_000;
        assert!(
            (150..200).contains(&apart_ms),
            "origins are {apart_ms} ms apart, the payloads were produced 150 ms apart"
        );
    }

    /// Everything that arrived counts as acknowledged, per packet and not per
    /// payload, and nothing is outstanding any more.
    #[test]
    fn delivery_counts_every_packet_of_a_payload() {
        let (during, after) = {
            let listener = Listener::bind();
            let transport = connected(&listener);
            for _ in 0..10 {
                transport.send(&[0x47; 1316 * 2 + 188]).expect("send");
            }
            let during = transport.stats().expect("stats").delivery;
            let _ = wait_received(&listener, 30);
            // The last full ACK follows the last packet by one ACK period.
            std::thread::sleep(Duration::from_millis(50));
            let after = transport.stats().expect("stats").delivery;
            drop(transport);
            drop(listener);
            (during, after)
        };
        let during = during.expect("SRT accounts for packets");
        assert!(during.acked_pkts <= 30, "{during:?}");
        let after = after.expect("SRT accounts for packets");
        assert_eq!(after.acked_pkts, 30, "{after:?}");
        assert_eq!(after.sent_pkts, 30, "{after:?}");
        assert_eq!(after.dropped_pkts, 0, "{after:?}");
        assert_eq!(after.oldest_unacked_ms, 0, "{after:?}");
    }

    /// What is still in the send buffer or was dropped there is not delivered, and
    /// the oldest of it ages from its origin time on.
    #[test]
    fn delivery_leaves_out_what_waits_and_what_was_dropped() {
        // SAFETY: a plain C struct of numbers; all-zero is a valid value.
        let mut perf: ffi::SRT_TRACEBSTATS = unsafe { std::mem::zeroed() };
        perf.pktSentUniqueTotal = 90;
        perf.pktRetransTotal = 7;
        perf.pktSndDropTotal = 5;
        perf.msSndBuf = 400;
        let stats = delivery_stats(1_234, 100, 20, &perf, 30_000);
        assert_eq!(
            stats,
            DeliveryStats {
                connection: 1_234,
                sent_pkts: 90,
                retransmitted_pkts: 7,
                acked_pkts: 75,
                dropped_pkts: 5,
                oldest_unacked_ms: 430,
            }
        );
        // A depth read ahead of the count must not wrap around.
        assert_eq!(delivery_stats(0, 3, 20, &perf, 0).acked_pkts, 0);
        assert_eq!(
            delivery_stats(0, 100, 0, &perf, 30_000).oldest_unacked_ms,
            0
        );
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;
    use std::sync::Barrier;
    use std::time::Duration;

    #[test]
    fn retirement_winning_after_the_dial_reaps_the_unpublished_handle() {
        let transport = SrtTransport::srt_direct().unwrap();
        let reaper = transport.reaper_thread_id();
        let candidate = TestSock::new();
        let cancel = ReconnectCancel::default();
        let result = transport.start_inner(
            || {
                // Cancellation arrives at the last possible point before the swap.
                cancel.cancel();
                Ok(SrtHandle::Test(Arc::clone(&candidate)))
            },
            Some(&cancel),
        );
        assert_eq!(result, Err(TransportError::ReconnectCancelled));
        assert!(!transport.is_connected());
        drop(transport);
        assert_eq!(candidate.destroy_thread(), Some(reaper));
    }

    #[test]
    fn srtla_reconnect_publishes_a_working_sender_when_not_cancelled() {
        let listener = crate::srt::test_listener::Listener::bind();
        let transport = SrtTransport::srtla_feed().unwrap();
        let cfg = TransportConfig::loopback(listener.port).with_latency_ms(200);
        let result = transport
            .reconnect(&cfg, &ReconnectCancel::default())
            .and_then(|()| transport.send(&[0x47; 188]));
        drop(transport);
        drop(listener);
        assert_eq!(result, Ok(188));
    }

    /// Deterministic proof that `start`'s `srt_connect` runs OUTSIDE the write
    /// guard: with a live handle already installed, a plain start whose connect blocks
    /// must NOT stall `stats()`/`send()` on the existing socket. A pre-fix design
    /// that held the write guard across `srt_connect` would block every reader here,
    /// so the watchdog below times out (RED). The fix builds the new socket before
    /// taking the write guard, so the slot still holds the first handle and readers
    /// proceed (GREEN).
    #[test]
    fn connect_runs_outside_write_guard() {
        let srt = Arc::new(SrtTransport::srt_direct().expect("reaper thread must spawn"));
        srt.install_test_handle(TestSock::new());

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let connector = {
            let srt = Arc::clone(&srt);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            std::thread::spawn(move || {
                srt.start_blocking(TestSock::new(), move || {
                    entered.wait();
                    release.wait();
                })
                .expect("plain start succeeds once unblocked");
            })
        };

        entered.wait(); // the connect is now in-flight (blocked at `release`)

        let (tx, rx) = mpsc::channel();
        let probe = {
            let srt = Arc::clone(&srt);
            std::thread::spawn(move || {
                let stats_ok = srt.stats().is_ok();
                let send_ok = srt.send(&[0x47u8; 188]).is_ok();
                let _ = tx.send((stats_ok, send_ok));
            })
        };

        let (stats_ok, send_ok) = rx.recv_timeout(Duration::from_secs(5)).expect(
            "stats()/send() blocked behind an in-progress connect — connect is holding the guard",
        );
        assert!(
            stats_ok,
            "stats() must succeed on the live handle while a plain start is connecting"
        );
        assert!(
            send_ok,
            "send() must succeed on the live handle while a plain start is connecting"
        );

        release.wait();
        probe.join().expect("probe thread joins");
        connector.join().expect("connector thread joins");
        assert!(srt.is_connected());
    }

    /// Deterministic send-vs-stop race (C7): a barrier forces `stop()` to retire the
    /// socket in the window between a `send`'s `Arc` clone and its write. The
    /// lifecycle guard must (i) keep the socket alive so NO send lands after close,
    /// and (ii) run the close on the reaper thread, never the caller/streaming
    /// thread. On the pre-fix `AtomicI32` design — where `send` loaded a raw socket
    /// with no keep-alive and `stop` called `srt_close` inline on the caller thread
    /// — both assertions fail (a send touches the closed socket; the close runs on
    /// the caller).
    #[test]
    fn srt_lifecycle_race() {
        let ctx = TestSock::new();
        let reaper_id;
        {
            let srt = Arc::new(SrtTransport::srt_direct().expect("reaper thread must spawn"));
            reaper_id = srt.reaper_thread_id();
            srt.install_test_handle(Arc::clone(&ctx));

            let cloned = Arc::new(Barrier::new(2));
            let released = Arc::new(Barrier::new(2));
            {
                let cloned = Arc::clone(&cloned);
                let released = Arc::clone(&released);
                ctx.set_send_gate(Box::new(move || {
                    cloned.wait();
                    released.wait();
                }));
            }

            let sender = {
                let srt = Arc::clone(&srt);
                std::thread::spawn(move || {
                    srt.send(&[0x47u8; 188])
                        .expect("send must accept the buffer");
                })
            };

            cloned.wait(); // the send now holds an Arc clone of the handle
            srt.stop(); // retire the handle while the send is mid-flight
            released.wait(); // let the send perform its write
            sender.join().expect("send thread joins");
            // `srt` drops here: shutdown drains + joins the reaper, so the sentinel's
            // close has completed before the assertions below.
        }

        assert_eq!(
            ctx.sends_after_destroy(),
            0,
            "a send landed after srt_close — the send-vs-stop race is still open"
        );
        assert_eq!(
            ctx.destroy_thread(),
            Some(reaper_id),
            "srt_close must run on the dedicated reaper thread, never the streaming thread"
        );
    }
}

#[cfg(test)]
mod loopback_tests {
    use super::*;
    use crate::srt::test_listener::Listener;
    use crate::transport::TransportConfig;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    /// A buffer of well-formed 188-byte MPEG-TS packets (sync byte `0x47`). Not a
    /// decodable stream — just correct framing for the real `srt_send` path.
    fn synthetic_ts(packets: usize) -> Vec<u8> {
        let mut buf = vec![0u8; packets * 188];
        for (i, b) in buf.iter_mut().enumerate() {
            *b = if i % 188 == 0 { 0x47 } else { (i & 0xff) as u8 };
        }
        buf
    }

    fn percentile(sorted: &[f64], p: f64) -> f64 {
        if sorted.is_empty() {
            return 0.0;
        }
        let idx = ((p / 100.0) * (sorted.len() as f64 - 1.0)).round() as usize;
        sorted[idx.min(sorted.len() - 1)]
    }

    /// Drive the real libsrt FFI over an in-process loopback and run the 20 ms
    /// stats loop concurrently with sends — collecting wake-to-wake intervals.
    /// Returns `(bytes_sent, populated_ticks, sorted_intervals_ms)`.
    fn run_loopback(ticks: usize) -> (usize, usize, Vec<f64>) {
        let listener = Listener::bind();
        let tx: Arc<dyn Transport> =
            Arc::new(SrtTransport::srt_direct().expect("reaper thread must spawn"));
        let cfg = TransportConfig::loopback(listener.port).with_latency_ms(200);
        tx.start(&cfg).expect("connect to in-process SRT listener");

        // Background sender ~7 TS packets/iteration, lightly paced so the stats
        // cadence reflects the loop, not send contention (the PoC-B model).
        let stop = Arc::new(AtomicBool::new(false));
        let frame = synthetic_ts(7);
        let tx_send = Arc::clone(&tx);
        let stop_send = Arc::clone(&stop);
        let sender = std::thread::spawn(move || {
            let mut total = 0usize;
            while !stop_send.load(Ordering::Relaxed) {
                if let Ok(n) = tx_send.send(&frame) {
                    total += n;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            total
        });

        let mut intervals = Vec::with_capacity(ticks);
        let mut populated = 0usize;
        let mut peer_feedback = 0;
        let mut last = Instant::now();
        let mut next = last + Duration::from_millis(20);
        for _ in 0..ticks {
            let now = Instant::now();
            if next > now {
                std::thread::sleep(next - now);
            }
            let wake = Instant::now();
            intervals.push((wake - last).as_secs_f64() * 1000.0);
            last = wake;
            if let Ok(s) = tx.stats() {
                peer_feedback = peer_feedback.max(s.peer_feedback_packets.unwrap_or(0));
                if s.send_buf_pkts.is_some() && s.rtt_ms.is_finite() {
                    populated += 1;
                }
            }
            next += Duration::from_millis(20);
        }

        stop.store(true, Ordering::Relaxed);
        let sent = sender.join().unwrap();
        tx.stop();
        drop(listener);

        assert!(peer_feedback > 0, "real SRT ACK feedback was not projected");

        if !intervals.is_empty() {
            intervals.remove(0); // drop the startup transient, like the PoC
        }
        intervals.sort_by(|a, b| a.partial_cmp(b).unwrap());
        (sent, populated, intervals)
    }

    #[test]
    fn in_process_loopback_send_and_stats_are_live() {
        let ticks = 100;
        let (sent, populated, intervals) = run_loopback(ticks);

        assert!(sent > 0, "sender delivered no bytes over loopback");
        assert!(
            populated >= ticks * 8 / 10,
            "stats populated only {populated}/{ticks} ticks"
        );
        // Liveness sanity, NOT the strict gate: the loop holds a ~20 ms median
        // even under default parallel-test load. The strict p99 <= 25 ms check is
        // the #[ignore]d `cadence_p99_under_25ms` evidence test.
        let p50 = percentile(&intervals, 50.0);
        assert!(p50 < 40.0, "median stats interval {p50:.2} ms too high");
    }

    /// Strict cadence gate (evidence): the 20 ms loop's p99 wake-to-wake interval
    /// stays <= 25 ms over a long run concurrent with sends — the ADR-0001 /
    /// PoC-B invariant. `#[ignore]`d because percentile timing is load-sensitive;
    /// run on a quiet host:
    ///   cargo test -p cerastream-transport cadence_p99 -- --ignored --nocapture
    #[test]
    // Ignored: load-sensitive cadence measurement requires a quiet host to avoid
    // false failures from system noise. Run explicitly for evidence collection.
    #[ignore = "load-sensitive cadence measurement; run explicitly for evidence"]
    fn cadence_p99_under_25ms() {
        let ticks = 1500; // ~30 s at 20 ms
        let (sent, populated, intervals) = run_loopback(ticks);
        assert!(sent > 0);
        assert_eq!(populated, ticks, "every stats tick must read live counters");

        let p50 = percentile(&intervals, 50.0);
        let p99 = percentile(&intervals, 99.0);
        let max = intervals.last().copied().unwrap_or(0.0);
        let over = intervals.iter().filter(|&&v| v > 25.0).count();
        println!(
            "in-process 20ms stats loop: n={} p50={p50:.3}ms p99={p99:.3}ms max={max:.3}ms >25ms={over}",
            intervals.len()
        );
        assert!(p99 <= 25.0, "p99 {p99:.3} ms exceeds 25 ms gate");
    }
}

#[cfg(test)]
mod tests {
    mod pacing_floor;
}
