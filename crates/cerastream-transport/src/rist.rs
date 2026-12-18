//! `Rist` — the RIST simple-profile egress (openspec change `rist-support`;
//! ADR-0001 §c). Two faces, selected by the `rist` cargo feature:
//!
//!   * **default (no `rist`)** — `Rist` is UNINHABITED (`enum Rist {}`): it has no
//!     values, so a RIST transport can never be constructed and no half-wired path
//!     can ship by accident (compile-time proof in `tests/ui/rist_construct.rs`).
//!     [`make_transport`] rejects `rist` with `NotImplemented`, mirroring CeraUI's
//!     runtime resolver. This is the seam the device-free CI gate exercises.
//!   * **`--features rist`** — `Rist` is a real librist simple-profile sender (no
//!     man-in-the-middle: the engine process holds the librist context directly,
//!     exactly as it holds the libsrt socket), and [`make_transport`] returns it.
//!
//! Enabling RIST is therefore the single `Err → Ok` flip ADR-0001 promised, behind
//! an opt-in feature (librist is absent from the default dev/CI image, like the
//! `webrtc` feature's gst-plugins-bad dependency).

use crate::rtmp::{Rtmp, RtmpConfig};
use crate::srt_transport::SrtTransport;
use crate::transport::{RelayProtocol, Transport, TransportError};

#[cfg(not(feature = "rist"))]
use crate::transport::TransportConfig;

#[cfg(feature = "rist")]
mod imp {
    use std::ffi::CString;
    use std::os::raw::{c_int, c_void};
    use std::ptr::{self, NonNull};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::thread::{JoinHandle, ThreadId};
    use std::time::{Duration, Instant};

    use parking_lot::{Mutex, RwLock};

    use crate::rist_ffi;
    use crate::transport::{Transport, TransportConfig, TransportError, TransportStats};

    /// Full RTP/TS payload: 7 MPEG-TS packets (188 × 7). One `rist_sender_data_write`
    /// emits one simple-profile RTP packet, so segment to this MTU-friendly,
    /// TS-aligned chunk — the same framing discipline the SRT path applies.
    const RIST_RTP_TS_CHUNK: usize = 1316;

    // Negative local-setup codes carried by `TransportError::Connect`, distinct from
    // the SRT path's `-1..-4` so operator logs name the failing RIST step.
    const ERR_ODD_PORT: c_int = -10;
    const ERR_CTX_CREATE: c_int = -11;
    const ERR_PEER_CONFIG: c_int = -12;
    const ERR_PEER_CREATE: c_int = -13;
    const ERR_START: c_int = -14;
    pub(super) const ERR_REAPER_SPAWN: c_int = -15;

    /// How long the reaper sleeps between strong-count polls while waiting for the
    /// last send clone of a retired context to drop. A send is a handful of
    /// synchronous librist writes, so this wait is microseconds in practice.
    const REAP_POLL: Duration = Duration::from_micros(100);

    /// Publish the clock and byte counter with the context. Late writes still
    /// count against their original session, never against its replacement.
    struct RistHandle {
        sender: Mutex<Sender>,
        started: Instant,
        bytes_sent: AtomicU64,
    }

    impl RistHandle {
        fn new(sender: Sender) -> Self {
            Self {
                sender: Mutex::new(sender),
                started: Instant::now(),
                bytes_sent: AtomicU64::new(0),
            }
        }
    }

    enum Sender {
        Live {
            ctx: NonNull<rist_ffi::rist_ctx>,
            logging: NonNull<rist_ffi::rist_logging_settings>,
        },
        #[cfg(test)]
        Test(Arc<TestCtx>),
    }

    // SAFETY: the context and its logging allocation move together, with no
    // thread affinity. Only the final owner destroys them. librist updates RTP
    // sequence state before locking its FIFO, so Sender is not Sync: the
    // per-session mutex gives each writer exclusive access across all chunks.
    unsafe impl Send for Sender {}

    impl Sender {
        /// Ship one encoded payload, segmenting it into TS-aligned RTP packets (the
        /// same framing the SRT path applies). Runs through whichever backend this
        /// handle owns.
        fn send(&mut self, payload: &[u8]) -> Result<usize, TransportError> {
            match self {
                Self::Live { ctx, .. } => {
                    let mut sent = 0usize;
                    for part in payload.chunks(RIST_RTP_TS_CHUNK) {
                        // SAFETY: zero-init plain data; set only the two input fields
                        // librist reads for a sender write (ts_ntp/seq are populated
                        // by the lib).
                        let mut block: rist_ffi::rist_data_block = unsafe { std::mem::zeroed() };
                        block.payload = part.as_ptr().cast::<c_void>();
                        block.payload_len = part.len();
                        // SAFETY: `ctx` is live for this whole call — the caller holds
                        // an `Arc<RistHandle>` clone and the reaper never destroys a
                        // handle whose strong_count > 1. librist copies the payload
                        // synchronously (V1, see PR notes), so `part` need not outlive
                        // the call.
                        let n = unsafe { rist_ffi::rist_sender_data_write(ctx.as_ptr(), &block) };
                        if n < 0 {
                            return Err(TransportError::Send(n));
                        }
                        sent += n as usize;
                    }
                    Ok(sent)
                }
                #[cfg(test)]
                Self::Test(ctx) => {
                    ctx.record_write();
                    Ok(payload.len())
                }
            }
        }
    }

    impl Drop for Sender {
        fn drop(&mut self) {
            match self {
                // Both pointers were produced by `connect` and are owned solely by
                // this handle (dropped exactly once). `cleanup` destroys the context
                // BEFORE freeing the logging it referenced and leaks the logging if
                // `rist_destroy` reports failure (librist may still touch it).
                Self::Live { ctx, logging } => cleanup(ctx.as_ptr(), logging.as_ptr()),
                #[cfg(test)]
                Self::Test(ctx) => ctx.record_destroy(),
            }
        }
    }

    /// Destroys retired [`RistHandle`]s off the hot path. `start`/`stop` hand the
    /// previous handle here; the reaper waits until it holds the SOLE reference (no
    /// send clone is mid-FFI) and only then drops it. If the channel is gone,
    /// the final owner drops it instead.
    struct Reaper {
        tx: Mutex<Option<mpsc::Sender<Arc<RistHandle>>>>,
        join: Mutex<Option<JoinHandle<()>>>,
        // Read only by the test seam's `reaper_thread_id()` to prove `rist_destroy`
        // runs here; the production lifecycle never needs the id.
        #[cfg_attr(not(test), allow(dead_code))]
        thread_id: ThreadId,
    }

    impl Reaper {
        fn new() -> Result<Self, std::io::Error> {
            let (tx, rx) = mpsc::channel::<Arc<RistHandle>>();
            let join = std::thread::Builder::new()
                .name("rist-reaper".into())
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
        fn retire(&self, handle: Arc<RistHandle>) {
            let guard = self.tx.lock();
            if let Some(tx) = guard.as_ref() {
                let _ = tx.send(handle);
            }
        }

        /// Close the channel and join the thread, so every pending `rist_destroy`
        /// has completed before this returns.
        fn shutdown(&self) {
            drop(self.tx.lock().take());
            let join = self.join.lock().take();
            if let Some(join) = join {
                let _ = join.join();
            }
        }
    }

    fn reap_loop(rx: &mpsc::Receiver<Arc<RistHandle>>) {
        while let Ok(handle) = rx.recv() {
            // Spin (gently) until we are the only owner: a send clone may still
            // be mid-FFI through this context. Dropping it here runs `rist_destroy` on
            // the reaper thread, after the last write has returned.
            while Arc::strong_count(&handle) > 1 {
                std::thread::sleep(REAP_POLL);
            }
            drop(handle);
        }
    }

    /// The concrete RIST simple-profile sender. The live context is held behind a
    /// `RwLock<Option<Arc<RistHandle>>>`: send clones the owner before FFI,
    /// stats reads only the current session counters under the read guard, and
    /// `start`/`stop` take the write guard only to swap the slot — the librist
    /// `connect`/`destroy` calls run OUTSIDE the lock. A retired handle is destroyed
    /// by the dedicated [`Reaper`], closing the send-vs-destroy use-after-free the
    /// previous lock-free `AtomicPtr` had.
    pub struct Rist {
        state: RwLock<Option<Arc<RistHandle>>>,
        reaper: Reaper,
    }

    impl Rist {
        /// # Errors
        /// Returns the [`std::io::Error`] from spawning the dedicated reaper thread
        /// (e.g. resource exhaustion) — the only fallible step in construction.
        pub fn new() -> Result<Self, std::io::Error> {
            Ok(Self {
                state: RwLock::new(None),
                reaper: Reaper::new()?,
            })
        }

        #[must_use]
        pub fn is_connected(&self) -> bool {
            self.state.read().is_some()
        }

        /// Build a started librist simple-profile sender aimed at `host:port`,
        /// without holding the slot lock. Partial setup uses the same destroy
        /// policy as a retired sender.
        fn connect(cfg: &TransportConfig) -> Result<Sender, TransportError> {
            // Simple profile reserves the odd port+1 for RTCP, so the data port must
            // be even (VSF TR-06-1) — reject odd before any FFI work.
            if !cfg.port.is_multiple_of(2) {
                return Err(TransportError::Connect(ERR_ODD_PORT));
            }

            // Logging disabled (level + socket match LOGGING_SETTINGS_INITIALIZER, so
            // librist never writes to a stray fd). librist stores the pointer, so it
            // is heap-owned and lives until the context is destroyed.
            let logging = {
                // SAFETY: the struct is plain data; zero-init then set the two fields
                // librist reads (level, socket) to their disabled sentinels.
                let mut settings: rist_ffi::rist_logging_settings = unsafe { std::mem::zeroed() };
                settings.log_level = rist_ffi::rist_log_level_RIST_LOG_DISABLE;
                settings.log_socket = -1;
                Box::into_raw(Box::new(settings))
            };

            // SAFETY: out-pointers are valid locals; `logging` is a live heap pointer.
            let mut ctx: *mut rist_ffi::rist_ctx = ptr::null_mut();
            let rc = unsafe {
                rist_ffi::rist_sender_create(
                    &mut ctx,
                    rist_ffi::rist_profile_RIST_PROFILE_SIMPLE,
                    0,
                    logging,
                )
            };
            if rc != 0 || ctx.is_null() {
                // SAFETY: reclaim the logging box we just leaked; ctx is null/unused.
                unsafe { drop(Box::from_raw(logging)) };
                return Err(TransportError::Connect(if rc != 0 {
                    rc
                } else {
                    ERR_CTX_CREATE
                }));
            }

            // SAFETY: ctx is live; add_peer parses the caller URL and attaches a peer.
            if let Err(e) = unsafe { add_peer(ctx, &cfg.host, cfg.port, PeerRole::Caller) } {
                cleanup(ctx, logging);
                return Err(e);
            }

            // SAFETY: ctx is live and has a peer; rist_start arms the sender threads.
            if unsafe { rist_ffi::rist_start(ctx) } != 0 {
                cleanup(ctx, logging);
                return Err(TransportError::Connect(ERR_START));
            }

            // SAFETY: ctx was checked non-null above; `Box::into_raw` never yields
            // null. Both are live and now owned by the returned handle.
            Ok(Sender::Live {
                ctx: unsafe { NonNull::new_unchecked(ctx) },
                logging: unsafe { NonNull::new_unchecked(logging) },
            })
        }
    }

    /// Destroy a live context then free the logging settings it referenced — order
    /// matters: librist may touch the logging pointer while tearing the context down.
    /// If `rist_destroy` reports failure the context may still reference `logging`,
    /// so each failed destroy retains its logging allocation rather than
    /// freeing memory the context might still use.
    fn cleanup(ctx: *mut rist_ffi::rist_ctx, logging: *mut rist_ffi::rist_logging_settings) {
        cleanup_with(
            ctx.is_null(),
            logging.is_null(),
            // SAFETY: `ctx` was produced by this module and passed in exactly once,
            // so destroying it here is not a double-free.
            || unsafe { rist_ffi::rist_destroy(ctx) },
            // SAFETY: `logging` is a live `Box::into_raw` pointer from this module;
            // only reached on a clean destroy, when librist no longer references it.
            || unsafe { drop(Box::from_raw(logging)) },
        );
    }

    /// Core of [`cleanup`], parameterized over the destroy FFI and the logging free
    /// so the leak-on-failure path is unit-testable without a real librist context.
    /// `rist_destroy` returns 0 on success and a negative code on failure; the
    /// logging settings are freed only on a clean (`rc == 0`) teardown, otherwise
    /// leaked to avoid touching memory librist may still reference.
    fn cleanup_with(
        ctx_is_null: bool,
        logging_is_null: bool,
        destroy: impl FnOnce() -> c_int,
        free_logging: impl FnOnce(),
    ) {
        let destroy_rc = if ctx_is_null { 0 } else { destroy() };
        if logging_is_null {
            return;
        }
        if destroy_rc == 0 {
            free_logging();
        } else {
            cerastream_core::jlog!(Error,
                "cerastream-transport: rist_destroy failed (code {destroy_rc}); leaking logging settings to avoid use-after-free"
            );
        }
    }

    /// Whether a peer connects out (`rist://host`) or listens (`rist://@host`). The
    /// `@` prefix is librist's caller-vs-listener selector.
    #[derive(Clone, Copy)]
    enum PeerRole {
        Caller,
        // Only the in-process loopback test creates a listener peer; the production
        // sender is caller-only.
        #[cfg_attr(not(test), allow(dead_code))]
        Listener,
    }

    fn hostname(host: &str) -> bool {
        let name = host.strip_suffix('.').unwrap_or(host);
        name.len() <= 253
            && name.bytes().any(|b| b.is_ascii_alphabetic())
            && name.split('.').all(|label| {
                (1..=63).contains(&label.len())
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
    }

    fn peer_url(host: &str, port: u16, role: PeerRole) -> Result<CString, TransportError> {
        let at = match role {
            PeerRole::Caller => "",
            PeerRole::Listener => "@",
        };
        let literal = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        let url = if let Ok(ip) = literal.parse::<std::net::Ipv6Addr>() {
            format!("rist://{at}[{ip}]:{port}")
        } else if host.parse::<std::net::Ipv4Addr>().is_ok() || hostname(host) {
            format!("rist://{at}{host}:{port}")
        } else {
            return Err(TransportError::Resolve(host.to_string()));
        };
        CString::new(url).map_err(|_| TransportError::Resolve(host.to_string()))
    }

    /// Parse a `rist://[@]host:port` URL into a peer config and attach it to `ctx`.
    /// Going through `rist_parse_address2` (librist's own URL parser) populates the
    /// address family, port, and caller/listener flag correctly for IPv4, IPv6, and
    /// hostnames — the manual struct path mis-handles them.
    ///
    /// # Safety
    /// `ctx` must be a live RIST context.
    unsafe fn add_peer(
        ctx: *mut rist_ffi::rist_ctx,
        host: &str,
        port: u16,
        role: PeerRole,
    ) -> Result<(), TransportError> {
        let url = peer_url(host, port, role)?;

        let mut pc: *mut rist_ffi::rist_peer_config = ptr::null_mut();
        let parsed = rist_ffi::rist_parse_address2(url.as_ptr(), &mut pc);
        attach_parsed(parsed, &mut pc, |config| {
            let mut peer = ptr::null_mut();
            rist_ffi::rist_peer_create(ctx, &mut peer, config)
        })
    }

    /// `pc` is the output of `rist_parse_address2`, initially null.
    unsafe fn attach_parsed(
        parsed: c_int,
        pc: &mut *mut rist_ffi::rist_peer_config,
        create: impl FnOnce(*mut rist_ffi::rist_peer_config) -> c_int,
    ) -> Result<(), TransportError> {
        if pc.is_null() {
            return Err(TransportError::Connect(ERR_PEER_CONFIG));
        }
        // librist can allocate before rejecting options, including with a
        // positive status. Peer creation borrows the config only on success.
        let result = if parsed != 0 {
            Err(TransportError::Connect(ERR_PEER_CONFIG))
        } else if create(*pc) != 0 {
            Err(TransportError::Connect(ERR_PEER_CREATE))
        } else {
            Ok(())
        };
        rist_ffi::rist_peer_config_free2(pc);
        result
    }

    impl Transport for Rist {
        fn start(&self, cfg: &TransportConfig) -> Result<(), TransportError> {
            // Build + connect with NO guard held, so the librist FFI never runs under
            // the lock the send/stats hot paths take.
            let handle = Arc::new(RistHandle::new(Self::connect(cfg)?));
            // Swap the slot under the write guard, then release it BEFORE retiring the
            // old handle — destruction must not run under the lock (a reconnect drives
            // stop→start, but be defensive about a leftover context).
            let old = self.state.write().replace(handle);
            if let Some(old) = old {
                self.reaper.retire(old);
            }
            Ok(())
        }

        fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
            // Clone the owning handle under the read guard, then RELEASE the guard
            // before any FFI: the clone keeps the context alive for the whole send,
            // even if stop()/start() retire it concurrently.
            let handle = {
                let guard = self.state.read();
                match guard.as_ref() {
                    Some(handle) => Arc::clone(handle),
                    None => return Err(TransportError::NotConnected),
                }
            };
            let sent = handle.sender.lock().send(payload)?;
            handle.bytes_sent.fetch_add(sent as u64, Ordering::Relaxed);
            Ok(sent)
        }

        fn stats(&self) -> Result<TransportStats, TransportError> {
            // No native call or sender lock: stats cannot wait behind a write.
            let state = self.state.read();
            let handle = state.as_ref().ok_or(TransportError::NotConnected)?;
            let bytes = handle.bytes_sent.load(Ordering::Relaxed);
            let secs = handle.started.elapsed().as_secs_f64();
            let send_rate_mbps = if secs > 0.0 {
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
            // Pull the handle under the write guard, release it, then retire the old
            // handle to the reaper — never destroy under the lock or on this thread.
            let old = self.state.write().take();
            if let Some(old) = old {
                self.reaper.retire(old);
            }
        }
    }

    impl Drop for Rist {
        fn drop(&mut self) {
            self.stop();
            // Signal the reaper to drain and join it, so any in-flight `rist_destroy`
            // completes before this sender is gone.
            self.reaper.shutdown();
        }
    }

    /// A one-shot rendezvous run inside the sentinel's first write, used by
    /// `rist_lifecycle_race` to land a `stop()` between the send's `Arc` clone and
    /// its write to the context.
    #[cfg(test)]
    type WriteGate = Box<dyn FnOnce() + Send>;

    /// Sentinel that stands in for a librist context so the lifecycle is assertable
    /// without librist: it records whether any write landed AFTER the destroy and on
    /// WHICH thread the destroy ran. The test keeps its own `Arc<TestCtx>`, so the
    /// sentinel survives the handle's destruction to be inspected — modelling a freed
    /// librist context that, in the pre-fix code, a racing write would have touched.
    #[cfg(test)]
    pub(crate) struct TestCtx {
        destroyed: std::sync::atomic::AtomicBool,
        writes_after_destroy: std::sync::atomic::AtomicUsize,
        destroy_thread: Mutex<Option<ThreadId>>,
        on_first_write: Mutex<Option<WriteGate>>,
    }

    #[cfg(test)]
    impl TestCtx {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                destroyed: std::sync::atomic::AtomicBool::new(false),
                writes_after_destroy: std::sync::atomic::AtomicUsize::new(0),
                destroy_thread: Mutex::new(None),
                on_first_write: Mutex::new(None),
            })
        }

        fn set_write_gate(&self, gate: WriteGate) {
            *self.on_first_write.lock() = Some(gate);
        }

        fn record_write(&self) {
            // Run the one-shot rendezvous (lock released first) before observing the
            // destroyed flag, so the test can interleave stop()+retire here.
            let gate = self.on_first_write.lock().take();
            if let Some(gate) = gate {
                gate();
            }
            if self.destroyed.load(Ordering::Acquire) {
                self.writes_after_destroy.fetch_add(1, Ordering::Relaxed);
            }
        }

        fn record_destroy(&self) {
            // Record the FIRST destroyer's thread (idempotent): the fix destroys
            // exactly once, on the reaper; a pre-fix inline destroy would pin the
            // caller thread here and be caught.
            let mut slot = self.destroy_thread.lock();
            if slot.is_none() {
                *slot = Some(std::thread::current().id());
            }
            self.destroyed.store(true, Ordering::Release);
        }

        fn writes_after_destroy(&self) -> usize {
            self.writes_after_destroy.load(Ordering::Acquire)
        }

        fn destroy_thread(&self) -> Option<ThreadId> {
            *self.destroy_thread.lock()
        }
    }

    #[cfg(test)]
    impl Rist {
        /// Install a sentinel-backed handle through the SAME slot production uses, so
        /// `send`/`stop`/`Drop` exercise the real guard + reaper path.
        fn install_test_handle(&self, ctx: Arc<TestCtx>) {
            let handle = Arc::new(RistHandle::new(Sender::Test(ctx)));
            let old = self.state.write().replace(handle);
            if let Some(old) = old {
                self.reaper.retire(old);
            }
        }

        fn reaper_thread_id(&self) -> ThreadId {
            self.reaper.thread_id
        }
    }

    /// In-process librist *receiver* for the loopback round-trip test — the RIST
    /// analogue of `srt.rs`'s `test_listener`. A real receiver is required because
    /// the simple-profile sender only flushes media once a peer proves alive over
    /// RTCP; a passive UDP socket never gets there. Sender-only production code never
    /// needs this, so it is test-gated and lives next to the FFI it wraps.
    #[cfg(test)]
    pub(crate) mod test_receiver {
        use super::*;
        use std::os::raw::c_int;

        pub struct Receiver {
            ctx: *mut rist_ffi::rist_ctx,
            logging: *mut rist_ffi::rist_logging_settings,
            pub port: u16,
        }

        impl Receiver {
            /// Bind a simple-profile listener on an EVEN loopback port. The free port
            /// is probed with a throwaway std bind (simple profile reserves port+1 for
            /// RTCP, so it must be even); librist then binds it.
            pub fn bind_even() -> Self {
                for _ in 0..64 {
                    let Some(port) = probe_free_even_port() else {
                        continue;
                    };
                    if let Some(rx) = Self::try_bind(port) {
                        return rx;
                    }
                }
                panic!("could not stand up a librist receiver on an even loopback port");
            }

            fn try_bind(port: u16) -> Option<Self> {
                // SAFETY: disabled-logging settings (level/socket sentinels) handed to
                // a fresh receiver context. The FIFO size hint is best effort.
                unsafe {
                    let mut settings: rist_ffi::rist_logging_settings = std::mem::zeroed();
                    settings.log_level = rist_ffi::rist_log_level_RIST_LOG_DISABLE;
                    settings.log_socket = -1;
                    let logging = Box::into_raw(Box::new(settings));

                    let mut ctx: *mut rist_ffi::rist_ctx = ptr::null_mut();
                    if rist_ffi::rist_receiver_create(
                        &mut ctx,
                        rist_ffi::rist_profile_RIST_PROFILE_SIMPLE,
                        logging,
                    ) != 0
                        || ctx.is_null()
                    {
                        drop(Box::from_raw(logging));
                        return None;
                    }
                    rist_ffi::rist_receiver_set_output_fifo_size(ctx, 1024);

                    if add_peer(ctx, "127.0.0.1", port, PeerRole::Listener).is_err()
                        || rist_ffi::rist_start(ctx) != 0
                    {
                        cleanup(ctx, logging);
                        return None;
                    }
                    Some(Receiver { ctx, logging, port })
                }
            }

            /// Pull one decapsulated payload from the receiver fifo, or `None` if none
            /// arrived within `timeout_ms`.
            pub fn read(&self, timeout_ms: c_int) -> Option<Vec<u8>> {
                // SAFETY: ctx is live; data_read2 populates a ref-counted block we free
                // immediately after copying its payload out.
                unsafe {
                    let mut block: *mut rist_ffi::rist_data_block = ptr::null_mut();
                    let rc = rist_ffi::rist_receiver_data_read2(self.ctx, &mut block, timeout_ms);
                    if rc < 1 || block.is_null() {
                        return None;
                    }
                    let b = &*block;
                    let payload =
                        std::slice::from_raw_parts(b.payload.cast::<u8>(), b.payload_len).to_vec();
                    rist_ffi::rist_receiver_data_block_free2(&mut block);
                    Some(payload)
                }
            }
        }

        impl Drop for Receiver {
            fn drop(&mut self) {
                cleanup(self.ctx, self.logging);
            }
        }

        fn probe_free_even_port() -> Option<u16> {
            let sock = std::net::UdpSocket::bind("127.0.0.1:0").ok()?;
            let port = sock.local_addr().ok()?.port();
            port.is_multiple_of(2).then_some(port)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::transport::{Transport, TransportConfig};
        use std::time::{Duration, Instant};

        fn synthetic_ts(packets: usize) -> Vec<u8> {
            let mut buf = vec![0u8; packets * 188];
            for (i, b) in buf.iter_mut().enumerate() {
                *b = if i % 188 == 0 { 0x47 } else { (i & 0xff) as u8 };
            }
            buf
        }

        #[test]
        fn cleanup_leaks_logging_when_destroy_fails() {
            let freed = std::cell::Cell::new(false);
            cleanup_with(false, false, || -1, || freed.set(true));
            assert!(
                !freed.get(),
                "logging must be leaked (not freed) when rist_destroy fails, or it is a use-after-free"
            );
        }

        #[test]
        fn cleanup_frees_logging_when_destroy_succeeds() {
            let freed = std::cell::Cell::new(false);
            cleanup_with(false, false, || 0, || freed.set(true));
            assert!(
                freed.get(),
                "logging must be freed once rist_destroy succeeds and the context lets go of it"
            );
        }

        #[test]
        fn rejected_parse_releases_allocated_peer_without_attaching() {
            for status in [-1, 1] {
                let mut pc = ptr::null_mut();
                // SAFETY: real parser allocation, consumed once by attach_parsed.
                unsafe {
                    assert_eq!(
                        rist_ffi::rist_parse_address2(c"rist://127.0.0.1:5000".as_ptr(), &mut pc),
                        0
                    );
                    assert!(!pc.is_null());
                    let result =
                        attach_parsed(status, &mut pc, |_| panic!("attached rejected peer"));
                    assert_eq!(result, Err(TransportError::Connect(ERR_PEER_CONFIG)));
                    assert!(pc.is_null(), "librist did not release the peer config");
                }
            }
        }

        #[test]
        fn a_retired_write_does_not_raise_the_new_session_rate() {
            let tx = Arc::new(Rist::new().unwrap());
            let old = TestCtx::new();
            tx.install_test_handle(Arc::clone(&old));
            let replacing = Arc::clone(&tx);
            old.set_write_gate(Box::new(move || {
                replacing.stop();
                replacing.install_test_handle(TestCtx::new());
            }));
            assert_eq!(tx.send(&[0x47; 188]), Ok(188));
            assert_eq!(tx.stats().unwrap().send_rate_mbps, 0.0);
            assert_eq!(tx.send(&[0x47; 188]), Ok(188));
            assert!(tx.stats().unwrap().send_rate_mbps > 0.0);
        }

        #[test]
        fn one_context_never_executes_two_writes_at_once() {
            let tx = Rist::new().unwrap();
            let ctx = TestCtx::new();
            tx.install_test_handle(Arc::clone(&ctx));
            let (entered, first) = mpsc::channel();
            let (release, wait) = mpsc::channel();
            ctx.set_write_gate(Box::new(move || {
                entered.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
            }));
            std::thread::scope(|scope| {
                let a = scope.spawn(|| tx.send(&[1]));
                first.recv_timeout(Duration::from_secs(5)).unwrap();
                let (writing, second) = mpsc::channel();
                ctx.set_write_gate(Box::new(move || writing.send(()).unwrap()));
                let b = scope.spawn(|| tx.send(&[2]));
                let overlap = second.recv_timeout(Duration::from_millis(100));
                release.send(()).unwrap();
                assert_eq!(a.join().unwrap(), Ok(1));
                assert_eq!(b.join().unwrap(), Ok(1));
                assert_eq!(overlap, Err(mpsc::RecvTimeoutError::Timeout));
                second.try_recv().unwrap();
            });
        }

        #[test]
        fn rist_simple_profile_roundtrip() {
            let rx = test_receiver::Receiver::bind_even();
            let tx = Rist::new().expect("reaper thread must spawn");
            tx.start(&TransportConfig::new("127.0.0.1", rx.port))
                .expect("rist sender must start");

            let frame = synthetic_ts(7);
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut received = None;
            while Instant::now() < deadline {
                tx.send(&frame).expect("rist send must accept the TS frame");
                if let Some(payload) = rx.read(50) {
                    received = Some(payload);
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            tx.stop();

            let payload =
                received.expect("a TS payload must round-trip through a real librist receiver");
            assert_eq!(
                payload[0], 0x47,
                "round-tripped simple-profile payload must start with a TS sync byte"
            );
            assert_eq!(
                payload.len() % 188,
                0,
                "payload must be whole 188-byte TS packets"
            );
        }

        #[test]
        fn capture_guard_rist_formats_only_hosts_and_literals() {
            for (host, expected) in [
                ("relay-1.example.", "rist://relay-1.example.:5000"),
                ("localhost", "rist://localhost:5000"),
                ("192.0.2.1", "rist://192.0.2.1:5000"),
                ("2001:db8::1", "rist://[2001:db8::1]:5000"),
                ("[::1]", "rist://[::1]:5000"),
            ] {
                assert_eq!(
                    peer_url(host, 5000, PeerRole::Caller)
                        .unwrap()
                        .to_str()
                        .unwrap(),
                    expected
                );
            }
            for host in [
                "",
                "relay?x",
                "a#b",
                "@name",
                "host:123",
                "a b",
                "host/path",
                "[example]",
                "a..b",
                "-name",
                "name-",
                "999.0.0.1",
                "host\n",
                "relay%20",
                "[::1]:42",
                &"a".repeat(64),
                &"abc.".repeat(64),
            ] {
                assert!(peer_url(host, 5000, PeerRole::Caller).is_err(), "{host}");
            }
        }

        #[test]
        fn capture_guard_rist_requires_a_host() {
            let tx = Rist::new().unwrap();
            let host = "127.0.0.1/path";
            assert!(matches!(
                tx.start(&TransportConfig::new(host, 5000)),
                Err(TransportError::Resolve(value)) if value == host
            ));
        }

        #[test]
        fn odd_data_port_is_rejected() {
            let tx = Rist::new().expect("reaper thread must spawn");
            assert!(
                tx.start(&TransportConfig::new("127.0.0.1", 5001)).is_err(),
                "simple profile must reject an odd data port"
            );
            assert!(!tx.is_connected());
        }

        /// Deterministic send-vs-destroy race (C1): a barrier forces `stop()` to
        /// retire the context in the window between a `send`'s `Arc` clone and its
        /// write. The lifecycle guard must (i) keep the context alive so NO write
        /// lands after destroy, and (ii) run the destroy on the reaper thread, never
        /// the caller/streaming thread. On the pre-fix `AtomicPtr` design — where
        /// `send` loaded a raw pointer with no keep-alive and `stop` called
        /// `rist_destroy` inline on the caller thread — both assertions fail (a write
        /// touches the freed context; the destroy runs on the caller). See the PR
        /// notes / evidence for the captured red run of that simulated pre-fix path.
        #[test]
        fn rist_lifecycle_race() {
            use std::sync::Barrier;

            let ctx = TestCtx::new();
            let reaper_id;
            {
                let rist = Arc::new(Rist::new().expect("reaper thread must spawn"));
                reaper_id = rist.reaper_thread_id();
                rist.install_test_handle(Arc::clone(&ctx));

                let cloned = Arc::new(Barrier::new(2));
                let released = Arc::new(Barrier::new(2));
                {
                    let cloned = Arc::clone(&cloned);
                    let released = Arc::clone(&released);
                    ctx.set_write_gate(Box::new(move || {
                        cloned.wait();
                        released.wait();
                    }));
                }

                let sender = {
                    let rist = Arc::clone(&rist);
                    std::thread::spawn(move || {
                        rist.send(&[0x47u8; 188])
                            .expect("send must accept the buffer");
                    })
                };

                cloned.wait(); // the send now holds an Arc clone of the handle
                rist.stop(); // retire the handle while the send is mid-flight
                released.wait(); // let the send perform its write
                sender.join().expect("send thread joins");
                // `rist` drops here: shutdown drains + joins the reaper, so the
                // sentinel's destroy has completed before the assertions below.
            }

            assert_eq!(
                ctx.writes_after_destroy(),
                0,
                "a write landed after rist_destroy — the send-vs-destroy race is still open"
            );
            assert_eq!(
                ctx.destroy_thread(),
                Some(reaper_id),
                "rist_destroy must run on the dedicated reaper thread, never the streaming thread"
            );
        }
    }
}

#[cfg(feature = "rist")]
pub use imp::Rist;

/// Uninhabited RIST seam — cannot be constructed (no variants). See the module
/// docs and `tests/ui/rist_construct.rs` for the compile-time proof. Inhabited
/// only under `--features rist`.
#[cfg(not(feature = "rist"))]
pub enum Rist {}

#[cfg(not(feature = "rist"))]
impl Transport for Rist {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        // Unreachable: `self: &Rist` cannot exist.
        match *self {}
    }

    fn send(&self, _payload: &[u8]) -> Result<usize, TransportError> {
        match *self {}
    }

    fn stats(&self) -> Result<crate::transport::TransportStats, TransportError> {
        match *self {}
    }

    fn stop(&self) {
        match *self {}
    }
}

/// The `rist` arm of [`make_transport`], split out so the one decision that flips
/// with the feature lives in one place: rejected (`NotImplemented`) by default, a
/// real librist sender under `--features rist`.
#[cfg(not(feature = "rist"))]
fn rist_transport() -> Result<Box<dyn Transport>, TransportError> {
    Err(TransportError::NotImplemented("rist"))
}

#[cfg(feature = "rist")]
fn rist_transport() -> Result<Box<dyn Transport>, TransportError> {
    let rist = Rist::new().map_err(|_| TransportError::Connect(imp::ERR_REAPER_SPAWN))?;
    Ok(Box::new(rist))
}

/// Map CeraUI's `relay_protocol` onto a concrete transport, byte-for-byte the
/// policy in `relay.schema.ts`: `srtla` active (default), `srt` direct single-link,
/// `rist` a native librist simple-profile sender when built `--features rist` (else
/// rejected at runtime until librist is linked). RTMP is reached via a separate
/// output knob (Task 26), NOT through `relay_protocol`.
///
/// Construction is lazy: it returns an unconnected transport; the caller drives
/// [`Transport::start`] (so the reconnect controller can `stop`/`start` it).
///
/// # Errors
/// Returns [`TransportError::NotImplemented`] for [`RelayProtocol::Rist`] when the
/// `rist` feature is off, or [`TransportError::Connect`] if the transport's reaper
/// thread fails to spawn.
pub fn make_transport(protocol: RelayProtocol) -> Result<Box<dyn Transport>, TransportError> {
    let spawn_failed = |_| TransportError::Connect(crate::srt_transport::ERR_REAPER_SPAWN);
    match protocol {
        RelayProtocol::Srtla => Ok(Box::new(SrtTransport::srtla_feed().map_err(spawn_failed)?)),
        RelayProtocol::Srt => Ok(Box::new(SrtTransport::srt_direct().map_err(spawn_failed)?)),
        RelayProtocol::Rist => rist_transport(),
    }
}

/// Factory for the RTMP(S) output knob (Task 26). Kept beside the seam so the
/// transport-selection wiring is obvious. RTMP is the single active output when
/// selected — v1 has no parallel/multi-output fan-out.
#[must_use]
pub fn make_rtmp(cfg: RtmpConfig) -> Box<dyn Transport> {
    Box::new(Rtmp::new(cfg))
}
