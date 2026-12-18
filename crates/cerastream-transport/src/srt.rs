//! Safe-ish wrapper over the libsrt FFI — the only module that calls [`crate::ffi`].
//!
//! It replicates ceracoder's `src/net/srt_client.c` call sequence verbatim:
//! `srt_startup` → `srt_create_socket` → `srt_setsockflag`(`SRTO_MAXBW`=0 /
//! `SRTO_OHEADBW`=20 / `SRTO_LATENCY` / `SRTO_STREAMID` / `SRTO_RETRANSMITALGO`=1)
//! → `srt_connect`, plus the per-tick `srt_bstats(clear=1)` +
//! `srt_getsockflag(SRTO_SNDDATA)` the 20 ms bitrate loop reads. One addition is
//! ours: the `SRTO_MININPUTBW` pacing floor, set on a connected socket. The raw
//! `SRTSOCKET` (an `i32`) is handed back to [`SrtTransport`](crate::SrtTransport),
//! which clones the owning handle under a read lock before send and stats calls.

use std::ffi::c_void;
use std::net::{SocketAddr, ToSocketAddrs};
use std::os::raw::c_int;
use std::sync::{Mutex, OnceLock, PoisonError};

use crate::ffi;
use crate::transport::{TransportConfig, TransportError};

mod reconnect;
pub(super) use reconnect::connect_replacement;

/// ceracoder's `SRT_MAX_OHEAD` — retransmission overhead budget (%).
const SRT_MAX_OHEAD: i32 = 20;
/// `srt_send` / `srt_getsockflag` failure sentinel (`#define SRT_ERROR (-1)`).
const SRT_ERROR: c_int = -1;
/// Process-init failure codes carried by [`TransportError::Connect`], extending the
/// connect-path set (`-1` resolve, `-2` socket, `-4` sockopt). Negative codes are
/// transient per [`crate::reconnect::reason_is_permanent`], so a flaky libsrt init
/// retries within the reconnect window instead of aborting.
const ERR_STARTUP: i32 = -5;
const ERR_ATEXIT: i32 = -6;

/// Initialize libsrt exactly once per process, and register `srt_cleanup` to run
/// at process exit. The cleanup is load-bearing: libsrt spawns a background GC
/// thread in `srt_startup`, and letting the process exit without joining it
/// (via `srt_cleanup`) faults as that thread races teardown. `atexit` runs the
/// cleanup once on the main thread after `main` returns — robust no matter how
/// many transports or tests touched SRT.
///
/// Returns an error if `srt_startup` reports failure or the `atexit` registration
/// fails. Success is memoized only when BOTH succeed, so a transient init failure
/// leaves the cell empty and a later [`connect`] retries (libsrt's startup/cleanup
/// keep an instance counter, so repeating the FFI calls is sound).
pub fn ensure_startup() -> Result<(), TransportError> {
    static STARTED: OnceLock<()> = OnceLock::new();
    if STARTED.get().is_some() {
        return Ok(());
    }
    // Serialize concurrent first-callers so the FFI init + atexit run once;
    // re-check under the lock so a racing caller's success is observed.
    static INIT: Mutex<()> = Mutex::new(());
    let _guard = INIT.lock().unwrap_or_else(PoisonError::into_inner);
    if STARTED.get().is_some() {
        return Ok(());
    }

    try_startup(
        // SAFETY: process-wide libsrt init; idempotent via libsrt's instance
        // counter, so a retry after a prior failure is sound.
        || unsafe { ffi::srt_startup() },
        // SAFETY: register the GC-thread join to run after `main` returns.
        || unsafe { libc::atexit(srt_cleanup_at_exit) },
        // SAFETY: paired with the `srt_startup` that just succeeded; balances the
        // instance counter when atexit registration fails.
        || unsafe {
            ffi::srt_cleanup();
        },
    )?;

    let _ = STARTED.set(());
    Ok(())
}

/// The startup sequence, parameterized over its three FFI effects so the failure
/// paths are unit-testable without a real libsrt. `srt_startup` returns 0 (already
/// started) or 1 (first startup) on success and -1 on failure, so the success test
/// is `>= 0` — checking `== 0` would reject the very first startup. On a successful
/// startup but a failed `atexit`, `cleanup` rolls the instance counter back.
fn try_startup(
    startup: impl FnOnce() -> c_int,
    register_atexit: impl FnOnce() -> c_int,
    cleanup: impl FnOnce(),
) -> Result<(), TransportError> {
    if startup() < 0 {
        return Err(TransportError::Connect(ERR_STARTUP));
    }
    if register_atexit() != 0 {
        cleanup();
        return Err(TransportError::Connect(ERR_ATEXIT));
    }
    Ok(())
}

extern "C" fn srt_cleanup_at_exit() {
    // SAFETY: paired with the single `srt_startup` above; joins libsrt's GC thread.
    unsafe {
        ffi::srt_cleanup();
    }
}

/// Translate a resolved [`SocketAddr`] into a `sockaddr_storage` + length for
/// `srt_connect` / `srt_bind`. Built with `libc` so the layout matches the
/// platform ABI the bindgen `sockaddr` shares.
fn to_sockaddr(addr: &SocketAddr) -> (libc::sockaddr_storage, libc::socklen_t) {
    // SAFETY: zeroed storage is a valid (empty) sockaddr; we then fill exactly the
    // family-specific prefix and report its length.
    unsafe {
        let mut storage: libc::sockaddr_storage = std::mem::zeroed();
        let len = match addr {
            SocketAddr::V4(a) => {
                let sin = std::ptr::addr_of_mut!(storage).cast::<libc::sockaddr_in>();
                (*sin).sin_family = libc::AF_INET as libc::sa_family_t;
                (*sin).sin_port = a.port().to_be();
                (*sin).sin_addr = libc::in_addr {
                    s_addr: u32::from_ne_bytes(a.ip().octets()),
                };
                std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t
            }
            SocketAddr::V6(a) => {
                let sin6 = std::ptr::addr_of_mut!(storage).cast::<libc::sockaddr_in6>();
                (*sin6).sin6_family = libc::AF_INET6 as libc::sa_family_t;
                (*sin6).sin6_port = a.port().to_be();
                (*sin6).sin6_addr = libc::in6_addr {
                    s6_addr: a.ip().octets(),
                };
                (*sin6).sin6_flowinfo = a.flowinfo();
                (*sin6).sin6_scope_id = a.scope_id();
                std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t
            }
        };
        (storage, len)
    }
}

/// Set a scalar (`i32`/`i64`) socket option, returning the libsrt error code on
/// failure. `optlen` is `size_of::<T>()`.
///
/// # Safety
/// `sock` must be a live SRT socket and `value` a `#[repr(C)]` scalar matching the
/// option's expected width.
unsafe fn set_flag<T>(sock: ffi::SRTSOCKET, opt: ffi::SRT_SOCKOPT, value: &T) -> Result<(), i32> {
    let rc = ffi::srt_setsockflag(
        sock,
        opt,
        std::ptr::from_ref(value).cast::<c_void>(),
        std::mem::size_of::<T>() as c_int,
    );
    if rc == 0 {
        Ok(())
    } else {
        Err(rc)
    }
}

/// Resolve the operator-requested SRT latency against the receiver-advertised
/// maximum and apply it through `set`, returning the value handed to
/// `SRTO_LATENCY` (post-clamp). A clamped request is reported to operator logs.
///
/// `SRTO_LATENCY` is an **apply-on-reconnect** option: it is set once here, at
/// connect time, before `srt_connect`. There is NO live mid-stream mutation of
/// socket latency — changing it requires a transport reconnect (the engine drives
/// `stop` → `start`, which re-enters this path with the new value).
fn set_latency_flag(
    cfg: &TransportConfig,
    set: impl FnOnce(i32) -> Result<(), i32>,
) -> Result<i32, i32> {
    let resolved = cfg.resolve_latency();
    set(resolved.applied)?;
    if resolved.clamped {
        cerastream_core::jlog!(
            Info,
            "cerastream-transport: SRT latency {} ms exceeds receiver max; clamped to {} ms",
            resolved.requested,
            resolved.applied
        );
    }
    Ok(resolved.applied)
}

/// Apply the FEC packet filter on the egress socket — capability-gated.
///
/// FEC is set ONLY when [`TransportConfig::fec_active`] holds: a filter config is
/// present AND the receiver is affirmatively known to support FEC. The device is
/// the SRT initiator, so setting `SRTO_PACKETFILTER` against an unknown/manual
/// receiver risks a hard `SRT_REJ_FILTER` reject; gating on the receiver
/// capability avoids that (G2). When gated off this is a no-op and the socket is
/// never touched, so a non-FEC receiver is never rejected.
///
/// When applied, `SRTO_PAYLOADSIZE` is reduced first (via `set_payload`) to leave
/// room for the FEC extra header (`packet-filtering-and-fec.md` §828-837), then
/// the full sender config is handed to `SRTO_PACKETFILTER` (via `set_filter`).
/// Both effects are injectable so the gate + values are unit-testable without a
/// real libsrt socket. Returns the filter actually applied (`None` ⇒ gated off).
fn set_fec_filter(
    cfg: &TransportConfig,
    set_payload: impl FnOnce(i32) -> Result<(), i32>,
    set_filter: impl FnOnce(&str) -> Result<(), i32>,
) -> Result<Option<String>, i32> {
    match cfg.fec_filter() {
        Some(filter) => {
            set_payload(cfg.effective_payload_size() as i32)?;
            set_filter(filter)?;
            Ok(Some(filter.to_string()))
        }
        None => Ok(None),
    }
}

/// Open an SRT connection mirroring `srt_client_connect`. Returns the live socket,
/// or a [`TransportError::Connect`] carrying the SRT reject reason (or a negative
/// local-setup code: `-1` resolve, `-2` socket create, `-4` sockopt) so the
/// reconnect controller can classify it.
///
/// `timeout_ms` is applied to `SRTO_CONNTIMEO` before `srt_connect`. This module
/// owns no policy for it — the caller's `SrtRole::connect_timeout_ms` does.
pub fn connect(cfg: &TransportConfig, timeout_ms: i32) -> Result<ffi::SRTSOCKET, TransportError> {
    ensure_startup()?;
    let addrs = resolve(cfg)?;
    crate::progress::step();
    let socket = Candidate::new(cfg, timeout_ms)?;
    let mut reject = TransportError::Connect(-3);
    for addr in addrs {
        match socket.dial(&addr) {
            Ok(()) => return Ok(socket.into_raw()),
            Err(error) => {
                reject = error;
                crate::progress::step();
            }
        }
    }
    Err(reject)
}

fn resolve(cfg: &TransportConfig) -> Result<impl Iterator<Item = SocketAddr>, TransportError> {
    // Resolve host:port (getaddrinfo under the hood), like ceracoder's AF_UNSPEC
    // lookup. An empty result set is a resolve failure (local code -1).
    let mut addrs = (cfg.host.as_str(), cfg.port)
        .to_socket_addrs()
        .map_err(|_| TransportError::Connect(-1))?
        .peekable();
    if addrs.peek().is_none() {
        return Err(TransportError::Connect(-1));
    }
    Ok(addrs)
}

/// Owns an unpublished socket; failure cannot leave it in the transport slot.
struct Candidate(ffi::SRTSOCKET);

impl Candidate {
    fn new(cfg: &TransportConfig, timeout_ms: i32) -> Result<Self, TransportError> {
        // SAFETY: the caller has initialized libsrt; a valid result has one owner.
        let sock = unsafe { ffi::srt_create_socket() };
        if sock == ffi::SRT_INVALID_SOCK {
            return Err(TransportError::Connect(-2));
        }
        let socket = Self(sock);
        socket.configure(cfg, timeout_ms)?;
        Ok(socket)
    }

    fn configure(&self, cfg: &TransportConfig, timeout_ms: i32) -> Result<(), TransportError> {
        let sock = self.0;
        // SRTO_MAXBW = 0 (auto, input-rate based) + SRTO_OHEADBW overhead, guarded
        // by SRT_MAX_OHEAD > 0 exactly as the C `#if`.
        // SAFETY: the candidate owns the live socket; each option gets its
        // matching scalar or a byte pointer valid for the given length.
        let setup = || unsafe {
            // Never left at libsrt's 3000 ms default: the srtla path cannot make it
            // (the far-side SRT socket appears only ~2.7 s in), so the default failed
            // roughly half of all stream starts on SRT_REJ_TIMEOUT.
            set_flag(sock, ffi::SRT_SOCKOPT_SRTO_CONNTIMEO, &timeout_ms)?;
            let max_bw: i64 = 0;
            set_flag(sock, ffi::SRT_SOCKOPT_SRTO_MAXBW, &max_bw)?;
            let ohead: i32 = SRT_MAX_OHEAD;
            set_flag(sock, ffi::SRT_SOCKOPT_SRTO_OHEADBW, &ohead)?;
            set_latency_flag(cfg, |ms| set_flag(sock, ffi::SRT_SOCKOPT_SRTO_LATENCY, &ms))?;
            if let Some(stream_id) = &cfg.stream_id {
                let bytes = stream_id.as_bytes();
                let rc = ffi::srt_setsockflag(
                    sock,
                    ffi::SRT_SOCKOPT_SRTO_STREAMID,
                    bytes.as_ptr().cast::<c_void>(),
                    bytes.len() as c_int,
                );
                if rc != 0 {
                    return Err(rc);
                }
            }
            // SRTO_RETRANSMITALGO = 1 (reduced retransmission).
            let algo: i32 = 1;
            set_flag(sock, ffi::SRT_SOCKOPT_SRTO_RETRANSMITALGO, &algo)?;
            set_fec_filter(
                cfg,
                |plsize| set_flag(sock, ffi::SRT_SOCKOPT_SRTO_PAYLOADSIZE, &plsize),
                |filter| {
                    let bytes = filter.as_bytes();
                    let rc = ffi::srt_setsockflag(
                        sock,
                        ffi::SRT_SOCKOPT_SRTO_PACKETFILTER,
                        bytes.as_ptr().cast::<c_void>(),
                        bytes.len() as c_int,
                    );
                    if rc == 0 {
                        Ok(())
                    } else {
                        Err(rc)
                    }
                },
            )?;
            Ok(())
        };
        setup().map_err(|_: i32| TransportError::Connect(-4))
    }

    fn dial(&self, addr: &SocketAddr) -> Result<(), TransportError> {
        let (storage, len) = to_sockaddr(addr);
        // SAFETY: self owns the socket and storage is initialized for this family.
        let rc = unsafe {
            ffi::srt_connect(
                self.0,
                std::ptr::addr_of!(storage).cast::<ffi::sockaddr>(),
                len as c_int,
            )
        };
        if rc != 0 {
            return Err(self.rejection());
        }
        Ok(())
    }

    fn rejection(&self) -> TransportError {
        // SAFETY: the socket is owned by self and has not been closed.
        TransportError::Connect(unsafe { ffi::srt_getrejectreason(self.0) })
    }

    fn into_raw(self) -> ffi::SRTSOCKET {
        let sock = self.0;
        std::mem::forget(self);
        sock
    }
}

impl Drop for Candidate {
    fn drop(&mut self) {
        // SAFETY: no send/stats caller can access an unpublished socket.
        if let Err(code) = unsafe { close(self.0) } {
            cerastream_core::jlog!(Warning, "SRT candidate close failed: {code}");
        }
    }
}

/// The SRT clock, in µs: the time base of every packet's origin time.
pub fn now_us() -> i64 {
    // SAFETY: reads a clock; it has no preconditions.
    unsafe { ffi::srt_time_now() }
}

/// When `sock` was connected, on the clock of [`now_us`]. libsrt refuses a packet
/// whose origin lies before it.
///
/// # Safety
/// `sock` must be a live SRT socket.
pub unsafe fn connection_time_us(sock: ffi::SRTSOCKET) -> i64 {
    ffi::srt_connection_time(sock)
}

/// One `srt_sendmsg2` whose origin time is `origin_us`. The receiver plays the
/// packet one latency after its origin, whenever it was handed over. Returns bytes
/// accepted, or the libsrt error code.
///
/// # Safety
/// `sock` must be a live SRT socket.
pub unsafe fn send(sock: ffi::SRTSOCKET, buf: &[u8], origin_us: i64) -> Result<i32, i32> {
    // libsrt writes the packet's numbers into the control block, so each call
    // starts from the defaults.
    let mut control: ffi::SRT_MSGCTRL = std::mem::zeroed();
    ffi::srt_msgctrl_init(&mut control);
    control.srctime = origin_us;
    let n = ffi::srt_sendmsg2(
        sock,
        buf.as_ptr().cast::<std::os::raw::c_char>(),
        buf.len() as c_int,
        &mut control,
    );
    if n == SRT_ERROR {
        // The call only returns the SRT_ERROR (-1) sentinel; the actual cause
        // lives in srt_getlasterror. Surface the real code so reconnect
        // classification (reason_is_permanent) and operator logs are usable.
        Err(ffi::srt_getlasterror(std::ptr::null_mut()))
    } else {
        Ok(n)
    }
}

/// `srt_bistats(clear=1, instantaneous=1)`: the snapshot the 20 ms loop reads. The
/// send-buffer figures are the current ones; `srt_bstats` would return their moving
/// average, which still shows a backlog after it is gone.
///
/// # Safety
/// `sock` must be a live SRT socket.
pub unsafe fn bstats(sock: ffi::SRTSOCKET) -> Result<ffi::SRT_TRACEBSTATS, i32> {
    let mut perf: ffi::SRT_TRACEBSTATS = std::mem::zeroed();
    let rc = ffi::srt_bistats(sock, &mut perf, 1, 1);
    if rc == 0 {
        Ok(perf)
    } else {
        Err(ffi::srt_getlasterror(std::ptr::null_mut()))
    }
}

/// `srt_getsockflag(SRTO_SNDDATA)` — packets currently in the send buffer, the
/// primary buffer-depth signal the adaptive balancer keys off.
///
/// # Safety
/// `sock` must be a live SRT socket.
pub unsafe fn snd_data(sock: ffi::SRTSOCKET) -> Result<i32, i32> {
    let mut val: c_int = 0;
    let mut len = std::mem::size_of::<c_int>() as c_int;
    let rc = ffi::srt_getsockflag(
        sock,
        ffi::SRT_SOCKOPT_SRTO_SNDDATA,
        std::ptr::addr_of_mut!(val).cast::<c_void>(),
        &mut len,
    );
    if rc == 0 {
        Ok(val)
    } else {
        Err(rc)
    }
}

/// Floor libsrt's input-rate estimate (`SRTO_MININPUTBW`) at `kbps`. With
/// `SRTO_MAXBW`=0 libsrt paces at max(floor, measured input) plus `SRTO_OHEADBW`,
/// and a connected socket re-derives that pace as soon as it takes the option.
/// Returns the libsrt error code on refusal (a closed or broken socket).
///
/// Never call this while another thread can be in `srt_send` on `sock`. libsrt
/// takes the connection lock and then waits for the send lock, which an `srt_send`
/// on a full buffer keeps until an ACK frees space, and processing that ACK needs
/// the connection lock: neither call ever returns, and the stream stops for good.
///
/// # Safety
/// `sock` must be an SRT socket handle.
pub unsafe fn set_input_rate_floor(sock: ffi::SRTSOCKET, kbps: u32) -> Result<(), i32> {
    // libsrt takes the floor in bytes per second.
    let floor = i64::from(kbps) * 1000 / 8;
    set_flag(sock, ffi::SRT_SOCKOPT_SRTO_MININPUTBW, &floor)
        .map_err(|_| ffi::srt_getlasterror(std::ptr::null_mut()))
}

/// Close an SRT socket. Safe to call on an already-closed / invalid handle.
/// Returns the libsrt error code (also logged) if `srt_close` reports non-zero;
/// `Ok(())` when the handle was already invalid or the close succeeded.
///
/// # Safety
/// `sock` is an SRT socket handle; double-close is tolerated by libsrt.
pub unsafe fn close(sock: ffi::SRTSOCKET) -> Result<(), i32> {
    if sock == ffi::SRT_INVALID_SOCK {
        return Ok(());
    }
    let rc = ffi::srt_close(sock);
    if rc == 0 {
        Ok(())
    } else {
        cerastream_core::jlog!(
            Error,
            "cerastream-transport: srt_close({sock}) failed (code {rc})"
        );
        Err(rc)
    }
}

#[cfg(test)]
mod startup_tests {
    use super::*;
    use std::cell::Cell;

    // `connect` runs `ensure_startup()?` before `srt_create_socket`, so these
    // exercise the `try_startup` seam `ensure_startup` delegates to: the same
    // failure paths `connect` short-circuits on, injectable without a real libsrt.

    #[test]
    fn startup_failure_is_typed_and_short_circuits() {
        let atexit_attempted = Cell::new(false);
        let cleanup_ran = Cell::new(false);
        let res = try_startup(
            || -1,
            || {
                atexit_attempted.set(true);
                0
            },
            || cleanup_ran.set(true),
        );
        assert_eq!(res, Err(TransportError::Connect(ERR_STARTUP)));
        assert!(
            !atexit_attempted.get(),
            "atexit must not be attempted when srt_startup fails"
        );
        assert!(
            !cleanup_ran.get(),
            "cleanup must not run when srt_startup never succeeded"
        );
    }

    #[test]
    fn atexit_failure_rolls_back_startup_and_is_typed() {
        let cleanup_ran = Cell::new(false);
        let res = try_startup(|| 0, || 1, || cleanup_ran.set(true));
        assert_eq!(res, Err(TransportError::Connect(ERR_ATEXIT)));
        assert!(
            cleanup_ran.get(),
            "srt_cleanup must roll back the startup when atexit registration fails"
        );
    }

    #[test]
    fn first_startup_return_of_one_is_success() {
        let res = try_startup(|| 1, || 0, || panic!("cleanup must not run on success"));
        assert!(
            res.is_ok(),
            "srt_startup()==1 (first startup) is success, not failure"
        );
    }

    #[test]
    fn already_started_return_of_zero_is_success() {
        let res = try_startup(|| 0, || 0, || panic!("cleanup must not run on success"));
        assert!(res.is_ok());
    }
}

#[cfg(test)]
mod latency_tests {
    use super::*;
    use std::cell::Cell;

    // `connect` applies SRTO_LATENCY through `set_latency_flag`, so these inject a
    // recording setter to assert the exact value that reaches `srt_setsockflag`,
    // without a real libsrt socket — the same FFI-seam pattern as `try_startup`.

    #[test]
    fn configured_latency_reaches_setsockflag_verbatim() {
        let cfg = TransportConfig::new("relay", 8890).with_latency_ms(500);
        let seen = Cell::new(None);
        let applied = set_latency_flag(&cfg, |ms| {
            seen.set(Some(ms));
            Ok(())
        })
        .expect("setter succeeds");
        assert_eq!(applied, 500);
        assert_eq!(
            seen.get(),
            Some(500),
            "the operator latency is the value handed to SRTO_LATENCY"
        );
    }

    #[test]
    fn latency_above_receiver_max_is_clamped_and_reported() {
        let cfg = TransportConfig::new("relay", 8890)
            .with_latency_ms(10_000)
            .with_latency_max_ms(3500);
        let seen = Cell::new(None);
        let applied = set_latency_flag(&cfg, |ms| {
            seen.set(Some(ms));
            Ok(())
        })
        .expect("setter succeeds");
        assert_eq!(applied, 3500, "request is clamped to the receiver max");
        assert_eq!(
            seen.get(),
            Some(3500),
            "the clamped value — not the 10000 request — reaches SRTO_LATENCY"
        );
        let resolved = cfg.resolve_latency();
        assert!(resolved.clamped, "the clamp is reported on the resolution");
        assert_eq!(resolved.requested, 10_000);
    }

    #[test]
    fn latency_within_receiver_max_passes_through() {
        let cfg = TransportConfig::new("relay", 8890)
            .with_latency_ms(1500)
            .with_latency_max_ms(3500);
        let resolved = cfg.resolve_latency();
        assert_eq!(resolved.applied, 1500, "a value under the cap is untouched");
        assert!(!resolved.clamped);
    }

    #[test]
    fn setter_failure_propagates() {
        let cfg = TransportConfig::new("relay", 8890)
            .with_latency_ms(10_000)
            .with_latency_max_ms(3500);
        let err = set_latency_flag(&cfg, |_| Err(-7)).unwrap_err();
        assert_eq!(err, -7, "a failed srt_setsockflag surfaces its error code");
    }
}

#[cfg(test)]
mod fec_tests {
    use super::*;
    use crate::transport::{PAYLOAD_FULL, TS_PACKET_BYTES};
    use std::cell::Cell;
    use std::cell::RefCell;

    const SENDER_FEC: &str = "fec,layout:staircase,rows:10,cols:10,arq:onreq";

    // `connect` applies the FEC packet filter through `set_fec_filter`, so these
    // inject recording closures to assert the exact gate decision + values that
    // reach `SRTO_PACKETFILTER` / `SRTO_PAYLOADSIZE` without a real libsrt socket
    // — the same FFI-seam pattern as `set_latency_flag`.

    #[test]
    fn fec_applied_when_receiver_supports_fec() {
        let cfg = TransportConfig::new("relay", 8890)
            .with_fec(SENDER_FEC)
            .with_receiver_supports_fec(true);
        let seen_payload = Cell::new(None);
        let seen_filter = RefCell::new(None);
        let applied = set_fec_filter(
            &cfg,
            |pl| {
                seen_payload.set(Some(pl));
                Ok(())
            },
            |f| {
                *seen_filter.borrow_mut() = Some(f.to_string());
                Ok(())
            },
        )
        .expect("setters succeed");

        assert_eq!(
            applied.as_deref(),
            Some(SENDER_FEC),
            "the full sender FEC config is applied"
        );
        assert_eq!(seen_filter.borrow().as_deref(), Some(SENDER_FEC));
        let pl = seen_payload.get().expect("SRTO_PAYLOADSIZE is set for FEC");
        assert!(
            pl < PAYLOAD_FULL as i32,
            "payload {pl} must be reduced below the {PAYLOAD_FULL}-byte default to leave room for FEC overhead"
        );
        assert_eq!(
            pl % TS_PACKET_BYTES as i32,
            0,
            "payload stays a whole multiple of 188 (TS packet)"
        );
    }

    #[test]
    fn fec_not_applied_when_receiver_not_fec() {
        // FEC profile (filter present) but the receiver is NOT known FEC-capable:
        // the filter must NOT be set — neither sockopt is touched — so the
        // device-as-initiator is never SRT_REJ_FILTER-rejected (G2).
        let cfg = TransportConfig::new("relay", 8890)
            .with_fec(SENDER_FEC)
            .with_receiver_supports_fec(false);
        let applied = set_fec_filter(
            &cfg,
            |_| panic!("SRTO_PAYLOADSIZE must not be set when the receiver is not FEC-capable"),
            |_| panic!("SRTO_PACKETFILTER must not be set when the receiver is not FEC-capable"),
        )
        .expect("gated-off is not an error");
        assert!(
            applied.is_none(),
            "no filter applied ⇒ no connection rejection risk"
        );
    }

    #[test]
    fn fec_off_by_default() {
        let cfg = TransportConfig::new("relay", 8890);
        let applied = set_fec_filter(
            &cfg,
            |_| panic!("no payload change when FEC is off"),
            |_| panic!("no filter set when FEC is off"),
        )
        .expect("FEC-off is not an error");
        assert!(applied.is_none());
        assert_eq!(
            cfg.effective_payload_size(),
            PAYLOAD_FULL,
            "FEC-off payload is byte-identical to the default"
        );
    }

    #[test]
    fn fec_filter_failure_propagates() {
        let cfg = TransportConfig::new("relay", 8890)
            .with_fec(SENDER_FEC)
            .with_receiver_supports_fec(true);
        let err = set_fec_filter(&cfg, |_| Ok(()), |_| Err(-14)).unwrap_err();
        assert_eq!(
            err, -14,
            "a failed SRTO_PACKETFILTER surfaces its error code"
        );
    }
}

/// Read back a scalar socket option from a live socket, so a test can prove what
/// [`connect`] actually applied rather than what it was asked to apply. Test-gated
/// and next to the FFI it wraps — production reads only `SRTO_SNDDATA`.
#[cfg(test)]
pub(crate) fn read_flag<T: Default>(sock: ffi::SRTSOCKET, opt: ffi::SRT_SOCKOPT) -> Result<T, i32> {
    let mut val = T::default();
    let mut len = std::mem::size_of::<T>() as c_int;
    // SAFETY: `sock` is a live SRT socket and the caller picks `T` to match the
    // option's scalar width (`int`, or `int64_t` for the bandwidth options).
    let rc = unsafe {
        ffi::srt_getsockflag(
            sock,
            opt,
            std::ptr::addr_of_mut!(val).cast::<c_void>(),
            &mut len,
        )
    };
    if rc == 0 {
        Ok(val)
    } else {
        Err(rc)
    }
}

/// In-process SRT *receiver* for the loopback round-trip test. Sender-only
/// production code never needs this, so it is test-gated and lives next to the
/// FFI it wraps (integration tests cannot reach the private `ffi` module).
#[cfg(test)]
pub(crate) mod test_listener {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread::JoinHandle;

    /// One packet as the receiving application gets it.
    #[derive(Clone, Copy, Debug)]
    pub struct Received {
        /// The origin time the sender gave it, on the SRT clock in µs.
        pub origin_us: i64,
        pub bytes: usize,
    }

    /// A blocking SRT listener on `127.0.0.1:port` that accepts one connection and
    /// drains it on a background thread until told to stop. Returns the bound port
    /// and a handle that joins on drop.
    pub struct Listener {
        pub port: u16,
        received: Arc<Mutex<Vec<Received>>>,
        stop: Arc<AtomicBool>,
        sock: ffi::SRTSOCKET,
        handle: Option<JoinHandle<u64>>,
    }

    impl Listener {
        /// Bind an ephemeral port, listen, and spawn the accept/drain loop.
        pub fn bind() -> Self {
            Self::bind_with(|sock, stop, received| {
                std::thread::spawn(move || drain_loop(sock, &stop, &received))
            })
        }

        fn bind_with(
            spawn: impl FnOnce(
                ffi::SRTSOCKET,
                Arc<AtomicBool>,
                Arc<Mutex<Vec<Received>>>,
            ) -> JoinHandle<u64>,
        ) -> Self {
            ensure_startup().expect("srt_startup failed");
            // SAFETY: standard SRT listener setup with checked return codes.
            unsafe {
                let sock = ffi::srt_create_socket();
                assert!(sock != ffi::SRT_INVALID_SOCK, "srt_create_socket failed");
                let candidate = Candidate(sock);

                let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
                let (storage, len) = to_sockaddr(&addr);
                let rc = ffi::srt_bind(
                    sock,
                    std::ptr::addr_of!(storage).cast::<ffi::sockaddr>(),
                    len as c_int,
                );
                assert_eq!(rc, 0, "srt_bind failed");
                assert_eq!(ffi::srt_listen(sock, 1), 0, "srt_listen failed");

                // Read back the actually-bound port.
                let mut bound: libc::sockaddr_storage = std::mem::zeroed();
                let mut blen = std::mem::size_of::<libc::sockaddr_storage>() as c_int;
                let rc = ffi::srt_getsockname(
                    sock,
                    std::ptr::addr_of_mut!(bound).cast::<ffi::sockaddr>(),
                    &mut blen,
                );
                assert_eq!(rc, 0, "srt_getsockname failed");
                let sin = std::ptr::addr_of!(bound).cast::<libc::sockaddr_in>();
                let port = u16::from_be((*sin).sin_port);

                let stop = Arc::new(AtomicBool::new(false));
                let received = Arc::new(Mutex::new(Vec::new()));
                let handle = spawn(sock, Arc::clone(&stop), Arc::clone(&received));

                Listener {
                    port,
                    received,
                    stop,
                    sock: candidate.into_raw(),
                    handle: Some(handle),
                }
            }
        }

        /// The packets received so far, in order.
        pub fn received(&self) -> Vec<Received> {
            self.received
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    #[test]
    fn listener_setup_unwind_closes_the_socket() {
        let mut raw = ffi::SRT_INVALID_SOCK;
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            Listener::bind_with(|sock, _, _| {
                raw = sock;
                panic!("drain thread could not start");
            })
        }));
        assert!(unwind.is_err());
        assert_ne!(raw, ffi::SRT_INVALID_SOCK);
        // A closed listener can remain BROKEN until libsrt's GC collects it.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(6);
        let state = loop {
            // SAFETY: the diagnostic accepts any ID, including a closed socket.
            let state = unsafe { ffi::srt_getsockstate(raw) };
            if state != ffi::SRT_SOCKSTATUS_SRTS_BROKEN || std::time::Instant::now() >= deadline {
                break state;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        assert!(
            matches!(
                state,
                ffi::SRT_SOCKSTATUS_SRTS_CLOSED | ffi::SRT_SOCKSTATUS_SRTS_NONEXIST
            ),
            "socket state: {state}"
        );
    }

    /// Accept one connection and read until the stop flag is set or the peer
    /// closes. Returns total bytes received.
    fn drain_loop(
        listen_sock: ffi::SRTSOCKET,
        stop: &AtomicBool,
        received: &Mutex<Vec<Received>>,
    ) -> u64 {
        // SAFETY: blocking accept + recv on a valid listen socket.
        unsafe {
            let conn = ffi::srt_accept(listen_sock, std::ptr::null_mut(), std::ptr::null_mut());
            if conn == ffi::SRT_INVALID_SOCK {
                return 0;
            }
            let mut total = 0u64;
            let mut buf = vec![0u8; 1500];
            while !stop.load(Ordering::Relaxed) {
                let mut control: ffi::SRT_MSGCTRL = std::mem::zeroed();
                ffi::srt_msgctrl_init(&mut control);
                let n = ffi::srt_recvmsg2(
                    conn,
                    buf.as_mut_ptr().cast::<std::os::raw::c_char>(),
                    buf.len() as c_int,
                    &mut control,
                );
                if n <= 0 {
                    break;
                }
                received
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(Received {
                        origin_us: control.srctime,
                        bytes: n as usize,
                    });
                total += n as u64;
            }
            ffi::srt_close(conn);
            total
        }
    }

    impl Drop for Listener {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            // SAFETY: we own the listener. Closing it interrupts accept, not
            // recv on an accepted socket. Drop the sender before joining here.
            unsafe {
                ffi::srt_close(self.sock);
            }
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }
}
