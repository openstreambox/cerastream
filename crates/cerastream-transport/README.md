# cerastream-transport

The encoder ↔ transport boundary for cerastream (ADR-0001). One [`Transport`]
trait, one concrete `appsink → libsrt FFI` egress, and the in-process reconnect
state machine that drives it. The encoder (the appsink callback) and the 20 ms
bitrate loop only ever see `dyn Transport`; they never name a concrete transport.

See [`../../docs/adr/ADR-0001-transport-boundary.md`](../../docs/adr/ADR-0001-transport-boundary.md)
for the decision this crate implements.

## The `Transport` trait

```rust
pub trait Transport: Send + Sync {
    fn start(&self, cfg: &TransportConfig) -> Result<(), TransportError>;
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError>;
    fn stats(&self) -> Result<TransportStats, TransportError>;
    fn stop(&self);
}
```

`send` and `stats` run on **separate threads** and are safe to call concurrently
on one instance — the proven ceracoder / PoC-B model where `srt_send` and
`srt_bstats` hit the same socket from two threads (libsrt locks internally).
`stats()` is non-blocking; the 20 ms loop treats `Err` as "skip this tick".

| Concrete transport | Reached via | Status |
|--------------------|-------------|--------|
| `SrtTransport` (`SrtRole::Direct`) | `relay_protocol = srt` | SRT direct single-link |
| `SrtTransport` (`SrtRole::SrtlaFeed`) | `relay_protocol = srtla` (default) | SRT over loopback into `srtla_send` |
| `Rtmp` | separate output knob — `make_rtmp(RtmpConfig)` (Task 26) | TS→FLV remux via `rtmp2sink`, H.264 + AAC |
| `Rist` | `relay_protocol = rist` | librist simple-profile sender behind the `rist` feature; uninhabited `NotImplemented("rist")` seam by default |

`make_transport(protocol)` maps CeraUI's `relay_protocol` onto a transport,
byte-for-byte the `relay.schema.ts` policy: `srtla` active, `srt` direct, `rist` a
native librist simple-profile sender when built `--features rist` (else rejected at
runtime with `NotImplemented`). RTMP is **not** a `relay_protocol`; it is a separate
output knob reached through `make_rtmp(RtmpConfig)` (single active transport — v1 has
no parallel/multi-output fan-out).

## RTMP(S) egress (ADR-0001 §c, Task 26)

`Rtmp` remuxes the encoded MPEG-TS stream to FLV and publishes it through the
gst-plugins-bad `rtmp2sink`. `send()` pushes TS buffers into an `appsrc`; an internal
GStreamer graph does the rest:

```text
appsrc(video/mpegts) → tsdemux ┬─ queue → h264parse → flvmux ┬→ rtmp2sink
                               └─ queue → aacparse  ─────────┘
```

`rtmp2sink` owns the RTMP/RTMPS handshake and FLV-tag framing, so the appsink callback
stays transport-blind (framing is the impl's responsibility, per ADR-0001). An
`rtmps://` URL selects TLS. `Rtmp::mock()` swaps `rtmp2sink` for a `fakesink`, exercising
the identical demux/remux graph with no network (used by the conformance + remux tests).

RTMP rides TCP and exposes none of SRT's `CBytePerfMon` fields, so `stats()` reports a
lock-free egress-rate estimate only (`send_buf_pkts`/`pkt_send_loss` are `None`).

## RIST simple-profile egress (librist FFI, behind the `rist` feature)

`Rist` ships the encoded MPEG-TS as RTP/UDP simple profile (VSF TR-06-1) through the
**system** librist (`pkg-config librist`, SONAME `librist.so.4`), bound by hand-rolled
`bindgen` in [`build.rs`](build.rs) exactly like the libsrt FFI. **No
man-in-the-middle:** the engine process holds the `rist_ctx` directly (`rist_sender_
create` → `rist_peer_create` → `rist_start` → `rist_sender_data_write`), the same
in-process model as the libsrt socket — there is no separate transcoder/relay process.

librist owns the RTP framing + the retransmit buffer (RTCP NACK on the odd port+1), so
`send()` hands it one TS-aligned chunk per RTP packet and stays transport-blind.
`start()` rejects an **odd** data port (simple profile reserves port+1 for RTCP).
Like RTMP, RIST surfaces retransmit stats via a push callback rather than SRT's poll,
so `stats()` reports a lock-free egress-rate estimate only.

The live context is owned through a `parking_lot::RwLock<Option<Arc<RistHandle>>>`:
`send`/`stats` take the read guard only long enough to clone the owning `Arc` (then
release it before any FFI), so a clone keeps the context alive for the whole call even
if `stop`/`start` retire it concurrently — closing the send-vs-`rist_destroy`
use-after-free. A retired context is handed to a dedicated **reaper thread** that drops
it only once no clone remains, so `rist_destroy` never races a live write and never runs
on the streaming/send thread. The payload buffer is safe to reuse on return:
`rist_sender_data_write` copies it synchronously into librist's own send queue (verified
against librist source — `rist_sender_data_write → rist_sender_enqueue → rist_new_buffer`
`memcpy`).

This is a NON-DEFAULT feature (`rist`), mirroring `cerastream-core`'s `webrtc`: librist
is absent from the default dev/CI image, so it is opt-in. With the feature OFF, `Rist`
is an uninhabited enum and `make_transport(Rist)` returns `NotImplemented`; with it ON,
the one `make_transport` arm flips to `Ok` — the additive `Err → Ok` landing ADR-0001
designed. The `cerastream` bin forwards it as its own `rist` feature; the device `.deb`
builds `--features rist`.

**Codec limitation (honest):** RTMP carries an FLV stream, whose standardised codecs are
**H.264 + AAC**. There is no portable way to carry **H.265/HEVC** over plain RTMP (the
"enhanced RTMP" HEVC extensions are not universally accepted by ingest servers), so RTMP
egress is H.264 + AAC only — no H.265-over-RTMP hack. H.265 egress stays on SRT/SRTLA.

## libsrt FFI (ADR-0001 §a, PoC B)

The egress is `appsink → libsrt` direct, **not** a GStreamer `srtsink`. The FFI is
hand-rolled with `bindgen` in [`build.rs`](build.rs) against the **system** header
(`pkg-config srt`, SONAME `libsrt.so.1.5`) — not a published SRT crate, so the
`SRT_TRACEBSTATS` (`CBytePerfMon`) layout always matches the runtime ABI. The
generated bindings live in the private `ffi` module; only `src/srt.rs` wraps them.

`SrtTransport::start` replicates ceracoder's `srt_client.c`: `SRTO_CONNTIMEO`,
`SRTO_MAXBW=0`, `SRTO_OHEADBW=20`, `SRTO_LATENCY`, `SRTO_STREAMID` (when set),
`SRTO_RETRANSMITALGO=1`, then `srt_connect`. One addition: the `SRTO_MININPUTBW`
pacing floor. `Transport::set_input_rate_floor` only records it: `send` applies a
changed value just before its next `srt_send`, and every later connect, a reconnect
included, applies the latest one before the socket is published. Never set an
option on a live socket from any other thread: libsrt deadlocks if an `srt_send` is
waiting on a full send buffer, and the stream never recovers. Until a floor is set a
socket connects without one, and one that refuses it logs a warning and keeps its
previous pacing. The engine sets it to 110 % of the bitrate controller's current
target, as audio and packaging come on top of the video: the bare ceiling at Start,
then every target change (passthrough never sets it). With `SRTO_MAXBW=0` libsrt paces at 1.2 x max(floor, measured input rate):
the floor keeps a low first measurement from queueing the frames that follow, a
backlog the adaptive balancer reads as congestion, and following the target keeps
retransmissions within the rate the controller allows. `send` segments the
payload into `srt_send` chunks (1316 full / 1128 reduced — ceracoder's `-r`).
`send_at` does the same for media that waited before it was sent: it gives
`srt_sendmsg2` the production time, so the receiver plays it when it was due. `stats` reads
`srt_bstats(clear=1)` + the `SRTO_SNDDATA` send-buffer depth into [`TransportStats`].
It also carries cumulative received ACK + NAK packets as internal peer-feedback
metadata. Advancing feedback distinguishes active loss recovery from a silent peer;
it does not prove media delivery and does not change the IPC schema.

**The connect timeout is a per-role budget** (`SrtRole::connect_timeout_ms`), never
libsrt's default. `srt::connect` applies whatever it is handed; the ROLE decides,
because only one role sits behind an extra handshake:

| Role | `SRTO_CONNTIMEO` | Why |
|------|------------------|-----|
| `Direct` | 3000 ms | Nothing to wait for — the handshake is device ↔ ingest. libsrt re-sends the induction request every 250 ms, so this is ~12 attempts, and an unreachable ingest host still fails fast for the operator. |
| `SrtlaFeed` | 6000 ms | Must outlast the SRTLA registration handshake (below). |

`SrtlaFeed` does not hand-shake with `srtla_send`'s local listener — it hand-shakes
end-to-end with the SRT socket `srtla_rec` creates on the far side, and that socket
does not exist until the SRTLA group is registered. Measured on hardware against
three correlated logs (`ceralive.service`, `cerastream.service`, `srtla_rec` stdout):
the first registration attempt **always** fails (`Connection registration failed: No
group found`), a retry ~1 s later succeeds (`Group registered`), and the downstream
`Created SRT socket` lands a consistent **2.6–2.7 s** after the first attempt.

libsrt's caller default is 3000 ms (`srt.h`: `SRTO_CONNTIMEO = 36 // Caller default:
3000`), so before this was set the real handshake had only ~300 ms of the budget left
and roughly **half of all stream starts failed** with `SRT_REJ_TIMEOUT` (reason 16),
surfacing to the operator as `engine_internal`. The 6000 ms budget is bounded at both
ends: at least the measured 2.7 s plus ~3 s (one further registration retry under loss
plus a lossy high-RTT handshake), and strictly below CeraUI's 10 s `start` RPC deadline
so a genuinely unreachable `srtla_send` still reports the real SRT reject reason rather
than an opaque client-side timeout. `connect_timeout_tests` locks both bounds and reads
`SRTO_CONNTIMEO` back off a live socket per role.

**FEC encode is capability-gated** (`set_fec_filter`): `SRTO_PACKETFILTER` is set to
the sender full config (e.g. `fec,layout:staircase,rows:10,cols:10,arq:onreq`) ONLY
when a `fec` config is present AND `receiver_supports_fec` is `true` — the device is
the SRT initiator, so a packet filter against a non-FEC receiver risks a hard
`SRT_REJ_FILTER` reject (G2). When applied, `SRTO_PAYLOADSIZE` (and the `srt_send`
chunk size) is reduced to leave room for the FEC extra header
(`effective_payload_size`). FEC is OFF by default; the non-FEC path is byte-identical.

> `srt_startup` is called once per process and `srt_cleanup` is registered via
> `atexit` — libsrt spawns a background GC thread, and exiting without joining it
> (via `srt_cleanup`) faults. Do not remove the `atexit` registration.

## Reconnect (ADR-0005, ported from `srt_reconnect.c`)

The reconnect policy sits **above** the trait: the engine drives `Transport::reconnect`
between backoffs. [`ReconnectController`] is a faithful port of ceracoder's
`srt_reconnect.c` — exponential backoff (1s → 2s → … capped at 30s), a bounded
attempt window that escalates to systemd (`Restart=on-failure`) on exhaustion, and
permanent-vs-transient SRT reject classification ([`reason_is_permanent`]).
The transport names the schedule (`Transport::reconnect_episode`): while nobody answers,
the loopback feed into `srtla_send` pauses 4s at most, so it is dialled again soon after
its links are back. A refusal keeps the long pauses, and 26 attempts instead of 10 make
sure that no receiver is given up earlier.
[`drive_reconnect`] layers an injectable [`Clock`] on top so backoff *timing* is
assertable without real sleeps.

Two drivers share that one policy. [`drive_reconnect`] runs a whole episode in one
call and **blocks** for the window (~181 s at the shipped defaults). Callers that must
stay responsive poll [`ReconnectSchedule`] instead, which expresses the identical
sequence as deadlines and returns every tick — that is what the engine uses, because
its supervision thread also pets the systemd watchdog (`WatchdogSec=90`) and observes
SIGTERM (ADR-0005).

## Tests

```bash
cargo test -p cerastream-transport          # default gate (no external tools/network)
cargo clippy -p cerastream-transport -- -D warnings
```

| Suite | What |
|-------|------|
| [`tests/reconnect.rs`](tests/reconnect.rs) | The 8 cmocka cases from `ceracoder/tests/test_reconnect.c` transcribed 1:1 (name-map in the file header) + 3 injectable-clock driver cases, the deadline schedule, and the pauses and window of each SRT role. |
| [`tests/rist_seam.rs`](tests/rist_seam.rs) | Default build: RIST is typed-`Unsupported` at runtime **and** uninhabited at compile time (`tests/ui/rist_construct.rs`, trybuild). With `--features rist`: the seam is inhabited (`make_transport(Rist)` is `Ok`). |
| [`tests/rist_simple_profile.rs`](tests/rist_simple_profile.rs) (`--features rist`) | Public-seam integration: `relay_protocol=rist` resolves to a real transport; the simple-profile even-data-port invariant is enforced (network-free). |
| `src/rist.rs` `imp` (unit, `--features rist`) | In-process sender↔receiver loopback against a REAL librist receiver: a TS payload round-trips (proves valid simple-profile egress); odd data port rejected. |
| [`tests/trait_object.rs`](tests/trait_object.rs) | `SrtTransport` ↔ mock are interchangeable behind `dyn Transport`; `Arc<dyn Transport>` is shared by the send + stats threads. |
| [`tests/rtmp_conformance.rs`](tests/rtmp_conformance.rs) | The SAME trait-conformance suite the SRT transports satisfy, run against `Rtmp` — proves RTMP is pluggable behind `dyn Transport`. `Rtmp::mock()` drives the full start→send→stats→stop lifecycle. |
| [`tests/rtmp_remux.rs`](tests/rtmp_remux.rs) | Headless: a REAL H.264 MPEG-TS (synthesized in-process) remuxes through `Rtmp::mock()`'s `tsdemux→flvmux→fakesink` graph with every buffer accepted (network-free). |
| `src/srt_transport.rs` (unit) | In-process real-FFI loopback: send + 20 ms stats concurrently. |
| `src/srt_transport.rs` `connect_timeout_tests` (unit) | The per-role `SRTO_CONNTIMEO` budget: both bounds on `SrtlaFeed` (clears the measured SRTLA registration, stays under CeraUI's `start` deadline), `Direct` still fails fast, and a real-FFI round-trip that reads the option back off the live socket per role. |

[`tests/check-gst-plugins.sh`](tests/check-gst-plugins.sh) is the GStreamer element
availability gate: it prints a per-element table and fails **closed** if any required
element (the RTMP-egress remux chain, `fallbackswitch`, or the program-audio
`appsrc`/`appsink` bridge) is missing, naming every gap.
Report-only rows (SRT-ingest `srtsrc`, platform video encoders, AAC encoders) are the
availability matrix feeding the device image's per-platform `.deb` `Depends`.

```bash
tests/check-gst-plugins.sh                       # exit 0 when required elements present
GST_PLUGIN_SYSTEM_PATH= tests/check-gst-plugins.sh  # fail-closed: non-zero, lists all missing
```

The RTMP end-to-end (30 s TS → local RTMP server → playable FLV) is driven by the
`rtmp-publish` example against an `ffmpeg -listen` RTMP server:

```bash
cargo run -p cerastream-transport --example rtmp-publish -- <ts-file> <rtmp-url>
```

Two heavier checks are `#[ignore]`d (load-sensitive / external tools) and run for
evidence:

```bash
# Strict in-process cadence — p99 wake-to-wake <= 25 ms (tool-free):
cargo test -p cerastream-transport cadence_p99 -- --ignored --nocapture

# 60 s loopback into srt-live-transmit, ffprobe-clean + p99 <= 25 ms
# (needs ffmpeg/ffprobe/srt-live-transmit):
cargo test -p cerastream-transport --test loopback -- --ignored --nocapture
```

## Constraints (do not regress)

- **No GStreamer `srtsink`** — egress is `appsink → libsrt FFI` only (ADR-0001 §a).
- **`SrtlaFeed` stays a named role** — it is the swap point for a future in-process
  Rust bond; don't collapse it into `SrtDirect`-to-localhost (ADR-0001 Oracle caution).
- **`SRTO_CONNTIMEO` is always set explicitly** — never fall back to libsrt's 3000 ms
  default, which is shorter than the SRTLA registration handshake and made ~half of all
  stream starts fail. Keep the `SrtlaFeed` budget above the measured registration
  latency AND below CeraUI's 10 s `start` RPC deadline; `connect_timeout_tests` fails
  the build on either violation.
- **`Rist` is feature-gated** (`rist`), never a hard default dep — with the feature
  OFF the seam stays uninhabited + `NotImplemented` (default gate builds with no
  librist); with it ON it is a real librist sender and the one `make_transport` arm
  flips to `Ok`. **No MITM** — librist runs in-process, never a separate relay.
- **No vendored librist** — bind the SYSTEM `pkg-config librist >= 0.2.7` (SONAME
  `librist.so.4`), same discipline as libsrt.
- **No second/vendored libsrt** — bind the system `pkg-config srt >= 1.5` so cerastream
  and ceracoder share one ABI-compatible `libsrt.so.1.5` during cutover.
- **No H.265-over-RTMP** — RTMP carries FLV (H.264 + AAC); don't attempt the
  non-portable "enhanced RTMP" HEVC extensions. H.265 egress stays on SRT/SRTLA.
- **RTMP egress uses `rtmp2sink` (gst-plugins-bad), never a Rust RTMP stack** — the
  remux/handshake/framing all live in GStreamer; `Rtmp` only feeds the `appsrc`.
