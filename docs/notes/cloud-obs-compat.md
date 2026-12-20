# Cloud-OBS Ingest Compatibility Review

**Scope:** Does `cerastream` (the Rust replacement for `ceracoder`) change the stream
format, SRT streamid conventions, codec defaults, or bitrate signaling in ways that
break the `cloud-obs-orchestration` ingest-proxy / bitrate-watcher?

**Sources consulted:**
- `openspec/changes/cloud-obs-orchestration/proposal.md` (v2, 2026-06-10)
- `cerastream/docs/adr/ADR-0001-transport-boundary.md` (accepted)
- `ceracoder/docs/bitrate-control.md`
- `ceracoder/src/net/srt_client.c`
- the cerastream encoder-evolution plan notes (local planning scratch, not a repo artifact)

**Status:** Analysis only — no code changes.

---

## 1. SRT StreamID Conventions

### What ceracoder does today

`srt_client.c` line 73–79: if `-s <streamid>` is supplied on the CLI, it is passed
verbatim to `SRTO_STREAMID` via `srt_setsockflag`. No encoding, no prefix, no
schema — the raw string the operator provides becomes the SRT stream ID on the wire.

### What cerastream will do (ADR-0001)

`TransportConfig.stream_id: Option<String>` (ADR-0001 trait sketch, line 153) is
passed to `SRTO_STREAMID` by the `SrtDirect` / `SrtlaFeed` concrete impls. The ADR
imposes no format constraint on the string — it is transport-blind at the trait level.
The concrete impl mirrors the ceracoder pattern: set the flag if `Some`, skip if
`None`.

### What ingest-proxy expects (proposal)

The proposal (§ IngestEndpoint Registry) stores the ingest protocol as an enum
(`SRT` / `SRTLA`) and references the tenant's ingest endpoint. It does not specify a
streamid schema in the proposal text. The `ingest-proxy` is described as "the source
of truth for ingest connection state" and "bridges `irl-srt-server` into the
platform" — meaning it reads whatever streamid `irl-srt-server` surfaces from the
incoming SRT connection.

### Analysis

cerastream does not change the streamid wire format. The value is operator-supplied
and passed through unchanged, exactly as ceracoder does. If the platform's
`IngestEndpoint` registry encodes a streamid convention (e.g. `tenant/<id>` prefix),
that convention lives in the operator config / CeraUI relay schema — not in the
encoder. No encoder-side change is required.

**VERDICT: compatible** — cerastream preserves the pass-through streamid model.
No constraint on Task 24.

---

## 2. TS Mux Parameters (Transport Stream framing)

### What ceracoder does today

`srt_client.c` line 115–117: `srt_send(client->socket, data, size)` — the pipeline
terminates in `appsink name=appsink`; the GStreamer muxer (typically `mpegtsmux`)
produces MPEG-TS packets; the appsink callback hands them to `srt_send` in chunks of
`pkt_size` (1316 bytes = 7 TS packets, or 1128 bytes = 6 TS packets with `-r`).

The TS mux element and its parameters (PID assignments, PCR interval, PAT/PMT
injection rate) are entirely determined by the **pipeline file** — not by ceracoder's
C code. ceracoder is mux-agnostic.

### What cerastream will do (ADR-0001)

ADR-0001 decision (a): "The impl owns its OWN framing (SRT → 1316-byte `srt_send`
chunks; RTMP → FLV tags)". The `payload_size` field in `TransportConfig` carries the
chunk size (1316 or 1128). The TS mux is still a GStreamer pipeline element; the
`appsink` callback hands encoded buffers to `Transport::send()`, which segments them
into SRT chunks. The mux parameters remain pipeline-file-driven.

### What ingest-proxy expects

`ingest-proxy` receives a standard MPEG-TS over SRT stream from `irl-srt-server`.
The proposal makes no reference to specific PID values, PCR intervals, or TS mux
parameters — it treats the ingest as an opaque SRT byte stream that OBS consumes.

### Analysis

The TS framing is unchanged: same GStreamer `mpegtsmux`, same 1316/1128-byte SRT
chunk sizes, same pipeline-file-driven mux parameters. cerastream does not introduce
a new mux or change the TS container format.

**VERDICT: compatible** — TS mux parameters are pipeline-file-driven and unchanged.
No constraint on Task 24.

---

## 3. Codec Defaults

### What ceracoder does today

The codec is entirely determined by the GStreamer pipeline file (e.g.
`h264_camlink_1080p`, `h265_camlink_4k_2160p`, `x264_superfast`). ceracoder's C code
is codec-agnostic: it reads the pipeline from a file, constructs it, and controls
only the `bitrate` property on the element named `venc_bps` or `venc_kbps`. The
codec type, profile, level, and all encoder parameters are in the pipeline file.

### What cerastream will do (ADR-0001)

ADR-0001 §PoC A: "Programmatic graph construction, `fallbackswitch` source switching,
and `GstDeviceMonitor` hotplug all work in `gstreamer-rs` with no `gst_parse_launch`."
The pipeline is constructed programmatically in Rust, but the codec element and its
parameters are still determined by the HAL / pipeline configuration — not hardcoded
in the transport layer. The 126 pipeline files are read-only golden fixtures
(learnings.md line 13).

### What ingest-proxy / OBS expects

OBS (the cloud OBS instance) accepts H.264 and H.265 over SRT/MPEG-TS. The proposal
makes no codec constraint — it describes the ingest as an SRT stream that OBS
consumes natively. OBS's SRT source handles both H.264 and H.265 in MPEG-TS.

### Analysis

cerastream does not change codec defaults. The codec is pipeline-file-driven in both
ceracoder and cerastream. The 126 golden pipeline files are frozen. No codec
negotiation change occurs at the transport boundary.

**VERDICT: compatible** — codec selection remains pipeline-file-driven; no encoder
change affects the cloud-OBS ingest path.
No constraint on Task 24.

---

## 4. Min-Bitrate Floor and EC8 Zero-Bitrate Semantics

### EC8 definition (proposal)

> **EC8 | Bitrate = 0 with valid connection** — Treated as a scene transition event,
> not stream loss; `ingest-proxy` distinguishes zero-bitrate from disconnect.

This is the load-bearing edge case: if the encoder drives bitrate to zero while the
SRT connection remains open, `ingest-proxy` MUST NOT interpret it as stream loss and
MUST NOT trigger the stream-loss timer. The proposal explicitly handles this in the
lifecycle race mitigations table.

### What ceracoder does today

`bitrate-control.md` §Constants: `MIN_BITRATE = 300 Kbps` (absolute minimum). The
adaptive algorithm clamps output to `[min_bitrate, max_bitrate]` after every tick
(line 306: `bitrate = min_max(bitrate, min_bitrate, max_bitrate)`). The emergency
branch sets `bitrate = min_bitrate` — never zero. The config-file `min_bitrate`
defaults to 500 Kbps; the absolute floor is 300 Kbps. **ceracoder never emits a
zero-bitrate encoder command.**

The SRT connection itself can report zero `mbpsSendRate` during a brief stall (e.g.
scene cut with no motion, or a momentary buffer drain), but this is a transport-layer
observation, not an encoder command. The encoder bitrate property is never set to
zero by any of the three algorithms (adaptive, fixed, AIMD).

### What cerastream will do (ADR-0001)

ADR-0001 preserves the bitrate-control invariant verbatim: the 20 ms loop calls
`controller.update(&s)` and then `venc.set_property("bitrate", controller.target_bps())`.
The controller is the same adaptive/AIMD/fixed logic ported from ceracoder. The
`min_bitrate` floor is a controller parameter, not a transport parameter — it is
enforced above the `Transport` trait. The transport layer never sees a zero-bitrate
command from the encoder.

### EC8 compliance analysis

The EC8 convention is: **bitrate=0 on the wire (as observed by `ingest-proxy` from
SRT stats) means scene transition, not loss.** This is a `ingest-proxy`-side
interpretation rule, not an encoder-side emission rule.

cerastream's adaptive floor (≥ 300 Kbps absolute, ≥ 500 Kbps config default) means
the encoder never intentionally drives the SRT send rate to zero. However, the SRT
layer can transiently report zero `mbpsSendRate` between scene cuts or during a
momentary buffer drain — this is normal SRT behavior and is what EC8 is designed to
handle on the `ingest-proxy` side.

**cerastream does not change this behavior.** The floor is preserved from ceracoder.
The `ingest-proxy`'s EC8 logic (distinguish zero-bitrate from disconnect) is
independent of the encoder and operates on SRT connection state, not on the encoder's
bitrate property.

**One risk to note:** if a future cerastream configuration allows `min_bitrate = 0`
(e.g. for a "pause stream" feature), the EC8 convention would need to be explicitly
honored — the encoder would need to hold the SRT connection open while emitting
silence/black frames at a non-zero rate, or the `ingest-proxy` EC8 logic would need
to be extended. This is not a current risk (the floor is enforced), but it is a
constraint for any future "pause" feature.

**VERDICT: compatible** — cerastream preserves the ≥300 Kbps adaptive floor from
ceracoder; the encoder never drives bitrate to zero; EC8 zero-bitrate semantics in
`ingest-proxy` are unaffected.

**Task 24 constraint:** If any future cerastream feature introduces a `min_bitrate = 0`
or "pause" mode, the EC8 convention MUST be explicitly honored: either hold the SRT
connection open with a non-zero floor, or coordinate with `ingest-proxy` to extend
EC8 handling. Document this constraint in the Task 24 transport implementation.

---

## 5. Reconnect Behavior

### What ceracoder does today

`srt_client.c` implements connect (`srt_client_connect`) and close
(`srt_client_close`). The reconnect loop and backoff logic live in
`src/net/srt_reconnect.c` (referenced in ADR-0001 §Consequences): bounded
exponential backoff, permanent vs transient SRT reject classification, escalate-to-
systemd on exhaustion.

On reconnect, a new SRT socket is created and `SRTO_STREAMID` is re-set from the
same CLI argument — the streamid is stable across reconnects.

### What cerastream will do (ADR-0001)

ADR-0001 §Consequences: "Reconnect/backoff (`ceracoder` `srt_reconnect.c`: bounded
exponential backoff, permanent vs transient SRT reject classification, escalate-to-
systemd on exhaustion) sits **above** this trait in the engine wiring (Task 24) —
`Transport` exposes `start`/`stop` for the reconnect controller to drive; it is not
re-litigated here."

The reconnect controller in Task 24 will call `transport.stop()` then
`transport.start(&cfg)` on reconnect. The `cfg` (including `stream_id`) is stable
across reconnects — same as ceracoder.

### What ingest-proxy expects

The proposal §Dual Idle Timers: the stream-loss timer fires after `DISCONNECTED` for
15 minutes (default). `ingest-proxy` is the source of truth for `CONNECTED` /
`DISCONNECTED`. A reconnect within 15 minutes resets the timer. The proposal does not
require the streamid to be stable across reconnects, but a stable streamid is
necessary for `ingest-proxy` to correlate the reconnected stream to the same tenant
endpoint.

### Analysis

cerastream's reconnect model (Task 24) mirrors ceracoder: bounded exponential
backoff, stable streamid across reconnects, escalate-to-systemd on exhaustion. The
`ingest-proxy` stream-loss timer (15 min default) is compatible with this model —
brief reconnects (seconds to low minutes) will not trigger teardown.

The one behavioral difference: cerastream's reconnect controller is implemented in
Rust above the `Transport` trait, while ceracoder's is in `srt_reconnect.c`. The
observable behavior (backoff curve, streamid stability, systemd escalation) must be
preserved. This is a Task 24 implementation constraint, not a compatibility break.

**VERDICT: compatible** — reconnect semantics are preserved; stable streamid across
reconnects is maintained; the 15-minute stream-loss timer is not at risk from normal
reconnect behavior.

**Task 24 constraint:** The Rust reconnect controller MUST preserve ceracoder's
observable reconnect behavior: bounded exponential backoff, stable streamid across
reconnects, permanent vs transient reject classification, and systemd escalation on
exhaustion. Deviating from this risks false `DISCONNECTED` events in `ingest-proxy`.

---

## 6. SRT Socket Options (Wire-Level Compatibility)

### What ceracoder sets today (`srt_client.c`)

| Option | Value | Purpose |
|--------|-------|---------|
| `SRTO_MAXBW` | 0 (auto, input-rate based) | Bandwidth ceiling |
| `SRTO_OHEADBW` | `SRT_MAX_OHEAD` (compile-time) | Retransmission overhead % |
| `SRTO_LATENCY` | CLI `-l` arg (default 2000 ms) | SRT latency |
| `SRTO_STREAMID` | CLI `-s` arg (optional) | Stream identification |
| `SRTO_RETRANSMITALGO` | 1 (reduced retransmission) | Retransmit algorithm |

### What cerastream will set (ADR-0001)

`TransportConfig` carries `latency_ms` and `stream_id`. The ADR does not enumerate
all socket options, but the FFI layer wraps the same `srt_setsockflag` calls. The
`SRTO_RETRANSMITALGO = 1` setting is a performance optimization that does not affect
the stream format or `ingest-proxy` behavior — it affects retransmission scheduling
on the sender side only.

cerastream also sets `SRTO_MININPUTBW`, which ceracoder left at 0, to the adaptive
controller's current bitrate target plus 10 % for audio and packaging (in bytes per
second): the bare ceiling at Start, then every target change (applied by the sending
thread with its next packet), and again on each reconnect. It floors libsrt's
input-rate estimate, so sender pacing never falls below the target. Passthrough sessions leave it at 0. Like
`SRTO_OHEADBW` it is sender-side pacing only and never reaches the receiver.

### Analysis

The socket option set is functionally identical. `irl-srt-server` (the receiver) and
`ingest-proxy` (which reads from `irl-srt-server`) are not sensitive to sender-side
socket options like `SRTO_RETRANSMITALGO` or `SRTO_OHEADBW`. The only receiver-
visible options are `SRTO_LATENCY` (negotiated) and `SRTO_STREAMID` (used for
routing) — both are preserved.

**VERDICT: compatible** — SRT socket options are functionally identical; no
receiver-visible change.
No constraint on Task 24 beyond preserving the existing option set.

---

## Summary Table

| Touchpoint | ceracoder behavior | cerastream behavior | VERDICT |
|---|---|---|---|
| StreamID conventions | Pass-through from CLI `-s` | Pass-through from `TransportConfig.stream_id` | **compatible** |
| TS mux parameters | Pipeline-file-driven | Pipeline-file-driven (golden fixtures frozen) | **compatible** |
| Codec defaults | Pipeline-file-driven | Pipeline-file-driven (golden fixtures frozen) | **compatible** |
| Min-bitrate floor / EC8 zero-bitrate | ≥300 Kbps absolute floor; never zero | Same floor preserved; EC8 unaffected | **compatible** |
| Reconnect behavior | Bounded backoff, stable streamid, systemd escalation | Same model in Rust above `Transport` trait (Task 24) | **compatible** |
| SRT socket options | `LATENCY`, `STREAMID`, `RETRANSMITALGO=1`, `MAXBW=0` | Same set via FFI layer | **compatible** |

All six touchpoints are **compatible**. No needs-change verdicts.

---

## Task 24 Constraints (from this review)

These are additive constraints on the Task 24 transport implementation, not blockers:

1. **EC8 zero-bitrate floor:** The Rust bitrate controller MUST enforce `min_bitrate ≥ 300 Kbps` (absolute) and MUST NOT expose a `min_bitrate = 0` configuration path without explicit EC8 coordination with `ingest-proxy`. Any "pause stream" feature is out of scope for Task 24.

2. **Reconnect observable behavior:** The Rust reconnect controller MUST preserve: bounded exponential backoff, stable `SRTO_STREAMID` across reconnects (same value from `TransportConfig`), permanent vs transient SRT reject classification, and systemd escalation on exhaustion. Deviating risks false `DISCONNECTED` events in `ingest-proxy` and premature stream-loss timer firing.

3. **SRT socket option parity:** Task 24's `SrtDirect` and `SrtlaFeed` impls MUST set `SRTO_LATENCY`, `SRTO_STREAMID` (when `Some`), `SRTO_RETRANSMITALGO = 1`, and `SRTO_MAXBW = 0` — matching the ceracoder socket option set. The one addition, `SRTO_MININPUTBW` at the encoder's bitrate target, is sender pacing only.

---

## EC8 Zero-Bitrate Semantics — Detailed Section

**EC8 definition (proposal §Lifecycle Race Mitigations):**
> Bitrate = 0 with valid connection → treated as a scene transition event, not stream
> loss; `ingest-proxy` distinguishes zero-bitrate from disconnect.

**Why this matters:** If `ingest-proxy` misclassifies a zero-bitrate SRT observation
as a disconnect, it would start the 15-minute stream-loss timer prematurely. A scene
cut or momentary encoder stall could trigger teardown of a live OBS instance.

**ceracoder's floor (current):**
- Absolute minimum: `MIN_BITRATE = 300 Kbps` (constant in `bitrate_control.h`)
- Config default: `min_bitrate = 500 Kbps`
- Emergency branch: `bitrate = min_bitrate` (never zero)
- All three algorithms (adaptive, fixed, AIMD) clamp to `[min_bitrate, max_bitrate]`

**cerastream's floor (ADR-0001):**
- The 20 ms loop calls `controller.update(&s)` → `venc.set_property("bitrate", controller.target_bps())`
- `target_bps()` is the controller output, which is clamped to `[min_bitrate, max_bitrate]`
- The `Transport` trait never receives a zero-bitrate command from the encoder
- The floor is a controller invariant, not a transport invariant — it is enforced above the `Transport` trait

**What `ingest-proxy` observes:**
- SRT `mbpsSendRate` can transiently read zero between scene cuts (no data in flight)
- This is normal SRT behavior: the send rate stat reflects actual bytes sent in the
  last measurement window, not the encoder's target bitrate
- EC8 is designed to handle exactly this: `ingest-proxy` must not treat a transient
  zero `mbpsSendRate` as a disconnect

**Conclusion:** cerastream does not change the encoder's minimum bitrate floor. The
EC8 convention is an `ingest-proxy`-side interpretation rule that operates on SRT
connection state. cerastream is EC8-compatible by construction, as long as the
`min_bitrate` floor is preserved in the Rust controller (Task 24 constraint #1 above).

The risk scenario — encoder drives bitrate to zero while connection stays open — does
not occur in cerastream's design. The only path to zero `mbpsSendRate` is a transient
SRT measurement artifact, which is exactly what EC8 handles.
