# cerastream control-IPC — v1 schema

Companion to [ADR-0002](./ADR-0002-control-ipc.md). This is the **v1 message
inventory** for the cerastream control plane: the envelope, the eight v1
methods, the event stream, the error-code tables, and the binary preview record
format.

## Conventions

- **Transport / framing:** JSON-RPC 2.0, newline-delimited (NDJSON), over the
  Unix domain socket `/run/cerastream/control.sock` by default. A nonempty
  `CERASTREAM_IPC_DIR` overrides the directory. See ADR-0002 for socket
  paths, permissions, versioning, and reconnect semantics.
- **Source of truth:** this document and the `serde` types in `crates/cerastream-ipc`.
  The generated fixtures are the conformance corpus. CeraUI's `packages/cerastream`
  mirrors the wire shapes in Zod. The JSON shape on the wire is the contract.
- **Public contract.** Field names are domain-level (`max_bitrate`, `input_id`,
  `device_path`), never engine internals. snake_case, matching the ceracoder
  config convention.
- **Method names** are the literal JSON-RPC `method` strings, kebab-case.
- **Additive-only** within protocol major `cerastream-ipc/1`: new optional fields
  / methods / events are minor; any removal or semantic change bumps the major
  (ADR-0002 §4).

## `check-mic-routes`

Additive, outside the frozen `V1_METHODS`. Gate on `mic-route-check` from
the **running engine** on the same connection as Start, not on the binding
version or the exported catalog. This candidate has no qualified tuple. A
future positive needs a complete receiver cohort, a trusted persistent key,
a settled monitor for the running backend, and a supported capture route.
The check does not open a capture stream, reserve a Start attempt, or change
configuration or selectors.

- Params: `{ audio: AudioConfig, network: boolean, operation }`. Pass the
  exact prospective Start audio and source kind (network or local).
  Pass the retained `audio.backend` when restoring a session, even if it
  differs from the engine's saved next-start backend.
  `operation` is `{ kind: "admit" }` for an explicit current choice, or
  `{ kind: "verify", expected: string[] }` for previously frozen admission
  evidence, in effective local-leg order (at most four entries). A verifier
  must never retry as admission when evidence is absent or rejected.
- Result: `{ status: "checked", proofs: string[] }` for the whole batch, in
  that same order. Tokens have form `mic-report-v1:` plus 64 lowercase hex
  digits. Non-proof results are `{ status: "unavailable" | "ambiguous" |
  "mismatch" }` with no proofs. A valid plan with no used local leg returns
  `{ status: "not_required" }`. Malformed requests and wrong proof counts
  are parameter errors. No result names an alternative selector.
- The proof SDK method requires a valid JSON-RPC response envelope with the
  exact pending request ID on its live socket, before that request's deadline.
  `start-verified` has the same envelope rule. Legacy methods retain their
  existing envelope tolerance.
  For admission the caller must check the returned proof count against the
  effective local-leg order it froze; the SDK does not duplicate Start planning.
- A stock card ID can select one current, qualified PCM independently of its
  display or saved ID. An explicit PCM must agree with the actual route.
  Opaque plugins, changing backend/monitor, incomplete backend identity and
  unsupported service setups are non-proof.
- At admission, freeze the checked proof separately from the selection.
  Retain it only in the device-local armed-stream marker after that launch or
  action applies. For rekey, pass the actual prospective new selection in a
  verify request with the old proof; a display roster can suggest a route,
  but cannot authorize it. An old/absent token, loss of attempt ownership,
  timeout or any non-proof must not dispatch a local-mic Start. No audio,
  one-shot Start without audio and valid modes with no used local leg use
  ordinary Start without the proof RPC.

## `start-verified`

An additive, attempt-scoped method, outside the frozen `V1_METHODS`. Send the
same Start fields and prepared `attempt_id` as for scoped `start`, plus
`mic_route_proofs`: the ordered opaque proofs for the exact local legs in
the request. The response has the same shape as scoped Start. Older engines
refuse the distinct method; do not retry it as `start`.

The owner connection and the actual Start plan are verified in the engine,
not delegated to the earlier `check-mic-routes` result. The engine retains
only an in-memory route binding for that plan. Program preflight and the
independently built single or mixed source use that binding and recheck it
at the open boundary. A missing or changed binding does not invoke ordinary
reprobe, default source selection or another backend. Any teardown after a
failed open stays with the same Start owner. This is not persistent hardware
possession or a claim that sysfs observations are atomic with kernel open.
See the [engineering contract](../agents/audio-switching-phase-1-5.md).

## Envelope

```ts
import { z } from "zod";

// ---- shared ----
export const jsonrpcVersion = z.literal("2.0");
export const requestId = z.union([z.number().int(), z.string()]);

// ---- request: client → server ----
export const rpcRequestSchema = z.object({
  jsonrpc: jsonrpcVersion,
  id: requestId,
  method: z.string(),
  params: z.unknown().optional(),
});

// ---- success response: server → client ----
export const rpcResponseSchema = z.object({
  jsonrpc: jsonrpcVersion,
  id: requestId,
  result: z.unknown(),
});

// ---- error response: server → client ----
export const rpcErrorSchema = z.object({
  jsonrpc: jsonrpcVersion,
  id: requestId.nullable(),
  error: z.object({
    code: z.number().int(),               // JSON-RPC numeric (see Error Codes)
    message: z.string(),
    data: z.object({ code: z.string() }).passthrough().optional(), // stable string code + additive method-specific detail
  }),
});

// ---- event: server → client, no id ----
export const rpcEventSchema = z.object({
  jsonrpc: jsonrpcVersion,
  method: z.literal("event"),
  params: z.object({
    type: z.string(),                     // event type (see Events)
    seq: z.number().int().nonnegative(),  // per-type monotonic counter
  }).passthrough(),
});
```

## Handshake — `hello` (mandatory, first call)

Direction: **client → server** (request/response). Negotiates protocol major and
reports schema version. A client presenting an unsupported major is rejected with
`cerastream.protocol.unsupported_version`.

```ts
export const helloParamsSchema = z.object({
  protocol: z.literal("cerastream-ipc/1"),
  client: z.string(),                     // e.g. "ceraui-backend/2026.6.0"
});

export const helloResultSchema = z.object({
  protocol: z.literal("cerastream-ipc/1"),
  schema_version: z.string(),             // SCHEMA_VERSION in cerastream-ipc
  engine_version: z.string(),             // cerastream CalVer build
  instance_id: z.uuidv4().optional(),     // lifetime of the engine process (0.29.0+)
  previous_stream: previousStreamSchema.optional().catch(undefined),
});
```

---

## v1 messages (the eight)

Each message: **direction**, **params** sketch, **result** sketch. Shared
fragments:

```ts
export const streamStateSchema = z.enum(["idle", "starting", "streaming", "stopping"]);
export const inputModeSchema = z.enum(["manual", "auto"]);
export const balancerAlgorithmSchema = z.enum(["adaptive", "fixed", "aimd"]); // re-used from ceracoder
export const compositionLayoutSchema = z.enum([
  "pip-top-right", "pip-top-left", "pip-bottom-right", "pip-bottom-left",
  "pbp-left-right", "pbp-top-bottom", "custom",
]);
export const compositionRectSchema = z.object({
  x: z.number(), y: z.number(), width: z.number(), height: z.number(),
}); // output-frame fractions; application requires composition-geometry
export const compositionConfigSchema = z.object({
  secondary_input_id: z.string(),
  layout: compositionLayoutSchema,
  alpha: z.number().min(0).max(1).optional(),
  rect: compositionRectSchema.optional(),
});
export const audioInputConfigSchema = z.object({
  input_id: z.string(),                    // "embedded" reserves selected network-source audio
  tracks: z.array(z.number().int().min(0).max(255)),
  gain_db: z.number().optional(),           // dB gain, distinct from measured dBFS
  mute: z.boolean().optional(),
  delay_ms: z.number().int().min(0).max(4294967295).optional(),
  silent: z.boolean().optional(),           // additive (0.27.0): with "silent-source", a silence leg
  device: z.string().optional(),            // additive (0.27.0): with "source", what the Source leg captures
});
export const audioMixUpdateSchema = audioInputConfigSchema.omit({ tracks: true, silent: true, device: true });
export const audioMixStateSchema = z.object({
  input_id: z.string(), gain_db: z.number(), mute: z.boolean(),
  delay_ms: z.number().int().min(0).max(4294967295),
  bound_device: z.string().optional(),      // additive (0.27.0): the device the leg captures now
  tracks: z.array(z.number().int().min(0).max(255)).optional(), // additive (0.27.0): running tracks
});
export const audioMixCapsSchema = z.object({
  max_inputs: z.number().int().min(0).max(255),
  max_tracks: z.number().int().min(0).max(255),
  gain_db_min: z.number(), gain_db_max: z.number(),
  delay_ms_max: z.number().int().min(0).max(4294967295),
});
export const audioInputLevelSchema = z.object({
  input_id: z.string(), channels: z.number().int().min(0).max(255),
  rms_db: z.array(z.number()), peak_db: z.array(z.number()), // per-channel dBFS
});
```

### 1. `start` — client → server (request/response)

Start the streaming pipeline (encode → bond → SRT). Replaces process-spawn+argv.
For the optional scoped `attempt_id`, see
[attempt-scoped Start and Cancel](#0250--attempt-scoped-start-and-cancel).

```ts
export const startParamsSchema = z.object({
  pipeline: z.string(),                   // pipeline id / profile name (NOT a Rust graph)
  srt: z.object({
    host: z.string(),
    port: z.number().int().min(1).max(65535),
    streamid: z.string().optional(),
    latency_ms: z.number().int().min(100).max(10_000),         // continuous; SRTO_LATENCY, applied on (re)connect
    latency_max_ms: z.number().int().min(100).max(10_000).optional(), // receiver cap; clamps latency_ms (additive)
    reduced_packet_size: z.boolean().optional(),
    fec: z.string().optional(),                  // SRTO_PACKETFILTER sender config; gated on receiver_supports_fec (additive)
    receiver_supports_fec: z.boolean().optional(), // G2 gate: set fec only against a known FEC-capable receiver (additive)
  }),
  bitrate: z.object({
    min_bitrate: z.number().int().min(1),
    max_bitrate: z.number().int().min(1),
    balancer: balancerAlgorithmSchema.default("adaptive"),
  }),
  input_id: z.string().optional(),        // initial active input; defaults to primary
  codec: z.enum(["h264", "h265"]).optional(), // additive (0.4.0): egress codec; absent ⇒ platform default
  resolution: z.string().optional(),      // additive (0.4.0): "WxH" pixel form, e.g. "1920x1080" (never a UI token)
  framerate: z.number().optional(),       // additive (0.4.0): fps, e.g. 29.97
  audio: z.object({                       // additive (0.4.0): audio device/codec/signed delay
    backend: z.enum(["alsa", "pipewire"]).optional(), // additive (0.13.0): per-start override; absent ⇒ persisted [audio] backend
    mode: z.enum(["none", "default", "device"]).optional(), // additive (0.6.0): how program audio is sourced
    device: z.string().optional(),        // ALSA capture device id; absent ⇒ test-tone fallback
    codec: z.string().optional(),         // audio encoder codec id, e.g. "aac", "opus"
    delay_ms: z.number().int().min(-2147483648).max(2147483647).optional(),
    inputs: z.array(audioInputConfigSchema).optional(), // additive (0.23.0); currently refused
  }).optional(),
  video_passthrough: z.enum(["auto", "force", "off"]).optional(), // additive (0.5.0): same-codec passthrough policy; absent ⇒ "auto"
  composition: compositionConfigSchema.optional(), // additive (0.14.0): absent preserves switching mode
});

export const startResultSchema = z.object({
  session_id: z.string(),
  state: streamStateSchema,               // "starting" | "streaming"
  ...sessionAudioSchema.shape,            // additive (0.27.0): see "0.27.0" below
});
```

When every requested capture leg fails its bounded pre-flight, `start` returns
`cerastream.params.invalid` and preserves the stable
`capture-source-unavailable` message token. Its additive structured detail is:

```ts
error.data = {
  code: "cerastream.params.invalid",
  capture_causes: [{
    device: z.string(),
    cause: z.enum(["negotiation_failed", "no_signal", "device_busy", "no_silicon_converter", "composition-unsupported", "secondary-unavailable", "decoder-unavailable", "software-pixel-path-rejected", "unsupported-format", "interlaced-unsupported", "source-changed"]),
  }],
};
```

The envelope schema deliberately remains `.passthrough()`. A current binding
retains the full object on `CerastreamRpcError.data` and exposes
`captureCauses()`; a pre-0.12.0 binding keeps `data.code` and strips the unknown
array.

A camera whose earlier close the engine has not yet confirmed is not opened
again. A Start or full Apply whose passthrough GOP probe would open it fails
with this `capture-source-unavailable` error and cause `device_busy`. A live
secondary swap to it is refused the same way before anything on the graph
changes, so the change reads `reverted`. A Start's capture leg, a swap and a
rejoin are refused before their capture spec is built, which on RK3588 already
reads an HDMI receiver. A capture rejoin does not open it and reads `device_busy`, and `list-devices`
reports its row with the caps it enumerated, without the live-signal and
capture-element narrowing that would open it. Each recovery pass asks for that
close again, so a camera whose close lands later rejoins without a Stop. A Stop
never reads `released` while such a close is unconfirmed: a close that returns
without reaching NULL ends the stream `quarantined`, and one that never returns
leaves the Stop answering `cerastream.state.stop_retiring`. Three reads are not fenced yet and
can each read the device node once: a `device` hotplug event for such a camera,
`list-devices` while a failed Start's own probe close is still pending, and on
RK3588 the HDMI receiver's current timings, read once when a rejoin or a Start
plans that receiver's source mode.

The additive (0.4.0) `codec` / `resolution` / `framerate` fields carry the
operator's egress-encode picks; all three are absent on a legacy caller (the
engine keeps its own default — H.265 on hardware profiles, H.264 generic).
An absent `resolution` on a network ingest (`rtmp`, `srt`) takes that source's
advertised `get-capabilities` `sources[].default_resolution` (1080p on every
platform that offers one). An absent `resolution` on a capture source takes the
size CeraUI's encoder dialog shows for the selected device: 1080p when the
device offers it, else the nearest size it offers below, else above. The offer
is the platform's ladder up to `platform.max_resolution` (only
`sources[].default_resolution` for a source without
`supports_resolution_override`), narrowed by the device's `list-devices` modes
in the format it is captured in: one reported mode (an HDMI receiver's signal)
caps the ladder, several modes are an exact menu, and a device with no known
modes encodes 1080p. That default sets the encode size only: the camera is
opened as with no `resolution`, so it never turns passthrough off and never
selects a camera mode. Safe harbor's black standby keeps that size. The test
pattern, and a network source its platform does not advertise, encode
640x480. An absent `framerate` encodes
30 fps on every source; `sources[].default_framerate` does not change it.
`status.active_encode` reports the geometry actually encoded.
`resolution` is the pixel form `"WxH"` (e.g. `"1920x1080"`), never a UI token
like `"1080p"`; `framerate` is a number (e.g. `29.97`). Both are constrained to
the graph's realizable surface: a value the engine cannot realize is rejected
with `cerastream.params.invalid`, never silently nearest-fit. The single wire ↔
graph conversion site is `cerastream_core::graph::config_mapping`
(`resolution_from_wire` maps `"WxH"` onto a `Resolution` preset;
`framerate_from_wire` maps the number onto a `Framerate` preset — 29.97 →
`7013/234`, 59.94 → `60000/1001`).

The additive (0.5.0) `video_passthrough` selects the same-codec passthrough policy
(Todo 16). Since 0.32.0 only `"on"` (feature `video-passthrough-on`) passes the
camera's own stream through: the operator turned it on knowing the camera sets the
bitrate. It does so ONLY when adaptive bonded bitrate is inactive (a fixed-bitrate
session) and every eligibility gate holds; otherwise it transcodes and
`route_reason` names why. `"auto"` (default), `"force"` and `"off"` always
transcode, and `"off"` skips the gates. No value fails a Start. CeraUI up to
2026.11.7 sends `"auto"` on every Start and a saved `"force"` as it is, and no
engine before 0.32.0 ever passed either through (an absent overlay read as on, so
`"auto"` transcoded and `"force"` refused every Start), so their 0.32.0 meaning
matches every released engine and needs no protocol major. Passthrough eligibility additionally requires
a compressed UVC capture, no overlay (`start` has no overlay field, so only an
engine-internal request counts), requested caps ⊆ device caps, and a MEASURED,
fail-closed keyframe-cadence preflight (≤2 s GOP). A passthrough graph muxes the
capture stream straight through (`source → h26xparse(config-interval=-1) → queue →
mpegtsmux`) with no decoder/encoder, so `set-bitrate`/`reload-config` bitrate
changes and `switch-input` are unavailable (see their result contracts), and it
reports `active_encode.passthrough = true` with `active_encode.resolution` and
`framerate` set to the mode the preflight read from the capture's caps: the
camera's own when `start` carries no size. Absent ⇒ `"auto"`; a legacy engine that
predates the feature ignores the field, so CeraUI sends it only when
`get-capabilities.features` lists `"video-passthrough"`, and sends `"on"` only when
it lists `"video-passthrough-on"`. A camera that does not confirm its close within
250 ms after the preflight transcodes (`camera-close-slow`) once the close lands,
waiting up to 4 s more and never past the build budget; one still open after
that fails the Start, since nothing can open it.

The additive (0.6.0) `audio.mode` discriminator selects how the program's audio
track is sourced, replacing the old "guess from `device`" inference so a
pseudo-source (`No audio`, `Pipeline default`) is never leaked into `device` as a
bogus ALSA id: `"none"` builds NO audio branch (a video-only TS); `"default"` uses
embedded audio for a network source and the selected device — else a silent audio
track (never a test tone) — for a capture source; `"device"` uses the selected
ALSA leg and REQUIRES `device`, with a busy/absent device surfaced as a typed
`cerastream.params.invalid` (`audio-device-unavailable:` prefix), never a silently
audio-less stream. The selected ALSA leg is muxed straight into the program
`mpegtsmux` (a `fallbackswitch` device+silence pair whose active leg a session-owned
health actuator drives: a starved device fails over to silence, and recovers on
replug). Absent ⇒ the legacy inference (a present `device` ⇒ `device`; a network
source ⇒ `default`/embedded; otherwise `default`).

Device strings are backend identifiers. IPC passes them through unchanged.
PipeWire resolves its own node names, live serials and card aliases, including
names with colons, spaces and non-ASCII letters. Saving a meter preference
does not confirm that the microphone can be opened.

When configuring `alsasrc`, the engine passes ordinary card names, quoted
arguments and nested capture selectors through unchanged. Hardware argument
order, omitted defaults and `SUBDEV=-1` remain ALSA's responsibility.
The [capture name check](../SOURCES.md) refuses file-writing PCM references
and syntax that can hide them, rather than restricting plugin names. Program
preflight reports `audio-device-unavailable:` on refusal. The verified mic
route uses a private name generated by its own use-case manager.

`audio.device` may also carry an opaque Bluetooth capture address such as
`bluealsa:DEV=<MAC>,PROFILE=sco`. Engines advertising
the `get-capabilities.features` token `"audio-pcm-spec"` preserve that string
verbatim, bypass physical-card discovery/presence checks, and apply the same
program-open, meter-lease, silence-failover, and rebuild semantics as a card-backed
PCM. Missing plugin PCMs retain the same typed `audio-device-unavailable:` failure.
This is a semantic capability token only; the existing string field and schema shape
are unchanged.

The additive (0.4.0) `audio` section carries the operator's audio picks; every
field is optional, so a legacy caller omits the whole section and a 0.3.0 engine
ignores it via serde. Both `start.audio.delay_ms` and
`reload-config.audio.delay_ms_signed` take signed 32-bit integers in milliseconds
(-2147483648 to 2147483647 inclusive). Values outside that range fail decoding
with invalid params (`-32602`). Only when applying a delay does the engine clamp
it to `±AUDIO_DELAY_MAX_MS` (±2000 ms). Positive values shift audio later,
negative values earlier. The legacy `reload-config.audio.delay_ms` stays unsigned.

### 2. `stop` — client → server (request/response)

Stop the streaming pipeline. Idempotent (stopping while idle succeeds). Stops the
*pipeline*, NOT the OS process (SIGTERM/systemd own the process — ADR-0002).

```ts
export const stopParamsSchema = z.object({
  reason: z.string().optional(),
}).optional();

export const stopResultSchema = z.object({
  state: streamStateSchema,               // "idle"
});
```

### 3. `reload-config` — client → server (request/response)

Hot-reload engine config. **Replaces `SIGHUP`** (ADR-0002 "SIGHUP Disposition").
Returns a reload result or a typed error. An unflagged result can echo requests
that did not take effect.

```ts
export const reloadConfigParamsSchema = z.object({
  bitrate: z.object({
    min_bitrate: z.number().int().min(1).optional(),
    max_bitrate: z.number().int().min(1).optional(),
    balancer: balancerAlgorithmSchema.optional(),
  }).optional(),
  srt: z.object({
    latency_ms: z.number().int().min(100).max(10_000).optional(),
  }).optional(),
  audio: z.object({                       // additive (Phase 1.5)
    backend: z.enum(["alsa", "pipewire"]).optional(), // additive (0.13.0): persist for the next session
    delay_ms: z.number().int().min(0).max(AUDIO_DELAY_MAX_MS).optional(),  // legacy unsigned; NOT retyped
    delay_ms_signed: z.number().int().min(-2147483648).max(2147483647).optional(),
    meter_device: z.string().nullable().optional(),  // additive (0.9.0): idle-meter card preference; null restores auto-pick
  }).optional(),
  preview_encode: z.enum(["software", "hardware"]).optional(),  // additive: LIVE preview branch encoder; applies to the NEXT session
  live_only: z.boolean().optional(),
  stream_id: z.uuidv4().optional(), // required when live_only is true
});

export const reloadConfigResultSchema = z.object({
  applied: reloadConfigParamsSchema,      // includes legacy echoes; see below
  live: z.enum(["applied", "next_only", "not_live"]).optional(),
  bitrate_control: z.enum(["encoder", "source-fixed"]).optional(), // additive (0.5.0): "source-fixed" ⇒ a bitrate-bearing reload was NOT applied (passthrough)
  reason: z.string().optional(),          // additive (0.5.0): "passthrough" when bitrate_control is "source-fixed"
  applies: z.literal("next-session").optional(), // additive (0.13.0): graph-bound change timing
});
```

Without `live_only: true`, `applied.audio.delay_ms_signed` is an echo, not a
change to the live or saved delay. For example, sending `delay_ms_signed: -120`
alone leaves playback unchanged. If the request also includes `delay_ms: 300`,
only the unsigned delay takes effect on the live stream (+300 ms).
The legacy unsigned field accepts 0 to 2000 ms.

To change signed delay, check for `lifecycle-authority` in the running engine's
`get-capabilities.features`, send `live_only: true` with the current `stream_id`,
and require `live: "applied"`. The signed field then takes precedence over the
unsigned field. The engine decodes it as a signed 32-bit integer before clamping
the applied delay to ±2000 ms. See [lifecycle authority](#lifecycle-authority-0300).

The additive `preview_encode` requests an encoder for the LIVE preview branch.
It rides `reload-config` — the idle-safe surface — and deliberately NOT
`change-config`: `change-config` transactionally REPLACES a live stream, and the
preview encoder is fixed when a session graph is built, so routing it there would
restart a stream to change a preview setting. It therefore applies to the **NEXT**
stream session; absent leaves the current selection unchanged (every legacy caller).
Whether the platform can honour `"hardware"` at all is answered by
`get-capabilities` → `preview.preview_hw_capability`, and what a live session
actually got is reported on `status.preview_encoder_realized`.
On RK3588, a saved `"software"` request remains accepted and unchanged but never
adds a software live branch. If a preview server is bound, the engine tries its
hardware preview; if encoder preflight fails, the program graph is built without
the optional preview branch. See `rk3588-live-preview` in the engine journal.
Neither the request values nor the status shape change.

The additive `audio.backend` selects the persisted capture backend. The result
reports `applies:"next-session"`: a live graph is never mutated. While idle, the
engine nevertheless restarts its backend-bound device monitor, clears and reseeds
the registry, and waits for bounded initial enumeration before acknowledging the
reload, so the next start sees an already-consistent registry. While live, monitor
and graph remain untouched until that session ends.

### 4. `set-bitrate` — client → server (request/response)

Hot-adjust max bitrate while streaming. Returns the post-clamp applied value
(mirrors CeraUI's `{ success, applied }` setter convention).

```ts
export const setBitrateParamsSchema = z.object({
  max_bitrate: z.number().int().min(1),   // kbps
});

export const setBitrateResultSchema = z.object({
  applied: z.object({ max_bitrate: z.number().int() }),
  bitrate_control: z.enum(["encoder", "source-fixed"]).optional(), // additive (0.5.0): "source-fixed" ⇒ NOT applied (passthrough has no encoder)
  reason: z.string().optional(),          // additive (0.5.0): "passthrough" when bitrate_control is "source-fixed"
});
```

The additive (0.5.0) `bitrate_control` + `reason` on both `set-bitrate` and
`reload-config` results are the honest same-codec-passthrough contract (Todo 16):
a passthrough graph has no engine encoder to drive, so a bitrate request is **not
applied** — `bitrate_control: "source-fixed"` with `reason: "passthrough"` report
that while `applied` still echoes the request (existing fields keep their exact
semantics). On a transcode session the change is applied and `bitrate_control` is
absent or `"encoder"`. Legacy consumers ignore the new fields.

### 4b. `request-keyframe` — client → server (request/response)

Requests an immediate keyframe from the running program encoder. The engine sends
an upstream force-key-unit event into the encoder's **src pad** with
`all_headers=true`. The method takes `{}` and returns `{ applied: true }` when
the event is accepted or `{ applied: false }` when it is refused. Acceptance
means only that the event was accepted, **not a synchronous guarantee that an
IDR has been produced**. A passthrough session has no encoder and refuses the
request as `cerastream.params.invalid` with the stable
`passthrough-restart-required:` prefix.

```ts
export const requestKeyframeParamsSchema = z.object({});
export const requestKeyframeResultSchema = z.object({ applied: z.boolean() });
```

### 5. `switch-input` — client → server (request/response)

Switch the active capture source (wraps `fallbackswitch` `active-pad` in manual
mode; `mode:"auto"` hands selection to priority-based failover). New cerastream
capability — no ceracoder equivalent.

```ts
export const switchInputParamsSchema = z.object({
  input_id: z.string(),                   // device/input identifier from list-devices
  mode: inputModeSchema.default("manual"),
});

export const switchInputResultSchema = z.object({
  active_input: z.string(),
  mode: inputModeSchema,
});
```

### 6. `list-devices` — client → server (request/response)

Enumerate capture devices (wraps `GstDeviceMonitor`, `show_all`, de-duped by
device path — Task 2 PoC §3). New cerastream capability.

```ts
export const captureDeviceSchema = z.object({
  input_id: z.string(),                   // stable id used by switch-input
  device_path: z.string(),                // e.g. /dev/video0  (dedup key)
  display_name: z.string(),
  media_class: z.enum(["video", "audio"]),
  caps: z.array(z.object({
    width: z.number().int().optional(),
    height: z.number().int().optional(),
    framerate: z.string().optional(),     // e.g. "30/1"
    media_type: z.string().optional(),    // e.g. "video/x-h265"; additive, absent on legacy producers
  })).optional(),
  kind: z.enum([                          // additive (0.4.0): engine-typed device family; absent on legacy producers
    "hdmi", "uvc_h264", "uvc_h265", "mjpeg", "camlink", "audio", "test", "network",
  ]).optional(),
  alsa_card_id: z.string().optional(),    // additive: ALSA card id for media_class:audio devices ONLY; absent on video + legacy producers
  product_name: z.string().optional(),    // additive (Todo 20): real product name, deduped with a #N suffix when shared; absent ⇒ use display_name
  transport: z.enum([                     // additive (Todo 20): how the device is physically attached; absent on legacy producers
    "usb", "hdmi", "bluetooth", "onboard",
  ]).optional(),
  stable_id: z.string().optional(),       // additive (Todo 20): reboot-stable hardware identity, distinct from input_id/device_path
  physical_group_id: z.string().optional(), // additive (ADR-0008): which single PHYSICAL device this row belongs to, `usb:<sysfs-topology-token>`; absent on non-USB sources + legacy producers
  hardware_serial: z.string().optional(),   // additive (ADR-0008): USB serial, DIAGNOSTIC ONLY — never match, group or select on it
  device_address: z.string().optional(),    // additive: the address the node's provider advertises, carried verbatim; the engine attaches no meaning to it, so the consumer owning the address space matches on it. Absent unless a provider published one
});

export const listDevicesParamsSchema = z.object({
  media_class: z.enum(["video", "audio"]).optional(),
}).optional();

export const listDevicesResultSchema = z.object({
  devices: z.array(captureDeviceSchema),
});
```

The additive (0.4.0) `kind` reports the engine's resolved device family
(`hdmi | uvc_h264 | uvc_h265 | mjpeg | camlink | audio | test | network`) so
CeraUI groups a device by what the engine says it is — a UVC/USB capture dongle
is `uvc_h264`/`mjpeg`, never mislabeled HDMI by a name heuristic. Legacy
producers omit it; consumers fall back to their bus-probe / name heuristic.

**`hdmi` denotes the SoC's dedicated hdmirx port ONLY** (e.g. the RK3588
`/dev/hdmirx`, identified by its kernel driver `rk_hdmirx`/`hdmirx`). An
HDMI-to-USB capture dongle — a RØDE HDMI-to-USB-C, an Elgato Cam Link — is a USB
UVC/MJPEG device and is reported as `uvc_h264`/`uvc_h265`/`mjpeg`/`camlink`,
NEVER `hdmi`, even though its product string contains "HDMI". The engine resolves
`kind` from the probed media type and the kernel driver
(`device_capture_kind`/`driver_is_hdmi_rx` in `cerastream/src/engine.rs`), never
from the display name.

The additive `alsa_card_id` is populated for `media_class: audio` devices ONLY —
the ALSA card identity extracted in the monitor (`to_discovered` in
`cerastream-core/src/sources/monitor.rs`). An ALSA-provider record publishes the
id directly as `alsa.id`. A PipeWire-provider record is a Node proplist, where
`alsa.id` instead means PCM id, so the monitor resolves the Node's numeric
`alsa.card` / `api.alsa.pcm.card` through `/proc/asound/cards`. Card names remain
selection compatibility aliases but are never reported as the true id. It is
absent (`skip_serializing_if`) on video devices and on legacy producers. It rides
BOTH this `list-devices` result and the `device` hotplug event (same
`CaptureDevice` struct).

The additive (Todo 20) `product_name`, `transport`, and `stable_id` carry the
UI-facing device identity the raw `display_name` / `device_path` cannot. The engine
resolves all three in `cerastream-core/src/sources/naming.rs`:

- `product_name` is the REAL product name (the ALSA card name / long card name, or
  the GStreamer display name for video), skipping generic placeholders like
  `USB Audio`. When two enumerated devices share a raw product name it is
  de-duplicated with a `#N` suffix — ordered by `stable_id`, NEVER by enumeration
  order, so the same physical device keeps the same suffix across reboot/replug.
  Absent when no name better than the generic `display_name` is available; the
  consumer then keeps `display_name` as the fallback.
- `transport` tags how the device is attached (`usb | hdmi | bluetooth | onboard`),
  derived from the kernel driver / bus hints. Distinct from `kind`: an HDMI-to-USB
  dongle is `kind: uvc_h264` but `transport: usb`, while the SoC's dedicated
  HDMI-RX port is `transport: hdmi`.
- `stable_id` is a reboot-stable hardware identity (`usb:<vid>:<pid>[:serial | @port]`,
  or a `serial:` / `card:` / `port:` fallback), NEVER the reorder-fragile device
  node index. A saved selection binds to this, not to `input_id` / `device_path`.

The additive (ADR-0008) `physical_group_id` and `hardware_serial` answer a
question none of the identities above can: **which audio interface belongs to
the camera I just picked?** A UVC camera is ONE USB device the kernel surfaces
twice — a video node and an ALSA card — and those two rows share no identity.
The engine derives both fields in `cerastream-core/src/sources/physical_group.rs`
by walking sysfs from each device's own class link up to the USB device
directory they have in common:

- `physical_group_id` is that directory's basename, `usb:<topology-token>` (e.g.
  `usb:5-1`). A camera and its own audio interface carry the SAME value; two
  identical units on different ports carry different ones. It is TOPOLOGY ONLY —
  the serial is never in the key, because vendors ship placeholder serials
  duplicated across every unit (the DJI Osmo Pocket 3 reports
  `123456789ABCDEF`), which would make the key collide on exactly the case it
  exists to separate. Absent for every non-USB source (SoC HDMI-RX, onboard
  codec, Bluetooth, test pattern) and on legacy producers.
- **An ABSENT group NEVER matches another absent group.** Two devices are in the
  same physical group if and only if BOTH carry a value AND the values are
  equal. Treating absent-and-absent as a match would merge every onboard and
  HDMI source into one bogus group.
- `hardware_serial` is the USB `serial` attribute, carried for support triage
  ("which unit is this") and NOTHING else. No consumer may match, group or
  select on it.
- Moving a device to another port CHANGES its `physical_group_id`, by design:
  grouping is a same-moment relation re-evaluated on each enumeration, never a
  persisted handle. Cross-port selection continuity remains `stable_id`'s job.

**Provenance note — audio `display_name` quality is UNVERIFIED; prefer
`product_name`.** An audio device's `display_name` comes from GStreamer's generic
`device.display_name()` (`monitor.rs`), NOT proven to be the human-readable ALSA
card name. `alsa_card_id` and `display_name` are INDEPENDENT fields (locked by
`alsa_card_id_and_display_name_are_independent_fields` in `device.rs`): the former
is the stable card handle, the latter an arbitrary GStreamer label whose accuracy
as an ALSA card name is not guaranteed on ALSA monitors. Downstream consumers that
render an audio-device label SHOULD prefer the additive `product_name` (which
already applies the label-quality heuristic engine-side and falls back to `None`
when only a generic label exists), keeping `display_name` only as the last-resort
fallback.

### 7. `subscribe-events` — client → server (request) → server → client (notification stream)

Subscribe to the live event stream. The request returns the subscribed topics;
the server then pushes `event` notifications (below). **Replaces stderr scraping**
— runtime errors arrive as typed `error` events, not log text. Re-issued after
every reconnect (subscriptions are per-connection — ADR-0002 §6).

```ts
export const eventTopicSchema = z.enum([
  "status", "switch", "device", "bitrate", "srt-stats", "error", "preview",
  "audio-level",  // additive (ADR-0007, Todo 21): always-on audio meter
  "config-change",
]);

export const subscribeEventsParamsSchema = z.object({
  topics: z.array(eventTopicSchema).optional(),  // default: all topics
  snapshot: z.boolean().optional(),              // 0.26.0: opt into current status
  authority: z.boolean().optional(),             // lifecycle-authority: requires a status snapshot
});

export const subscribeEventsResultSchema = z.object({
  subscribed: z.array(eventTopicSchema),
});
```

With `status-snapshot` in the running engine's `get-capabilities.features`,
send `snapshot: true` and include `status` to receive one private current
lifecycle notification after the reply and before queued live events. Omitted
or false selects legacy delivery. A subscription without `status` gets no
lifecycle snapshot. See [the ordering and re-subscription contract](#0260--current-lifecycle-snapshot).

### 8. `preview-session` — client → server (request/response, incl. signaling)

Legacy v1 session interface. The engine rejects WebCodecs starts here with
`cerastream.preview.unsupported_tier`. The `uds-binary` shape remains frozen,
but the engine never binds that path. Production preview and WebRTC signaling
use the [loopback WebSocket](../PREVIEW.md) through CeraUI.

```ts
export const previewSessionParamsSchema = z.discriminatedUnion("action", [
  z.object({
    action: z.literal("start"),
    tier: z.enum(["webcodecs", "webrtc"]),
  }),
  z.object({ action: z.literal("stop"), session_id: z.string() }),
  z.object({
    action: z.literal("signal"),          // webrtc only
    session_id: z.string(),
    sdp: z.string().optional(),
    ice: z.unknown().optional(),
  }),
]);

export const previewSessionResultSchema = z.object({
  session_id: z.string(),
  tier: z.enum(["webcodecs", "webrtc"]),
  transport: z.discriminatedUnion("kind", [
    z.object({ kind: z.literal("uds-binary"), socket: z.literal("/run/cerastream/preview.sock") }),
    z.object({ kind: z.literal("webrtc"), sdp: z.string().optional() }),
  ]),
});
```

### 9. `get-capabilities` — client → server (request/response)

Report what this engine build can do, so CeraUI can render an accurate control
surface instead of guessing from per-board tables. **Additive** (ADR-0002 §4):
new method, no params, three top-level keys; `hello`, `list-devices`, and every
existing method are unchanged. The result is the single source of truth for the
capability contract, split into tiers that never overlap:

- **Tier-1 `platform`** — coarse platform flags (H.265 support, hardware
  acceleration, the max-resolution label `"<width>x<height>"`) plus the additive
  `hardware_kind` (the resolved `HardwareKind` token) and `source` (`"detected"`
  vs `"override"`) so a consumer can read the engine's live hardware identity,
  and `converter` (`"librga" | "v4l2-rga2" | "none"`) for the selected capture
  normalization backend.
- **Tier-3 `encoder`** — codec ids the platform can encode plus the bitrate
  range (`unit` is `"bps"` or `"kbps"`).
- **`sources`** — the supported video sources by CeraUI pipeline id, each with
  audio/override flags and capture defaults.

Tier-2 per-device caps stay in `list-devices` (`CaptureCap`); Tier-4 add-on
compatibility stays CeraUI-internal. Neither is ever embedded here. This method
is **not** part of the frozen eight-method `V1_METHODS` count — it is an additive
standalone schema (its own `*Schema` exports), so the contract-count guard stays
at eight.

```ts
export const platformCapsSchema = z.object({
  supports_h265: z.boolean(),
  hardware_accelerated: z.boolean(),
  max_resolution: z.string(),             // e.g. "1920x1080"
  hardware_kind: z.enum(["rk3588", "jetson", "n100", "generic"]).optional(), // additive: resolved HardwareKind token
  source: z.enum(["detected", "override"]).optional(),                       // additive: how hardware_kind was resolved
  converter: z.enum(["librga", "v4l2-rga2", "none"]).optional(),           // additive (0.13.0): selected silicon capture converter
});

export const bitrateRangeCapsSchema = z.object({
  min: z.number().int(),
  max: z.number().int(),
  unit: z.string(),                       // "bps" or "kbps"
});

export const latencyRangeCapsSchema = z.object({  // SRT latency slider bounds (ms); continuous, not buckets
  min: z.number().int(),
  default: z.number().int(),
  max: z.number().int(),
});

export const encoderCapsSchema = z.object({
  codecs: z.array(z.string()),            // e.g. ["h264", "h265"]
  default_codec: z.string().optional(),   // additive (0.22.0): existing automatic output codec
  bitrate_range: bitrateRangeCapsSchema,
});

export const encoderCapabilitySchema = z.object({
  codec: z.string(),
  max_resolution: z.string(),
  max_framerate: z.number().int().positive(),
  formats: z.array(z.string()),
  gates: z.object({
    "4k60": z.enum(["measured", "kept", "untested"]),
    reason: z.string().optional(),
  }),
});

export const videoSourceCapSchema = z.object({
  id: z.string(),                         // CeraUI pipeline id, e.g. "hdmi", "usb_mjpeg", "libuvch264"
  supports_audio: z.boolean(),
  supports_resolution_override: z.boolean(),
  supports_framerate_override: z.boolean(),
  default_resolution: z.string(),         // e.g. "1080p"
  default_framerate: z.number().int(),    // whole fps, e.g. 30
});

// get-capabilities takes no params.
export const getCapabilitiesResultSchema = z.object({
  platform: platformCapsSchema,
  encoder: encoderCapsSchema,
  encoders: z.array(encoderCapabilitySchema).optional(), // additive (0.16.0): per-codec engine truth
  sources: z.array(videoSourceCapSchema),
  audio_live_switch: z.boolean().optional(),        // additive (0.3.0): live audio switch support
  audio_mix: audioMixCapsSchema.optional(),         // additive (0.23.0); not emitted yet
  audio_backends: z.object({                        // additive (0.13.0): installed + effective backend
    supported: z.array(z.enum(["alsa", "pipewire"])),
    active: z.enum(["alsa", "pipewire"]),
  }).optional(),
  latency_range: latencyRangeCapsSchema.optional(), // additive: device-side SRT latency control bounds
  fec_capable: z.boolean().optional(),              // additive: engine can encode FEC on egress (SRTO_PACKETFILTER)
  supported_profiles: z.array(z.string()).optional(),   // additive: SRT receive presets the device offers
  profile_catalog_version: z.string().optional(),       // additive: semver of the supported_profiles catalog
  preview: z.object({                                   // additive (0.4.0): preview-server availability
    enabled: z.boolean(),
    port: z.number().int().min(1).max(65535).optional(),
    bound: z.boolean(),
    preview_hw_capability: z.boolean().optional(),      // additive: this PLATFORM publishes a hardware preview encoder
  }).optional(),
  network_embedded_audio: z.boolean().optional(),       // additive: engine routes network-ingest embedded audio to the mux
  features: z.array(z.string()).optional(),             // additive (0.5.0): named engine features for fail-closed negotiation, incl. trial-gated "composition"
  pixel_paths: z.literal("silicon-only").optional(),    // additive (0.15.0): RK3588 rejects software pixel factories
});
```

`audio_backends.supported` is derived from the graph builder's factory-availability
check; `active` is the effective persisted/per-start value. The start request's
optional `audio.backend` overrides persisted TOML for that session only. Before graph
construction, the engine resolves that one effective value and hands it to both the
restartable monitor controller and the graph/audio builders. A backend move stops the
old monitor, clears stale registry rows, starts the new monitor, and waits on bounded
initial enumeration. A selected PipeWire backend without `pipewiresrc` retains the
typed `AudioBackendUnavailable` failure; ALSA is never substituted.

The additive (0.5.0) `features` array is the fail-closed feature-negotiation
contract (Todo 16/17). CeraUI sends a new out-of-schema field (`video_passthrough`,
`audio.mode`, …) ONLY when its feature is listed here, so an engine that predates a
feature — and would silently IGNORE the unknown field (the Rust param structs do
not deny unknown fields) — never applies a semantic the caller assumed. The v1
feature ids: `"video-passthrough"` (`ENGINE_FEATURES`). Absent on a legacy producer
⇒ treat as "no new features" and keep the exact legacy payload behavior.

`ENGINE_FEATURES` is the CATALOG, and the array on the wire is the CONTRACT — they
are not the same list. A token whose capability depends on how the engine is built
and configured is filtered out of the response an engine that lacks it sends.
`"pipewire-capture"` is the first such token: the engine advertises it only when
`[audio] backend = "pipewire"` AND the image installs the `pipewiresrc` factory,
and it means capture sources are addressed as PipeWire nodes — so a source with no
ALSA card (a Bluetooth microphone is the first one) is selectable by its node
address through the same `AudioConfig.device` field. Gate on the token in the
engine's own `features` array, never on membership in the constant.

`"composition"` follows the same conditional-token rule. It is emitted only on
RK3588 when a real `rgacompositor` instance passes its NULL→READY backend trial;
factory registration alone is insufficient. It additionally requires two distinct
present video ids whose capture formats resolve through Auto, using the same
registry plus session/idle-preview-held inventory as `list-devices`. Audio and
unresolvable-format rows do not count. A caller sends `start.composition` only
when that token appears in a fresh response; inventory changes require a refresh.
This is presence eligibility, not a current-signal or PLAYING guarantee. An active
composition retains the token while its secondary is degraded/absent; the existing
capture notices describe health and the bounded rejoin path remains unchanged.
The admission checks and wire schema are unchanged.

The additive (0.4.0) `preview` reports the preview-server availability
(`enabled` / `port` / `bound`) so the UI can distinguish "engine up but preview
unbound / port-conflicted" (`enabled:true, bound:false`) from "engine down" (no
capabilities at all) — rendering "preview unavailable" instead of dialing
forever. `port` is present when a listener is (or would be) bound. Legacy
producers omit it.

The additive `preview.preview_hw_capability` states whether the PLATFORM publishes
a hardware preview encoder at all — the fact that decides whether a
hardware-preview toggle may be offered. It rides `get-capabilities` rather than
stream status because a consumer fetches capabilities while IDLE, which is exactly
when the operator picks the setting; a status-only capability would be invisible
until a stream was already running. THREE readings, none interchangeable: ABSENT ⇒
a legacy producer, capability UNKNOWN (never assume `false`); `false` ⇒ this board
publishes none, so the toggle must not be offered; `true` ⇒ it does. It is
independent of whether any session is currently realizing it — that is
`status.preview_encoder_realized`, a session-scoped fact on a different channel.

`pixel_paths:"silicon-only"` is emitted only for RK3588. It states that both the
planned `GraphSpec` and elements added dynamically inside realized bins are audited
against the RK3588 factory policy. Two elements added dynamically are exempt: a plain
`bin`, whose contents are audited instead, and a `capssetter` that can only relabel
audio, for the ALSA program audio. A rejected factory fails with the stable
`software-pixel-path-rejected` reason; `CERASTREAM_ALLOW_SOFTWARE_PIXEL=1` is the
debug-only escape hatch.

The additive `latency_range` (continuous min/default/max, ms) advertises the
device-side SRT receive-latency control — CeraUI renders it as a slider wired to
`start.srt.latency_ms` / `reload-config.srt.latency_ms`. `latency_ms` is applied to
`SRTO_LATENCY` on (re)connect (NOT a live mid-stream mutation); when
`start.srt.latency_max_ms` is set (a receiver-advertised ceiling) the engine clamps
`latency_ms` down to it. Legacy producers omit `latency_range`; consumers treat its
absence as "no advertised range".

The additive `fec_capable` flag advertises whether the engine can encode SRT FEC on
the egress socket (`SRTO_PACKETFILTER`). FEC is **device-side and capability-gated**:
`start.srt.fec` carries the sender full-config string (e.g.
`fec,layout:staircase,rows:10,cols:10,arq:onreq`), but it is applied to
`SRTO_PACKETFILTER` only when `start.srt.receiver_supports_fec` is `true`. The device
is the SRT initiator, so setting a packet filter against an unknown/manual receiver
risks a hard `SRT_REJ_FILTER` reject — the `receiver_supports_fec` gate (G2) prevents
that. When FEC is applied, `SRTO_PAYLOADSIZE` is reduced to leave room for the FEC
extra header. Legacy producers omit `fec_capable`; consumers treat its absence as
"unknown".

The additive `supported_profiles` lists the SRT receive presets this engine offers
(the v1 catalog: `balanced`, `low-latency`, `resilient`, `classic`,
`low-latency-fec`), and `profile_catalog_version` is the semver of that catalog so a
consumer can detect a preset set it does not understand. A profile is a named preset
CeraUI expands to an SRT/bitrate config; the resolver and the Stream Tuning card read
these to gate which presets the device shows. The active preset the running stream is
under is echoed on the `status` event as `active_profile` (below). Legacy producers
omit both keys; consumers treat their absence as "unknown — offer none".

### 10. `switch-audio` — client → server (request/response)

The audio mirror of `switch-input`: switch the active **audio** source by driving
the live audio `fallbackswitch` `active-pad` (the Task-17 `AudioSwitchGraph`).
**Additive** (ADR-0002 §4): a new method with its own `*Schema` exports, kept
out of the frozen eight-method `V1_METHODS` count (like `get-capabilities`), so
the contract-count guard stays at eight. `mode` is optional (absent ⇒ `manual`).
An unknown `audio_input_id` is rejected with `cerastream.audio.device_not_found`
— a **distinct** Tier-1 code, never the video `cerastream.device.not_found`. Does
not overload `switch-input`, whose video semantics are unchanged.

```ts
export const switchAudioParamsSchema = z.object({
  audio_input_id: z.string(),             // audio device/input identifier from list-devices
  mode: inputModeSchema.optional(),       // absent ⇒ manual
  input_id: z.string().optional(),        // additive (0.27.0): running mix leg to re-bind
});

export const switchAudioResultSchema = z.object({
  active_audio_input: z.string(),
  mode: inputModeSchema,
  bound_device: z.string().optional(),    // additive (0.27.0): device the re-bound leg captures
});
```

Additive (0.27.0): with `input_id`, the request re-binds that running mix leg to
the device `audio_input_id` names, or to silence with the reserved value
`silence`. The result names the leg in `active_audio_input` and the device in
`bound_device`. A re-bound leg keeps the `input_id` it was started with, its gain,
mute, delay and tracks, and keeps the new device across rebuilds and reconnects from
the reply on; a config change that rolls back puts the device back with the picture.
A request without `input_id` is unchanged, including `audio-mix-active` while
mixing. Send `input_id` only when the running engine advertises
`audio-mix-source-follow`.

The reply is sent only after the last sample the leg took from its previous device
has passed every encoder input it feeds and the pipeline clock, so a picture
switched after the reply is timestamped after it. The wait is bounded by the leg
and global delays and the queue bounds; if that audio cannot be shown to have left
within the bound the request is refused with `audio-mix-drain-timeout`
(`cerastream.params.invalid`) and the leg goes back to the device it had. Re-binds
run one at a time in request order. An unknown leg or device is
`cerastream.audio.device_not_found`, a device that does not open is
`audio-device-unavailable`, and either changes nothing; with no mix running, or once
Stop begins or a config change replaces the session before the reply, it is
`audio-mix-inactive`, nothing is saved and no `switch` event is sent. A client that disconnects mid-request does not undo its re-bind, and the
other subscribers still receive the `switch` event.

The `switch` event (below) carries an additive optional `media_class` field so a
subscriber can tell an audio program switch (`media_class:"audio"`, emitted by
`switch-audio`) from a video one (legacy emitters omit the field).

---

### 11. `change-config` — client → server (request/response)

Change the live capture/encode configuration. Resolution, framerate, codec,
pipeline profile and primary input device are baked into the graph at build time,
so changing any of them means REPLACING the session — this method makes that
replacement recoverable instead of leaving a dead stream when the new settings
turn out to be unrealizable on the actual hardware. **Additive**
(ADR-0002 §4), kept out of the frozen eight-method `V1_METHODS` count like
`get-capabilities` and `switch-audio`. `StreamState` is UNCHANGED — a config
change is a transaction over the live stream, not a new stream state.

The params are a **delta** of `startParamsSchema`: every field is optional and
absent ⇒ "keep the live value". An empty delta is rejected with
`cerastream.params.invalid` — a no-op that restarted the pipeline would be the
worst possible outcome. `input_id` is part of the delta, so a **source change
rides this transaction** rather than the live `switch-input` path (which switches
a pad and cannot renegotiate caps).

A non-null composition-only delta on an already-composed session is the narrow live
exception. Repeating `secondary_input_id` writes `layout` on the running
`rgacompositor` and `alpha` on `sink_1` without rebuilding the pipeline. A changed
secondary id releases and realizes that one capture leg through the existing
bounded rebind seam. It still emits `applying` then one terminal phase; `applied`
means the property write/rebind completed, while `reverted` leaves the primary
program running and the old secondary eligible for the normal rejoin loop.
A camera that rejoins while a live change is still in flight, or after one
moved its rectangle or changed its opacity, is attached again on a later
recovery pass with the current rectangle and opacity.
`reverted` requires that nothing on the graph changed, or that every link and
layout property the change touched was proven put back. A refused relink or
layout write-back ends the change `rollback_failed` with the reason the graph
was not put back, and the stream ends. Any delta carrying another field follows
the full transaction below.

Explicit `composition: null` disables composition through that full transaction:
teardown, rebuild the ordinary switching graph, then the PLAYING/production gate.
Omission preserves the live mode. Serde must preserve null as a distinct delta,
not collapse it into omission. A failed replacement uses the same known-good
rollback as other graph changes; an acknowledgement alone never claims applied.
This nullable binding correction shipped in package **2026.9.8** (published
2026-09-17), with schema version 0.18.0 unchanged. Consumers import its exported
`ChangeConfigParams` rather than shadowing it.
The client does not ship the engine binary implementing the transaction.

```ts
export const changeConfigParamsSchema = z.object({
  pipeline: z.string().optional(),        // new profile name
  resolution: z.string().optional(),      // "WxH" pixels, e.g. "3840x2160"
  framerate: z.number().optional(),       // fps, e.g. 29.97
  codec: videoCodecSchema.optional(),     // new egress video codec
  input_id: z.string().nullable().optional(), // null clears; absent retains
  input_mode: captureDeviceKindSchema.nullable().optional(), // null restores defaults
  composition: compositionConfigSchema.nullable().optional(), // null disables; absent preserves
}).refine((d) => Object.keys(d).length > 0); // empty delta ⇒ params.invalid

export const configChangePhaseSchema = z.enum([
  "applying", "applied", "reverted", "rollback_failed",
]);

export const changeConfigResultSchema = z.object({
  attempt_id: z.string(),                 // correlates with every config-change event
  phase: configChangePhaseSchema,         // the TERMINAL phase reached
  state: streamStateSchema,               // engine state at the reply: streaming after applied/reverted, idle after rollback_failed; stopping or idle once a Stop retired the stream
  reason: z.string().optional(),          // machine-stable cause on a non-applied phase
});
```

**Ok vs error.** The response is `Ok` for every phase the transaction actually
reached — including `rollback_failed`, which is an honest terminal outcome, not
an RPC fault. A Tier-1 error is returned ONLY when the transaction never started
(`cerastream.state.not_streaming`, `cerastream.state.already_streaming` for a
concurrent change, `cerastream.params.invalid`, `cerastream.device.not_found`
while the main camera of a picture in picture is out or the network camera on air
sends nothing), so a caller can distinguish "nothing happened" from "something
happened and here is what".

**Prevention first.** The merged params are validated BEFORE the live session is
touched. An unrealizable request fails synchronously with the stream still
running and NO `config-change` event published at all — a typo never costs a
restart. The rollback below is the backstop, not the first line of defence.

**Rebuild outcome gate — `applied` is never merely PLAYING.** A GStreamer pipeline
reaches PLAYING long before anyone knows whether the capture device honours the
requested mode; a camera asked for a format it cannot produce sits in PLAYING
emitting nothing. A terminal `applied`/`reverted` is therefore published only
after the new (or restored) session is PLAYING **and has recorded advancing
frames** within the gate deadline, and — when a transport is connected — has
completed at least one successful egress send.

**A receiver that is away is no fault of the change.** When a rebuild or the
rollback finds that the receiver does not answer, or that it refuses in a way the
reconnect policy retries, the graph goes on air without a connection and its egress
worker reconnects as after any other outage. Its frames still have to advance. A
first Start without a receiver fails, and so does a change that meets a permanent
refusal or a local socket error.

**Rollback, exactly once.** The rollback target ("known-good") is the last
config that satisfied that same gate *this process lifetime*; it is held in
memory and never persisted, because a config that was good on the last boot
(different cable, different camera) is not proven on this one. If no config has
ever satisfied the gate, a failing change goes STRAIGHT to `rollback_failed` —
restarting against never-proven params would be a second guess dressed up as a
recovery. Otherwise the known-good config is restarted **once**; if that also
fails the engine goes Idle and says so. There is no retry loop: one would hold
the capture device hostage and destroy the bound below. A camera or microphone
that is out does not fail this restart: the stream was on air, so it comes back
on the black standby picture or in silence and waits for the device, as after any
other loss. Only a passthrough stream, which has no standby picture, still needs
its camera.

**The camera on air stays on air.** The camera `input_id` names can be without a
signal, unplugged or unable to deliver the new mode while another camera is on air.
The change then keeps the one on air: `applied` means that the new settings run with
it. The picked camera is in `degraded_inputs`, an `error` event `capture_video_error`
with `selected: true` names it, and it goes on air by itself once it plays. When the
one on air does not play in the new graph either, or is itself the picked one, the
change is taken back (`reverted`). Any other camera that was out stays in
`degraded_inputs` and can rejoin. A change with no camera on air is as a `start`: the
test pattern takes the place of a picked camera without a signal.

Rebuild and rollback retain applied bitrate bounds, failover rate policy, A/V
delay and mix gain, mute and delay for retained legs. Rollback still restores
the proven picture and its audio bindings. Refused or source-fixed bitrate
requests and echoed-only reload fields do not change the rebuild settings.
In a `live_only` reload, signed A/V delay takes precedence over the unsigned
field. An unscoped reload echoes the signed field without applying or saving it.
Backend admission precedes live writes in a combined reload. An acknowledged
live write after Apply begins wins even if it repeats the previous value.

**DECLARED WORST-CASE TRANSACTION BOUND — 65 000 ms.** Every phase carries a
deadline, including teardown (previously unbounded), so the whole transaction is
bounded and a client can size its own timeout from a published number rather than
guessing. The first targeted `stop` for a stream records its match and
acceptance under the engine's state lock, and its deadline runs from that
acceptance. A `stop` without `cause` counts as `client`. These reply without
waiting for the end: `not_started` (the Stop removed a reservation),
`not_target` (no match, or an end already published `released`),
`quarantined` (an end already quarantined), and a repeat that finds its stream
still held, which samples the current outcome. The first match waits until the
end is published or its deadline passes, and so does any Stop, first or repeat,
that finds an end claimed but not yet published (for example after an unwound
publication), whether or not a slot still holds it. A Stop that carries an effective `discard_change` first waits, up to
the same deadline, for the preview undo to persist and the idle preview to
refresh, whatever its outcome. The runner that retires the stream waits for the
lifecycle mutex separately. An accepted Stop cuts into an in-flight Start,
Apply or live layout write before it commits. Once the Apply published
`applying`, its `change-config` reply and its one `config-change` terminal are
`rollback_failed` with reason `stopped` (a client Stop used to let it end
`applied` or `reverted`); the `discard_change` paragraph below gives the
terminal's order. Before `applying`, it publishes no `config-change` event and
fails with `cerastream.state.not_streaming` or an earlier error of its own.
A Start the Stop cut
into returns `cerastream.state.start_cancelled`; a real launch failure (build,
connect, PLAYING or audit) that races the Stop returns its own error, except
that a failure with no graph built yet, which the Stop beats to its first exit
section, returns `start_cancelled`. Once a targeted Stop has been accepted,
`change-config` is refused with `cerastream.state.not_streaming` (before, only
after an operator Stop). Until camera cut-in ships, a capture recovery's
rebuild, a secondary camera's preparation in a live composition change, and a
capture recovery promoted after a client Stop yield only to an operator Stop:
under a client Stop the stream can still, or again, read `streaming` after that
Stop replied `retiring`, before it reads `stopping` and `idle`. Such a recovery
runs within the declared transaction budget of 65 000 ms; that budget bounds the
transaction's phases, not native release, nor the time from the Stop to the
final `idle`. An admitted native call can finish; camera shutdown can still
block in its driver and ordinary camera replug is unchanged. Once an operator
Stop is accepted for the stream, camera recovery on it starts no further native
step (one already admitted finishes), and a camera lost from its graph, or a
capture or compositor error on that graph's bus, is left to the stream's
retirement and publishes no degrade. An operator Stop
also closes new video-piece and microphone-retry admission even on a settled
graph. A video piece
already handed to the transport can finish all its native sends. A legacy
unscoped Stop keeps its existing drain behavior. If native release is still
pending, it returns `cerastream.state.stop_retiring` with the held stream's
`attempt_id`; successful Idle is not returned for an unconfirmed release.
Authority `stop_cause` still names the first recorded cause, even when a
later accepted Stop interrupts the change.

With `lifecycle-authority`, `change-config` accepts optional `stream_id`
(the authority stream UUID) and `attempt_id` (1 to 64 ASCII letters, digits,
hyphens or underscores). These are not settings. A stale `stream_id` is
`cerastream.state.not_streaming`. The reply and every change event echo the
supplied attempt id; otherwise the engine produces `cc-N`.

With `change-receipt`, `change-config` also accepts `receipt: true`, which keeps
the change's terminal for an exact-key lookup after the reply is lost; see
[Change receipts](#change-receipts-0300).

Targeted `stop` can include `discard_change` with the same syntax as a change
attempt id. It undoes the unaccepted Apply's idle preview geometry for that
exact stream, even if release already completed. Duplicate or stale delivery
cannot undo a replacement stream. An Apply that an accepted targeted Stop of
any cause cuts into after it published `applying` returns `rollback_failed`
with reason `stopped` and the current engine state; that same
`rollback_failed`/`stopped` is its one `config-change` terminal. An Apply the
Stop cuts into before it published `applying` publishes no `config-change`
event. It fails with `cerastream.state.not_streaming`, unless a check that does
not depend on the Stop refuses it first with its own error: an encode, device
or composition validation error, or the engine shutting down. A Stop accepted
after the Apply installed or reverted its change does not change that result;
the Stop then ends the stream. `teardown_timeout` remains the reason only for a
teardown that ran out of budget with no Stop cutting into the change. The early
terminal is published in the section that accepts the Stop, before that Stop's
`stopping` status edge. That is publication order on the bus, not receipt
order. On the accepting Stop's own connection no event line starts until that
Stop's reply has started (**Reply order** below), so a subscriber there reads
the reply first; a first Stop's reply also waits for the stream's published
settlement or its own deadline. The server does not order the Apply's own reply
against its terminal event. The early terminal never proves native release;
only the Stop's settlement with outcome `released` does (a `quarantined`
settlement does not). A consumer maps reason `stopped` to no failure toast and
no failed-change row.

An untargeted `stop` or `cancel-start` on a live attempt uses the same `stopped`
verdict if it takes the stream into retirement before the Apply decides its
outcome. In particular, a staged camera swap can give up lifecycle custody
before it installs the change. The verdict is decided before the retirement
edge, not when an untargeted `stop` first records its cause while waiting for
custody. If that Stop instead quarantines the current owner at its deadline,
the quarantine section decides any still-open verdict. A completed verdict
stands even if the Stop lands before the Apply reply.

| phase | ms | bounded by | dominates |
|-------|---:|------------|-----------|
| `teardown` | 5 000 | explicit timeout on the ordered unwind | previously UNBOUNDED |
| `build` | 8 000 | one absolute deadline for a graph with verified local audio | GOP, encoder child, video frame and audio waits share the budget |
| `connect` | 8 000 | `SRTO_CONNTIMEO` per transport role | SRTLA feed connect = 6 000 ms |
| `play` | 6 000 | the PLAYING state wait in the start path | 5 000 ms |
| `gate` | 3 000 | the outcome-gate window | `DEFAULT_STALL_MS` = 3 000 ms |
| **one start** | **25 000** | build + connect + play + gate | |
| **one attempt** | **30 000** | one teardown + one start | |
| **total budget** | **65 000** | **3** teardowns + **2** starts | |

The budget is `3 × teardown + 2 × start`, not the intuitive `attempt × 2`.
A transaction runs at most two start attempts (the replacement and the single
rollback) but **three** teardowns: the live session, the failed replacement, and
the failed rollback session. That third unwind is not optional — a rollback
session that reached PLAYING but failed the gate is still committed, and dropping
it without the ordered unwind would leave its control threads running and its
pipeline out of NULL, so the capture device would never be released.

The guarded build checks its deadline at the probe owners, not by cancelling
the graph build. A video or audio probe still releasing after expiry stays
owned by retirement. The `connect` and `play` phases keep their own underlying
waits; the engine logs the transaction budget at boot. This is not a wall-clock
guarantee for the transaction or for a Stop that overlaps it.

A **teardown**-deadline overrun is special: it is a terminal supervisor escalation
published as `phase:"rollback_failed"` with the distinct `reason:"teardown_timeout"`.
The engine could not prove the old session released its devices, so it refuses to
build a replacement (which would race the first for the same capture hardware) and
goes Idle instead.

A change whose own work after `applying` unwinds before its outcome is decided
ends `rollback_failed` with reason `internal_error`, in its reply and in its one
`config-change` terminal, and the stream ends.

---

## Events (server → client notifications, after `subscribe-events`)

All events are `{ jsonrpc, method:"event", params:{ type, seq, … } }`.

| `type` | Trigger | Key fields |
|--------|---------|-----------|
| `status` | stream state change + heartbeat; opt-in lifecycle snapshot; egress-spool buffering transition / disk-usage warning; resolved encode | `state`, `streaming`, `snapshot?`, `attempt_id?`, `active_input?`, `active_profile?`, `buffering?`, `spooled_bytes?`, `data_headroom_bytes?`, `disk_warning?`, `active_encode?`, `preview_encoder_realized?`, `session_seq?`, `audio_launch?`, `audio_device?`, `audio_silenced?` |
| `switch` | active input changed (manual or failover) | `active_input`, `mode`, `reason`, `media_class?` |
| `device` | `GstDeviceMonitor` hotplug | `change: "added"\|"removed"`, `device` |
| `bitrate` | Encoder target and configured ceiling in kbps. During standby the temporary target does not replace the saved ceiling. | `current_bitrate`, `max_bitrate` |
| `srt-stats` | periodic transport stats | `rtt_ms`, `send_buffer`, `pkt_loss` |
| `error` | runtime error (replaces stderr scraping) | `code` (Tier 2), `reason?`, `source` |
| `preview` | preview session lifecycle | `session_id`, `phase` |
| `audio-level` | always-on audio meter (ADR-0007) | `source?{identity?,owner}`, `channels?`, `rms_db?[]`, `peak_db?[]`, `floor_db?`, `unavailable?`, `reason?`, `inputs?[]`, `input_states?[]` |
| `config-change` | `change-config` transaction phase | `attempt_id`, `phase`, `reason?` |

The additive (0.4.0) `status.active_encode` reports the engine's RESOLVED runtime
encode — the encode actually running (realized graph), not the requested params
(engine = reporter of record). Absent on a legacy emitter or a bare state-only
heartbeat. Additive (0.7.0): while a session is live the engine also emits a
periodic `status` liveness heartbeat every 2 s carrying `active_encode` with
`frames_emitted` (a monotonic egress-buffer counter) and `pipeline_playing`, so a
consumer can detect frame advancement across two consecutive reads (a flat counter
within the freshness window ⇒ the encode has stalled even while the process is
alive).

```ts
export const activeEncodeSchema = z.object({
  codec: z.string(),                      // egress codec actually encoding, e.g. "h264"/"h265"
  resolution: z.string(),                 // "WxH" pixels in effect, e.g. "1920x1080"
  framerate: z.number(),                  // fps in effect, e.g. 29.97
  active_input: z.string().optional(),    // active input id feeding the encode
  switch_targets: z.array(sessionSwitchTargetSchema).optional(),
  decoder: z.string().optional(),         // runtime-selected decode element when transcoding
  input_codec: z.string().optional(),     // incoming pre-decode codec token: "h264"/"h265"/"mjpeg"
  passthrough: z.boolean().optional(),    // additive (0.5.0): true when a same-codec passthrough graph is live (no decode/re-encode)
  route_reason: z.string().optional(),    // additive (0.22.0): session decision, open for future tokens
  gop_probe_outcome: z.string().optional(), // additive (0.5.0): GOP preflight outcome: "eligible"|"ineligible"|"unknown"|"skipped"
  gop_probe_ms: z.number().int().nonnegative().optional(), // additive (0.5.0): GOP preflight duration in ms when a probe ran
  frames_emitted: z.number().int().nonnegative().optional(), // additive (0.7.0): monotonic egress-buffer counter; advances across status heartbeats while frames flow
  pipeline_playing: z.boolean().optional(), // additive (0.7.0): pipeline is in GStreamer PLAYING (false during an in-process reconnect)
});
// ...carried on statusEventSchema as: active_encode: activeEncodeSchema.optional()

export const previewEncoderRealizedSchema = z.object({   // additive: the PREVIEW branch's realized encoder
  selected_element: z.string().optional(),  // element the platform's HAL descriptor publishes; absent ⇒ this board publishes none
  realized_element: z.string(),             // element actually built into the preview branch, e.g. "x264enc"/"mpph264enc"
  mode: z.enum(["software", "hardware"]),   // the encoder family actually realized — never the request
  fallback_reason: z.discriminatedUnion("code", [        // absent is the normal case; no {code:"none"} sentinel
    z.object({ code: z.literal("factory-missing") }),
    z.object({ code: z.literal("property-failure"), property: z.string() }),
  ]).optional(),
});
// ...carried on statusEventSchema as: preview_encoder_realized: previewEncoderRealizedSchema.optional()

export const runtimeErrorEventSchema = z.object({
  type: z.literal("error"),
  seq: z.number().int().nonnegative(),
  code: processErrorCodeSchema,           // Tier 2, below
  source: z.enum(["srtla", "engine"]),
  reason: z.string().optional(),          // structured replacement for the stderr `<reason>`
  selected: z.boolean().optional(),       // degraded input is the operator's own selection
  capture_cause: z.enum([                 // capture probe classification (0.12.0)
    "negotiation_failed", "no_signal", "device_busy",
  ]).optional(),
});
```

`capture_cause` is additive on the existing `capture_video_error` event. There is
intentionally no new [`ProcessErrorCode`](#tier-2--asynchronous-runtime-error-events):
older bindings validate that enum as closed and would drop the whole event on an
unknown code, while their ordinary `z.object` safely strips this optional field.

The additive `status.preview_encoder_realized` reports what the session's PREVIEW
branch is actually encoding with. It is a SEPARATE realized fact from
`active_encode`, which describes the EGRESS encode — two different graph branches,
independently absent. It is present only while a session has a preview branch
spliced into its graph (the branch exists for the life of the session even while
its valve is closed), so ABSENT means "no preview branch, or a legacy emitter".

Absent is NOT `mode:"software"` and NOT `preview.preview_hw_capability === false`.
Those are three semantically distinct states — unknown, a branch encoding in
software, and a board that publishes no preview encoder at all — and a consumer
that defaults any of them into another either hides a working toggle or offers one
the board cannot honour. `mode` is the ACTIVE mode; the REQUESTED mode is
deliberately NOT an engine fact (it is CeraUI's persisted config), which is why
the two element names are reported instead: `selected_element` is what the
platform's HAL descriptor publishes and `realized_element` is what is in the
graph. The current engine never replaces a refused hardware preview encoder
with software: a refusal leaves the preview branch out, so this field is absent
and the preview client gets `pipeline-failed`. It therefore never emits
`fallback_reason`; it stays in the schema, with its `code`-tagged vocabulary, so
a consumer can still decode an older engine that fell back. There
`property-failure` names the refused property. A board with no capability never
offered the toggle, so it reports no `selected_element` and no `fallback_reason`.
On RK3588, the hardware status can also accompany a saved `"software"` request;
if the hardware encoder is unavailable, there is no realized preview to report.

`active_encode.input_codec` (additive-in-0.4.0) is the incoming, PRE-DECODE media
codec token of the source feeding the encode — a clean `"h264"`/`"h265"`/`"mjpeg"`
value, distinct from `decoder` (the runtime GStreamer decode *element* name, e.g.
`avdec_h264`); the two coexist. Population rules:

- **Compressed capture** (uvc_h264 / uvc_h265 / mjpeg): from the static input-kind
  mapping, seeded at session build.
- **Network leg** (RTMP / SRT): from the demuxed / pre-decode caps at pad-link time.
  RTMP `flvdemux` exposes the ENCODED video pad directly, so its caps are read at
  `pad-added`. The SRT leg is `srtsrc → decodebin`, whose `pad-added` exposes only
  DECODED (raw) pads — so the encoded type is captured PRE-DECODE via decodebin's
  `autoplug-continue` signal (the first `video/x-h264`/`video/x-h265` caps), never
  the raw pad. Because the caps resolve only after the publisher connects — possibly
  after the initial streaming status — the engine holds `input_codec` as
  session-level state and publishes exactly ONE fresh streaming status the first
  time the caps resolve (event-driven self-repair, not a periodic tick).
- **Raw capture** (HDMI / Camlink) and **caps-not-yet-known**: absent (never
  fabricated).

The additive (ADR-0007, Todo 21) `audio-level` topic is the always-on audio meter
— independent of the preview-scoped `audio-level` WebSocket frame. It carries either
a real per-channel level from the current owner, or an `unavailable` marker (never a
fabricated silence level):

```ts
export const audioLevelEventSchema = z.object({
  type: z.literal("audio-level"),
  seq: z.number().int().nonnegative(),
  source: z.object({
    identity: z.string().optional(),        // reboot-stable device id (Todo 20 stable_id)
    owner: z.enum(["sidecar", "streaming"]),// idle sidecar vs streaming audio leg
  }).optional(),
  channels: z.number().int().nonnegative().optional(),
  rms_db: z.array(z.number()).optional(),   // dBFS, <= 0; silence is the floor sentinel
  peak_db: z.array(z.number()).optional(),
  floor_db: z.number().optional(),          // -1e6 sentinel (JSON has no -Infinity)
  unavailable: z.literal(true).optional(),  // set only on an unavailable event
  reason: z.enum(["device_busy", "no_device", "mode_none", "handoff"]).optional(),
  inputs: z.array(audioInputLevelSchema).optional(), // additive (0.23.0); omitted when empty
  input_states: z.array(audioInputMeterStateSchema).optional(), // additive (0.27.0); omitted when empty
});
```

The additive (Todo 9) `config-change` topic reports one `change-config`
transaction. Exactly one `applying` is published at entry, then exactly ONE
terminal phase for the same `attempt_id` — which the RPC result also echoes, so a
caller that missed an event can still correlate. A Stop that cuts in after
`applying` publishes the `rollback_failed`/`stopped` terminal when it is
accepted (see the transaction bound above). An `applied` or `reverted` terminal is published only
after the outcome gate resolved, so `applied` means "PLAYING and frames
actually advancing", never merely "PLAYING":

```ts
export const configChangeEventSchema = z.object({
  type: z.literal("config-change"),
  seq: z.number().int().nonnegative(),
  attempt_id: z.string(),                 // same id the change-config result carries
  phase: configChangePhaseSchema,
  reason: z.string().optional(),          // absent on applying/applied; "teardown_timeout"
});                                       // marks the terminal supervisor escalation,
                                          // "stopped" a Stop that cut in, "internal_error"
                                          // a change whose own work unwound
```

A level event carries `source`/`channels`/`rms_db`/`peak_db`/`floor_db` and omits
`unavailable`; an `unavailable` event carries `unavailable: true` + `reason` and
omits the level fields. The lease ownership FSM behind the topic — the acknowledged
sidecar↔streaming handoff, the generation fence, the bounded timeouts, and the
`audio.mode` matrix — is specified in ADR-0007. The meter is throttled to ≤10 Hz.
On subscribe, the server hydrates a late subscriber with one snapshot (the last
known level, or an `unavailable` event when no owner is live). The engine reads
it without waiting for the meter, so a busy meter sends none then; ADR-0007 §8
says when a snapshot is skipped and when the state follows.

---

## Error codes

### Tier 1 — synchronous RPC errors (`error` response)

Numeric JSON-RPC `code` + stable string `data.code`.

| `data.code` | numeric | meaning |
|-------------|--------:|---------|
| `cerastream.protocol.unsupported_version` | -32000 | `hello` major not supported |
| `cerastream.params.invalid` | -32602 | params failed schema validation |
| `cerastream.state.not_streaming` | -32001 | command needs an active stream |
| `cerastream.state.already_streaming` | -32002 | `start` while already streaming |
| `cerastream.state.not_owner` | -32007 | no matching Start attempt at its decision point |
| `cerastream.state.start_cancelled` | -32008 | matching Cancel aborted an admitted Start |
| `cerastream.state.attempt_capacity` | -32009 | no pending Start reservations are free |
| `cerastream.state.stop_retiring` | -32010 | ordinary Stop is waiting for its committed scoped stream to release |
| `cerastream.state.change_receipt_capacity` | -32011 | no change receipt slot is free; `data.reason` is `change-receipt-capacity` |
| `cerastream.device.not_found` | -32003 | `switch-input` unknown `input_id`; `change-config` while the main camera of a picture in picture is out or the network camera on air sends nothing |
| `cerastream.audio.device_not_found` | -32006 | `switch-audio` unknown `audio_input_id` |
| `cerastream.bitrate.out_of_range` | -32004 | bitrate outside `[min,max]` |
| `cerastream.preview.unsupported_tier` | -32005 | preview tier not available |
| `cerastream.internal` | -32603 | engine-internal failure |

These codes are the `rpcErrorCodeSchema` enum; new members are additive only
(`audio.device_not_found` was added with `switch-audio`, schema MINOR bump).

#### Protocol-tier codes (reserved range, NOT in the application enum)

Framing/handshake faults reuse the JSON-RPC **reserved** numeric range with a
descriptive `error.data.code` string. They are *not* members of `rpcErrorCodeSchema`
(the envelope's `error.data.code` is any `z.string()`), so they validate against
`rpcErrorSchema` without touching the frozen application enum or the contract-count
guard. Adding one never bumps the protocol major.

| `data.code` | numeric | meaning |
|-------------|--------:|---------|
| `cerastream.protocol.parse_error` | -32700 | within-cap non-JSON line; **connection survives** (ADR-0002 §1) |
| `cerastream.protocol.handshake_required` | -32600 | a non-`hello` first call before the handshake |
| `cerastream.protocol.method_not_found` | -32601 | unknown method |

### Tier 2 — asynchronous runtime `error` events

Maps **1:1** onto CeraUI's `PROCESS_ERROR_CODES` (the *TRANSITIONAL* stderr table)
so Task 32 is a table swap: a typed wire `code` → the existing `{ code, message }`
row. The engine emits facts; the `suppressIfSrtlaNotified` dedupe stays a client
policy.

```ts
export const processErrorCodeSchema = z.enum([
  "srtla_initial_connect_failed",
  "srtla_no_connections",
  "capture_audio_error",
  "capture_video_error",
  "pipeline_stall",
  "srt_connect_failed",
  "srt_connection_lost",
]);
```

| Tier 2 `code` | source | replaces stderr pattern | CeraUI message (today) |
|---------------|--------|-------------------------|------------------------|
| `srtla_initial_connect_failed` | srtla | `/Failed to establish any initial connections/` | "Failed to connect to the SRTLA server. Retrying..." |
| `srtla_no_connections` | srtla | `/no available connections/` | "All SRTLA connections failed. Trying to reconnect..." |
| `capture_audio_error` | engine | `/gstreamer error from alsasrc0/` | "Capture card error (audio). Trying to restart..." |
| `capture_video_error` | engine | `/gstreamer error from v4l2src0/` | "Capture card error (video). Trying to restart..." |
| `pipeline_stall` | engine | `/Pipeline stall detected/` | "The input source has stalled. Trying to restart..." |
| `srt_connect_failed` | engine | `/Failed to establish an SRT connection/` | "Failed to connect to the SRT server[ (reason)]. Retrying..." |
| `srt_connection_lost` | engine | `/The SRT connection.+, exiting/` | "The SRT connection failed. Trying to reconnect..." |

---

## Binary preview record format (`/run/cerastream/preview.sock`)

Historical proposal only. The following format is not served by the engine.

NOT JSON-RPC. The connection opens with a single newline-delimited attach line
`{ "session_id": "…" }\n`, after which the server streams length-prefixed binary
records (big-endian):

```
┌────────────┬───────────┬──────────────────┬──────────────┐
│ u32 length │ u8 type   │ u64 pts_us       │ payload      │
│ (of block) │ 0=desc    │ presentation ts  │ codec bytes  │
│            │ 1=key     │ (microseconds)   │              │
│            │ 2=delta   │                  │              │
└────────────┴───────────┴──────────────────┴──────────────┘
```

`length` covers `type + pts_us + payload`. The **first** record of a session is
`type=0` (the WebCodecs `VideoDecoder` `description`); subsequent records are key
(`1`) / delta (`2`) access units. CeraUI relays each record's payload to the
browser as a binary WebSocket frame (ADR-0002 §5). Exact codec-payload bytes are
pinned by the bindings impl (Task 31).

---

## v1 method ↔ legacy mapping

| v1 method | Legacy mechanism it replaces / adds |
|-----------|--------------------------------------|
| `start` | process spawn + argv |
| `stop` | pipeline stop (process SIGTERM stays systemd-owned) |
| `reload-config` | `SIGHUP` config reload |
| `set-bitrate` | config rewrite + `SIGHUP` |
| `switch-input` | new (multi-input) |
| `switch-audio` | new (additive; multi audio source) |
| `list-devices` | new (`GstDeviceMonitor`) |
| `subscribe-events` | stderr regex scraping → typed events |
| `preview-session` | new (local preview, Decision 12) |
| `get-capabilities` | new (replaces CeraUI per-board capability tables) |
| `change-config` | new (additive; transactional live reconfigure — previously a client-driven stop+start with no rollback) |
| `hdmirx.setEdidProfile` | new (additive; transactional HDMI-RX EDID profile switch — previously not addressable at all) |

---

## Schema version history

### 0.27.0. Idle input meters, meter states and mix source follow

```ts
export const meterTargetSchema = z.object({
  input_id: z.string(),
  device: z.string(),                     // capture device id
  backend: audioBackendSchema.optional(), // overrides the configured capture backend
});
export const setMeterTargetsParamsSchema = z.object({ targets: z.array(meterTargetSchema) });
export const setMeterTargetsResultSchema = z.object({ targets: z.array(meterTargetSchema) });
export const getAudioMixParamsSchema = z.object({});
export const getAudioMixResultSchema = z.object({
  session_seq: z.number().int().nonnegative(),
  inputs: z.array(audioMixStateSchema),
});
export const audioInputMeterStateSchema = z.object({ input_id: z.string(), state: z.string() });
export const sessionAudioSchema = z.object({
  session_seq: z.number().int().nonnegative().optional(),
  audio_launch: z.string().optional(),
  audio_device: z.string().optional(),
  audio_silenced: z.boolean().optional(),
});
```

`set-meter-targets` and `audio-level.input_states` are implemented, and the
engine advertises `audio-idle-input-meters` (ADR-0007 §14) independently of
the mix factories. Mix source follow is implemented and advertised together
with `audio-mix` only when both `audiomixer` and `volume` are available. Every
new field on an existing payload is optional, so a 0.26.0 reader strips the
new keys and keeps the event or reply.

- `set-meter-targets` replaces the idle meter target list. Each target reports
  under its own `input_id`. `reload-config.audio.meter_device` keeps working, and
  an empty list clears the targets so that single preference applies again. The
  dispatcher refuses more than `AUDIO_MIX_MAX_INPUTS` targets
  (`meter-targets-too-many`) and two targets sharing an `input_id`
  (`meter-targets-duplicate-input`) with `cerastream.params.invalid`. A target
  without `input_id` or `device` fails decoding with the same code. Gate on
  `audio-idle-input-meters` in the running engine's features (and the `hello`
  schema version), not on the error code: an engine older than schema 0.27.0 has
  no such method and answers `cerastream.protocol.method_not_found`; one at
  schema 0.27.0 or later without the token answers `cerastream.internal` (not
  supported). Replies and events on one connection are ordered: a level received
  before the reply was published before the change, and once a changed list is
  acknowledged no level published before the change follows the reply. The order
  is of publication, not of sampling: a capture that stays open may publish a
  slightly older sample after the change, under an id that names its device. On
  another connection a level or hydration snapshot already picked for delivery
  when the change applied may still arrive. Withheld levels leave a gap in the
  topic's `seq`; re-sending the same list withholds none.
- Requests that wait for a busy meter (`set-meter-targets`, `reload-config`
  with `audio.meter_device`, or a `start`, `stop` or `change-config` at its
  meter step) do not park an IPC worker. The meter step runs before the reply,
  and unrelated requests that do not need the meter remain serviceable.
  A `change-config` holds the lifecycle lock while queued for the meter,
  so a later `start` or untargeted `stop` can wait behind it even on another
  connection. The meter queue wait has no deadline of its own; each native
  sidecar close or reopen ahead of it has a 1.5 s bound.
- `audio-level.input_states` lists every meter target with a `state`:
  `level`, `quiet`, `muted`, `no_signal`, `absent`, `busy`, `unsupported` or
  `stale` (`METER_INPUT_STATES`). `inputs` keeps its exact shape and lists only
  targets with a reading. `no_signal` exists only here: `reason` stays
  `device_busy`, `no_device`, `mode_none` or `handoff`, because earlier
  bindings reject any other reason. The bindings accept unknown future states;
  `isKnownMeterInputState` tells them apart.
- `switch-audio.input_id` re-binds a running mix leg (see `switch-audio`).
  `AudioMixState` gains `bound_device` and the leg's running `tracks`, after any
  session-only drop or remap.
- Start inputs `{ input_id: "silent-source", silent: true }` (a silence leg with
  no device lookup, like `embedded`) and `{ input_id: "source", device }` (the
  Source leg capturing `device` or `embedded`; its id stays `source`). Reserved
  ids are exported as `AUDIO_SILENCE_INPUT_ID`, `AUDIO_SOURCE_INPUT_ID` and
  `AUDIO_SILENT_SOURCE_INPUT_ID`. `silent: true` with a `device` is refused with
  `audio-mix-silent-with-device` (`cerastream.params.invalid`). Each device opens
  once per session: legs on one device share its capture, and on a track they both
  feed only the leg whose `input_id` is that device (else the first) feeds it.
- `get-audio-mix` returns the running mix session's `session_seq` and applied
  inputs. Gate on `audio-mix-source-follow` in the running engine's features (and
  the `hello` schema version), not on the error code: an engine older than schema
  0.27.0 has no such method and answers `cerastream.protocol.method_not_found`;
  one at schema 0.27.0 or later without the token answers `cerastream.internal`
  (not supported), never `audio-mix-inactive`; one that advertises it answers
  `audio-mix-inactive` (`cerastream.params.invalid`) when no mix runs.
- The `start` result and the `status` event carry `session_seq` (increments on
  every start) and `audio_launch`: `none`, `silence` (only the silence track),
  `single` or `mix` (`AUDIO_LAUNCHES`). For `single`, `audio_device` is the leg
  fixed at Start (a device id or `embedded`, never `silence`) and
  `audio_silenced` is true while the silence leg is selected, and, for a network
  input's `embedded` sound, while the input has no playable sound although it
  announced some (its track ended, or cannot be decoded). An input that never
  announced sound leaves it false. Absent is unknown.
- `AUDIO_IDLE_INPUT_METERS_FEATURE = "audio-idle-input-meters"` and
  `AUDIO_MIX_SOURCE_FOLLOW_FEATURE = "audio-mix-source-follow"` (which also
  covers the Start legs and `get-audio-mix`) are negotiation constants. Gate on
  the running engine's `features`.

### Ordinary Stop retirement (additive, unreleased)

Schema `0.28.0` adds this contract without changing the protocol major.

Ordinary `stop` remains device-wide. It returns the existing `{state:"idle"}`
result on confirmed release. If the retained release of a committed scoped
stream is still in progress after the existing teardown wait, Stop instead
answers `-32010` with
`error.data: {code:"cerastream.state.stop_retiring", attempt_id}`. This is
retriable, not success or a teardown failure. Replacement Start stays fenced.
If a config change or internal transition already ended in Idle while its
committed owner was still retiring, that transaction's result and status stay
unchanged. An explicit Stop polls the same owner without another wait or
teardown, and if the owner is still retiring, publishes scoped Stopping before
reporting pending. A repeat Stop polls the same release without a new edge.
Quarantine still returns `cerastream.internal`;
legacy unscoped Stop and `cancel-start` keep their existing results and errors.

Once Stop has reported pending, exactly one terminal `status` edge carries an
optional `stop_settlement: {attempt_id, outcome}`. `outcome: "released"` is
published with Idle after the fence clears. `outcome: "quarantined"` is published
with Stopping while the fence remains. Stopping without this matching receipt
does not prove quarantine. Idle still omits the top-level `attempt_id`.

The existing `status-snapshot` opt-in includes the terminal receipt while it is
current. Ordinary heartbeats do not carry or erase it; a later lifecycle owner
replaces it, and an engine restart does not retain it. Lifecycle serialization
records pending before the terminal edge can be published. Across sockets that
edge can be delivered before the RPC response, so correlate by attempt and the
subscriber's socket epoch and status sequence. Neither the protocol major nor
subscription modes change.

#### Process identity (0.29.0)

`hello` adds optional `instance_id`, a UUID v4 fixed for the engine process.
Compare it across physical connections to distinguish a reconnect from an
engine restart. It says nothing about whether the device is idle or released.
Older Hello replies omit it; the protocol remains `cerastream-ipc/1`.

#### Previous stream history (0.30.0)

`hello.previous_stream`, when present, is a best-effort record from a prior
engine process: `{instance_id, stream_id, cause, end?: {outcome, live_ms}}`.
Both IDs are UUIDv4. `cause` and `outcome` use the same enums as `last_end`;
a quarantined end remains quarantined. `live_ms` is the unsigned duration from
commit to end (zero if uncommitted). Without `end` the engine recorded a cause
but no terminal outcome. Compare **both** IDs to the tracked stream; this is
not current lifecycle, vacancy or restoration evidence. No capability token
is needed. Older clients ignore the field; malformed history does not invalidate
`hello`.

The packaged service keeps `last-stream.json` in `/var/lib/cerastream`
(`StateDirectory=cerastream`). A single detached writer atomically replaces the
record from ordered authority publications; shutdown gives it up to 500 ms to
drain without joining it. Shutdown-only retirement does not overwrite history.
The detached startup reader accepts a regular file of at most 4 KiB. Before
constructing the IPC server, startup uses only what remains of the reader's
250 ms budget. The server returns the same result to every connection; `hello`
never waits for a read. Absence means no usable evidence, not a successful Stop.
There is no guarantee for power loss or for a process killed before the rename.

`/run/cerastream.pipewire-restart` exists between two engines: an idle engine that exits
to be started again after PipeWire was lost writes the milliseconds since boot to it and,
after a space, how many such restarts there were in a row. The next start removes it and
counts it if it is at most two minutes old. A request that comes in between is not
answered: its connection closes, as for an engine that is not running.

#### Lifecycle authority (0.30.0)

Gate on the `get-capabilities.features` token `lifecycle-authority`. It is
additive within `cerastream-ipc/1`. A client that sends none of the new
parameters gets today's replies and frames (lifecycle edges gain the optional
fields below, which strict readers strip) and no extra frame. The unreleased
0.29.0 `stop-settlement` query is removed; `status.stop_settlement` is unchanged.

Every lifecycle `status` edge and every snapshot carries four engine facts:

| Field | Meaning |
| --- | --- |
| `stream_id` | The identity the frame describes: the current owner, else the legacy identity, else the retained owner. |
| `vacant` | `true` only when nothing owns the program: Idle, no session, no retained slot (including an idle audio reload), no Start owner or legacy identity, and no config change in flight. |
| `stop_cause` | The cause recorded for the current stream: `operator`, `reconfigure`, `client` or `engine`. The first recorded cause wins, and it is fixed when the end is recorded. |
| `last_end` | `{stream_id, outcome, cause, live_ms}` for the latest end; `outcome` is `released` or `quarantined`, `live_ms` counts from commit (`0` if it never went live). It stays until the next identity is created. |

Every Start creates an identity: a scoped Start uses its prepared attempt ID, a
legacy `start` gets an engine UUID, seen as `stream_id` (its reply is unchanged).
A `change-config` rebuild keeps it. An end nobody asked for records `engine`; an
untargeted `stop` records `client` on the stream it ends, including one that
started while that Stop waited. A terminal rebuild or transition keeps the
identity until its audio restore has settled.

`subscribe-events` accepts `authority: true`, valid only with `snapshot: true`
on a subscription that includes `status`. That subscriber gets the snapshot,
then only lifecycle `status` frames, including frames whose only change is one
of the four facts (other subscribers never receive those, and their status
`seq` numbering is unchanged). It numbers its status frames in their own
strictly increasing order, starting above its snapshot's watermark; do not
compare them with another mode's. Its other topics are unchanged. After it lags
behind the event ring, the server writes it a fresh snapshot and skips older
status frames. If the lag cost it an `error` or `config-change` frame it
subscribed to, the server then closes the connection. The close can follow the
fresh snapshot and any frames from before the lag still waiting in the ring:
when the lost frame was the last of its topic, the loss shows only once those
have been read. The close arrives as end of file, with no error; see
**Closing** below for what is still sent first. While an attempt-scoped Start
is pending, the connection closes at once and, like any close, cancels that
Start if it has not committed. Reconnect, subscribe once in authority mode and
reconcile from the new snapshot; re-query anything a config change would have
told you, and treat a call whose reply never arrived as having an unknown
outcome. Only a frame that was really lost closes the connection: one still
waiting in the ring when the lag is seen is delivered as usual.

Use one authority subscription per socket. A later `subscribe-events` on that
socket that passes the parameter checks closes the connection without a reply
if an `error` or `config-change` frame published since it subscribed is still
unread. A request the server refuses, for example one that would change the
status mode, gets its error and leaves the subscription as it was.

Other subscriptions read today's ring, which never holds an authority-only
frame; their delivery under lag is unchanged: they resume with the next frame
in the ring, and frames lost to the lag are not replayed. A socket's first
status subscription fixes both `snapshot` and `authority`; changing either
needs a new connection.

Every authority `status` edge and snapshot includes the optional boolean
`capture_transition_active` on supporting engines. It is `true` only for the
frame's `stream_id`, from the internal recovery claim (before ordinary
transition telemetry) through graph replacement and its outcome gate,
including a safe-harbor attempt. The authority view publishes the clear when
recovery releases its lifecycle lock or that identity ends. A terminal Idle
edge still reports `true` if recovery owns the lock and the same stream remains
retained. An operator Apply is not a capture transition. The state and its
watermark share the lifecycle ordering lock.
The field is absent on ordinary status and on older producers. In authority
mode, use it with the owner and `seq` on the observer; never join ordinary
`active_encode.capture.transition` to an authority frame to decide whether to
release a parked Stop. Absence is unknown, not a clearance.

On initial subscribe, same-mode resubscribe and lag resync, an authority
snapshot may carry `active_encode` for the live `stream_id` in that frame.
The engine serves the snapshot without taking its state lock. The stream
identity and the settled encode configuration (codec, resolution, framerate,
decoder, passthrough, route, GOP) are exact as of the snapshot's sequence cut:
a change that would make them stale withdraws the encode instead.
`frames_emitted`, `input_codec` and `pipeline_playing` are read when the
snapshot is served. The other encode fields (`active_input`, `switch_targets`,
`capture`, the encoder counters, `skip_to_live`) are last-sampled telemetry, as
of the engine's most recent liveness sample, with no wall-clock bound, and an
authority subscriber is not sent the update. Do not read them as the current
source or as readiness. An explicit refresh can have the same `seq` but newer
encode readings. A snapshot omits encode if no current graph has settled,
including throughout Apply (and its rollback) or an internal recovery. A
rebuild's interim Streaming edge also omits encode on the authority socket.
Ordinary snapshots and ordinary telemetry are unchanged.

To reconcile a saved Apply, use only the encode on a fresh authority snapshot
for the exact pair of `hello.instance_id` and snapshot `stream_id`. Missing
encode is no evidence of the outcome; do not substitute earlier status or
ordinary telemetry. A snapshot does not change Stop's ordering or targeting.

`stop` accepts `attempt_id` and `cause`. Without `attempt_id` it is today's
device-wide Stop. With one, the engine matches the identity before any effect
and replies `{state, attempt_id, outcome}`:

| `outcome` | Meaning |
| --- | --- |
| `not_started` | A prepared ID that never started; its reservation is removed. |
| `released` | The identity ended and its resources were released. |
| `retiring` | Its retained release is outstanding, or a Stop for it is already in progress. |
| `quarantined` | Release failed or could not be verified. The current engine will not admit another Start; the streaming service must restart. |
| `not_target` | Nothing matches; nothing changed. |

A repeated Stop for the same identity keeps the first recorded cause. An
operator repeat after a client Stop still cuts in like an operator Stop: it
closes session media admission and cuts into capture recovery. While its stream
is still held a repeat can return its current outcome without repeating
teardown, once it can match the owner.

A matching `quarantined` is terminal for that engine instance, whether it
arrives in the targeted reply, `last_end`, or a correlated `stop_settlement`.
New media sends are closed before publication. This is not proof that a send
already admitted has returned or that the graph released. If the Stop deadline
expires before teardown can take ownership, a working publication path fences
the still-held graph and publishes `quarantined`, not release. Stop may get no
acknowledgement or stay `retiring` if that path stalls. See
[known Stop and shutdown limits](../notes/session-retirement.md#known-stop-and-shutdown-limits).
A retry or camera replug does not clear the fence. After the service restarts, use a fresh
negotiated authority snapshot from the replacement instance and require
`vacant: true` before offering Start (and finish any client-owned cleanup).
A changed `hello.instance_id` alone is not readiness, and `previous_stream`
is history, not evidence of current occupancy or success of the old Stop.
An untargeted Stop may instead return `cerastream.internal`; that generic
error is not by itself proof of quarantine.

`reload-config` accepts `live_only: true` with a required `stream_id`. A flagged
request never installs an idle reload and never waits for the lifecycle lock.
It answers `live`:

| `live` | Meaning |
| --- | --- |
| `applied` | The live session belongs to `stream_id`; every field was validated, then all were applied, the next-stream audio backend included. A signed `delay_ms_signed` wins over `delay_ms`. `srt` and `bitrate.balancer` are not live-reloadable: they are not applied and `applied` leaves them out. On a passthrough graph the bitrate bounds are not applied either: `applied` leaves them out and the reply keeps `bitrate_control: "source-fixed"` with `reason: "passthrough"` (an unflagged reply still echoes them). |
| `next_only` | No live session, but `stream_id` still owns the engine (Start, rebuild or retained slot) and the request carried `audio.backend`; only that preference was saved. |
| `not_live` | Anything else; nothing was written. |

An unflagged `reload-config` that waits to save an audio backend may keep
that preference if its original stream ends, but leaves bitrate, unsigned
audio delay and failover policy off the reply and does not apply them to a
replacement stream. A Stop or failed Start that restores the saved audio
backend rechecks the preference after each restore, so a `next_only` write
during the restore is restored too.

**Reply order.** Replies go out in the order their requests were read, and a
line already going out is not cut short except when the connection closes (see
**Closing**). Once the server parses a `stop`, it starts no new event or resync
line on that connection until the Stop's reply has started. A subscribe that
includes `audio-level` is answered with its reply, its snapshot if requested,
then, if the engine has one, a hydration reading. The server asks the engine for
that reading only once the lines before it are written; until the reading is
ready it reads no further request and starts no event line, so a `stop` sent
meanwhile is read after it.

**Reading pauses at 1 MiB.** The server stops reading requests from a connection
while 1 MiB or more of replies are waiting for that client. The line going out is
not counted, and the replies to the last request read before the pause (for a
subscribe, its reply and snapshot) may take the waiting replies past 1 MiB.
Nothing is dropped; reading resumes as the client reads. A `stop` sent after
that point is read only once the client has read some of its replies, so a
client that pipelines many requests must read replies while it sends.

**Closing.** When the server decides to close a connection (it saw the client
close its write side, a lag close, a resubscribe close), it stops reading, starts
no new event line, and keeps sending the line in progress and the replies it
owes until a deadline 5 seconds after that decision. The deadline is not a hard
cutoff: while the client keeps reading or a running request finishes, the server
keeps sending, and it closes at the deadline only when nothing more is ready,
even if a reply is still owed. The last line can then be cut short, so discard
an unterminated final line. The end of file can also trail the deadline while
the engine runs its connection cleanup. The deadline does not start when the
client closes its side: while a request is running the server reads nothing, so
it sees the close only once that request's reply is queued. A request still
running when the connection closes gets no reply. It still runs to its own
outcome if it is a `stop`, or a `start`, `start-verified`, `cancel-start` or
`change-config` sent after the handshake: each runs in its own task, and each
one sent after the handshake holds a lifecycle permit. The server closes at once, without sending what it owes, while an
attempt-scoped Start is pending (so its connection-scoped cleanup runs), when
writing to the client fails, on a read or framing error (for example an input
line over 1 MiB), and when a client pipelines too much input during a scoped
Start.

**Stall close.** While a Stop's reply is owed and an output line is pending, a
connection on which the server makes no write progress for the stall limit (the
engine's teardown budget, at least 1 s; 5 s as shipped) is closed. The Stop still runs to its
own outcome. This is not a timeout on client inactivity: a client owed only
other replies or events is never closed for reading slowly. A lost Stop reply
is not confirmation either way: after reconnecting, read the outcome from a
fresh snapshot or status.

#### Change receipts (0.30.0)

Gate on the `get-capabilities.features` token `change-receipt` from the same
engine instance that answered `hello`. It is additive within
`cerastream-ipc/1`: a `change-config` without `receipt` gets today's replies
and events and keeps nothing.

**Keeping a receipt.** Send `change-config` with `receipt: true`, `stream_id`
and a fresh `attempt_id`. The receipt key is `{instance_id, stream_id,
attempt_id}`, where `instance_id` is that engine's `hello.instance_id`. The
engine writes the change's terminal into its receipt in the section that
decides it: the install of `applied` or `reverted`, a decided
`rollback_failed`, or a Stop that wins the change (`rollback_failed` with
reason `stopped`). The receipt carries the same phase
and reason as the reply and the one terminal event, and is never rewritten. It
does not depend on the change's connection, its claim, its stream's Stop record,
later streams or any subscriber.

These refusals come before the change starts and publish no event; the
ordinary not-streaming and busy refusals keep their order and come first:

| Request | Error |
| --- | --- |
| `receipt` without `stream_id` or `attempt_id` | `cerastream.params.invalid`, message prefix `change-receipt-key-required` |
| A receipt is already kept under the key | `cerastream.params.invalid`, prefix `change-receipt-duplicate`. Nothing ran; read the kept receipt instead. |
| 32 receipts are kept, pending ones included | `cerastream.state.change_receipt_capacity` (-32011) with `data.reason` `change-receipt-capacity`. Acknowledge settled receipts, then retry. |

A full table never drops an unacknowledged receipt, and never refuses a change
that keeps none. Engines with receipt support before schema `0.31.0` use
`cerastream.state.attempt_capacity` (-32009) with the same `data.reason` for
this refusal.

**`get-change-receipt`** takes exactly the key and answers by `status`:

| `status` | Meaning |
| --- | --- |
| `settled` | The verdict: `phase` (`applied`, `reverted` or `rollback_failed`) and optional `reason`. Only `applied` installed the candidate. |
| `pending` | Admitted and not yet decided. |
| `not_found` | No receipt under this key: never kept, refused before `applying` without a verdict, or already acknowledged. |
| `instance_mismatch` | The key names another engine process. |

Only `settled` is a verdict. `pending`, `not_found`, `instance_mismatch`, an
RPC error or a lost reply leave the outcome unknown, never "not installed".
The lookup takes one short engine lock in any state, Idle or a later stream
included, and waits for no change, Stop or lifecycle work.

**`ack-change-receipt`** takes the same key and answers `{retired}`, `true` when
it retired a settled receipt. It is cleanup only and idempotent: a repeat, a
pending receipt, an unknown key or another instance retires nothing. A Stop
never waits for it, and a lost acknowledgement costs a slot, not correctness.
Acknowledge only after the outcome is persisted.

A Stop that cuts into a change before `applying` leaves `rollback_failed` with
reason `stopped` in its receipt, although that request was answered
`cerastream.state.not_streaming` and published no event. A change refused before
`applying` for any other reason keeps no receipt.

Receipts live only in the engine process. After an engine restart the
replacement answers `instance_mismatch` for an old key, which is unknown, not a
negative verdict: there is no disk journal and no durability across engine
restarts.

### 0.26.0 — current lifecycle snapshot

`status-snapshot` is runtime support for `subscribe-events.snapshot: true`,
not a guarantee inferred from `hello` or the installed binding version. Each
successful matching subscription (including after reconnect) gets one status
with optional marker `snapshot: true`. It describes the engine's public
lifecycle at the atomic subscription cut, not a transition to announce. An
edge published before the cut is reflected in the snapshot, not replayed;
an edge published after the cut follows it. The ordinary bounded broadcast
ring still applies to lagging peers.

The status is `idle`, `starting`, `streaming`, or `stopping`. Fresh engines
report Idle. The logical scoped attempt follows Starting, Streaming and
Stopping; Idle and unscoped snapshots omit `attempt_id`. A graph replacement
does not report a temporary Idle while the same logical stream is recovering.
The snapshot contains no media telemetry; absent encode, buffering or other
telemetry stays unknown. It is not a reservation or proof of advancing frames;
only `stop_settlement` (or, with `lifecycle-authority`, `last_end`) is a
correlated Stop release or quarantine receipt.
Without support or a received snapshot, missing
status is unknown, not Idle.

The snapshot's status `seq` is the cut's watermark; subsequent live status
sequence numbers exceed it. In this opted-in view live `status` numbering
starts at one so an empty history has watermark zero. Legacy sequence numbers
are unchanged; do not compare status sequences across subscription modes.
Status events from a stale graph or status reports that don't represent a
lifecycle edge cannot supersede that lifecycle on the opted-in stream.
The snapshot and its marker aren't sent to legacy subscriptions.

There is one subscription per physical socket. The first successful
subscription that includes `status` fixes that socket's status mode: omitted
or false is legacy, true opts in. Later requests still replace the topic list.
They can omit the `status` topic without changing the fixed mode. A later
request for `status` in the opposite mode fails with `-32602`
(`cerastream.params.invalid`) and leaves the current subscription untouched.
Use a new socket to change mode.

### 0.25.0 — attempt-scoped Start and Cancel

An engine whose `get-capabilities.features` includes `attempt-scoped-start`
supports these additional messages:

| Message | Params | Result |
| --- | --- | --- |
| `prepare-start` | Omitted | `{attempt_id, expires_in_ms}` |
| `start` | Existing config with optional `attempt_id` | Existing result plus `attempt_id` for a scoped Start |
| `cancel-start` | `{attempt_id}` | `{attempt_id}` |

The engine issues an opaque UUID `attempt_id`. `null` is invalid. A reservation
does not reserve media resources; there are at most 64 pending reservations,
each valid for 30 seconds on the engine's monotonic clock. The returned
`expires_in_ms` is informational. Check capability, prepare, and submit Start
on the same handshaked physical socket. When the engine observes socket
closure before Start commits, it releases that socket's reservations and
cancels its uncommitted Start. A committed graph survives closure. Do not
replay Start after reconnect or resend it without the ID. A separately
handshaked socket can cancel an admitted attempt even if the Start reply was lost.

Wire-invalid Start does not consume the reservation. An unknown, expired,
revoked, already-consumed, or wrong-socket ID is not an admission permit. A
wire-valid Start with a valid reservation consumes it once at the engine's
decision, even if refused. A validation error encountered after confirming
the reservation retains its original code and capture details. A request
without `attempt_id` uses the unchanged Start decoder, including legacy
positional params. Operator Stop remains device-wide. When it targets a scoped
graph, it acknowledges Idle only on confirmed release; see
[ordinary Stop retirement](#ordinary-stop-retirement-additive-unreleased)
for the pending and quarantine responses.

Cancel revokes a pending reservation, marks its initial Starting operation for
cooperative abort, or retires only its matching committed logical stream. It
never falls back to `stop`, never tears down a replacement, and acknowledges
only after the target's resources are released. Timeouts or quarantined
resources do not produce successful cancellation. Success is not a report of
device-wide Idle. The attempt follows its logical stream through internal and
configuration rebuilds, but never across an engine restart.

An outgoing graph's drain EOS does not publish Idle. A candidate rebuild does
not emit Idle while the same logical stream is still attempting recovery.
Scoped Starting, committed Streaming and
Stopping `status` events may carry `attempt_id`; legacy and Idle events omit
it. Correlate it with the current
socket epoch, not the separately numbered `change-config.attempt_id`. A status
event is historical evidence; without the explicit 0.26.0 opt-in, subscribing
does not guarantee an Idle snapshot.

| Additional Tier-1 `error.data.code` | `error.code` | Meaning |
| --- | --- | --- |
| `cerastream.state.not_owner` | -32007 | No matching attempt at the operation's decision point |
| `cerastream.state.start_cancelled` | -32008 | An admitted Start was aborted by matching Cancel |
| `cerastream.state.attempt_capacity` | -32009 | No pending reservation slots are free |

This is additive within `cerastream-ipc/1`. The original v1 method inventory
and event topics stay unchanged. The proposed binding is `2026.11.3`.

### 0.24.0 — capture selection clears

`change-config.input_mode` and `input_id` have three wire states:

| Delta field | Effect |
| --- | --- |
| Omitted | Retain the live value, including on a source switch |
| Concrete value | Replace it, preserving existing selectable-mode validation |
| Explicit null | Clear it; a mode clear delegates to destination defaults |

This is additive input syntax within `cerastream-ipc/1`, using the existing nullable
composition-delta representation. Clear-only deltas are nonempty and use the full
transaction. START's optional selectors and serialized bytes are unchanged.
Null `input_id` removes the capture selection for test/RTMP/SRT destinations;
returning to capture must not resurrect a cleared id or family.

The engine exports and emits
`CAPTURE_SELECTION_CLEAR_FEATURE = "capture-selection-clear"` in
`get-capabilities.features`. A consumer must require the emitted token before
sending either null. An absent feature list or `input-mode` alone is insufficient:
old engines deserialize null as omission and can otherwise report applied while
retaining the old selection. Refuse such a clear transaction before dispatch;
never drop null, guess a family, or implicitly redefine omission.

The existing capture resolver remains authoritative: a default dual-codec UVC
destination follows the output codec, HDMI/Cam Link retain their raw paths, and
an explicit unsupported mode still returns `input-format-unsupported`. Clearing a
mode does not bypass ownership: the transaction resolves the incoming capture kind
and checks the destination's actual libuvc hold before teardown, even when the
held node is absent from the registry. A different unheld camera cannot borrow
another camera's release barrier. The bounded barrier and rollback still execute
through the existing transaction; these tests do not qualify physical hardware.

The executor consumes a successful barrier's fresh node rather than rebuilding
the stale selection. It derives the new input ID through `DiscoveredDevice::new`,
the same owner discovery uses, then passes that ID to the actual start path.
Only after the start/outcome gate succeeds do the new candidate configuration and
accepted explicit operator selection become confirmed, before `applied`. An omitted automatic
operator selection remains omitted while the running projection binds the
identity-matched target. Discovery lists the returned camera later than the barrier
proves it, so the Apply carries its own record of that camera to the fresh node. A
fresh target that neither knows fails through the
existing selected-input refusal instead of opening a camera at the reused node.
A rollback whose proven mode needs a node that the refused graph held through
libuvc waits for it at the same barrier.
Timeout and identity-change outcomes retain the existing failure/rollback reasons.
The pure executor regression replaces only native I/O and exercises the real
transaction, real capture resolver and real acceptance writers.

Known-good proposals also retain the existing USB identity snapshot of their
selected capture device. Confirmation preserves that snapshot rather than
re-deriving identity from a potentially reused node. When the barrier proves a
fresh node, its existing identity equality relocates only a matching confirmed
rollback target; the target's previously proven mode and other settings are
unchanged. An unrelated confirmed camera remains unchanged, even when its path
and USB model match the relocated camera's old record. A successful rollback uses
that confirmed address for runtime and known-good params and updates the accepted
explicit intent before `reverted`. Automatic operator omission stays omitted.

Bindings `2026.11.2` (published 2026-11-16 from tag `bindings-v2026.11.2`) carry
this schema; `2026.11.1` remains immutable with schema `0.23.0`. The implementing
engine's release is separate and not yet published.
Neither installing a binding package nor its schema constant upgrades an engine.

### 0.23.0 — audio inputs, tracks, levels and a free layout rectangle

```ts
export const setAudioMixParamsSchema = z.object({
  inputs: z.array(audioMixUpdateSchema),
});
export const setAudioMixResultSchema = z.object({
  inputs: z.array(audioMixStateSchema),
});
```

Wire types only [PARTIAL]. `audio.inputs?` contains `AudioInputConfig` entries:
`input_id`, `tracks` (track numbers), optional `gain_db` (dB), `mute` and
`delay_ms` (unsigned milliseconds). The reserved `embedded` input names audio
inside the selected network source. Existing signed global `audio.delay_ms`
and select-one audio semantics are unchanged.

The additive `set-audio-mix` method takes `{ inputs: AudioMixUpdate[] }` and
returns `{ inputs: AudioMixState[] }`. Updates contain `input_id` and optional
`gain_db`, `mute`, `delay_ms`; applied state contains all four fields.
`get-capabilities.audio_mix?` carries `max_inputs`, `max_tracks`, `gain_db_min`,
`gain_db_max`, `delay_ms_max`. `audio-level.inputs` contains `input_id`,
`channels`, `rms_db`, `peak_db` per input and is omitted when empty.

`composition.layout` additionally accepts `custom`; optional `composition.rect`
contains `x`, `y`, `width`, `height` as fractions of the output frame from 0 to 1.
The other six layout nicks retain their meaning. Application bounds
are declared in both languages: `AUDIO_MIX_MAX_INPUTS = 4`,
`AUDIO_MIX_MAX_TRACKS = 4`, `AUDIO_GAIN_DB_MIN = -60.0`,
`AUDIO_GAIN_DB_MAX = 12.0`, `COMPOSITION_RECT_MIN = 0.125`.
Mixing remains unsupported. Custom geometry is implemented at start and live.

`AUDIO_MIX_FEATURE = "audio-mix"` and
`COMPOSITION_GEOMETRY_FEATURE = "composition-geometry"` are negotiation constants.
Geometry joins `ENGINE_FEATURES`, but the runtime advertises it only when
composition is available and the geometry trial finds the `custom` layout nick
and sink-pad `xpos`. Audio mix remains reserved and unadvertised; `audio_mix` is not
emitted. A start carrying `audio.inputs` (including an empty array) returns
ParamsInvalid with `audio-mix-unsupported`; `set-audio-mix` returns ParamsInvalid
with `audio-mix-inactive`. Custom layout requires `rect`; presets forbid it.
Rectangle values must be finite and nonnegative, fit within the frame and have
width and height at least 0.125. Failures return ParamsInvalid tokens
`composition-rect-missing`, `composition-rect-unexpected`, and
`composition-rect-range`. Pixels floor to even integers; the primary stays
full-frame. [Geometry application and write order](../notes/composition-geometry.md).
A string `gain_db`, such as `"loud"`,
fails parameter decoding with the same typed `cerastream.params.invalid`
code (`-32602`). No field becomes required on an existing payload.
Package `2026.11.0` carries schema `0.22.0`; schema `0.23.0` first shipped in
published package `2026.11.1`. Consumers need schema `0.23.0` or later.

### 0.22.0 — automatic output codec and session route reason

`get-capabilities.encoder.default_codec?: string` reports the existing default
used when `start.codec` is absent: `h264` on Generic, `h265` on Jetson, N100 and
RK3588. It does not change the offered codec list or rewrite saved settings.

`status.active_encode.route_reason?: string` records why the session chose its
route: `passthrough`, `passthrough-off`, `adaptive-active`, `gop-too-long`,
`gop-unknown`, `not-compressed`, `cross-codec`, `overlay-enabled`, `caps-change`,
`composition`, `passthrough-suspended`, or (0.32.0) `camera-close-slow`. Ordinary transcode reuses the existing
passthrough decision's reason; composition and the suspended passthrough transcode
session have their own tokens. Network codec announcements preserve the reason; a retired or failed build
announces nothing.
`ROUTE_REASONS` lists the known values in Rust and TypeScript; the wire decoders
accept plain strings so newer values remain readable by older consumers.
Both fields default to absent and are omitted when unset. No feature token,
existing field, method, event topic or passthrough policy changes.
Bindings `2026.11.0` (published 2026-11-13) carry this schema; consumers need
schema `0.22.0` or later.

### 0.21.0 — capture standby, suspension and backup source modes

`status.active_encode.capture?` is an additive, session-scoped health block with
`state` (`normal`/`degraded`/`standby`), `live_inputs: string[]`,
`degraded_inputs: {input_id, cause?}[]`, optional `standby_since_ms`,
`suspension?: {kind, since_ms, resume_attempts}` (composition primary absent,
passthrough source absent, or rate adapted), `transition?: {kind, since_ms}`
(suspend/resume/adapt/restore/safe_harbor),
`active_source?: {input_id, width, height, framerate, retimed, rescaled}`,
`retime?: {in, out, drop, duplicate}` (monotonic `videorate` counters), and
`failover_rate_policy` (`retime`/`adapt`). Absence means legacy/unknown, **not**
normal; a standby report has no active source. Capture causes reuse the existing
`CaptureCause` vocabulary without adding an error code or enum value.

The three request surfaces gain optional `failover_rate_policy`: absent on `start`
resolves to `retime`, while absence on `reload-config` or `change-config` leaves the
selected policy unchanged. `change-config` treats a policy-only delta as nonempty;
it is not composition-only. `list-switch-targets.result.switch_targets[]` and
`status.active_encode.switch_targets[]` gain optional `source_width`,
`source_height` and `source_framerate` for the real camera mode, separate from the
program encode dimensions/rate. Missing source fields mean unknown, not native.

Every token INSIDE the optional `capture` status block is open `z.string()` in the
TypeScript decoder (including degraded causes) with exported known-value tuples and
type guards. A future engine's unfamiliar value must retain the whole `status`
event; a structurally invalid `capture` block is dropped in isolation via
`captureStatusSchema.optional().catch(undefined)`, preserving the rest of
`active_encode`. Sender-owned policy inputs remain a closed `z.enum` so an
operator cannot send a value this engine has not implemented. Frozen 0.20.0 Zod
schemas strip both the capture block and target source fields while preserving
the envelope. The old-consumer and malformed-block tests pin these claims.

`ENGINE_FEATURES` adds catalog tokens `capture-standby` and
`failover-rate-policy`; the running engine does not advertise either until the
corresponding implementation can honour it. Clients gate on the actual capability
response, never the catalog. The internal transition budget is published as
`INTERNAL_TRANSITION_WORST_CASE_BOUND_MS = 65_000` in both bindings and IPC,
derived from `3 × teardown + 2 × (build + connect + play + gate)` of the declared
production phase deadlines. Later engine work will assert the derived value.
No `config-change` event field or phase, `V1_METHODS` entry, error code, existing
field, or event topic changes. Bindings version: `2026.9.11`,
published 2026-09-23; consumers need schema `0.21.0` or later to read the new fields.

**Engine status, 2026-09-23.** The wire shape above is unchanged; two sentences
in it describe a state that has since passed. The engine now implements standby,
the three suspension kinds and the opt-in adapt policy, so `advertised_features`
no longer withholds `capture-standby` and `failover-rate-policy`: both tokens
are emitted at runtime, and a test asserts them present. The derived
`INTERNAL_TRANSITION_WORST_CASE_BOUND_MS` is asserted equal to both the
`change-config` bound and the IPC constant by `engine/tests/internal_transition.rs`.
Every producer of the `capture` block is host-verified only. Historical, as of
2026-09-23: the bindings were then prepared, not published. Package `2026.9.11`
has since been published with schema `0.21.0`. Contract per producer:
[`capture-leg-resilience.md` §9 to §12](../notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture).

### 0.20.0 — encoder restart/fault and egress discard observability

`status.active_encode` gains two additive-optional `u64` counters read from the
RK3588 MPP encoder element's own read-only GObject properties:

```ts
encoder_restarts: z.number().int().nonnegative().optional(),
kernel_faults: z.number().int().nonnegative().optional(),
```

`encoder_restarts` mirrors `encoder-restarts`: every bounded MPP context restart
the element has performed during this session, whatever the cause — a timeout,
another runtime MPP error, or a kernel-attributed hardware fault. `kernel_faults`
mirrors `kernel-faults`: only the kernel-attributed subset.

**Absent is not zero.** A passthrough session has no encoder, a software encoder
exposes no such property, and a Rockchip plugin predating either counter offers
none — all three report the field ABSENT. `Some(0)` is the positive claim "this
encoder was asked and has not restarted". A consumer that writes `?? 0` turns a
legacy emitter into a false claim of health.

**`kernel_faults: 0` is weak evidence.** The plugin's fault bridge is opt-in
(`GST_MPP_FAULT_BRIDGE=1`) and ships OFF, so on a normal image the field reads `0`
whether or not hardware faulted. A rise in `encoder_restarts` is the signal;
`kernel_faults` is the attribution *when armed*. Never render a zero here as
"the hardware is fine".

The engine polls both on the existing 2 s liveness heartbeat (the properties emit
no `g_object_notify`, so nothing else could observe them) and logs a `WARN
encoder-restart:` line naming the exact new count and the delta on every rise.

The same schema `0.20.0` line, published in package `2026.9.10`, additionally exposes the existing RAM-ring
counter as `active_encode.skip_to_live: z.number().int().nonnegative().optional()`.
It counts backlogs that lost chunks to age, once each, not capacity evictions,
outages, reconnect attempts, dropped frames, lost seconds, or receiver recovery.
It is read directly from the session ring when `active_encode` is built, including
on the existing heartbeat and resume paths. No extra timer or event topic exists.
Unlike encoder-property counters it is present for software encode and passthrough
too. Reconnect preserves the count; replacing the session (stop/start or a rebuilding
config change) resets it. Legacy/bare status absence is unknown, never zero. A zero
does not prove loss-free delivery or a healthy link. Do not calculate deltas across
session replacement; `status.seq` identifies status events, not sessions. Keep lifecycle
coverage (and, when needed, `list-switch-targets.session_id`) with measurements.
The per-decision journal line remains unchanged for exact timing and historical
investigation. See [skip-to-live reporting](../notes/skip-to-live-observability.md).

No method, event topic, error code or existing field changes; `V1_METHODS` stays
at 8 and `EVENT_TOPICS` at 9. npm version: `2026.9.10`, published
2026-09-20. CeraUI mirrors these fields in `packages/cerastream`.

### 0.19.0 — identity-based raw video classification

`CaptureDeviceKind` adds `raw_video` (uncompressed video without a supported
identified raw path) and `unknown` (no usable capture format). Existing `camlink`
remains, now requiring USB `0fd9:0066` and corroborating card identity. Neither new
value is a selectable capture mode. npm version: `2026.9.9`, published 2026-09-18.
Old closed-enum validators reject these values. After the engine change merges
to `main`, sync its fixtures and update the Zod mirror in CeraUI's shared
`packages/cerastream` workspace. Deploy compatible CeraUI before or alongside
the engine that emits these values. See
[the decision](../notes/uvc-raw-classification.md) for the no-new-pipeline policy.

### 0.18.0 — current-session switch targets

`list-switch-targets` is an additive, post-handshake query with no required params
(omitted, `null`, or `{}`). It does not enumerate devices or open capture hardware.
The result is:

```ts
export const sessionSwitchTargetKindSchema = z.enum(["capture", "synthetic", "network"]);
export const sessionSwitchTargetSchema = z.object({
  input_id: z.string(),
  kind: sessionSwitchTargetKindSchema,
});
export const listSwitchTargetsResultSchema = z.object({
  session_id: z.string().optional(),
  active_input: z.string().optional(),
  switch_targets: z.array(sessionSwitchTargetSchema),
});
```

`input_id` is the exact `switch-input.input_id`, not a pipeline id or a persisted
device identity. Targets include the active leg. They are built session legs with
a linked sink pad owned by the session's program switch and accepted by its switch
state machine. Degraded/unbuilt/disconnected legs are excluded; successful rebind
restores them. Capture discovery and the idle `sources[]` catalog confer no live
switchability. Passthrough and composition have no program switch and return `[]`,
even when idle capabilities contain `test`. Idle returns only `{"switch_targets":[]}`;
a session also returns its existing identity and active-input report.

Session-derived `active_encode` reports gain optional `switch_targets` with the
same item schema. Absence means legacy/unknown, **not** an empty roster; current
session reports explicitly emit `[]` for non-switching topologies. A provisional
network-codec announcement may omit the roster; the fresh query remains authoritative.
No existing field is changed, no event topic is added, and `V1_METHODS` remains eight.

The query is a snapshot, not a reservation: a target can disappear between query
and mutation, so the actuator applies the same admission predicate under the engine
mutex and refuses stale targets with `cerastream.device.not_found`. The unchanged
`switch-input` request has no session-generation guard; a consumer must discard a
cached roster on session change and handle refusal. Neither roster nor switch ACK
is proof of frame delivery or encoded VUI. See
[`session switching and synthetic colour`](../notes/session-switch-targets.md).

CeraUI clients export the schemas and inferred `SessionSwitchTargetKind`,
`SessionSwitchTarget`, `ListSwitchTargetsParams`, `ListSwitchTargetsResult` through
the package root and `@ceraui/cerastream/session-switch`; `client.listSwitchTargets()` parses
the response. Schema constants advance together from `0.17.0` to `0.18.0`.
Package **`2026.9.6`** carries this schema; `2026.9.5` carries `0.17.0`.
Merge the producer on main before updating the consumer pin. Never link a sibling checkout.

| Version | Change |
|---------|--------|
| `0.28.0` (unreleased) | Scoped ordinary Stop pending error and optional terminal `status.stop_settlement` receipt. |
| `0.29.0` (unreleased) | Optional process identity in `hello`. |
| `0.30.0` (bindings `2026.12.1`) | `lifecycle-authority`: identity, vacancy, cause and end on lifecycle frames; authority subscription with ordered `capture_transition_active` and optional settled `active_encode` on snapshots; targeted `stop`; `reload-config` `live_only`. Removes the unreleased `stop-settlement` query. `change-receipt`: a `change-config` `receipt` kept under its exact key, read by `get-change-receipt` and retired by `ack-change-receipt`. |
| `0.31.0` (bindings `2026.12.2`) | Full change receipt tables use `cerastream.state.change_receipt_capacity` (-32011), distinct from Start reservation exhaustion. |
| `0.32.0` (bindings `2026.12.3`, unreleased) | `start.video_passthrough: "on"` and feature `video-passthrough-on`: only `on` passes through; `auto`, `force` and `off` transcode, as every released engine did; no value fails a Start. Route reason `camera-close-slow`. |
| `0.27.0` (package not yet assigned) | Wire types for idle per-input meter targets, per-target meter states, mix leg re-binding, the Source and silent Source Start legs, `get-audio-mix` and the session audio report; both feature tokens defined and unadvertised. |
| `0.26.0` (package `2026.11.4`, proposed) | `status-snapshot` advertises opt-in, ordered current lifecycle hydration; existing subscriptions are unchanged. |
| `0.25.0` (package `2026.11.3`) | One-shot `prepare-start`, scoped Start correlation, and `cancel-start`; requires `attempt-scoped-start`, leaves operator Stop unchanged. |
| `0.24.0` (package `2026.11.2`) | Nullable capture selectors on `change-config`, omission retains; `capture-selection-clear` feature gates null input mode/id. START unchanged. |
| `0.23.0` (package `2026.11.1`) | Optional audio inputs, mix capability bounds, per-input levels and a free layout rectangle; additive `set-audio-mix` and `custom` layout. Geometry works at start and live with a trial-gated feature; mixing remains unadvertised and returns typed refusals. |
| `0.22.0` (package `2026.11.0`) | Optional open-string `encoder.default_codec` and `active_encode.route_reason`; known `ROUTE_REASONS` mirrored in Rust and TypeScript. Existing fields and features unchanged. |
| `0.21.0` (package `2026.9.11`) | Optional capture status/suspension/transition/active source/retime block with open output tokens and isolated malformed-block recovery; optional source-mode fields on switch targets; closed policy inputs; two new catalog tokens withheld until supported; shared 65 s internal-transition bound. |
| `0.20.0` (package `2026.9.10`) | Encoder restart/fault observability: additive-optional `status.active_encode.{encoder_restarts,kernel_faults}`, polled from the Rockchip encoder element on the existing 2 s liveness heartbeat. Absent ≠ `0`; `kernel_faults: 0` is weak evidence because the plugin fault bridge is opt-in and ships off. Existing fields/methods/topics unchanged. |
| `0.18.0` (package `2026.9.6`) | Authoritative `list-switch-targets` query and optional `active_encode.switch_targets`; producer-owned session target types and `client.listSwitchTargets()`. Existing fields/protocol unchanged. |
| `0.1.0` | Initial v1 schema: 8 methods, 7 events, 2-tier error codes, binary preview format. |
| `0.2.0` | `get-capabilities` method (additive, not in `V1_METHODS`). |
| `0.3.0` | `switch-audio` method + `switch.media_class` on switch event + `reload-config.audio.delay_ms` + `get-capabilities.audio_live_switch` flag + `cerastream.audio.device_not_found` Tier-1 error code. All additive; `V1_METHODS` count stays at 8. npm package `@ceralive/cerastream` bumped to `2026.6.2`. |
| `0.3.0` (cont.) | SRT receive profiles, additive-optional under the same `0.3.0` (no bump — legacy bytes still decode): `get-capabilities.{latency_range,fec_capable,supported_profiles,profile_catalog_version}` + `srt.{latency_max_ms,fec,receiver_supports_fec}` + `status.active_profile`. `supported_profiles` advertises the v1 preset catalog (`balanced`, `low-latency`, `resilient`, `classic`, `low-latency-fec`); `fec_capable` is now `true`. |
| `0.4.0` | Live-refinement video/audio contract, all additive (legacy 0.3.0 bytes still decode; 0.3.0 consumers field-ignore the new keys): `start.{codec,resolution,framerate}` + `start.audio.{device,codec,delay_ms}` (signed `i32`, clamped to `±AUDIO_DELAY_MAX_MS` at apply) + `list-devices.device.kind` (`hdmi\|uvc_h264\|uvc_h265\|mjpeg\|camlink\|audio\|test\|network`) + `reload-config.audio.delay_ms_signed` (signed sibling; legacy unsigned `delay_ms` NOT retyped) + `status.active_encode.{codec,resolution,framerate,active_input?,decoder?,input_codec?}` (engine = reporter of record; `input_codec` = incoming pre-decode codec token) + `get-capabilities.preview.{enabled,port?,bound}`. `Framerate` gains a `59.94` variant (`60000/1001`); the wire↔graph conversion lives in `cerastream_core::graph::config_mapping` (unsupported resolution/framerate → `cerastream.params.invalid`, never nearest-fit). `V1_METHODS` count stays at 8. |
| `0.5.0` | Same-codec passthrough contract, all additive: `start.video_passthrough` (`auto\|force\|off`) + `get-capabilities.features` (`["video-passthrough"]`) + `status.active_encode.{passthrough,gop_probe_outcome,gop_probe_ms}` + `set-bitrate`/`reload-config` result `{bitrate_control,reason}` (source-fixed ⇒ a bitrate-bearing write was NOT applied). |
| `0.6.0` | Audio-mode contract, additive: `start.audio.mode` (`none\|default\|device`) discriminates how program audio is sourced; legacy device-inference retained when absent. |
| `0.7.0` | Health-liveness telemetry, additive: `status.active_encode.{frames_emitted,pipeline_playing}` + a periodic 2 s streaming `status` liveness heartbeat carrying them, so a consumer detects frame advancement (a monotonic egress-buffer counter) across two consecutive reads without a reconnect/start edge. |
| `0.8.0` | Three additive contracts batched for the single `@ceralive/cerastream` `2026.7.3` publish (staged unpublished across the effort): device naming/identity — `list-devices.device.{product_name,transport,stable_id}` (`transport` ∈ `usb\|hdmi\|bluetooth\|onboard`; `stable_id` a reboot-stable hardware identity distinct from `input_id`/`device_path`); the always-on audio-level meter — a new `audio-level` event topic (the 8th `EVENT_TOPICS` entry, ADR-0007) carrying `{source{identity?,owner},channels?,rms_db?,peak_db?,floor_db?}` OR an `{unavailable,reason}` marker (never a fabricated silence level); and classified connect-error codes — `CerastreamConnectionError.code` ∈ `absent\|refused\|unreachable\|lost\|closed`. All additive within `cerastream-ipc/1`; a prior consumer field-ignores the new keys and never receives the opt-in topic. |
| `0.9.0` | Idle audio-meter device preference, additive: `reload-config.audio.meter_device` (`string\|null`, optional) carries the card the operator selected in CeraUI's audio-source picker so the ALWAYS-ON idle level meter (ADR-0007 §11) tracks it instead of enumeration order. `reload-config` is the carrier because it is the only audio-bearing method that works while IDLE — `switch-audio` answers `cerastream.state.not_streaming` there. THREE distinct wire states: key ABSENT leaves the preference unchanged (a delay-only reload must not clear it), explicit `null` restores the engine's own delivery-based auto-pick ("Auto"), a `"hw:CARD=…"` string prefers that card. A PREFERENCE, never a pin — the ADR-0007 §10 delivery-confirmation demotion is unchanged, so a selected card that clocks no sample still yields to one that does. Echoed on `reload-config.applied`. |
| `0.10.0` | Stamped at the single wave-3 bindings publish (`@ceralive/cerastream` `2026.7.4`): the Rust constant, `bindings/typescript/src/constants.ts`, the Zod schemas, the parity test and the conformance fixtures all advanced together — stamping Rust alone would have made `hello` advertise a schema version whose TS counterpart did not exist. Carries BOTH remaining staged contracts. Physical device identity (Todo 8, ADR-0008), additive: `list-devices.device.{physical_group_id,hardware_serial}` — `physical_group_id` is `usb:<sysfs-topology-token>`, shared by every row of one physical device, TOPOLOGY ONLY (never the serial, which vendors ship as a shared placeholder); absent on non-USB sources and legacy producers, and an ABSENT group never matches, not even another absent one. `hardware_serial` is DIAGNOSTIC ONLY. Both SUPPLEMENT `stable_id`; saved selections stay keyed on it. Transactional live config change (Todo 9), additive: the `change-config` method (a `startParamsSchema` delta over `{pipeline,resolution,framerate,codec,input_id}` → `{attempt_id,phase,state,reason?}`) plus a new `config-change` event topic (the 9th `EVENT_TOPICS` entry) carrying `{attempt_id,phase,reason?}` with `phase` ∈ `applying\|applied\|reverted\|rollback_failed`. `StreamState` is UNCHANGED — the change is a transaction over the live stream, not a new state. `applied`/`reverted` require the session to reach PLAYING **and** record advancing frames within the gate deadline (plus ≥1 successful egress send when a transport is connected); PLAYING alone is never success. Rollback targets the last gate-satisfying config of this process lifetime and is attempted exactly ONCE — with no such config a failure goes directly to `rollback_failed`. Every phase is bounded, giving a **declared worst-case transaction bound of 65 000 ms** that clients size their own timeouts from; a teardown overrun escalates to `rollback_failed` with `reason:"teardown_timeout"`. `V1_METHODS` count stays at 8; a prior consumer never receives the opt-in topic. |
| `0.11.0` | Per-device capture MODE contract (Todo 18), additive: `list-devices.device.modes[]` — one entry per STARTABLE capture family the device exposes, each `{media_type, pipeline_kind, caps[]}` — plus `start.input_mode` and `change-config.input_mode` (a `captureDeviceKind` naming one of those `pipeline_kind`s) and the `input-mode` entry in `get-capabilities.features`. WHY: a dual-format camera (the DJI Osmo Pocket 3 carries H.264 AND MJPEG on ONE `/dev/video1`, selected by `VIDIOC_S_FMT` pixelformat) can only be described by the scalar `kind` as its HIGHEST-PRECEDENCE family, so its MJPEG ladder was visible in `caps` but impossible to start. Each mode carries its OWN ladder, never the device-wide union: the Osmo's H.264 offers 4K at 60/50/48 fps and its MJPEG does not, so a merged list would advertise `3840x2160@60 image/jpeg` — a mode the hardware cannot deliver. `modes[0]` is ALWAYS the family `kind` names, so a consumer renders the default from it; `kind` itself is byte-for-byte unchanged. A node advertising zero formats (the Osmo's `/dev/video2`, a metadata node) contributes NO mode, and a device with no probed caps reports `modes` ABSENT rather than an empty list. `input_mode` is fail-closed: a family the device does not advertise, or a `captureDeviceKind` that names no selectable family (`hdmi`/`camlink`/`audio`/`test`/`network`), is a typed `cerastream.params.invalid` — never a silent fallback to the precedence family, which would stream a mode the operator did not choose. Switching a LIVE device across the libuvc/v4l2 boundary is a TRANSACTION, not a parameter change: `libuvch264src` detaches `uvcvideo`, so while an `uvc_h264`/`uvc_h265` leg is up the `/dev/videoN` node an `mjpeg` leg needs DOES NOT EXIST (board-verified: the naive open answers `Cannot identify device '/dev/video1'`). The engine releases the hold, then waits on a bounded RE-ENUMERATION BARRIER (5 000 ms) for a node whose stable USB identity matches the SAME device — matched on vendor/product/serial, never the path or bus address, because the kernel re-probes asynchronously and may republish under a different `videoN` minor — and only then opens the fresh node. A barrier that expires rolls back through the existing known-good path with `reason` `mode_barrier_timeout` or `mode_barrier_identity_changed`. Measured barrier latency on the board: 4–5 ms. `V1_METHODS` count stays at 8; a 0.10.0 consumer field-ignores `modes` and never sends `input_mode`. |
| `0.11.0` (cont.) | Shipped in the `@ceralive/cerastream` `2026.7.6` publish (engine `2026.7.3`). Live-preview encoder contract, additive-optional under the same `0.11.0` (no bump — legacy bytes still decode and prior consumers field-ignore the new keys): `reload-config.preview_encode` (`software\|hardware`) + `get-capabilities.preview.preview_hw_capability` + `status.preview_encoder_realized{selected_element?,realized_element,mode,fallback_reason?}`. THREE facts on THREE channels chosen by LIFETIME, never conflated into one "identity" field: the platform CAPABILITY has a process lifetime and rides the capability fetch because a consumer reads that while IDLE (a status-only capability would be invisible until a stream was already running); the REQUESTED mode is persisted by CeraUI and is deliberately not an engine-status fact; the REALIZED encoder has a session lifetime and rides live status, read from the resolution recorded when THAT session's graph was built (a mid-stream `reload-config` must not make live status claim an encoder the running graph does not have — the setting applies to the NEXT session). `fallback_reason` is an optional TAGGED UNION keyed on `code` — `{code:"factory-missing"}` or `{code:"property-failure",property}` — shared verbatim between the Rust serde type, the Zod mirror and the reload-config path; it is ABSENT whenever nothing fell back (software chosen, hardware delivered, or no capability), with no `{code:"none"}` sentinel. Absent `preview_encoder_realized` ≠ `mode:"software"` ≠ `preview_hw_capability:false`: unknown, a branch encoding in software, and a board that publishes no preview encoder are three distinct states, and an absent `preview_hw_capability` (legacy engine) is UNKNOWN, never a denial. `V1_METHODS` count stays at 8. |
| `0.11.0` (cont. 2) | Node-advertised device address, additive-optional under the same `0.11.0` (no bump — legacy bytes still decode and prior consumers field-ignore the key): `list-devices.device.device_address`, mirrored on the `device` event's row. It is whatever address the node's own provider published, carried VERBATIM: today the sole candidate key is PipeWire's `api.bluez5.address`, read through the same `sources/props.rs` candidate list as `device.path` and `device.serial` and with exactly as little interpretation. WHY it exists: CeraUI keeps the Bluetooth device registry — pairing, MAC vocabulary, `bt:<underscored-MAC>` persisted ids — and had no way to relate a row it already owned to the PipeWire node the engine lists, because a card-less node's `input_id` is its `node.name` and nothing on the wire connected the two. WHY it is not a Bluetooth field: the engine neither parses the value, nor classifies a device by its presence, nor branches on it anywhere — carrying an address changes NO other field on the record, which is asserted directly rather than reviewed. `transport: bluetooth` is still NOT derived from it (that stays CeraUI's call from its own registry), and a device whose provider publishes no address reports the key ABSENT, never an explicit `null` — every device on the board today. `V1_METHODS` stays at 8, `EVENT_TOPICS` stays at 9. |
| `0.12.0` | Typed capture-probe causes on both existing error surfaces, additive and old-consumer-safe. Runtime events keep `code:"capture_video_error"` and may carry `capture_cause:"negotiation_failed"\|"no_signal"\|"device_busy"`; no `ProcessErrorCode` member was added because an old binding's closed enum would reject and drop the whole event. A rejected `start` keeps `error.data.code:"cerastream.params.invalid"` and adds `capture_causes:[{device,cause}]`. The binding retains the full data object on `CerastreamRpcError.data` and exposes `captureCauses()`. A 0.11.0-shaped Zod consumer strips the new event field and ignores the new RPC detail without dropping either envelope. |
| `0.13.0` | Audio-backend control and capability reporting plus the RK3588 converter seam, additive: `start.audio.backend` (`alsa\|pipewire`) is a per-session override whose absence delegates to persisted TOML; `reload-config.audio.backend` persists for the next session and replies with optional `applies:"next-session"`; `get-capabilities.audio_backends` reports `{supported,active}` from graph-factory availability and the effective config. `get-capabilities.platform.converter` reports `librga`, `v4l2-rga2`, or `none`, and capture causes add `no_silicon_converter`. The backend-bound device monitor is restartable and registry-reseeding, so monitor enumeration and graph construction consume the same resolved backend. Typed unavailable-backend behavior and both no-fallback rules are unchanged. |
| `0.14.0` | RK3588 composition mode, additive: optional `start.composition = {secondary_input_id,layout,alpha?}` selects one primary plus one secondary capture leg feeding `rgacompositor`; `change-config.composition` replaces that complete object, applying layout/alpha as live property writes and routing a changed secondary id through capture-leg rebind. Layout is closed over the element's six usable PiP/PbP enum nicks; `custom` is not exposed without a geometry contract. `get-capabilities.features` gains the conditional `composition` token only after a real NULL→READY trial succeeds. Typed start refusals add `composition-unsupported` and `secondary-unavailable` to the existing capture-cause detail while retaining `cerastream.params.invalid`. |
| `0.15.0` | RK3588 silicon-only policy and forced-IDR control, additive: `request-keyframe` sends an all-headers upstream force-key-unit event into the encoder's src pad; `{applied:true}` reports event acceptance and `{applied:false}` refusal, not synchronous IDR production (routing/result correction documented in §4b). Passthrough refusal remains in the `passthrough-restart-required` class; `get-capabilities.pixel_paths` may report `silicon-only`; capture causes add `decoder-unavailable` and `software-pixel-path-rejected`. RK3588 preview encode defaults to hardware for idle and live graphs, with a bounded release-on-stream-start lease. |
| `0.16.0` | Engine-owned encoder capability ladder, additive: optional `get-capabilities.encoders[]` entries carry `{codec,max_resolution,max_framerate,formats,gates}`. `gates."4k60"` is `untested` with reason `board drill todo 36 pending` until that drill produces evidence; no measured/kept verdict is inferred. The start/change-config codec vocabulary recognizes `av1` only to return the typed ParamsInvalid refusal `codec-unsupported` naming it. A selected capture mode absent from the device's advertised media-type ladder returns `input-format-unsupported` naming that format. |
| `0.17.0` | Transactional HDMI-RX EDID profile switch, additive: the `hdmirx.setEdidProfile` method takes `{profile}` (`full` \| `robust-4k60`) and answers `{profile,previous,applied,settle,devices[]}`. The operator picks a named POLICY, never a blob — an EDID is a checksummed 256-byte structure whose contents the device owns, so a free-form `edid` field on the wire could only ever be a way to brick a receiver. Six steps, and the ORDER is the contract: refuse while any capture leg is live; map the driver's own `-EBUSY` onto the SAME typed `capture-active` refusal (a raw errno never reaches a caller, and a lost race must be indistinguishable from the pre-check because the operator's remedy is identical); write; read back and compare BYTE-FOR-BYTE; persist atomically (temp file + `rename` at `/data/ceralive/hdmirx.conf`, key `hdmirx.edid_profile`) ONLY once that compare passes; restore the previous profile and persist nothing when it does not. `applied` is therefore always `true` on the result — every non-applied attempt is an error response — and `previous` is the value the switch replaced, so a client can undo without re-reading. `devices[]` is the `list-devices` projection re-enumerated AFTER `settle` (`relocked` \| `no-signal` \| `unknown`) rather than before it, because an EDID write retrains the link and the pre-switch mode list is stale by construction; `unknown` covers both a bounded wait that ended on a non-DV-timings answer and a board with no HDMI-RX row at all. A board exposing no receiver answers the typed `hdmirx-unavailable` refusal. `V1_METHODS` stays at 8 and `EVENT_TOPICS` stays at 9 — a 0.16.0 consumer that never calls the method is unaffected, and no `DeviceChange` member was added to push the refreshed list (an older binding validates that enum as CLOSED and would drop the whole event, so the projection rides the result instead). |

---

## Cross-language conformance fixtures

`crates/cerastream-ipc/tests/conformance.rs` serializes canonical messages,
events and envelopes into `crates/cerastream-ipc/tests/fixtures/ipc/` with a
`manifest.json` index and checks that each round-trips. Never edit the fixtures
by hand. CI regenerates them with `cargo test -p cerastream-ipc` and runs
`git diff --exit-code crates/cerastream-ipc/tests/fixtures/ipc/` to catch drift.

CeraUI's `packages/cerastream/scripts/sync-fixtures.ts` copies the corpus from
a pinned producer commit. `tests/ipc-conformance.test.ts` in that package checks
the Zod mirror against those bytes. Engine CI runs CeraUI's live client against
the new server without requiring a consumer pin change for additive fields.

## Summary from the former README

Schema `0.25.0` adds [attempt-scoped Start and Cancel](schema.md#0250--attempt-scoped-start-and-cancel).
The new client path can unwind a lost Start reply without a device-wide Stop.
Legacy Start and deliberate Stop are unchanged.

Schema `0.24.0` adds explicit capture-selector clears to `change-config`
[EXISTS; contract tests only]. Omitted `input_mode`/`input_id` retain their live
values; null clears them, and concrete values still replace them. A cleared mode
uses the destination's existing pipeline/caps/output-codec defaults. Clients must
require the running engine's `capture-selection-clear` feature before sending
null; `input-mode` alone does not promise clears. START is unchanged. See the
[selector contract](schema.md#0240--capture-selection-clears) for the
release and ownership barrier rules. Bindings `2026.11.2`, published 2026-11-16, carry
this schema.

The [capture-failover wire contract](schema.md#0210--capture-standby-suspension-and-backup-source-modes)
ships at schema `0.21.0` in npm bindings `2026.9.11` (published 2026-09-23): optional capture
health/status, real switch-target source modes, and a sender-owned retime/adapt
policy. The engine advertises the `capture-standby` and `failover-rate-policy`
feature tokens at runtime; consumers must check the running engine before
using these fields.
