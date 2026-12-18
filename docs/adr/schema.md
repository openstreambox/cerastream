# cerastream control-IPC — v1 schema

Companion to [ADR-0002](./ADR-0002-control-ipc.md). This is the **v1 message
inventory** for the cerastream control plane: the envelope, the eight v1
methods, the event stream, the error-code tables, and the binary preview record
format.

## Conventions

- **Transport / framing:** JSON-RPC 2.0, newline-delimited (NDJSON), over the
  Unix domain socket `/run/cerastream/control.sock`. See ADR-0002 for socket
  paths, permissions, versioning, and reconnect semantics.
- **Schema language: Zod-first.** These schemas are the source of truth in the
  `@ceralive/cerastream` npm package (Task 17 stub → Task 31 impl), continuing the
  existing bindings convention (`z.object` / `z.enum` / `z.infer`). The Rust
  server's `serde` types mirror these; the **JSON shape on the wire is the
  contract**, not any Rust type.
- **Public contract.** Field names are domain-level (`max_bitrate`, `input_id`,
  `device_path`), never engine internals. snake_case, matching the ceracoder
  config convention.
- **Method names** are the literal JSON-RPC `method` strings, kebab-case.
- **Additive-only** within protocol major `cerastream-ipc/1`: new optional fields
  / methods / events are minor; any removal or semantic change bumps the major
  (ADR-0002 §4).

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
  schema_version: z.string(),             // @ceralive/cerastream semver
  engine_version: z.string(),             // cerastream CalVer build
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
  "pbp-left-right", "pbp-top-bottom",
]);
export const compositionConfigSchema = z.object({
  secondary_input_id: z.string(),
  layout: compositionLayoutSchema,
  alpha: z.number().min(0).max(1).optional(),
});
```

### 1. `start` — client → server (request/response)

Start the streaming pipeline (encode → bond → SRT). Replaces process-spawn+argv.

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
    delay_ms: z.number().int().optional(),// signed A/V-sync delay; clamped to ±AUDIO_DELAY_MAX_MS at apply
  }).optional(),
  video_passthrough: z.enum(["auto", "force", "off"]).optional(), // additive (0.5.0): same-codec passthrough policy; absent ⇒ "auto"
  composition: compositionConfigSchema.optional(), // additive (0.14.0): absent preserves switching mode
});

export const startResultSchema = z.object({
  session_id: z.string(),
  state: streamStateSchema,               // "starting" | "streaming"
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

The additive (0.4.0) `codec` / `resolution` / `framerate` fields carry the
operator's egress-encode picks; all three are absent on a legacy caller (the
engine keeps its own default — H.265 on hardware profiles, H.264 generic).
`resolution` is the pixel form `"WxH"` (e.g. `"1920x1080"`), never a UI token
like `"1080p"`; `framerate` is a number (e.g. `29.97`). Both are constrained to
the graph's realizable surface: a value the engine cannot realize is rejected
with `cerastream.params.invalid`, never silently nearest-fit. The single wire ↔
graph conversion site is `cerastream_core::graph::config_mapping`
(`resolution_from_wire` maps `"WxH"` onto a `Resolution` preset;
`framerate_from_wire` maps the number onto a `Framerate` preset — 29.97 →
`7013/234`, 59.94 → `60000/1001`).

The additive (0.5.0) `video_passthrough` selects the same-codec passthrough policy
(Todo 16): `"auto"` (default) uses passthrough ONLY when adaptive bonded bitrate is
inactive (a fixed-bitrate session) and every eligibility gate holds — with adaptive
bitrate active it resolves to a same-codec transcode (codec-matched capture still
applies); `"force"` uses passthrough whenever eligible and FAILS TYPED
(`cerastream.params.invalid`, naming the reason) otherwise, never a silent
transcode; `"off"` always transcodes. Passthrough eligibility additionally requires
a compressed UVC capture, no overlay, requested caps ⊆ device caps, and a MEASURED,
fail-closed keyframe-cadence preflight (≤2 s GOP). A passthrough graph muxes the
capture stream straight through (`source → h26xparse(config-interval=-1) → queue →
mpegtsmux`) with no decoder/encoder, so `set-bitrate`/`reload-config` bitrate
changes and `switch-input` are unavailable (see their result contracts), and it
reports `active_encode.passthrough = true`. Absent ⇒ `"auto"`; a legacy engine that
predates the feature ignores the field, so CeraUI sends it only when
`get-capabilities.features` lists `"video-passthrough"`.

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

`audio.device` may also carry an opaque ALSA plugin PCM address. Engines advertising
the `get-capabilities.features` token `"audio-pcm-spec"` preserve that string
verbatim, bypass physical-card discovery/presence checks, and apply the same
program-open, meter-lease, silence-failover, and rebuild semantics as a card-backed
PCM. Missing plugin PCMs retain the same typed `audio-device-unavailable:` failure.
This is a semantic capability token only; the existing string field and schema shape
are unchanged.

The additive (0.4.0) `audio` section carries the operator's audio picks; every
field is optional, so a legacy caller omits the whole section and a 0.3.0 engine
ignores it via serde. `audio.delay_ms` is **signed from birth** (positive =
audio later, negative = earlier) and is clamped to `±AUDIO_DELAY_MAX_MS`
(`clamp_audio_delay_ms_signed`) when applied — never rejected, so the schema
does not bound it. This is distinct from the legacy unsigned
`reload-config.audio.delay_ms` (below), which is NOT retyped.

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
Returns the applied config or a typed error — neither possible with a signal.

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
    delay_ms_signed: z.number().int().optional(),  // additive (0.4.0): signed sibling; clamped at apply
    meter_device: z.string().nullable().optional(),  // additive (0.9.0): idle-meter card preference; null restores auto-pick
  }).optional(),
  preview_encode: z.enum(["software", "hardware"]).optional(),  // additive: LIVE preview branch encoder; applies to the NEXT session
});

export const reloadConfigResultSchema = z.object({
  applied: reloadConfigParamsSchema,      // post-clamp values actually applied
  bitrate_control: z.enum(["encoder", "source-fixed"]).optional(), // additive (0.5.0): "source-fixed" ⇒ a bitrate-bearing reload was NOT applied (passthrough)
  reason: z.string().optional(),          // additive (0.5.0): "passthrough" when bitrate_control is "source-fixed"
  applies: z.literal("next-session").optional(), // additive (0.13.0): graph-bound change timing
});
```

The additive (0.4.0) `audio.delay_ms_signed` is the signed sibling of the legacy
unsigned `audio.delay_ms`: it allows a negative delay (audio earlier) and is
clamped to `±AUDIO_DELAY_MAX_MS` (`clamp_audio_delay_ms_signed`) at apply. A 0.4.0
engine prefers `delay_ms_signed` when present, else the legacy `delay_ms`. The
legacy `delay_ms` (`Option<u32>`) is **NEVER retyped** — a 0.3.0 caller keeps
sending it unchanged (byte-identical), preserving the 0.3.0 reload path.

The optional `audio.delay_ms` (Phase 1.5, additive) sets the live A/V-sync delay on
the `Role::AudioDelay` element, clamped to `AUDIO_DELAY_MAX_MS` (2000 ms; mirrors
CeraUI's `AUDIO_DELAY_MAX`). Legacy callers that omit `audio` are unaffected.

The additive `preview_encode` selects which encoder the LIVE preview branch uses.
It rides `reload-config` — the idle-safe surface — and deliberately NOT
`change-config`: `change-config` transactionally REPLACES a live stream, and the
preview encoder is fixed when a session graph is built, so routing it there would
restart a stream to change a preview setting. It therefore applies to the **NEXT**
stream session; absent leaves the current selection unchanged (every legacy caller).
Whether the platform can honour `"hardware"` at all is answered by
`get-capabilities` → `preview.preview_hw_capability`, and what a live session
actually got is reported on `status.preview_encoder_realized`.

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
]);

export const subscribeEventsParamsSchema = z.object({
  topics: z.array(eventTopicSchema).optional(),  // default: all topics
});

export const subscribeEventsResultSchema = z.object({
  subscribed: z.array(eventTopicSchema),
});
```

### 8. `preview-session` — client → server (request/response, incl. signaling)

Control a local preview session. The WebCodecs (device/LAN) tier streams binary
frames on `/run/cerastream/preview.sock`, bridged to the browser WS by CeraUI
(ADR-0002 §5). The WebRTC (remote) tier carries SDP/ICE here. New capability.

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
against the RK3588 factory policy. A rejected factory fails with the stable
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
});

export const switchAudioResultSchema = z.object({
  active_audio_input: z.string(),
  mode: inputModeSchema,
});
```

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
program running and the old secondary eligible for the normal rejoin loop. Any
delta carrying another field follows the full transaction below.

Explicit `composition: null` disables composition through that full transaction:
teardown, rebuild the ordinary switching graph, then the PLAYING/production gate.
Omission preserves the live mode. Serde must preserve null as a distinct delta,
not collapse it into omission. A failed replacement uses the same known-good
rollback as other graph changes; an acknowledgement alone never claims applied.
This nullable binding correction is prepared as package **2026.9.8**, with schema
version 0.18.0 unchanged. Consumers must verify the published `bindings-v2026.9.8`
artifact, then import its exported `ChangeConfigParams` rather than shadowing it.
The npm package does not ship the engine binary implementing the transaction.

```ts
export const changeConfigParamsSchema = z.object({
  pipeline: z.string().optional(),        // new profile name
  resolution: z.string().optional(),      // "WxH" pixels, e.g. "3840x2160"
  framerate: z.number().optional(),       // fps, e.g. 29.97
  codec: videoCodecSchema.optional(),     // new egress video codec
  input_id: z.string().optional(),        // new active input device
  input_mode: captureDeviceKindSchema.optional(),
  composition: compositionConfigSchema.nullable().optional(), // null disables; absent preserves
}).refine((d) => Object.keys(d).length > 0); // empty delta ⇒ params.invalid

export const configChangePhaseSchema = z.enum([
  "applying", "applied", "reverted", "rollback_failed",
]);

export const changeConfigResultSchema = z.object({
  attempt_id: z.string(),                 // correlates with every config-change event
  phase: configChangePhaseSchema,         // the TERMINAL phase reached
  state: streamStateSchema,               // streaming for applied/reverted, idle for rollback_failed
  reason: z.string().optional(),          // machine-stable cause on a non-applied phase
});
```

**Ok vs error.** The response is `Ok` for every phase the transaction actually
reached — including `rollback_failed`, which is an honest terminal outcome, not
an RPC fault. A Tier-1 error is returned ONLY when the transaction never started
(`cerastream.state.not_streaming`, `cerastream.state.already_streaming` for a
concurrent change, `cerastream.params.invalid`), so a caller can distinguish
"nothing happened" from "something happened and here is what".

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

**Rollback, exactly once.** The rollback target ("known-good") is the last
config that satisfied that same gate *this process lifetime*; it is held in
memory and never persisted, because a config that was good on the last boot
(different cable, different camera) is not proven on this one. If no config has
ever satisfied the gate, a failing change goes STRAIGHT to `rollback_failed` —
restarting against never-proven params would be a second guess dressed up as a
recovery. Otherwise the known-good config is restarted **once**; if that also
fails the engine goes Idle and says so. There is no retry loop: one would hold
the capture device hostage and destroy the bound below.

**DECLARED WORST-CASE TRANSACTION BOUND — 65 000 ms.** Every phase carries a
deadline, including teardown (previously unbounded), so the whole transaction is
bounded and a client can size its own timeout from a published number rather than
guessing. A `stop` issued mid-change shares the lifecycle mutex, so it queues
BEHIND the transaction and resolves within this same bound.

| phase | ms | bounded by | dominates |
|-------|---:|------------|-----------|
| `teardown` | 5 000 | explicit timeout on the ordered unwind | previously UNBOUNDED |
| `build` | 8 000 | the graph builder's preflight budget | `GOP_PROBE_MAX` = 4 000 ms |
| `connect` | 8 000 | `SRTO_CONNTIMEO` per transport role | SRTLA feed connect = 6 000 ms |
| `play` | 6 000 | the PLAYING state wait in the start path | 5 000 ms |
| `gate` | 3 000 | the outcome-gate window | `DEFAULT_STALL_MS` = 3 000 ms |
| **one start** | **25 000** | build + connect + play + gate | |
| **one attempt** | **30 000** | one teardown + one start | |
| **worst case** | **65 000** | **3** teardowns + **2** starts | |

The worst case is `3 × teardown + 2 × start`, not the intuitive `attempt × 2`.
A transaction runs at most two start attempts (the replacement and the single
rollback) but **three** teardowns: the live session, the failed replacement, and
the failed rollback session. That third unwind is not optional — a rollback
session that reached PLAYING but failed the gate is still committed, and dropping
it without the ordered unwind would leave its control threads running and its
pipeline out of NULL, so the capture device would never be released.

`build`/`connect`/`play` have no timer of their own: they are declared to DOMINATE
the internal budget that already bounds them, because cancelling a half-built
pipeline would abandon a PLAYING graph still holding the capture device — strictly
worse than the overrun such a timer would prevent. The engine asserts each
domination at test time and logs the bound at boot, so shrinking an upstream
budget fails the build rather than silently invalidating the published number.

A **teardown**-deadline overrun is special: it is a terminal supervisor escalation
published as `phase:"rollback_failed"` with the distinct `reason:"teardown_timeout"`.
The engine could not prove the old session released its devices, so it refuses to
build a replacement (which would race the first for the same capture hardware) and
goes Idle instead.

---

## Events (server → client notifications, after `subscribe-events`)

All events are `{ jsonrpc, method:"event", params:{ type, seq, … } }`.

| `type` | Trigger | Key fields |
|--------|---------|-----------|
| `status` | stream state change + heartbeat; egress-spool buffering transition / disk-usage warning; resolved encode | `state`, `streaming`, `active_input?`, `active_profile?`, `buffering?`, `spooled_bytes?`, `data_headroom_bytes?`, `disk_warning?`, `active_encode?`, `preview_encoder_realized?` |
| `switch` | active input changed (manual or failover) | `active_input`, `mode`, `reason`, `media_class?` |
| `device` | `GstDeviceMonitor` hotplug | `change: "added"\|"removed"`, `device` |
| `bitrate` | adaptive controller adjusted encode bitrate | `current_bitrate`, `max_bitrate` |
| `srt-stats` | periodic transport stats | `rtt_ms`, `send_buffer`, `pkt_loss` |
| `error` | runtime error (replaces stderr scraping) | `code` (Tier 2), `reason?`, `source` |
| `preview` | preview session lifecycle | `session_id`, `phase` |
| `audio-level` | always-on audio meter (ADR-0007) | `source?{identity?,owner}`, `channels?`, `rms_db?[]`, `peak_db?[]`, `floor_db?`, `unavailable?`, `reason?` |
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
graph, so they differ exactly when a `hardware` request fell back — and
`fallback_reason` then says why, in the same `code`-tagged vocabulary
`reload-config` uses. `property-failure` always names the property, which is the
difference between "hardware preview is broken" and "this image's encoder plugin
does not take `rc-mode`". A board with no capability never "fell back" — it never
offered the toggle — so it reports no `selected_element` and no `fallback_reason`.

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
});
```

The additive (Todo 9) `config-change` topic reports one `change-config`
transaction. Exactly one `applying` is published at entry, then exactly ONE
terminal phase for the same `attempt_id` — which the RPC result also echoes, so a
caller that missed an event can still correlate. A terminal phase is published
only after the outcome gate resolved, so `applied` means "PLAYING and frames
actually advancing", never merely "PLAYING":

```ts
export const configChangeEventSchema = z.object({
  type: z.literal("config-change"),
  seq: z.number().int().nonnegative(),
  attempt_id: z.string(),                 // same id the change-config result carries
  phase: configChangePhaseSchema,
  reason: z.string().optional(),          // absent on applying/applied; "teardown_timeout"
});                                       // marks the terminal supervisor escalation
```

A level event carries `source`/`channels`/`rms_db`/`peak_db`/`floor_db` and omits
`unavailable`; an `unavailable` event carries `unavailable: true` + `reason` and
omits the level fields. The lease ownership FSM behind the topic — the acknowledged
sidecar↔streaming handoff, the generation fence, the bounded timeouts, and the
`audio.mode` matrix — is specified in ADR-0007. The meter is throttled to ≤10 Hz.
On subscribe, the server hydrates a late subscriber with one snapshot (the last
known level, or an `unavailable` event when no owner is live).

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
| `cerastream.device.not_found` | -32003 | `switch-input` unknown `input_id` |
| `cerastream.audio.device_not_found` | -32006 | `switch-audio` unknown `audio_input_id` |
| `cerastream.bitrate.out_of_range` | -32004 | bitrate outside `[min,max]` |
| `cerastream.preview.unsupported_tier` | -32005 | preview tier not available |
| `cerastream.internal` | -32603 | engine-internal failure |

These nine are the `rpcErrorCodeSchema` enum; new members are additive only
(`audio.device_not_found` was added with `switch-audio`, schema MINOR bump).

#### Protocol-tier codes (reserved range, NOT in the application enum)

Framing/handshake faults reuse the JSON-RPC **reserved** numeric range with a
descriptive `error.data.code` string. They are *not* members of `rpcErrorCodeSchema`
(the envelope's `error.data.code` is any `z.string()`), so they validate against
`rpcErrorSchema` without touching the frozen application enum or the contract-count
guard. Adding one is additive — it never bumps the npm major.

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
field, or event topic changes. Prepared bindings version: `2026.9.11` — **not a
publication receipt**. Publish/tag before a consumer reads the new fields.

**Engine status, 2026-09-23.** The wire shape above is unchanged; two sentences
in it describe a state that has since passed. The engine now implements standby,
the three suspension kinds and the opt-in adapt policy, so `advertised_features`
no longer withholds `capture-standby` and `failover-rate-policy`: both tokens
are emitted at runtime, and a test asserts them present. The derived
`INTERNAL_TRANSITION_WORST_CASE_BOUND_MS` is asserted equal to both the
`change-config` bound and the IPC constant by `engine/tests/internal_transition.rs`.
Every producer of the `capture` block is host-verified only; the bindings remain
prepared, not published. Contract per producer:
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

The same unpublished schema/package line additionally exposes the existing RAM-ring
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
at 8 and `EVENT_TOPICS` at 9. Prepared npm version: `2026.9.10`. Publish the
bindings before any consumer pins them; a local link is not a substitute.

### 0.19.0 — identity-based raw video classification

`CaptureDeviceKind` adds `raw_video` (uncompressed video without a supported
identified raw path) and `unknown` (no usable capture format). Existing `camlink`
remains, now requiring USB `0fd9:0066` and corroborating card identity. Neither new
value is a selectable capture mode. Prepared npm version: `2026.9.9`.
Old closed-enum validators reject these values: publish bindings and update both
CeraUI consumers before deploying the emitter. See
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

Bindings export the schemas and inferred `SessionSwitchTargetKind`,
`SessionSwitchTarget`, `ListSwitchTargetsParams`, `ListSwitchTargetsResult` through
the package root and `dist/session-switch.js`; `client.listSwitchTargets()` parses
the response. Schema constants advance together from `0.17.0` to `0.18.0`.
Package **`2026.9.6`** carries this schema; `2026.9.5` carries `0.17.0`.
Release/publish must precede any consumer pin. No local link is a valid substitute.

| Version | Change |
|---------|--------|
| `0.21.0` (prepared package `2026.9.11`) | Optional capture status/suspension/transition/active source/retime block with open output tokens and isolated malformed-block recovery; optional source-mode fields on switch targets; closed policy inputs; two new catalog tokens withheld until supported; shared 65 s internal-transition bound. |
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

The Rust IPC server (`crates/cerastream-ipc`) and these bindings agree on the exact
wire bytes through a shared corpus. `crates/cerastream-ipc/tests/conformance.rs`
serializes a canonical sample of every message (params + result), all nine events,
and the three envelope shapes into `bindings/typescript/fixtures/ipc/` plus a
`manifest.json` index, asserting each round-trips on the Rust side. The bindings test
`tests/ipc-conformance.test.ts` then parses every fixture against the matching Zod
schema — so a drift on either side fails CI in **both** languages over the **same**
bytes. The fixtures are generated, deterministic, and committed; never edit them by
hand — re-run `cargo test -p cerastream-ipc` to regenerate.
CI also runs that generator followed by
`git diff --exit-code bindings/typescript/fixtures/ipc/`, so a serde/Zod change
whose committed fixtures are stale fails closed.
