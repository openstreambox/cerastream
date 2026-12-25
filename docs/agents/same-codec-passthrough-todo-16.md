<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

## SAME-CODEC PASSTHROUGH (Todo 16) [EXISTS]

A same-codec passthrough graph muxes a compressed UVC capture straight into the
program with **no decoder and no encoder** — `source → h26xparse(config-interval=-1)
→ queue → mpegtsmux → appsink` (`graph::build_passthrough`). It replaces today's
mandatory decode→re-encode for the H.264-device→H.264-output (and H.265→H.265) case.
Two coordinated layers plus a schema contract:

- **(A) Codec-matched capture** — for the dual-codec `libuvch264src` device the
  engine picks the capture format matching the requested output codec
  (`libuvc_matched_kind`): output H.265 + device offers H.265 ⇒ capture H.265; output
  H.264 + device offers H.264 ⇒ capture H.264. This eliminates a CROSS-codec transcode
  and enables passthrough. When the device offers only one compressed codec, that one
  is used (a genuine cross-codec transcode if it differs from the output).
- **(B) Passthrough SESSION MODE** — a real `SessionMode { Transcode | Passthrough }`
  (`Session::mode`). In `Passthrough`: the encoder handle is `None`, there is no
  `fallbackswitch`/test-pattern fallback leg (a source failure was a typed session
  error, never a silent pattern switch — **superseded 2026-09-23, host-verified:**
  the source, parser and queue are named `passthrough:<input_id>:<n>`, an
  attributed failure of the session's own input runs an internal transition to a
  transcode session with `video_passthrough` off whose zero-playable start admits
  the black standby leg, `capture.suspension.kind = passthrough_source_absent`,
  with the lost camera degraded in it, so the ordinary rejoin brings it back,
  and the same input committed and stable for 3 s resumes passthrough; a resume
  whose realized mode is transcode is a FAILED resume, three failures leave the
  transcode session suspended with one notice; an unattributable error still
  surfaces; see "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §3), the
  adaptive-bitrate thread is NOT started while the
  BUS watch (error/EOS) IS (`spawn_threads` split), every `switch-input` fails with the
  ONE machine-stable typed reason `passthrough-restart-required`, `set-bitrate` and any
  bitrate-bearing `reload-config` return the typed non-applied result
  (`bitrate_control: "source-fixed"` + `reason: "passthrough"`), and streaming preview
  is unavailable (no encoder to tap) — the preview server reports `passthrough-active`.
  With no `Leg` to record it on, the session holds its camera as
  `Session::passthrough_camera`, so `list-devices` keeps it while its own open hides
  the v4l2 node.
- **(C) Passthrough↔adaptive-bitrate policy** — config `video_passthrough:
  "auto"|"force"|"off"|"on"` on `start` (additive; absent ⇒ `auto`). Only `on`
  (0.32.0, feature `video-passthrough-on`; the operator's explicit opt-in, owner
  decision 2026-12-14) passes through: ONLY when adaptive bonded bitrate is inactive
  (fixed-bitrate session) AND eligibility holds, else it RESOLVES TO TRANSCODE
  (codec-matched, same-codec) naming why. `auto` and `force` evaluate the static and
  adaptive gates for their reason, never probe, and transcode (`passthrough-off`):
  released CeraUI sends `auto` on every Start and a saved `force` as it is. `off` =
  always transcode, no gates. No value fails a Start. Eligibility gates (`static_passthrough_eligibility` + the
  `decide_passthrough` matrix): same codec, overlay off (an explicit request only:
  `start` has no overlay field and the transcode graph's default `textoverlay` draws
  no text; until 2026-12-14 the gate read an absent overlay as on, so no Start ever
  reached passthrough), requested caps ⊆ device caps,
  compressed UVC kind, AND a MEASURED keyframe-cadence preflight — static caps cannot
  authorize passthrough, so `probe_gop` runs a bounded (≤4 s) parse-only capture and
  classifies ELIGIBLE (keyframe interval ≤ 2 s) / INELIGIBLE (`gop-too-long`) /
  UNKNOWN (`gop-unknown`), fail-closed. It opens only what a capture leg would: the
  listed `input_id`, in the `input_mode` family. That open also takes the camera's row
  out of discovery until well after the close, so the rest of the Start never asks
  discovery alone for it: passthrough streams `ResolvedEncode::probed`, and a transcode
  builds its legs from `Engine::start_cameras`. `on` × {ineligible,unknown} ⇒ transcode
  (logged); `off`/`auto`/`force` ⇒ probe not run. A probe whose camera does not
  confirm its close within `RELEASE_WAIT` (250 ms) waits for that close
  (`CaptureRelease::settle`, at most `GOP_PROBE_MAX` more and never past the build
  budget) and transcodes
  (`camera-close-slow`), as a Start did before the probe; a camera still open after
  that is the Start's real failure. Each video probe of a camera
  waits the same way, up to `PROBE_CLOSE_WAIT` more and never past the build budget. Probe duration + outcome are reported in `active_encode`;
  a passthrough session's `active_encode.resolution`/`framerate` are the mode the
  probe read from the capture's fixed caps (`probe::caps_mode`, the camera's own
  when no size was requested), never the request's `640x480` fallback.
- **Schema (additive, 0.5.0)** — `start.video_passthrough`; `active_encode.passthrough`
  + `gop_probe_outcome` + `gop_probe_ms`; `set-bitrate`/`reload-config` result
  `bitrate_control` + `reason`; `get-capabilities.features` (fail-closed negotiation —
  `video-passthrough` was the SOLE token at 0.5.0; the set has since grown additively
  to `ENGINE_FEATURES = ["video-passthrough", "input-mode", "audio-pcm-spec",
  "pipewire-capture"]`, and the last of those is emitted only when the running
  configuration supports it — see "PIPEWIRE CAPTURE IS A CONFIGURATION, SO ITS TOKEN
  IS TOO").
  MJPEG/raw/network graphs are UNCHANGED
  (decode+encode mandatory). The npm binding was committed but **NOT published** at this point; the contract
  first reached the registry in `2026.7.3` (published 2026-07-22, schema `0.8.0`).

Anti-patterns: never passthrough with overlay on or a forced scale/rate change; never
let the adaptive-bitrate loop silently think it adapted during passthrough; never pass
through on any value but `on`; never fail a Start because a camera cannot pass
through; never add elements to the MJPEG/raw graphs; do not
implement UVC XU bitrate control (the documented future unlock for adaptive passthrough
— gstlibuvch264src has no bitrate property today).

