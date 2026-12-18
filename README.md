# cerastream

**Losing a camera mid-stream no longer stops the stream (2026-09-23, host-verified).**
If every real camera drops out during a live session, the engine switches to a
black frame and keeps the SRT stream and any recording alive at a low bitrate
instead of raising an error or restarting into idle. It never substitutes a
test pattern. Status reports `capture.state = standby` and the moment any camera
comes back the picture returns. A camera that is slow to return is no longer
written off after five quick retries: the engine keeps probing on a slowing
schedule (2, 4, 8, 16, then every 30 seconds) for the whole session, and a real
replug restarts the quick retries. The camera you chose is put back on air only
after it has been stable for three seconds, so a flapping cable cannot make the
picture flicker between sources. Starting a stream with no working camera still
fails with a typed error; this changes what happens after the stream is up.

The two session modes that have no built-in fallback get one of their own. A
picture-in-picture composition that loses its main HDMI source freezes its
output for up to two seconds (the compositor genuinely has no primary frame
during that window), then streams the second camera full-frame. The main
source reclaims PiP after it is back and stable. A same-codec
passthrough session that loses its camera switches to a black transcode session
and returns to passthrough once the same camera has been stable for three
seconds. Both are bounded (three attempts, then the fallback stays with a single
notice), both leave your saved configuration untouched, and neither is reported
as a config change. A backup camera that cannot match the session's resolution
or frame rate now opens at the best mode it really has and is retimed into the
stream, and status tells you so (`active_source`, `retime`). If you would rather
the stream follow the backup's real mode, set `failover_rate_policy: "adapt"`;
the engine will rebuild at that mode after five seconds on the backup and
restore your configured mode when your camera returns. Manual switches never
trigger this. All of it is host-tested against a 29-scenario failure matrix; no
board has run any of it. An earlier design kept the composition picture
black-with-overlay (instead of frozen) during that two-second window through an
in-graph floor; its board-verification row came back OWED (no board access at
all) and was reverted per the project's own floor decision rule — see
[capture-leg resilience §11](docs/notes/capture-leg-resilience.md#11-internal-transitions-and-suspensions).
See
[capture-leg resilience §9 to §12](docs/notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture).

The [capture-failover wire contract](docs/adr/schema.md#0210--capture-standby-suspension-and-backup-source-modes)
is prepared at schema `0.21.0` with npm bindings `2026.9.11`: optional capture
health/status, real switch-target source modes, and a sender-owned retime/adapt
policy. The engine advertises the `capture-standby` and `failover-rate-policy`
feature tokens at runtime, but the binding is not yet published; publish it
before any consumer reads these fields.

Session status exposes `active_encode.skip_to_live`, the existing count of RAM
backlogs that lost media because it was too old to arrive in time. It remains
available after missed heartbeats without counting journal lines; it is not a
count of outages or lost frames. Missing means unknown, and session replacement
resets it. This is an additive diagnostics improvement, not an ADR-0009
recovery fix. See [the counter
contract](docs/notes/skip-to-live-observability.md).

Raw-only capture nodes are no longer assumed to be Elgato hardware. The additive
`raw_video` classification remains visible without promising a capture pipeline;
`camlink` requires USB and card identity. See the
[classification contract and rollout warning](docs/notes/uvc-raw-classification.md).

The sole streaming engine (Rust). It replaced the legacy C `ceracoder`, which was fully retired on 2026-06-11 (repo retained on GitHub for history). It captures video,
encodes it, and ships an MPEG-TS stream off the device over a bonded SRT path. It
runs as a long-lived `systemd` service (`cerastream.service`) and is driven by
CeraUI's backend over a structured JSON-RPC control plane.

ADR-0009 link-drill numbers are fixture-bound measurements, not universal
symmetric percentage targets. The [September Rock recovery analysis](docs/notes/transport-drill-20260919.md)
separates the clean packet-arrival floor, existing skip-to-live journal events,
and the watchdog's last-ping-relative deadline. It changes no runtime policy and
does not grant the convergence plan a timing PASS.

> **Status:** first boot (Task 29). All six crates are wired: the `cerastream` bin
> implements `cerastream-ipc::EngineControl` (`src/engine.rs`), composing the live
> program graph (`videotestsrc` legs → `fallbackswitch` → HAL encoder → `mpegtsmux` →
> `appsink` → `dyn Transport`/libsrt FFI) with the 20 ms bitrate loop and the JSON-RPC
> control plane. An end-to-end lifecycle test streams real SRT into `srt-live-transmit`
> for 60 s with a live bitrate change and an A→B input switch, exiting clean with an
> ffprobe-clean file. See `crates/cerastream/src/engine.rs` and `tests/e2e_stream.rs`.

## Workspace

Six crates (the approved set — see [`docs/CRATES.md`](docs/CRATES.md)):

| Crate | Kind | Responsibility |
|-------|------|----------------|
| `cerastream-core` | lib | Programmatic GStreamer graph + `fallbackswitch` input switcher + appsink callback + source builders & `GstDeviceMonitor` hotplug discovery |
| `cerastream-hal` | lib | `match`-only encoder selection (no dynamic plugin loading) |
| `cerastream-transport` | lib | `Transport` trait + libsrt FFI (ADR-0001) |
| `cerastream-bitrate` | lib | 20 ms bitrate-control loop (adaptive / AIMD / fixed) |
| `cerastream-ipc` | lib | JSON-RPC 2.0 / NDJSON control plane + preview socket (ADR-0002) |
| `cerastream` | bin | Entry point: wires the crates, runs `cerastream.service` |

## Build & test

```bash
cargo build              # build the whole workspace
cargo nextest run --all  # primary runner — unit tests + golden-fixture integrity guard
cargo test --all         # fallback runner (also covers doctests; nextest does not)
cargo clippy -- -D warnings
cargo fmt --check
scripts/check_unwrap_audit.sh  # cfg(test)-aware production unwrap gate
```

The [host memory-cycle gate](docs/notes/host-memory-cycles.md) checks creation/free
balance after every synthetic stream stop and must reject planted retention.
`python3 scripts/check_memory_cycles.py check <fresh-output-dir>` runs the CI
contract; `measure` runs the historical fixed 20/320-cycle allocator comparison.
Linux/glibc now defaults to periodic free-page reclamation, without changing arena
counts or allocation thresholds; `CERASTREAM_ALLOCATOR_POLICY=system` opts out.
See [allocator maintenance](docs/notes/allocator-maintenance.md) for the cadence,
cost instrumentation, and outstanding OPi hardware gate. RSS is not ownership
proof, and no board row or resident-byte budget is approved by the host check.

The workspace Clippy table carries a bounded six-lint pedantic/nursery subset; it
does not enable either group wholesale. The complete discovery list, selection
rationale, production `unwrap`/`expect` audit, and dead-code/dependency sweep are in
[`docs/notes/static-quality-audit.md`](docs/notes/static-quality-audit.md).

RK3588's first-party `mpph264enc`/`mpph265enc` expose `bitrate` in bits/second;
the HAL keeps that property name separate from the `venc_bps` lookup handle so
runtime writes retain raw-bps scaling.

Transport feedback already drives that write: the engine's 20 ms loop reads the
local SRT socket through `Transport::stats()`, converts it to `LinkStats`, and
steps the existing adaptive controller. Host seam tests verify that simulated
send-buffer/RTT pressure lowers the real x264 encoder property and that it rises
again after pressure clears, within the live atomic bitrate bounds. This is
property-level host evidence, not board validation or measured network throughput.
The [feedback verification note](docs/notes/transport-bitrate-feedback.md) records
the existing wiring, ACK limitation, and mutation-RED evidence.

The primary test runner is [cargo-nextest](https://nexte.st) (`cargo install
cargo-nextest --locked`): it runs test binaries in parallel and is configured in
[`.config/nextest.toml`](.config/nextest.toml). Timing-sensitive engine soaks and
tests that enumerate or open real host ALSA capture PCMs share a single-threaded
group; only the timing-sensitive soaks retry. `cargo test --all` is the documented
fallback and the doctest path. Same run set in both — see `AGENTS.md` "BUILD".

The two long lifecycle soaks (`tests/e2e_stream.rs`, `tests/store_and_forward.rs`)
honor `CERASTREAM_E2E_SECS`: PR CI sets a short value (`5`) for a fast gate, release
CI leaves it unset for the full 60 s soak. The env var only shortens deliberate soak
sleeps — every assertion runs in both modes (see `AGENTS.md` "Soak gating").

The release `.deb` is built **inside `debian:${TARGET_SUITE}-slim`** on a native-arch
runner, not on the runner's own Ubuntu: the device rootfs is trixie (glibc 2.41) and
the runner's userland is its own, so a natively-linked engine can import symbols the
board cannot resolve. The suite, its GLIBC floor and the ABI-matched `gst-plugins-rs`
pin all live in [`ci/cross/target-suite.env`](ci/cross/target-suite.env) and reach the
job's `container:` through a `resolve-suite` prepare job's outputs. After the build,
[`ci/check-glibc-floor.sh`](ci/check-glibc-floor.sh) inspects both shipped ELFs and the
`.deb` declares `libc6 (>= <floor>)`. A `workflow_dispatch` run with `publish: false`
validates the whole path — build, gate, package, smoke — without tagging or releasing.
See [`ci/cross/README.md`](ci/cross/README.md).

The workflow cache contract is checked by `bash tests/ci/workflow-cache-contract.sh`
in the Rust CI gate. Bun-installing jobs cache `~/.bun/install/cache` by the Bun lockfile;
Rust jobs cache the Cargo registry, Cargo git checkout, and build targets. The release
matrix caches only compressed Cargo dependency stores and reusable release dependency
artifacts, capped together at 1 GB per lane. Serialized pre/post-release maintenance
evicts least-recently-used caches to 7 GB, reserving the two-lane matrix below GitHub's
10 GB repository quota. Entries remain separated by architecture, compiler fingerprint,
the CeraLive SRT build contract, and the immutable `gst-plugins-rs` source commit. The
aarch64 cross-build uses BuildKit's GHA layer cache. Release cache eviction remains
dispatch-only and grants Actions write permission only to its two quota jobs.

Release provenance is fail-closed too. The workflow accepts only canonical `main`,
carries one validated full SHA through every build checkout and the binary's
`CalVer+short-SHA` stamp, atomically claims a protected Git tag at that commit, and
refuses any existing release before the claim and again before upload. The GitHub
Release stays draft until tag identity and every downloaded asset byte match the build;
after publication, immutable-release enforcement and a final tag check precede APT
dispatch. Container lanes persist Git trust for exactly the mounted checkout after
`actions/checkout` restores its temporary `HOME`, then reassert that `HEAD` equals the
validated SHA before Cargo runs. A release build can no longer fall back to
`+unknown`. The historical `v2026.8.6` mismatch, repository policy, failure cleanup,
and positive/negative tests are documented in
[`docs/notes/release-integrity.md`](docs/notes/release-integrity.md).

The TypeScript bindings (`@ceralive/cerastream`, the public IPC contract) build and
test with the exact Bun **1.4.0** runtime declared in their `packageManager` field:

```bash
cd bindings/typescript
bun install
bun run lint
bun run typecheck
bun test
bun run build
```

Audio backend selection is additive on the control contract. `start.audio.backend`
can override persisted `[audio] backend` for one session; absence keeps the persisted
value. `reload-config.audio.backend` records the next-session value and reports
`applies: "next-session"`. While idle, the engine immediately restarts its owned
backend-bound device monitor, clears and reseeds the registry, and waits for bounded
initial enumeration before acknowledging. While live, the current graph and monitor
stay untouched until the next session. `get-capabilities.audio_backends` reports the
factory-supported values and effective active backend. An unavailable PipeWire
selection still fails typed; no ALSA fallback is attempted.

`get-capabilities.encoders[]` is the engine-owned per-codec encode ladder. Each
entry states its maximum resolution/framerate, accepted normalized pixel formats,
and the `4k60` qualification gate. On an identified Orange Pi 5 Plus, H.264 High
and H.265 Main are `measured` for the item-28 31-minute Sony FX30 HDMI recordings:
3840×2160 at 60000/1001, normalized NV12, 8-bit encode. Exact 60/1, Rock and other
boards are not qualified; unknown board identities and other platforms remain
`untested`. These are independent media-decode passes, not harness passes or a
claim about the currently installed stack. See the
[qualification evidence and limits](docs/notes/4k60-qualification.md).
Unsupported codec and selected capture-format requests are
ParamsInvalid refusals prefixed `codec-unsupported` or
`input-format-unsupported` and name the rejected value.

## Versioning

Engine `2026.9.4` combines the canonical `gstreamer1.0-libuvcsrc` dependency
correction (#168) with honest forced-IDR event delivery and acceptance (#169).
Bindings `2026.9.7` correct the refusal-result validator; consumers must upgrade
from `2026.9.6` to parse `applied:false`. Schema `0.18.0` is unchanged.

CalVer (`YYYY.MINOR.PATCH`), mirroring the CeraUI Debian package convention
([`CeraUI/docs/APT_VERSION_CONTROL.md`](../CeraUI/docs/APT_VERSION_CONTROL.md)). All
workspace crates share one version in `[workspace.package]`; the npm bindings package
tracks the IPC schema version separately (ADR-0002 §4).

## Service & supervision

A timed-out live configuration change no longer abandons its old session's
cleanup. Until release completes, a new stream is refused as already streaming,
preview requests report `device-busy`, and capture-sensitive configuration remains
fenced. Late successful cleanup is reclaimed by supervision; a failed or permanently
wedged cleanup withholds watchdog pings so systemd remains the restart authority.
The reported `rollback_failed` / `teardown_timeout` result and transaction deadlines
are unchanged. See [session retirement](docs/notes/session-retirement.md) for the
host reproduction and the distinction between wire Idle and released resources.

cerastream runs as `cerastream.service`, a systemd `Type=notify` unit
([`packaging/systemd/cerastream.service`](packaging/systemd/cerastream.service),
`WatchdogSec=90`, `Restart=on-failure`). `cerastream run --config <toml>` brings up the
JSON-RPC control plane (`control.sock`) and the engine behind it, sends `READY=1` once
the control plane is up **and the initial capture-device enumeration has settled** (so a
restarted engine is not merely bound but immediately usable — `list-devices` is complete
and a `start` resolves real hardware on the first call; bounded at 2 s, never blocking
boot), and pets `WATCHDOG=1` on a fixed cadence **gated on frame
liveness** while streaming (the zombie-encode detector in
[`crates/cerastream-core/src/liveness.rs`](crates/cerastream-core/src/liveness.rs),
ported from `ceracoder/src/gst/frame_liveness.c`) — healthy while idle only when no
program-session retirement is outstanding.
Withheld attempts remain rate-limited to the normal cadence, but the first transition
back to watchdog-healthy bypasses that cadence and pets systemd immediately. This keeps
an acknowledged stream stop from inheriting the previous stalled stream's deadline. On
`SIGTERM` it tears down in order (IPC stop → pipeline NULL → transport close →
`STOPPING=1`) and exits 0. When frame production stalls mid-stream the ping is withheld,
so systemd — the sole restart authority — kills and respawns the process; a `kill -9`
leaves a stale `control.sock` the restart clears on bind. The engine assembly lives in
`crates/cerastream/src/engine.rs`, the run lifecycle in `src/run.rs`, and the supervision
primitives in `src/{notify,watchdog,supervise}.rs`.

The unit is `KillMode=process`, deliberately not `mixed`: `mixed` SIGKILLs everything
left in the unit cgroup once the main process is gone, and libuvc's kernel-driver
reattach helper — the out-of-process repair that hands the UVC interfaces back after
an uncatchable exit — lives in that cgroup. Killing it mid-repair left the camera
bound to no driver until a physical replug. The engine forks no child processes of
its own, so `process` gives up no cleanup. Reproduce without hardware with
[`packaging/tests/killmode-helper-survival/`](packaging/tests/killmode-helper-survival/).

The Debian package always seeds `/etc/cerastream.toml` and the systemd unit always passes
it to `run --config`; omitting the argument is reserved for simulation-only test smokes.

**Encoder restart observability (2026-09-19):** the Rockchip MPP encoder already
recovers from a runtime fault by recreating its MPP context, and has published a
read-only `encoder-restarts` counter for it all along — but the engine never read
it, so a real hardware fault on a shipped board was recovered from and left no
trace anywhere in the product. `status.active_encode` now carries
`encoder_restarts` and `kernel_faults`, polled from the live element on the
existing 2 s liveness heartbeat (the properties emit no `g_object_notify`, so a
poll is the only way to see them), and every rise logs a greppable `WARN
encoder-restart:` line naming the exact new count and the delta. Only an increase
is reported: the absolute value starts at `0` and says nothing alone. Absence is
an answer rather than a zero — a passthrough session, a software encoder and a
plugin predating the counter all report the field ABSENT, while `Some(0)` is the
positive claim "asked, and has not restarted". `kernel_faults: 0` is weak
evidence on purpose: the plugin's fault bridge is opt-in
(`GST_MPP_FAULT_BRIDGE=1`) and ships OFF, and this change does not alter that.
Schema `0.20.0`, bindings prepared as `2026.9.10`. Host-verified only — no RK3588
is present in this environment, so the real `mpph265enc` has not executed this
code. See `AGENTS.md §THE ENCODER RESTART COUNTERS ARE READ NOW` and
[`docs/notes/encoder-restart-observability.md`](docs/notes/encoder-restart-observability.md).

**Stop tail (2026-09-19):** a stopped stream ended mid-access-unit, so the final
access unit of a recording was damaged — `ffmpeg -xerror` exited 183 with
`corrupt input packet`, the H.264 decoder reported `error while decoding MB x y`,
and an AAC tail reported `Input buffer exhausted before END element found`.
Three sites in the teardown discarded already-encoded bytes: the NULL transition
sent no EOS so `mpegtsmux` never flushed its final packet, closing the catch-up
ring abandoned whatever was still queued, and `srt_close` ran under libsrt's
LIVE-mode `SRTO_LINGER = {0,0}` and dropped the send buffer. Each now has a
BOUNDED drain in front of it — EOS-to-appsink (600 ms), ring backlog to zero
(150 ms), `SRTO_SNDDATA` to zero (300 ms) — because the same unwind runs inside
the published 5 000 ms `change-config` teardown budget. `SRTO_LINGER` is
deliberately not set: its `l_linger` is integer seconds, it applies to every
close including the reconnect path where discarding is correct, and it waits on
the counter `SRTO_SNDDATA` already reports. On a Rock 5B+, 11 of 24 sessions
ended mid-AU before the change and 0 of 20 after, across both codecs; the cost is
136–304 ms of EOS flush, which is the encoder handing back frames that were
previously discarded (delivered media per stop rose 82–107 ms), and the
`change-config` transaction stayed at 47 % of the 1.991 s live-switch reference.
Each teardown logs one `teardown: stop tail eos=…/ring=…/sndbuf=…` line. See
`AGENTS.md §THE STOP TAIL`.

**Robustness fixes (2026-06-19):** the transport layer and engine received five hardening
changes. Transport lifecycle: both the RIST (`rist.rs`) and SRT (`srt_transport.rs`)
transports now guard their native handles behind
`parking_lot::RwLock<Option<Arc<Handle>>>` with a dedicated reaper thread; `rist_destroy`
and `srt_close` run only on the reaper, never on the streaming thread, eliminating a
use-after-free race. Engine: when the appsink `tx.send()` fails, the engine now drives an
in-process reconnect via `ReconnectController` (backoff → stop → start, one attempt per
supervision tick so the backoff never starves the watchdog ping or SIGTERM) before falling
back to the watchdog/systemd path; pipeline EOS now publishes
`Event::Status { state: Idle, streaming: false }` instead of being silently swallowed;
and the encoder bitrate is clamped to `max(target, min_kbps, 1)` at all three write
sites so it can never be set to 0. See `AGENTS.md §ROBUSTNESS FIXES` and
`docs/adr/ADR-0001-transport-boundary.md §Transport lifecycle` for details.

**Egress reconnect recovery (host and OPi tested):** the early detector treats advancing
peer ACK/NAK counters as live feedback, even when loss recovery freezes RTT and
cumulative ACK progress. The queue threshold remains unchanged. A detector alarm rechecks the
original socket on every poll, before and after the existing 1000 ms reconnect
deadline. As soon as fresh SRT stats succeed and either the send backlog has reduced or
the peer's ACK/NAK count has moved, streaming resumes on that socket without closing it
or replaying already-sent media. A cut that outlasts the deadline no longer replaces a
socket libsrt still reports connected: it is held, with one pending media chunk offered
every 250 ms so the receiver can report the gap once the line is back, and released on
the same socket when the peer answers. After the deadline a socket whose stats read
fails is replaced at the next poll, and a silent one 3000 ms after the alarm. Dead links retain bounded reconnection.
The 200-packet alarm threshold is unchanged; it is a backlog heuristic, not proof
that libsrt's allocated buffer is full. This fixes the engine amplifying a transient
interruption into a fatal disconnect, not the unmeasured initial Orange Pi
interruption. Both codecs now have clean one-hour HDMI 4K59.94 rows on the same
candidate; an earlier H.265 hour's separate 17-packet late-drop remains recorded.
The board was restored after validation. See the
[recovery policy and regression evidence](docs/notes/egress-reconnect-recovery.md).

**SRT connect timeout (2026-07-27):** `srt::connect` now sets `SRTO_CONNTIMEO`
explicitly instead of inheriting libsrt's 3000 ms caller default, as a **per-role**
budget (`SrtRole::connect_timeout_ms`: `Direct` 3000 ms, `SrtlaFeed` 6000 ms). The
srtla path could not make the default: `srtla_rec` creates the downstream SRT socket
a measured 2.6–2.7 s after registration begins, leaving the real handshake ~300 ms
and failing roughly half of all stream starts with `SRT_REJ_TIMEOUT` (reason 16).
`Direct` keeps the short budget because it waits on no registration step. See
`AGENTS.md §SRT CONNECT TIMEOUT` and
[`crates/cerastream-transport/README.md`](crates/cerastream-transport/README.md).

**libuvc-held devices (2026-07-27):** a UVC-H.264/H.265 capture leg drives its
camera through libuvc, which detaches the kernel `uvcvideo` driver, so the
camera's `/dev/videoN` disappears for the leg's whole life. The engine read that
registry removal as an unplug — tearing the operator's chosen camera out of a
stream it had just started (failing over to another input) and dropping it from
`list-devices`, which CeraUI renders as `Lost` / "Device disconnected" while the
stream is live. A capture leg now records the device it holds, and both presence
decisions union that set over the registry. It is keyed on the leg's resolved
`InputKind` and bound to the leg, never to a model or a device kind, so a
v4l2-driven leg still degrades on a real unplug and a camera with no live leg is
still reported lost. See `AGENTS.md §LIBUVC-HELD DEVICES` and
[`docs/notes/capture-leg-resilience.md`](docs/notes/capture-leg-resilience.md) §7.

**Local preview: warm rejoins and the idle preview's own device (2026-07-27):**
two independent defects behind "the preview only works if you wait 5-10 s before
retrying". First, a consumer that joined an ALREADY-RUNNING preview leg was never
sent the decoder init: `broadcast` does not replay to a late subscriber and a leg
publishes its config once, at start. WebCodecs recovers from the next keyframe;
the MSE tier cannot, so it dropped every fMP4 segment and hung on "Connecting…"
with no error — and the ordinary stop→start re-dial lands inside the 2 s teardown
debounce, which deliberately keeps the leg warm and skips activation. The server
now caches the running leg's config and replays it to a warm joiner, and
subscribes to the bus before activating so a cold start cannot race its own
config. Second, the IDLE preview opens a capture device through libuvc exactly as
a streaming leg does, but it is not a session leg, so `list-devices` reported the
engine's own preview open as an unplug and the camera vanished from the operator's
source list while its preview was on screen. The idle pipeline now records the
device it holds and `list-devices` unions it. See `AGENTS.md §PREVIEW LATE
JOINERS + THE IDLE PREVIEW'S OWN DEVICE`.

**Mid-stream preview: the active-session publisher (2026-07-31):** the warm-rejoin
config cache above did not reach the case that matters most during a broadcast. A
live stream's preview comes from the program tap plus a sidecar `mp4mux` stood up
once per session, and `deactivate` closes a valve rather than tearing it down — so
the publisher outlives the cache clear and has already spent its only `ftyp`+`moov`.
Every MSE dial after the **first one of a stream session** therefore received zero
bytes, forever, with no error to descend on; WebCodecs hid it by rebuilding its
config from the next keyframe. The init now rides the activation itself
(`PreviewActivation::Resumed`), whose lifetime is provably the publisher's, so it can
never describe a muxer that no longer exists. Separately, a tier whose init never
arrives is now told so with a typed `preview-error` instead of being left silent.
See `AGENTS.md §PREVIEW LATE JOINERS + THE IDLE PREVIEW'S OWN DEVICE`.

**Capture-leg bus errors (2026-07-27):** a capture leg that fails AFTER passing its
pre-flight probe now degrades through the same machinery a hotplug vanish uses,
instead of publishing a raw GStreamer error the operator can do nothing about. The
failing leg is attributed from the bus message's source object (every capture-leg
element is named `capleg:<leg-id>:<n>`), torn out of the graph, and recorded in
`Session::degraded_inputs` — which is what hands it to the existing rejoin loop.
Without that record the leg was unrecoverable: the onboard HDMI-RX never leaves the
device registry, so the hotplug teardown that used to be the list's only writer could
never fire for it, and every `switch-input` to the crashed leg answered `device not
found`. Any error not scoped to a leg still surfaces unchanged. A leg that is the
ONLY live capture source used to surface too; since 2026-09-23 it enters black
standby instead (see the top of this file and
[capture-leg resilience §9](docs/notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture)).
See `AGENTS.md §CAPTURE-LEG BUS ERRORS` and
[`docs/notes/capture-leg-resilience.md`](docs/notes/capture-leg-resilience.md) §6.

**Typed capture-probe failures (schema 0.12.0):** a bounded pre-flight distinguishes
caps negotiation failure, a PLAYING source that emits no sample, and a busy capture
device. Degraded runtime notices remain `capture_video_error` with additive optional
`capture_cause`; a rejected `start` carries the per-device causes in
`error.data.capture_causes`. The TypeScript client preserves the complete data object
and exposes `CerastreamRpcError.captureCauses()`. Older bindings strip the additions
without dropping the event or RPC error. `no_signal` is what the former single
`SignalLess` readiness meant; the other two were previously reported under that same
word. See `AGENTS.md §CAPTURE-CAUSE TAXONOMY`.

**HDMI source-change watch: the empty event queue answers `-ENOENT` (2026-09-19):**
the `V4L2_EVENT_SOURCE_CHANGE` watch that wakes HDMI recovery on cable return was
retired on the first poll of every session. `take_changed` accepted only
`EWOULDBLOCK` as "nothing pending" and treated anything else as fatal, but a
non-blocking `VIDIOC_DQEVENT` against an empty queue answers `-ENOENT`
(`v4l2-event.c::__v4l2_event_dequeue()` returns it on `list_empty`, and the blocking
wrapper loops `while (ret == -ENOENT)` around it). The subscription always succeeded;
production journals from a released build carry 303 retirements over three days, one
per session. `-ENOENT` is now accepted too, scoped to that one ioctl on an fd the type
already owns, so a real fault (`ENODEV` and friends) still retires the watch. This
restores "wait for the real signal-return event, then retry immediately" instead of
burning the 5-attempt rejoin budget in 1-3.5 s of cable-out time; it does **not** make
the stream keep producing output during a swap, which is a separate change. See
`AGENTS.md §HDMI source-change` and
[capture-leg resilience](docs/notes/capture-leg-resilience.md).

**Idle-meter delivery confirmation is rolling (2026-08-31):** ADR-0007 §10's two-second
demotion was gated on a lifetime "has ever delivered" flag, so a PipeWire sidecar proxy
that delivered once and then stopped receiving process callbacks was exempt from every
later delivery window — it metered nothing for the rest of the process, emitted no
`unavailable` frame, and recovered only on a service restart. Each valid sidecar sample
now records its timestamp and the window is measured from the later of that sample and
the current ownership window, so an initially unscheduled proxy and a once-working proxy
get the same decision. No lease state, timer constant, or unavailable reason changed.
See `AGENTS.md §THE IDLE METER'S DELIVERY CONFIRMATION IS ROLLING, NOT STICKY`.

### CLI

```bash
cerastream run --config <toml>     # serve the control plane + engine (the systemd unit)
cerastream check-config <path>     # validate a config (TOML or legacy INI); exit 0/1
cerastream migrate-config --in <ini> --out <toml>   # legacy ceracoder INI → native TOML
cerastream --version               # CalVer + git short SHA (e.g. 2026.6.0+7d8eae1)
```

## License

Proprietary — this is a **private** repository (`CERALIVE/cerastream`).
`license = "LicenseRef-Proprietary"` in `[workspace.package]`. No OSS license is
granted; do not publish the engine crates. The IPC bindings package
`@ceralive/cerastream` is published to npm as the public control-plane contract.

## Pipeline graph builder

Named property writes are checked before entering GObject's setter. Read-only
properties and post-construction writes to construct-only properties return
distinct typed rejections instead of panicking, including live bitrate, switching,
composition and preview controls. This does not add construct-time property
support. See [the property-write contract](docs/notes/property-writes.md).

`cerastream-core::graph` builds pipelines programmatically from
`(PlatformProfile, SourceKind, EncodeSpec, Overrides)` — a typed element list with
properties and explicit links (`GraphSpec`), realized into a live `gst::Pipeline`
element-by-element (**never `gst_parse_launch`** in production). Load-bearing
elements are reached by semantic [`Role`] through typed handles (encoder/overlay/
program-sink/delay), not the ceracoder magic element names. The builder covers every
source the TS `PipelineBuilder` lists; audio codec support is recorded in
[`docs/CRATES.md`](docs/CRATES.md) ("Audio codec support (v1)").

On RK3588, capture normalization performs a NULL→READY trial of the
first-party `rgaconvert` element. A passing trial selects the librga DMA-BUF path;
the pre-island V4L2 compatibility path is retired. If the trial fails, capture
is refused with `no_silicon_converter`; RK3588
never falls back to `videoconvert`. Other platforms retain software I420.

The appsink-terminated readiness probe requests RGA-owned DMA-BUF output in a
cloned graph, without changing live caps negotiation with the MPP importer.
This fixes the encoder-less probe's system-memory allocation refusal. The
[allocation regression note](docs/notes/capture-dmabuf-allocation.md) records
the failing-first hardware test and the separate live switch/tee contract.

A separate query-only board characterization confirms inactive-switch refusal,
the tee's NULL-pool response and the closed preview valve's serialized-query
refusal. A session-owned router now obtains fresh, validated program-encoder
proposals for initial and future switch inputs without depending on preview valve
state. Both codecs pass a short real-HDMI/preview-toggle harness, but the H.265
UI trial stalled and hit the watchdog. The stall is now traced to program-appsink
preroll blocked by the unrecovered idle hardware-preview branch, not repeated
allocation queries. Recovery now accepts the linked hardware shape without its
optional converter, and startup requires completed PLAYING rather than an
unfinished async transition. The next board trial delivered 13.947256 seconds of
H.265 media before an SRT/receiver failure. A subsequent unchanged-candidate run
passed both 60-second receiver gates: H.265 3.663 Mbit/s over 64.118 seconds and
H.264 3.730 Mbit/s over 64.100 seconds. Receiver library selection is now explicit,
but the earlier intermittent cutoff has not been causally attributed or fixed.
SMPTE switching remains hardware-unqualified, but its silent starvation now
reproduces and is fixed locally: synthetic frames are timestamped from the
pipeline clock before rate normalization rather than retaining a lagging
frame-count timeline. Both fallback patterns and shared pixel memory are covered
by portable tests. See the [timing investigation](docs/notes/synthetic-fallback-timing.md).
This is not an end-to-end streaming fix yet. The same note records the regression
tests, evidence limits and restoration of the original board engine/config.

The [generated shape catalog](docs/PIPELINES.md) shows every supported
platform/source/video-codec builder combination. Its one-liners and lossless graph
dumps are byte-locked by `pipelines_doc`. Island capture requires explicit or
probed devices, uses declared MPP decoders, and demuxes SRT explicitly with AAC
audio decode. The preview pool workaround and child encoder preflight remain:
their [retirement gates are deferred](docs/media-island/ledger/phase7.md).

RK3588 also supports an optional two-source composition session. Supplying
`start.composition` builds a primary NV12 DMA-BUF leg and a secondary BGRA
DMA-BUF leg through the same capture resolver, combines them in the first-party
`rgacompositor`, and keeps the existing encode/mux/transport tail. The six
PiP/PbP presets and optional secondary alpha mirror the element's real property
contract. `change-config.composition` changes layout/alpha directly on the live
element and rebinds a changed secondary through the existing capture recovery
path. Clients offer this only when `get-capabilities.features` contains
`composition`, which requires a real `rgacompositor` READY trial plus two distinct
present video devices with Auto-resolvable capture formats. The inventory includes
devices held by a stream or idle preview, just like `list-devices`; audio and
unsupported-format rows do not count. Presence is not signal readiness. An already
active composition keeps the token during secondary degradation and continues on
the primary through the existing recovery path. Re-read the capability snapshot
after inventory changes; admission and typed capture failures are unchanged.

Explicit `change-config.composition: null` transactionally returns to switching;
an omitted field leaves composition unchanged. Bindings **2026.9.8** prepare the
nullable exported contract; registry publication must precede consumer merge.
The separate, unreleased engine correction also
keeps the DMA-BUF proposal reachable when capture cadence before `videorate`
differs from encode cadence. The memory-layout contract remains strict. See the
[lifecycle repair evidence](docs/notes/composition-lifecycle.md).

The secondary source now selects an advertised frame rate **and** resolution no
higher than the configured session mode; a 1080p camera can overlay a 2160p
program without asking its source for 2160p. The compositor output and primary
capture remain pinned to the session. The device-wide fallback for width-list
caps preserves the BRIO's known 4K30 offering; this generalization is host-tested,
not newly board-qualified. See the [source-mode contract](docs/notes/source-mode-ceiling.md).

Losing the composition PRIMARY — pulling the HDMI cable mid-session — is one
fault, not one per leg. `rgacompositor` refuses the frame and GstAggregator then
marks every sink pad failed, so the untouched secondary is forced to post its own
error too; that consequence used to be read as an independent failure of a camera
nobody had touched, while the primary itself was surfaced rather than recorded and
so could never be rebuilt — an onboard HDMI-RX never leaves the device registry,
so nothing else could see it as gone. The fault is now recorded against the
primary, later leg errors in that session are recognised as its consequences and
published nowhere, and the primary's return rebuilds both compositor inputs. A
genuine secondary-only failure against a healthy compositor is unchanged. This is
host-verified only: `snps_hdmirx` offers no software signal-loss trigger, so a
real operator-performed unplug/replug is still the acceptance step. See
[capture-leg resilience §8](docs/notes/capture-leg-resilience.md).

Since 2026-09-23 the absence itself is covered too: after two seconds without
the primary the session switches to the second camera full-frame, and PiP
comes back once the primary has been stable for three seconds. During that
two-second window the compositor genuinely produces zero output (the fault
above is what it is); a genuine compositor fault still stops the composition
the same way. **An in-graph black floor that kept the picture non-zero during
that window was reverted at todo 17** — its board-verification row was OWED
with no board access at all in this execution, and the project's own floor
decision rule requires removing an OWED-or-failed floor rather than shipping
it unverified. Neither the freeze-then-suspend mechanism nor the reverted
floor has been exercised against a real `rgacompositor`; the host stands in
with `fallbackswitch`, and that drill is still owed. See
[capture-leg resilience §11](docs/notes/capture-leg-resilience.md#11-internal-transitions-and-suspensions).

**Same-codec passthrough (Todo 16).** A compressed UVC capture whose codec matches
the requested output can be muxed straight through with **no decoder and no encoder**
(`graph::build_passthrough`: `source → h26xparse(config-interval=-1) → queue →
mpegtsmux → appsink`). The engine picks the capture codec matching the output codec
for the dual-codec `libuvch264src` device (eliminating cross-codec transcode), then a
per-stream `video_passthrough: "auto"|"force"|"off"` policy plus a measured
keyframe-cadence preflight decides passthrough vs transcode. Passthrough removes
encoder bitrate control, so `set-bitrate`/`switch-input` are typed no-ops/errors and
adaptive bonded bitrate keeps re-encoding under `auto`. Losing the passthrough
camera mid-stream no longer ends the session: the engine switches to a black
transcode session and resumes passthrough once the same camera has been stable
for three seconds (host-verified, 2026-09-23). See `AGENTS.md §SAME-CODEC
PASSTHROUGH`.

## Sources & device discovery

`list-switch-targets` and `active_encode.switch_targets` report already-built
session legs, independently of capture discovery and idle capabilities. Passthrough
and composition explicitly report no program-switch targets. A rebuilt capture
completes its recovery FSM transition before returning to the roster; automatic
promotion never changes the pad or reports a selection the FSM refused.
The release pair is engine **2026.9.3** / bindings **2026.9.6**, carrying schema
**0.18.0**; consumers must install the published registry artifact, never a local
link. Synthetic `a`/`b` legs now carry explicit `bt709`/`2:4:7:1`
colour respectively. The Rockchip encoder's missing sRGB transfer mapping still
blocks the muxed-VUI assertion; this is not a U6 pass. See
[`session switching and colour limits`](docs/notes/session-switch-targets.md).

RK3588 HDMI-RX builds capture caps from **queried source dimensions and rate**,
with pixel format, field mode and color metadata read from the node. The read-only
preflight accepts stale applied dimensions (including the boot-time VGA default);
stock `v4l2src` applies timings during negotiation, and the later PLAYING probe
still requires a real frame. Exact-match progressive
NV12 imports directly; scaled/rate-adapted NV12, NV16 and BGR24 use RGA. NV24 is
`unsupported-format`; interlaced input is `interlaced-unsupported`, never software
deinterlaced. Source changes reuse bounded capture-leg recovery. Capture is
**8-bit SDR only**; mainline has no HDCP support, so protected sources report
generic no-signal. Input/output colorimetry is explicit, with RGB/full-range DVI
defaults. An output range states what the converter will write rather than copying
the source: the composition secondary's BGRA target always declares full range, the
only RGB range librga's CSC can produce. The fork wires caps into its im2d request
and enforces them, so a limited-range RGB claim was refused outright; converted-pixel
correctness remains a separate hardware question.
See [`HDMI-RX negotiation`](docs/notes/hdmirx-negotiation.md).

`cerastream-core::sources` pairs the ingest source builders with hotplug device
discovery. `SourceSpec::build(InputKind)` produces a source leg — v4l2 HDMI/camlink/
MJPEG, UVC-H.264, RTMP/SRT ingest, test pattern, or backend-selected audio — in the same
`graph::spec` types, spliceable into a `GraphSpec`. `DeviceRegistry`, driven by a
`GstDeviceMonitor` (`set_show_all_devices(true)`, `Video/Source` + `Audio/Source`
filters), normalizes each `GstDevice` to a typed `DiscoveredDevice` (id, kind, path,
serial, probed caps, platform hints), de-duplicates by device path, debounces
provider churn, and emits add/remove (and `SourceLost`) events through an
`EventSink` the IPC layer drains. Every hint is read through a candidate list of
property keys (`sources/props.rs`) because each provider names the same attribute
differently — GStreamer's v4l2 provider publishes `v4l2.device.driver`, PipeWire
publishes `api.v4l2.cap.driver` — and the kernel driver name is what distinguishes
the SoC HDMI-RX port from a USB HDMI-to-USB dongle. No auto-switching lives here (Task 25); selection
is tracked only so a yanked active device raises `SourceLost`.

ALSA input strings are classified once as either physical-card addresses or opaque
plugin PCMs. Card addresses continue to use registry identity and `/proc/asound`
hotplug reconciliation. Opaque addresses such as
`bluealsa:DEV=AA:BB:CC:DD:EE:FF,PROFILE=sco` bypass card-presence checks, reach
`alsasrc device=` unchanged, and retain the same meter lease across card hotplug and
program-audio failover/recovery. Engines advertise this support with the
`audio-pcm-spec` feature token.

Audio capture has an explicit backend seam, configured in `/etc/cerastream.toml`
(commented reference: [`packaging/cerastream.toml.example`](packaging/cerastream.toml.example)):

```toml
[audio]
backend = "pipewire"   # alsa | pipewire
```

Two values, one difference: device **sharing**. `alsa` hands out one capture handle
per card, so the always-on meter sidecar and the program audio leg cannot hold the
same device at once and the engine arbitrates them with the ADR-0007 ownership
lease. `pipewire` lets the daemon multiplex the device, so both open the same target
concurrently and every exclusivity arm of that lease is bypassed —
[`docs/adr/ADR-0010-pipewire-capture.md`](docs/adr/ADR-0010-pipewire-capture.md)
§1.1 classifies each ADR-0007 rule as exclusivity-only or signal-truth. The section
is optional and the default is `pipewire` as of the trixie release, proven end to
end on RK3588 hardware; `alsa` remains fully supported as the rollback hatch — set
it and reboot to return to the single-handle lease path. Validate a candidate file with
`cerastream check-config <path>`; the loader detects both `.toml` and `.toml.example`
filenames as TOML, so the `.example` template can be checked directly without copying
or renaming it.

Shared graph
templates and `SourceSpec` emit `alsasrc device=` for ALSA or `pipewiresrc
target-object=` for PipeWire; the remainder of each audio chain is unchanged. A
PipeWire selection without the `pipewiresrc` factory fails graph construction with
the typed `GraphError::AudioBackendUnavailable` and never falls back to ALSA.
`sources/pw_identity.rs` maps the unchanged persisted vocabulary (`hw:CARD=...`,
`plughw:...`, bare card ids, and numeric platform defaults) onto the matching live
PipeWire node's `node.name`, with `object.serial` as the fallback target. Unknown
cards fail typed; another microphone is never substituted.

The GStreamer PipeWire provider exposes each Node's proplist but not the parent
PipeWire Device object. On an ALSA Node, `alsa.id` is the PCM id rather than the
card id; `alsa.card` / `api.alsa.pcm.card` is the numeric link to that parent card.
The engine resolves that number through `/proc/asound/cards`, whose bracketed token
is the actual `hw:CARD=<id>` value. True ids are matched across all nodes before the
legacy card-name/index compatibility aliases, so a USB card whose name and id differ
cannot be displaced by another card's descriptive name. The dead
`api.alsa.card.id` candidate is not used.

A node need not be ALSA-backed. A Bluetooth microphone publishes a `node.name` and
an `object.serial` and no `api.alsa.*` property, so it has no card alias to match;
the same resolver matches true card ids across the whole node list first, legacy
card name/index aliases second, and a node's own address last. Such a node is then
discovered, listed, selected, opened and metered under that address. The engine gains no Bluetooth vocabulary,
no BlueZ dependency and no MAC parsing for it — a card-less node is simply a node
whose card fields are empty — and the ALSA arm's opaque `bluealsa:` path for the
same hardware is untouched. Program-audio presence re-runs that same live-node
resolution on every actuator decision; it does not reinterpret a bare `node.name`
as an ALSA card. ALSA card and opaque-PCM presence behavior remains unchanged.

Such a node's provider may also advertise a device address, and `list-devices`
carries it verbatim as the additive optional `device_address`. It is read through
the same candidate list as the device path and serial and with exactly as little
interpretation: the engine does not parse the value, does not classify a device by
its presence, and does not branch on it — carrying an address changes no other
field on the record. It is there for the consumer that owns the address space, so
CeraUI can relate a device it already knows to the node the engine lists. Engines advertise this addressing with the
`pipewire-capture` feature token, which is emitted only when the engine is
configured for PipeWire and the image installs `pipewiresrc`.
The live program-audio branch uses that same backend source for initial attach and
three-second preflight through the PipeWire daemon. Unlike ALSA's unchanged direct
source→sink probe, the PipeWire probe negotiates through `audioconvert`,
`audioresample`, and the program's fixed S16LE/48 kHz/stereo caps before `fakesink`;
this avoids the real-hardware PAUSED stall of a bare `pipewiresrc → fakesink` graph.
Before tearing that probe down the engine sends EOS to its running `pipewiresrc`:
`pipewiresrc` can miss the teardown's unlock when the probe goes PLAYING → NULL at
once, and its untimed buffer wait then blocks `set_state(Null)` for good; EOS is the
wake-up it cannot miss.
An explicit selection that has no live node still fails within the same bound with
the existing `audio-device-unavailable:` prefix; it never opens another microphone.
Device-to-silence failover, the three-second rebuild cadence, and sticky recovery
behavior are shared across both backends. After a registry-confirmed removal, a rebuilt
device leg must deliver a fresh buffer before it can be selected again; the switch pad's
cached `is-healthy` bit alone cannot re-promote a returned-but-not-ready source and stall
the shared mux. PipeWire capture runs in an isolated bridge
(`pipewiresrc → normalize → interaudiosink`); the program graph keeps one stable
`interaudiosrc` device leg for the session. Hotplug rebuilds only that independent bridge,
waits for a real captured buffer, and leaves the program pipeline untouched on sticky
silence until delivery resumes. ALSA keeps its direct single-handle rebuild, with its
stable leg blocked during source replacement.
The always-on meter sidecar uses the same source seam and the same negotiated
conversion/resample/fixed-caps chain on PipeWire; a bare `pipewiresrc → level`
stalls in PAUSED on the shipped system-mode stack just as the old preflight did.
ALSA retains ADR-0007's
exclusive reservation and acknowledged release/reacquire; PipeWire keeps the
sidecar open concurrently with the program leg and performs no stream-lifecycle
handoff. Delivery-confirmed demotion, operator preference, unavailable parking,
and program-tail level attribution remain identical signal-truth rules on both
arms. On a real PipeWire node removal the parked source proxy cannot be reused:
the add transition rebuilds the sidecar against the fresh registry record, while
later PipeWire metadata refreshes also replace it when the resolved `target-object`
changes. A PipeWire target that opens before it can deliver gets one fresh-proxy retry
after the normal two-second delivery window before it is demoted; ALSA retains its
same-pipeline NULL→PLAYING reopen. The in-stream meter still reads
the shared program tail's `level` element, and an RTMP/SRT ingest — whose audio
arrives already muxed and so never reaches that tail — carries its own tap from the
same factory, spliced into the embedded-audio chain. That branch is not optional:
an ingest start takes the meter lease and releases the idle sidecar, so a chain
without a tap meters nothing at all for the whole session. Concurrent sidecar
readings prove the idle source but do not overwrite the live program source on the
wire.

The monitor still enables every installed GStreamer provider. On the PipeWire arm,
audio projection accepts only `GstPipeWireDevice` records (the
`pipewire-proplist` namespace), so an installed ALSA provider cannot double-project
the same microphone; PipeWire's real `DeviceAdded`/`DeviceRemoved` bus messages feed
the existing registry path. Committed registry transitions are projected onto the
IPC `device` topic by the engine's registry sink; the registry must never be built
with `NullSink` in production. On the ALSA arm all providers remain accepted and the
stable `hw:CARD=<id>` registry key de-duplicates them. The `/proc/asound` reconciler
is now ALSA-only and remains intact as the rollback hatch.

On the ALSA backend, physical-card discovery treats `/proc/asound` as authoritative for presence. A fresh
ALSA provider probe supplies the preferred description, but if opening a busy PCM makes
the provider omit a kernel-present card, discovery immediately materializes it from the
procfs card long name and capture PCM address. Restart readiness therefore waits only
for the normal registry debounce; it never depends on retry timing to keep a busy USB
microphone in the first post-restart `list-devices` response.

`sources/node_loss.rs` covers the inverse failure: a USB device that is still
enumerated with `uvcvideo` bound but has **lost its `/dev/video*` node**. GStreamer
reports devices by node, so the registry is structurally blind to it; detection
therefore walks `/sys/bus/usb/devices` from the bus side, requires the fault to hold
for a full observation window, and skips libuvc-held devices (whose node absence is
normal). Recovery is a bounded **one-shot** device-level `authorized` 0→1 toggle
behind a stable-identity re-enumeration barrier, and ships **disabled by default**
(`[recovery] usb_reprobe_enabled`) until it is proven against the real state on
hardware. See `AGENTS.md §CAPTURE NODE LOSS`.

When `start.pipeline` requests an explicit capture family, that family applies
only to the selected device. Other discovered devices remain fallback legs and
resolve their input kind from their own probed caps; this permits heterogeneous
raw and MJPEG devices in one registry without forcing the raw leg to negotiate
`image/jpeg`.

## Local preview (WebCodecs + WebRTC)

Idle-preview teardown owns one NULL worker across retries, releases its pipeline
reference before acknowledgement, and joins completed cleanup before reporting
success. The director retains a timed-out pipeline rather than dropping it and
opening replacements. While release remains unresolved, preview requests report
`device-busy` and every stream-start attempt fails with `preview-encoder-busy`.
The existing supervision tick reclaims a late successful release; a permanently
wedged native call requires service restart. Failed PLAYING builds use the same
owned cleanup. The [host ownership regressions](docs/notes/idle-preview-cleanup.md)
cover real wedged streaming tasks/sockets, bounded retries, recovery and healthy
consumer cycles; they do not establish a spontaneous hardware hang or an RSS bound.

WebRTC teardown owns its three signal-handler IDs and its current offer promise:
both explicit detach and implicit drop disconnect handlers and interrupt the promise
before pipeline NULL. Offer callbacks hold a weak bin reference. Connected and
never-answered repeated-session tests cover both the consumer API and the real
preview WebSocket driver. The demonstrated pending-promise retention is a conditional
ownership defect, not attribution or closure of the broader RSS investigation;
the separate unbounded-appsrc-queue concern remains open. See the
[before/after evidence and limits](docs/notes/webrtc-remote-preview.md#session-callback-ownership-2026-09-18).

`cerastream-core::preview` serves an on-demand local preview off a single shared
H.264 encode leg (Task 27): a downscaled tee tap re-encodes the program video into
keyframe-first access units and idles at zero cost until a session connects. The
preview publisher can attach an MSE (fMP4) muxer during **active streaming** sessions
as well as idle ones, so a preview renders while the program stream is live (Todo 14).
The active-session muxer is realized only when an MSE client actually connects;
WebCodecs-only and unattended sessions create no `mp4mux` sidecar. The preview leg
encodes at `key-int-max = 15` (≈0.5 s) for a fast first-frame —
the program encoder is untouched (byte-frozen fixture). Two delivery tiers (ADR-0002 §5):

- **device/LAN — WebCodecs over WebSocket**: encoded access units + audio levels,
  bridged to the browser by CeraUI.
- **remote — WebRTC attach-on-demand** (`preview/webrtc/`, feature `webrtc`): a
  `webrtcbin` consumer taps the **same** access-unit stream
  (`appsrc → h264parse → rtph264pay → webrtcbin`, no second encode) when a WebRTC
  preview session is requested, and releases every `webrtcbin` resource on session
  end. cerastream is the offerer; the browser answers. Offer/answer + trickle ICE
  ride the **preview WebSocket** with the `webrtc-offer/answer/ice/connected/failed`
  frames (ADR-0006 §2 — the JSON-RPC `preview-session` scaffolding is retained frozen
  but superseded). A concurrent-session cap (default 2) rejects the third with
  `preview-error:rejected-limit`, and an unreachable peer fails typed
  (`ice_failed`/`ice_timeout`) within 30 s. **ICE is host-candidate-only — NO STUN,
  NO TURN** (ADR-0006 §5): the device and browser share a LAN, so host candidates
  are sufficient and lowest-latency, and no server-reflexive candidate leaks the
  public IP. The `webrtc` feature ships **on** in the release `.deb`. See
  [`docs/adr/ADR-0006-webrtc-preview.md`](docs/adr/ADR-0006-webrtc-preview.md) and
  [`docs/notes/webrtc-remote-preview.md`](docs/notes/webrtc-remote-preview.md).

RK3588 runs a silicon-only video policy. Planned graphs and elements added later
by GStreamer bins are checked against the RK3588 factory allow-list; software
pixel paths fail as `software-pixel-path-rejected` unless the debug-only
`CERASTREAM_ALLOW_SOFTWARE_PIXEL=1` override is set. Its decoder ladder contains
only `mppvideodec` / `mppjpegdec`, and `get-capabilities.pixel_paths` reports
`silicon-only`.

Preview encode now defaults to the RK3588 `mpph264enc` descriptor for both live
and idle preview. The idle director synchronously releases that encoder before a
stream graph is built and returns `preview-encoder-busy` if the bounded release
cannot be acknowledged. `preview_hw_capability` remains the same platform fact.
The additive `request-keyframe` RPC sends an all-headers upstream force-key-unit
event into the live program encoder's source pad, returning `applied:false` if
the encoder refuses the event. Acceptance is not a synchronous bitstream receipt;
the [keyframe regression note](docs/notes/keyframe-routing.md) records the
independent hardware NAL control. Passthrough sessions refuse it with the stable
`passthrough-restart-required` prefix because they have no encoder.

The additive `hdmirx.setEdidProfile` RPC switches what the HDMI-RX receiver
advertises between two named profiles, `full` and `robust-4k60`. Rewriting an EDID
retrains the link, so it is a transaction rather than a property write: the engine
refuses while any capture leg is live, maps the driver's own `-EBUSY` onto that
same `capture-active` refusal so no errno reaches the caller, writes and then reads
the bytes back for a byte-for-byte compare, persists the choice atomically to
`/data/ceralive/hdmirx.conf` only once that compare passes, and restores the
previous profile without persisting anything when it does not. The refreshed
`list-devices` projection is returned on the result and is re-read only after HPD
relock or a bounded wait, so a client never receives the pre-switch mode list. A
corrupt, oversized or absent persisted document degrades to `full` rather than
failing a boot. See `AGENTS.md §HDMI-RX EDID PROFILES ARE A TRANSACTION`.

## Egress spool ring (Task 29)

A disk-backed bounded **spool ring** sits beside the `appsink → transport` path
(`crates/cerastream/src/spool/`). It is **app-side** — plain file I/O, **not** a
GStreamer buffer element — so it can never block upstream capture/encode, and the
egress topology stays `mpegtsmux → appsink → libsrt FFI` unchanged. It is **off by
default**; with the flag off the live path is byte-identical to a build without it.

Configure it under `[spool]` (defaults shown):

```toml
[spool]
enabled = false              # OFF by default — zero impact on the live path
max_bytes = 1073741824       # 1 GiB ring budget
data_reserve_bytes = 536870912  # 512 MiB /data floor the ring never crosses
dir = "/data/ceralive/spool"
```

The effective ring budget is `min(max_bytes, free(/data) − data_reserve_bytes)`.
While **online** the ring is bypassed and stays empty; when **all links are down**
(Task 31: the appsink's `transport.send` fails) the ring engages and encoded
MPEG-TS chunks are written to fixed-size segment files on the durable `/data`
partition instead of being dropped — the appsink callback returns `Ok` so the
pipeline stays alive, and it keeps recording frame-liveness ticks so the watchdog
reads "alive, just buffering" (only a true frame stall withholds the ping). On
reconnect the supervision loop drains the ring back to the transport FIFO in
**bounded batches** (`drain_tick`, so the run loop and watchdog stay responsive
during a large flush); the ring stays engaged until the backlog catches up, then
disengages atomically and live pass-through resumes. The first drained MPEG-TS
packet has its adaptation-field `discontinuity_indicator` bit rewritten in place
(Task 30) so the downstream demuxer resets across the store-and-forward gap; every
later replayed packet and the live path stay byte-identical. Overflow drops the
**oldest** segment (drop-oldest ring overwrite, never blocks the producer); if free
`/data` falls below the reserve the ring stops accepting writes (drop incoming) but
keeps draining, so it provably cannot fill the partition (1 GiB + 512 MiB against
the 2048 MiB `/data` floor — see `image-building-pipeline/docs/partition-contract.md`).

**A send failure is not the only way the ring engages (2026-09-20).** ADR-0009
§3.5's early detector declares the egress down from the `SRTO_SNDDATA` depth alone
and blocks the worker, so at a real camera bitrate no `transport.send` is ever
attempted during the outage and the send-failure engage site is unreachable. On an
Orange Pi 5+ with a real HDMI-RX source at 4500 kbps, the detector fired 0.361 s
after an all-links-down cut, the configured spool absorbed **0 bytes** for the whole
200 s cell, and the catch-up ring discarded the backlog nine times instead — with
117 MB of effective spool budget available. The ring's own age check is therefore an
engage edge too: with a disk tier configured, "the window ran out" moves the backlog
down a tier rather than throwing it away. Nothing changes without a spool, nothing
runs until a backlog has actually aged past the window, and absorbed bytes still
record no liveness, so the anti-zombie watchdog backstop is unaffected. The same
cell at 300 kbps is the control — there `send()` fails first, and the spool absorbed
3.73 MB with zero skips. See `AGENTS.md §THE SPOOL ENGAGES WHEN THE RING AGES OUT`
and ADR-0009 §6.5.1.

## Golden fixtures

`tests/fixtures/pipelines/` holds 126 GStreamer pipeline fixtures, originally copied
from `ceracoder@67c80fe`. Non-RK3588 files remain byte-frozen; the authorized island
refresh regenerates changed RK3588 shapes from the builder. Integrity is
enforced by `cargo test` via `crates/cerastream/tests/fixtures_guard.rs`. See
[`tests/fixtures/pipelines/README.md`](tests/fixtures/pipelines/README.md).

The graph builder is held to this corpus by the equivalence test
`crates/cerastream-core/tests/golden_fixtures.rs`: each fixture is parsed (in tests
only) into a normalized graph signature and matched against the builder's output for
the same inputs. **125/126 are reproduced exactly; 1 carries a documented waiver**
([`tests/fixtures/WAIVERS.md`](tests/fixtures/WAIVERS.md), cap 12). The signature
checks element set, semantic roles, caps (resolution/framerate/format/profile),
source identity, audio encoder + bitrate, and link topology (incl. demux/decode
branches and the mux fan-in); it abstracts encoder rate-control tuning, which is not
part of graph identity (see `crates/cerastream-core/src/graph/signature.rs`).

## Documentation

| Doc | What |
|-----|------|
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | Crate map, threading model, data flow, transition plan (4 diagrams) |
| [`docs/CRATES.md`](docs/CRATES.md) | The approved six-crate set + the add-a-crate policy |
| [`docs/adr/ADR-0001-transport-boundary.md`](docs/adr/ADR-0001-transport-boundary.md) | encoder ↔ transport boundary (`appsink → libsrt FFI`, `Transport` trait) |
| [`docs/adr/ADR-0002-control-ipc.md`](docs/adr/ADR-0002-control-ipc.md) | control-IPC wire format (JSON-RPC 2.0 / NDJSON over UDS) |
| [`docs/adr/ADR-0009-transport-survivability.md`](docs/adr/ADR-0009-transport-survivability.md) | transport survivability: drop-through, RAM catch-up ring, one egress worker, and the measured recovery contract |
| [`docs/adr/schema.md`](docs/adr/schema.md) | v1 IPC message inventory (Zod-first) |
| [`docs/boot-parity-gate.md`](docs/boot-parity-gate.md) | the cutover gate (`tests/boot-parity.sh`) |
| [`docs/notes/cloud-obs-compat.md`](docs/notes/cloud-obs-compat.md) | cloud-OBS ingest compatibility review |
| [`docs/notes/camlink.md`](docs/notes/camlink.md) | Cam Link 4K colorspace fix: in-graph YUY2 caps by USB id |
| [`docs/notes/uvc-h264.md`](docs/notes/uvc-h264.md) | UVC/DJI H.264 source: consume `libuvch264src` as a dependency |
| [`docs/notes/source-id-vocabulary.md`](docs/notes/source-id-vocabulary.md) | VideoSource-id vocabulary: why the engine rejected its own advertised ids, and the alias table that fixes it |
| [`docs/notes/hdmirx-negotiation.md`](docs/notes/hdmirx-negotiation.md) | RK3588 HDMI-RX capture negotiation: the receiver's per-chroma offering, the 8-bit capture limit, why the FX30/FX3 line offers no 4:2:0 workaround, and the RGA2/RGA3 converter verdict |
| [`docs/notes/hardware-validation.md`](docs/notes/hardware-validation.md) | Per-platform encoder validation matrix + aarch64 cross-compile + hardware-gated runbooks |
| [`docs/notes/rk3588-mpp-tee-allocation.md`](docs/notes/rk3588-mpp-tee-allocation.md) | Orange Pi preview-tee allocator loss: disproven stride-env workaround and plugin follow-up contract |
| [`docs/notes/store-and-forward.md`](docs/notes/store-and-forward.md) | Store-and-forward design: attach point, discontinuity handling, `/data` bounds, config flag, replay validation |
| [`docs/notes/gst-plugins-packaging.md`](docs/notes/gst-plugins-packaging.md) | `fallbackswitch`/gst-plugins-rs packaging decision (ship the `.so` in the cerastream `.deb`) |
| [`docs/notes/ci-cache-contract.md`](docs/notes/ci-cache-contract.md) | CI dependency-store and build-cache contract |
| [`ci/cross/README.md`](ci/cross/README.md) | aarch64 cross-compile sysroot (Docker-reproducible: gcc-aarch64 + GStreamer + libsrt) |
## UVC capture dependency

Portable H.264/H.265 capture uses `gstlibuvcsrc`, packaged as
`gstreamer1.0-libuvcsrc`. `libuvcsrc` is the canonical element; the engine's
`libuvch264src` factory remains an alias of that same implementation. See
[the integration contract](docs/notes/uvc-h264.md). No discovery or source-ID
change accompanies this package rename.
