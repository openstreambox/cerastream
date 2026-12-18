## Service & supervision

This section moved from the former README. Where it says "the top of this file", see the [engine behavior summaries](notes/engine-behavior.md); the old `AGENTS.md §` headings it cites are indexed in the [engine subsystem index](agents/README.md).

A timed-out live configuration change no longer abandons its old session's
cleanup. Until release completes, a new stream is refused as already streaming,
preview requests report `device-busy`, and capture-sensitive configuration remains
fenced. Late successful cleanup is reclaimed by supervision; a failed or permanently
wedged cleanup withholds watchdog pings so systemd remains the restart authority.
The reported `rollback_failed` / `teardown_timeout` result and transaction deadlines
are unchanged. See [session retirement](notes/session-retirement.md) for the
host reproduction and the distinction between wire Idle and released resources.

An operator Stop cuts off new HDMI timings reads and probes for a live camera
swap. List uses cached discovery timings when available. On a cache miss,
native camera close gives an in-flight List timings probe at most 25 ms to
finish, then attempts NULL even if the probe is still in the driver. New List
probes during close keep the advertised row without sampling. List probes do
not reserve capture or block a peer close, and close does not wait for discovery's
own timing workers.

cerastream runs as `cerastream.service`, a systemd `Type=notify` unit
([`packaging/systemd/cerastream.service`](../packaging/systemd/cerastream.service),
`WatchdogSec=90`, `Restart=on-failure`). `cerastream run --config <toml>` brings up the
JSON-RPC control plane (`control.sock`) and the engine behind it, sends `READY=1` once
the control plane is up **and the initial capture-device enumeration has settled** (so a
restarted engine is not merely bound but immediately usable — `list-devices` is complete
and a `start` resolves real hardware on the first call; bounded at 2 s, never blocking
boot), and pets `WATCHDOG=1` on a fixed cadence **gated on frame
liveness** while streaming (the zombie-encode detector in
[`crates/cerastream-core/src/liveness.rs`](../crates/cerastream-core/src/liveness.rs),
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
[`packaging/tests/killmode-helper-survival/`](../packaging/tests/killmode-helper-survival/).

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
Schema `0.20.0`, published in bindings `2026.9.10` (2026-09-20). Host-verified only — no RK3588
is present in this environment, so the real `mpph265enc` has not executed this
code. See `AGENTS.md §THE ENCODER RESTART COUNTERS ARE READ NOW` and
[`docs/notes/encoder-restart-observability.md`](notes/encoder-restart-observability.md).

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
fails is replaced at the next poll, and a silent one 3000 ms after the alarm. Dead
links retain bounded reconnection.
The 200-packet alarm threshold is unchanged; it is a backlog heuristic, not proof
that libsrt's allocated buffer is full. This fixes the engine amplifying a transient
interruption into a fatal disconnect, not the unmeasured initial Orange Pi
interruption. Both codecs now have clean one-hour HDMI 4K59.94 rows on the same
candidate; an earlier H.265 hour's separate 17-packet late-drop remains recorded.
The board was restored after validation. See the
[recovery policy and regression evidence](notes/egress-reconnect-recovery.md).

**Stop during reconnect:** retiring a stream cancels pending SRT/SRTLA retries
without waiting for an unanswered handshake. A healthy connection can still send
the final media, and Start still waits for capture release.
See [session retirement](notes/session-retirement.md#retiring-during-reconnect)
for the remaining reasons Stop can wait.

**SRT connect timeout (2026-07-27):** `srt::connect` now sets `SRTO_CONNTIMEO`
explicitly instead of inheriting libsrt's 3000 ms caller default, as a **per-role**
budget (`SrtRole::connect_timeout_ms`: `Direct` 3000 ms, `SrtlaFeed` 6000 ms). The
srtla path could not make the default: `srtla_rec` creates the downstream SRT socket
a measured 2.6–2.7 s after registration begins, leaving the real handshake ~300 ms
and failing roughly half of all stream starts with `SRT_REJ_TIMEOUT` (reason 16).
`Direct` keeps the short budget because it waits on no registration step. See
`AGENTS.md §SRT CONNECT TIMEOUT` and
[`crates/cerastream-transport/README.md`](../crates/cerastream-transport/README.md).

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
[`docs/notes/capture-leg-resilience.md`](notes/capture-leg-resilience.md) §7.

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
[capture-leg resilience §9](notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture)).
See `AGENTS.md §CAPTURE-LEG BUS ERRORS` and
[`docs/notes/capture-leg-resilience.md`](notes/capture-leg-resilience.md) §6.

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
[capture-leg resilience](notes/capture-leg-resilience.md).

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
