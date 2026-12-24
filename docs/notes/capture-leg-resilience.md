# Note: capture-leg resilience — signal-less legs degrade, hotplug rebinds

## Capture-failover internal transaction (2026-09-23) [PARTIAL]

Operator starts remain fail-closed when no real capture input is playable,
including an empty camera registry. An internal replacement instead commits the
existing black standby leg as the active switching leg, records the standby
timestamp and minimum bitrate floor, and keeps the unavailable device routes
eligible to rejoin. The standby-only safe harbor retains the intended codec,
rate and transport parameters but requires no capture source; it selects the
black standby leg, never synthetic `a` or `b`.
An unavailable explicit audio target uses the existing device/silence actuator:
ALSA initially holds a silent placeholder until the real source can be rebuilt;
PipeWire retains the stable `appsrc` receiver and rebuilds only its
capture bridge when the node returns. Neither substitutes a different microphone.

An internal request is a latest-wins slot under the engine's short `inner` lock.
The supervision loop spawns a transaction after capture rebind, only when there
is no operator change in flight or retained retirement outstanding. The task
claims the same in-flight flag as `change-config`, then takes the lifecycle
mutex. A stop/shutdown marks cancellation before waiting for that mutex; the
task checks it only between teardown, start and gate phases. It never races a
timeout against a half-built GStreamer start. Failed committed candidates are
retired through the ordinary bounded retirement before a safe-harbor attempt;
if even that cannot be admitted or gated, the engine publishes one honest Idle
and a `capture_video_error` notice. A cancellation also publishes exactly one
Idle and explicitly restores the persisted audio backend rather than relying
on `stop_locked`'s early return when its session is already gone.

`Inner.intent.intended` keeps the operator's params separate from
`current_params`, which always describes the running projection. Internal starts
do not propose KnownGood or persist idle-preview geometry. The transaction
publishes a capture transition status but never a `config-change` event. Its
one scheduled flag prevents duplicate workers before the spawned task acquires
the transaction claim. A reverted operator change leaves the previous intent
untouched; an applied change that still runs a reduced projection keeps a
separate divergence marker even after clearing the old suspension, so the next
delta continues to merge onto the operator's intent instead of the projection.
The computed worst-case bound is three 5 s teardowns plus two 25 s start/gate
sequences, 65 s, matching the IPC constant. The current host tests prove this
transaction and the real standby-start graph, as well as the composition,
passthrough and rate-adaptation producers. No physical board qualification is
implied.

### Failover-rate policy (2026-09-23) [PARTIAL]

`start.failover_rate_policy` defaults to `retime`: a smaller/slower backup stays
on the existing `videorate`/scaling path and causes no session rebuild. A live
`reload-config` changes the policy immediately (including while idle); an applied
`change-config` delta merges onto operator intent, preserving an omitted policy.
The policy reported in `active_encode.capture.failover_rate_policy` is the stored
live value, including for composition, although composition's fixed pair does not
participate in ranked switching-backup adaptation.

With opt-in `adapt`, the successful automatic active-pad actuator records the
backup id and instant. The tick requires that record AND an active id different
from `rebind.operator_active`; an operator `switch-input` updates the latter but
does not create an automatic-actuation record. A changed actuation instant or
source-mode class resets the continuous five-second dwell. Only a real capture
leg with `Retimed`, `Rescaled` or `RetimedRescaled` class qualifies; the selected
backup's actual resolution and frame rate must not exceed the operator's
configured ceilings. The internal `Adapt` request selects that backup at its
actual mode. Operator intent remains unchanged, and capture status reports a
`rate_adapted` suspension once the transition commits.

The originally intended device's committed, stable three-second return queues
`Restore` with the *entire* original operator request. A physically missing
device would otherwise disappear from the rebuilt session's discovery roster;
the adapted session retains its identity and rejoin route so its eventual
return can be seen. Failed restores take the internal standby safe harbor,
re-establish the backup projection and retry at most three times; exhaustion
publishes one notice and leaves the backup stream adapted. These are host
regressions, not a claim that a real capture tuple or board has passed.

**Status:** decided (Todo 35, L6), extended by Decision §5 (PR #66), Decision §6
(PR #80, post-splice bus errors) and Decision §7 (libuvc-held devices). Design gate ahead of implementation, per the
plan's DESIGN-FIRST requirement. The characterization test
(`engine/tests/capture_resilience.rs`) pins the pre-fix behavior; this note fixes
the policy the implementation realizes.

## Context

The engine splices one capture leg per discovered video device onto a shared
`fallbackswitch` (`engine/build.rs`: "Real capture legs — one per discovered
video device"), so every `list-devices` id is a valid `switch-input` target. It
then brings the WHOLE program pipeline to PLAYING in one shot
(`engine/lifecycle.rs::start_impl`, the offloaded `set_state(Playing)` + 5 s
`state()` wait).

That atomic transition is the bug. A signal-less HDMI leg's `v4l2src` fails caps
negotiation (`not-negotiated (-4)`) at PLAYING; because the transition is atomic
across every leg, the aggregate `state()` query fails and the ENTIRE start fails
(`pipeline did not reach PLAYING`), even though every other leg — and the
always-present test-pattern fallback — was healthy. This is the exact
`device-stability-wrapup/learnings.md:1339-1349` deferral: starting the RØDE
capture ALSO builds a leg over the signal-less `/dev/video0` (`rk_hdmirx`), and
that one dead leg takes the whole graph down.

`Engine::reconnect_tick` (`engine/transport.rs`) recovers the SRT transport only,
never capture: a mid-stream device vanish is not repaired at all.

## Decision

### 1. A signal-less leg DEGRADES instead of failing the start

Pre-flight each capture leg's readiness BEFORE splicing it into the program
pipeline, mirroring the existing device pre-flight `probe_alsa_open`
(`engine/audio.rs`) and the GOP probe (`engine/probe.rs`). The probe realizes the
leg's source chain into a throwaway pipeline feeding an `appsink` and requires an
actual FRAME within a bound — NOT merely the PLAYING state. This is load-bearing:
a signal-less `rk_hdmirx` v4l2src negotiates its advertised caps and reaches
PLAYING while emitting no frames (confirmed on the board), so a "reached PLAYING"
check alone would mis-classify a dead HDMI input as playable and leave the stream
frozen on it. A leg that yields no frame is NOT spliced into the live graph — it
degrades to a placeholder. The always-present test-pattern fallback legs
(`LEG_A`/`LEG_B`) provide pattern fill per the current mixer semantics, so the
stream continues on the remaining legs. Because only frame-producing legs ever
enter the program pipeline, the whole-pipeline PLAYING transition can no longer
fail (or freeze) on a dead leg.

The degrade/fatal decision is a PURE function, `plan_capture_start`, over each
capture leg's readiness (`engine/capture_resilience.rs`):

- **no signal-less legs** → `Proceed` (splice all, unchanged path);
- **≥ 1 playable capture leg** → `Degraded { degraded }` (drop the signal-less
  legs, keep the stream);
- **zero playable capture legs** (every real source signal-less) →
  `Fatal { unavailable }` — the typed start failure.

The readiness itself comes from an injectable probe seam on the engine (real
GStreamer preroll in production; a fake readiness map in tests), the same
`#[cfg(test)]` factory pattern as `test_session_factory`. This is what lets the
new behavior be proven red→green with fake legs, no hardware.

**Amendment (2026-09-01, schema 0.12.0): `SignalLess` was one word for three
failures.** `LegReadiness` originally carried a single `SignalLess` variant, so a
receiver with nothing plugged in, a converter that could not negotiate the source's
real offering, and a camera another process already owned all reported the same
thing — and the operator was told "no signal" in all three cases. The RK3588 v7.2
converter regression is exactly the middle case: the leg failed
`Got 1 dmabuf but needed 2` and surfaced as `signal-less: /dev/video2`, which sent
the investigation looking at the cable.

`LegReadiness::SignalLess` is therefore replaced by `LegReadiness::Unavailable(cause)`
carrying typed causes. The old variant maps to **`no_signal`** — that
name now means only what it says. Classification is by the probe's BOUNDED OUTCOME,
never by string-matching a GStreamer message:

| Probe outcome | Cause |
|---|---|
| a sample arrived within the bound | `Playable` (unchanged) |
| bus error whose domain is `ResourceError::Busy` (EBUSY) | `device_busy` |
| any other bus error during start, `not-negotiated` included | `negotiation_failed` |
| never reached PLAYING, no bus error | `negotiation_failed` |
| reached PLAYING, no bus error, no sample within the bound | `no_signal` — the old `SignalLess` |
| RK3588 has neither a READY-verified `rgaconvert` nor the exact RGA2 V4L2 endpoint | `no_silicon_converter` |

The DECISION table above is untouched: `plan_capture_start` still keys on
"playable vs not", so §1's degrade, §2's only-source `Fatal`, and every existing
capture-start assertion behave byte-identically. What changed is that
`CaptureStartPlan::{Degraded,Fatal}` now carry `CaptureCauseEntry { device, cause }`
instead of a bare id, so the cause reaches both error surfaces.

Wire shape (additive, old-consumer-safe — see the Non-goals amendment below): a
degraded runtime notice keeps `code: "capture_video_error"` and gains an optional
`capture_cause`; a rejected `start` keeps `cerastream.params.invalid` and the stable
`capture-source-unavailable` message token and gains
`error.data.capture_causes: [{device, cause}]`. Deliberately NO new
`ProcessErrorCode` member: an older binding validates that enum as CLOSED and would
drop the whole event on an unknown code, whereas its ordinary Zod object simply
strips an unknown optional sibling. Never parse the human message for a cause.

### Capture-failover policy preparation [PARTIAL]

**2026-09-23 host matrix follow-up [PARTIAL].** Twenty-nine named scenarios
exercise ordered capture status, real appsink frame production, active identity,
degraded roster, event-bus absence of internal `config-change`, and watchdog
health across bus/registry/source-change loss, returns, slow-lane recovery,
composition, passthrough, adaptation, safe harbor and transport loss. The
compositor is a real host `fallbackswitch` standing in for the RK3588
compositor; the compressed UVC source in the passthrough rows is host-encoded,
not a real USB device. An all-links-down row proves the in-graph standby switch
needs no transport reconnect or rebuild; it does not claim indefinite watchdog
health when no media can be delivered. The timeout row checks watchdog health
only after retained retirement completes. No board or physical-camera
acceptance is inferred.

Three integration defects were exposed and corrected at their owners, at the
time this paragraph was written. An absent composition secondary was listed as
degraded while `capture.state` remained `normal`; it now reports `degraded`.
An attributed primary-leg bus error in a composition bypassed the down latch
via a separate code path that then existed for the (since-reverted) black
floor; it now takes the same `fault_composition` handler every other
primary-loss trigger does — see §11's 2026-09-23 (todo 17) supersession note
for why that floor no longer exists. An active passthrough source omitted
`capture` altogether; it now reports `normal` with its actual input id until
the internal Suspend replaces it with the transcode standby session. No wire
shape or operator config event changed.

**2026-09-23 integration supersession.** The historical preparation description
below records the pure planner stage. The loss paths, the live rebind recovery
lanes, the internal-start/transition paths and the opt-in rate adaptation are all
wired as of this date; §9 to §12 below are the current contract for each.
The three-phase tick snapshots under `inner`, probes outside it, and commits under
a session-generation check. Five failed immediate probes schedule retries after
2/4/8/16/30/30… seconds, rather than abandoning that camera. Only a registry
absent→present edge resets its lane, and an add within three seconds of our own
leg or throwaway-probe release is ignored: libuvc detaches `uvcvideo` itself, so
its returning node is not proof of a physical replug. Routes with the same present
device produce one job. An intended camera rejoined while another camera is active
stays non-active for three stable seconds after commit; another degrade restarts
that dwell. A rejoin while on standby exits standby immediately. Operator starts
with zero playable cameras still fail typed. These are fake-clock host results,
not new board evidence. The older permanent-abandonment statements in §3, §6,
and the HDMI source-change discussion are historical pre-integration behavior.

The pure `capture_resilience/loss_policy.rs` planner now classifies bus errors,
registry vanish and HDMI source change by the same rule: an attributed switching
leg with another live real camera degrades; the last live real camera enters
standby. A previously degraded leg is ignored; an unattributable or foreign error
surfaces. Composition distinguishes primary and secondary faults and suppresses
secondary fallout after its primary has gone down. Passthrough needs an attributed
live leg. At the pure-planner stage this described, nothing was wired: the
only-camera bus error still surfaced and no black standby graph existed. That is
history; §9 records the wired behaviour.

`plan_capture_start` still means an operator start; an origin-aware pure entry
point plans a standby start only for an internal replacement with no playable
camera. The new recovery planner retains five immediate probe attempts then
delays subsequent attempts by 2, 4, 8, 16 and 30 seconds (30 repeats). A genuine
add outside the 3-second self-release window resets it; re-promotion waits for
3 seconds of stability. Rejoins dedupe on present id and fallback selection ranks
capture intent, native source mode, descending source fps and discovery order,
with synthetic/network excluded and standby last. The live rebind budget and
selection remained unchanged at that pure-policy stage; later integration has
replaced these limits as described in the supersession above.

**2026-09-23 passthrough continuation [PARTIAL].** The compressed source,
parser and queue are named `passthrough:<input_id>:<n>` before realization;
the mux and appsink keep their egress names. An attributed source error is
checked against the session's actual input and queues one internal Suspend
instead of publishing the raw error. The projection preserves the codec,
geometry, rate, audio and transport, changing only `video_passthrough` to off
and materializing the actual input id if the operator had selected Auto.
The internal start's ordinary zero-playable path then selects the black standby
leg. The transcode session's rebind clock must show the SAME input committed
for three stable seconds before Resume requests the original passthrough policy.
Force-mode GOP refusal and auto-mode eligibility resolving to transcode both
fail the resume gate; safe harbor is followed by another off-mode Suspend, with
three failed resumes maximum and one exhaustion notice. Capture status reports
the typed suspension cause, original transition time and attempts (including
the composition cause left unreported by todo 11). No passthrough graph fallback
leg, eligibility rule, operator intent, or board qualification changed.

### 2. Only-source-missing keeps the typed failure (negative case)

The degraded policy applies ONLY when at least one other capture leg can play. A
single-device pipeline whose ONLY requested source is signal-less has no playable
capture leg, so `plan_capture_start` returns `Fatal` and the start fails with the
typed `cerastream.params.invalid` error (stable `capture-source-unavailable:`
prefix, the same wire-contract shape as `audio-device-unavailable:`). The
internal test-pattern fallback legs do NOT count as "a playable real source" — a
stream that requested a real capture must not silently become a colour-bars
stream. This preserves the existing single-device failure semantics exactly.

Build/splice failures (element construction, unresolvable format/decoder) keep
their current behavior: a splice failure of the explicitly-selected device is
still fatal, a non-selected one is still skipped. The probe is additive — it only
adds the PLAYING-readiness gate on top.

Capture intent is also per-device at this boundary. The explicit pipeline family
is used for the effective selected device (the requested `input_id`, or the first
device when no ID was supplied). Every non-selected fallback is resolved as
`Auto` from its own caps for both initial splice and hotplug rebind. This prevents
a selected MJPEG request from constructing an `image/jpeg`-capped leg for a raw
onboard device while preserving fatal selected-device failures.

### 3. Mid-stream vanish → bounded rebind on return (hotplug-driven)

`Engine::capture_rebind_tick`, driven from the `run.rs` supervision loop
alongside the existing ticks, reconciles the live session's capture legs against
the hotplug `DeviceRegistry` (fed by the `GstDeviceMonitor` `DeviceEvent`s — the
SAME device-monitor stream `list-devices` and the audio meter already consume, no
parallel mechanism):

- a live leg whose device VANISHED from the registry is torn down and recorded as
  degraded (the fallbackswitch fails over to a remaining leg / pattern fill);
- a previously-degraded device that RETURNS and probes playable is re-spliced onto
  the live switch, under a bounded per-device attempt budget so a device that
  flaps on the edge of readiness can never spin the loop.

The commit lock also covers the completed recovery transition. A known ID passes
`Lost → Probing → Standby`; a new ID passes `add_source → pre_rolled` to reach the
same standby state. Only then is the realized leg committed, degradation cleared,
and recovery announced. A rejected transition discards the attempted leg, consumes
one rebind attempt and emits no recovery/promotion success. Automatic selection
requires an existing program-switch pad and FSM acceptance before either the
real pad or `Session.active` changes. The session roster predicate stays strict:
`Probing` is not a recovered standby.

Hardware-free regressions in `engine/tests/capture_resilience.rs` exercise active
and standby same-ID return through the production tick, query, serialized
`active_encode`, and actual `switch-input`; two negative tests pin refused
automatic selection and a rejected recovery commit after an unlocked probe.

### 4. Degraded state is visible — no silent frame-freeze

The degrade path is never silent:

- the active input is re-pointed to a playable leg, so the streaming `Status`
  reports a live `active_input`, `pipeline_playing: true`, and an advancing
  `frames_emitted` — the stream is demonstrably NOT frozen;
- an `Event::Error` notice (`ProcessErrorCode::CaptureVideoError`, engine source,
  a `capture input '<id>' unavailable (no signal); streaming continues …` reason)
  is published on both start-degrade and mid-stream vanish — the same non-fatal
  notice pattern the bus watch (`engine/pipeline.rs::bus_loop`) and the reconnect
  backstop already use. A health consumer renders this as DEGRADED-not-dead.

The engine tracks the degraded set internally on the session. A richer additive
`active_encode.degraded_inputs` wire field is a deliberate FUTURE addition, held
back here to avoid a schema bump immediately after the 0.8.0 bindings publish
(Todo 22 / PR #63); the `Event::Error` notice already satisfies the
"visible via existing events" requirement without moving the wire schema.

### 5. Operator source is re-promoted when it returns (PR #66)

Decision §3 tears a vanished active leg down and fails the fallbackswitch over to
a remaining leg. On its own that is not enough: when the SAME hardware returns —
possibly renumbered to a NEW engine device id after the replug — the returning
leg was re-spliced but the active pad stayed on the fallback, so the operator's
chosen source silently stopped being live. PR #66 closes that gap.

The engine now tracks the operator's *intended* active source (`ActiveIntent`)
distinctly from the currently-active leg, matched by the reboot-stable device
identity (`stable_id`, the same published field the CeraUI source list keys on),
falling back to the raw engine device id when no stable identity is available so
a same-id return still matches. On a hotplug rejoin (`capture_rebind_tick`):

- the returning device is re-promoted to the ACTIVE pad — not merely re-spliced —
  with a visible status event, so the operator's selection resumes automatically;
- **unless** the operator explicitly switched to a different source during the
  outage — an explicit `switch-input` supersedes the intent, and the returned
  original is re-spliced as a fallback leg but NOT re-promoted;
- a RENUMBERED return (new engine id, same hardware) is reconciled by stable
  identity alongside the existing same-id path, so the new node is matched to the
  intent and promoted; a genuinely different device (no stable-identity match) is
  never adopted;
- the settings follow the camera to its new node (`config_change/moved_camera.rs`).
  An Apply that leaves the input alone, and the way back after a refused one, look
  the input up by its engine id. Without this they would address the old node, and
  the stream would end or go to another camera. The id stays as it is while a
  suspended stream waits for its source, and where nothing tells two cameras apart.

A `change-config` on a live stream leads to the same wait. When the picked camera
cannot play in the new graph, the camera on air stays the active leg and the intent
stays with the picked one, so its return promotes it as above. Every other camera the
old graph was waiting for is carried over as degraded too, or its return would find no
leg to rejoin.

This is additive: it reuses the already-published `stable_id` (no IPC/schema
change, no npm publish). CeraUI's routing seam performs the symmetric recovery on
the persisted `config.source` id (self-heal across a renumber — CeraUI PR #197),
so the engine promotion and the UI's saved-selection resolution agree on the same
stable identity.

### 6. A POST-SPLICE failure degrades through the SAME machinery (PR #80)

Decisions §1-§3 cover a leg that fails DURING pre-flight (excluded at start) and a
leg whose device VANISHES from the hotplug registry (torn down mid-stream). A leg
that PASSES pre-flight, is spliced, and then fails was covered by neither, and it
had no graceful path at all.

The gap was reachable and was hit on the board (Wave H, drill 4a). The pre-flight
probe realizes a leg's spec into a throwaway pipeline and then realizes the SAME
spec again into the program graph (the deliberate double-open, see Consequence
below); a `v4l2src` can lose the buffer-allocation race in that re-open window and
error out moments after being declared playable. `journalctl` recorded exactly that
for `/dev/video0`: `Failed to allocate a buffer … gst_v4l2src_create() … Internal
data stream error … streaming stopped, reason error (-5)`.

Two things then went wrong, both because the failure landed in the ONE generic
handler (`engine/pipeline.rs::bus_loop`), which had no idea which leg an error came
from and no access to session state:

- the operator got the raw GStreamer string as a `CaptureVideoError`, rendered as
  "Capture card error (video). No automatic restart is scheduled." — instead of the
  §4 calm notice, on a stream that was in fact still healthy on its other leg;
- the leg never entered `Session::degraded_inputs`. That list is what `plan_rejoins`
  iterates, so the §3 rejoin loop could never consider it. The onboard HDMI-RX is a
  fixed SoC peripheral that never leaves the registry — losing cable signal is not a
  hotplug vanish — so the §3 teardown branch, the only writer of `degraded_inputs`,
  never fired for it either. The leg sat in an untracked limbo and every manual
  `switch-input` to it answered `device not found` for ~90 s, until an unrelated
  hotplug event happened to refresh the device list.

A post-splice bus error is now routed into the SAME degrade the §3 teardown performs
(`engine/capture_rebind/bus_error.rs`). `Session::degrade_capture_leg` is the single
writer both paths share: tear the leg out of the graph, record its id in
`degraded_inputs`. Nothing new is invented for recovery — the leg is simply handed
to the §3 rejoin machinery, which re-splices it on a later tick once it probes
playable again (Todo 36's re-promotion applies unchanged when it was the operator's
source).

**Attribution.** Every capture-leg element is named `capleg:<leg-id>:<n>` at
construction (`bus_error::named_capture_leg_spec`, the single seam
`realize_capture_leg_probed` resolves a spec through). A bus error's `src` object is
walked up its ownership chain until one of those names is found, so an error raised
against a pad resolves to its element's leg. Attribution is deliberately by NAME
rather than by identity against the live leg list, because a failing leg commonly
posts a second error (the source's own failure, then its queue's `Internal data
stream error`) after the first one already tore it down — and because a concurrent
hotplug reconcile can tear it down between the message being posted and popped. In
both cases the leg is already gone from `Session::legs`, and the second message must
still be recognised or it would republish the raw error and undo the calm notice.

**Fatal vs degradable.** The split mirrors §1's `plan_capture_start` exactly, and
§2's contract is unchanged:

| Bus error | Disposition |
|---|---|
| not attributable to a capture leg (encoder, mux, transport, audio) | `Surface` — the generic `CaptureVideoError` is published verbatim, as before |
| attributable, and ANOTHER capture leg is still live | `Degrade` — teardown + `degraded_inputs` + the §4 calm notice; the raw error is suppressed |
| attributable, but it is the ONLY live capture leg | `Surface` — the only-source failure is never silently degraded. **Superseded 2026-09-23 for transcode switching sessions: see the note directly below.** |
| attributable to a leg already in `degraded_inputs` | nothing is published — the calm notice is already out |

The always-present test-pattern legs are NOT counted as live capture legs, so the
last real source dying can never be silently reduced to a colour-bars stream. And
`Surface` means exactly what it meant before this change: the event is published and
teardown/restart stays the supervisor's call (ADR-0002) — no new termination
behaviour is introduced.

**Superseded 2026-09-23 for transcode switching sessions.** The third row above and
the "supervisor's call" sentence no longer describe what a transcode switching
session does when its LAST live real camera fails mid-stream. That case is now a
typed **standby**: the session switches to the always-built black standby leg,
keeps the SRT stream alive, keeps the lost camera rejoinable, and leaves standby
the moment any real camera returns. The raw error is not published, no supervisor
restart is scheduled and no test pattern is promoted. §9 below is the contract.
The `Surface` row is still exactly right for an error that cannot be attributed to
any capture leg, and for a genuine compositor-origin refusal in a composition
session (§8, §11). The operator START contract of §2 is untouched: a start with
zero playable cameras still fails typed. The policy record is the root workspace's
OpenSpec change
[`openspec/changes/capture-failover-resilience/`](https://github.com/CERALIVE/ceralive/blob/master/openspec/changes/capture-failover-resilience/proposal.md).

**Concurrency.** The bus watch runs on its own thread and previously touched no
engine state. It now holds an `Arc<Mutex<Inner>>` — the SAME lock the run-loop ticks
take — so a bus-error degrade and a `capture_rebind_tick` degrade are serialized by
one mutex and cannot double-process a leg: whichever runs second finds the id already
in `degraded_inputs` and publishes nothing. The lock covers only the decision,
teardown and bookkeeping; the notice is published after it is released, matching the
extract-then-publish shape the ticks already use.

**Known bound (unchanged by this change; superseded 2026-09-23).** Recovery was
governed by §3's existing `REBIND_ATTEMPT_BUDGET` (5 probes per device, reset only
on a successful rejoin). A leg whose device was present but stayed unplayable past
that budget remained degraded for the rest of the session. The five probes are now
only the FAST lane of a per-device recovery lane that keeps retrying on a slow
schedule for the whole session; §10 below replaces this paragraph.

**Operator-copy note (CeraUI-side, NOT fixed here).** CeraUI resolves a runtime error's
user-facing message from its `code` alone (`cerastream-error-mapping.ts` →
`PROCESS_ERROR_MESSAGES`), and the §4 calm notice reuses `CaptureVideoError`. So the
notice currently renders with the same "Capture card error (video)" copy as a real
fault; what this change fixes engine-side is that the alarming event is no longer
emitted at all for a degradable leg, and its reason string now carries the calm
"streaming continues" text. Distinguishing the two on screen needs a CeraUI change
(or a distinct wire code), which is deliberately out of scope for this engine fix.

### 7. A device this engine holds through libuvc is NOT absent

Every decision above reads the v4l2 `DeviceRegistry` as the authority on whether a
capture device is present. For one capture family that authority is wrong, and it
is wrong about a device the engine is actively streaming from.

`libuvch264src` does not open `/dev/videoN`. It drives the USB device through
libuvc, which **detaches the kernel `uvcvideo` driver** for the whole session, so
the camera's v4l2 node disappears the instant the leg opens it. `GstDeviceMonitor`
reports that as a device removal — byte-identical, from the registry's point of
view, to an unplug. Measured on a Rock 5B+ with a DJI Osmo Pocket 3: the node
vanished ~1 s after `start` and `capture_rebind_tick` tore the leg down as
"device vanished mid-stream" ~2 s later, failing the operator's chosen camera over
to HDMI while `list-devices` dropped it entirely and CeraUI badged it `Lost` /
"Device disconnected".

**The element, not the registry, is the authority for a libuvc-driven leg.** Only
the element holds the device, so only its failure is evidence of a real
disconnect — and that path already exists (Decision §6). `engine/held_devices.rs`
is the seam that stops the registry overruling it: a capture leg whose resolved
`InputKind` is `UvcH264`/`UvcH265` records the `DiscoveredDevice` it holds, and
both consumers of "is this device present" — `capture_rebind_tick` and
`list-devices` — union that set over the registry snapshot.

Three properties make this a scoping, not a suppression:

- **Keyed on the leg's resolved `InputKind`, never on a model.** No vendor,
  product, or display-name test appears anywhere in it. Every UVC-H.264/H.265
  camera behaves the same way because they all go through libuvc; every
  v4l2-driven family (`HdmiV4l2`, `Mjpeg`, `Camlink`) is untouched, because for
  those a missing node genuinely IS a disconnect.
- **Bound to the LEG, not the device.** The record lives on `Leg`, so
  `teardown_capture_leg` (the single path both the hotplug reconcile and the
  bus-error degrade go through) removes it. A camera whose leg was degraded by a
  genuine mid-stream USB failure stops being vouched for on the very next tick.
- **Nothing is held while idle.** With no live leg the set is empty, so a real
  unplug of the same camera between sessions reports lost exactly as before.

`held_for` is deliberately best-effort: a device whose `InputKind` cannot be
resolved holds nothing, because claiming to hold a device whose leg then fails to
build would keep a genuinely absent device listed for the whole session — the very
failure this decision exists to prevent.

**This does not remove the node's absence, it removes the misreading of it.** The
node is still gone while the camera is open; the companion libuvc fix
(CeraLive/libuvc, `uvc_close` teardown) is what makes it come BACK afterwards
instead of the interface being left bound to no driver at all.

### 8. Audio-device transitions use the same published registry contract

Audio capture does not splice through the video `capture_rebind_tick`, but its
presence contract is the same `DeviceRegistry`: one committed remove, one committed
add, and no provider-churn duplicates. The program's device⇄silence actuator owns
media continuity and bounded source rebuild; the registry owns inventory truth. After a
registry-confirmed removal, presence authorizes that rebuild but does not prove delivery.
The rebuilt source must push a fresh buffer through its leg head before the actuator
re-selects it; cached `fallbackswitch` pad health cannot promote a silent new proxy and
stall the shared mux. PipeWire therefore keeps a stable `appsrc` device leg in the
program graph and owns the real `pipewiresrc` in an independent normalized
`appsink` bridge. Recovery rebuilds only that bridge and waits for its sink pad to
observe a captured buffer; the program selector/mux is untouched and remains on silence
until the fresh-delivery fence permits re-promotion. ALSA keeps the direct single-handle
rebuild and blocks its stable leg during in-place source replacement.

Board verification (`cbe0f8c3…`, 2026-08-30) exercised that boundary against the
physical DJI receiver during a live H.264/AAC SRT session. Output bytes and production
frames advanced continuously across remove/add, real program levels returned within
about 4.5 seconds, and ffprobe found both streams. The unit stayed active with zero
restarts.

The production registry must therefore have a real event sink. A registry backed by
`NullSink` can update `list-devices` while silently discarding every transition,
which is exactly what the 2026-08-30 PipeWire USB drill observed. The engine now
projects committed `DeviceAdded`/`DeviceRemoved` records onto the IPC `device` topic;
`SourceLost` remains separate and is not emitted as a duplicate removal.

The idle meter consumes the same transition with backend-specific recovery. ALSA
reopens its existing sidecar pipeline after the card returns. PipeWire discards the
parked sidecar and realizes a fresh one from the new registry record: the old
`pipewiresrc` proxy remains attached to the vanished node across NULL→PLAYING, a
physical DJI power-cycle reproduced this while a service restart restored levels.
Because PipeWire may first publish a serial-only identity and later refresh the same
registry row with its final `node.name`, the meter compares the resolved capture target
as well as the persisted card selection and rebuilds on either change.
If the first fresh proxy opens before the returned node can deliver, the meter retries
one new realization after its two-second delivery probe before demoting the target.

## Consequence

HDMI-RX SOURCE_CHANGE uses the same rebind context and teardown/probe/rejoin
machinery (2026-09-05). A nonblocking receiver subscription supplies the trigger,
including color-only changes, and emits `capture_video_error` with the typed
`source-changed` cause. The bus-error router checks pending source events too, so
the source's negotiation error cannot win the race and surface raw. A new signal
resets only that receiver's attempt budget; rebuild queries current G_FMT instead
of retaining the old format. Refused rebuilds publish their new typed cause.
See [HDMI-RX negotiation](hdmirx-negotiation.md) for format and color limits.

### The empty event queue answers `-ENOENT`, not `EWOULDBLOCK` (2026-09-19)

That trigger never fired on a real board. `SourceChanges::take_changed` accepted only
`ErrorKind::WouldBlock` as "no event pending" and returned `Err` for everything else,
and `reconcile_source_changes` retires a watch on `Err`. But a non-blocking
`VIDIOC_DQEVENT` against an empty queue answers `-ENOENT`:
`drivers/media/v4l2-core/v4l2-event.c::__v4l2_event_dequeue()` opens with
`if (list_empty(&fh->available)) return -ENOENT;`, and `v4l2_event_dequeue()`'s own
blocking wrapper loops `while (ret == -ENOENT)` around it — which is what establishes
`-ENOENT` as the benign empty answer rather than a fault.

So the watch was retired on the FIRST poll of every session, seconds after start, with
the subscription itself succeeding (`subscription unavailable` count over three days:
0). Production journals from a released build carry **303 retirements over three days**,
one per session, including during the original physical-unplug reproduction:

```
HDMI source-change watch retired: device=/dev/video0 error=No such file or directory (os error 2)
```

`-ENOENT` is now accepted alongside `WouldBlock`. The allowance is scoped to an error
from that one ioctl on an fd this type already owns — a device that genuinely vanishes
under an open fd answers `ENODEV`, and `subscribe`'s own `open`/`VIDIOC_SUBSCRIBE_EVENT`
failures never reach the drain — so a real fault still retires the watch.

**What this restores, and what it does not.** With the watch dead, a returning cable
could not reset the receiver's attempt budget, so recovery rested entirely on the rejoin
loop under `REBIND_ATTEMPT_BUDGET = 5`. At the 200 ms run tick and the 500 ms rebind
probe timeout that budget is spent in roughly **1–3.5 s of cable-out time**, and the
HDMI-RX node never leaves the registry when signal drops, so every tick finds the device
"present" and burns an attempt. A realistic camera swap outlasts that and left the
primary permanently degraded. This restores the intended "wait for the real
`V4L2_EVENT_SOURCE_CHANGE`, then retry immediately" behaviour. It does **not** make the
stream keep producing output during the swap — secondary-only fallback while the primary
is absent is a separate, larger change and is deliberately out of scope here.

Host-verified against a stubbed ioctl layer (empty-queue `ENOENT` keeps the watch armed,
the historical `EAGAIN` answer is unchanged, a queued `V4L2_EVENT_SOURCE_CHANGE` is still
dequeued and reported, and `ENODEV`/`EBADF`/`EINVAL`/`EIO` still retire the watch — the
non-vacuity control proving the allowance swallows nothing else). No board ran this fix.

- Starting a stream on a board with a signal-less HDMI-RX input alongside a live
  USB capture succeeds DEGRADED instead of failing — the RØDE path is no longer
  blocked by the `/dev/video0` leg.
- The whole-pipeline PLAYING transition only ever sees legs that individually
  reached readiness, so no single leg can fail the aggregate.
- The device pre-flight double-opens a device (probe, then the real leg) exactly
  as the ALSA audio path already does (`probe_alsa_open` → `attach_device_audio`);
  the probe uses a short bound and a clean NULL teardown to minimise the re-open
  window.

## Non-goals (explicit)

These were the non-goals of the original decision (Todo 35) and its §5 to §8
amendments. Several are **amended 2026-09-23** by the capture-failover effort
(§9 to §12); each amendment is inline so the original scope stays readable.

- **No new mixer features.** The `fallbackswitch` semantics, the switch engine,
  and pattern-fill behavior are untouched; degrade reuses the existing fallback,
  it does not add compositing, PiP, or any new switch mode.
  **Amended 2026-09-23:** the switch engine and `fallbackswitch` are still
  untouched, but two additions sit on top of them. A transcode switching
  session always builds one passive BLACK standby leg beside `a`/`b` (§9); and
  composition can SUSPEND to a secondary-only switching session and RESUME to
  PiP (§11). Neither is a new switch mode an operator can select; both are
  internal legs or transitions the engine drives itself. (A third addition, an
  in-graph black floor keeping the composition picture non-zero during the
  suspend grace period, shipped briefly and was reverted at todo 17 — its
  board-verification row was OWED with no board access; see §11's dated
  supersession note.)
- **No change to the only-source-missing failure semantics.** A single missing
  source still yields the typed start error.
  **Amended 2026-09-23:** still true of an operator START (`StartOrigin::Operator`,
  §2). No longer true MID-STREAM: losing the last live camera in a transcode
  switching session enters standby instead of surfacing (§9), and an INTERNAL
  start with zero playable cameras admits the standby leg instead of failing
  (§11, the safe harbor).
- **No physical mid-stream signal-return verification here.** Board QA proves the
  DEGRADED-START software behavior (health degraded-not-dead with a second live
  leg). Plugging a real signal back in mid-stream to confirm the physical rejoin
  is deferred to the H3 hardware drill (Todo 42), where an operator is present.
- **No new operator-facing error code (§6).** The bus-error degrade reuses the §4
  notice verbatim, so no wire schema moves and no npm publish is needed. Splitting
  "degraded" from "capture fault" in the operator's toast is a CeraUI-side change.
- **No change to the rebind attempt budget (§6).** A leg that stays unplayable past
  `REBIND_ATTEMPT_BUDGET` is still left degraded for the session.
  **Superseded 2026-09-23:** `REBIND_ATTEMPT_BUDGET` is now the fast lane only.
  After it is spent the device moves to a slow lane (2/4/8/16/30/30… s) and is
  retried for the rest of the session; a genuine physical re-add resets the lane
  (§10). Nothing is left permanently degraded any more.
- **No schema/bindings change.** Degraded state rides existing events; the richer
  `degraded_inputs` field is deferred (see Decision §4).
  **Amended 2026-09-23 (schema `0.21.0`):** the deferred field has landed, as
  `active_encode.capture.degraded_inputs[]` inside the additive capture status
  block (§12 and [`schema.md` 0.21.0](../adr/schema.md#0210--capture-standby-suspension-and-backup-source-modes)).
  Still field-additive on an existing event; the engine advertises
  `capture-standby` and `failover-rate-policy` at runtime. Bindings `2026.9.11`
  were prepared, not yet published, at this amendment; that package has since
  been published with schema `0.21.0`.
  **Amended 2026-09-01:** still true of the degrade MECHANISM, no longer true of the
  wire. Schema `0.12.0` adds the optional `capture_cause` on the existing event and
  `error.data.capture_causes[]` on the existing start rejection (§1 amendment). Both
  are field-additive on surfaces that already existed — no new event topic, no new
  method, no new `ProcessErrorCode`, and `V1_METHODS` unchanged — so a pre-0.12.0
  consumer strips the additions rather than dropping either envelope.
- **No held-device state on the wire (§7).** `list-devices` reports a held device
  exactly as it reported it before the leg opened it; there is no new "held" flag,
  so no schema moves and no npm publish is needed.
- **§7 does not make the v4l2 node survive.** Keeping the kernel driver attached
  across a libuvc session is a libuvc concern, fixed there; §7 only stops the
  engine reading its own open as an unplug.

## §8 — A composition primary loss is ONE fault (2026-09-19)

Physical HDMI unplug during a live HDMI+BRIO composition on the OPi, 2/2 runs
(`cerastream 2026.9.5`, kernel `7.2.0-ceralive-rk3588`). The session never
recovered: `pipeline_playing` false and `frames_emitted` frozen byte-identically
across every later status tick, with no rejoin when the cable returned even though
`list-devices` confirmed the receiver had relocked.

### The mechanism

`rgacompositor` refuses a frame it has no primary for and returns
`GST_FLOW_NOT_NEGOTIATED` (`gstrgacompositor.c:639-649`, `:729-736`).
`gst_aggregator_aggregate_func` answers an `aggregate()` error by calling
`gst_aggregator_pad_set_flushing` on EVERY sink pad (`gstaggregator.c:1540-1551`),
so each surviving leg's chain function returns that same flow error upstream and
each leg posts its own `Internal data stream error`. One physical event produced
one error per leg plus the compositor's own.

### Two defects

1. **The untouched secondary was reported failed.** Its forced follow-on error was
   read as an independent BRIO failure, so a camera nobody touched was torn out of
   the graph and reported `capture input unavailable`.
2. **The primary had no recovery record.** In composition mode a primary-leg error
   was dispositioned `Surface`, so `degrade_capture_leg` never ran for it and it
   never reached `degraded_inputs` — the only input to `plan_rejoins`. Combined
   with §6's own observation that an onboard HDMI-RX never leaves the device
   registry, the primary sat in precisely the untracked limbo §6 exists to
   abolish, re-introduced for composition sessions only.

### The policy

- A compositor refusal and a primary-leg error are the SAME fault
  (`BusErrorDisposition::CompositionFault`), whichever reports first. Both degrade
  the PRIMARY and latch `CompositionSession::down`.
- While latched, every further leg error in that session is `AlreadyDegraded`:
  nothing published, nothing degraded. The latch is an EPISODE — cleared when the
  primary rejoins — so a later genuine secondary failure is independent again.
- The compositor is recognised by object IDENTITY against the session's own
  handle, never by matching the message text (§1 amendment's rule). An encoder,
  mux or transport error in a composition session still surfaces unchanged.
- The primary's rejoin also rebuilds the secondary, silently. Its aggregator pad
  is still latched at `NOT_NEGOTIATED` (only a fresh pad or a `STREAM_START`
  clears one, `gstaggregator.c:1965-1985`) and its source task already stopped, so
  a composition restarted with only a fresh primary refuses the very next frame.
- A genuine secondary-only failure against a healthy compositor is unchanged.

### Explicitly NOT done

- **No physical verification of the fix.** `snps_hdmirx` exposes no software
  "simulate no signal" facility: its only module parameter is `debug` (log
  verbosity), `power_present` is read-only, and the device carries no writable HPD
  knob. A driver unbind removes `/dev/video0` and is therefore a device-vanish
  event, a different condition. An operator-performed unplug/replug is still owed.
- **No schema or bindings change.** The fault reuses the existing
  `capture_video_error` notice; no new event topic, method or `ProcessErrorCode`.
- **No change to the rebind attempt budget.** Recovery past the budget still
  depends on the existing `V4L2_EVENT_SOURCE_CHANGE` reset in `source_change.rs`.
  **Superseded 2026-09-23** by the slow lane of §10; the source-change reset is
  still honoured, it is simply no longer the only way back.
- **No change to the only-source or non-composition dispositions.**
  **Superseded 2026-09-23** for the only-source case by §9, and for the
  composition primary by the suspend of §11 (an intermediate in-graph black
  floor design also shipped and was reverted at todo 17; §11's own
  supersession note has the detail). The `CompositionFault` latch of this
  section is still what EVERY primary-loss trigger takes, floor or no floor.

## §9 Standby — the last camera never stops the picture

**Recorded 2026-09-23. Host-verified; no board has run it.**

§6's third table row surfaced the only live camera's failure and left teardown to
the supervisor; that row is superseded for transcode switching sessions by this
section. A live broadcast does not want that answer: a raw error, a restart
into Idle, or a silent switch to colour bars are all worse than a black frame that
keeps the stream and its recording alive while the camera comes back. Every
mid-stream loss of the last real camera in a transcode switching session is now
ONE outcome, standby, whichever trigger reported it.

### The standby leg

`build_transcode_session` always builds a third passive leg beside the synthetic
`a`/`b` legs (`engine/build.rs::build_standby_leg`, id `STANDBY_LEG_ID =
"standby"`). It is black, not a pattern, and it goes through the same
`pipeline::build_leg` path the synthetic legs use, so it inherits their
pipeline-clock timestamping and their explicit `bt709` colorimetry for free. It
is linked and pre-rolled like every other leg, and it is invisible: it is never a
switch target (`session_switch.rs::switchable_leg` refuses it before any pad
check, so a `switch-input` to it answers the same refusal as an unknown id), it is
never ranked as a failover candidate (`rank_failover_candidates` orders it last
and behind every real camera), and it never counts as a live capture leg.

Composition sessions build no standby leg; their own primary-loss recovery is
§11's. Passthrough sessions have no `legs` at all, so standby is structurally
unreachable there until §11's passthrough suspend turns the session into a
transcode one.

### One loss policy

`capture_resilience/loss_policy.rs::plan_capture_loss` is the single pure
classifier for every mid-stream loss trigger: a post-splice bus error (§6), a
registry vanish (§3) and an HDMI-RX `SOURCE_CHANGE` (Consequence). It answers
from the session shape and the live-leg set:

| Trigger on a transcode switching session | Disposition |
|---|---|
| attributable leg, another real camera still live | `Degrade` (unchanged from §6) |
| attributable leg, it was the LAST live real camera | `Standby` |
| attributable to a leg already degraded | `AlreadyDegraded`, nothing published |
| unattributable, or a foreign leg id | `Surface`, the raw error, unchanged |

Composition answers `CompositionPrimaryLost` / `CompositionSecondaryLost` and
suppresses secondary fallout once its primary is down (§8's episode latch);
passthrough answers `PassthroughSourceLost` only for its own attributed input.
`bus_error.rs` routes the non-composition arm with the real session shape and the
real active id now, which is what made `PassthroughSourceLost` reachable at all.

`Session::enter_standby` is the one writer for the standby outcome: it degrades
the leg (so the id stays in `degraded_inputs` and stays rejoinable), moves the
switch to the standby leg through the same pad-plus-FSM admission every automatic
selection uses, records `standby_since`, and publishes exactly one
`capture_video_error` notice whose reason names standby. Capture status
(`capture_state.rs`) reports `state: standby`, `standby_since_ms`, no
`active_source` and the degraded roster.

### Bitrate floor

A black frame encodes to almost nothing, and a balancer that sees an empty send
buffer would ramp the encoder to its ceiling for nobody. `bitrate_bounds.rs`
saves the live bounds on standby entry and clamps the ceiling to
`STANDBY_BITRATE_FLOOR_KBPS` (300 kbps); a `reload-config` that lands while in
standby updates the SAVED pair, and standby exit restores whichever pair is
current. The stream stays connected at a rate the bond can hold trivially.

### Leaving standby

Standby ends the moment any real camera rejoins: the ordinary §3 rejoin commits
the returning leg, the ranked selector promotes it, the bounds are restored and
status reports `normal` or `degraded` again. Unlike §10's re-promotion dwell,
standby exit is IMMEDIATE, because there is no other real camera whose picture a
premature switch could disturb.

### What is proven, and what is not

- **Host-verified.** `engine/tests/capture_failover.rs` pins the leg's presence
  and invisibility, the standby outcome for each of the three triggers (bus
  error, vanish, HDMI source change on the last leg), the bitrate floor and its
  restore, composition building no standby leg, and standby exit on rejoin.
  `engine/tests/capture_failover_matrix.rs` drives the same outcomes through a
  real `fallbackswitch` graph with a production `appsink` and asserts the frame
  counter keeps advancing on the standby leg, that `config-change` is never
  published, and that watchdog health holds. An all-links-down row proves the
  in-graph standby switch needs no transport reconnect or rebuild.
- **Board-verified: nothing.** No RK3588 board was reachable during this work
  (`CERALIVE_BOARD_ENV_DIR` unset, no board contacted). A real USB or HDMI loss
  on a live SRT session, the receiver-side continuity check, and the black-frame
  luma check are todo 17's R-B/R-C rows and are OWED. Nothing here is a claim
  about a physical camera, the MPP encoder's behaviour on a black source, or the
  bond.

## §10 Recovery lanes

**Recorded 2026-09-23. Host-verified with a fake clock; no board has run it.**

§6's known bound left a device that stayed unplayable past five probes degraded
for the whole session. §3's budget reset only on a successful rejoin, so a camera
that was slow to come back, or came back after a long swap, was gone until the
operator restarted the stream. `capture_resilience/recovery_lanes.rs` is the pure
policy that replaces the budget; `capture_rebind.rs` wires it into the existing
three-phase tick (snapshot under `inner`, probe unlocked, commit under a
session-generation check, F6).

### Two lanes per device

`CaptureRebindCtx.lanes: HashMap<String, RecoveryLane>` replaces the old attempt
counter, keyed on the device's stable identity (falling back to the discovered
id). A lane starts FAST: the five immediate probes of `REBIND_ATTEMPT_BUDGET`,
one per tick, are unchanged. The fifth failure schedules the first SLOW probe two
seconds out; later failures walk `SLOW_LANE_BACKOFF_MS = [2000, 4000, 8000,
16000, 30000]` and then repeat at 30 s for the rest of the session. A device is
never abandoned.

### Only a genuine add resets a lane

A lane resets on a registry ABSENT→PRESENT edge, computed by diffing the raw
committed registry against `previous_present` each tick (seeded from the start
routes, and deliberately NOT the libuvc held-device union, so the first normal
tick cannot look like a hotplug and refill an exhausted lane). Two adds are
ignored as self-caused: an add within `SELF_CAUSED_ADD_WINDOW_MS` (3000 ms) of
our own leg teardown, and an add within that window of our own throwaway
pre-flight probe's release. `libuvch264src` detaches `uvcvideo` and the node
returns when the element lets go (§7), so a returning node after our own release
is not evidence of a physical replug. `last_self_release` is recorded at both
release sites; an add exactly at the window's edge is genuine, an add with a
future release timestamp is not.

Anti-livelock, measured on the fake clock: a self-caused remove/re-add cycle
repeating every slow-lane interval produced exactly 10 probes in 60 simulated
seconds (0×5 fast, then 2, 6, 14, 30, 60 s), with the next slow deadline at 90 s.
The budget never refilled on our own churn. The matrix's 60-second flap row is
the other bound: a GENUINE physical add every other second resets its lane each
time, so that row is bounded by the 31 physical-add opportunities, not by the
self-release schedule.

### Dedupe and re-promotion dwell

Rejoin routes that resolve to the same present device produce one job
(`dedupe_rejoins`), so a renumbered device with two stale routes is probed once.
An old renumbered route is retained in `degraded_inputs` through its probe and
cleared only at a successful commit; clearing it first meant a failed probe could
never be planned again.

The operator's intended camera is re-promoted only after `REPROMOTE_DWELL_MS`
(3000 ms) of continuous stability since its commit, checked every tick, while
another real camera is carrying the picture. A further degrade of that camera
restarts the dwell. Standby exit (§9) is exempt: there is nothing to protect.

### What is proven, and what is not

- **Host-verified.** `engine/tests/capture_resilience.rs` and
  `engine/tests/capture_failover.rs` drive the lanes through the production tick
  with an injected `test_clock` seam (`Option<Arc<dyn Fn() -> Instant>>`, `None`
  is `Instant::now()` in production): the 0/2/4/8/16/30 schedule, the
  self-release window on both release sites, the raw-registry diff, dedupe on a
  present id, the dwell before general re-promotion and the immediate standby
  exit. The 60-second churn count above is a test assertion, not an estimate.
- **Board-verified: nothing.** The self-release window is sized from the libuvc
  timing recorded in §7 and DELIVERABLE MODES (0.4 to 2.0 s node absence), not
  re-measured here. Whether a real replug, an HDMI unbind/bind or a flapping
  `authorized` toggle behaves like the fake clock says is todo 17's R-A/R-H rows,
  OWED.

## §11 Internal transitions and suspensions

**Recorded 2026-09-23. Host-verified; no board has run it.**

Standby (§9) keeps the picture alive without rebuilding anything. Three loss
shapes cannot be answered inside the running graph: a composition whose primary
is gone, a passthrough session whose only source is gone, and (opt-in) a backup
camera whose real mode is far below the session's. Each is answered by an
INTERNAL TRANSITION: the engine replaces its own session under the same
`lifecycle` lock an operator `change-config` takes, with a projection derived
from operator intent, and never on the operator's behalf. The top of this note
("Capture-failover internal transaction") records the transaction's mechanics
and the intent/projection separation; this section records what each producer
asks it for.

### The transaction, in one paragraph

`engine/internal_transition.rs` claims the same `change_in_flight` flag as
`change-config`, takes `lifecycle`, tears the outgoing session down through the
retained retirement path, and makes ONE outcome-gated start attempt at the
projection. On failure it retires that candidate and makes ONE more attempt at the
standby-only safe harbor (`intent.rs::standby_only_projection`: the operator's
codec, rate, audio and transport, no capture source, the black standby leg
selected, never synthetic `a`/`b`). If even that cannot be admitted or gated it
publishes ONE honest Idle plus one typed `capture_video_error` notice. `stop` and
`shutdown` set `transition_cancel` BEFORE waiting on `lifecycle`; the task checks
it only at phase boundaries and never races a timeout against a half-built
GStreamer start. The worst case, three 5 s teardowns plus two 25 s start-and-gate
sequences, is `INTERNAL_TRANSITION_WORST_CASE_BOUND_MS = 65_000`, asserted equal
to the `change-config` bound and the IPC constant. It publishes capture
`transition` status, never a `config-change` event, never a KnownGood proposal,
and never a capture-geometry write.

### Composition: down latch, then suspend, then resume

**Superseded 2026-09-23 (todo 17).** An earlier revision of this section (and
of the shipped engine) additionally built an in-graph black floor behind the
compositor's primary pad — `composition/build.rs::composition_floor_black_leg_spec` —
so the picture stayed black-with-overlay instead of freezing while the primary
was down. Todo 17's board drill matrix found its board-verification row (R-F)
unambiguously OWED (no board access at all in this execution), and the plan's
own FLOOR DECISION RULE requires reverting an OWED-or-failed floor. The floor,
its black leg, `capture_rebind.rs::fault_composition_floor`, and the a21ec5d
active-pad-selection fix that followed it are all removed. The paragraphs below
describe the current, post-revert mechanism.

Composition has no standby leg. A vanish, an attributed primary-leg bus error,
and a genuine compositor-origin refusal ALL take the SAME handler,
`capture_rebind.rs::fault_composition`, and latch `CompositionSession::mark_down`
(the same latch that existed before todo 11 — see §8). With no floor in front
of it, `rgacompositor`'s `sink_0` genuinely has no frame the instant the
primary is lost, so §8's aggregator cascade runs and the composition output
freezes for as long as that latch holds. If the primary has not rejoined
within `COMPOSITION_SUSPEND_GRACE_MS` (2000 ms, read from
`CompositionSession::down_since` — the latch's own timestamp,
`mark_down`'s one net-new piece of state), `composition_suspend.rs` requests
an internal `Suspend`: a switching transcode session on the secondary alone,
full-frame. Capture status reports `suspension.kind = composition_primary_absent`
with `since_ms` and `resume_attempts`. That session goes on waiting for the cameras
the composition had lost: a USB primary, which discovery stops listing, is a degraded
input of it and comes back by the ordinary rejoin.

The primary's identity for resume purposes is `IntentState.intended.input_id`, the
operator's explicit primary at composition start. When that device is committed
and stable for `RESUME_STABLE_DWELL_MS` (§10's 3000 ms dwell) and the secondary runs
under its own ID, `Resume` requests the original composition. A primary that was back
before the suspended session was built is an ordinary leg of it, and its dwell counts
from that session's commit. A resume that fails takes the safe harbor and is
followed by another suspend; after `MAX_RESUME_ATTEMPTS` (3) one notice is
published and the session stays suspended on the secondary. A primary the operator
never named (auto-resolved) can be suspended but not resumed; that is recorded as
a limit, not hidden. Losing only the SECONDARY still degrades it alone and now
reports `degraded`, not `normal` (a matrix finding).

### Passthrough: suspend to transcode standby, resume the same input

Passthrough elements carry `passthrough:<input_id>:<n>` names (mux and appsink do
not), so a source failure is attributable. An attributed error on the session's
actual input queues an internal `Suspend` whose projection keeps codec, geometry,
rate, audio and transport, sets `video_passthrough` to off and materializes the
real input id if the operator had selected Auto. That start's ordinary
zero-playable path admits the black standby leg (`StartOrigin::Internal`), so the
stream continues black rather than dying. Capture status reports
`suspension.kind = passthrough_source_absent`.

`passthrough_suspend.rs` watches the transcode session's rebind clock: the SAME
input committed for `RESUME_STABLE_DWELL_MS` requests `Resume` with the original
passthrough policy. A resume is judged on the REALIZED mode after `start_locked`,
before the outcome gate: an Auto request that resolves to transcode is a
successful start but a failed resume, exactly like a force-mode GOP refusal.
Three failed resumes end in one notice with the transcode session left suspended.
An active, healthy passthrough session reports `normal` with its input id (a
matrix finding; it reported no capture block before).

### Adapt and Restore

`rate_adapt.rs` is the third producer and is opt-in (§12 for the policy). It
requests `Adapt` at the backup's real mode and `Restore` with the ENTIRE original
operator request; both ride the same transaction, and a failed restore takes the
safe harbor, re-establishes the backup projection and retries at most three
times.

### Honest Idle

Every terminal branch of the transaction publishes Idle exactly once and restores
the persisted audio backend explicitly, rather than relying on `stop_locked`'s
early return when the session is already gone. A cancellation after a committed
start never publishes Idle while that session still owns capture. A transition
that cannot even reach the safe harbor tells the operator so with a typed notice;
it does not spin.

### What is proven, and what is not

- **Host-verified.** `engine/tests/internal_transition.rs` (17 tests) pins the
  claim ordering, the single un-timed start attempt, cancellation only at phase
  boundaries, `inner` never held across an await, exactly one Idle per terminal
  exit, no `config-change` ever, the intent/projection separation across a
  reverted and an applied operator change, and the safe harbor selecting the
  black leg. `engine/tests/composition_suspend.rs`, `passthrough_suspend.rs` and
  `rate_adapt.rs` pin each producer's request, dwell, attempt cap and exhaustion
  notice. The matrix drives composition through a host `fallbackswitch` standing
  in for the compositor, and passthrough through a host-encoded H.264 source.
  `git diff` against the pre-effort `config_change.rs` test file is empty: the
  operator transaction's own regression suite is byte-unchanged.
- **Board-verified: nothing.** `rgacompositor` is not installed on this host.
  Todo 17's R-F row (start, floor, rejoin) was found OWED — no board access at
  all in this execution — which, per the plan's own floor decision rule,
  required reverting the in-graph black floor (todo 11a) rather than shipping
  it unverified; see the dated supersession at the top of the previous section.
  The passthrough rows never opened a real USB camera. Nothing here claims a
  physical camera swap, a real `rgacompositor` refusal, or the encoder's
  behaviour across a live session replacement.

## §12 Backup source modes and retime reporting

**Recorded 2026-09-23. Host-verified; no board has run it.**

A backup camera is rarely the same camera. The session may be 2160p59.94 on
HDMI while the only other real source is a 1080p30 webcam. Before this effort the
backup leg asked its source for the session mode, refused `not-negotiated`, and
was never available when it mattered (the composition secondary case is the
board-measured instance: "THE SECONDARY'S SESSION RATE IS A CEILING, NOT A
PIN"). Three pieces make a backup honest.

### The source-mode ceiling applies to every backup leg

`capture/source_mode.rs::resolve_source_mode` is the pure classifier: from the
selected media family's cached `CapsEntry` ladder it picks the highest advertised
rate at a chosen geometry and the highest advertised geometry no larger than the
session's, answering `Native`, `Retimed`, `Rescaled`, `RetimedRescaled` or
`Unusable`. A width-list structure that cannot spell its width keeps the session
geometry at the known height and is judged device-wide for rate; a genuinely
1080p-max ladder selects 1080p under a 2160p session; missing evidence keeps the
session values so the existing refusal stays visible. `CaptureLegBuild::per_device`
applies BOTH axes to every NON-selected capture leg at start and at rejoin
(`capture_rebind.rs` recomputes the verdict from the freshly returned device and
carries it through the unlocked probe into the generation-fenced commit). The
SELECTED leg's overrides are never touched, so the honest refusal for a camera
that cannot do what the operator asked survives; its `source_mode` reports the
session mode as `Native` only if its ladder can reach it, else `Unusable`. A 480p
session is the exception: a compressed USB camera is opened at its smallest
larger rung with the session's rate (`camera_source_mode`), then `Rescaled`.
`Leg.source_mode` is `None` for synthetic, network and composition legs. RK3588
HDMI-RX is judged from queried DV timings, not `SourceSpec` caps.

### Ranked failover, synthetic excluded

`Session::select_failover_leg` (`session_switch.rs`) replaces the old
`legs.first()` when the active leg is lost. `rank_failover_candidates` orders
real capture legs by operator intent first, then `Native` mode, then descending
source fps, then discovery order; synthetic and network legs are excluded while
any real camera remains, and the standby leg is always last. An `Unusable` class
is cached capability evidence, not proof of live failure, so an `Unusable` leg
that made it into the live list is still ranked. With no real candidate the
fallback tier selects `STANDBY_LEG_ID` (§9), never `a`/`b`.

### Retime counters

A retimed backup means the session's `videorate` is duplicating frames. That is
now reported rather than inferred: `retime_watch.rs::read_retime_counters` reads
the active capture leg's `videorate` `in`/`out`/`drop`/`duplicate` properties
with the same checked read `encoder_health.rs` uses (name, `u64` type, READABLE;
a missing counter makes the whole sample absent, never a fabricated zero).
`Session::observe_retime` runs inside `liveness_status_tick`'s existing `inner`
lock beside the encoder-health read; `duplicated_advanced` compares against the
previous sample and is false until two polls exist. Status carries
`active_source: {input_id, width, height, framerate, retimed, rescaled}` and
`retime: {in, out, drop, duplicate}`; switch targets carry `source_width`,
`source_height` and `source_framerate`. Absent means unknown, not native.

### `failover_rate_policy`

`start.failover_rate_policy` defaults to `retime`: the backup stays on the
existing `videorate`/scaling path and nothing rebuilds; the receiver keeps seeing
the session's mode with duplicated frames. `adapt` is opt-in and is `rate_adapt.rs`'s
producer (§11): an AUTOMATICALLY selected backup (the successful automatic
pad-actuation site records `(id, Instant)`; an operator `switch-input` writes
`rebind.operator_active` and never that record) of `Retimed`/`Rescaled`/
`RetimedRescaled` class, whose real mode does not exceed the operator's ceilings,
held for `ADAPT_DWELL_MS` (5000 ms) of continuous dwell, requests `Adapt` at its
real mode. A changed actuation instant or class restarts the dwell. Operator
intent is unchanged and status reports `suspension.kind = rate_adapted`. The
adapted session retains the missing intended camera's stable identity and rejoin
route (`preserve_intended_route`) so its return can be seen; a stable
three-second return requests `Restore` with the whole original request.
The producer and teardown admission check the queued camera ID for absence
already observed in rebind state or committed discovery. The check never waits
for discovery or opens a camera. A missing node is not evidence against a live
libuvc leg that hides its own node. A different camera at the same node ID is
not detected and behaves as on main. A manual switch supersedes the request.
Dropping a stale request does not retire the graph, spend a restore attempt, or
clear the rejoin roster.
`reload-config` changes the policy immediately, including while idle.
Selecting `retime` withdraws a queued quality adaptation, including one already
taken but still waiting for teardown admission. Once teardown is admitted,
Keep Output no longer cancels that rebuild. If it succeeds, the lower mode can
still take effect. The reload does not discard a queued restore or safe-harbor
transition, or the one-shot backup recovery already queued after a failed
restore. A Restore that fails after teardown admission still follows the
existing fallback. If Keep Output takes effect before the backup recovery is
queued and Restore fails into camera-free safe harbor, the stream can remain
on black standby until the operator switches back to Adapt or stops and
starts the stream.
`change-config` merges onto intent and stores the policy only after an applied
transaction. Composition reports the stored policy and never adapts: its fixed
pair has no ranked backup pool.

### What is proven, and what is not

- **Host-verified.** `capture/source_mode.rs`'s inline tests and
  `engine/tests/composition.rs` pin the mode matrix including the BRIO
  width-list case and the 1080p-only case, on the effective source capsfilter
  and not only the classifier verdict; `engine/tests/capture_failover.rs` pins per-device application at start
  and rejoin, the untouched selected leg, ranked capture-over-synthetic and the
  standby last resort; `engine/tests/retime_watch.rs` runs a real `videotestsrc
  → videorate` 30→60 pipeline to EOS and reads positive duplicates off the real
  element, plus a counterless GLib subclass for the absent case;
  `engine/tests/rate_adapt.rs` pins the automatic-versus-operator distinction
  (an explicit mutation removing the exclusion turned the no-adapt test red),
  the dwell reset, the retained rejoin route and the restore path. Both feature
  tokens are asserted present in the advertised set.
- **Board-verified: nothing.** The classifier's BRIO behaviour is derived from
  the ladder recorded in the earlier composition-secondary board drill, not
  re-measured. Whether a real 59.94 HDMI session fails over to a 30 fps BRIO
  with `retimed: true` and an increasing `retime.duplicate` while the receiver
  still sees 59.94, and whether `adapt` then rebuilds within its bound and
  restores after the dwell, are todo 17's R-D/R-E rows, OWED.

## Summary from the former README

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
restore your configured mode when your camera returns. Reloading with `"retime"`
(keep output) cancels a queued quality adaptation, including one still waiting
for teardown admission. Once teardown is admitted, Keep Output no longer cancels
that rebuild. If it succeeds, the lower mode can still take effect. An already
queued backup recovery after a failed restore is not canceled by Keep Output.
Before a queued restore retires the live graph, the engine drops the request
if rejoin state or committed discovery already shows that the queued camera
ID is absent, or if you selected another input. Discovery is checked only when
it can be read without waiting. With Adapt enabled, a later stable rejoin can
queue a fresh restore. A different camera at the same node ID is not detected.
A failure after teardown admission can still leave the stream on black standby.
Manual switches never trigger adaptation. Capture recovery is host-tested
against a 29-scenario failure matrix, not on boards. An earlier design kept the
composition picture black-with-overlay (instead of frozen) during that two-second window through an
in-graph floor; its board-verification row came back OWED (no board access at
all) and was reverted per the project's own floor decision rule — see
[capture-leg resilience §11](capture-leg-resilience.md#11-internal-transitions-and-suspensions).
See
[capture-leg resilience §9 to §12](capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture).
