# ADR-0007: Always-On Audio Meter — ALSA Lease/Ownership State Machine

## Status

Accepted — the decision-complete contract for the always-on audio level meter's
**device-ownership lease**. It locks the state machine, the acknowledged-handoff
protocol, the generation fence, the bounded timeouts, the `audio.mode` matrix, and
the IPC event contract **before** any pipeline is wired.

This ADR designs the FSM only. The pure, typed machine lands **unwired** in this
change (`crates/cerastream-core/src/preview/audio_lease.rs`, with red→green table
tests). Wiring the sidecar pipeline (`alsasrc → level → fakesink`), the lease
handoff, and publishing the IPC topic is **Todo 21**; the bindings publish is
**Todo 22**. Nothing here modifies `cerastream-ipc` message schemas.

### Backend scope (2026-08-28)

This ADR is the **ALSA arm's** contract. It is accepted in full and unamended for
`[audio] backend = "alsa"`, which is the rollback hatch. It stopped being the
shipped default at the trixie release, when the board drill promoted PipeWire.
On `backend = "pipewire"` the daemon multiplexes the capture device, so the rules
here split in two: the ones that exist ONLY to arbitrate a single exclusive handle
are bypassed, and the ones that keep the meter's signal honest are enforced
identically on both arms.

**The per-section classification lives in
[`ADR-0010`](ADR-0010-pipewire-capture.md) §1.1 and is not restated here** — one
table, one place to edit. Read it before changing anything below; a rule this ADR
states unconditionally may be an ALSA-only rule there. In summary: §1-§4, §5's
transient lease timers, §5.2's whole-launch claim (since §14 a session barrier, which
under a PipeWire program still bars ALSA-backend captures), §5.3's one-handle lease
around an opaque PCM, §6's generation fence and §9's FSM table tests are
**exclusivity-only** (bypassed on PipeWire, still enforced on ALSA); §5's honest
hotplug terminal, §5.1's parking close/reopen and single unfiltered bus drain,
§5.3's device vocabulary and typed absence, §7's `audio.mode` truth, §8's event
shape, §10's delivery-confirmed demotion, §11's operator preference, §12's
candidate presence and §13's program-tail meter are **signal-truth** (both arms).

Two consequences worth stating plainly, because they are the ones easiest to get
wrong from either side. The FSM in `preview/audio_lease.rs` is the ALSA reference
design and **must not be rewritten into a backend-agnostic machine** — the shipped
coordinator is `engine/audio_meter.rs`, which implements this protocol directly on
ALSA and bypasses its exclusivity arms on PipeWire. And "bypassed" never means
"no-op on failure": a genuine device loss still performs the real bounded close,
parks honestly, and reopens on return, on both arms.

It builds on the WebCodecs/preview level plumbing (ADR-0002 addendum) — the
`level` element, the RMS/peak dBFS math, and the ≤10 Hz throttle already exist in
`crates/cerastream-core/src/preview/levels.rs`; this ADR reuses them and adds only
the ownership arbitration the always-on requirement needs.

## Context

Today the level meter is a splice on the **program** audio leg
(`crates/cerastream-core/src/preview/leg.rs`, `splice_audio_level`: `tee → queue →
level(post-messages, interval=100000000) → fakesink`). It therefore produces
telemetry **only while a stream session is live**. The user requirement (2026-07,
"always-on incl. idle") is a meter that also moves while the engine is **idle** —
so an operator can confirm audio is present before going live.

The idiomatic way to get idle telemetry is a persistent **sidecar** pipeline
(`alsasrc → level → fakesink`) on the selected ALSA device. But an ALSA capture
handle opens **once**: the sidecar and the streaming pipeline — which also opens
the same `hw:CARD=…` device for the program audio leg — can never hold it at the
same time. This is the exact single-open constraint the **video** idle preview
already solves (`crates/cerastream-core/src/preview/idle.rs`: "a v4l2 capture
device can be opened only once … the engine tears it down (releasing the device)
before a stream session opens the same device, and re-arms it when the session
stops"). This ADR extends that pattern to **audio**, but with a stricter contract:
the handoff is **acknowledged**, never time-inferred, because a wrongly-timed
open/close either double-opens the device (`EBUSY`) or drops the meter silently.

Existing code this design reuses (locations verified this change; line numbers
drift — locate by symbol):

- `preview/leg.rs` `splice_audio_level` — the streaming-leg `level` tap (the
  `Active`-state meter source).
- `preview/levels.rs` — `AudioLevel` (per-channel RMS/peak dBFS), `LevelThrottle`
  (`MIN_EMIT_INTERVAL_US = 100_000` ⇒ ≤10 Hz), and the silence sentinel `-1e6`.
- `preview/idle.rs` — the video single-open teardown pattern, and the
  bounded-NULL fail-closed join (`stop_bounded`, `play_bounded → PlayOutcome`) this
  lease mirrors for ALSA.
- `preview/server.rs` — the preview WS that carries `audio-level` frames today.
- `cerastream-ipc` `messages.rs` `EventTopic` — the topic enum a new `audio-level`
  topic will extend (in Todo 21, not here).

The FSM shape mirrors the accepted `preview/webrtc/signaling.rs`
`SignalingMachine`: a typed state/input/action reducer, pure and exhaustively
table-tested, with side effects returned as `Action`s the host performs.

## Decisions

### 1. States — a 7-state lease, two owners, one parked terminal [ALSA arm only]

**Decision: the lease is the typed FSM below. Two *stable* states each name a
single confirmed device owner; four *transient* states await an acknowledgement
under a bounded timer; one *parked* state (`Unavailable`) represents "no confirmed
owner".**

```text
                   StreamStartRequested
       ┌────────────┐  / ReleaseSidecar    ┌───────────┐  SidecarReleaseAck   ┌───────────┐
       │ IdleMeter  │ ───────────────────▶ │ Releasing │ ───────────────────▶ │ Acquiring │
       │ (sidecar   │ ◀─────────────────── │ (await    │  / StartStreaming    │ (streaming│
       │  owns dev) │  SidecarOwnership-   │  release  │                      │ acquiring)│
       └────────────┘  Confirmed           │  ack)     │                      └─────┬─────┘
             ▲          / Meter(Sidecar)    └────┬──────┘                            │ StreamingStarted
             │                                   │ Timeout(device_busy) / Cancel     │ / Meter(StreamingLeg)
             │                                   ▼                                   ▼
       ┌─────┴──────┐  StreamingReleaseAck  ┌───────────┐  StreamStopRequested ┌───────────┐
       │ Reacquiring│ ◀──────────────────── │ Restoring │ ◀─────────────────── │  Active   │
       │ (await     │  / ReopenSidecar      │ (await    │                      │ (streaming│
       │  ownership │                       │ streaming │                      │  owns dev)│
       │  confirm)  │                       │  release) │                      └───────────┘
       └─────┬──────┘                       └────┬──────┘
             │ Timeout / SidecarReopenFailed      │ Timeout (release un-acked)
             ▼                                     ▼
       ┌──────────────────────────────────────────────────┐
       │                   Unavailable                     │  RecoveryTrigger /
       │  (no confirmed owner — meter emits `unavailable`, │  DeviceReturned
       │   never fake levels; recovery reopens)            │ ─────────────────▶ Reacquiring
       └──────────────────────────────────────────────────┘
```

| State | Kind | Device owner | Meter source | Awaits |
|-------|------|--------------|--------------|--------|
| `IdleMeter` | stable | sidecar | `Sidecar` | — |
| `Releasing` | transient | sidecar (tearing down) | `Unavailable` | `SidecarReleaseAck` |
| `Acquiring` | transient | none (in transit) | `Unavailable` | `StreamingStarted` / `StreamingStartFailed` |
| `Active` | stable | streaming pipeline | `StreamingLeg` | — |
| `Restoring` | transient | streaming (tearing down) | `Unavailable` | `StreamingReleaseAck` |
| `Reacquiring` | transient | none (sidecar reopening) | `Unavailable` | `SidecarOwnershipConfirmed` / `SidecarReopenFailed` |
| `Unavailable` | parked | none (undefined) | `Unavailable` | `RecoveryTrigger` / `DeviceReturned` |

The canonical happy path is `IdleMeter → Releasing → Acquiring → Active` (go live)
and `Active → Restoring → Reacquiring → IdleMeter` (return to idle). `Acquiring`
and `Reacquiring` make the two acknowledgements after the primary release explicit
(the streaming *start* confirmation, and the sidecar *ownership* confirmation) so
every failure and cancellation has a defined, safe resolution.

### 2. Acknowledged handoffs — ownership only ever moves on a POSITIVE ack [ALSA arm only]

**Decision: no ownership transition is ever inferred from a timer. Each direction
requires a positive acknowledgement from the party that must give up or take the
handle.**

- **Forward (`Releasing → Acquiring`)** requires `SidecarReleaseAck` — the sidecar
  pipeline reached NULL **and** the ALSA handle is closed. Only then is
  `StartStreaming` issued. The machine **never proceeds to `Active` without both
  the sidecar release ack and the subsequent `StreamingStarted`.**
- **Return (`Restoring → Reacquiring`)** is symmetric: it requires
  `StreamingReleaseAck` (streaming reached NULL, handle closed) **before** the
  sidecar is told to reopen — the no-double-open invariant (§5).
  The shipped engine sends it once the program's teardown has run: retirement verifies
  NULL first, an ordinary stop does not (§14).
- **Re-entry to `IdleMeter`** happens on **one** input only:
  `SidecarOwnershipConfirmed` in `Reacquiring` (a fresh ack that the sidecar holds,
  or has reacquired, the handle). There is **no bare revert** to `IdleMeter` from
  any timeout, cancellation, or failure.

### 3. The `Releasing` timeout — `audio.device_busy`, then re-confirm (never assume) [ALSA arm only]

**Decision: a `Releasing` timeout without a release ack fails the start typed
`audio.device_busy` AND routes to `Reacquiring` (not back to `IdleMeter`).**

The timeout is ambiguous: the device may still be held, **or** the ack may have
been lost *after* the handle already closed. Reading the timeout as "released" (a
time-based inference) is exactly what this ADR forbids. So:

1. `FailStart(DeviceBusy)` — the stream start fails typed; the caller never
   proceeds to open a device we cannot confirm is free.
2. `ReopenSidecar` under a **new** generation — re-confirm ownership. If the sidecar
   still holds (or can reacquire) the handle, `SidecarOwnershipConfirmed` returns to
   `IdleMeter`. If ownership cannot be confirmed (`Reacquiring` timeout or
   `SidecarReopenFailed`), the device parks `Unavailable`.

`audio.device_busy` and `audio.start_failed` (the post-ack acquisition failure of
§4) are the two stable wire codes (`StartFailure::as_str`).

### 4. The full event lifecycle — every edge cased, no undefined-ownership terminal [ALSA arm only]

**Decision: the transition table below is exhaustive. Every terminal of a handoff
either restores a single confirmed owner (`IdleMeter`/`Active`) or explicitly parks
`Unavailable`. No path terminates "successfully" with ownership undefined.**

Legend: reply events carry a `generation` (§6); `g'` is the post-transition
generation the emitted command carries; meter routing is `Meter(…)`.

| From | Event | To | Actions |
|------|-------|----|---------|
| `IdleMeter` | `StreamStartRequested` | `Releasing` | `ReleaseSidecar{g'}`, `Meter(Unavailable)` |
| `IdleMeter` | `DeviceRemoved` | `Unavailable` | `Meter(Unavailable)`, `ParkUnavailable` |
| `Releasing` | `SidecarReleaseAck` | `Acquiring` | `StartStreaming{g'}` |
| `Releasing` | `Timeout` | `Reacquiring` | `FailStart(DeviceBusy)`, `ReopenSidecar{g'}`, `Meter(Unavailable)` |
| `Releasing` | `Cancel` (before ack) | `Reacquiring` | `ReopenSidecar{g'}`, `Meter(Unavailable)` |
| `Releasing` | `DeviceRemoved` | `Unavailable` | `FailStart(DeviceBusy)`, `Meter(Unavailable)`, `ParkUnavailable` |
| `Acquiring` | `StreamingStarted` | `Active` | `Meter(StreamingLeg)` |
| `Acquiring` | `StreamingStartFailed` / `Timeout` | `Reacquiring` | `FailStart(StartFailed)`, `ReopenSidecar{g'}`, `Meter(Unavailable)` |
| `Acquiring` | `Cancel` (after ack) | `Reacquiring` | `ReopenSidecar{g'}`, `Meter(Unavailable)` |
| `Acquiring` | `DeviceRemoved` | `Unavailable` | `FailStart(StartFailed)`, `Meter(Unavailable)`, `ParkUnavailable` |
| `Active` | `StreamStopRequested` | `Restoring` | `Meter(Unavailable)` |
| `Active` | `DeviceRemoved` | `Unavailable` | `Meter(Unavailable)`, `ParkUnavailable` |
| `Restoring` | `StreamingReleaseAck` | `Reacquiring` | `ReopenSidecar{g'}` |
| `Restoring` | `Timeout` (release un-acked) | `Unavailable` | `ParkUnavailable` |
| `Restoring` | `DeviceRemoved` | `Unavailable` | `ParkUnavailable` |
| `Reacquiring` | `SidecarOwnershipConfirmed` | `IdleMeter` | `Meter(Sidecar)` |
| `Reacquiring` | `SidecarReopenFailed` / `Timeout` | `Unavailable` | `ParkUnavailable` |
| `Reacquiring` | `DeviceRemoved` | `Unavailable` | `ParkUnavailable` |
| `Unavailable` | `RecoveryTrigger` / `DeviceReturned` | `Reacquiring` | `ReopenSidecar{g'}` |
| `Unavailable` | `StreamStartRequested` | `Acquiring` | `StartStreaming{g'}` |

Every other `(state, control-event)` pair is a typed
`LeaseError::InvalidTransition`. The specifically-required edge cases:

- **Cancellation before the release ack** (`Releasing + Cancel`): streaming never
  starts; the mid-teardown sidecar reacquires via `Reacquiring`.
- **Cancellation after the ack** (`Acquiring + Cancel`): streaming never starts;
  the sidecar reacquires. Because `ReopenSidecar` is confirmation-gated, a
  still-held device fails to `Unavailable` rather than double-opening.
- **Post-ack acquisition/start failure** (`Acquiring + StreamingStartFailed`):
  ownership returns to the sidecar, typed `audio.start_failed`.
- **Streaming-side release timeout during `Restoring`**: ownership is undefined
  (we do not know the handle closed) ⇒ park `Unavailable` (reopening could
  double-open).
- **Sidecar reopen failure** (`Reacquiring + SidecarReopenFailed`): terminal parked
  `Unavailable` with a recovery trigger.

### 5. Invariants — bounded timeouts, no-double-open, hotplug

- **Bounded transition timeouts.** Every transient state arms a bounded timer
  (`RELEASE_TIMEOUT`/`RESTORE_TIMEOUT`/`REACQUIRE_TIMEOUT = 1500 ms`,
  `ACQUIRE_TIMEOUT = 3000 ms` — the streaming pipeline's PLAYING budget is larger).
  `AudioLeaseMachine::timeout()` returns the bound to arm, or `None` for a stable
  state. Stable states (`IdleMeter`, `Active`, `Unavailable`) arm **no** timer.
- **No-double-open.** The device is opened by exactly one party at a time. A reopen
  (`ReopenSidecar`) is only issued after a positive release ack (`Restoring`) or as
  a re-confirmation whose own failure path parks `Unavailable` — so the host may
  never hold two live handles. QA scenario (i) asserts exactly one `ReleaseSidecar`
  + one `StartStreaming` across a go-live handoff.
- **Hotplug reopen policy.** `DeviceRemoved` from any owning/transient state parks
  `Unavailable` (and fails an in-flight start typed). `DeviceReturned` (or an
  operator `RecoveryTrigger`) reopens via `Reacquiring`, which confirms ownership
  before re-entering `IdleMeter` — the same gate as every other return.

#### 5.1 Shipped sidecar safety details (2026-07-29)

The `ParkUnavailable` action is not merely an IPC-state change in the shipped
sidecar: parking must release the sidecar's ALSA handle. `AudioMeterHost` therefore
calls `close()` before emitting `unavailable`; a failed bounded release remains
fail-closed and does not permit a reopen. Re-entry through `ReopenSidecar` performs a
full NULL→PLAYING cycle. Re-asserting PLAYING on an already-PLAYING pipeline is a
successful no-op and can leave `alsasrc` attached to the deleted inode from before a
device's re-enumeration. This is the concrete handle-release requirement behind the
abstract `ParkUnavailable` action above.

The idle sidecar's error and level observations also share one GStreamer bus. A
`GstBus::pop_filtered`/`gst_bus_timed_pop_filtered` call destructively unrefs every
message it passes while searching, including non-matching messages. Two filtered
drains therefore cannibalise one another: polling `Error` first can consume the
queued `level` messages before the level poll sees them. The implementation in
`preview/meter_sidecar.rs` drains the bus exactly once, unfiltered, and classifies the
pass into `BusDrain { errored, level }`; reopening flushes both classifications so a
dead handle's stale messages cannot make its replacement look healthy. Future sidecar
consumers must route through that shared drain rather than add another filtered pop.

#### 5.2 A launch RESERVES its card; releasing it is only half a handoff (2026-07-30) [ALSA arm only]

The lease releases the sidecar's handle before the program graph opens it, and it
does so synchronously and fail-closed. That orders the *release*, not the *window
after it* — and the selection layer above the lease (§10/§11) reconciles on every
engine tick with no knowledge that a start is in flight. So the sidecar could
release the card correctly and the very next reconcile could take it straight back,
while the program's ALSA pre-flight was still opening it. On hardware this failed
0/5 and 2/5 launches with `audio-device-unavailable: ALSA capture device
'hw:CARD=DJIPocket3' is busy or unavailable` — the engine losing a race against its
own meter.

**Decision: a stream launch RESERVES the ALSA card it will open, for the whole
launch, and the idle meter treats a reserved card as ineligible.** (Amended
2026-11-24, §14: the claim now covers every card for the whole session. What follows
holds with the barrier in the reservation's place, and §14 says which reports of a
failed launch or a finished teardown verify a release.) The reservation
is taken *before* the release, on every path including the one where the meter holds
no sidecar at all (a bare release is a no-op there, and the next reconcile was free
to claim the card). A reserved card is not a §10 candidate, is never opened by the
coordinator's device build, and is not re-entered by the parked-host recovery.

Two consequences follow that are not obvious:

- **The `Acquiring` timeout must not fire while the reservation stands.** Its action
  is `ReopenSidecar` — precisely the re-acquisition the reservation forbids — and a
  real board start (4.7 s, 5.0 s measured) runs past the 3 s bound, so the timer was
  reopening the sidecar *mid-launch* as a matter of course. While a launch holds the
  card, the launch resolves the handoff; the timer does not.
- **The reservation therefore needs its own liveness backstop.** The engine resolves
  every start it begins (`confirm_stream(false)` on every failure path,
  `stream_released` after teardown), but a caller killed mid-launch must not strand
  the meter on a card it would never reopen. The reservation expires after 30 s —
  comfortably above any real start, and bounded.

The lease FSM is untouched: this is a rule in the selection layer ABOVE it, which is
where the defect was. `AudioMeterHost` gains only two read-only predicates
(`holds_device`, `is_acquiring`) so the coordinator can ask the device layer whether
a lease-acked release actually happened, and fail the start closed if it did not
rather than handing the program a card the meter still holds.

#### 5.3 Opaque plugin PCMs use the same lease without card discovery (2026-08-21)

An ALSA PCM address is not necessarily a physical card. Plugin addresses such as
`bluealsa:DEV=AA:BB:CC:DD:EE:FF,PROFILE=sco` have no `/proc/asound` card row and no
`GstDeviceMonitor` identity, but they still expose one exclusive capture handle and
therefore require this lease.

`AlsaPcmSpec` classifies physical addresses as `Card { device, card_id }` and all
other addresses as `Opaque(String)`. The original device string is always passed to
`alsasrc` unchanged. Card targets retain registry-based preference, hotplug, and
identity matching. An explicitly selected opaque target is injected into the meter's
candidate set independently of the registry, so unrelated card add/remove events
cannot park or replace it. Target equality for cards uses `card_id`;
opaque equality uses the complete trimmed PCM string.

Start validation remains fail-closed: an absent opaque PCM returns the existing
`audio-device-unavailable:` typed failure. A live loss follows the existing
device-to-silence failover and bounded rebuild loop. Because plugin failures can remain
persistent while the 3 s rebuild cadence continues, identical opaque rebuild failures
are logged no more than once per 30 s. Support is negotiated through the
`audio-pcm-spec` capability feature; this adds no IPC field or schema shape.

### 6. Generation fence — stale acks from superseded attempts are dropped [ALSA arm only]

**Decision: every accepted transition increments a `generation` counter. Each
device command (`ReleaseSidecar`/`StartStreaming`/`ReopenSidecar`) carries the
post-transition generation, and the host echoes it on the resulting reply. A reply
whose generation is not the machine's current one is a stale echo of an abandoned
attempt and is dropped silently (empty actions, no state change) from *any*
state.**

This is the safety core: a `Releasing` that times out bumps the generation before
issuing the re-confirm, so the original (possibly lost, possibly late) release ack
can never later be mistaken for a fresh release that lets streaming proceed.
Control events carry no generation — they are live commands, never stale replies.

### 7. `audio.mode` matrix — every mode has a defined row

**Decision: the lease FSM above is the `alsa-device` mode. The other modes are
degenerate projections of it; none ever fakes a level.**

| `audio.mode` | Idle meter | Live meter | FSM used | `unavailable` emitted |
|--------------|-----------|-----------|----------|-----------------------|
| **alsa-device** | sidecar (`IdleMeter`) | streaming leg (`Active`) | full 7-state lease | during every handoff gap and on `Unavailable` |
| **embedded-HDMI** | **none** — audio is embedded in the HDMI capture; there is no separate ALSA device to open while idle, so the meter is `unavailable` while idle | capture/streaming leg while the capture pipeline runs | degenerate: `parked() → Acquiring → Active → …`; `IdleMeter` is never entered (no idle sidecar) | while idle, and during handoff gaps |
| **none / silence** | **never a real level** | **never a real level** | permanently parked `Unavailable` (`parked()`), no lease attempts | always |

The machine is constructed with `AudioLeaseMachine::new()` for `alsa-device` (the
sidecar has opened the device at startup) and `AudioLeaseMachine::parked()` for
embedded-HDMI-while-idle and none/silence. From `parked()`, a
`StreamStartRequested` acquires the device directly (`Unavailable → Acquiring`) —
so a parked meter never blocks streaming — and a `RecoveryTrigger`/`DeviceReturned`
can later attempt to open a sidecar (embedded-HDMI does not, so it stays parked
until capture runs). none/silence stays parked forever: it MUST emit `unavailable`,
never a synthesized silence level.

### 8. IPC event contract (documented here, published in Todo 21/22)

**Decision: the always-on meter publishes on a NEW `audio-level` event topic. The
schema is specified here but is NOT added to `cerastream-ipc` in this change** (no
schema edit, no bindings publish — Todo 21 wires + adds it additively, Todo 22
publishes). Recorded now so Todo 21 has a decision-complete target:

- **Topic**: `audio-level` (kebab-case, an additive 8th `EventTopic`), independent
  of the `Preview` topic — the always-on meter is not preview-scoped.
- **Sample event**: `{ seq: u64, source: {identity, owner: "sidecar"|"streaming"},
  channels: u8, rms_db: [f64], peak_db: [f64], floor_db: f64 }`. `rms_db`/`peak_db`
  reuse `AudioLevel` (dBFS, `≤ 0`); digital silence serializes as the existing
  `-1e6` floor sentinel (`levels.rs`). `seq` is a monotonic per-connection counter.
- **`unavailable` event**: `{ seq, unavailable: true, reason:
  "device_busy"|"no_device"|"mode_none"|"handoff" }` — emitted whenever
  `MeterSource::Unavailable` is routed. Never a fabricated level.
- **Late-subscriber hydration**: on subscribe, the server sends one snapshot — the
  last known level, or an `unavailable` event if no owner is live — so a client that
  connects mid-gap renders the correct state immediately.
  Amended (2026-12-06): the engine reads the snapshot without waiting for the meter
  lock. A subscriber is never hydrated with a state the connected subscribers were
  not sent, except a newly opened card's `unavailable` before its first report;
  during a launch, right after a roster change, or after a backend change retires the
  idle host, it may get none until the meter next publishes a state. When the meter is busy, or a snapshot is still owed to every
  subscriber, it gets no hydration, and the next meter tick that a Stop does not
  fence publishes the state to every subscriber. While a Stop's release is
  quarantined, an owed snapshot is never repaid: subscribers already connected keep
  the last state they were sent, and a subscriber that joins while a snapshot is
  owed gets no meter state until the engine restarts.
- **Throttle**: ≤10 Hz, reusing `LevelThrottle` (`MIN_EMIT_INTERVAL_US = 100_000`).

### 9. Red-first table tests (this change) [ALSA arm only]

The pure FSM lands with a red→green table. Three **named blocking** tests plus
three QA scenarios, each asserting the full transition trace
(`crates/cerastream-core/tests/audio_lease_fsm.rs`); exhaustive per-edge unit tests
live inline in the module. RED was captured against a stub `step()` that returns no
actions and never transitions (all six fail on real assertions); GREEN after the
table lands.

- `handle_closed_but_ack_lost` — `Releasing` times out (the handle closed but the
  ack was lost); the lost ack arrives late and is fenced; ownership cannot be
  re-confirmed ⇒ parked `Unavailable` (never a bare revert to `IdleMeter`).
- `late_ack_after_timeout_ignored` — the abandoned attempt bumped the generation,
  so the late release ack is dropped; the current-generation confirmation still
  acts (proves the fence keys on generation, not on blanket rejection).
- `failed_reacquisition_parks_unavailable` — `Reacquiring + SidecarReopenFailed`
  parks `Unavailable`.
- QA (i) `qa_streaming_start_with_timely_ack_reaches_active_single_open` — timely
  ack ⇒ `Active`, with exactly one `ReleaseSidecar` + one `StartStreaming` and zero
  reopens (single-open).
- QA (ii) `qa_ack_never_arrives_device_busy_then_confirmation_gated_reentry` — no
  ack ⇒ typed `audio.device_busy`; re-entry to `IdleMeter` only on a fresh positive
  confirmation, else parked `Unavailable`.
- QA (iii) `qa_stale_ack_from_prior_generation_ignored_after_new_lease` — a stale
  ack from generation N-1 after lease N began is ignored (state/generation
  unchanged); the current-generation ack still acts.

### 10. Amendment (2026-07-25) — candidate selection sits ABOVE the lease

The lease arbitrates ownership of **one** device. It says nothing about *which*
device, and the engine's original answer — "the first enumerated audio device
carrying an `alsa_card_id`" — turned out to be a verdict dressed up as a
preference. On a board carrying both a powered-off DJI Mic Mini and a live RØDE
adapter, the Mini enumerated first, the sidecar opened it successfully
(`/proc/asound/MINI/pcm0c/sub0/status`: `state: OPEN`, `trigger_time:
0.000000000`), and the meter reported one zero-channel `Level` and then nothing.
To an operator that reads as a broken meter, not as a silent device.

**Decision: enumeration order selects a candidate; sample delivery confirms it.**
`select_idle_candidates` now returns every ALSA candidate in enumeration order, and
the engine coordinator (`crates/cerastream/src/engine/audio_meter.rs`) demotes any
candidate that owns the handle for `SILENT_PROBE_WINDOW` (2 s) without delivering a
sample, then advances to the next.

The discriminator is **delivery, not loudness**. A working card in a silent room
still posts `level` messages at the `-inf` floor; a card that opens but is never
triggered posts nothing at all. So a genuinely quiet microphone is never demoted —
only a card that is not running.

**PipeWire addendum (2026-12-20): fabricated silence is not delivery.** Every
PipeWire capture joins the `pipewire.dummy` node group (ADR-0010, "Capture clock
and hand-over bound"), so the Dummy-Driver keeps scheduling the meter stream even
when its source node failed to start. The stream then receives zero-filled buffers
at the driver's quantum (about 47 a second, peak -350 dB, no GAP flag), and the
link to the dead node stays `active`. Counting those as delivery kept a failed
source on a permanent silent meter. A PipeWire capture that carries no recent
signal therefore asks the factory for its source node's state, from its first
tick on. Production reads it with one `pw-dump` of the target on its own thread,
bounded by a kill timer and an output cap. A node whose ALSA capture the kernel
holds open but stopped counts as not running, and such a reading is taken twice
(ADR-0010, "A stopped source in a running program"). Each answer carries the
tick that asked for it. Only an answer asked for since the capture's owner window
began counts, so a capture is never judged by a namesake from before a
reconnect. The latest such answer stands from the moment it is collected,
however long its query took, until a newer one replaces it; its age only decides
when it is asked again: after one second while stopped or unknown,
`SILENT_RETRY_WINDOW` while running. One query runs at a time and waiting
targets are served in the order they first asked, so with several silent inputs
each is answered within one query per input. While the node is known not to be
`running`, and until the window's first answer, the host drops digitally silent
readings (every peak below `DIGITAL_SILENCE_DB`, -100 dBFS) without publishing
them or counting them as a delivery, and the rule above takes its usual course:
one fresh-proxy retry, then the honest `unavailable`. Waiting for that first
answer is not a failure to deliver: once a PipeWire capture's silence has been
held back, its probe window starts when its node is first answered (or signal
arrives), at most `NODE_ANSWER_WAIT` (5 s) into the owner window, so inputs
queued behind a slow `pw-dump` are not demoted for the queue. A capture that
received no buffer at all keeps the plain window. Signal is never dropped, and it
shows the node running until an answer asked for on a later tick: an older
answer, or one from the signal's own tick (which asks before it reads levels),
does not come back once the signal fades. A running node that is silent keeps
its level (after its first answer, normally tens of milliseconds), an unknown
answer (including a query killed at its bound) counts every delivery, and the
source meters again once its node runs. PipeWire does not start a failed node
again under a capture that stays linked to it, so a capture kept open after its
retry is replaced every `SILENT_RETRY_WINDOW` for as long as its node is known to
be stopped. A node that runs silently, or whose state is unknown, keeps its
capture. The per-input targets of §14 apply the same rules.

Three properties keep this amendment inside the FSM contract above rather than
beside it:

- **No new ownership path.** A demotion and the swap that follows go through the
  same `is_idle_stable()` gate `reconcile` already required for a device change —
  never mid-handoff, never while the program pipeline owns the device (§5). The
  transition table in §4 is unchanged; no state, input, or action was added.
- **Re-entry stays confirmation-gated.** A host that parked while its device was
  absent is recovered with `DeviceReturned` (`Unavailable → Reacquiring`, §4) — the
  ADR's own re-entry — not a bare revert to `IdleMeter`. This is what lets the meter
  follow a mic through unplug/replug.
- **Single-open is preserved.** When every candidate has been demoted the meter
  parks and re-arms the whole set after `SILENT_RETRY_WINDOW` (10 s), so a receiver
  switched on later is picked up with no operator action. The re-arm drops the
  parked host — closing its handle — *before* the re-probe opens one, and is itself
  deferred until the lease is idle-stable, so two parties can never hold the device.

A zero-channel `Level` is no longer published at all
(`AudioMeterHost::emit_level`): a reading with no channels is not a reading, and
publishing it violates the same "never a fabricated level" rule §8 states for
silence. The meter emits an `unavailable` marker instead.

**Known limitation.** When no candidate can deliver, the parked meter reports
`unavailable{reason: "no_device"}` — the closest existing reason, since the device
is present but produces nothing. A precise `untriggered`/`silent` reason would be an
additive `MeterUnavailableReason` variant, i.e. an IPC schema bump plus a bindings
and CeraUI change; deliberately out of scope for a selection fix and recorded here
as the follow-up.

### 11. Amendment (2026-07-25) — the operator's audio-source pick orders the candidates

§10 fixed *which* card the meter settles on when one of them is silent, but left the
choice entirely to the engine. Live board QA then surfaced the remaining half of the
problem: an operator who explicitly selected the RØDE in CeraUI's audio-source picker
still got the DJI (or "Meter unavailable"), because §10's candidate list is ordered by
enumeration and knows nothing about the picker. Two healthy cards ⇒ the earlier one
wins, regardless of what the operator asked for.

**Decision: the selection is a PREFERENCE that reorders §10's candidate list, not a
pin that replaces it.** `AudioMeter::set_preferred_device(Option<String>)` stores the
operator's card; `preferred_first()` stable-sorts it to the head of the list
`select_idle_candidates` produced. Everything downstream is byte-unchanged — the same
`reconcile` walks the same list, skips the same demoted entries, applies the same
`is_idle_stable()` gate, and re-arms on the same `SILENT_RETRY_WINDOW`.

- **§10's delivery confirmation is fully preserved.** A preferred card that holds the
  handle for `SILENT_PROBE_WINDOW` without clocking a sample is demoted exactly like
  any other, and the meter advances to the next candidate. Selecting a powered-off
  receiver therefore yields a *working* meter on another card, never a permanently
  dead one. This is the invariant that makes a preference safe.
- **Changing the selection clears every demotion.** An explicit operator action
  re-opens the question for all cards: a demotion earned under the previous ordering
  must not veto the new pick, and the newly selected card has to earn its own probe
  window. Bounded — a card that still cannot deliver re-demotes within 2 s.
- **Matching is on ALSA card IDENTITY, not the literal string.** `hw:CARD=usbaudio`,
  `plughw:CARD=usbaudio,DEV=0` and a bare `usbaudio` all name one card
  (`AlsaPcmSpec::classify` reduces all three to one `card_id`), so CeraUI's resolved
  selector value and the registry's own
  `hw:CARD=<id>` form always agree.
- **A preference naming an absent card is inert** — it simply matches nothing, and
  the engine's own ordering stands. Unplugging the selected card can never silence
  the meter.
- **The state machine is untouched.** No state, input, or action added; §4's table,
  §6's generation fence and §5's invariants are unchanged. This is one more layer of
  selection policy above the lease, exactly as §10 was.

**Transport: `reload-config`, not a new method.** The idle meter runs precisely when
there is no stream, and `switch-audio` answers `-32001 cerastream.state.not_streaming`
there. `reload-config` already carries an `audio` section and is idle-safe (it no-ops
against an absent session), so the preference rides an additive
`audio.meter_device` field — schema `0.8.0` → `0.9.0`. It is a THREE-state field:
absent leaves the preference unchanged (a delay-only reload must not clear it),
explicit `null` returns to the engine's auto-pick ("Auto" in the picker), and a string
names the card. The §10 limitation note above ("operator-selectable … remains
unimplemented") is resolved by this amendment.

Amended (2026-12-06): the engine writes the preference under the meter lock, which
device work and the meter tick can hold for a while, and waits for that lock away
from the connection's worker, so unrelated requests that do not need the meter
remain serviceable. Meter writes from all connections apply one at a time, in
the order they reach the meter queue, and each reply follows its write. An idle
`reload-config` writes the preference after its other fields. A `change-config`'s
teardown and the engine's own recovery take their meter step through the same
queue, so they can wait behind a queued write. The meter queue wait has no
deadline of its own; each native sidecar close or reopen ahead of it has a
1.5 s bound. A `change-config` holds the lifecycle lock while waiting, so a later
Start or untargeted Stop can wait behind it even on another connection. A Start's
handover and confirmation and a Stop's meter step wait for the meter lock directly
without holding a worker the runtime needs. They keep the §7 order: the handover
finishes before the program opens its cards, and the release follows teardown.

### 12. Amendment (2026-07-25) — the candidate list must SEE a card before it can order it

§10 chose among candidates and §11 let the operator order them. Both assume the card
is *in the list*. Live board QA found that assumption broken: the operator selected
the DJI Mic Mini in CeraUI's picker while the engine's `list-devices` reported exactly
one audio device, the RØDE. The preference was therefore inert (§11's documented and
correct behaviour), the meter kept reporting the RØDE's real levels, and nothing in
the UI said the meter was not tracking the selection.

**The cause was not selection policy at all — it was discovery.** gst-plugins-base's
`alsadeviceprovider` implements only the `probe` vfunc: no `start`, no `stop`, no
watcher, and therefore no `DeviceAdded`/`DeviceRemoved` bus message under any
circumstance. `sources::monitor` seeds the registry once from
`GstDeviceMonitor::devices()` and then listens to that bus. On the device image —
which ships neither PulseAudio nor PipeWire, so ALSA is the only `Audio/Source`
provider — an ALSA capture card that appeared **after** the engine process started was
invisible for the entire life of that process, and an unplugged one was never
withdrawn. The DJI's USB-Audio personality enumerating 28 s after
`cerastream.service` came up is exactly that. Video was never affected:
`v4l2deviceprovider` runs a real `GUdevClient`.

**Decision: the kernel owns card PRESENCE; GStreamer supplies the preferred DESCRIPTION**
(`sources::alsa_hotplug`). `/proc/asound/cards` + `/proc/asound/pcm` yield the set of
card ids owning a capture PCM, each card's long name, and the first capture PCM address;
reading two small procfs tables is cheap enough to run on a 1 s timer. A set change
starts a fresh `alsadeviceprovider` probe, and its devices pass through the same
`to_discovered()` normalization — exclusion list, `alsa_card_id`, naming, caps — as
the seed path. If that probe omits a kernel-present card, reconciliation immediately
adds a minimal audio record using the procfs long name and `hw:<card>,<device>` path.
No retry controls correctness. No new IPC or schema change.

- **Kernel-set edge, completed synchronously from procfs.** The normal path probes once
  per real hotplug. The provider builds each device by `snd_pcm_open`ing it, so a
  transiently busy card can be MISSING from one probe while remaining present in
  procfs. Reconciliation fills that omission immediately from the same kernel snapshot;
  restart readiness waits only for the resulting registry debounce. Removal is decided
  by the kernel set ALONE and never by the probe result, so a card in use can never be
  evicted for being in use.
- **The rescan owns its own provider instance.** `gst_device_provider_factory_get()`
  returns a cached singleton, and the running `GstDeviceMonitor` has already started
  it; `gst_device_provider_get_devices()` short-circuits on a started provider to the
  list captured at start. Asking the factory therefore returns precisely the stale
  answer this amendment exists to correct — the first cut of the module did exactly
  that and was a no-op on hardware. The provider is instantiated from the factory's
  `GType` instead, and a regression test asserts the two are never the same object.
- **§10 and §11 are untouched.** Delivery confirmation, demotion, the
  `is_idle_stable()` gate, `SILENT_RETRY_WINDOW`, preference-as-reordering and the
  inert-absent-preference rule all keep their exact semantics. This amendment only
  ensures the list they operate on reflects reality.
- **Absent ALSA procfs is a no-op, not an empty set.** On a host without
  `/proc/asound` the reconcile is skipped entirely; inferring "no cards" there would
  evict every audio device.

Board proof (RK3588, real hardware, one engine process, `NRestarts=0` throughout):
`modprobe snd-aloop` took the engine 2 → 3 audio devices and `rmmod` returned it to 2;
deauthorizing the DJI's USB port dropped it to 1 and reauthorizing restored `MINI` to
the candidate list — all without a restart, while the meter stayed on the RØDE with
zero `unavailable` events.

### 13. Amendment (2026-07-26) — the `Active` state was ROUTED but never FED

§10-§12 all refined which device the **idle** meter settles on. A 30-minute RØDE soak
then found the other half of the lease had never been wired at all: **the meter went
completely dark the instant a stream started, and stayed dark for the entire
session.** Measured on the raw control socket, bypassing CeraUI: the last
`audio-level` frame was the `unavailable{handoff}` marker at `08:45:20.687`, the
stream reached `state:"streaming"` at `08:45:23.332`, and across the next **9 min 38 s**
the engine published **0** `audio-level` frames while **298** `status` frames flowed on
that same connection. The operator therefore had no level monitoring during exactly
the period it matters most.

**This was never intentional.** §4's table has always said `Acquiring +
StreamingStarted → Active / Meter(StreamingLeg)`, and `AudioMeterHost` has always
carried `note_streaming_level`. Two gaps meant nothing ever reached it:

- **There was no `level` element in the program graph.** The only program-side tap,
  `preview/leg.rs::splice_audio_level`, keys on a `Role::AudioEncoder` in the *encode
  tail spec* — but program audio is assembled imperatively, against the realized
  pipeline, by `engine/audio.rs::build_program_audio`. The spec therefore never had an
  audio encoder to find and the splice was a permanent no-op on every real device
  pipeline. (It is also gated on a preview publisher being bound, which the meter has
  nothing to do with.)
- **Nothing called `note_streaming_level`.** Its only caller in the whole tree was a
  test. The session bus loop discarded every `Element` message.

`Active` therefore set the owner to `Streaming` — a non-`None` owner, so not even an
`unavailable` marker was emitted — and then published nothing at all. The frontend
correctly degraded to `pending`; the defect was entirely upstream of it.

**Decision: the meter is fed from the PROGRAM's own audio, and owning the meter
without delivering is a reportable gap.**

- **One tap, on the shared tail.** `build_program_audio_tail` now assembles
  `head → queue → level → a_delay → encoder → parser → mux`, so device, silence, and
  passthrough audio are all metered by exactly one element, posting at the same 100 ms
  the sidecar and `LevelThrottle` use. Tapping the tail rather than the `alsasrc` leg
  is deliberate: it reports the audio actually being encoded, so a `fallbackswitch`
  failover to the silence companion reads as the floor — truthfully — instead of
  showing a live card that is no longer in the program.
- **Bus-thread → tick handoff.** The session's existing `bus_loop` is the only party
  that may pop the session bus, so it parses the `level` messages and stores the
  latest into a `StreamingLevelTap` (latest-wins, never blocking). `audio_meter_tick`
  drains it into `note_streaming_level`.
- **Streaming levels name the PROGRAM's card.** The idle sidecar may have settled on a
  different one (a demoted preference, §10), and CeraUI drops a level whose identity is
  not the operator's pick — so attributing program audio to the sidecar's identity would
  suppress the operator's own audio. The coordinator resolves the program device's
  identity from the same candidate list §10 builds and uses it for `owner:"streaming"`
  observations only.
- **Streaming-side delivery confirmation.** The mirror of §10: owning the meter is a
  claim, delivering a sample is the proof. A streaming leg that holds the meter for
  `STREAMING_LEVEL_TIMEOUT` (2 s) without delivering reports `unavailable` instead of
  going dark — so a program shape that genuinely carries no audio (mode `none`,
  network-embedded) is *stated*, never silently indistinguishable from a hung feed.
  §10's `no_device` limitation note applies verbatim to the reason it uses.

**The state machine is untouched.** No state, input, or action was added; §4's table,
§6's generation fence, §5's invariants, and §10-§12's selection policy all keep their
exact semantics. `produced_level` is now recorded for **sidecar** deliveries only,
because §10's demotion judges whether *that host's own* device can be clocked and the
program leg may be on another card. This amendment wires the `Active` row that was
always specified — it does not redesign it.

### 13a. Amendment (2026-08-30) — the shared tail is not the only program-audio chain

§13 above says "the SHARED tail", and for the device, silence and passthrough shapes
that is exact. It is not exhaustive. A network-ingest source's audio arrives already
muxed, so it never reaches `build_program_audio_tail` at all — the graph builder
returns no program-audio branch for `AudioPlan::NetworkEmbedded` and the audio is
spliced lazily, on `pad-added`, by its own chain.

That chain had no `level`, which under §7 is not a partial outcome. `MeterMode::
ProgramAudio` `takes_the_lease()`, so the launch releases the idle sidecar; with no
tap on the only remaining chain, an ingest stream published **no `audio-level` event
of any kind** for its whole duration. Board-measured on a Rock 5B+ 2026-08-30 across
3 RTMP runs and 1 SRT run, with a real publisher connected and the encoder busy.

The embedded chain now carries the same tap from the same factory. §13's rule is
therefore restated as a property of the SHAPE rather than of one builder: **every
program-audio chain carries exactly one `PROGRAM_LEVEL_ELEMENT`**, wherever it is
assembled.

The §13 `STREAMING_LEVEL_TIMEOUT` fallback is explicitly NOT what saved this case —
no `unavailable` was emitted either, so the "stated, never silently dark" guarantee
did not hold for this shape. Its arming is a separate open question; the tap makes it
unreachable on the ingest path rather than resolving it.

### 14. Amendment (2026-11-24): every named local input is metered while idle [EXISTS, host tests only]

§10-§13 meter ONE device while idle: the engine's pick, ordered by the operator's
preference. That cannot show an operator every microphone before going live, and
when the selected card delivers nothing §10 moves the meter to another card, which
the UI then has to hide as a foreign reading. On the Rock 5B+ (2026-11-24) the idle
meter read the onboard codec while HDMI-IN was selected.

**Decision: `set-meter-targets` pins a list of local inputs, each reported under its
own `input_id`, and no target is ever resolved to another device.** It lives in
`engine/audio_meter/targets.rs`, beside the single-preference coordinator rather
than inside it. An empty list returns the meter to §10-§13 unchanged, and the
running engine advertises `audio-idle-input-meters`.

- **One capture per device and backend.** Targets whose `device` names the same card
  (`AlsaPcmSpec::same_endpoint`) through the same effective backend share one
  capture, and each reports that capture's level under its own id. A target's
  `backend` overrides the engine's configured one, so `hw:CARD=X` through ALSA and
  through PipeWire are two captures. Display names play no part.
- **An idle replacement waits for confirmed release.** A sidecar keeps its selected
  endpoint, backend and native address until release is confirmed, even if the target
  is removed or PipeWire assigns the same card a new address. The coordinator retires
  displaced captures before admitting opens and checks actual live, retiring and
  quarantined owners at each open, including failures that returned a sidecar earlier
  in the tick. Within a backend, no idle sidecar can open an endpoint or native address
  another sidecar may still hold. A parked single-preference host consumes delayed
  release acknowledgements without blocking or changing program level reporting.
  Other routes remain eligible; the program's launch barrier is separate.
- **Pinned, never substituted.** A target resolves only to the endpoint it names: a
  registry candidate with that card, an opaque ALSA PCM verbatim, or, under a
  PipeWire engine whose registry lists PipeWire nodes only, the ALSA card opened
  directly (HDMI-IN with no node). Anything else is `absent`. `embedded` and
  `silence` are not local captures and read `unsupported`; a network source's own
  sound gets no idle target.
- **The PipeWire stream is pinned too.** `target.object` alone is not a pin: when it is
  missing, WirePlumber falls through to the default source, and metadata may replace it.
  A target's stream sets `node.dont-fallback`, which makes a missing target an error that
  destroys the stream, and `node.dont-move`, which makes the policy ignore metadata.
  `node.dont-reconnect` is set as well, but not by us: `pipewiresrc` 1.4.2 (the image's)
  always connects with `PW_STREAM_FLAG_DONT_RECONNECT`, on every stream, program and
  single preference included. Under WirePlumber 0.5.8 (the image's) a stream that was
  already handled is then never linked again and gets no error, so a target that is back
  before the policy looks leaves the stream silent: it reads `no_signal`, and its one
  fresh realization (§5.1) opens a new stream. The single-preference and program streams get no
  new property. Source-proven from WirePlumber 0.5.8 and 0.5.19 and PipeWire 1.4.2;
  the properties are unit-tested, one test reading them back from a real `pipewiresrc`.
  Nothing here is board-observed, and no live session manager has exercised it.
- **A rebound id never replays its old device.** Every `set-meter-targets` and every
  backend change drops the hydration snapshot of the targets. A changed list also fences
  the `audio-level` events already queued to existing subscribers: levels are published,
  and the fence is set, under the meter lock, and the server withholds a fenced event it
  has not yet picked for delivery. So on the connection that sent the changed list, a
  level before the reply was published before the change, and none published before the
  change follows the reply. The order is of publication, not of sampling: a capture that
  stays open may publish a slightly older sample after the change, always under an id
  that names its device. On another connection no level published before the change is
  picked for delivery once the change applied; a level or hydration snapshot already
  picked can still arrive, and only that connection's own order relates to it. A withheld
  event leaves a gap in the topic's `seq`, as a lagged subscriber already sees. Re-sending
  the same list fences nothing. While a connection's own `set-meter-targets` reply is
  owed, a level published after any connection's change waits for it.
- **States are delivery truth.** `level`, or `quiet` when every channel peaks under
  -60 dBFS (the empty bar of the operator's meter), needs a sample inside the §10
  window (2 s) of the current owner window. An open capture with no sample yet is
  `stale`; a whole window without one is `no_signal`, as is a device error on a
  listed device. `absent` is a card the registry does not list and `busy` a failed
  open. `muted` is never reported idle: mute belongs to the program mix. `inputs[]`
  lists exactly the targets reading `level` or `quiet`.
- **Recovery is bounded.** A silent ALSA card is re-realized once per §10 retry
  window (10 s); a silent PipeWire node gets one fresh realization (§5.1) and then
  stays open, unless the node is known to be stopped, which is re-realized once per
  retry window too. A failed open whose release is confirmed is retried every 2 s, and the
  sidecar it realized is retired through the §5.1 quarantine, never dropped. Release
  failure history follows the selected endpoint and backend across native address
  changes; it cannot delay a different card that reuses an address after verified
  release. GstBin undoes a failed step
  only to the state it began in, so a start that fails after the open (READY to
  PAUSED, where `pipewiresrc` connects its stream) left every element at READY;
  `MeterSidecarPipeline` now tries, within its bounded wait, to return a failed PLAYING
  attempt to NULL itself, which also covers §10-§13's own failed opens. A missing ALSA card fails at NULL to READY
  and was already rolled back.
- **The launch barrier.** On a lease-taking launch (§7), every capture that cannot
  share its card (an ALSA-backend capture, or any capture under an ALSA program) is
  closed within the sidecar's bound BEFORE the program opens, including one the client
  already removed and one whose earlier release is still quarantined. An unconfirmed
  release fails the start with `audio.device_busy`, because the barrier cannot know
  every card a mix opens; a release that is never confirmed refuses every lease-taking
  start until it is. A barred §10-§13 sidecar is covered too, whichever card it is on,
  also when its host is parked, where §4 takes no release step: an ALSA one through the
  lease, a PipeWire one under an ALSA program by its own bounded release.
  A release that reports failure, or whose worker is lost, is not an acknowledgement: it
  stays fenced until the pipeline and every element in it are verified at NULL, and each
  later attempt retries it.
- **The barrier covers every card for the whole session.** It replaces §5.2's claim on
  one card: a mix names its primary input by registry id and opens inputs the launch
  does not name, a network program names no card, and a running program reopens a card
  that came back. Until `stream_released`, a refused start or a failed launch, no barred
  capture is opened or reopened: not a target (kept, replaced, or set mid-session), not
  §10-§13's sidecar (selected anew when the targets are cleared, replugged, re-armed or
  parked), and not by the lease's own `Acquiring` and `Restoring` timers, which the
  engine resolves instead, also in the teardown of a cancelled launch. The 30 s
  backstops (launch, teardown) bound a caller that dies mid-transition; a launch that
  outlives its backstop gives every barred capture that reopened its bounded release when
  it plays. One that is cancelled instead raises the barrier again for its teardown: no
  barred capture opens, and one that reopened meanwhile stays open. A PipeWire capture
  under a PipeWire program keeps running beside the program.
- **The launch fixes what the barrier knows.** `begin_stream` receives the §7 row and the
  backend the start resolved for its own graph, and the meter keeps both until the engine
  reports the program gone. `reload-config` may move the meter to another backend before
  the launch reaches it, during the launch, in an ordinary stop's teardown or after a
  backstop lapsed: none of that changes what is barred, whether the program is metered or
  which device its levels belong to (the live registry names that device). The barrier
  records no card and no session id: a program may open any card, and the engine admits
  one program at a time. The registry is re-enumerated under the new backend, as before
  this change.
- **The end of a program is reported, not always verified.** Retirement (a cancelled or
  failed start attempt, its stop, `change-config` and internal transitions) calls
  `stream_released` only after the pipeline verifiably reached NULL; a retirement that
  fails leaves the barrier to its backstop. An ordinary stop calls it once its teardown
  has run, whether or not the pipeline reached NULL, and a failed graph build or a failed
  start without an attempt id lowers the barrier without that check. There a capture may
  try a card the program still holds; an ALSA open then fails closed (a target: `busy`).
- **The program owns the topic while a lease-taking session is in flight.** No idle
  state is published from launch to release; a session without audio (§7 `none`) raises
  no barrier and changes nothing. While Playing, the program owns the exact last
  published snapshot and the two-second delivery watchdog, with or without an idle
  capture host. A compatible idle capture still advances its lease and delivery
  health, but parking, retirement, a failed or successful reopen, and roster changes
  cannot publish an idle marker, discard the program snapshot, or re-arm its clock.
  A mix still waits for its per-input readings; real tail deliveries count for the
  watchdog even before all of those readings arrive. Stop or replacement discards
  the outgoing report and deadline under the publication lock. The next program
  starts its own clock at Playing. The idle roster publishes its states again on
  release.
- **The top-level fields mirror the FIRST target**, the client's main input: its own
  level under its own identity, or `unavailable` mapped from its state (`busy` to
  `device_busy`, `stale` to `handoff`, the rest to `no_device`). `reason` therefore
  stays within §8, and earlier bindings keep parsing.

The lease FSM is untouched, and §10-§13 select as before while no program bars them. Host tests:
`engine/audio_meter/targets/tests.rs` and `targets/tests/` (fake devices, an injected clock and
`/proc/self/fd` counts) and `preview/meter_sidecar.rs`
`a_failed_open_leaves_every_element_at_null`. Device CPU per idle target is owed to
the live-audio plan's device acceptance; no board ran this change.

## Consequences

- Todo 21 has a decision-complete contract: the 7-state lease, the full transition
  table (every edge, no undefined-ownership terminal), the acknowledged-handoff
  protocol, the generation fence, bounded timeouts + no-double-open + hotplug
  policy, the `audio.mode` matrix, and the `audio-level` IPC event shape. No further
  design is required to wire it.
- The pure `AudioLeaseMachine` is reusable and hardware-free — Todo 21's fake-ALSA
  wiring tests drive the same table end-to-end.
- No `cerastream-ipc` schema changes and no bindings publish land here; the
  `audio-level` topic is added additively in Todo 21 and published in Todo 22.
- The existing program-leg `level` splice (`leg.rs`) and the preview-WS
  `audio-level` frame are unchanged; the always-on meter adds a second, idle source
  arbitrated by this lease, not a rewrite of the live path.
