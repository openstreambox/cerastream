<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

## CAPTURE LOSS NEVER STOPS THE PICTURE: STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS [EXISTS — host-verified; board rows per todo 17, all 16 OWED, no board access this execution]

Before this work the engine had one honest answer for "the last camera is gone
mid-stream" and it was the wrong one for a broadcast: `Surface` the raw
GStreamer error, leave teardown to the supervisor, and let the operator watch the
service restart into Idle (or, worse, watch a colour-bars pattern nobody asked
for). Composition had a second wrong answer, zero output for the length of a
cable swap. Passthrough had a third, a typed session error and a dead stream.
And every one of those was reachable on a shipped board, because a rebind
budget of five probes was spent inside 1 to 3.5 s of cable-out time and then the
device was degraded for the rest of the session.

The operator-visible contract is now one sentence: **an operator start with zero
playable cameras still fails typed; a mid-stream loss of every real camera keeps
the SRT stream alive on a black frame, keeps every lost camera rejoinable, and
ends the moment any real camera returns.** Everything below is mechanism in
service of that sentence. A live change that fails keeps to it as well: its rollback
restores the stream like an automatic rebuild, on black and waiting for the cameras
that are out. Nor does a live change replace the camera on air with a picture of the
engine's own: while the picked camera cannot play in the new graph, the one on air
stays there and the picked one comes back by itself; if that one cannot play in it
either, the change is taken back. Policy record:
[`capture-leg-resilience.md` §9 to §12](../notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture).
Wire contract: schema `0.21.0`, carried by bindings `2026.9.11` (published 2026-09-23).

### 1. Standby: a black leg that is always there and never selectable

`build_transcode_session` always builds a third passive leg beside `a`/`b`
(`engine/build.rs::build_standby_leg`, `STANDBY_LEG_ID = "standby"`). It is
black, goes through the same `pipeline::build_leg` path the synthetic legs use
(so it inherits their pipeline-clock timestamping and explicit `bt709`), and is
invisible from every operator surface: `session_switch.rs::switchable_leg`
refuses it before any pad check, `rank_failover_candidates` orders it behind
every real camera, and it never counts as a live capture leg. Composition builds
no standby leg (its own primary-loss recovery is §3 below); passthrough has no
`legs` at all, so standby is structurally unreachable there until the
passthrough suspend turns the session into a transcode one.

`capture_resilience/loss_policy.rs::plan_capture_loss` is the ONE pure
classifier for every mid-stream trigger, bus error, registry vanish and HDMI-RX
`SOURCE_CHANGE` alike: an attributed leg with another real camera live is
`Degrade` (unchanged); the LAST live real camera is `Standby`; an already
degraded leg is `AlreadyDegraded`; an unattributable or foreign error is still
`Surface`. `Session::enter_standby` is the single writer: degrade the leg (it
stays in `degraded_inputs`, so it stays rejoinable), switch to the standby leg
through the same pad-plus-FSM admission every automatic selection uses, record
`standby_since`, publish exactly ONE `capture_video_error` notice. Status reports
`capture.state = standby`, `standby_since_ms`, no `active_source`.

A black frame encodes to nothing, so `bitrate_bounds.rs` saves the live pair on
standby entry and clamps the ceiling to `STANDBY_BITRATE_FLOOR_KBPS` (300); a
`reload-config` in standby updates the SAVED pair; exit restores whichever pair
is current. Standby exit is IMMEDIATE on any rejoin. There is no other real
camera whose picture a premature switch could disturb, so §2's dwell does not
apply.

### 2. Recovery lanes: five fast probes, then a slow lane for the whole session

`REBIND_ATTEMPT_BUDGET` (5) is now only the FAST lane of a per-device
`RecoveryLane` (`capture_resilience/recovery_lanes.rs`, keyed on stable identity
in `CaptureRebindCtx.lanes`). The fifth failure schedules a slow probe 2 s out;
later failures walk `SLOW_LANE_BACKOFF_MS = [2000, 4000, 8000, 16000, 30000]`
and repeat at 30 s. Nothing is abandoned for the session any more. A fast probe
gives the camera 500 ms for its first picture (`REBIND_PROBE_TIMEOUT`), so that
it cannot hold up the tick. A slow one waits as long as a Start
(`START_PROBE_TIMEOUT`, 2 s): a camera that needs longer than the short bound
would otherwise start but never come back.

Three rules keep the slow lane from becoming a livelock, and each is a test:

- **Only a genuine ABSENT→PRESENT registry edge resets a lane.** The diff runs
  against the RAW committed registry (`previous_present`, seeded from the start
  routes), deliberately NOT the libuvc held-device union; otherwise the first
  normal tick reads as a hotplug and refills an exhausted lane.
- **Our own release is not a replug.** `libuvch264src` detaches `uvcvideo` and
  the node returns when WE let go (see "LIBUVC-HELD DEVICES"), so an add within
  `SELF_CAUSED_ADD_WINDOW_MS` (3000) of our own leg teardown OR our own
  throwaway pre-flight probe's release is ignored. `last_self_release` is
  recorded at both sites. Fake-clock proof: a self-caused remove/re-add cycle
  repeating every slow interval produced exactly 10 probes in 60 simulated
  seconds; the budget never refilled on our own churn.
- **Rejoins dedupe on the present device** (`dedupe_rejoins`), and a renumbered
  route stays in `degraded_inputs` through its probe, cleared only on a
  successful commit. Clearing it first meant a failed probe could never be
  planned again.

The operator's intended camera is re-promoted only after `REPROMOTE_DWELL_MS`
(3000) of continuous stability since commit while another real camera carries
the picture; a further degrade restarts the dwell. Wired into the existing
three-phase tick (snapshot under `inner`, probe unlocked, commit under a
session-generation check, F6); the `test_clock` seam is
`Option<Arc<dyn Fn() -> Instant>>`, `None` in production. While the intended
camera is itself on air nothing is promoted, not even another model that turned
up on its node after a hub reset. One exception: a second unit of its model
without a serial number shares its identity, only the input id tells the two
apart, so the one on the chosen node wins. A different camera promoted on that
node only stands in: the intent keeps the chosen camera's identity
(`ActiveIntent.stable_id`), and that camera takes over again where it returns.

### 3. Internal transitions: the engine replaces its own session, under the operator's lock, on the operator's intent

Three losses cannot be answered inside the running graph: a composition primary,
a passthrough source, and (opt-in) a backup whose real mode is far below the
session's. `engine/internal_transition.rs` is a second transaction type beside
`change-config`, and the relationship between the two is the whole design:

- **Same claim, same lock.** It takes the same `change_in_flight` flag and the
  same `lifecycle` mutex `start`/`stop`/`change-config` hold, so a `stop` queues
  behind it and nothing else can run a transaction concurrently. The supervision
  loop spawns it only after the rebind tick, and only when no operator change is
  in flight and no retained retirement is outstanding; a `transition_scheduled`
  flag dedupes a tick's spawn against a task that has not yet claimed.
- **Intent is not projection.** `engine/intent.rs::IntentState` keeps
  `intended` (what the operator asked for, written ONLY by operator
  transactions) apart from `current_params` (what is running, which an internal
  transition may reduce). A reverted operator change leaves `intended`
  untouched; an applied change that still runs a reduced projection sets
  `projection_diverged` so the NEXT delta merges onto intent, not onto the
  projection. Internal starts never propose `KnownGood` and never write the
  persisted idle-preview geometry.
- **One attempt, then the safe harbor, then honest Idle.** Mandatory retained
  teardown of the outgoing session; ONE outcome-gated `start_locked` awaited as
  a single attempt with no `timeout`/`select!` around it (a timeout racing a
  half-built GStreamer start is the one thing this must never do); on failure,
  retire the candidate and make ONE attempt at
  `intent.rs::standby_only_projection` (operator codec, rate, audio, transport;
  no capture source; the BLACK standby leg, never synthetic `a`/`b`); on that
  failure too, exactly one Idle plus one typed `capture_video_error`. Every one
  of the five terminal branches calls `publish_idle_and_restore` exactly once,
  and it restores the persisted audio backend explicitly rather than relying on
  `stop_locked`'s early return when the session is already gone.
- **Cancellation is a phase-boundary check.** `stop`/`shutdown` set
  `transition_cancel` BEFORE waiting on `lifecycle`; the task reads it only
  between teardown, start and gate, never inside a poll loop. `inner` is never
  held across an `.await`.
- **Never `config-change`.** It publishes capture `transition` status
  (`suspend`/`resume`/`adapt`/`restore`/`safe_harbor`) and nothing on the
  `config-change` topic; `Event::ConfigChange` is constructed nowhere in the
  file. `INTERNAL_TRANSITION_WORST_CASE_BOUND_MS = 65_000` (three 5 s teardowns
  plus two 25 s start-and-gate sequences) is asserted equal to the
  `change-config` bound and the IPC constant.

The three producers:

- **Composition** (`capture_rebind.rs::fault_composition` + `composition_suspend.rs`).
  A vanish, an attributed primary-leg bus error, and a genuine compositor-origin
  refusal ALL take the SAME handler and latch `CompositionSession::mark_down`
  (unchanged since before todo 11), so `rgacompositor` genuinely stops
  aggregating for the length of that latch — the aggregator cascade of the
  previous section still runs, and the picture freezes. (An in-graph black
  floor that kept `sink_0` fed and avoided this freeze was reverted at todo 17:
  its board-verification row, R-F, was OWED with no board access in this
  execution, and the plan's own floor decision rule requires removing an
  OWED-or-failed floor.) After `COMPOSITION_SUSPEND_GRACE_MS` (2000)
  without a rejoin the tick requests `Suspend`: a switching transcode session on
  the secondary alone, full-frame, `suspension.kind = composition_primary_absent`.
  The transition hands it the cameras the composition had lost
  (`Inner::lost_cameras`): those that discovery does not list start out degraded
  and unopened, and the ordinary rejoin takes them back. A primary committed and
  stable for `RESUME_STABLE_DWELL_MS` (the 3000 ms re-promotion dwell) requests
  `Resume`. So does one that was back before that session was built, counted from
  its commit. A secondary that is out, or back under another ID, holds the resume
  back, because the composition cannot start without it. A failed resume takes the
  safe harbor and is followed by another suspend; after `MAX_RESUME_ATTEMPTS` (3)
  one notice and the session stays on the secondary. The primary's identity for
  resume is `IntentState.intended.input_id`, so an AUTO-resolved primary can be
  suspended but not resumed: recorded, not hidden. While the primary is out, a
  `change-config` that still picks it is refused with `cerastream.device.not_found`
  before any teardown: neither its graph nor the composition a rollback puts back
  could start. Losing only the secondary degrades it
  alone and reports `degraded` (a matrix finding; it reported `normal`).
- **Passthrough** (`passthrough_suspend.rs`). Source elements carry
  `passthrough:<input_id>:<n>` names (mux and appsink do not), so a failure is
  attributable; `bus_error.rs` now routes the non-composition arm with the real
  session shape and active id, which is what made `PassthroughSourceLost`
  reachable. `Suspend`'s projection keeps codec, geometry, rate, audio and
  transport, sets `video_passthrough` off, and materializes the real input id if
  the operator chose Auto; that start's zero-playable path admits the standby leg
  (`StartOrigin::Internal`). Discovery does not list the lost camera, so that
  session takes it from `IntentState::suspended_camera`: it starts out degraded,
  unopened, and the ordinary rejoin returns it, on another port or under another
  number too. Meanwhile the program is on the ranked backup camera, else on
  standby. The SAME input committed and stable for the dwell
  requests `Resume` with the original policy; a resume is judged on the REALIZED
  mode after `start_locked` and before the outcome gate, so an Auto request that
  resolves to transcode is a successful start but a FAILED resume, like a
  force-mode GOP refusal. Three failed resumes, one notice, session stays
  suspended. An active healthy passthrough reports `capture.state = normal` with
  its input id (a matrix finding; it reported no block).
- **Adapt/Restore** (`rate_adapt.rs`, opt-in via `failover_rate_policy = adapt`;
  §4 below).

### 4. Backup source modes, ranked failover, retime reporting, and the opt-in adapt policy

`capture/source_mode.rs::resolve_source_mode` is the pure ceiling first written
for the composition secondary ("THE SECONDARY'S SESSION RATE IS A CEILING, NOT A
PIN"), now applied by `CaptureLegBuild::per_device` to EVERY non-selected capture
leg at start and at rejoin: highest advertised rate at a chosen geometry, highest
geometry no larger than the session's; `Native`/`Retimed`/`Rescaled`/
`RetimedRescaled`/`Unusable`. The SELECTED leg's overrides are never touched, so
the honest refusal for a camera that cannot do what the operator asked survives.
That is about the camera, not its node: another one that turns up under the chosen
id (`CaptureRebindCtx.chosen_identity`) is opened like a backup, at a mode and
format of its own. A 480p session is the one exception for the chosen camera: no
compressed USB camera lists 852x480, so `camera_source_mode` opens it at its
smallest larger rung that has the session's rate and the leg scales it down.
`Leg.source_mode` is `None` for synthetic, network and composition legs.

`Session::select_failover_leg` replaces `legs.first()`: `rank_failover_candidates`
orders real capture legs by operator intent, then `Native`, then descending
source fps, then discovery order; synthetic and network are EXCLUDED while any
real camera remains; the fallback tier is `STANDBY_LEG_ID`, never `a`/`b`.

`retime_watch.rs` reads the active leg's `videorate` `in`/`out`/`drop`/
`duplicate` with the same checked read `encoder_health.rs` uses (name, `u64`,
READABLE; any missing counter makes the whole sample absent), inside
`liveness_status_tick`'s existing `inner` lock. Status carries `active_source
{input_id, width, height, framerate, retimed, rescaled}` and `retime`; switch
targets carry `source_width/height/framerate`. Absent means unknown, never
native.

`failover_rate_policy` defaults to `retime`: the backup stays on
`videorate`/scaling and nothing rebuilds. `adapt` is opt-in: an AUTOMATICALLY
selected backup (the successful automatic pad-actuation site in
`capture_rebind.rs` records `(id, Instant)`; an operator `switch-input` writes
`rebind.operator_active` and never that record, so a manual switch is NEVER
eligible) of a retimed/rescaled class, within the operator's ceilings, held for
`ADAPT_DWELL_MS` (5000), requests `Adapt` at its real mode with
`suspension.kind = rate_adapted`. `preserve_intended_route` carries the missing
camera's stable identity into the adapted session's rebind roster so its return
can be seen; a stable 3 s return requests `Restore` with the ENTIRE original
request, three bounded attempts. `reload-config` changes the policy at once,
including idle. Selecting `retime` withdraws a queued quality `Adapt`, including
one waiting for teardown admission. An `Adapt` already admitted to teardown runs
normally. This withdrawal does not remove `Restore`, `SafeHarbor`, or the
one-shot backup recovery already queued after a failed `Restore`. Keep Output
does not schedule that recovery if it was already effective when the tick ran.
`change-config` merges onto intent. One that keeps a network camera which has sent
no picture for a second is refused with `cerastream.device.not_found` before any
teardown: the new graph and the rollback's would both wait for its first picture
until their deadline. Composition reports the
policy and never adapts. Both `capture-standby` and `failover-rate-policy` are
now emitted by `advertised_features`.

### What the 29-row matrix found, and the verification boundary

`engine/tests/capture_failover_matrix.rs` drives every path above through a
real `fallbackswitch` graph with a production `appsink` and asserts, at each
checkpoint, the ordered capture state, an ADVANCING frame counter, the active
id, the degraded roster, watchdog health and the absence of `config-change`
(the drain fails on `broadcast::Lagged`, because a "never published" assertion
over a tokio broadcast that skips lagged events passes vacuously). It is
serialized in `serial-integration` with zero retries. It found three real
cross-todo bugs, all fixed at their owners: secondary-only composition reported
`normal`; a primary-leg bus error bypassed the (then-shipped) floor and latched
the compositor down; an active passthrough emitted no capture block. `git diff`
against the pre-effort `tests/config_change.rs` is empty: the operator
transaction's suite is byte-unchanged.

**Host-verified: all of it.** 869 tests in the crate (871 before todo 17's
floor removal — two floor-specific tests were deleted outright, their feature
no longer existing; one composition-status test was kept and rewritten against
the primary-down latch instead), workspace clippy `-D warnings` clean, three
files above the 750-line WARN and none above the 1000 FAIL. **Board-verified:
none of it.** No RK3588 was reachable at any point in this execution
(`CERALIVE_BOARD_ENV_DIR` unset; no board contacted, locked or modified). Todo
17 ran with a structural, not transient, absence of board access: all 16 board
rows (R-A through R-H × Rock/OPi) are recorded OWED. Per the plan's own FLOOR
DECISION RULE ("if R-F is FAIL … OR R-F is OWED … revert ONLY the floor
commit"), R-F's OWED status triggered a revert of the in-graph black
composition floor (todo 11a) and its later fixes; composition primary-loss
recovery now rests solely on the suspend/resume internal transition, and the
composition matrix rows above were updated to match — a primary loss is a
genuine, unmasked output freeze until suspend completes, not a floor-masked
continuity. Specifically still not proven: a real USB or HDMI loss on a live
SRT session with receiver-side continuity and black-frame luma (R-B/R-C); any
row against a real `rgacompositor` (`rgaconvert` and `rgacompositor` are absent
on the host, so the matrix's compositor is, and remains, a `fallbackswitch`
stand-in); a real USB camera in the passthrough rows (the source is
host-encoded H.264); the retime/adapt/restore rows on a 59.94 HDMI session with
a 30 fps BRIO (R-D/R-E); operator stop during standby (R-G); and a flapping
`authorized` toggle (R-H).

