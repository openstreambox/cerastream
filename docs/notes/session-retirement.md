# Retained program-session teardown [EXISTS]

## Defect and host reproduction

The old `teardown_bounded` moved the whole Session into `spawn_blocking`, then
passed the join handle by value to a timeout. After five seconds it returned only
`TeardownTimeout`. The native task still owned the Session, but the engine had no
completion handle. `terminal_idle` cleared admission state and rearmed preview;
a subsequent independent `start` could build another session. The watchdog also
treated the absent live-session slot as healthy.

The host regression drives real `EngineControl::start` and `change_config` through
the existing fake-session factory. Its graph runs `videotestsrc → appsink`, with
the callback held on an explicitly releasable channel. The fake program sink skips
EOS; the real graph's NULL transition still waits for the blocked source task.
Each graph owns one UDP socket in that callback and another in its transport.
Weak GObject references, socket inode links under `/proc/self/fd`, and source task
wait channels independently observe ownership.

Before the fix, three cycles retained **1 → 2 → 3 graphs** and **2 → 4 → 6 sockets**.
The second start returned `Ok(Streaming)` while the first graph remained alive.
Active preview demand made 21 idle-build attempts during that unresolved teardown.
After the fix, the repeated requests retain **one graph and two sockets** and the
second start returns `AlreadyStreaming`. Cleanup explicitly releases every fixture
gate and requires graph finalization and socket reclamation.

These are conditional native-stop fault injections, not evidence that a particular
camera, driver or board spontaneously wedges. Production fd/byte cost and failure
frequency are unmeasured. Growth was event-driven, not a fixed-cadence retry loop.

## Ownership and admission

`Inner::retiring` retains a single `SessionRetirement`. Under lifecycle → inner
lock ordering, retirement replaces live ownership before the lock is released or
the caller awaits. Dropping a waiting RPC future does not drop this owner.

All three config-change teardown sites use the same mechanism. Release means:

1. Ordered pipeline teardown, including successful NULL and control-thread joins.
2. Egress worker completion, not a detached egress join.
3. Session field destruction, including the independent program-audio bridge's
   NULL transition and the transport destructor's native-handle reaper join.
4. Meter handback, preview-leg cleanup/rearm and saved audio backend settlement.

The retirement slot starts a 15 s deadline at custody transfer, distinct from
the 5 s Stop reply wait. The meter's stopping step, native release, capture
and preview handback, and audio backend restore run on owned threads outside
the Tokio blocking pool. An outgoing graph in Apply or capture recovery goes
into the slot before the meter step, just like an explicit Stop. Their receipts
share that deadline. Unconfirmed release quarantines the slot
and closes media admission before publication, for every cause. A send
admitted earlier can still return. There is no driver cancellation, parallel
retry or forced resource reuse. Only verified release clears the fence.

New program starts remain `AlreadyStreaming`; EDID writes remain capture-active;
audio-backend reload persists the next-session choice without switching the active
backend under the old owner. Ordinary Stop may report pending for a committed
scoped owner in retirement. Read the matching release or quarantine receipt in
[lifecycle status](../adr/schema.md#ordinary-stop-retirement-additive-unreleased),
not in the ordinary heartbeat. An ordinary Stop can also return a generic
error; that is not proof of either outcome.

Graceful SIGTERM handling can retire a legacy stream through the same slot
even without a prior Stop. This quiet path must verify the program and any
detached capture closes before publishing release. It does not rearm preview
or restore the meter for a process that is shutting down. Shutdown alone
does not create Stop history.

The EOS worker gets a 600 ms media flush target starting at unwind entry.
It owns both the synchronous send and every appsink probe. A responsive sink
that has not seen EOS by the target does not prevent verified NULL and normal
release. If earlier setup has used the target, there is no EOS send to wait
for. If an outstanding send or observation has no receipt by the 1,500 ms
native cutoff, the owner closes media and does not attempt NULL. The worker
keeps its graph references, and the owner keeps waiting for that receipt on
the slot's native thread. A receipt before the slot's 15 s deadline continues
to verified NULL and an ordinary release; an ordinary Stop that takes longer
than its 5 s reply wait answers `retiring` meanwhile. Without a receipt the
slot deadline publishes quarantine. A return after that does not clear
quarantine or replay EOS, and no elapsed time counts as a receipt.

Before this, the first unanswered 1,500 ms ended the teardown. Nothing read
the receipt any more, so an EOS confirmed shortly afterwards left the slot
quarantined and the watchdog restarted a healthy engine.

The September 19 ROCK 5B+ measurements behind the 600 ms flush target covered
ten H.264/H.265 sessions at 1080p30/60 and 2160p30/60, with EOS phases of
136–304 ms. That timer included dispatch in its log but bounded only the
post-dispatch observation. Later ROCK 5B+ outage measurements logged EOS
at 116–140 ms and Stop to the tail marker up to 5.954 s. Neither series
measured a loaded-device dispatch tail or an exact end-to-end release
percentile. The native EOS cutoff leaves nearly five times the historical
maximum without extending the media flush target; the slot leaves more than
twice the longest recorded Stop-to-tail interval. These are conservative
engineering margins, not a measured false-quarantine rate.

Completion wakes the Stop runner. Once armed, the publication timer does not
need the supervision loop, a native worker, or the lifecycle permit, but still
needs the engine lock and a working publication path. The timer for a matched
Stop can quarantine its owner even before custody transfer. A slot's timer
also covers retirement without a matching Stop. In either case quarantine
closes new media admission without claiming that work stopped. Neither timer
retries EOS or races an admitted native operation with NULL.

Camera loss records the change and admits edits against the original graph
under the engine lock; the pad, close, and remove work runs outside it.
Live secondary-camera preparation admits spec resolution (including HDMI
timings) and the PLAYING probe separately on that graph. A matched operator
Stop refuses the next step; a step already admitted can finish.
After a live swap stages its splice, the graph's native registration protects
the held pad without keeping the lifecycle permit. Stop can take the exact
session into retirement before that pad is unparked. Each child close in the
old-leg removal or swap discard must renew admission. If retirement wins,
the unadmitted children stay in the parent pipeline for its NULL transition.

The read-only `list-devices` DV-timings query and native NULL share a gate on
the same node. Close waits at most 25 ms for a read already admitted, then
attempts NULL even if the read is still in the driver; the native result alone
decides release. A read refused while close owns the node leaves its advertised
modes alone and does not claim capture. This does not change hotplug probing or
camera identity matching.

The initial unwind of a failed legacy Start requires verified NULL within its
native deadline. An error or missing receipt retains custody and fences Start.

## Retiring during reconnect

Previously, a committed stream could reach `stop_retiring` because its egress
worker was still inside a reconnect handshake for an unreachable peer. The Stop
deadline did not interrupt that worker. The synthetic IPC regression holds the
real egress worker in reconnect with a fake connector and drives ordinary Stop
from a second connection. Before the fix the first Stop returns
`stop_retiring`; with cancellation it returns `idle` after the candidate has
closed and egress has finished.

The session cancels reconnect at the retained handoff, separately from closing the
egress ring. Future backoffs cannot dial, and a pending SRT/SRTLA handshake wakes
and closes its unpublished socket. Reconnect uses nonblocking libsrt connect
and samples readiness every 20 ms; cancellation wakes the wait without having
to spend that interval or the 3 s (SRT) / 6 s (SRTLA) per-address handshake budget.
Candidate publication and cancellation are ordered by the same lock, which is
never held across native calls. Already-published sockets still use the existing
reaper. The initial Start handshake and the healthy EOS, ring and send-buffer
drains are unchanged.

If a replacement is already usable when Stop takes the session, its own egress
worker keeps the success for the final send. It cannot write back live state or
announce a resumed stream. The existing 150 ms ring drain does not skip a down
link while that result is in flight. The publish-wins regression holds this
interleaving at the transport boundary and checks the exact tail at a local
receiver before Stop returns Idle.

The ring drain runs after the producer stops. An empty unsent queue is final
only once the egress worker has finished applying its reconnect result:

| State at the drain check | Decision |
| --- | --- |
| Healthy link, unsent bytes | Wait for the worker to send them. |
| Healthy link, no unsent bytes | Finish the ring drain. The separate send-buffer drain still waits for peer ACKs. |
| Retained but unacknowledged bytes, reconnect pending | Wait for the result even if the unsent queue is empty. Transport acceptance is not peer delivery. |
| Replacement succeeded, result not yet applied | Keep the ring open. A rewind can turn retained bytes back into unsent work. |
| Success applied, including recovery of the original socket | Recheck the current unsent queue after any rewind. Only a replacement rewinds. |
| Cancellation or failure not yet applied | Wait for the worker to settle the result, within the same budget. |
| Cancellation or failure applied, link down, or retry window spent | Stop waiting. No usable sender or unresolved rewind remains. |
| Egress worker already exited, or ring-drain deadline elapsed | Stop waiting regardless of the backlog. The existing release fence still applies. |

The handshake budget does not bound address resolution, native setup or
native close. A synchronous connector that cannot be interrupted must return
before egress can join; the retained path stays fenced even after the Stop reply
deadline and discards any late successful connection. GStreamer/driver release,
audio or preview handback, an in-flight send, spool I/O and socket reaping can
also still delay release. A real native failure still quarantines the owner.
This is host regression and libsrt loopback evidence, not a board timing result.

## Regression coverage

`engine/tests/session_retirement.rs` and its child modules cover persistent native
NULL wedges, real resource bounds, subsequent-start rejection, preview demand,
all three timeout sites, cancellation, queued start/stop, late reap/reopen, field
destruction, stalled egress, panic and a blocked preview rearm. The latter proves
that completion polling does not move native finalization onto supervision.

Independent mutation controls:

- Discarding the retained owner on timeout restores 1/2/3 graph and 2/4/6 socket
  growth, and fails the ownership-only test with “owner was abandoned”.
- Removing only the new start guard restores `Ok(Streaming)` while the
  ownership-only test still passes: retention alone does not enforce admission.
- Unconditionally calling `leave_session` on terminal escalation admits an idle
  build while the old program graph is still held.

```sh
timeout 90s cargo nextest run -p cerastream \
  -E 'test(config_change_tests::session_retirement)' --no-capture --no-fail-fast
```

## Known Stop and shutdown limits

There is no end-to-end deadline for Stop or graceful shutdown. The reply,
native receipt, and transaction budgets cover particular waits, not every
operation that precedes them.

A graceful shutdown waits for an outstanding EOS receipt up to the same 15 s
slot deadline, inside the signal thread's 20 s.

If retirement is still quarantined at the end of shutdown, the engine
requests `_exit(1)` after the history drain and `STOPPING=1` notification.
This keeps process exit hooks from cleaning up libraries a native worker may
still be using. A clean shutdown still returns normally.

| What the operator sees | Why it can happen and what can recover |
| --- | --- |
| Stop does not acknowledge, stays at `retiring`/Stopping, or returns an error with no matching end. | A native getter can hold the engine lock before Stop is matched or while the deadline is trying to publish. A deadline thread may also fail to start, or publication may stall. If the blocked work returns, the engine can make progress; otherwise use supported service recovery. Do not treat pending, generic failure, or silence as release. |
| Start, Cancel, settings Apply, or capture recovery stays busy. | These paths can hold lifecycle before any retirement owns the work, or between retiring the old graph and trying a replacement. A failed legacy launch can still wait on audio or preview after program NULL. A separate Stop can only take over publication if it can match the held identity and its timer and publication path work. A stalled operation may need service recovery. |
| The service disconnects during shutdown or restarts without a matching result for the old stream. | The supervision loop or an already accepted job can stall before graceful shutdown reaches retirement. The signal thread requests `_exit(1)` after 20 s from observing SIGTERM/SIGINT. That cannot prove process exit, resource release, IPC delivery, or saved history. |
| Stop reports `quarantined` and Start stays blocked. | Release could not be verified. Retrying Stop or reconnecting a camera will not clear the instance fence. A service restart is necessary; confirm fresh authority vacancy and client-owned cleanup before enabling Start. Preserve the old result. |

The packaged systemd watchdog can restart a failed service after missed pings;
it is not a per-Stop recovery guarantee. An explicit service stop does not
automatically restart it, restart rate limits can leave it failed, and a
kernel or device stall can survive a restart attempt. If automatic recovery
does not restore the service, use the supported service or device recovery
procedure. A replacement process reporting Idle is not proof the old stream
released or that the camera is ready.

### Existing status and release limits

- A failed initial legacy Start can report Idle and `released` before idle
  preview handback finishes. The release ordering in `lifecycle/failed_launch.rs`
  predates these Stop changes. Verified program NULL does not verify preview
  or audio recovery.
- Unsolicited live EOS can send legacy Idle without tearing down the live graph
  (`capture_rebind/bus_error.rs`). That frame is not a correlated Stop result
  and does not replace negotiated authority. Apply can also project Idle with a
  retained owner and `vacant: false`; only the latter fields convey occupancy.
- A live camera swap can return `Applied` while an old camera close is still
  owned by retained capture (`capture_rebind/secondary.rs`). That has never
  certified the old camera was released.

Automatic camera edits now run outside the engine lock. Source reporting can
lead or disagree with a selector change that stalls, is refused, or is overtaken.
A rejoin can race the earlier edit before its close is tracked. Those are live
camera operation limits; a source notice is not a capture-close receipt or
program vacancy.

The host tests do not qualify installed packages or physical recovery.
