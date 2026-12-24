# ADR-0005: Process Supervision and Reconnect Strategy

## Status

Accepted

## Context

cerastream runs as a long-lived `systemd` `Type=notify` service (`cerastream.service`,
`WatchdogSec=90`, `Restart=on-failure`). Two questions arise at the boundary between the
engine and the OS process supervisor:

1. **Who owns process restart?** CeraUI's backend connects to the engine over a Unix
   socket. If the engine crashes, should CeraUI respawn it, or should systemd?
2. **What happens when the transport send fails mid-stream?** The appsink callback runs
   on the GStreamer streaming thread. If `tx.send()` returns `Err` (receiver dropped or
   transport gone), should the engine attempt an in-process reconnect before escalating
   to a process restart?

## Decision

### Part 1 — systemd is the sole restart authority

`systemd` owns process restart. CeraUI is **observe-and-notify only**: on a dropped
control socket it reconnects with capped exponential backoff, re-runs `hello`, and
re-issues `subscribe-events`. It **must never respawn** the engine process — that would
re-introduce a dual-restart race where both CeraUI and systemd attempt to bring up the
engine simultaneously.

For a live session, `WATCHDOG=1` requires recent program output at the appsink-to-ring
boundary and either recent accepted transport sends or bounded reconnect progress.
Production and accepted sends are separate evidence; buffering and a handshake alone
do not record a send. The startup grace for the first output is still finite. Idle is
healthy unless a session retirement is outstanding. In any state, pings are withheld
while the lifecycle lock's current holder (for example a Start, Stop, Cancel, change or
internal capture transition) has made no progress, or a change's READY trial before that lock has run,
for more than twice the published change bound (130 s). Progress is taking the lock,
entering transport connect, resolving the SRT host, returning from a failed SRT dial, or
returning from an inline audio-backend restore pass. Waiting for the lock does not count.
A hung resolver or restore pass never renews the stamp.
This gives systemd a chance to restart the engine if a holder stalls. It does
not guarantee a Stop result or successful recovery. A thread in uninterruptible
sleep can still keep the process from exiting. See the
[Stop and shutdown limits](../notes/session-retirement.md#known-stop-and-shutdown-limits).

The egress worker publishes the scheduled retry deadline (plus a 3 s handoff margin)
or, before starting potentially blocking transport work, a 30 s supervision deadline.
The latter is not a new socket timeout: it covers the attempt as a whole, including
retiring the old socket and resolving addresses. Polling an unchanged backoff does
not renew it. A usable socket gets one 3 s handoff to the first accepted send, and
further handshakes without an accepted send cannot extend that handoff. Stalled
production, expired worker progress, and terminal reconnect all withhold pings.
Systemd restarts the engine once `WatchdogSec=90` elapses from the last accepted ping.
Retirement invalidates reconnect progress as it cancels the pending handshake;
an outstanding retirement is never eligible based on the old stream.

The run loop observes watchdog eligibility on every supervision tick. Attempts made
while unhealthy retain the configured cadence so a stalled stream cannot flood the
journal, but the first transition back to healthy bypasses that cadence and sends
`WATCHDOG=1` immediately. This recovery edge is load-bearing: a verified release
makes the engine healthy by removing the session, but does not otherwise wake a
cadence anchored to the last withheld attempt. Waiting for that cadence can let
systemd's unchanged deadline expire while the process is already idle.

A retirement that begins while the engine is healthy makes no attempt while it is
within its teardown budget, so an ordinary Stop is not logged as a stalled stream.
No ping is sent in that time either, and the end of the retirement is a recovery
edge like any other. Once the retirement fails or outlasts the budget it is judged
on the next tick.

### Part 2: in-process reconnect on transport send failure

**Before:** when the appsink callback's `tx.send()` returned `Err`, the engine returned
`FlowError::Error` and waited for the watchdog/systemd path. This meant a transient
transport blip (e.g. a brief network interruption) always required a full process restart
and a new systemd-managed startup sequence.

**Current:** the appsink pushes into the ring even when the receiver is unreachable
([ADR-0009](ADR-0009-transport-survivability.md)). A failed send or the egress backlog
detector raises a non-blocking reconnect request. The session's exclusive egress
worker drains it via `reconnect_step`, which advances one `ReconnectController`
episode by **at most one attempt per poll**:

1. Exponential backoff, carried as a *deadline* in `ReconnectSchedule` — the tick returns
   immediately until it comes due
2. Recheck the original socket on every poll when the backlog detector triggered the
   episode, and hold it up to 3000 ms after the alarm while libsrt reports it connected.
   The watchdog evidence of a hold ends one stall window after that cap.
3. If needed, call `transport.reconnect(cfg, cancel)` to replace it.

On `ReconnectOutcome::Reconnected`, the same session resumes sending. Only an
accepted payload re-arms egress `FrameLiveness` and announces resumed delivery.
If retirement wins before socket publication, the candidate closes and no live
reconnect outcome is published. If the socket was already usable, the retiring
worker may use it for the final flush without writing back live state.
See [session retirement](../notes/session-retirement.md#retiring-during-reconnect).

On `Permanent` (an explicit rejection) or `Exhausted` (the attempt window of the
transport's schedule is spent), the engine publishes one terminal
`Event::Error { SrtConnectionLost }`, stops sending and retrying, and immediately
becomes ineligible for watchdog notifications. It does not exit directly; systemd
restarts it idle when the remaining watchdog time elapses.

**Concurrency constraint:** `reconnect_step` publishes progress under a short `inner`
lock, then dials on the egress worker without that lock. The supervision thread never
performs transport work and expires stale progress independently. The cumulative
backoff is 181 s (1+2+4+8+16+30×5) to a direct receiver, plus connect time; the
schedule must remain a deadline, never a blocking sleep. `drive_reconnect` retains the
blocking form for pure conformance tests only.

**No infinite loop:** after an episode exhausts, the controller is in `Failed` state.
`reconnect_step` short-circuits on `state() == Failed`, so a re-raised flag cannot reset
the bounded window. The attempt cap is the window of the transport's own schedule;
there is no second cap.

**The pause depends on the peer (`Transport::reconnect_episode`).** A direct receiver
keeps the pauses of up to 30 s: every dial crosses the network to a host that may be
gone for good. The loopback feed into `srtla_send` pauses 4 s at most after a dial that
nobody answered. With its links down such a dial gets no further than the box, the links
can be back at any moment, and until the next dial there is no picture
([measured](../notes/egress-reconnect-recovery.md#how-far-away-the-next-dial-is)). A
refused dial keeps the long pauses: it came over links that work, and `srtla_rec` locks
the sender's address out for a minute after five refusals within one. The feed has 26
attempts instead of 10, so that no receiver is given up earlier than before: one that
never answers after 255 s instead of 241 s, one that refuses every dial at once after
661 s instead of 181 s.

## Consequences

**Positive**

- Transient transport blips (brief network interruption, momentary send-buffer overflow)
  recover in-process without a full systemd restart cycle. The stream resumes faster and
  without the ~5 s startup overhead.

  > **Correction (ADR-0009 §9.5).** As shipped, this bullet holds only when
  > `spool.enabled = true`, which is **not** the default. With the default
  > `spool.enabled = false`, a failed `transport.send()` makes `egress_chunk` return
  > `false`, the appsink returns `FlowError::Error`, and the pipeline is dead before
  > the reconnect runs — so a *successful* reconnect cannot resume the stream and the
  > watchdog→systemd restart is still what recovers it. This ADR's own "After:"
  > paragraph records the coupling honestly (the reconnect request is raised *"in
  > addition to returning `FlowError::Error`"*); this Consequences bullet was never
  > reconciled with it.
  >
  > [ADR-0009](ADR-0009-transport-survivability.md) subsequently made this true for
  > the shipped default. The store-and-forward spool remains optional.
- The watchdog/systemd path remains the backstop for persistent failures. The two layers
  are complementary, not competing.
- The reconnect logic is testable without GStreamer: `ReconnectArm` is a borrow-struct
  with an injectable `Clock` seam, driven by `SpyTransport` in unit tests.

**Negative / costs (accepted)**

- The supervision loop reads reconnect progress, but never drives it or holds
  `inner` across transport I/O.

## Constraints this ADR binds on downstream work

- **CeraUI must never respawn the engine.** The control-socket reconnect loop (ADR-0002
  §6) is the only client-side recovery action.
- **The reconnect step must not block, and must not hold `inner` across backoff.** It runs
  at most one connect attempt per call and carries the backoff as a deadline. Any refactor
  that sleeps the window — or holds the lock across it — starves the watchdog ping and
  swallows SIGTERM. Locked by
  `schedule_never_blocks_a_window_that_outlives_the_watchdog`.

  > **Where it runs changed (ADR-0009 §7.2/§7.6), the constraint did not.** The step
  > is now driven by the session's exclusive egress worker (`reconnect_step`), not by
  > the `run` supervision loop, because that worker is the sole owner of
  > `transport.send`/`start`/`stop` and a single unpaced `srt_send` was measured
  > blocking ~2.0 s. The supervision loop performs no egress work at all, which makes
  > this constraint easier to hold, not harder.
- **The attempt cap is the window the transport's schedule names** (10 attempts to a
  direct receiver, 26 through the local `srtla_send`). Do not add a separate cap or
  reset the controller on a re-raised flag after exhaustion.
- **Egress liveness re-arms only on accepted media.** A connection without an
  accepted payload cannot repeatedly renew watchdog eligibility (ADR-0009 §7).
