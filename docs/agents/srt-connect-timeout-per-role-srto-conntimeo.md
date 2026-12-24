<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

## SRT CONNECT TIMEOUT (per-role `SRTO_CONNTIMEO`) [EXISTS]

`srt::connect` sets `SRTO_CONNTIMEO` explicitly on every connect. It previously did
not, so every SRT connect ran on libsrt's caller default — `/usr/include/srt/srt.h`:
`SRTO_CONNTIMEO = 36, // Connect timeout in msec. Caller default: 3000`.

**Why 3000 ms is not survivable on the srtla path.** `SrtlaFeed` does not hand-shake
with `srtla_send`'s local listener; it hand-shakes end-to-end with the SRT socket
`srtla_rec` creates on the far side, and that socket does not exist until the SRTLA
group is registered. Measured live on hardware from three correlated log sources
(`journalctl -u ceralive.service`, `journalctl -u cerastream.service`, and
`srtla_rec`'s own stdout), on **every** attempt — pass or fail alike:

1. the first SRTLA registration attempt always fails (`Connection registration
   failed: No group found`);
2. a retry ~1 s later succeeds (`Group registered`);
3. `srtla_rec` creates the downstream SRT socket (`Created SRT socket`) a consistent
   **2.6–2.7 s** after the very first attempt.

That burns ~2.7 s of a 3000 ms budget, leaving the real end-to-end handshake ~300 ms.
Any normal jitter tipped it over, so roughly **half of all stream starts failed** with
`SRT_REJ_TIMEOUT` (reason 16), surfacing to CeraUI/the operator as `engine_internal`.
This is distinct from — and was the dominant bottleneck over — the `srtla-send-rs`
bind-ordering race (that fix is real and orthogonal). It is also NOT a receiver
artifact: it reproduced identically against a never-exiting `srt-live-transmit
-autoreconnect` receiver.

**The budget is per-ROLE, not per-config.** Only `SrtlaFeed` sits behind the
registration handshake, so only it needs the longer wait; deriving the value from
`SrtRole` (rather than an endpoint guess or a `TransportConfig` field) makes it
impossible for the timeout and the transport actually in use to drift apart.

| Role | `SRTO_CONNTIMEO` | Rationale |
|------|------------------|-----------|
| `SrtRole::Direct` | 3000 ms | No registration step — the handshake is device ↔ ingest. libsrt re-sends the induction request every 250 ms, so this is ~12 attempts, and an unreachable ingest host must still fail fast for the operator. Pinned in our code rather than inherited, so a libsrt default change cannot move it. |
| `SrtRole::SrtlaFeed` | 6000 ms | Bounded at BOTH ends (below). |

**Why 6000 ms and not 10000 ms.** The floor is the measured 2.7 s plus ~3 s of
headroom — enough for one further ~1 s registration retry under loss AND a handshake
over a lossy high-RTT bond (~11× the margin the default allowed). The ceiling is
CeraUI's `start` JSON-RPC deadline: `apps/backend/src/modules/streaming/
cerastream-backend.ts` builds its client with no `requestTimeoutMs` override, so the
`@ceraui/cerastream` default of **10 000 ms** applies. A connect budget at or near
that deadline would make the CLIENT time out first on every failed connect, replacing
the real SRT reject reason with an opaque RPC timeout — strictly worse observability
than the bug being fixed. 6000 ms clears the floor and stays ~4 s inside the ceiling.

**Retirement cancels reconnect only.** The exclusive egress worker uses the same
per-address budget with a nonblocking SRT handshake. Retiring the session wakes
that wait and prevents installation of its candidate if cancellation wins. An
already-published sender can still flush the tail. Initial Start still uses
blocking connect on `tokio::task::spawn_blocking`.
See [session retirement](../notes/session-retirement.md#retiring-during-reconnect)
for the ownership and timeout limits.

**Supervision is independent.** Reconnect dials outside the engine lock. The
watchdog can keep notifying while the pipeline produces and the in-flight
attempt is within its fixed supervision deadline. Cancellation revokes that
progress immediately; handshake polls do not renew it. The supervision deadline
is distinct from the socket timeout; see [ADR-0005](../adr/ADR-0005-supervision.md).

**The pause between two dials is per role as well** (`SrtRole::reconnect_episode`): 30 s
at most to a direct receiver, 4 s at most into `srtla_send` while nobody answers. See
[ADR-0005](../adr/ADR-0005-supervision.md).

Regression lock: `connect_timeout_tests` in `srt_transport.rs` asserts both bounds on
the `SrtlaFeed` budget, that `Direct` still fails fast, and — via a real in-process
libsrt listener — reads `SRTO_CONNTIMEO` back off the live socket for each role.
Reverting the `set_flag` call makes that round-trip read 3000 ms and fail.

