# Skip-to-live: expose the existing session counter

## Decision

This is a diagnostics improvement, not a repair of ADR-0009's recovery cells.
PR #189's conclusion stands: none of the three reported numeric failures requires
a functional change. Its exact journal query remains valid for released engines.

`CatchUpRing` already increments `RingStats::skip_to_live` under the mutex that
commits an age discard. There is no new atomic, duplicate counter,
polling loop, recovery action, or log message. `Session::active_encode` projects
that existing snapshot onto `status.active_encode.skip_to_live`.

The benefit over counting journal lines is specific: a later heartbeat reports
the complete current-session total even if a client missed earlier heartbeats or
the journal rotated/suppressed events. An exact per-event timeline still requires
the journal. A session destroyed before the next observation cannot be recovered
from this metric; this is neither durable history nor a reliable event-delivery bus.

PR #185's encoder counters cannot substitute for it. They count MPP context restarts
and kernel-attributed errors. A healthy encoder can keep producing while egress
abandons expired content; a restart can happen with no egress discard at all.

## Contract

- **Unit:** one backlog that lost chunks to age, however many, and however many
  polls it took. The next one counts once the ring was drained in between.
  An empty ring, an already-sent backlog or an age at/below the limit is not a skip.
  The limit is the catch-up window, and while a backlog is released after a hold the
  shorter age at which a chunk can still arrive in time.
- **Excluded:** producer capacity evictions, disk-spool drops, reconnect attempts,
  and receiver losses. A skip can happen before the link recovers. Multiplying the
  count by the window is not lost media duration. (Engines that discarded the whole
  backlog could count several skips in one outage.)
- **Lifetime:** the ring/session. Reconnect does not reset it. Stop/start and a
  config change that replaces the session do. It is not process- or boot-cumulative.
- **Presence:** every session with this emitter, including software and passthrough,
  reports `Some(count)`. Legacy emitters and bare state-only events omit it. Absence
  is unknown, not zero. Zero is not an assertion of healthy or loss-free delivery.
- **Cadence:** each session-derived `active_encode` snapshot, including the existing
  two-second heartbeat. No requirement to observe every intermediate value.
- **Concurrency:** read through the existing ring mutex. Ring operations never
  acquire the engine mutex while holding it; no transport call runs under this lock.
  The counter and discard remain one transaction rather than two atomics that drift.
- **Compatibility:** optional serde/Zod field on schema `0.20.0`, bindings
  `2026.9.10` prepared by PR #185 and since published with that schema.
  Historical: registry version `2026.9.10` returned 404 during this work, when
  latest was `2026.9.9`. Consumers need `2026.9.10` or later to read the field;
  older bindings safely strip it. No publishing here.

To measure one outage, record a pre-cut and post-recovery count from the **same
session**, retaining lifecycle coverage. Missing either count means unknown, not
zero; a reconnect of the IPC client does not prove the engine session survived.
`status.seq` is not a session identifier. The existing `list-switch-targets`
`session_id` can corroborate identity across a client gap. A newly joined client
can read the current session total, but cannot assign that entire total to a cut
it did not observe. Status fields are observations, not receiver delivery receipts.

## Verification

The host tests drive the real `CatchUpRing`, session reporting and heartbeat,
plus serde/Zod boundaries. The end-to-end `cerastream::skip_to_live` test starts
the actual engine and an SRT receiver, checks an explicit zero over its Unix
control socket, removes the receiver until a positive count arrives, then restores
the receiver and requires media to resume without an engine restart. It shares
nextest's serial integration group with other real-engine tests, without retries.

The tests distinguish repeated successful discards from repeated polling, the
exact age boundary, capacity eviction from skipping, encoder-health absence from
transport telemetry, and a replacement session from a reconnect. Child processes
are owned by test guards so a failed assertion cannot strand them.

This does not establish a Rock throughput/latency bound, receiver playout quality,
or any previously unqualified ADR cell. Hardware evidence, if collected, must be
reported separately from the host proof.

### Execution receipt — 2026-09-19

Host gate: `cargo fmt --check`, workspace/all-target Clippy with `-D warnings`,
`cargo nextest run --all` (**1443 passed, 11 skipped**, default full-length soaks),
doctests, unwrap audit, and the committed-diff LOC gate/register check all passed.
Touched production Rust measures 107/141/359 pure LOC under the repository's gate;
there are no LOC warnings. Bun **1.4.0** lint/typecheck/**189 tests**/build passed.
Biome reports a pre-existing config-schema version informational notice.

Mutation controls: replacing the projection with `Some(0)` fails three engine
unit cases and the real SRT/IPC outage test, whose log still shows real discards.
Suppressing the ring increment fails the same three unit cases. Both mutations
were reverted. Rust and TS wire tests were also observed failing before the field
was introduced (stripped zero/positive counts and accepted invalid counts).

**Rock verification: not run.** After host testing, the canonical wrapper reported
idle and a short lock acquisition/release succeeded. No engine, configuration,
package, slot, stream, or firewall was changed. The available aarch64 cross image
(`sha256:5abfd7b12db7815384be6a5cf10d09995eff6418c376d5591c7cc85827d6c17a`)
failed the `--features webrtc` build because its sysroot lacks
`gstreamer-webrtc-1.0.pc`. A feature-reduced binary was not substituted for the
release-feature candidate. This is a build-environment blocker, not a board result;
real Rock C2 counter verification remains unclaimed. No restoration was necessary.

## Summary from the former README

Session status exposes `active_encode.skip_to_live`, the existing count of RAM
backlogs that lost media because it was too old to arrive in time. It remains
available after missed heartbeats without counting journal lines; it is not a
count of outages or lost frames. Missing means unknown, and session replacement
resets it. This is an additive diagnostics improvement, not an ADR-0009 recovery
fix. See [the counter contract](skip-to-live-observability.md).
