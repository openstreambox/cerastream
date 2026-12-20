# cerastream — streaming engine

Parent: [Workspace rules](https://github.com/CERALIVE/ceralive/blob/master/AGENTS.md)

<!-- workspace-hard-rules:begin -->
## Workspace hard rules (identical in every CeraLive AGENTS.md)
- Commits and PRs carry the human author only: no Co-authored-by, no AI attribution.
- Start from the updated canonical branch; rebase to update; never `reset --hard` or discard others' work.
- One focused PR per repo, opened against CERALIVE/<repo>; the root policy PR merges first.
- A repo is self-contained: no path above its root; consume @ceralive packages from the registry, never link:/file:.
- Never delete, skip or weaken a test; every behavior change ships with a test.
- A user-visible change updates docs.ceralive.tv in English and Spanish (es-419), and any ceralive.tv claim it touches, in the same release.
- AGENTS.md holds rules and routing only, within budget; contracts and history live in docs/agents/.
- Full canon: https://github.com/CERALIVE/ceralive/blob/master/AGENTS.md
<!-- workspace-hard-rules:end -->

## ROLE
The sole CeraLive streaming engine: typed capture graphs, encode, bonded egress,
control IPC, local preview and audio meter. Hardware receipts remain tuple-specific.
Any targeted Stop cuts into Start, Apply, layout; capture rebuilds: operator
Stop only. Limits: [the IPC schema](docs/adr/schema.md).
Persist applied live controls for Apply, rollback and camera recovery; never
persist echoed requests or temporary standby clamps.

## STRUCTURE
- `crates/` — engine, core, HAL, IPC, transport and shared types
- `crates/cerastream-ipc/tests/fixtures/ipc/` (generated IPC corpus)
- `ci/` — suite pins and cross-build tooling
- `packaging/` — device package contracts
- `scripts/` — ownership, LOC and template gates
- `tests/` — integration, boot and hardware drills
- `docs/` — ADRs, engineering notes and preserved contracts

## COMMANDS
Gates, the CI definition and soak settings: [commands](docs/agents/commands.md).

## WHERE TO LOOK
Read the relevant [subsystem contract](docs/agents/README.md) before changes.

| Code path or task | Contract |
|---|---|
| Journal severity, baseline comparison and forced cuts [EXISTS] | [Journal severity](docs/agents/journal-severity.md) |
| Build and platform prerequisites | [BUILD](docs/agents/build.md) |
| Hardware identity detection [EXISTS] | [Identity detection](docs/adding-a-platform.md#identity-detection-exists) |
| Static HAL [PARTIAL] | [Delegated layers](docs/adding-a-platform.md#staged-layer-model) |
| Codec parser, media type and wire ID [EXISTS] | `crates/cerastream-core/src/graph/codec.rs`; use `VideoCodec::info()` for mappings |
| Preview splice scaler [EXISTS] | `PreviewEncoderSpec.scaler` via `engine/preview_encode.rs` to `PreviewLegSpec.scaler` |
| Release packaging [EXISTS] | [Target-suite .deb](docs/agents/the-release-deb-is-built-in-the-target-suite.md) |
| Live bitrate limits | [Feedback](docs/notes/transport-bitrate-feedback.md) |
| LOC thresholds | [Gate and legacy ceilings](docs/agents/pure-loc-gate-legacy-debt-register-todo-6.md) |
| Golden fixture byte renders | [Builder freeze contracts](docs/agents/pure-loc-gate-legacy-debt-register-todo-6.md) |
| CI caches | [Contract](docs/agents/ci-cache-contract.md) |
| Soaks | [PR vs release](docs/agents/soak-gating-pr-fast-vs-release-full.md) |
| Subsystem inventory | [WHERE TO LOOK](docs/agents/where-to-look.md) |
| Stock V4L2 startup and camera inventory | [Camera discovery](docs/agents/video-discovery.md) |
| Private plugin view and preview admission | [Service runtime](docs/systemd-interplay.md), [preview bounds](docs/PREVIEW.md) |
| Wire capabilities and scoped Start/Cancel | [Capability contract](docs/agents/capability-contract.md), [IPC schema](docs/adr/schema.md) |
| Program audio, live controls, levels and synthetic fixture admission | [PROGRAM AUDIO](docs/agents/audio-switching-phase-1-5.md) |
| PipeWire capture clock policy and bounded hand-over | [Isolated audio harness](docs/notes/audio-clock-characterization.md) |
| ALSA drift characterization and qualification limits | [ALSA clock notes](docs/notes/alsa-drift.md) |
| Selected kernel card without a PipeWire node [PARTIAL: host tests only] | [Card re-enumeration](docs/adr/ADR-0010-pipewire-capture.md); `engine/audio/preflight/reprobe.rs` |
| HDMI EDID transactions | [HDMI-RX EDID contract](docs/agents/hdmi-rx-edid-profiles-are-a-transaction-2026-09-05.md) |
| UVC deliverable modes | [DELIVERABLE MODES (UVC cameras)](docs/agents/deliverable-modes-uvc-cameras.md) |
| Passthrough | [Same codec](docs/agents/same-codec-passthrough-todo-16.md) |
| Adaptive RTT / AIMD, growth only on a filled target | [Parity, own AIMD controller](crates/cerastream-bitrate/README.md) |
| SRT | [Connect timeout](docs/agents/srt-connect-timeout-per-role-srto-conntimeo.md) |
| Watchdog eligibility during bounded reconnect [EXISTS] | [ADR-0005: supervision](docs/adr/ADR-0005-supervision.md) |
| Keep Output, rate adaptation and Restore admission | [Failover rate policy](docs/notes/capture-leg-resilience.md#failover_rate_policy) |
| Stop during an SRT/SRTLA reconnect [EXISTS] | [Session retirement](docs/notes/session-retirement.md#retiring-during-reconnect) |
| Capture-leg degradation / recovery / live startup order | [Capture-leg bus errors](docs/agents/capture-leg-bus-errors-post-splice-degrade-2026-07-27.md) |
| Live switch-target mode metadata [EXISTS] | [Session switch targets](docs/notes/session-switch-targets.md) |
| RK3588 normalization [EXISTS] | [Island requirement](docs/agents/rk3588-capture-normalization-requires-the-island.md) |
| Composition graph [EXISTS] | [RK3588 session mode](docs/agents/rk3588-composition-is-a-distinct-session-mode.md) |
| Custom composition geometry at start and live [EXISTS; recorder only] | [Geometry contract](docs/notes/composition-geometry.md) |
| Composition primary loss | [Primary-loss fault boundary](docs/agents/a-composition-primary-loss-is-one-fault-not-one-per-leg-2026.md) |
| Live capture loss / standby | [Standby, suspensions and transitions](docs/agents/capture-loss-never-stops-the-picture-standby-suspensions-int.md) |
| UVC selectors | [UVC DEVICE SELECTION (`libuvch264src` index, 2026-07-27) [EXISTS]](docs/agents/uvc-device-selection-libuvch264src-index-2026-07-27.md) |
| Held capture devices | [libuvc presence contract](docs/agents/libuvc-held-devices-the-engine-s-own-open-is-not-an-unplug-2.md) |
| Preview errors / timeline | [Idle errors, WebRTC liveness, fMP4 [EXISTS]](docs/agents/idle-preview-post-probe-errors-framerate-aware-fmp4-fragment.md) |
| Preview geometry | [IDLE PREVIEW GEOMETRY (2026-07-31) [EXISTS]](docs/agents/idle-preview-geometry-2026-07-31.md) |
| Audio-meter stuck release | [A STUCK SIDECAR RELEASE IS QUARANTINED, NEVER ABANDONED (2026-09-21) [EXISTS]](docs/agents/a-stuck-sidecar-release-is-quarantined-never-abandoned-2026.md) |
| Cross-cutting safety and wire obligations | [ANTI-PATTERNS](docs/agents/anti-patterns.md) |
| Spool / backlog / live RAM sizing | [Paced release](docs/notes/egress-reconnect-recovery.md#after-the-hold-production-time-and-a-paced-release), [Ring sizing](docs/EGRESS.md#ram-catch-up-window), [EGRESS SPOOL RING (Tasks 29–32) [EXISTS]](docs/agents/egress-spool-ring-tasks-2932.md) |
| Documentation / canonical UVC naming | [DOCS DISCIPLINE (Rule A)](docs/agents/docs-discipline-rule-a.md) |

## HARD RULES
- Journal payload bytes stay unchanged; compare storage with an unprefixed baseline. Only forced whitespace cuts and native omission of whole whitespace-only records are storage exceptions; see the journal contract above.
- cerastream is the SOLE engine; ceracoder is retired, never a fallback.
- UVC H.264/H.265 capture uses libuvcsrc (aliases retained); never substitute v4l2src after failure.
- Preview-error reasons must render honest CeraUI bands; rejected-limit is a ladder event, never endless Connecting.
- Keep no-source-applied, source-unavailable, device-busy, pipeline-failed, passthrough-active and rejected-limit wire reasons.
- webrtcbin + libnice are image dependencies; the engine .deb is built with --features webrtc.
- Consumers import producer types and never shadow wire types; a CeraUI consumer of a new field merges only after the producer commit is on main.
- Keep IPC additive within its major; update Rust and schema.md together and regenerate fixtures, never hand-edit them; CeraUI mirrors the schemas in Zod.
- CeraUI owns its client in-repo (packages/cerastream); never reintroduce an npm bindings package.
- Bun: only the `ceraui-client-live` job uses Bun, at the exact version in the checked-out CeraUI `package.json` `packageManager` (CeraUI's own pin), because it installs and tests CeraUI's lockfile.
- No path above this checkout in tracked code, tests or docs; no sibling fixture symlinks.
- RK3588 uses our MPP/RGA island path; no software pixel or generic capture fallback.
- Live all-camera loss enters black standby with audio/egress alive; no bars, silent stop or supervisor restart to Idle.
- Keep lost cameras rejoinable; degrade through Session::degrade_capture_leg and retain degraded_inputs.
- Device IDs are persisted wire contracts; add aliases rather than rename. Resolve UVC selectors at every open.
- Set `alsasrc` devices through `graph::properties::set_alsa_device`. Keep [PCM references](docs/SOURCES.md) separate from PipeWire names. Preserve [spool privacy](docs/EGRESS.md) and [preview bounds](docs/PREVIEW.md).
- Missing capability/counter data means unknown, never zero or inferred support; hardware claims need real-board evidence.
- Preview WebRTC reuses the shared encode; host ICE only by default, no shipped STUN/TURN.
- Never open a stream graph before idle preview's bounded NULL acknowledgement; timeout is preview-encoder-busy.
- Quarantine unresolved GStreamer teardown; never abandon still-owned pipelines or race replacement ownership.
- Admit live camera-swap steps separately; same-node inventory DV reads get bounded grace before NULL and never claim capture.
- No engine await in IPC inbound select!; no engine mutex held across bounded GStreamer probes.
- Release from canonical main SHA only; immutable tags, target-suite containers, suite-coupled plugin pin and both ELF GLIBC gates.
- No GStreamer srtsink, production gst_parse_launch or IPC internal crate deps; keep typed graph and transport boundaries.
