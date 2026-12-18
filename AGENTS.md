# cerastream

**Capture loss never stops the picture [EXISTS — host-verified; board rows per todo 17, all OWED, no board access this execution].**
Losing the last real camera mid-stream is typed black standby, not a raw error, a
restart into Idle or a colour-bars promotion; recovery keeps probing on slow lanes
for the whole session; composition and passthrough survive their primary/only
source's loss through an internal suspend/resume; a backup camera opens at its
real mode and reports it. **A previously-shipped in-graph black composition
floor was reverted at todo 17** (its board-verification row, R-F, was OWED
with no board access at all in this execution, and the plan's own floor
decision rule requires removing an OWED-or-failed floor) — composition
primary-loss recovery relies SOLELY on the suspend/resume transition below; a
primary loss genuinely freezes composition output for up to
`COMPOSITION_SUSPEND_GRACE_MS` before the secondary-only rebuild completes.
The canonical write-up is the section "…STANDBY, SUSPENSIONS, INTERNAL
TRANSITIONS" below; the policy record is
[`capture-leg-resilience.md` §9 to §12](docs/notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture).
No board has run any of it.

**Capture-failover IPC contract [PARTIAL].** Schema `0.21.0` / prepared bindings
`2026.9.11` add optional `active_encode.capture`, per-target source dimensions/rate,
and optional `failover_rate_policy` on start/reload/change. The engine now implements
standby and adaptation and advertises both feature tokens; this is still not a
published npm artifact. Inside capture status, TS token strings
are open and malformed blocks fall back to absent without losing the event; input
policy is closed. `INTERNAL_TRANSITION_WORST_CASE_BOUND_MS = 65_000` mirrors TS.
See [`schema.md` 0.21.0](docs/adr/schema.md#0210--capture-standby-suspension-and-backup-source-modes).
Publish bindings before CeraUI consumes new fields; never shadow wire types.

**Program-session retirement is retained [EXISTS].** A `change-config` teardown
deadline is not a capture-release receipt. `engine/retirement.rs` owns one retained
task in `Inner` before removing the live session from admission. The existing
supervision loop reaps it nonblockingly; start stays `AlreadyStreaming`, preview
activation stays `device-busy`, EDID stays capture-active, and audio-backend reload
remains next-session-only while retirement is outstanding. The worker includes
egress completion, Session field destruction and preview/meter handback. A failed
or panicked unwind remains fenced; watchdog pings are withheld until successful
release is reaped. The 5,000 ms teardown deadline, `rollback_failed` /
`teardown_timeout` vocabulary and wire Idle outcome are unchanged. Ordinary stop's
bounded-egress trade-off is unchanged. Host evidence and limits:
[`session-retirement.md`](docs/notes/session-retirement.md).

**Skip-to-live reporting:** `status.active_encode.skip_to_live` projects the
EXISTING `RingStats` counter: RAM backlogs that lost chunks to age in this session,
once each, not capacity drops or outages. Only the late chunks go. It is present for software/passthrough too;
absent is unknown, zero is not loss-free delivery. Reconnect preserves it; replacing
the session resets it. No ring policy or journal event changed. Contract and tests:
[`skip-to-live-observability.md`](docs/notes/skip-to-live-observability.md).

**After a hold:** the worker releases the backlog in steps the socket can drain
(`Release` in `engine/egress_signals.rs`) and stamps each chunk with its production time.
Late chunks leave before the first send. The age limit and the release use the latency the
socket connected with, not the requested one. Design and limits:
[`egress-reconnect-recovery.md`](docs/notes/egress-reconnect-recovery.md#after-the-hold-production-time-and-a-paced-release).

Raw capture classification is identity-based: only `0fd9:0066` plus the
corroborating Cam Link card name yields `camlink`. Other raw video is `raw_video`
(present, not streamable); capless video is `unknown`, except identified HDMI-RX.
Schema 0.19.0 / prepared bindings 2026.9.9 require coordinated consumer rollout:
[classification decision and evidence](docs/notes/uvc-raw-classification.md).

Parent: [`../AGENTS.md`](../AGENTS.md)

**ADR-0009 drill interpretation:** `engine/egress.rs` already logs every successful
age-based skip-to-live; a missing IPC counter is not a missing instrument. Count
the exact event within one boot/PID/cell, never infer zero from positive ring
credit. The 78 ms clean floor is a historical HDMI/H.264 observation and the
81.063 s spool watchdog offset is relative to one cut's ping phase. See
[`transport-drill-20260919.md`](docs/notes/transport-drill-20260919.md) and
ADR-0009 §8.1.7 before retuning behavior to match either number.

## ROLE IN THE GROUP

The sole streaming engine (Rust); it replaced the C `ceracoder`, fully retired 2026-06-11. Captures → encodes → ships
MPEG-TS over a bonded SRT path. Runs as `cerastream.service`; driven by CeraUI over a
JSON-RPC/UDS control plane. **Private repo** (`CERALIVE/cerastream`), canonical branch
`main`.

**Depends on (at maturity):** GStreamer 1.0 (`gstreamer-rs`), checksum-pinned
`libsrt1.5-ceralive` (`pkg-config srt`, SONAME `libsrt.so.1.5`, hand-rolled `bindgen`
FFI — ADR-0001),
`fallbackswitch` (gst-plugins-rs).
**Consumed by:** CeraUI backend via the npm package `@ceralive/cerastream` — **NOT** a
sibling `link:` (deliberate break from the ceracoder/srtla pattern; ARCHITECTURE §7).

> **Status:** first boot (Task 29). All six crates are filled in and wired: the
> `cerastream` bin now implements `cerastream-ipc::EngineControl` (`src/engine.rs`),
> composing the live program graph — `videotestsrc` legs → `fallbackswitch` →
> HAL-selected encoder → `mpegtsmux` → `appsink` → `dyn Transport` (libsrt FFI) — with
> the 20 ms bitrate loop and the JSON-RPC control plane. The end-to-end lifecycle test
> (`tests/e2e_stream.rs`) streams real SRT into `srt-live-transmit` for 60 s with a live
> bitrate change and an A→B input switch, then exits clean with an ffprobe-clean file; a
> companion crash-restart test (`tests/crash_restart.rs`) proves a `kill -9` stale socket
> is cleared on restart. Generic (x264enc) profile is the validated path; hardware
> encoders + real capture sources plug
> in behind the same HAL / `SwitchEngine` / `fallbackswitch` seams.

## STRUCTURE

```
cerastream/
├── Cargo.toml                       # workspace (CalVer in [workspace.package])
├── crates/
│   ├── cerastream-core/             # GStreamer graph + fallbackswitch + appsink
│   │   ├── src/sources/             # source-leg builders + GstDeviceMonitor hotplug registry
│   │   └── src/liveness.rs          # frame-production liveness (zombie-encode detector)
│   ├── cerastream-hal/              # match-only encoder select
│   ├── cerastream-transport/        # Transport trait + libsrt FFI + RTMP(S) egress (ADR-0001)
│   ├── cerastream-bitrate/          # 20 ms control loop (adaptive/AIMD/fixed)
│   ├── cerastream-ipc/              # JSON-RPC/NDJSON control plane (ADR-0002)
│   └── cerastream/                  # bin: wires crates → cerastream.service
│       ├── src/engine.rs            # EngineControl impl — the ≤800-LOC coordinator/facade (delegates to engine/*)
│       ├── src/engine/             # engine concern modules (one cohesive concern each; Todos 7-9 split)
│       │   ├── state.rs · types.rs          # passthrough FSM + reconnect/discontinuity pure types (Todo 7)
│       │   ├── preview.rs                    # Engine preview facade methods (WebRTC remote sessions)
│       │   ├── preview_leg.rs                # SharedPreviewLeg session/idle director (device handoff)
│       │   ├── preview_publish.rs            # appsink publishers + idle-preview pipeline builder
│       │   ├── preview_leg/capture_geometry.rs  # the configured capture geometry the idle preview follows (persisted)
│       │   ├── session.rs                    # session resolution + passthrough-build + build dispatch
│       │   ├── build.rs                      # transcode session graph assembly + program-audio branch
│       │   ├── lifecycle.rs                  # start/stop bodies + per-session control-thread spawn
│       │   ├── transport.rs                  # transport-config + reconnect arming
│       │   ├── audio.rs · network.rs         # program/silence audio + rtmp/srt ingest legs
│       │   ├── capture.rs · devices.rs       # capture-leg splicing + device→InputKind wiring
│       │   ├── capture_rebind.rs             # hotplug leg reconcile tick (+ bus_error/: post-splice degrade)
│       │   ├── composition.rs                 # RK3588 two-leg plan, READY gate, live layout/secondary control
│       │   ├── encode.rs · pipeline.rs       # encode-tail + bitrate/bus loops + leg/switch wiring
│       │   ├── hardware.rs · probe.rs        # platform/codec resolve + GOP/codec probes
│       │   ├── buffering.rs                  # spool build + drain/buffering/liveness ticks
│       │   ├── catchup.rs                    # ADR-0009 bounded RAM catch-up ring
│       │   ├── egress.rs                      # ADR-0009 exclusive egress worker + bounded shutdown
│       │   └── egress_signals.rs              # SNDDATA detector, resume point, edge log
│       ├── src/run.rs              # `run --config`: control plane + engine + shutdown ordering
│       └── src/{notify,watchdog,supervise}.rs  # sd_notify + watchdog gating + simulated run loop
├── packaging/                       # Debian .deb recipe (Task 37)
│   ├── systemd/cerastream.service   # Type=notify unit (WatchdogSec=90, KillMode=process)
│   ├── postinst                     # fpm after-install: ceracoder.conf → cerastream.toml migration
│   ├── tests/killmode-helper-survival/  # hardware-free systemd probe for the KillMode contract
│   └── README.md                    # recipe doc (payload, Depends, migration contract)
├── bindings/typescript/            # @ceralive/cerastream (Bun + Zod, npm-published)
├── docs/                            # ARCHITECTURE, CRATES, adr/, boot-parity, notes/
└── tests/
    ├── boot-parity.sh              # cutover gate: 6 systemd-driven checks (Task 36; generic PASS recorded)
    └── fixtures/pipelines/         # 126 READ-ONLY pipeline copies (ceracoder@67c80fe)
```

## BUILD

**Idle-preview cleanup owns its worker (C3).** `IdlePreviewPipeline` retains one
NULL worker and its completion receiver across timeout retries. The worker drops
its pipeline clone before acknowledgement and a completed stop joins it; an
explicit stop followed by Drop does not spawn a second worker. Replaying a stopped
pipeline re-arms cleanup, while an in-flight release refuses PLAYING. A timeout is
not a release acknowledgement: Drop still cannot cancel a native driver call and
may detach that one worker until it returns during final owner shutdown. During
normal operation the director retains one unresolved pipeline, blocks all idle
rebuilds and stream handoffs, and reaps it through `preview_idle_vanish_tick`.
Failed PLAYING builds return their graph for the same owned cleanup. Zero-budget
polling never waits on the cleanup mutex, native MSE stop or an unexited worker.
No permanently-wedged-driver or board RSS closure is claimed. Host ownership and real-WS proofs, mutation
controls, and scope limits: [`idle-preview-cleanup.md`](docs/notes/idle-preview-cleanup.md).

**WebRTC callback ownership (C2).** `preview/webrtc/ice.rs::WebrtcConsumer`
retains all three signal-handler IDs and its current offer promise. `detach(self)`
uses the same `Drop` cleanup as implicit drop: disconnect handlers, interrupt/drop
the promise, then pipeline NULL. Promise callbacks use weak bin refs; a new offer
interrupts its predecessor outside the mutex. Keep the IDs and cancellation owner:
NULL alone does not release callback captures while another bin owner survives.
Host regressions in `webrtc_live` cover connected/unanswered cycles and a retained
pending promise; `webrtc_ws_lifecycle` traces actual server-created bins and requires
received RTP on the connected arm. It is explicitly selected in CI. No board or
RSS-row closure is implied; unbounded appsrc buffering is a separate follow-up.
Evidence: [`WebRTC lifecycle`](docs/notes/webrtc-remote-preview.md#session-callback-ownership-2026-09-18).

**Transport-driven bitrate is already wired [EXISTS].** For transcode sessions,
`engine/lifecycle.rs::spawn_threads` starts `engine/pipeline.rs::bitrate_loop`:
the 20 ms thread reads its local `Transport::stats()`, maps `TransportStats` to
`LinkStats`, calls `BalancerRunner::step`, and writes the HAL-resolved encoder
property. Egress's separate detector poll is NOT the only stats consumer. Do not
add a second controller or an srtla telemetry consumer to connect this path.
`LiveBitrateBounds` remains the single atomic floor/ceiling pair. ACK-only totals
are not exposed by `TransportStats`; its peer-feedback field combines ACKs and
NAKs. `LinkStats.ack_total` stays explicitly unused/zero, not that aggregate.
Host seam tests cover pressure, upward recovery and live bounds against the real
x264 encoder property. They do not establish hardware throughput or SRTLA tuning:
see [`docs/notes/transport-bitrate-feedback.md`](docs/notes/transport-bitrate-feedback.md).

```bash
cargo build
cargo nextest run --all          # PRIMARY runner — unit tests + fixture integrity guard
cargo test --all                 # FALLBACK runner (also runs doctests; nextest does not)
cargo clippy -- -D warnings
cargo fmt --check
scripts/check_unwrap_audit.sh  # no production `.unwrap()`; cfg(test)-aware
cd bindings/typescript && bun install && bun run lint && bun run typecheck && bun test && bun run build
```

The npm-published TypeScript bindings pin Bun **1.4.0** in `packageManager`; use that
runtime locally and in CI. `@types/bun` deliberately follows the newest published
typings release rather than the runtime pin because its release cadence can lag Bun.

**Test runner: cargo-nextest (Task 24).** `cargo nextest run --all` is the primary
test runner; it executes each test in its own process and schedules all test
binaries in parallel, cutting the local suite ~73s → ~27s (PR-fast mode, measured
before/after in the local run ledger).
Config lives in [`.config/nextest.toml`](.config/nextest.toml): the timing-sensitive
engine-lifecycle soaks (`e2e_stream`, `store_and_forward`, `crash_restart`,
`concurrent_start`, `notify_integration`) are pinned to a single-threaded
`serial-integration` test-group and retried under CI load. The real-host-audio
binaries (`restart_completeness`, which starts the real engine monitor, and
`meter_sidecar_live`, which opens a capture PCM directly) share that group because
ALSA provider probes omit a PCM while another process owns it; these binaries keep
the profile default of zero retries. Everything else runs parallel. The run set is
identical to `cargo test --all` (1081 tests, 1078 run / 3 ignored). `cargo test --all`
is kept as the documented fallback runner — install
nextest with `cargo install cargo-nextest --locked` (or `cargo binstall
cargo-nextest`). nextest does **not** run doctests, so `cargo test --doc --all`
remains the doctest path (CI runs it as a separate step; cerastream currently has
none).

The WebRTC remote-preview tier (Task 30 + Todo 15/ADR-0006) is behind the non-default
`webrtc` feature, which adds the live `webrtcbin` media path (gst-plugins-bad + libnice
+ dtls/srtp). The signaling FSM, session cap, and ICE-failure path are pure and run
under the default features; the `webrtcbin`↔FSM↔WS driver (`preview/webrtc/ws.rs`) and
the real offer/answer + host-only ICE tests are feature-gated. The feature ships **on**
in the release `.deb` (`--features webrtc`, ADR-0006 §7); the default dev/CI gate stays
hermetic (no `gstreamer-webrtc`/`-sdp` dev libs required). Build/lint/test with it on:

```bash
cargo build  -p cerastream-core --features webrtc
cargo clippy -p cerastream-core --features webrtc --all-targets -- -D warnings
cargo nextest run -p cerastream-core --features webrtc   # webrtc_live/preview_ws SKIP if webrtcbin absent
```

Signaling rides the **preview WebSocket** (`preview/webrtc/ws.rs`) with the
`webrtc-offer/answer/ice/connected/failed` frames + `preview-error:rejected-limit`
(ADR-0006 §2); the JSON-RPC `preview-session` `Signal`/`Webrtc` scaffolding is retained
frozen but superseded. **ICE is host-candidate-only — NO STUN, NO TURN** (ADR-0006 §5):
`StunConfig::default()` and `PreviewConfig::default().stun_server` are both `None`; an
explicit STUN URI stays possible via config but is never a default and never shipped on.

The native RIST simple-profile egress (librist FFI) is behind the non-default `rist`
feature on `cerastream-transport` (forwarded by the `cerastream` bin's `rist`
feature). The default gate never links librist; build/lint/test the RIST path with
the feature on (requires `librist-dev`, SONAME `librist.so.4`):

```bash
cargo build  -p cerastream            --features rist          # links librist into the bin
cargo clippy -p cerastream-transport  --features rist --all-targets -- -D warnings
cargo test   -p cerastream-transport  --features rist          # sender↔receiver loopback round-trip
```

## PURE-LOC GATE + LEGACY DEBT REGISTER (Todo 6)

A per-file **pure-LOC** gate keeps the engine/builder split (Todos 7-11) honest.
The counter (`scripts/check_loc.py`, stdlib-only Python) reports two numbers per
Rust file:

- **physical** LOC (`wc -l`) and **pure** LOC — production lines only: physical
  minus every line inside a `#[cfg(test)]` block, minus whole files under a
  `tests/` directory, minus generated files. `#[cfg_attr(test, …)]` and
  `#[cfg(not(test))]` are production (never excluded); `#[cfg(test)]`-lookalike
  text in comments / raw strings / char literals is never misclassified.

```bash
python3 scripts/check_loc.py count --all           # physical+pure per file (repo scan)
python3 scripts/check_loc.py gate --base origin/main       # PR gate (CI)
python3 scripts/check_loc.py check-register --base origin/main   # monotonicity only
python3 -m unittest discover -s scripts/tests      # counter fixture tests
```

Gate (PURE LOC): **WARN > 750, FAIL > 1000** — a file at exactly 1000 PASSES. The
FAIL gate is enforced **only for files the PR touches** (`git diff --name-only
origin/main...`), so a legacy violator a PR does not touch never fails it.

**The bounds were 300/400 until 2026-08-22.** That was well under what idiomatic
Rust actually looks like — a module holding one cohesive concern routinely runs
past 400 lines once its doc comments and error paths are counted — and it had
started to cost more than it bought: it forced splits whose only justification was
the counter, and it kept nine ordinary files parked in the debt register. 750/1000
puts the warn line where a file genuinely starts to want a second look and the fail
line where it has stopped being one unit of anything. The gate's MECHANISM is
unchanged; only the two constants moved.

[`legacy-loc-debt.txt`](legacy-loc-debt.txt) registers the current violators
(every file with pure LOC > 1000 — measured, cross-checked repo-wide), each with
`ceiling=<measured pure LOC at registration>`. A registered file may **shrink but
never grow** past its ceiling (no-regrowth). Ceilings are **monotonic**: a ceiling
may be lowered when a file shrinks, but `check-register` **rejects any raise**
versus git history. A file **leaves** the register once its pure LOC is ≤ 1000 (the
default gate then governs it). The [`loc-gate` CI job](.github/workflows/ci.yml)
runs the fixture tests, the monotonicity check, and the touched-files gate.

**The register is currently EMPTY**, by that rule rather than by forgiveness: its
nine rows topped out at `engine.rs` (711 pure), so the raise put every one of them
under the default gate. Each is now held to the default 1000 ceiling — STRICTER
than the bespoke per-file ceiling it used to carry — and still WARNs above 750. The
first file to genuinely exceed 1000 earns a row exactly as before.

The engine/builder splits those bounds originally drove (Todos 7-11) all stand:
`engine.rs` remains the coordinator/facade that dispatches to the `engine/*` concern
modules, and `engine/preview.rs` / `engine/session.rs` remain split into
`preview` + `preview_leg` + `preview_publish` and `session` + `build` + `lifecycle`.
Those cuts follow real seams and are worth keeping on their own merits — a threshold
that would now permit the un-split file is not a reason to undo one.

The `cerastream-core` graph builder split the same way (Todos 10-11, behavior-frozen):
`graph/builder.rs` keeps the DSL (`Ctx`/`Seq`) + assembly (`build`/`build_capture_leg`/
`build_passthrough`), while the per-platform pipeline templates moved behind the platform
enum into `graph/templates/{generic,jetson,n100,rk3588}.rs` (+ `templates/mod.rs` shared
vocabulary and `templates/encoders.rs` codec-encoder factories). The formerly-hardcoded
device nodes and ALSA card strings now resolve through the pure `graph/device_selection.rs`
probe seam (override > probe-identity > typed refusal for island capture;
legacy platforms retain their defaults), and `graph/render.rs`
(`render_launch_string`) is the single production renderer the `dump-pipeline` diagnostic
and the fixture matrix both go through. All template + selection modules sit well inside
the default gate (unregistered); the 64-cell `tests/fixtures/pipeline-matrix/` corpus is
the byte-freeze tripwire. Builder unit tests live in `graph/builder/tests.rs`.
[`docs/PIPELINES.md`](docs/PIPELINES.md) is generated from real builder graphs,
with one-line shapes plus the lossless renderer output; `pipelines_doc` fails on
byte drift. Phase-7 retirement decisions and scope are in
[`docs/media-island/ledger/phase7.md`](docs/media-island/ledger/phase7.md).

There is intentionally **no `clippy::file_length` lint** (it does not exist) — the
script IS the per-file gate. Two complementary complexity lints are enabled in the
workspace lint table (`Cargo.toml [workspace.lints.clippy]`, thresholds in
[`clippy.toml`](clippy.toml)): `too_many_lines` (300) and `cognitive_complexity`
(30), set just above today's worst case and ratcheted down by the refactor todos.

The workspace also enables one bounded six-lint pedantic/nursery subset:
`suspicious_operation_groupings`, `unchecked_time_subtraction`,
`significant_drop_in_scrutinee`, `redundant_clone`, `needless_collect`, and
`nonminimal_bool`. The complete warn-only discovery inventory, accepted/rejected
rationale, panic-shortcut audit, and dead-code/dependency results are recorded in
[`docs/notes/static-quality-audit.md`](docs/notes/static-quality-audit.md). Do not
turn on the whole `pedantic` or `nursery` group as a follow-on cleanup; widen the
set only through a separately bounded review. `scripts/check_unwrap_audit.sh` is
the production `.unwrap()` gate and reuses `check_loc.py`'s cfg-aware Rust lexer.

## CI CACHE CONTRACT

`tests/ci/workflow-cache-contract.sh` is run by the Rust CI gate and must pass before
the workflow is accepted. Every job that installs Bun caches `~/.bun/install/cache`
with a key containing the runner OS and `bindings/typescript/bun.lock`. Rust build jobs
cache `~/.cargo/registry`, `~/.cargo/git`, and `target/` with a Cargo.lock-derived key.
The release matrix additionally includes the **target suite**, architecture, the active
Rust compiler fingerprint, the CeraLive SRT pin/installer inputs, and the gst-plugins-rs
tag plus immutable commit. It caches only Cargo's compressed registry archives/git databases and
reusable release dependency subdirectories. The complete Cargo-plus-target archive is
capped at 1 GB per lane. Release runs are repository-serialized and enforce a 7 GB
least-recently-used inventory ceiling before and after the two-lane matrix, reserving at
most 2 GB of incoming archives below the 10 GB repository quota. The gst-plugins-rs
checkout is reused only after the authoritative upstream tag is fetched, checkout HEAD
equals the pinned commit, and tracked, untracked, and ignored worktree state is empty;
otherwise it is replaced from the verified fetch. The aarch64 Docker build uses
BuildKit's GHA layer cache with `mode=max`.

The release cache-deletion path is `workflow_dispatch`-only. Its top-level permission is
exactly `contents: read`; only `cache-maintenance` and `cache-finalize` may hold
job-scoped `actions: write`. The workflow contract and mutation suite reject trigger or
permission broadening, including any `pull_request` release trigger.

See [`docs/notes/ci-cache-contract.md`](docs/notes/ci-cache-contract.md) for the
workflow inventory and verification commands.

## THE RELEASE `.deb` IS BUILT IN THE TARGET SUITE [EXISTS]

`ci/cross/target-suite.env` is the ONE place the device target is spelled:
`TARGET_SUITE`, `GLIBC_FLOOR`, `GST_RUNTIME_MINOR`, and the suite-coupled
`GST_PLUGINS_RS_REV`/`GST_PLUGINS_RS_COMMIT`. A suite change edits that file and
nothing else. Read it from shell through `ci/cross/target-suite-lib.sh` —
`target_suite_declared` for an audit read (taken under `env -i`, so an exported
override cannot mask drift) and `target_suite_default` where an already-set
environment variable should win.

**Why the release build moved into a container.** The aarch64 cross-build has always
linked against the declared device suite because header/runtime ABI drift is real.
That argument was never specific to cross-compiling — it applies to any host whose
userland differs from the device's — and the **native** release lanes were the one
place that ignored it. A runner-linked engine imported symbols the then-current
device could not resolve. `publish-release.yml`'s `build` matrix now runs inside
`debian:${TARGET_SUITE}-slim`.

Four consequences worth knowing before editing that workflow:

- **The suite arrives as a JOB OUTPUT, not `$GITHUB_ENV`.** GitHub selects a job's
  `container:` before the first step runs, so a same-job export is structurally too
  late. The `resolve-suite` prepare job reads the env file and publishes `suite`,
  `glibc_floor`, `gst_runtime_minor`, `gst_plugins_rs_rev`, `gst_plugins_rs_commit`.
- **The RUNNER is unchanged** (`ubuntu-latest` / `ubuntu-24.04-arm`). Each lane still
  builds on its native architecture; only the userland the compiler links against
  moves. Do not "simplify" this into a QEMU cross-build.
- **Containerized root: no `sudo`,** the slim image has none. It also has no `git`
  (so base tooling installs BEFORE `actions/checkout`, which otherwise degrades to a
  history-less REST tarball and strips the SHA `build.rs` stamps), no `rustup`, and
  no `libssl-dev` (which `cargo install cargo-c` needs and the runner image happened
  to preinstall). `$HOME` is the container's `/github/home`, so the `~/.cargo` cache
  paths are unchanged.
- **`cross-aarch64` is still the cross-compile check,** not the release path.

**Two fail-closed gates back it up.** `ci/check-glibc-floor.sh` runs over
`/usr/bin/cerastream` AND the bundled `libgstfallbackswitch.so` — both, because a
plugin is `dlopen`'d by the device's GStreamer and an over-ceiling import there
produces no package-manager warning at all — and the `.deb` declares
`libc6 (>= ${GLIBC_FLOOR})`, which fpm emits nothing of its own for. Building in the
suite container should make the gate unreachable; it exists so a regression is a red
build rather than a dead board, and so a broken install is a *refused* install
instead of a crash-loop.

**Validation mode.** A `workflow_dispatch` run with `publish: false` performs version
calculation, the containerized build, the GLIBC gate, packaging and a clean-container
install smoke, then stops: no tag, no GitHub release, no apt reindex. The build job
uploads the `.deb` as a workflow **artifact**, and a separate native-architecture job
installs it in a fresh container for the declared target suite: the SRT runtime comes from its
checksum-pinned release asset, while the UVC source package is the only unavailable
first-party dependency intentionally ignored for the load-only checks. An artifact
upload is not a publication, so pre-release validation cannot release by accident.

**Release-source integrity.** `release-source` rejects every dispatch ref except
`refs/heads/main`, requires the event SHA to equal the clean checkout and remain
reachable from fetched `origin/main`, then publishes that one SHA to every build lane.
`CERASTREAM_RELEASE_SHA` makes `build.rs` fail rather than emit `+unknown` when git
cannot resolve that exact commit, and `ci/check-release-integrity.sh version` requires
the binary's CalVer + short SHA to match before packaging. Publication first requires
GitHub immutable releases plus the active, no-bypass `Immutable release tags` ruleset
covering `refs/tags/v*`. The create-reference API atomically claims the tag at the
built SHA and fails if it already exists. Existing releases are refused BEFORE that
claim and again immediately before `gh release create --verify-tag --draft`, so no
concurrent release is reused or overwritten. Every draft asset is downloaded and
byte-compared with its local source before publication. Tag + release state are checked
while draft and again after publication, immediately before APT dispatch.
Container lanes also persist `safe.directory` for exactly `GITHUB_WORKSPACE` after
`actions/checkout` restores its temporary `HOME`, then prove `HEAD` still equals the
validated SHA before invoking Cargo; otherwise `build.rs` cannot inspect the mounted
checkout even though checkout itself succeeded.
Historical `v2026.8.6` is deliberately not moved: its tag and artifacts came from
different commits, so `2026.8.7` is the first release eligible under this guard.
Incident, failure cleanup, and verification record:
[`docs/notes/release-integrity.md`](docs/notes/release-integrity.md).

Gates: `python3 tests/ci/release-container-contract.py --self-test` (parses the YAML —
`container:` attached to the build job, image resolved from the output rather than a
suite literal, both arms on their native runners, the gate naming both ELFs, the libc6
floor in the fpm call, `sign-and-publish` gated on the input; twelve mutations must all
be rejected) and `bash ci/check-gst-rev.sh` (the plugin tag's minor must equal
`GST_RUNTIME_MINOR`, and no workflow or `ci/` script may re-spell the pin).

## SOAK GATING (PR-fast vs release-full)

The two long lifecycle soaks — `tests/e2e_stream.rs` (a real-SRT stream, **60 s** by
default) and `tests/store_and_forward.rs` (deliberate pre-/post-roll settle windows
around the outage) — read one shared knob, `CERASTREAM_E2E_SECS`, via
`tests/common/mod.rs` (`soak_secs` / `soak_settle`):

- **PR CI** (`ci.yml`, on `pull_request`): the `test` step sets `CERASTREAM_E2E_SECS=5`,
  so the e2e soak runs 5 s and the store-and-forward settle windows scale to a 500 ms
  floor. PR-CI soak wall-clock drops ~76 s → ~17 s.
- **Release-full** (push to main / a default local run): the knob is unset (the CI
  expression yields `""`, which the tests parse as absent), so the soaks run their full
  60 s / 2 s+3 s duration. The `publish-release.yml` `.deb` job runs `cargo build` only,
  not the soaks.

The knob shortens **only deliberate soak sleeps**. Every assertion still runs in both
modes, and the `wait_until` budgets (12 s / 30 s / 45 s) are safety ceilings that return
early — they are NOT soaks and are never gated. Coverage is identical in both modes
(Rule E). Never replace the default with a permanently short value.

## WHERE TO LOOK

| Task | Location |
|------|----------|
| Programmatic pipeline graph builder | `crates/cerastream-core/src/graph/` (`builder` → `GraphSpec` → `realize`) |
| Same-codec passthrough graph (no decode/re-encode) | `crates/cerastream-core/src/graph/builder.rs::build_passthrough`; golden fixtures `tests/fixtures/passthrough/` + `crates/cerastream-core/tests/passthrough_fixtures.rs` |
| Passthrough session mode + eligibility (layers A/B/C) | `crates/cerastream/src/engine.rs` (`SessionMode`, `libuvc_matched_kind`, `static_passthrough_eligibility`, `decide_passthrough`, `probe_gop`, `build_passthrough_session`); see "SAME-CODEC PASSTHROUGH" below |
| Capture-source builders + hotplug device registry | `crates/cerastream-core/src/sources/` (`spec` builders · `registry` · `monitor` · `alsa_hotplug`) |
| RK3588 PiP/PbP composition session | `crates/cerastream/src/engine/composition.rs` + `engine/build.rs`; wire `StartParams.composition` / `ChangeConfigParams.composition` in `cerastream-ipc`; `rgacompositor` properties/pads are consumed through `CaptureLegTarget::Compositor`; tests `engine/tests/composition.rs`. |
| Per-device capture MODE contract + mode-aware start (Todo 18) | `crates/cerastream/src/engine/devices.rs::modes_for` (projects the per-`media_type` split ALREADY present in `caps_entries` instead of collapsing it) → `CaptureDevice.modes[]`; selection in `crates/cerastream/src/engine/capture/resolve.rs` (`requested_capture_mode` maps the wire kind, `resolve_input_kind_in_mode` applies it AHEAD of precedence, `mode_input_kind` realizes one family). Wire types in `crates/cerastream-ipc/src/capture_device.rs`. WHY it exists: a dual-format camera (the board's Osmo carries H.264 AND MJPEG on ONE `/dev/video1`, chosen by `VIDIOC_S_FMT` pixelformat) is classified by the scalar `kind` as its highest-precedence family only, so its MJPEG ladder was unreachable. Each mode carries its OWN caps ladder — H.264 offers 4K@60/50/48 and MJPEG does not, so a merged ladder would advertise a mode the device cannot deliver. `modes[0]` is ALWAYS the `kind` family (backcompat invariant); a zero-format node (`/dev/video2`, metadata) contributes NO mode. `input_mode` is FAIL-CLOSED: an unadvertised family, or a kind naming no selectable family, is `cerastream.params.invalid`, never a silent fallback. The mode applies to the SELECTED device only (`CaptureLegBuild::mode_for`) and is carried on `CaptureRebindCtx` so a replug does not silently demote it. Schema `0.11.0`. Tests: `engine/tests/capture_source.rs` + `engine/tests/device_projection_snapshots.rs` (additivity proven against the committed `tests/fixtures/device-projection-0.10.0/` golden) |
| Live capture-MODE switch arbitration (release → barrier → open) | `crates/cerastream/src/engine/config_change/mode_switch.rs` (the policy: `plan_mode_switch`, `family_holds_node`, `usb_identity_of`) + `crates/cerastream-core/src/sources/mode_barrier.rs` (the bounded barrier: `await_v4l2_node`, `classify_barrier`); driven from `engine/config_change.rs::pending_mode_barrier`, resolved BEFORE the teardown (after it the device is unidentifiable). ONLY the libuvc-held → v4l2 direction needs it: `libuvch264src` detaches `uvcvideo`, so while a `uvc_h264`/`uvc_h265` leg is up the node an `mjpeg` leg opens DOES NOT EXIST — board-verified, the naive open answers `Cannot identify device '/dev/video1'`. Release alone is insufficient: the kernel re-probes ASYNCHRONOUSLY and may republish under a different `videoN` minor, so the barrier matches vendor/product/serial (NEVER the path or bus address) and returns the FRESH node. Bound `DEFAULT_MODE_BARRIER_BOUND` = 5 000 ms (measured on the board: 4–5 ms). Expiry rolls back honestly via the existing known-good path with `mode_barrier_timeout` / `mode_barrier_identity_changed`. The reverse direction (v4l2 → libuvc) is Direct — libuvc claims through `usbfs` and never waits on a node |
| Which UVC camera `libuvch264src` actually opens (it is NOT `device_path`) | `crates/cerastream-core/src/sources/uvc_selector.rs::resolve_uvc_selector` (open-time `serial:` → `bus:` → `vid:pid`, over `naming.rs::uvc_device_selector` as the last tier) → `InputKind::UvcH264/UvcH265 { index }` → `SourceSpec::build`'s `index` prop; threaded by `crates/cerastream/src/engine/capture.rs`. See "UVC DEVICE SELECTION" below |
| Why a UVC camera does NOT go `Lost` while the engine streams from it | `crates/cerastream/src/engine/held_devices.rs` (`releases_v4l2_node` · `held_for` · `merge_held` · `Session::held_devices`); consumed by `engine/capture_rebind.rs::capture_rebind_tick` and `engine.rs::list_devices`. See "LIBUVC-HELD DEVICES" below |
| The `[audio] backend` config key itself (the one switch every row below reads) | `crates/cerastream-core/src/config/audio.rs` (`AudioConfig { backend: AudioBackend }`, `#[serde(rename_all = "lowercase")]` ⇒ `alsa` \| `pipewire`, absent ⇒ `Pipewire` via `#[default]` since the trixie release; `AudioConfig::is_default` keeps the section OFF the serialized output so a config that never spelled the key stays byte-stable — the flip changed which backend that silence MEANS, not whether it serializes) + the legacy-INI parity arm in `config/ini.rs`. Operator-facing reference: `packaging/cerastream.toml.example`. Backend-aware graph entry points are `graph::build_with_audio_backend` / `build_probed_with_audio_backend`; `graph::build`/`build_probed` keep the historical ALSA default for callers that have loaded no config, spelled as the explicit `HISTORICAL_NO_CONFIG_AUDIO_BACKEND` constant — it is a frozen property of the 126-fixture ALSA corpus, NOT a restatement of the config default, and re-spelling it `AudioBackend::default()` rewrites every fixture. Availability is answered ONCE by `graph::audio_backend_available` — never re-probe `pipewiresrc` at a call site. **The enum default is now `pipewire`** (flipped at the trixie release on the todo-31 board PASS); `alsa` remains fully supported as the rollback hatch. Validate a candidate config with `cerastream check-config <path.toml>` — note the loader detects `.toml` and `.toml.example` filenames as TOML directly (`config/error.rs::ConfigFormat::detect`), so the `.example` file needs no copy or rename. |
| Audio capture-card hotplug by backend | `crates/cerastream-core/src/sources/{monitor,alsa_hotplug}.rs`. PipeWire uses `pipewiredeviceprovider`'s real `DeviceAdded`/`DeviceRemoved` bus messages through the existing monitor→registry path; audio projection accepts only `pipewire-proplist` devices on that arm, preventing ALSA+PipeWire double projection. ALSA keeps the existing `/proc/asound/cards` + `/proc/asound/pcm` reconciler because `alsadeviceprovider` implements only `probe` and posts no bus messages; that poll is gated to `backend=alsa` and remains the rollback hatch. Removal is the kernel's call alone, and a fresh ALSA rescan must instantiate the factory `GType`, never reuse `factory.get()`'s started singleton. See ADR-0007 §12 and ADR-0010 §1.1. |
| `GstDevice` property lookup + PipeWire node identity | `crates/cerastream-core/src/sources/{props,pw_identity}.rs` — every lookup is a candidate list across GStreamer and SPA namespaces. `device_address` is the third sibling of `device_path`/`device_serial`: an opaque provider-advertised address (sole candidate today `api.bluez5.address`) carried verbatim onto `list-devices.device.device_address` for a consumer that owns the address space. PipeWire's GStreamer provider exposes the Node proplist, not its parent Device: Node `alsa.id` is the PCM id, while Node `alsa.card` / `api.alsa.pcm.card` is the numeric link to the parent card. `props` resolves that number through `/proc/asound/cards` to recover the true ALSA card id; `api.alsa.card.id` is not a published property and is never read. `resolve_target` matches true card ids across the WHOLE node list first, then legacy name/index aliases, then a node's own address, so a USB card id cannot be intercepted by another card's descriptive name and a card-less node still resolves under `node.name`/`object.serial`. Regression tests include divergent USB name/id and name-collision fixtures plus the existing platform-card cases. |
| HDMI-RX EDID profile switch (`hdmirx.setEdidProfile`) | `crates/cerastream/src/engine/hdmirx.rs` (the transaction + the bounded settle) + `hdmirx/writer.rs` (the `EdidWriter` seam, the real `VIDIOC_S_EDID`/`VIDIOC_G_EDID` ioctl, the per-profile blobs) + `hdmirx/config.rs` (the persisted `key = value` document). Wire types in `crates/cerastream-ipc/src/messages.rs`; tests `engine/tests/hdmirx.rs`. See "HDMI-RX EDID PROFILES ARE A TRANSACTION" below. |
| Current-signal recovery for DV-timings receivers (v4l2 RANGE caps → the real mode) | `crates/cerastream-core/src/sources/dv_timings.rs` — `probe_dv_timings` is the thin `VIDIOC_QUERY_DV_TIMINGS` ioctl (libc, Linux); `any_degenerate` / `mode_from_bt` / `refine_entries` are pure. Wired at wire-projection time in `crates/cerastream/src/engine/devices.rs::current_modes` (per `list-devices`, so a signal change is picked up on the next enumeration). See "DV-TIMINGS RECEIVERS" below. |
| Input switching + failover state machine | `crates/cerastream-core/src/switching/` (`state` FSM · `engine` policy · `policy` · `graph` live video `fallbackswitch` · `audio_graph` live audio `fallbackswitch`, gated ≥2 audio sources); spec = [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) §4 Diagram 3. Soak/failover evidence: `cargo run --example switch-soak [-- --failover]` |
| Graph equivalence vs the 126 golden fixtures | `crates/cerastream-core/tests/golden_fixtures.rs` + [`tests/fixtures/WAIVERS.md`](tests/fixtures/WAIVERS.md) |
| Audio codec support (v1) | [`docs/CRATES.md`](docs/CRATES.md) "Audio codec support (v1)" |
| Approved crate set / add-a-crate policy | [`docs/CRATES.md`](docs/CRATES.md) |
| Crate map, threading, data flow, transition | [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) |
| Transport boundary (FFI, `Transport` trait, RIST/SRT lifecycle guard) | [`docs/adr/ADR-0001-transport-boundary.md`](docs/adr/ADR-0001-transport-boundary.md) |
| Process supervision, watchdog, in-process reconnect on send failure | [`docs/adr/ADR-0005-supervision.md`](docs/adr/ADR-0005-supervision.md) |
| Transport survivability — drop-through, RAM catch-up ring, measured recovery contract | [`docs/adr/ADR-0009-transport-survivability.md`](docs/adr/ADR-0009-transport-survivability.md). **Accepted and IMPLEMENTED** (Todo 21; §14 maps every §12 checklist item to where it landed). Measured on a real `srtla_send`→`srtla_rec` rig (§1 documents it, exact commands included — §1.5 is the board variant): `transport.send()` does **not** fail for ~5.2 s after all links drop (libsrt `SRTO_PEERIDLETIMEO`, bitrate-independent — reproduced on the board at **5107–5129 ms**), and ~99 % of the bytes the socket silently accepts in that window never reach the receiver. On the dev-host rig an outage shorter than that raises **no error at all**; **on the board the pre-change stack was worse** — the bond needs ≈ 5.9 s to re-form after the uplink returns, so even a **2 s** all-links-down event errored at +5.1 s, killed the pipeline through the appsink flow error (surfacing as `GstAlsaSrc … reason error (-5)`), delivered **zero** further media, and ended in a watchdog restart 75.6–99.1 s later that came back **idle** (§2.3, the C5–C7 before-picture). Decides a CONTINUOUSLY-RETAINED shadow window (an engage-on-failure ring provably cannot help — measured identical loss at 0 s/4 s/8 s), an event-driven replay (the 13.48 Mbps tick-bound drain ceiling is confirmed at **13.468 Mbps**, invariant across 4/6/12 Mbps), ONE deque + ONE exclusive egress worker, and an early failure detector built on the `SRTO_SNDDATA` depth polled at 20 ms. §8 is the numeric contract table; **§8.1 is the C1–C4 board link-drill measured against this implementation**. §9 carries the five fix designs. NO new IPC/binding fields; `spool.enabled` stays `false` |
| RTMP(S) egress (TS→FLV via `rtmp2sink`) | `crates/cerastream-transport/src/rtmp.rs` (`Rtmp`, `RtmpConfig`, `make_rtmp`); H.264+AAC only, no H.265-over-RTMP |
| RIST simple-profile egress (librist FFI, no MITM) | `crates/cerastream-transport/src/rist.rs` (`Rist`, `imp` module) + `src/rist_ffi.rs` + `build.rs::generate_rist_bindings`; behind the `rist` feature. Reached as `relay_protocol = rist` via `make_transport`. Even data port required (RTCP on port+1). |
| SRT connect timeout (per-role `SRTO_CONNTIMEO`) | `crates/cerastream-transport/src/srt_transport.rs` (`SrtRole::connect_timeout_ms` + the `DIRECT_`/`SRTLA_FEED_CONNECT_TIMEOUT_MS` constants, `connect_timeout_tests`); applied in `crates/cerastream-transport/src/srt.rs::connect`. See "SRT CONNECT TIMEOUT" below |
| SRT latency control (operator-configurable, clamped to receiver max) | `crates/cerastream-transport/src/srt.rs::set_latency_flag` (pure seam over `SRTO_LATENCY`; resolves+clamps; apply-on-reconnect only) + `TransportConfig::{latency_max_ms,resolve_latency,ResolvedLatency}` in `src/transport.rs`; IPC `SrtConfig.latency_ms` + `SrtConfig.latency_max_ms` + `GetCapabilitiesResult.latency_range` in `crates/cerastream-ipc/src/messages.rs`; constants `LATENCY_MIN/DEFAULT/MAX_MS = 100/1500/5000` in `constants.rs` |
| SRT FEC encode (capability-gated `SRTO_PACKETFILTER`) | `crates/cerastream-transport/src/srt.rs::set_fec_filter` (G2 gate + `SRTO_PAYLOADSIZE` reduction) + `TransportConfig::{fec,receiver_supports_fec,fec_filter,effective_payload_size}` in `src/transport.rs`; IPC `SrtConfig.{fec,receiver_supports_fec}` + `GetCapabilitiesResult.fec_capable` in `crates/cerastream-ipc/src/messages.rs`; `DEFAULT_FEC_CONFIG` in `constants.rs`; forwarded by `engine.rs::transport_config` |
| Receive profiles (supported presets + active-profile status) | `GetCapabilitiesResult.{supported_profiles,profile_catalog_version}` + `Event::Status.active_profile` in `crates/cerastream-ipc/src/messages.rs` / `events.rs`; constants `SUPPORTED_PROFILES` + `PROFILE_CATALOG_VERSION` in `constants.rs`; `status_with_profile()` ctor in `events.rs`; `Session.active_profile` in `engine.rs` |
| GStreamer element availability gate (feeds Task 37 `.deb` Depends) | `crates/cerastream-transport/tests/check-gst-plugins.sh` (fail-closed on the required RTMP-egress chain, fallbackswitch, and program-audio interaudio bridge) |
| aarch64 cross-compile (reproducible sysroot: gcc-aarch64 + GStreamer + pinned CeraLive SRT package) | `ci/cross/` (`ceralive-srt.env` · `install-ceralive-srt.sh` · `Dockerfile.aarch64` · `build-cross.sh` · [`README.md`](ci/cross/README.md)); CI job `cross-aarch64` in `.github/workflows/ci.yml` |
| Per-platform hardware encoder validation (HAL property mapping + real encode) | [`docs/notes/hardware-validation.md`](docs/notes/hardware-validation.md) + `tests/hw-smoke.sh` (per-board: PASS / gated exit 77 / FAIL) |
| RK3588 preview-tee allocator loss (Orange Pi software-copy path; aligned-vstride toggle refuted) | [`docs/notes/rk3588-mpp-tee-allocation.md`](docs/notes/rk3588-mpp-tee-allocation.md) — `[PARTIAL]`, plugin follow-up in `gstreamer-rockchip`; do not add a cerastream service env workaround |
| Post-stop RSS growth / allocator maintenance | [`docs/notes/allocator-maintenance.md`](docs/notes/allocator-maintenance.md) — Linux/glibc defaults to `periodic`: 30-second single-flight blocking maintenance plus the existing ordinary-stop trim; `system` opts out, non-glibc defaults to no-op. Arena/threshold tuning remains opt-in. The investigation is CLOSED as an accepted, documented, low-severity trade-off (2026-09-20, orchestrator + operator decision): [`host-memory-cycles.md`](docs/notes/host-memory-cycles.md) closeout section. The growth is glibc arena high-water retention (84.0 % `fordblks`, 12.53 MiB reclaimed by one `malloc_trim(0)`), NOT a leak; three source audits found nothing accumulating; the literal `slope <= 0` row still FAILS on both boards under every tested policy (OPi `periodic`/`combined`/`system`, Rock synthetic); real-usage cost is a few MiB to tens of MiB per month in one process and a service restart clears all of it. `periodic` stays as the partial mitigation. Whether the small non-reclaimable residual is bounded over thousands of cycles is genuinely open and deliberately not pursued; no resident-byte budget is adopted. |
| Composition output during a PRIMARY absence (secondary-only fallback, the formerly missing third session state) | [`docs/notes/composition-primary-absence-fallback.md`](docs/notes/composition-primary-absence-fallback.md), `[RESOLVED 2026-09-23 — host-verified, board row OWED (R-F: no board access this execution)]`. `rgacompositor` refuses every frame without a `sink_0` primary, so a composition still produces ZERO output for the length of a primary loss — `engine/composition_suspend.rs` suspends to a secondary-only switching session after `COMPOSITION_SUSPEND_GRACE_MS` and resumes PiP after a stable primary return. An earlier in-graph black floor that kept the picture non-zero DURING that window was reverted at todo 17 (R-F board row OWED; plan's floor decision rule). PR #182 (`21f6173`) and the `ENOENT` wake-up (`e0f0914`, #183) remain merged. The host has no `rgacompositor` |
| Mid-stream loss of the LAST real camera (standby leg, one loss policy, bitrate floor) | `crates/cerastream/src/engine/capture_resilience/loss_policy.rs` (`plan_capture_loss`, the ONE pure classifier for bus error / vanish / HDMI source change across switching, composition and passthrough shapes) + `engine/build.rs::build_standby_leg` (`STANDBY_LEG_ID = "standby"`) + `engine/capture_rebind.rs::Session::enter_standby` (the single writer) + `engine/bitrate_bounds.rs` (`STANDBY_BITRATE_FLOOR_KBPS`, save/clamp/restore) + `engine/capture_state.rs` (`Session::capture_status`, the wire projection for switching sessions). Tests `engine/tests/capture_failover.rs`. See "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §1 |
| Why a camera is never abandoned after five probes (fast lane, slow lane, self-release guard, dedupe, re-promotion dwell) | `crates/cerastream/src/engine/capture_resilience/recovery_lanes.rs` (`RecoveryLane`, `SLOW_LANE_BACKOFF_MS`, `SELF_CAUSED_ADD_WINDOW_MS`, `REPROMOTE_DWELL_MS`, `should_reset_on_added`, `dedupe_rejoins`, `repromote_due`, `rank_failover_candidates`); wired in `engine/capture_rebind.rs` (`CaptureRebindCtx.{lanes,previous_present,last_self_release,test_clock}`). Tests `engine/tests/capture_resilience.rs` + `capture_failover.rs`. See "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §2 |
| Operator intent vs the running projection | `crates/cerastream/src/engine/intent.rs` (`IntentState {intended, pending, suspension, projection_diverged}`, `project`, `standby_only_projection`, `suspension_after_success`; `Suspension` carries the wire `SuspensionKind`). Two writer classes only: operator transactions and the internal-transition executor. See "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §3 |
| The internal transition transaction (engine-initiated session replacement, safe harbor, honest Idle) | `crates/cerastream/src/engine/internal_transition.rs` (`request_internal_transition`, the phase-cancellable task: claim → retained teardown → one gated start → safe harbor → Idle) + `internal_transition/status.rs` (`transition_status_event`, `internal_transition_failed_error`, `publish_idle_and_restore`); `Inner.{intent,transition_cancel,transition_scheduled}`; `INTERNAL_TRANSITION_WORST_CASE_BOUND_MS`. Tests `engine/tests/internal_transition.rs`. See "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §3 |
| Composition primary-loss suspend/resume | `engine/capture_rebind.rs::fault_composition` (the ONE primary-loss handler — vanish, bus error and genuine compositor-origin refusal all latch `CompositionSession::mark_down`) + `engine/composition_suspend.rs` (`COMPOSITION_SUSPEND_GRACE_MS`, `RESUME_STABLE_DWELL_MS`, `MAX_RESUME_ATTEMPTS`, reads `CompositionSession::down_since`). Tests `engine/tests/composition_suspend.rs`. An earlier in-graph black floor was reverted at todo 17 (R-F board row OWED). See "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §3 |
| Passthrough suspend/resume | `crates/cerastream/src/engine/passthrough_suspend.rs` (`request_passthrough_suspend`, the resume gate on REALIZED mode) + the `passthrough:<input_id>:<n>` naming in `engine/session.rs` (source chain only; mux/appsink keep their egress names) + `engine/capture_rebind/bus_error.rs` (routes the non-composition arm with the real `SessionShape` and active id). Tests `engine/tests/passthrough_suspend.rs`. See "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §3 |
| `failover_rate_policy` adapt/restore | `crates/cerastream/src/engine/rate_adapt.rs` (`ADAPT_DWELL_MS`, the automatic-actuation record vs `rebind.operator_active`, `preserve_intended_route`); the automatic-actuation marker is written at `Session::set_active_leg` in `capture_rebind.rs`; policy read-through in `composition.rs` (reports, never adapts). Tests `engine/tests/rate_adapt.rs`. See "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §4 |
| A backup camera's REAL mode (resolution and rate ceilings for every non-selected leg; ranked failover) | `crates/cerastream/src/engine/capture/source_mode.rs::resolve_source_mode` (pure) applied by `CaptureLegBuild::per_device` (`engine/capture.rs`) at start and rejoin; `Leg.source_mode`; `Session::select_failover_leg` in `engine/session_switch.rs`. See "THE SECONDARY'S SESSION RATE IS A CEILING, NOT A PIN" and "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §4 |
| Whether the active capture leg is being retimed, and by how much | `crates/cerastream/src/engine/retime_watch.rs` (`read_retime_counters`, the checked `videorate` property read; `Session::observe_retime`, polled inside `liveness_status_tick`); `status.active_encode.capture.{active_source,retime}`. Tests `engine/tests/retime_watch.rs` (real `videotestsrc → videorate` pipelines) |
| The end-to-end capture failure matrix (29 host rows: loss/return/standby/lanes/composition/passthrough/adapt/safe harbor/transport loss) | `crates/cerastream/src/engine/tests/capture_failover_matrix.rs`; filter `test(capture_failover_matrix)`; serialized in `serial-integration`, zero retries. Real `fallbackswitch` graph, production `appsink`, real event bus, fake-clock rebind and `_tick_at` seams. The `fallbackswitch` compositor stand-in and the host-encoded H.264 passthrough source are the evidence boundary |
| Store-and-forward design (attach point, discontinuity, `/data` bounds, config, replay validation) | [`docs/notes/store-and-forward.md`](docs/notes/store-and-forward.md) |
| `fallbackswitch` / gst-plugins-rs packaging decision (the `.deb` consequence) | [`docs/notes/gst-plugins-packaging.md`](docs/notes/gst-plugins-packaging.md) |
| RK3588 dual-core encode / `h265:auto_tile` — **VERDICT, no code** | [`docs/notes/dual-core-encode.md`](docs/notes/dual-core-encode.md). Per user decision 2026-08-07 this repo ships **NO** plugin change; the note is the cited answer, not a work item. Three facts to know before re-opening it: (1) the vendor driver already dispatches **per task to the first idle core** (`find_first_bit(&core_idle …)`, `armbian/linux-rockchip@5280f9b` `mpp_rkvenc2.c:1154-1177`), so **multi-session** dual-core balancing works today with zero userspace action; (2) `auto_tile` is a **latency** lever, not a throughput one — the MPP maintainer states that with it off the second core encodes the *next* frame and "总速度不变" (total speed unchanged, mpp#790 comment `2690047032`), and it is **HEVC-only** (`mpp/base/mpp_enc_cfg.c:181`) and inert below width 4096, which is exactly where our pinned 1920×1080 encode sits (`crates/cerastream-hal/src/profiles/rk3588.rs`); (3) the **shipped** `gstreamer1.0-rockchip1` 1.14-4 (pin `e0db29ef…`, artefact-verified) exposes **no `auto-tile` property and no `h265:` cfg key at all** — `grep -iE 'auto.?tile\|tile'` over its `strings` exits 1 with zero matches — while already linking `mpp_enc_cfg_set_s32`, so the gap is a missing call site and any change is a **plugin patch**, not configuration. The note carries the full reproducible inspection (URL, both SHA-256s, commands, tool versions, exit codes), a feasibility spec (patch sites, the Route-C vendoring precedent and its unresolved element-name collision, mandatory tiled-bitstream conformance across downstream decoders), and marks every unsourced throughput figure UNCONFIRMED |
| Debian `.deb` recipe (binary + bundled `fallbackswitch.so` + postinst migration) | `packaging/` + [`packaging/README.md`](packaging/README.md); CalVer build/publish in [`.github/workflows/publish-release.yml`](.github/workflows/publish-release.yml) |
| Control-IPC wire format | [`docs/adr/ADR-0002-control-ipc.md`](docs/adr/ADR-0002-control-ipc.md) |
| Control-IPC server (JSON-RPC/UDS, dispatch, event fan-out) | `crates/cerastream-ipc/src/` (`server` → `dispatch` → `EngineControl`; `bus` fans out events) |
| Engine seam the IPC server drives | `crates/cerastream-ipc/src/engine.rs` (`EngineControl` trait — the **bin** implements it in `crates/cerastream/src/engine.rs`, Task 29) |
| Engine assembly (`EngineControl` impl, live program graph, 20 ms bitrate loop, event publishing) | `crates/cerastream/src/engine.rs` |
| Why a stop ends on an access-unit boundary (the three bounded drains, their measured ceilings, and why `SRTO_LINGER` is not the answer) | `crates/cerastream/src/engine/teardown.rs` + tests `engine/tests/stop_tail.rs`; see "THE STOP TAIL" below |
| Whether the program encoder has restarted its MPP context, and how the operator finds out | `crates/cerastream/src/engine/encoder_health.rs` (the watch) + `Engine::liveness_status_tick` (`engine/buffering.rs`, the poll) + `status.active_encode.{encoder_restarts,kernel_faults}` (the report); tests `engine/tests/encoder_health.rs`; see "THE ENCODER RESTART COUNTERS" below |
| Transactional live config change (`change-config`, Todo 9) | `crates/cerastream/src/engine/config_change.rs` (the transaction: claim → teardown → rebuild → outcome gate → commit/rollback/escalate) + `engine/change_policy.rs` (the PURE half: `ChangeDeadlines`, `GateSample`, `KnownGood`, `merge_delta`) + `engine/teardown.rs` (`teardown_bounded`, the deadline the unwind previously lacked) + `engine/reporting.rs::gate_sample`. Wire types in `crates/cerastream-ipc/src/config_change.rs`; `Event::ConfigChange` in `events.rs`. Resolution/framerate/codec/pipeline/`input_id` are baked into the graph at build time, so a change REPLACES the session — under the SAME `lifecycle` mutex `start`/`stop` hold, so a `stop` queues behind it. `applied` requires PLAYING **and** advancing frames (a camera asked for a mode it cannot produce sits in PLAYING emitting nothing), never PLAYING alone. Rollback targets the last gate-satisfying config of THIS process and runs exactly ONCE; with no such config a failure goes straight to `rollback_failed` rather than guessing. **DECLARED WORST-CASE TRANSACTION BOUND: 65 000 ms** (`CHANGE_CONFIG_WORST_CASE_BOUND_MS`, logged at boot) — CeraUI's orchestrator sizes its own timeout from it, so changing a phase deadline is a published-contract change. Full wire contract + phase table: [`docs/adr/schema.md`](docs/adr/schema.md) §11 (schema `0.10.0`, stamped in lockstep across Rust + TS and published to consumers as `@ceralive/cerastream` `2026.7.4`; the TS surface is `changeConfigParamsSchema`/`changeConfigResultSchema` + `client.changeConfig()` + the `config-change` event topic). Tests `crates/cerastream/src/engine/tests/config_change.rs` |
| Disk-backed egress spool ring (Task 29; flagged, online pass-through) | `crates/cerastream/src/spool/` (`mod` = `DiskSpool` API + budget/free-space; `ring` = segment-file index); seams in `crates/cerastream/src/engine/buffering.rs` (`build_spool`) + `engine/pipeline.rs` (`attach_appsink`); config `[spool]` in `crates/cerastream-core/src/config/mod.rs` |
| Transport survivability — drop-through + bounded RAM catch-up (ADR-0009, Todo 21) | `engine/catchup.rs` (`CatchUpRing`: ONE bounded deque holding retained-sent AND unsent chunks in one FIFO, preallocated buffer free list, drop-oldest, age-based skip-to-live, `resume_floor_seq`, one-mark-per-gap). `engine/egress.rs` (the ONE exclusive egress worker — it owns ALL of `transport.send`/`start`/`stop`, live egress, reconnect and replay alike — plus `EgressHandles`, `EgressCtx` and the BOUNDED shutdown join). `engine/egress_signals.rs` (the `SRTO_SNDDATA`+stale-RTT detector, the `snd_buf`+latency resume point, the rate-limited edge log). **Sizing (§6.1):** `window_ms = clamp(srt latency, 2 s..8 s)`, `window_bytes = window_ms × bitrate × 1.25`, absolute cap 64 MiB — validated against the ADR's own measurements (4 s/6 Mbps budgets 3 750 000 B vs a measured 3 749 284 B high-water). **Three rules a refactor must not break:** the appsink only pushes (never sends, never returns `FlowError::Error`); nothing outside the worker touches the transport lifecycle; and there is NO per-iteration chunk budget on the replay path — `DRAIN_BATCH_CHUNKS` is deleted, not retuned, because it was a measured 13.468 Mbps ceiling. Tests: `engine/tests/transport_survivability.rs` |
| All-links-down spool engage + drain coordination (Task 31; now the tier BEHIND the ring) | `engine/pipeline.rs::egress_chunk` returns a typed `EgressOutcome` (`Sent` = delivered, the ONLY thing that records liveness · `Absorbed` = the disk tier took it · `Failed` = stays retained in the ring for replay), `engine/transport.rs::reconnect_step` (opens the drain session on `Reconnected`), `engine/buffering.rs::drain_step` (event-driven FIFO replay + atomic disengage, wall-clock interleave slice so the ring's tail keeps reaching the spool mid-replay), `Session.{draining,drain_first_packet}` (`engine.rs`); `crates/cerastream/src/spool/mod.rs`: `try_spool` (engaged-aware write under the ring lock), `drain_next`/`DrainStep` (atomic disengage-on-empty). Driven by the egress worker — `run.rs` no longer performs ANY egress work (ADR-0009 §7.6); `Engine::{reconnect_tick,drain_tick}` survive as `#[cfg(test)]` shims over the identical production code |
| MPEG-TS discontinuity flag on reconnect replay (Task 30) | `crates/cerastream/src/engine/types.rs` (`set_discontinuity_indicator`, `mark_chunk_discontinuous`); `engine/buffering.rs::drain_tick` marks only the first replayed TS packet of a drain session discontinuous |
| Buffering `Status` event + disk-usage telemetry (Task 32) | `crates/cerastream/src/engine/buffering.rs` (`buffering_tick`, `spool_disk_warning`) + `BufferingState` (`engine.rs`); additive `Status` fields (`buffering`/`spooled_bytes`/`data_headroom_bytes`/`disk_warning`) + `Event::status`/`Event::buffering_status` in `crates/cerastream-ipc/src/events.rs`; driven each loop iteration by `crates/cerastream/src/run.rs`; Zod mirror in `bindings/typescript/src/events.ts` |
| `run --config` lifecycle (control plane + engine + shutdown ordering) + e2e/crash-restart tests | `crates/cerastream/src/run.rs`; `crates/cerastream/tests/{e2e_stream,crash_restart}.rs` |
| Cross-language IPC conformance fixtures | `crates/cerastream-ipc/tests/conformance.rs` emits → `bindings/typescript/fixtures/ipc/` ← `tests/ipc-conformance.test.ts` parses |
| v1 IPC message inventory (Zod) | [`docs/adr/schema.md`](docs/adr/schema.md) |
| Cutover gate | [`docs/boot-parity-gate.md`](docs/boot-parity-gate.md) + [`tests/boot-parity.sh`](tests/boot-parity.sh) |
| Public IPC contract package | `bindings/typescript/` |
| Golden fixtures (read-only) | `tests/fixtures/pipelines/` |
| Process supervision (sd_notify READY/WATCHDOG/STOPPING, run loop). `READY=1` is sent once the control plane is **bound + healthy AND the initial device enumeration has settled** — an idle daemon is ready (readiness is NOT gated on a live stream); `WATCHDOG=1` is the SEPARATE frame-liveness/streaming-stall signal. Withheld attempts stay cadence-limited, but the first unhealthy→healthy transition bypasses cadence and pets immediately — never let an acknowledged stop inherit a stalled stream's pending systemd deadline. systemd interplay windows (RestartSec/crash-loop/WatchdogSec) → [`docs/systemd-interplay.md`](docs/systemd-interplay.md) | `crates/cerastream/src/{notify,watchdog,supervise}.rs` + `packaging/systemd/cerastream.service` + [`docs/systemd-interplay.md`](docs/systemd-interplay.md) |
| Restart completeness — why `READY=1` waits for device enumeration (Task 41) | `DeviceMonitor::wait_initial_enumeration` (`crates/cerastream-core/src/sources/monitor.rs`) behind the engine-owned restart controller in `crates/cerastream/src/engine/audio_backend.rs`; `run.rs` starts that controller before READY. `DeviceMonitor::start` returns as soon as the GStreamer providers are installed, BEFORE the seed enumeration and its 250 ms debounce commit anything — so readiness used to mean "socket bound", not "usable". The barrier is bounded by `INITIAL_ENUMERATION_BOUND` (2 s) and NEVER blocks boot — on timeout the engine becomes ready anyway and logs it. Backend changes use the same bounded barrier before an idle change is acknowledged. Post-fix board evidence: 5/5 complete on the first call, and a device-backed `start` resolves `/dev/video0` immediately after restart. Tests: `crates/cerastream/tests/restart_completeness.rs` + `engine/tests/audio_backend.rs` |
| Driver-bound-but-node-absent capture devices + the bounded one-shot USB re-probe (Task 41) | `crates/cerastream-core/src/sources/node_loss.rs`. See "CAPTURE NODE LOSS" below |
| Unit kill semantics (`KillMode=process`, NOT `mixed`): the sweep `mixed` performs over the unit cgroup killed libuvc's kernel-driver reattach helper mid-repair and left the camera bound to no driver. The engine forks no children, so nothing else is affected. | `packaging/systemd/cerastream.service` + `packaging/tests/killmode-helper-survival/` (probe) + `packaging/package-contract.sh` (CI lock) + [`docs/systemd-interplay.md`](docs/systemd-interplay.md) |
| Control-socket bind + connect-error observability | `crates/cerastream-ipc/src/server.rs` (`bind_at`/`clear_stale_socket` classify+log a stale-socket replacement at `warn`, bind failures at `error`); bindings surface a machine-readable connect classification `CerastreamConnectionError.code` (`absent`/`refused`/`unreachable`/`lost`/`closed`, `bindings/typescript/src/errors.ts` `CERASTREAM_CONNECT_ERROR_CODES`) — a handshake rejection stays a `CerastreamRpcError`. Feeds CeraUI's start-failure taxonomy (see `docs/systemd-interplay.md`) |
| Frame liveness / zombie-encode detector | `crates/cerastream-core/src/liveness.rs` (port of `ceracoder/src/gst/frame_liveness.c`) |
| On-demand local preview (WebCodecs WS leg + audio levels) | `crates/cerastream-core/src/preview/` (`leg`/`server`/`framing`/`levels`, Task 27, ADR-0002 §5) |
| Hardware preview encode — RK3588 live + idle default with lease | `[preview] preview_encode = "software"\|"hardware"` defaults to hardware. `engine/preview_encode.rs` flattens the HAL descriptor for both preview builders. The idle pipeline owns `mpph264enc` only while idle; `SharedPreviewLeg::enter_session` drives it to NULL and waits for the bounded release acknowledgement before the stream graph is built. Timeout returns typed `preview-encoder-busy`; stop/failure reacquires only after stream teardown. `preview_hw_capability` semantics are unchanged. Note [`docs/notes/hardware-preview-encode.md`](docs/notes/hardware-preview-encode.md). |
| Preview-encode IPC triple — capability / realized / requested (Todo 9) | Three facts, three homes, all additive-optional (schema version unchanged). **Capability** is idle-safe: `get-capabilities` → `preview.preview_hw_capability` (`crates/cerastream-ipc/src/messages/capabilities.rs`), stamped from the HAL descriptor by `Engine::preview_capability_report`, true whether or not a session exists — a consumer gates its toggle on `=== true` and nothing else. **Realized** is session-scoped: `status` → `preview_encoder_realized` (`crates/cerastream-ipc/src/events/preview_realized.rs`) carrying `{selected_element?, realized_element, mode, fallback_reason?}`, a sibling of `active_encode` (not nested), absent when no preview branch is spliced; live status reads the recorded `session.preview_encode`, never a recomputation (`Engine::preview_encode_resolution()` answers for the NEXT session). **Requested** is an INPUT only — `reload-config.preview_encode` plus CeraUI's own persisted config; there is no requested field on any report. The load-bearing rule: absent ≠ `"software"` ≠ `preview_hw_capability: false` ≠ `preview_hw_capability` absent — four readings, four meanings, never normalized into one boolean. See the dated section "PREVIEW ENCODE: THE HARDWARE OPTION IS LIVE-BRANCH ONLY" |
| WebRTC remote preview (attach-on-demand: signaling FSM, session cap, host-ICE, `webrtcbin` consumer, WS driver) | `crates/cerastream-core/src/preview/webrtc/` (`signaling` FSM · `session` cap/lifecycle · `ice` host-only STUN + gated `webrtcbin` consumer + signal wiring · `ws` the WS `webrtcbin`↔FSM↔frame driver, feature `webrtc`; `mod.rs` re-exports the surface) (Task 30 + Todo 15, ADR-0006). Active signaling rides the preview WS (`preview/server.rs` dispatch → `webrtc::ws::run_session`); the JSON-RPC `preview_session`/`sweep_preview_timeouts` path in `crates/cerastream/src/engine/preview.rs` is retained frozen but superseded. Leg-activation contract in `preview/leg_control.rs`, connection-timing/teardown in `preview/teardown.rs`. Decision record [`docs/adr/ADR-0006-webrtc-preview.md`](docs/adr/ADR-0006-webrtc-preview.md), note [`docs/notes/webrtc-remote-preview.md`](docs/notes/webrtc-remote-preview.md) |
| PipeWire audio-capture migration — SHIPPED DEFAULT since the trixie release (board drill PASSED) [EXISTS] | [`docs/adr/ADR-0010-pipewire-capture.md`](docs/adr/ADR-0010-pipewire-capture.md). `[audio] backend = "alsa" | "pipewire"` defaults to `pipewire`; graph, program preflight/attach/rebuild, and the meter sidecar share `audio_capture_source`. `pw_identity` translates the unchanged persisted card vocabulary to a live PipeWire node. Both the program preflight and the idle sidecar negotiate `audioconvert -> audioresample -> DEFAULT_AUDIO_CAPS`; the PipeWire preflight sends EOS to its running source before NULL, since `pipewiresrc` can otherwise lose the teardown unlock to BaseSrc's deferred `unlock_stop` and block `set_state(Null)` for good; the bare sidecar graph was the same PAUSED-with-no-level failure PR #130 had already removed from preflight. The monitor accepts only PipeWire-provider audio devices, and the engine registry sink publishes committed add/remove transitions on the IPC `device` topic (production must never install `NullSink` there); ALSA retains its procfs reconciler. PipeWire program capture is a separate `pipewiresrc → normalize → interaudiosink` bridge feeding one stable session-lifetime `interaudiosrc` switch leg; recovery rebuilds only that bridge, waits for a captured buffer, and requires fresh delivery before cached pad health can leave sticky silence, so the program graph is never dynamically mutated. ALSA preserves its direct single-handle rebuild and blocks its stable leg during replacement. The full board drill PASSED on `2026.8.3` (todo 31): concurrent idle-meter + program capture from one DJI mic, HDMI-RX audio through `pipewiresrc`, A/V deltas p95 15.355 ms against the 80 ms bound, a physical 20 s USB power-cut recovering real levels 5.75 s after the add event with the session never leaving `streaming`, a 20-minute soak publishing 5,994 sidecar events with zero restarts, and a rebooted `backend = "alsa"` rollback cycle. Bluetooth remains the accepted B4 missing-hardware gap. An INGEST (RTMP/SRT) source's meter was dark for a whole session because `attach_embedded_audio` (`engine/network.rs`) wired no `level` element, leaving `StreamingLevelTap` nothing to report; PR #134 splices one into the embedded chain (`capsfilter → level → encoder`) and `2026.8.4` is the first release carrying it. The tap is not optional on either the device or the ingest path — a program branch with no `level` reads as silence rather than as an absent meter. |
| Audio-meter lease/ownership FSM — the ADR-0007 reference design | `crates/cerastream-core/src/preview/audio_lease.rs` is the pure, unwired design oracle (`AudioLeaseMachine`, acknowledged handoffs, generation fence) with table tests in `crates/cerastream-core/tests/audio_lease_fsm.rs`. The canonical decision record is [`docs/adr/ADR-0007-audio-meter-lease.md`](docs/adr/ADR-0007-audio-meter-lease.md); the *shipped* always-on meter (row below) implements the ALSA protocol directly in the engine and bypasses its exclusivity arms for PipeWire. Do not rewrite the reference FSM for PipeWire. |
| Always-on audio-level meter — SHIPPED, idle + streaming (Todo 21) | `crates/cerastream/src/engine/audio_meter.rs` owns the persistent backend-specific sidecar, hotplug reopen, `unavailable` parking, and stream lifecycle; core plumbing is `crates/cerastream-core/src/preview/{meter_sidecar,audio_meter}.rs`. ALSA remains capture-source→`level`→fakesink with ADR-0007's full reservation + acknowledged release/reacquire. PipeWire inserts conversion, resampling, and fixed program caps before `level`, then keeps that sidecar `Open` while the program opens the same target concurrently. Genuine device loss still closes/parks/reopens the sidecar on both arms. The sidecar's error and level messages share one unfiltered bus drain. Publishes the additive **`audio-level` IPC event topic** (`crates/cerastream-ipc/src/audio_level.rs`: owner, source `stable_id`, per-channel RMS/peak dB, floor, `unavailable`, ≤10 Hz, hydration snapshot) on `Event` (`events.rs`), consumed by CeraUI's always-visible meter. |
| Idle-meter device selection — delivery-confirmed on a ROLLING window, not positional (ADR-0007 §10) | `select_idle_candidates` returns every candidate in enumeration order; `AudioMeter::reconcile` demotes one that owns its sidecar for `SILENT_PROBE_WINDOW` (2 s) without a FRESH sample and advances to the next. The window starts at the LATER of the current ownership window and `last_sidecar_delivery` — see "THE IDLE METER'S DELIVERY CONFIRMATION IS ROLLING" below; `has_produced_level()` is lifetime evidence for diagnostics and must never gate selection. The discriminator is sample DELIVERY, not loudness (`AudioMeterHost::has_produced_level`) — a quiet mic still posts floor levels, an untriggered target posts nothing. ALSA defers swaps while its exclusive lease is mid-handoff or program-owned; PipeWire's sidecar remains independently `IdleMeter`, so delivery confirmation continues while program capture is concurrent. All candidates demoted ⇒ park + re-arm after `SILENT_RETRY_WINDOW` (10 s). A zero-channel `Level` is never published. Only ALSA excludes a whole-launch RESERVED card (§5.2); PipeWire creates no reservation. Selection tests are inline in `engine/audio_meter.rs` against a fake `SidecarFactory`. |
| A capture node whose release never completes (bounded quarantine, backoff) | `crates/cerastream/src/engine/audio_meter/quarantine.rs` (`AudioMeter::retire_live`/`retire_sidecar`/`poll_quarantine`/`target_blocked`) + `MeterSidecar::poll_release` (`crates/cerastream-core/src/preview/meter_{types,sidecar}.rs`); see "A STUCK SIDECAR RELEASE IS QUARANTINED, NEVER ABANDONED" below |
| Idle-meter device PREFERENCE — the operator's audio-source pick (ADR-0007 §11) | `AudioMeter::set_preferred_device(Option<String>)` + `preferred_first()` stable-sort the operator's card to the HEAD of the §10 candidate list; `AlsaPcmSpec::classify` reduces the preference to a card IDENTITY so `hw:CARD=usbaudio`, `plughw:CARD=usbaudio,DEV=0` and a bare `usbaudio` all name one card. It is a PREFERENCE **layered on top of** §10's delivery confirmation, never a replacement: `reconcile` still demotes a preferred card that owns the handle for `SILENT_PROBE_WINDOW` without clocking a sample, so picking a powered-off receiver still ends on a working card rather than a dead meter. Changing the selection clears every demotion (an explicit operator action re-opens the question for all cards; bounded — a card that still cannot deliver re-demotes in 2 s). A preference naming an absent card is inert. Carried by `reload-config` `audio.meter_device` (schema 0.9.0) because that is the only audio-bearing method that works while IDLE — `switch-audio` answers `cerastream.state.not_streaming` there. THREE wire states: absent = unchanged, `null` = Auto (engine's own pick), string = prefer. Tests inline in `engine/audio_meter.rs` |
| In-STREAM meter source — the program audio tail (ADR-0007 §13) | The `Active` half of the lease was routed but never fed: the meter went dark for a WHOLE live session (board soak 2026-07-26 — 0 `audio-level` frames across 9m38s while 298 `status` frames flowed on the same socket). `preview/leg.rs::splice_audio_level` keys on a `Role::AudioEncoder` in the encode-tail SPEC, but program audio is built imperatively against the REALIZED pipeline (`engine/audio.rs::build_program_audio`), so it was a permanent no-op — and `note_streaming_level`'s only caller was a test. Now `build_program_audio_tail` splices ONE `level` (`PROGRAM_LEVEL_ELEMENT`, 100 ms) into the SHARED tail, so device/silence/passthrough are all metered and a `fallbackswitch` failover to silence truthfully reads as the floor. **The network-embedded shape does not use that tail and needed the tap spliced separately** — see "AN INGEST SOURCE'S PROGRAM AUDIO CARRIES THE TAP TOO" below. The session `bus_loop` — the only party allowed to pop that bus — parses the messages into `StreamingLevelTap` (latest-wins, non-blocking) and `audio_meter_tick` drains it. Streaming levels are attributed to the PROGRAM's card, not the sidecar's (they can differ after a §10 demotion, and CeraUI drops a level whose identity is not the operator's pick). A streaming leg that owns the meter for `STREAMING_LEVEL_TIMEOUT` (2 s) without delivering reports `unavailable` — the mirror of §10, so a genuinely audio-less program is STATED, never silently dark. FSM untouched. Tests: `every_program_audio_shape_carries_the_meter_level_tap` (engine/tests), `the_meter_keeps_delivering_streaming_levels_for_the_whole_session` + `a_streaming_leg_that_delivers_nothing_reports_unavailable_never_silence` (audio_meter_wiring), plus attribution tests inline in `engine/audio_meter.rs` |
| Capture-source decisions (Cam Link 4K, UVC/DJI H.264) | [`docs/notes/camlink.md`](docs/notes/camlink.md), [`docs/notes/uvc-h264.md`](docs/notes/uvc-h264.md) |
| RK3588 HDMI-RX negotiation — what the receiver offers per chroma, the 8-bit capture limit, why the FX30/FX3 line has no camera-side workaround, and the RGA2/RGA3 verdict | [`docs/notes/hdmirx-negotiation.md`](docs/notes/hdmirx-negotiation.md) |
| VideoSource-id vocabulary (advertise ⇒ accept, alias table) | [`docs/notes/source-id-vocabulary.md`](docs/notes/source-id-vocabulary.md) |
| Capability contract (`get-capabilities` IPC method, tiered response) | `crates/cerastream-ipc/src/messages.rs` (`GetCapabilitiesResult`); dispatch arm in `crates/cerastream-ipc/src/dispatch.rs`; HAL surface in `crates/cerastream-hal/src/types.rs` (`Capabilities`, `PlatformProfile`) |
| `InputKind` variants (source type enum) | `crates/cerastream-core/src/sources/spec.rs` — includes `UvcH264`, `UvcH265`, `Mjpeg`, `Hdmi`, `Rtmp`, `Srt`, `Test`, and others; `UvcH265` reuses the dual-codec `libuvch264src` element negotiated to `video/x-h265` |
| HAL `supported_source_kinds()` + `bitrate_range` | `crates/cerastream-hal/src/types.rs` — `Capabilities` struct exposes `supported_source_kinds: Vec<SourceKind>` and `bitrate_range: RangeInclusive<u32>`; `PlatformProfile` is the per-board static source of truth |
| Registry-backed `list_devices()` | `crates/cerastream/src/engine.rs` — `list_devices` is wired to `DeviceRegistry` (not hardcoded stubs). The engine owns `AudioMonitorController` (`engine/audio_backend.rs`), which starts/restarts `DeviceMonitor` against that SAME registry. A backend move stops the old monitor, clears committed/pending/selected state with removal events, starts the new backend-bound monitor, and awaits bounded initial enumeration before an idle reload/start can report applied. `run.rs` only asks the engine to start its controller; it no longer owns a process-lifetime monitor handle. The registry snapshot is projected to the wire in ONE batch by `engine::devices::map_devices` so identical product names de-duplicate by stable identity, never enumeration order. |
| Device naming / transport / stable identity (Todo 20) | `crates/cerastream-core/src/sources/naming.rs` — the PURE UI-identity projection of `DiscoveredDevice` (mirrors `graph::device_selection`): `product_name` (real ALSA card / display name, generic-label filtered, `#N`-deduped by `stable_id`), `transport` (`usb`/`hdmi`/`bluetooth`/`onboard` from driver/bus hints), and `stable_id` (`usb:<vid>:<pid>[:serial|@port]`, NEVER the reorder-fragile node index). Batch entry `resolve_identities(&[DiscoveredDevice])`. Wire enums live in `crates/cerastream-ipc/src/device_class.rs` (`CaptureDeviceKind` + `DeviceTransport`); the three additive `CaptureDevice` fields ride both `list-devices` and the `device` event. Additive/unpublished — the bindings publish + CeraUI consumption is Todo 22. |
| Physical device identity (`physical_group_id`) — relating a camera to its OWN audio interface | `crates/cerastream-core/src/sources/physical_group.rs` — the sysfs walker + `same_physical_group` comparison helper; sole derivation site is `attach_physical_identity` called from `monitor::to_discovered` (`monitor.rs:298`), and `engine::devices::map_device` COPIES the cached value rather than re-deriving it. Contract: [`docs/adr/ADR-0008-physical-device-identity.md`](docs/adr/ADR-0008-physical-device-identity.md). A sysfs walk (`/sys/class/video4linux/<node>/device`, `/sys/class/sound/card<N>/device` → nearest `idVendor`+`idProduct` ancestor) yields the TOPOLOGY-only key `usb:<sysfs-basename>` (e.g. `usb:5-1`). The serial is NEVER in the key — the board's Osmo ships the placeholder `123456789ABCDEF`, so serial-bearing keys collide across identical units; `hardware_serial` is a separate diagnostic field. `None` for HDMI/onboard/BT/test sources, and a `None` group NEVER auto-matches. SUPPLEMENTS `stable_id` (`naming.rs:190-234` untouched); saved selections stay keyed on `stable_id`. Computed ONCE at discovery in `monitor::to_discovered`, never at projection time (a held libuvc camera has no sysfs node). Characterization fixtures: `crates/cerastream/src/engine/tests/device_projection_snapshots.rs` + `crates/cerastream/tests/fixtures/device-projection/`. Published to consumers in `@ceralive/cerastream` `2026.7.4` (schema `0.10.0`). |
| Per-`media_type` mode ladders surviving the libuvc hold | `crates/cerastream-core/src/sources/mode_ladders.rs` — `carry_mode_ladders`, the ladder twin of `carry_physical_identity`. A dual-format camera carries one INDEPENDENT ladder per advertised `media_type` (the Osmo: `image/jpeg` + `video/x-h264` on one `/dev/video1`, selected by `VIDIOC_S_FMT` pixelformat), and `list-devices` splits them back apart in `devices::modes_for` — nothing re-walks v4l2 to answer a projection. That caching is mandatory, not an optimization: board-measured 2026-07-31, while the engine holds the camera through libuvc the node, its `/sys/class/video4linux` entry and the `uvcvideo` binding are ALL gone, so a re-enumeration landing in that window enumerates NO format. Applied at the same two seams as the physical-group carry (`registry::flush_collect` metadata-refresh branch + `held_devices::merge_held`): a fresh observation may UPDATE a ladder, never ERASE one, decided PER MEDIA TYPE so a partial re-read cannot delete the half it did not answer for. Rebuilds `caps_summary` so `kind` and `modes[]` cannot disagree. See "LIBUVC-HELD DEVICES" and "DELIVERABLE MODES". |
| Post-splice capture-leg failure (bus error → degrade, not a raw toast) | `crates/cerastream/src/engine/capture_rebind/bus_error.rs` (`named_capture_leg_spec` · `attribute_bus_error` · `plan_bus_error` · `CaptureErrorRouter`), wired at `engine/pipeline.rs::bus_loop` + `engine/lifecycle.rs::spawn_threads`; shared writer `Session::degrade_capture_leg` in `capture_rebind.rs`. See "CAPTURE-LEG BUS ERRORS" below |
| Per-device capture intent | `crates/cerastream/src/engine/capture.rs` + `capture_rebind.rs` — an explicit `start.pipeline` family is retained for the effective selected device only. Non-selected initial and hotplug-rebound fallback legs resolve `Auto` from their own probed caps, so heterogeneous raw + MJPEG registries never force the raw leg through `image/jpeg`. The selected device's construction/resolution error remains fatal; unselected incompatible devices remain skippable. Signal-less readiness keeps the separate degrade policy below. |
| Hardware-platform auto-detect | `crates/cerastream/src/engine.rs` — `detect_hardware_kind` probes `/proc/device-tree/compatible` FIRST (reliable `rockchip,rk3588` marker, present even when `model` omits it — e.g. Radxa ROCK 5B+), then `/proc/device-tree/model`, then DMI. Fail-safe to `Generic`. Mirrors CeraUI `isRealDevice()` compatible-first rule. |

## AUDIO SWITCHING (Phase 1.5)

Live audio source switching is implemented and wired end-to-end (Tasks 17–21):

- **`AudioSwitchGraph`** (`crates/cerastream-core/src/switching/audio_graph.rs`): caps-locked
  two-leg audio `fallbackswitch` graph with a gap meter (`switch_gap_ms()`). Built
  best-effort in `Session.audio_switch`; a build failure disables audio switching without
  affecting the video stream.
- **`switch-audio` IPC method** (additive, not in `V1_METHODS`): drives
  `AudioSwitchGraph::set_active()`; unknown `audio_input_id` → `cerastream.audio.device_not_found`
  (-32006). Schema: `switchAudioParamsSchema` / `switchAudioResultSchema`.
- **`switch.media_class`** on the `switch` event: additive optional field (`"video"` |
  `"audio"`); absent on legacy emitters. `switch-audio` emits `Some(Audio)`;
  `switch-input` emits `None` (behavior unchanged).
- **`reload-config.audio.delay_ms`** (additive): live A/V-sync delay on `Role::AudioDelay`
  (`identity name=a_delay`), applied as `ts-offset = ms × 1_000_000` ns. Clamped to
  `AUDIO_DELAY_MAX_MS` (2000 ms). No-op on the generic test-pattern path (no `a_delay`
  element).
- **`get-capabilities.audio_live_switch`** flag: `Some(true)` when the audio switcher is
  present. CeraUI gates live-audio UI on this flag (G2 guardrail — never on version string).
- **A/V-sync harness** (`crates/cerastream-core/tests/avsync_audio_switch.rs`): three tests
  (happy-path pipeline, desync-detection, synthetic unit). Thresholds: `AUDIO_GAP_MAX_MS=40`,
  `AV_PTS_DELTA_MAX_MS=80`, `VIDEO_GAP_MAX_MS=67`. Skips gracefully without ffprobe.
- **Schema version**: `SCHEMA_VERSION = "0.18.0"`, synced in both `constants.rs` and
  `constants.ts` and NEVER moved on one side alone — a Rust-only stamp makes `hello`
  advertise a version whose TS counterpart does not exist. The release pair is engine
  `2026.9.3` / npm `2026.9.6` (schema `0.18.0`), replacing npm `2026.9.5`
  (schema `0.17.0`). Verify registry publication before consumption; a prepared
  version is not a published artifact. Full per-version history: [`docs/adr/schema.md`](docs/adr/schema.md)
  "Schema version history".

Where to look:

| Task | Location |
|------|----------|
| Audio switcher graph | `crates/cerastream-core/src/switching/audio_graph.rs` |
| Audio switch IPC dispatch | `crates/cerastream-ipc/src/dispatch.rs` (`switch-audio` arm) |
| Audio switch engine wiring | `crates/cerastream/src/engine.rs` (`drive_audio_switch`, `Session.audio_switch`) |
| A/V-sync harness | `crates/cerastream-core/tests/avsync_audio_switch.rs` |
| Audio switching tests | `crates/cerastream-core/tests/switching_audio.rs` |
| Audio delay constant | `crates/cerastream-ipc/src/constants.rs` (`AUDIO_DELAY_MAX_MS`) |

## CAPABILITY CONTRACT [PARTIAL]

**Live switchability is session truth (schema 0.18.0).**
`engine/session_switch.rs` shares one built/linked/program-switch/state predicate
between `list-switch-targets`, session-derived `active_encode.switch_targets`, and
manual `switch-input` admission. Never infer this roster from `sources[]` or capture
discovery. Passthrough/composition return `[]`; absent roster means legacy/unknown.
Capture rebind completes known-ID `Lost → Probing → Standby` under the commit lock
before clearing degradation or reporting recovery. Automatic selection requires
both an existing pad and an accepted FSM transition before changing the pad or
`Session.active`; a refused transition must never produce a promotion notice.
Bindings version `2026.9.6` replaces the unpublished `2026.9.6-rc.0` staging marker;
no consumer may link this checkout to cross the publication boundary.
Synthetic A/ball is explicitly `bt709`; B/SMPTE is explicitly `2:4:7:1`. The latter
reaches the raw encoder boundary locally, but the Rockchip plugin's missing sRGB
transfer case still blocks muxed-VUI U6 (todo 33). No hardware qualification is
implied. Exact shape, regression evidence and limits:
[`docs/notes/session-switch-targets.md`](docs/notes/session-switch-targets.md).

`cerastream` is the authoritative capability emitter. `get-capabilities` is a distinct
post-hello JSON-RPC method (one new dispatch arm — additive only; `hello` and
`list-devices` are unchanged). The response is split into three tiers:

- **Tier 1 — Platform caps.** SBC-level constraints from `PlatformProfile`
  (`crates/cerastream-hal/src/types.rs`): max aggregate bitrate, supported
  resolutions, supported framerates, board identifier.
- **Tier 2 — Device caps.** Served by `list-devices` (registry-backed, wired to
  `DeviceRegistry`). Not duplicated in `get-capabilities`. A DV-timings receiver's
  `caps[]` carries the signal it is CURRENTLY carrying, not the driver's range
  bounds — see "DV-TIMINGS RECEIVERS".
- **Tier 3 — Encoder caps.** Per-board `bitrate_range` (`RangeInclusive<u32>`),
  supported codecs, and `supported_source_kinds` expressed in the VideoSource-id
  string space (`hdmi`, `libuvch264`, `usb_mjpeg`, `v4l_mjpeg`, `camlink`, `rtmp`,
  `srt`, `test`). `usb_mjpeg` and `v4l_mjpeg` both map to `InputKind::Mjpeg`
  (many-to-one). Generic H.265 is offered with a "software encode — high CPU"
  warning badge.

The additive `encoders[]` block is the per-codec engine truth consumed by CeraUI:
`codec`, maximum pixel resolution, maximum whole framerate, normalized raw input
`formats`, and `gates."4k60"`. Item 28 qualifies H.264 High and H.265 Main 8-bit
on Orange Pi 5 Plus at 3840×2160 / 60000/1001 through Sony FX30 → `snps_hdmirx`
NV16 → NV12. Those gates are `measured` only when the existing device-tree probe
finds the exact `xunlong,orangepi-5-plus` compatible on the RK3588 platform.
Rock, unknown identities and other platforms remain `untested`; a platform
override alone is not board evidence. `max_framerate=60` remains a ceiling, not
proof of exact 60/1. The golden and evidence limits live in
[`docs/notes/4k60-qualification.md`](docs/notes/4k60-qualification.md); see also
[`hardware-validation.md` §3.7](docs/notes/hardware-validation.md) for the
underlying board drill. Unsupported requested codecs use the ParamsInvalid prefix
`codec-unsupported`; an explicit capture mode absent from the selected device's
media-type ladder uses `input-format-unsupported` and names the format.

### SOURCE-ID VOCABULARY (advertise ⇒ accept) [EXISTS]

**An id this engine ADVERTISES must be an id this engine ACCEPTS.** These are two
different code paths that were free to drift, and did:

| Stage | Table | Spelling |
|-------|-------|----------|
| advertise (`get-capabilities` `sources[].id`) | `cerastream-hal/src/source_kinds.rs` `*_SOURCE_KINDS` | `libuvch264`, `rtmp`, `srt`, `test` |
| accept (`start.pipeline`) | `SourceKind::as_str` (`cerastream-core/src/graph/spec.rs`) | `libuvc_h264`, `rtmp_localhost`, `srt_port_4000`, `test_pattern` |

`Engine::capabilities_impl` (`engine/devices.rs`) copies `VideoSourceDescriptor::id`
onto the wire verbatim, and CeraUI builds its offered-pipeline registry from those
ids and echoes the operator's pick straight back as `start.pipeline` — it never
renames. So the HAL spelling IS the wire contract, and
`source_kind_from_pipeline` matching only `as_str` meant the engine rejected its
own advertised vocabulary with `unknown pipeline id '<id>'` (`-32602`) before ever
opening a device. Live impact: every UVC-H.264/H.265 camera and both network
ingests were unstartable on jetson, n100, and rk3588 (8 board/id pairs; `generic`
was unaffected — it offers only already-matching ids).

Bridged by `HAL_SOURCE_ID_ALIASES` (`engine/hardware.rs`), checked in
`source_kind_from_pipeline` after `TEST_PATTERN_ALIASES` and before the `as_str`
scan. Additive — canonical spellings keep resolving unchanged.

`test` needs no alias row: `TEST_PATTERN_ALIASES` already carried it, which is why
the test pattern was the one HAL id that always worked.

**There is no `libuvch265` wire id.** CeraUI maps BOTH device kinds `uvc_h264` and
`uvc_h265` to the single pipeline id `libuvch264`; the engine then picks the
capture codec matching the requested output inside `libuvc_matched_kind`
(`engine/capture.rs`). `SourceKind::UvcH265` / `libuvc_h265` is reachable only
through the canonical spelling (`dump-pipeline`, golden fixtures), never from
CeraUI.

Drift is now a test failure, not a field report:
`every_advertised_source_id_is_accepted_by_start` (`engine/tests/general.rs`) walks
all four HAL boards and asserts each advertised id resolves — through both
`source_kind_from_pipeline` and the production entry point
`capture_intent_from_pipeline` — to the expected `SourceKind`, reporting every
mismatch at once. Three companion tests pin the table from the other sides (no
stale rows, no redundant alias rows, canonical spellings still resolve).

### DV-TIMINGS RECEIVERS [EXISTS]

A fixed-mode camera answers `VIDIOC_ENUM_FRAMESIZES` / `VIDIOC_ENUM_FRAMEINTERVALS`
with its discrete modes, and GStreamer's v4l2 provider turns those into fixed caps.
An HDMI **receiver** cannot — its mode is whatever the cable carries — so on
`rk_hdmirx` both ioctls fail and the provider falls back to the driver's declared
`[min, max]` bounds. What used to reach the wire was therefore not modes at all:

```
video/x-raw  32768x32768  framerate 0/1  |  2147483647/1
video/x-raw  1920x1080    framerate 0/1  |  2147483647/1
```

CeraUI snaps a cap's resolution DOWN to a rung and its framerate to a rung within
0.01 fps, so `32768x32768` became a `2160p` ceiling while `0/1` and `2147483647/1`
matched no framerate rung at all — the operator saw `Device max: 4K (3840×2160) · —`
with the FPS control `aria-invalid`. **Range bounds are not modes.** Never report
them as such.

`VIDIOC_QUERY_DV_TIMINGS` is the only ioctl that answers what the ranges cannot
(`VIDIOC_G_PARM` also fails on `rk_hdmirx`), and it is fast enough to run per
`list-devices` — ~1 ms, measured on the board. `sources::dv_timings` owns it:

| Probe outcome | Projection |
|---|---|
| `Locked(mode)` | the degenerate entries collapse to ONE entry per media type carrying the real mode; frame rate snapped to the canonical fraction (`60000/1001` for 59.94) when within 0.05 fps, else reported as the exact reduced measurement |
| `NoSignal` (`ENOLINK`/`ENOLCK`/`ERANGE`) | the degenerate entries are DROPPED — a receiver with nothing plugged in has no modes, which feeds Todo 35's signal-less/degraded path instead of a broken empty-framerate control |
| `Unsupported` (`ENODATA`/`ENOTTY`, or the node will not open) | nothing changes; a UVC camera keeps exactly the caps it enumerated |

The probe is gated on `any_degenerate` — a device with honest discrete caps is never
opened. Entries that are already real modes are always preserved, so a device mixing
discrete and range caps keeps everything it can legitimately report.

## HDMI-RX EDID PROFILES ARE A TRANSACTION (2026-09-05) [EXISTS — code only, unrun on a board]

A receiver's EDID is what it *advertises*, so rewriting it is how an operator tells
a marginal source to stop offering a mode the cable cannot carry. Two named
profiles are offered — `full` (everything the receiver can take) and
`robust-4k60` (the trimmed, link-margin-friendly list) — through the additive
`hdmirx.setEdidProfile` method.

**The operator picks a POLICY, never a blob.** An EDID is a checksummed 256-byte
structure whose contents belong to the device, so a free-form `edid` field on the
wire could only ever be a way to brick a receiver. The engine owns the bytes;
`writer::profile_blob` is the single place they are spelled.

**Writing it retrains the link, which is why it is a transaction and not a
property write.** Six steps, and the ORDER is the contract:

1. **Refuse while any capture leg is live.** `Engine::capture_active` is a session
   in any non-idle state OR the idle preview leg holding a device — the same union
   `list-devices` uses, because the idle preview opens capture hardware exactly as
   a streaming leg does.
2. **Map the driver's own `-EBUSY` onto the SAME typed refusal.** A parallel kernel
   change makes `VIDIOC_S_EDID` answer `-EBUSY` while the vb2 queue is streaming.
   That is a belt-and-braces net under step 1, and it must be INDISTINGUISHABLE
   from it on the wire: both are `cerastream.params.invalid` prefixed
   `capture-active`, because the operator's remedy is identical either way. A raw
   errno never reaches a caller.
3. **Write, then read back and compare BYTE-FOR-BYTE.** A driver that accepts the
   ioctl and stores something else is the failure this exists to catch.
4. **Persist atomically only after that compare passes** — temp file + `rename` at
   `/data/ceralive/hdmirx.conf`, key `hdmirx.edid_profile`.
5. **Restore the previous profile and persist nothing when it fails.** A persist
   failure ALSO rolls back: hardware and persisted state disagreeing is worse than
   not switching, because the next boot re-asserts the old profile over a receiver
   already carrying the new one.
6. **Re-enumerate the projection only after the link settles.** `settle` polls
   `probe_dv_timings` on the receiver's node until `Locked` (HPD relock) or the
   3 000 ms bound elapses, then reports `relocked` / `no-signal` / `unknown` and
   the caller reads `list_devices_result()`. The pre-switch mode list is stale by
   construction, so it is never what a client receives.

**Two rules a change here must not break.** The hardware write goes through the
`EdidWriter` trait — production is the libc `VIDIOC_S_EDID`/`VIDIOC_G_EDID` leaf,
tests are a fake, and no test may ever open a real node. And the refreshed device
list rides the RESULT, not a `device` event: `DeviceChange` has only
`Added`/`Removed`, an older binding validates that enum as CLOSED, and adding a
member to push a refresh would make such a consumer drop the whole event — the
same closed-enum hazard schema `0.12.0` recorded for `ProcessErrorCode`.

**The persisted document is read FAIL-SOFT.** Absent, oversized (past a 64 KiB
cap), unparseable, or naming an unknown value all degrade to `full`. A device must
boot with a working receiver, not refuse to start over a corrupt state file.

Schema `0.17.0`; bindings package prepared as `2026.9.5`, **no tag and no publish
performed**. Board status: the transaction, both refusal mechanisms, the restore
path and the config parser are covered by nine tests against a fake writer
(`engine/tests/hdmirx.rs`) plus a dispatch snapshot pair — but **no real receiver
has executed a profile switch**, and the two blobs in `writer::profile_blob` are
deterministic PLACEHOLDERS, not the real mode advertisements. Swapping in the real
bytes changes that one function and nothing else.

## DELIVERABLE MODES (UVC cameras)

A second, independent narrowing runs after DV timings, in the same
`devices.rs::current_modes` seam. It exists because **a UVC camera's advertised
ladder is not a promise either**.

The DJI Osmo Pocket 3 advertises `3840x2160` at 60, 50 and 48 fps and streams none
of them. `gstlibuvch264src` carries a `2ca3:0023` quirk row
(`max_pixel_rate = 248832000`, i.e. 3840×2160×30) whose `negotiate()` refuses all
three. That exclusion used to live ONLY inside the element, so discovery walked the
raw v4l2 ladder and `list-devices` advertised the phantom rates — an operator
selected `2160p50` and got twelve `Unable to negotiate common caps` and no stream
(board `192.168.78.131`, 2026-07-30).

`sources::deliverable` closes the split by asking the capture element itself:

| Verdict | Projection |
|---|---|
| `Accepted(verdict)` | each media type the verdict JUDGED is replaced by the element's filtered ladder for THAT media type, at the position of its first advertised entry; every other media type passes through untouched |
| `Unknown` | nothing changes — the advertised ladder stands |

**A verdict is SCOPED, and that is what keeps the modes honest per media type.**
`DeliverableVerdict` pairs the element's answer with the media types it was ASKED
about, and `refine_deliverable` rewrites only those. A whole-list replacement
cannot express that: it deletes every ladder the element never judged, which on
the Osmo is its ENTIRE 13-mode MJPEG ladder. Three properties follow structurally
rather than by review:

* an H.264 quirk can never subtract (or add) an MJPEG mode — the media types are
  independent ladders on one node, selected by `VIDIOC_S_FMT` pixelformat;
* an answer naming a media type outside its scope is dropped at construction, so
  a buggy element cannot inject phantom MJPEG modes from an H.264-path probe;
* a media type that WAS in scope but the element answered nothing for keeps its
  advertised ladder — the module's "one mode too many beats zero" asymmetry,
  applied per media type instead of once for the whole device.

Board-measured on the shipping Osmo (`2ca3:0023`, 2026-07-31): the v4l2 node
advertises 13 MJPEG modes and 16 H.264 modes, differing by exactly
`3840x2160@60/50/48` — present under H.264, absent under MJPEG. The live engine's
`list-devices` reports 13 and 13: the quirk removed those three H.264 rates and
touched the MJPEG ladder not at all.

`probe_deliverable_modes` instantiates `libuvch264src` and emits its
`filter-deliverable-caps` action signal with the advertised caps plus the device's
USB vid:pid. It **never opens the camera**: the signal is pure caps arithmetic. This
is not optional politeness — opening a UVC device through libuvc detaches
`uvcvideo` and destroys `/dev/videoN` for 0.4–2.0 s, which is its own tracked
defect. The signal is looked up before it is emitted, so a board running an older
plugin degrades to `Unknown` rather than aborting enumeration.

Only `video/x-h264` and `video/x-h265` are in scope — the media types that element
negotiates. MJPEG and raw are reached through `v4l2src` and are never filtered by a
quirk that describes the H.264 path.

Both probes are INJECTED into `map_devices_with` so the whole wire projection is
deterministic with no capture hardware AND no installed GStreamer plugin present.

**SRT latency control (additive).** `get-capabilities` carries an additive optional
`latency_range { min, default, max }` (ms: `100 / 1500 / 5000`, constants in
`crates/cerastream-ipc/src/constants.rs`) — a **continuous** device-side control
(NOT discrete buckets) CeraUI renders as a slider. `start.srt.latency_ms` (and
`reload-config.srt.latency_ms`) drives `SRTO_LATENCY`, set once at connect time in
`crates/cerastream-transport/src/srt.rs::set_latency_flag` — **apply-on-reconnect,
never a live mid-stream mutation** (a reconnect re-enters the connect path with the
new value). When `start.srt.latency_max_ms` (a receiver-advertised ceiling) is set,
`TransportConfig::resolve_latency` clamps the request down to it before the
sockopt and reports the clamp. Both `latency_max_ms` and `latency_range` are
additive-optional; legacy producers/callers omit them.

**SRT FEC encode (additive, capability-gated).** `get-capabilities` carries an
additive optional `fec_capable: bool` (now `Some(true)` — the engine offers FEC
encode). FEC is **device-side and sender-gated**:
`start.srt.fec` carries the sender full-config string (default canonical
`fec,layout:staircase,rows:10,cols:10,arq:onreq`, `DEFAULT_FEC_CONFIG` in
`crates/cerastream-ipc/src/constants.rs`), set on the egress socket's
`SRTO_PACKETFILTER` in `crates/cerastream-transport/src/srt.rs::set_fec_filter`
on (re)connect. **G2 guardrail:** the filter is applied ONLY when
`start.srt.receiver_supports_fec` is `true` — the device is the SRT initiator, so
a packet filter against an unknown/manual receiver risks a hard `SRT_REJ_FILTER`
reject (a filter-config conflict, proved one-sided in srtla Todo 7). When FEC is
applied, `TransportConfig::effective_payload_size` reduces `SRTO_PAYLOADSIZE` (and
the `srt_send` chunk size) to the largest whole-TS payload that leaves room for the
FEC extra header (extraSize 4×32-bit = 16 bytes). `fec`, `receiver_supports_fec`,
and `fec_capable` are all additive-optional; legacy producers/callers omit them.

**SRT receive profiles (additive).** `get-capabilities` carries an additive
optional `supported_profiles: string[]` (the v1 preset catalog — `balanced`,
`low-latency`, `resilient`, `classic`, `low-latency-fec`, from
`SUPPORTED_PROFILES` in `crates/cerastream-ipc/src/constants.rs`) plus a
`profile_catalog_version` semver (`PROFILE_CATALOG_VERSION`, `1.0.0`). A profile is
a named preset CeraUI expands to an SRT/bitrate config; the resolver and the Stream
Tuning card gate which presets they show on these. The active preset the running
stream is under is echoed on the `status` event as `active_profile` (sourced from
`start.pipeline`), emitted on the streaming status at start and on reconnect/drain
resume. `supported_profiles`, `profile_catalog_version`, and `active_profile` are
all additive-optional; legacy producers/callers omit them.

**`InputKind::UvcH265` [PARTIAL]** — added to `crates/cerastream-core/src/sources/spec.rs`.
Reuses the dual-codec `libuvch264src` element (negotiated to `video/x-h265`), parses
with `h265parse`, decodes with the platform decoder, and re-encodes with the board's
existing H.265 encoder. Hardware validation: see
[`docs/notes/hardware-validation.md`](docs/notes/hardware-validation.md) §3.4.

**Decklink gap (tracked follow-up).** There is no `InputKind::Decklink` variant, no
pipeline builder, and no HAL profile entry for Decklink capture. Decklink is NOT
listed in `get-capabilities` and must not be documented as a supported source. The
n100 parity baseline is adjusted to exclude Decklink. Tracked follow-up: Restore
Decklink capture in cerastream (add `InputKind::Decklink`, builder, and HAL profile
entry). See also [`docs/notes/hardware-validation.md`](docs/notes/hardware-validation.md).

## SAME-CODEC PASSTHROUGH (Todo 16) [EXISTS]

A same-codec passthrough graph muxes a compressed UVC capture straight into the
program with **no decoder and no encoder** — `source → h26xparse(config-interval=-1)
→ queue → mpegtsmux → appsink` (`graph::build_passthrough`). It replaces today's
mandatory decode→re-encode for the H.264-device→H.264-output (and H.265→H.265) case.
Two coordinated layers plus a schema contract:

- **(A) Codec-matched capture** — for the dual-codec `libuvch264src` device the
  engine picks the capture format matching the requested output codec
  (`libuvc_matched_kind`): output H.265 + device offers H.265 ⇒ capture H.265; output
  H.264 + device offers H.264 ⇒ capture H.264. This eliminates a CROSS-codec transcode
  and enables passthrough. When the device offers only one compressed codec, that one
  is used (a genuine cross-codec transcode if it differs from the output).
- **(B) Passthrough SESSION MODE** — a real `SessionMode { Transcode | Passthrough }`
  (`Session::mode`). In `Passthrough`: the encoder handle is `None`, there is no
  `fallbackswitch`/test-pattern fallback leg (a source failure was a typed session
  error, never a silent pattern switch — **superseded 2026-09-23, host-verified:**
  the source, parser and queue are named `passthrough:<input_id>:<n>`, an
  attributed failure of the session's own input runs an internal transition to a
  transcode session with `video_passthrough` off whose zero-playable start admits
  the black standby leg, `capture.suspension.kind = passthrough_source_absent`,
  and the same input committed and stable for 3 s resumes passthrough; a resume
  whose realized mode is transcode is a FAILED resume, three failures leave the
  transcode session suspended with one notice; an unattributable error still
  surfaces; see "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS" §3), the
  adaptive-bitrate thread is NOT started while the
  BUS watch (error/EOS) IS (`spawn_threads` split), every `switch-input` fails with the
  ONE machine-stable typed reason `passthrough-restart-required`, `set-bitrate` and any
  bitrate-bearing `reload-config` return the typed non-applied result
  (`bitrate_control: "source-fixed"` + `reason: "passthrough"`), and streaming preview
  is unavailable (no encoder to tap) — the preview server reports `passthrough-active`.
- **(C) Passthrough↔adaptive-bitrate policy** — config `video_passthrough:
  "auto"|"force"|"off"` on `start` (additive; absent ⇒ `auto`). `auto` = passthrough
  ONLY when adaptive bonded bitrate is inactive (fixed-bitrate session) AND eligibility
  holds; with adaptive active it RESOLVES TO TRANSCODE (codec-matched, same-codec).
  `force` = passthrough whenever eligible, else the stream start FAILS TYPED
  (`cerastream.params.invalid` naming the reason) — never a silent transcode. `off` =
  always transcode. Eligibility gates (`static_passthrough_eligibility` + the
  `decide_passthrough` matrix): same codec, overlay off, requested caps ⊆ device caps,
  compressed UVC kind, AND a MEASURED keyframe-cadence preflight — static caps cannot
  authorize passthrough, so `probe_gop` runs a bounded (≤4 s) parse-only capture and
  classifies ELIGIBLE (keyframe interval ≤ 2 s) / INELIGIBLE (`gop-too-long`) /
  UNKNOWN (`gop-unknown`), fail-closed. `auto` × {ineligible,unknown} ⇒ transcode
  (logged); `force` × {ineligible,unknown} ⇒ typed start failure naming the reason;
  `off` ⇒ probe not run. Probe duration + outcome are reported in `active_encode`.
- **Schema (additive, 0.5.0)** — `start.video_passthrough`; `active_encode.passthrough`
  + `gop_probe_outcome` + `gop_probe_ms`; `set-bitrate`/`reload-config` result
  `bitrate_control` + `reason`; `get-capabilities.features` (fail-closed negotiation —
  `video-passthrough` was the SOLE token at 0.5.0; the set has since grown additively
  to `ENGINE_FEATURES = ["video-passthrough", "input-mode", "audio-pcm-spec",
  "pipewire-capture"]`, and the last of those is emitted only when the running
  configuration supports it — see "PIPEWIRE CAPTURE IS A CONFIGURATION, SO ITS TOKEN
  IS TOO").
  MJPEG/raw/network graphs are UNCHANGED
  (decode+encode mandatory). The npm binding is committed but **NOT published**.

Anti-patterns: never passthrough with overlay on or a forced scale/rate change; never
let the adaptive-bitrate loop silently think it adapted during passthrough; never let
`force` silently transcode; never add elements to the MJPEG/raw graphs; do not
implement UVC XU bitrate control (the documented future unlock for adaptive passthrough
— gstlibuvch264src has no bitrate property today).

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
`@ceralive/cerastream` default of **10 000 ms** applies. A connect budget at or near
that deadline would make the CLIENT time out first on every failed connect, replacing
the real SRT reject reason with an opaque RPC timeout — strictly worse observability
than the bug being fixed. 6000 ms clears the floor and stays ~4 s inside the ceiling.

**Supervision cost is bounded.** `reconnect_tick` runs `Transport::start` synchronously
on the supervision thread (`crates/cerastream/src/run.rs`), so a dead sender can now
block that loop for up to 6 s instead of 3 s. That delays the watchdog ping (30 s
cadence) and SIGTERM observation by at most 6 s — far inside the unit's `WatchdogSec=90`.
The initial start path is unaffected: it already runs the connect on
`tokio::task::spawn_blocking` (`crates/cerastream/src/engine/lifecycle.rs`).

Regression lock: `connect_timeout_tests` in `srt_transport.rs` asserts both bounds on
the `SrtlaFeed` budget, that `Direct` still fails fast, and — via a real in-process
libsrt listener — reads `SRTO_CONNTIMEO` back off the live socket for each role.
Reverting the `set_flag` call makes that round-trip read 3000 ms and fail.

## CAPTURE-LEG BUS ERRORS (post-splice degrade, 2026-07-27) [EXISTS]

Todo 35 gave a capture leg two graceful paths: excluded at start when the pre-flight
probe finds no frame, and torn down mid-stream when its device VANISHES from the
hotplug registry. A leg that PASSES pre-flight, is spliced, and THEN fails had
neither, and that gap was hit on the board.

The pre-flight probe realizes a leg's spec into a throwaway pipeline and then
realizes the SAME spec again into the program graph (the deliberate double-open,
mirroring `probe_alsa_open` → `attach_device_audio`). A `v4l2src` can lose the
buffer-allocation race in that re-open window: `journalctl` recorded `Failed to
allocate a buffer … gst_v4l2src_create() … Internal data stream error … streaming
stopped, reason error (-5)` for `/dev/video0` seconds after it was declared playable.

`bus_loop` was the only handler, and it had no idea which leg an error came from and
no access to session state. So the operator got the raw GStreamer string as a generic
`CaptureVideoError` on a stream that was still healthy on its other leg — and, worse,
the leg never entered `Session::degraded_inputs`. That list is what `plan_rejoins`
iterates, and the hotplug teardown was its only writer; **an onboard HDMI-RX never
leaves the registry** (losing cable signal is not a device-vanish event), so nothing
could ever record it. The leg sat in an untracked limbo and every `switch-input` to it
answered `device not found` for ~90 s.

`engine/capture_rebind/bus_error.rs` unifies the two paths. It is a SUBMODULE of
`capture_rebind` on purpose: this is the same reconciliation that tick performs, with
a different trigger. `Session::degrade_capture_leg` is the single writer both share
(teardown + record in `degraded_inputs`); recovery is then the EXISTING rejoin
machinery, unchanged.

- **Attribution is by ELEMENT NAME.** Every capture-leg element is named
  `capleg:<leg-id>:<n>` (`bus_error::named_capture_leg_spec` — the single seam
  `realize_capture_leg_probed` resolves a spec through, so a leg cannot be probed or
  spliced unattributable). The names ride the `ElementSpec`, applied by
  `encode::make_from_spec` BEFORE the element is parented, because
  `gst_object_set_name` fails on a parented object. A bus message's `src` is walked up
  its ownership chain, so an error against a pad resolves to its element's leg — and
  the leg id in the name makes the raw log line self-describing too.
- **Name, not element identity — this is load-bearing.** A failing leg commonly posts
  a SECOND error (the source's own failure, then its queue's `Internal data stream
  error`), and a concurrent hotplug reconcile can tear the leg down between a message
  being posted and popped. In both cases the leg is already out of `Session::legs`;
  an identity match would miss it and republish the raw error, undoing the calm notice.
- **Fatal vs degradable** mirrors `plan_capture_start`: an unattributable error
  (encoder/mux/transport/audio) surfaces verbatim; an attributable one degrades ONLY
  while another capture leg is still live; the ONLY live capture leg surfaces
  (the only-source contract is unchanged — test-pattern legs never count, so a real
  capture is never silently reduced to colour bars); an already-degraded leg publishes
  nothing. `Surface` means what it always meant — publish and let the supervisor own
  teardown (ADR-0002); no new termination behaviour.
  **Superseded 2026-09-23 for the only-live-leg case in a transcode switching
  session.** That leg no longer surfaces: `plan_capture_loss` answers `Standby`,
  the session switches to the always-built black standby leg, the raw error is
  suppressed, the leg stays rejoinable and no supervisor teardown follows. The
  unattributable and already-degraded rows are unchanged. The decision now lives
  in `capture_resilience/loss_policy.rs` for all three triggers (bus error,
  vanish, HDMI source change); see "…STANDBY, SUSPENSIONS, INTERNAL TRANSITIONS"
  §1 and [`capture-leg-resilience.md` §9](docs/notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture).
- **Concurrency:** the bus thread now holds an `Arc<Mutex<Inner>>` — the SAME lock the
  run-loop ticks take — so a bus-error degrade and a `capture_rebind_tick` degrade are
  serialized and cannot double-process a leg. The lock covers decision + teardown +
  bookkeeping only; the notice is published after release, matching the ticks' shape.
- **Recovery bound (pre-existing, superseded 2026-09-23):** was governed by
  `REBIND_ATTEMPT_BUDGET` (5 probes per device, reset only on a successful rejoin).
  Those five are now the fast lane of `capture_resilience/recovery_lanes.rs`; the
  slow lane keeps probing for the whole session and resets only on a genuine
  registry add outside the self-release window ("…STANDBY, SUSPENSIONS, INTERNAL
  TRANSITIONS" §2).
- **Operator copy is a CeraUI concern.** CeraUI resolves the toast from the error
  `code` alone, and the calm notice reuses `CaptureVideoError`, so both still render
  the same string. What this fixes engine-side is that the alarming event is no longer
  EMITTED for a degradable leg. Splitting them on screen needs a CeraUI change.

Regression lock (`engine/tests/capture_resilience.rs`): the naming seam always stamps;
the production realize path is attributable from an element AND from a pad; a
post-splice error with a live peer degrades and suppresses the raw string; the
only-source error still surfaces and neither tears down nor degrades the leg; and a
bus-error-degraded leg rejoins through the untouched `capture_rebind_tick` with the
registry never changing. Each link fails red when its half of the fix is removed.

Policy record: [`docs/notes/capture-leg-resilience.md`](docs/notes/capture-leg-resilience.md) §6.

### CAPTURE-CAUSE TAXONOMY (schema 0.12.0) [EXISTS]

`LegReadiness` used to carry ONE failure variant, `SignalLess`, so an unplugged
receiver, a converter that could not negotiate the source's real offering, and a
device another process already owned were all reported to the operator as "no
signal". The RK3588 v7.2 converter regression is the middle case, and it surfaced
as `signal-less: /dev/video2` — which sent the investigation to the cable. The
variant is now `Unavailable(cause)`, and the old `SignalLess` maps to **`no_signal`**.

Classification is by the probe's BOUNDED OUTCOME
(`engine/capture.rs::classify_capture_probe_outcome`), never by string-matching a
GStreamer message:

| Probe outcome | Readiness |
|---|---|
| a sample arrived within the bound | `Playable` |
| bus error whose domain is `ResourceError::Busy` (EBUSY) | `device_busy` |
| any other bus error during start, `not-negotiated` included | `negotiation_failed` |
| never reached PLAYING, no bus error | `negotiation_failed` |
| reached PLAYING, no bus error, no sample in the bound | `no_signal` |

The DEGRADE DECISION is untouched — `plan_capture_start` still keys on "playable vs
not", so §1's degrade, §2's only-source `Fatal`, and all five pre-existing
capture-start assertions are byte-identical. Only the payload widened:
`CaptureStartPlan::{Degraded,Fatal}` carry `CaptureCauseEntry { device, cause }`
instead of a bare id.

Pre-flight failures now carry one of `negotiation_failed` / `no_signal` /
`device_busy` through both error surfaces. Runtime notices keep the existing
`capture_video_error` code and add optional `capture_cause`; start rejection keeps
`cerastream.params.invalid` and adds `error.data.capture_causes[]`. The TS client
retains the full data object on `CerastreamRpcError.data` and exposes
`captureCauses()`. This shape is deliberately field-additive: a 0.11.0 Zod object
strips the event field and RPC detail rather than rejecting the envelope. The CI
Rust job regenerates the IPC corpus and fails on a fixture diff, preventing a
serde/Zod change from landing with stale conformance bytes.

Policy record: [`docs/notes/capture-leg-resilience.md`](docs/notes/capture-leg-resilience.md)
§1 amendment (2026-09-01).

## RK3588 CAPTURE NORMALIZATION REQUIRES THE ISLAND [EXISTS]

The appsink-terminated capture probe has no downstream encoder pool. Its
`capture/probe_caps.rs` adapter requests explicit DMA-BUF output after RGA in a
cloned graph, so the converter creates its own pool. Source caps, software legs
and the original live graph remain unchanged; the installed MPP importer uses
plain caps for mappable DMA-BUFs. Probe success does not resolve the separate
live switch/tee allocation boundary. Mechanism and failing-first board regression:
[`docs/notes/capture-dmabuf-allocation.md`](docs/notes/capture-dmabuf-allocation.md).

The hardware-only `allocation_characterization` integration test separately
records direct-encoder, active/inactive switch and tee query proposals. The
closed preview valve adds a serialized-query refusal to the switch/tee barriers.
The session-owned `engine/allocation_router` now intercepts downstream ALLOCATION
on initial and newly requested switch sink pads, obtains a fresh program-encoder
proposal, and validates its complete pool/allocator/layout contract against a
fixed supported topology. It neither gates on valve state nor changes preview's
own allocation path. Teardown closes and drains the router before pipeline NULL.
Portable regressions and a short real-HDMI harness pass for both codecs with
preview valve toggles, but product qualification remains **PARTIAL**: the H.265
UI trial stalled after initial imported buffers and ended in watchdog termination.
Targeted tracing located that stall in program-appsink preroll. The authorized
follow-up fixes both causes: `PreviewLeg::from_pipeline` accepts a missing
`preview_convert` only in a linked direct caps→encoder shape, while preserving
the software converter in the idle gate; `engine/play_state.rs` requires actual
PLAYING with no pending transition within the existing five-second state wait.
An unfinished `Ok(Async)` fails through the normal start rollback instead of
reporting streaming. Seven new regressions pass. The next real H.265 trial
reached completed PLAYING and delivered 13.947256 seconds of receiver media,
then failed on the SRT/receiver path. The follow-up ran the unchanged candidate
through both real UI codec trials with a receiver explicitly using the packaged
host libsrt: H.265 delivered 3.663 Mbit/s over 64.118 seconds and H.264 delivered
3.730 Mbit/s over 64.100 seconds, with continuous receiver byte growth. Both
bounded receiver gates now pass. The earlier cutoff remains unexplained: the
old-library negative control also delivered 37.82 seconds, so neither a product
fix nor a proven receiver-library root cause is claimed. The owner explicitly
accepts that cutoff observation as non-blocking for release preparation; it
remains flagged rather than attributed to a proven cause. Cargo version
`2026.9.2` is prepared, not yet a publication claim.
SMPTE starvation now reproduces locally with synthetic sources: frame-count PTS
lags the switch's output floor under slow generation. `pipeline::build_leg`
timestamps completed synthetic frames from the pipeline clock before videorate;
capture timestamps and allocation routing remain unchanged. Four portable
regressions cover both patterns, round-trip switching and shared pixel memory.
Hardware confirmation is still outstanding; the original ignored hand-built
hardware fixture does not consume this production-builder fix. See
[`docs/notes/synthetic-fallback-timing.md`](docs/notes/synthetic-fallback-timing.md)
for pinned-source mechanics and reproduction, and the allocation note for the
earlier independent fixes and board evidence.

HDMI-RX first uses `engine/capture/hdmirx.rs` and its `node`/`color` modules to
build capture caps from QUERY_DV_TIMINGS dimensions/rate and G_FMT pixel format,
field mode and color metadata. This read-only preflight runs BEFORE graph
construction: applied G_FMT dimensions may still be the boot-time 640×480 default
and MUST NOT be required to match the queried mode. Stock `v4l2src` owns applying
the timings during negotiation; the engine must not duplicate that with a timing
SET ioctl or a writable probe open. The later appsink-terminated PLAYING probe
still decides actual frame readiness. `DvProbe::Unsupported`, unsupported format
layouts and ordinary I/O failures retain `NegotiationFailed`; no signal and busy
retain their distinct causes. Node tests exercise stale VGA versus queried 4K59.94
through the actual capture-caps builder without opening hardware.
Exact-target progressive
NV12 bypasses conversion; geometry/rate mismatch or requested transforms keep
RGA, as do NV16 and BGR24. NV24 is `unsupported-format`; field-bearing input is
`interlaced-unsupported` before activation. Auto and explicit raw selection retain
the physical receiver identity rather than bypassing this policy as Camlink.

All four V4L2 color fields reach input/output caps property writes and the existing
MPP caps-to-VUI contract; DVI defaults RGB/full range. An output range is a claim
about what the converter WRITES, not a copy of the source: a YUV target carries the
source range, while the composition secondary's `BGRA` — the only RGB output caps
this builder emits — always declares full range, because librga has no
limited-range RGB destination. Reusing the source range there made `rgaconvert`
refuse the leg outright (F2). The fork DOES wire caps into its im2d CSC request
(`gst_mpp_rga_request_set_colorimetry`, present since `1.14.4+ceralive.2`) and
constrains negotiation with it; converted-pixel correctness remains a separate
hardware question. Capture is 8-bit SDR only; mainline has no
HDCP support and a protected source reports generic no-signal.

`capture_rebind/source_change.rs` retains nonblocking source-event subscriptions
in the existing rebind context. SOURCE_CHANGE, including color-only changes,
resets the receiver's attempt budget and uses the same teardown/rejoin contract.
The bus-error router checks pending source events too; refused rebuilds preserve
their typed causes. Unpublished schema 0.17.0 gains `unsupported-format`,
`interlaced-unsupported`, `source-changed` on existing capture-cause surfaces.
Tests: `engine/tests/hdmirx_formats.rs`. Full limits and follow-up:
`docs/notes/hdmirx-negotiation.md`.

**That trigger never fired on a board, because an empty V4L2 event queue answers
`-ENOENT` and not `EWOULDBLOCK` (2026-09-19).** `SourceChanges::take_changed`
accepted only `ErrorKind::WouldBlock` as "nothing pending" and returned `Err` for
everything else, and `reconcile_source_changes` retires a watch on `Err`. But a
non-blocking `VIDIOC_DQEVENT` against an empty queue answers `-ENOENT`:
`drivers/media/v4l2-core/v4l2-event.c::__v4l2_event_dequeue()` opens with
`if (list_empty(&fh->available)) return -ENOENT;`, and `v4l2_event_dequeue()`'s own
blocking wrapper loops `while (ret == -ENOENT)` around it — which is what makes
`-ENOENT` the benign empty answer rather than a fault. The subscription always
succeeded (`subscription unavailable` count over three days: 0); it was the FIRST
`VIDIOC_DQEVENT` of every session that killed the watch, seconds after start, and
production journals from a released build carry **303 such retirements over three
days**, including during the original physical-unplug reproduction. `-ENOENT` is now
accepted alongside `WouldBlock`, scoped to an error from that one ioctl on an fd the
type already owns — a device that genuinely vanishes under an open fd answers
`ENODEV`, and `subscribe`'s own failures never reach the drain, so a real fault still
retires the watch. **What this restores, and what it does not:** with the watch dead
a returning cable could not reset the receiver's attempt budget, so recovery rested
entirely on the rejoin loop under `REBIND_ATTEMPT_BUDGET = 5` — roughly 1-3.5 s of
cable-out time at the 200 ms tick and 500 ms probe timeout, and the HDMI-RX node never
leaves the registry on signal loss so every tick burns an attempt. A realistic camera
swap outlasted that and left the primary permanently degraded. It does NOT make the
stream keep producing output DURING the swap; secondary-only fallback while the primary
is absent is a separate, larger change. Host-verified against a stubbed ioctl layer
with a non-vacuity control (`ENODEV`/`EBADF`/`EINVAL`/`EIO` still retire); no board ran
this fix. Tests: `engine/capture/hdmirx/node.rs`; record:
[`docs/notes/capture-leg-resilience.md`](docs/notes/capture-leg-resilience.md).

The island's first-party `rgaconvert` is the sole capture converter. Selection
uses `graph::properties::preflight_element`, including its NULL→READY transition, so
factory registration alone never claims librga availability: the element's own
`/dev/rga` driver/version trial must pass.

The image handover compatibility path is retired (P7-CONVERTER). The READY trial
lives in `engine/converter_preflight.rs`; V4L2 M2M enumeration, converter identity
selection and the RGA2 fallback are deleted. Source `io-mode=dmabuf` and NV12
normalization remain. If the declared converter cannot activate, capture-leg readiness is
`Unavailable(NoSiliconConverter)`. The ordinary degrade/fatal policy then carries
`capture_causes[].cause = "no_silicon_converter"` through the existing typed
`cerastream.params.invalid` start failure. No RK3588 branch selects `videoconvert`.

The retired NV16M advertisement guard belonged to mainline RGA3 and is obsolete by
construction once the island's `multi_rga` owns conversion. The historical failure
and receiver format facts remain in
[`docs/notes/hdmirx-negotiation.md`](docs/notes/hdmirx-negotiation.md). The separate
program `mpp_tap` is unchanged.

`get-capabilities.platform.converter` now reports `librga` or `none`.
The wire enum retains `v4l2-rga2` for compatibility with older producers;
no schema or binding version changes. Absence still means a legacy emitter.
`SOFTWARE_I420` remains the unchanged default for every other platform.

The builder uses declared `mppvideodec` / `mppjpegdec` without decoder size/format
heuristics. Missing installed MPP factories return `NoCandidates`, never another
decoder. Static SRT uses `tsdemux` and explicit AAC decode (`aacparse → avdec_aac`);
runtime RTMP/SRT use caps-selected parsers and the same required video declarations.
Runtime SRT retains its existing `srtsrc` URI; the historical whole-program
builder retains its UDP endpoint. Neither path uses an RK3588 `decodebin` fallback.

The RK3588 profile's encoder bitrate writes also require the image's
`gstreamer1.0-rockchip-ceralive` fork: its `mpp*` encoder exposes the GObject
property `bitrate`, unlike stock Radxa `gstreamer1.0-rockchip1`, which exposes
`bps`. This is an image-layer, board-agnostic packaging requirement rather than an
apt `Depends` relationship. A stock-package mismatch formerly panicked
(`property 'bps' of type 'GstMppH264Enc' not found`); the checked initial bitrate
write now rejects a missing or non-writable property through the existing typed
engine build error. It does not substitute a property name or change HAL scaling.

## RK3588 COMPOSITION IS A DISTINCT SESSION MODE [EXISTS]

`change-config.composition: null` now represents an explicit disable; omission
still preserves the mode. Disable uses the existing bounded replacement and
rollback transaction, never a property write. The nullable Zod/serde contract
is prepared for bindings **2026.9.8**. Before consumer merge, publish
`bindings-v2026.9.8` and verify its registry artifact. The npm package carries no
Rust binary; device engine delivery is separate. OPi evidence and the related
pre-videorate allocation correction:
[`docs/notes/composition-lifecycle.md`](docs/notes/composition-lifecycle.md).

`start.composition = { secondary_input_id, layout, alpha? }` selects a two-leg
transcode graph instead of the default switching graph. Both device ids resolve
through the same `DiscoveredDevice` → `InputKind` → `SourceSpec` →
`build_capture_leg` path as ordinary capture. The primary normalizes to progressive
NV12 DMA-BUF for `sink_0`; the secondary normalizes to progressive BGRA DMA-BUF for
`sink_1`, matching the fork's asymmetric NV12-accumulator/BGRA-overlay contract.
`rgacompositor` then feeds the unchanged queue → encoder → parser → MPEG-TS mux →
appsink tail, so the preview tap and MPP direct-import decision still see native
NV12 DMA-BUF.

The mode is RK3588-only and fail-closed. `get-capabilities.features` includes
`"composition"` only when `graph::properties::preflight_element` drives a real
`rgacompositor` through NULL→READY successfully AND two distinct eligible video
device ids are present (or a composition session is already active). Eligibility
uses `capture_family_from_caps`, the same family resolver as `CaptureIntent::Auto`:
audio, capless metadata nodes and unsupported media types do not count. Presence
uses `Engine::present_devices`, shared with `list-devices`, including session-held
and idle-preview-held libuvc devices with their retained mode ladders.

The token is an offering snapshot, not a readiness or session-health verdict.
A present receiver may have no current signal; only the capture probe establishes
PLAYING with samples. An active composition retains the token when its secondary
degrades or disappears, so consumers do not clear a running configuration as
unsupported residue. Its existing degraded-input notices and bounded recovery
remain authoritative. Re-read capabilities after inventory changes; do not cache
the token as a permanent platform fact. No device is opened to test pair eligibility.
A requested session without that trial returns `cerastream.params.invalid` with
`capture_causes[].cause = "composition-unsupported"`. An unknown or duplicate
secondary id returns `"secondary-unavailable"`.

`change-config.composition` carries the complete object. On an already-composed
session, a layout/alpha-only change writes `layout` on the running element and
`alpha` on `sink_1`; it does not replace the pipeline. A changed secondary id runs
through the existing capture-leg probe/realize/rebind path. Releasing `sink_1` on
secondary loss leaves the compositor on its primary-only passthrough behavior, and
the same bounded rejoin loop restores that exact leg. `sink_1` is an overlay, never
a substitute program source, so a primary loss is never covered by the secondary
INSIDE the composition graph — as of 2026-09-19 it is no longer FATAL ("A
COMPOSITION PRIMARY LOSS IS ONE FAULT" below). **Suspend continuity (2026-09-23,
host-verified):** a primary loss latches `CompositionSession::mark_down`
(unchanged since before todo 11) and the compositor genuinely stops
aggregating for the length of that latch — this is a real, visible output
freeze, not covered by any in-graph fallback. If the primary has not rejoined
within `COMPOSITION_SUSPEND_GRACE_MS` (2 s) the engine runs an internal
transition to a secondary-only switching session (`capture.suspension.kind =
composition_primary_absent`); a primary committed and stable for 3 s resumes
the configured PiP, with three bounded resume attempts. The primary's resume
identity is the operator's explicit `input_id`, so an auto-resolved primary
suspends but does not resume. A genuine compositor-origin refusal takes the
same down latch. **An earlier in-graph black floor design (todo 11a) that kept
the picture black-with-overlay during this window instead of freezing it was
reverted at todo 17** — its board-verification row was OWED with no board
access, and the plan's own floor decision rule requires removing an
OWED-or-failed floor; see `docs/notes/capture-leg-resilience.md` §11 for the
dated supersession record. Neither the freeze-then-suspend mechanism nor a
resume has run against a real `rgacompositor`; the host stands in with
`fallbackswitch`. See "…STANDBY, SUSPENSIONS, INTERNAL
TRANSITIONS" §3. The default no-composition path and its `fallbackswitch`
semantics are unchanged. Schema `0.14.0`; bindings
package prepared as `2026.9.3` for tag `bindings-v2026.9.3` after merge.

## THE SECONDARY'S SESSION RATE IS A CEILING, NOT A PIN (2026-09-22) [EXISTS — board-verified on an Orange Pi 5+]

A 4K59.94 composition never opened its secondary. An HDMI primary at
`3840x2160@60000/1001` plus a real Logitech BRIO reported
`capture_cause: negotiation_failed` on `/dev/video1` on every run and at every
geometry, while 30 fps sessions composed both legs fine. Two earlier passes
mis-located it — the first blamed the BRIO's raw-family 30 fps ceiling, the
second wrote an open framerate RANGE onto the secondary's OUTPUT capsfilter
(`cerastream#204`) and reproduced the failure byte-identically on real silicon.

**The refusal is at the SOURCE, upstream of everything either of those touched.**
`resolve_input_kind` builds the secondary's `InputKind` from the SESSION
overrides, so `SourceSpec::build` emits a capsfilter directly downstream of
`v4l2src` demanding `image/jpeg,width=3840,height=2160,framerate=60000/1001`.
Read off the live engine with `GST_DEBUG=2,v4l2:5`, the probe's own element
answers:

```
<v4l2src2:src> probed caps: … image/jpeg, width={ 4096, 3840 }, height=2160,
    framerate={ 30/1, 24/1, 20/1, 15/1, 10/1, 15/2, 5/1 }
<v4l2src2> error: streaming stopped, reason not-negotiated (-4)
```

The BRIO advertises **no `60000/1001` at any geometry** — `v4l2-ctl` finds zero
59.94 intervals on the whole device — and it refuses 0.17 s into the probe, not
at the 2 s bound. `videorate` sits AFTER that capsfilter and never gets to absorb
anything, which is why an open output range could not help: the constraint it
removed was never the binding one.

`capture::source_mode::resolve_source_mode` makes the session rate and resolution
**ceilings** for that leg: the highest advertised rate at a chosen geometry and
the highest advertised geometry no larger than the session's. A
camera advertising the session rate keeps byte-identical caps, the chosen rate is
never ABOVE the session's (so a secondary can never cost more capture bandwidth
than before), and a device advertising nothing usable keeps the session rate so
the operator still gets the honest refusal.

This pure classifier has five verdicts: `Native`, `Retimed`, `Rescaled`,
`RetimedRescaled`, and `Unusable`. Composition applies BOTH selected axes only
to the secondary source; the primary and pinned compositor output stay at the
session mode. A width-list caps structure (the BRIO's `{4096,3840}`) has no
scalar width in `CapsEntry`, but retains its known height and frame-rate list;
the classifier keeps the session geometry at that height and judges its rate
device-wide. A genuinely 1080p-max ladder instead selects 1080p under a 2160p
session. Missing/unusable media-family evidence keeps the original session
values so the existing negotiation failure remains visible. Host-only tests
cover the mode matrix; this extension has no new board receipt. See
[`docs/notes/source-mode-ceiling.md`](docs/notes/source-mode-ceiling.md).

**The cached ladder is judged device-wide when it cannot spell the geometry, and
that is load-bearing.** `CapsEntry` holds ONE width, so a v4l2 structure
advertising a LIST contributes no entry at that geometry at all — the BRIO's
`width={4096,3840} height=2160` MJPEG modes are entirely absent from
`list-devices`, whose only 3840-wide row belongs to the HDMI-RX. A
geometry-scoped-only search therefore fell straight back to the session rate and
changed NOTHING on hardware; that was the first patched build's measured result.
Do not "tighten" it back.

Board record, same OPi and the same real BRIO+HDMI pairing: production
`b788e176` reproduced the failure twice (`SECONDARY_VIDEO1_OPEN=0`, one
`negotiation_failed`), the patched build opened both legs
(`SECONDARY_VIDEO1_OPEN=2`, zero errors, egress ffprobe-verified `hevc
3840x2160 @ 60000/1001`) with the secondary logging `Set capture framerate to
30/1`, and both 1080p30 and 2160p30 regression arms still opened both legs with
zero errors. What it does NOT claim: no visual confirmation of the PiP inset was
made, and nothing here generalizes past this camera — a secondary with a
different ladder sits at a different threshold.

The primary's caps and the pinned compositor output are untouched. Letting either
float is the recorded VEPU580 hang; see "THE COMPOSITOR'S OUTPUT IS PINNED".

## A COMPOSITION PRIMARY LOSS IS ONE FAULT, NOT ONE PER LEG (2026-09-19) [EXISTS — host-verified, physical cable test still owed]

Pulling the HDMI cable during a live HDMI+BRIO composition killed the session
permanently, 2/2 physical runs on the OPi (`cerastream 2026.9.5`, kernel
`7.2.0-ceralive-rk3588`): `pipeline_playing` flipped to `false` and stayed there,
`frames_emitted` froze byte-identically across every later status tick, and
reconnecting the cable recovered nothing even though `list-devices` showed the
receiver relocked. Two defects, one trigger.

**The trigger is an upstream GstAggregator invariant.** `rgacompositor` answers a
missing primary frame with `GST_ELEMENT_ERROR` +`GST_FLOW_NOT_NEGOTIATED`
(`gstrgacompositor.c:639-649`, `:729-736`). `gst_aggregator_aggregate_func` then
calls `gst_aggregator_pad_set_flushing` on **every** sink pad
(`gstaggregator.c:1540-1551`), so the untouched secondary's chain function returns
that same flow error upstream and its leg posts its own `Internal data stream
error`. One physical event, one error per leg.

- **Misattribution.** That follow-on error was attributed to the secondary and
  degraded it, so the physically untouched BRIO was torn out of the graph and
  reported `capture input unavailable`. The engine now LATCHES the fault
  (`CompositionSession::down`) and dispositions every later leg error in that
  session `AlreadyDegraded` — nothing published, nothing degraded.
- **Non-recovery.** The composition primary was dispositioned `Surface`, so
  `degrade_capture_leg` never ran for it and it never entered `degraded_inputs` —
  the only input to `plan_rejoins`. An onboard HDMI-RX never leaves the device
  registry either (losing cable signal is not a device-vanish event), so
  `reconcile_capture_legs` could not see it as torn down. The primary sat in
  exactly the untracked limbo `capture_rebind/bus_error.rs` was written to
  abolish. `BusErrorDisposition::CompositionFault` now records it, and the
  existing rejoin machinery owns recovery; a returning signal's
  `V4L2_EVENT_SOURCE_CHANGE` resets the attempt budget through the untouched
  `source_change.rs` path.

**A compositor refusal and a primary-leg error are the SAME fault**, whichever
element reports first; both resolve to `CompositionFault` and both degrade the
primary. A compositor-origin error is recognised by object IDENTITY against the
session's own compositor handle (`names_element`), never by matching the message
text — the element is `video_compositor`, not a `capleg:` element, so
`attribute_bus_error` correctly returns `None` for it and an encoder or mux error
in the same session still surfaces unchanged.

**The primary's rejoin also rebuilds the secondary, and that is not optional.**
The secondary's aggregator pad is still latched at `NOT_NEGOTIATED` — only a
freshly requested pad or a `STREAM_START` clears one
(`gstaggregator.c:1965-1985`) — and its source task already stopped on that flow
return. A composition restarted with only a fresh primary refuses the very next
frame. `Session::resume_composition` therefore degrades the stale secondary
SILENTLY when the primary rejoins, so the next tick re-requests its pad; it is
part of the primary's recovery, not an independent capture failure, and reporting
it as one is the misattribution this path exists to remove.

A genuine secondary-only failure against a HEALTHY compositor is unchanged: it
still degrades the secondary alone and the composition continues primary-only.

**Verification boundary, stated plainly.** Nine tests cover this (the pure
disposition table plus six session-level cases driving real `Error` messages
through the real `bus_loop` + `CaptureErrorRouter`), and all three halves of the
fix are mutation-verified. **No physical cable pull has been performed against
the fix.** `snps_hdmirx` on this kernel exposes no software "simulate no signal"
facility — its only module parameter is `debug` (log verbosity),
`power_present` is read-only, and the device exposes no writable HPD knob — and a
driver unbind removes `/dev/video0` entirely, which is a device-vanish event and
therefore a different condition. A real operator-performed unplug/replug on an
HDMI+BRIO composition remains the acceptance step before this is closed.

**Superseded in part, 2026-09-23.** The latch above is still exactly what EVERY
primary-loss trigger takes — a genuine compositor-origin refusal, an attributed
primary-leg vanish, and an attributed primary-leg bus error all latch down
identically. What changed is what happens AFTER the latch: the session no
longer sits there until a rejoin. If the primary has not rejoined within a
grace period, an internal transition suspends the session to the secondary
alone. See the next section. (An intermediate design additionally kept the
compositor producing black-with-overlay output DURING the latch via an
in-graph floor; that floor was reverted at todo 17 — its board-verification
row was OWED with no board access — so the latch is once again a genuine
output freeze, matching this section's own original wording above.)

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
service of that sentence. Policy record:
[`capture-leg-resilience.md` §9 to §12](docs/notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture).
Wire contract: schema `0.21.0`, bindings prepared as `2026.9.11`, NOT published.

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
and repeat at 30 s. Nothing is abandoned for the session any more.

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
`Option<Arc<dyn Fn() -> Instant>>`, `None` in production.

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
  A primary committed and stable for `RESUME_STABLE_DWELL_MS` (the 3000 ms
  re-promotion dwell) requests `Resume`; a failed resume takes the safe harbor
  and is followed by another suspend; after `MAX_RESUME_ATTEMPTS` (3) one notice
  and the session stays on the secondary. The primary's identity for resume is
  `IntentState.intended.input_id`, so an AUTO-resolved primary can be suspended
  but not resumed: recorded, not hidden. Losing only the secondary degrades it
  alone and reports `degraded` (a matrix finding; it reported `normal`).
- **Passthrough** (`passthrough_suspend.rs`). Source elements carry
  `passthrough:<input_id>:<n>` names (mux and appsink do not), so a failure is
  attributable; `bus_error.rs` now routes the non-composition arm with the real
  session shape and active id, which is what made `PassthroughSourceLost`
  reachable. `Suspend`'s projection keeps codec, geometry, rate, audio and
  transport, sets `video_passthrough` off, and materializes the real input id if
  the operator chose Auto; that start's zero-playable path admits the standby leg
  (`StartOrigin::Internal`). The SAME input committed and stable for the dwell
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
including idle; `change-config` merges onto intent. Composition reports the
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

## PREVIEW TEE vs. MPP ENCODER POOL (RK3588 librga stride pad, 2026-07-27) [EXISTS]

`mpph264enc`/`mpph265enc` propose a DRM/dmabuf pool upstream whose
`GstVideoAlignment` pads 1080 rows to MPP's 16-row-aligned 1088, and they can only
take input zero-copy from it — `gst_mpp_allocator_import_gst_memory()` returns NULL
for any memory that is not a dmabuf.

**A `tee` never forwards a downstream pool.** `gst_tee_sink_query` aggregates the
allocation query across every src pad, keeps only size/min-buffers, and re-adds a
NULL pool — deliberately, since one pool cannot be shared by two branches. It does
this even with a single src pad. So splicing the preview tap in front of the program
encoder silently cost the program path its import: the encoder fell into
`gst_mpp_enc_convert()` and asked librga for a per-frame `1920x1080 -> 1920x1088`
stride-pad blit of plain system memory. That blit carries a bare user virtual address
(no dmabuf fd), which only RGA2 can serve, and RGA2 drives a 32-bit MMU — so on a
board with RAM above the 4 GiB line it failed permanently (`RgaBlit RGA_BLIT fail:
Invalid argument` + kernel `RGA_MMU unsupported memory larger than 4G!`) and the
encoder fell back to a full software frame copy per frame. Measured on the Rock 5B+:
13 497 `RGA_BLIT fail` lines / 54 003 journal lines in 136 s of streaming.

This is **source-independent**. Every capture leg is switch-normalized to
system-memory I420 (`OUTPUT_CAPS` / `leg_output_caps`) before the encoder, so the HDMI,
UVC-H.264, USB-MJPEG and test-pattern paths all reach the encoder the same way.

`preview::mpp_tap::splice_program_tap` re-points `tee -> encoder` through
`videoconvert ! video/x-raw,format=NV12` when the program encoder is an MPP encoder.
The **format change is load-bearing**: only a non-passthrough `videoconvert` allocates
its output, and it allocates from the encoder's own proposed MPP pool, which restores
the zero-copy import and removes the librga call entirely. `NV12` is also the HAL's
RK3588 `source_caps_preference` and MPP's native encode format. Verified on the board
with the real service: `RGA_BLIT fail` 13 497 → **0**, and `rga_api version` (printed
once per process on librga's first use) 1 → **0**, i.e. librga is never entered at all.

Evidence: [`docs/notes/hardware-validation.md`](docs/notes/hardware-validation.md) §3.2.

## UVC DEVICE SELECTION (`libuvch264src` index, 2026-07-27) [EXISTS]

**`libuvch264src` does not open `/dev/videoN`.** It drives the USB device through
libuvc, so the `device_path` every other capture family threads through
(`HdmiV4l2 { device }`, `Mjpeg { device }`, `Camlink { device }`) means nothing to
it. Its one selection input is the `index` property — a device SELECTOR accepting
an ordinal (`"0"`), `"vid:pid"`, `"serial:<sn>"`, or `"bus:<bus>:<addr>"`.

`InputKind::UvcH264`/`UvcH265` used to hardcode `index: None` at every construction
site, and the field was typed `Option<u32>` so it could not have carried anything
else. The element therefore ran on its `"0"` default — **whichever UVC device
libuvc enumerates first, which has nothing to do with the operator's pick.**

On a Rock 5B+ with a DJI Osmo Pocket 3 (`2ca3:0023`, `/dev/video3`) selected and a
RØDE HDMI-to-USB-C (`19f7:0080`) also attached, that default opened the RØDE
3 runs out of 3:

```
index=0            → "device exposes no H264/H265 format" (YUY2 + MJPG only)
                   → uvc_error_t=-12 → not-negotiated (-4)
index=2ca3:0023    → Negotiated caps: video/x-h264 3840x2160@60/1, frames flow
```

The two operator-visible faces of the same defect:

- **Idle preview** has ONE leg, so the failure surfaces: `preview-error` /
  `pipeline-failed` within ~110 ms, deterministic.
- **A stream session** has `fallbackswitch` and the post-splice degrade path, so
  the dead leg is dropped and another takes over — `start` answers
  `success: true` while `active_encode.active_input` reports `/dev/video0`. The
  operator picked the Osmo and got HDMI, silently. (This is also the most likely
  explanation for the ~30 % intermittent `set PLAYING: Element failed to change its
  state` recorded during PR #82's verification.)

`sources::resolve_uvc_selector(device)` builds the selector and
`libuvc_matched_kind` / `explicit_input_kind` thread it in; the field is
`Option<String>`.

### Three tiers, resolved fresh at every open (2026-07-31)

`vid:pid` alone cannot name ONE unit: two cameras of the same model share it and
the element takes the first of the pair. `sources::uvc_selector` therefore reads
the facts the element actually matches on out of the device's own USB directory
in `/sys` — the same ascent `physical_group` performs — and prefers, in order:

| Tier | Form | Source | Survives a replug? |
|---|---|---|---|
| 1 | `serial:<sn>` | USB dir `serial` | yes — any port |
| 2 | `bus:<busnum>:<devnum>` | USB dir `busnum`/`devnum` | no — valid for THIS open only |
| 3 | `vid:pid` | `PlatformHints` (`naming::uvc_device_selector`) | yes, but ambiguous |

**Neither sharper tier is derivable from `DiscoveredDevice`, which is why the
sysfs read exists.** `DiscoveredDevice::serial` carries GStreamer's udev-style
`ID_SERIAL` (`DJI_DJIPocket3_123456789ABCDEF`) while libuvc matches the bare USB
`iSerialNumber` (`123456789ABCDEF`) — passing the former is worse than passing
nothing, because the element answers `No UVC device matching "serial:…"` and the
leg fails outright (verified on the board). `PlatformHints::bus` holds the
physical port path `usb-fc880000.usb-1`, not libusb's runtime bus/address.

**A serial must be BOTH plausible AND provably unique.** Vendors ship placeholder
and duplicated serials as routine (ADR-0008 §4). Two measured cases from board
`192.168.78.131`: the Osmo Pocket 3 reports `123456789ABCDEF` (a counting run,
rejected by shape — no per-vendor table), and root hubs `usb1`/`usb2` BOTH report
`xhci-hcd.12.auto`, which passes every plausibility heuristic and is still shared.
So tier 1 additionally requires that exactly ONE device in `/sys/bus/usb/devices`
reports the string; two devices sharing one plausible serial disqualifies it for
both. Unprovable uniqueness counts as not unique.

**The walk is verified before it is trusted.** A `/dev/videoN` index is
reorder-fragile, so the walk can land on hardware that was renumbered onto that
node since discovery. `idVendor`/`idProduct` are re-read off the directory the
walk reached and must match the record; a mismatch degrades to tier 3 rather than
emitting a precise selector for the wrong camera.

**Nothing is cached, and that is the point.** `devnum` is re-assigned on every
enumeration, so a cached address names a DIFFERENT unit after a replug.
Resolution runs at open time, off the live `/sys`, and is never written back to
`DiscoveredDevice`. This is the opposite of `physical_group_id`, which IS cached
because it is a topology fact that survives re-enumeration.

**Unchanged:** `stable_identity` (the persisted identity) and `physical_group_id`
(the ADR-0008 group key). This is a transient engine→element handoff only; no
serial is persisted and none enters the group key.

Coverage: `sources::uvc_selector` tests drive a synthetic `/sys` (dual identical
cameras on distinct ports, the placeholder-serial fallback, the duplicated-serial
disqualification, the mismatched-hardware degrade, the replug re-resolution) +
`sources::naming` tests (the tier-3 selector itself, hex normalization, the
half-a-pair and no-serial negatives) + `engine::capture_source_tests`
(`uvc_input_kinds_carry_the_selected_device_selector`,
`uvc_source_spec_sets_the_libuvch264src_index_property`, and the
no-vendor-product negative control).

## LIBUVC-HELD DEVICES (the engine's own open is not an unplug, 2026-07-27) [EXISTS]

`libuvch264src` drives its camera through libuvc, and libuvc **detaches the kernel
`uvcvideo` driver** for the whole session. The camera's `/dev/videoN` therefore
DISAPPEARS the moment a UVC-H.264/H.265 leg opens it, and `GstDeviceMonitor`
reports that as a device removal — indistinguishable, to the registry, from an
unplug.

Every presence decision in the engine read that registry, so the engine treated
its OWN open as a disconnect, twice over. Measured on a Rock 5B+ with a DJI Osmo
Pocket 3, from a `start` that had just succeeded:

```
20:43:14  start success=true, pipeline=libuvch264, source=/dev/video1
20:43:16  sources broadcast: /dev/video1 lost=true      <- ~2 s later
20:43:19  active_encode.active_input = /dev/video0      <- failed over to HDMI
```

- `capture_rebind_tick` tore the leg down as `device vanished mid-stream`, so the
  operator's chosen camera was dropped and the stream failed over to another
  input seconds after starting.
- `list-devices` dropped the camera entirely, so CeraUI badged it `Lost` and
  rendered "Device disconnected — Reconnect the device to resume streaming from
  this source" **while the engine was streaming from it**.

`engine/held_devices.rs` makes the ELEMENT the authority for a libuvc-driven leg,
which it already was in fact: only the element holds the device, so only its bus
error is evidence of a real disconnect — and that path exists (see "CAPTURE-LEG
BUS ERRORS"). A capture leg whose resolved `InputKind` is `UvcH264`/`UvcH265`
records the `DiscoveredDevice` it holds on `Leg::held_device`, and both consumers
of "is this device present" union that set over the registry snapshot.

**This is a scoping, not a suppression** — three properties, each regression-locked:

- **Keyed on the leg's resolved `InputKind`, never on a model.** No vendor,
  product or name test appears in it. Every UVC-H.264/H.265 camera behaves the
  same because they all go through libuvc; `HdmiV4l2`/`Mjpeg`/`Camlink` are
  untouched, because for those a missing node genuinely IS a disconnect.
- **Bound to the LEG, not the device.** The record lives on `Leg`, so
  `teardown_capture_leg` — the single path the hotplug reconcile and the
  bus-error degrade share — removes it. A camera whose leg died from a real
  mid-stream USB failure stops being vouched for on the next tick.
- **Nothing is held while idle.** No live leg ⇒ empty set ⇒ a real unplug between
  sessions reports lost exactly as before.

`held_for` is best-effort on purpose: a device whose `InputKind` cannot be
resolved holds nothing, because claiming to hold a device whose leg then fails to
build would keep a genuinely absent device listed for the whole session — the
exact failure this exists to prevent.

**Listing the camera is not enough — its MODE LADDERS have to survive too.** The
registry entry wins a `merge_held` collision because it is FRESHER, and fresher
is not more complete. That was already true of `physical_group_id`
(`carry_physical_identity`); it is equally true one level up, of the per-media
type ladders `modes[]` is projected from. Measured on the board 2026-07-31 while
the engine held the Osmo for an H.264 preview:

```
/dev/video1, /dev/video2       -> No such file or directory
/sys/class/video4linux/        -> video0 only (the HDMI-RX)
/sys/bus/usb/drivers/uvcvideo/ -> no 9-1 binding (driver fully detached)
v4l2-ctl --list-formats-ext    -> Cannot open device
```

So a re-enumeration landing inside the hold window can enumerate NO format at
all, and letting that capless record win erases BOTH ladders of the camera the
operator is streaming from — its MJPEG modes vanish from a device that is still
listed and still working. `sources::mode_ladders::carry_mode_ladders` is the
rule, applied at the same two seams `carry_physical_identity` is
(`registry::flush_collect`'s metadata-refresh branch and `merge_held`): a fresh
observation may UPDATE a ladder but may never ERASE one. It runs PER MEDIA TYPE,
because a node caught part-way through re-registering answers for some formats
and not others, and a whole-list rule would let an H.264-only re-read delete the
MJPEG half. `caps_summary` is rebuilt from the restored entries so the wire
`kind` and `modes[]` cannot disagree about which families the device has.

Board-proven end to end: with the engine holding the Osmo in an H.264 preview
(node gone, `uvcvideo` detached), `list-devices` still returned 13 `image/jpeg`
modes and 13 `video/x-h264` modes — the caps row byte-identical to the idle
baseline (`sha256[0:16] = 70eecdcc7ec99af2` both times).

**It does not make the node survive, and it is not the whole fix.** The node is
still gone while the camera is open. Making it come BACK afterwards — rather than
leaving the USB interface bound to no driver at all until a manual
`unbind`/`bind` — is a libuvc-side teardown fix (CeraLive/libuvc: `uvc_close` now
stops the self-re-arming VideoControl status transfer before releasing that
interface, and releases every claimed interface with VideoControl LAST).

Coverage: `engine::held_devices` unit tests (the predicate over every capture
family, and the merge) plus four `engine/tests/capture_resilience.rs` cases — a
held leg survives its node vanishing, a held device stays in `list-devices`, an
MJPEG leg still degrades (the negative control), and a degraded leg stops
vouching for its device.

Policy record: [`docs/notes/capture-leg-resilience.md`](docs/notes/capture-leg-resilience.md) §7.

## CAPTURE NODE LOSS (driver bound, node gone — Task 41) [PARTIAL — detection ships, recovery ships DISABLED]

`crates/cerastream-core/src/sources/node_loss.rs`.

**The state.** A USB device is still enumerated, at least one interface is still
bound to `uvcvideo`, and yet it exposes no `/dev/video*`. Seen ONCE on a RØDE
device in device-quality-wave3 (`/dev/video3`+`/dev/video4` vanished while
`10-1:1.0`/`10-1:1.1` still read `uvcvideo`) and **not reproduced in two targeted
re-tests**. It is therefore treated as a possible state to survive, not a confirmed
trigger.

**Why nothing already catches it.** The wave3 rig watched driver symlinks, and the
driver symlink is *present* here — that is what makes it a half-wedge rather than a
detach. The registry is equally blind: GStreamer reports devices by node, and there
is no node. Detection has to come from the USB side, which is why `scan_usb_video`
walks `/sys/bus/usb/devices` instead of `/sys/class/video4linux`. The predicate is
per **device**, never per interface (a UVC camera binds `uvcvideo` on both
VideoControl and VideoStreaming, and only one of them carries the node).

**Two things it must never do.** It must not fire on a libuvc-held device — that
device's node is *supposed* to be gone; structurally such a device fails the
predicate anyway (its interfaces are bound to `usbfs`), and callers additionally
pass their held set as an explicit second guard. And it must not loop: recovery is
one-shot per device per observation, because the mechanism is a logical disconnect
and re-running it on a genuinely dead device would flap the bus forever.

**The knob is the DEVICE-level `authorized`, not the port-level one.** This is the
precise inverse of device-platform-wave4 todo 9: that fault leaves NO USB device
object, so only `usbN-portM/disable` exists there. Here the device object is still
present (its driver is bound), so `/sys/bus/usb/devices/<busN-portM>/authorized`
exists and a `0`→`1` toggle is a logical disconnect + re-enumerate. Verified on the
board rather than assumed — device level: `6-1/authorized` and `6-1.3/authorized`
both present; port level: `authorized` **ABSENT on all 10 ports**, `disable`
present on all 10. Same mechanism as todo 11's rung, different precondition,
different home.

Recovery only counts as recovery if the device comes back past a **stable-identity
barrier** (vendor/product/serial must match, and a video node must exist).
`classify_reenumeration` is split out from the polling loop so the whole decision
table is unit-testable.

**Shipping state: DISABLED by default** (`[recovery] usb_reprobe_enabled = false`).
The detection logic is proven by fault injection (a synthetic sysfs tree presenting
the exact predicate) but the **real-state recovery is unproven** — the board had no
UVC device attached during the drill, so the honest verdict is
`not-reproduced-under-declared-bounds`. Note that a sysfs unbind does NOT reproduce
the target predicate: it removes the *bound* condition, producing a different state.
Enabling by default requires a separate, board-proven commit.

Typed surfacing: `ProcessErrorCode::CaptureUnrecoverable` +
`CaptureUnrecoverableReason` (`crates/cerastream-ipc/src/error.rs`), mirrored in
`bindings/typescript/src/errors.ts`. **Schema only — nothing publishes it yet**; the
binding publish rides the next release. The core→wire mapping is pinned by
`crates/cerastream/tests/capture_unrecoverable_contract.rs` (the two crates cannot
see each other, so the bin is the only place it can be enforced).

## PREVIEW LATE JOINERS + THE IDLE PREVIEW'S OWN DEVICE (2026-07-27) [EXISTS]

Two independent defects, both surfacing as "the local preview is broken", both
found by driving the real preview WebSocket on a Rock 5B+.

### A consumer that joins a WARM leg must still be sent the decoder init

`PreviewServer` fans events out over a `tokio::broadcast`, which never replays to
a receiver that subscribed late — and a leg publishes its `Config` exactly ONCE,
when it starts. Two consequences, and the tiers do NOT behave the same:

- **WebCodecs self-heals.** `render_au` rebuilds a config from the next keyframe
  (`CodecConfig::webcodecs_from_keyframe`), so a late joiner recovers within one
  GOP.
- **MSE cannot.** Its `sent_config` is settable ONLY by an explicit `Config`
  event, so a late joiner drops EVERY fMP4 segment, forever, and the viewer hangs
  on "Connecting…" with no error frame to descend on.

That is the whole "preview fails unless you wait 5-10 s before retrying" report.
The re-dial an operator performs on stop→start lands INSIDE
`IDLE_TEARDOWN_DEBOUNCE` (2 s), which deliberately keeps the leg warm and skips
`activate` — the exact path that publishes no new config. Worse, it is
self-sustaining: the hung client retries, each retry cancels the pending teardown,
so the pipeline is never rebuilt. The operator has to stop clicking long enough
for the debounce to actually fire.

Measured on the board, MSE, same binary, same source, only the gap changing:

| stop→start gap | pre-fix warm re-dial | post-fix |
|---|---|---|
| 200 ms | **0 frames, 0 bytes** | 36 frames |
| 1000 ms | **0 frames, 0 bytes** | 36 frames |

Two changes, both in `preview/server.rs`:

- **`ConfigCache`** records the latest `Config` per tier and replays it to a
  consumer that did NOT activate the leg. It is cleared when the leg is
  (re)activated and when the debounced teardown fires, so a cached config can
  never describe a pipeline that no longer exists.
- **`tx.subscribe()` moved BEFORE `activate()`.** A leg publishes its config as
  soon as it starts producing; subscribing afterwards raced that very config,
  which is why a COLD start also failed intermittently. This ordering is
  load-bearing — do not move the subscription back below activation.

### …and the ACTIVE-SESSION publisher needs MORE than that cache (2026-07-31)

`ConfigCache` fixed the WARM rejoin. It could not fix the mid-stream case, and the
difference is worth understanding before touching either.

A live stream's preview comes from the program tap plus a sidecar `IdleMseMuxer`.
It was historically stood up when the session leg was installed; it is now deferred
until the first actual MSE consumer, so WebCodecs-only and unattended sessions create
no `mp4mux`. Once created, `mp4mux` emits `ftyp`+`moov` exactly once per pipeline run,
and `PreviewLeg::deactivate` closes a **valve** — it does not tear the muxer down. So
the session publisher outlives the cache clear and has already spent its only init.
Result, measured on a Rock 5B+ against one live
stream (reproduced identically through the `/preview` proxy AND directly against
`127.0.0.1:9997`, which is what proved it engine-side rather than proxy-side):

| dial | tier | before | after |
|---|---|---|---|
| 1st of the session | `mse` | init +307 ms, 39 frags | init +280 ms, 39 frags |
| re-dial +5 s | `mse` | **0 frames, 0 control, no error, 8 s** | init **+4 ms**, 40 frags |
| re-dial +4 s | `webcodecs` | 199 AUs | 200 AUs |
| re-dial +4 s | `mse` | **0 frames, 0 control, no error, 8 s** | init **+3 ms**, 40 frags |

So it was **every MSE dial after the first one of a stream session** — not merely
every re-dial, and not specifically a second concurrent subscriber: two concurrent
subscribers both got zero when neither was the session's first dial.

**Do NOT "fix" this by keeping the cache across the clear.** The cache can outlive
its producer across a session boundary: an idle preview caches init `I1`, teardown
fires, a stream starts and installs a leg whose muxer has not emitted yet, and a dial
arrives. Replaying `I1` would set `sent_config` and then DROP the session's real
`I2`, leaving MSE appending one muxer's fragments against another muxer's `moov` —
worse than the hang. The clear semantics are correct; the cache is simply the wrong
carrier.

The init instead rides the activation, whose lifetime is provably the publisher's:
`PreviewActivation::Resumed(Option<CodecConfig>)` means "the publisher was already
running and will never republish; here is what it already sent" (`None` ⇒ a fresh
init is already in flight). `SharedPreviewLeg` keeps `session_mse_init` behind its
OWN lock — never `state`'s, same self-deadlock reason as `geometry`, and the writer
is the gst streaming thread — and resets it in `install()` and `leave_session()`,
i.e. wherever the leg it belongs to is replaced or dropped. A cached init therefore
**cannot** describe a dead muxer. The IDLE path passes `None` and is unchanged: it
is rebuilt every activation, so it always republishes.

### A tier that cannot be initialised must SAY SO (2026-07-31)

The same drill found a second, independent defect: a consumer whose init never
arrived was left on an open, completely silent socket — no media, no control frame,
no error, indefinitely. That is the one preview outcome this file forbids (see
"typed preview failures"): the client has no event to descend the tier ladder on.

`PreviewTimings::init_deadline` (5 s; measured init arrival is ~300 ms, so ~16×
headroom) now emits the typed `preview-error` frame. It reuses the existing
`pipeline-failed` reason — **no new wire vocabulary, so CeraUI needed no new case**.
It is suppressed once a config has been sent and once any `preview-error` has already
gone out, so it can never double-report over a typed activation failure. Negative
control from the same board run: all 8 post-fix probes ran 8 s (past the deadline)
and each reported exactly ONE control frame — it does not false-fire on a healthy
dial.

Coverage: `preview_ws.rs` `a_dial_into_an_active_session_is_replayed_the_init_its_publisher_already_sent`
and `a_tier_whose_init_never_arrives_is_told_so_instead_of_being_left_silent`. The
fixture `SessionPublisherLeg` models what `ProduceOnceConfigLeg` structurally cannot
— a producer started once, INDEPENDENTLY of activation. In the older fixture the
producer is *restarted by* the activation, so every activation republishes an init,
which is exactly why this defect survived the warm-rejoin review.

### The IDLE preview holds a device too

`held_devices` (see below) taught `list-devices` not to read a STREAMING leg's
libuvc open as an unplug. The idle preview opens a capture device the same way
and detaches `uvcvideo` identically, but it is not a `Session` leg, so
`Session::held_devices` could not see it. Measured: with an idle preview on the
DJI, the camera was absent from `list-devices` for a 12 s window — and CeraUI
asks the engine first, so the operator's source row disappeared while its own
preview was on screen. Any hotplug of an UNRELATED device forced the rescan that
made it visible, which is why it read as "touching one camera makes the other
one vanish".

`SharedPreviewLeg` now records the device its idle pipeline holds
(`IdleBuildOutcome::Built(pipeline, held)`), and `list_devices_result` unions it
alongside the session set. Same three scoping properties as the streaming half:
keyed on the resolved `InputKind` (never a model), bound to the pipeline
(`SharedPreviewLegState::take_idle` drops the record with it — never call
`idle.take()` directly), and empty while no preview runs. Recorded only once the
pipeline reaches PLAYING.

Post-fix on the board: `/dev/video1` retained in `list-devices` for a whole 20 s
preview (pre-fix: dropped for 12 s). A ~0.8 s transient remains at teardown,
between the held record being dropped and the registry debounce committing the
returning node — bounded and self-correcting, deliberately not papered over.

## IDLE AUDIO METER CAPTURE RELEASE AND BUS DRAIN (2026-07-29) [EXISTS — BOTH ARMS]

The idle meter had two independent GStreamer failure modes. On `DeviceRemoved`,
`LeaseAction::ParkUnavailable` emitted `unavailable` but did not close the sidecar,
leaving `alsasrc` PLAYING on a deleted ALSA node and pinning the capture fd for the
life of the process. `AudioMeterHost::release_parked_handle` now closes that handle;
`MeterSidecarPipeline::open` also forces a full NULL→PLAYING cycle, because re-asserting
PLAYING on an already-PLAYING pipeline is a successful no-op and does not open a
re-enumerated node. The bounded release remains fail-closed. See
`crates/cerastream-core/src/preview/audio_meter.rs` and `meter_sidecar.rs`.

The same sidecar then exposed a non-obvious GStreamer footgun: `GstBus::pop_filtered`
is destructive for every message it walks past, not only the matching message it
returns. The device-error poll drained the shared bus with an `Error` filter before
the level poll could read it, silently consuming queued `level` messages and making a
healthy card look untriggered. The sidecar now performs exactly one unfiltered drain
per poll and classifies it into `BusDrain { errored, level }`; reopen flushes both so
stale messages from the dead handle cannot revive it. Any future sidecar bus consumer
must use that shared drain rather than adding a second filtered pop. This is the
`419c9d4` handle-release fix plus the `cb60027` bus-drain correction.

**Backend scoping: both of these survive on the PipeWire arm.** They are
signal-truth rules, not exclusivity ones (ADR-0010 §1.1 classifies §5.1 that way).
PipeWire retires the stream-lifecycle handoff, NOT the honest close/park/recovery on
a genuine device loss. Its recovery must rebuild the sidecar from the fresh registry
node: a NULL→PLAYING cycle on the old `pipewiresrc` leaves its proxy tied to the
vanished node (board-proven by physical DJI power-cycle; service rebuild restored it).
The live sidecar records its resolved capture target so a serial-only early add followed
by a silent registry refresh to the final `node.name` replaces the proxy even though the
persisted card selection did not change. An opened-but-silent PipeWire target gets one
fresh-proxy retry after the two-second delivery window before ordinary demotion, covering
the provider-add-before-capture-ready race without pinning a genuinely dead node. ALSA
keeps its same-pipeline reopen. A destructive filtered bus read is no safer just
because the daemon shares the device. Only the reservation/handoff arms below are
no-ops on PipeWire.

## A STUCK SIDECAR RELEASE IS QUARANTINED, NEVER ABANDONED (2026-09-21) [EXISTS]

Board evidence (task-35 follow-up, Rock 5B+, `2026-09-20/21`): a capture node
stuck permanently in an error state — the trigger was a WirePlumber-published
HDMI-RX node with no signal, fixed separately at the image layer — made the
always-on meter leak ONE WHOLE PIPELINE (GStreamer streaming thread, PipeWire
stream/node, ~8-9 fds) every ~30 s, forever. `MeterSidecarPipeline::Drop` drives
its NULL transition on a scratch thread with a bounded [`RELEASE_TIMEOUT`]
(1500 ms); on timeout that thread keeps running — still holding a clone of the
`gst::Pipeline` — for as long as the transition takes, which for a
permanently-errored node is never. `engine::audio_meter::AudioMeter::reconcile`
retired its current sidecar by directly overwriting or clearing `self.live`
(`self.live = None`), so every retirement of an unreleased sidecar abandoned
it to that background thread instead of tracking it. 17 stuck
`meter_alsasrc:s` threads, all in `futex_do_wait`, were the board proof.

**The mechanism is general, not HDMI-RX- or PipeWire-specific.** ANY
permanently-errored capture node the always-on meter targets reproduces it —
a wedged USB mic, a card that enumerates but cannot start, on any backend.

Two changes close it, matching the fix's own two-shape brief:

- **Quarantine, not abandonment** (`crates/cerastream-core/src/preview/meter_sidecar.rs`).
  [`MeterSidecar::poll_release`] resumes (or starts) a release with a
  ZERO-duration wait — genuinely non-blocking, unlike `close()`'s bounded
  1500 ms wait, which a caller polling every tick cannot afford.
  `crates/cerastream/src/engine/audio_meter/quarantine.rs`'s
  `AudioMeter::retire_live`/`retire_sidecar` is the SINGLE path every
  `self.live` retirement now goes through: a release that completes on the
  spot costs nothing (the pipeline is already at NULL); one that has not is
  QUARANTINED — retained, never dropped — and polled to completion on every
  later tick (`poll_quarantine`). `AudioMeter::target_blocked` refuses to open
  a fresh sidecar for a target whose own quarantined release is still
  outstanding, which is the hard bound: at most ONE pipeline outstanding per
  target, ever, rather than one more every ~30 s cycle.
- **A consecutive-failure backoff** (same module): a target that fails to
  release cleanly `MAX_CONSECUTIVE_RELEASE_FAILURES` (3) times in a row is
  refused a fresh sidecar for `RELEASE_BACKOFF_WINDOW` (5 min) — a target that
  keeps *eventually* releasing (never permanently wedged, just slow) still
  stops being retried every reconcile cycle, not only a target whose release
  hangs forever.

Reproduced host-side (no board) with a fake sidecar whose release never
completes: `an_unreleasable_capture_node_costs_a_bounded_number_of_pipelines_not_one_per_retry`
(`engine/audio_meter.rs`) drives 300 reconcile ticks — five of the original
~30 s abandon cycles — and asserts exactly ONE sidecar is ever opened and NONE
is ever dropped with its release outstanding. Mutation-verified: reverting
`retire_sidecar` to the pre-fix bare drop turns it RED with `opened.len() ==
5`, one per cycle, growing — the exact unbounded-growth signature the board
evidence recorded. `a_target_with_a_release_failure_streak_backs_off_and_later_recovers`
covers the backoff independently (a sidecar whose release always eventually
succeeds, so quarantine alone cannot explain the bound).

**Two pre-existing tests changed their expected `close()` call counts, not
their assertions' meaning.** `retained_pipewire_meter_recovers_delivery_and_still_releases_on_removal`
and `unchanged_silent_pipewire_meter_stays_open_over_twenty_cooldowns` both
drive a PipeWire recovery-retry cycle whose OLD raw-drop retirement never
called `close()` at all — itself a symptom of the bug this fix removes. Both
now count one MORE `close()` than before, from the SAME retry now correctly
attempting a release before deciding whether to abandon it; the properties
each test actually pins (device released on removal; an unchanged candidate
stays open across cooldowns) are unchanged.

**A second, real instance of the identical anti-pattern exists in the idle
PREVIEW pipeline** (`crates/cerastream/src/engine/preview_leg.rs`
`SharedPreviewLeg::enter_session` / `release_vanished_idle`,
`crates/cerastream-core/src/preview/idle/live.rs::IdlePreviewPipeline`,
"Idle-preview cleanup owns its worker (C3)" above). Its `Drop` retains and
resumes the SAME worker across timeout retries — the correct half of the
pattern — but is itself DOCUMENTED to detach that worker if a caller's final
retry (Drop's own 3 s attempt) also times out, and BOTH `preview_leg.rs` call
sites drop the whole `IdlePreviewPipeline` wrapper the instant `stop_bounded`
returns `false`, exactly the abandon this section's fix removes from the
meter. It is NOT fixed here: unlike the meter's `AudioMeter::tick`, there is
no existing periodic poll loop to hook a quarantine into,
`SharedPreviewLegState` is a mutex-guarded struct reached from several call
sites rather than one coordinator, and `enter_session`'s FAIL-CLOSED contract
(Todo 10 item 6) has to be preserved exactly — this is a real fix, not a
small/same-shape one, in a different subsystem. Filed as a follow-up finding,
not scope-crept into this change.

**Follow-up resolved (2026-09-21):** the idle-preview director now retains one
unresolved graph and fences all rebuilds and handoffs until successful release.
The existing `preview_idle_vanish_tick` is a usable periodic reaper; the earlier
"no existing periodic poll loop" rationale above was too broad. The mutex owns
the fence before any bounded waiter unlocks, and repeated `enter_session` calls
still fail closed. Real GStreamer wedged-task/socket tests reproduced linear
growth and an additional second-start fail-open bug before the fix. This is
host fault-injection evidence, not proof that the meter's errored PipeWire node
also affects video preview. Full scope, recovery and remaining native-call limits:
[`idle-preview-cleanup.md`](docs/notes/idle-preview-cleanup.md#director-quarantine-2026-09-21).

## THE IDLE METER'S DELIVERY CONFIRMATION IS ROLLING, NOT STICKY (2026-08-31) [EXISTS]

ADR-0007 §10 demotes a candidate that owns its sidecar for `SILENT_PROBE_WINDOW`
(2 s) without delivering a sample. That judgement was gated on
`AudioMeterHost::produced_level`, which is **sticky for the host's whole lifetime** —
so a proxy that delivered even ONCE was exempt from every later delivery window,
forever. The hole is narrow and it is exactly the failure the board hits.

**The observed state.** On system-mode PipeWire, a sidecar proxy connects to the
correct target, reports `sidecar_open=true` and `device_error=false`, and then
receives no process callbacks: it was never uncorked into a useful schedule. The
existing 2 s demotion plus the one fresh-proxy retry already recover an INITIAL
scheduling miss. What nothing recovered was a proxy that delivered and LATER lost
its callbacks — `produced_level` stayed true, demotion could never reconsider it,
no `unavailable` frame was emitted, and only a service restart created a new host.
Measured on a Rock 5B+: CeraUI's bridge logged
`no audio level for 2500 ms while hw:CARD=…i2s-hifi is selected` every 30–32 s for
over an hour, with the engine believing the meter was healthy.

**The fix is a rolling clock, not a new state.** Every valid sidecar sample records
`last_sidecar_delivery`, and `Live::is_untriggered` measures the 2 s window from the
LATER of (a) the start of the current ownership window and (b) that timestamp. So an
initially unscheduled proxy still gets the existing decision, a once-working proxy
that stops gets the SAME decision, PipeWire still gets exactly one fresh-proxy retry,
a second silent proxy is parked with the existing `no_device` reason, and all-demoted
candidates still re-arm after `SILENT_RETRY_WINDOW` (10 s).

**Nothing else moved, and that is the point.** No lease state, no transition, no
timer constant, and — read this before reaching for ADR-0007 — **no new
`UnavailableReason`**. The ADR needs no amendment: §10's rule is unchanged, only the
clock it reads. `produced_level` survives as lifetime evidence for diagnostics and
the existing fake-factory tables; it is simply no longer the selection health signal.

Regression lock:
`a_pipewire_proxy_that_delivered_then_lost_scheduling_is_retried_and_parked_honestly`
(inline in `engine/audio_meter.rs`) drives a fake that delivers one real two-channel
level and then returns `None` forever. Pre-fix it recorded ONE open; post-fix it
records two opens and an honest `unavailable`.

Board evidence: a 15-minute idle soak on the HDMI-RX PipeWire target, with PipeWire
and WirePlumber restarted immediately before engine start to exercise the startup
race rather than hide it behind a warm daemon, logged **zero** `no audio level for
2500 ms` occurrences and zero service restarts. That soak ran a cross-built
validation binary — **pending release drill**.

**Not fixed here, deliberately.** Kernel HDMI-audio warnings can accompany signal
transitions (`snps_hdmirx …: hdmirx_delayed_work_audio: audio underflow 0x2000000,
with fs valid 48000`). That is a source-robustness observation, not a meter defect,
and this change does not act on it.

## AN INGEST SOURCE'S PROGRAM AUDIO CARRIES THE TAP TOO (2026-08-30) [EXISTS]

ADR-0007 §13 put ONE `level` tap on the shared program-audio tail so every shape is
metered by exactly one element. An RTMP/SRT ingest never reaches that tail: its audio
arrives already muxed, so `build_program_audio_branch` returns `Ok((None, None))` for
`AudioPlan::NetworkEmbedded` and `network::attach_embedded_audio` splices its own
chain lazily on `pad-added`. That chain had no tap, and the consequence was total:

- `meter_mode_for` resolves an ingest start to `MeterMode::ProgramAudio`, which
  `takes_the_lease()`, so `begin_stream` RELEASES the idle sidecar for the session;
- nothing then posted `level` element messages, so `bus_loop` never fed
  `StreamingLevelTap` and `audio_meter_tick` had nothing to drain.

Sidecar released, program tap absent: **zero `audio-level` frames for the entire
session**. Board-measured on a Rock 5B+ 2026-08-30, 3× RTMP + 1× SRT — with a real
`ffmpeg` publisher connected and `rkvenc0` busy at ~1 Mbps, the browser's frame
counter froze for the whole 60 s window and resumed the instant the stream stopped.
Not a §13 regression: the tail was always correct, and this shape was never on it.

`attach_embedded_audio` now carries the same tap, from the same factory
(`audio::make_program_level`, widened to `pub(super)` — one spelling, so the two
shapes cannot drift into metering under different names or cadences), spliced
`capsfilter → level → encoder` so it meters the audio actually being encoded. It
cannot reuse `build_program_audio_tail`: that builder adds elements to a pipeline
still being assembled, while this chain must `sync_state_with_parent` each element
into an already-PLAYING pipeline.

`every_program_audio_shape_carries_the_meter_level_tap` now iterates
`["device", "silence", "embedded"]` and additionally asserts the tap is LINKED on
both pads — an orphaned `level` is parented, correctly named, and meters nothing, so
element presence alone was never the property worth pinning. Both mutations fail it.

**The ADR-0007 §13 `STREAMING_LEVEL_TIMEOUT` (2 s) `unavailable` did not fire either**,
so the operator got no frame at all rather than an honest "no audio here". That is a
separate gap in the timeout's own arming and is NOT fixed here; with the tap in place
it is no longer on the path an ingest stream takes.

## A STREAM LAUNCH RESERVES ITS ALSA CARD (2026-07-30) [EXISTS — ALSA ONLY]

The ADR-0007 handoff released the idle sidecar before the program graph opened the
device, synchronously and fail-closed — and starts still failed
`audio-device-unavailable: ALSA capture device 'hw:CARD=DJIPocket3' is busy or
unavailable` on the board (0/5 and 2/5 clean). Releasing a card orders the release,
not the window after it: the §10/§11 selection layer reconciles every engine tick
with no idea a start is in flight, so the meter could take the card straight back
while the program's ALSA pre-flight was still opening it.

`AudioMeter` now RESERVES the card a launch will open (`engine/lifecycle.rs`
resolves it from the same `resolve_audio_plan` the builder uses, so the reserved and
probed cards cannot diverge). A reserved card is not a candidate, is never opened by
`build_live`, and is not re-entered by the parked-host recovery. Two non-obvious
parts: the lease's 3 s `Acquiring` timeout is suppressed while the reservation
stands — its action is `ReopenSidecar`, and every real board start runs past 3 s, so
the timer was itself the re-acquirer — and the reservation carries a 30 s expiry as
the liveness backstop for a caller that dies mid-launch. The FSM is unchanged; this
is a rule in the layer above it. See ADR-0007 §5.2.

`backend = "pipewire"` deliberately does none of this. PipeWire multiplexes the
selected device, so `AudioMeter::begin_stream` creates no reservation and invokes no
release handoff; `confirm_stream` selects the program-tail meter logically while the
sidecar continues polling; stop clears that selection without a reacquire. A genuine
device removal still closes and parks the sidecar — only stream-lifecycle exclusivity
is retired. ADR-0010 §1.1 classifies every ADR-0007 rule on the two arms.

## OPAQUE ALSA PCM SPECS (2026-08-21) [EXISTS — ALSA ARM ONLY]

**Backend scoping.** Everything in this section describes `[audio] backend = "alsa"`,
and it stays the rollback hatch for a Bluetooth microphone: the whole `bluealsa:`
route, its one-handle lease and its `audio-pcm-spec` gate are untouched and fully
functional. On the PipeWire arm the same hardware is reached as an ordinary node
instead (see "PIPEWIRE CAPTURE IS A CONFIGURATION" below), and the one-handle lease
around an opaque PCM is retired — ADR-0010 §1.1 classifies it exclusivity-only. What
carries over unchanged is the vocabulary rule: an explicitly named target that does
not resolve fails typed and never substitutes another device.

`sources::AlsaPcmSpec` is the shared seam for physical ALSA cards versus plugin-defined
PCM addresses. `Card { device, card_id }` retains the existing stable-card identity
behavior (`hw:CARD=…`, `plughw:CARD=…,DEV=…`, and bare card ids). `Opaque(String)`
carries addresses such as `bluealsa:DEV=…,PROFILE=sco` byte-for-byte to every
`alsasrc` open. Opaque PCMs are not in `/proc/asound`, so the idle meter treats an
explicit opaque preference as its own non-card target rather than waiting for a
registry row that can never exist; physical-card hotplug cannot evict it.

The existing ADR-0007 lease remains the ownership authority: sidecar release precedes
program open, the exact opaque string is reserved for launch/session/teardown, and the
same sidecar identity reacquires after stop. Program open still preflights and returns
the typed `audio-device-unavailable:` failure when the plugin PCM is absent. Mid-stream
loss still uses the device→silence actuator and 3 s rebuild cadence; repeated opaque
rebuild errors are logged at most once per 30 s. Capability negotiation is the exact
`audio-pcm-spec` token in `ENGINE_FEATURES`; no IPC field or schema shape changed.

Regression coverage spans classifier/card-key rejection, override/source projection,
typed missing-device failure, retry-log rate limiting, capability emission, and one
single-handle lease test covering opaque sidecar → program → loss/failover/rebuild/
recovery → sidecar.

**Who consumes this seam, and what the engine deliberately does NOT own.** Its first
real consumer is CeraUI's Bluetooth microphone: the device half enumerates
`org.bluealsa` capture PCMs, hands the engine
`bluealsa:DEV=<MAC>,PROFILE=sco` through `AudioConfig.device`, and gates the offering
on the `audio-pcm-spec` token in this engine's `features` array. The engine sees an
opaque string and nothing more — **it has no Bluetooth vocabulary, no BlueZ dependency,
and no re-promote RPC.** Mid-stream loss recovery is entirely the audio actuator's
(device→silence at 1100 ms, rebuild on the 3 s cadence); CeraUI only *narrates* it to
the operator. Keep it that way: teaching the engine what a MAC address means would
duplicate a registry that already lives one layer up, and adding a re-promote call
would give two components authority over one handle. See `CeraUI/AGENTS.md` →
THE BT MICROPHONE IS A SOURCE, NOT A SPECIAL CASE for the device half.

Because the token is the whole contract, a consumer pinned to an older binding whose
`ENGINE_FEATURES` constant predates `audio-pcm-spec` still works — the gate reads the
wire field, not the constant — and fails **closed** on the minimal-safe fallback rung,
which carries no `features` at all.

## PIPEWIRE CAPTURE IS A CONFIGURATION, SO ITS TOKEN IS TOO (2026-08-28) [EXISTS]

The section above is the ALSA arm's answer to a Bluetooth microphone: CeraUI hands the
engine an opaque `bluealsa:` string and the engine never learns what it means. That path
is **untouched and stays the rollback hatch**. This is the PipeWire arm's answer, and the
point is that it needed almost nothing.

**A Bluetooth microphone is an ordinary PipeWire node.** It publishes a `node.name` and
an `object.serial` and no `api.alsa.*` property at all. Todo 25's `pw_identity` matched a
selection ONLY through ALSA card aliases, so such a node was openable by the graph
(`target_object()` answered) and yet unreachable from a persisted selection — nothing to
match on. `resolve_target` now runs two passes over the node list: **card aliases across
the whole list first**, then a node's **own address** (`node.name`, or `object.serial`).
That ordering is load-bearing, not cosmetic — a single pass would let registry order
decide whether a card selection landed on the card that owns it. Everything downstream
follows from that one function: `monitor::to_discovered` gives a card-less node its
`node.name` as its `id` (an `object.path` id would NAME the node without being able to
OPEN it, and the removal chain in `device_id` mirrors it element for element or the node
could never be evicted), `registry::pipewire_target` resolves it for the program leg, and
`meter_select` makes it an idle-meter candidate. Persistence is `node.name` ONLY —
`object.serial` is re-issued per node creation, so persisting it names a different node
after the next reconnect, while still being accepted as a live address.

**Program-audio presence uses that resolver too.** `ProgramAudioBranch::device_present`
is backend-aware: the ALSA arm keeps its physical-card/opaque-PCM classification
unchanged, while the PipeWire arm re-runs `registry::pipewire_target` against the
CURRENT committed node identities. Classifying both arms through `AlsaPcmSpec` turns a
bare `node.name` into a physical-card id and then searches only `alsa_card_id`; every
card-less node consequently looks absent, so the actuator selects silence and skips the
rebuild forever. Presence, initial resolution, and rebuild eligibility must therefore
share `resolve_target`'s true-card-id-first, compatibility-alias-second,
node-address-last answer on PipeWire.

**Still no Bluetooth vocabulary anywhere in the engine.** No MAC parsing, no BlueZ or
D-Bus dependency, no re-promote RPC — the rule the section above states is intact, and
this arm honours it by having nothing to say about Bluetooth at all. A card-less node is
just a node whose card fields are empty; a network or virtual source resolves identically
with no further work. (Transport classification is deliberately NOT extended either:
reading a `bluez5` hint to badge the row `bluetooth` would be exactly the vocabulary this
forbids. That is CeraUI's call from its own registry.)

**One property key is READ, and reading it is not vocabulary.** `sources/props.rs` carries
`api.bluez5.address` as a candidate for `device_address`, projected onto the additive
optional `list-devices.device.device_address`. That is a candidate-list lookup exactly like
`device.path` or `device.serial` — the engine does not parse the value, does not classify a
device by its presence, and does not branch on it anywhere, so carrying an address changes
NO other field on the record (asserted, not reviewed:
`a_node_that_advertises_a_device_address_carries_it_verbatim`). It exists because CeraUI
owns the Bluetooth registry — pairing, MAC vocabulary, `bt:<underscored-MAC>` persisted ids
— and had nothing on the wire relating a row it already owned to the node the engine lists.
The line to hold is the one that has always been there: reading a named key opaquely is
allowed, DERIVING anything from it is not.

**The `pipewire-capture` feature token describes the RUNNING configuration.** It is the
first token that does. `ENGINE_FEATURES` is the CATALOG; `capabilities_impl` filters it
through `advertised_features(…)`, emitting `pipewire-capture` only when `[audio] backend
= "pipewire"` AND `graph::audio_backend_available` — the graph builder's OWN factory
check, deliberately reused rather than re-probed — confirms the image installs
`pipewiresrc`. A consumer gates fail-closed on the wire array exactly as it does for
`audio-pcm-spec`, so advertising the catalog unconditionally would invite a call the
engine refuses: the same failure the token exists to prevent, inverted. `SCHEMA_VERSION`
does not move — the array is an existing field and the token is a new value in it.

Regression coverage: two-pass resolution and its negative controls
(`sources::pw_identity`), the id/removal chains and the registry round-trip
(`sources::monitor`), per-arm candidate selection (`engine::meter_select`), the filter
both ways plus a real per-arm `get-capabilities` (`engine/tests/general.rs`), and the
catalog itself (`cerastream-ipc::constants`, mirrored by the TS parity suite). Program
presence and full loss→silence→rebuild→fresh-delivery→re-promotion are locked by
`a_cardless_pipewire_node_recovers_through_program_audio_presence_and_actuation`.

## IDLE PREVIEW: POST-PROBE ERRORS + FRAMERATE-AWARE fMP4 FRAGMENTS (2026-07-30) [EXISTS]

Two residual preview defects, both in `engine/preview_publish.rs`.

### `play_bounded` only watches its own window

`IdlePreviewPipeline::play_bounded` drains the bus for errors inside
`IDLE_PLAY_PROBE` (1.5 s) and then returns. Nothing watched the bus afterwards, so
a capture that opened cleanly and died a second later — a mid-preview unplug, a
decoder blow-up — left the client on a feed that simply STOPPED: no log line, no
`preview-error`, an endless "Connecting…" with the engine believing the pipeline
was healthy.

`watch_post_probe_errors` now installs a bus **sync handler** on a pipeline the
probe declared PLAYING. Each error is logged and republished as
`PreviewEvent::SourceFailed(PreviewSourceFailure)` — the SAME typed vocabulary
activation already fails with (`{"type":"preview-error","reason":…}`), classified
the same way (`ResourceError::Busy` ⇒ `device-busy`, else `pipeline-failed`), so
CeraUI needed no new case. `render` forwards it to every tier: a dead source is
control-channel news regardless of what the consumer was decoding. A sync handler,
not a bus-watch thread, because the idle pipeline is rebuilt on every consumer
connect/disconnect and the handler dies with the bus. It returns `Pass`, leaving
the message queued exactly as before.

### The MSE fragment boundary was a frame COUNT, not a duration

The MSE muxer is fed a synthetic timeline because idle decode PTS are absent or
non-monotonic (`mppjpegdec` "cannot generate pts") and mp4mux's aggregator stalls
on those. That mechanism is correct and stays. Its STEP was the bug: a fixed
`33_333 µs` regardless of the real source rate, which made `mp4mux`'s media-time
`fragment-duration=250` resolve to exactly 7.5 access units for EVERY source:

| source rate | units per fragment | wall-clock wait (before) | after |
|---|---|---|---|
| 30 fps (Osmo) | 7.5 | ~250 ms | ~250 ms |
| 60 fps (HDMI-RX) | 7.5 | **~125 ms** | ~250 ms |

`mse_frame_step_us` now derives the step from the framerate negotiated on the
preview appsink's caps — `1e6 × den / num`, rounded, latched off the first sample
— so synthetic media time tracks wall clock and a fragment's wall-clock span is
framerate-independent. A source that negotiates no framerate keeps the historical
30 fps step, so the change can only improve on prior behavior.
`preview_sink_caps_carry_the_negotiated_framerate` proves a real spliced leg does
publish `framerate` on those caps — without it every source would silently take
the fallback and nothing would change on the board.

## IDLE PREVIEW GEOMETRY (2026-07-31) [EXISTS]

An operator who configured `720p` watched the camera stay at `3840x2160`. The
stream leg was never at fault — it passes real overrides and constrains correctly.
The idle preview built its source leg from `Overrides::default()`, and an empty
override set produces NO capsfilter at all:

```
caps of peer:      video/x-h264, width=(int)[1,32767], height=(int)[1,32767], …
Negotiated caps:   video/x-h264, width=(int)3840, height=(int)2160, framerate=30/1
```

With an open range `libuvch264src` picks the camera's maximum mode: the
highest-bandwidth USB alt-setting, a needless MPP decode, and a preview that does
not represent what the stream would send.

### Where the geometry comes from

`engine/preview_leg/capture_geometry.rs` holds the last capture geometry the engine RESOLVED.
It is recorded inside `build_session`, immediately after `resolve_session_encode`
validates the wire params — not after a successful start. Three consequences, all
deliberate:

- **`start` and `change-config` both feed it** with no extra call site, because
  both build their session through `build_session`.
- **A stream that never connects still teaches it.** An operator whose SRT relay
  is down still gets an idle preview at their configured geometry, and the fix is
  provable on a board with no reachable ingest.
- **There is no second fallible resolve to swallow.** An earlier attempt re-ran
  `resolve_overrides` at the commit site behind `if let Ok(overrides) = …`, a
  silent-failure path. Recording the ALREADY-resolved value removes the error
  rather than logging it.

It is persisted to the unit's `StateDirectory` (`/var/lib/cerastream`), so a
freshly booted device previews at the configured geometry instead of relearning it
from the first stream. This is the opposite call from `change_policy::KnownGood`,
and the difference is intentional: a rollback target must have proven itself on
THIS boot, a preview hint need not. A missing or unwritable state directory is
never fatal — it degrades to in-memory and says so on stderr.

### The gap this does NOT close

The engine only learns geometry from `start`/`change-config`, and `change-config`
requires `Streaming`. An operator who changes resolution while IDLE and never
streams leaves the engine on the previous value (stale, but still far closer to
intent than camera-maximum). Closing it needs `resolution`/`framerate` on a wire
message the engine accepts while idle — `reload-config` is the natural home — plus
the matching CeraUI emit. Additive on both sides; not done here.

### Proving it

Assert the CAPSFILTER, never just the resolved `InputKind`. `plan_idle_preview`
exists as a pure seam for exactly this: it returns the `GraphSpec` the pipeline is
realized from, so `idle_preview_constrains_capture_to_the_configured_geometry` can
read the caps string on the element directly downstream of `libuvch264src`. A
prior fix attempt shipped a green test that asserted only the `InputKind` — which
was already correct — while the board still negotiated 4K.

## PREVIEW ENCODE: RK3588 HARDWARE DEFAULT WITH IDLE LEASE (2026-09-04) [EXISTS]

The preview branch's downscaled 640×360 encode defaults to the HAL-published RK3588
`mpph264enc` descriptor for both live and idle preview. Portable profiles still resolve
to software because they publish no hardware capability. Full design:
[`docs/notes/hardware-preview-encode.md`](docs/notes/hardware-preview-encode.md).

Four facts answer almost every question about this feature.

### 1. The capability is a PLATFORM fact, published by the HAL

`cerastream_hal::preview_encoder_for(kind)` returns an `Option<PreviewEncoderSpec>`
(`crates/cerastream-hal/src/preview_capability.rs`). RK3588 is the only board that
publishes one (`mpph264enc`); every other board and the `generic` profile return
`None` through the trait's default, so on them the feature is structurally absent
rather than conditionally disabled.

The descriptor is COMPLETE on purpose — factory name, codec, the bitrate property
AND its unit AND its scale divisor, the keyframe property and its unit, who repeats
SPS/PPS, the input-caps contract, and the static properties that must be pinned
(`rc-mode=cbr`, `zero-copy-pkt=0`). A bare factory name leaves the consumer guessing
how the bitrate is spelled or scaled. The first-party `mpp*` plugin takes `bitrate`
in **bits per second**, while software encoders use the same property in kbit/s: the
wrong scale is a 1000× error. `engine/preview_encode.rs` is the single site that flattens the
descriptor into the property writes the element actually needs — without that
flattening `PreviewEncode::Hardware` realizes a BARE element that inherits whatever
rate control `gstreamer1.0-rockchip1` happens to default to, and that package is
versioned independently of this engine.

`cerastream-core` never sees any of it as platform data; it receives an opaque list
of `(property, value)` pairs. It cannot do otherwise — `cerastream-core` does not
depend on `cerastream-hal` at all, and `cerastream-hal/tests/preview_selection_layout.rs`
fails the build if a generic preview/config/IPC module names a board or a hardware
factory. That scan strips comments but **keeps string literals**, so a realistic
factory name in a `#[cfg(test)]` fixture inside those trees is a violation too; use a
neutral placeholder there.

### 2. Idle preview releases its hardware encoder before stream construction

`preview_encode` reaches the session graph and the idle builder. The idle pipeline owns
the hardware encoder until `SharedPreviewLeg::enter_session` claims session mode,
drives the pipeline to NULL, and receives the bounded release acknowledgement. Only
then may `build_session` open the stream graph. An unacknowledged release fails start
typed `preview-encoder-busy`; `leave_session` reacquires after teardown. This follows
ADR-0007's positive-ack ownership discipline without changing the capability flag.

Because the encoder is fixed when the session graph is built, there is no such thing
as swapping it mid-session. The setting therefore rides the idle-safe
**`reload-config`** and never `change-config` — `change-config` transactionally
REPLACES a live stream, so using it here would restart a broadcast to change a
preview setting — and it applies to the **next stream session**. Operator-facing
helper text must say exactly that. The handler WRITES the config
(`engine/reload.rs`); it does not echo the request, which is why the acceptance test
asks what the next build resolves instead of reading `result.applied`.

### 3. Four outcomes, deliberately distinguished

| # | Situation | Result | Reported |
|---|-----------|--------|----------|
| a | platform publishes no preview capability | software | **nothing** — this is not a fallback |
| b | capability published, factory not installed | software | `{"code":"factory-missing"}` |
| c | factory installed, refuses a declared property | software | `{"code":"property-failure","property":"<name>"}` |
| d | built fine, then failed a state transition | existing preview error path | unchanged |

(a) is not a fallback: the toggle is never offered on a board that publishes nothing,
so there was no request to fall back FROM, and reporting one would tell an operator
their board failed at something it never claimed. (c) always names the property —
that is the entire difference between "hardware preview is broken" and "this image's
encoder plugin does not take `rc-mode`". (d) is out of scope by construction; a
post-build state-transition failure surfaces through the preview leg's own error
path, exactly as a software preview failure always has.

The (c) check is a real check at a real seam.
`crates/cerastream-core/src/graph/properties.rs` replaces `realize`'s panicking
`set_property_from_str` with `find_property` + `ParamSpec` deserialization, applies
properties BEFORE `pipeline.add()` so a rejected element never reaches the pipeline,
tears down partial builds, and exposes `preflight_element` for the pre-splice
decision on a throwaway probe. `resolve_preview_encode` takes the descriptor as a
PARAMETER, which is what makes every branch above testable on a dev host with no
Rockchip board.

### 4. The IPC triple: capability, realized, requested — three different places

Schema version is UNCHANGED; every field is additive-optional, so legacy bytes still
decode.

| Fact | Where it lives | Shape |
|------|----------------|-------|
| **capability** — can this board do it at all | `get-capabilities` → `preview.preview_hw_capability` (`messages/capabilities.rs`) | `Option<bool>`. Idle-safe, stamped from the HAL descriptor at request time; true whether or not a session exists |
| **realized** — what the LIVE graph actually built | `status` → `preview_encoder_realized` (`events/preview_realized.rs`) | `{selected_element?, realized_element, mode, fallback_reason?}`. Session-scoped; absent when no preview branch is spliced |
| **requested** — what the operator asked for | `reload-config.preview_encode` (an INPUT) plus CeraUI's own persisted config | `"software" \| "hardware"`. There is **no** requested field on any report — do not go looking for one |

`preview_encoder_realized` is a sibling of `active_encode`, not nested inside it:
preview and egress are different graph branches and are independently absent. Read
`selected_element` and `realized_element` as a PAIR — that pairing IS the
informational content:

| selected | realized | mode | `fallback_reason` | Means |
|---|---|---|---|---|
| absent | `x264enc` | software | absent | board publishes no preview encoder |
| `<hw>` | `x264enc` | software | absent | operator CHOSE software on a capable board |
| `<hw>` | `<hw>` | hardware | absent | hardware asked for, hardware delivered |
| `<hw>` | `x264enc` | software | `factory-missing` | plugin not in this image |
| `<hw>` | `x264enc` | software | `property-failure` + `property` | plugin rejected a declared property |

**The rule that outranks all of the above:** absent ≠ `"software"` ≠
`preview_hw_capability: false` ≠ `preview_hw_capability` absent. Four readings, four
meanings — unknown because no branch is spliced or the emitter is legacy / a branch
that IS encoding in software / a board that publishes no preview encoder / a legacy
engine that never stated a capability. Defaulting any one of them into another either
hides a working toggle or offers one the board cannot honour. Pinned on both sides by
the same-named test in Rust and in the TS parity suite
(`absent_is_not_software_and_software_is_not_missing_capability`). A consumer gates
its toggle on `preview_hw_capability === true` and on nothing else.

The wire and config vocabularies are two enums because `cerastream-ipc` does not
depend on `cerastream-core`; `config_mode_from_wire` / `wire_mode_from_config` in
`engine/preview_encode.rs` are the ONLY crossing point, pinned by
`the_wire_and_config_vocabularies_stay_in_lockstep` (same pattern as
`PLATFORM_HARDWARE_TOKENS`).

### Unvalidated on hardware — which is why it ships off

Every branch above is proven on a dev host with synthetic descriptors driven against
real GStreamer factories, which covers the selection logic, the property contract,
and the whole taxonomy. It does NOT cover whether RK3588's `mpph264enc` sustains a
concurrent second session alongside the program encode, what that costs, or what it
does to preview latency. Treat `preview_encode = "hardware"` as unvalidated on a
board until that drill runs — [`docs/notes/hardware-validation.md`](docs/notes/hardware-validation.md).

A related but different question — whether the RK3588 encoder should use both VEPU
cores for ONE session — is answered separately and negatively for now: see the
`h265:auto_tile` row in "WHERE TO LOOK" and
[`docs/notes/dual-core-encode.md`](docs/notes/dual-core-encode.md).

## HARDWARE-ENCODER PREFLIGHT (an encoder that segfaults must not take the engine, 2026-08-14) [EXISTS]

`crates/cerastream/src/engine/encoder_probe.rs` (parent) +
`crates/cerastream/src/probe_encoder.rs` (the `probe-encoder` child subcommand).

**The state.** A hardware encoder is a thin GStreamer wrapper over a vendor C
library talking to a kernel driver, and the two can disagree about the
configuration they exchange. Asked for **4K59.94 H.265 — the RK3588 platform
DEFAULT codec** — a Rock 5B+ answers:

```
h265e_api:      h265e_proc_prep_cfg MPP_ENC_SET_PREP_CFG w:h [3840:2160]
mpp_serivce:    mpp_service_cmd_send ioctl MPP_IOC_CFG_V1 failed ret -1 errno 22
hal_h265e_v580: hal_h265e_v580_start send cmd failed 22            (x4)
hal_bufs:       hal_bufs_get_buf invalid input impl 0x… buf_idx 4
systemd[1]:     cerastream.service: Main process exited, code=killed, status=11/SEGV
```

Two stacked defects: the VEPU580 H.265 HAL rejects the configuration, and
librockchip-mpp then walks an out-of-range buffer index instead of surfacing the
rejection — turning a refused config into a **process death**.

**Why it cannot be handled in process.** A SIGSEGV is not catchable, so no
`Result`, no bus-error arm and no panic hook converts it into a typed error. The
engine dies mid-RPC, the caller gets no response at all, and systemd restarts the
unit. That is what an operator saw when they selected H.265.

**The fix is to let a CHILD die instead.** Before a transcode session is built,
`ensure_encoder_survives` re-invokes THIS binary as `cerastream probe-encoder
--platform … --codec … --resolution … --framerate …`. The child builds the
smallest graph that still reaches the real encoder's real init —
`videotestsrc → caps → <encoder> → fakesink` — runs it, and exits. The **exit
code is the answer**: `0` usable, non-zero refused, killed-by-signal crashed.
The parent turns a non-permitting verdict into `EngineError::ParamsInvalid`
naming the codec and geometry, so CeraUI can offer the other codec instead of
watching the service restart.

Five properties, each regression-locked:

- **The probed encoder IS the session encoder.** The child lifts the encoder
  element out of the very graph `cerastream_core::graph::build` produces for that
  `(platform, codec, resolution, framerate)`, so it carries the HAL's own factory
  and pinned properties (`rc-mode`, `qp-max`, `gop`, …). Probing a bare element
  would answer for a configuration the session never uses.
- **Keyed on the full tuple, not the codec.** Whether the rejection is specific to
  4K59.94 is NOT assumed — a board that encodes 1080p H.265 happily and refuses
  4K59.94 is answered correctly without anyone knowing that in advance.
- **FAIL-OPEN on unknown.** A probe that could not be spawned or outran its 5 s
  deadline says nothing about the encoder, only about the probe. Blocking on that
  would strand a working board, so `Inconclusive` PERMITS — and is deliberately
  NOT cached, so a lost spawn race cannot permanently mask a real answer.
- **Software encoders are never probed.** `x264enc` has no vendor library or
  kernel driver to disagree with, and `HardwareKind::Generic` returns early.
- **Transcode path only.** A passthrough session never initializes an encoder, so
  the preflight sits inside the `Transcode` arm of `build_session` — hoisting it
  to the top of that function would wrongly block every passthrough start.

The verdict cache is **process-wide**, not per session: the answer is a property
of the image and the silicon, so re-probing per `start` would spend the caller's
RPC budget re-learning it.

**Hardware status: the crash-to-typed-error conversion is UNVALIDATED on a
board.** The engine-side logic is proven on a dev host (a real `probe-encoder`
child exits 0 for a usable encoder and non-zero for an absent one), but the
SIGSEGV path itself has not been re-run on a Rock since the preflight landed —
see [`docs/notes/hardware-validation.md`](docs/notes/hardware-validation.md).
Fixing the underlying VEPU580 H.265 rejection is MPP/kernel work outside this
repo; this makes it survivable and honest, not absent.

## P0/P1 ARCHITECTURE-REVIEW FIXES (2026-08-28) [EXISTS]

The seven P1 findings in
[`docs/notes/quality-findings.md`](docs/notes/quality-findings.md) are fixed, one
commit each. There were no P0s; the two P2 rows stay open as recorded notes. Six
of the seven change a contract a future change can silently break, so they are
summarized here rather than only in the register.

| # | What changed | The rule it establishes |
|---|---|---|
| F1 | A session-local PRODUCTION counter at the appsink-to-ring boundary now drives the config-change frame leg and `active_encode.frames_emitted`; `GateSample` carries `frames` **and** `egress_frames`. | Production and delivery are two numbers. `FrameLiveness` is the ADR-0009 egress/watchdog signal ONLY — reading it as production made an all-links-down start look like a bad capture configuration. |
| F2 | `engine::bitrate_bounds` resolves the complete `(min,max)` pair before mutating the session, and publishes it to the 20 ms loop as ONE `AtomicU64`. | A partial bitrate update is judged on the pair it would LEAVE IN FORCE, never on the numbers it happens to carry; both bounds are live, so a min-only reload reaches the running balancer. |
| F3 | `engine::audio_meter::mode::MeterMode` derives the ADR-0007 §7 row from `resolve_audio_plan`, and every lease-lifecycle call consults it. | `none`/silence takes NO lease, holds no reservation, never owns the meter, and its program-tail samples are suppressed. Only device and embedded rows meter. |
| F4 | `MeterSidecarPipeline` has an explicit `SidecarState` (`Closed`/`Open`/`ReleaseInFlight(rx)`), and `realize_open` refuses a failed open with `GraphError::NotPlaying`. | A timed-out release RETAINS its receiver and is resumed, never restarted — one effect owner per pipeline. A sidecar whose device never opened is refused at the factory, so it cannot be declared a confirmed owner. |
| F5 | An IPC connection's dispatch is started (`begin_request`) and polled by its OWN `select!` arm (`drive_inflight`), completed on the loop (`finish_request`). | Events keep flowing during a long RPC. Still exactly ONE dispatch per connection — the inbound arm is guarded on it — so replies stay in request order from the single writer. |
| F6 | `capture_rebind_tick` is three phases: decide + snapshot under the lock, probe/realize unlocked, commit under a reacquired lock gated on `session_id`. | The engine mutex is never held across a bounded GStreamer probe. A leg realized for a session a `stop`/`change-config` has since replaced is torn back out, not spliced into the live one. |

The seventh (F7) is a strengthening of an existing anti-pattern rather than a new
contract: capture realization and the capture pre-flight probe now apply
properties through `graph::properties::apply_properties` like every other
realizer, so a plugin drift on a capture leg is a typed leg-build failure instead
of a daemon abort.

**Retroactive reload linearizability note (2026-08-29):** PR #129
([`c14afb4`](https://github.com/CERALIVE/cerastream/commit/c14afb49c3a38514faeaf87f618299010fdd9e33))
changed `reload-config` bitrate updates so bounds resolution and commit hold the
same `inner` guard. Before that change, validation read a snapshot under a
short-lived guard and mutation happened after it was released; concurrent
partial reloads could therefore compose against stale state and lose an omitted
bound. The single guard makes each update linearizable while preserving the
complete-pair validation rule above. This note backfills the owning contract
documentation omitted from that implementation PR.

None of these was closed on hardware. All seven are proven against fakes and
injected seams on a dev host — the same basis the findings were derived from —
and the standing board drills are unaffected and still owed.

## RETIRED WITH THE ISLAND (2026-09)

- **Keep one binary valid across the RGA handover by falling back to the exact
  V4L2 RGA2 driver/card identity.** Retired on P7-CONVERTER: the first-party
  `rgaconvert` READY trial is now the only converter admission path.
- **Pin the legacy RK3588 node/card defaults in characterization builds.**
  Retired on P7-DEVICES: fixtures pass those historical identities explicitly;
  production capture requires overrides or a stable-identity probe.
- **Retain high-frame-rate decoder split caps, forced format and injected decoder
  dimensions; retain SRT autodecode.** Retired on P7-SHAPES: caps and declared MPP
  decoders replace those compatibility branches.

Rows: [`phase7.md`](docs/media-island/ledger/phase7.md). The preview pool tap and
all three encoder-preflight anti-patterns below are **not retired**: P7-TEE and
P7-PREFLIGHT are both DEFERRED, with the missing evidence named in the ledger.

## THE COMPOSITOR'S OUTPUT IS PINNED (2026-09-19) [EXISTS — board-verified on a Rock 5B+]

`rgacompositor` is a `GstVideoAggregator`, and an aggregator fixates its **src**
caps from whatever its sink pads have negotiated **so far**. The engine left that
output unconstrained: the session's requested geometry reached the capture legs
(`composition_caps`) and nothing else, so the program side of the compositor had a
free variable.

When the PRIMARY leg has not negotiated by the time the aggregator fixates, the
only thing left to fixate against is the pad template — `width=[96,…]
height=[64,…]` — so it picks the template MINIMUM. Measured on the board, same
session, minutes apart:

```
working pairing:  <video_compositor> ... to width=(int)1920, height=(int)1080, framerate=(fraction)30/1
                  <venc_bps> applying NV12 1920x1080
crashing pairing: <video_compositor> ... to width=(int)96,   height=(int)64,   framerate=(fraction)25/1
                  <venc_bps> applying NV12 96x64
```

That is fatal rather than cosmetic. The VEPU580 H.265 encoder **accepts** the
96x64 configuration, starts a hardware task, and never raises its completion
interrupt; the kernel resets both `rkvenc-core`s and librockchip-mpp's timeout
path then walks an out-of-range buffer index:

```
mpp: hal_h265e_v580: hal_h265e_vepu580_status_check RKV_ENC_INT_TIMEOUT_ERROR
mpp: hal_bufs: hal_bufs_get_buf invalid input impl 0x… buf_idx 4
systemd[1]: cerastream.service: Main process exited, code=killed, status=11/SEGV
```

The bug inside `hal_bufs_get_buf` is in a **frozen** component (MNH-27 —
`librockchip-mpp1` does not move). The fix therefore removes the INPUT that
reaches it: a capsfilter between the compositor and the encoder takes the degree
of freedom away, so the aggregator can no longer fixate below the session
geometry, and a graph that genuinely cannot reach it fails negotiation cleanly
instead of handing the VEPU580 a frame size its hardware task never completes on.

Four things worth knowing before touching it:

- **`fallbackswitch` gets no pin and must not get one.** It forwards the selected
  leg's already-pinned caps and invents none of its own; a pin there would be a
  behaviour change on the only video path that has ever been proven at scale.
- **The pin and the primary leg share ONE constant** (`COMPOSITOR_PIXEL_FORMAT`).
  The compositor's accumulator and its output are the same surface; spelling them
  separately is a renegotiation per frame waiting to happen.
- **The pin is a crash fix, not a composition fix.** With it the pairing still
  produces almost no output — `rgacompositor` refuses its first aggregate with
  `sink_0 has no primary frame` because the primary `v4l2src` cannot answer an
  upstream latency query while it is still negotiating, which collapses the
  aggregator's deadline to `live:false min:0`. Measured: 9 of 9 runs of that
  pairing SIGSEGV'd on the packaged build; 9 of 9 survive with the pin, the
  working pairing is byte-unaffected (5.2 MB), and `stop` returns cleanly.
- **`force-live` remains construct-only; the incidental panic is now guarded.** It is
  the property that would make the deadline apply despite a failed query, and on
  this plugin it is `construct-only`: the engine sets properties after
  construction. PR #186 observed `property 'force-live' … is not writable` as a
  **panic** at `graph/properties.rs:70`. The platform-neutral property guard now
  returns `GraphError::Property` with `PropertyRejection::ConstructOnly` instead.
  This prevents the panic; it does NOT implement construct-time property support
  or repair the aggregator deadline. See [property writes](docs/notes/property-writes.md).

## ANTI-PATTERNS

- **Never publish `config-change` for an internal transition.** That topic is the
  operator transaction's receipt: CeraUI's orchestrator reads it as the outcome of
  a change IT requested and reconciles its own persisted config from it. An
  engine-initiated suspend, resume, adapt, restore or safe harbor is reported as
  capture `transition`/`suspension` status on the existing `status` event and
  nowhere else; `Event::ConfigChange` is constructed nowhere in
  `internal_transition.rs`, and the matrix fails on a single one (its drain also
  fails on `broadcast::Lagged`, or the assertion is vacuous).
- **Never let an internal transition write operator intent, `KnownGood`, or the
  persisted capture geometry.** `IntentState.intended` has exactly two writer
  classes and the internal executor is not one of them; an internal start
  proposes no rollback target and does not teach the idle preview a geometry the
  operator never chose. Otherwise the next operator delta merges onto a reduced
  projection, a rollback lands on a black standby session, and the idle preview
  follows a backup camera's mode (see "…STANDBY, SUSPENSIONS, INTERNAL
  TRANSITIONS" §3).
- **Never auto-select synthetic `a`/`b`.** With no real candidate the failover
  fallback and the safe-harbor projection select `STANDBY_LEG_ID`, the black leg,
  and `rank_failover_candidates` excludes synthetic and network legs while any
  real camera remains. A colour-bars pattern on a stream that asked for a camera
  is the silent substitution the whole standby design exists to forbid; `a`/`b`
  remain operator switch targets and nothing more.
- **Never reset a recovery lane on a self-caused add.** `libuvch264src` detaches
  `uvcvideo` and the node comes back when WE release it, so the registry
  re-adds a device on every one of our own teardowns and throwaway probes. A lane
  that reset on any add refilled its fast budget on its own churn and probed
  forever; the reset is gated on a genuine ABSENT→PRESENT edge outside
  `SELF_CAUSED_ADD_WINDOW_MS` of `last_self_release`, and the diff runs on the
  raw committed registry, never the held-device union (see "…STANDBY,
  SUSPENSIONS, INTERNAL TRANSITIONS" §2).
- **Never `block_on`, and never take `lifecycle`, while holding `inner`.** `inner`
  is the short synchronous lock every tick, IPC control and watchdog read takes;
  `lifecycle` is the async mutex a `start`/`stop`/`change-config`/internal
  transition holds for up to 65 s. A `request_internal_transition` that locked
  `inner` from a caller already holding it deadlocked in the first draft; the
  request is a latest-wins slot filled under a short `inner` scope and consumed
  by a spawned task that takes `lifecycle` with `inner` released. Every
  `inner.lock()` in `internal_transition.rs` is a scope that ends before the next
  `.await`.
- **Never use a bare named GObject setter in production.** `ElementSpec` writes
  go through `graph::properties::apply_properties`; direct element/pad controls
  use `CheckedPropertyExt`. Existence is not writability: reject CONSTRUCT_ONLY
  separately from missing WRITABLE before setting, including the caps path.
  Propagate errors before acknowledging a control or committing its state.
- **Never ask the composition SECONDARY's capture for the session's exact rate.**
  Its source capsfilter is what `v4l2src` must satisfy, and it sits UPSTREAM of the
  `videorate` that exists to re-time an overlay — so a camera with no mode at that
  exact fraction answers `not-negotiated` and the PiP never opens, however open the
  leg's OUTPUT caps are. The rate is a ceiling resolved against the device's own
  ladder (see "THE SECONDARY'S SESSION RATE IS A CEILING, NOT A PIN"), and that
  ladder is judged device-wide when `CapsEntry`'s scalar width cannot spell the
  session geometry.
- **Never let an aggregator pick the program's frame size.** A `GstVideoAggregator`
  with an unconstrained src pad fixates to its pad-template MINIMUM whenever its
  pads have not negotiated yet, and on RK3588 that reaches the hardware encoder as
  a real configuration rather than an error. Pin the output; see "THE COMPOSITOR'S
  OUTPUT IS PINNED".
- **Never bring the pipeline to NULL without first flushing it with a bounded
  EOS, and never close the SRT socket without first draining `SRTO_SNDDATA`.**
  Both discard already-encoded bytes at an arbitrary offset, so the recording's
  final access unit is damaged and a decoder says so (`corrupt input packet`,
  `error while decoding MB x y`). Equally: never make those waits UNBOUNDED —
  the same unwind runs inside `teardown_bounded`'s published 5 000 ms budget, so
  one wedged capture element would turn a slow stop into a terminal config-change
  transaction (see "THE STOP TAIL").
- **Never "fix" the SRT half by setting `SRTO_LINGER`.** Its `l_linger` is
  integer SECONDS, it applies to every `srt_close` including the reconnect path
  where discarding the buffer is correct, and it waits on the very counter
  `SRTO_SNDDATA` already exposes. The explicit poll is strictly better on all
  three counts.
- **Never ask the session BUS whether EOS arrived.** `bus_loop` is the only party
  allowed to pop it; a second reader races it for the message and steals the
  audio-level tap's drain. Ask the program appsink.
- **Never measure a stop tail with a receiver you kill, or one with TSBPD on.**
  Killing `srt-live-transmit` discards its unwritten stdout buffer and a TSBPD
  receiver discards its whole play-out window at close — measured at a **1.7 s**
  shortfall at `latency=2000`. Either one manufactures exactly the symptom under
  test, and with both present the before and after arms scored identically and
  the fix looked like a no-op. Use `-a:no` and `tsbpdmode=0`.
- **Never add a program-audio branch without the `level` tap, and never assume the
  shared tail covers it.** `MeterMode::ProgramAudio` releases the idle sidecar, so a
  branch with no tap does not degrade to sidecar levels — it goes completely dark for
  the whole session, with no `unavailable` frame either. The network-embedded chain
  shipped exactly that. A new branch either routes through `build_program_audio_tail`
  or splices `audio::make_program_level()` itself, and
  `every_program_audio_shape_carries_the_meter_level_tap` gets a row for it.
- **Never gate idle-meter selection on `has_produced_level()`.** It is sticky for the
  host's lifetime, so one delivered sample exempts a proxy from every future delivery
  window — a PipeWire proxy that loses its process callbacks then meters nothing,
  forever, with no `unavailable` frame and no way back short of a service restart.
  Judge on the rolling `last_sidecar_delivery` clock (see "THE IDLE METER'S DELIVERY
  CONFIRMATION IS ROLLING").
- **Never assign or clear `AudioMeter::live` directly (`self.live = None` / a bare
  overwrite).** A `MeterSidecarPipeline` whose release timed out keeps its NULL
  transition running on a background thread that outlives the Rust struct — dropping
  it abandons that thread and its pipeline (streaming task, PipeWire stream, ~8-9
  fds) for as long as the transition takes, which for a permanently-errored capture
  node is forever. Every retirement goes through `AudioMeter::retire_live`, which
  quarantines an unreleased sidecar instead (see "A STUCK SIDECAR RELEASE IS
  QUARANTINED, NEVER ABANDONED").
- **Never let an EDID write's errno reach the RPC caller, and never publish the
  device projection before the link settles.** `VIDIOC_S_EDID`'s `-EBUSY` is the
  kernel half of the same capture-liveness rule the engine's own pre-check
  enforces, so it maps to the identical `capture-active` refusal — a caller that
  raced its own `stop` must not get a different error class for the same remedy.
  And an EDID write retrains the link, so a `list-devices` projection read before
  `settle` returns is the PRE-switch mode list: correct-looking, stale, and exactly
  what the bounded wait exists to prevent (see "HDMI-RX EDID PROFILES ARE A
  TRANSACTION").
- **Never persist an EDID choice that was not byte-verified, and never leave a
  verified write unpersisted.** Both halves are one invariant: the persisted file
  is what the next boot re-asserts, so a persisted-but-unwritten profile silently
  reverts the operator's change and a written-but-unpersisted one silently
  re-applies the old advertisement. Verify failure AND persist failure both restore
  the previous profile.
- **Never report a capture leg that failed NEGOTIATION as "no signal".** They are
  different faults with different operator actions — check the cable versus check the
  converter/format path — and collapsing them cost a full investigation on the RK3588
  v7.2 regression. Classify from the probe's bounded outcome
  (`classify_capture_probe_outcome`), never by matching a GStreamer message string,
  and never add a new `ProcessErrorCode` to carry a cause: an older binding validates
  that enum as closed and drops the whole event.
- **Never copy a capture source's quantization RANGE onto an RGB output target.**
  An input range describes what the receiver DELIVERS; an output range is a claim
  about what the converter will WRITE, and librga has no limited-range RGB
  destination — `gst_mpp_rga_color_space()` answers `IM_RGB_FULL` or `-1`. A
  limited-range BT.709 receiver therefore emitted `colorimetry=2:1:5:1` on the
  composition secondary's `BGRA` caps, `rgaconvert` refused the leg
  `not-negotiated`, and the HDMI-RX was usable as a composition PRIMARY but never
  as a SECONDARY (F2). An RGB target declares `Range0_255`; a YUV target carries
  the source range. Note that `1.14.4+ceralive.7` makes the same mistake NON-FATAL
  rather than correct — it falls back to librga's default matrix and counts
  `csc-fallback-frames` — so a green stream on a `.7` image is not evidence the
  caps are right.
- **Never treat a `transport.send` failure as the only way an outage becomes
  visible to the egress worker.** The §3.5 detector declares the egress down from
  the send-buffer signal alone and then BLOCKS the worker, so every decision that
  hangs off `egress_chunk` — the disk spool's engagement above all — is unreachable
  for the whole outage. That is exactly how a configured spool absorbed 0 bytes
  while the ring aged out nine times on a real board (see "THE SPOOL ENGAGES WHEN
  THE RING AGES OUT"). Equally: never use `CatchUpRing::skip_to_live` as the
  "would it age out" question — asking it is what destroys the backlog; ask
  `backlog_aged`.
- **Never let an error posted after the bounded PLAYING probe go unwatched.**
  `play_bounded` classifies only its own 1.5 s window; a pipeline that dies later
  is invisible unless `watch_post_probe_errors` is still armed, and the operator
  gets a frozen preview with nothing in the log (see "IDLE PREVIEW: POST-PROBE
  ERRORS").
- **Never make the MSE synthetic timeline a fixed rate again, and never replace it
  with real-PTS passthrough.** A fixed step turns `fragment-duration` into a frame
  count and charges slow sources double the latency; real PTS reintroduce the
  non-monotonic timestamps the synthetic timeline exists to avoid. Derive the step
  from the negotiated framerate — that is the only correct axis.
- **Never let a preview consumer subscribe to the bus AFTER activating the leg**,
  and never drop the warm-rejoin config replay — the MSE tier has no
  keyframe-derived recovery path, so either mistake serves it permanent silence
  with no error frame (see "PREVIEW LATE JOINERS").
- **Never treat "a leg holds this device" as streaming-only.** The idle preview
  opens the same devices through the same libuvc path; a presence decision that
  consults only `Session::held_devices` drops the camera the operator is
  previewing right now.
- **Never build a capture source from `Overrides::default()` and call it "the
  device default".** An empty override set emits NO capsfilter
  (`sources::spec::h264_caps(None, None)` → `None`), so `libuvch264src` negotiates
  against an unconstrained `width=[1,32767]` peer and selects the camera's MAXIMUM
  mode. That is how a 720p operator got a 4K idle capture. The geometry the
  operator configured is kept in `engine/preview_leg/capture_geometry.rs` — recorded inside
  `build_session` the moment `resolve_session_encode` validates it, persisted to
  the unit's `StateDirectory` so a reboot does not forget it, and read by the idle
  builder on every build. Assert the CAPSFILTER, never just the resolved
  `InputKind`: a correct `InputKind` coexisted with 4K on hardware for a whole
  fix attempt (see "IDLE PREVIEW GEOMETRY").
- **Never rename a HAL `VideoSourceDescriptor::id` to match `SourceKind::as_str`.**
  It looks like the tidy fix for a spelling mismatch and it is a breaking wire
  change: those ids are advertised over `get-capabilities`, persisted in live
  devices' `config.json` as `pipeline`, and published in
  `@ceraui/rpc`'s `DEVICE_KIND_TO_PIPELINE_ID`, which CeraUI consumes as a
  version-pinned npm dependency. Renaming strands every already-configured device
  on an id the new engine no longer offers. Add a row to `HAL_SOURCE_ID_ALIASES`
  instead — accept both spellings engine-side (see "SOURCE-ID VOCABULARY").
- **Never add a source id to a `*_SOURCE_KINDS` table without a matching
  `ADVERTISED_SOURCE_IDS` row** — an advertised id the engine cannot accept is an
  operator-visible `unknown pipeline id` reject on start.
  `every_advertised_source_id_is_accepted_by_start` fails the build if you do.
- **Never leave a UVC `InputKind`'s `index` unset when the device carries a
  vendor:product** — `libuvch264src` selects by libuvc ordinal, not by
  `device_path`, so an unset selector opens whichever UVC device enumerated first
  and the operator streams (or fails to preview) a camera they did not pick. Build
  it with `sources::resolve_uvc_selector`, and never substitute
  `DiscoveredDevice::serial` for it (see "UVC DEVICE SELECTION").
- **Never cache a `bus:<bus>:<addr>` selector across a re-enumeration, and never
  persist one.** The kernel re-assigns `devnum` on every enumeration, so a stored
  address silently names whichever unit inherited it after a replug — a precise
  selector for the wrong camera, which the element opens without complaint.
  `resolve_uvc_selector` re-reads `/sys` at every open for exactly this reason;
  do not "optimize" it onto `DiscoveredDevice`.
- **Never take a USB serial as a selector without proving it unique in the live
  enumeration.** Plausibility is not enough — board `192.168.78.131` has two root
  hubs both reporting `xhci-hcd.12.auto`, a string that passes every shape
  heuristic. Two devices sharing one serial disqualifies it for BOTH.
- **Never let the preview tap reach an MPP encoder without the format tap** — a `tee`
  strips the encoder's dmabuf pool, and a same-format `videoconvert` stays in
  passthrough and fixes nothing. `MPP_TAP_FORMAT` must stay different from the
  switch-normalized leg format (`leg_output_caps`), which
  `mpp_tap_format_differs_from_every_switch_normalized_leg_format` enforces
  (see "PREVIEW TEE vs. MPP ENCODER POOL").
- **Never add `program_mpp_convert`/`program_mpp_caps` to `PreviewLeg`'s gated
  element list** — they sit on the PROGRAM path, and gating them would hold a live
  program element at NULL when the preview idles.
- **Never leave `SRTO_CONNTIMEO` at libsrt's default** — 3000 ms is shorter than the
  SRTLA registration handshake and made ~half of all stream starts fail. Keep the
  `SrtlaFeed` budget above the measured registration latency and below CeraUI's 10 s
  `start` RPC deadline (see "SRT CONNECT TIMEOUT").
- **Never treat a missing v4l2 node as a disconnect without asking whether THIS
  engine is holding the device.** A `UvcH264`/`UvcH265` leg detaches `uvcvideo`,
  so its `/dev/videoN` is legitimately absent for the leg's whole life; reading
  that as an unplug tore the operator's camera out of a healthy stream and badged
  it `Lost` in CeraUI. Union `Session::held_devices()` over the registry snapshot
  (`held_devices::merge_held`) at every presence decision. Equally: never widen
  that to a blanket "UVC devices are never lost" — the record is bound to the leg
  precisely so a real unplug still reports (see "LIBUVC-HELD DEVICES").
- **Never drop a capture leg without recording it in `Session::degraded_inputs`** —
  that list is the ONLY input to `plan_rejoins`, so a leg torn out without it is
  unrecoverable for the whole session and answers `device not found` on every switch.
  Go through `Session::degrade_capture_leg`, never a bare `teardown_capture_leg`.
- **Never bypass `bus_error::named_capture_leg_spec`** when resolving a capture-leg
  spec, and never name a capture-leg element after it has been added to a bin —
  `gst_object_set_name` fails on a parented object, so the leg would splice with an
  anonymous name and its later failures would surface raw instead of degrading
  (see "CAPTURE-LEG BUS ERRORS").
- **Never make the hardware-encoder preflight fail CLOSED.** A probe that could not
  spawn or timed out has learned nothing about the encoder — only about itself.
  Treating that as a refusal strands a perfectly good board on a codec it can
  encode. Only a child that actually died or actually refused may block an encode
  (see "HARDWARE-ENCODER PREFLIGHT").
- **Never move the encoder preflight to the top of `build_session`.** It looks like
  the tidy home for it and it silently blocks every PASSTHROUGH start — a
  passthrough session has no encoder to survive.
- **Never "simplify" the preflight into an in-process try/catch.** The failure it
  exists for is a SIGSEGV inside the streaming thread; it is not catchable, which
  is the entire reason a child process is spawned.
- **No 7th crate without written justification** in the PR description (six is the
  ceiling — see `docs/CRATES.md`). Update `docs/CRATES.md` + `docs/ARCHITECTURE.md` §1
  if the set ever changes.
- **No GStreamer `srtsink`** — egress is `appsink → libsrt FFI` only (ADR-0001 §a).
- **No H.265-over-RTMP and no Rust RTMP stack** — RTMP egress carries FLV (H.264 + AAC
  only) and uses the gst-plugins-bad `rtmp2sink` for handshake/framing; `Rtmp` just feeds
  the `appsrc`. H.265 egress stays on SRT/SRTLA (`crates/cerastream-transport/src/rtmp.rs`).
- **No `gst_parse_launch` in production graphs** — `cerastream-core::graph` builds
  pipelines element-by-element from a typed `GraphSpec`. The only launch-string parser
  is the test-only oracle in `tests/launch/`. Reach load-bearing elements by `Role`
  (typed handles), never by the ceracoder magic element names.
- **No dynamic plugin loading in HAL** — trait objects + `match` only (learnings.md).
- **Never key a device hint on ONE provider's property namespace.** Providers describe
  the same hardware under disjoint names — GStreamer's v4l2 provider publishes
  `v4l2.device.driver`, PipeWire publishes `api.v4l2.cap.driver` — so a single-key
  lookup silently yields `None` on every host running the other provider. Reading only
  the PipeWire key shipped an RK3588 SoC HDMI-RX misclassified as `Camlink` with
  `transport: onboard`, which cost the operator the HDMI source row entirely. Add new
  hints to the candidate lists in `sources/props.rs`, and cover them with a test that
  drives the real `to_discovered` conversion — a hand-built `PlatformHints` fixture
  cannot catch a key mismatch, which is exactly why the classifier's own unit test
  stayed green while the product was broken.
- **Never give a card-less PipeWire node its own resolution branch.** A Bluetooth
  microphone is reachable because `resolve_target` treats a node's own address as an
  alias — one more pass in one function. A `bluez`-shaped branch (or a MAC parser, or a
  transport classification that reads a `bluez5` hint) would put a device registry that
  already lives in CeraUI into the engine too, and the engine's whole Bluetooth position
  is that it has none. Reading `api.bluez5.address` as ONE MORE OPAQUE CANDIDATE in
  `props.rs` is the sanctioned exception and the whole of it: a value carried verbatim
  to the wire, never parsed and never decided on (see "PIPEWIRE CAPTURE IS A
  CONFIGURATION").
- **Never persist a PipeWire `object.serial`.** It is re-issued on every node creation,
  so a stored serial names whichever node inherited it after the next reconnect — the
  same trap as a cached `bus:<bus>:<addr>` UVC selector. `node_address()` is `node.name`
  only; `target_object()` may still FALL BACK to the serial for a live open.
- **Never advertise the whole `ENGINE_FEATURES` catalog unconditionally, and never gate
  a consumer on the constant.** A token whose capability depends on how the engine is
  built and configured is filtered out at request time by `advertised_features(…)`; the
  wire array is the contract. Emitting `pipewire-capture` on the ALSA arm invites a call
  the engine refuses, which is the exact failure fail-closed negotiation exists to
  prevent. Derive the availability half from `graph::audio_backend_available` rather
  than re-probing the factory, or the token and the graph builder can disagree.
- **Never accept every audio provider on the PipeWire arm.** `DeviceMonitor` enables
  all installed providers, so one physical mic can arrive as both `GstAlsaDevice`
  and `GstPipeWireDevice`. PipeWire audio projection must accept only the
  `pipewire-proplist` record; ALSA keeps its all-provider behavior and stable-card
  de-duplication. Apply the same scope to removals or an ALSA-provider event can
  evict the live PipeWire node.
- **Never report a v4l2 RANGE bound as a device mode**, and never let a client
  guess the mode of a DV-timings receiver from one. `32768x32768 @ 0/1` is the
  driver saying "ask me later", not a capability. Query the current signal
  (`sources::dv_timings`) or report NO modes; see "DV-TIMINGS RECEIVERS".
- **Never re-derive `gstlibuvch264src`'s quirk exclusion here.** It is tempting to
  copy the vid:pid pixel-rate cap into the caps projection — it is a dozen lines and
  removes a GStreamer dependency from enumeration. Do not: that puts device
  knowledge in two repos that will drift, and the drift IS the defect
  (`list-devices` offering `2160p50` on a camera the element always refused). Ask
  the element through `filter-deliverable-caps`; see "DELIVERABLE MODES".
- **An absent verdict must never subtract a mode.** `DeliverableModes::Unknown` —
  no plugin installed, an older plugin, a device with no USB ids — keeps the
  advertised ladder verbatim. Reporting fewer modes than a camera really has is a
  worse failure than reporting one too many: the first strands the operator with no
  usable option, the second fails one negotiation loudly.
- **A tier the engine cannot serve must be REFUSED IN WORDS, never by closing the
  socket.** A bare WebSocket close is indistinguishable from a dropped connection,
  so a client retries the same dead rung forever instead of descending its ladder.
  A build without the `webrtc` feature answers a `tier: webrtc` dial with
  `{"type":"webrtc-failed","reason":"unsupported"}` before closing — that frame is
  CeraUI's descent trigger. Any future "cannot serve this" path owes the same.
- **`SrtlaFeed` stays a named variant** (ADR-0001 Oracle caution — it is the
  in-process-bond swap point, never collapse it into `SrtDirect`-to-localhost).
- **`Rist` is feature-gated, NOT uninhabited-by-default.** RIST simple-profile egress
  (librist FFI) lives behind the non-default `rist` cargo feature, mirroring the
  `webrtc` feature: with the feature OFF (default dev/CI), `Rist` stays an uninhabited
  enum and `make_transport(Rist)` returns `NotImplemented` (the trybuild + seam guards
  still hold); with `--features rist` it is a real librist sender and the one
  `make_transport` arm flips to `Ok`. NEVER make librist a hard default dependency —
  the default gate must build with no librist installed.
- **No second preview encode for WebRTC** — the remote tier taps Task 27's shared
  H.264 access-unit stream (`appsrc → h264parse → rtph264pay → webrtcbin`); it must
  never add a second encoder. **Host-ICE-only — NO STUN, NO TURN** (ADR-0006 §5): the
  device and browser share a LAN, so `StunConfig::default()` / `PreviewConfig`'s
  `stun_server` default to `None` (no server-reflexive candidate, no public-IP leak);
  a TURN field is deliberately absent. An explicit STUN URI stays possible via config
  but is never a default and never shipped on. The `webrtcbin` media path is a runtime
  gst-plugins-bad + libnice dependency: the live path is behind the `webrtc` feature
  and skips when an element is absent (typed `webrtc-failed` → client ladder → MSE).
- **Never collapse the four preview-encode readings into one boolean.** Absent,
  `"software"`, `preview_hw_capability: false`, and a missing `preview_hw_capability`
  are four different facts (see "PREVIEW ENCODE"). Normalizing any pair either hides a
  working toggle or offers one the board cannot honour.
- **Never realize a platform-supplied element with `set_property_from_str`.** It PANICS
  on an unknown property and on an unparseable value. "This element takes this
  property" is a claim about the running image, not a compile-time fact — use the
  checked `graph/properties.rs` path so a mismatched plugin package degrades to a typed
  `property-failure` instead of killing the engine. This covers the CAPTURE paths too:
  `realize_capture_leg` and `probe_capture_leg_spec` are a parallel manual realizer and
  probe, and they each carried their own copy of the unchecked loop until F7.
- **Never default an absent `encoder_restarts`/`kernel_faults` to `0`, and never
  alert on their absolute value.** Absent means the engine was not able to ask —
  a passthrough session, a software encoder, a plugin predating the counter — so
  `?? 0` converts "unknown" into a positive claim of health, which is the exact
  failure the counters exist to remove. And the value starts at `0`, so an
  alert on "non-zero" is silent for the first restart and permanent afterwards:
  compare against the element's own previous sample. Equally: never read
  `kernel_faults: 0` as "the hardware is fine" — the plugin's fault bridge is
  opt-in and ships OFF, so it reads `0` on a normal image whether or not hardware
  faulted (see "THE ENCODER RESTART COUNTERS ARE READ NOW").
- **Never read an element property from a separately versioned plugin with a bare
  `property::<T>`.** It PANICS on a name the element does not carry AND on a type
  mismatch, so "this element exposes this property" is a claim about the installed
  `gstreamer1.0-rockchip-ceralive` package, not a compile-time fact. Check the
  `ParamSpec`'s name, type and READABLE flag first and degrade to "not watched" —
  the same rule the realizer already follows for property WRITES.
- **Never read `FrameLiveness` as "what the pipeline produced".** It advances only
  after a chunk was DELIVERED (ADR-0009), so with the links down it reads zero on a
  perfectly healthy graph. The session's own production counter — taken at the
  appsink-to-ring boundary — is the production number; conflating the two rolled back
  a good config for a link outage the gate explicitly waives (F1).
- **Never take a bitrate bound in isolation.** `reload-config` carries `min` and `max`
  independently, so validity is a property of the pair the session would END UP with.
  Resolve the complete pair before mutating anything, and publish it as ONE atomic —
  two atomics let the balancer read a floor and a ceiling nobody asked for together (F2).
- **Never drive the audio-meter handoff for a stream that opens no ALSA card.** The
  ADR-0007 §7 rows are different protocols: `none`/silence takes no lease at all. Ask
  `MeterMode` (derived from `resolve_audio_plan`, the same resolver the builder uses),
  never "is there a device string" — that question cannot tell embedded audio from
  silence, and answering it wrongly published a synthetic floor as a real level (F3).
- **Never await an engine method inside the IPC connection's inbound `select!` arm.**
  That is the whole connection's event stream, and `change-config` declares a 65 s
  worst case. Start the dispatch, poll it in its own arm, and keep the one-in-flight
  guard so replies stay in request order (F5).
- **Never hold the engine mutex across a bounded GStreamer probe.** The facade is built
  on short `inner` critical sections — `list-devices`, the watchdog read and every IPC
  control take the same lock. Snapshot under it, probe outside it, and commit only if
  the session generation still matches (F6).
- **Never open the stream graph before the idle preview's bounded NULL acknowledgement.**
  The idle path owns the RK3588 preview encoder; bypassing `enter_session` races two
  owners. A timeout is `preview-encoder-busy`, never permission to continue.
- **Don't hand-edit `tests/fixtures/pipelines/`.** Non-RK3588 files remain frozen
  ceracoder copies. The explicitly authorized P7-SHAPES refresh regenerates only
  changed RK3588 graphs and `fixtures.sha256`; its base-relative diff is reviewable.
- **Don't symlink fixtures** to `ceracoder/` — copies only (Rule D: the repo builds
  standalone in CI with no sibling checkout).
- **Don't wire `@ceralive/cerastream` as a sibling `link:`** in CeraUI — it is a
  published npm package by design (ARCHITECTURE §7).
- **No path above the repo root** in any tracked file; the local orchestration
  scratch dir is gitignored and must appear in no other tracked file (Rule D).
- **Don't hand-bump per-crate versions** — they share the workspace CalVer version.
- **Don't add an internal dep to `cerastream-ipc`** — it is the standalone public-
  contract crate. The engine adapter (the `cerastream` **bin**) implements
  `cerastream-ipc::EngineControl`; the edge points bin → ipc. It lives in the bin, not
  `cerastream-core`, because the impl wires `cerastream-hal`/`cerastream-transport`,
  which depend on core — a core-side impl would be a dependency cycle (ADR-0002 sanctions
  a bin-side adapter). Adding `ipc → core` is still forbidden; keep business logic behind
  the trait, never in the IPC crate (dispatch only).
- **Don't hand-edit `bindings/typescript/fixtures/ipc/`** — they are generated by
  `crates/cerastream-ipc/tests/conformance.rs` (deterministic). Change a message
  shape in `messages.rs`/`events.rs` + `schema.md` + the Zod schema together, then
  re-run `cargo test -p cerastream-ipc` to regenerate.
- **Don't revert the aarch64 cross job to a bare `cargo check --target`** — the
  GStreamer/libsrt FFI means it now needs the `ci/cross/` arm64 sysroot (pkg-config
  cross + bindgen target). A plain `--target` build fails at pkg-config cross-probe.
- **Never dispatch a release from a feature branch, let a release action infer its tag
  target, or tolerate `+unknown` in a release binary.** `release-source` establishes one
  canonical SHA; every build checkout, `CERASTREAM_RELEASE_SHA`, binary-version check,
  atomic tag claim, and pre-/post-publication tag check must consume that exact output.
  Never replace `gh release create` with an action or upload path that reuses an existing
  release, and never add a bypass actor to `Immutable release tags`. See
  [`docs/notes/release-integrity.md`](docs/notes/release-integrity.md).
- **Never build the release `.deb` on the runner's own Ubuntu.** Its userland can
  differ from the declared device suite; a runner-linked engine can import symbols
  the board cannot resolve, and the failure lands on the operator as a service
  crash-loop, not a build error. Keep the `build` matrix in
  `debian:${TARGET_SUITE}-slim` (see "THE RELEASE `.deb` IS BUILT IN THE TARGET
  SUITE"). Equally: never swap the native runners for one QEMU cross-build — the
  container carries the userland, the runner still carries the architecture.
- **Never move the target suite into a workflow `env:` block or a same-job
  `$GITHUB_ENV` export.** GitHub resolves `container:` before the first step runs, so
  an export cannot reach it, and an `env:` block cannot read a file — it can only be a
  second spelling. It comes from the `resolve-suite` job's OUTPUTS.
- **Never spell the gst-plugins-rs pin a second time, and never bump it without the
  suite.** It is ABI-matched to the suite's GStreamer, so it lives in
  `ci/cross/target-suite.env` with `GST_RUNTIME_MINOR` and moves with it;
  `ci/check-gst-rev.sh` fails closed on either a minor mismatch or a literal
  re-spelling anywhere in `.github/workflows/` or `ci/`.
- **Never run the GLIBC floor gate on the engine binary alone.** The bundled
  `libgstfallbackswitch.so` is `dlopen`'d by the device's GStreamer, so an
  over-ceiling import there is invisible to apt and to `dpkg` — it surfaces as an
  element that will not load. Both ELFs, every time.
- **Don't pass QEMU off as hardware validation** — the emulated boot smoke proves
  the aarch64 ELF *starts*, nothing more. Hardware encoders (`nvv4l2*`/`mpp*`/`qsv*`)
  are validated ONLY on the real board (`tests/hw-smoke.sh`,
  `docs/notes/hardware-validation.md`); never promote a gated HAL claim to validated.
- **The encoder's runtime bitrate GObject property name and value unit are separate.**
  The first-party RK3588 `mpp*` encoders (`mpph264enc`/`mpph265enc`) expose
  `bitrate`/`bitrate-min`/`bitrate-max` in bits/second. Software and QSV encoders
  also expose `bitrate`, but in kilobits/second. The real property name lives in
  the HAL `BitrateProperty.gobject_property`, kept DISTINCT from the `element_name` instance handle
  (`venc_bps`/`venc_kbps`) the graph builder assigns and the 20 ms loop looks the
  encoder up by. `engine.rs::set_encoder_bitrate` resolves the property from the HAL
  (`encoder_bitrate_property`); `tests/hw-smoke.sh` Phase A mirrors it. Never
  re-hardcode a property name or scaling rule at a bitrate write site.

## THE ENCODER RESTART COUNTERS ARE READ NOW (2026-09-19) [EXISTS — host-verified, NO board has run it]

The Rockchip MPP encoder recovers from a runtime fault by destroying and
recreating its MPP context (bounded: three restarts per ten seconds, then
`GST_STREAM_ERROR_ENCODE` / `encoder restart budget exhausted`), and has
published a read-only `encoder-restarts` counter for it all along; PR #44 added
`kernel-faults` beside it for the kernel-attributed subset. **cerastream read
neither** — a tree-wide grep for `encoder-restarts` returned zero matches.

So a real RKVENC hardware fault on a shipped board was recovered from and left
**no trace anywhere in the product**: the counter advanced inside the element, the
stream carried on, and nothing logged it, reported it, or made it answerable
afterwards. A mechanism that CAN recover from a fault is not a product that KNOWS
one happened. The 2026-09-19 Rock drill had to read `encoder-restarts` from a
purpose-built harness pipeline of the engine's own shape for exactly this reason.

`engine/encoder_health.rs` is the watch, seeded per session at build from the
realized element and polled by `Engine::liveness_status_tick`. Five things about
it are decisions rather than detail.

- **It is a POLL because it has to be.** Neither property emits
  `g_object_notify` — confirmed on a live element, where `-v` prints nothing as
  the value changes — so a signal subscription would be wired to an edge that is
  never raised.
- **It rides the EXISTING 2 s liveness heartbeat, not a second loop.**
  `liveness_status_tick` already runs on the supervision loop and already builds
  the `active_encode` block these counters ride on, so they are read exactly when
  the status carrying them is built and a heartbeat can never publish a value
  older than its own tick. The read sits under `inner` next to
  `active_encode()`'s existing `pipeline.current_state()` — a property read, NOT
  the bounded GStreamer probe the mutex anti-pattern keeps out — and the warning
  is emitted after the lock is released, the same shape the publish already had.
- **Only an INCREASE is news.** The absolute value starts at `0` and means
  nothing alone: a reader that alerted on "non-zero" would be silent for the one
  sample that matters and then shout forever after. The comparison is against
  this element's own previous sample, a backwards-moving counter is not a
  restart, and the baseline is taken AT SESSION BUILD so a restart in the
  PLAYING-to-first-heartbeat window still reads as a rise.
- **Absence is an answer, never a zero.** A passthrough session has no encoder, a
  software encoder has no such property, and a plugin predating either counter
  exposes none — all three report the wire field ABSENT, while `Some(0)` is the
  positive claim "asked, and has not restarted". Because `property::<u64>` PANICS
  on a missing name or a type mismatch and the element ships in a separately
  versioned package, the probe checks name + `G_TYPE_UINT64` + READABLE first and
  degrades to "not watched" instead of aborting the engine.
- **`kernel_faults: 0` is WEAK EVIDENCE and is documented as such.** The plugin's
  fault bridge is opt-in (`GST_MPP_FAULT_BRIDGE=1`) and ships OFF, so on a normal
  image that field reads `0` whether or not hardware faulted. **This work does not
  change that default.** `encoder_restarts` is the always-live signal;
  `kernel_faults` is the attribution once an operator arms the bridge, and it
  rides along because a second property read costs nothing.

The operator-facing line is greppable on `encoder-restart` and names the exact
new count and the delta, with the element named by FACTORY rather than by graph
instance name (`venc_bps` tells nobody anything):

```
WARN encoder-restart: mpph265enc recreated its MPP context — encoder-restarts 0 -> 1 (+1), kernel-faults 0 -> 3 (+3)
```

With no `kernel-faults` property the second half reads `unavailable` — an absent
instrument is STATED, never rendered as a measured zero.

Wire contract: additive-optional `status.active_encode.{encoder_restarts,
kernel_faults}` at schema `0.20.0`, bindings prepared as `2026.9.10` (publish
before any consumer pins it; a local link is not a substitute).

**Proof boundary.** Ten host tests drive two real `GstElement` subclasses
registered at test time — one with both `uint64` read-only counters, one with
`encoder-restarts` alone — so the lookup, the type check and `property::<u64>`
run against real GObject machinery; five mutations were verified RED. **No
RK3588 is present in this environment**, so the real `mpph265enc` has never
executed this code, and that the plugin's counter advances on a real silicon
fault is the plugin's own contract (proven by the 2026-09-19 fault-injection
drill), not something re-established here. Full record:
[`docs/notes/encoder-restart-observability.md`](docs/notes/encoder-restart-observability.md).

## THE STOP TAIL: A TEARDOWN ENDS ON AN ACCESS-UNIT BOUNDARY (2026-09-19) [EXISTS — Rock 5B+ A/B]

A stopped stream ended mid-access-unit, so the final access unit of the recording
was damaged: `ffmpeg -xerror` exits **183** (`AVERROR_INVALIDDATA`) with
`corrupt input packet`, the H.264 decoder reports
`error while decoding MB <x> <y>`, and an AAC tail reports
`Input buffer exhausted before END element found`. Three sites in
`Session::teardown` discarded already-encoded bytes at whatever offset the unwind
landed on, and each now has a BOUNDED drain in front of it
(`engine/teardown.rs`):

| # | Discard site | Drain | Ceiling |
|---|---|---|---|
| 1 | `set_state(Null)` sent **no EOS**, so `mpegtsmux` never flushed its final packet | push EOS into the graph, wait for the program appsink to report EOS | `DRAIN_EOS_MS` = 600 |
| 2 | `ring.close()` made the egress worker leave `next_unsent` at once, abandoning the queue | wait for the ring backlog to reach 0 | `DRAIN_RING_MS` = 150 |
| 3 | `transport.stop()` closed the socket under libsrt's LIVE-mode `SRTO_LINGER = {0,0}` | poll `SRTO_SNDDATA` to 0 | `DRAIN_SEND_BUFFER_MS` = 300 |

The requirement is a BOUNDARY, not byte-for-byte delivery: an AU-aligned
truncation decodes clean. Six things are worth knowing before touching any of it.

- **Every wait is bounded because this is the SAME unwind a live config change
  runs.** `teardown_bounded` publishes a 5 000 ms budget CeraUI sizes its own
  timeout from, and the pre-existing egress join already spends 2 500 ms of it.
  `the_worst_case_stop_tail_still_fits_the_published_config_change_teardown_deadline`
  fails the build if the three ceilings plus that join stop fitting.
- **`SRTO_LINGER` is deliberately NOT set, and setting it is the obvious wrong
  fix.** `l_linger` is an integer **seconds** field
  (`srtcore/core.cpp::closeInternal` → `seconds_from(...)`), so its smallest
  non-zero value is an order of magnitude past this budget; it applies to EVERY
  `srt_close` including the reconnect path, where discarding the buffer is
  CORRECT (the ring replays it) and a stall is actively harmful; and it waits on
  exactly the `m_pSndBuffer->getCurrBufSize()` counter `SRTO_SNDDATA` reports, so
  the explicit poll costs nothing new and buys millisecond granularity plus a
  deadline this module owns. There is no GStreamer element property in play
  either — egress is `appsink → libsrt FFI`, never an `srtsink`.
- **The appsink is asked, never the bus.** `bus_loop` is the only party allowed
  to pop the session bus (the audio-level tap rides the same drain), so a second
  reader would race it for the EOS message. `gst_app_sink_is_eos` also answers
  the stronger question: it is true only once no further sample can be pulled.
  `Session::program_sink` exists for this and nothing else.
- **The EOS flush is the whole cost, and the cost IS the recovered media.**
  Measured on a Rock 5B+ across 1080p30/60 and 2160p30/60 × H.264/H.265, the
  stage runs **136–304 ms** while the ring and send-buffer stages cost 0 ms on a
  loopback rig. That time is the hardware encoder handing back frames it was
  holding: mean delivered duration per stop rose **+82 ms** (H.264) and
  **+107 ms** (H.265). The ceiling is ~2x the worst observed case — an earlier
  iteration shipped 250 ms and the profile retired it, because sizing this at the
  TYPICAL cost re-truncates exactly the configurations slowest to drain.
- **The ring drain short-circuits when egress is already down or the reconnect
  window is spent.** Nothing is leaving the socket in either state, so waiting
  only spends the budget; this is what keeps a stop DURING AN OUTAGE exactly as
  fast as it was before the drain existed.
- **Video and audio failures are alternatives of ONE defect.** The cut lands in
  whichever elementary stream owned the final partial packet, so a run shows
  either a video `corrupt input packet` or an AAC `Input buffer exhausted`, never
  reliably both — which is also why the defect reads as intermittent.

Every teardown now logs one line, which is what makes this diagnosable in the
field without a rebuild:

```
teardown: stop tail  eos=complete/165ms  ring=complete/0ms  sndbuf=complete/0ms
```

**Board A/B (2026-09-19, Rock 5B+, kernel `7.2.0-ceralive-rk3588`, slot B).**
Before (`origin/main` `c80e0cc`, same cross toolchain): **11 of 24** sessions
ended mid-AU — H.264 3/12, H.265 8/12. After: **0 of 20**, both codecs, zero
`corrupt input packet` / `error while decoding MB` /
`Input buffer exhausted`. The `change-config` resolution transaction, which runs
this unwind plus a rebuild, moved from a 770 ms worst case to **939 ms** — 47 %
of the 1.991 s live-disable/source-switch reference, so the fast-switch class is
not regressed. Evidence, harness and its two corrected receiver-side confounds:
`.omo/evidence/stop-tail-20260919/REPORT.md`.

**Two limits, stated rather than implied.** The kill-mid-composition scenario was
NOT reproduced — that board's HDMI-RX reads `Link has been severed` and no camera
is attached, so there is no second video device to compose; the resolution-change
transaction is the closest available proxy. And the rig is loopback, so the
send-buffer drain measured 0 ms throughout: its 300 ms ceiling is sized for a
real network's ACK round trip and is UNEXERCISED by this evidence.

## ROBUSTNESS FIXES (2026-06-19)

### Detector-driven reconnect rechecks the original socket [EXISTS — host and OPi tested]

The early detector now observes cumulative peer ACK + NAK counts in addition to
RTT and backlog. Advancing feedback resets its stale window: repeated NAKs prove
the peer is requesting repair even when cumulative ACK progress and RTT are frozen.
This is internal `TransportStats` metadata, not a wire-schema addition and not proof
of media delivery. Missing, unchanged or regressed counters retain the existing
depth/RTT detector; hard send failures retain the reconnect path. The 200-packet
threshold and one-second deadline are unchanged. An Orange Pi H.265 reproduction
proved the engine originated SHUTDOWN while NAKs still arrived. The follow-up then
passed one-hour HDMI 4K59.94 rows for both codecs on `30f2299`, with zero decoded
PTS gaps over 25 ms and zero dropped packets in those acceptance rows. An earlier
H.265 hour on that same candidate had a separate 17-packet late-drop/decoder gap;
it remains recorded, not relabelled as a pass. The original board build was restored.

The egress detector is a suspicion, not permission to close a socket later without
checking it. `engine/transport.rs::ReconnectArm::poll` checks fresh SRT stats on
every poll of a detector-armed episode, before and after the first reconnect deadline
(1000 ms). Successful stats plus either signal cancels the episode at once: a known,
non-negative `send_buf_pkts` below the alarm depth (only until the worker has probed,
see below), or the peer's cumulative ACK+NAK count above its value at the alarm. The
worker resumes only its unsent tail, without stop/start or the replacement-socket
rewind. At the deadline a socket libsrt still reports connected is held, not replaced
(`ReconnectEpisode::hold_due`, no backoff step spent), up to `DETECTOR_HOLD_CAP_MS`
(3000 ms) after the alarm. While held, the worker offers the original socket one
pending ring chunk every `HOLD_PROBE_MS` (250 ms) so a receiver whose uplink came back
sees the gap and NAKs it; a probe records no liveness and adds its packets to the
rewind depth. A probe goes out only while the socket's send buffer, read fresh, stays
within `HOLD_PROBE_MAX_SND_BUF_PKTS` (4096 packets, half of libsrt's default), so it
cannot wait inside libsrt past the cap, and never when a disk spool is configured: the
spool takes only the unsent tail, so a probed chunk would be lost if the spool engaged.
It pauses ordinary socket feeding during that backoff even when a disk spool is
configured.
Hard send failures, unreadable or failed stats and a hold that reaches the cap keep
the existing bounded reconnect path.
No start-RPC phase, typed failure, retry budget, IPC schema or wire protocol changes.

The 200-packet threshold is unchanged and is NOT allocated-buffer saturation.
This fixes amplification of a transient interruption, not the initial network loss.
Item 28's bounded one-hour rows are now measured; the separate residual loss-recovery
observation is not claimed fixed. Tests, signal limits and board evidence:
[`docs/notes/egress-reconnect-recovery.md`](docs/notes/egress-reconnect-recovery.md).

Five behavior changes landed in the robustness pass. Each is documented here and in the
affected ADR. The code lives on separate `robustness/c*` branches; this docs branch
(`robustness/c-docs`) rides the same PR batch.

### C1 — RIST lifecycle guard (`crates/cerastream-transport/src/rist.rs`)

**Before:** `AtomicPtr<rist_ctx>` — `stop()`/`start()` could call `rist_destroy` inline
on the caller thread while a concurrent `send()` held a raw pointer to the same context
(use-after-free).

**After:** `parking_lot::RwLock<Option<Arc<RistHandle>>>` + a dedicated `rist-reaper`
mpsc thread.

- `send()` and `stats()`: take the read guard, clone the `Arc`, release the guard, then
  call FFI through the clone. The clone keeps the context alive for the full FFI call.
- `start()` / `connect()`: run with **no guard held** (avoids a deadlock if connect
  blocks).
- `stop()` / `Drop`: take the write guard only long enough to swap the slot to `None`,
  hand the old `Arc` to the reaper thread. The reaper calls `rist_destroy` only once
  `Arc::strong_count == 1` — never on the streaming thread, never while a live `send`
  holds a clone.

`parking_lot` is added to `crates/cerastream-transport/Cargo.toml` (dep + WHY comment).

### C7 — SRT socket lifecycle guard (`crates/cerastream-transport/src/srt_transport.rs`)

Same bug class as C1 on the SRT path. `AtomicI32` holding a raw `SRTSOCKET` was
swapped and `srt_close` called inline on the caller thread while `send`/`stats` threads
could still hold the old socket value.

**After:** `parking_lot::RwLock<Option<Arc<SrtHandle>>>` + a dedicated `srt-reaper`
mpsc thread. Pattern is identical to C1:

- `send()` and `stats()`: read guard → `Arc::clone` → release guard → FFI through clone.
  (`stats()` polls `srt_bstats` + `SRTO_SNDDATA` through the clone, unlike RIST's
  push-callback stats which only confirm a live handle.)
- `start()` / `srt_connect`: runs with **no guard held**.
- `stop()` / `Drop`: write guard to swap slot, old `Arc` to reaper; reaper calls
  `srt_close` once `strong_count == 1`.

`SrtHandle` is auto `Send + Sync` (socket is `i32` + `usize`); no `unsafe impl` needed.
`payload_size` moved from a top-level `AtomicUsize` on `SrtTransport` into
`SrtHandle::Live` (bound to the socket it was negotiated with).

### C10 — Reconnect on send failure (`crates/cerastream/src/engine.rs`)

**Before:** when the appsink callback's `tx.send()` returned `Err` (receiver dropped),
the engine returned `FlowError::Error` and waited for the watchdog/systemd restart path.

**After:** `tx.send()` `Err` raises a non-blocking `Arc<AtomicBool>` reconnect request
(Release store) in addition to returning `FlowError::Error`. The `run` loop drains it
each tick via `Engine::reconnect_tick()`, which advances one episode through the existing
`ReconnectController` (`cerastream-transport::reconnect`) by **at most one attempt per
tick**:

1. exponential backoff, carried as a *deadline* in `ReconnectSchedule` (the tick returns
   immediately until it comes due)
2. `transport.stop()`
3. `transport.start(cfg)`

On `ReconnectOutcome::Reconnected`, `FrameLiveness` is re-armed so the watchdog gets a
fresh stall window and the resumed flow is not immediately killed. On `Exhausted` or
`Permanent` (after the `with_defaults()` 10-attempt window), the engine publishes a
terminal `Event::Error { SrtConnectionLost }` and leaves liveness stalled, deferring to
the watchdog/systemd restart backstop.

`reconnect_tick` must **never block the supervision thread**, and does not hold `inner`
while working (watchdog pings and IPC calls take `inner`). It snapshots `{transport Arc,
cfg clone, episode, liveness Arc}` under a short lock, drops it, runs at most one connect
attempt, then re-acquires briefly to write the advanced episode back. `ReconnectEpisode`
(the controller + its schedule) derives `Copy`, making that copy-out/advance/copy-back
clean.

Releasing `inner` is necessary but **not sufficient** — the thread that pets the watchdog
and observes SIGTERM is the same thread that calls `reconnect_tick`. The bounded window
sums to ~181 s, past both `WatchdogSec=90` and the default 90 s `TimeoutStopSec`, so
sleeping it out inside one call made systemd SIGABRT the engine mid-window (no `WATCHDOG
withheld`, no `SrtConnectionLost`) and turned `systemctl stop` into a 90 s timeout +
SIGKILL. Keep the backoff a deadline; `drive_reconnect`'s blocking form is for the pure
conformance tests only.

### C8 — EOS handling (`crates/cerastream/src/engine.rs`)

**Before:** pipeline EOS messages in `bus_loop` were silently swallowed (no arm for
`gst::MessageView::Eos`).

**After:** `bus_loop` has an `Eos` arm that publishes
`Event::Status { state: Idle, streaming: false }` (ADR-0002, no new event types).
Emit-only: no auto-teardown or reconnect is triggered. The pipeline state after EOS is
left for the caller (IPC `stop` or watchdog) to handle.

### C9 — Encoder bitrate floor (`crates/cerastream/src/engine.rs`)

**Before:** the bitrate loop could compute a target of 0 kbps and call
`set_property("bitrate", 0)`. GObject clamps `x264enc`'s `bitrate` property to 1 at the
GLib layer, but the intent was wrong and other encoders may not clamp.

**After:** a `floor_bitrate_kbps(target, min) = target.max(min).max(1)` helper is
applied at all three encoder write sites:

- `bitrate_loop` (the 20 ms control loop)
- `reload_config` (live config reload; `min` applied before `max` so the floor sees the
  new minimum)
- `set_bitrate` (direct IPC command; ceiling computed in kbps space, then floored)

No config validation change: sub-100 kbps values are not rejected at parse time. The
floor is a runtime clamp only.

## THE SPOOL ENGAGES WHEN THE RING AGES OUT, NOT ONLY ON A SEND FAILURE (2026-09-20) [EXISTS — board-reproduced on an Orange Pi 5+, fix is host-verified]

A 200 s all-links-down spool cell on a real HDMI-RX source at 4500 kbps absorbed
**0 bytes** into the configured disk spool and discarded the backlog **9 times**,
against ADR-0009 §8.1.1's own `c4` row of 10.6 MB absorbed and 0 skips. Reproduced
2/2 in the original drill and again on a fresh run with a 0.5 s sampler: across 463
samples covering the whole cell the spool directory held **0 files, 0 bytes**, so
this was never "drained before the measurement".

**`/data` headroom was not the cause**, and the fresh run measured it rather than
assuming: `min(max_bytes, free − data_reserve_bytes)` = **117,121,024 bytes** of
effective budget at cut time. The earlier "the full 1 GiB must fit above the
reserve" hypothesis is refuted by `DiskSpool::effective_budget`'s `min`.

**The cause is that the spool had exactly ONE engage site and the outage never
reached it.** `egress_chunk` engages the spool when `transport.send` fails — but
ADR-0009 §3.5's early detector declares the egress down from the **`SRTO_SNDDATA`
depth alone** and sets `blocked = true`, and a blocked worker never offers the
socket a chunk, so `egress_chunk` is not called for the entire outage. §6.5 then
ages the ring out with the disk tier still empty. The board journal is unambiguous:

```
+0.361  egress link down: send backlog elevated (SRTO_SNDDATA) with a stale RTT
+8.393  egress backlog aged past the catch-up window; resuming at live     (×9)
+88.853 Watchdog timeout (limit 1min 30s)!
```

Zero `the disk spool behind the ring is absorbing` lines in the whole cell.

**The fix is a second engage site at the age check** (`egress_loop`): when a spool
exists and `CatchUpRing::backlog_aged` is true, engage it and absorb instead of
discarding. `backlog_aged` is `skip_to_live`'s test without its discard — asking
`skip_to_live` is not an option, because asking it is what destroys the backlog.
Four things about it are deliberate:

- **It cannot fire on a healthy stream, and the `down` gate is what guarantees
  that.** The predicate is exactly the one §6.5 already evaluated every iteration,
  so nothing new runs until the backlog has aged past `window_secs` — but ageing
  alone is NOT enough, because a merely congested link ages its backlog too. The
  edge additionally requires the egress to be reported `down`. Without that gate a
  slow-but-alive link engages the spool, `egress_chunk` diverts every later chunk
  to disk, the `Absorbed` arm never sets `reconnect_request`, no reconnect episode
  opens, `start_drain` never fires, the spool never drains or disengages, and §9.1
  restarts the engine at 90 s with `Ring::open` wiping the segments — a dark
  stream and destroyed media on a link that never failed. §6.5's discard is the
  CORRECT answer to congestion. Locked by
  `a_congested_but_alive_link_discards_its_aged_backlog_and_never_engages_the_spool`.
- **It cannot create an engagement the ORIGINAL site could not**, which is why it
  also requires `!terminal`. `egress_chunk` sits BELOW the §9.1 terminal check, so
  once the bounded reconnect window is spent nothing could previously start
  absorbing — and a terminal worker never polls a reconnect again, so the drain
  session can never open and a first engagement there writes media nobody can read
  before `Ring::open` clears it at the restart. An already-engaged spool keeps
  absorbing past the latch: pre-existing, deliberately unchanged. Locked by
  `a_terminal_session_never_engages_the_spool_it_could_no_longer_drain`.
- **It does not touch the detector's recovery path.** `ReconnectArm::poll`
  rechecks the original socket on every poll, and a socket released before the
  1000 ms deadline is back long before the 2–8 s age check engages anything. A
  hold can last up to 3000 ms after the alarm, longer than a short ring window, so
  the age check may engage the spool during a hold. A worker with a spool
  configured sends no probe chunk at all, so the hold ends on the peer's own
  ACK/NAK, a failed stats read or the cap, and no probed chunk can fall between
  the ring and the spool. `recovered_during_detector_backoff_with_spool_keeps_the_original_socket`
  is byte-unaffected.
- **The anti-zombie property is untouched.** Absorbed bytes still record no
  liveness, so the `WatchdogSec = 90` backstop still fires and the engine still
  restarts idle — both board cells below died to the watchdog at ~+89 s.
- **Engaging is logged**, because the defect's whole signature was an outage with
  no spool evidence in the journal at all.

**The discriminator ran on the same board, same source, same config — only the
bitrate changed.** At **300 kbps**, 263 KB of `SRTO_SNDDATA` takes ~7 s to
accumulate, so §3.1's ~5.2 s `send()` window wins the race instead: the engine
logged `transport send failed; the disk spool behind the ring is absorbing` at
**+5.126 s** and absorbed **3,727,680 bytes with 0 skips**. That is also why Rock
never reproduced it — its synthetic ~155 kbps source cannot reach the 200-packet
alarm depth before `send()` starts failing, so Rock has only ever exercised the
send-failure engage site.

Regression lock:
`a_detector_blocked_worker_spools_its_aged_backlog_instead_of_discarding_it`
(mutation-verified RED, and its stderr reproduces the board's exact two-line
signature) plus `backlog_aged_answers_skip_to_lives_question_without_destroying_the_backlog`.
`a_ram_only_outage_does_abandon_a_backlog_older_than_the_window` is the negative
control: with no spool the discard is unchanged.

**Proof boundary.** The defect is board-reproduced and the mechanism is proven on
hardware by the bitrate discriminator. The fix was then **verified on an Orange Pi
5+**: the exact 4500 kbps cell absorbed **52,068,720 B across 13 segments with 0
skips** against its own parent's **0 B / 9 skips**, the 300 kbps send-failure
control still engaged with 0 skips, the §9.1 watchdog still fired at cut+88.456 s
(identical to the base, so absorbed bytes still record no liveness), and a
short outage under the window never engaged at all.

Two limits are stated rather than smoothed over. **The 52 MB was never delivered
to a receiver inside that cell** — the watchdog restarted the engine at cut+88.5 s
by design, so the session ended before the post-heal window; "absorbed" is proven,
"delivered end-to-end from a 200 s outage" is not claimed. And the board ran the
**unguarded** build: the `down` gate above was added afterwards, in review. That
gate provably cannot alter any cell the board ran, because §3.5's detector stores
`down` before it `continue`s and the age edge is only reachable on a later
iteration — every hardware-observed behaviour is preserved, and the board's own
regression test still passes with the gate in place.

**A separate latent defect this investigation surfaced and did NOT fix:**
`buffering::drain_step`'s replay `transport.send` records no egress liveness, so a
spool replay longer than the remaining watchdog window would be killed mid-replay
even though real bytes are reaching the receiver. It is unreachable in the 200 s
cell (the watchdog preempts at 90 s) and is out of scope here.

## EGRESS SPOOL RING (Tasks 29–32) [EXISTS]

A disk-backed bounded **spool ring** at egress, default **OFF**. It is an
**app-side** ring (`crates/cerastream/src/spool/`), **not** a GStreamer buffer
element — it sits BESIDE the `appsink → transport` path, never inside the
pipeline, so it can never block upstream capture/encode. The egress topology
stays `mpegtsmux → appsink → libsrt FFI` UNCHANGED. Task 29 shipped the seam,
Task 30 the discontinuity rewrite, **Task 31 the all-links-down engage + drain
coordination**, **Task 32 the buffering `Status` event + disk-usage telemetry**
(below).

- **Flag + keys** (`[spool]` in `crates/cerastream-core/src/config/mod.rs`):
  `enabled` (default `false`), `max_bytes` (default `1073741824` = 1 GiB =
  `SPOOL_MAX_BYTES`), `data_reserve_bytes` (default `536870912` = 512 MiB =
  `SPOOL_DATA_RESERVE_BYTES`), `dir` (default `/data/ceralive/spool`). Legacy-INI
  migration parity in `config/ini.rs`.
- **Effective budget** = `min(max_bytes, free(dir) − data_reserve_bytes)`, read
  live via a `statvfs` free-space probe (injectable for tests). `0` ⇒ the
  reserve is breached (low-space).
- **Producer seam** (`egress_chunk` in `crates/cerastream/src/engine/pipeline.rs`,
  called by `attach_appsink`): the appsink hands every encoded chunk here. Online (or no
  spool — `build_spool()` returns `None` when `!enabled`, so the path is
  byte-identical to a build without it) it is one relaxed `is_engaged()` load then
  the unchanged `transport.send()`. The callback NEVER blocks beyond a single
  synchronous segment write (sub-ms for tens-of-KB chunks to eMMC; not threaded
  off because the GStreamer streaming thread is the sole writer ⇒ ordering is
  trivially correct).
- **All-links-down detection** — when the live `transport.send()` fails (blocking
  socket ⇒ a broken link, not backpressure), `egress_chunk` **engages** the ring
  (`set_engaged(true)`), diverts THAT chunk to `/data`, signals the supervisor to
  reconnect, and returns `Ok` so the pipeline stays alive. Subsequent chunks route
  to disk via `DiskSpool::try_spool` (which re-checks engagement UNDER the ring
  lock, closing the append-vs-drain-disengage race). With no spool configured the
  legacy reconnect-and-error path is kept (return `Err`).
- **Reconnect → bounded FIFO drain** — `reconnect_tick`'s
  `ReconnectOutcome::Reconnected` arm opens a *drain session* (sets
  `Session.draining`, does NOT disengage yet so the appsink keeps buffering to the
  tail in order). The supervision loop's `drain_tick` then replays the ring FIFO
  to the transport in **bounded batches** (`DRAIN_BATCH_CHUNKS` = 256 per run-loop
  iteration) so a big flush never starves the watchdog ping or SIGTERM handling.
  When the ring catches up, `DiskSpool::drain_next` disengages **atomically under
  the ring lock** (`DrainStep::Done`) and live pass-through resumes. A mid-drain
  send failure re-requests a reconnect and leaves the (still-engaged) ring
  buffering; a disk read error drops the ring and resumes live.
- **Watchdog** — while buffering, `egress_chunk` records a frame-liveness tick on
  every spooled chunk, so `watchdog_healthy()` reads "alive, just buffering" and
  the ping keeps flowing; only a true frame stall (no egress at all) lets liveness
  lapse and withholds the ping (the systemd-watchdog liveness contract is intact).
- **Buffering `Status` event + disk-usage telemetry (Task 32)** — `buffering_tick`
  (driven each run-loop iteration alongside `drain_tick`) publishes a `Status`
  event over the IPC event bus on a spool state edge: engage (buffering starts) →
  `buffering: true` with `spooled_bytes` + `data_headroom_bytes`; drain/recover →
  `buffering: false`; plus a `disk_warning` flag once spool usage crosses
  `SPOOL_WARN_PERCENT` (80%) of the effective budget. It is **rate-limited** — only
  edges and a 1 s heartbeat while buffering reach the bus (the SRT-stats cadence),
  never every iteration (`BufferingState` holds the last-published snapshot). The
  IPC contract is **additive**: the four fields are new optional members of the
  existing `Status` event (`Event::status`/`Event::buffering_status` in
  `cerastream-ipc`, mirrored in the `statusEventSchema` Zod), so existing
  `@ceralive/cerastream` consumers are unaffected.
- **LOW-SPACE** (`free(dir) < data_reserve_bytes` ⇒ budget `0`): `try_spool`
  returns `DroppedLowSpace` (drop incoming, producer never blocks); the ring keeps
  draining.
- **Bounded ring / drop-oldest**: fixed-size segment files (`SEGMENT_BYTES` =
  4 MiB) with an in-memory index; at budget the oldest segment is evicted (ring
  overwrite, never blocks the producer). Each record is a `u32`-LE length prefix +
  chunk, so a drained record replays buffer-for-buffer identical to the live
  appsink output.
- **Discontinuity flag on the replay seam (Task 30)** — `drain_tick` rewrites the
  MPEG-TS adaptation-field `discontinuity_indicator` (ISO/IEC 13818-1: byte 3 AFC
  bits, adaptation-field flags bit 7) on EXACTLY the first drained TS packet of a
  session — by editing the packet bytes (`set_discontinuity_indicator` /
  `mark_chunk_discontinuous`), never a GStreamer buffer flag. A payload-only
  packet grows an adaptation field in place; a `Session.drain_first_packet` flag
  (held across the multi-tick drain) guarantees every subsequent replayed packet,
  and the steady-state live path, stays byte-for-byte unchanged.
- **Cannot fill `/data`**: 1 GiB ring + 512 MiB reserve against the 2048 MiB
  `/data` floor (`image-building-pipeline/docs/partition-contract.md`).
- **`libc`** is added to the bin (`statvfs(3)` only, libc-only like `sd-notify`,
  so it still cross-compiles to the aarch64 image).

Anti-patterns: don't put the spool in the GStreamer graph (it must never block
upstream); don't spool to `/tmp` or memory (segments live on `/data`); don't let
the flag-OFF/online path touch the disk; don't thread the appsink disk write off
or block the streaming thread beyond one synchronous write; don't drain the whole
ring inline in `reconnect_tick` (that would starve the watchdog — use the bounded
`drain_tick`); don't disengage the ring before the drain catches up (FIFO order).

## DOCS DISCIPLINE (Rule A)

**Keyframe event routing [EXISTS].**
Engine `2026.9.4` combines this fix (#169) with the canonical libuvcsrc
dependency (#168). Bindings `2026.9.7` correct `applied` to a boolean; the older
`2026.9.6` validator rejects `false`. Publish before consumer upgrades.

`request-keyframe` must send the upstream
force-key-unit event **into the encoder src pad**. Pushing it from the encoder
sink skips the encoder and sends it toward capture instead. Return the actual
event acceptance boolean, never an unconditional `applied:true`. The result is
event acceptance, not a synchronous assertion about encoded NALs. The host tests
observe the encoder-entry boundary and refusal; OPi endpoint-toggle evidence and
proof limits are in [`docs/notes/keyframe-routing.md`](docs/notes/keyframe-routing.md).

Any behavior/structure change updates this `AGENTS.md`, the `README.md`, and the
affected `docs/` files in the SAME PR. The ADRs and `docs/ARCHITECTURE.md` are the
canonical decision record — keep them current.
# UVC canonical naming

`gstlibuvcsrc` supplies portable H.264/H.265 capture through canonical `libuvcsrc`.
Existing engine factory `libuvch264src` remains a supported alias (as does
`libuvch26xsrc`). This package/docs rename does not change discovery, graph
factories, admission allowlists or persisted IDs. The release package depends on
`gstreamer1.0-libuvcsrc`; publish that provider before releasing this change.
See [`docs/notes/uvc-h264.md`](docs/notes/uvc-h264.md) for the no-generic-fallback
contract and the distinction between portable capture and RK3588 silicon.
