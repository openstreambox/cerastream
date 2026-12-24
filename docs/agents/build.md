<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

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
controls, and scope limits: [`idle-preview-cleanup.md`](../notes/idle-preview-cleanup.md).

**WebRTC callback ownership (C2).** `preview/webrtc/ice.rs::WebrtcConsumer`
retains all three signal-handler IDs and its current offer promise. `detach(self)`
uses the same `Drop` cleanup as implicit drop: disconnect handlers, interrupt/drop
the promise, then pipeline NULL once every offer apply settled, waiting at most 1 s
and otherwise quarantining the PLAYING graph until the apply settles; never NULL
under an apply. New viewers are refused once 4 graphs are quarantined
(`QUARANTINE_LIMIT`). Already-admitted viewers can still add their graphs, so at
most 3 plus the configured viewer slots can accumulate (5 with the default 2
slots). Promise callbacks use weak bin refs; a new offer
interrupts its predecessor outside the mutex. Keep the IDs and cancellation owner:
NULL alone does not release callback captures while another bin owner survives.
Host regressions in `webrtc_live` cover connected/unanswered cycles and a retained
pending promise; `webrtc_ws_lifecycle` traces actual server-created bins and requires
received RTP on the connected arm; `webrtc_ws_apply` rejects or never answers the
server's offer apply. Both are explicitly selected in CI. No board or
RSS-row closure is implied; unbounded appsrc buffering is a separate follow-up.
Evidence: [`WebRTC lifecycle`](../notes/webrtc-remote-preview.md#session-callback-ownership-2026-09-18),
[bounded apply teardown](../notes/webrtc-remote-preview.md#teardown-never-closes-ice-under-an-offer-apply-and-never-waits-unboundedly-2026-12-01).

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
see [`docs/notes/transport-bitrate-feedback.md`](../notes/transport-bitrate-feedback.md).

```bash
cargo build
cargo nextest run --all          # PRIMARY runner — unit tests + fixture integrity guard
cargo test --all                 # FALLBACK runner (also runs doctests; nextest does not)
cargo clippy -- -D warnings
cargo fmt --check
scripts/check_unwrap_audit.sh  # no production `.unwrap()`; cfg(test)-aware
cargo test -p cerastream-ipc
```

The `ceraui-client-live` job builds `ipc-echo-server` and runs CeraUI's live
client test with the exact Bun version in CeraUI's `packageManager` field.
See [commands](commands.md) for the local equivalent.

**Test runner: cargo-nextest (Task 24).** `cargo nextest run --all` is the primary
test runner; it executes each test in its own process and schedules all test
binaries in parallel, cutting the local suite ~73s → ~27s (PR-fast mode, measured
before/after in the local run ledger).
Config lives in [`.config/nextest.toml`](../../.config/nextest.toml): the timing-sensitive
engine-lifecycle soaks (`e2e_stream`, `store_and_forward`, `crash_restart`,
`concurrent_start`, `notify_integration`) are pinned to a single-threaded
`serial-integration` test-group and retried under CI load. `meter_sidecar_live`
shares the group because ALSA provider probes can omit an owned PCM.
`restart_completeness` also stays in the serial group, with zero retries, but
gives its engines a private GStreamer registry and an isolated PipeWire runtime.
With `CERASTREAM_RUN_REAL_PIPEWIRE=required` and the fixture tools and provider
installed, it compares the exact `cs-silent` ID across restart. Otherwise it
runs the same checks against an empty runtime, not the desktop daemon.
The restart test waits for the SRT receiver's PLAYING message before booting
the replacement, queues the READY snapshot and START together, then samples
again after STOP. On the private graph it subscribes to device events before
adding a temporary source with `pw-cli`, checks the exact augmented registry,
and waits for the committed removal before comparing to READY. The empty
runtime has no source producer; it requires completed initial enumeration or
an unavailable monitor before comparing the empty lists. `pw-cli` is part of
the fixture prerequisites because the test uses it to observe committed
registry changes after STOP. The Linux integration harnesses use pidfds to
bound child exit waits, with a bounded SIGKILL/reap path if pidfd setup fails.
Everything else runs parallel. The run set matches `cargo test --all`, which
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

Stock camera discovery requires the target suite's unmodified
`gstreamer1.0-plugins-good`. See [camera discovery](video-discovery.md) for
startup, worker bounds, and qualification limits.

## Build & test

The `fixture_render_freeze` integration test [EXISTS] pins the byte-exact builder
render for all 126 golden fixture inputs, including unsupported results. Run it
with `cargo nextest run -p cerastream-core --test fixture_render_freeze --test golden_fixtures`.
Its snapshots live in `crates/cerastream-core/tests/fixtures/render-freeze/`;
`UPDATE_FIXTURES=1` deliberately rewrites them and is never set in CI.

The [host memory-cycle gate](../notes/host-memory-cycles.md) checks creation/free
balance after every synthetic stream stop and must reject planted retention.
`python3 scripts/check_memory_cycles.py check <fresh-output-dir>` runs the CI
contract; `measure` runs the historical fixed 20/320-cycle allocator comparison.
Linux/glibc defaults to fixed allocation thresholds plus periodic free-page
reclamation, without changing arena counts; `CERASTREAM_ALLOCATOR_POLICY=system`
opts out.
See [allocator maintenance](../notes/allocator-maintenance.md) for the cadence,
cost instrumentation, and outstanding OPi hardware gate. RSS is not ownership
proof, and no board row or resident-byte budget is approved by the host check.

The workspace Clippy table carries a bounded six-lint pedantic/nursery subset; it
does not enable either group wholesale. The complete discovery list, selection
rationale, production `unwrap`/`expect` audit, and dead-code/dependency sweep are in
[`docs/notes/static-quality-audit.md`](../notes/static-quality-audit.md).

RK3588's first-party `mpph264enc`/`mpph265enc` expose `bitrate` in bits/second;
the HAL keeps that property name separate from the `venc_bps` lookup handle so
runtime writes retain raw-bps scaling.

Transport feedback already drives that write: the engine's 20 ms loop reads the
local SRT socket through `Transport::stats()`, converts it to `LinkStats`, and
steps the existing adaptive controller. Host seam tests verify that simulated
send-buffer/RTT pressure lowers the real x264 encoder property and that it rises
again after pressure clears, within the live atomic bitrate bounds. This is
property-level host evidence, not board validation or measured network throughput.
The [feedback verification note](../notes/transport-bitrate-feedback.md) records
the existing wiring, ACK limitation, and mutation-RED evidence.

The primary test runner is [cargo-nextest](https://nexte.st) (`cargo install
cargo-nextest --locked`): it runs test binaries in parallel and is configured in
[`.config/nextest.toml`](../../.config/nextest.toml). Timing-sensitive engine soaks and
tests that enumerate or open real host ALSA capture PCMs share a single-threaded
group; only the timing-sensitive soaks retry. `cargo test --all` is the documented
fallback and the doctest path. Same run set in both — see `AGENTS.md` "BUILD".

The two long lifecycle soaks (`tests/e2e_stream.rs`, `tests/store_and_forward.rs`)
honor `CERASTREAM_E2E_SECS`: PR CI sets a short value (`5`) for a fast gate, release
CI leaves it unset for the full 60 s soak. The env var only shortens deliberate soak
sleeps — every assertion runs in both modes (see `AGENTS.md` "Soak gating").

The release `.deb` is built **inside `debian:${TARGET_SUITE}-slim`** on a native-arch
runner, not on the runner's own Ubuntu: the device rootfs is trixie (glibc 2.41) and
the runner's userland is its own, so a natively-linked engine can import symbols the
board cannot resolve. The suite, its GLIBC floor and the ABI-matched `gst-plugins-rs`
pin all live in [`ci/cross/target-suite.env`](../../ci/cross/target-suite.env) and reach the
job's `container:` through a `resolve-suite` prepare job's outputs. After the build,
[`ci/check-glibc-floor.sh`](../../ci/check-glibc-floor.sh) inspects both shipped ELFs and the
`.deb` declares `libc6 (>= <floor>)`. A `workflow_dispatch` run with `publish: false`
validates the whole path — build, gate, package, smoke — without tagging or releasing.
See [`ci/cross/README.md`](../../ci/cross/README.md).

The workflow cache contract is checked by `bash tests/ci/workflow-cache-contract.sh`
in the Rust CI gate. Bun-installing jobs cache `~/.bun/install/cache` by the Bun lockfile;
Rust jobs cache the Cargo registry, Cargo git checkout, and build targets. The release
matrix caches only compressed Cargo dependency stores and reusable release dependency
artifacts, capped together at 1 GB per lane. Serialized pre/post-release maintenance
evicts least-recently-used caches to 7 GB, reserving the two-lane matrix below GitHub's
10 GB repository quota. Entries remain separated by architecture, compiler fingerprint,
the CeraLive SRT build contract, and the immutable `gst-plugins-rs` source commit. The
aarch64 cross-build uses BuildKit's GHA layer cache. Release cache eviction remains
dispatch-only and grants Actions write permission only to its two quota jobs.

Release provenance is fail-closed too. The workflow accepts only canonical `main`,
carries one validated full SHA through every build checkout and the binary's
`CalVer+short-SHA` stamp, atomically claims a protected Git tag at that commit, and
refuses any existing release before the claim and again before upload. The GitHub
Release stays draft until tag identity and every downloaded asset byte match the build;
after publication, immutable-release enforcement and a final tag check precede APT
dispatch. Container lanes persist Git trust for exactly the mounted checkout after
`actions/checkout` restores its temporary `HOME`, then reassert that `HEAD` equals the
validated SHA before Cargo runs. A release build can no longer fall back to
`+unknown`. The historical `v2026.8.6` mismatch, repository policy, failure cleanup,
and positive/negative tests are documented in
[`docs/notes/release-integrity.md`](../notes/release-integrity.md).

Audio backend selection is additive on the control contract. `start.audio.backend`
can override persisted `[audio] backend` for one session; absence keeps the persisted
value. `reload-config.audio.backend` records the next-session value and reports
`applies: "next-session"`. While idle, the engine immediately restarts its owned
backend-bound device monitor, clears and reseeds the registry, and waits for bounded
initial enumeration before acknowledging. While live, the current graph and monitor
stay untouched until the next session. `get-capabilities.audio_backends` reports the
factory-supported values and effective active backend. An unavailable PipeWire
selection still fails typed; no ALSA fallback is attempted.

`get-capabilities.encoders[]` is the engine-owned per-codec encode ladder. Each
entry states its maximum resolution/framerate, accepted normalized pixel formats,
and the `4k60` qualification gate supplied by the HAL board module. On an
identified Orange Pi 5 Plus, H.264 High
and H.265 Main are `measured` for the item-28 31-minute Sony FX30 HDMI recordings:
3840×2160 at 60000/1001, normalized NV12, 8-bit encode. Exact 60/1, Rock and other
boards are not qualified; unknown board identities and other platforms remain
`untested`. These are independent media-decode passes, not harness passes or a
claim about the currently installed stack. See the
[qualification evidence and limits](../notes/4k60-qualification.md).
Unsupported codec and selected capture-format requests are
ParamsInvalid refusals prefixed `codec-unsupported` or
`input-format-unsupported` and name the rejected value.
