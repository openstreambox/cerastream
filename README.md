# cerastream

cerastream is the sole CeraLive streaming engine, written in Rust. It builds
typed capture graphs for HDMI and UVC cameras, encodes with the board's hardware
encoder, and ships the stream off the device over bonded SRT/SRTLA links. It also
serves the control IPC, the local preview and the audio meter. cerastream is part
of CeraLive; the user documentation lives at https://docs.ceralive.tv.

## Hardware status

Hardware support is recorded per platform and per tested tuple, never as a blanket
claim. The [per-platform hardware validation matrix](docs/notes/hardware-validation.md)
lists what has been validated and the hardware-gated runbooks, and
[adding a hardware platform](docs/adding-a-platform.md) explains the platform layers and identity detection.

## Build and test

```bash
cargo build              # build the whole workspace
cargo nextest run --all  # primary runner — unit tests + golden-fixture integrity guard
cargo test --all         # fallback runner (also covers doctests; nextest does not)
cargo clippy -- -D warnings
cargo fmt --check
scripts/check_unwrap_audit.sh  # cfg(test)-aware production unwrap gate
```

Platform prerequisites, test runners, soak settings and release packaging are in
[docs/agents/build.md](docs/agents/build.md). The full gate list that CI runs is in
[docs/agents/commands.md](docs/agents/commands.md).

## Run

```bash
cerastream run --config <toml>     # serve the control plane + engine (the systemd unit)
cerastream check-config <path>     # validate a config (TOML or legacy INI); exit 0/1
cerastream migrate-config --in <ini> --out <toml>   # legacy ceracoder INI → native TOML
cerastream --version               # CalVer + git short SHA (e.g. 2026.6.0+7d8eae1)
```

The config format is described in [docs/config.md](docs/config.md). How the engine
runs as `cerastream.service` under systemd, including readiness, watchdog and
shutdown, is in [docs/SERVICE.md](docs/SERVICE.md).

## Architecture

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): crate map, threading model and data flow.
- [docs/CRATES.md](docs/CRATES.md): the approved crate set and the add-a-crate policy.
- [docs/PIPELINES.md](docs/PIPELINES.md): the generated pipeline catalog.
- [docs/PIPELINE-GRAPH-BUILDER.md](docs/PIPELINE-GRAPH-BUILDER.md): how the typed graph builder assembles pipelines.
- [docs/SOURCES.md](docs/SOURCES.md): capture sources and device discovery.
- [docs/PREVIEW.md](docs/PREVIEW.md): CeraUI proxies the loopback preview WebSocket (16 connections across all tiers).
- [docs/EGRESS.md](docs/EGRESS.md): the egress spool ring.
- [docs/adr/](docs/adr/): architecture decision records.

## Control IPC

CeraUI drives the engine over JSON-RPC 2.0 framed as NDJSON on the Unix socket
`/run/cerastream/control.sock`. The wire contract is
[docs/adr/schema.md](docs/adr/schema.md) together with
[ADR-0002](docs/adr/ADR-0002-control-ipc.md).
CeraLive's TypeScript client lives in [CeraUI](https://github.com/CERALIVE/CeraUI/tree/main/packages/cerastream).
To write your own client, implement [docs/adr/schema.md](docs/adr/schema.md);
[crates/cerastream-ipc/tests/fixtures/ipc](crates/cerastream-ipc/tests/fixtures/ipc) is the conformance corpus.

With Adaptive or AIMD, editing bitrate limits preserves the controller's
response to congestion. A higher minimum can still raise the target.

Over SRT, neither raises a target that the encoder doesn't fill, as on a dark picture.
After a standby the stream resumes at the last rate that it did fill
([details](crates/cerastream-bitrate/README.md#deliberate-semantic-deviations)).

AIMD keeps the bitrate through a short interruption of the line and cuts it when the
line is full. Media held back meanwhile goes out paced, with the time it was produced;
what can no longer arrive in time is dropped
([design](docs/notes/egress-reconnect-recovery.md#after-the-hold-production-time-and-a-paced-release)).

Use the audio identifiers returned by `list-devices`. PipeWire names pass
through unchanged. The engine checks [ALSA selections](docs/SOURCES.md)
when it configures capture, not when it saves a preference. It accepts
ordinary hardware and plugin names without a fixed list of models.
For RIST, specify the
relay name or IP address and port separately. If you enable disk buffering,
give cerastream a dedicated directory owned by the service account.

## Versioning

CalVer (`YYYY.MINOR.PATCH`), mirroring the CeraUI Debian package convention
([`CeraUI/docs/APT_VERSION_CONTROL.md`](https://github.com/CERALIVE/CeraUI/blob/main/docs/APT_VERSION_CONTROL.md)). All
workspace crates share one version in `[workspace.package]`; the IPC schema version is tracked
separately as `SCHEMA_VERSION` in `crates/cerastream-ipc` and in `docs/adr/schema.md`.

## Documentation

| Doc | What |
|-----|------|
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | Crate map, threading model, data flow, transition plan (4 diagrams) |
| [`docs/CRATES.md`](docs/CRATES.md) | The approved six-crate set + the add-a-crate policy |
| [Bitrate controller](crates/cerastream-bitrate/README.md) | How Adaptive uses fractional round-trip times to recover after congestion, and how AIMD tells an interruption from a full line |
| [`docs/adding-a-platform.md`](docs/adding-a-platform.md) | Platform layers and identity detection: RK3588/RK3588S require the `rk3588` chip substring; other Rockchip chips resolve to Generic |
| [`docs/adr/ADR-0001-transport-boundary.md`](docs/adr/ADR-0001-transport-boundary.md) | encoder ↔ transport boundary (`appsink → libsrt FFI`, `Transport` trait) |
| [`docs/adr/ADR-0002-control-ipc.md`](docs/adr/ADR-0002-control-ipc.md) | control-IPC wire format (JSON-RPC 2.0 / NDJSON over UDS) |
| [`docs/adr/ADR-0009-transport-survivability.md`](docs/adr/ADR-0009-transport-survivability.md) | transport survivability: drop-through, RAM catch-up ring, one egress worker, and the measured recovery contract |
| [`docs/adr/schema.md`](docs/adr/schema.md) | v1 IPC message inventory |
| [`docs/boot-parity-gate.md`](docs/boot-parity-gate.md) | the cutover gate (`tests/boot-parity.sh`) |
| [`docs/notes/cloud-obs-compat.md`](docs/notes/cloud-obs-compat.md) | cloud-OBS ingest compatibility review |
| [`docs/notes/camlink.md`](docs/notes/camlink.md) | Cam Link 4K colorspace fix: in-graph YUY2 caps by USB id |
| [`docs/notes/uvc-h264.md`](docs/notes/uvc-h264.md) | UVC/DJI H.264 source: consume `libuvch264src` as a dependency |
| [`docs/notes/source-id-vocabulary.md`](docs/notes/source-id-vocabulary.md) | VideoSource-id vocabulary: why the engine rejected its own advertised ids, and the alias table that fixes it |
| [`docs/notes/hdmirx-negotiation.md`](docs/notes/hdmirx-negotiation.md) | RK3588 HDMI-RX capture negotiation: the receiver's per-chroma offering, the 8-bit capture limit, why the FX30/FX3 line offers no 4:2:0 workaround, and the RGA2/RGA3 converter verdict |
| [`docs/notes/hardware-validation.md`](docs/notes/hardware-validation.md) | Per-platform encoder validation matrix + aarch64 cross-compile + hardware-gated runbooks |
| [`docs/notes/rk3588-mpp-tee-allocation.md`](docs/notes/rk3588-mpp-tee-allocation.md) | Orange Pi preview-tee allocator loss: disproven stride-env workaround and plugin follow-up contract |
| [`docs/notes/store-and-forward.md`](docs/notes/store-and-forward.md) | Store-and-forward design: attach point, discontinuity handling, `/data` bounds, config flag, replay validation |
| [`docs/notes/gst-plugins-packaging.md`](docs/notes/gst-plugins-packaging.md) | `fallbackswitch`/gst-plugins-rs packaging decision (ship the `.so` in the cerastream `.deb`) |
| [`docs/notes/ci-cache-contract.md`](docs/notes/ci-cache-contract.md) | CI dependency-store and build-cache contract |
| [`ci/cross/README.md`](ci/cross/README.md) | aarch64 cross-compile sysroot (Docker-reproducible: gcc-aarch64 + GStreamer + libsrt) |
| [`docs/SERVICE.md`](docs/SERVICE.md) | Service and supervision: the systemd unit, readiness, watchdog, shutdown and the CLI |
| [`docs/PIPELINE-GRAPH-BUILDER.md`](docs/PIPELINE-GRAPH-BUILDER.md) | Pipeline graph builder |
| [`docs/SOURCES.md`](docs/SOURCES.md) | Sources and device discovery |
| [`docs/PREVIEW.md`](docs/PREVIEW.md) | Local preview over WebCodecs and WebRTC |
| [`docs/EGRESS.md`](docs/EGRESS.md) | RAM catch-up window, live bitrate changes and disk spooling |
| [`docs/notes/engine-behavior.md`](docs/notes/engine-behavior.md) | Engine behavior summaries carried over from the former README |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | How to build, test and send changes |

## Contributing

Contributions are welcome. Read [CONTRIBUTING.md](CONTRIBUTING.md) before you open
a pull request.

## Security

Report vulnerabilities privately through GitHub private vulnerability reporting:
https://github.com/CERALIVE/cerastream/security/advisories/new. See the CeraLive
security policy: https://github.com/CERALIVE/.github/blob/main/SECURITY.md

## License

cerastream is free software, licensed under the GNU General Public License, version 3
or (at your option) any later version; see [LICENSE](LICENSE). The bitrate control
in `crates/cerastream-bitrate` comes from ceracoder, Copyright (C) 2020 BELABOX
project and (C) 2026 CERALIVE, under the same license; see [NOTICE](NOTICE). Its
`adaptive` and `fixed` balancers are ports; `aimd` keeps ceracoder's name and settings
and has a controller of its own. The
CeraLive name and logo are not covered by this license:
https://github.com/CERALIVE/.github/blob/main/BRAND-ASSETS-NOTICE.md

## Credits

cerastream builds on the work of these projects:

- [BELABOX belacoder](https://github.com/BELABOX/belacoder), the BELABOX encoder.
- [ceracoder](https://github.com/CERALIVE/ceracoder), the C engine that cerastream replaced.
- [GStreamer](https://gstreamer.freedesktop.org/), the media framework.
- [gst-plugins-rs](https://gitlab.freedesktop.org/gstreamer/gst-plugins-rs), which provides `fallbackswitch`.
- [SRT](https://github.com/Haivision/srt), the Secure Reliable Transport library.
