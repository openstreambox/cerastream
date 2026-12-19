# cerastream configuration

cerastream's native config format is **TOML**, parsed with `serde` in
`cerastream-core` (module `cerastream_core::config`). The legacy ceracoder **INI**
format is read **only for migration** — there is no YAML/JSON format and no new
persisted file location.

The schema mirrors ceracoder's `src/core/config.c` and extends it with three
cerastream-only sections. Defaults match `config.c:config_init_defaults`; field
names align with the cerastream IPC contract
([`adr/schema.md`](adr/schema.md)).

## Schema

```toml
[general]
min_bitrate = 300        # Kbps   (default 300; ceracoder DEF_MIN_BITRATE)
max_bitrate = 6000       # Kbps   (default 6000)
balancer    = "adaptive" # adaptive | fixed | aimd

[srt]
latency = 2000           # ms     (default 2000; range 100..=10000)

[adaptive]
incr_step      = 30      # Kbps
decr_step      = 100     # Kbps
incr_interval  = 500     # ms
decr_interval  = 200     # ms
loss_threshold = 0.5     # 0.0..=1.0

[aimd]
incr_step     = 50       # Kbps
decr_mult     = 0.75     # (0.0, 1.0]
incr_interval = 500      # ms
decr_interval = 200      # ms
bdp_threshold = false    # scale the send-buffer threshold with rate x RTT

[ipc]                    # ADR-0002 §3
socket_dir = "/run/cerastream"   # control.sock only

[preview]                # ADR-0002 §5
enabled = true
port    = 9997           # loopback WebSocket
tier    = "webcodecs"    # webcodecs | webrtc

[switching]              # ARCHITECTURE §4
mode = "manual"          # manual | auto

[platform]               # Todo 38 — OMIT to auto-detect (recommended)
hardware = "rk3588"      # rk3588 | n100 | generic; jetson is DEFERRED — not currently planned
```

`[general] [srt] [adaptive] [aimd]` are carried 1:1 from ceracoder. `[ipc]`,
`[preview]`, `[switching]`, and `[platform]` are new cerastream sections with the
defaults shown. One key is new in a ceracoder section: `aimd.bdp_threshold`, off by
default. On, AIMD's send-buffer threshold is about 1.5 x the packets in flight at the
current rate and path RTT (never below ceracoder's 100 packets, never above
`latency / 3` worth of data) instead of a fixed 100 packets, which reads any path with
more than about 1 Mbit in flight as congested. See the deviations in
`crates/cerastream-bitrate/README.md`.

### `[platform] hardware` — engine platform selector

`hardware` pins the HAL encode profile the engine uses. **Omit it** (the common
case) and the engine auto-detects the board at start: it probes
`/proc/device-tree/compatible` first — the reliable SoC marker that carries
`rockchip,rk3588` even when a board's `model` string omits the SoC (e.g. the Radxa
ROCK 5B+) — then `/proc/device-tree/model` as a fallback for boards that name the
SoC there, and finally DMI (`/sys/class/dmi/id/product_name`) for N100. It fails
safe to the `generic` (software `x264enc`) profile on an unknown or unreadable
host — it never guesses a hardware profile. RK3588 requires the case-insensitive
`rk3588` substring in compatible or model, including `rk3588s`; `rockchip` alone,
RK3576 and RK3568 resolve to `generic`. Set it only to override detection;
when the override is active the engine logs a startup warning naming both the
forced token and the auto-detected kind. The accepted tokens
(`rk3588 | n100 | generic`; `jetson` DEFERRED — not currently planned, case-insensitive) mirror CeraUI's `setup.hw`
vocabulary and `cerastream_hal::HardwareKind`; any other value is a
`platform.hardware` field error at load. When unset the key is omitted from
serialized output, so a migrated/default config stays byte-stable. The resolved
kind and its source (`detected` vs `override`) are echoed over IPC in the
`get-capabilities` `platform.hardware_kind` / `platform.source` fields.

## Semantics

- **Missing keys → defaults.** Any absent table or key resolves to its default
  (ceracoder's missing-key behaviour). A config of `{}` equals `Config::default()`.
- **Invalid values → typed error, never a silent default.** An out-of-range or
  malformed value produces a [`ConfigError`] carrying one [`FieldError`] per
  violation, each addressed by its dotted path (e.g. `srt.latency`). Range checks:
  `latency ∈ 100..=10000`, `min_bitrate ≤ max_bitrate`, bitrate/interval fields
  `≥ 1`, `loss_threshold ∈ 0.0..=1.0`, `decr_mult ∈ (0.0, 1.0]`. Field paths map
  onto the IPC `cerastream.params.invalid` error (ADR-0002).
- **Unknown keys/sections are ignored** (ceracoder semantics; also keeps the schema
  additive — ADR-0002 §4).
- **Reload** is `Config::reload(path)` — an atomic re-read used by the
  `reload-config` IPC request and the transitional `SIGHUP` shim (ADR-0002). It
  returns the new config or a typed error; the caller's current config is never
  partially mutated.

## INI → TOML migration

```bash
cerastream migrate-config --in ceracoder.conf --out cerastream.toml
```

The subcommand detects TOML from `.toml` and `.toml.example` filenames; other
extensions are treated as legacy INI. It logs a deprecation notice for INI, validates,
and writes canonical TOML. It is the path the `.deb` postinst
uses to migrate an existing `ceracoder.conf` on upgrade. A migrated file re-parses
to an equal struct (round-trip stable); an out-of-range legacy value is rejected
with a field-path error rather than silently migrated.

Library entry points (`cerastream_core::config`): `Config::from_toml_str`,
`Config::from_ini_str`, `Config::to_toml_string`, `Config::load`,
`Config::reload`, `Config::validate`, and `migrate_file`.

## Tests

`crates/cerastream-core/tests/config_tests.rs` — defaults transcribed from
ceracoder `tests/test_integration.c`, INI/TOML round-trip equality against the
fixtures in `tests/fixtures/` (`ceracoder.conf.example`, `cerastream.toml`,
`ceracoder.conf.invalid`), and field-path validation cases.
