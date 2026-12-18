# cerastream Architecture

cerastream is the sole streaming engine (Rust). It replaced the legacy C
`ceracoder` binary, fully retired on 2026-06-11. It
captures video, encodes it, and ships an MPEG-TS stream off the device over a bonded
SRT path. It runs as a long-lived `systemd` service (`cerastream.service`) and is
controlled by CeraUI's backend over a structured IPC channel.

This document covers crate responsibilities, the threading model, the pipeline data
flow, input-switching behaviour, and the transition plan from ceracoder. For the two
load-bearing boundary decisions, see the ADRs directly:

- **[ADR-0001](adr/ADR-0001-transport-boundary.md)** — encoder ↔ transport boundary
  (`appsink → libsrt FFI`, `Transport` trait, rejection of `srtsink`)
- **[ADR-0002](adr/ADR-0002-control-ipc.md)** — control-IPC wire format
  (JSON-RPC 2.0 / NDJSON over Unix domain socket, separate loopback preview WebSocket)
- **[ADR-0009](adr/ADR-0009-transport-survivability.md)** — transport survivability
  (drop-through, RAM catch-up ring, one egress worker, the measured recovery contract)

---

## 1. Crate Map

The workspace contains at most six crates. Each owns a single, named concern.

| Crate | Kind | Responsibility |
|-------|------|----------------|
| `cerastream-core` | lib | Pipeline orchestration, reusable source-leg builders, shared source registry, and the appsink callback. |
| `cerastream-hal` | lib | Hardware abstraction: selects the encoder element at startup (`mpph265enc`, `nvv4l2h265enc`, `qsvh265enc`, `x264enc`, …) from static layers chosen by one `match`; no runtime registration, no dynamic plugin loading, no capability negotiation. |
| `cerastream-transport` | lib | The `Transport` trait and its concrete impls (`SrtDirect`, `SrtlaFeed`, `Rtmp`, and `Rist` — a librist simple-profile sender behind the non-default `rist` feature, uninhabited otherwise). Owns the hand-rolled `bindgen` libsrt + librist FFI. See ADR-0001. |
| `cerastream-bitrate` | lib | The 20 ms bitrate-control loop: adaptive and fixed balancers ported from ceracoder, and an AIMD controller that tells a full line from an interrupted one. Reads `TransportStats` from `dyn Transport`; writes `bitrate` back to the encoder element. |
| `cerastream-ipc` | lib | JSON-RPC 2.0 / NDJSON server over `/run/cerastream/control.sock`. See ADR-0002. |
| `cerastream` | bin | Entry point: parses config, wires crates, starts `cerastream.service`. |

### Public contract vs private core

`cerastream-ipc` is the **public boundary**. Its `serde` types and `docs/adr/schema.md`
define the JSON-RPC contract. CeraUI owns the Zod mirror. Everything else is
private Rust — CeraUI never names a crate other than `cerastream-ipc`'s schema types.

To keep that boundary clean, `cerastream-ipc` is **standalone** (no internal deps) and
defines the engine seam `EngineControl` — an async trait with one method per v1
request. The engine adapter — the **`cerastream` bin** (`src/engine.rs`, Task 29) —
*implements* it, so the dependency edge points **bin → ipc**, never the reverse. The
impl lives in the bin rather than `cerastream-core` because it wires `cerastream-hal`
and `cerastream-transport`, both of which depend on core; a core-side impl would form a
dependency cycle, so ADR-0002 sanctions a bin-side adapter. Either way the
public-contract crate carries no engine internals, and the IPC layer is unit-tested
against a mock `EngineControl` with no pipeline. Runtime events are published through an
`EventBus` the server fans out to every subscribed connection. `tests/conformance.rs` emits
fixtures in `crates/cerastream-ipc/tests/fixtures/ipc/`. CeraUI syncs the corpus
and tests its Zod mirror against the pinned bytes.

The `Transport` trait in `cerastream-transport` is the **internal boundary** between
the encoder and the egress path (ADR-0001). The appsink callback and the 20 ms bitrate
loop are the only two call sites; both speak `dyn Transport` and are transport-blind.

The session owns one [RAM catch-up window](EGRESS.md#ram-catch-up-window).
Live bitrate commits can grow it in place. On socket replacement, the worker
uses the larger of the current ceiling and the ceilings recorded for sent
chunks still eligible for replay.

---

## 2. System Architecture

```mermaid
graph TD
    subgraph Device["Device (cerastream.service)"]
        subgraph Core["cerastream-core"]
            GST["GStreamer pipeline\n(programmatic, no gst_parse_launch)"]
            SW["fallbackswitch\n(input switcher)"]
            SINK["appsink callback"]
        end

        subgraph HAL["cerastream-hal"]
            ENC["HAL-selected encoder\n(nvv4l2h265enc / v4l2h264enc / x264enc)"]
        end

        subgraph Transport["cerastream-transport  [ADR-0001]"]
            TR["dyn Transport"]
            SrtlaFeed["SrtlaFeed\n(SRT → 127.0.0.1:srtla_send)"]
            SrtDirect["SrtDirect\n(SRT → ingest)"]
            Rtmp["Rtmp  (Task 26)"]
            Rist["Rist  (librist simple profile,\nfeature: rist)"]
        end

        subgraph Bitrate["cerastream-bitrate"]
            CTRL["20 ms bitrate loop\nadaptive / AIMD / fixed"]
        end

        subgraph IPC["cerastream-ipc  [ADR-0002]"]
            CTRL_SOCK["control.sock\nJSON-RPC 2.0 / NDJSON"]
        end
        PREV_SOCK["loopback preview WebSocket\n(cerastream-core)"]
    end

    subgraph Neighbors["Neighbors (separate processes)"]
        SRTLA["srtla_send\n(frozen CLI + SIGHUP + --stats-file)"]
        SYSTEMD["systemd\n(sole restart authority)"]
    end

    subgraph CeraUI["CeraUI backend (Bun)"]
        BACKEND["@ceraui/cerastream\n(in-repo client and Zod mirror)"]
        WS["WebSocket bridge\n(preview → browser)"]
    end

    GST --> SW --> ENC --> SINK
    SINK -->|"send(payload)"| TR
    TR --> SrtlaFeed & SrtDirect & Rtmp & Rist
    SrtlaFeed -->|"SRT loopback"| SRTLA
    TR -->|"stats() every 20 ms"| CTRL
    CTRL -->|"set bitrate property"| ENC

    CTRL_SOCK <-->|"Bun.connect unix"| BACKEND
    PREV_SOCK -->|"binary frames"| WS
    BACKEND -.->|"JSON-RPC"| CTRL_SOCK

    SYSTEMD -->|"SIGTERM / restart"| SRTLA
    SYSTEMD -->|"SIGTERM / restart"| IPC
```

---

## 3. Pipeline Data Flow

The GStreamer graph is built programmatically in `cerastream-core`. There is no
pipeline file and no `gst_parse_launch`. `cerastream-hal` selects the encoder element
at startup; the rest of the graph is fixed.

Two legs branch at a `tee` after the encoder:

- **Program leg** — the full-quality MPEG-TS stream handed to `cerastream-transport`
  via the appsink callback, then on to `srtla_send` (or a direct SRT ingest).
- **Preview leg** — a lower-bitrate or keyframe-only branch fed to
  `cerastream-core`'s loopback WebSocket, which CeraUI bridges to the browser.

```mermaid
flowchart LR
    subgraph Sources
        SRC_A["Source A\n(primary — HDMI/UVC)"]
        SRC_B["Source B\n(standby / failover)"]
    end

    subgraph Core["cerastream-core"]
        SW["fallbackswitch\n(≤2-frame switch)"]
        ENC["HAL-selected encoder\n(cerastream-hal)"]
        TEE["tee"]
    end

    subgraph ProgramLeg["Program leg"]
        APPSINK["appsink callback"]
        TX["dyn Transport\n(cerastream-transport)"]
        SRTLA["srtla_send\n(loopback SRT)"]
    end

    subgraph PreviewLeg["Preview leg"]
        PREV_Q["preview queue\n(drop-on-full)"]
        PREV_SINK["preview appsink"]
        PREV_SOCK["loopback WebSocket\n(cerastream-core)"]
        BRIDGE["CeraUI Bun bridge\n→ browser WebSocket"]
    end

    subgraph BitrateLoop["cerastream-bitrate"]
        STATS["stats() every 20 ms\n(non-blocking)"]
        BALANCER["adaptive / AIMD / fixed\nbalancer"]
    end

    SRC_A --> SW
    SRC_B --> SW
    SW --> ENC --> TEE

    TEE --> APPSINK --> TX --> SRTLA
    TX -->|"TransportStats"| STATS --> BALANCER -->|"set bitrate"| ENC

    TEE --> PREV_Q --> PREV_SINK --> PREV_SOCK --> BRIDGE
```

`engine/lifecycle.rs::spawn_threads` starts this control thread only when the
session has an encoder. `engine/pipeline.rs::bitrate_loop` polls `Transport::stats`
directly, converts `TransportStats` to `LinkStats`, and calls `BalancerRunner::step`
before writing the HAL-resolved encoder property. Both bitrate bounds come from
one `LiveBitrateBounds` atomic load, including the standby flag. Live commands
and the loop serialize encoder writes with a per-session lock. Adaptive and
AIMD retain their feedback history across edits to the configured limits.
A failed stats read skips that update. The
loop does not read srtla files or control RPCs. Egress separately polls the same
transport for its outage detector and owns all sends/reconnects; appsink only
queues into the catch-up ring. Throttling emits no failure or retry event.
Host pressure/recovery coverage and the ACK-only counter limitation are recorded
in [`transport-bitrate-feedback.md`](notes/transport-bitrate-feedback.md).

When `start.composition` is present on RK3588, the source side of Diagram 3 is
replaced without forking the encode tail:

```text
primary device   -> capture/decode -> rgaconvert -> NV12 DMA-BUF -> sink_0 --┐
secondary device -> capture/decode -> rgaconvert -> BGRA DMA-BUF -> sink_1 --┴-> rgacompositor -> encoder -> mux -> appsink
```

`rgacompositor` owns the PiP/PbP layout and secondary alpha. Losing the secondary
releases `sink_1`, so the element continues primary-only; the shared capture-rebind
loop restores that leg. The inverse is deliberately not true: a primary failure is
surfaced as fatal because the overlay cannot become the program. A live layout
change is one GObject property write. The default path remains the `fallbackswitch`
graph shown below.

---

## 4. Input-Switching State Machine

In the default (non-composed) mode, `cerastream-core` manages per-source health
states through `fallbackswitch`. The
switcher guarantees a gap of **at most 2 frames** between the last frame of the
outgoing source and the first frame of the incoming source — the same contract
`fallbackswitch` provides by design.

```mermaid
stateDiagram-v2
    [*] --> PRE_ROLL : source added / device detected

    PRE_ROLL : PRE_ROLL\n(buffering, not yet eligible)
    STANDBY  : STANDBY\n(healthy, ready to take over)
    ACTIVE   : ACTIVE\n(on-air — program leg feeds this source)
    FAILING  : FAILING\n(health check missed, grace period)
    DEAD     : DEAD\n(grace exhausted or device removed)

    PRE_ROLL --> STANDBY  : pre-roll complete\n(keyframe received)
    PRE_ROLL --> DEAD     : device removed during pre-roll

    STANDBY  --> ACTIVE   : manual switch (switch-input IPC)\nor failover (ACTIVE source enters FAILING)
    STANDBY  --> FAILING  : health check missed
    STANDBY  --> DEAD     : device removed

    ACTIVE   --> FAILING  : health check missed\n(no frame within deadline)
    ACTIVE   --> STANDBY  : manual switch to another source\n(≤2-frame switch contract)

    FAILING  --> ACTIVE   : health restored within grace period\n(no switch occurred)
    FAILING  --> STANDBY  : health restored after failover\n(another source took ACTIVE)
    FAILING  --> DEAD     : grace period exhausted\nor device removed

    DEAD     --> PRE_ROLL : device re-attached\n(video inventory update)

    note right of ACTIVE
        Switch contract: fallbackswitch
        guarantees ≤2 frames gap
        between outgoing and incoming
        source on any transition out
        of ACTIVE.
    end note
```

Manual switches (`switch-input` IPC request) and automatic failover both go through
`fallbackswitch`. The switcher holds a pre-rolled buffer from the standby source so
the transition is seamless. The engine's [camera coordinator](agents/video-discovery.md)
feeds the `DEAD → PRE_ROLL` re-attach path without restarting the pipeline.

Capture-family intent is resolved per device before pre-roll. An explicit
`start.pipeline` family applies to the effective selected device; every
non-selected fallback leg resolves from its own qualified caps. The same
selected ID is retained by the hotplug rebind context, so a returned fallback
cannot inherit the selected device's format. Selected-device construction or
resolution errors are fatal, while an incompatible non-selected fallback can be
skipped without aborting the program graph; signal-less readiness follows the
degrade policy independently.

---

## 5. Threading Model

cerastream runs three concurrent execution contexts. The decision to avoid a GLib
main loop is load-bearing: it lets the Rust threads that drive `send` and `stats`
compose cleanly without GLib's event-loop ownership constraints (PoC A evidence,
ADR-0001 §Context).

| Thread / task | Runtime | Responsibility |
|---------------|---------|----------------|
| GStreamer streaming thread | GStreamer internal | Drives the pipeline; calls the appsink callback on each encoded buffer. |
| appsink callback | GStreamer streaming thread | Calls `tx.send(payload)` — the only path bytes leave the encoder. Transport-blind. |
| 20 ms bitrate loop | Rust `std::thread` | Absolute-deadline loop: calls `tx.stats()` (non-blocking), feeds `TransportStats` to the balancer, writes `bitrate` back to the encoder element. Shares the libsrt socket with the appsink thread; libsrt locks internally. |
| IPC server | Tokio async runtime (in `cerastream-ipc`) | Accepts JSON-RPC connections on `control.sock`, dispatches commands to `cerastream-core` via channels, streams events back. |

The GStreamer bus is polled on a dedicated worker thread (no GLib main loop). This
is the pattern PoC A validated: `gstreamer-rs` bus polling on a worker thread
composes cleanly with the Rust threads that own `send` and `stats`.

---

## 6. Error Flow

Runtime errors travel two paths, replacing ceracoder's stderr scraping (ADR-0002):

**Synchronous errors** (a command is rejected) return a JSON-RPC error response with
a numeric code and a stable string `error.data.code` in the `cerastream.<domain>.<reason>`
namespace. The client correlates by `id` and surfaces the typed error to the UI.

**Asynchronous runtime errors** (pipeline stall, SRT connection lost, capture device
error) are delivered as `method: "event"` notifications after the client calls
`subscribe-events`. Each event carries a `code` that maps 1:1 onto CeraUI's existing
`PROCESS_ERROR_CODES` table, so Task 32 is a table swap, not a rewrite.

The full error-code inventory is in [ADR-0002](adr/ADR-0002-control-ipc.md) §Error-Code
Namespace and the concrete message catalogue in
[adr/schema.md](adr/schema.md).

On a dropped control socket, CeraUI reconnects with capped exponential backoff,
re-runs `hello`, and re-issues `subscribe-events`. It must never respawn the engine:
`systemd` is the sole restart authority (ADR-0002 §Reconnect semantics).

---

## 7. Transition Plan: ceracoder → cerastream

> **Status (2026-06-11): COMPLETED.** The generic boot-parity profile passed
> (`notes/boot-parity-results.md`) and the project decided on full retirement
> of ceracoder rather than dual-shipping: ceracoder is out of image `REPOS`
> (now `("srtla" "cerastream" "CeraUI" "srtla-send-rs")`), `versions.yaml`, and CeraUI;
> the repo is retained on GitHub for history. RK3588 hardware-gated boot-parity
> profiles remain required-but-unrun and now track as cerastream hardware
> validation; Jetson profiles are DEFERRED — not currently planned (`notes/hardware-validation.md`). The plan
> below is preserved as the historical record of the cutover.

ceracoder and cerastream were separate processes with independent `srt_startup`
refcounts. They can run side-by-side against one device libsrt `.deb` during the
cutover window (ADR-0001 §Dual-encoder ABI coexistence).

```mermaid
flowchart TD
    subgraph Wave3["Wave 3 — scaffold + stubs"]
        T16["Task 16: cerastream/ Rust workspace\n(absorbs docs/adr/ seed)"]
        T17["Task 17: @ceralive/cerastream npm stub\n(schema frozen from this point)"]
        T22["Task 22: IPC server skeleton\n(control.sock)"]
    end

    subgraph Wave4["Wave 4 — engine features"]
        T24["Task 24: SrtDirect + SrtlaFeed\n(Transport trait impl + reconnect)"]
        T25["Task 25: HAL encoder selection"]
        T26["Task 26: Rtmp transport"]
    end

    subgraph Wave5["Wave 5 — bindings + UI cutover"]
        T31["Task 31: @ceralive/cerastream bindings impl\n(Zod schema + IPC client)"]
        T32["Task 32: CeraUI backend cutover\n(ceracoder → cerastream IPC)"]
    end

    subgraph Wave6["Wave 6 — hardware + cutover gate"]
        T35["Task 35/36: RK3588 hardware QA\n(20 ms jitter probe on target)"]
        PARITY["boot-parity gate\nboot-parity.sh passes\n+ CeraUI on reload-config IPC\n+ no SIGHUP call site remaining"]
        REPOS["REPOS cutover\nremove ceracoder from image-build REPOS\nadd cerastream"]
        SIGHUP["SIGHUP shim removed\n(next cerastream release)"]
    end

    T16 --> T17 --> T22
    T22 --> T24 & T25 & T26
    T24 & T25 & T26 --> T31 --> T32
    T32 --> T35 --> PARITY
    PARITY -->|"all three conditions met"| REPOS
    REPOS --> SIGHUP

    style PARITY fill:#f5a623,color:#000
```

The **boot-parity gate** (`boot-parity.sh`) is the hard prerequisite for removing
ceracoder from `REPOS`. All three conditions must hold simultaneously before the
cutover proceeds:

1. `boot-parity.sh` passes (cerastream boots and streams on target hardware).
2. The CeraUI backend (Task 32) is confirmed on the `reload-config` IPC path with
   no remaining `SIGHUP` call site.
3. `ceracoder` is removed from the image-build `REPOS`.

Until the gate is green, both encoders coexist in the image. After it passes,
ceracoder is removed from `REPOS` and the SIGHUP shim is dropped in the next
cerastream release (ADR-0002 §SIGHUP Disposition).

CeraUI's backend uses its own `packages/cerastream` client. It does not link to
this repository. New fields land in cerastream before the CeraUI consumer.

---

## 8. Key Constraints (summary)

These are the non-negotiable constraints that downstream tasks implement against.
Each links to its authoritative source.

| Constraint | Source |
|------------|--------|
| `stats()` must be strictly non-blocking | ADR-0001 Oracle caution 1 |
| `SrtlaFeed` stays a named variant (not collapsed into `SrtDirect`) | ADR-0001 Oracle caution 2 |
| `Rist` is a librist simple-profile sender behind the `rist` feature; uninhabited + `NotImplemented` by default (additive `Err → Ok` flip) | ADR-0001 §Decision; `rist-support` |
| No GStreamer `srtsink` | ADR-0001 §Decision (a) |
| `srtla_send` CLI, SIGHUP, and `--stats-file` are frozen | ADR-0001 §Decision (b) |
| IPC schema is additive-only within a protocol major | ADR-0002 §Versioning rule |
| CeraUI must never respawn the engine | ADR-0002 §Reconnect semantics |
| Boot-parity gate must pass before ceracoder leaves `REPOS` | learnings.md + ADR-0002 §SIGHUP Disposition |
| HAL platform policy is static layers chosen by one `match`; no runtime registration, no dynamic plugin loading, no capability negotiation | `docs/adding-a-platform.md`; `crates/cerastream-hal/src/platform/chain.rs` |
| No path above repo root in any tracked file | AGENTS.md Rule D |
