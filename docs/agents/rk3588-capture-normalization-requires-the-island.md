<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

## RK3588 CAPTURE NORMALIZATION REQUIRES THE ISLAND [EXISTS]

The appsink-terminated capture probe has no downstream encoder pool. Its
`capture/probe_caps.rs` adapter requests explicit DMA-BUF output after RGA in a
cloned graph, so the converter creates its own pool. Source caps, software legs
and the original live graph remain unchanged; the installed MPP importer uses
plain caps for mappable DMA-BUFs. Probe success does not resolve the separate
live switch/tee allocation boundary. Mechanism and failing-first board regression:
[`docs/notes/capture-dmabuf-allocation.md`](../notes/capture-dmabuf-allocation.md).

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
`2026.9.2` was prepared here; engine release `v2026.9.2` was published 2026-09-06.
SMPTE starvation now reproduces locally with synthetic sources: frame-count PTS
lags the switch's output floor under slow generation. `pipeline::build_leg`
timestamps completed synthetic frames from the pipeline clock before videorate;
capture timestamps and allocation routing remain unchanged. Four portable
regressions cover both patterns, round-trip switching and shared pixel memory.
Hardware confirmation is still outstanding; the original ignored hand-built
hardware fixture does not consume this production-builder fix. See
[`docs/notes/synthetic-fallback-timing.md`](../notes/synthetic-fallback-timing.md)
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
their typed causes. Schema 0.17.0, published in package 2026.9.5, gains `unsupported-format`,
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
[`docs/notes/capture-leg-resilience.md`](../notes/capture-leg-resilience.md).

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
[`docs/notes/hdmirx-negotiation.md`](../notes/hdmirx-negotiation.md). The separate
program `mpp_tap` is unchanged.

`get-capabilities.platform.converter` now reports `librga` or `none`.
The wire enum retains `v4l2-rga2` for compatibility with older producers;
no schema or binding version changes. Absence still means a legacy emitter.
`SOFTWARE_I420` remains the unchanged default for every other platform.

The builder uses declared `mppvideodec` / `mppjpegdec` without decoder size/format
heuristics. Missing installed MPP factories return `NoCandidates`, never another
decoder. Static SRT uses `tsdemux` and explicit AAC decode (`aacparse → avdec_aac`);
runtime RTMP/SRT use caps-selected parsers and the same required video declarations.
`tsdemux` serves sound and picture from one thread, so the runtime embedded-audio
chain starts with a queue. Without it a paused feed can park that thread in the
muxer, which freezes the picture and keeps a stop's EOS out of the source.
A sender that changes its program layout gets new `tsdemux` pads before the old
ones end. The first new pad that can be decoded takes over the picture or the sound.
A sound track that ends or cannot be decoded leaves the picture running and sets
`audio_silenced` until decoded sound arrives again. A decoder that does not close stays
in the pipeline and no second one is opened: the session's release then waits for it.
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

