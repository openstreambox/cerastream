## Local preview (WebCodecs + WebRTC)

Idle-preview teardown owns one NULL worker across retries, releases its pipeline
reference before acknowledgement, and joins completed cleanup before reporting
success. The director retains a timed-out pipeline rather than dropping it and
opening replacements. While release remains unresolved, preview requests report
`device-busy` and every stream-start attempt fails with `preview-encoder-busy`.
The existing supervision tick reclaims a late successful release; a permanently
wedged native call requires service restart. Failed PLAYING builds use the same
owned cleanup. The [host ownership regressions](notes/idle-preview-cleanup.md)
cover real wedged streaming tasks/sockets, bounded retries, recovery and healthy
consumer cycles; they do not establish a spontaneous hardware hang or an RSS bound.

WebRTC teardown owns its three signal-handler IDs and its current offer promise:
both explicit detach and implicit drop disconnect handlers and interrupt the promise
before pipeline NULL. Offer callbacks hold a weak bin reference. Connected and
never-answered repeated-session tests cover both the consumer API and the real
preview WebSocket driver. The demonstrated pending-promise retention is a conditional
ownership defect, not attribution or closure of the broader RSS investigation;
the separate unbounded-appsrc-queue concern remains open. See the
[before/after evidence and limits](notes/webrtc-remote-preview.md#session-callback-ownership-2026-09-18).

`cerastream-core::preview` serves an on-demand local preview off a single shared
H.264 encode leg (Task 27): a downscaled tee tap re-encodes the program video into
keyframe-first access units and idles at zero cost until a session connects. The
preview publisher can attach an MSE (fMP4) muxer during **active streaming** sessions
as well as idle ones, so a preview renders while the program stream is live (Todo 14).
The active-session muxer is realized only when an MSE client actually connects;
WebCodecs-only and unattended sessions create no `mp4mux` sidecar. The preview leg
encodes at `key-int-max = 15` (≈0.5 s) for a fast first-frame —
the program encoder is untouched (byte-frozen fixture). Two delivery tiers (ADR-0002 §5):

- **device/LAN — WebCodecs over WebSocket**: encoded video access units,
  bridged to the browser by CeraUI.
- **remote — WebRTC attach-on-demand** (`preview/webrtc/`, feature `webrtc`): a
  `webrtcbin` consumer taps the **same** access-unit stream
  (`appsrc → h264parse → rtph264pay → webrtcbin`, no second encode) when a WebRTC
  preview session is requested, and releases every `webrtcbin` resource on session
  end. cerastream is the offerer; the browser answers. Offer/answer + trickle ICE
  ride the **preview WebSocket** with the `webrtc-offer/answer/ice/connected/failed`
  frames (ADR-0006 §2 — the JSON-RPC `preview-session` scaffolding is retained frozen
  but superseded). A source failure releases media demand before reporting the
  error; a stalled WebRTC socket write cannot hold the leg open indefinitely.
  A concurrent-session cap (default 2) rejects the third with
  `preview-error:rejected-limit`, and an unreachable peer fails typed
  (`ice_failed`/`ice_timeout`) within 30 s. **ICE is host-candidate-only — NO STUN,
  NO TURN** (ADR-0006 §5): the device and browser share a LAN, so host candidates
  are sufficient and lowest-latency, and no server-reflexive candidate leaks the
  public IP. The `webrtc` feature ships **on** in the release `.deb`. See
  [`docs/adr/ADR-0006-webrtc-preview.md`](adr/ADR-0006-webrtc-preview.md) and
  [`docs/notes/webrtc-remote-preview.md`](notes/webrtc-remote-preview.md).

For audio meters, subscribe to `audio-level` on the engine's IPC event bus.
The production preview publisher does not send levels over WebSocket. The
WebSocket tests inject synthetic levels to check framing only.

Browsers connect to CeraUI's authenticated `/preview` proxy. The backend opens
a separate loopback WebSocket without `Origin`. The engine rejects any upgrade
carrying that header, including `Origin: null`, with HTTP 403. This is not
authentication for local processes.

The engine accepts up to 16 concurrent connections on `127.0.0.1` (default
port `9997`), including pending handshakes and all tiers. It closes extra
connections before upgrade. This is separate from the WebRTC session cap.
The v1 `preview.sock` descriptor is not a listening socket.

The WebSocket upgrade and first `start` share a five-second deadline.
Incoming frames and complete messages are limited to 256 KiB, including
WebRTC answers and ICE candidates. This does not limit outgoing decoder
configuration or media.

After a broadcast overrun, WebCodecs waits for a new keyframe before forwarding
deltas. A failed WebRTC media enqueue releases media demand and reports
`preview-error` with reason `pipeline-failed`. All tiers disconnect on a failed
write or a write stalled for five seconds.

RK3588 runs a silicon-only video policy. Planned graphs and elements added later
by GStreamer bins are checked against the RK3588 factory allow-list; software
pixel paths fail as `software-pixel-path-rejected` unless the debug-only
`CERASTREAM_ALLOW_SOFTWARE_PIXEL=1` override is set. An element is judged
by its factory when it is added. A plain `bin` is not judged itself; every
element put into it is. A `capssetter` added later is judged by its settings, then
and at each change of them: it passes while all its caps are audio and `join` is
on, because it can't change video caps then. The ALSA program-audio adapter needs
it. The decoder ladder contains only `mppvideodec` / `mppjpegdec`,
and `get-capabilities.pixel_paths` reports `silicon-only`.

Preview encode now defaults to the RK3588 `mpph264enc` descriptor for both live
and idle preview. The idle director synchronously releases that encoder before a
stream graph is built and returns `preview-encoder-busy` if the bounded release
cannot be acknowledged. `preview_hw_capability` remains the same platform fact.
The additive `request-keyframe` RPC sends an all-headers upstream force-key-unit
event into the live program encoder's source pad, returning `applied:false` if
the encoder refuses the event. Acceptance is not a synchronous bitstream receipt;
the [keyframe regression note](notes/keyframe-routing.md) records the
independent hardware NAL control. Passthrough sessions refuse it with the stable
`passthrough-restart-required` prefix because they have no encoder.

The additive `hdmirx.setEdidProfile` RPC switches what the HDMI-RX receiver
advertises between two named profiles, `full` and `robust-4k60`. Rewriting an EDID
retrains the link, so it is a transaction rather than a property write: the engine
refuses while any capture leg is live, maps the driver's own `-EBUSY` onto that
same `capture-active` refusal so no errno reaches the caller, writes and then reads
the bytes back for a byte-for-byte compare, persists the choice atomically to
`/data/ceralive/hdmirx.conf` only once that compare passes, and restores the
previous profile without persisting anything when it does not. The refreshed
`list-devices` projection is returned on the result and is re-read only after HPD
relock or a bounded wait, so a client never receives the pre-switch mode list. A
corrupt, oversized or absent persisted document degrades to `full` rather than
failing a boot. See `AGENTS.md §HDMI-RX EDID PROFILES ARE A TRANSACTION`.
