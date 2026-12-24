<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

## AUDIO SWITCHING (Phase 1.5)

**Vetted microphone recovery [PARTIAL; synthetic host evidence only].**
`check-mic-routes` enumerates the USB report cohort independently of sound,
joins current capture/control and udev evidence and compares two bounded snapshots.
Incomplete members cannot establish uniqueness, including before a receiver
has registered a sound card. The requested backend is checked even when
it differs from the saved next-start default. If the monitor is currently
on the other backend, Check resolves the requested route against native PCM
and, for PipeWire, daemon evidence without switching the monitor or meter.
Contention on the configuration, monitor or registry returns non-proof
without waiting for the lock; the observer holds its singleton permit until
the worker returns. It does not open capture or reserve a Start. PipeWire
observation uses a bounded registry read on the selected service socket.

The qualification list is empty. Before adding a row, qualify the exact USB
revision/configuration/interface/capture PCM and report grammar under the
stock service. Verify the effective PCM and known signal at preflight and
at the independently opened single/mix source on both backends. Prove the
service can read the entire relevant USB cohort and
finish within budget. Cover incomplete, model-only, placeholder and duplicate
reports, same-key different reports, reattach, port move and reboot. Provision
the high-entropy 32-byte key separately at
`/var/lib/cerastream/mic-route-proof.key`, as the effective engine uid, mode
0600, regular and single-linked. The engine opens each parent without following
symlinks and rejects writable ancestors or unexpected owners. The key is loaded
once at startup; replacing it and restarting invalidates old proofs.

The scoped, distinct `start-verified` rechecks the retained proof on the
prospective audio plan and carries the binding through graph construction.
In ALSA, a stock card ID names a unique qualified capture PCM, not every PCM
on that card. Both opens use stock `alsasrc` with a live private UCM prefix,
an exact `hw` card/device/subdevice definition and no global PCM alias lookup.
The files and the loaded private tree must match the package-owned profile.
The source retains its manager until disposal. Ordinary ALSA capture and
meters still resolve in the global PCM namespace.

In PipeWire, the registry row must agree with the current Node, parent
Device, sound-card udev generation and exact PCM. The guarded stock source
authenticates its own daemon connection in READY before linking by Node
serial, with no fallback, move or automatic reconnect to a different node.
Each guarded source rechecks the bound attachment, including the USB address
generation, and does not perform ordinary reprobe. A reused roster key
cannot replace the verified serial. Rebind can reopen only a local route
in the launch binding, and rollback carries the binding from the same
known-good record as the configuration. A bound microphone that is out, or
whose card was replaced, is silence after a rollback; no other one is opened
in its place. Quiet and embedded audio require
no local proof. The graph owner retains every guarded READY transition;
an unfinished release fences retry and meter reacquisition, including
when graph assembly fails before there is a session. An internal transition
or terminal `change-config` can report Idle before retirement acknowledges
NULL; only a release acknowledgment permits restoring the latest saved
backend, including changes accepted while native teardown was pending.
The retirement slot clears only after both monitor and meter apply the
saved choice. A reload that sees a clean rebuild gap waits for the lifecycle
owner and checks again. An idle reload uses lifecycle only to install a
backend job in the same slot. The job owns the monitor apply and preference
commit even if the RPC disconnects or the five-second engine deadline
expires. Start stays fenced, but an unrelated idle Stop does not wait for the
monitor. A reload that finds an installed slot saves immediately without
applying and supersedes any pending idle save. The older request receives a
superseded error (`error.data.reason: "audio-backend-reload-superseded"`), not
an acknowledgment for a choice that was never saved.
The owner applies the latest accepted choice before clearing. A failed idle
switch still reports an error when fallback succeeds. It lifts the fence
only if the actual monitor and configured meter both match the saved choice.
Otherwise Start stays fenced and a new reload can retry the completed idle
failure. A failed terminal restore stays quarantined. Intermediate rebuilds
keep their bound backend.
An unread PipeWire
bridge closes independently of an unrelated pending native job.
For a graph with verified local audio, GOP, hardware encoder and video frame
preflights share the build deadline with audio probes, READY opens, bridge
transitions and first-buffer waits across every leg. Native cleanup remains
owned after expiry. Neither backend is enabled by the synthetic evidence.
See the
[wire contract](../adr/schema.md#check-mic-routes).

**Selected card re-enumeration [PARTIAL; host tests only].**
The PipeWire preflight can request the image's executable
`ceralive-audio-reprobe` helper once for a selected ALSA card that the kernel
still lists but the node registry cannot resolve. A registry condition variable
wakes on committed observations, including metadata updates, so waiting releases
the registry mutex. Re-enumeration, node resolution and the final probe share the
existing open budget. Mixed inputs use the same recovery before the mix builder
resolves its nodes; early validation admits only recoverable kernel cards, and the
mix builder admits only inputs whose recovery produced a node. The image throttles
attempts for 30 seconds. A missing helper, a failed helper or no resulting node keeps
exactly the previous outcome: an operator start returns its existing typed error and
an internal start keeps its lost-source (silence) fallback. ALSA capture and ready
PipeWire nodes keep their paths.
See [ADR-0010](../adr/ADR-0010-pipewire-capture.md).

The [isolated real-PipeWire harness](../notes/audio-clock-characterization.md)
checks the shared capture clock policy and bounded, timestamp-preserving audio
hand-over [EXISTS; host virtual source and synthetic PCM only]. Capture streams,
including the meter, join `pipewire.dummy`; physical drift qualification remains
separate.

A program capture that delivers only digital silence asks whether its source still runs
[EXISTS; host verified only]. A stopped source fails over to silence and its capture is
reopened until it runs again; a silent source that runs is left alone. See
[ADR-0010](../adr/ADR-0010-pipewire-capture.md).

**Synthetic live-mix fixture admission [EXISTS].**
The engine unit-test fixture admits one test thread's live mix graphs at a time
within a libtest process. Independent synthetic graphs otherwise compete for
real-time mixer deadlines and can insert silence under CPU load. The lifetime
guard is reentrant because a rebuild test retains one graph while constructing
another on the same thread, and it is released only after fixture teardown.
This changes test resource admission, not production clocks or buffering.
All input concurrency, gain/mute checks, spectral thresholds, live-delay bounds,
observation deadlines and pipeline-identity assertions remain unchanged.

The companion bridge-reuse unit regression observes final teardown through a
GObject finalization notification, bounded to three seconds, before its unchanged
zero-live-weak-references assertion. Requesting NULL does not by itself mean every
GStreamer task has released its final object reference.

**Program audio mixing [EXISTS; synthetic live sources only].**
`engine/audio_mix.rs` owns the opt-in `audio.inputs` path. Up to four inputs
feed up to four contiguous tracks, starting at Track 1. Every input has gain
(-60 to +12 dB), mute and a 0 to 2000 ms delay. Device inputs reuse
`ProgramAudioBranch` and its source factory, normalization and device/silence
switch. Each PipeWire input has its own stable appsrc receiver, retained on rebuild.
The actuator checks every device independently; loss of one input leaves the
others running. An `embedded` input starts on silence and receives the selected
network source's audio when its pad arrives.

Each capture opens once per session and feeds a tee; each input takes one branch
of it. After that branch, `volume -> level -> identity -> tee` feeds a queue for
each assigned track. Input delay is a running-time offset on the identity's source
pad. Each queue holds the maximum configured input delay plus one second, with
buffer and byte limits disabled. Each `audiomixer` feeds today's S16LE/48 kHz/
stereo caps and encoded audio tail. Track 1 retains `program_level` and
`a_delay`; later tracks suffix those names with their track number. The global
delay moves every track together. No `audio.inputs` means today's graph, live
source switch and meter stay unchanged. `switch-audio` without `input_id` on a mix
session returns `audio-mix-active`.
`set-audio-mix` changes each named input's gain, mute and
source-pad delay without replacing the pipeline or changing track assignments.
Omitted values stay as applied; the reply includes all three applied values for
each updated input. The whole batch is validated before any write. Unknown inputs
return `cerastream.audio.device_not_found`; idle and select-one sessions return
`audio-mix-inactive`. Applied values are retained in both current session params
and operator intent for rebuilds and reconnects.

**Source follow [EXISTS; synthetic live sources only].** `switch-audio` with
`input_id` re-binds that running leg to another device, to `silence`, or (network
sources) to `embedded`, without rebuilding the mux or the other legs. A re-bind is a
transaction (`engine/audio_mix/rebind.rs`):

- **Owns.** Its turn until it commits, so saved bindings and events keep request order, the
  capture it opens, the branch pad it requests and the probes it installs. A capture (`engine/audio_mix/graph.rs`) is one tee plus one bin that holds
  everything else it added, so a failed open takes out exactly that and nothing another
  part of the engine added meanwhile.
- **May touch.** Its own leg's upstream link and binding, and the mixer-pad mutes of
  legs that share a capture on one track. Never another capture, the mux or the clock.
- **Clock.** The program's clock, and on PipeWire its start and base time, are fixed once
  when the mix is built, whatever its legs capture. An open on a running program reads
  them; a bridge on a program whose clock is not fixed is refused.
- **Swap.** The leg is relinked at an IDLE point of its old capture, never holding the
  graph lock across that wait. A joining capture is gated on its own tee pad until the
  overlapping mutes are armed, so no buffer reaches two feeds of one track and the
  capture's owner never waits. Each leg's delay element answers no allocation query: a
  serialized one would hold a joining capture behind all the audio the delay holds back.
- **Drain.** The reply waits for the audio the leg already sent to pass each of its
  encoder inputs and the pipeline clock, bounded by the delays and queues. If that cannot
  be shown, or the old capture never goes idle behind a full queue, the request is refused
  with `audio-mix-drain-timeout` and the leg is put back on its previous capture at once.
  A drain refusal also logs a warning with each queue level on that path, where the old
  audio ends and the running time (`unknown` without a clock): a full tail queue means the
  encoder stalled, a full leg queue the mixer, and low levels audio that passed the encoder
  inputs unmatched, unless `ended=true` says the stream's end had already passed an
  encoder input, so no more audio could arrive there.
- **Commit.** Saved binding, `switch` event and reply happen together, under the engine
  lock, after every wait and only while this session still runs the mix. A request that
  was refused, or whose session Stop or a config change retired, saves nothing. A re-bind
  whose client disconnected still commits and sends its event.
- **Stop.** `Session::unwind` first retires the mix (nothing opens any more and the drain
  ends), waits up to two seconds for an open under way, brings the pipeline to NULL and then
  closes every device capture the mix ever opened that still lives, also one a re-bind
  holds. When it returns nothing of the mix captures, on either backend, except a card whose
  open takes longer than that: it closes itself when its open ends. The bound keeps a config
  change inside its teardown deadline, past which it would stop the stream.

A capture no leg reads is closed by the re-bind that left it, state-locked so the pipeline
cannot restart it on its way out; a refused one closes once its thread has left the leg,
and until then its close holds nothing Stop takes (an element's state lock, the branch).
Unread device captures are excluded from program EOS before their cleanup waits. EOS on
a native source can wait for a blocked buffer push, even if no leg reads it anymore;
its capture owner still brings it to NULL. Connected captures retain their EOS path.
An opened candidate enters the program without EOS enrollment. The native pad splice,
reader update and EOS enrollment share a handoff with Stop's classification. The wait for
an idle pad is outside the handoff: a pending splice cannot connect after retirement,
and a completed splice stays Stop's reader even if the rebind cannot restore or reply.
Capture bins suppress automatic propagation of the native source flag from children.
Only the mix route sets EOS participation, so replacing an ALSA source child cannot
re-enroll a retired unread capture. PipeWire replaces its separate bridge without
changing the program appsrc. After NULL, teardown disposes of any live-opened captures
that the graph still owns.
The network source's `embedded` capture belongs to the session: every network mix with a
`source`, `silent-source` or `embedded` input builds and keeps it, read or not, so the leg
can go back to it after any rebuild. Legs on one device share one capture: on a track both
feed, the leg whose `input_id` is the device (else the first) feeds it, and the others are
muted on that mixer pad. The mix actuator follows live captures by serial, so it never
reopens a released one or re-selects a re-bound leg.

The saved binding follows the picture. A config change builds its graph from what was
changed live up to the moment the old session retired, keeps a switch or re-bind made
while the candidate proves itself, and on a rollback puts the legs' bindings back together
with the picture. A live gain, mute or delay is not on the graph a rollback restores; it
stays operator intent and comes back with the next applied change.

A program level names the first leg's card only when that card is all Track 1 carried for
the whole measured interval: the leg is on its device (not failed over, not starved), it
and any leg that shares its card there are unmuted, and every other leg on Track 1 is
silent or muted. Missing PCM breaks coverage; a one-nanosecond join from separately
rounding PTS and duration does not. Otherwise it names none: for two audible legs, for
a muted, silent, embedded or failed-over first leg, for one off Track 1, while a re-bind, mute or delay
change is still on its way out, and after a refused re-bind until the next one. The level
keeps the interval and the graph that measured it, and is published under the meter and
engine locks, in that order, only for the session that still runs.

The bus routes `a_in_level_<i>` readings by configured input id and keeps
`program_level` exclusively for Track 1. At the existing meter cadence,
`audio-level.inputs` carries each input's channels, RMS and peak after gain and
mute; silence uses the wire floor sentinel. Mix reporting does not require an
idle capture sidecar. The idle meter coordinator is unchanged. Raising a live
input delay takes effect after already queued audio (at most its previous delay),
then inserts silence equal to the difference on that input; lowering it drops
the difference.
Mixers set `discont-wait` to zero: a source timestamp discontinuity is handled
when it arrives, rather than hidden until a later delay segment resynchronizes
the input. Live pad-offset changes add `new_delay - previous_delay` to the
current offset, so queued audio is not counted as another copy of the old delay.
Synthetic tests cover increases after both 1000 and 2500 ms of flowing output
and an 800 to 300 ms decrease measured with source-time markers in mixed PCM.
On a mix start the first input takes the existing program-meter lease; an
embedded primary takes the program-audio row. The idle meter coordinator stays
unchanged.

The `audio-mix` feature and `audio_mix` bounds are advertised only when
`audiomixer` and `volume` exist. Live synthetic capture tests use Goertzel
measurements at each track's caps filter, decode muxed tracks, inspect stream
counts and A/V origin with ffprobe, and exercise device loss and late embedded
audio. No board, physical capture device, PipeWire hardware throughput or
receiver handling of additional tracks is qualified by these tests. Most
receivers play Track 1.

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
  (`identity name=a_delay`), applied as a source-pad running-time offset of
  `ms × 1_000_000` ns. Clamped to
  `AUDIO_DELAY_MAX_MS` (2000 ms). No-op on a graph without an `a_delay`
  element. A live raise leaves an audio gap equal to the difference; lowering
  drops the difference. The queue at the head of the branch holds the maximum
  plus one second: delayed sound waits there for its picture, and behind a full
  queue a microphone's bridge drops it. Device, silence and embedded network
  audio use this
  delay; a late network audio pad and a session rebuild retain the last live
  value. Previously the unsynchronized identity's `ts-offset` moved no audio,
  so an existing nonzero saved delay starts shifting audio with this fix.
  Verified with synthetic live sources only; physical capture and board checks
  remain owed.
- **`get-capabilities.audio_live_switch`** flag: `Some(true)` when the audio switcher is
  present. CeraUI gates live-audio UI on this flag (G2 guardrail — never on version string).
- **A/V-sync harness** (`crates/cerastream-core/tests/avsync_audio_switch.rs`): three tests
  (happy-path pipeline, desync-detection, synthetic unit). Thresholds: `AUDIO_GAP_MAX_MS=40`,
  `AV_PTS_DELTA_MAX_MS=80`, `VIDEO_GAP_MAX_MS=67`. Skips gracefully without ffprobe.
- **Wire changes**: Update the Rust types and `SCHEMA_VERSION` in `cerastream-ipc`
  with the [IPC schema](../adr/schema.md). Regenerate fixtures with
  `cargo test -p cerastream-ipc`. Once that commit lands on `main`, sync its
  fixtures and update the Zod mirror in CeraUI's `packages/cerastream` workspace.
  No npm publication or installation is required.
- **Release history**: Engine `v2026.9.3` and npm `2026.9.6` (schema `0.18.0`)
  were published 2026-09-14. The latter replaced npm `2026.9.5` (schema `0.17.0`).

Where to look:

| Task | Location |
|------|----------|
| Audio switcher graph | `crates/cerastream-core/src/switching/audio_graph.rs` |
| Program mix builder and actuator | `crates/cerastream/src/engine/audio_mix.rs` |
| Live input writes, `get-audio-mix` and meter aggregation | `crates/cerastream/src/engine/audio_mix/{live,levels}.rs` |
| Mix captures, shared-device tracks and live re-bind | `crates/cerastream/src/engine/audio_mix/{graph,rebind}.rs` |
| Synthetic live mix measurements | `crates/cerastream/src/engine/tests/audio_mix.rs` |
| Audio switch IPC dispatch | `crates/cerastream-ipc/src/dispatch.rs` (`switch-audio` arm) |
| Audio switch engine wiring | `crates/cerastream/src/engine.rs` (`drive_audio_switch`, `Session.audio_switch`) |
| A/V-sync harness | `crates/cerastream-core/tests/avsync_audio_switch.rs` |
| Audio switching tests | `crates/cerastream-core/tests/switching_audio.rs` |
| Audio delay constant | `crates/cerastream-ipc/src/constants.rs` (`AUDIO_DELAY_MAX_MS`) |


## Summary from the former README

Schema `0.23.0` adds audio-input, track, per-input level and free-layout wire
types [PARTIAL]. Optional audio inputs mix into up to four program tracks;
gain, mute and delay change live without replacing the pipeline, and each input
reports its own level. This is verified with synthetic live sources only; board
and physical capture checks remain owed. See the
[program audio contract](audio-switching-phase-1-5.md).
Custom geometry works
at start and live when the composition and geometry trials pass; clients gate it
on `composition-geometry`. Bindings `2026.11.1` carry this earlier schema. See the
[capability contract](capability-contract.md) before consumer use.
