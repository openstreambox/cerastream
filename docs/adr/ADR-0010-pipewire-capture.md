# ADR-0010: PipeWire Audio Capture on trixie

## Status

Accepted and implemented. PipeWire is the shipped default as of cerastream
`2026.8.4`; ALSA remains the supported rollback backend.

The graph and program-audio implementation seams are now present: `[audio] backend
= "alsa" | "pipewire"` defaults to `pipewire` as of the trixie release (see the
closing status note), graph and `SourceSpec` capture sources
select `alsasrc device=` or `pipewiresrc target-object=`, and the live program
branch uses the same constructor for bounded preflight, attach, and rebuild. Both
backends keep the three-second open budget. The PipeWire preflight normalizes the
source through `audioconvert → audioresample →` the program's fixed S16LE/48 kHz/
stereo caps before `fakesink`; the ALSA preflight keeps its direct source→sink graph.
Before NULL the PipeWire preflight sends EOS to its running source, because
`pipewiresrc` can lose the teardown unlock to BaseSrc's deferred `unlock_stop` and
then wait for a buffer with no timeout; EOS is checked before every such wait.
PipeWire probes through the daemon's node registry; it never raw-opens ALSA, and an
explicit selection with no live node requests at most one card re-enumeration
when the kernel still lists that card and the image helper is executable.
The helper is `/usr/libexec/ceralive/ceralive-audio-reprobe`; its argument is the
exact kernel card id, never a shell command or a device-specific name.
The helper process and the subsequent registry-notification wait share the
existing three-second open budget with the final source probe. No polling loop
or alternate source is introduced. A missing or failed helper, or a node still
absent at the deadline, leaves the selection on its existing path: an operator start
keeps its existing typed error, and an internal start keeps its lost-source fallback.
The image owns the per-card 30-second attempt throttle and bounded udev commands.
Host tests cover refusal, late publication and command failures; physical
no-signal-boot recovery remains unqualified. The
device↔silence switch and actuator timing are unchanged. The meter sidecar now uses
the same source seam and the same conversion/resample/fixed-caps negotiation on
PipeWire; the bare sidecar graph stalls in PAUSED on the shipped system-mode stack.
On PipeWire it stays open concurrently
with a PipeWire program leg, whose launch and stop neither release nor reacquire it; an
ALSA-backend meter target is barred and released there too (ADR-0007 §14).
Stable PipeWire-node identity and provider-driven hotplug are
implemented: the unchanged persisted card vocabulary resolves to the live node for
both program and sidecar opens, and the PipeWire arm consumes only PipeWire-provider
audio devices. Bluetooth-node policy is implemented. The target-image program,
physical USB-hotplug, bounded-soak, and ALSA-rollback drills passed as recorded below.
Bluetooth capture remains the conditional B4 hardware gap because no paired microphone
was available; it did not block the proven physical-card migration.

It does not retract ADR-0007. The lease FSM, its transition table, its generation
fence and its `audio.mode` matrix all remain the contract for the ALSA backend,
which stays supported (see "Rollback hatch"). What this ADR changes is which
backend is the default and therefore how often that FSM has to do anything at all.

## Context

### ALSA hands out one capture handle per device, and that is the whole problem

The Linux kernel's ALSA layer is a single-application interface: "each sound card
can only be used by one application at a time", which is the stated reason a
higher layer such as PipeWire exists at all
([PipeWire Overview](https://docs.pipewire.org/devel/page_overview.html)). Sharing
a card between processes is not something ALSA does on its own; it requires
explicit plugin configuration, and even then only for the cases the plugins cover
([ALSA project, "Sharing a sound card"](https://github.com/opensrc/alsa/blob/master/lib/md/AlsaSharing.md)).

Everything in ADR-0007 follows from that one sentence. The always-on audio meter
wants a persistent idle sidecar (`alsasrc -> level -> fakesink`) on the selected
card. A stream session wants the same card for the program audio leg. Because the
capture handle opens once, the two can never hold it together, so the engine has
to arbitrate. That arbitration is what ADR-0007 specifies, and it is not small:

- **Seven states, two of them owner-stable, four transient, one parked**
  (ADR-0007 §1), with a full transition table that must case every edge so no
  terminal ever leaves ownership undefined (§4).
- **Acknowledged handoffs in both directions** (§2). Ownership may never be
  inferred from a timer, because a wrongly timed open either double-opens the
  device (`EBUSY`) or drops the meter silently.
- **A generation fence** (§6) so a late acknowledgement from an abandoned attempt
  can never be mistaken for a fresh one.
- **Four bounded timers** (§5): `RELEASE`/`RESTORE`/`REACQUIRE` at 1500 ms,
  `ACQUIRE` at 3000 ms.

That is the design cost. The operational cost is the part worth reading, because
it was paid repeatedly on real hardware, after the FSM itself was correct:

| Amendment | What broke in the field |
|---|---|
| §5.2 (2026-07-30) | Releasing the card orders the release but not the window after it. The selection layer reconciled on the next engine tick and took the card straight back while the program's ALSA pre-flight was still opening it. Board result: `audio-device-unavailable: ALSA capture device 'hw:CARD=DJIPocket3' is busy or unavailable` on 0/5 and 2/5 launches. The fix was a whole-launch card RESERVATION plus a 30 s liveness expiry, and it required suppressing the `Acquiring` timeout because real board starts (4.7 s, 5.0 s measured) run past its 3 s bound and the timer was itself re-acquiring the card mid-launch. |
| §5.1 (2026-07-29) | `ParkUnavailable` did not close the sidecar handle, so `alsasrc` stayed PLAYING on a deleted ALSA node and pinned the capture fd for the life of the process. Re-asserting PLAYING on an already-PLAYING pipeline is a successful no-op, so reopen had to be a full NULL->PLAYING cycle. |
| §12 (2026-07-25) | ALSA has no hotplug story of its own here. gst-plugins-base's `alsadeviceprovider` implements only the `probe` vfunc: no `start`, no `stop`, no watcher, so it posts no `DeviceAdded`/`DeviceRemoved` message under any circumstance. On an image shipping neither PulseAudio nor PipeWire, ALSA was the only `Audio/Source` provider, so a capture card that appeared after the engine started was invisible for that whole process lifetime. The workaround in place today is a 1 s poll of `/proc/asound/cards` + `/proc/asound/pcm`, treating the kernel as authoritative for presence and re-probing GStreamer only for the description. |
| §10, §11 (2026-07-25) | Because opening a card proves nothing, selection needs delivery confirmation: demote any candidate that owns the handle for 2 s without clocking a sample, re-arm the whole set after 10 s. |
| §13 (2026-07-26) | The `Active` half of the lease was routed but never fed. A 30-minute soak recorded 0 `audio-level` frames across 9 min 38 s of live streaming while 298 `status` frames flowed on the same socket. |

Recent quality work (findings F3 and F4, 2026-08-28) added two more contracts on
top of the same machinery: a `MeterMode` derived from `resolve_audio_plan` so a
`none`/silence stream takes no lease at all, and an explicit
`Closed`/`Open`/`ReleaseInFlight(rx)` sidecar state so a timed-out release is
resumed rather than restarted. Both are correct. Both exist only because two
consumers are fighting over one handle.

The engine is also about to want a THIRD simultaneous consumer. Bluetooth
microphone capture already reaches the engine as an opaque `bluealsa:DEV=...,PROFILE=sco`
PCM string, and the device-local preview, the meter and the program leg all
ultimately want audio from whatever the operator picked. Under ALSA every new
consumer is another arm on the lease.

### The base OS is moving anyway

This effort moves the device image from bookworm to trixie. That is decided
elsewhere and is not re-litigated here; it is the fact that makes the timing
right, because trixie ships PipeWire in the base archive.

## Decision

**Adopt PipeWire as the default audio capture backend on trixie images, using
trixie's own native `pipewire` 1.4.2-1 package line, run in SYSTEM MODE as a
systemd system service rather than the usual per-user-session deployment.**

Three parts, each load-bearing.

### 1. PipeWire, because it shares one device across consumers

PipeWire's documented role is exactly the multiplexing ALSA lacks: it "mixes
multiple audio streams together and sends that to ALSA directly", and the session
manager wraps each card so multiple clients can hold nodes against one device
([PipeWire Overview](https://docs.pipewire.org/devel/page_overview.html)). Exclusive
access still exists but is an opt-in mode for the compressed-format case, not the
default ([PipeWire Audio](https://pipewire.pages.freedesktop.org/pipewire/page_audio.html)).

That is the entire argument. With the idle meter sidecar and the program audio leg
both able to hold the same source at the same time, the ownership question the
ADR-0007 lease answers stops being asked on the PipeWire path. The lease does not
have to be deleted (see "Rollback hatch"), but on the default backend it stops
being the thing standing between an operator and their audio.

The shipped coordinator implements that distinction in
`crates/cerastream/src/engine/audio_meter.rs`. `backend = "alsa"` retains the full
acknowledged-handoff path, with ADR-0007 §14's session barrier in place of §5.2's
reservation. `backend = "pipewire"`
keeps the sidecar pipeline in `Open` while the program opens another `pipewiresrc`
for the same target: no launch of a PipeWire program can move a PipeWire sidecar to
`ReleaseInFlight`, and stop cannot reopen something that never closed. Once the
program reaches PLAYING, the unchanged program-tail `level` remains the live meter
source while the still-running sidecar continues to prove delivery for candidate
demotion. There is no synthetic handoff gap on this arm.

### 1.1 ADR-0007 classification on the PipeWire arm

ADR-0007 remains accepted in full for ALSA. The table below classifies every rule
the PipeWire arm either retires or retains. Rows are deliberately binary:
**exclusivity-only** means bypassed on PipeWire and still enforced on ALSA;
**signal-truth** means enforced on both backends even when its transport mechanism
differs.

| ADR-0007 section / rule | Class | PipeWire treatment |
|---|---|---|
| §1 seven-state ownership lease | Exclusivity-only | Bypassed. PipeWire never transfers sole ownership between sidecar and program. |
| §2 positive release/acquire acknowledgements | Exclusivity-only | Retired for stream launch/stop; there is no device handoff to acknowledge. |
| §3 `Releasing` timeout and `audio.device_busy` | Exclusivity-only | Retired for meter contention. Program preflight remains bounded and keeps the existing typed unavailable error for a genuinely missing target. |
| §4 lease transition table | Exclusivity-only | Retained as the ALSA execution table and test oracle; PipeWire's reserve/release/handoff/reacquire arms are no-ops. |
| §5 transient lease timers and no-double-open invariant | Exclusivity-only | Retained on ALSA. PipeWire sharing removes these stream-lifecycle transitions rather than weakening their bounds. |
| §5 hotplug terminal must be honest (`Unavailable`, never a fake level) | Signal-truth | Kept. A missing or failed sidecar parks honestly even though a healthy program may continue producing its own attributed levels. |
| §5.1 parking closes a failed sidecar and a return performs a real reopen | Signal-truth | Kept for device loss/recovery. ALSA reopens the same pipeline; PipeWire rebuilds the sidecar against the fresh registry node because the old source proxy remains tied to the vanished node. Only stream-launch release/reacquire is bypassed. |
| §5.1 one unfiltered bus drain for error plus level messages | Signal-truth | Kept unchanged; backend sharing does not make destructive filtered bus reads safe. |
| §5.2 whole-launch card reservation and acquire-timeout suppression (ALSA now takes the §14 barrier instead) | Exclusivity-only | Retired for PipeWire captures under a PipeWire program: their sidecar remains open for the whole launch/session/teardown. An ALSA-backend capture takes the §14 barrier there too. |
| §5.3 stable card/opaque target vocabulary and typed absence | Signal-truth | Kept. Physical-card spellings resolve through `pw_identity` to the matching live node; a node with no ALSA card resolves through its own `node.name`/`object.serial` in the same resolver; absence still fails typed and never substitutes another node. Opaque ALSA plugin PCMs remain an ALSA-arm contract. |
| §5.3 one-handle lease around an opaque ALSA PCM | Exclusivity-only | Retained only on the ALSA arm; PipeWire targets are shared daemon nodes. |
| §6 generation fence for stale acknowledgements | Exclusivity-only | Retained in the ALSA reference FSM; PipeWire emits no handoff acknowledgement to fence. |
| §7 `audio.mode` truth (`device`, embedded program audio, none/silence) | Signal-truth | Kept. `none` still publishes no synthetic program level; metered rows still use the program tail while live. Only the device row's exclusivity actions differ. |
| §8 `audio-level` event shape, hydration, reasons, floor, and ≤10 Hz cadence | Signal-truth | Kept byte-identically; no IPC schema change. |
| §9 lease/FSM table tests | Exclusivity-only | Stay green as the ALSA regression lock; they are not rewritten into a PipeWire machine. |
| §10 two-second delivery-confirmed demotion and ten-second re-arm | Signal-truth | Kept. The concurrently running sidecar still has to deliver samples; sharing does not make an untriggered node truthful. Zero-filled buffers the Dummy-Driver schedules for a source node that is not running are not delivery (ADR-0007 §10, PipeWire addendum). |
| §11 operator preference orders candidates but never pins a dead one | Signal-truth | Kept unchanged on both arms. |
| §12 candidate presence and honest unavailable parking | Signal-truth | Kept. ALSA uses the procfs reconciler; PipeWire uses its GStreamer provider's add/remove bus messages through the existing registry, whose production sink projects committed transitions onto the IPC `device` topic. |
| §13 program-tail `level`, streaming delivery timeout, and program-device attribution | Signal-truth | Kept unchanged. The in-stream meter still reads the program tail; concurrent sidecar samples never overwrite the streaming source on the wire. |
| §14 pinned idle targets, per-target states and no substitution | Signal-truth | Kept unchanged on both arms: a target opens only the endpoint it names through its own backend and reports only under its own `input_id`. |
| §14 launch barrier for captures that cannot share their card | Exclusivity-only | A PipeWire-backend capture keeps running beside a PipeWire program. An ALSA-backend target (HDMI-IN with no node) is still released before the launch and re-acquired only once the engine reports the program gone. Under an ALSA program no capture of either backend opens until then, the single-preference sidecar included, also when the meter's own backend changed meanwhile. |

The hotplug half comes free from the same place. PipeWire enumerates ALSA devices
through its udev enumeration plugin and its session manager creates and removes
nodes as devices appear and vanish
([PipeWire Audio](https://pipewire.pages.freedesktop.org/pipewire/page_audio.html)),
which is the watcher `alsadeviceprovider` structurally does not have (ADR-0007 §12).
The implementation leaves `GstDeviceMonitor`'s all-provider discovery enabled but
scopes PipeWire-arm AUDIO projection to `pipewire-proplist` devices. Otherwise an
installed `alsadeviceprovider` and `pipewiredeviceprovider` can project the same mic
twice. The ALSA arm keeps all providers and de-duplicates on `hw:CARD=<id>`; its
procfs reconciliation is gated off only when PipeWire is selected.

The registry sink is part of this contract. `DeviceMonitor` can commit a correct
add/remove transition while an `EventSink` silently discards it; that was the
Trixie drill's no-device-event failure. The production engine therefore owns a
deferred sink backed by the same `EventBus` attached during IPC startup. Initial
enumeration may precede that attachment and emits nothing to absent subscribers;
every later committed add/remove is published exactly once.

### 2. trixie's native 1.4.2, not a backport and not a local build

trixie ships `pipewire` 1.4.2-1 in `main`
([Debian package: pipewire, trixie](https://packages.debian.org/stable/net/pipewire)),
with the matching source package at the same version
([source package](https://packages.debian.org/stable/source/pipewire)). Taking the
suite's own version means the audio stack is covered by the same suite pin,
the same security stream and the same `apt` upgrade path as the rest of the
rootfs, and needs no entry anywhere in this project's own pin registry.

### 3. System mode, because the device has no user session

The device is a headless appliance. `cerastream.service` and CeraUI's backend are
systemd SYSTEM services; there is no logged-in desktop user, no
`XDG_RUNTIME_DIR` from a login session, and nothing to socket-activate PipeWire on
first use.

PipeWire's normal deployment is a per-user daemon on
`$XDG_RUNTIME_DIR/pipewire-0`
([PipeWire Daemon](https://docs.pipewire.org/page_daemon.html)), which does not fit
that shape. Running it as a system-wide service is a supported and documented
alternative: distributions expose it as a first-class option (NixOS'
`services.pipewire.systemWide`, which enables the system `pipewire.socket` and
`pipewire.service` and drops the user units, with access granted through a
`pipewire` group)
([NixOS Wiki: PipeWire](https://wiki.nixos.org/wiki/PipeWire),
[nixpkgs pipewire module](https://github.com/NixOS/nixpkgs/blob/10a29bad238f6afabeaad31b1cc66adc1eb26cde/nixos/modules/services/desktops/pipewire/pipewire.nix)),
and the headless recipe on Debian bookworm-derived Raspberry Pi OS follows the
same pattern: a system `pipewire` user, system `pipewire.socket`/`pipewire.service`/
`wireplumber.service` units, the corresponding user units masked, and clients
pointed at the system socket
([headless PipeWire systemd system service](https://gist.github.com/atetzner/2417005bf80b890113ec105c1270bab6)).

Two things this decision explicitly carries with it:

- **The session manager runs as its own unit, not from `context.exec`.** Upstream
  is unambiguous that starting the session manager from the daemon config "has
  been demoted to development aid" and should be avoided in production
  ([pipewire.conf(5)](https://pipewire.pages.freedesktop.org/pipewire/page_man_pipewire_conf_5.html)).
- **System mode is not upstream's recommended default, and we are taking it
  deliberately.** nixpkgs says so in as many words in its own option
  documentation. The justification is the appliance shape above, not a belief that
  it is generally better. The consequence is that access control moves from "one
  user's runtime dir" to group membership on the system socket, which the image
  half of this migration must get right.

The image-side packaging, unit wiring, group membership and socket path are a
`image-building-pipeline` concern and are not specified here.

## Evidence

Internal, measured on real hardware, already recorded in this repo:

| Fact | Where |
|---|---|
| Two consumers racing one ALSA card failed 3/5 and 5/5 stream launches with `audio-device-unavailable` until a whole-launch reservation was added | ADR-0007 §5.2 |
| A real board start takes 4.7 s and 5.0 s, past the lease's 3000 ms `ACQUIRE` bound, so the timer had to be suppressed while a reservation stands | ADR-0007 §5.2 |
| The meter published 0 `audio-level` frames across 9 min 38 s of live streaming while 298 `status` frames flowed on the same connection | ADR-0007 §13 |
| `alsadeviceprovider` posts no add/remove message ever, so a card enumerating 28 s after service start was invisible for the whole process lifetime | ADR-0007 §12, `sources/alsa_hotplug.rs` |
| Parking the meter left `alsasrc` PLAYING on a deleted ALSA node, pinning the capture fd for the process lifetime | ADR-0007 §5.1 |
| A `GstBus` filtered pop destructively unrefs non-matching messages, so two filtered drains on the sidecar bus cannibalised each other | ADR-0007 §5.1 |

External, all current documentation:

| Claim | Source |
|---|---|
| An ALSA sound card can be used by one application at a time; that is why a layer like PipeWire exists | [PipeWire Overview](https://docs.pipewire.org/devel/page_overview.html) |
| Sharing an ALSA card between processes needs explicit `dmix`/`dsnoop`/`asym` plugin configuration | [ALSA: Sharing a sound card](https://github.com/opensrc/alsa/blob/master/lib/md/AlsaSharing.md) |
| PipeWire mixes multiple streams onto one device; exclusive access is an opt-in mode, not the default | [PipeWire Audio](https://pipewire.pages.freedesktop.org/pipewire/page_audio.html) |
| The session manager enumerates ALSA devices over udev and creates/removes nodes as devices come and go | [PipeWire Audio](https://pipewire.pages.freedesktop.org/pipewire/page_audio.html) |
| The daemon's default socket is `$XDG_RUNTIME_DIR/pipewire-0`; config resolution order and `context.*` sections | [PipeWire Daemon](https://docs.pipewire.org/page_daemon.html) |
| Starting the session manager from `context.exec` is a development aid, not for production | [pipewire.conf(5)](https://pipewire.pages.freedesktop.org/pipewire/page_man_pipewire_conf_5.html) |
| System-wide PipeWire is a supported deployment with a `pipewire` group for access | [NixOS Wiki](https://wiki.nixos.org/wiki/PipeWire), [nixpkgs module](https://github.com/NixOS/nixpkgs/blob/10a29bad238f6afabeaad31b1cc66adc1eb26cde/nixos/modules/services/desktops/pipewire/pipewire.nix) |
| A working headless system-service recipe: system `pipewire` user, system units, user units masked | [atetzner gist](https://gist.github.com/atetzner/2417005bf80b890113ec105c1270bab6) |
| trixie ships `pipewire` 1.4.2-1 in `main` | [Debian trixie](https://packages.debian.org/stable/net/pipewire) |
| BlueZ permits only one service to provide a Bluetooth audio profile; running BlueALSA alongside PipeWire's Bluetooth modules is not advisable | [bluez-alsa TROUBLESHOOTING §6](https://github.com/arkq/bluez-alsa/blob/master/TROUBLESHOOTING.md), [bluez-alsa PipeWire/PulseAudio integration wiki](https://github-wiki-see.page/m/arkq/bluez-alsa/wiki/PulseAudio-integration) |

### Partial CeraLive board evidence (historical, 2026-08-28)

This is **not** validation of the decided deployment. No Trixie image had been
built, so the reachable Rock 5B+ remained on Debian 12 Bookworm with the mainline
`7.2.0-ceralive-rk3588` kernel, PipeWire 0.3.65, WirePlumber 0.4.13, and the
distribution's per-user services. The target is Trixie PipeWire 1.4.2 in system
mode. Results from the fallback run therefore narrow the unknowns but cannot close
the release gate:

| Leg | Observed result |
|---|---|
| Current engine on hardware | A Bookworm-sysroot aarch64 build from `20e1762` ran on the board (`GLIBC_2.34` maximum), reached READY with three devices, advertised `pipewire-capture`, and published continuing sidecar-owned `audio-level` events from the onboard card. |
| Daemon-level sharing | While that engine sidecar held the onboard PipeWire node, a second real `pipewiresrc` pipeline captured 100 buffers from the same node at S16LE/48 kHz/stereo and exited 0. This proves the board's current PipeWire daemon multiplexes the physical source. |
| Engine program leg | **FAIL on the Bookworm fallback.** Engine starts either returned the frozen typed `audio-device-unavailable:` error or remained stuck in start after target resolution. The cause was reproduced outside the engine: the exact preflight shape, bare `pipewiresrc target-object=… ! fakesink async=false sync=false`, remained PAUSED until timeout, while adding the negotiated audio chain reached PLAYING and captured. It reproduced against both onboard and HDMI-RX nodes, so it is not device-specific. This is a plugin/preflight compatibility failure against 0.3.65; it is not evidence that Trixie 1.4.2 behaves the same. |
| A/V timing | A standalone test-video/real-PipeWire mux first measured 14.167 ms. After an HDMI audio/video source was attached, the closer HDMI-RX + MPP H.264/AAC supporting path completed cleanly but measured a 105.644 ms first audio/video PTS delta, above `AV_PTS_DELTA_MAX_MS=80`. It did not traverse the blocked engine program leg and does not establish engine-added latency; the release criterion remains unmet. |
| HDMI-RX | **Standalone PASS, product FAIL.** The mainline `hdmirx` sound card captured through `pipewiresrc` at S16LE/48 kHz/stereo, exited 0 after 200 buffers, and emitted 43 varying non-floor level messages (RMS roughly -34..-28 dB, peaks to -8.59 dB). The engine sidecar also published real HDMI levels, but product `start` then stuck in the shared preflight defect and delivered zero receiver bytes. |
| ALSA rollback, partial | Stopping the user PipeWire services and restarting the same current engine with `backend = "alsa"` restored idle sidecar capture, a 19 s product stream with program-owned levels and HEVC/AAC receiver media, then the idle sidecar. The candidate-image reboot half remains unrun. |

The preflight implementation now carries the negotiated chain that succeeded in the
standalone control, with a structural regression over real GStreamer conversion,
resampling, capsfilter, and sink elements. That code was not present in the `20e1762`
binary measured here and had not yet been rerun on the target image when this evidence
was recorded. The later target-image amendment and closing status record the positive
post-fix runs separately rather than retroactively attributing them to this evidence.

### 2026-08-30 target-image drill amendment

The exact Trixie/system-mode image with cerastream 2026.8.2 closed the old
preflight and A/V-timing failures: DJI program audio delivered and the timing
bound passed. Rebooted ALSA rollback is deliberately NOT claimed for this stage —
it was still outstanding here (the paragraph closing this section says so) and
passed only in the final drill recorded under "Consequences". It exposed two later
integration gaps.
The idle sidecar still used a bare `pipewiresrc → level → fakesink` graph and never
published a sidecar-owned sample; and `Engine::new` installed `NullSink` in the
live registry, discarding every committed device transition before IPC. The fixes
reuse the proven negotiated program caps for the sidecar and attach a real registry
event publisher. They are separate root causes and were validated in a post-fix board
rerun. That rerun confirmed negotiated idle levels and remove/add publication, then
found one further lifecycle boundary:
NULL→PLAYING on a parked `pipewiresrc` did not bind the re-enumerated node. A full
sidecar rebuild restored levels immediately and is now the PipeWire return path;
the coordinator also rebuilds when a silent metadata refresh changes the resolved
target from an early serial to the final `node.name`. ALSA's same-pipeline reopen
remains unchanged. Because object appearance is not capture readiness, an opened but
silent PipeWire target receives one fresh realization after the existing two-second
delivery probe. With another candidate available, a second silent realization enters
ordinary candidate demotion. When it is the only unchanged candidate, the coordinator
keeps that second proxy open and reports it unavailable instead of closing and reopening
it every ten-second re-arm cycle; a later valid level recovers through the same proxy.
A source node known to be stopped is the exception: only a fresh proxy starts it again,
so it gets one per cycle (ADR-0007 §10).
The program branch has the same readiness boundary after a physical return. Registry
presence authorizes a rebuild, not re-selection: the rebuilt source must push a new
buffer through the device leg before the actuator may leave sticky silence. This avoids
trusting `fallbackswitch`'s cached pre-removal `is-healthy` value, which can select a
returned-but-not-yet-delivering source and stop the shared audio/video mux.
PipeWire capture is isolated from the program graph rather than dynamically replaced
inside it. A dedicated bridge owns
`pipewiresrc → audioconvert → audioresample → fixed caps → appsink`; the program
pipeline owns one stable `appsrc → normalized device leg` for the session. On
return, recovery tears down and recreates only the independent bridge, and the bridge's
sink-pad counter must observe a real captured buffer within the same three-second bound
before it is committed. The program selector, encoder, mux, clock, and request pads are
never mutated; sticky silence continues throughout, and the bridge counter still fences
re-promotion. ALSA deliberately stays direct because its capture and opaque-PCM arms are
single-handle paths; it retains the in-place rebuild behind a blocked stable leg.

The actuator's three-second `RebuildDevice` cadence is a recovery opportunity, not an
instruction to replace a still-valid PipeWire bridge. A present bridge is reused while
its target and bus remain unchanged, even when the stable program leg is silent. A bus
error/EOS, registry removal, or a resolved `target-object` change marks the bridge stale
and keeps the existing replacement path. This separates delivery starvation from object
invalidation and removes one fresh PipeWire client/thread graph per retry interval.
A source node seen stopped also marks the bridge stale (see "A stopped source in a
running program" below).

### Capture clock and hand-over bound (2026-11-15) [EXISTS; host verified only]

The shared `audio_capture_source` constructor sets
`stream-properties="props,node.group=(string)pipewire.dummy"` for every PipeWire
capture, including preflight, program inputs and the meter. No card, board,
device-tree or transport name participates. The stock Dummy-Driver schedules both
the stream and its source. That PipeWire change left ALSA capture policy unchanged.
The grouping has one cost: a stream whose source node failed to start is still
scheduled and receives zero-filled buffers. The meter and the program therefore
check the source node's state before they trust silence (ADR-0007 §10, PipeWire
addendum, and the next section).

The former interaudio pair rewrote timestamps and retained about one second of
pre-roll. Setting its buffer/latency/period properties to 100/20/10 ms still
delivered a 1030 ms old first sample after five seconds of capture. The bounded
alternative therefore uses appsink/appsrc, with no additional dependency.
Capture and program use the same system monotonic clock and base time. Forwarded
buffers keep capture PTS; appsrc is live with time format, a non-blocking 100 ms
downstream-leaky queue and a source-pad age check that discards samples older
than 20 ms, including pre-roll and backpressure backlog. The capture sink retains
at most two buffers. A stopped program returns Flushing without stopping capture.
Callbacks hold weak receiver references, so teardown cannot retain the program.

The isolated harness enforces at most 100 ms sample age after a five-second
delayed start and at most 50 ms over sixty seconds of steady delivery. These host
checks do not qualify HDMI, USB or Bluetooth hardware drift. The three-second
capture-open budget, independent bridge replacement, sticky silence, signed
pad-offset delay and black-standby contracts remain unchanged.

### A stopped source in a running program (2026-12-20) [EXISTS; host verified only]

A program capture whose source failed to start, or whose card failed later, kept
delivering about 47 zero-filled buffers a second. Counted as delivery, they kept the
input healthy: the program carried silence, nothing was reported, and a card that had
failed stayed silent after the fault cleared until the next start.

`ProgramAudioBranch` now asks for its source's state, with the meter's node query, once
its capture has been open and has delivered only digital silence (every byte zero) for
one second. A source is stopped when its node is not `running`, or when the kernel holds
its ALSA capture open but not running (`/proc/asound/card*/pcm*c/sub*/status` reads
`SETUP`, `PREPARED`, `XRUN`, `SUSPENDED` or `DISCONNECTED`): after an I/O error PipeWire
cannot start the card again, yet its node keeps reading `running`. Substreams that
another program holds are left out (`owner_pid`); if the others disagree or one cannot
be read, the state is unknown. PipeWire 1.4 can also leave a source that joined a running
driver reading `idle` while the driver schedules it every cycle, so a node that reads
`idle` runs when its capture is known to run under PipeWire: at least one open substream
is owned by `pipewire`, every substream it owns reads `RUNNING`, and every other open one
belongs to a known other program. Any other `idle` node, one whose owner or status cannot
be read included, is stopped. A reading that is not running is taken twice, 250 ms
apart, within the one-second bound of a single query. The branch is then unhealthy, so
the unchanged actuator selects the silence leg after one second and replaces the bridge
every three seconds. Once stopped, a source counts as stopped until it is read running
or a buffer with sound arrives after that reading, through every replaced bridge; an
unknown answer leaves it stopped. The change is logged once in each direction, and
`audio_silenced` is set while the silence leg is selected.

Only a source seen stopped fails the capture. A missing node, an unreadable status of a
node that reads `running` and a query that fails or runs into its bound never do (an
`idle` node whose status cannot be read is stopped, as above), a capture with sound is not asked
about, and a silent source that runs is asked once per ten seconds and left alone. A
card that still reads `RUNNING` but delivers no samples is not detected; it resumes
without a new capture. Picture and the other inputs of a mix are not touched.

### ALSA program clock and drift adapter (2026-11-15)

The alternative ALSA program path keeps the system clock and opens `alsasrc` with
`provide-clock=false` and `slave-method=none`. A source-owned adapter normalizes
capture to F32LE/48 kHz/stereo and steers integer-Hz input-rate metadata through
`capssetter` into `audioresample`. Its output stays at the fixed program format.
The same adapter is rebuilt with the source; the existing switch, silence leg,
open budget, meter ownership and recovery cadence remain in place.

The slow controller compares actual delivered frame time with elapsed program
clock time, filters packet jitter and bounds rate correction to 2000 ppm.
Nominal capture PTS is invalid after relabelling and would otherwise make the
resampler flush periodically. The adapter removes it internally and assigns
continuous output PTS, duration and offsets from delivered PCM. Resampler drains
also belong to that output timeline. This is not a new program clock or a
production fallback to native skew slaving.

The [decision and characterization](../notes/alsa-drift.md) distinguish host
measurements from physical HDMI/USB capture, listening, transport, hotplug and
four-hour board qualification. Neither this path nor the PipeWire host harness
establishes those hardware results.

Program-audio presence follows the same backend boundary. ALSA still classifies a
selection as a physical card or opaque PCM. PipeWire instead re-resolves the persisted
selection against the current `PipeWireNodeIdentity` set before each actuator decision,
using the same true-card-id-first, compatibility-alias-second, node-address-last rule as
initial attach. The PipeWire GStreamer provider exposes only the Node proplist: its
`device.id` points to the parent Device, but that Device's properties are not merged into
the `GstDevice`. Node `alsa.id` is the PCM id, so the engine instead follows the
equivalent numeric card link (`alsa.card` / `api.alsa.pcm.card`) through ALSA's
authoritative `/proc/asound/cards` table. A bare card-less `node.name` must never be
reclassified as an ALSA card id: that makes a healthy node look absent and prevents the
actuator from ever reaching its rebuild action.

At that stage, USB hotplug, Bluetooth capture, the original literal 24-hour soak,
system-mode permissions, and ALSA reboot rollback remained unvalidated and blocked the
release. On 2026-08-29 the project owner explicitly replaced the literal 24-hour wait
with a bounded functional soak backed by the comprehensive automated suite. The final
released drill below met that approved criterion and closed every reachable leg;
Bluetooth remained the conditional B4 missing-hardware record.

The final post-fix program drill used candidate `cbe0f8c3…` with a real SRT listener
and a physical 20-second DJI power cycle. Receiver bytes increased continuously before,
during, and after the outage; `frames_emitted` advanced from 1 through 2312 with
`pipeline_playing:true`; exactly one remove and one add were published; and non-floor
DJI program levels returned about 4.5 seconds after add. The 3.06 MB result probed as
H.264 plus AAC, and the service remained active with zero restarts. This closes the
program hotplug leg; the final released drill recorded below subsequently closed the
HDMI assertion, bounded soak, and rollback gate.

## Rejected alternatives

Each was a live option. None is a strawman.

### (a) Stay on ALSA

**Rejected: it keeps the entire ADR-0007 machinery, and the machinery is where the
field defects were.** Not the FSM: the FSM is correct and exhaustively table-tested.
The defects were all in the layers the single-handle constraint forces around it,
and the amendment history in "Context" is the record. §5.2 alone is a card
reservation with a 30 s liveness expiry, a suppressed timer, and two new read-only
predicates on the meter host, added after board launches failed 3/5 and 5/5. §12 is
a 1 s procfs poll standing in for a hotplug watcher that does not exist. Staying
means paying that again for every additional consumer, and Bluetooth capture plus
the device-local preview are already queued behind it.

It also does not stop working, which is why it stays available as the rollback
hatch rather than being deleted.

### (b) ALSA `dsnoop` / `dmix`

**Rejected: it multiplexes the stream, not the device, and it solves none of the
non-mixing problems.** `dsnoop` (capture) and `dmix` (playback), tied together by
`asym`, do let several ALSA-library clients share one card, and this is the
documented ALSA way to do it
([ALSA: Sharing a sound card](https://github.com/opensrc/alsa/blob/master/lib/md/AlsaSharing.md)).
Three reasons it does not retire the lease:

1. **It is per-card static configuration.** Each shared card needs an
   `.asoundrc`/`asound.conf` stanza naming it, with an `ipc_key`. The device's
   card set is whatever the operator plugged in five seconds ago. Generating and
   reloading that configuration on hotplug is a new mechanism of our own, on top
   of the procfs poll we already maintain.
2. **It does nothing for hotplug or enumeration**, which is half of ADR-0007's
   amendment history (§10, §11, §12). `alsadeviceprovider` still posts no
   add/remove event, and a `dsnoop` PCM is still not a device the provider
   enumerates.
3. **It cannot cover the plugin PCMs we already accept.** The engine already takes
   opaque addresses such as `bluealsa:DEV=<MAC>,PROFILE=sco`, which are not
   physical cards, have no `/proc/asound` row, and are not what `dsnoop` slaves
   over. Bluetooth is precisely where BlueALSA and PipeWire cannot coexist anyway
   (see "BT manager exclusivity"), so this path leaves the hardest consumer
   unaddressed.

The narrow version of this option, "put `plug`/`dsnoop` in front of the meter
sidecar only", was considered and would reduce one symptom without touching
enumeration, hotplug, or the program-leg handoff. It is a patch on the backend we
are replacing.

### (c) PipeWire from bookworm-backports

**Rejected: it is the same upstream version reached through a weaker archive, for
an image that is moving to trixie anyway.** bookworm-backports does carry the same
1.4.2 upstream (`1.4.2-1~bpo12+1`, listed as `old-bpo` on the
[Debian package tracker](https://tracker.debian.org/pkg/pipewire)), so this is not
a version argument. It is an archive argument, and it has two halves:

1. **A backport is not stable.** Backports do not receive the same security
   handling as `stable`; they are rebuilt when someone rebuilds them. Pinning the
   device's audio stack to that stream while the rest of the rootfs sits in a
   suite with a real security archive splits the trust model for no gain.
2. **bookworm is on its way out for us.** The tracker already labels that entry
   `old-bpo`, because bookworm is oldstable. Choosing a backport into the suite we
   are leaving means doing this migration twice: once onto bpo, then again onto
   trixie's native package. trixie's own 1.4.2-1 is the same code with none of
   that.

### (d) Build PipeWire from source

**Rejected: it makes this repo the maintainer of an audio stack, permanently, and
buys nothing we need.** PipeWire's own install instructions cover running from a
build tree and note it is for development
([INSTALL.md](https://github.com/PipeWire/pipewire/blob/master/INSTALL.md)); a
production self-build means owning the meson feature matrix (the Bluetooth backend
alone is roughly a dozen `-Dbluez5-*` options), tracking the dependency set across
suite upgrades, tracking upstream security fixes ourselves, and shipping a
first-party `.deb` with the version, closure and index obligations that implies.
The concrete trigger for a self-build would be needing a feature or patch trixie's
1.4.2 does not have. We do not have one. If a self-build ever becomes necessary
the decision is reopened on that specific need, not on general preference.

### (e) Ubuntu userspace

**Rejected on an existing project-level constraint, not on merit.** The device
userspace is Debian, and "no Ubuntu userspace anywhere" is a standing constraint of
this workspace, independent of anything audio-related. A newer PipeWire in an
Ubuntu archive is not a reason to import an entirely different userspace, and the
version argument does not even apply: trixie's 1.4.2 is current. There is also a
concrete precedent for why the base userspace matters here at all: the release
`.deb` moved into a `debian:${TARGET_SUITE}-slim` container specifically because
building on the runner's Ubuntu produced an engine importing glibc symbols the
board could not resolve (`AGENTS.md`, "THE RELEASE `.deb` IS BUILT IN THE TARGET
SUITE").

## Compatibility contract

These are the invariants the implementation and future changes preserve. A PipeWire
backend that breaks any of them is not a drop-in and does not ship.

1. **Capture format stays S16LE / 48000 Hz / stereo.** This is what the current
   ALSA path negotiates, what the program audio tail and the `level` element are
   fed, and what the `audio-level` dB math is computed over. The backend swap must
   not become a format change; a format change is a separate decision with its own
   evidence.
2. **Level reporting cadence stays 100 ms.** The `level` element is configured with
   `interval=100000000` ns on both the idle sidecar and the shared program audio
   tail (ADR-0007 §13), and `LevelThrottle::MIN_EMIT_INTERVAL_US = 100_000` caps
   the `audio-level` topic at 10 Hz (ADR-0007 §8). Both halves keep those exact
   values. CeraUI's meter is tuned to that cadence.
3. **Open and close stay bounded, at the bounds ADR-0007 already declares.** Every
   transient operation keeps a deadline and fails closed on expiry:
   `RELEASE_TIMEOUT` / `RESTORE_TIMEOUT` / `REACQUIRE_TIMEOUT` = 1500 ms,
   `ACQUIRE_TIMEOUT` = 3000 ms (ADR-0007 §5). PipeWire is expected to make
   contention rare; it is not permitted to make a hang unbounded. Where the
   PipeWire path has no equivalent of a lease transition, the equivalent open and
   close calls carry the same budget.
4. **`hw:CARD=<id>` remains valid config vocabulary.** Persisted operator
   selections, `AudioConfig.device`, the `reload-config` `audio.meter_device`
   preference and CeraUI's saved device identity are all written in the ALSA
   address space today, and `AlsaPcmSpec::classify` already reduces
   `hw:CARD=usbaudio`, `plughw:CARD=usbaudio,DEV=0` and a bare `usbaudio` to one
   card identity (ADR-0007 §11). A device configured before the upgrade must
   resolve to the same physical card after it, with no operator action and no
   migration step. `sources/pw_identity.rs` maps that card identity (including
   numeric `hw:<N>` platform defaults) to the current node's `node.name`, falling
   back to `object.serial`; the program and meter use the same resolver.
   The opaque-PCM contract is unchanged in shape: an address the backend does not
   classify as a card is still carried through byte-for-byte, and an absent one
   still returns the existing typed `audio-device-unavailable:` failure.
5. **A node with no ALSA card is addressed by the SAME resolver.** A Bluetooth
   microphone publishes a `node.name` and an `object.serial` and no `api.alsa.*`
   property at all, so it has no card alias to match — which is the only reason it
   needed anything. `resolve_target` therefore matches card aliases first across
   the whole node list and a node's OWN address second, and a card-less node is
   discovered, listed, selected, opened and metered under that address. **No
   Bluetooth vocabulary, MAC parsing, BlueZ dependency or re-promote RPC enters
   the engine**, and none is needed: to the engine a Bluetooth microphone is
   simply a node whose card fields are empty. The ALSA arm's opaque
   `bluealsa:DEV=…,PROFILE=sco` path is untouched and remains the rollback hatch
   for the same hardware.
6. **No IPC schema break.** `audio-level` keeps its event shape, its
   `unavailable` reasons, its hydration snapshot and its `-1e6` silence sentinel.
   Anything the backend needs to advertise is an additive `features` token, the
   same mechanism `audio-pcm-spec` already uses. `pipewire-capture` is that token:
   it is emitted only when the engine is configured for PipeWire AND
   `graph::audio_backend_available` confirms the image installs `pipewiresrc`, so
   the advertised array can never promise a capture path the next `start` refuses.
   `SCHEMA_VERSION` does not move — the array is an existing field and the token
   is a new value in it.

## Rollback hatch

**The `[audio] backend` config key selects the backend, `"pipewire"` or
`"alsa"`, and the ALSA path stays fully functional.** This ADR does not delete,
deprecate or stub the ALSA code path, and it does not retire ADR-0007.

Concretely, and non-negotiably:

- `backend = "alsa"` restores the ALSA behaviour end to end: the `alsasrc` idle
  sidecar, the ADR-0007 lease with its full transition table and generation fence,
  the `/proc/asound` hotplug reconcile, delivery-confirmed candidate selection, the
  session barrier (ADR-0007 §14), and the program audio tail's `level` tap.
- The switch is a config change plus a service restart. It requires no re-flash, no
  package change and no operator-visible migration.
- ADR-0007 remains ACCEPTED and remains the canonical contract for that path. Its
  tests stay green and stay in the gate. "The default moved" is not "the design was
  wrong".

The PipeWire path is now board-proven, but the rollback remains a hard rule rather than
a nice-to-have. A future regression must have a bounded operator recovery path; a
migration whose failure mode is "the board has no audio and no way back" is not one
this project accepts.

## BT manager exclusivity

**PipeWire's BlueZ backend REPLACES `bluealsad`. The two must never run at the
same time on a device image.**

This is not a preference. BlueZ permits only one service to register as the
provider of a given Bluetooth audio profile, so a second one simply loses, and the
bluez-alsa project's own documentation says running BlueALSA alongside PipeWire
with its Bluetooth modules enabled "is not advisable" and requires disabling
Bluetooth in the other stack first
([TROUBLESHOOTING §6](https://github.com/arkq/bluez-alsa/blob/master/TROUBLESHOOTING.md),
[PipeWire/PulseAudio integration wiki](https://github-wiki-see.page/m/arkq/bluez-alsa/wiki/PulseAudio-integration)).
The failure is also observable rather than theoretical: WirePlumber logs
`Properties changed in unknown transport ...` and states outright that multiple
sound servers are trying to use Bluetooth audio at once and the configuration
should be fixed to have only one
([reported instance](https://forum.manjaro.org/t/bluetooth-speaker-conflicts-with-pulseaudio-and-pipewire/169873)).

The rule for this project:

- On a PipeWire image, `bluealsad` is not installed and not enabled. Bluetooth
  capture comes from PipeWire's own BlueZ backend.
- On an ALSA-backend image, `bluealsad` is the Bluetooth provider and PipeWire's
  Bluetooth modules are not present.
- Never both. There is no supported "both installed, one disabled" configuration in
  this project, because a masked-unit arrangement is one `apt` upgrade away from
  unmasking itself.

**This is an image-level packaging constraint, and the engine cannot enforce it.**
The engine has, deliberately, no Bluetooth vocabulary at all: it receives an opaque
PCM or node address and nothing more (`AGENTS.md`, "OPAQUE ALSA PCM SPECS"). Adding
a BlueZ dependency to the engine to police this would duplicate a registry that
already lives a layer up. `image-building-pipeline` enforces the package-set
exclusivity and the shipped PipeWire image does not carry `bluealsad`.

## Consequences

- The implementation followed one decision-complete target: PipeWire from the Trixie
  archive, in headless system mode, under the compatibility invariants above, with
  ALSA as the escape hatch.
- The ADR-0007 lease stops being on the hot path for the default backend, but is
  neither deleted nor weakened. Two backends means the meter, selection and program
  audio paths share one source seam; the PipeWire sidecar stays concurrent, and the
  ALSA branch behind it keeps every test it has.
- The device image ships a system-mode PipeWire service, a session manager unit, a
  group-based access model on the system socket, and a package-set rule that
  `bluealsad` and PipeWire's BlueZ backend are mutually exclusive.
- **PipeWire can restart underneath the engine, and the engine then restarts itself.**
  The GStreamer plugin shares one daemon connection across the process and the device
  provider keeps it while the device monitor runs, so nothing in the process can replace
  a dead one safely. The engine therefore follows PipeWire on a connection of its own
  (`pipewire_watch.rs`), made before the device providers start. Once PipeWire has gone
  away, was missing at the start or held the device providers' start for too long, that
  loss counts until the process ends, even if the plugin recovers by itself: what state
  the plugin's connection is in cannot be told from outside, and a needless restart
  costs an idle engine about 6 s. A late answer after the start is no loss: a connection
  survives a stall. When PipeWire has then answered for 15 s without a gap, an idle
  engine exits with a failure and `Restart=on-failure` starts it again
  (`idle_restart.rs`). A prepared, starting, live, reconnecting or stopping stream
  always comes first, and an engine that no service manager supervises never leaves. No
  engine leaves in its first five minutes. That spacing doubles with each restart in a
  row, up to an hour, so a PipeWire that keeps failing cannot loop the engine, and the
  engine never gives up on it either. An engine that kept PipeWire for its whole spacing
  ends the row. If the count of restarts cannot be stored, the spacing is an hour. One
  case stays unnoticed: a PipeWire that keeps running and closes the plugin's connection
  alone. The plugin does not report it.
- No IPC schema version moves for this decision. Backend capability, if it needs to
  be advertised at all, is an additive `features` token.
- **The migration is complete.** The first Trixie run exposed the idle-sidecar
  negotiation and registry-event sink defects; the post-fix rerun exposed the stale
  PipeWire proxy on replug; and the final physical program drill proved stream
  continuity and bounded real-audio recovery. The full drill PASSED on released
  `2026.8.3` (todo 31) under the owner-approved bounded-soak criterion: concurrent
  idle-meter + program capture, HDMI-RX audio through `pipewiresrc`, A/V p95
  15.355 ms inside the 80 ms bound, physical USB unplug/replug recovery at
  5.75 s after the add event, a 20-minute soak with 5,994 sidecar events and
  zero restarts, and a rebooted ALSA rollback cycle. `backend = "pipewire"` is
  therefore the DEFAULT in released `2026.8.4`; `alsa` remains fully supported
  as the rollback hatch.
- **The drill engine and the defaulting engine are two different builds, and the
  gap is stated rather than smoothed over.** `2026.8.3` predates the suite flip in
  the same PR that moved the default, so it was built in `debian:bookworm-slim`
  against glibc 2.36 and GStreamer 1.22.12; `2026.8.4` is the FIRST
  `debian:trixie-slim` build (glibc 2.41, GStreamer 1.26.11). The drill therefore
  ran the correct Trixie/system-mode IMAGE with a bookworm-targeted ENGINE, which is
  what "released `2026.8.3`" above means and all it means. What the drill proves is
  the PipeWire capture behaviour; it does not additionally certify the trixie-linked
  binary that carries the default. Nor were the daemon versions of the passing run
  recorded — the only PipeWire/WirePlumber versions written down anywhere in this ADR
  are the 0.3.65 / 0.4.13 pair from the explicitly repudiated Bookworm fallback above,
  which are NOT the shipped stack. Do not read this section as evidence for a
  particular PipeWire or WirePlumber release.
- One gap was found immediately after that drill and is
  now closed rather than shipped: an ingest (RTMP/SRT) source's meter was dark
  for the whole session because `attach_embedded_audio` (`engine/network.rs`)
  wired no `level` element. PR #134 splices one into the embedded chain and
  `2026.8.4` is the first release carrying it, so the meter contract now holds
  on the ingest path as well as the physical-device paths the drill covered.
