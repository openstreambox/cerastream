<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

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

**The gap outlasts the hold.** Discovery lists a camera again only about half a
second after libuvc closes it. An Apply rebuilds the stream at once, and so does
its rollback, so each looked for the cameras the old graph had just closed, found
none, and the stream ended. An automatic rebuild (`internal_transition.rs`) did the
same and stayed on standby, waiting for no camera.

`Inner::rebuild_cameras` therefore keeps the cameras that were present when the
change claimed the stream, until that claim ends, and `Engine::build_cameras` puts
them back for every graph it builds. An automatic rebuild keeps only the held ones:
it must not wait for the discovery lock before its teardown. A row on the same USB
port with the same product is that camera under a new number, so it is dropped, and
the build keeps the ID it was asked for. Only opening such a camera again can tell
whether it is still there. A Start that replaces no live graph asks discovery alone.

The cameras the stream was already waiting for at the claim are kept apart, in
`Inner::lost_cameras`. The change, its rollback and the transition that suspends a
composition take them. None opens one that discovery does not list: the new graph
goes on waiting for it as the old one did. Only a picked camera is not waited for
when the change has no other camera on air to stay with.

A passthrough session has no leg, so it records its camera itself
(`Session::passthrough_camera`), with the same lifetime rule. A Start's GOP probe
holds nothing once it closes, but its row is still missing then:
`Engine::start_cameras` adds that one camera back for the rest of that Start only.
By then discovery may list it again under a lower free number: a row on the same
USB port with the same product is that camera, so it is dropped, and the Start
builds one leg under the ID it was picked by.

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

Policy record: [`docs/notes/capture-leg-resilience.md`](../notes/capture-leg-resilience.md) §7.

