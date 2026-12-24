//! Capture-leg resilience policy (Todo 35, L6): the PURE decisions that turn a
//! set of per-leg readiness outcomes into a start plan — proceed, degrade, or
//! fail — and that reconcile the live legs against the hotplug registry for the
//! mid-stream rebind. No GStreamer here: readiness is produced by the probe seam
//! in `engine::capture` and the device presence by the `DeviceRegistry`, then fed
//! in. `docs/notes/capture-leg-resilience.md` records the policy this realizes.
//!
//! The operator-active tracking (Todo 36) also lives here as pure logic: the
//! identity of the source the operator WANTS active, kept distinct from the
//! CURRENT active leg (which may be a fallback after a degrade), so a returning
//! device is re-promoted only when it is the operator's choice — and matched by
//! reboot-stable identity so a renumbered replug (`/dev/video1`→`/dev/video2`,
//! new engine id, same hardware) still counts as the same source.

use std::collections::BTreeMap;

use cerastream_core::graph::{Overrides, VideoCodec};
use cerastream_core::sources::{stable_identity, DiscoveredDevice};
use cerastream_ipc::error::{
    CaptureCause, CaptureCauseEntry, ProcessErrorCode, ProcessErrorSource,
};
use cerastream_ipc::events::Event;

use super::capture::{CaptureIntent, CaptureLegBuild};
use super::capture_rebind::CaptureRebindCtx;
use super::devices::CaptureFamily;
use super::platform_plan::PlatformPlan;

/// Which leg a start makes active once the degrade dropped the signal-less ones,
/// and whether that choice must be reported as a degraded SELECTION.
pub(crate) mod capture_start_policy;
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) mod loss_policy;
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) mod recovery_lanes;

/// Whether a capture leg reached PLAYING readiness during pre-flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LegReadiness {
    Playable,
    Unavailable(CaptureCause),
}

/// One discovered capture device's leg id paired with its pre-flight readiness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CaptureLegOutcome {
    pub id: String,
    pub readiness: LegReadiness,
}

impl CaptureLegOutcome {
    pub(crate) fn playable(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            readiness: LegReadiness::Playable,
        }
    }

    pub(crate) fn signal_less(id: impl Into<String>) -> Self {
        Self::unavailable(id, CaptureCause::NoSignal)
    }

    pub(crate) fn unavailable(id: impl Into<String>, cause: CaptureCause) -> Self {
        Self {
            id: id.into(),
            readiness: LegReadiness::Unavailable(cause),
        }
    }
}

/// The start decision over the capture legs' readiness. `Degraded`/`Fatal` carry
/// the signal-less ids so the caller can report them and drop them from the graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CaptureStartPlan {
    /// Every capture leg is playable — splice them all (the unchanged path).
    Proceed,
    /// At least one leg is signal-less AND at least one other can play: drop the
    /// signal-less ids and keep the stream (the degraded placeholder path).
    Degraded {
        degraded: Vec<CaptureCauseEntry>,
    },
    /// Every capture leg is signal-less — the requested real source is
    /// unavailable, so the start fails with the typed error (only-source-missing).
    Fatal {
        unavailable: Vec<CaptureCauseEntry>,
    },
    StandbyStart {
        unavailable: Vec<CaptureCauseEntry>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartOrigin {
    Operator,
    Internal,
}

/// Decide the start plan from each capture leg's pre-flight readiness. The rule:
/// a signal-less leg is fatal ONLY when no other capture leg can play — otherwise
/// it degrades. An empty set (no capture legs, e.g. the test-pattern path)
/// proceeds. The always-present test-pattern fallback legs are NOT counted here:
/// a stream that requested a real capture must not silently become colour bars.
#[cfg(test)]
pub(crate) fn plan_capture_start(outcomes: &[CaptureLegOutcome]) -> CaptureStartPlan {
    plan_capture_start_with_origin(StartOrigin::Operator, outcomes)
}

pub(crate) fn plan_capture_start_with_origin(
    origin: StartOrigin,
    outcomes: &[CaptureLegOutcome],
) -> CaptureStartPlan {
    let unavailable: Vec<CaptureCauseEntry> = outcomes
        .iter()
        .filter_map(|outcome| match outcome.readiness {
            LegReadiness::Playable => None,
            LegReadiness::Unavailable(cause) => Some(CaptureCauseEntry {
                device: outcome.id.clone(),
                cause,
            }),
        })
        .collect();
    if unavailable.is_empty() {
        return CaptureStartPlan::Proceed;
    }
    let any_playable = outcomes
        .iter()
        .any(|o| o.readiness == LegReadiness::Playable);
    if any_playable {
        CaptureStartPlan::Degraded {
            degraded: unavailable,
        }
    } else {
        match origin {
            StartOrigin::Operator => CaptureStartPlan::Fatal { unavailable },
            StartOrigin::Internal => CaptureStartPlan::StandbyStart { unavailable },
        }
    }
}

/// One mid-stream reconciliation verdict: which live capture legs to tear down
/// because their device vanished. (`plan_rejoins` — a separate function — is the
/// live producer of rebind candidates; this type used to also carry a `rebind`
/// list, but nothing ever consumed it — see the dead-code removal that dropped
/// it.)
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct RebindActions {
    pub teardown: Vec<String>,
}

/// Five immediate attempts precede the slow recovery lane. A genuine hotplug add
/// outside our own release window resets the lane; deduplicated rejoins then
/// wait for stable re-promotion (except immediate standby exit).
pub(crate) const REBIND_ATTEMPT_BUDGET: u32 = 5;

/// Reconcile the session's capture legs against the live registry for one tick:
/// which live capture legs to tear down because their device is no longer
/// present. Pure: the caller performs the GStreamer teardown and records the
/// attempts. (Rebind candidates are planned separately by `plan_rejoins`.)
pub(crate) fn reconcile_capture_legs(
    live_capture_ids: &[String],
    present_ids: &[String],
) -> RebindActions {
    let teardown = live_capture_ids
        .iter()
        .filter(|id| !present_ids.iter().any(|p| p == *id))
        .cloned()
        .collect();
    RebindActions { teardown }
}

/// The operator's intended active capture source, tracked distinctly from
/// [`super::Session::active`] (the CURRENT active leg). `id` is the engine device
/// id the operator selected; `stable_id` is its reboot-stable hardware identity
/// when the device advertised one, so a renumbered replug still matches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ActiveIntent {
    pub id: String,
    pub stable_id: Option<String>,
}

impl ActiveIntent {
    /// Whether a present device is the operator's intended source: the
    /// reboot-stable identity wins (survives a renumber), else the literal id.
    pub(crate) fn matches(&self, id: &str, stable_id: Option<&str>) -> bool {
        match (self.stable_id.as_deref(), stable_id) {
            (Some(want), Some(have)) if want == have => true,
            _ => self.id == id,
        }
    }
}

/// Resolve the operator's intended active source at start. An explicit
/// `requested` id resolves to that capture device (kept even if it degraded — a
/// return re-promotes it); a `requested` non-capture id (test/network) is not a
/// camera intent. An absent request (auto) resolves to the first still-playable
/// capture device. `devices` is the ordered capture id/stable-id list.
pub(crate) fn resolve_operator_active(
    requested: Option<&str>,
    devices: &[(String, Option<String>)],
    degraded: &[String],
) -> Option<ActiveIntent> {
    match requested {
        Some(req) => devices
            .iter()
            .find(|(id, _)| id == req)
            .map(|(id, stable_id)| ActiveIntent {
                id: id.clone(),
                stable_id: stable_id.clone(),
            }),
        None => devices
            .iter()
            .find(|(id, _)| !degraded.iter().any(|d| d == id))
            .map(|(id, stable_id)| ActiveIntent {
                id: id.clone(),
                stable_id: stable_id.clone(),
            }),
    }
}

/// A degraded leg that returned under a NEW node id, matched by reboot-stable
/// identity (a renumbered replug). `degraded_id` is the old slot to clear;
/// `present_id` is the new leg to splice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RenumberedReturn {
    pub degraded_id: String,
    pub present_id: String,
}

/// Find degraded legs that returned under a different node id, matched by
/// reboot-stable identity — the renumber case a plain-id reconcile misses.
pub(crate) fn match_renumbered_returns(
    degraded_ids: &[String],
    present: &[(String, Option<String>)],
    identity_of: impl Fn(&str) -> Option<String>,
    probe_due: impl Fn(&str) -> bool,
) -> Vec<RenumberedReturn> {
    let mut out = Vec::new();
    for degraded_id in degraded_ids {
        if !probe_due(degraded_id) {
            continue;
        }
        let Some(want) = identity_of(degraded_id) else {
            continue;
        };
        let successor = present.iter().find(|(pid, psid)| {
            pid != degraded_id
                && !degraded_ids.iter().any(|d| d == pid)
                && psid.as_deref() == Some(want.as_str())
        });
        if let Some((present_id, _)) = successor {
            out.push(RenumberedReturn {
                degraded_id: degraded_id.clone(),
                present_id: present_id.clone(),
            });
        }
    }
    out
}

/// One returned capture leg to re-splice: `present_id` is the live device to
/// probe; `cleared_degraded_id` names the stale old-id slot to drop on a
/// renumbered return (`None` for a same-id return).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Rejoin {
    pub present_id: String,
    pub cleared_degraded_id: Option<String>,
}

/// Plan every due degraded leg's re-splice: same-id and stable-identity returns.
pub(crate) fn plan_rejoins(
    degraded_ids: &[String],
    present: &[(String, Option<String>)],
    identity_of: impl Fn(&str) -> Option<String>,
    probe_due: impl Fn(&str) -> bool,
) -> Vec<Rejoin> {
    let mut out: Vec<Rejoin> = degraded_ids
        .iter()
        .filter(|id| present.iter().any(|(pid, _)| pid == *id))
        .filter(|id| probe_due(id))
        .map(|id| Rejoin {
            present_id: id.clone(),
            cleared_degraded_id: None,
        })
        .collect();
    for r in match_renumbered_returns(degraded_ids, present, identity_of, probe_due) {
        out.push(Rejoin {
            present_id: r.present_id,
            cleared_degraded_id: Some(r.degraded_id),
        });
    }
    out
}

impl CaptureRebindCtx {
    /// Build the rebind context at start: leg params, the id→stable-id map, and the
    /// operator's intended active (the raw request, else first playable capture).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn for_start(
        out_caps: String,
        intent: CaptureIntent,
        selected: Option<String>,
        overrides: Overrides,
        plan: PlatformPlan,
        video: VideoCodec,
        input_mode: Option<CaptureFamily>,
        devices: &[DiscoveredDevice],
        requested: Option<&str>,
        degraded: &[String],
        capture_causes: BTreeMap<String, CaptureCause>,
    ) -> Self {
        let ordered: Vec<(String, Option<String>)> = devices
            .iter()
            .map(|d| (d.id.clone(), stable_identity(d)))
            .collect();
        let operator_active = resolve_operator_active(requested, &ordered, degraded);
        let chosen_identity = selected.as_deref().and_then(|selected| {
            let (_, identity) = ordered.iter().find(|(id, _)| id == selected)?;
            identity.clone()
        });
        let build = OwnedCaptureLegBuild {
            out_caps,
            intent,
            selected,
            overrides,
            plan,
            video,
            input_mode,
        };
        Self {
            builds: devices
                .iter()
                .map(|device| (device.id.clone(), build.clone()))
                .collect(),
            source_changes: CaptureRebindCtx::watch_sources(
                devices.iter().map(|device| (device, &build)),
            ),
            lanes: BTreeMap::new(),
            previous_present: devices
                .iter()
                .map(|device| stable_identity(device).unwrap_or_else(|| device.id.clone()))
                .collect(),
            last_self_release: BTreeMap::new(),
            committed_at: BTreeMap::new(),
            #[cfg(test)]
            test_clock: None,
            operator_active,
            identities: ordered.into_iter().collect(),
            cameras: devices
                .iter()
                .map(|device| (device.id.clone(), device.clone()))
                .collect(),
            chosen_identity,
            degraded_selected: None,
            capture_causes,
        }
    }

    /// The build context a rebind probes against, OWNED — so it can be carried
    /// out of the engine mutex and the probe can run while `Inner` is free (see
    /// `Engine::capture_rebind_tick`).
    pub(crate) fn snapshot_build(&self, id: &str) -> Option<OwnedCaptureLegBuild> {
        self.builds.get(id).cloned()
    }

    pub(crate) fn for_routes(
        routes: Vec<(DiscoveredDevice, OwnedCaptureLegBuild)>,
        capture_causes: BTreeMap<String, CaptureCause>,
    ) -> Self {
        let source_changes =
            Self::watch_sources(routes.iter().map(|(device, build)| (device, build)));
        let identities = routes
            .iter()
            .map(|(device, _)| (device.id.clone(), stable_identity(device)))
            .collect();
        let cameras = routes
            .iter()
            .map(|(device, _)| (device.id.clone(), device.clone()))
            .collect();
        let previous_present = routes
            .iter()
            .map(|(device, _)| stable_identity(device).unwrap_or_else(|| device.id.clone()))
            .collect();
        let builds = routes
            .into_iter()
            .map(|(device, build)| (device.id, build))
            .collect();
        Self {
            builds,
            source_changes,
            lanes: BTreeMap::new(),
            previous_present,
            last_self_release: BTreeMap::new(),
            committed_at: BTreeMap::new(),
            #[cfg(test)]
            test_clock: None,
            operator_active: None,
            identities,
            cameras,
            chosen_identity: None,
            degraded_selected: None,
            capture_causes,
        }
    }

    pub(crate) fn replace_route(
        &mut self,
        old_id: &str,
        device: &DiscoveredDevice,
        build: OwnedCaptureLegBuild,
    ) {
        self.builds.remove(old_id);
        self.identities.remove(old_id);
        self.cameras.remove(old_id);
        self.lanes.remove(old_id);
        self.lanes.entry(device.id.clone()).or_default().reset();
        self.committed_at.remove(old_id);
        self.capture_causes.remove(old_id);
        self.builds.insert(device.id.clone(), build);
        self.remember(device);
        // It is still the source the operator picked.
        if let Some(intent) = self.operator_active.as_mut().filter(|i| i.id == old_id) {
            intent.id.clone_from(&device.id);
        }
    }

    /// `device` as discovery last listed it.
    pub(crate) fn remember(&mut self, device: &DiscoveredDevice) {
        self.identities
            .insert(device.id.clone(), stable_identity(device));
        self.cameras.insert(device.id.clone(), device.clone());
    }
}

/// A detached copy of a session's capture-leg build context.
#[derive(Clone)]
pub(crate) struct OwnedCaptureLegBuild {
    out_caps: String,
    intent: CaptureIntent,
    selected: Option<String>,
    overrides: Overrides,
    plan: PlatformPlan,
    video: VideoCodec,
    input_mode: Option<CaptureFamily>,
}

impl OwnedCaptureLegBuild {
    pub(crate) fn from_build(build: &CaptureLegBuild<'_>) -> Self {
        Self {
            out_caps: build.out_caps.to_string(),
            intent: build.intent,
            selected: build.selected.map(str::to_string),
            overrides: build.overrides.clone(),
            plan: build.plan,
            video: build.video,
            input_mode: build.input_mode,
        }
    }

    pub(crate) fn with_selected(&self, selected: String) -> Self {
        let mut build = self.clone();
        build.selected = Some(selected);
        build.input_mode = None;
        build
    }

    pub(crate) fn leg_build(&self) -> CaptureLegBuild<'_> {
        CaptureLegBuild {
            out_caps: &self.out_caps,
            intent: self.intent,
            selected: self.selected.as_deref(),
            overrides: &self.overrides,
            plan: self.plan,
            video: self.video,
            input_mode: self.input_mode,
        }
    }
}

/// The non-fatal `Event::Error` a health consumer renders as DEGRADED-not-dead
/// when a capture input drops out (signal-less at start, or vanished mid-stream).
pub(crate) fn capture_degraded_notice(
    id: &str,
    why: &str,
    capture_cause: Option<CaptureCause>,
) -> Event {
    capture_notice(
        format!(
            "capture input '{id}' unavailable ({why}); streaming continues on remaining inputs"
        ),
        false,
        capture_cause,
    )
}

/// The degraded notice for the operator's OWN selection, kept distinct from
/// [`capture_degraded_notice`] because the two need different operator responses:
/// a degraded non-selected input is informational, while a degraded SELECTION
/// means the stream is deliberately NOT going out on that camera and will not
/// move itself — only the operator can pick another input. Carries the additive
/// `selected` flag (0.11.0) so a consumer branches on the fact, not the prose.
pub(crate) fn capture_degraded_selected_notice(
    id: &str,
    why: &str,
    capture_cause: Option<CaptureCause>,
) -> Event {
    capture_notice(
        format!(
            "selected capture input '{id}' unavailable ({why}); streaming continues \
             degraded and will NOT switch to another input on its own"
        ),
        true,
        capture_cause,
    )
}

/// The notice published when a previously-degraded capture input rejoins.
pub(crate) fn capture_rejoined_notice(id: &str) -> Event {
    capture_notice(
        format!("capture input '{id}' rejoined after returning"),
        false,
        None,
    )
}

/// The notice published when the operator's original source is re-promoted to active.
pub(crate) fn capture_promoted_notice(id: &str) -> Event {
    capture_notice(
        format!("capture input '{id}' restored as the active source"),
        false,
        None,
    )
}

fn capture_notice(reason: String, selected: bool, capture_cause: Option<CaptureCause>) -> Event {
    Event::Error {
        seq: 0,
        code: ProcessErrorCode::CaptureVideoError,
        source: ProcessErrorSource::Engine,
        reason: Some(reason),
        selected,
        capture_cause,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_playable_proceeds() {
        let outcomes = [
            CaptureLegOutcome::playable("usb0"),
            CaptureLegOutcome::playable("usb1"),
        ];
        assert_eq!(plan_capture_start(&outcomes), CaptureStartPlan::Proceed);
    }

    #[test]
    fn no_capture_legs_proceeds() {
        assert_eq!(plan_capture_start(&[]), CaptureStartPlan::Proceed);
    }

    #[test]
    fn signal_less_with_a_playable_leg_degrades() {
        // The repro: a live RØDE (usb) leg plus the signal-less HDMI leg → the
        // dead HDMI leg degrades, the stream survives on the USB leg.
        let outcomes = [
            CaptureLegOutcome::playable("usb0"),
            CaptureLegOutcome::signal_less("hdmi"),
        ];
        assert_eq!(
            plan_capture_start(&outcomes),
            CaptureStartPlan::Degraded {
                degraded: vec![CaptureCauseEntry {
                    device: "hdmi".to_string(),
                    cause: CaptureCause::NoSignal,
                }],
            },
        );
    }

    #[test]
    fn only_source_signal_less_is_fatal() {
        // The negative case: the ONLY real source is signal-less and no other
        // capture leg can play → the typed start failure is preserved.
        let outcomes = [CaptureLegOutcome::signal_less("hdmi")];
        assert_eq!(
            plan_capture_start(&outcomes),
            CaptureStartPlan::Fatal {
                unavailable: vec![CaptureCauseEntry {
                    device: "hdmi".to_string(),
                    cause: CaptureCause::NoSignal,
                }],
            },
        );
    }

    #[test]
    fn operator_start_with_no_playable_camera_stays_fatal() {
        let outcomes = [CaptureLegOutcome::signal_less("hdmi")];
        let expected = CaptureStartPlan::Fatal {
            unavailable: vec![CaptureCauseEntry {
                device: "hdmi".to_string(),
                cause: CaptureCause::NoSignal,
            }],
        };
        assert_eq!(
            plan_capture_start_with_origin(StartOrigin::Operator, &outcomes),
            expected
        );
        assert_eq!(plan_capture_start(&outcomes), expected);
    }

    #[test]
    fn internal_start_with_no_playable_camera_plans_standby() {
        let outcomes = [CaptureLegOutcome::unavailable(
            "hdmi",
            CaptureCause::DeviceBusy,
        )];
        assert_eq!(
            plan_capture_start_with_origin(StartOrigin::Internal, &outcomes),
            CaptureStartPlan::StandbyStart {
                unavailable: vec![CaptureCauseEntry {
                    device: "hdmi".to_string(),
                    cause: CaptureCause::DeviceBusy,
                }],
            }
        );
    }

    #[test]
    fn start_origin_only_changes_the_fatal_case() {
        for outcomes in [
            vec![],
            vec![CaptureLegOutcome::playable("usb")],
            vec![
                CaptureLegOutcome::signal_less("hdmi"),
                CaptureLegOutcome::playable("usb"),
            ],
        ] {
            assert_eq!(
                plan_capture_start_with_origin(StartOrigin::Internal, &outcomes),
                plan_capture_start(&outcomes)
            );
        }
    }

    #[test]
    fn every_leg_signal_less_is_fatal_not_degraded() {
        let outcomes = [
            CaptureLegOutcome::signal_less("hdmi"),
            CaptureLegOutcome::signal_less("usb0"),
        ];
        assert_eq!(
            plan_capture_start(&outcomes),
            CaptureStartPlan::Fatal {
                unavailable: vec![
                    CaptureCauseEntry {
                        device: "hdmi".to_string(),
                        cause: CaptureCause::NoSignal,
                    },
                    CaptureCauseEntry {
                        device: "usb0".to_string(),
                        cause: CaptureCause::NoSignal,
                    },
                ],
            },
        );
    }

    #[test]
    fn every_unavailable_variant_keeps_its_cause() {
        let outcomes = [
            CaptureLegOutcome::unavailable("hdmi", CaptureCause::NegotiationFailed),
            CaptureLegOutcome::unavailable("usb0", CaptureCause::DeviceBusy),
        ];
        assert_eq!(
            plan_capture_start(&outcomes),
            CaptureStartPlan::Fatal {
                unavailable: vec![
                    CaptureCauseEntry {
                        device: "hdmi".to_string(),
                        cause: CaptureCause::NegotiationFailed,
                    },
                    CaptureCauseEntry {
                        device: "usb0".to_string(),
                        cause: CaptureCause::DeviceBusy,
                    },
                ],
            },
        );
    }

    #[test]
    fn reconcile_flags_vanished_legs_for_teardown() {
        let actions = reconcile_capture_legs(
            &["usb0".to_string(), "hdmi".to_string()],
            &["usb0".to_string(), "cam2".to_string()],
        );
        assert_eq!(actions.teardown, vec!["hdmi".to_string()]);
    }

    #[test]
    fn reconcile_reports_no_teardown_when_every_live_leg_is_present() {
        let actions = reconcile_capture_legs(&["usb0".to_string()], &["usb0".to_string()]);
        assert!(actions.teardown.is_empty());
    }

    #[test]
    fn intent_matches_by_stable_id_across_a_renumber() {
        let intent = ActiveIntent {
            id: "/dev/video1".to_string(),
            stable_id: Some("usb:19f7:0080".to_string()),
        };
        assert!(intent.matches("/dev/video2", Some("usb:19f7:0080")));
        assert!(intent.matches("/dev/video1", None));
        assert!(!intent.matches("/dev/video3", Some("usb:aaaa:bbbb")));
    }

    #[test]
    fn operator_active_takes_the_explicit_request_even_when_degraded() {
        let devices = vec![
            ("usb0".to_string(), Some("usb:1:1".to_string())),
            ("hdmi".to_string(), Some("card:hdmi".to_string())),
        ];
        let intent = resolve_operator_active(Some("hdmi"), &devices, &["hdmi".to_string()]);
        assert_eq!(
            intent,
            Some(ActiveIntent {
                id: "hdmi".to_string(),
                stable_id: Some("card:hdmi".to_string()),
            }),
        );
    }

    #[test]
    fn operator_active_auto_picks_first_playable_capture() {
        let devices = vec![
            ("hdmi".to_string(), Some("card:hdmi".to_string())),
            ("usb0".to_string(), Some("usb:1:1".to_string())),
        ];
        let intent = resolve_operator_active(None, &devices, &["hdmi".to_string()]);
        assert_eq!(intent.map(|i| i.id), Some("usb0".to_string()));
    }

    #[test]
    fn operator_active_is_none_for_a_non_capture_request() {
        let devices = vec![("usb0".to_string(), None)];
        assert_eq!(resolve_operator_active(Some("test-a"), &devices, &[]), None);
    }

    #[test]
    fn renumbered_return_matches_by_stable_id_only() {
        let present = vec![("/dev/video2".to_string(), Some("usb:19f7:0080".to_string()))];
        let matches = match_renumbered_returns(
            &["/dev/video1".to_string()],
            &present,
            |id| (id == "/dev/video1").then(|| "usb:19f7:0080".to_string()),
            |_| true,
        );
        assert_eq!(
            matches,
            vec![RenumberedReturn {
                degraded_id: "/dev/video1".to_string(),
                present_id: "/dev/video2".to_string(),
            }],
        );
    }

    #[test]
    fn renumbered_return_ignores_a_different_device() {
        let present = vec![("/dev/video2".to_string(), Some("usb:aaaa:bbbb".to_string()))];
        let matches = match_renumbered_returns(
            &["/dev/video1".to_string()],
            &present,
            |_| Some("usb:19f7:0080".to_string()),
            |_| true,
        );
        assert!(matches.is_empty(), "a mismatched stable id is not a return");
    }
}
