//! Start-time active-input policy (Todo 16): which leg a start makes active once
//! the degrade decision has dropped the signal-less ones, and whether that choice
//! has to be reported as a degraded SELECTION.
//!
//! Pure — no GStreamer. The readiness that produced `degraded` comes from the
//! probe seam in `engine::capture`; the ordered legs come from the caller. The
//! rule this module exists for: an operator who explicitly picked a source and
//! got no signal is never quietly moved onto a different camera. A change to a live
//! stream moves nobody either: the camera that was on air stays there until the picked
//! one plays (`Engine::initial_leg`).

use crate::engine::Leg;

/// Whether a start may substitute another playable capture leg when the
/// operator's OWN selection degrades at start.
///
/// [`Self::Deny`] is the default because the alternative is the dishonesty this
/// policy exists to remove: the operator picks one camera, it has no signal, and
/// the stream quietly goes out on a different one. [`Self::Permit`] restores the
/// substitution and is only ever reached from an explicit operator-configured
/// fallback — never inferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum SelectedRepointPolicy {
    #[default]
    Deny,
    /// No wire field selects this yet — `StartParams` carries no capture-fallback
    /// config — so only the policy table constructs it. It exists so the permitted
    /// branch is specified and tested BEFORE a config is added to reach it.
    #[cfg_attr(not(test), allow(dead_code))]
    Permit,
}

/// The start-time active-leg decision. `degraded_selected` is `Some` exactly when
/// the operator's own selection is the leg that degraded AND the policy denied
/// substituting another camera — the state the caller surfaces as
/// degraded-selected instead of a silent switch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InitialActive {
    pub active: Option<String>,
    pub degraded_selected: Option<String>,
}

/// Resolve the start's active leg from the spliced `legs`, under the default
/// deny-the-silent-repoint policy.
pub(crate) fn plan_initial_active(
    legs: &[Leg],
    requested: Option<&str>,
    degraded: &[String],
) -> InitialActive {
    let available: Vec<String> = legs.iter().map(|l| l.id.clone()).collect();
    let captures: Vec<String> = legs
        .iter()
        .filter(|l| l.is_capture)
        .map(|l| l.id.clone())
        .collect();
    resolve_initial_active(
        requested,
        degraded,
        &available,
        &captures,
        SelectedRepointPolicy::default(),
    )
}

/// Resolve the initial active input after a degrade dropped `degraded` legs.
///
/// - a selection that is still available wins (unchanged);
/// - a selection that DEGRADED holds the neutral placeholder — the first spliced
///   non-capture leg — and reports `degraded_selected`, so the stream is honestly
///   degraded rather than silently pointed at a camera nobody chose. A `Permit`
///   policy restores the old substitution;
/// - no selection (auto mode) still takes the first available leg: auto mode
///   never promised a specific camera, so failing over is not a broken promise.
///
/// `available` is the ordered id list actually spliced (playable captures then the
/// test legs) and `capture_ids` names which of those are real capture legs.
pub(crate) fn resolve_initial_active(
    requested: Option<&str>,
    degraded: &[String],
    available: &[String],
    capture_ids: &[String],
    policy: SelectedRepointPolicy,
) -> InitialActive {
    let first_available = || available.first().cloned();
    let plain = |active: Option<String>| InitialActive {
        active,
        degraded_selected: None,
    };
    match requested {
        Some(id) if degraded.iter().any(|d| d == id) => match policy {
            SelectedRepointPolicy::Permit => plain(first_available()),
            SelectedRepointPolicy::Deny => InitialActive {
                active: placeholder_leg(available, capture_ids).or_else(first_available),
                degraded_selected: Some(id.to_string()),
            },
        },
        Some(id) => plain(Some(id.to_string())),
        None => plain(first_available()),
    }
}

/// The first spliced leg that is not a capture leg: the always-present test
/// pattern the honest degraded-selected start holds instead of another camera.
fn placeholder_leg(available: &[String], capture_ids: &[String]) -> Option<String> {
    available
        .iter()
        .find(|id| !capture_ids.iter().any(|c| c == *id))
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The spliced legs of the canonical degrade: one playable camera plus the
    /// two always-present test-pattern legs, with the selected camera degraded.
    fn degraded_selection_legs() -> (Vec<String>, Vec<String>) {
        let available = vec!["usb0".to_string(), "a".to_string(), "b".to_string()];
        let captures = vec!["usb0".to_string()];
        (available, captures)
    }

    #[test]
    fn requested_active_kept_when_still_available() {
        let (available, captures) = degraded_selection_legs();
        assert_eq!(
            resolve_initial_active(
                Some("usb0"),
                &["hdmi".to_string()],
                &available,
                &captures,
                SelectedRepointPolicy::Deny,
            ),
            InitialActive {
                active: Some("usb0".to_string()),
                degraded_selected: None,
            },
        );
    }

    /// POLICY TABLE row 1 — selected-degraded (the behavior this todo changes).
    /// Requesting the signal-less HDMI previously re-pointed the stream onto the
    /// first playable leg, i.e. silently streamed a camera the operator never
    /// chose. It now holds the placeholder and reports the degraded selection.
    #[test]
    fn degraded_selection_holds_the_placeholder_and_reports_itself() {
        let (available, captures) = degraded_selection_legs();
        assert_eq!(
            resolve_initial_active(
                Some("hdmi"),
                &["hdmi".to_string()],
                &available,
                &captures,
                SelectedRepointPolicy::Deny,
            ),
            InitialActive {
                active: Some("a".to_string()),
                degraded_selected: Some("hdmi".to_string()),
            },
        );
    }

    /// POLICY TABLE row 2 — auto mode (unchanged): with no selection there is no
    /// promise to keep, so the start still takes the first available leg.
    #[test]
    fn auto_mode_still_takes_the_first_available_leg() {
        let (available, captures) = degraded_selection_legs();
        assert_eq!(
            resolve_initial_active(
                None,
                &["hdmi".to_string()],
                &available,
                &captures,
                SelectedRepointPolicy::Deny,
            ),
            InitialActive {
                active: Some("usb0".to_string()),
                degraded_selected: None,
            },
        );
    }

    /// POLICY TABLE row 3 — explicit permit: an operator who configured a
    /// fallback gets the substitution back, and it is not a silent switch
    /// because they asked for it.
    #[test]
    fn an_explicit_permit_restores_the_repoint() {
        let (available, captures) = degraded_selection_legs();
        assert_eq!(
            resolve_initial_active(
                Some("hdmi"),
                &["hdmi".to_string()],
                &available,
                &captures,
                SelectedRepointPolicy::Permit,
            ),
            InitialActive {
                active: Some("usb0".to_string()),
                degraded_selected: None,
            },
        );
    }

    /// The degrade never strands the pipeline: with every camera degraded but the
    /// test legs spliced, the selected-degraded start still yields a live leg.
    #[test]
    fn degraded_selection_never_yields_a_dead_pipeline() {
        let available = vec!["a".to_string(), "b".to_string()];
        let plan = resolve_initial_active(
            Some("hdmi"),
            &["hdmi".to_string()],
            &available,
            &[],
            SelectedRepointPolicy::Deny,
        );
        assert_eq!(plan.active, Some("a".to_string()));
        assert_eq!(plan.degraded_selected, Some("hdmi".to_string()));
    }
}
