//! The chosen camera can be on another node than the settings name: plugged in again
//! elsewhere, or swapped with a second one. The stream follows it there
//! (`capture_rebind`). A change and its rollback look the input up by its ID, so the
//! settings follow it here, before the change is put together.

use crate::engine::{Engine, Inner, Leg, Session};

impl Session {
    /// The node the chosen camera is on, or was on last. `None` when no camera was
    /// chosen, or nothing tells it apart.
    fn chosen_node(&self) -> Option<&str> {
        let ctx = self.rebind.as_ref()?;
        let chosen = ctx.operator_active.as_ref()?;
        chosen.stable_id.as_ref()?;
        let is_it = |leg: &&Leg| ctx.identities.get(&leg.id) == Some(&chosen.stable_id);
        let own = self.legs.iter().find(|leg| leg.id == chosen.id);
        if own.is_none_or(|leg| is_it(&leg)) {
            return Some(&chosen.id);
        }
        // Another camera has its node: it goes on elsewhere, the one on air first.
        let mut elsewhere = self.legs.iter().filter(is_it);
        let on_air = elsewhere.clone().find(|leg| leg.id == self.active);
        let leg = on_air.or_else(|| elsewhere.next());
        Some(leg.map_or(&chosen.id, |leg| &leg.id))
    }
}

impl Engine {
    /// A suspended stream keeps the old ID: the camera it waits for is filed under it.
    pub(in crate::engine) fn follow_moved_camera(&self, inner: &mut Inner) {
        if inner.intent.suspension.is_some() {
            return;
        }
        let Some(running) = inner.current_params.as_ref() else {
            return;
        };
        let Some(picked) = inner.intent.merge_base(running).input_id else {
            return;
        };
        let node = inner.session.as_ref().and_then(Session::chosen_node);
        let Some(node) = node.filter(|node| *node != picked).map(str::to_owned) else {
            return;
        };
        for params in [&mut inner.current_params, &mut inner.intent.intended]
            .into_iter()
            .flatten()
        {
            if params.input_id.as_deref() == Some(picked.as_str()) {
                params.input_id = Some(node.clone());
            }
        }
        self.known_good.lock().follow_input(&picked, &node);
    }
}
