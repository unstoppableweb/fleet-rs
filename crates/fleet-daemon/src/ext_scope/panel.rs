use std::collections::{HashMap, HashSet};

use fleet_core::plugins::PanelTab;
use fleet_protocol::request::ExtensionAction;
use fleet_protocol::response::{ExtensionOutcome as Outcome, PanelElement, PanelNode};

use super::{
    Admission, Arc, Audit, ExtensionOperation, Kernel, REFUSED, ReleaseGate, RequestCtx, Scope,
    Target, WorkerError, json, run, state::CHECKLIST,
};

fn text(value: &mut String, total: &mut usize) -> Option<()> {
    *total += value.len();
    (value.len() <= 4096 && *total <= 256 * 1024).then_some(())?;
    value.retain(|ch| !ch.is_control() && !fleet_core::source::is_hidden_format(ch));
    Some(())
}

pub(super) fn validate(tabs: &mut [PanelTab], nodes: &mut [PanelNode]) -> Option<()> {
    // The app draws 1000 nodes in 6.5 ms and has 8 ms for a frame.
    if nodes.len() > 1000 {
        return None;
    }
    let mut depths = HashMap::<u32, usize>::new();
    let mut handles = HashSet::new();
    let mut total = 0;
    for tab in tabs {
        text(&mut tab.title, &mut total)?;
    }
    for node in nodes {
        let before = total;
        let depth = match node.parent {
            None => 1,
            Some(parent) => depths.get(&parent)? + 1,
        };
        if depth > 24 || depths.insert(node.id, depth).is_some() {
            return None;
        }
        if let Some(key) = &mut node.key {
            text(key, &mut total)?;
        }
        match &mut node.element {
            PanelElement::Button { label, handle } if handles.insert(*handle) => {
                text(label, &mut total)?;
            }
            PanelElement::Button { .. } => return None,
            PanelElement::Text(value) => text(value, &mut total)?,
            _ => {}
        }
        if total - before > 4096 {
            return None;
        }
    }
    Some(())
}

pub(super) fn read_failure(error: &WorkerError) -> Outcome {
    match error {
        WorkerError::Denied { .. } => REFUSED,
        WorkerError::Busy | WorkerError::ReplyBusy => Outcome::Busy,
        WorkerError::StateUnreadable => Outcome::StateUnreadable,
        WorkerError::EarlierWorker | WorkerError::Start => run::failure(error),
        WorkerError::Refused(reply) if reply["error"] == "engine" => Outcome::StartFailed,
        WorkerError::Ended { .. } | WorkerError::StateNotSaved => Outcome::Unavailable,
        _ => Outcome::InvalidPanel,
    }
}

impl Kernel {
    pub(super) async fn run_panel(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        target: Target,
        action: ExtensionAction,
        audit: &mut Audit,
    ) -> Result<Outcome, Outcome> {
        let (requested, handle, version) = match action {
            ExtensionAction::Panel { tab, .. } => (tab, None, None),
            ExtensionAction::Press {
                tab,
                handle,
                version,
                ..
            } => (Some(tab), Some(handle), Some(version)),
            _ => return Err(REFUSED),
        };
        let id = target.id;
        let plugins = &self.deps.plugins;
        let closed = self.sessions.tab_closed(id);
        if self.sessions.get(id).await.map_err(|_| REFUSED)?.hidden {
            return Err(REFUSED);
        }
        let changed = plugins.watch_panel(id).await;
        let entry = plugins.get(CHECKLIST).await.map_err(|_| REFUSED)?;
        let record = plugins.session_selection(id).await.map_err(|_| REFUSED)?;
        let record = record.ok_or(REFUSED)?;
        let approval = record.selection.active_extension(&entry).ok_or(REFUSED)?;
        let pinned = Self::pinned(approval);
        #[cfg(test)]
        let pinned = pinned || approval.digest == super::tests::PANEL_ROOT;
        if !pinned || !approval.allows(ExtensionOperation::Panel) {
            return Err(REFUSED);
        }
        let plugin = crate::plugins::plugin_ref(&entry).map_err(|_| REFUSED)?;
        let store = plugins.store().clone();
        let queue = self.queue();
        let mut charge = queue
            .reserve_for(CHECKLIST, id, true)
            .map_err(|_| Outcome::Busy)?;
        let grants = approval.grants.clone();
        let (component, mut tabs, charge) = tokio::task::spawn_blocking(move || {
            let (component, tabs) = store.extension_panel(&plugin, CHECKLIST, &grants)?;
            charge.shrink(component.len());
            Some((component, tabs, charge))
        })
        .await
        .map_err(|_| Outcome::Unavailable)?
        .ok_or(REFUSED)?;
        let tab = tabs
            .iter()
            .find(|tab| requested.as_ref().is_none_or(|id| id == &tab.id))
            .ok_or(Outcome::InvalidPanel)?
            .id
            .clone();
        let scope = Arc::new(Scope {
            activation: 0,
            approval: approval.clone(),
            release: ReleaseGate {
                panel: Some([closed, changed]),
                ..ReleaseGate::default()
            },
        });
        audit.target = Some(target);
        audit.scope = Some(scope.clone());
        let operation = match handle {
            Some(handle) => json!({"op":"on-event", "tab":tab, "handle":handle}),
            None => json!({"op":"render", "tab":tab}),
        };
        let call = Admission {
            target,
            scope,
            component,
            operation,
            version,
            charge,
        };
        let pool = self
            .extension_workers()
            .await
            .map_err(|error| run::failure(&error))?;
        let mut reply = pool
            .invoke(self, ctx, call)
            .await
            .map_err(|error| match error {
                _ if handle.is_some() => run::failure(&error),
                _ => read_failure(&error),
            })?;
        if handle.is_some() {
            if reply["changed"] == true {
                return Ok(Outcome::PanelChanged);
            }
            return (reply["output"] == "event")
                .then_some(Outcome::Pressed)
                .ok_or(Outcome::StateNotSaved);
        }
        let mut nodes: Vec<PanelNode> = serde_json::from_value(reply["output"]["panel"].take())
            .map_err(|_| Outcome::InvalidPanel)?;
        validate(&mut tabs, &mut nodes).ok_or(Outcome::InvalidPanel)?;
        let version = format!(
            "{}:{}",
            approval.digest,
            reply["version"].as_str().ok_or(Outcome::InvalidPanel)?
        );
        Ok(Outcome::Panel {
            tabs,
            tab,
            nodes,
            version,
        })
    }
}
