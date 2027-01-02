use std::fmt::Write as _;

use compact_str::CompactString;
use fleet_core::model::{HarnessKind, HarnessRef};
use fleet_core::{Change, EndpointId, SessionId};
use fleet_protocol::HandoffChange;
use gpui::SharedString;

use super::harness_name;
use crate::bridge::Action;
use crate::model::{HarnessCatalog, SessionRow, StateKind, family_label};
use crate::ui::DropdownOption;

pub(super) struct HandoffView {
    pub(super) current: DropdownOption,
    pub(super) options: Vec<DropdownOption>,
    pub(super) warning: Option<SharedString>,
    pub(super) tooltip: Option<SharedString>,
}

pub(super) fn harness_value(harness: &HarnessRef) -> String {
    format!(
        "{}:{}",
        family_label(harness.kind),
        harness.agent.as_deref().unwrap_or_default()
    )
}

impl HandoffView {
    pub(super) fn of(session: &SessionRow, catalog: &HarnessCatalog, dev: bool) -> Self {
        let current = DropdownOption::new(
            harness_value(&session.harness),
            harness_name(&session.harness, catalog.entry(&session.harness)),
        )
        .harness(session.harness.clone());
        let mut options: Vec<_> = catalog
            .choices(dev)
            .map(|entry| {
                DropdownOption::new(harness_value(&entry.harness), entry.label.clone())
                    .harness(entry.harness.clone())
            })
            .collect();
        // The scripted harness shows only with the dev option, but a session
        // already on it keeps it while a handoff is pending: picking it is how
        // the person cancels, as the warning says.
        if (dev || session.harness.kind != HarnessKind::Fake || session.pending_handoff().is_some())
            && !options.iter().any(|choice| choice.value == current.value)
        {
            options.push(current.clone());
        }
        let count = session.background.len();
        let tooltip = session.pending_handoff().map(|pending| {
            let endpoint = target_endpoint(session, catalog, &pending.harness);
            let entry = catalog.entry_for_session(&pending.harness, endpoint);
            let target = harness_name(&pending.harness, entry);
            let model = pending
                .model
                .as_deref()
                .or_else(|| entry.and_then(|entry| entry.default_model().map(|m| m.id.as_str())))
                .unwrap_or("default model");
            // A prediction from the cached catalog: the daemon decides the
            // route at the open, so the tooltip promises only what it may do.
            let context = if returns(session, catalog) {
                "continues its earlier conversation if its route still serves it; otherwise it starts a new conversation with selected recent history"
            } else if has_earlier(session, &pending.harness) {
                "starts a new conversation with selected recent history, unless its earlier route still serves it (then it continues that conversation)"
            } else {
                "starts a new conversation and gets selected recent history"
            };
            let name = &current.label;
            let mut body = format!(
                "With the next message from you or an agent, fleet hands this session to {target} ({model}); a steer into a running turn stays on {name}, and so does a conditional message while something stands in its way. {target} {context}. Pick {name} again to cancel."
            );
            if count != 0 {
                let work = crate::format::background_summary(&session.background);
                if pending.force {
                    // Only the work the person accepted; work started since
                    // needs a new yes before the daemon takes the turn.
                    let (covered, new): (Vec<_>, Vec<_>) = session
                        .background
                        .iter()
                        .cloned()
                        .partition(|t| pending.covers_task(t));
                    if !covered.is_empty() {
                        body.push_str("\n\nThis stops the background work you accepted: ");
                        body.push_str(&crate::format::background_summary(&covered));
                        body.push('.');
                    }
                    if !new.is_empty() {
                        let _ = write!(
                            body,
                            "\n\nWork started since ({}) is not covered: fleet refuses your next message until you pick {target} again and accept stopping it.",
                            crate::format::background_summary(&new)
                        );
                    }
                } else {
                    // Queued without the stop accepted: the daemon refuses.
                    let _ = write!(
                        body,
                        "\n\nWhile background work runs ({work}), fleet refuses your next message. Pick {target} again and accept stopping the work to go on."
                    );
                }
            }
            body.into()
        });
        Self {
            current,
            options,
            warning: (count != 0)
                .then(|| format!("Changing the harness stops {count} background tasks.").into()),
            tooltip,
        }
    }
}

/// Whether the pending handoff resumes the target's earlier conversation:
/// the daemon's rule, an earlier conversation with a native id on the
/// endpoint the target will use.
pub(super) fn returns(session: &SessionRow, catalog: &HarnessCatalog) -> bool {
    session.handoff.as_deref().is_some_and(|handoff| {
        handoff.pending.as_ref().is_some_and(|pending| {
            let endpoint = target_endpoint(session, catalog, &pending.harness);
            handoff
                .earlier_for(&pending.harness)
                .is_some_and(|e| e.native.id.is_some() && e.endpoint == endpoint)
        })
    })
}

/// Whether the target has an earlier conversation the daemon could resume
/// (a native id), whatever route the cached catalog predicts.
fn has_earlier(session: &SessionRow, harness: &HarnessRef) -> bool {
    session
        .handoff
        .as_deref()
        .and_then(|h| h.earlier_for(harness))
        .is_some_and(|e| e.native.id.is_some())
}

/// The endpoint the daemon gives the target: none for a native sign-in;
/// the session's own endpoint when it serves the target; else the target's
/// default route.
pub(super) fn target_endpoint(
    session: &SessionRow,
    catalog: &HarnessCatalog,
    harness: &HarnessRef,
) -> Option<EndpointId> {
    if session.native_sign_in {
        return None;
    }
    match session.endpoint {
        Some(endpoint) if catalog.serves(harness, endpoint) => Some(endpoint),
        _ => catalog.default_endpoint(harness),
    }
}

pub(super) fn handoff_state_off(session: &SessionRow) -> Option<&'static str> {
    if session.hidden {
        return Some("This session is closed");
    }
    match session.kind() {
        StateKind::Starting => Some("This session is starting"),
        StateKind::Failed => Some("This session has failed"),
        _ => None,
    }
}

/// Why the harness and pending-model chips wait: a handoff edit or a
/// message for this session is on its way, and an edit now could land in
/// another order (a send redirected, a cancelled handoff brought back).
pub(super) fn edit_busy(
    state: &crate::state::AppState,
    session: SessionId,
) -> Option<&'static str> {
    if state.handoffs_settling.contains(&session) {
        Some("Wait until the harness change is saved")
    } else if state.messages_in_flight.contains(&session) {
        Some("Wait until the message is sent")
    } else {
        None
    }
}

pub(super) fn handoff_off(
    session: &SessionRow,
    catalog: &HarnessCatalog,
    busy: Option<&'static str>,
) -> Option<SharedString> {
    if let Some(busy) = busy {
        Some(busy.into())
    } else if !catalog.is_loaded() {
        Some("Waiting for fleetd".into())
    } else if !catalog.can_handoff() {
        Some("This fleetd cannot change a session's harness; update it".into())
    } else {
        handoff_state_off(session).map(Into::into)
    }
}

/// The action for picking `harness`. `force` (stop the background work)
/// is true only when the person accepted the background-work warning;
/// without it the daemon refuses a handoff over background work.
pub(crate) fn harness_pick(
    session: &SessionRow,
    harness: &HarnessRef,
    force: bool,
) -> Option<Action> {
    let pending = session.pending_handoff();
    let handoff = if *harness == session.harness {
        pending?;
        HandoffChange::Cancel
    } else {
        HandoffChange::Queue {
            harness: harness.clone(),
            force,
            // A pick without the warning; the accepted warning sends what
            // it showed (`ConfirmHandoff`).
            covers: None,
        }
    };
    // A pick of the pending target again (to accept the stop) keeps the
    // model and effort chosen for it.
    let (model, effort) = match pending.filter(|p| p.harness == *harness) {
        Some(p) => (
            Change::of(p.model.clone()),
            Change::of(p.reasoning_effort.clone()),
        ),
        None => (Change::Keep, Change::Keep),
    };
    Some(Action::QueueHandoff {
        session: session.id,
        handoff,
        model,
        effort,
    })
}

/// The action for an effort pick while a handoff is pending: it edits the
/// new harness's effort (with the pending model), never the current
/// session's. A forced handoff's list is never resent: `covers: None` asks
/// the daemon to keep the list of the pending force it finds, which it
/// binds to that record in its serialized edit (a cancel or retarget in
/// between refuses the edit).
pub(super) fn pending_effort_pick(session: &SessionRow, picked: Option<&str>) -> Option<Action> {
    let pending = session.pending_handoff()?;
    Some(Action::QueueHandoff {
        session: session.id,
        handoff: HandoffChange::Queue {
            harness: pending.harness.clone(),
            force: pending.force,
            covers: None,
        },
        model: Change::of(pending.model.clone()),
        effort: Change::of(picked.map(CompactString::from)),
    })
}

pub(super) fn pending_model_pick(
    session: &SessionRow,
    catalog: &HarnessCatalog,
    picked: Option<&str>,
) -> Option<Action> {
    let pending = session.pending_handoff()?;
    let endpoint = target_endpoint(session, catalog, &pending.harness);
    // The ordinary picker's rule: an effort the new model does not take
    // resets to its default in the same step.
    let change = super::model_change(
        catalog.entry_for_session(&pending.harness, endpoint),
        pending.reasoning_effort.as_deref(),
        picked,
    );
    let effort = match change.effort {
        Change::Keep => Change::of(pending.reasoning_effort.clone()),
        other => other,
    };
    Some(Action::QueueHandoff {
        session: session.id,
        handoff: HandoffChange::Queue {
            harness: pending.harness.clone(),
            force: pending.force,
            // The daemon keeps the pending force's list, bound to that
            // record (see `pending_effort_pick`); the list is never resent.
            covers: None,
        },
        model: Change::of(picked.map(CompactString::from)),
        effort,
    })
}
