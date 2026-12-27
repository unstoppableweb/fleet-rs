//! A session's model, reasoning effort and permission mode: chosen when it is
//! created, changed later with `update_session_settings`, and handed to the
//! harness — a model or effort at the next turn boundary, a permission mode
//! at once when the harness can switch in place (see "Permission mode").
//!
//! # Model
//!
//! The session row holds what the user **wants** (`model`,
//! `reasoning_effort`); a live session remembers what its harness **runs**
//! ([`Applied`]). A change is written to the row at once and announced with
//! `SessionUpserted`; it never touches a running turn. Right before the next
//! turn starts the actor compares the two ([`plan`]):
//!
//! * a harness that can switch in place is told ([`HarnessSession::set_model`],
//!   [`HarnessSession::set_reasoning_effort`]) and the turn goes ahead;
//! * one that cannot answers `Unsupported`, and the actor asks for a restart
//!   (`Reopen`): the session is parked and resumed with the new values in its
//!   [`SessionSpec`](fleet_harness::SessionSpec), the same restart + resume
//!   path a plugin change takes;
//! * resetting a model to the harness default always takes the restart
//!   (no harness can express "forget my override" mid-session), and so does
//!   anything else the harness reports as `Unsupported`. When the session
//!   cannot restart (background work, delegates, not resumable, not parkable)
//!   a notice names that reason, once per wanted value, and the change is
//!   **not** marked applied: the next turn asks again.
//!
//! A model switched in place goes through the endpoint profile's `model_map`
//! (as of the open) the way the opening model does. A restart that resets a
//! setting on a harness whose resume may keep the old value
//! ([`HarnessDriver::resume_keeps_settings`]) selects the catalog default
//! explicitly at the resume ([`Resets`], [`explicit_defaults`]); the row keeps
//! holding none.
//!
//! An effort the harness's fixed list or the chosen model's own list does not
//! contain is refused up front ([`check_effort`]), never stored.
//!
//! A session that is parked or stopped needs nothing: it is opened from the
//! row.
//!
//! # Permission mode
//!
//! Same model (the row wants, [`Applied::mode`] runs), with two differences:
//!
//! * a live session is told **at once** ([`HarnessSession::set_permission_mode`]
//!   from the actor's edit), even mid-turn, so tightening a runaway turn
//!   does not wait for it to end. Codex captures its policy per turn, so
//!   there it takes effect at the next turn anyway;
//! * a harness that answers `Unsupported` — full access on a session that was
//!   not launched in it (Claude's `--allow-dangerously-skip-permissions` is
//!   only passed at launch), or an ACP agent without modes — takes the
//!   restart path at the next turn boundary like a model reset: parked, then
//!   resumed from the row in the new mode. A session may be in full access
//!   only when its row says so at open, and only a client request writes
//!   that; a harness that escalates on its own is still stopped.
//!
//! A mode the harness does not list in `capabilities.permission_modes`, or one
//! above a delegated session's parent ([`PermissionMode::within`]), is
//! refused up front.
//!
//! [`HarnessSession::set_permission_mode`]: fleet_harness::HarnessSession::set_permission_mode

use std::collections::HashMap;
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::capabilities::ModelInfo;
use fleet_core::model::{HarnessRef, PermissionMode, Session};
use fleet_core::{Change, EndpointId, SessionId};
use fleet_harness::HarnessDriver;
use parking_lot::Mutex;
use tokio::time::Instant;

use super::env::Env;
use super::tabs::{RowPatch, ValidatedSettings};
use crate::config::AgentBuild;
use crate::error::{ServiceError, ServiceResult};

/// Longest accepted reasoning effort or model id, in bytes.
const MAX_SETTING_LEN: usize = 128;

/// What a live session's harness runs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Applied {
    pub(super) model: Option<CompactString>,
    pub(super) effort: Option<CompactString>,
    pub(super) mode: PermissionMode,
    pub(super) speed: fleet_core::SessionSpeed,
}

impl Applied {
    /// What the row asks for.
    pub(super) fn wanted(row: &Session) -> Self {
        Self {
            model: row.model.clone(),
            effort: row.reasoning_effort.clone(),
            mode: row.permission_mode,
            speed: row.speed,
        }
    }
}

/// The bounds of a session's effective autonomy while a mode change may be
/// pending. An authorization that would let a session act through another
/// (a peer message, a delegate's ceiling) uses `floor` for the one granting
/// authority and `ceiling` for the one receiving it, so a pending change
/// never widens what either may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Autonomy {
    /// The least autonomy the agent is guaranteed to have.
    pub floor: PermissionMode,
    /// The most autonomy the agent may be running with.
    pub ceiling: PermissionMode,
}

impl Autonomy {
    /// A session without a live harness runs (when opened) what its row says.
    #[must_use]
    pub const fn settled(mode: PermissionMode) -> Self {
        Self {
            floor: mode,
            ceiling: mode,
        }
    }

    /// From the row's mode, the mode the harness was last told, and the one
    /// the running turn started in (if a turn runs).
    #[must_use]
    pub fn of(row: PermissionMode, applied: PermissionMode, turn: Option<PermissionMode>) -> Self {
        let lower = |a: PermissionMode, b: PermissionMode| if a.within(b) { a } else { b };
        let higher = |a: PermissionMode, b: PermissionMode| if a.within(b) { b } else { a };
        Self {
            floor: lower(row, applied),
            ceiling: higher(higher(row, applied), turn.unwrap_or(applied)),
        }
    }
}

/// What an edit sends the harness at once while it reports a model fault:
/// the person's effort and model choice, even values equal to the row (only
/// the person's choice can end the fault), as `(effort, model)`. An agent may
/// not set or reset them then, so its edit is refused.
pub(super) fn fault_edit(
    by_person: bool,
    model: &Change<CompactString>,
    effort: &Change<CompactString>,
) -> Result<(Option<CompactString>, Option<CompactString>), &'static str> {
    // A reset is an edit too; only a set value is sent at once.
    if !(by_person || model.is_keep() && effort.is_keep()) {
        return Err(
            "the agent does not run the model this session names; only the person can choose \
             its model or effort until then",
        );
    }
    let set = |c: &Change<CompactString>| c.value().cloned();
    Ok((set(effort), set(model)))
}

/// Which settings a restart is meant to reset to the harness default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Resets {
    pub(super) model: bool,
    pub(super) effort: bool,
}

impl Resets {
    /// What going from `applied` to `wanted` resets: a setting that is
    /// unset now but was set.
    pub(super) fn between(wanted: &Applied, applied: &Applied) -> Self {
        Self {
            model: wanted.model.is_none() && applied.model.is_some(),
            effort: wanted.effort.is_none() && applied.effort.is_some(),
        }
    }

    pub(super) const fn is_empty(self) -> bool {
        !self.model && !self.effort
    }
}

/// Restarts under way that reset a setting, by session: written by the actor
/// that asks for the restart, read by the resume that follows it. An entry
/// lives from the restart request to that resume (one small value per
/// session that reset a setting on a harness whose resume keeps the old one).
#[derive(Debug, Default)]
pub(super) struct ResetHints(Mutex<HashMap<SessionId, Resets>>);

impl ResetHints {
    pub(super) fn note(&self, id: SessionId, resets: Resets) {
        let mut hints = self.0.lock();
        let entry = hints.entry(id).or_default();
        entry.model |= resets.model;
        entry.effort |= resets.effort;
    }

    pub(super) fn take(&self, id: SessionId) -> Resets {
        self.0.lock().remove(&id).unwrap_or_default()
    }
}

/// Values a resume selects explicitly, over a row that holds none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Explicit {
    pub(super) model: Option<CompactString>,
    pub(super) effort: Option<CompactString>,
}

/// The catalog defaults to select when a restart resets `resets` on a row
/// that now holds nothing there. A default the catalog does not name stays
/// unset: the harness is then left to choose, as before.
pub(super) fn explicit_defaults(models: &[ModelInfo], row: &Session, resets: Resets) -> Explicit {
    let default = models.iter().find(|m| m.is_default);
    let model = if resets.model && row.model.is_none() {
        default.map(|m| m.id.clone())
    } else {
        None
    };
    let effort = if resets.effort && row.reasoning_effort.is_none() {
        // The default effort of the model the session will run.
        let running = row.model.as_ref().or(model.as_ref());
        running
            .and_then(|id| models.iter().find(|m| m.id == *id))
            .or(default)
            .and_then(|m| m.default_effort.clone())
    } else {
        None
    };
    Explicit { model, effort }
}

impl Env {
    /// What the resume of `session` selects explicitly: nothing, unless a
    /// restart just reset a setting on a harness that would otherwise keep
    /// the old value.
    pub(super) async fn explicit_on_resume(
        &self,
        driver: &dyn HarnessDriver,
        session: &Session,
    ) -> Explicit {
        let resets = self.resets.take(session.id);
        if resets.is_empty() {
            return Explicit::default();
        }
        let agent = session.harness.agent.as_deref();
        let models = driver.models_for_route(agent, session.endpoint).await;
        let mut explicit = explicit_defaults(&models, session, resets);
        // A harness that confirms its model never gets the catalog default as
        // the wanted one: the spec stays model-free, and every prompt is
        // refused until the person names a model (PR #173).
        if driver.confirms_settings(agent) {
            explicit.model = None;
        }
        explicit
    }
}

/// What to do about the difference between what is wanted and what runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Plan {
    /// They are the same.
    Nothing,
    /// Tell the harness: a new model (`None` = leave it) and/or a new effort
    /// (`Keep` = leave it; `Reset` = the model's default). The permission
    /// mode is not planned here: the actor settles it first, on every path
    /// (`settle_mode`), so no restart or switch skips its checks.
    Switch {
        model: Option<CompactString>,
        effort: Change<CompactString>,
    },
    /// A model reset: only a restart can do it.
    Restart,
}

/// Compares the model and effort of `wanted` with `applied` (the mode is
/// settled separately, see [`Plan::Switch`]).
pub(super) fn plan(wanted: &Applied, applied: &Applied) -> Plan {
    let model = match (&wanted.model, &applied.model) {
        (a, b) if a == b => None,
        (Some(model), _) => Some(model.clone()),
        // Back to the harness default.
        (None, Some(_)) => return Plan::Restart,
        (None, None) => None,
    };
    let effort = if wanted.effort == applied.effort {
        Change::Keep
    } else {
        Change::of(wanted.effort.clone())
    };
    if model.is_none() && effort.is_keep() {
        Plan::Nothing
    } else {
        Plan::Switch { model, effort }
    }
}

/// Why `mode` cannot be given to `row`, if it cannot: the harness does not
/// offer it (`offered`; empty = it does not say), or it would rank above the
/// delegating parent's current mode (`parent`).
pub(super) fn mode_problem(
    offered: &[PermissionMode],
    parent: Option<PermissionMode>,
    mode: PermissionMode,
) -> Option<String> {
    if !offered.is_empty() && !offered.contains(&mode) {
        return Some(format!(
            "this agent does not offer permission mode {mode:?}; it offers {offered:?}"
        ));
    }
    match parent {
        Some(ceiling) if !mode.within(ceiling) => Some(format!(
            "permission mode {mode:?} is above the delegating session's ({ceiling:?}); a delegate never gets more autonomy than its parent"
        )),
        _ => None,
    }
}

/// Checks a model id or effort level a client sent.
pub(super) fn check_setting(what: &str, value: &str) -> ServiceResult<()> {
    if value.is_empty() || value.len() > MAX_SETTING_LEN || value.chars().any(char::is_control) {
        return Err(ServiceError::invalid(format!(
            "{what} must be 1-{MAX_SETTING_LEN} characters without control characters"
        )));
    }
    Ok(())
}

/// Trims a requested setting: blank means "the default".
pub(super) fn tidy(value: Change<CompactString>) -> Change<CompactString> {
    match value {
        Change::Set(s) => match s.trim() {
            "" => Change::Reset,
            trimmed => Change::Set(trimmed.into()),
        },
        other => other,
    }
}

/// Validates the shape of a reasoning effort for a new session.
pub(super) fn check_new_effort(effort: Option<&str>) -> ServiceResult<()> {
    effort.map_or(Ok(()), |e| check_setting("reasoning effort", e))
}

/// Why `effort` cannot be used with `model`, if it cannot.
///
/// Two lists can refuse it. The harness's fixed list (`fixed`, Claude's
/// `--effort` levels) applies whatever the model. Otherwise the model's own
/// `efforts` from the catalog apply, when `models` lists the model and says
/// what it accepts (`model` of `None` = the one marked `is_default`). A model
/// the catalog does not list is advisory, like every model id, and a listed
/// model without levels says nothing: both let the effort through.
fn effort_problem(
    fixed: &[&str],
    models: &[ModelInfo],
    model: Option<&str>,
    effort: &str,
) -> Option<String> {
    if !fixed.is_empty() {
        return (!fixed.contains(&effort)).then(|| {
            format!(
                "reasoning effort `{effort}` is not one of {}",
                fixed.join(", ")
            )
        });
    }
    let listed = match model {
        Some(id) => models.iter().find(|m| m.id == id),
        None => models.iter().find(|m| m.is_default),
    }?;
    (!listed.efforts.is_empty() && !listed.efforts.iter().any(|e| e == effort)).then(|| {
        let accepted: Vec<&str> = listed.efforts.iter().map(CompactString::as_str).collect();
        format!(
            "reasoning effort `{effort}` is not accepted by model `{}` (it accepts {})",
            listed.id,
            accepted.join(", ")
        )
    })
}

/// Rejects an effort the harness or the model would not take, instead of
/// storing a value that is dropped at launch or fails at the first switch.
///
/// # Errors
///
/// `InvalidRequest` naming the accepted levels.
pub(super) async fn check_effort(
    driver: &dyn HarnessDriver,
    harness: &HarnessRef,
    endpoint: Option<EndpointId>,
    model: Option<&str>,
    effort: &str,
) -> ServiceResult<()> {
    let agent = harness.agent.as_deref();
    let fixed = driver.effort_levels(agent);
    // The catalog is only consulted when no fixed list decides.
    let models = if fixed.is_empty() {
        driver.models_for_route(agent, endpoint).await
    } else {
        Vec::new()
    };
    match effort_problem(fixed, &models, model, effort) {
        Some(problem) => Err(ServiceError::invalid(problem)),
        None => Ok(()),
    }
}

/// Enforces capability and the selected account/model's affirmative tier metadata.
/// Native catalog facts cannot authorize a routed endpoint's account.
pub(super) async fn check_speed(
    driver: &dyn HarnessDriver,
    build: &AgentBuild,
    harness: &HarnessRef,
    model: Option<&str>,
    routed: bool,
    speed: fleet_core::SessionSpeed,
) -> ServiceResult<()> {
    if !driver.capabilities(harness.agent.as_deref()).speed {
        return Err(ServiceError::unsupported(
            "this harness does not support session speed (Claude is deferred)",
        ));
    }
    if speed == fleet_core::SessionSpeed::Ultrafast {
        // A resumed thread can keep a model other than the catalog default.
        let Some(model) = model.filter(|_| !routed) else {
            return Err(ServiceError::invalid(
                "ultrafast needs an explicit model choice on native authentication; choose a model, or choose normal or fast",
            ));
        };
        let models = driver.models_for_speed(harness.agent.as_deref()).await;
        build.check_open()?;
        let selected = models.iter().find(|m| m.id == model);
        if !selected.is_some_and(|m| m.speed_levels.contains(&speed)) {
            return Err(ServiceError::invalid(
                "ultrafast is not advertised for this account, model and endpoint; choose normal or fast",
            ));
        }
    }
    Ok(())
}

async fn check_by<T>(at: Option<Instant>, check: impl Future<Output = T>) -> ServiceResult<T> {
    let Some(at) = at else { return Ok(check.await) };
    tokio::time::timeout_at(at, check)
        .await
        .map_err(|_| ServiceError::conflict("settings restore timed out"))
}

impl Env {
    /// Whether `harness` can run `effort` with `model` (`None` = the harness
    /// default), by the rules `create_session` applies: a sane value, a
    /// harness that can set an effort at all, and a level its fixed list or
    /// the chosen model's own list contains. Nothing is stored or started.
    pub(super) async fn validate_effort(
        &self,
        harness: &HarnessRef,
        endpoint: Option<EndpointId>,
        model: Option<&str>,
        effort: &str,
    ) -> ServiceResult<()> {
        check_new_effort(Some(effort))?;
        let driver = self.driver_for(harness.kind)?;
        if !driver
            .capabilities_for_route(harness.agent.as_deref(), endpoint)
            .reasoning_effort
        {
            return Err(ServiceError::unsupported(format!(
                "the {:?} harness cannot set a reasoning effort",
                harness.kind
            )));
        }
        check_effort(&*driver, harness, endpoint, model, effort).await
    }

    /// `update_session_settings`.
    pub(super) async fn update_settings(
        self: &Arc<Self>,
        id: fleet_core::SessionId,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        permission_mode: Option<PermissionMode>,
        speed: Option<fleet_core::SessionSpeed>,
    ) -> ServiceResult<Session> {
        self.update_settings_guarded(
            id,
            model,
            reasoning_effort,
            permission_mode,
            speed,
            None,
            false,
        )
        .await
    }

    /// [`Env::update_settings`], with `guard` evaluated after every awaited
    /// validation (model and effort discovery) and immediately before the row
    /// is changed: a refusal changes nothing.
    #[expect(
        clippy::too_many_arguments,
        reason = "one request's settings, its guard, and the caller's class"
    )]
    pub(super) async fn update_settings_guarded(
        self: &Arc<Self>,
        id: fleet_core::SessionId,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        permission_mode: Option<PermissionMode>,
        speed: Option<fleet_core::SessionSpeed>,
        guard: Option<crate::reach::SendGuard>,
        by_person: bool,
    ) -> ServiceResult<Session> {
        self.update_settings_from(
            id,
            model,
            reasoning_effort,
            permission_mode,
            speed,
            guard,
            (by_person, crate::ctx::OpenOrigin::Internal),
            None,
            None,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "a settings edit carries its guard and verified origin"
    )]
    pub(super) async fn update_settings_from(
        self: &Arc<Self>,
        id: fleet_core::SessionId,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        permission_mode: Option<PermissionMode>,
        speed: Option<fleet_core::SessionSpeed>,
        guard: Option<crate::reach::SendGuard>,
        (by_person, origin): (bool, crate::ctx::OpenOrigin),
        expected_pair: Option<super::SettingsCapture>,
        deadline: Option<Instant>,
    ) -> ServiceResult<Session> {
        self.check_open()?;
        let (model, reasoning_effort) = (tidy(model), tidy(reasoning_effort));
        if model.is_keep()
            && reasoning_effort.is_keep()
            && permission_mode.is_none()
            && speed.is_none()
        {
            return Err(ServiceError::invalid(
                "update_session_settings needs `model`, `reasoning_effort`, `permission_mode` or `speed`",
            ));
        }
        if let Some(m) = model.value() {
            check_setting("model", m)?;
        }
        if let Some(e) = reasoning_effort.value() {
            check_setting("reasoning effort", e)?;
        }
        let row = check_by(deadline, self.get_session(id)).await??;
        let followup = expected_pair.is_some();
        let mut patch = RowPatch {
            model,
            reasoning_effort,
            expected_pair,
            ..RowPatch::default()
        };
        if patch.narrow_restore(&row) {
            return Ok(row);
        }
        let model = patch.model;
        let reasoning_effort = patch.reasoning_effort;
        let caps = self
            .driver_for(row.harness.kind)?
            .capabilities_for_route(row.harness.agent.as_deref(), row.endpoint);
        if reasoning_effort.value().is_some() && !caps.reasoning_effort {
            return Err(ServiceError::unsupported(format!(
                "the {:?} harness cannot set a reasoning effort",
                row.harness.kind
            )));
        }
        if model.value().is_some() && !caps.model_select {
            return Err(ServiceError::unsupported(format!(
                "the {:?} harness cannot choose a model",
                row.harness.kind
            )));
        }
        if let Some(mode) = permission_mode
            && mode != row.permission_mode
        {
            let parent = match row.parent {
                Some(parent) => Some(self.get_session(parent).await?.permission_mode),
                None => None,
            };
            if let Some(problem) = mode_problem(&caps.permission_modes, parent, mode) {
                return Err(ServiceError::invalid(problem));
            }
        }
        let edits_model_or_reasoning_effort = !model.is_keep() || !reasoning_effort.is_keep();
        let mut effort_after = row.reasoning_effort.clone();
        reasoning_effort.apply_to(&mut effort_after);
        let check_level = !reasoning_effort.is_keep() || followup && !model.is_keep();
        if check_level && let Some(effort) = effort_after.as_deref() {
            // Against the model the session will run: the new one, else the
            // one it has; none = the harness default.
            let model_after = match &model {
                Change::Set(m) => Some(m.as_str()),
                Change::Reset => None,
                Change::Keep => row.model.as_deref(),
            };
            let driver = self.driver_for(row.harness.kind)?;
            let check = check_effort(&*driver, &row.harness, row.endpoint, model_after, effort);
            check_by(deadline, check).await??;
        }
        let model_after = match &model {
            Change::Set(m) => Some(m.as_str()),
            Change::Reset => None,
            Change::Keep => row.model.as_deref(),
        };
        let speed_after = speed.unwrap_or(row.speed);
        // A retained tier is re-admitted only when its model changes.
        // Permission tightening must never wait for account discovery.
        if speed.is_some()
            || (!model.is_keep() && speed_after == fleet_core::SessionSpeed::Ultrafast)
        {
            let driver = self.driver_for(row.harness.kind)?;
            let check = check_speed(
                &*driver,
                &self.deps.config.agent_build,
                &row.harness,
                model_after,
                row.endpoint.is_some(),
                speed_after,
            );
            check_by(deadline, check).await??;
        }
        let validated_settings = (edits_model_or_reasoning_effort || speed.is_some())
            .then(|| ValidatedSettings::from_row(&row, deadline));
        // A cheap first check here; the binding one runs where the row is
        // changed (`edit_row_guarded`), after any wait for the actor or slot.
        if let Some(guard) = &guard {
            guard().await?;
        }
        #[cfg(test)]
        self.before_settings_edit.pause(id).await;
        self.edit_row_from(
            id,
            &RowPatch {
                model,
                reasoning_effort,
                permission_mode,
                speed,
                validated_settings,
                by_person,
                ..patch
            },
            guard,
            Some(origin),
        )
        .await
        .inspect(|_| self.hooks().iter().for_each(|it| it.may_start_again(id)))
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Timestamp;
    use fleet_core::model::{HarnessKind, NativeRef, PermissionMode, SessionState};

    use super::*;

    fn applied(model: Option<&str>, effort: Option<&str>) -> Applied {
        Applied {
            model: model.map(Into::into),
            effort: effort.map(Into::into),
            mode: PermissionMode::Ask,
            speed: fleet_core::SessionSpeed::Normal,
        }
    }

    fn in_mode(mode: PermissionMode) -> Applied {
        Applied {
            mode,
            ..applied(None, None)
        }
    }

    #[test]
    fn the_permission_mode_is_not_planned_with_the_model() {
        // Settled by the actor before the plan, on every path.
        assert_eq!(
            plan(
                &in_mode(PermissionMode::Plan),
                &in_mode(PermissionMode::Ask)
            ),
            Plan::Nothing
        );
        let wanted = Applied {
            model: None,
            ..in_mode(PermissionMode::Plan)
        };
        let applied = Applied {
            model: Some("opus".into()),
            ..in_mode(PermissionMode::Ask)
        };
        assert_eq!(plan(&wanted, &applied), Plan::Restart);
    }

    #[test]
    fn autonomy_spans_what_the_row_wants_and_what_the_harness_runs() {
        use PermissionMode::{AcceptEdits, Ask, FullAccess, Plan};
        assert_eq!(Autonomy::of(Ask, Ask, None), Autonomy::settled(Ask));
        // Raised in the row, not yet applied: still only Ask for granting.
        assert_eq!(
            Autonomy::of(FullAccess, Ask, Some(Ask)),
            Autonomy {
                floor: Ask,
                ceiling: FullAccess
            }
        );
        // Lowered mid-turn on a harness that keeps the turn's policy.
        assert_eq!(
            Autonomy::of(Plan, Plan, Some(FullAccess)),
            Autonomy {
                floor: Plan,
                ceiling: FullAccess
            }
        );
        assert_eq!(
            Autonomy::of(Ask, AcceptEdits, None),
            Autonomy {
                floor: Ask,
                ceiling: AcceptEdits
            }
        );
    }

    #[test]
    fn a_mode_must_be_offered_and_within_the_parent() {
        use PermissionMode::{AcceptEdits, Ask, FullAccess, Plan};
        assert_eq!(
            mode_problem(&[], None, FullAccess),
            None,
            "unsaid = allowed"
        );
        assert_eq!(mode_problem(&[Ask, Plan], None, Plan), None);
        let problem = mode_problem(&[Ask, Plan, FullAccess], None, AcceptEdits).unwrap();
        assert!(problem.contains("does not offer"), "{problem}");
        assert_eq!(mode_problem(&[], Some(AcceptEdits), Ask), None);
        assert_eq!(mode_problem(&[], Some(AcceptEdits), AcceptEdits), None);
        let problem = mode_problem(&[], Some(Ask), FullAccess).unwrap();
        assert!(problem.contains("above the delegating"), "{problem}");
    }

    #[test]
    fn during_a_model_fault_only_the_person_changes_the_model_or_effort() {
        let set = |v: &str| Change::Set(CompactString::from(v));
        let both = fault_edit(true, &set("gemini-3.8-flash"), &set("low")).unwrap();
        assert_eq!(
            (both.0.as_deref(), both.1.as_deref()),
            (Some("low"), Some("gemini-3.8-flash"))
        );
        assert!(fault_edit(false, &set("gemini-3.8-flash"), &Change::Keep).is_err());
        assert!(fault_edit(false, &Change::Keep, &set("low")).is_err());
        // A reset is an edit too: an agent may not reset either.
        assert!(fault_edit(false, &Change::Reset, &Change::Keep).is_err());
        assert!(fault_edit(false, &Change::Keep, &Change::Reset).is_err());
        // Nothing to change: nothing to refuse (a mode-only edit).
        assert_eq!(
            fault_edit(false, &Change::Keep, &Change::Keep),
            Ok((None, None))
        );
        // A reset restarts the session instead.
        assert_eq!(
            fault_edit(true, &Change::Reset, &Change::Keep),
            Ok((None, None))
        );
    }

    #[test]
    fn nothing_to_do_when_the_harness_already_runs_the_wanted_values() {
        let a = applied(Some("opus"), Some("high"));
        assert_eq!(plan(&a, &a), Plan::Nothing);
        assert_eq!(
            plan(&applied(None, None), &applied(None, None)),
            Plan::Nothing
        );
    }

    #[test]
    fn a_new_model_or_effort_is_switched_in_place() {
        assert_eq!(
            plan(&applied(Some("opus"), None), &applied(None, None)),
            Plan::Switch {
                model: Some("opus".into()),
                effort: Change::Keep
            }
        );
        assert_eq!(
            plan(&applied(None, Some("low")), &applied(None, Some("high"))),
            Plan::Switch {
                model: None,
                effort: Change::Set("low".into())
            }
        );
        // Back to the model's own effort is an effort change, not a restart.
        assert_eq!(
            plan(&applied(None, None), &applied(None, Some("high"))),
            Plan::Switch {
                model: None,
                effort: Change::Reset
            }
        );
    }

    #[test]
    fn resetting_the_model_restarts_the_harness() {
        assert_eq!(
            plan(
                &applied(None, Some("high")),
                &applied(Some("opus"), Some("high"))
            ),
            Plan::Restart
        );
    }

    #[test]
    fn blank_settings_mean_the_default() {
        assert_eq!(tidy(Change::Set("  ".into())), Change::Reset);
        assert_eq!(
            tidy(Change::Set(" opus ".into())),
            Change::Set("opus".into())
        );
        assert_eq!(tidy(Change::Reset), Change::Reset);
        assert_eq!(tidy(Change::Keep), Change::Keep);
    }

    fn catalog() -> Vec<ModelInfo> {
        let mut deep = ModelInfo::new("deep", "Deep").with_efforts(["low", "high"]);
        deep.default_effort = Some("high".into());
        let mut fast = ModelInfo::new("fast", "Fast")
            .with_efforts(["low", "medium"])
            .default_model();
        fast.default_effort = Some("medium".into());
        vec![fast, deep, ModelInfo::new("plain", "Plain")]
    }

    #[test]
    fn a_fixed_list_decides_whatever_the_model() {
        let fixed = ["low", "high"];
        assert_eq!(
            effort_problem(&fixed, &catalog(), Some("zzz"), "high"),
            None
        );
        let problem = effort_problem(&fixed, &catalog(), Some("zzz"), "ludicrous").unwrap();
        assert!(problem.contains("low, high"), "{problem}");
        // The model's own list is not consulted when a fixed one exists.
        assert_eq!(
            effort_problem(&fixed, &catalog(), Some("fast"), "high"),
            None
        );
    }

    #[test]
    fn a_listed_model_refuses_what_it_does_not_list() {
        let models = catalog();
        assert_eq!(effort_problem(&[], &models, Some("deep"), "low"), None);
        let problem = effort_problem(&[], &models, Some("deep"), "medium").unwrap();
        assert!(
            problem.contains("`deep`") && problem.contains("low, high"),
            "{problem}"
        );
        // No model = the default one.
        assert_eq!(effort_problem(&[], &models, None, "medium"), None);
        assert!(effort_problem(&[], &models, None, "high").is_some());
    }

    #[test]
    fn nothing_is_refused_without_evidence() {
        let models = catalog();
        // An unknown model is advisory; a listed one without levels says nothing.
        assert_eq!(
            effort_problem(&[], &models, Some("brand-new"), "xhigh"),
            None
        );
        assert_eq!(effort_problem(&[], &models, Some("plain"), "xhigh"), None);
        // An empty catalog knows nothing.
        assert_eq!(effort_problem(&[], &[], None, "xhigh"), None);
        assert_eq!(effort_problem(&[], &[], Some("deep"), "xhigh"), None);
    }

    fn row(model: Option<&str>, effort: Option<&str>) -> Session {
        let id = SessionId::new();
        Session {
            pinned: false,
            background: Vec::new(),
            pending_plan: None,
            mode_before_plan: None,
            authorized_mode: None,
            model_hold: None,
            model_choice: None,
            handoff: None,
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            native_sign_in: None,
            id,
            parent: None,
            root: id,
            depth: 0,
            project_id: None,
            worktree_id: None,
            cwd: "/".into(),
            harness: HarnessRef::new(HarnessKind::Fake),
            model: model.map(Into::into),
            reasoning_effort: effort.map(Into::into),
            speed: fleet_core::SessionSpeed::Normal,
            permission_mode: PermissionMode::Ask,
            endpoint: None,
            title: "t".into(),
            state: SessionState::Idle,
            native: NativeRef::default(),
            created_at: Timestamp(5),
            last_active_at: Timestamp(5),
            tab_order: 5,
            hidden: false,
            last_turn: None,
            interrupted: None,
            checkout: None,
            open_questions: 0,
            focus: false,
        }
    }

    #[test]
    fn resets_are_what_goes_from_set_to_unset() {
        let set = applied(Some("opus"), Some("high"));
        let none = applied(None, None);
        assert_eq!(
            Resets::between(&none, &set),
            Resets {
                model: true,
                effort: true
            }
        );
        assert!(Resets::between(&set, &set).is_empty());
        // Setting something is not a reset, and neither is staying unset.
        assert!(Resets::between(&set, &none).is_empty());
        assert!(Resets::between(&none, &none).is_empty());
        assert_eq!(
            Resets::between(&applied(Some("opus"), None), &set),
            Resets {
                model: false,
                effort: true
            }
        );
    }

    #[test]
    fn a_reset_selects_the_catalog_default_over_an_empty_row() {
        let models = catalog();
        let both = Resets {
            model: true,
            effort: true,
        };
        // The default model, and its own default effort.
        assert_eq!(
            explicit_defaults(&models, &row(None, None), both),
            Explicit {
                model: Some("fast".into()),
                effort: Some("medium".into())
            }
        );
        // The effort follows the model the session keeps.
        assert_eq!(
            explicit_defaults(
                &models,
                &row(Some("deep"), None),
                Resets {
                    model: false,
                    effort: true
                }
            ),
            Explicit {
                model: None,
                effort: Some("high".into())
            }
        );
        // A setting the row holds is the user's; nothing is overridden.
        assert_eq!(
            explicit_defaults(&models, &row(Some("deep"), Some("low")), both),
            Explicit::default()
        );
        // No reset, nothing to select; no catalog, nothing to select.
        assert_eq!(
            explicit_defaults(&models, &row(None, None), Resets::default()),
            Explicit::default()
        );
        assert_eq!(
            explicit_defaults(&[], &row(None, None), both),
            Explicit::default()
        );
    }

    #[test]
    fn reset_hints_are_taken_once_and_merge() {
        let hints = ResetHints::default();
        let id = SessionId::new();
        assert!(hints.take(id).is_empty());
        hints.note(
            id,
            Resets {
                model: true,
                effort: false,
            },
        );
        hints.note(
            id,
            Resets {
                model: false,
                effort: true,
            },
        );
        assert_eq!(
            hints.take(id),
            Resets {
                model: true,
                effort: true
            }
        );
        assert!(hints.take(id).is_empty(), "taken, not copied");
    }
}
