//! Tabs: renaming, closing/reopening and ordering the top-level sessions of a
//! worktree (ARCHITECTURE §3 "Tabs").
//!
//! Every change is a [`RowPatch`] applied to the session row:
//!
//! - a **live** session's row belongs to its actor (`Command::Edit`): the
//!   actor applies the patch to the in-memory row, writes it durably and
//!   publishes `SessionUpserted`, so it can never be overwritten by a stale
//!   copy on the next state transition;
//! - any other session is edited in place under a claim on its index slot
//!   (the same exclusion `park`/`stop` of a cold session use).
//!
//! Hiding a live session also stops it, *first*: the tab is hidden only once
//! its agent is gone, so a failed stop never leaves a hidden agent running.
//! Un-hiding never restarts it, and a hidden session refuses turns
//! ([`hidden_conflict`]): reopen the tab first.
//!
//! An edit of a session that is starting (or resuming, or being edited by
//! someone else) waits for that to finish, up to [`EDIT_WAIT`], instead of
//! polling and failing after a second; it is woken by the index when the slot
//! changes. `reorder_tabs` is serialized per worktree and validates every
//! listed session before it writes anything.

use std::collections::HashSet;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::time::Instant;

use compact_str::CompactString;
use fleet_core::model::{HarnessRef, PermissionMode, Session};
use fleet_core::session_credential::display_text;
use fleet_core::{Change, SessionId, Timestamp, WorktreeId};
use fleet_protocol::request::MAX_REORDER_TABS;
use fleet_store::{WriteCmd, sessions};
use futures::stream::StreamExt as _;

use super::actor::{CallError, Command, EditCmd};
use super::env::Env;
use super::index::Slot;
use crate::bus::EventBus;
use crate::error::{ServiceError, ServiceResult};
use fleet_protocol::event::EventBody;

/// Longest accepted title, in characters.
pub(super) const MAX_TITLE_CHARS: usize = 200;
/// Longest an edit waits for a session that is starting, resuming or ending
/// before it gives up with `Conflict` (the caller may retry).
pub(super) const EDIT_WAIT: Duration = Duration::from_secs(30);
/// Tab edits of one `reorder_tabs` in flight at once.
const REORDER_CONCURRENCY: usize = 8;

/// An interruption edit serialized with every other row writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum InterruptionEdit {
    Clear,
    ClearAt(Timestamp),
    /// A stop/dismiss or a newer interruption must win over a failed reopen.
    ResumeError {
        at: Timestamp,
        error: String,
    },
}

/// A change to the user-editable parts of a session row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct RowPatch {
    pub(super) interruption: Option<InterruptionEdit>,
    pub(super) title: Option<CompactString>,
    pub(super) hidden: Option<bool>,
    pub(super) tab_order: Option<i64>,
    pub(super) pinned: Option<bool>,
    /// Focus Mode (`Session.focus`). The live actor checks the tool grant.
    pub(super) focus: Option<bool>,
    /// `Reset` = back to the harness default.
    pub(super) model: Change<CompactString>,
    /// `Reset` = back to the model's default.
    pub(super) reasoning_effort: Change<CompactString>,
    /// Checked by `settings::update_settings`; a live actor also tells its
    /// harness.
    pub(super) permission_mode: Option<PermissionMode>,
    /// `permission_mode` never raises the row (`RowPatch::for_row`).
    pub(super) lower_only: bool,
    pub(super) speed: Option<fleet_core::SessionSpeed>,
    pub(super) validated_settings: Option<ValidatedSettings>,
    pub(super) expected_pair: Option<super::SettingsCapture>,
    /// The person asked for it (`Caller::is_person`); only such a model
    /// choice ends a harness's model fault.
    pub(super) by_person: bool,
    /// Queue or cancel a harness handoff (`sessions::handoff`).
    pub(super) handoff: Option<super::handoff::HandoffEdit>,
}

/// The settings snapshot checked before asynchronous catalog validation.
/// Compared under the actor or cold-row claim so a concurrent edit cannot
/// invalidate the model/speed pair that was admitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ValidatedSettings {
    restore: Option<Arc<Restore>>,
    harness: HarnessRef,
    model: Option<CompactString>,
    reasoning_effort: Option<CompactString>,
    speed: fleet_core::SessionSpeed,
    endpoint: Option<fleet_core::EndpointId>,
}

#[derive(Debug, PartialEq, Eq)]
struct Restore {
    deadline: Instant,
    admitted: OnceLock<bool>,
}

impl ValidatedSettings {
    pub(super) fn from_row(row: &Session, restore_deadline: Option<Instant>) -> Self {
        Self {
            restore: restore_deadline.map(|deadline| {
                Arc::new(Restore {
                    deadline,
                    admitted: OnceLock::new(),
                })
            }),
            harness: row.harness.clone(),
            model: row.model.clone(),
            reasoning_effort: row.reasoning_effort.clone(),
            speed: row.speed,
            endpoint: row.endpoint,
        }
    }

    fn stale(&self, row: &Session, patch: &RowPatch) -> bool {
        let restore = self.restore.is_some();
        let uses_model = patch.model.is_keep()
            && (patch.reasoning_effort.value().is_some() || patch.speed.is_some());
        let retained = patch
            .expected_pair
            .as_ref()
            .filter(|_| patch.reasoning_effort.is_keep());
        self.harness != row.harness
            || self.endpoint != row.endpoint
            || (restore || uses_model) && self.model != row.model
            || (restore || !patch.model.is_keep()) && self.speed != row.speed
            || (restore || retained.is_some()) && self.reasoning_effort != row.reasoning_effort
            || retained.is_some_and(|capture| capture.broker_effort != row.reasoning_effort)
    }
}

impl RowPatch {
    /// Taken where no other edit can change `row` before this one is applied.
    /// Boxed: the futures that hold it are large.
    pub(super) fn for_row(&self, row: &Session) -> Box<Self> {
        let raises = |mode: PermissionMode| !mode.within(row.reopen_mode());
        let mut patch = Box::new(self.clone());
        if self.lower_only && self.permission_mode.is_some_and(raises) {
            patch.permission_mode = None;
        }
        patch
    }

    fn restore(&self) -> Option<&Restore> {
        self.validated_settings.as_ref()?.restore.as_deref()
    }

    pub(super) fn begin_restore(&self) -> ServiceResult<()> {
        if let Some(restore) = self.restore()
            && !*restore
                .admitted
                .get_or_init(|| Instant::now() < restore.deadline)
        {
            return Err(ServiceError::conflict("settings restore timed out"));
        }
        Ok(())
    }

    pub(super) fn narrow_restore(&mut self, row: &Session) -> bool {
        let Some((model, effort)) = self.expected_pair.as_ref().and_then(|edit| edit.pair.get())
        else {
            return false;
        };
        if !self.model.is_keep() && model != &row.model {
            self.model = Change::Keep;
        }
        if !self.reasoning_effort.is_keep() && effort != &row.reasoning_effort {
            self.reasoning_effort = Change::Keep;
        }
        self.expected_pair = None;
        self.model.is_keep() && self.reasoning_effort.is_keep()
    }

    pub(super) fn check_live_focus(
        &self,
        row: &Session,
        delegation: bool,
        granted: bool,
    ) -> ServiceResult<()> {
        if self.focus == Some(true)
            && let Some(reason) = super::focus::unavailable(row, delegation, || granted)
        {
            return Err(super::focus::unsupported(reason));
        }
        Ok(())
    }

    /// `truncated`: the live harness reports more background work than it
    /// lists (`Live::background_truncated`; never for a session without an
    /// actor, which has no background work).
    pub(super) fn check_settings(&self, row: &Session, truncated: bool) -> ServiceResult<()> {
        if self
            .validated_settings
            .as_ref()
            .is_some_and(|expected| expected.stale(row, self))
        {
            let mut error = ServiceError::conflict("session settings changed during validation");
            error.stale_settings = true;
            return Err(error);
        }
        if let Some(handoff) = &self.handoff {
            handoff.check(row, truncated)?;
        }
        Ok(())
    }

    /// The refusal for a recovery's clear once shutdown began: the shutdown
    /// merges its new record into the old one (same `at`), so the clear
    /// would delete what the shutdown just recorded. Checked where the patch
    /// is applied (the actor, or under the row's claim), after the shutdown
    /// set its closing flag and before it closes any session.
    pub(super) fn refuse_at_shutdown(&self, closing: bool) -> ServiceResult<()> {
        if closing && matches!(self.interruption, Some(InterruptionEdit::ClearAt(_))) {
            return Err(ServiceError::unavailable(
                "the daemon is shutting down; the interruption stays for the next start",
            ));
        }
        Ok(())
    }

    /// Applies the patch; `false` when it changed nothing.
    pub(super) fn apply(&self, row: &mut Session) -> bool {
        let mut changed = false;
        match &self.interruption {
            Some(InterruptionEdit::Clear) => changed |= row.interrupted.take().is_some(),
            Some(InterruptionEdit::ClearAt(at)) => {
                if row.interrupted.as_ref().is_some_and(|r| r.at == *at) {
                    row.interrupted = None;
                    changed = true;
                }
            }
            Some(InterruptionEdit::ResumeError { at, error }) => {
                if let Some(record) = row.interrupted.as_mut()
                    && record.at == *at
                    && record.resume_error.as_ref() != Some(error)
                {
                    record.resume_error = Some(error.clone());
                    changed = true;
                }
            }
            None => {}
        }
        if let Some(edit) = &self.expected_pair {
            edit.pair
                .get_or_init(|| (row.model.clone(), row.reasoning_effort.clone()));
        }
        changed |= self.model.apply_to(&mut row.model);
        changed |= self.reasoning_effort.apply_to(&mut row.reasoning_effort);
        if let Some(speed) = self.speed
            && row.speed != speed
        {
            row.speed = speed;
            changed = true;
        }
        if let Some(mode) = self.permission_mode
            && row.permission_mode != mode
        {
            row.set_permission_mode(mode);
            // The person's choice wins over an approved plan waiting for the
            // next open (`PendingPlan::implementing`): the plan is offered
            // again instead.
            if let Some(pending) = row.pending_plan.as_mut() {
                pending.implementing = None;
                pending.claim = None;
            }
            changed = true;
        }
        if let Some(title) = &self.title
            && row.title != *title
        {
            row.title.clone_from(title);
            changed = true;
        }
        if let Some(hidden) = self.hidden
            && row.hidden != hidden
        {
            row.hidden = hidden;
            changed = true;
        }
        if let Some(order) = self.tab_order
            && row.tab_order != order
        {
            row.tab_order = order;
            changed = true;
        }
        if let Some(pinned) = self.pinned
            && row.pinned != pinned
        {
            row.pinned = pinned;
            changed = true;
        }
        if let Some(focus) = self.focus
            && row.focus != focus
        {
            row.focus = focus;
            changed = true;
        }
        if let Some(handoff) = &self.handoff {
            changed |= handoff.apply(row);
        }
        changed
    }

    fn is_empty(&self) -> bool {
        self.interruption.is_none()
            && self.title.is_none()
            && self.hidden.is_none()
            && self.tab_order.is_none()
            && self.pinned.is_none()
            && self.focus.is_none()
            && self.model.is_keep()
            && self.reasoning_effort.is_keep()
            && self.speed.is_none()
            && self.handoff.is_none()
    }
}

impl Env {
    /// `update_session`: rename, close/reopen, reorder one tab.
    pub(super) async fn update_session(
        self: &Arc<Self>,
        id: SessionId,
        patch: RowPatch,
    ) -> ServiceResult<Session> {
        self.check_open()?;
        if patch.is_empty() {
            return Err(ServiceError::invalid(
                "update_session needs at least one of `title`, `hidden`, `tab_order`, `pinned`",
            ));
        }
        if let Some(title) = &patch.title {
            let title = title.trim();
            if title.is_empty() || title.chars().count() > MAX_TITLE_CHARS {
                return Err(ServiceError::invalid(format!(
                    "title must be 1-{MAX_TITLE_CHARS} characters"
                )));
            }
        }
        let patch = RowPatch {
            title: patch.title.map(|t| display_text(t.trim()).into()),
            ..patch
        };
        let _closing = (patch.hidden == Some(true)).then(|| self.tab_closed(id, true));
        if patch.hidden == Some(true) {
            // Closing a tab ends its agent, and only then hides the tab: if
            // the stop fails the tab stays visible (and the error is
            // reported), never a hidden agent that keeps running. Only this
            // session is stopped: children keep running (they are not tabs
            // and have their own lifecycle).
            self.stop_before_hide(id).await?;
            // A closed tab is not offered or counted any more: the plan it
            // kept is withdrawn, and said so. A session resumed meanwhile
            // (someone answered or wrote to it) is stopped again, once, so
            // the close still goes through.
            let mut stopped_again = false;
            loop {
                let settled = self
                    .settle_kept_plan_or(
                        id,
                        None,
                        fleet_core::event::Decision::Cancelled,
                        Some(super::actor::plan_withdrawn_notice(
                            "when its tab was closed",
                        )),
                        "close its tab again",
                    )
                    .await;
                match settled {
                    Err(_)
                        if !stopped_again && matches!(self.index.get(id), Some(Slot::Live(_))) =>
                    {
                        stopped_again = true;
                        self.stop_before_hide(id).await?;
                    }
                    other => {
                        other?;
                        break;
                    }
                }
            }
        }
        if patch.tab_order.is_none() {
            return self.edit_row(id, &patch).await;
        }
        let row = self.get_session(id).await?;
        match (row.parent, row.worktree_id) {
            (None, Some(worktree)) => {
                let _serial = self.tab_lock(worktree).await;
                self.edit_row(id, &patch).await
            }
            (Some(parent), _) => {
                let _serial = self.delegate_lock(parent).await;
                self.edit_row(id, &patch).await
            }
            (None, None) => self.edit_row(id, &patch).await,
        }
    }

    /// Stops `id` if it is live, waiting out a start in progress first.
    async fn stop_before_hide(self: &Arc<Self>, id: SessionId) -> ServiceResult<()> {
        let deadline = Instant::now() + EDIT_WAIT;
        loop {
            let changed = self.index.slot_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !matches!(self.index.get(id), Some(Slot::Opening(_))) {
                break;
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return Err(ServiceError::conflict(format!(
                    "session {id} is still starting; try closing it again"
                )));
            }
        }
        if self.get_session(id).await?.state.is_live() {
            self.stop(id).await?;
        }
        self.clear_interruption(id).await?;
        Ok(())
    }

    /// The per-worktree lock that serializes `reorder_tabs`. The table only
    /// holds locks somebody is using or waiting for (pruned when it grows).
    pub(super) async fn tab_lock(&self, worktree: WorktreeId) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.tab_locks.lock();
            if locks.len() >= 64 {
                locks.retain(|_, lock| Arc::strong_count(lock) > 1);
            }
            Arc::clone(locks.entry(worktree).or_default())
        };
        lock.lock_owned().await
    }

    /// The per-parent lock for delegate sibling moves. Entries are pruned
    /// when no task holds or waits for them.
    pub(super) async fn delegate_lock(
        &self,
        parent: SessionId,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.delegate_locks.lock();
            if locks.len() >= 64 {
                locks.retain(|_, lock| Arc::strong_count(lock) > 1);
            }
            Arc::clone(locks.entry(parent).or_default())
        };
        lock.lock_owned().await
    }

    /// `reorder_tabs`: `tab_order = 0..n` for the listed tabs.
    pub(super) async fn reorder_tabs(
        self: &Arc<Self>,
        worktree: WorktreeId,
        order: Vec<SessionId>,
    ) -> ServiceResult<()> {
        self.check_open()?;
        if order.len() > MAX_REORDER_TABS {
            return Err(ServiceError::invalid(format!(
                "reorder_tabs lists at most {MAX_REORDER_TABS} sessions, got {}",
                order.len()
            )));
        }
        let unique: HashSet<_> = order.iter().collect();
        if unique.len() != order.len() {
            return Err(ServiceError::invalid("reorder_tabs lists a session twice"));
        }
        // One reorder of a worktree at a time: two interleaved ones would
        // leave a mix of both orders.
        let _serial = self.tab_lock(worktree).await;
        // Validate everything before writing anything: every listed session
        // exists and is a top-level session of the worktree. (Parent and
        // worktree never change, so the stored row is as good as the live
        // one.) The stored positions are kept to undo a partial write.
        let listed = order.clone();
        let checked = self
            .store()
            .read(move |conn| {
                let mut verdicts = Vec::with_capacity(listed.len());
                for id in listed {
                    verdicts.push((id, sessions::get(conn, id)?));
                }
                Ok(verdicts)
            })
            .await?;
        let mut previous = Vec::with_capacity(checked.len());
        for (id, row) in &checked {
            let Some(row) = row else {
                return Err(ServiceError::not_found(id));
            };
            if row.worktree_id != Some(worktree) || row.parent.is_some() {
                return Err(ServiceError::invalid(format!(
                    "session {id} is not a top-level session of worktree {worktree}"
                )));
            }
            previous.push((*id, row.tab_order));
        }
        let moved: Vec<(SessionId, ServiceResult<()>)> =
            futures::stream::iter(order.into_iter().zip(0_i64..))
                .map(|(id, position)| {
                    let env = Arc::clone(self);
                    async move {
                        let patch = RowPatch {
                            tab_order: Some(position),
                            ..RowPatch::default()
                        };
                        (id, env.edit_row(id, &patch).await.map(|_| ()))
                    }
                })
                .buffer_unordered(REORDER_CONCURRENCY)
                .collect()
                .await;
        let Some(error) = moved.iter().find_map(|(_, r)| r.as_ref().err().cloned()) else {
            return Ok(());
        };
        // A write failed part way (a tab that stayed busy past the wait, a
        // store error): put the tabs that did move back, best effort, so the
        // worktree is not left with a half-applied order.
        let applied: HashSet<SessionId> = moved
            .iter()
            .filter(|(_, r)| r.is_ok())
            .map(|(id, _)| *id)
            .collect();
        for (id, tab_order) in previous.into_iter().filter(|(id, _)| applied.contains(id)) {
            let undo = RowPatch {
                tab_order: Some(tab_order),
                ..RowPatch::default()
            };
            if let Err(e) = self.edit_row(id, &undo).await {
                tracing::warn!(session = %id, error = %e, "could not undo a partial tab reorder");
            }
        }
        Err(error)
    }

    /// Applies `patch` to the row of `id`, wherever it lives, and returns the
    /// new row. Persisted durably and announced with `SessionUpserted`.
    pub(super) async fn edit_row(
        self: &Arc<Self>,
        id: SessionId,
        patch: &RowPatch,
    ) -> ServiceResult<Session> {
        self.edit_row_guarded(id, patch, None).await
    }

    /// [`Env::edit_row`] with `guard` checked where the row is actually
    /// changed: by the actor right before it applies the patch, or for a cold
    /// row after it is loaded and right before it is written. A refusal
    /// changes nothing, whatever the waits for the actor or the slot took.
    pub(super) async fn edit_row_guarded(
        self: &Arc<Self>,
        id: SessionId,
        patch: &RowPatch,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<Session> {
        self.edit_row_from(id, patch, guard, None).await
    }

    pub(super) async fn edit_row_from(
        self: &Arc<Self>,
        id: SessionId,
        patch: &RowPatch,
        guard: Option<crate::reach::SendGuard>,
        origin: Option<crate::ctx::OpenOrigin>,
    ) -> ServiceResult<Session> {
        let restore = patch.restore();
        let deadline = restore.map_or_else(|| Instant::now() + EDIT_WAIT, |set| set.deadline);
        let edit = self.edit_row_until(id, patch, guard, origin, deadline);
        let Some(restore) = restore else {
            return edit.await;
        };
        tokio::pin!(edit);
        match tokio::time::timeout_at(deadline, &mut edit).await {
            Ok(result) => result,
            Err(_) if *restore.admitted.get_or_init(|| false) => edit.await,
            Err(_) => Err(ServiceError::conflict("settings restore timed out")),
        }
    }

    async fn edit_row_until(
        self: &Arc<Self>,
        id: SessionId,
        patch: &RowPatch,
        guard: Option<crate::reach::SendGuard>,
        origin: Option<crate::ctx::OpenOrigin>,
        deadline: Instant,
    ) -> ServiceResult<Session> {
        loop {
            if patch.restore().is_some() {
                self.check_open()?;
                if Instant::now() >= deadline {
                    return Err(ServiceError::conflict("settings restore timed out"));
                }
            }
            // Listen before looking, so a slot change in between wakes us.
            let changed = self.index.slot_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.index.get(id) {
                Some(Slot::Live(live)) => {
                    if let Some(origin) = origin {
                        self.check_harness_launch(&live.row.lock().harness, origin)?;
                    }
                    let edited = live
                        .call_then(
                            |reply| {
                                Command::Edit(Box::new(EditCmd {
                                    patch: patch.clone(),
                                    guard: guard.clone(),
                                    // Received now: no automatic allow until
                                    // the actor applied the mode.
                                    mode_edit: patch
                                        .permission_mode
                                        .map(|mode| live.mode_edit_pending(mode)),
                                    reply,
                                }))
                            },
                            || {
                                #[cfg(feature = "test-support")]
                                self.edit_queued.fire(id);
                            },
                        )
                        .await;
                    match edited {
                        Ok(row) => return Ok(row),
                        Err(CallError::Rejected(e) | CallError::Busy(e)) => return Err(e),
                        // Ending: wait for the slot to go, then the cold path
                        // sees the final row.
                        Err(CallError::Gone | CallError::Reopen) => {}
                    }
                }
                // Starting, resuming, or another cold edit: wait for it.
                Some(Slot::Opening(_)) => {}
                None => {
                    if let Ok(_claim) = self.claim(id) {
                        return self.edit_cold(id, patch, guard.as_ref()).await;
                    }
                }
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return Err(ServiceError::conflict(format!(
                    "session {id} is still starting or closing; retry"
                )));
            }
        }
    }

    /// Edit of a session without an actor (the caller holds its claim).
    async fn edit_cold(
        self: &Arc<Self>,
        id: SessionId,
        patch: &RowPatch,
        guard: Option<&crate::reach::SendGuard>,
    ) -> ServiceResult<Session> {
        patch.refuse_at_shutdown(self.is_closing())?;
        let mut row = self.load(id).await?;
        let patch = &*patch.for_row(&row);
        patch.check_settings(&row, false)?;
        // After the load's await, until no floor was lowered while the check
        // ran, and with none before the write.
        if let Some(guard) = guard {
            self.deps.credentials.settled_check(|| guard()).await?;
        }
        // During a model fault only the person changes the model or effort;
        // the next open applies and confirms that choice (rule of PR #173).
        let choice = row.model_hold.is_some()
            && !(patch.model.is_keep() && patch.reasoning_effort.is_keep());
        if choice {
            if let Some(error) = super::choice::blocked(self, &row, false) {
                return Err(error);
            }
            super::settings::fault_edit(patch.by_person, &patch.model, &patch.reasoning_effort)
                .map_err(ServiceError::conflict)?;
        }
        let recorded = super::actor::kept_record(&row);
        let before = row.permission_mode;
        #[cfg(test)]
        super::BEFORE_RESTORE_APPLY.pause(id).await;
        patch.begin_restore()?;
        let changed = patch.apply(&mut row);
        // A set value with a wanted model is the person's choice, confirmed
        // at the next open; a reset is never one (nothing to confirm).
        let sets = patch.model.value().is_some() || patch.reasoning_effort.value().is_some();
        let has_model = row.model.is_some();
        let mut hold_changed = false;
        if choice && let Some(hold) = row.model_hold.as_deref_mut() {
            let chosen = sets && has_model;
            hold_changed = hold.chosen != chosen;
            hold.chosen = chosen;
        }
        if changed || hold_changed {
            // A cold row's lower mode is seen once it is stored: in
            // progress until the write is done.
            let lowering = self.cold_lowering(before, row.permission_mode)?;
            let revoke = lowering.is_some() || row.hidden;
            if revoke {
                self.jobs.revoke(id);
            }
            self.store()
                .write(WriteCmd::UpsertSession(row.clone()))
                .await?;
            drop(lowering);
            if revoke {
                self.jobs.stop(id).await;
            }
            if patch.hidden == Some(true)
                && let Some(hooks) = self.hooks()
            {
                hooks.session_hidden(id);
            }
            publish_upsert(self.bus(), &row);
            // A mode change dropped an approved plan's record: that attempt
            // ends without an open.
            if let Some((implement, outcome)) = recorded
                && super::actor::kept_record(&row).is_none()
            {
                self.end_cold_attempt(&row, implement.attempt, outcome)
                    .await?;
            }
        }
        Ok(row)
    }
}

/// The refusal for a turn sent to a closed (hidden) tab. Reopening is an
/// explicit act: a message to a tab the user closed must not quietly bring
/// the agent back.
pub(super) fn hidden_conflict(id: SessionId) -> ServiceError {
    ServiceError::conflict(format!(
        "session {id} is closed (hidden); reopen its tab first (update_session with hidden=false)"
    ))
}

fn publish_upsert(bus: &EventBus, row: &Session) {
    bus.publish(EventBody::SessionUpserted(row.clone()));
}

#[cfg(test)]
pub(super) mod tests {
    use fleet_core::Timestamp;
    use fleet_core::model::{HarnessKind, HarnessRef, NativeRef, PermissionMode, SessionState};

    use super::*;

    /// A plain idle Fake row for unit tests.
    pub(in crate::sessions) fn row() -> Session {
        let id = SessionId::new();
        Session {
            pinned: false,
            speed: fleet_core::SessionSpeed::Normal,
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
            model: None,
            reasoning_effort: None,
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
    fn a_lower_only_mode_never_raises_the_row() {
        use PermissionMode::{Ask, FullAccess, Plan};

        for (lower_only, mode, expected) in [
            (true, FullAccess, Ask),
            (true, Ask, Ask),
            (true, Plan, Plan),
            (false, FullAccess, FullAccess),
        ] {
            let mut row = row();
            row.set_permission_mode(Ask);
            let patch = RowPatch {
                permission_mode: Some(mode),
                lower_only,
                ..RowPatch::default()
            };
            let changed = patch.for_row(&row).apply(&mut row);
            assert_eq!(row.permission_mode, expected, "{lower_only} {mode:?}");
            assert_eq!(changed, expected != Ask, "{lower_only} {mode:?}");
        }
    }

    #[test]
    fn patch_reports_whether_it_changed_anything() {
        let mut row = row();
        let before = row.clone();
        assert!(!RowPatch::default().apply(&mut row));
        assert!(
            !RowPatch {
                pinned: Some(row.pinned),
                focus: Some(row.focus),
                speed: Some(row.speed),
                validated_settings: None,
                expected_pair: None,
                interruption: None,
                title: Some(row.title.clone()),
                hidden: Some(row.hidden),
                tab_order: Some(row.tab_order),
                model: Change::of(row.model.clone()),
                reasoning_effort: Change::of(row.reasoning_effort.clone()),
                permission_mode: Some(row.permission_mode),
                lower_only: false,
                by_person: true,
                handoff: None,
            }
            .apply(&mut row)
        );
        assert_eq!(row, before);
        // So is the permission mode.
        let mut moded = row.clone();
        assert!(
            RowPatch {
                permission_mode: Some(PermissionMode::Plan),
                ..RowPatch::default()
            }
            .apply(&mut moded)
        );
        assert_eq!(moded.permission_mode, PermissionMode::Plan);
        // Model and effort are patched too, and `Reset` clears them.
        let patch = RowPatch {
            model: Change::Set("opus".into()),
            reasoning_effort: Change::Set("high".into()),
            ..RowPatch::default()
        };
        assert!(patch.apply(&mut row));
        assert_eq!(row.model.as_deref(), Some("opus"));
        assert_eq!(row.reasoning_effort.as_deref(), Some("high"));
        assert!(!patch.apply(&mut row), "applying twice changes nothing");
        let reset = RowPatch {
            model: Change::Reset,
            reasoning_effort: Change::Reset,
            ..RowPatch::default()
        };
        assert!(reset.apply(&mut row));
        assert_eq!(
            (row.model.clone(), row.reasoning_effort.clone()),
            (None, None)
        );
        assert_eq!(row, before);
        assert!(
            RowPatch {
                hidden: Some(true),
                ..RowPatch::default()
            }
            .apply(&mut row)
        );
        assert!(row.hidden);
        assert!(
            RowPatch {
                title: Some("renamed".into()),
                tab_order: Some(-4),
                ..RowPatch::default()
            }
            .apply(&mut row)
        );
        assert_eq!((row.title.as_str(), row.tab_order), ("renamed", -4));
    }
    #[test]
    fn resume_error_cannot_restore_a_dismissed_or_newer_interruption() {
        use fleet_core::model::{Interruption, InterruptionCause};
        let mut row = row();
        let failure = RowPatch {
            interruption: Some(InterruptionEdit::ResumeError {
                at: Timestamp(10),
                error: "open failed".to_owned(),
            }),
            ..RowPatch::default()
        };
        assert!(!failure.apply(&mut row));
        row.interrupted = Some(Box::new(Interruption {
            at: Timestamp(20),
            cause: InterruptionCause::Shutdown,
            mid_turn: false,
            cancelled_approvals: 0,
            continued: false,
            resume_error: None,
            limit: None,
        }));
        assert!(!failure.apply(&mut row));
        assert_eq!(row.interrupted.as_ref().unwrap().resume_error, None);
        row.interrupted.as_mut().unwrap().at = Timestamp(10);
        assert!(failure.apply(&mut row));
        assert_eq!(
            row.interrupted.as_ref().unwrap().resume_error.as_deref(),
            Some("open failed")
        );
        assert!(
            RowPatch {
                interruption: Some(InterruptionEdit::Clear),
                ..RowPatch::default()
            }
            .apply(&mut row)
        );
        assert!(!failure.apply(&mut row));
        assert_eq!(row.interrupted, None);
    }

    #[test]
    fn a_recovery_clear_is_refused_once_shutdown_began() {
        let clear = RowPatch {
            interruption: Some(InterruptionEdit::ClearAt(Timestamp(1))),
            ..RowPatch::default()
        };
        assert!(clear.refuse_at_shutdown(false).is_ok());
        assert!(clear.refuse_at_shutdown(true).is_err());
        // A person's dismiss or stop still clears while the daemon goes down.
        let dismiss = RowPatch {
            interruption: Some(InterruptionEdit::Clear),
            ..RowPatch::default()
        };
        assert!(dismiss.refuse_at_shutdown(true).is_ok());
    }
}
