//! Harness handoff: queue, cancel and apply (ARCHITECTURE §3, "Harness
//! handoff").
//!
//! A handoff is queued on the row (`Session.handoff.pending`) and applied by
//! the next turn of a person or an agent: a live session parks
//! its old harness, and the cold open then opens the new
//! harness with the handoff context in front of the turn. The durable row
//! names the old harness until the new one is open; a failure before that
//! keeps the old harness and records a failed transition (owner answer Q3 A).

use std::fmt::Write as _;
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::background::BackgroundTask;
use fleet_core::capabilities::HarnessSelection::DisableNativeSubagents;
use fleet_core::event::{Notice, Severity};
use fleet_core::handoff::{HandoffFailure, PendingHandoff};
use fleet_core::model::{HarnessKind, PermissionMode, Session, SessionState};
use fleet_core::{Change, ItemId, SessionId, Timestamp};
use fleet_harness::HarnessDriver;
use fleet_protocol::HandoffChange;

use super::env::Env;
use super::tabs::RowPatch;
use crate::ctx::OpenOrigin;
use crate::error::{ServiceError, ServiceResult};

fn check_handoff_proxy(driver: &dyn HarnessDriver, agent: Option<&str>) -> ServiceResult<()> {
    if driver.required_account_proxy(agent).is_some() {
        return Err(ServiceError::unsupported(
            super::endpoint::REQUIRED_PROXY_UNSUPPORTED,
        ));
    }
    Ok(())
}

pub(super) fn checkpoint_pending_notice() -> Notice {
    Notice {
        severity: Severity::Info,
        code: "handoff_checkpoint_pending".into(),
        message: "The handoff is still pending while the source checkpoint is unresolved. This turn uses the current harness.".into(),
        limit: None,
        compaction: None,
    }
}

/// A handoff edit applied to the row with the other row edits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum HandoffEdit {
    /// Replace any pending handoff with this one (boxed: every row patch
    /// carries this field). `inherits`: the pending force whose list this
    /// one keeps (a same-target edit without `covers`), checked and copied
    /// inside the serialized edit, never from an earlier read.
    Queue {
        pending: Box<PendingHandoff>,
        inherits: Option<ItemId>,
    },
    /// Drop the pending handoff.
    Cancel,
}

/// The refusal of a forced handoff while the harness reports more background
/// work than it lists: a park stops all of it, so it would stop work nobody
/// was shown (fail closed).
pub(super) fn truncated_conflict() -> ServiceError {
    ServiceError::conflict("more background tasks run than fleet can list; stop some or wait")
}

/// Most background tasks a refusal names: a whole report, so the person can
/// name every listed task from it (a truncated report refuses any force).
const NAMED_TASKS: usize = fleet_core::background::MAX_BACKGROUND_TASKS;

/// The refusal of a handoff that would stop background work its consent
/// does not name (owner answer Q8 B): how much work, by kind, how long the
/// oldest has run, each task's label and token, and how to go on. A force
/// names the tasks it stops by token (`covers`; the CLI's `--stop`, MCP's
/// `stop_tasks`), so the person confirms only the tasks listed here. Never
/// a task's description: one can hold a command line with credentials the
/// scrubber does not catch, and the refusal reaches the CLI, MCP and the
/// GUI's error banner.
///
/// `tasks` are the ones the consent does not name; `running` all the
/// session's tasks, which the refusal lists: a new force replaces the list,
/// so it must name every task to stop, not only the missing ones.
///
/// `forced`: the person already forced the handoff, and its consent does not
/// name these tasks (they started or changed since, or a task has no stable
/// run identity): they confirm again by token, or wait.
pub(super) fn background_conflict(
    tasks: &[BackgroundTask],
    running: &[BackgroundTask],
    forced: bool,
) -> ServiceError {
    let mut kinds: Vec<(&str, usize)> = Vec::new();
    for task in tasks {
        match kinds.iter_mut().find(|(k, _)| *k == task.kind.as_str()) {
            Some((_, n)) => *n += 1,
            None => kinds.push((task.kind.as_str(), 1)),
        }
    }
    let parts: Vec<String> = kinds.iter().map(|(k, n)| format!("{n} {k}")).collect();
    let mut message = format!(
        "a harness handoff would stop {} background task{} of this session ({})",
        tasks.len(),
        if tasks.len() == 1 { "" } else { "s" },
        parts.join(", ")
    );
    if let Some(oldest) = tasks.iter().map(|t| t.started_at).min() {
        let minutes = Timestamp::now().since(oldest).as_secs() / 60;
        let _ = write!(message, "; the oldest has run for {minutes} min");
    }
    let named: Vec<String> = running
        .iter()
        .take(NAMED_TASKS)
        .map(|t| match t.token {
            Some(token) => format!("{} (token {token})", t.stop_label()),
            None => format!("{} (no token yet)", t.stop_label()),
        })
        .collect();
    let _ = write!(message, ". Running tasks: {}", named.join("; "));
    if running.len() > NAMED_TASKS {
        let _ = write!(message, "; and {} more", running.len() - NAMED_TASKS);
    }
    if forced {
        message.push_str(
            ". Your force does not name these tasks (they started or changed since \
             you confirmed, or a task has no stable run identity): refresh the \
             session and confirm the handoff again by naming the token of every \
             running task to stop (CLI: --stop <token>; MCP: stop_tasks), or wait \
             for the task to finish",
        );
    } else {
        message.push_str(
            ". Wait until they end, or cancel the handoff. Only the person can stop \
             them: with force and the token of every running task (CLI: --stop \
             <token>; MCP: stop_tasks)",
        );
    }
    ServiceError::conflict(message)
}

impl HandoffEdit {
    /// The refusal this edit meets on `row`, if any: queued without force
    /// while the live harness has background work, or forced while it
    /// reports more work than it lists (`truncated`).
    pub(super) fn check(&self, row: &Session, truncated: bool) -> ServiceResult<()> {
        // Invariant 2: while the pending record's own apply is in flight
        // (`applying` names it), it is not replaced; a cancel still goes.
        if matches!(self, Self::Queue { .. })
            && let Some(state) = row.handoff.as_deref()
            && state
                .pending
                .as_ref()
                .is_some_and(|p| state.applying == Some(p.id))
        {
            return Err(ServiceError::conflict(
                "the pending handoff is being applied; cancel it, or change it once it settles",
            ));
        }
        // An interrupted attempt whose stopped work is not told yet: the
        // next turn rolls it back (or takes the way back) and tells it;
        // until then no new handoff can take that work as its own.
        if matches!(self, Self::Queue { .. })
            && let Some(state) = row.handoff.as_deref()
            && state.applying.is_some()
            && !state.stopped.is_empty()
        {
            return Err(ServiceError::conflict(
                "an interrupted handoff still has to tell the work it stopped; send a message first, then queue the handoff again",
            ));
        }
        // A kept list belongs to the pending force it was read from: a
        // cancel or retarget since then withdrew that consent.
        if let Self::Queue {
            pending,
            inherits: Some(from),
        } = self
            && pending.harness != row.harness
            && !row
                .handoff
                .as_ref()
                .and_then(|h| h.pending.as_ref())
                .is_some_and(|p| p.id == *from && p.force && p.harness == pending.harness)
        {
            return Err(ServiceError::conflict(
                "the forced handoff changed since this request read it; name the tasks to stop again (CLI: --stop <token>; MCP: stop_tasks)",
            ));
        }
        match self {
            Self::Queue { pending, .. } if pending.harness == row.harness => Ok(()),
            Self::Queue { pending, .. } if pending.force && truncated => Err(truncated_conflict()),
            Self::Queue { pending, .. } => {
                // Without force any work refuses; with it, work the person was
                // not shown (it started while they decided) refuses too.
                let uncovered: Vec<_> = row
                    .background
                    .iter()
                    .filter(|t| !pending.covers_task(t))
                    .cloned()
                    .collect();
                if uncovered.is_empty() {
                    Ok(())
                } else {
                    Err(background_conflict(
                        &uncovered,
                        &row.background,
                        pending.force,
                    ))
                }
            }
            Self::Cancel => Ok(()),
        }
    }

    /// Applies the edit; `true` when it changed the row.
    pub(super) fn apply(&self, row: &mut Session) -> bool {
        let changed = match self {
            // The harness changed since the request was checked (a handoff
            // committed meanwhile): a pick of the current harness cancels.
            Self::Queue { pending, .. } if pending.harness == row.harness => row
                .handoff
                .as_mut()
                .is_some_and(|h| h.pending.take().is_some()),
            Self::Queue { pending, inherits } => {
                let mut next = (**pending).clone();
                // The list of the record `check` matched, as the row holds
                // it now.
                if let Some(kept) = inherits.and_then(|from| {
                    row.handoff
                        .as_ref()
                        .and_then(|h| h.pending.as_ref())
                        .filter(|p| p.id == from)
                        .map(|p| p.covers.clone())
                }) {
                    next.covers = kept;
                }
                row.handoff.get_or_insert_with(Box::default).pending = Some(next);
                true
            }
            Self::Cancel => row
                .handoff
                .as_mut()
                .is_some_and(|h| h.pending.take().is_some()),
        };
        if changed && let Some(state) = row.handoff.as_mut() {
            state.rev += 1;
        }
        if fleet_core::handoff::is_absent(&row.handoff) {
            row.handoff = None;
        }
        changed
    }
}

/// What the caller gets when an apply fails: the fixed code's words (as the
/// transcript shows), with the error's class and retry hint; never the
/// error's own text (a harness's diagnostics, a secret's location). Log only
/// the refusal class. Fleet's own history instructions are safe to return.
pub(super) fn handoff_refusal(error: &ServiceError, code: HandoffFailure) -> ServiceError {
    if error.unsent_cause == Some(crate::error::UnsentCause::HistoryUnavailable) {
        return error.clone();
    }
    let mut refusal = ServiceError::new(
        error.code,
        format!("the harness handoff did not apply: {}", code.message()),
    );
    refusal.retry_after_ms = error.retry_after_ms;
    refusal.unsent_cause = error.unsent_cause;
    refusal.not_sent()
}

/// The failure code of an error that ended a handoff attempt.
pub(super) fn failure_code(error: &ServiceError, resumed: bool) -> HandoffFailure {
    use fleet_protocol::error::ErrorCode;
    match error.code {
        ErrorCode::Unauthorized => HandoffFailure::SignIn,
        _ if error.unsent_cause == Some(crate::error::UnsentCause::HistoryUnavailable) => {
            HandoffFailure::Open
        }
        // The harness's own open failed while it resumed the earlier
        // conversation (also as unsupported or timed out).
        _ if resumed && error.harness_open => HandoffFailure::Resume,
        ErrorCode::Unsupported => HandoffFailure::Unavailable,
        // A setup error (sign-in, endpoint, admission) is not a failed
        // resume: the earlier conversation is kept.
        ErrorCode::Timeout | ErrorCode::ResourceExhausted => HandoffFailure::Admission,
        _ => HandoffFailure::Open,
    }
}

impl Env {
    pub(super) async fn handoff_transcript_notice(&self, id: SessionId) -> Option<Notice> {
        let message = match self
            .store()
            .read(move |conn| fleet_store::forks::handoff_transcript_gap(conn, id))
            .await
        {
            Ok(None) => return None,
            Ok(Some(Some(turn))) => format!(
                "The handoff used Fleet's transcript, which may be missing records for turn {turn}."
            ),
            Ok(Some(None)) => {
                "The handoff used Fleet's transcript, which may be missing records outside a turn."
                    .to_owned()
            }
            Err(error) => {
                tracing::warn!(session = %id, %error, "could not read the handoff transcript gap");
                "The handoff used Fleet's transcript, but Fleet could not verify its completeness."
                    .to_owned()
            }
        };
        Some(Notice {
            severity: Severity::Warning,
            code: "handoff_transcript_gap".into(),
            message,
            limit: None,
            compaction: None,
        })
    }

    /// `update_session_settings` with `handoff`: queues or cancels a harness
    /// handoff. With `queue`, `model` and `reasoning_effort` are the new
    /// harness's. Picking the session's current harness cancels. A session
    /// with background work is refused unless `force` (Q8 B); delegates and
    /// agents may queue (Q5, Q9).
    pub(super) async fn queue_handoff(
        self: &Arc<Self>,
        id: SessionId,
        change: HandoffChange,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        (by_person, may_force, origin): (bool, bool, OpenOrigin),
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<Session> {
        self.check_open()?;
        if matches!(change, HandoffChange::Queue { force: true, .. }) && !may_force {
            return Err(ServiceError::new(
                fleet_protocol::ErrorCode::Unauthorized,
                "only the person may stop a session's background work (force)",
            ));
        }
        let row = self.get_session(id).await?;
        let edit = match change {
            HandoffChange::Cancel => {
                if !(model.is_keep() && reasoning_effort.is_keep()) {
                    return Err(ServiceError::invalid(
                        "cancelling a handoff takes no `model` or `reasoning_effort`",
                    ));
                }
                HandoffEdit::Cancel
            }
            HandoffChange::Queue {
                mut harness,
                force,
                covers: shown,
            } => {
                let driver = self.driver_for(harness.kind)?;
                super::endpoint::resolve_agent(&mut harness, &*driver);
                if harness == row.harness {
                    HandoffEdit::Cancel
                } else {
                    check_handoff_proxy(&*driver, harness.agent.as_deref())?;
                    self.check_harness_launch(&harness, origin)?;
                    if let SessionState::Failed { reason } = &row.state {
                        return Err(ServiceError::conflict(format!(
                            "session {id} failed: {reason}"
                        )));
                    }
                    let caps = driver.capabilities(harness.agent.as_deref());
                    // The new harness runs the mode fleet authorized; a
                    // handoff never raises it (#182).
                    let mode = row.authorized_mode.unwrap_or(row.permission_mode);
                    if let Some(problem) =
                        super::settings::mode_problem(&caps.permission_modes, None, mode)
                    {
                        return Err(ServiceError::invalid(problem));
                    }
                    let model = match super::settings::tidy(model) {
                        Change::Set(m) => {
                            super::settings::check_setting("model", &m)?;
                            if !caps.model_select {
                                return Err(ServiceError::unsupported(
                                    "the new harness cannot choose a model",
                                ));
                            }
                            Some(m)
                        }
                        Change::Reset | Change::Keep => None,
                    };
                    let reasoning_effort = match super::settings::tidy(reasoning_effort) {
                        Change::Set(e) => {
                            super::settings::check_setting("reasoning effort", &e)?;
                            if !caps.reasoning_effort {
                                return Err(ServiceError::unsupported(
                                    "the new harness cannot set a reasoning effort",
                                ));
                            }
                            super::settings::check_effort(
                                &*driver,
                                &harness,
                                None,
                                model.as_deref(),
                                &e,
                            )
                            .await?;
                            Some(e)
                        }
                        Change::Reset | Change::Keep => None,
                    };
                    // The person's force covers exactly the tasks they named
                    // (`covers`: the tokens they were shown). Without it, an
                    // edit of the same forced target (a model or effort
                    // change) keeps the list they accepted; any other force
                    // names nothing, so running work refuses it. The daemon
                    // never adds a task, and a retarget never takes an
                    // earlier list.
                    let kept = row
                        .handoff
                        .as_ref()
                        .and_then(|h| h.pending.as_ref())
                        .filter(|p| p.force && p.harness == harness)
                        .map(|p| (p.id, p.covers.clone()));
                    // By token: a shown task replaced since (a reused id) has
                    // another token, so it is not covered. A kept list is
                    // bound to its record: the serialized edit checks that
                    // record is still the pending one (`inherits`).
                    let (covers, inherits) = match (force, shown, kept) {
                        (true, Some(shown), _) => (shown, None),
                        (true, None, Some((from, kept))) => (kept, Some(from)),
                        // A force without a list is an edit of a pending
                        // force (every client sends a list for a new one):
                        // with none left to edit (a cancel or a retarget
                        // came first), it is refused, never queued as a
                        // fresh force that brings the handoff back.
                        (true, None, None) => {
                            return Err(ServiceError::conflict(
                                "the forced handoff this edit changes is no longer pending; queue it again",
                            ));
                        }
                        // No force: no task.
                        (false, _, _) => (Vec::new(), None),
                    };
                    #[cfg(feature = "test-support")]
                    if inherits.is_some() {
                        self.handoff_inherit_pause.pause(id).await;
                    }
                    HandoffEdit::Queue {
                        pending: Box::new(PendingHandoff {
                            id: ItemId::new(),
                            harness,
                            model,
                            reasoning_effort,
                            force,
                            covers,
                            requested_at: Timestamp::now(),
                        }),
                        inherits,
                    }
                }
            }
        };
        // The caller's reach is checked again where the row changes, after
        // any wait for the actor or the slot.
        self.edit_row_from(
            id,
            &RowPatch {
                handoff: Some(edit),
                by_person,
                ..RowPatch::default()
            },
            guard,
            Some(origin),
        )
        .await
    }
}

/// Who may stop a session's background work with a handoff (`force`):
/// only the daemon-verified person. An agent never may: a background record
/// carries no initiator, so no agent can prove it started all of it.
#[must_use]
pub fn may_force(caller: &crate::ctx::Caller, _session: SessionId) -> bool {
    matches!(caller, crate::ctx::Caller::Person)
}

/// Whether a turn applies a pending handoff: a turn of a person or an agent,
/// also with `if_state` (checked before the park). A scheduled send, a
/// delegate's report, a message from a phone or Slack, a usage-limit retry
/// and a restart continuation (held reports first) run on the current
/// harness and leave the handoff pending. A conditional send stays there too
/// while background work or the launch rule of either harness stops the handoff
/// (a parked session asks only for the new one).
pub(super) fn may_hand_off(
    provenance: &fleet_core::event::Provenance,
    restart_or_retry: bool,
    scheduled: bool,
) -> bool {
    matches!(
        provenance,
        fleet_core::event::Provenance::Human | fleet_core::event::Provenance::Agent { .. }
    ) && !restart_or_retry
        && !scheduled
}

/// What an open that applies a handoff carries: the durable row as it stays
/// until the new harness is open, and what the actor writes at the commit.
pub(super) struct HandoffOpen {
    /// The row with the old harness and its native ref. The open's `Starting`
    /// and failure writes use it; only the committed row names the target.
    pub(super) durable: Session,
    /// The record being applied.
    pub(super) pending: PendingHandoff,
    /// The target resumes its earlier conversation (Q7 B).
    pub(super) resumed: bool,
    pub(super) archived_acp: Option<(fleet_core::ItemId, fleet_core::acp_lifecycle::NativeBinding)>,
    /// The transition item the commit writes with the target row; `None`
    /// when it is stored already (the way back after a failed open).
    pub(super) item: Option<fleet_core::event::Item>,
    /// The way back of a failed or interrupted apply (W in the apply
    /// table): a failure of its open is not a handoff failure.
    pub(super) way_back: bool,
    /// The background work the apply stopped, for the first send's header.
    pub(super) impacted: Vec<fleet_core::handoff::StoppedTask>,
    /// The source-use slot a compaction takes, held from the build to the
    /// commit so no fork pairs the old harness with the new native ref;
    /// released before the first turn (a guarded ACP model check takes it).
    pub(super) hold: Option<super::source_use::SourceHold>,
}

pub(super) struct HandoffTarget {
    target: Session,
    pending: PendingHandoff,
    resume: bool,
    journaled: bool,
}

/// The header facts of a handoff context.
pub(super) struct ContextFor<'a> {
    pub(super) session: SessionId,
    pub(super) from: &'a fleet_core::model::HarnessRef,
    pub(super) to: &'a fleet_core::model::HarnessRef,
    /// A return: the transition item that left the target (its earlier
    /// conversation resumes, so only the items after it are sent).
    pub(super) since: Option<ItemId>,
    pub(super) impacted: &'a [fleet_core::handoff::StoppedTask],
}

impl Env {
    /// The handoff context (`sessions::replay`) for `what`, from the store,
    /// through bounded store walks.
    pub(super) async fn handoff_context(
        &self,
        what: &ContextFor<'_>,
    ) -> ServiceResult<super::replay::Context> {
        #[cfg(feature = "test-support")]
        if self
            .fail_handoff_context
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(ServiceError::internal("injected handoff context failure"));
        }
        let id = what.session;
        // A return's cutoff, by its `seq` alone. A cutoff that is gone fails
        // closed: never the full history to a conversation that has most of it.
        let since = match what.since {
            Some(item) => Some(
                self.store()
                    .read(move |c| fleet_store::items::seq_of(c, id, item))
                    .await?
                    .ok_or_else(|| {
                        ServiceError::conflict("the point the earlier conversation left is gone")
                    })?,
            ),
            None => None,
        };
        let budget = super::replay::budget(self.deps.config.limits.tuning().handoff_context_bytes);
        let (scan, gap, budget) = self
            .store()
            .read(move |c| {
                let gap = super::transcript_gap(c, id)?;
                let budget = if gap {
                    budget.saturating_sub(super::TRANSCRIPT_GAP_NOTICE.len() + 2)
                } else {
                    budget
                };
                let scan = super::replay::scan(
                    &mut super::replay::StoreSource {
                        walk: |range, newest_first, limits, visit: &mut dyn FnMut(_, _) -> bool| {
                            fleet_store::items::walk(c, id, range, newest_first, limits, visit)
                        },
                        recorded: |echo| fleet_store::items::input_recorded(c, id, echo),
                    },
                    since,
                    budget,
                )?;
                Ok((scan, gap, budget))
            })
            .await?;
        let header = super::replay::Header {
            from: what.from,
            to: what.to,
            resumed: what.since.is_some(),
            impacted: what.impacted,
        };
        let mut context = super::replay::compose(&header, &scan, budget);
        if gap {
            context.text.insert_str(0, "\n\n");
            context.text.insert_str(0, super::TRANSCRIPT_GAP_NOTICE);
        }
        Ok(context)
    }

    pub(super) async fn handoff_target(
        &self,
        row: &Session,
        attachments: bool,
    ) -> Result<HandoffTarget, (ServiceError, HandoffFailure)> {
        let pending = row
            .handoff
            .as_ref()
            .and_then(|h| h.pending.clone())
            .ok_or_else(|| {
                (
                    ServiceError::conflict("the pending handoff was cancelled"),
                    HandoffFailure::Other,
                )
            })?;
        let mut harness = pending.harness.clone();
        let driver = self
            .driver_for(harness.kind)
            .map_err(|e| (e, HandoffFailure::Unavailable))?;
        super::endpoint::resolve_agent(&mut harness, &*driver);
        check_handoff_proxy(&*driver, harness.agent.as_deref())
            .map_err(|error| (error, HandoffFailure::Unavailable))?;
        let caps = driver.capabilities(harness.agent.as_deref());
        if row.endpoint.is_some()
            && harness.kind == HarnessKind::Acp
            && harness.agent.as_deref() == Some("ri")
            && caps.permission_modes.as_slice() == [PermissionMode::FullAccess]
        {
            return Err((
                ServiceError::invalid("ri handoff requires a replacement endpoint"),
                HandoffFailure::SignIn,
            ));
        }
        if attachments && !caps.attachments {
            return Err((
                ServiceError::unsupported("the new harness cannot take attached files"),
                HandoffFailure::Attachments,
            ));
        }
        let mut target = row.clone();
        target.harness = harness;
        target.select = target.select.filter(|choice| {
            matches!(**choice, DisableNativeSubagents(disabled) if disabled || caps.native_subagents)
        });
        target.model.clone_from(&pending.model);
        target
            .reasoning_effort
            .clone_from(&pending.reasoning_effort);
        // Fleet's authorized mode, never a mode a harness report raised
        // (#182); a hold described the old harness.
        target.permission_mode = row.authorized_mode.unwrap_or(row.permission_mode);
        target.authorized_mode = None;
        target.model_hold = None;
        if !caps.speed {
            target.speed = fleet_core::SessionSpeed::default();
        }
        // An explicit or unknown native choice stays native (Q6 A, and no
        // unknown intent moves history to a proxy); otherwise the endpoint is
        // kept when it serves the target, else the target's default applies.
        // An Antigravity (Gemini-routed) target keeps a native choice made
        // anywhere in the lineage: never the
        // proxy default.
        let lineage_native = crate::endpoints::is_antigravity(&target.harness)
            && self
                .native_sign_in_in_lineage(row)
                .await
                .map_err(|e| (e, HandoffFailure::SignIn))?;
        target.endpoint = match row.native_sign_in {
            Some(false) if lineage_native => None,
            Some(false) => {
                // Kept only when it suits the target; a profile that suits
                // but whose credential fails refuses the handoff, never sends
                // the history to another profile.
                let suits = match row.endpoint {
                    Some(endpoint) => self
                        .deps
                        .endpoints
                        .suits(endpoint, &target.harness)
                        .await
                        .map_err(|e| (e, HandoffFailure::SignIn))?
                        .then_some(endpoint),
                    None => None,
                };
                let kept = match suits {
                    Some(endpoint) => super::endpoint::prepare(
                        self,
                        Some(endpoint),
                        true,
                        &target.harness,
                        target.model.as_deref(),
                    )
                    .await
                    .map_err(|e| (e, HandoffFailure::SignIn))?
                    .map(|p| p.id()),
                    None => None,
                };
                match kept {
                    Some(endpoint) => Some(endpoint),
                    None => super::endpoint::prepare(
                        self,
                        None,
                        false,
                        &target.harness,
                        target.model.as_deref(),
                    )
                    .await
                    .map_err(|e| (e, HandoffFailure::SignIn))?
                    .map(|p| p.id()),
                }
            }
            _ => None,
        };
        Ok(HandoffTarget {
            target,
            pending,
            resume: caps.resume,
            journaled: driver.uses_acp_journal(),
        })
    }

    /// Builds the target row and the history owed on its first turn.
    pub(super) async fn prepare_handoff(
        &self,
        row: &Session,
        input: &fleet_core::event::TurnInput,
    ) -> Result<(Session, HandoffOpen), (ServiceError, HandoffFailure)> {
        let HandoffTarget {
            mut target,
            pending,
            resume,
            journaled,
        } = self
            .handoff_target(row, !input.attachments.is_empty())
            .await?;
        let mut state = row.handoff.as_deref().cloned().unwrap_or_default();
        let archived_acp = if journaled
            && let Some(earlier) = state
                .earlier_for(&target.harness)
                .filter(|entry| entry.native.id.is_some())
        {
            let refused = || {
                (
                ServiceError::conflict("cannot resume the archived ACP conversation with its saved adapter and route").not_sent(),
                HandoffFailure::Resume,
            )
            };
            if !resume || earlier.endpoint != target.endpoint {
                return Err(refused());
            }
            let left_at = earlier.left_at;
            let key = fleet_core::acp_lifecycle::NativeKey::for_ref(&earlier.native, None)
                .filter(|key| Some(key.namespace.agent.as_str()) == target.harness.agent.as_deref())
                .ok_or_else(refused)?;
            let id = row.id;
            let proof = self
                .store()
                .read(move |conn| {
                    let snapshot = conn.unchecked_transaction()?;
                    fleet_store::acp_lifecycle::archived_handoff_binding(
                        &snapshot, id, left_at, &key,
                    )
                })
                .await
                .map_err(|_| refused())?
                .filter(|proof| proof.endpoint == target.endpoint)
                .ok_or_else(refused)?;
            Some((left_at, proof))
        } else {
            None
        };
        // Without a native id, or on a target that cannot resume, there is
        // nothing to resume: a fresh open, which needs the full history, not
        // a return's tail.
        let earlier = state
            .earlier_for(&target.harness)
            .filter(|e| resume && e.endpoint == target.endpoint && e.native.id.is_some())
            .cloned();
        let resumed = earlier.is_some();
        target.native = earlier
            .as_ref()
            .map(|e| e.native.clone())
            .unwrap_or_default();
        state.pending = None;
        state.rev += 1;
        state.applying = None;
        // Listed by this transition from now on.
        state.stopped.clear();
        state.due_sent = None;
        state.due = Some(pending.id);
        state.earlier.retain(|e| e.harness != row.harness);
        state
            .earlier
            .push(fleet_core::handoff::EarlierConversation {
                harness: row.harness.clone(),
                native: row.native.clone(),
                endpoint: row.endpoint,
                left_at: pending.id,
            });
        while state.earlier.len() > fleet_core::handoff::MAX_EARLIER {
            state.earlier.remove(0);
        }
        target.handoff = Some(Box::new(state));
        // The work this apply's park stopped, stored with it (`applying`);
        // a list another attempt left never counts.
        let stopped: Vec<fleet_core::handoff::StoppedTask> = row
            .handoff
            .as_ref()
            .filter(|h| h.applying == Some(pending.id))
            .map(|h| h.stopped.clone())
            .unwrap_or_default();
        let context = self
            .handoff_context(&ContextFor {
                session: row.id,
                from: &row.harness,
                to: &target.harness,
                since: earlier.as_ref().map(|e| e.left_at),
                impacted: &stopped,
            })
            .await
            .map_err(|error| {
                let code = if archived_acp.is_some() {
                    HandoffFailure::Resume
                } else {
                    HandoffFailure::Other
                };
                (error, code)
            })?;
        let item = fleet_core::event::Item {
            created_at: None,
            source: None,
            id: pending.id,
            turn: None,
            parent: None,
            native_id: None,
            order: None,
            body: fleet_core::event::ItemBody::HarnessTransition(Box::new(
                fleet_core::handoff::HarnessTransition {
                    at: Timestamp::now(),
                    from: row.harness.clone(),
                    from_model: row.model.clone(),
                    to: target.harness.clone(),
                    to_model: target.model.clone(),
                    context_bytes: context.text.len() as u64,
                    items_sent: context.items_sent,
                    items_omitted: context.items_omitted,
                    from_native: row.native.id.clone(),
                    resumed,
                    // Kind, id and start time only: a description can hold a
                    // command line with credentials, and the transcript keeps it.
                    impacted: stopped.clone(),
                    rebuilt: false,
                    outcome: fleet_core::handoff::TransitionOutcome::Applied,
                },
            )),
            hosted_message_id: None,
        };
        Ok((
            target,
            HandoffOpen {
                durable: row.clone(),
                pending,
                resumed,
                archived_acp,
                item: Some(item),
                way_back: false,
                impacted: stopped,
                hold: None,
            },
        ))
    }

    /// Whether `row`'s harness can resume its conversation (R in the apply
    /// table); one that cannot (N) takes the way back after a failed or
    /// interrupted apply.
    pub(super) fn resumes(&self, row: &Session) -> bool {
        row.native.id.is_some()
            && self
                .driver_for(row.harness.kind)
                .is_ok_and(|d| d.capabilities(row.harness.agent.as_deref()).resume)
    }

    /// The way back (W in the apply table) of the row `row`, whose apply
    /// failed or was interrupted (`applying`) and whose harness cannot
    /// resume: the same harness opens fresh, and the first turn (`input`)
    /// carries the full-history context from the same builder (confirmed
    /// send records only). `due` names the transition that marks it; the
    /// commit writes that item when the failed open did not.
    pub(super) async fn prepare_way_back(
        &self,
        row: &Session,
        applying: ItemId,
    ) -> ServiceResult<(Session, HandoffOpen)> {
        let id = row.id;
        let stored = self
            .store()
            .read(move |c| fleet_store::items::seq_of(c, id, applying))
            .await?
            .is_some();
        // Only the attempt that `applying` names: a handoff queued after it
        // stays queued.
        let pending = row
            .handoff
            .as_ref()
            .and_then(|h| h.pending.clone())
            .filter(|p| p.id == applying);
        let stopped = row
            .handoff
            .as_ref()
            .map(|h| h.stopped.clone())
            .unwrap_or_default();
        let item = (!stored).then(|| fleet_core::event::Item {
            created_at: None,
            source: None,
            id: applying,
            turn: None,
            parent: None,
            native_id: None,
            order: None,
            body: fleet_core::event::ItemBody::HarnessTransition(Box::new(
                fleet_core::handoff::HarnessTransition {
                    at: Timestamp::now(),
                    from: row.harness.clone(),
                    from_model: row.model.clone(),
                    to: pending
                        .as_ref()
                        .map_or_else(|| row.harness.clone(), |p| p.harness.clone()),
                    to_model: pending.as_ref().and_then(|p| p.model.clone()),
                    context_bytes: 0,
                    items_sent: 0,
                    items_omitted: None,
                    from_native: row.native.id.clone(),
                    resumed: false,
                    impacted: stopped,
                    rebuilt: true,
                    outcome: fleet_core::handoff::TransitionOutcome::Failed {
                        code: HandoffFailure::Interrupted,
                    },
                },
            )),
            hosted_message_id: None,
        });
        let mut target = row.clone();
        target.native = fleet_core::model::NativeRef::default();
        let mut state = row.handoff.as_deref().cloned().unwrap_or_default();
        if state.pending.as_ref().is_some_and(|p| p.id == applying) {
            state.pending = None;
            state.rev += 1;
        }
        state.applying = None;
        state.stopped.clear();
        state.due_sent = None;
        state.due = Some(applying);
        state.earlier.retain(|e| e.harness != row.harness);
        target.handoff = Some(Box::new(state));
        // Not a handoff of its own: the record is only what the open needs.
        let pending = pending.unwrap_or(PendingHandoff {
            id: applying,
            harness: row.harness.clone(),
            model: row.model.clone(),
            reasoning_effort: row.reasoning_effort.clone(),
            force: false,
            covers: Vec::new(),
            requested_at: Timestamp::now(),
        });
        Ok((
            target,
            HandoffOpen {
                durable: row.clone(),
                pending,
                resumed: false,
                archived_acp: None,
                item,
                way_back: true,
                impacted: Vec::new(),
                hold: None,
            },
        ))
    }

    /// Records a handoff that did not open (owner answer Q3 A): the row keeps
    /// the old harness and loses the pending record (and, when the agent said
    /// that the earlier conversation does not exist, that conversation, so the
    /// next try starts fresh), and the transcript gets a failed transition with a
    /// fixed code. The raw error goes to the log only. The caller holds the
    /// session's claim (`claimed`), or it is retaken here; an actor that owns
    /// the session by then owns its row, and only the marker is written.
    #[expect(
        clippy::too_many_arguments,
        reason = "one call shape for three failure sites"
    )]
    pub(super) async fn handoff_failed(
        self: &Arc<Self>,
        id: SessionId,
        pending: &PendingHandoff,
        resumed: bool,
        code: HandoffFailure,
        error: &ServiceError,
        stopped: &[fleet_core::handoff::StoppedTask],
        claimed: bool,
    ) {
        // The code only: the error's own text can name a secret's location.
        tracing::warn!(session = %id, ?code, class = ?error.code, "harness handoff did not open");
        // The row write below is a read-modify-write: serialized with the
        // session's other writes by its claim.
        let claim = if claimed {
            None
        } else {
            // Refused when an actor owns the session now (or the wait ran out).
            Some(self.claim_cold(id, "").await.ok())
        };
        let owns_row = claim.as_ref().is_none_or(Option::is_some);
        let result: ServiceResult<()> = async {
            let mut row = self.load(id).await?;
            let from = row.harness.clone();
            let from_model = row.model.clone();
            let item_id = ItemId::new();
            // The work this attempt's park stopped: stored with it on the row
            // when the apply failed before the open took it.
            let mut stopped = stopped.to_vec();
            if stopped.is_empty()
                && let Some(state) = row.handoff.as_ref()
                && state.applying == Some(pending.id)
            {
                stopped.clone_from(&state.stopped);
            }
            // An old harness that cannot resume takes the way back on the next
            // turn (W): `applying` then names this item, its visible marker.
            let rebuilt = !self.resumes(&row);
            let mut row_changed = false;
            if owns_row
                && let Some(state) = row.handoff.as_mut()
                && state.pending.as_ref().is_some_and(|p| p.id == pending.id)
            {
                state.pending = None;
                state.rev += 1;
                state.applying = rebuilt.then_some(item_id);
                // Listed by this failed transition.
                state.stopped.clear();
                if resumed && error.resume_reply == Some(&crate::error::SESSION_GONE) {
                    state.earlier.retain(|e| e.harness != pending.harness);
                }
                if fleet_core::handoff::is_absent(&row.handoff) {
                    row.handoff = None;
                }
                row_changed = true;
            }
            let item = fleet_core::event::Item {
                created_at: None,
                source: None,
                id: item_id,
                turn: None,
                parent: None,
                native_id: None,
                order: None,
                body: fleet_core::event::ItemBody::HarnessTransition(Box::new(
                    fleet_core::handoff::HarnessTransition {
                        at: Timestamp::now(),
                        from,
                        from_model,
                        to: pending.harness.clone(),
                        to_model: pending.model.clone(),
                        context_bytes: 0,
                        items_sent: 0,
                        items_omitted: None,
                        from_native: None,
                        resumed,
                        impacted: stopped.clone(),
                        rebuilt,
                        outcome: fleet_core::handoff::TransitionOutcome::Failed { code },
                    },
                )),
                hosted_message_id: None,
            };
            // Rule B: the failed-open row and its marker in one write.
            let mut cmds = Vec::new();
            if row_changed {
                cmds.push(fleet_store::WriteCmd::UpsertSession(row.clone()));
            }
            cmds.push(fleet_store::WriteCmd::UpsertItem {
                session: id,
                item: item.clone(),
            });
            self.store()
                .write(fleet_store::WriteCmd::Batch(cmds))
                .await?;
            if row_changed {
                self.bus()
                    .publish(fleet_protocol::EventBody::SessionUpserted(row.clone()));
            }
            let floor = self
                .store()
                .read(move |conn| fleet_store::sessions::event_seq_floor(conn, id))
                .await?;
            let mut emitter = super::actor::Emitter::seeded(
                self.bus().clone(),
                id,
                row.project_id,
                floor,
                Timestamp::now(),
            );
            emitter.emit(fleet_core::EventKind::ItemUpserted { item });
            self.store()
                .write(fleet_store::WriteCmd::SetSessionEventSeq {
                    session: id,
                    seq: emitter.seq(),
                })
                .await?;
            Ok(())
        }
        .await;
        if let Err(e) = result {
            tracing::warn!(session = %id, error = %e, "recording a failed harness handoff failed");
        }
    }
}

/// Whether `input` already starts with a handoff context: fleet's own first
/// block (an origin a client cannot set) that opens with the context mark. A
/// retried turn (a cold reopen) carries it already and must not get another.
pub(super) fn has_context(input: &fleet_core::event::TurnInput) -> bool {
    !input.meta.checks_text_references(0)
        && input.meta.origins().first() == Some(&fleet_core::handoff::InputOrigin::Fleet)
        && matches!(input.content.first(), Some(fleet_core::event::ContentBlock::Text { text })
            if text.starts_with(super::replay::MARK))
}

/// Rule A of the apply table: makes `input` carry exactly the context
/// `context` (none when `None`). A context block saved earlier (a cold
/// retry) is never trusted: it is taken out first, with its origin, and
/// every rider's block index moves back with it.
pub(super) fn apply_context(
    input: &mut fleet_core::event::TurnInput,
    riders: &mut [super::TurnRider],
    context: Option<String>,
) {
    if has_context(input) {
        input.content.remove(0);
        input.meta.remove_origin(0);
        for rider in riders.iter_mut() {
            rider.block = rider.block.saturating_sub(1);
        }
    }
    if let Some(text) = context {
        put_context(input, riders, text);
    }
}

/// Puts the handoff context in front of `input` as fleet's text, and moves
/// each rider's block index past it, so a rider whose guard refuses still
/// removes its own block (a denied held mail never reaches the harness).
pub(super) fn put_context(
    input: &mut fleet_core::event::TurnInput,
    riders: &mut [super::TurnRider],
    text: String,
) {
    input
        .content
        .insert(0, fleet_core::event::ContentBlock::Text { text });
    mark_context_fleet(input);
    for rider in riders {
        rider.block += 1;
    }
}

/// The handoff context just put in front of `input` is fleet's text: its
/// send record shows a marker, so a later handoff never replays an earlier
/// context as anyone's words. The input's own blocks keep their origins (the
/// ones not tagged take the send's default at the dispatch).
pub(super) fn mark_context_fleet(input: &mut fleet_core::event::TurnInput) {
    let mut origins = input.meta.origins().to_vec();
    origins.insert(0, fleet_core::handoff::InputOrigin::Fleet);
    input.meta.prepend_generated(1);
    input.meta.set_origins(origins);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use fleet_core::event::{ContentBlock, TurnInput};
    use fleet_core::handoff::InputOrigin;

    use super::{
        HandoffEdit, apply_context, background_conflict, failure_code, has_context, may_force,
        put_context,
    };
    use crate::sessions::TurnRider;

    #[test]
    fn run3_handoff_preserves_fleet_preflight_errors() {
        use crate::error::ServiceError;
        use crate::sessions::ops::{check_state, cold_open_refusal};
        use fleet_core::SessionId;
        use fleet_protocol::error::{ProtoError, RetryHolder};
        use fleet_protocol::request::{SendOptions, SessionStateKind};

        let id = SessionId::new();
        let options = SendOptions {
            if_state: Some(vec![SessionStateKind::Idle]),
            ..Default::default()
        };
        let state = check_state(id, SessionStateKind::Parked, Some(&options)).unwrap_err();
        let mut person = ServiceError::conflict("the session is reserved for person").not_sent();
        person.retry_after_ms = Some(1_000);
        person.holder = Some(RetryHolder::Person);
        let unsupported = ServiceError::unsupported("unsupported option")
            .with_unsupported_feature("send_turn.options");
        for error in [state, person, unsupported] {
            let refused = cold_open_refusal(id, true, error.clone());
            assert_eq!(refused.not_sent, error.not_sent);
            assert_eq!(ProtoError::from(refused), ProtoError::from(error));
        }
        let adapter = ServiceError::unsupported("synthetic adapter diagnostic");
        let refused = cold_open_refusal(id, true, adapter);
        assert_eq!(
            refused.message,
            format!(
                "the harness handoff did not apply: {}",
                fleet_core::handoff::HandoffFailure::Unavailable.message()
            )
        );
    }

    /// A retried turn (a cold reopen) already starts with the context, as
    /// fleet's own block: it is not given another. A person's message that
    /// opens with the same words is not a context.
    #[test]
    fn a_context_is_fleets_first_block_with_the_mark() {
        let mut retried = TurnInput::text("go on");
        put_context(
            &mut retried,
            &mut [],
            format!("{}history", crate::sessions::replay::MARK),
        );
        assert!(has_context(&retried));
        let mut typed = TurnInput::text(format!("{}not a context", crate::sessions::replay::MARK));
        typed.meta.set_origins(vec![InputOrigin::Person]);
        assert!(!has_context(&typed));
        assert!(!has_context(&TurnInput::text("go on")));
    }

    /// Rule A: a context block saved earlier (a cold retry that crossed a
    /// claim release) is taken out when the debt is settled, and replaced,
    /// never doubled, when it is still owed; riders follow either way.
    #[test]
    fn a_saved_context_follows_the_debt_as_it_is_now() {
        let saved = || {
            let mut input = TurnInput {
                content: vec![
                    ContentBlock::Text {
                        text: "go on".into(),
                    },
                    ContentBlock::Text {
                        text: "held mail".into(),
                    },
                ],
                ..TurnInput::text("")
            };
            input
                .meta
                .set_origins(vec![InputOrigin::Person, InputOrigin::Mail]);
            let mut riders = vec![TurnRider {
                block: 1,
                guard: Arc::new(|| Box::pin(async { Ok(()) })),
            }];
            put_context(
                &mut input,
                &mut riders,
                format!("{}old", crate::sessions::replay::MARK),
            );
            (input, riders)
        };
        // Settled meanwhile: stripped.
        let (mut input, mut riders) = saved();
        apply_context(&mut input, &mut riders, None);
        assert!(!has_context(&input));
        assert_eq!(input.content.len(), 2);
        assert_eq!(riders[0].block, 1);
        assert_eq!(input.meta.origins()[1], InputOrigin::Mail);
        // Still owed: one current block, not two.
        let (mut input, mut riders) = saved();
        apply_context(
            &mut input,
            &mut riders,
            Some(format!("{}new", crate::sessions::replay::MARK)),
        );
        assert_eq!(input.content.len(), 3);
        assert!(matches!(&input.content[0], ContentBlock::Text { text } if text.ends_with("new")));
        assert_eq!(riders[0].block, 2);
    }

    /// Only the daemon-verified person may force a handoff over background
    /// work; no agent (its own either), unplaced caller or the daemon acting
    /// for a delegate may.
    #[test]
    fn only_the_person_may_force() {
        use crate::ctx::{Caller, Evidence, SessionCaller};
        let id = fleet_core::SessionId::new();
        let agent = |session| {
            Caller::Session(SessionCaller {
                session,
                harness: None,
                evidence: Evidence::Tree,
            })
        };
        assert!(may_force(&Caller::Person, id));
        assert!(!may_force(&agent(Some(id)), id), "not even its own agent");
        assert!(!may_force(&agent(Some(fleet_core::SessionId::new())), id));
        assert!(!may_force(&agent(None), id));
        assert!(!may_force(&Caller::Internal, id));
    }

    /// A queued pick of the harness the session now runs (a handoff committed
    /// while the request waited) cancels instead of handing off to itself.
    #[test]
    fn a_pick_of_the_current_harness_cancels_at_apply() {
        use fleet_core::handoff::{Handoff, PendingHandoff};
        use fleet_core::model::{HarnessKind, HarnessRef};
        let mut row = crate::sessions::tabs::tests::row();
        row.harness = HarnessRef::new(HarnessKind::Claude);
        let pending = |harness| PendingHandoff {
            id: fleet_core::ItemId::new(),
            harness,
            model: None,
            reasoning_effort: None,
            force: false,
            covers: Vec::new(),
            requested_at: fleet_core::Timestamp(0),
        };
        row.handoff = Some(Box::new(Handoff {
            pending: Some(pending(HarnessRef::new(HarnessKind::Codex))),
            ..Handoff::default()
        }));
        let edit = HandoffEdit::Queue {
            pending: Box::new(pending(HarnessRef::new(HarnessKind::Claude))),
            inherits: None,
        };
        assert!(edit.check(&row, false).is_ok());
        assert!(edit.apply(&mut row));
        assert!(row.handoff.as_ref().is_none_or(|h| h.pending.is_none()));
    }

    /// A setup error (sign-in, admission) on a return is not a failed
    /// resume: the earlier conversation is kept.
    #[test]
    fn only_a_failed_open_counts_as_a_failed_resume() {
        use fleet_core::handoff::HandoffFailure;
        let auth = crate::error::ServiceError::new(fleet_protocol::ErrorCode::Unauthorized, "x");
        assert_eq!(failure_code(&auth, true), HandoffFailure::SignIn);
        let setup = crate::error::ServiceError::unavailable("gateway");
        assert_eq!(failure_code(&setup, true), HandoffFailure::Open);
        let admission = crate::error::ServiceError::new(fleet_protocol::ErrorCode::Timeout, "x");
        assert_eq!(failure_code(&admission, true), HandoffFailure::Admission);
        for code in [
            fleet_protocol::ErrorCode::Unsupported,
            fleet_protocol::ErrorCode::Timeout,
        ] {
            let mut resume = crate::error::ServiceError::new(code, "x");
            resume.harness_open = true;
            assert_eq!(failure_code(&resume, true), HandoffFailure::Resume);
        }
        let mut open = crate::error::ServiceError::unavailable("x");
        open.harness_open = true;
        assert_eq!(failure_code(&open, true), HandoffFailure::Resume);
        assert_eq!(failure_code(&open, false), HandoffFailure::Open);
    }

    /// The refusal names how much work, never what it is: no description
    /// (it can hold a signed URL) reaches the CLI, MCP or the GUI banner.
    #[test]
    fn the_background_refusal_carries_no_description() {
        use fleet_core::background::{BackgroundKind, BackgroundTask};
        let mut shell = BackgroundTask::new("1", BackgroundKind::Shell, "fetch");
        shell.description = "curl https://example.invalid/x?X-Amz-Signature=fixture".into();
        let token = fleet_core::ItemId::new();
        shell.token = Some(token);
        let tasks = [
            shell,
            BackgroundTask::new("2", BackgroundKind::Agent, "Review the draft"),
        ];
        let text = background_conflict(&tasks, &tasks, false).to_string();
        assert!(
            text.contains("2 background tasks of this session (1 shell, 1 agent)"),
            "{text}"
        );
        // Each task by its label and token: the person confirms by naming
        // the tokens they were shown here.
        let label = format!("{} (token {token})", tasks[0].stop_label());
        assert!(text.contains(&label), "{text}");
        assert!(text.contains("agent 2, started"), "{text}");
        assert!(text.contains("(no token yet)"), "{text}");
        assert!(
            text.contains("--stop <token>") && text.contains("stop_tasks"),
            "{text}"
        );
        for leak in ["X-Amz-Signature", "curl", "Review the draft"] {
            assert!(!text.contains(leak), "{text}");
        }
        // Already forced: the consent does not name the work, so the person
        // confirms again by token (or waits).
        let forced = background_conflict(&tasks, &tasks, true).to_string();
        assert!(forced.contains("changed since you confirmed"), "{forced}");
        assert!(forced.contains("no stable run identity"), "{forced}");
        assert!(forced.contains("confirm the handoff again"), "{forced}");
        assert!(forced.contains("wait for the task to finish"), "{forced}");
        assert!(forced.contains(&label), "{forced}");
        assert!(forced.contains("--stop <token>"), "{forced}");
        for leak in ["X-Amz-Signature", "curl", "Review the draft"] {
            assert!(!forced.contains(leak), "{forced}");
        }
    }

    /// A held mail rides as its own block, and the rider's guard removes that
    /// block by index when it refuses. The context goes in front: the index
    /// must follow it, or a denied mail reaches the new harness while another
    /// block is removed.
    #[test]
    fn the_context_moves_each_riders_block_with_it() {
        let mut input = TurnInput {
            content: vec![
                ContentBlock::Text {
                    text: "the person's words".into(),
                },
                ContentBlock::Text {
                    text: "held mail".into(),
                },
            ],
            ..TurnInput::text("")
        };
        input
            .meta
            .set_origins(vec![InputOrigin::Person, InputOrigin::Mail]);
        let mut riders = vec![TurnRider {
            block: 1,
            guard: Arc::new(|| Box::pin(async { Ok(()) })),
        }];
        put_context(&mut input, &mut riders, "context".into());
        let block = riders[0].block;
        assert_eq!(
            input.content[block],
            ContentBlock::Text {
                text: "held mail".into()
            }
        );
        assert_eq!(input.meta.origins()[block], InputOrigin::Mail);
        assert_eq!(input.meta.origins()[0], InputOrigin::Fleet);
    }
}
