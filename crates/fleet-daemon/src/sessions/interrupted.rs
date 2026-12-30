//! Restart recovery uses the same row ownership, admission and reopen path as
//! an explicit resume, but selects interrupted rows rather than a whole tree.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use fleet_core::{
    SessionId, Timestamp, TurnId,
    event::{Notice, Provenance, Severity, TurnInput},
    model::{HarnessKind, InterruptionCause, Session, SessionState},
};
use fleet_protocol::{
    PageRequest,
    request::SessionFilter,
    response::{InterruptedOutcome, ResumeRefusal},
};
use futures::{StreamExt as _, stream};

use super::{
    SessionManager,
    env::Env,
    open::OpenRequest,
    tabs::{InterruptionEdit, RowPatch},
};
use crate::{
    broker::Broker,
    ctx::{OpenOrigin, RequestCtx},
    error::{ServiceError, ServiceResult},
    reach::{CallerAuthority, Reach, SendGuard},
};

/// Limits outstanding reopens as well as tasks waiting on admission.
const CONCURRENCY: usize = 8;

pub(crate) type RestartTurns = parking_lot::Mutex<Option<HashSet<SessionId>>>;

fn owes_restart_turn(row: &Session) -> bool {
    row.interrupted.as_deref().is_some_and(|record| {
        record.mid_turn && !record.continued && record.cause != InterruptionCause::UsageLimit
    })
}

#[derive(Clone, Copy)]
pub(super) struct InterruptionKey {
    pub(super) id: SessionId,
    pub(super) at: Timestamp,
    pub(super) cause: InterruptionCause,
}

#[cfg(feature = "test-support")]
pub(super) static INTERRUPTION_CLEAR_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

impl Env {
    /// Refuses a message that is not the person's while recovery owes `id` a turn, or does
    /// not know it yet. A live row without the record proves that it owes none.
    pub(super) fn restart_refusal(&self, id: SessionId) -> Option<ServiceError> {
        if (self.restart_turns.lock().as_ref()).is_some_and(|ids| !ids.contains(&id))
            || (self.index.live(id)).is_some_and(|live| !live.with_shown_row(owes_restart_turn))
        {
            return None;
        }
        Some(ServiceError::conflict(super::RESTART_REFUSAL).not_sent())
    }

    fn check_automatic_resume(&self, row: &Session) -> ServiceResult<()> {
        if self.deps.config.antigravity_auto_resume || row.harness.kind != HarnessKind::Acp {
            return Ok(());
        }
        let mut harness = row.harness.clone();
        if let Some(driver) = self.drivers.get(harness.kind) {
            super::endpoint::resolve_agent(&mut harness, driver.as_ref());
        }
        if crate::endpoints::is_antigravity(&harness) {
            return Err(ServiceError::conflict(
                "Automatic recovery skipped Antigravity: [antigravity] auto_resume = false. \
                 Resume it manually, or set [antigravity] auto_resume = true, \
                 which applies after the person restarts Fleet.",
            )
            .unsent(crate::error::UnsentCause::AutomaticResumeDisabled));
        }
        Ok(())
    }

    pub(super) fn is_antigravity_recovery_target(&self, row: &Session) -> bool {
        row.harness.kind == HarnessKind::Acp
            && match row.harness.agent.as_deref() {
                Some(agent) => agent == "antigravity",
                None => {
                    self.drivers
                        .get(HarnessKind::Acp)
                        .and_then(|driver| driver.default_agent())
                        .as_deref()
                        == Some("antigravity")
                }
            }
    }

    pub(super) fn check_recovery_harness(
        &self,
        row: &Session,
        reopened_live: Option<bool>,
    ) -> ServiceResult<()> {
        if !self.is_antigravity_recovery_target(row) {
            return Ok(());
        }
        let driver = self.drivers.get(HarnessKind::Acp).ok_or_else(|| {
            ServiceError::unavailable(
            "Cannot resume Antigravity: no ACP driver is registered. Check [antigravity] enabled.",
        ).not_sent()
        })?;
        let agent = driver.agents().into_iter().find(|agent| agent.id == "antigravity")
            .ok_or_else(|| ServiceError::unavailable(
                "Cannot resume Antigravity: the agent is not registered. Check [antigravity] enabled and [acp].agents.",
            ).not_sent())?;
        if let Some(reason) = agent.unavailable_reason {
            return Err(ServiceError::unavailable(reason).not_sent());
        }
        if reopened_live == Some(false) {
            let reason = if row.model_choice_attempt().is_some() {
                "Antigravity remains parked. Resolve its saved model choice before resuming."
            } else {
                "Antigravity remains parked because recovery did not open its harness. Resume it manually."
            };
            return Err(ServiceError::conflict(reason).not_sent());
        }
        Ok(())
    }

    pub(super) async fn clear_interruption(
        self: &Arc<Self>,
        id: SessionId,
    ) -> ServiceResult<Session> {
        let before = self.usage_mark(id);
        let row = self
            .edit_row(
                id,
                &RowPatch {
                    interruption: Some(InterruptionEdit::Clear),
                    ..RowPatch::default()
                },
            )
            .await?;
        if row.interrupted.is_none() {
            self.supersede_usage_resume(id, before).await;
        }
        Ok(row)
    }

    pub(super) async fn clear_interruption_at_before(
        self: &Arc<Self>,
        id: SessionId,
        at: Timestamp,
        before: Option<crate::scheduled::UsageMark>,
    ) -> ServiceResult<Session> {
        self.clear_interruption_at_before_guarded_inner(id, at, before, None)
            .await
    }

    pub(super) async fn clear_interruption_at_before_guarded(
        self: &Arc<Self>,
        id: SessionId,
        at: Timestamp,
        before: Option<crate::scheduled::UsageMark>,
        guard: SendGuard,
    ) -> ServiceResult<Session> {
        self.clear_interruption_at_before_guarded_inner(id, at, before, Some(guard))
            .await
    }

    async fn clear_interruption_at_before_guarded_inner(
        self: &Arc<Self>,
        id: SessionId,
        at: Timestamp,
        before: Option<crate::scheduled::UsageMark>,
        guard: Option<SendGuard>,
    ) -> ServiceResult<Session> {
        #[cfg(feature = "test-support")]
        if guard.is_some() {
            INTERRUPTION_CLEAR_PAUSE.pause(id).await;
        }
        let row = self
            .edit_row_guarded(
                id,
                &RowPatch {
                    interruption: Some(InterruptionEdit::ClearAt(at)),
                    ..RowPatch::default()
                },
                guard,
            )
            .await?;
        if row.interrupted.is_none() {
            self.supersede_usage_resume(id, before).await;
        }
        Ok(row)
    }

    async fn interrupted_targets(
        &self,
        ids: Vec<SessionId>,
        all: bool,
        cause: Option<InterruptionCause>,
    ) -> ServiceResult<(Vec<Session>, Vec<ResumeRefusal>)> {
        if all != ids.is_empty() {
            return Err(ServiceError::invalid(
                "specify exactly one of non-empty sessions or all=true",
            ));
        }
        if !all {
            let mut seen = HashSet::new();
            let mut rows = Vec::with_capacity(ids.len());
            let mut failed = Vec::new();
            for id in ids {
                if seen.insert(id) {
                    match self.get_session(id).await {
                        Ok(row)
                            if cause.is_some_and(|cause| {
                                row.interrupted
                                    .as_deref()
                                    .is_some_and(|record| record.cause != cause)
                            }) =>
                        {
                            failed.push(ResumeRefusal {
                                session: id,
                                reason: format!(
                                    "interruption cause does not match the requested {cause:?}"
                                ),
                            });
                        }
                        Ok(row) => rows.push(row),
                        Err(error) => failed.push(ResumeRefusal {
                            session: id,
                            reason: error.message,
                        }),
                    }
                }
            }
            return Ok((rows, failed));
        }
        let mut rows = Vec::new();
        let mut page = PageRequest::first(500);
        loop {
            let listed = self
                .list_sessions(
                    SessionFilter {
                        interrupted: true,
                        interrupted_cause: cause,
                        include_hidden: true,
                        ..SessionFilter::default()
                    },
                    page,
                )
                .await?;
            rows.extend(listed.items);
            match listed.next {
                Some(after) => {
                    page = PageRequest {
                        limit: 500,
                        after: Some(after),
                    }
                }
                None => break,
            }
        }
        Ok((rows, Vec::new()))
    }

    async fn continue_interrupted_guarded(
        self: &Arc<Self>,
        (ctx, origin): (&RequestCtx, OpenOrigin),
        id: SessionId,
        at: Timestamp,
        guard: Option<SendGuard>,
        dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    ) -> ServiceResult<TurnId> {
        let row = self.get_session(id).await?;
        let record = row
            .interrupted
            .as_deref()
            .filter(|record| record.at == at && record.mid_turn)
            .ok_or_else(|| ServiceError::conflict("interruption changed or was dismissed"))?;
        if record.cause == InterruptionCause::UsageLimit {
            return Err(ServiceError::conflict(
                "usage-limit retries are dispatched by scheduled sends",
            ));
        }
        let wait = super::create::wait_of(ctx);
        let reopened = self
            .reopen_interrupted(id, at, false, (ctx, origin), guard.as_ref())
            .await?;
        self.check_recovery_harness(&reopened.session, Some(reopened.live))?;
        let (turn, ..) = self
            .send_turn_inner(
                id,
                TurnInput::generated_text(
                    super::RESTART_CONTINUATION,
                    fleet_core::handoff::InputOrigin::Fleet,
                ),
                Provenance::System,
                OpenRequest::new(&wait, &ctx.cancel, origin),
                None,
                super::ops::TurnPlan {
                    guard,
                    dispatch_fence,
                    restart_continuation: Some(at),
                    ..super::ops::TurnPlan::default()
                },
            )
            .await?;
        Ok(turn)
    }
}

enum RecoveryDisposition {
    Resumed { continued: bool },
}

impl SessionManager {
    pub(crate) async fn check_usage_retry(
        &self,
        row: &Session,
        automatic: bool,
    ) -> ServiceResult<()> {
        let result = if automatic {
            self.env.check_automatic_resume(row)
        } else {
            Ok(())
        }
        .and_then(|()| self.env.check_recovery_harness(row, None));
        if let Err(error) = &result
            && let Some(record) = &row.interrupted
            && record.cause == InterruptionCause::UsageLimit
            && record.resume_error.as_deref() != Some(error.message.as_str())
        {
            let _ = self
                .interruption_error(row.id, record.at, error.message.clone())
                .await;
        }
        result
    }

    /// Use the actor's sequence while live, and claim the slot while cold.
    async fn recovery_notice(&self, id: SessionId, notice: Notice) -> ServiceResult<()> {
        self.env.post_notice(id, notice).await
    }

    async fn report_recovery(
        &self,
        id: SessionId,
        code: &'static str,
        message: String,
        failed: bool,
    ) {
        if failed {
            tracing::warn!(session = %id, outcome = code, reason = %message, "interrupted session recovery failed");
        } else {
            tracing::info!(session = %id, outcome = code, "interrupted session recovery succeeded");
        }
        if let Err(error) = self
            .recovery_notice(
                id,
                Notice {
                    severity: if failed {
                        Severity::Error
                    } else {
                        Severity::Info
                    },
                    code: code.into(),
                    message,
                    limit: None,
                    compaction: None,
                },
            )
            .await
        {
            tracing::warn!(session = %id, %error, "could not publish interrupted session recovery notice");
        }
    }

    /// The sessions that recovery could not resume. A new turn, a stop or a close clears this.
    pub(crate) async fn gave_up(&self) -> HashSet<SessionId> {
        let rows = self.env.interrupted_targets(Vec::new(), true, None).await;
        let rows = rows.unwrap_or_default().0.into_iter();
        rows.filter_map(|row| row.interrupted?.resume_error.map(|_| row.id))
            .collect()
    }

    /// Dismisses interruption records without changing lifecycle state.
    pub async fn dismiss_interrupted(
        &self,
        ids: Vec<SessionId>,
        all: bool,
    ) -> ServiceResult<InterruptedOutcome> {
        self.dismiss_interrupted_inner(ids, all, None, None).await
    }

    /// Dismisses only interruption records whose own cause matches `cause`.
    pub async fn dismiss_interrupted_filtered(
        &self,
        ctx: &RequestCtx,
        ids: Vec<SessionId>,
        all: bool,
        cause: Option<InterruptionCause>,
        reach: &Arc<Reach>,
    ) -> ServiceResult<InterruptedOutcome> {
        self.dismiss_interrupted_inner(ids, all, cause, Some((ctx, Arc::clone(reach))))
            .await
    }

    async fn dismiss_interrupted_inner(
        &self,
        ids: Vec<SessionId>,
        all: bool,
        cause: Option<InterruptionCause>,
        authorization: Option<(&RequestCtx, Arc<Reach>)>,
    ) -> ServiceResult<InterruptedOutcome> {
        self.env.check_open()?;
        let (rows, mut failed) = self.env.interrupted_targets(ids, all, cause).await?;
        let mut authorized = Vec::with_capacity(rows.len());
        let mut initial_authority = None;
        if let Some((ctx, reach)) = authorization.as_ref() {
            let authority = reach.authority(&ctx.caller).await;
            for row in rows {
                let result = async {
                    reach.check_reach(&authority, row.id).await?;
                    Reach::check_mode(
                        &authority,
                        row.permission_mode,
                        &format!("dismiss session {}", row.id),
                    )
                }
                .await;
                match result {
                    Ok(()) => authorized.push(row),
                    Err(_) if all => {}
                    Err(error) => failed.push(ResumeRefusal {
                        session: row.id,
                        reason: error.message,
                    }),
                }
            }
            initial_authority = Some(authority);
        } else {
            authorized = rows;
        }
        let mut out = InterruptedOutcome {
            failed,
            ..InterruptedOutcome::default()
        };
        for row in authorized {
            let Some(record) = row.interrupted else {
                continue;
            };
            let before = self.env.usage_mark(row.id);
            let clear = match (authorization.as_ref(), initial_authority.as_ref()) {
                (Some((ctx, reach)), Some(initial_authority)) => {
                    self.env
                        .clear_interruption_at_before_guarded(
                            row.id,
                            record.at,
                            before,
                            interruption_clear_authority_guard(
                                Arc::clone(&self.env),
                                Arc::clone(reach),
                                initial_authority.clone(),
                                ctx.caller.clone(),
                                InterruptionKey {
                                    id: row.id,
                                    at: record.at,
                                    cause: record.cause,
                                },
                                "dismiss",
                            ),
                        )
                        .await
                }
                (Some(_), None) => Err(ServiceError::unavailable(
                    "dismissal authority snapshot is unavailable",
                )),
                (None, _) => {
                    self.env
                        .clear_interruption_at_before(row.id, record.at, before)
                        .await
                }
            };
            match clear {
                Ok(current) if current.interrupted.is_none() => out.dismissed.push(row.id),
                Ok(_) => out.failed.push(ResumeRefusal {
                    session: row.id,
                    reason: "interruption changed; retry dismissing it".to_owned(),
                }),
                Err(error) => out.failed.push(ResumeRefusal {
                    session: row.id,
                    reason: error.message,
                }),
            }
        }
        Ok(out)
    }

    pub(crate) async fn interruption_error(
        &self,
        id: SessionId,
        at: Timestamp,
        error: String,
    ) -> ServiceResult<()> {
        let result = self
            .env
            .edit_row(
                id,
                &RowPatch {
                    interruption: Some(InterruptionEdit::ResumeError { at, error }),
                    ..RowPatch::default()
                },
            )
            .await
            .map(|_| ());
        if let Err(persist_error) = &result {
            tracing::error!(session = %id, %persist_error, "could not record interrupted resume error");
        }
        result
    }

    #[cfg(test)]
    pub(crate) async fn continue_interrupted_guarded(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        at: Timestamp,
        guard: Option<SendGuard>,
        dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    ) -> ServiceResult<TurnId> {
        self.continue_interrupted_from(
            (ctx, ctx.caller.open_origin()),
            id,
            at,
            guard,
            dispatch_fence,
        )
        .await
    }

    pub(crate) async fn continue_interrupted_from(
        &self,
        request: (&RequestCtx, OpenOrigin),
        id: SessionId,
        at: Timestamp,
        guard: Option<SendGuard>,
        dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    ) -> ServiceResult<TurnId> {
        self.env
            .continue_interrupted_guarded(request, id, at, guard, dispatch_fence)
            .await
    }

    /// Reopens interrupted roots first, then their interrupted delegates. A
    /// person-stopped descendant never enters this selection.
    pub async fn resume_interrupted(
        &self,
        ctx: &RequestCtx,
        broker: &Broker,
        ids: Vec<SessionId>,
        all: bool,
        continue_turns: bool,
        automatic: bool,
    ) -> ServiceResult<InterruptedOutcome> {
        self.resume_interrupted_inner(
            ctx,
            broker,
            ids,
            all,
            continue_turns,
            None,
            automatic,
            None,
            None,
        )
        .await
    }

    /// Resumes interrupted sessions only after checking every expanded target.
    /// No row is reopened, continued or edited if any target is out of reach.
    #[expect(
        clippy::too_many_arguments,
        reason = "recovery retains its selection and continuation flags plus caller authority"
    )]
    pub async fn resume_interrupted_with_reach(
        &self,
        ctx: &RequestCtx,
        broker: &Broker,
        ids: Vec<SessionId>,
        all: bool,
        continue_turns: bool,
        automatic: bool,
        reach: &Arc<Reach>,
        authority: &CallerAuthority,
    ) -> ServiceResult<InterruptedOutcome> {
        self.resume_interrupted_inner(
            ctx,
            broker,
            ids,
            all,
            continue_turns,
            None,
            automatic,
            Some((reach.as_ref(), authority)),
            Some((Arc::clone(reach), authority.clone(), ctx.caller.clone())),
        )
        .await
    }

    /// Reopens matching restart records and schedules usage retries.
    #[expect(
        clippy::too_many_arguments,
        reason = "filtered resume carries selection, authority and continuation policy"
    )]
    pub async fn resume_interrupted_filtered(
        &self,
        ctx: &RequestCtx,
        broker: &Arc<Broker>,
        ids: Vec<SessionId>,
        all: bool,
        continue_turns: bool,
        cause: Option<InterruptionCause>,
        reach: &Arc<Reach>,
    ) -> ServiceResult<InterruptedOutcome> {
        let caller = ctx.caller.clone();
        let authority = reach.authority(&caller).await;
        self.resume_interrupted_inner(
            ctx,
            broker.as_ref(),
            ids,
            all,
            continue_turns,
            cause,
            false,
            Some((reach.as_ref(), &authority)),
            Some((Arc::clone(reach), authority.clone(), caller)),
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "recovery carries selection, authority and automatic policy"
    )]
    async fn resume_interrupted_inner(
        &self,
        ctx: &RequestCtx,
        broker: &Broker,
        ids: Vec<SessionId>,
        all: bool,
        continue_turns: bool,
        cause: Option<InterruptionCause>,
        automatic: bool,
        authority: Option<(&Reach, &CallerAuthority)>,
        continuation_authority: Option<(Arc<Reach>, CallerAuthority, crate::ctx::Caller)>,
    ) -> ServiceResult<InterruptedOutcome> {
        self.env.check_open()?;
        let (selected, failed) = self.env.interrupted_targets(ids, all, cause).await?;
        let mut rows = HashMap::new();
        let mut selected_order = Vec::new();
        let mut selected_ids = HashSet::new();
        for row in selected {
            if row
                .interrupted
                .as_deref()
                .is_some_and(|record| !(automatic && record.cause == InterruptionCause::UsageLimit))
                && selected_ids.insert(row.id)
            {
                selected_order.push(row.id);
                rows.insert(row.id, row);
            }
        }
        if automatic {
            let owed = rows.values().filter(|row| owes_restart_turn(row));
            let mut turns = self.env.restart_turns.lock();
            turns.get_or_insert_with(|| owed.map(|row| row.id).collect());
        }

        // A selected root brings back only descendants with the requested
        // cause. Ancestors are expanded separately as restart prerequisites.
        if !all {
            let roots: Vec<_> = selected_order
                .iter()
                .filter_map(|id| rows.get(id))
                .filter(|row| row.id == row.root)
                .map(|row| row.id)
                .collect();
            for root in roots {
                let mut page = PageRequest::first(500);
                loop {
                    let listed = self
                        .list(
                            SessionFilter {
                                root: Some(root),
                                interrupted: true,
                                interrupted_cause: cause,
                                include_hidden: true,
                                ..SessionFilter::default()
                            },
                            page,
                        )
                        .await?;
                    for row in listed.items {
                        if row.interrupted.as_deref().is_some_and(|record| {
                            !(automatic && record.cause == InterruptionCause::UsageLimit)
                        }) && selected_ids.insert(row.id)
                        {
                            selected_order.push(row.id);
                            rows.insert(row.id, row);
                        }
                    }
                    match listed.next {
                        Some(after) => {
                            page = PageRequest {
                                limit: 500,
                                after: Some(after),
                            }
                        }
                        None => break,
                    }
                }
            }
        }

        // A usage-limit target is delivered by the scheduler and needs no
        // interrupted ancestor reopened. Restart targets retain their tree.
        let mut prerequisites = HashSet::new();
        for target in &selected_order {
            let Some(target_row) = rows.get(target) else {
                continue;
            };
            if target_row
                .interrupted
                .as_deref()
                .is_some_and(|record| record.cause == InterruptionCause::UsageLimit)
            {
                continue;
            }
            let antigravity = self.env.is_antigravity_recovery_target(target_row);
            let mut parent = target_row.parent;
            let mut visited = HashSet::new();
            while let Some(id) = parent {
                if !visited.insert(id) {
                    break;
                }
                let row = match rows.get(&id) {
                    Some(row) => row.clone(),
                    None => match self.get_optional(id).await? {
                        Some(row) => row,
                        None if antigravity => break,
                        None => return Err(ServiceError::not_found(id)),
                    },
                };
                if row
                    .interrupted
                    .as_deref()
                    .is_some_and(|record| record.cause != InterruptionCause::UsageLimit)
                {
                    if !selected_ids.contains(&id) {
                        prerequisites.insert(id);
                    }
                    rows.entry(id).or_insert_with(|| row.clone());
                }
                parent = row.parent;
            }
        }

        let mut restart_rows: Vec<_> = rows
            .values()
            .filter(|row| {
                row.interrupted
                    .as_deref()
                    .is_some_and(|record| record.cause != InterruptionCause::UsageLimit)
            })
            .cloned()
            .collect();
        restart_rows.sort_unstable_by_key(|row| (row.depth, row.id));
        if let Some((reach, authority)) = authority {
            let mut refused = None;
            for row in &restart_rows {
                if let Err(error) = reach.check_reach(authority, row.id).await
                    && refused.is_none()
                {
                    refused = Some(error);
                }
                if let Err(error) = Reach::check_mode(
                    authority,
                    row.permission_mode,
                    &format!("resume session {}", row.id),
                ) && refused.is_none()
                {
                    refused = Some(error);
                }
            }
            if let Some(error) = refused {
                return Err(error);
            }
        }
        let mut out = InterruptedOutcome {
            failed,
            ..InterruptedOutcome::default()
        };

        let mut usage_items = Vec::new();
        for id in selected_order.iter().copied() {
            let Some(selected_row) = rows.get(&id) else {
                continue;
            };
            let Some(selected_record) = selected_row
                .interrupted
                .as_deref()
                .filter(|record| record.cause == InterruptionCause::UsageLimit)
            else {
                continue;
            };
            let at = selected_record.at;
            let current = match self.env.get_session(id).await {
                Ok(current) => current,
                Err(error) => {
                    out.failed.push(ResumeRefusal {
                        session: id,
                        reason: error.message,
                    });
                    continue;
                }
            };
            let Some(record) = current
                .interrupted
                .as_deref()
                .filter(|record| record.at == at && record.cause == InterruptionCause::UsageLimit)
            else {
                out.failed.push(ResumeRefusal {
                    session: id,
                    reason: "interruption changed or was dismissed".to_owned(),
                });
                continue;
            };
            if let Some((reach, authority)) = authority {
                let authorized = async {
                    reach.check_reach(authority, id).await?;
                    Reach::check_mode(
                        authority,
                        current.permission_mode,
                        &format!("resume session {id}"),
                    )
                }
                .await;
                if let Err(error) = authorized {
                    out.failed.push(ResumeRefusal {
                        session: id,
                        reason: error.message,
                    });
                    continue;
                }
            }

            let should_continue =
                record.mid_turn && continue_turns && !(automatic && record.continued);
            let readiness = if should_continue {
                self.check_usage_retry(&current, automatic).await
            } else {
                self.env
                    .check_recovery_harness(&current, Some(self.is_live(id)))
            };
            if let Err(error) = readiness {
                if !should_continue {
                    let _ = self.interruption_error(id, at, error.message.clone()).await;
                }
                out.failed.push(ResumeRefusal {
                    session: id,
                    reason: error.message,
                });
                continue;
            }
            if should_continue {
                if let Err(error) = self.env.check_harness_launch(
                    &current.harness,
                    if automatic {
                        OpenOrigin::Scheduler
                    } else {
                        ctx.caller.open_origin()
                    },
                ) {
                    out.failed.push(ResumeRefusal {
                        session: id,
                        reason: error.message,
                    });
                    continue;
                }
                usage_items.push((id, at));
            } else {
                let before = self.env.usage_mark(id);
                let clear = if let Some((reach, initial_authority, caller)) =
                    continuation_authority.as_ref()
                {
                    self.env
                        .clear_interruption_at_before_guarded(
                            id,
                            at,
                            before,
                            interruption_clear_authority_guard(
                                Arc::clone(&self.env),
                                Arc::clone(reach),
                                initial_authority.clone(),
                                caller.clone(),
                                InterruptionKey {
                                    id,
                                    at,
                                    cause: InterruptionCause::UsageLimit,
                                },
                                "resume",
                            ),
                        )
                        .await
                } else {
                    self.env.clear_interruption_at_before(id, at, before).await
                };
                match clear {
                    Ok(row) if row.interrupted.is_none() => out.resumed.push(id),
                    Ok(_) => out.failed.push(ResumeRefusal {
                        session: id,
                        reason: "interruption changed; retry dismissing it".to_owned(),
                    }),
                    Err(error) => out.failed.push(ResumeRefusal {
                        session: id,
                        reason: error.message,
                    }),
                }
            }
        }

        if !usage_items.is_empty() {
            if let Some(scheduled) = self.env.scheduled() {
                let creator = authority.map_or(
                    fleet_core::scheduled::ScheduledCreator::Unknown,
                    |(_, authority)| {
                        crate::scheduled::creator_for(authority, ctx.caller.session().copied())
                    },
                );
                let results = scheduled
                    .expedite_usage_resumes(&usage_items, creator)
                    .await;
                for ((id, _), result) in usage_items.into_iter().zip(results) {
                    match result {
                        Ok(_) => out.queued.push(id),
                        Err(error) => out.failed.push(ResumeRefusal {
                            session: id,
                            reason: error.message,
                        }),
                    }
                }
            } else {
                for (id, _) in usage_items {
                    out.failed.push(ResumeRefusal {
                        session: id,
                        reason: "scheduled sends are not available".to_owned(),
                    });
                }
            }
        }

        if !restart_rows.is_empty() && !self.env.is_closing() {
            tokio::select! {
                result = self.env.worktrees.wait_ready() => result?,
                () = ctx.cancel.cancelled() => return Ok(out),
            }
        }

        // Complete each restart depth before advancing: parents' reopen hooks
        // hold old reports before a child's new generation can settle.
        while !restart_rows.is_empty() && !ctx.cancel.is_cancelled() && !self.env.is_closing() {
            let depth = restart_rows[0].depth;
            let end = restart_rows.partition_point(|row| row.depth == depth);
            let batch: Vec<_> = restart_rows.drain(..end).collect();
            let env = Arc::clone(&self.env);
            let context = ctx.clone();
            let origin = if automatic {
                OpenOrigin::Scheduler
            } else {
                ctx.caller.open_origin()
            };
            let continuation_authority = continuation_authority.clone();
            let selection_authority = authority;
            let selected_ids = &selected_ids;
            let prerequisites = &prerequisites;
            let results: Vec<_> = stream::iter(batch)
                .take_while(|_| {
                    std::future::ready(!ctx.cancel.is_cancelled() && !self.env.is_closing())
                })
                .map(|row| {
                    let env = Arc::clone(&env);
                    let context = context.clone();
                    let continuation_authority = continuation_authority.clone();
                    async move {
                        let id = row.id;
                        let record = row
                            .interrupted
                            .as_deref()
                            .ok_or_else(|| ServiceError::conflict("interruption dismissed"))?;
                        let at = record.at;
                        let row_cause = record.cause;
                        let should_continue = selected_ids.contains(&id)
                            && !prerequisites.contains(&id)
                            && record.mid_turn
                            && continue_turns
                            && !(automatic && record.continued);
                        let key = InterruptionKey {
                            id,
                            at,
                            cause: row_cause,
                        };
                        let guard =
                            continuation_authority
                                .as_ref()
                                .map(|(reach, authority, caller)| {
                                    interruption_send_guard(
                                        Arc::clone(&env),
                                        Arc::clone(reach),
                                        authority.clone(),
                                        caller.clone(),
                                        key,
                                        context.cancel.clone(),
                                    )
                                });
                        let result = async {
                            let current = env.get_session(id).await?;
                            if current
                                .interrupted
                                .as_deref()
                                .is_none_or(|record| record.at != at || record.cause != row_cause)
                            {
                                return Err(ServiceError::conflict(
                                    "interruption changed or was dismissed",
                                ));
                            }
                            if automatic {
                                env.check_automatic_resume(&current)?;
                            }
                            if let Some((reach, authority)) = selection_authority {
                                reach.check_reach(authority, id).await?;
                                Reach::check_mode(
                                    authority,
                                    current.permission_mode,
                                    &format!("resume session {id}"),
                                )?;
                            }

                            if should_continue {
                                if let Some(parent) = row.parent {
                                    env.reopen_interrupted(
                                        id,
                                        at,
                                        true,
                                        (&context, origin),
                                        guard.as_ref(),
                                    )
                                    .await?;
                                    broker
                                        .continue_interrupted_guarded(parent, id, at, guard, origin)
                                        .await?;
                                } else {
                                    self.continue_interrupted_from(
                                        (&context, origin),
                                        id,
                                        at,
                                        guard,
                                        None,
                                    )
                                    .await?;
                                }
                            } else {
                                let antigravity = env.is_antigravity_recovery_target(&row);
                                let mut ancestor = row.parent.filter(|_| antigravity);
                                for _ in 0..row.depth {
                                    let Some(parent) = ancestor else { break };
                                    ancestor = match env.get_optional_session(parent).await? {
                                        // Below a failed session Fleet opens nothing by itself. A request still can.
                                        Some(parent) if parent.state != SessionState::Stopped
                                            && !(automatic && matches!(parent.state, SessionState::Failed { .. })) => parent.parent,
                                        _ => return Err(ServiceError::conflict("This Antigravity delegate stays parked because a session above it in the delegation chain is stopped, failed or missing.")),
                                    };
                                }
                                let before = env.usage_mark(id);
                                let reopened = env
                                    .reopen_interrupted(
                                        id,
                                        at,
                                        row.parent.is_some() && (!antigravity || record.mid_turn),
                                        (&context, origin),
                                        guard.as_ref(),
                                    )
                                    .await?;
                                env.check_recovery_harness(&reopened.session, Some(reopened.live))?;
                                if selected_ids.contains(&id) {
                                    let clear_guard = continuation_authority.as_ref().map(
                                        |(reach, authority, caller)| {
                                            interruption_clear_authority_guard(
                                                Arc::clone(&env),
                                                Arc::clone(reach),
                                                authority.clone(),
                                                caller.clone(),
                                                key,
                                                "resume",
                                            )
                                        },
                                    );
                                    let current = env
                                        .clear_interruption_at_before_guarded_inner(
                                            id,
                                            at,
                                            before,
                                            clear_guard,
                                        )
                                        .await?;
                                    if current.interrupted.is_some() {
                                        return Err(ServiceError::conflict(
                                            "interruption changed while the session reopened",
                                        ));
                                    }
                                }
                            }
                            Ok(RecoveryDisposition::Resumed {
                                continued: should_continue,
                            })
                        }
                        .await
                        .map_err(ServiceError::for_resume);
                        if let Err(error) = &result
                            && error.unsent_cause
                                != Some(crate::error::UnsentCause::WaitExpiryCheck)
                            && !env.is_closing()
                        {
                            let _ = env
                                .edit_row(
                                    id,
                                    &RowPatch {
                                        interruption: Some(InterruptionEdit::ResumeError {
                                            at,
                                            error: error.message.clone(),
                                        }),
                                        ..RowPatch::default()
                                    },
                                )
                                .await
                                .map(|_| ());
                        }
                        if automatic && let Some(ids) = env.restart_turns.lock().as_mut() {
                            ids.remove(&id);
                        }
                        Ok::<_, ServiceError>((id, result))
                    }
                })
                .buffered(CONCURRENCY)
                .collect()
                .await;
            for result in results {
                let (id, result) = result?;
                match result {
                    Ok(RecoveryDisposition::Resumed { continued }) => {
                        self.report_recovery(
                            id,
                            "restart_resumed",
                            "Interrupted session resumed.".to_owned(),
                            false,
                        )
                        .await;
                        out.resumed.push(id);
                        if continued {
                            self.report_recovery(
                                id,
                                "restart_continued",
                                "Interrupted turn continued.".to_owned(),
                                false,
                            )
                            .await;
                            out.continued.push(id);
                        }
                    }
                    Err(error) => {
                        self.report_recovery(
                            id,
                            "restart_resume_failed",
                            error.message.clone(),
                            true,
                        )
                        .await;
                        out.failed.push(ResumeRefusal {
                            session: id,
                            reason: error.message,
                        });
                    }
                }
            }
        }
        Ok(out)
    }
}

pub(super) fn interruption_clear_authority_guard(
    env: Arc<Env>,
    reach: Arc<Reach>,
    initial_authority: CallerAuthority,
    caller: crate::ctx::Caller,
    key: InterruptionKey,
    verb: &'static str,
) -> SendGuard {
    let InterruptionKey { id, at, cause } = key;
    Arc::new(move || {
        let env = Arc::clone(&env);
        let reach = Arc::clone(&reach);
        let initial_authority = initial_authority.clone();
        let caller = caller.clone();
        Box::pin(async move {
            let row = env.get_session(id).await?;
            let Some(record) = row.interrupted.as_deref() else {
                return Ok(());
            };
            if record.at != at || record.cause != cause {
                return Err(ServiceError::conflict("interruption changed"));
            }
            let current_authority = reach.authority(&caller).await;
            let action = format!("{verb} session {id}");
            for authority in [&initial_authority, &current_authority] {
                reach.check_reach(authority, id).await?;
                Reach::check_mode(authority, row.permission_mode, &action)?;
            }
            Ok(())
        })
    })
}

fn interruption_send_guard(
    env: Arc<Env>,
    reach: Arc<Reach>,
    authority: CallerAuthority,
    caller: crate::ctx::Caller,
    key: InterruptionKey,
    cancel: tokio_util::sync::CancellationToken,
) -> SendGuard {
    let InterruptionKey { id, at, cause } = key;
    Arc::new(move || {
        let env = Arc::clone(&env);
        let reach = Arc::clone(&reach);
        let authority = authority.clone();
        let caller = caller.clone();
        let cancel = cancel.clone();
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServiceError::unavailable(
                    "interrupted continuation was cancelled before dispatch",
                )
                .not_sent());
            }
            let row = env.get_session(id).await?;
            if row
                .interrupted
                .as_deref()
                .is_none_or(|record| record.at != at || record.cause != cause)
            {
                return Err(
                    ServiceError::conflict("interruption changed or was dismissed").not_sent(),
                );
            }
            let current_authority = reach.authority(&caller).await;
            for checked_authority in [&authority, &current_authority] {
                Reach::check_mode(
                    checked_authority,
                    row.permission_mode,
                    &format!("resume session {id}"),
                )?;
                reach.check_reach(checked_authority, id).await?;
            }
            let current = env.get_session(id).await?;
            if current
                .interrupted
                .as_deref()
                .is_none_or(|record| record.at != at || record.cause != cause)
            {
                return Err(
                    ServiceError::conflict("interruption changed or was dismissed").not_sent(),
                );
            }
            for checked_authority in [&authority, &current_authority] {
                Reach::check_mode(
                    checked_authority,
                    current.permission_mode,
                    &format!("resume session {id}"),
                )?;
            }
            if cancel.is_cancelled() {
                return Err(ServiceError::unavailable(
                    "interrupted continuation was cancelled before dispatch",
                )
                .not_sent());
            }
            Ok(())
        })
    })
}
