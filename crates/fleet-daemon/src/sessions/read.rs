//! Reads: `get`, `list`, `transcript`, and the snapshot behind `open_session`.
//! All come from the store, with the live in-memory row replacing the stored
//! one for sessions that have an actor.

use std::time::Duration;

use fleet_core::commands::SessionCommands;
use fleet_core::event::{ApprovalRequest, Item};
use fleet_core::model::{Session, SessionState};
use fleet_core::{Capabilities, SessionId, TurnId};
use fleet_protocol::page::{Page, PageRequest};
use fleet_protocol::request::{SessionFilter, SessionStateKind};
use fleet_store::{Cursor, SessionStateTag, items, sessions};

use super::actor::{CallError, Command, FlushScope};
use super::env::Env;
use super::index::Slot;
use crate::error::{ServiceError, ServiceResult};

/// Store pages scanned per `list` call when a filter the store cannot apply
/// (harness, title) is set. Bounds the work of a selective filter.
const MAX_SCAN_PAGES: usize = 8;

/// Stored states a session can be in while it has an actor.
const LIVE_TAGS: [SessionStateTag; 4] = [
    SessionStateTag::Starting,
    SessionStateTag::Idle,
    SessionStateTag::Running,
    SessionStateTag::AwaitingApproval,
];

fn state_tag(kind: SessionStateKind) -> Option<SessionStateTag> {
    Some(match kind {
        SessionStateKind::Starting => SessionStateTag::Starting,
        SessionStateKind::Idle => SessionStateTag::Idle,
        SessionStateKind::Running => SessionStateTag::Running,
        SessionStateKind::AwaitingApproval => SessionStateTag::AwaitingApproval,
        SessionStateKind::Parked => SessionStateTag::Parked,
        SessionStateKind::Stopped => SessionStateTag::Stopped,
        SessionStateKind::Failed => SessionStateTag::Failed,
        SessionStateKind::Unknown => return None,
    })
}

/// Pause between attempts while a session's actor is ending.
const RETRY_PAUSE: Duration = Duration::from_millis(20);
/// Attempts before giving up on an actor that keeps ending (~1 s).
const MAX_ATTEMPTS: u32 = 50;

/// What `open_session` reads: the session, its newest items and the position
/// the store is complete up to.
#[derive(Debug)]
pub struct OpenSnapshot {
    /// The session row (live state if it has an actor).
    pub session: Session,
    /// Newest items, oldest first.
    pub items: Vec<Item>,
    /// Cursor for older history.
    pub before: Option<String>,
    /// Session event `seq` the snapshot is complete up to (0: no live actor).
    pub event_seq: u64,
    /// Approval requests the session is blocked on, oldest first (live only).
    pub pending_approvals: Vec<ApprovalRequest>,
    /// What the session's harness reported (live only).
    pub capabilities: Option<Capabilities>,
    /// The session's skills and commands (only when asked for).
    pub commands: Option<SessionCommands>,
}

/// A session row with the facts only a live session has.
#[derive(Debug)]
pub struct SessionDetail {
    /// The session row (live state if it has an actor).
    pub session: Session,
    /// Approval requests the session is blocked on, oldest first.
    pub pending_approvals: Vec<ApprovalRequest>,
    /// What the session's harness reported.
    pub capabilities: Option<Capabilities>,
    /// The session's plugin selection and whether its harness has applied it.
    pub plugins: Option<fleet_core::plugins::SessionPluginsInfo>,
    /// The previous daemon may still own provider execution for this session.
    pub stale_legacy_owner: bool,
    pub fork_commit_unconfirmed: bool,
    pub dispatch_blocked: Option<String>,
    pub dispatch_unconfirmed: Option<TurnId>,
    pub dispatch_repair: Option<fleet_protocol::response::DispatchRepairResult>,
    /// The user item that started the row's last turn (`turns.user_item`).
    pub last_turn_user_item: Option<fleet_core::ItemId>,
    /// The remote client's message ID for the row's last turn, when hosted.
    pub last_turn_hosted_message_id: Option<String>,
    /// The user item that started the row's running turn (`turns.user_item`).
    pub running_turn_user_item: Option<fleet_core::ItemId>,
    /// The remote client's message ID for the running turn, when hosted.
    pub running_turn_hosted_message_id: Option<String>,
}

impl Env {
    pub(super) async fn get_session(&self, id: SessionId) -> ServiceResult<Session> {
        self.get_optional_session(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(id))
    }

    pub(super) async fn get_optional_session(
        &self,
        id: SessionId,
    ) -> ServiceResult<Option<Session>> {
        if let Some(live) = self.index.live(id) {
            return Ok(Some(live.shown_row()));
        }
        self.store()
            .read(move |conn| sessions::get(conn, id))
            .await
            .map_err(Into::into)
    }

    pub(super) async fn list_sessions(
        &self,
        filter: SessionFilter,
        page: PageRequest,
    ) -> ServiceResult<Page<Session>> {
        let limit = page.effective_limit();
        let states: Vec<SessionStateTag> = filter
            .states
            .iter()
            .copied()
            .filter_map(state_tag)
            .collect();
        if !filter.states.is_empty() && states.is_empty() {
            // Only states this build does not know: matches nothing.
            return Ok(Page::last(Vec::new()));
        }
        // The in-memory row of a live session is newer than the stored one
        // (the store lags the actor), so a state filter must be judged on the
        // overlaid row. A live session's stored state is always one of the
        // live ones, so widening the store query by those catches every
        // candidate; the exact filter is applied after the overlay.
        let wanted: Vec<SessionStateKind> = filter
            .states
            .iter()
            .copied()
            .filter(|k| state_tag(*k).is_some())
            .collect();
        let store_states = if wanted.is_empty() || self.index.is_empty() {
            states
        } else {
            let mut widened = states;
            for tag in LIVE_TAGS {
                if !widened.contains(&tag) {
                    widened.push(tag);
                }
            }
            widened
        };
        let interrupted_cause = filter.interrupted_cause;
        let store_filter = fleet_store::SessionFilter {
            pinned: filter.pinned,
            project: filter.project,
            worktree: filter.worktree,
            parent: filter.parent,
            root: filter.root,
            states: store_states,
            top_level: filter.top_level,
            include_hidden: filter.include_hidden,
            interrupted: filter.interrupted || interrupted_cause.is_some(),
        };
        let needle = filter.title_contains.as_deref().map(str::to_lowercase);
        let harness = filter.harness;

        let (mut rows, next) = if needle.is_none() && harness.is_none() {
            let spage = fleet_store::Page {
                after: page.after.as_deref().map(Cursor::from_token),
                limit,
            };
            let paged = self
                .store()
                .read(move |conn| sessions::list(conn, &store_filter, &spage))
                .await?;
            (paged.rows, paged.next.map(|c| c.as_str().to_owned()))
        } else {
            self.scan_filtered(store_filter, page.after, limit, |s| {
                harness.is_none_or(|h| s.harness.kind == h)
                    && needle
                        .as_deref()
                        .is_none_or(|n| s.title.to_lowercase().contains(n))
            })
            .await?
        };
        // The store decides pins: the actor stores a pin before the live row
        // follows, so a live row can lag the store for a moment.
        let stored_pins: Vec<bool> = rows.iter().map(|row| row.pinned).collect();
        self.index.overlay(&mut rows);
        for (row, pinned) in rows.iter_mut().zip(stored_pins) {
            row.pinned = pinned;
        }
        if filter.interrupted || interrupted_cause.is_some() {
            rows.retain(|row| row.interrupted.is_some());
        }
        if let Some(cause) = interrupted_cause {
            // shortcut: the store indexes interrupted_at, not the nested cause;
            // narrow the indexed candidates after the live row overlay.
            rows.retain(|row| {
                row.interrupted
                    .as_deref()
                    .is_some_and(|record| record.cause == cause)
            });
        }
        if !wanted.is_empty() {
            rows.retain(|row| wanted.contains(&SessionStateKind::from(&row.state)));
        }
        Ok(Page { items: rows, next })
    }

    /// Pages through the store applying `keep`, until `limit` rows matched or
    /// the scan budget ran out. The returned cursor resumes right after the
    /// last row *examined*, so no row is skipped or repeated.
    async fn scan_filtered(
        &self,
        store_filter: fleet_store::SessionFilter,
        mut after: Option<String>,
        limit: u32,
        keep: impl Fn(&Session) -> bool,
    ) -> ServiceResult<(Vec<Session>, Option<String>)> {
        let limit = limit as usize;
        let mut out = Vec::new();
        for _ in 0..MAX_SCAN_PAGES {
            let spage = fleet_store::Page {
                after: after.as_deref().map(Cursor::from_token),
                limit: u32::try_from(limit).unwrap_or(u32::MAX),
            };
            let filter = store_filter.clone();
            let paged = self
                .store()
                .read(move |conn| sessions::list(conn, &filter, &spage))
                .await?;
            let page_next = paged.next.map(|c| c.as_str().to_owned());
            let mut rows = paged.rows.into_iter();
            while let Some(row) = rows.next() {
                if !keep(&row) {
                    continue;
                }
                let resume = sessions::cursor_of(&store_filter, &row);
                out.push(row);
                if out.len() == limit {
                    let more = rows.len() > 0 || page_next.is_some();
                    return Ok((out, more.then(|| resume.as_str().to_owned())));
                }
            }
            match page_next {
                Some(token) => after = Some(token),
                None => return Ok((out, None)),
            }
        }
        // Budget exhausted with more to scan: hand back what matched so far.
        Ok((out, after))
    }

    /// Pages through the transcript: forward from `page.after`, or backward
    /// from `before` (newest page first, ascending within the page).
    pub(super) async fn transcript(
        &self,
        id: SessionId,
        page: PageRequest,
        before: Option<String>,
    ) -> ServiceResult<Page<Item>> {
        // An explicit history read must include the latest coalesced account
        // destination/count, even while its turn is still running.
        if self.deps.endpoints.has_account_route(id) {
            self.flush_transcript(id, FlushScope::Accounts).await?;
        }
        let limit = page.effective_limit();
        let paged = self
            .store()
            .read(move |conn| {
                if sessions::get(conn, id)?.is_none() {
                    return Ok(None);
                }
                let mut paged = if let Some(cursor) = before {
                    // An empty cursor starts at the newest item.
                    let cursor = (!cursor.is_empty()).then(|| Cursor::from_token(cursor));
                    items::page_before(conn, id, cursor.as_ref(), limit)?
                } else {
                    let spage = fleet_store::Page {
                        after: page.after.as_deref().map(Cursor::from_token),
                        limit,
                    };
                    items::page(conn, id, &spage)?
                };
                if fleet_store::kv::has_prefix(conn, &fleet_store::kv::hosted_message_prefix(id))? {
                    for row in &mut paged.rows {
                        if let Some(turn) = row.item.turn
                            && row.item.parent.is_none()
                            && matches!(
                                row.item.body,
                                fleet_core::event::ItemBody::Message {
                                    role: fleet_core::event::Role::User,
                                    ..
                                }
                            )
                            && fleet_store::turns::user_item(conn, id, turn).ok().flatten()
                                == Some(row.item.id)
                        {
                            row.item.hosted_message_id =
                                fleet_store::kv::hosted_message(conn, id, turn)?;
                        }
                    }
                }
                Ok(Some(paged))
            })
            .await?
            .ok_or_else(|| ServiceError::not_found(id))?;
        Ok(crate::paging::to_wire(paged, |row| row.item))
    }

    /// Asks the live actor of `id` (if any) to write what it is holding back
    /// and returns the complete session event floor for `All` (zero for the
    /// account-only barrier, which leaves ordinary item timers unchanged).
    /// `0` when the session has no actor: nothing newer can be published.
    pub(super) async fn flush_transcript(
        &self,
        id: SessionId,
        scope: FlushScope,
    ) -> ServiceResult<u64> {
        for _ in 0..MAX_ATTEMPTS {
            match self.index.get(id) {
                Some(Slot::Live(live)) => {
                    match live.call(|reply| Command::Flush { reply, scope }).await {
                        Ok(seq) => return Ok(seq),
                        Err(CallError::Rejected(e) | CallError::Busy(e)) => return Err(e),
                        // The actor ended; its last act was a durable write.
                        Err(CallError::Gone | CallError::Reopen) => {}
                    }
                }
                // Opening or a cold edit: no actor, so nothing is held back.
                Some(Slot::Opening(_)) | None => return Ok(0),
            }
            tokio::time::sleep(RETRY_PAUSE).await;
        }
        Err(ServiceError::unavailable(format!(
            "session {id} is closing; retry"
        )))
    }

    /// The bounded snapshot behind `open_session`: flush, then read the
    /// session row and its newest `tail` items.
    ///
    /// The caller registers its subscription **before** calling this; see
    /// [`fleet_protocol::SessionOpened`] for the guarantee that gives.
    pub(super) async fn open_snapshot(
        &self,
        id: SessionId,
        tail: u32,
        include_commands: bool,
    ) -> ServiceResult<OpenSnapshot> {
        let event_seq = self.flush_transcript(id, FlushScope::All).await?;
        let (mut session, paged) = self
            .store()
            .read(move |conn| {
                let Some(session) = sessions::get(conn, id)? else {
                    return Ok(None);
                };
                let paged = items::page_before(conn, id, None, tail)?;
                Ok(Some((session, paged)))
            })
            .await?
            .ok_or_else(|| ServiceError::not_found(id))?;
        let (pending_approvals, capabilities) = match self.index.live(id) {
            Some(live) => {
                // Someone is looking at it: the last-resort park prefers
                // tabs nobody opened recently.
                live.seen_by_person();
                session = live.shown_row();
                (live.approvals.lock().clone(), live.shown_caps())
            }
            // A parked or stopped session still offers the plan it keeps.
            None => (self.kept_plan(&session).await, None),
        };
        // Only for a subscription that asked for command sets: the list costs
        // store reads, and a client that did not ask has no use for it (it
        // can ask with `get_session_commands`). A failed computation (a store
        // hiccup) leaves the field empty too.
        let commands = if include_commands {
            self.commands_of(id).await.ok()
        } else {
            None
        };
        Ok(OpenSnapshot {
            session,
            before: paged.next.as_ref().map(|c| c.as_str().to_owned()),
            items: paged.rows.into_iter().map(|row| row.item).collect(),
            event_seq,
            pending_approvals,
            capabilities,
            commands,
        })
    }

    /// The session row plus its pending approvals and capabilities.
    pub(super) async fn session_detail(&self, id: SessionId) -> ServiceResult<SessionDetail> {
        let stale_legacy_owner = self.has_stale_owner(id).await?;
        // Capture the live facts first, then the row: a live session's row is
        // the in-memory one, so both come from the same instant.
        if let Some(live) = self.index.live(id) {
            let session = live.shown_row();
            let plugins = self.plugins_info(id).await.ok();
            let (dispatch_blocked, dispatch_unconfirmed, dispatch_repair) =
                Box::pin(self.dispatch_detail(id, session.state.is_live())).await?;
            let (last_turn_user_item, last_turn_hosted_message_id) =
                self.last_turn_user_item(&session).await?;
            let (running_turn_user_item, running_turn_hosted_message_id) =
                self.running_turn_user_item(&session).await?;
            return Ok(SessionDetail {
                session,
                pending_approvals: live.approvals.lock().clone(),
                capabilities: live.shown_caps(),
                plugins,
                stale_legacy_owner,
                fork_commit_unconfirmed: self.source_uses.fork_unconfirmed(id),
                dispatch_blocked,
                dispatch_unconfirmed,
                dispatch_repair,
                last_turn_user_item,
                last_turn_hosted_message_id,
                running_turn_user_item,
                running_turn_hosted_message_id,
            });
        }
        let session = self.get_session(id).await?;
        let record = self
            .deps
            .plugins
            .session_selection(id)
            .await?
            .unwrap_or_default();
        let plugins = Some(self.plugins_info_of(&session, record));
        let pending_approvals = self.kept_plan(&session).await;
        let (dispatch_blocked, dispatch_unconfirmed, dispatch_repair) =
            Box::pin(self.dispatch_detail(id, false)).await?;
        let (last_turn_user_item, last_turn_hosted_message_id) =
            self.last_turn_user_item(&session).await?;
        let (running_turn_user_item, running_turn_hosted_message_id) =
            self.running_turn_user_item(&session).await?;
        Ok(SessionDetail {
            session,
            pending_approvals,
            capabilities: None,
            plugins,
            stale_legacy_owner,
            fork_commit_unconfirmed: self.source_uses.fork_unconfirmed(id),
            dispatch_blocked,
            dispatch_unconfirmed,
            dispatch_repair,
            last_turn_user_item,
            last_turn_hosted_message_id,
            running_turn_user_item,
            running_turn_hosted_message_id,
        })
    }

    /// The user item that started `session`'s last turn, from the store
    /// (`turns.user_item`, the one source) and its hosted message ID, if any:
    /// `None` when no turn ended, the turn is not named, or the stored id is
    /// malformed.
    async fn last_turn_user_item(
        &self,
        session: &Session,
    ) -> ServiceResult<(Option<fleet_core::ItemId>, Option<String>)> {
        let turn = session.last_turn.as_ref().map(|last| last.turn);
        self.turn_user_item(session.id, turn).await
    }

    /// The user item that started the turn `session`'s state names as
    /// running, from the store, and its hosted message ID, if any: `None`
    /// when no turn runs or its prompt is not stored yet.
    async fn running_turn_user_item(
        &self,
        session: &Session,
    ) -> ServiceResult<(Option<fleet_core::ItemId>, Option<String>)> {
        let turn = match session.state {
            SessionState::Running { turn } | SessionState::AwaitingApproval { turn } => Some(turn),
            _ => None,
        };
        self.turn_user_item(session.id, turn).await
    }

    async fn turn_user_item(
        &self,
        session: SessionId,
        turn: Option<TurnId>,
    ) -> ServiceResult<(Option<fleet_core::ItemId>, Option<String>)> {
        let Some(turn) = turn else {
            return Ok((None, None));
        };
        match self
            .store()
            .read(move |conn| {
                let Some(item) = fleet_store::turns::user_item(conn, session, turn)? else {
                    return Ok((None, None));
                };
                let hosted = fleet_store::kv::hosted_message(conn, session, turn)?;
                Ok((Some(item), hosted))
            })
            .await
        {
            Ok(pair) => Ok(pair),
            // A malformed stored id costs only this optional field, never
            // the whole detail. The log names the turn, never the value.
            Err(fleet_store::StoreError::Corrupt(_)) => {
                tracing::warn!(
                    %session,
                    %turn,
                    "a stored turn user item is malformed; the session detail omits it"
                );
                Ok((None, None))
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn has_stale_owner(&self, id: SessionId) -> ServiceResult<bool> {
        self.check_owner_fence(id, true).await
    }

    pub(super) async fn has_restart_fence(&self, id: SessionId) -> ServiceResult<bool> {
        self.check_owner_fence(id, false).await
    }

    async fn check_owner_fence(
        &self,
        id: SessionId,
        include_detached: bool,
    ) -> ServiceResult<bool> {
        if self
            .hooks()
            .is_some_and(|hooks| hooks.has_recovered_charge(id))
        {
            return Ok(true);
        }
        let fenced = self
            .store()
            .read(move |conn| fleet_store::broker_delivery::owner_snapshot(conn, id))
            .await?;
        Ok(fenced.is_some_and(|owner| {
            owner.phase == fleet_store::broker_delivery::OwnerPhase::RecoveryOnly
                || (include_detached
                    && owner.has_execution_fence()
                    && self.index.live(id).is_none())
        }))
    }

    /// The proposed plan a session that is not live keeps
    /// (`Session::pending_plan`), as the request it is answered by.
    async fn kept_plan(&self, session: &Session) -> Vec<ApprovalRequest> {
        match session.pending_plan {
            Some(pending) => self
                .plan_request(session.id, pending)
                .await
                .into_iter()
                .collect(),
            None => Vec::new(),
        }
    }
}

impl Env {
    pub(super) async fn session_usage(
        &self,
        id: SessionId,
        page: PageRequest,
    ) -> ServiceResult<fleet_protocol::SessionUsage> {
        self.get_session(id).await?;
        self.store().flush().await?;
        self.store()
            .read(move |conn| {
                let snapshot = conn.unchecked_transaction()?;
                let (total, recorded_turns, reported_turns) =
                    fleet_store::turns::usage_total(&snapshot, id)?;
                let turns = fleet_store::turns::list_usage(
                    &snapshot,
                    id,
                    &fleet_store::Page {
                        limit: page.effective_limit(),
                        after: page.after.map(fleet_store::Cursor::from_token),
                    },
                )?;
                Ok(fleet_protocol::SessionUsage {
                    total,
                    recorded_turns,
                    reported_turns,
                    turns: Page {
                        items: turns
                            .rows
                            .into_iter()
                            .map(|row| fleet_protocol::TurnUsage {
                                turn: row.turn,
                                started_at: row.started_at,
                                ended_at: row.ended_at,
                                // Only a native end proves a completion.
                                outcome: row
                                    .outcome
                                    .filter(|outcome| {
                                        outcome.is_abnormal()
                                            || matches!(
                                                row.native_end,
                                                Some(fleet_store::NativeTurnEnd::Native { .. })
                                            )
                                    })
                                    .map(|outcome| outcome.clipped()),
                                usage: row.token_usage,
                            })
                            .collect(),
                        next: turns.next.map(|c| c.as_str().to_owned()),
                    },
                })
            })
            .await
            .map_err(Into::into)
    }
}
