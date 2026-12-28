//! Reading delegations: the protocol listing and the read-only tools
//! (`fleet_delegates`, `fleet_delegate_output`, `fleet_sessions`).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::event::{ContentBlock, Item, ItemBody, Role, TurnOutcome};
use fleet_core::model::{
    Delegation, DelegationPhase, DelegationStatus, DelegationWait, Session, SessionState,
};
use fleet_protocol::page::{Page, PageRequest};

use crate::sessions::QueuePlace;
use fleet_protocol::request::SessionFilter;
use fleet_store::{delegations, items, sessions};
use serde_json::{Value, json};

use super::Inner;
use super::args::{
    DelegatesArgs, ListFilter, MAX_OUTPUT_PAGE, MIN_OUTPUT_PAGE, OutputArgs, SessionUsageArgs,
    SessionsArgs, SessionsScope, list_limit, parse_id,
};
use super::catalog::OUTPUT_ENVELOPE_LIMIT;
use super::error::ToolError;
use super::state::{ReportTiming, Run, State};
use crate::error::ServiceResult;

pub(super) const NOTICE_OVERDUE: &str =
    "OVERDUE: A completion report is overdue. Read the child's result with fleet_delegate_output.";

const NOTICE_OVERDUE_GRACE: Duration = Duration::from_mins(5);

fn receiving_run<'a>(state: &'a State, row: &Delegation) -> Option<&'a Run> {
    state.runs.get(&row.child).filter(|run| {
        !run.settling
            && run.rec.generation == row.generation
            && !state.ends.contains_key(&row.child)
    })
}

/// Longest preview of a running delegate's latest text, in bytes.
const PROGRESS_PREVIEW: usize = 1024;
/// Most ancestors walked when checking that a delegate is a descendant.
const MAX_ANCESTORS: usize = 64;
/// Most items scanned backwards for a running delegate's latest text.
const PROGRESS_SCAN: u32 = 24;

/// Cuts `text` to at most `max` bytes on a character boundary.
pub(super) fn truncate_bytes(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// The answer text of an item: an assistant message's text blocks, joined, or
/// a proposed plan's Markdown.
pub(super) fn message_text(item: &Item) -> Option<String> {
    let content = match &item.body {
        ItemBody::Message {
            role: Role::Assistant,
            content,
        } => content,
        // A plan the agent proposed (Codex plan mode) is its answer: a
        // delegate in plan mode reports it.
        ItemBody::Plan {
            markdown: Some(plan),
            ..
        } => return (!plan.trim().is_empty()).then(|| plan.clone()),
        // As an older client sees it: the text after its label.
        ItemBody::FocusedResponse { .. } => {
            return item
                .downgraded_focused()
                .and_then(|older| message_text(&older));
        }
        _ => return None,
    };
    let text: Vec<&str> = content
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    (!text.is_empty()).then(|| text.join("\n"))
}

impl Inner {
    /// The current record of a delegation: the live one while it is active,
    /// else the stored one (after pending changes committed).
    pub(super) async fn record(&self, child: SessionId) -> Result<Option<Delegation>, ToolError> {
        if let Some(run) = self.state.lock().runs.get(&child) {
            return Ok(Some(run.rec.clone()));
        }
        self.persist.flush().await;
        // The run may have settled while we flushed.
        let stored = self
            .deps
            .store
            .read(move |conn| delegations::get(conn, child))
            .await?;
        Ok(stored)
    }

    /// The delegation `target` if `caller` is one of its ancestors.
    pub(super) async fn descendant(
        &self,
        caller: &Session,
        target: SessionId,
    ) -> Result<Delegation, ToolError> {
        let rec = self
            .record(target)
            .await?
            .ok_or_else(|| ToolError::not_found(format!("no delegate {target}")))?;
        self.check_descendant(caller, rec).await
    }

    async fn check_descendant(
        &self,
        caller: &Session,
        rec: Delegation,
    ) -> Result<Delegation, ToolError> {
        let denied = || ToolError::unavailable("that delegate is not one of your descendants");
        if rec.root != caller.root {
            return Err(denied());
        }
        let mut cur = rec.parent;
        for _ in 0..MAX_ANCESTORS {
            if cur == caller.id {
                return Ok(rec);
            }
            match self.parent_of(cur).await? {
                Some(up) => cur = up,
                None => break,
            }
        }
        Err(denied())
    }

    /// The parent of the session or delegation `id`, from memory when it is
    /// active (the broker's runs, the live session index) and from the
    /// session row otherwise. No commit barrier or delegation read: the link
    /// never changes once the session exists.
    async fn parent_of(&self, id: SessionId) -> Result<Option<SessionId>, ToolError> {
        if let Some(run) = self.state.lock().runs.get(&id) {
            return Ok(Some(run.rec.parent));
        }
        Ok(self
            .sessions
            .get_optional(id)
            .await
            .map_err(|_| ToolError::read_unavailable("the delegation ancestry"))?
            .and_then(|row| row.parent))
    }

    // ---- protocol ------------------------------------------------------------

    pub(super) async fn list_delegations(
        &self,
        parent: SessionId,
        page: PageRequest,
    ) -> ServiceResult<Page<Delegation>> {
        let paged = self.children_page(parent, &page, false).await?;
        Ok(paged)
    }

    /// One page of `parent`'s delegations, newest state overlaid.
    async fn children_page(
        &self,
        parent: SessionId,
        page: &PageRequest,
        active_only: bool,
    ) -> ServiceResult<Page<Delegation>> {
        self.persist.flush().await;
        let spage = crate::paging::to_store(page);
        let limit = page.effective_limit();
        let spage = fleet_store::Page { limit, ..spage };
        let paged = self
            .deps
            .store
            .read(move |conn| delegations::children_by(conn, parent, &spage, active_only))
            .await?;
        let live = self.state.lock();
        let items = paged
            .rows
            .into_iter()
            .map(|stored| {
                live.runs
                    .get(&stored.child)
                    .map_or(stored, |r| r.rec.clone())
            })
            .filter(|d| !active_only || !d.status.is_terminal())
            .collect();
        Ok(Page {
            items,
            next: paged.next.map(|c| c.as_str().to_owned()),
        })
    }

    /// The lines about delegates that show no event.
    pub(super) fn silent_lines(&self, rows: &[Delegation]) -> HashMap<SessionId, String> {
        let st = self.state.lock();
        let line = |id| {
            let run = st.runs.get(&id)?;
            Some((id, super::settle::silent_line(&run.rec, run.silent()?)))
        };
        rows.iter().filter_map(|row| line(row.child)).collect()
    }

    /// Uses live report identities, plus durable unread evidence for dropped batches.
    pub(super) async fn overdue_receivers(&self, rows: &[Delegation]) -> HashSet<SessionId> {
        let dropped: Vec<_> = {
            let state = self.state.lock();
            rows.iter()
                .filter_map(|row| receiving_run(&state, row))
                .flat_map(|run| {
                    run.dropped_reports
                        .iter()
                        .map(|(&key, watch)| (run.rec.child, key, watch.revision))
                })
                .collect()
        };
        let unread = if dropped.is_empty() {
            HashMap::new()
        } else {
            #[cfg(test)]
            let fail = rows
                .iter()
                .any(|row| self.gates.overdue_lookup.take(row.child));
            let unread = self
                .deps
                .store
                .read(move |conn| {
                    #[cfg(test)]
                    if fail {
                        return Err(fleet_store::StoreError::Corrupt(
                            "test diagnostic lookup".into(),
                        ));
                    }
                    let mut unread = HashMap::new();
                    for watch @ (parent, (child, generation), _) in dropped {
                        if let Some(rec) = delegations::get(conn, child)?
                            && rec.parent == parent
                            && !rec.notified
                            && rec.status.is_terminal()
                            && let Some(result) = rec.latest_result()
                            && result.generation == generation
                        {
                            unread.insert(watch, result.finished_at);
                        }
                    }
                    Ok(unread)
                })
                .await;
            #[cfg(test)]
            for row in rows {
                self.gates.overdue_read.pause(row.child).await;
            }
            match unread {
                Ok(unread) => unread,
                Err(error) => {
                    tracing::warn!(%error, "dropped notice evidence unavailable");
                    HashMap::new()
                }
            }
        };
        let state = self.state.lock();
        let limits = self.limits();
        let now = self.deps.clock.now();
        rows.iter()
            .filter_map(|row| {
                let run = receiving_run(&state, row)?;
                let overdue = state.notices.get(&row.child).is_some_and(|batch| {
                    batch.has_overdue(
                        run.rec.generation,
                        now,
                        limits.notice_quiet,
                        limits.notice_cap,
                        NOTICE_OVERDUE_GRACE,
                    )
                }) || run.dropped_reports.iter().any(|(&key, watch)| {
                    unread
                        .get(&(row.child, key, watch.revision))
                        .is_some_and(|&finished| {
                            watch
                                .timing
                                .unwrap_or(ReportTiming::Recovered(finished))
                                .is_overdue(now, limits.notice_cap, NOTICE_OVERDUE_GRACE)
                        })
                });
                overdue.then_some(row.child)
            })
            .collect()
    }

    // ---- fleet_delegates -----------------------------------------------------

    pub(super) async fn delivery_page(
        &self,
        parent: SessionId,
        page: &PageRequest,
    ) -> ServiceResult<Page<fleet_core::model::DelegationDeliveryOutcome>> {
        let spage = fleet_store::Page {
            limit: page.effective_limit(),
            ..crate::paging::to_store(page)
        };
        let paged = self
            .deps
            .store
            .read(move |conn| fleet_store::broker_delivery::cutover::outcomes(conn, parent, &spage))
            .await?;
        Ok(crate::paging::to_wire(paged, std::convert::identity))
    }

    pub(super) async fn tool_delegates(
        &self,
        caller: SessionId,
        args: DelegatesArgs,
        admitted: Option<&Session>,
    ) -> Result<Value, ToolError> {
        let me = self.read_caller(caller, admitted).await?;
        let parent = match args.under.as_deref() {
            Some(under) => {
                let id: SessionId = parse_id(under, "under")?;
                self.descendant(&me, id).await?;
                id
            }
            None => me.id,
        };
        let page = PageRequest {
            limit: list_limit(args.limit),
            after: args.cursor.filter(|c| !c.is_empty()),
        };
        if args.status == Some(ListFilter::Delivery) {
            let page = self.delivery_page(parent, &page).await?;
            let outcomes: Vec<_> = page
                .items
                .iter()
                .map(|row| {
                    json!({
                        "parent": row.parent,
                        "child": row.child,
                        "generation": row.generation,
                        "outcome": row.outcome,
                        "detail": row.outcome.label(),
                    })
                })
                .collect();
            return Ok(json!({ "ok": true, "delivery": outcomes, "next_cursor": page.next }));
        }
        let only_active = args.status == Some(ListFilter::Active);
        let page = self.children_page(parent, &page, only_active).await?;
        let rows = self.rows_with_sessions(&page.items).await?;
        #[cfg(test)]
        for row in &page.items {
            self.gates.overdue.pause(row.child).await;
        }
        let overdue = self.overdue_receivers(&page.items).await;
        let mut silent = self.silent_lines(&page.items);
        // Where each waiting delegate is in line: its tree's queue, or the
        // daemon's queue for a live session (a ticket, placed below without
        // the broker's lock).
        let places: Vec<Place> = {
            let st = self.state.lock();
            page.items
                .iter()
                .map(|d| match d.waiting_on {
                    Some(DelegationWait::LiveSessions) => st
                        .runs
                        .get(&d.child)
                        .and_then(|r| r.live_ticket)
                        .map_or(Place::None, Place::Live),
                    // Queued, or running but waiting for a slot for its next
                    // turn (a follow-up behind a full tree).
                    _ if d.status == DelegationStatus::Queued
                        || d.phase == DelegationPhase::Idle =>
                    {
                        st.queue_position(d.root, d.child)
                            .map_or(Place::None, Place::Tree)
                    }
                    _ => Place::None,
                })
                .collect()
        };
        let positions = places.into_iter().map(|place| match place {
            Place::None => None,
            Place::Tree(pos) => Some(QueuePlace::At(pos)),
            Place::Live(ticket) => self.sessions.live_queue_position(ticket),
        });
        let delegates: Vec<Value> = page
            .items
            .iter()
            .zip(rows.iter())
            .zip(positions)
            .map(|((d, s), pos)| {
                let mut row = delegate_json(d, s.as_ref(), pos);
                if overdue.contains(&d.child) {
                    row["notice_overdue"] = json!(NOTICE_OVERDUE);
                }
                if let Some(line) = silent.remove(&d.child) {
                    row["no_event"] = json!(line);
                }
                row
            })
            .collect();
        Ok(json!({
            "ok": true,
            "delegates": delegates,
            "next_cursor": page.next,
        }))
    }

    /// The session rows of `recs` (`None` for a delegation without a session
    /// yet).
    async fn rows_with_sessions(
        &self,
        recs: &[Delegation],
    ) -> Result<Vec<Option<Session>>, ToolError> {
        let ids: Vec<SessionId> = recs.iter().map(|d| d.child).collect();
        let rows = self
            .deps
            .store
            .read(move |conn| {
                ids.into_iter()
                    .map(|id| sessions::get(conn, id))
                    .collect::<Result<Vec<_>, _>>()
            })
            .await?;
        // A live session's row in memory is newer than the stored one.
        Ok(
            futures::future::join_all(rows.into_iter().zip(recs).map(|(stored, d)| async move {
                match self.sessions.get(d.child).await {
                    Ok(live) => Some(live),
                    Err(_) => stored,
                }
            }))
            .await,
        )
    }

    // ---- fleet_delegate_output -----------------------------------------------

    pub(super) async fn tool_output(
        &self,
        caller: SessionId,
        args: OutputArgs,
        admitted: Option<&Session>,
    ) -> Result<Value, ToolError> {
        let me = self.read_caller(caller, admitted).await?;
        let child: SessionId = parse_id(&args.delegate, "delegate")?;
        let live = self
            .state
            .lock()
            .runs
            .get(&child)
            .map(|run| run.rec.clone());
        let rec = if let Some(live) = live {
            live
        } else {
            self.persist.flush().await;
            self.deps
                .store
                .read(move |conn| delegations::inspect(conn, child))
                .await?
                .ok_or_else(|| ToolError::not_found(format!("no delegate {child}")))?
        };
        let rec = self.check_descendant(&me, rec).await?;

        let unstarted = rec.status.is_terminal() && rec.results.is_empty();
        let result = match args.generation {
            Some(g) if !(unstarted && g == rec.generation) => {
                let mut result = rec.result_of(g).cloned();
                if result.is_none() && self.delivery.get().is_some() {
                    let id = fleet_store::broker_delivery::GenerationId {
                        parent: rec.parent,
                        child,
                        generation: g,
                    };
                    result = self
                        .deps
                        .store
                        .read(move |conn| {
                            Ok(fleet_store::broker_delivery::generation(conn, id)?
                                .and_then(|snapshot| snapshot.record.result_of(g).cloned()))
                        })
                        .await?;
                }
                Some(result.ok_or_else(|| ToolError::not_found(format!(
                    "delegate {child} has no retained result for generation {g} (it is on generation {}; {} retained in the current record)",
                    rec.generation,
                    rec.results.len()
                )))?)
            }
            _ => rec.latest_result().cloned(),
        };
        let current_generation = rec.generation;
        let mut out = json!({
            "ok": true,
            "delegate": child,
            "title": rec.description,
            "status": rec.status.as_str(),
            "phase": rec.phase.as_str(),
            "generation": current_generation,
        });
        if let Ok(session) = self.sessions.get(child).await {
            add_settings(&mut out, &session);
        }
        if self
            .deps
            .store
            .read(move |conn| fleet_store::kv::transcript_gap(conn, child))
            .await?
        {
            out["transcript_notice"] = json!(crate::sessions::TRANSCRIPT_GAP_NOTICE);
        }
        let Some(result) = result else {
            // Nothing finished yet: report progress, not a result.
            out["result_available"] = json!(false);
            if !rec.status.is_terminal() {
                if let Some(preview) = self.progress_preview(child).await {
                    out["progress"] = json!(preview);
                }
                out["note"] =
                    json!("no run has finished yet; a completion notice will arrive when it does");
            } else if let Some(reason) = &rec.reason {
                out["reason"] = json!(reason);
            }
            return Ok(out);
        };
        out["result_available"] = json!(true);
        out["result_generation"] = json!(result.generation);
        out["result_status"] = json!(result.status.as_str());
        if let Some(reason) = &result.reason {
            out["reason"] = json!(reason);
        }
        if !result.unconfirmed_children.is_empty() {
            out["unconfirmed_children"] = json!(result.unconfirmed_children);
        }
        let text = match result.item {
            Some(item) => self.answer_text(child, item).await?.unwrap_or_default(),
            None => String::new(),
        };
        // The first line of such an excerpt is about the answer. The second says how to read it.
        if result.status == DelegationStatus::Failed && !text.is_empty() {
            out["note"] = json!(result.excerpt.lines().next());
        }
        let offset = args.offset.unwrap_or(0);
        let limit = args
            .limit
            .unwrap_or(MAX_OUTPUT_PAGE)
            .clamp(MIN_OUTPUT_PAGE, MAX_OUTPUT_PAGE);
        fit_answer(&mut out, &text, offset, limit)?;
        if rec.parent == caller && self.delivery.get().is_some() {
            let mut state = self.state.lock();
            let key = (child, result.generation);
            if let Some(batch) = state.notices.get_mut(&caller) {
                batch.output_read(key);
            }
            if let Some(run) = state.runs.get_mut(&caller)
                && run.unresolved_delivery.contains(&key)
            {
                run.read_reports.insert(key);
            }
        }
        Ok(out)
    }

    /// The full text of a delegate's answer item.
    async fn answer_text(
        &self,
        child: SessionId,
        item: fleet_core::ItemId,
    ) -> Result<Option<String>, ToolError> {
        let row = self
            .deps
            .store
            .read(move |conn| items::get(conn, child, item))
            .await?;
        Ok(row.and_then(|r| message_text(&r.item)))
    }

    /// The start of the latest assistant text of a running delegate.
    async fn progress_preview(&self, child: SessionId) -> Option<String> {
        let page = self
            .deps
            .store
            .read(move |conn| items::page_before(conn, child, None, PROGRESS_SCAN))
            .await
            .ok()?;
        page.rows
            .iter()
            .rev()
            .find_map(|r| message_text(&r.item))
            .map(|t| truncate_bytes(&t, PROGRESS_PREVIEW).to_owned())
    }

    pub(super) async fn tool_session_usage(
        &self,
        caller: SessionId,
        args: SessionUsageArgs,
        admitted: Option<&Session>,
    ) -> Result<Value, ToolError> {
        let me = self.read_caller(caller, admitted).await?;
        let id = args
            .session
            .as_deref()
            .map(|id| parse_id::<SessionId>(id, "session"))
            .transpose()?
            .unwrap_or(caller);
        let target = self.sessions.get(id).await?;
        let same_project = me.project_id.is_some() && me.project_id == target.project_id;
        if me.root != target.root && !same_project {
            return Err(ToolError::unavailable(
                "the session is outside your project and delegation tree",
            ));
        }
        let mut usage = self
            .sessions
            .usage(
                id,
                PageRequest {
                    after: args.cursor,
                    limit: args.limit.unwrap_or(100),
                },
            )
            .await?;
        if id != caller {
            // Another session learns how a turn ended, not the failure text.
            for turn in &mut usage.turns.items {
                if let Some(TurnOutcome::Failed { message, .. }) = &mut turn.outcome {
                    message.clear();
                }
            }
        }
        serde_json::to_value(usage).map_err(|e| ToolError::new("runtime_error", e.to_string()))
    }

    // ---- fleet_sessions ------------------------------------------------------

    pub(super) async fn tool_sessions(
        &self,
        caller: SessionId,
        args: SessionsArgs,
        admitted: Option<&Session>,
    ) -> Result<Value, ToolError> {
        let me = self.read_caller(caller, admitted).await?;
        let scope = args.scope.unwrap_or_default();
        let mut filter = SessionFilter {
            title_contains: args.title_contains.filter(|t| !t.trim().is_empty()),
            interrupted: args.interrupted.unwrap_or(false) || args.interrupted_cause.is_some(),
            interrupted_cause: args.interrupted_cause.map(Into::into),
            ..SessionFilter::default()
        };
        match scope {
            SessionsScope::Project => {
                filter.project = Some(me.project_id.ok_or_else(|| {
                    ToolError::invalid(
                        "your session is not in a project; use scope `tree` or `children`, or \
                         `fleet_delegates` for delegate status. For project scope, start a new \
                         session with `worktree` instead of `cwd`, even inside a Fleet checkout",
                    )
                })?);
            }
            SessionsScope::Tree => filter.root = Some(me.root),
            SessionsScope::Children => filter.parent = Some(me.id),
        }
        let page = PageRequest {
            limit: list_limit(args.limit),
            after: args.cursor.filter(|c| !c.is_empty()),
        };
        let page = self.sessions.list(filter, page).await?;
        let rows: Vec<Value> = page.items.iter().map(|s| session_json(s, me.id)).collect();
        Ok(json!({"ok": true, "sessions": rows, "next_cursor": page.next}))
    }
}

/// Puts the page of `text` at `offset` (at most `limit` bytes) into `out`,
/// shrinking it until the whole reply fits the consumer's tool-result limit.
fn fit_answer(out: &mut Value, text: &str, offset: u64, limit: u32) -> Result<(), ToolError> {
    let total = text.len();
    let start = usize::try_from(offset).unwrap_or(usize::MAX);
    if start > total {
        return Err(ToolError::invalid(format!(
            "offset {offset} is past the end of the answer ({total} bytes)"
        )));
    }
    if start != 0 && !text.is_char_boundary(start) {
        return Err(ToolError::invalid(format!(
            "offset {offset} is not on a character boundary; use the `next_offset` of the previous page"
        )));
    }
    let rest = &text[start..];
    let mut take = (limit as usize).min(rest.len());
    loop {
        let page = truncate_bytes(rest, take);
        let end = start + page.len();
        let mut answer = json!({
            "text": page,
            "offset": start,
            "bytes": page.len(),
            "total_bytes": total,
            "truncated": end < total,
        });
        if end < total {
            answer["next_offset"] = json!(end);
        }
        out["answer"] = answer;
        // JSON escaping can make the page larger than its bytes: shrink.
        let size = out.to_string().len();
        if size <= OUTPUT_ENVELOPE_LIMIT || take <= MIN_OUTPUT_PAGE as usize {
            return Ok(());
        }
        // Scale the page by how far over we are (with a margin), then retry.
        let scaled = take as u128 * OUTPUT_ENVELOPE_LIMIT as u128 * 9 / 10 / size as u128;
        take = usize::try_from(scaled)
            .unwrap_or(MIN_OUTPUT_PAGE as usize)
            .clamp(MIN_OUTPUT_PAGE as usize, take - 1);
    }
}

/// Says where a waiting delegate is in line: `queue_position` (1-based),
/// or, far back in the daemon's queue for live sessions, `queue_position_over`
/// (only counted that far).
pub(super) fn put_place(v: &mut Value, place: QueuePlace) {
    match place {
        QueuePlace::At(n) => v["queue_position"] = json!(n),
        QueuePlace::Beyond(n) => v["queue_position_over"] = json!(n),
    }
}

/// Where a listed delegate waits.
enum Place {
    None,
    /// In its tree's queue, at this place.
    Tree(usize),
    /// In the daemon's queue for a live session, with this ticket.
    Live(u64),
}

/// One delegate as the tools show it.
pub(super) fn delegate_json(
    d: &Delegation,
    s: Option<&Session>,
    queue_position: Option<QueuePlace>,
) -> Value {
    let mut v = json!({
        "delegate": d.child,
        "title": d.description,
        "status": d.status.as_str(),
        "phase": d.phase.as_str(),
        "generation": d.generation,
        "depth": d.depth,
        "result_available": !d.results.is_empty(),
        "notified": d.notified,
    });
    if let Some(reason) = &d.reason {
        v["reason"] = json!(reason);
    }
    if let Some(wait) = d.waiting_on {
        // The limit it waits on, by the name `fleet daemon limits` uses.
        v["waiting_on"] = json!(wait.limit());
    }
    if let Some(place) = queue_position {
        put_place(&mut v, place);
    }
    if let Some(s) = s {
        v["harness"] = json!(harness_name(s));
        add_settings(&mut v, s);
        v["session_state"] = json!(state_name(s));
        add_background(&mut v, s);
    }
    v
}

/// The model and thinking effort `s` is set to run (absent: the agent's
/// defaults).
fn add_settings(v: &mut Value, s: &Session) {
    if s.state == SessionState::Starting {
        v["settings_provisional"] = json!(true);
    }
    if let Some(model) = &s.model {
        v["model"] = json!(model);
    }
    if let Some(effort) = &s.reasoning_effort {
        v["reasoning_effort"] = json!(effort);
    }
}

/// Says that `s` is waiting on background work: `background` lists the
/// tasks, so a session whose `state` is `idle` is not mistaken for finished.
/// Absent while there is none.
fn add_background(v: &mut Value, s: &Session) {
    if s.background.is_empty() {
        return;
    }
    let now = fleet_core::Timestamp::now();
    v["background"] = s
        .background
        .iter()
        .map(|t| {
            json!({
                "task": t.id,
                "kind": t.kind.as_str(),
                "description": t.description,
                "running_secs": now.since(t.started_at).as_secs(),
            })
        })
        .collect();
}

fn session_json(s: &Session, me: SessionId) -> Value {
    let mut v = json!({
        "session": s.id,
        "title": s.title,
        "harness": harness_name(s),
        "state": state_name(s),
        "depth": s.depth,
        "labels": s.labels,
        "you": s.id == me,
    });
    if let Some(parent) = s.parent {
        v["parent"] = json!(parent);
    }
    if let Some(model) = &s.model {
        v["model"] = json!(model);
    }
    if let Some(w) = s.worktree_id {
        v["worktree"] = json!(w);
    }
    if let Some(interruption) = s.interrupted.as_deref() {
        v["interrupted"] = json!({
            "at": interruption.at,
            "cause": interruption.cause,
            "mid_turn": interruption.mid_turn,
        });
        if let Some(resume_error) = &interruption.resume_error {
            v["interrupted"]["resume_error"] = json!(resume_error);
        }
        if let Some(limit) = &interruption.limit {
            v["interrupted"]["limit"] = json!({"resets_at": limit.resets_at, "kind": limit.kind});
        }
    }
    add_background(&mut v, s);
    v
}

fn harness_name(s: &Session) -> &'static str {
    use fleet_core::model::HarnessKind;
    match s.harness.kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "acp",
        HarnessKind::Fake => "fake",
    }
}

fn state_name(s: &Session) -> String {
    use fleet_protocol::request::SessionStateKind;
    format!("{:?}", SessionStateKind::from(&s.state)).to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::Timestamp;
    use fleet_core::model::{
        HarnessKind, HarnessRef, Interruption, InterruptionCause, NativeRef, PermissionMode,
        SessionState,
    };

    fn out() -> Value {
        json!({"ok": true, "delegate": "ses_x"})
    }

    #[test]
    fn session_listing_includes_interruption_details() {
        let id = SessionId::new();
        let session = Session {
            pinned: false,
            speed: fleet_core::SessionSpeed::Normal,
            id,
            parent: None,
            root: id,
            depth: 0,
            project_id: None,
            worktree_id: None,
            cwd: std::path::PathBuf::from("/tmp/worktree"),
            harness: HarnessRef::new(HarnessKind::Fake),
            model: None,
            reasoning_effort: None,
            permission_mode: PermissionMode::Ask,
            endpoint: None,
            title: "interrupted".into(),
            state: SessionState::Idle,
            native: NativeRef::default(),
            created_at: Timestamp(10),
            last_active_at: Timestamp(20),
            tab_order: 10,
            hidden: false,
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
            last_turn: None,
            interrupted: Some(Box::new(Interruption {
                at: Timestamp(30),
                cause: InterruptionCause::Crash,
                mid_turn: true,
                cancelled_approvals: 0,
                continued: false,
                resume_error: Some("resume failed".into()),
                limit: None,
            })),
            checkout: None,
            open_questions: 0,
            focus: false,
        };

        let row = session_json(&session, id);
        assert_eq!(row["interrupted"]["at"], 30);
        assert_eq!(row["interrupted"]["cause"], "crash");
        assert_eq!(row["interrupted"]["mid_turn"], true);
        assert_eq!(row["interrupted"]["resume_error"], "resume failed");
    }

    #[test]
    fn pages_cover_the_answer_without_gaps_or_splitting_characters() {
        let text = "héllo wörld, ünïcode ✓ ".repeat(50);
        let mut offset = 0u64;
        let mut seen = String::new();
        let mut pages = 0;
        loop {
            let mut o = out();
            fit_answer(&mut o, &text, offset, 37).unwrap();
            let a = &o["answer"];
            seen.push_str(a["text"].as_str().unwrap());
            pages += 1;
            assert!(a["bytes"].as_u64().unwrap() <= 37);
            if a["truncated"].as_bool().unwrap() {
                offset = a["next_offset"].as_u64().unwrap();
            } else {
                assert!(a.get("next_offset").is_none());
                break;
            }
        }
        assert_eq!(seen, text);
        assert!(pages > 3);
    }

    #[test]
    fn a_mid_character_or_out_of_range_offset_is_refused() {
        let text = "é".repeat(10);
        let mut o = out();
        assert!(fit_answer(&mut o, &text, 1, 100).is_err());
        assert!(fit_answer(&mut o, &text, 21, 100).is_err());
        fit_answer(&mut o, &text, 20, 100).unwrap();
        assert_eq!(o["answer"]["text"], "");
        assert_eq!(o["answer"]["truncated"], false);
    }

    #[test]
    fn the_whole_reply_stays_within_the_tool_result_limit() {
        // Control characters expand 6x when JSON-escaped.
        let text = "\u{1}".repeat(40_000);
        let mut o = out();
        fit_answer(&mut o, &text, 0, MAX_OUTPUT_PAGE).unwrap();
        assert!(o.to_string().len() <= OUTPUT_ENVELOPE_LIMIT);
        assert_eq!(o["answer"]["truncated"], true);
        let page = o["answer"]["bytes"].as_u64().unwrap();
        assert!(page > 8_000 && page < 40_000, "{page}");
        // Plain text up to the limit fits in one page minus the envelope.
        let plain = "a".repeat(100_000);
        let mut o = out();
        fit_answer(&mut o, &plain, 0, MAX_OUTPUT_PAGE).unwrap();
        assert!(o.to_string().len() <= OUTPUT_ENVELOPE_LIMIT);
        assert_eq!(o["answer"]["truncated"], true);
    }

    #[test]
    fn truncation_respects_character_boundaries() {
        assert_eq!(truncate_bytes("héllo", 2), "h");
        assert_eq!(truncate_bytes("héllo", 3), "hé");
        assert_eq!(truncate_bytes("abc", 10), "abc");
    }
}
