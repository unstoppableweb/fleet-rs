//! Following one turn to its end (`--wait`).
//!
//! Assistant text streams to stdout as it arrives; everything else (tool
//! calls, approval notices, notices) goes to stderr, so stdout stays pipeable.
//! With `--json`, every event for the session is a JSON line and the last
//! line is the result.

use std::collections::{HashMap, HashSet};
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_client::{Client, Subscription, SubscriptionItem, TurnSubmission};
use fleet_core::event::{
    ApprovalRequest, Delta, EventKind, ItemBody, Notice, Role, TurnInput, TurnOutcome,
};
use fleet_core::model::SessionState;
use fleet_core::{ItemId, RequestId, SessionId, TurnId};
use fleet_protocol::response::TurnReplay;
use fleet_protocol::{DeltaBatch, EventBody, RequestMeta, SubscriptionFilter, Topics};
use serde::Serialize;

use crate::out::{json, line, note, raw};
use crate::render;

/// A subscription limited to one session, with deltas.
pub(crate) async fn watch_session(client: &Client, session: SessionId) -> Result<Subscription> {
    client
        .subscribe(
            SubscriptionFilter {
                sessions: vec![session],
                include_deltas: true,
                topics: Topics {
                    sessions: true,
                    projects: false,
                    worktrees: false,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await
        .context("subscribe to the session")
}

#[derive(Serialize)]
struct ResultLine<'a> {
    r#type: &'static str,
    session: SessionId,
    turn: TurnId,
    outcome: &'a TurnOutcome,
    /// Requests still waiting once the turn ended (a plan it proposed).
    #[serde(skip_serializing_if = "approvals_empty")]
    pending_approvals: Option<Vec<ApprovalRequest>>,
}

#[expect(clippy::ref_option, reason = "signature required by Serde")]
fn approvals_empty(approvals: &Option<Vec<ApprovalRequest>>) -> bool {
    approvals.as_ref().is_some_and(Vec::is_empty)
}

#[derive(Serialize)]
struct PendingApprovalsLine<'a> {
    r#type: &'static str,
    session: SessionId,
    turn: TurnId,
    pending_approvals: &'a [ApprovalRequest],
}

/// Sends `input` as a turn of `session` and follows it until `TurnEnded`.
///
/// Subscribe before sending. A held or queued receipt ends the wait.
#[expect(
    clippy::too_many_arguments,
    reason = "the send's own fields, passed through to submit_turn unchanged"
)]
pub(crate) async fn run_turn(
    client: &Client,
    session: SessionId,
    input: TurnInput,
    as_json: bool,
    options: fleet_protocol::request::SendOptions,
    if_busy: fleet_protocol::request::SendTurnIfBusy,
    meta: RequestMeta,
    source_label: Option<compact_str::CompactString>,
) -> Result<ExitCode> {
    let steering = options.steer;
    let events = watch_session(client, session).await?;
    let send = async {
        client
            .submit_turn(session, input, options, if_busy, meta, source_label)
            .await
            .context("send the prompt")
    };
    follow_submission(client, session, events, Box::pin(send), as_json, steering).await
}

/// Starts a turn of `session` with `start` (a send, or a compaction that may
/// wait for the running turn) and follows it until `TurnEnded`. The
/// subscription is created before `start` is polled, so nothing of the turn
/// can be missed. Exit code 0 only for a completed turn.
pub(crate) async fn follow_turn(
    client: &Client,
    session: SessionId,
    start: impl std::future::Future<Output = Result<TurnId>>,
    as_json: bool,
    steering: bool,
) -> Result<ExitCode> {
    follow_submission(
        client,
        session,
        watch_session(client, session).await?,
        Box::pin(async { start.await.map(TurnSubmission::Started) }),
        as_json,
        steering,
    )
    .await
}

/// Follows the exact initial turn accepted by create, without sending it again.
pub(crate) async fn follow_created_turn(
    client: &Client,
    session: SessionId,
    turn: impl std::future::Future<Output = Result<TurnId>>,
    events: Subscription,
    as_json: bool,
) -> Result<ExitCode> {
    let turn = async { turn.await.map(TurnSubmission::Started) };
    follow_submission(client, session, events, Box::pin(turn), as_json, false).await
}

async fn follow_submission(
    client: &Client,
    session: SessionId,
    mut events: Subscription,
    mut send: std::pin::Pin<Box<impl std::future::Future<Output = Result<TurnSubmission>>>>,
    as_json: bool,
    steering: bool,
) -> Result<ExitCode> {
    let mut view = View::new();
    let mut turn: Option<TurnId> = None;
    let mut gap = None;
    let mut approvals_read = Ok(());
    let mut ended: HashMap<TurnId, TurnOutcome> = HashMap::new();

    let outcome = loop {
        view.offer(client, session).await;
        if let (Some(turn), Some(reason)) = (turn, &gap) {
            bail!(
                "events may have been missed for turn {turn} ({reason}); check `fleet session show {session}`"
            );
        }
        if let Some(outcome) = turn.and_then(|t| ended.remove(&t)) {
            break outcome;
        }
        let mut handle = |item: SubscriptionItem| -> Result<Option<String>> {
            if as_json {
                json(&item)?;
            }
            match item {
                SubscriptionItem::Event(envelope) => {
                    if let EventBody::Session { event, .. } = envelope.body
                        && event.session == session
                    {
                        view.event(event.kind, as_json, &mut ended)?;
                    }
                }
                SubscriptionItem::Deltas(batch) => view.deltas(session, &batch, as_json)?,
                SubscriptionItem::SnapshotRequired(reason) => {
                    return Ok(Some(render::snapshot_reason(reason).into()));
                }
            }
            Ok(None)
        };
        tokio::select! {
            biased;
            sent = &mut send, if turn.is_none() => {
                let submission = sent?;
                if !matches!(submission, TurnSubmission::Started(_) | TurnSubmission::Replayed(_, TurnReplay::Running)) {
                    view.finish(as_json)?;
                }
                let accepted = match submission {
                    TurnSubmission::Started(turn) | TurnSubmission::Replayed(turn, TurnReplay::Running) => turn,
                    TurnSubmission::Replayed(id, TurnReplay::Ended { outcome }) => {
                        if !as_json && matches!(outcome, TurnOutcome::Completed) {
                            note(&format!("turn {id} completed"));
                        }
                        turn = Some(id);
                        break outcome;
                    }
                    TurnSubmission::Replayed(_, TurnReplay::EndUnknown) => bail!("{}", fleet_protocol::response::HANDOFF_NOTE),
                    TurnSubmission::Held(turn) => return held(session, turn, as_json).map(|()| ExitCode::SUCCESS),
                    TurnSubmission::Queued { turn, queue_position } => {
                        return queued(session, turn, queue_position, as_json).map(|()| ExitCode::SUCCESS);
                    }
                };
                turn = Some(accepted);
                if steering && gap.is_none() && !ended.contains_key(&accepted) {
                    // An existing turn's approval may predate this subscription.
                    // Events after the snapshot remain queued in `events`.
                    let detail = client.get_session_detail(session).await;
                    let pending: Vec<_> = detail.iter().flat_map(|detail| &detail.pending_approvals)
                        .filter(|request| request.turn == accepted
                            && request.subject.blocks_turn()
                            && !view.offered.contains(&request.id))
                        .cloned().collect();
                    approvals_read = detail.map(drop).context("read pending approvals after steering");
                    if as_json && !pending.is_empty() {
                        json(&PendingApprovalsLine {
                            r#type: "pending_approvals",
                            session,
                            turn: accepted,
                            pending_approvals: &pending,
                        })?;
                    }
                    for request in pending {
                        view.event(EventKind::ApprovalRequested { request }, as_json, &mut ended)?;
                    }
                }
            }
            item = events.next(), if gap.is_none() => {
                gap = match item {
                    Some(item) => handle(item)?,
                    None => Some(client
                        .disconnect_reason()
                        .map_or_else(|| "the subscription ended".into(), |r| r.to_string())),
                };
            }
            // Last: an event that already arrived can be the turn's end.
            () = std::future::ready(()), if approvals_read.is_err() => {
                return approvals_read.map(|()| ExitCode::FAILURE);
            }
        }
    };
    view.finish(as_json)?;

    // A plan the turn proposed is published right after its end, which this
    // loop does not wait for; the daemon knows of it by then, so it is read
    // from the session (as the MCP server does). Only this turn's.
    let detail = client.get_session_detail(session).await;
    let waiting: Vec<_> = detail
        .iter()
        .flat_map(|detail| &detail.pending_approvals)
        .filter(|r| r.subject.plan().is_some() && turn.is_some_and(|t| t == r.turn))
        .cloned()
        .collect();
    if !as_json {
        for request in waiting.iter().filter(|r| !view.offered.contains(&r.id)) {
            view.asked.push(request.clone());
        }
    }
    view.offer(client, session).await;

    let turn = turn.context("the turn ended before it was acknowledged")?;
    if as_json {
        json(&ResultLine {
            r#type: "result",
            session,
            turn,
            outcome: &outcome,
            pending_approvals: detail.is_ok().then_some(waiting),
        })?;
    }
    let code = if matches!(outcome, TurnOutcome::Completed) {
        ExitCode::SUCCESS
    } else {
        let text = format!("turn {turn} {}", render::outcome(&outcome));
        note(&render::terminal_safe(&text));
        ExitCode::FAILURE
    };
    // An older daemon has no such read, so nothing failed.
    if matches!(detail, Err(fleet_client::ClientError::Unsupported { .. })) {
        return Ok(code);
    }
    detail.with_context(|| {
        format!("Cannot read pending approvals. Check `fleet session show {session}`")
    })?;
    Ok(code)
}

pub(crate) fn held(session: SessionId, turn: TurnId, as_json: bool) -> Result<()> {
    let message = fleet_protocol::response::HELD_TURN_MESSAGE;
    if as_json {
        json(
            &serde_json::json!({"session": session, "turn": turn, "status": "held", "message": message}),
        )?;
    } else {
        line(&format!("turn {turn} held until the next turn. {message}"))?;
    }
    Ok(())
}

pub(crate) fn queued(
    session: SessionId,
    turn: TurnId,
    queue_position: u32,
    as_json: bool,
) -> Result<()> {
    if as_json {
        json(&serde_json::json!({
            "session": session,
            "turn": turn,
            "status": "queued",
            "queue_position": queue_position,
        }))?;
    } else {
        line(&format!("turn {turn} queued (place {queue_position})"))?;
    }
    Ok(())
}

/// `fleet session attach`: shows the newest `tail` items, then follows the
/// session live until interrupted (Ctrl-C) or the daemon goes away.
///
/// The snapshot and the subscription come from one `open_session`, so nothing
/// between "what was shown" and "what is followed" is missed or repeated.
pub(crate) async fn attach(
    client: &Client,
    session: SessionId,
    tail: u32,
    as_json: bool,
    until_settled: bool,
) -> Result<ExitCode> {
    let mut opened = client
        .open_session(session, tail, true)
        .await
        .context("open the session")?;
    let snapshot_seq = opened.model().snapshot_seq();
    let mut view = View::new();
    if as_json {
        json(opened.model().session())?;
        for item in opened.model().iter() {
            json(item)?;
        }
    } else {
        let model = opened.model();
        note(&render::terminal_safe(&format!(
            "session {} ({}) {}",
            model.session().id,
            render::session_state(&model.session().state),
            model.session().title
        )));
        if model.has_older() {
            note("older items omitted; `fleet session transcript --all` prints everything");
        }
        for item in model.iter() {
            line(&render::item(item))?;
            view.seed(item);
        }
    }

    if until_settled
        && let Some(code) = settled_exit(&opened.model().session().state)
        && client.get_session(session).await?.state == opened.model().session().state
    {
        return Ok(code);
    }
    let mut changes = Vec::new();
    let mut ended: HashMap<TurnId, TurnOutcome> = HashMap::new();
    // One listener for the whole loop: it also keeps a Ctrl-C that arrives
    // while an event is printed.
    let mut interrupt = std::pin::pin!(tokio::signal::ctrl_c());
    loop {
        changes.clear();
        let item = tokio::select! {
            // Together, so that Ctrl-C also ends the read of the session.
            item = async {
                view.offer(client, session).await;
                opened.next_item(&mut changes).await
            } => item,
            _ = &mut interrupt => {
                if until_settled {
                    bail!("attach wait canceled");
                }
                return Ok(ExitCode::SUCCESS);
            }
        };
        let Some(item) = item else {
            let why = client
                .disconnect_reason()
                .map_or_else(|| "the subscription ended".into(), |r| r.to_string());
            let hint = if until_settled { "; attach again" } else { "" };
            bail!("lost the daemon while following the session: {why}{hint}");
        };
        if until_settled {
            match &item {
                SubscriptionItem::Event(envelope) => {
                    if let EventBody::SessionUpserted(row) = &envelope.body
                        && row.id == session
                        && settled_exit(&row.state).is_some()
                        && let Some(code) = settled_event_exit(
                            &row.state,
                            &client.get_session(session).await?.state,
                        )
                    {
                        if as_json {
                            json(&item)?;
                        } else {
                            note(&render::terminal_safe(&render::session_state(&row.state)));
                        }
                        return Ok(code);
                    }
                }
                SubscriptionItem::SnapshotRequired(reason) => bail!(
                    "events may have been missed ({}); attach again",
                    render::snapshot_reason(*reason)
                ),
                SubscriptionItem::Deltas(_) => {}
            }
        }
        if as_json {
            json(&item)?;
            continue;
        }
        match item {
            SubscriptionItem::Event(envelope) => {
                if let EventBody::Session { event, .. } = envelope.body
                    && event.session == session
                {
                    // Item upserts the snapshot already reflects.
                    let covered = matches!(event.kind, EventKind::ItemUpserted { .. })
                        && event.seq <= snapshot_seq;
                    if !covered {
                        view.event(event.kind, false, &mut ended)?;
                    }
                }
            }
            SubscriptionItem::Deltas(batch) => view.deltas(session, &batch, false)?,
            SubscriptionItem::SnapshotRequired(reason) => bail!(
                "events may have been missed ({}); attach again",
                render::snapshot_reason(reason)
            ),
        }
        for (turn, outcome) in ended.drain() {
            view.break_line()?;
            note(&format!("-- turn {turn} {}", render::outcome(&outcome)));
        }
    }
}

fn settled_exit(state: &SessionState) -> Option<ExitCode> {
    match state {
        SessionState::Parked | SessionState::Stopped => Some(ExitCode::SUCCESS),
        SessionState::Failed { .. } => Some(ExitCode::FAILURE),
        _ => None,
    }
}

fn settled_event_exit(event: &SessionState, current: &SessionState) -> Option<ExitCode> {
    settled_exit(event).filter(|_| event == current)
}

/// What has been printed so far, so streamed and final text do not repeat.
struct View {
    /// Requests to print.
    asked: Vec<ApprovalRequest>,
    /// Bytes of each assistant message already written to stdout.
    printed: HashMap<ItemId, usize>,
    /// Last announced status of each tool call.
    tools: HashMap<ItemId, String>,
    /// Whether stdout is at the start of a line.
    fresh_line: bool,
    /// Requests already shown.
    offered: HashSet<RequestId>,
    /// A notice, when it was the last event: its item can follow.
    noticed: Option<Notice>,
}

impl View {
    fn new() -> Self {
        Self {
            asked: Vec::new(),
            printed: HashMap::new(),
            tools: HashMap::new(),
            fresh_line: true,
            offered: HashSet::new(),
            noticed: None,
        }
    }

    /// Prints the new requests, also if the row cannot be read. It is read for each: the harness
    /// can change, and `session new --wait` starts to follow before the session exists.
    async fn offer(&mut self, client: &Client, session: SessionId) {
        for request in self.asked.drain(..) {
            let row = client.get_session(session).await.ok();
            let (row, width) = (row.as_ref(), render::columns());
            note(&render::approval(session, row, &request, false, width));
        }
    }

    /// Marks an item that was printed in full already (the attach snapshot).
    fn seed(&mut self, item: &fleet_core::event::Item) {
        match &item.body {
            ItemBody::Message {
                role: Role::Assistant,
                content,
            } => {
                self.printed.insert(item.id, render::text_of(content).len());
            }
            ItemBody::ToolCall(call) => {
                self.tools.insert(item.id, render::tool(call));
            }
            _ => {}
        }
    }

    fn event(
        &mut self,
        kind: EventKind,
        as_json: bool,
        ended: &mut HashMap<TurnId, TurnOutcome>,
    ) -> Result<()> {
        let noticed = self.noticed.take();
        match kind {
            EventKind::TurnEnded { turn, outcome, .. } => {
                ended.insert(turn, outcome);
            }
            EventKind::ItemUpserted { item } if !as_json => match item.body {
                ItemBody::Message {
                    role: Role::Assistant,
                    content,
                } => {
                    // The full text supersedes whatever was streamed: write
                    // only what has not been written yet.
                    let text = render::text_of(&content);
                    let done = self.printed.get(&item.id).copied().unwrap_or_default();
                    if let Some(rest) = text.get(done..)
                        && !rest.is_empty()
                    {
                        self.write(rest)?;
                        self.printed.insert(item.id, text.len());
                    }
                }
                ItemBody::ToolCall(call) => {
                    let line = render::tool(&call);
                    if self.tools.get(&item.id) != Some(&line) {
                        self.break_line()?;
                        note(&format!("  [tool] {line}"));
                        self.tools.insert(item.id, line);
                    }
                }
                ItemBody::AccountTransition(change) => {
                    self.break_line()?;
                    note(&format!(
                        "  [account] {}: {} → {} · {}",
                        change.connection,
                        change.from.get(..8).unwrap_or(&change.from),
                        change.to.get(..8).unwrap_or(&change.to),
                        change.at.as_millis()
                    ));
                }
                ItemBody::HarnessTransition(change) => {
                    self.break_line()?;
                    note(&format!("  [handoff] {}", change.describe()));
                }
                // What became of a message has an event of its own only when it was posted.
                ItemBody::Notice(notice)
                    if matches!(
                        notice.code.as_str(),
                        "steer_dropped" | "delivery_unknown" | "held_turn_not_sent"
                    ) && noticed.as_ref() != Some(&notice) =>
                {
                    self.event(EventKind::Notice { notice }, false, ended)?;
                    self.noticed = None;
                }
                // The turn end and other notices are shown from their own events.
                // A focused response reaches the CLI as an assistant message
                // (it does not ask for `item.focused_response`).
                ItemBody::Message { .. }
                | ItemBody::FocusedResponse { .. }
                | ItemBody::Reasoning { .. }
                | ItemBody::Plan { .. }
                | ItemBody::TurnEnd(_)
                | ItemBody::Notice(_)
                | ItemBody::SessionCreated { .. }
                | ItemBody::SessionLabels { .. }
                | ItemBody::SessionState { .. } => {}
            },
            EventKind::ApprovalRequested { request } => {
                if self.offered.insert(request.id) && !as_json {
                    self.break_line()?;
                    self.asked.push(request);
                }
            }
            EventKind::Notice { notice } if !as_json => {
                self.break_line()?;
                note(&format!("  [{:?}] {}", notice.severity, notice.message));
                self.noticed = Some(notice);
            }
            _ => {}
        }
        Ok(())
    }

    fn deltas(&mut self, session: SessionId, batch: &DeltaBatch, as_json: bool) -> Result<()> {
        if as_json {
            return Ok(());
        }
        for entry in batch.items.iter().filter(|e| e.session == session) {
            if let Delta::Text { text } = &entry.delta {
                *self.printed.entry(entry.item).or_default() += text.len();
                self.write(text)?;
            }
        }
        Ok(())
    }

    fn write(&mut self, text: &str) -> Result<()> {
        raw(text)?;
        self.fresh_line = text.ends_with('\n');
        Ok(())
    }

    /// Starts a new line on stdout if text is mid-line, so stderr notes do
    /// not interleave with it.
    fn break_line(&mut self) -> Result<()> {
        if !self.fresh_line {
            raw("\n")?;
            self.fresh_line = true;
        }
        Ok(())
    }

    fn finish(&mut self, as_json: bool) -> Result<()> {
        if !as_json {
            self.break_line()?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn only_a_stored_word_on_a_message_is_printed() {
    let codes = ["steer_dropped", "delivery_unknown", "held_turn_not_sent"];
    for code in codes.into_iter().chain(["other"]) {
        let item = serde_json::json!({"id": ItemId::new(), "body": {"type": "notice",
            "severity": "warning", "code": code, "message": "words"}});
        let item = serde_json::from_value(item).unwrap();
        let mut view = View::new();
        // Printing starts a new line first.
        view.fresh_line = false;
        let mut ended = HashMap::new();
        let event = EventKind::ItemUpserted { item };
        view.event(event, false, &mut ended).unwrap();
        assert_eq!(view.fresh_line, code != "other", "{code}");
    }
}

#[cfg(test)]
#[test]
fn a_notice_with_an_event_and_an_item_is_printed_once() {
    let (unknown, dropped) = ("delivery_unknown", "steer_dropped");
    let mut view = View::new();
    // The words are always the same. Only the first item belongs to an event.
    for (posted, code, printed) in [
        (true, unknown, true),
        (false, unknown, false),
        (false, unknown, true),
        (false, unknown, true),
        (true, unknown, true),
        (false, dropped, true),
    ] {
        let notice = serde_json::json!({"type": "notice", "severity": "warning",
            "code": code, "message": "words"});
        let kind = if posted {
            serde_json::from_value(notice).map(|notice| EventKind::Notice { notice })
        } else {
            let item = serde_json::json!({"id": ItemId::new(), "body": notice});
            serde_json::from_value(item).map(|item| EventKind::ItemUpserted { item })
        };
        view.fresh_line = false;
        let mut ended = HashMap::new();
        view.event(kind.unwrap(), false, &mut ended).unwrap();
        assert_eq!(view.fresh_line, printed);
    }
}
