//! Following a turn to its end over an event subscription.
//!
//! Long work is never held open silently: a waiting tool subscribes *before*
//! it acts, streams the session's durable events until the turn ends, an
//! approval blocks it, or the budget runs out, and then returns a bounded
//! summary that says what to call next.

use std::future::Future;
use std::time::Duration;

use fleet_client::{Client, ClientError, Subscription, SubscriptionItem};
use fleet_core::event::{ApprovalRequest, ContentBlock, EventKind, ItemBody, Role, TurnOutcome};
use fleet_core::model::SessionState;
use fleet_core::{ItemId, RequestId, SessionId, TurnId};
use fleet_protocol::response::TurnReplay;
use fleet_protocol::{Cursor, EventBody, SubscriptionFilter, Topics};
use serde::Serialize;
use tokio::time::{Instant, timeout, timeout_at};

use crate::error::ToolError;
use crate::format::{ApprovalView, BackgroundView, message_text, session_state, truncate};
use crate::options::Limits;

/// How long after the first approval request to keep collecting concurrent
/// ones before returning.
const APPROVAL_GRACE: Duration = Duration::from_millis(100);

/// How long a watch that may end at `Idle` (see [`TurnWatch::ending_when_idle`])
/// waits after the session became idle for a turn to start anyway: a resumed
/// session is idle for a moment before the message it was resumed for starts
/// its turn.
const IDLE_GRACE: Duration = Duration::from_secs(2);

/// How long a journal replay may stay silent before it is considered done.
const REPLAY_QUIET: Duration = Duration::from_millis(250);

/// A subscription narrowed to one session's events.
pub(crate) fn session_filter(session: SessionId) -> SubscriptionFilter {
    SubscriptionFilter {
        sessions: vec![session],
        topics: Topics {
            sessions: true,
            projects: false,
            worktrees: false,
            session_rows: false,
        },
        ..SubscriptionFilter::default()
    }
}

/// Why the watched turn is over.
#[derive(Debug, Clone, PartialEq, Eq)]
enum End {
    /// The harness reported the turn's outcome.
    Turn(TurnOutcome),
    /// The session itself ended or was released (`stopped`, `failed`, `parked`).
    State {
        name: &'static str,
        reason: Option<String>,
    },
}

/// What one event did to the watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    Continue,
    /// An approval is pending: the turn cannot progress until it is answered.
    Blocked,
    /// The turn (or session) ended.
    Done,
    /// No turn was picked and the session became idle (only for a watch
    /// [`ending_when_idle`](TurnWatch::ending_when_idle)): over, unless a
    /// turn starts right after.
    Idle,
}

/// Accumulates what a caller wants to know about one turn from its events.
#[derive(Debug)]
pub(crate) struct TurnWatch {
    session: SessionId,
    /// The turn being followed; `None` adopts the first turn seen (used after
    /// answering an approval, when the turn id is not at hand).
    turn: Option<TurnId>,
    pending: Vec<ApprovalRequest>,
    replies: Vec<(ItemId, String)>,
    end: Option<End>,
    /// `Idle` before any turn was picked ends the watch (see
    /// [`Self::ending_when_idle`]).
    idle_ends: bool,
    /// A park before the followed turn starts does not end the watch (see
    /// [`TurnWatch::through_restart`]).
    through_restart: bool,
    /// The followed turn's `TurnStarted` was seen.
    started: bool,
}

impl TurnWatch {
    pub(crate) fn new(session: SessionId, turn: Option<TurnId>) -> Self {
        Self {
            session,
            turn,
            pending: Vec::new(),
            replies: Vec::new(),
            end: None,
            idle_ends: false,
            through_restart: false,
            started: false,
        }
    }

    /// For a watch subscribed before a request that starts a turn (a send,
    /// or an answer that starts one): the session may park and resume before
    /// that turn starts. Implementing a plan restarts an agent that cannot
    /// leave plan mode in place, and a send can first restart a session for
    /// new settings or off a drained pooled process. A park
    /// before the followed turn starts does not end the watch then.
    pub(crate) const fn through_restart(mut self) -> Self {
        self.through_restart = true;
        self
    }

    /// For a watch of a session that is starting with no turn known: the
    /// session becoming `Idle` with no turn after it ends the watch (`idle`),
    /// as a session resumed with nothing to run (or with a kept plan to
    /// review) does. Not for a watch after an answer that starts a turn: a
    /// session resumed to implement a plan is idle for a moment first.
    pub(crate) const fn ending_when_idle(mut self) -> Self {
        self.idle_ends = true;
        self
    }

    /// Ends the watch: the session is idle with no turn.
    fn finish_idle(&mut self) {
        self.end = Some(End::State {
            name: "idle",
            reason: None,
        });
    }

    fn matches(&mut self, turn: TurnId) -> bool {
        if let Some(t) = self.turn {
            t == turn
        } else {
            self.turn = Some(turn);
            true
        }
    }

    /// Applies one durable event.
    pub(crate) fn observe(&mut self, body: &EventBody) -> Step {
        let EventBody::Session { event, .. } = body else {
            return Step::Continue;
        };
        if event.session != self.session {
            return Step::Continue;
        }
        match &event.kind {
            EventKind::TurnStarted { turn, .. } => {
                if self.matches(*turn) {
                    self.started = true;
                }
            }
            EventKind::State {
                state: SessionState::Idle,
            } if self.idle_ends && self.turn.is_none() => return Step::Idle,
            EventKind::TurnEnded { turn, outcome, .. } if self.matches(*turn) => {
                self.end = Some(End::Turn(outcome.clone()));
                return Step::Done;
            }
            EventKind::ItemUpserted { item } => {
                if let (
                    Some(turn),
                    ItemBody::Message {
                        role: Role::Assistant,
                        content,
                    },
                ) = (item.turn, &item.body)
                    && self.matches(turn)
                {
                    self.record_reply(item.id, content);
                }
            }
            // A request that blocks no turn (a proposed plan, an async
            // question) outlives its turn: it never ends the wait, and never
            // picks the turn to follow (a resumed session offers its kept plan
            // before the turn the caller started). Whether the watch already
            // follows the turn must not decide otherwise, or the wait returns
            // early on a race; the read after the turn lists the request.
            EventKind::ApprovalRequested { request } if !request.subject.blocks_turn() => {}
            EventKind::ApprovalRequested { request } if self.matches(request.turn) => {
                self.pending.retain(|p| p.id != request.id);
                self.pending.push(request.clone());
                return Step::Blocked;
            }
            EventKind::ApprovalResolved { request, .. } => self.resolve(*request),
            EventKind::State {
                state: SessionState::Parked,
            } if self.through_restart && !self.started => {}
            EventKind::State { state } => {
                let reason = match state {
                    SessionState::Failed { reason } => Some(reason.clone()),
                    _ => None,
                };
                if matches!(
                    state,
                    SessionState::Stopped | SessionState::Failed { .. } | SessionState::Parked
                ) {
                    self.end = Some(End::State {
                        name: session_state(state),
                        reason,
                    });
                    return Step::Done;
                }
            }
            _ => {}
        }
        Step::Continue
    }

    fn record_reply(&mut self, id: ItemId, content: &[ContentBlock]) {
        let text = message_text(content);
        match self.replies.iter_mut().find(|(i, _)| *i == id) {
            Some((_, slot)) => *slot = text,
            None => self.replies.push((id, text)),
        }
    }

    fn resolve(&mut self, request: RequestId) {
        self.pending.retain(|p| p.id != request);
    }

    /// The last non-empty assistant message of the turn.
    fn reply(&self) -> Option<&str> {
        self.replies
            .iter()
            .rev()
            .map(|(_, t)| t.as_str())
            .find(|t| !t.trim().is_empty())
    }

    pub(crate) fn set_pending(&mut self, pending: Vec<ApprovalRequest>) {
        self.pending = pending;
    }

    pub(crate) fn set_reply(&mut self, text: String) {
        self.replies.push((ItemId::new(), text));
    }

    /// Marks the turn as over without knowing how it ended (a lost event).
    pub(crate) fn finish_unknown(&mut self, state: &SessionState) {
        self.end = Some(End::State {
            name: session_state(state),
            reason: None,
        });
    }

    pub(crate) fn replay(&mut self, state: TurnReplay, wait: bool) -> bool {
        self.end = Some(match state {
            TurnReplay::Running if wait => return false,
            TurnReplay::Running => End::State {
                name: "running",
                reason: None,
            },
            TurnReplay::Ended { outcome } => End::Turn(outcome),
            TurnReplay::EndUnknown => End::State {
                name: "end_unknown",
                reason: Some(
                    "Fleet gave this to the agent, but does not know if it ran. Look at the chat first."
                        .into(),
                ),
            },
        });
        true
    }

    /// The bounded result for the caller.
    pub(crate) fn view(&self, limits: &Limits) -> WaitView {
        let (status, detail, next) = match &self.end {
            Some(End::Turn(TurnOutcome::Completed)) => ("completed", None, None),
            Some(End::Turn(TurnOutcome::Interrupted)) => ("interrupted", None, None),
            Some(End::Turn(TurnOutcome::LimitReached { limit })) => {
                ("limit_reached", Some(limit.to_string()), None)
            }
            Some(End::Turn(TurnOutcome::Failed { message, retryable })) => (
                "failed",
                Some(format!(
                    "{}{}",
                    truncate(message, 500).0,
                    if *retryable { " (retryable)" } else { "" }
                )),
                None,
            ),
            Some(End::State { name, reason }) => {
                (*name, reason.as_deref().map(|r| truncate(r, 500).0), None)
            }
            None if !self.pending.is_empty() => (
                "awaiting_approval",
                None,
                Some(
                    "Answer with fleet_session_approve (request + option); set wait=true there to follow the turn to its end.",
                ),
            ),
            None => (
                "timeout",
                None,
                Some(
                    "The turn is still running. Call fleet_session_wait to keep waiting, or fleet_session_interrupt to stop it.",
                ),
            ),
        };
        let (reply, reply_truncated) = match self.reply() {
            Some(text) => {
                let (text, cut) = truncate(text, limits.max_reply_chars);
                (Some(text), cut)
            }
            None => (None, false),
        };
        WaitView {
            session: self.session.to_string(),
            turn: self.turn.map(|t| t.to_string()),
            status,
            detail,
            reply,
            reply_truncated,
            pending_approvals: self
                .pending
                .iter()
                .map(|r| ApprovalView::new(r, limits.max_preview_chars))
                .collect(),
            background: Vec::new(),
            next,
        }
    }
}

/// What a waiting tool returns.
#[derive(Debug, Serialize)]
pub(crate) struct WaitView {
    pub session: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
    /// `completed`, `interrupted`, `limit_reached`, `failed`, `awaiting_approval`,
    /// `timeout`, `idle`, or a session end state (`stopped`, `failed`, `parked`).
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The turn's final assistant message, truncated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub reply_truncated: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub pending_approvals: Vec<ApprovalView>,
    /// Background work the agent still has running when the turn ended: the
    /// session is idle, but not finished. Absent when there is none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub background: Vec<BackgroundView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<&'static str>,
}

/// Repeats an idempotent read while the daemon says it is momentarily busy,
/// until `deadline`.
///
/// One MCP connection carries many waiting tools, and each starts with a read
/// (the session's state). A burst of them can exceed the daemon's per-connection
/// in-flight cap; the daemon then answers `ResourceExhausted` with a retry hint,
/// and honouring that hint is what keeps a wait from failing for no reason.
/// Only errors that carry a hint are retried; anything else, and a hint that
/// would land past the deadline, is returned as is.
pub(crate) async fn retry_busy<T, F, Fut>(deadline: Instant, mut call: F) -> Result<T, ClientError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, ClientError>>,
{
    loop {
        let error = match call().await {
            Err(error) if error.is_transient() => error,
            done => return done,
        };
        let Some(delay) = error.retry_after() else {
            return Err(error);
        };
        let wake = Instant::now() + delay;
        if wake >= deadline {
            return Err(error);
        }
        tokio::time::sleep_until(wake).await;
    }
}

/// Where watching stopped.
enum Watched {
    Done,
    Blocked,
    TimedOut,
    /// The subscription ended (connection lost).
    Lost,
    /// Events may have been missed; the session must be re-read.
    Resync,
}

/// Where watched events come from: a daemon [`Subscription`], or a scripted
/// source in tests.
trait EventSource {
    async fn next_item(&mut self) -> Option<SubscriptionItem>;
}

impl EventSource for Subscription {
    async fn next_item(&mut self) -> Option<SubscriptionItem> {
        self.next().await
    }
}

async fn watch_events(
    sub: &mut impl EventSource,
    watch: &mut TurnWatch,
    deadline: Instant,
) -> Watched {
    loop {
        let item = match timeout_at(deadline, sub.next_item()).await {
            Err(_) => return Watched::TimedOut,
            Ok(None) => return Watched::Lost,
            Ok(Some(item)) => item,
        };
        match item {
            SubscriptionItem::Event(envelope) => match watch.observe(&envelope.body) {
                Step::Continue => {}
                Step::Done => return Watched::Done,
                Step::Blocked => {
                    // Concurrent requests arrive back to back: collect them
                    // for a fixed window from the first (a busy stream cannot
                    // extend it), and never past the caller's deadline.
                    let until = (Instant::now() + APPROVAL_GRACE).min(deadline);
                    while let Ok(Some(SubscriptionItem::Event(next))) =
                        timeout_at(until, sub.next_item()).await
                    {
                        if watch.observe(&next.body) == Step::Done {
                            return Watched::Done;
                        }
                    }
                    return Watched::Blocked;
                }
                Step::Idle => {
                    // Over, unless a turn starts right after (a resume runs
                    // its message only once the session is idle).
                    let until = (Instant::now() + IDLE_GRACE).min(deadline);
                    while watch.turn.is_none() {
                        match timeout_at(until, sub.next_item()).await {
                            Err(_) => break,
                            Ok(None) => return Watched::Lost,
                            Ok(Some(SubscriptionItem::Event(next))) => {
                                match watch.observe(&next.body) {
                                    Step::Continue | Step::Idle => {}
                                    Step::Done => return Watched::Done,
                                    Step::Blocked => return Watched::Blocked,
                                }
                            }
                            Ok(Some(SubscriptionItem::Deltas(_))) => {}
                            Ok(Some(SubscriptionItem::SnapshotRequired(_))) => {
                                return Watched::Resync;
                            }
                        }
                    }
                    if watch.turn.is_none() {
                        watch.finish_idle();
                        return Watched::Done;
                    }
                }
            },
            SubscriptionItem::Deltas(_) => {}
            SubscriptionItem::SnapshotRequired(_) => return Watched::Resync,
        }
    }
}

/// Follows `watch` on `sub` until the turn ends, an approval blocks it, or
/// `budget` runs out, and returns the summary.
pub(crate) async fn await_turn(
    client: &Client,
    mut sub: Subscription,
    mut watch: TurnWatch,
    budget: Duration,
    limits: &Limits,
) -> Result<WaitView, ToolError> {
    let deadline = Instant::now() + budget;
    loop {
        match watch_events(&mut sub, &mut watch, deadline).await {
            Watched::Done | Watched::Blocked | Watched::TimedOut => break,
            Watched::Lost => {
                return Err(ToolError::failed(
                    "lost the connection to fleetd while waiting; the turn may still be running. \
                     Call fleet_session_wait to resume watching.",
                ));
            }
            Watched::Resync => {
                // Events were dropped: re-read the session instead of guessing.
                let session = client.get_session(watch.session).await?;
                match session.state {
                    SessionState::Running { .. } | SessionState::Starting => {}
                    SessionState::AwaitingApproval { .. } => {
                        watch.set_pending(pending_approvals(client, watch.session).await?);
                        break;
                    }
                    ref ended => {
                        if let Some(text) = last_reply(client, watch.session, watch.turn).await? {
                            watch.set_reply(text);
                        }
                        watch.finish_unknown(ended);
                        break;
                    }
                }
            }
        }
    }
    let mut view = watch.view(limits);
    // The turn is over, but the agent may be waiting on work it started, or
    // on answers to questions it asked while it worked (async questions
    // block nothing, so they are not in the events above): a read says so
    // (best effort; the answer stands without it).
    if let Ok((detail, _)) = client.get_session_detail_or_row(watch.session).await {
        view.background = BackgroundView::list(&detail.session.background);
        if view.pending_approvals.is_empty() {
            view.pending_approvals = detail
                .pending_approvals
                .iter()
                .map(|r| ApprovalView::new(r, limits.max_preview_chars))
                .collect();
        }
    }
    Ok(view)
}

/// The newest assistant message among the session's latest items.
pub(crate) async fn last_reply(
    client: &Client,
    session: SessionId,
    turn: Option<TurnId>,
) -> Result<Option<String>, ClientError> {
    let page = client.transcript_before(session, None, 20).await?;
    Ok(page
        .items
        .iter()
        .rev()
        .filter(|item| turn.is_none() || item.turn == turn)
        .find_map(|item| match &item.body {
            ItemBody::Message {
                role: Role::Assistant,
                content,
            } => Some(message_text(content)).filter(|t| !t.trim().is_empty()),
            _ => None,
        }))
}

/// The approval requests a session is still waiting on: what the daemon
/// reports in `get_session_detail`, or — from a daemon that predates it —
/// rebuilt from the event journal. Best effort on the fallback: when the
/// journal no longer holds them the result is empty.
pub(crate) async fn pending_approvals(
    client: &Client,
    session: SessionId,
) -> Result<Vec<ApprovalRequest>, ClientError> {
    match client.get_session_detail(session).await {
        Ok(detail) => return Ok(detail.pending_approvals),
        Err(ClientError::Unsupported { .. }) => {}
        Err(e) => return Err(e),
    }
    replay_pending_approvals(client, session).await
}

/// The journal-replay fallback of [`pending_approvals`].
async fn replay_pending_approvals(
    client: &Client,
    session: SessionId,
) -> Result<Vec<ApprovalRequest>, ClientError> {
    let from = Cursor {
        epoch: client.epoch(),
        seq: 0,
    };
    let mut sub = client
        .subscribe(session_filter(session), Some(from))
        .await?;
    let mut pending: Vec<ApprovalRequest> = Vec::new();
    // Replay is over once the cursor reaches the journal head; filtered
    // events can leave it short, so a quiet period also ends it.
    while sub.last_cursor() < sub.head() {
        let Ok(Some(item)) = timeout(REPLAY_QUIET, sub.next()).await else {
            break;
        };
        let SubscriptionItem::Event(envelope) = item else {
            continue;
        };
        if let EventBody::Session { event, .. } = &envelope.body {
            match &event.kind {
                EventKind::ApprovalRequested { request } => {
                    pending.retain(|p| p.id != request.id);
                    pending.push(request.clone());
                }
                EventKind::ApprovalResolved { request, .. } => {
                    pending.retain(|p| p.id != *request);
                }
                EventKind::TurnEnded { .. } => pending.clear(),
                _ => {}
            }
        }
    }
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use fleet_core::SessionEvent;
    use fleet_core::Timestamp;
    use fleet_core::event::{ApprovalOption, ApprovalSubject, Item, Provenance, ToolKind};
    use fleet_core::event::{Decision, DecisionEffect};

    use super::*;

    fn body(session: SessionId, kind: EventKind) -> EventBody {
        EventBody::Session {
            project: None,
            event: SessionEvent {
                session,
                seq: 1,
                at: Timestamp(0),
                kind,
            },
        }
    }

    fn assistant(turn: TurnId, id: ItemId, text: &str) -> EventKind {
        EventKind::ItemUpserted {
            item: Item {
                id,
                turn: Some(turn),
                body: ItemBody::Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text { text: text.into() }],
                },
                native_id: None,
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        }
    }

    fn approval(turn: TurnId) -> ApprovalRequest {
        ApprovalRequest {
            id: RequestId::new(),
            turn,
            item: None,
            subject: ApprovalSubject::Tool {
                name: "Bash".into(),
                tool_kind: ToolKind::Execute,
                title: "echo".into(),
                input: serde_json::Value::Null,
            },
            options: vec![ApprovalOption {
                id: "allow".into(),
                label: "Allow".into(),
                effect: DecisionEffect::AllowOnce,
            }],
        }
    }

    #[test]
    fn only_a_live_replay_with_wait_needs_events() {
        for wait in [true, false] {
            for (state, status) in [
                (TurnReplay::Running, (!wait).then_some("running")),
                (TurnReplay::EndUnknown, Some("end_unknown")),
                (
                    TurnReplay::Ended {
                        outcome: TurnOutcome::Interrupted,
                    },
                    Some("interrupted"),
                ),
            ] {
                let mut watch = TurnWatch::new(SessionId::new(), Some(TurnId::new()));
                let done = watch.replay(state, wait);
                assert_eq!(done.then(|| watch.view(&Limits::default()).status), status);
            }
        }
    }

    #[test]
    fn a_completed_turn_reports_the_last_nonempty_reply() {
        let s = SessionId::new();
        let t = TurnId::new();
        let reply = ItemId::new();
        let mut w = TurnWatch::new(s, Some(t));
        // Streaming start: empty message first, then the full text.
        assert_eq!(w.observe(&body(s, assistant(t, reply, ""))), Step::Continue);
        assert_eq!(
            w.observe(&body(s, assistant(t, reply, "echo: hi"))),
            Step::Continue
        );
        let done = w.observe(&body(
            s,
            EventKind::TurnEnded {
                turn: t,
                outcome: TurnOutcome::Completed,
                usage: None,
            },
        ));
        assert_eq!(done, Step::Done);
        let view = w.view(&Limits::default());
        assert_eq!(view.status, "completed");
        assert_eq!(view.reply.as_deref(), Some("echo: hi"));
        assert!(view.pending_approvals.is_empty());
    }

    #[test]
    fn events_of_other_turns_and_sessions_are_ignored() {
        let s = SessionId::new();
        let t = TurnId::new();
        let mut w = TurnWatch::new(s, Some(t));
        let other_turn = TurnId::new();
        assert_eq!(
            w.observe(&body(
                s,
                EventKind::TurnEnded {
                    turn: other_turn,
                    outcome: TurnOutcome::Completed,
                    usage: None
                }
            )),
            Step::Continue
        );
        assert_eq!(
            w.observe(&body(
                SessionId::new(),
                EventKind::TurnEnded {
                    turn: t,
                    outcome: TurnOutcome::Completed,
                    usage: None
                }
            )),
            Step::Continue
        );
        assert_eq!(w.view(&Limits::default()).status, "timeout");
    }

    #[test]
    fn a_proposed_plan_of_the_followed_turn_does_not_end_the_wait() {
        let s = SessionId::new();
        let t = TurnId::new();
        let mut w = TurnWatch::new(s, Some(t));
        let mut req = approval(t);
        req.subject = ApprovalSubject::Plan {
            plan: "step".into(),
        };
        // It outlives its turn, so the watch keeps following the turn.
        assert_eq!(
            w.observe(&body(s, EventKind::ApprovalRequested { request: req })),
            Step::Continue
        );
        assert_eq!(
            w.observe(&body(
                s,
                EventKind::TurnEnded {
                    turn: t,
                    outcome: TurnOutcome::Completed,
                    usage: None
                }
            )),
            Step::Done
        );
        assert_eq!(w.view(&Limits::default()).status, "completed");
    }

    #[test]
    fn an_approval_blocks_until_resolved_and_names_the_next_step() {
        let s = SessionId::new();
        let t = TurnId::new();
        let mut w = TurnWatch::new(s, Some(t));
        let req = approval(t);
        let id = req.id;
        assert_eq!(
            w.observe(&body(s, EventKind::ApprovalRequested { request: req })),
            Step::Blocked
        );
        let view = w.view(&Limits::default());
        assert_eq!(view.status, "awaiting_approval");
        assert_eq!(view.pending_approvals.len(), 1);
        assert!(view.next.unwrap().contains("fleet_session_approve"));
        w.observe(&body(
            s,
            EventKind::ApprovalResolved {
                request: id,
                decision: Decision::Cancelled,
            },
        ));
        assert!(w.view(&Limits::default()).pending_approvals.is_empty());
    }

    #[test]
    fn an_unknown_turn_is_adopted_from_the_first_event() {
        let s = SessionId::new();
        let t = TurnId::new();
        let mut w = TurnWatch::new(s, None);
        w.observe(&body(s, assistant(t, ItemId::new(), "later")));
        // A different turn's end no longer matches once one was adopted.
        assert_eq!(
            w.observe(&body(
                s,
                EventKind::TurnEnded {
                    turn: TurnId::new(),
                    outcome: TurnOutcome::Completed,
                    usage: None
                }
            )),
            Step::Continue
        );
        assert_eq!(
            w.observe(&body(
                s,
                EventKind::TurnEnded {
                    turn: t,
                    outcome: TurnOutcome::Failed {
                        message: "boom".into(),
                        retryable: true
                    },
                    usage: None
                }
            )),
            Step::Done
        );
        let view = w.view(&Limits::default());
        assert_eq!(view.status, "failed");
        assert_eq!(view.detail.as_deref(), Some("boom (retryable)"));
    }

    #[test]
    fn a_request_that_blocks_no_turn_never_picks_the_turn_to_follow() {
        let s = SessionId::new();
        let old = TurnId::new();
        let new = TurnId::new();
        let mut w = TurnWatch::new(s, None);
        // A resumed session offers its kept plan (of an earlier turn) before
        // the turn the answer started.
        let plan = ApprovalRequest {
            subject: ApprovalSubject::Plan { plan: "# P".into() },
            ..approval(old)
        };
        assert_eq!(
            w.observe(&body(s, EventKind::ApprovalRequested { request: plan })),
            Step::Continue
        );
        w.observe(&body(
            s,
            EventKind::TurnStarted {
                turn: new,
                provenance: Provenance::Human,
            },
        ));
        assert_eq!(
            w.observe(&body(
                s,
                EventKind::TurnEnded {
                    turn: new,
                    outcome: TurnOutcome::Completed,
                    usage: None
                }
            )),
            Step::Done
        );
        let view = w.view(&Limits::default());
        assert_eq!(view.status, "completed");
        assert_eq!(view.turn.as_deref(), Some(new.to_string().as_str()));
        assert!(view.pending_approvals.is_empty());
    }

    #[test]
    fn session_end_states_finish_the_watch() {
        let s = SessionId::new();
        let mut w = TurnWatch::new(s, Some(TurnId::new()));
        let step = w.observe(&body(
            s,
            EventKind::State {
                state: SessionState::Failed {
                    reason: "crashed".into(),
                },
            },
        ));
        assert_eq!(step, Step::Done);
        let view = w.view(&Limits::default());
        assert_eq!(view.status, "failed");
        assert_eq!(view.detail.as_deref(), Some("crashed"));
        let _ = Provenance::Human;
    }

    #[test]
    fn long_replies_are_truncated_with_a_note() {
        let s = SessionId::new();
        let t = TurnId::new();
        let mut w = TurnWatch::new(s, Some(t));
        w.observe(&body(s, assistant(t, ItemId::new(), &"x".repeat(100))));
        let limits = Limits {
            max_reply_chars: 10,
            ..Limits::default()
        };
        let view = w.view(&limits);
        assert!(view.reply_truncated);
        assert!(view.reply.unwrap().contains("[truncated: 90 more chars]"));
    }

    /// Yields `items` one per `gap` of (paused) time, then stays silent.
    struct Scripted {
        items: std::collections::VecDeque<EventBody>,
        gap: Duration,
    }

    impl EventSource for Scripted {
        async fn next_item(&mut self) -> Option<SubscriptionItem> {
            let Some(body) = self.items.pop_front() else {
                std::future::pending::<()>().await;
                return None;
            };
            tokio::time::sleep(self.gap).await;
            Some(SubscriptionItem::Event(fleet_protocol::EventEnvelope {
                sub: fleet_protocol::SubscriptionId(1),
                cursor: Cursor {
                    epoch: fleet_protocol::Epoch(1),
                    seq: 1,
                },
                body,
            }))
        }
    }

    fn chatter(session: SessionId, n: usize) -> Vec<EventBody> {
        (0..n)
            .map(|_| body(session, assistant(TurnId::new(), ItemId::new(), "tick")))
            .collect()
    }

    /// A session resumed with nothing to run (here with a kept plan offered
    /// again) is over once idle; one whose message starts a turn right after
    /// is followed into it; and a watch after an answer keeps waiting for the
    /// turn the answer starts.
    #[tokio::test(start_paused = true)]
    async fn idle_with_no_turn_ends_a_watch_of_a_starting_session() {
        let s = SessionId::new();
        let idle = || {
            body(
                s,
                EventKind::State {
                    state: SessionState::Idle,
                },
            )
        };
        let kept_plan = ApprovalRequest {
            subject: ApprovalSubject::Plan { plan: "# P".into() },
            ..approval(TurnId::new())
        };
        let source = |items: Vec<EventBody>| Scripted {
            items: items.into(),
            gap: Duration::from_millis(10),
        };
        let deadline = Instant::now() + Duration::from_secs(60);

        let mut events = source(vec![
            idle(),
            body(s, EventKind::ApprovalRequested { request: kept_plan }),
        ]);
        let mut watch = TurnWatch::new(s, None).ending_when_idle();
        let started = Instant::now();
        assert!(matches!(
            watch_events(&mut events, &mut watch, deadline).await,
            Watched::Done
        ));
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
        let view = watch.view(&Limits::default());
        assert_eq!(view.status, "idle");
        assert_eq!(view.turn, None);

        let t = TurnId::new();
        let mut events = source(vec![
            idle(),
            body(
                s,
                EventKind::TurnStarted {
                    turn: t,
                    provenance: Provenance::Human,
                },
            ),
            body(s, assistant(t, ItemId::new(), "done")),
            body(
                s,
                EventKind::TurnEnded {
                    turn: t,
                    outcome: TurnOutcome::Completed,
                    usage: None,
                },
            ),
        ]);
        let mut watch = TurnWatch::new(s, None).ending_when_idle();
        assert!(matches!(
            watch_events(&mut events, &mut watch, deadline).await,
            Watched::Done
        ));
        let view = watch.view(&Limits::default());
        assert_eq!(view.status, "completed");
        assert_eq!(view.turn.as_deref(), Some(t.to_string().as_str()));
        assert_eq!(view.reply.as_deref(), Some("done"));

        let mut events = source(vec![idle()]);
        let mut watch = TurnWatch::new(s, None);
        let short = Instant::now() + Duration::from_secs(5);
        assert!(matches!(
            watch_events(&mut events, &mut watch, short).await,
            Watched::TimedOut
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn the_approval_grace_window_is_fixed_and_respects_the_deadline() {
        let s = SessionId::new();
        let t = TurnId::new();
        // An approval, then a steady stream of events 40 ms apart that would
        // keep a restarting grace timer alive for ever.
        let mut items = vec![body(
            s,
            EventKind::ApprovalRequested {
                request: approval(t),
            },
        )];
        items.extend(chatter(s, 10_000));
        let mut source = Scripted {
            items: items.into(),
            gap: Duration::from_millis(40),
        };
        let mut watch = TurnWatch::new(s, Some(t));
        let started = Instant::now();
        let deadline = started + Duration::from_secs(30);
        let end = watch_events(&mut source, &mut watch, deadline).await;
        assert!(matches!(end, Watched::Blocked));
        // Approval at 40 ms, window 100 ms: over by ~140 ms, not at 30 s.
        assert!(
            started.elapsed() <= Duration::from_millis(200),
            "grace ran {:?}",
            started.elapsed()
        );

        // And a deadline inside the window cuts it short.
        let mut items = vec![body(
            s,
            EventKind::ApprovalRequested {
                request: approval(t),
            },
        )];
        items.extend(chatter(s, 100));
        let mut source = Scripted {
            items: items.into(),
            gap: Duration::from_millis(40),
        };
        let mut watch = TurnWatch::new(s, Some(t));
        let started = Instant::now();
        let end = watch_events(&mut source, &mut watch, started + Duration::from_millis(60)).await;
        assert!(matches!(end, Watched::Blocked));
        assert!(
            started.elapsed() <= Duration::from_millis(60),
            "ran past the deadline: {:?}",
            started.elapsed()
        );
    }

    fn busy(retry_ms: Option<u64>) -> ClientError {
        let error = fleet_protocol::ProtoError::resource_exhausted("full");
        ClientError::Daemon(match retry_ms {
            Some(ms) => error.retry_after_ms(ms),
            None => error,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_answer_with_a_hint_is_waited_out_and_retried() {
        let started = Instant::now();
        let mut calls = 0;
        let out = retry_busy(started + Duration::from_secs(10), || {
            calls += 1;
            let result = if calls < 3 {
                Err(busy(Some(25)))
            } else {
                Ok(calls)
            };
            async move { result }
        })
        .await;
        assert_eq!(out.unwrap(), 3);
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(50),
            "two hints honoured"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn busy_without_a_hint_or_past_the_deadline_is_returned() {
        let now = Instant::now();
        let mut calls = 0;
        let out: Result<(), _> = retry_busy(now + Duration::from_secs(10), || {
            calls += 1;
            async { Err(busy(None)) }
        })
        .await;
        assert!(out.is_err() && calls == 1, "no hint, no retry");

        let mut calls = 0;
        let out: Result<(), _> = retry_busy(now + Duration::from_millis(20), || {
            calls += 1;
            async { Err(busy(Some(25))) }
        })
        .await;
        assert!(
            out.is_err() && calls == 1,
            "the hint would pass the deadline"
        );

        let mut calls = 0;
        let out: Result<(), _> = retry_busy(now + Duration::from_secs(10), || {
            calls += 1;
            async {
                Err(ClientError::Daemon(fleet_protocol::ProtoError::not_found(
                    "x",
                )))
            }
        })
        .await;
        assert!(
            out.is_err() && calls == 1,
            "only transient errors are retried"
        );
    }
}
