//! Normalizing `session/update` into fleet events.
//!
//! [`Normalizer`] is a synchronous state machine: feed it updates, collect the
//! events it produces in a caller-owned [`Output`] (reused across calls, so
//! the hot path allocates only for the events themselves). It owns the
//! per-turn accumulation:
//!
//! * `agent_message_chunk` / `agent_thought_chunk` -> one message or reasoning
//!   item per contiguous run: an empty `ItemUpserted`, one `ItemDelta` per
//!   chunk, and a final `ItemUpserted` with the accumulated text. A tool call,
//!   a plan, a different `messageId`, a switch between message and thought,
//!   or the end of the turn closes the current item; the next chunk opens a
//!   new one.
//! * `tool_call` / `tool_call_update` -> a `ToolCall` item upserted under one
//!   `ItemId` per ACP `toolCallId`.
//! * `plan` -> a single `Plan` item replaced wholesale.
//!
//! Every `SessionUpdate` variant the SDK exposes is matched explicitly; the
//! trailing wildcard (the enum is `#[non_exhaustive]`) reports
//! `Notice(Debug, "unknown_message")`.

use std::collections::{HashMap, VecDeque};
use std::path::{Component, Path};

use agent_client_protocol::v1::schema::{
    self as acp, ContentBlock as AcpContent, PlanEntryStatus, SessionUpdate, StopReason,
    ToolCallContent, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
};
use compact_str::CompactString;
use fleet_core::commands::{CommandInfo, CommandKind, CommandReport, CommandSyntax};
use fleet_core::event::{
    ContentBlock, Delta, EventKind, Item, ItemBody, Notice, PlanEntry, PlanStatus, Role, Severity,
    ToolCall, ToolKind, ToolStatus, TurnOutcome, Usage, UsageScope,
};
use fleet_core::session_credential::cut_end;
use fleet_core::{ItemId, TurnId};
use fleet_harness::sink::{ApprovalDisplayUpdate, ApprovalItemOrder, HarnessEvent};
use serde_json::Value;

/// Largest tool output preview kept inline.
pub(crate) const OUTPUT_PREVIEW_BYTES: usize = 16 * 1024;
/// Largest accumulated text of one message/reasoning item.
pub(crate) const MAX_ITEM_TEXT: usize = 4 * 1024 * 1024;
/// Largest tool input kept verbatim; beyond it a preview is stored.
pub(crate) const MAX_TOOL_INPUT_BYTES: usize = 64 * 1024;
/// Soft cap on live tool-call entries per turn.
pub(crate) const MAX_TOOLS: usize = 4096;
const MAX_APPROVAL_HISTORY: usize = MAX_TOOLS;
/// Largest tool title kept (it also titles the tool's approval).
const MAX_TOOL_TITLE_BYTES: usize = 4 * 1024;
/// Largest tool name kept, and largest permission option label shown.
pub(crate) const MAX_LABEL_BYTES: usize = 256;
const TRUNCATION_MARK: &str = "\n...[truncated]";
const INLINE_MARK: &str = "…";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextKind {
    Assistant,
    Reasoning,
    User,
}

#[derive(Debug)]
struct OpenText {
    kind: TextKind,
    item: ItemId,
    text: String,
    message_id: Option<String>,
    truncated: bool,
}

#[derive(Debug)]
struct ToolEntry {
    item: ItemId,
    /// The turn in which the agent announced the call (`tool_call`).
    started_in: Option<TurnId>,
    approved_in: Option<TurnId>,
    call: ToolCall,
    native: CompactString,
    content_preview: Option<String>,
    raw_preview: Option<String>,
    agent_title: String,
    locations: Vec<String>,
    /// The content, and the paths if the title does not have all, for [`asked`].
    said: serde_json::Map<String, Value>,
    /// Already in [`Normalizer::settled`].
    queued: bool,
}

#[derive(Debug)]
struct ApprovalDisplay {
    open: usize,
    allowed: bool,
    settled: Option<ToolStatus>,
    terminal: Option<ToolStatus>,
    evicted: usize,
    position: Option<(ItemId, ApprovalItemOrder)>,
}

impl ApprovalDisplay {
    fn order(&self, item: ItemId) -> Option<ApprovalItemOrder> {
        self.position
            .as_ref()
            .filter(|(id, _)| *id == item)
            .map(|(_, order)| order.clone())
    }

    fn track_order(&mut self, item: ItemId) -> ApprovalItemOrder {
        if let Some(order) = self.order(item) {
            return order;
        }
        let order = ApprovalItemOrder::default();
        self.position = Some((item, order.clone()));
        order
    }

    fn snapshot(&self, entry: &ToolEntry, turn: Option<TurnId>) -> ApprovalDisplayUpdate {
        ApprovalDisplayUpdate {
            item: tool_item(entry, turn),
            order: self.order(entry.item),
        }
    }

    fn status(&self, fallback: ToolStatus) -> ToolStatus {
        if let Some(terminal) = self.terminal {
            terminal
        } else if self.open != 0 {
            ToolStatus::AwaitingApproval
        } else {
            self.settled.unwrap_or(fallback)
        }
    }
}

#[derive(Debug, Default)]
struct ApprovalHistory {
    views: HashMap<CompactString, ApprovalDisplay>,
    evicted: VecDeque<ApprovalDisplayUpdate>,
    #[cfg(test)]
    disabled: bool,
}

impl ApprovalHistory {
    fn remember(&mut self, key: &str) -> Option<&mut ApprovalDisplay> {
        #[cfg(test)]
        if self.disabled {
            return None;
        }
        let has_room = self.views.len() < MAX_APPROVAL_HISTORY;
        match self.views.entry(CompactString::from(key)) {
            std::collections::hash_map::Entry::Occupied(entry) => Some(entry.into_mut()),
            std::collections::hash_map::Entry::Vacant(entry) if has_room => {
                Some(entry.insert(ApprovalDisplay {
                    open: 0,
                    allowed: false,
                    settled: None,
                    terminal: None,
                    evicted: 0,
                    position: None,
                }))
            }
            std::collections::hash_map::Entry::Vacant(_) => None,
        }
    }

    fn remember_evicted(&mut self, entry: &ToolEntry, turn: Option<TurnId>, out: &mut Output) {
        let Some(view) = self.views.get_mut(&entry.native) else {
            return;
        };
        let status = view.status(entry.call.status);
        if status.is_terminal() {
            return;
        }
        view.evicted += 1;
        let mut snapshot = view.snapshot(entry, turn);
        if let ItemBody::ToolCall(call) = &mut snapshot.item.body {
            call.status = status;
        }
        self.evicted.push_back(snapshot);
        if self.evicted.len() > MAX_APPROVAL_HISTORY
            && let Some(oldest) = self.evicted.pop_front()
        {
            if let Some(view) = oldest
                .item
                .native_id
                .as_ref()
                .and_then(|key| self.views.get_mut(key))
            {
                view.evicted -= 1;
            }
            emit_display(out, oldest, ToolStatus::Failed);
        }
    }

    fn project_evicted(&mut self, key: &str, status: ToolStatus, out: &mut Output) {
        let Some(view) = self.views.get_mut(key).filter(|view| view.evicted != 0) else {
            return;
        };
        if status.is_terminal() {
            view.evicted = 0;
            self.evicted.retain(|item| {
                if item.item.native_id.as_deref() == Some(key) {
                    emit_display(out, item.clone(), status);
                    false
                } else {
                    true
                }
            });
        } else {
            for item in &self.evicted {
                if item.item.native_id.as_deref() == Some(key) {
                    emit_display(out, item.clone(), status);
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ApprovalTool {
    pub(crate) key: String,
    pub(crate) item: ItemId,
    turn: Option<TurnId>,
}

/// What a permission request is about, after merging it into the tool state.
#[derive(Debug, Clone)]
pub(crate) struct ToolRef {
    pub(crate) approval: ApprovalTool,
    pub(crate) name: CompactString,
    pub(crate) kind: ToolKind,
    pub(crate) title: String,
    pub(crate) input: serde_json::Value,
}

#[derive(Debug, Default)]
pub(crate) struct Output {
    pub(crate) raw: Vec<HarnessEvent>,
    pub(crate) displays: Vec<ApprovalDisplayUpdate>,
    #[cfg(test)]
    pub(crate) trace: Option<ApprovalTraceOutput>,
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct ApprovalTraceOutput {
    pub(crate) raw: Vec<serde_json::Value>,
    pub(crate) display_gate: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
}

impl Output {
    pub(crate) fn push(&mut self, event: EventKind) {
        #[cfg(test)]
        if let Some(trace) = &mut self.trace {
            match &event {
                EventKind::ApprovalRequested { request } => trace.raw.push(serde_json::json!({
                    "requested": [request.id, request.item]
                })),
                EventKind::ApprovalResolved { request, decision } => {
                    trace.raw.push(serde_json::json!({
                        "resolved": [request, decision]
                    }));
                }
                _ => {}
            }
        }
        self.raw.push(HarnessEvent::Event(event));
    }

    #[cfg(test)]
    fn record_raw_tool(&mut self, entry: &ToolEntry) {
        if let Some(trace) = &mut self.trace {
            trace.raw.push(serde_json::json!({
                "tool": [entry.native, entry.item, entry.call.status]
            }));
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.raw.is_empty() && self.displays.is_empty()
    }
}

/// Per-session update normalizer.
#[derive(Debug, Default)]
pub(crate) struct Normalizer {
    turn: Option<TurnId>,
    open: Option<OpenText>,
    other_output: bool,
    tools: HashMap<String, ToolEntry>,
    /// Keys of tool calls in the order they reached a terminal status: the
    /// eviction queue once [`MAX_TOOLS`] entries are tracked (O(1) per new
    /// tool instead of a scan).
    settled: VecDeque<String>,
    approval_history: ApprovalHistory,
    plan: Option<ItemId>,
    /// Prompts not yet fully echoed as `user_message_chunk`.
    echoes: VecDeque<String>,
    /// Buffers a run of user chunks when multiple prompts could match it.
    echo_text: Option<OpenText>,
}

impl Normalizer {
    #[cfg(test)]
    pub(crate) fn trace_disable_projection(&mut self, disabled: bool) {
        self.approval_history.disabled = disabled;
    }

    #[cfg(test)]
    pub(crate) fn trace_tools(&self, tracked: &[&str]) -> serde_json::Value {
        let entries: Vec<_> = tracked
            .iter()
            .map(|key| {
                self.tools.get(*key).map(|entry| {
                    (
                        entry.item,
                        entry.call.status,
                        self.turn.is_some() && self.turn == entry.started_in,
                    )
                })
            })
            .collect();
        serde_json::json!({
            "entries": entries,
            "size": self.tools.len(),
            "first": self.settled.front(),
            "last": self.settled.back(),
            "settled": self.settled.len(),
        })
    }
    /// The item of tool call `id` if the agent announced it in `turn` and it
    /// has not finished: a finished call asked about again (a replayed
    /// request) is not announced.
    pub(crate) fn tool_item(&self, id: &str, turn: TurnId) -> Option<ItemId> {
        self.tools
            .get(id)
            .filter(|tool| tool.started_in == Some(turn) && !tool.call.status.is_terminal())
            .map(|tool| tool.item)
    }

    pub(crate) fn has_running_tool(&self, name: &str) -> bool {
        self.turn.is_some()
            && self.tools.values().any(|tool| {
                (tool.started_in == self.turn || tool.approved_in == self.turn)
                    && tool.call.status == ToolStatus::Running
                    && tool.call.name == name
            })
    }

    pub(crate) fn permission_is_routed(&self, update: &ToolCallUpdate) -> bool {
        let current = self.tools.get(update.tool_call_id.0.as_ref());
        let incoming = update.fields.name.as_deref();
        let metadata = claude_tool_name(update.meta.as_ref());
        current
            .into_iter()
            .map(|tool| tool.call.name.as_str())
            .chain(incoming.or(metadata.as_deref()))
            .any(|name| fleet_harness::DAEMON_ROUTED_TOOLS.contains(&name))
    }

    /// Starts a turn. `echo` is the prompt text, used to swallow agents that
    /// echo the user's message back as `user_message_chunk`.
    pub(crate) fn begin_turn(&mut self, turn: TurnId, echo: String) {
        self.turn = Some(turn);
        self.other_output = false;
        self.expect_echo(echo);
    }

    pub(crate) fn note_other_output(&mut self) {
        self.other_output = true;
    }

    pub(crate) fn sole_assistant_text(&self) -> Option<&str> {
        let open = self.open.as_ref()?;
        (!self.other_output && open.kind == TextKind::Assistant && !open.truncated)
            .then_some(open.text.as_str())
    }

    pub(crate) fn expect_echo(&mut self, echo: String) {
        if !echo.is_empty() {
            self.echoes.push_back(echo);
        }
    }

    pub(crate) fn turn(&self) -> Option<TurnId> {
        self.turn
    }

    /// Whether a message/reasoning item is still open (not yet finalized).
    pub(crate) fn has_open_text(&self) -> bool {
        self.open.is_some()
    }

    /// Closes the turn: flushes the open item and, unless the turn
    /// `Completed`, marks unfinished tool calls failed.
    pub(crate) fn end_turn(&mut self, outcome: &TurnOutcome, out: &mut Output) {
        self.flush_echo_text(out);
        self.flush_text(out);
        if !matches!(outcome, TurnOutcome::Completed) {
            let turn = self.turn;
            for (key, entry) in &mut self.tools {
                let view = self.approval_history.views.get(key.as_str());
                let shown = view.map_or(entry.call.status, |view| view.status(entry.call.status));
                if !entry.call.status.is_terminal() {
                    entry.call.status = ToolStatus::Failed;
                    let display = if shown.is_terminal() {
                        shown
                    } else {
                        ToolStatus::Failed
                    };
                    let order = view.and_then(|view| view.order(entry.item));
                    emit_raw_status(out, entry, turn, display, order);
                } else if !shown.is_terminal()
                    && let Some(view) = view
                {
                    emit_display(out, view.snapshot(entry, turn), ToolStatus::Failed);
                }
            }
            for item in self.approval_history.evicted.drain(..) {
                emit_display(out, item, ToolStatus::Failed);
            }
        }
        self.tools.clear();
        self.settled.clear();
        self.approval_history.views.clear();
        self.approval_history.evicted.clear();
        self.turn = None;
        self.echoes.clear();
    }

    /// Normalizes one update.
    pub(crate) fn update(&mut self, update: SessionUpdate, out: &mut Output) {
        self.other_output |= match &update {
            SessionUpdate::AgentMessageChunk(_)
            | SessionUpdate::UserMessageChunk(_)
            | SessionUpdate::AvailableCommandsUpdate(_) => false,
            SessionUpdate::UsageUpdate(usage) => usage.used != 0 || usage.cost.is_some(),
            _ => true,
        };
        match update {
            SessionUpdate::UserMessageChunk(chunk) => self.chunk(TextKind::User, chunk, out),
            SessionUpdate::AgentMessageChunk(chunk) => self.chunk(TextKind::Assistant, chunk, out),
            SessionUpdate::AgentThoughtChunk(chunk) => self.chunk(TextKind::Reasoning, chunk, out),
            SessionUpdate::ToolCall(call) => {
                self.tool_update(ToolCallUpdate::from(call), self.turn, out);
            }
            SessionUpdate::ToolCallUpdate(update) => self.tool_update(update, None, out),
            SessionUpdate::Plan(plan) => self.plan(plan, out),
            // State, not transcript: the session reports it as
            // `HarnessEvent::Commands` (see `commands_report`).
            SessionUpdate::AvailableCommandsUpdate(_) => {}
            SessionUpdate::CurrentModeUpdate(_) => debug_notice(
                out,
                "acp_mode_changed",
                "the agent changed its mode".to_owned(),
            ),
            SessionUpdate::ConfigOptionUpdate(u) => debug_notice(
                out,
                "acp_config_options",
                format!("{} config options", u.config_options.len()),
            ),
            SessionUpdate::SessionInfoUpdate(_) => {
                debug_notice(out, "acp_session_info", "session info updated".to_owned());
            }
            SessionUpdate::UsageUpdate(u) => {
                let cost_usd = u
                    .cost
                    .as_ref()
                    .filter(|c| c.currency.eq_ignore_ascii_case("USD"))
                    .map(|c| c.amount);
                out.push(EventKind::Usage {
                    usage: Usage {
                        scope: UsageScope::Snapshot,
                        cost_usd,
                        context_tokens: Some(u.used),
                        ..Usage::default()
                    },
                });
            }
            SessionUpdate::Notice(n) => out.push(EventKind::Notice {
                notice: Notice {
                    severity: match n.severity {
                        acp::NoticeSeverity::Warning => Severity::Warning,
                        acp::NoticeSeverity::Error => Severity::Error,
                        _ => Severity::Info,
                    },
                    code: "acp_notice".into(),
                    message: match n.description {
                        Some(d) => format!("{}: {d}", n.title),
                        None => n.title,
                    },
                    limit: None,
                    compaction: None,
                },
            }),
            SessionUpdate::CompactionUpdate(_) | SessionUpdate::CompactionSummaryChunk(_) => {
                debug_notice(
                    out,
                    "acp_compaction",
                    "context compaction update".to_owned(),
                );
            }
            // `SessionUpdate` is #[non_exhaustive]: unstable and future
            // variants land here.
            _ => unknown(out, "unrecognized session update variant"),
        }
    }

    // ----- text -----------------------------------------------------------

    fn chunk(&mut self, kind: TextKind, chunk: acp::ContentChunk, out: &mut Output) {
        let AcpContent::Text(text) = chunk.content else {
            self.other_output = true;
            debug_notice(
                out,
                "unsupported_content",
                "non-text message content ignored".to_owned(),
            );
            return;
        };
        let text = text.text;
        let message_id = chunk.message_id.map(|m| m.to_string());
        if kind == TextKind::User && self.turn.is_some() {
            if self
                .echo_text
                .as_ref()
                .is_some_and(|open| open.message_id != message_id)
            {
                self.flush_echo_text(out);
            }
            if self.echoes.len() > 1 {
                let open = self.echo_text.get_or_insert_with(|| OpenText {
                    kind,
                    item: ItemId::new(),
                    text: String::new(),
                    message_id,
                    truncated: false,
                });
                Self::append_text(open, &text, out);
                return;
            }
            if self.consume_echo(&text) {
                return;
            }
        }
        let same = self
            .open
            .as_ref()
            .is_some_and(|o| o.kind == kind && o.message_id == message_id);
        if !same {
            self.flush_text(out);
            let open = OpenText {
                kind,
                item: ItemId::new(),
                text: String::new(),
                message_id,
                truncated: false,
            };
            if kind != TextKind::User {
                out.push(self.text_item(&open));
            }
            self.open = Some(open);
        }
        let Some(open) = self.open.as_mut() else {
            return;
        };
        Self::append_text(open, &text, out);
        if kind != TextKind::User {
            out.push(EventKind::ItemDelta {
                item: open.item,
                delta: Delta::Text { text },
            });
        }
    }

    fn append_text(open: &mut OpenText, text: &str, out: &mut Output) {
        if open.truncated {
            return; // A later chunk can hold the rest of a credential.
        }
        if open.text.len() + text.len() <= MAX_ITEM_TEXT {
            open.text.push_str(text);
        } else {
            open.truncated = true;
            open.text.truncate(cut_end(&open.text, open.text.len()));
            out.push(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Warning,
                    code: "item_truncated".into(),
                    message: format!(
                        "message exceeded {MAX_ITEM_TEXT} bytes; the stored copy is truncated"
                    ),
                    limit: None,
                    compaction: None,
                },
            });
        }
    }

    fn consume_echo(&mut self, text: &str) -> bool {
        let Some(remaining) = self.echoes.front_mut() else {
            return false;
        };
        if !remaining.starts_with(text) {
            return false;
        }
        remaining.drain(..text.len());
        if remaining.is_empty() {
            self.echoes.pop_front();
        }
        true
    }

    fn flush_echo_text(&mut self, out: &mut Output) {
        let Some(mut open) = self.echo_text.take() else {
            return;
        };
        let mut text = open.text.as_str();
        while let Some((index, echo)) = self
            .echoes
            .iter()
            .enumerate()
            .filter(|(_, echo)| text.starts_with(echo.as_str()))
            .max_by_key(|(index, echo)| (echo.len(), std::cmp::Reverse(*index)))
        {
            text = &text[echo.len()..];
            self.echoes.drain(..=index);
        }
        if !text.is_empty() {
            let consumed = open.text.len() - text.len();
            open.text.drain(..consumed);
            self.flush_open_text(out);
            out.push(self.text_item(&open));
        }
    }

    /// Closes the open message/reasoning item with its final text.
    pub(crate) fn flush_text(&mut self, out: &mut Output) {
        self.flush_open_text(out);
    }

    fn flush_open_text(&mut self, out: &mut Output) {
        let Some(open) = self.open.take() else {
            return;
        };
        if open.kind == TextKind::User && open.text.is_empty() {
            return;
        }
        self.other_output = true;
        out.push(self.text_item(&open));
    }

    fn text_item(&self, open: &OpenText) -> EventKind {
        let body = match open.kind {
            TextKind::Reasoning => ItemBody::Reasoning {
                text: open.text.clone(),
            },
            TextKind::Assistant | TextKind::User => ItemBody::Message {
                role: if open.kind == TextKind::User {
                    Role::User
                } else {
                    Role::Assistant
                },
                content: vec![ContentBlock::Text {
                    text: open.text.clone(),
                }],
            },
        };
        EventKind::ItemUpserted {
            item: Item {
                id: open.item,
                turn: self.turn,
                body,
                native_id: open.message_id.as_deref().map(CompactString::from),
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        }
    }

    // ----- tools ----------------------------------------------------------

    fn tool_update(
        &mut self,
        update: ToolCallUpdate,
        started_in: Option<TurnId>,
        out: &mut Output,
    ) {
        let ToolCallUpdate {
            tool_call_id,
            fields,
            meta,
            ..
        } = update;
        let key = tool_call_id.to_string();
        if key.len() > MAX_LABEL_BYTES {
            // Not recorded: an id this long is no tool call fleet tracks.
            tracing::debug!(
                bytes = key.len(),
                "dropping a tool call with an over-long id"
            );
            return;
        }
        self.flush_text(out);
        let turn = self.turn;
        let reported = fields.status.map(map_status);
        let entry = self.entry(&key, out);
        if started_in.is_some() {
            entry.started_in = started_in;
        }
        let status = entry.call.status;
        apply_fields(entry, fields, meta.as_ref());
        if matches!(status, ToolStatus::Completed | ToolStatus::Failed)
            && !entry.call.status.is_terminal()
        {
            entry.call.status = status;
        }
        let entry = &self.tools[&key];
        let mut view = if turn.is_some() && reported.is_some_and(ToolStatus::is_terminal) {
            self.approval_history.remember(&key)
        } else {
            self.approval_history.views.get_mut(key.as_str())
        };
        if let Some(view) = view.as_deref_mut()
            && let Some(reported) = reported
        {
            if reported != ToolStatus::Pending {
                view.settled = None;
            }
            if reported.is_terminal() {
                view.terminal = Some(reported);
            }
        }
        emit_raw_tool(out, entry, turn, view);
        if let Some(status) = reported.filter(|status| status.is_terminal()) {
            self.approval_history.project_evicted(&key, status, out);
        }
        self.note_settled(&key);
    }

    /// Queues `key` for eviction once its call has reached a terminal status.
    fn note_settled(&mut self, key: &str) {
        if let Some(entry) = self.tools.get_mut(key)
            && entry.call.status.is_terminal()
        {
            entry.said.clear();
            if !entry.queued {
                entry.queued = true;
                self.settled.push_back(key.to_owned());
            }
        }
    }

    /// Makes room for one more tool call by dropping the oldest finished one.
    /// If every tracked call is still live nothing is dropped: the cap is
    /// soft, a live call must never lose its state.
    fn evict_one(&mut self) -> Option<ToolEntry> {
        while let Some(key) = self.settled.pop_front() {
            let Some(entry) = self.tools.get_mut(&key) else {
                continue;
            };
            entry.queued = false;
            if entry.call.status.is_terminal() {
                return self.tools.remove(&key);
            }
        }
        None
    }

    fn entry(&mut self, key: &str, out: &mut Output) -> &mut ToolEntry {
        if !self.tools.contains_key(key)
            && self.tools.len() >= MAX_TOOLS
            && let Some(entry) = self.evict_one()
        {
            self.approval_history
                .remember_evicted(&entry, self.turn, out);
        }
        self.tools
            .entry(key.to_owned())
            .or_insert_with(|| ToolEntry {
                item: ItemId::new(),
                started_in: None,
                approved_in: None,
                call: ToolCall {
                    name: CompactString::default(),
                    kind: ToolKind::Other,
                    title: "tool call".to_owned(),
                    input: serde_json::Value::Null,
                    status: ToolStatus::Pending,
                    output: None,
                    output_blob: None,
                },
                native: CompactString::from(key),
                content_preview: None,
                raw_preview: None,
                agent_title: "tool call".to_owned(),
                locations: Vec::new(),
                said: serde_json::Map::new(),
                queued: false,
            })
    }

    pub(crate) fn permission_terminal(&mut self, key: &str, status: ToolStatus, out: &mut Output) {
        let entry = self.tools.get_mut(key);
        let mut view = if self.turn.is_none() {
            None
        } else if entry.is_some() {
            self.approval_history.remember(key)
        } else {
            self.approval_history.views.get_mut(key)
        };
        if let Some(view) = view.as_deref_mut() {
            view.terminal = Some(status);
        }
        if let Some(entry) = entry {
            entry.call.status = status;
            emit_raw_tool(out, entry, self.turn, view);
            self.note_settled(key);
        }
        self.approval_history.project_evicted(key, status, out);
    }

    /// Merges the tool call named by a permission request into the state and
    /// marks it awaiting approval.
    pub(crate) fn permission_requested(
        &mut self,
        update: ToolCallUpdate,
        target: Option<String>,
        out: &mut Output,
    ) -> ToolRef {
        self.flush_text(out);
        let ToolCallUpdate {
            tool_call_id,
            fields,
            meta,
            ..
        } = update;
        let key = tool_call_id.to_string();
        let turn = self.turn;
        let reported = fields.status.map(map_status);
        let entry = self.entry(&key, out);
        let status = entry.call.status;
        apply_fields(entry, fields, meta.as_ref());
        if let Some(title) = target {
            entry.call.title = title;
        }
        entry.call.status = if matches!(status, ToolStatus::Completed | ToolStatus::Failed) {
            status
        } else if matches!(
            entry.call.status,
            ToolStatus::Completed | ToolStatus::Failed
        ) {
            entry.call.status
        } else {
            ToolStatus::AwaitingApproval
        };
        let entry = &self.tools[&key];
        let mut view = turn.and_then(|_| self.approval_history.remember(&key));
        if let Some(view) = view.as_deref_mut() {
            if let Some(terminal) = reported.filter(|status| status.is_terminal()) {
                view.terminal = Some(terminal);
            }
            view.open += 1;
        }
        emit_raw_tool(out, entry, turn, view);
        if let Some(status) = reported.filter(|status| status.is_terminal()) {
            self.approval_history.project_evicted(&key, status, out);
        }
        ToolRef {
            approval: ApprovalTool {
                key,
                item: entry.item,
                turn,
            },
            name: entry.call.name.clone(),
            kind: entry.call.kind,
            title: entry.call.title.clone(),
            input: asked(entry),
        }
    }

    pub(crate) fn permission_resolved(
        &mut self,
        tool: &ApprovalTool,
        allowed: bool,
        out: &mut Output,
    ) {
        self.settle_card(tool, allowed, true, out);
    }

    pub(crate) fn permission_cancelled(&mut self, tool: &ApprovalTool, out: &mut Output) {
        self.settle_card(tool, false, false, out);
    }

    fn settle_card(
        &mut self,
        tool: &ApprovalTool,
        allowed: bool,
        resolve_raw: bool,
        out: &mut Output,
    ) {
        let mut entry = self.tools.get_mut(&tool.key);
        let mut raw_changed = false;
        if let Some(entry) = entry.as_deref_mut()
            && resolve_raw
            && entry.call.status == ToolStatus::AwaitingApproval
        {
            entry.call.status = if allowed {
                entry.approved_in = tool.turn.filter(|turn| Some(*turn) == self.turn);
                ToolStatus::Running
            } else {
                ToolStatus::Denied
            };
            raw_changed = true;
        }

        let mut view = (tool.turn == self.turn)
            .then(|| self.approval_history.views.get_mut(tool.key.as_str()))
            .flatten();
        let mut display_changed = false;
        if let Some(view) = view.as_deref_mut()
            && view.open != 0
        {
            view.open -= 1;
            view.allowed |= allowed;
            if view.open == 0 {
                view.settled = Some(if view.allowed {
                    ToolStatus::Running
                } else {
                    ToolStatus::Denied
                });
                display_changed = view.terminal.is_none();
            }
        }

        if let Some(entry) = entry {
            if raw_changed {
                emit_raw_tool(out, entry, self.turn, view.as_deref_mut());
            } else if display_changed && let Some(view) = &view {
                emit_display(
                    out,
                    view.snapshot(entry, self.turn),
                    view.status(entry.call.status),
                );
            }
        }
        if display_changed
            && let Some(view) = view
            && let Some(status) = view.settled
        {
            self.approval_history
                .project_evicted(&tool.key, status, out);
        }
        if raw_changed {
            self.note_settled(&tool.key);
        }
    }

    // ----- plan -----------------------------------------------------------

    fn plan(&mut self, plan: acp::Plan, out: &mut Output) {
        self.flush_text(out);
        let id = *self.plan.get_or_insert_with(ItemId::new);
        let entries = plan
            .entries
            .into_iter()
            .map(|e| PlanEntry {
                text: e.content,
                status: match e.status {
                    PlanEntryStatus::InProgress => PlanStatus::InProgress,
                    PlanEntryStatus::Completed => PlanStatus::Completed,
                    _ => PlanStatus::Pending,
                },
            })
            .collect();
        out.push(EventKind::ItemUpserted {
            item: Item {
                id,
                turn: self.turn,
                body: ItemBody::Plan {
                    entries,
                    markdown: None,
                    explanation: None,
                },
                native_id: None,
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        });
    }
}

fn apply_fields(entry: &mut ToolEntry, fields: ToolCallUpdateFields, meta: Option<&acp::Meta>) {
    let ToolCallUpdateFields {
        kind,
        status,
        title,
        name,
        content,
        locations,
        raw_input,
        raw_output,
        ..
    } = fields;
    if let Some(title) = title {
        entry.agent_title = truncate_inline(title, MAX_TOOL_TITLE_BYTES);
    }
    if let Some(locations) = locations {
        let more = locations.len() > MAX_SHOWN_LOCATIONS;
        let paths = locations.iter().filter(|_| more);
        let paths = bound_input(paths.map(|it| it.path.display().to_string()).collect());
        entry.said.insert("pathsInRequest".into(), paths);
        entry.locations = locations
            .iter()
            .take(MAX_SHOWN_LOCATIONS)
            .map(|location| truncate_inline(location.path.display().to_string(), MAX_LABEL_BYTES))
            .collect();
    }
    entry.call.title = shown_title(&entry.agent_title, &entry.locations);
    // A daemon-routed tool's identity is sticky: no later update or request
    // renames it away.
    if let Some(name) = name.or_else(|| claude_tool_name(meta))
        && !fleet_harness::DAEMON_ROUTED_TOOLS.contains(&entry.call.name.as_str())
    {
        entry.call.name = truncate_inline(name, MAX_LABEL_BYTES).into();
    }
    if let Some(kind) = kind {
        entry.call.kind = map_kind(kind);
    }
    if let Some(status) = status {
        entry.call.status = map_status(status);
    }
    if let Some(input) = raw_input {
        entry.call.input = bound_input(input);
    }
    if let Some(content) = content {
        let text = render_content(&content);
        entry.content_preview = (!text.is_empty()).then(|| truncate_preview(text));
        // A terminal shows the output of a command.
        let asks = |block: &&ToolCallContent| !matches!(block, ToolCallContent::Terminal(_));
        let blocks = serde_json::to_value(content.iter().filter(asks).collect::<Vec<_>>());
        let blocks = bound_input(blocks.unwrap_or(Value::Bool(false)));
        entry.said.insert("contentInRequest".into(), blocks);
    }
    if let Some(raw) = raw_output {
        entry.raw_preview = render_value(&raw).map(truncate_preview);
    }
    entry.call.output = entry
        .content_preview
        .clone()
        .or_else(|| entry.raw_preview.clone());
    if entry.call.name.is_empty() {
        entry.call.name = kind_name(entry.call.kind).into();
    }
    if entry.call.name.starts_with("mcp__fleet__") {
        entry.call.kind = ToolKind::Fleet;
    }
}

/// The input that a person approves, with the content and the paths if it has not all their texts.
fn asked(entry: &ToolEntry) -> Value {
    let own = &entry.call.input;
    let mut input = own.clone();
    for (key, part) in entry.said.iter().filter(|it| !has(own, it.1)) {
        if !(input.is_null() || input.is_object()) {
            input = serde_json::json!({ "input": input });
        }
        input[key] = part.clone();
        if part.is_object() {
            input["! Not shown"] = "the request is longer than 64 KiB".into();
        }
    }
    input
}

/// Whether each text of `part` is a text of `input`, too.
fn has(input: &Value, part: &Value) -> bool {
    match (part, input) {
        (Value::Array(parts), _) => parts.iter().all(|part| has(input, part)),
        (Value::Object(map), _) => map.iter().all(|(k, v)| k == "type" || has(input, v)),
        (_, Value::Array(own)) => own.iter().any(|own| has(own, part)),
        (_, Value::Object(own)) => own.values().any(|own| has(own, part)),
        _ => part == input,
    }
}

/// Most locations named in a shown tool title.
const MAX_SHOWN_LOCATIONS: usize = 4;

/// The shown title: the agent's, with the call's locations (its target)
/// added when the title does not already name them, bounded like a title.
fn shown_title(title: &str, locations: &[String]) -> String {
    let missing: Vec<&str> = locations
        .iter()
        .map(String::as_str)
        .filter(|path| !title.contains(path))
        .collect();
    if missing.is_empty() {
        return title.to_owned();
    }
    truncate_inline(
        format!("{title} ({})", missing.join(", ")),
        MAX_TOOL_TITLE_BYTES,
    )
}

/// An untruncated target from this frame only. Compare the raw fields the
/// SDK parses leniently before accepting a target: invalid entries can
/// disappear during deserialization.
pub(crate) fn same_frame_target(raw: &Value, tool: &ToolCallUpdate) -> Option<String> {
    use acp::ToolKind::{Delete, Edit, Move, Read, Search};

    let fields = &tool.fields;
    let kind = fields.kind?;
    if fields.name.as_deref() == Some("run_command")
        || !matches!(kind, Read | Edit | Delete | Move | Search)
    {
        return None;
    }
    let typed = serde_json::to_value(tool).ok()?;
    for (key, value) in raw.as_object()? {
        let represented = match key.as_str() {
            "sessionUpdate" => matches!(value.as_str(), Some("tool_call" | "tool_call_update")),
            "toolCallId" => typed.get(key) == Some(value),
            "args" => represented_optional(value, typed.get("rawInput")),
            "locations" => represented_list(value, typed.get(key), &["line", "_meta"]),
            "content" => represented_list(value, typed.get(key), &["oldText", "_meta"]),
            "title" | "kind" | "name" | "status" | "rawInput" | "rawOutput" | "_meta" => {
                represented_optional(value, typed.get(key))
            }
            _ => false,
        };
        if !represented {
            return None;
        }
    }
    if fields
        .raw_input
        .as_ref()
        .is_some_and(|input| input.to_string().len() > MAX_TOOL_INPUT_BYTES)
        || fields
            .name
            .as_deref()
            .is_some_and(|name| !displayable(name, MAX_LABEL_BYTES))
    {
        return None;
    }
    let mut targets = Vec::new();
    for location in fields.locations.iter().flatten() {
        targets.push((absolute_target(&location.path)?, location.line));
    }
    for block in fields.content.iter().flatten() {
        let ToolCallContent::Diff(diff) = block else {
            return None;
        };
        targets.push((absolute_target(&diff.path)?, None));
    }
    targets.sort_unstable();
    targets.dedup();
    if targets.is_empty()
        || targets.len() > MAX_SHOWN_LOCATIONS
        || (kind == Move && targets.first()?.0 == targets.last()?.0)
    {
        return None;
    }
    let title = fields.title.as_deref().unwrap_or("Tool request");
    if !displayable(title, MAX_TOOL_TITLE_BYTES) {
        return None;
    }
    let mut labels = Vec::with_capacity(targets.len());
    for (path, line) in targets {
        if line == Some(0) {
            return None;
        }
        let path = path.to_str()?;
        labels.push(match line {
            Some(line) => format!("{path:?} (line {line})"),
            None => format!("{path:?}"),
        });
    }
    let title = format!("{title} — target: {}", labels.join(", "));
    displayable(&title, MAX_TOOL_TITLE_BYTES).then_some(title)
}

fn represented_optional(raw: &Value, typed: Option<&Value>) -> bool {
    typed.map_or_else(|| raw.is_null(), |typed| typed == raw)
}

fn represented_list(raw: &Value, typed: Option<&Value>, optional: &[&str]) -> bool {
    if represented_optional(raw, typed) {
        return true;
    }
    let (Some(raw), Some(typed)) = (raw.as_array(), typed.and_then(Value::as_array)) else {
        return false;
    };
    raw.len() == typed.len()
        && raw.iter().zip(typed).all(|(raw, typed)| {
            let (Some(raw), Some(typed)) = (raw.as_object(), typed.as_object()) else {
                return false;
            };
            typed.keys().all(|key| raw.contains_key(key))
                && raw.iter().all(|(key, value)| {
                    typed.get(key) == Some(value)
                        || (optional.contains(&key.as_str())
                            && represented_optional(value, typed.get(key)))
                })
        })
}

fn absolute_target(path: &Path) -> Option<&Path> {
    (path.is_absolute()
        && !path.components().any(|part| part == Component::ParentDir)
        && displayable(path.to_str()?, MAX_LABEL_BYTES))
    .then_some(path)
}

fn displayable(text: &str, max: usize) -> bool {
    !text.trim().is_empty() && text.len() <= max && !text.chars().any(char::is_control)
}

/// `_meta.claudeCode.toolName`, which `claude-agent-acp` sets so the real
/// tool name (`Bash`, `mcp__fleet__fleet_delegate`) survives the generic ACP
/// `kind` classification.
fn claude_tool_name(meta: Option<&acp::Meta>) -> Option<String> {
    meta?
        .get("claudeCode")?
        .get("toolName")?
        .as_str()
        .map(str::to_owned)
}

fn tool_item(entry: &ToolEntry, turn: Option<TurnId>) -> Item {
    Item {
        id: entry.item,
        turn,
        body: ItemBody::ToolCall(entry.call.clone()),
        native_id: Some(entry.native.clone()),
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

fn emit_raw_tool(
    out: &mut Output,
    entry: &ToolEntry,
    turn: Option<TurnId>,
    view: Option<&mut ApprovalDisplay>,
) {
    let (display, order) = view.map_or((entry.call.status, None), |view| {
        let display = view.status(entry.call.status);
        let order = if display.is_terminal() {
            view.order(entry.item)
        } else {
            Some(view.track_order(entry.item))
        };
        (display, order)
    });
    emit_raw_status(out, entry, turn, display, order);
}

fn emit_raw_status(
    out: &mut Output,
    entry: &ToolEntry,
    turn: Option<TurnId>,
    display: ToolStatus,
    order: Option<ApprovalItemOrder>,
) {
    let item = tool_item(entry, turn);
    out.displays.retain(|display| display.item.id != item.id);
    #[cfg(test)]
    out.record_raw_tool(entry);
    if display == entry.call.status && order.is_none() {
        out.push(EventKind::ItemUpserted { item });
    } else {
        out.raw.push(HarnessEvent::ToolWithApprovalDisplay {
            item,
            display,
            order,
        });
    }
}

fn emit_display(out: &mut Output, mut item: ApprovalDisplayUpdate, status: ToolStatus) {
    if let ItemBody::ToolCall(call) = &mut item.item.body {
        call.status = status;
        out.displays.push(item);
    }
}

/// ACP `ToolKind` -> fleet `ToolKind`.
pub(crate) fn map_kind(kind: acp::ToolKind) -> ToolKind {
    match kind {
        acp::ToolKind::Read => ToolKind::Read,
        acp::ToolKind::Edit | acp::ToolKind::Delete | acp::ToolKind::Move => ToolKind::Edit,
        acp::ToolKind::Search => ToolKind::Search,
        acp::ToolKind::Execute => ToolKind::Execute,
        acp::ToolKind::Fetch => ToolKind::Fetch,
        _ => ToolKind::Other,
    }
}

fn kind_name(kind: ToolKind) -> &'static str {
    match kind {
        ToolKind::Read => "read",
        ToolKind::Edit => "edit",
        ToolKind::Execute => "execute",
        ToolKind::Search => "search",
        ToolKind::Fetch => "fetch",
        ToolKind::Fleet => "fleet",
        ToolKind::Other => "tool",
    }
}

/// ACP `ToolCallStatus` -> fleet `ToolStatus`.
pub(crate) fn map_status(status: ToolCallStatus) -> ToolStatus {
    match status {
        ToolCallStatus::Pending => ToolStatus::Pending,
        ToolCallStatus::Completed => ToolStatus::Completed,
        ToolCallStatus::Failed => ToolStatus::Failed,
        // `in_progress` and any status a future schema adds.
        _ => ToolStatus::Running,
    }
}

fn render_content(content: &[ToolCallContent]) -> String {
    let mut out = String::new();
    for block in content {
        let piece = match block {
            ToolCallContent::Content(c) => match &c.content {
                AcpContent::Text(t) => t.text.clone(),
                AcpContent::ResourceLink(l) => l.uri.clone(),
                AcpContent::Image(_) => "[image]".to_owned(),
                AcpContent::Audio(_) => "[audio]".to_owned(),
                _ => "[resource]".to_owned(),
            },
            ToolCallContent::Diff(d) => {
                format!("[diff] {} (+{} bytes)", d.path.display(), d.new_text.len())
            }
            ToolCallContent::Terminal(t) => format!("[terminal {}]", t.terminal_id),
            _ => continue,
        };
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&piece);
        if out.len() > OUTPUT_PREVIEW_BYTES * 2 {
            break;
        }
    }
    out
}

fn render_value(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// Keeps at most [`OUTPUT_PREVIEW_BYTES`], cutting on a char boundary.
pub(crate) fn truncate_preview(s: String) -> String {
    truncate_with(s, OUTPUT_PREVIEW_BYTES, TRUNCATION_MARK)
}

/// Keeps at most `max` bytes of a one-line text, marking a cut with `…`.
pub(crate) fn truncate_inline(s: String, max: usize) -> String {
    truncate_with(s, max, INLINE_MARK)
}

fn truncate_with(mut s: String, max: usize, mark: &str) -> String {
    if s.len() <= max {
        return s;
    }
    s.truncate(cut_end(&s, max));
    s.push_str(mark);
    s
}

fn bound_input(input: serde_json::Value) -> serde_json::Value {
    match &input {
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            return input;
        }
        _ => {}
    }
    let text = input.to_string();
    if text.len() <= MAX_TOOL_INPUT_BYTES {
        return input;
    }
    serde_json::json!({
        // The approval text knows this key: no command allows what Fleet does not have.
        "! Not shown": "the input is longer than 64 KiB, this is its first part",
        "truncated": true,
        "bytes": text.len(),
        "preview": truncate_preview(text),
    })
}

/// Maps a prompt `stopReason` to the turn outcome.
pub(crate) fn outcome_for(stop: StopReason) -> TurnOutcome {
    match stop {
        StopReason::EndTurn => TurnOutcome::Completed,
        StopReason::Cancelled => TurnOutcome::Interrupted,
        StopReason::MaxTokens => TurnOutcome::LimitReached {
            limit: "max_tokens".into(),
        },
        StopReason::MaxTurnRequests => TurnOutcome::LimitReached {
            limit: "max_turn_requests".into(),
        },
        StopReason::Refusal => TurnOutcome::Failed {
            message: "the agent refused to continue".to_owned(),
            retryable: false,
        },
        _ => TurnOutcome::Failed {
            message: "the agent ended the turn with an unrecognized stop reason".to_owned(),
            retryable: false,
        },
    }
}

/// Per-turn usage from a `session/prompt` response.
pub(crate) fn usage_of(usage: &acp::Usage, context: Option<u64>) -> Usage {
    Usage {
        scope: UsageScope::Turn,
        tokens: Some(Box::new(fleet_core::usage::TokenUsage {
            input_tokens: Some(usage.input_tokens),
            output_tokens: Some(usage.output_tokens),
            cache_read_tokens: usage.cached_read_tokens,
            cache_write_tokens: usage.cached_write_tokens,
            reasoning_tokens: usage.thought_tokens,
            context_tokens: context,
            ..fleet_core::usage::TokenUsage::default()
        })),
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
        cache_read_tokens: usage.cached_read_tokens.unwrap_or(0),
        cache_write_tokens: usage.cached_write_tokens.unwrap_or(0),
        cost_usd: None,
        context_tokens: context,
    }
}

/// Most commands read from one `available_commands_update`; an agent that
/// lists more is cut before the sort (the report keeps 256 of them).
const MAX_COMMANDS_READ: usize = 1024;

/// The commands an `available_commands_update` offers, as a report in `/`
/// syntax. The update replaces the whole list. A name an agent sends with its
/// slash (`/compact`) is stored without it; an unstructured input hint becomes
/// the argument hint. `clean` takes the secrets out of a shown text. The person
/// types the name, so a command whose name holds a secret is left out and counted.
pub(crate) fn commands_report(
    update: &acp::AvailableCommandsUpdate,
    clean: impl Fn(&str) -> String,
) -> (CommandReport, usize) {
    let mut left_out = 0_usize;
    let commands = update
        .available_commands
        .iter()
        .take(MAX_COMMANDS_READ)
        .filter_map(|command| {
            let name = command.name.trim().trim_start_matches('/');
            if clean(name) != name {
                left_out += 1;
                return None;
            }
            let info =
                CommandInfo::new(name, CommandKind::Command).described(clean(&command.description));
            Some(match &command.input {
                Some(acp::AvailableCommandInput::Unstructured(input)) => {
                    info.hinted(clean(&input.hint))
                }
                _ => info,
            })
        });
    let report = CommandReport::new(CommandSyntax::Slash, commands);
    (report, left_out)
}

fn debug_notice(out: &mut Output, code: &str, message: String) {
    out.push(EventKind::Notice {
        notice: Notice {
            severity: Severity::Debug,
            code: code.into(),
            message,
            limit: None,
            compaction: None,
        },
    });
}

/// Emits the `unknown_message` debug notice.
pub(crate) fn unknown(out: &mut Output, detail: &str) {
    debug_notice(out, "unknown_message", detail.to_owned());
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v1::schema::{
        ContentChunk, Plan, PlanEntry as AcpPlanEntry, PlanEntryPriority, ToolCall as AcpToolCall,
        ToolKind as AcpToolKind,
    };
    use fleet_core::session_credential::SessionCredential;
    use serde_json::json;

    use super::*;

    fn text_chunk(s: &str) -> ContentChunk {
        ContentChunk::new(AcpContent::from(s))
    }

    #[test]
    fn a_commands_update_is_a_slash_report_and_not_a_transcript_event() {
        let update = acp::AvailableCommandsUpdate::new(vec![
            acp::AvailableCommand::new(" /Zeta ", "last").input(
                acp::AvailableCommandInput::Unstructured(acp::UnstructuredCommandInput::new(
                    "<what>",
                )),
            ),
            acp::AvailableCommand::new("alpha", "first\n  line"),
            acp::AvailableCommand::new("two words", "cannot be typed"),
            acp::AvailableCommand::new("alpha", "duplicate"),
            acp::AvailableCommand::new("/run-secret", "the name holds a secret"),
        ]);
        let (report, left_out) = commands_report(&update, |text| text.replace("secret", "-"));
        assert_eq!(left_out, 1);
        let seen: Vec<_> = report
            .commands
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.description.as_str(),
                    c.argument_hint.as_str(),
                )
            })
            .collect();
        assert_eq!(
            seen,
            [("alpha", "first line", ""), ("Zeta", "last", "<what>")]
        );
        assert_eq!(report.syntax, CommandSyntax::Slash);

        // Through the normalizer it produces nothing (no debug notice).
        let mut out = Output::default();
        Normalizer::default().update(SessionUpdate::AvailableCommandsUpdate(update), &mut out);
        assert!(out.is_empty(), "{out:?}");
    }

    fn run(norm: &mut Normalizer, update: SessionUpdate) -> Vec<EventKind> {
        let mut out = Output::default();
        norm.update(update, &mut out);
        let mut events: Vec<_> = out
            .raw
            .into_iter()
            .map(|event| match event {
                HarnessEvent::Event(kind) => kind,
                HarnessEvent::ToolWithApprovalDisplay {
                    mut item, display, ..
                } => {
                    if let ItemBody::ToolCall(call) = &mut item.body {
                        call.status = display;
                    }
                    EventKind::ItemUpserted { item }
                }
                other => panic!("unexpected event: {other:?}"),
            })
            .collect();
        events.extend(
            out.displays
                .into_iter()
                .map(|update| EventKind::ItemUpserted { item: update.item }),
        );
        events
    }

    fn kinds(out: &Output) -> impl DoubleEndedIterator<Item = &EventKind> {
        out.raw.iter().filter_map(|event| match event {
            HarnessEvent::Event(kind) => Some(kind),
            _ => None,
        })
    }

    fn upserted_text(events: &Output) -> Vec<String> {
        kinds(events)
            .filter_map(|e| match e {
                EventKind::ItemUpserted {
                    item:
                        Item {
                            body: ItemBody::Message { content, .. },
                            ..
                        },
                } => match content.first() {
                    Some(ContentBlock::Text { text }) => Some(text.clone()),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    #[test]
    fn chunks_accumulate_into_one_item_with_a_final_upsert() {
        let mut n = Normalizer::default();
        n.begin_turn(TurnId::new(), String::new());
        let mut out = Output::default();
        n.update(SessionUpdate::AgentMessageChunk(text_chunk("po")), &mut out);
        n.update(SessionUpdate::AgentMessageChunk(text_chunk("ng")), &mut out);
        n.flush_text(&mut out);
        assert_eq!(upserted_text(&out), ["", "pong"]);
        let deltas: Vec<_> = kinds(&out)
            .filter_map(|e| match e {
                EventKind::ItemDelta {
                    delta: Delta::Text { text },
                    ..
                } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(deltas, ["po", "ng"]);
    }

    #[test]
    fn a_tool_call_with_an_over_long_id_is_not_recorded() {
        let mut n = Normalizer::default();
        let mut out = Output::default();
        let turn = TurnId::new();
        n.begin_turn(turn, String::new());
        let long = "L".repeat(MAX_LABEL_BYTES + 1);
        n.update(
            SessionUpdate::ToolCall(AcpToolCall::new(long.clone(), "x")),
            &mut out,
        );
        assert!(out.is_empty(), "{out:?}");
        assert!(n.tool_item(&long, turn).is_none());
    }

    #[test]
    fn a_tool_is_known_only_to_the_turn_that_announced_it() {
        let mut n = Normalizer::default();
        let mut out = Output::default();
        let first = TurnId::new();
        n.begin_turn(first, String::new());
        n.update(
            SessionUpdate::ToolCall(AcpToolCall::new("t1", "ls")),
            &mut out,
        );
        n.update(
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new("t2", ToolCallUpdateFields::new())),
            &mut out,
        );
        assert!(n.tool_item("t1", first).is_some());
        assert!(
            n.tool_item("t2", first).is_none(),
            "an update is no announcement"
        );
        n.end_turn(&TurnOutcome::Interrupted, &mut out);
        let next = TurnId::new();
        n.begin_turn(next, String::new());
        n.update(
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "t1",
                ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
            )),
            &mut out,
        );
        assert!(
            n.tool_item("t1", next).is_none(),
            "a late update of an ended turn"
        );
    }

    #[test]
    fn tool_call_closes_the_text_item_and_the_next_chunk_opens_a_new_one() {
        let mut n = Normalizer::default();
        n.begin_turn(TurnId::new(), String::new());
        let mut out = Output::default();
        n.update(
            SessionUpdate::AgentMessageChunk(text_chunk("before")),
            &mut out,
        );
        n.update(
            SessionUpdate::ToolCall(AcpToolCall::new("t1", "ls").kind(AcpToolKind::Execute)),
            &mut out,
        );
        n.update(
            SessionUpdate::AgentMessageChunk(text_chunk("after")),
            &mut out,
        );
        n.flush_text(&mut out);
        let ids: Vec<ItemId> = kinds(&out)
            .filter_map(|e| match e {
                EventKind::ItemUpserted {
                    item:
                        Item {
                            id,
                            body: ItemBody::Message { .. },
                            ..
                        },
                } => Some(*id),
                _ => None,
            })
            .collect();
        assert_eq!(upserted_text(&out), ["", "before", "", "after"]);
        assert_eq!(ids[0], ids[1]);
        assert_eq!(ids[2], ids[3]);
        assert_ne!(ids[0], ids[2]);
    }

    #[test]
    fn thought_and_message_are_separate_items() {
        let mut n = Normalizer::default();
        let mut out = Output::default();
        n.update(
            SessionUpdate::AgentThoughtChunk(text_chunk("hmm")),
            &mut out,
        );
        n.update(SessionUpdate::AgentMessageChunk(text_chunk("hi")), &mut out);
        n.flush_text(&mut out);
        assert!(kinds(&out).any(|e| matches!(
            e,
            EventKind::ItemUpserted { item: Item { body: ItemBody::Reasoning { text }, .. } } if text == "hmm"
        )));
        assert!(upserted_text(&out).contains(&"hi".to_owned()));
    }

    #[test]
    fn a_call_keeps_its_content_for_a_request_until_it_ends() {
        let mut n = Normalizer::default();
        n.begin_turn(TurnId::new(), String::new());
        let edit = || vec![ToolCallContent::Diff(acp::Diff::new("/w/a", "new"))];
        let call = AcpToolCall::new("t1", "Edit").content(edit());
        run(&mut n, SessionUpdate::ToolCall(call));
        let ask = ToolCallUpdate::new("t1", ToolCallUpdateFields::new());
        let asked = n.permission_requested(ask, None, &mut Output::default());
        assert_eq!(asked.input["contentInRequest"][0]["newText"], "new");
        let done = ToolCallUpdateFields::new().status(ToolCallStatus::Completed);
        for fields in [done, ToolCallUpdateFields::new().content(edit())] {
            let update = ToolCallUpdate::new("t1", fields);
            run(&mut n, SessionUpdate::ToolCallUpdate(update));
            assert!(n.tools["t1"].said.is_empty());
        }
    }

    #[test]
    fn a_long_input_says_that_it_is_only_a_part() {
        let long = json!({"command": "x".repeat(MAX_TOOL_INPUT_BYTES)});
        assert!(bound_input(long)["! Not shown"].is_string());
        let short = json!({"command": "ls"});
        assert_eq!(bound_input(short.clone()), short);
    }

    #[test]
    fn tool_call_updates_share_one_item_and_track_status() {
        let mut n = Normalizer::default();
        let foreign = fleet_core::SessionId::new();
        n.begin_turn(TurnId::new(), String::new());
        let first = run(
            &mut n,
            SessionUpdate::ToolCall(
                AcpToolCall::new("t1", "Run ls")
                    .kind(AcpToolKind::Execute)
                    .raw_input(json!({"command": "ls"})),
            ),
        );
        let second = run(
            &mut n,
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "t1",
                ToolCallUpdateFields::new()
                    .status(ToolCallStatus::Completed)
                    .raw_output(json!(format!("a.txt\n{foreign}.{}", "f".repeat(64)))),
            )),
        );
        let (EventKind::ItemUpserted { item: a }, EventKind::ItemUpserted { item: b }) =
            (&first[0], &second[0])
        else {
            panic!("expected upserts");
        };
        assert_eq!(a.id, b.id);
        let mut shown = b.clone();
        fleet_core::session_credential::item(&mut shown);
        let ItemBody::ToolCall(call) = &shown.body else {
            panic!("expected tool call");
        };
        assert_eq!(call.status, ToolStatus::Completed);
        assert_eq!(call.kind, ToolKind::Execute);
        assert_eq!(call.title, "Run ls");
        assert_eq!(call.input, json!({"command": "ls"}));
        let expected = format!("a.txt\n{foreign}.[redacted]");
        assert_eq!(call.output.as_deref(), Some(expected.as_str()));
    }

    #[test]
    fn tool_output_preview_is_truncated_on_a_char_boundary() {
        let big = "é".repeat(OUTPUT_PREVIEW_BYTES);
        let out = truncate_preview(big);
        assert!(out.len() <= OUTPUT_PREVIEW_BYTES + TRUNCATION_MARK.len());
        assert!(out.ends_with("[truncated]"));
    }

    #[test]
    fn a_cut_text_holds_no_part_of_a_credential() {
        let id = fleet_core::SessionId::new();
        let value = SessionCredential::new(id, [0xab; 32]).to_env_value();
        let pad = " ".repeat(OUTPUT_PREVIEW_BYTES - 50);
        let mut n = Normalizer::default();
        let call = AcpToolCall::new("t1", "ls").raw_output(json!(format!("{pad}{value}")));
        let events = run(&mut n, SessionUpdate::ToolCall(call));
        let EventKind::ItemUpserted { item } = &events[0] else {
            panic!("expected upsert");
        };
        let ItemBody::ToolCall(call) = &item.body else {
            panic!("expected tool call");
        };
        let whole = call.output == Some(pad + TRUNCATION_MARK);
        assert!(whole);

        // The chunk with the rest does not fit; a later short one would.
        let pad = " ".repeat(MAX_ITEM_TEXT - 50);
        let mut out = Output::default();
        let first = format!("{pad}{}", &value[..50]);
        for text in [first.as_str(), &value[50..], "ab"] {
            n.update(SessionUpdate::AgentMessageChunk(text_chunk(text)), &mut out);
        }
        n.flush_text(&mut out);
        let whole = upserted_text(&out).last() == Some(&pad);
        assert!(whole);
    }

    #[test]
    fn unfinished_tools_fail_when_the_turn_is_interrupted() {
        let mut n = Normalizer::default();
        n.begin_turn(TurnId::new(), String::new());
        run(
            &mut n,
            SessionUpdate::ToolCall(
                AcpToolCall::new("t1", "slow").status(ToolCallStatus::InProgress),
            ),
        );
        let mut out = Output::default();
        n.end_turn(&TurnOutcome::Interrupted, &mut out);
        assert!(kinds(&out).any(|e| matches!(
            e,
            EventKind::ItemUpserted { item: Item { body: ItemBody::ToolCall(c), .. } }
                if c.status == ToolStatus::Failed
        )));
    }

    #[test]
    fn plan_is_replaced_under_one_item_id() {
        let mut n = Normalizer::default();
        let plan = |text: &str| {
            SessionUpdate::Plan(Plan::new(vec![AcpPlanEntry::new(
                text,
                PlanEntryPriority::High,
                PlanEntryStatus::InProgress,
            )]))
        };
        let a = run(&mut n, plan("one"));
        let b = run(&mut n, plan("two"));
        let id = |e: &EventKind| match e {
            EventKind::ItemUpserted { item } => item.id,
            _ => panic!("not an upsert"),
        };
        assert_eq!(id(&a[0]), id(&b[0]));
    }

    #[test]
    fn user_echo_during_a_turn_is_swallowed_but_foreign_user_text_is_not() {
        let mut n = Normalizer::default();
        n.begin_turn(TurnId::new(), "hello there".to_owned());
        let echoed = run(
            &mut n,
            SessionUpdate::UserMessageChunk(text_chunk("hello there")),
        );
        assert_eq!(echoed.len(), 0);
        let mut out = Output::default();
        n.update(
            SessionUpdate::UserMessageChunk(text_chunk("something else")),
            &mut out,
        );
        n.flush_text(&mut out);
        assert_eq!(upserted_text(&out), ["something else"]);

        n.expect_echo("hello there".to_owned());
        let mut out = Output::default();
        n.update(
            SessionUpdate::UserMessageChunk(text_chunk("hello there and welcome")),
            &mut out,
        );
        n.flush_text(&mut out);
        assert_eq!(upserted_text(&out), ["hello there and welcome"]);
    }

    #[test]
    fn usage_update_becomes_a_snapshot_with_usd_cost_only() {
        let mut n = Normalizer::default();
        let usage = |currency: &str| {
            SessionUpdate::UsageUpdate(
                acp::UsageUpdate::new(5, 100).cost(acp::Cost::new(0.5, currency)),
            )
        };
        let usd = run(&mut n, usage("USD"));
        let eur = run(&mut n, usage("EUR"));
        assert!(matches!(
            &usd[0],
            EventKind::Usage { usage: Usage { cost_usd: Some(c), context_tokens: Some(5), scope: UsageScope::Snapshot, .. } }
                if (*c - 0.5).abs() < f64::EPSILON
        ));
        assert!(matches!(
            &eur[0],
            EventKind::Usage {
                usage: Usage { cost_usd: None, .. }
            }
        ));
    }

    #[test]
    fn stop_reasons_map_to_outcomes() {
        assert_eq!(outcome_for(StopReason::EndTurn), TurnOutcome::Completed);
        assert_eq!(outcome_for(StopReason::Cancelled), TurnOutcome::Interrupted);
        assert!(matches!(
            outcome_for(StopReason::MaxTokens),
            TurnOutcome::LimitReached { limit } if limit == "max_tokens"
        ));
        assert!(matches!(
            outcome_for(StopReason::MaxTurnRequests),
            TurnOutcome::LimitReached { limit } if limit == "max_turn_requests"
        ));
        assert!(matches!(
            outcome_for(StopReason::Refusal),
            TurnOutcome::Failed {
                retryable: false,
                ..
            }
        ));
    }

    #[test]
    fn tool_kinds_map() {
        assert_eq!(map_kind(acp::ToolKind::Read), ToolKind::Read);
        assert_eq!(map_kind(acp::ToolKind::Delete), ToolKind::Edit);
        assert_eq!(map_kind(acp::ToolKind::Move), ToolKind::Edit);
        assert_eq!(map_kind(acp::ToolKind::Think), ToolKind::Other);
        assert_eq!(map_kind(acp::ToolKind::SwitchMode), ToolKind::Other);
    }

    #[test]
    fn fleet_tools_are_classified_by_name() {
        let mut n = Normalizer::default();
        let out = run(
            &mut n,
            SessionUpdate::ToolCall(
                AcpToolCall::new("t1", "delegate").name("mcp__fleet__fleet_delegate".to_owned()),
            ),
        );
        assert!(matches!(
            &out[0],
            EventKind::ItemUpserted { item: Item { body: ItemBody::ToolCall(c), .. } } if c.kind == ToolKind::Fleet
        ));
    }

    #[test]
    fn approval_cards_keep_waiting_then_show_any_committed_allow() {
        for first_allowed in [false, true] {
            let mut normalizer = Normalizer::default();
            let mut events = Output::default();
            let turn = TurnId::new();
            normalizer.begin_turn(turn, String::new());
            normalizer.update(
                SessionUpdate::ToolCall(AcpToolCall::new("card-tool", "Run tool")),
                &mut events,
            );
            let first = request_card(&mut normalizer, &mut events);
            let second = request_card(&mut normalizer, &mut events);
            assert_eq!(first.approval.item, second.approval.item);
            normalizer.permission_resolved(&first.approval, first_allowed, &mut events);
            assert_eq!(last_tool_status(&events), ToolStatus::AwaitingApproval);
            normalizer.permission_resolved(&second.approval, !first_allowed, &mut events);
            assert_eq!(last_tool_status(&events), ToolStatus::Running);
            assert_eq!(
                normalizer.tool_item("card-tool", turn),
                first_allowed.then_some(first.approval.item),
            );
        }
    }

    #[test]
    fn approval_cards_preserve_settled_display_after_pending_update() {
        for (allowed, status) in [(true, ToolStatus::Running), (false, ToolStatus::Denied)] {
            let mut normalizer = Normalizer::default();
            let mut events = Output::default();
            normalizer.begin_turn(TurnId::new(), String::new());
            let card = request_card(&mut normalizer, &mut events);
            normalizer.permission_resolved(&card.approval, allowed, &mut events);
            assert_eq!(last_tool_status(&events), status);

            events = Output::default();
            normalizer.update(
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    "card-tool",
                    ToolCallUpdateFields::new().status(ToolCallStatus::Pending),
                )),
                &mut events,
            );
            assert_eq!(
                normalizer.tools["card-tool"].call.status,
                ToolStatus::Pending
            );
            assert_eq!(last_tool_status(&events), status);
        }
    }

    #[test]
    fn approval_cards_preserve_an_agent_terminal_update() {
        let mut normalizer = Normalizer::default();
        let mut events = Output::default();
        normalizer.begin_turn(TurnId::new(), String::new());
        let open = request_card(&mut normalizer, &mut events);
        normalizer.update(
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "card-tool",
                ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
            )),
            &mut events,
        );
        assert_eq!(last_tool_status(&events), ToolStatus::Completed);
        let late = request_card(&mut normalizer, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::Completed);
        normalizer.permission_resolved(&open.approval, false, &mut events);
        normalizer.permission_resolved(&late.approval, true, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::Completed);
    }

    #[test]
    fn approval_cards_cancel_without_affecting_a_reused_id() {
        let mut normalizer = Normalizer::default();
        let mut events = Output::default();
        normalizer.begin_turn(TurnId::new(), String::new());
        let cancelled = request_card(&mut normalizer, &mut events);
        let other = request_card(&mut normalizer, &mut events);
        normalizer.permission_cancelled(&cancelled.approval, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::AwaitingApproval);
        normalizer.permission_resolved(&other.approval, false, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::Denied);

        normalizer.end_turn(&TurnOutcome::Completed, &mut events);
        normalizer.update(
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "card-tool",
                ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
            )),
            &mut events,
        );
        normalizer.begin_turn(TurnId::new(), String::new());
        let current = request_card(&mut normalizer, &mut events);
        assert_ne!(current.approval.item, cancelled.approval.item);
        normalizer.permission_cancelled(&cancelled.approval, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::AwaitingApproval);
        normalizer.permission_resolved(&current.approval, true, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::Running);
    }

    #[test]
    fn approval_cards_can_settle_under_tool_cache_pressure() {
        let mut normalizer = Normalizer::default();
        let mut events = Output::default();
        normalizer.begin_turn(TurnId::new(), String::new());
        let first = request_card(&mut normalizer, &mut events);
        let second = request_card(&mut normalizer, &mut events);
        normalizer.permission_resolved(&first.approval, false, &mut events);
        for index in 0..MAX_TOOLS {
            run(&mut normalizer, finished_tool(index));
        }
        normalizer.permission_resolved(&second.approval, true, &mut events);
        let Some(item) = events.displays.last() else {
            panic!("expected a tool item");
        };
        assert_eq!(item.item.id, second.approval.item);
        assert_eq!(last_tool_status(&events), ToolStatus::Running);
    }

    #[test]
    fn approval_projection_fails_evicted_running_item_on_turn_end() {
        for outcome in [
            TurnOutcome::Interrupted,
            TurnOutcome::Failed {
                message: "synthetic failure".into(),
                retryable: false,
            },
        ] {
            let mut normalizer = Normalizer::default();
            let mut events = Output::default();
            normalizer.begin_turn(TurnId::new(), String::new());
            let first = request_card(&mut normalizer, &mut events);
            let second = request_card(&mut normalizer, &mut events);
            normalizer.permission_resolved(&first.approval, false, &mut events);
            for index in 0..MAX_TOOLS {
                run(&mut normalizer, finished_tool(index));
            }
            assert!(!normalizer.tools.contains_key("card-tool"));
            normalizer.permission_resolved(&second.approval, true, &mut events);
            assert_eq!(last_tool_status(&events), ToolStatus::Running);

            events = Output::default();
            normalizer.end_turn(&outcome, &mut events);
            assert!(events.displays.iter().any(|update| update.item.id == second.approval.item
                && matches!(&update.item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Failed)));
        }
    }

    #[test]
    fn approval_projection_keeps_newest_evicted_snapshots_across_recreation() {
        let mut normalizer = Normalizer::default();
        let mut events = Output::default();
        normalizer.begin_turn(TurnId::new(), String::new());
        for index in 0..MAX_TOOLS - 1 {
            run(
                &mut normalizer,
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    format!("live-{index}"),
                    ToolCallUpdateFields::new().status(ToolCallStatus::InProgress),
                )),
            );
        }
        let _held = request_card(&mut normalizer, &mut events);
        let mut evicted = Vec::new();
        for index in 0..MAX_APPROVAL_HISTORY + 2 {
            events = Output::default();
            let card = request_card(&mut normalizer, &mut events);
            let [
                HarnessEvent::ToolWithApprovalDisplay {
                    order: Some(order), ..
                },
            ] = events.raw.as_slice()
            else {
                panic!("expected a raw upsert with a retained position");
            };
            order.remember(index as u64);
            normalizer.permission_resolved(&card.approval, false, &mut events);
            events = Output::default();
            normalizer.update(finished_tool(MAX_TOOLS), &mut events);
            assert!(!normalizer.tools.contains_key("card-tool"));
            if index >= MAX_APPROVAL_HISTORY {
                let oldest = evicted[index - MAX_APPROVAL_HISTORY];
                assert!(events.displays.iter().any(|update| update.item.id == oldest
                    && update.order.as_ref().and_then(ApprovalItemOrder::get) == Some((index - MAX_APPROVAL_HISTORY) as u64)
                    && matches!(&update.item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Failed)));
            } else {
                assert_eq!(events.displays, []);
            }
            evicted.push(card.approval.item);
        }
        events = Output::default();
        normalizer.end_turn(&TurnOutcome::Interrupted, &mut events);
        let failed: Vec<_> = events
            .displays
            .iter()
            .map(|update| {
                (
                    update.item.id,
                    update.order.as_ref().and_then(ApprovalItemOrder::get),
                )
            })
            .collect();
        assert_eq!(failed.len(), MAX_APPROVAL_HISTORY);
        let expected: Vec<_> = evicted
            .into_iter()
            .enumerate()
            .skip(2)
            .map(|(ordinal, item)| (item, Some(ordinal as u64)))
            .collect();
        assert_eq!(failed, expected);
    }

    #[tokio::test]
    async fn approval_projection_finishes_evicted_running_item_with_full_display_queue() {
        let mut normalizer = Normalizer::default();
        let mut events = Output::default();
        normalizer.begin_turn(TurnId::new(), String::new());
        let first = request_card(&mut normalizer, &mut events);
        let second = request_card(&mut normalizer, &mut events);
        normalizer.permission_resolved(&first.approval, false, &mut events);
        for index in 0..MAX_TOOLS {
            run(&mut normalizer, finished_tool(index));
        }
        normalizer.permission_resolved(&second.approval, true, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::Running);
        let running = events.displays.pop().unwrap();
        let (sink, mut stream) = fleet_harness::sink::channel(1);
        for event in events.raw.drain(..) {
            assert!(sink.try_send(event.clone()));
            assert_eq!(stream.recv().await, Some(event));
        }
        sink.project_tool_approval(running.clone());
        assert_eq!(
            stream.recv().await,
            Some(HarnessEvent::ToolApprovalDisplay(running.clone()))
        );
        for _ in 0..MAX_TOOLS {
            sink.project_tool_approval(Item {
                id: ItemId::new(),
                ..running.item.clone()
            });
        }
        let overflow = ItemId::new();
        sink.project_tool_approval(Item {
            id: overflow,
            ..running.item.clone()
        });
        events = Output::default();
        normalizer.end_turn(&TurnOutcome::Interrupted, &mut events);
        for item in events.displays {
            sink.project_tool_approval(item);
        }
        let queued: Vec<_> = stream.take_tool_approval_displays().collect();
        assert!(!queued.iter().any(|update| update.item.id == overflow));
        assert!(queued.iter().any(|update| {
            update.item.id == running.item.id
                && matches!(&update.item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Failed)
        }));
    }

    #[test]
    fn approval_cards_do_not_keep_evicted_tools_announced() {
        for hold_second_card in [false, true] {
            let mut normalizer = Normalizer::default();
            let mut events = Output::default();
            let turn = TurnId::new();
            normalizer.begin_turn(turn, String::new());
            normalizer.update(
                SessionUpdate::ToolCall(AcpToolCall::new("card-tool", "Write file")),
                &mut events,
            );
            assert!(normalizer.tool_item("card-tool", turn).is_some());
            let first = request_card(&mut normalizer, &mut events);
            let second = request_card(&mut normalizer, &mut events);
            normalizer.permission_resolved(&first.approval, false, &mut events);
            if !hold_second_card {
                normalizer.permission_resolved(&second.approval, false, &mut events);
            }
            for index in 0..MAX_TOOLS {
                run(&mut normalizer, finished_tool(index));
            }
            normalizer.update(
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    "card-tool",
                    ToolCallUpdateFields::new().status(ToolCallStatus::InProgress),
                )),
                &mut events,
            );
            assert_eq!(
                normalizer.tool_item("card-tool", turn),
                None,
                "held card: {hold_second_card}"
            );
        }
    }

    #[test]
    fn approval_cards_remember_outcomes_after_tool_eviction() {
        for terminal in [false, true] {
            let mut normalizer = Normalizer::default();
            let mut events = Output::default();
            normalizer.begin_turn(TurnId::new(), String::new());
            let first = request_card(&mut normalizer, &mut events);
            normalizer.permission_resolved(&first.approval, true, &mut events);
            if terminal {
                normalizer.update(
                    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                        "card-tool",
                        ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
                    )),
                    &mut events,
                );
            } else {
                let denied = request_card(&mut normalizer, &mut events);
                normalizer.permission_resolved(&denied.approval, false, &mut events);
            }
            for index in 0..MAX_TOOLS {
                run(&mut normalizer, finished_tool(index));
            }
            assert!(!normalizer.tools.contains_key("card-tool"));
            let later = request_card(&mut normalizer, &mut events);
            assert_ne!(later.approval.item, first.approval.item);
            normalizer.permission_resolved(&later.approval, false, &mut events);
            assert_eq!(
                last_tool_status(&events),
                if terminal {
                    ToolStatus::Completed
                } else {
                    ToolStatus::Running
                }
            );
        }
    }

    #[test]
    fn approval_cards_do_not_project_untracked_outcomes_after_history_saturates() {
        let mut normalizer = Normalizer::default();
        let mut events = Output::default();
        normalizer.begin_turn(TurnId::new(), String::new());
        for index in 0..MAX_APPROVAL_HISTORY {
            run(&mut normalizer, finished_tool(index));
        }
        normalizer.update(
            SessionUpdate::ToolCall(
                AcpToolCall::new("card-tool", "Write file").status(ToolCallStatus::Completed),
            ),
            &mut events,
        );
        let Some(EventKind::ItemUpserted { item: original }) = kinds(&events).next_back() else {
            panic!("expected the completed item");
        };
        assert_eq!(last_tool_status(&events), ToolStatus::Completed);
        let original = original.id;
        for index in MAX_APPROVAL_HISTORY..(MAX_APPROVAL_HISTORY + MAX_TOOLS) {
            run(&mut normalizer, finished_tool(index));
        }
        assert!(!normalizer.tools.contains_key("card-tool"));
        assert_eq!(
            normalizer.approval_history.views.len(),
            MAX_APPROVAL_HISTORY
        );
        events = Output::default();
        let later = request_card(&mut normalizer, &mut events);
        assert_ne!(original, later.approval.item);
        assert_eq!(last_tool_status(&events), ToolStatus::AwaitingApproval);
        events = Output::default();
        normalizer.permission_resolved(&later.approval, true, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::Running);
        assert_eq!(
            normalizer.approval_history.views.len(),
            MAX_APPROVAL_HISTORY
        );
    }

    #[test]
    fn approval_cards_route_on_the_first_raw_reply() {
        for first_allowed in [false, true] {
            let mut normalizer = Normalizer::default();
            let mut events = Output::default();
            normalizer.begin_turn(TurnId::new(), String::new());
            let request = || {
                ToolCallUpdate::new(
                    "card-tool",
                    ToolCallUpdateFields::new()
                        .name(fleet_core::event::NATIVE_WAIT_TOOL.to_owned()),
                )
            };
            let first = normalizer.permission_requested(request(), None, &mut events);
            let second = normalizer.permission_requested(request(), None, &mut events);
            events = Output::default();
            normalizer.permission_resolved(&first.approval, first_allowed, &mut events);
            assert!(
                matches!(events.raw.as_slice(), [HarnessEvent::ToolWithApprovalDisplay { item, .. }] if matches!(&item.body, ItemBody::ToolCall(call) if call.status.is_terminal() != first_allowed))
            );
            assert_eq!(last_tool_status(&events), ToolStatus::AwaitingApproval);
            events = Output::default();
            normalizer.permission_resolved(&second.approval, !first_allowed, &mut events);
            assert_eq!(events.raw, [] as [HarnessEvent; 0]);
            assert_eq!(events.displays.len(), 1);
            assert_eq!(last_tool_status(&events), ToolStatus::Running);
        }
    }

    #[test]
    fn approval_cards_cannot_replace_completion_after_cache_pressure() {
        let mut normalizer = Normalizer::default();
        let mut events = Output::default();
        normalizer.begin_turn(TurnId::new(), String::new());
        let first = request_card(&mut normalizer, &mut events);
        let second = request_card(&mut normalizer, &mut events);
        normalizer.permission_resolved(&first.approval, false, &mut events);
        for index in 0..MAX_TOOLS {
            run(&mut normalizer, finished_tool(index));
        }
        events = Output::default();
        normalizer.update(
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "card-tool",
                ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
            )),
            &mut events,
        );
        normalizer.permission_resolved(&second.approval, true, &mut events);
        assert_eq!(last_tool_status(&events), ToolStatus::Completed);
        let Some(EventKind::ItemUpserted { item }) = kinds(&events).next_back() else {
            panic!("expected the completed tool item");
        };
        assert_ne!(item.id, first.approval.item);
        assert!(events.displays.iter().any(|update| update.item.id == first.approval.item
            && matches!(&update.item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Completed)));
    }

    fn request_card(normalizer: &mut Normalizer, events: &mut Output) -> ToolRef {
        normalizer.permission_requested(
            ToolCallUpdate::new("card-tool", ToolCallUpdateFields::new()),
            None,
            events,
        )
    }

    fn last_tool_status(events: &Output) -> ToolStatus {
        if let Some(item) = events.displays.last()
            && let ItemBody::ToolCall(call) = &item.item.body
        {
            return call.status;
        }
        events
            .raw
            .iter()
            .rev()
            .find_map(|event| match event {
                HarnessEvent::ToolWithApprovalDisplay { display, .. } => Some(*display),
                HarnessEvent::Event(EventKind::ItemUpserted { item }) => match &item.body {
                    ItemBody::ToolCall(call) => Some(call.status),
                    _ => None,
                },
                _ => None,
            })
            .expect("tool item")
    }

    fn finished_tool(id: usize) -> SessionUpdate {
        SessionUpdate::ToolCall(
            AcpToolCall::new(format!("t{id}"), "x").status(ToolCallStatus::Completed),
        )
    }

    #[test]
    fn finished_tools_are_evicted_oldest_first_without_scanning() {
        let mut n = Normalizer::default();
        let mut out = Output::default();
        for id in 0..MAX_TOOLS + 500 {
            out.raw.clear();
            n.update(finished_tool(id), &mut out);
            assert!(n.tools.len() <= MAX_TOOLS, "bounded at {id}");
        }
        assert_eq!(n.tools.len(), MAX_TOOLS);
        assert!(!n.tools.contains_key("t0"), "oldest finished call evicted");
        assert!(n.tools.contains_key(&format!("t{}", MAX_TOOLS + 499)));
        assert_eq!(n.settled.len(), MAX_TOOLS, "queue mirrors the finished set");
    }

    #[test]
    fn live_tools_are_never_evicted_and_do_not_trigger_scans() {
        let mut n = Normalizer::default();
        let mut out = Output::default();
        // Every call stays pending: nothing can be evicted, the soft cap
        // yields instead of dropping live state.
        for id in 0..MAX_TOOLS + 10 {
            out.raw.clear();
            n.update(
                SessionUpdate::ToolCall(AcpToolCall::new(format!("t{id}"), "x")),
                &mut out,
            );
        }
        assert_eq!(n.tools.len(), MAX_TOOLS + 10);
        assert!(n.settled.is_empty());
        // A finished one is the first to go once something finishes.
        out.raw.clear();
        n.update(finished_tool(0), &mut out);
        out.raw.clear();
        n.update(finished_tool(usize::MAX), &mut out);
        assert!(!n.tools.contains_key("t0"));
        assert!(n.tools.contains_key("t1"));
    }
}

#[cfg(test)]
mod token_usage_contract {
    use super::*;

    #[test]
    fn prompt_report_keeps_unreported_counters_unknown() {
        // Wire shape emitted by the recorded mock-agent `usage` scenario.
        let response: acp::PromptResponse =
            serde_json::from_str(include_str!("../tests/fixtures/prompt_usage.json")).unwrap();
        let usage = usage_of(response.usage.as_ref().unwrap(), Some(1234));
        let tokens = usage.tokens.unwrap();
        assert_eq!(tokens.input_tokens, Some(10));
        assert_eq!(
            (
                tokens.output_tokens,
                tokens.cache_read_tokens,
                tokens.cache_write_tokens,
                tokens.reasoning_tokens
            ),
            (Some(20), None, None, None)
        );
        let measured: acp::Usage = serde_json::from_str(r#"{"totalTokens":35,"inputTokens":10,"outputTokens":20,"thoughtTokens":5,"cachedReadTokens":0,"cachedWriteTokens":0}"#).unwrap();
        let tokens = usage_of(&measured, None).tokens.unwrap();
        assert_eq!(
            (
                tokens.output_tokens,
                tokens.reasoning_tokens,
                tokens.cache_read_tokens
            ),
            (Some(20), Some(5), Some(0))
        );
        assert_eq!(tokens.input_includes_cache, None);
        assert_eq!(tokens.output_includes_reasoning, None);
    }
}
