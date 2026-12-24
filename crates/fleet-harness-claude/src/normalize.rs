//! Claude stream-json messages to [`EventKind`]s.
//!
//! [`classify`] is the exhaustive table of known top-level message types and
//! `system` subtypes (an addition upstream lands in `Unknown` and becomes a
//! single debug notice, never a failure). [`Normalizer`] turns content frames
//! (`stream_event`, `assistant`, `user`) into item events and keeps the small
//! amount of state that needs: content-block index to [`ItemId`] for the
//! current API message, and open tool calls by `tool_use_id`.
//!
//! Memory is bounded: the block table is cleared at every `message_start`,
//! tool entries disappear when their result arrives, and the table of
//! still-open calls (background tools can outlive a turn) is capped.
//!
//! Native subagent ("sidechain") traffic carries the spawning `Task` tool
//! call's `tool_use_id` as `parent_tool_use_id`. Its complete `assistant` and
//! `user` frames become items whose [`Item::parent`] is that tool call's item;
//! partial streams are not surfaced, and the volume per parent is capped.

use std::collections::{HashMap, VecDeque};

use compact_str::CompactString;
use fleet_core::ItemId;
use fleet_core::TurnId;
use fleet_core::event::{
    ContentBlock, Delta, EventKind, Item, ItemBody, Notice, PlanEntry, PlanStatus, Role, Severity,
    ToolCall, ToolKind, ToolStatus, TurnOutcome, Usage, UsageScope,
};
use fleet_core::session_credential::cut_end;
use serde_json::Value;

use crate::wire::{
    AssistantBlock, AssistantBody, Frame, ResultMsg, StreamEventBody, UserBlock, UserBody,
};

/// Most still-open tool calls remembered across turns.
const MAX_OPEN_TOOLS: usize = 1024;
/// Most items surfaced for the sidechain of one subagent tool call.
const MAX_SIDECHAIN_ITEMS: u32 = 256;
/// Most subagent tool calls with a live item budget at once.
const MAX_SIDECHAIN_PARENTS: usize = 64;
/// Most content blocks tracked per API message.
const MAX_BLOCKS: usize = 256;
/// Streamed reasoning kept per block to survive an empty final block.
const MAX_REASONING_BYTES: usize = 64 * 1024;
/// Longest tool-call title in characters.
const MAX_TITLE_CHARS: usize = 200;
/// Name of Claude's todo tool, mapped to a plan item.
const TODO_TOOL: &str = "TodoWrite";

/// How a stdout frame is handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Class {
    /// `stream_event`, `assistant`, `user`: content for [`Normalizer`].
    Content,
    /// `result`: the end of a turn.
    Result,
    /// `system` with its subtype class.
    System(SystemKind),
    /// `control_request` from the CLI.
    ControlRequest,
    /// `control_response` to one of our requests.
    ControlResponse,
    /// `control_cancel_request` from the CLI.
    ControlCancel,
    /// `rate_limit_event`.
    RateLimit,
    /// `auth_status`.
    AuthStatus,
    /// `command_lifecycle`: the fate of a user message sent with a uuid.
    Lifecycle,
    /// The CLI cleared its conversation and cumulative accounting.
    ConversationReset,
    /// Known and deliberately not surfaced.
    Ignored,
    /// Not in the table: one debug notice per distinct value.
    Unknown,
}

/// Classes of `system` subtypes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SystemKind {
    Init,
    SessionState,
    /// `status`: carries the permission mode.
    Status,
    /// `background_tasks_changed`: the live background task set.
    BackgroundTasks,
    /// `commands_changed`: the full list of skills and commands.
    CommandsChanged,
    ApiRetry,
    CompactBoundary,
    /// Human-readable informational text.
    Info,
    Ignored,
    Unknown,
}

/// Top-level types the adapter knowingly drops.
const IGNORED_TYPES: &[&str] = &[
    "keep_alive",
    "tool_progress",
    "tool_use_summary",
    "prompt_suggestion",
    "active_goal",
    "transcript_mirror",
];

/// `system` subtypes the adapter knowingly drops.
const IGNORED_SYSTEM: &[&str] = &[
    "thinking_tokens",
    // Edge events of background tasks; `background_tasks_changed` is the
    // authoritative level signal.
    "task_started",
    "task_progress",
    "task_notification",
    "task_updated",
    "hook_started",
    "hook_progress",
    "hook_response",
    "local_command_output",
    "permission_denied",
    "files_persisted",
    "memory_recall",
    "plugin_install",
    "elicitation_complete",
    "control_request_progress",
    "worker_shutting_down",
    "mirror_error",
];

/// Classifies a frame by its `type` / `subtype`.
pub(crate) fn classify(frame: &Frame<'_>) -> Class {
    match frame.ty.as_ref() {
        "stream_event" | "assistant" | "user" => Class::Content,
        "result" => Class::Result,
        "control_request" => Class::ControlRequest,
        "control_response" => Class::ControlResponse,
        "control_cancel_request" => Class::ControlCancel,
        "rate_limit_event" => Class::RateLimit,
        // Observed live but absent from the SDK's typed union.
        "command_lifecycle" => Class::Lifecycle,
        "auth_status" => Class::AuthStatus,
        "conversation_reset" => Class::ConversationReset,
        "system" => Class::System(match frame.subtype.as_deref() {
            Some("init") => SystemKind::Init,
            Some("session_state_changed") => SystemKind::SessionState,
            Some("status") => SystemKind::Status,
            Some("background_tasks_changed") => SystemKind::BackgroundTasks,
            Some("commands_changed") => SystemKind::CommandsChanged,
            Some("api_retry") => SystemKind::ApiRetry,
            Some("compact_boundary") => SystemKind::CompactBoundary,
            Some("informational" | "notification") => SystemKind::Info,
            Some(s) if IGNORED_SYSTEM.contains(&s) || s.starts_with("model_refusal") => {
                SystemKind::Ignored
            }
            _ => SystemKind::Unknown,
        }),
        t if IGNORED_TYPES.contains(&t) => Class::Ignored,
        _ => Class::Unknown,
    }
}

/// Coarse classification of a Claude tool by name.
pub(crate) fn classify_tool(name: &str) -> ToolKind {
    match name {
        "Bash" | "BashOutput" | "KillShell" | "KillBash" => ToolKind::Execute,
        "Read" | "LS" | "NotebookRead" => ToolKind::Read,
        "Glob" | "Grep" | "WebSearch" => ToolKind::Search,
        "Edit" | "Write" | "MultiEdit" | "NotebookEdit" => ToolKind::Edit,
        "WebFetch" => ToolKind::Fetch,
        n if n.starts_with("mcp__fleet__") => ToolKind::Fleet,
        _ => ToolKind::Other,
    }
}

/// Short human-readable title for a tool call.
pub(crate) fn title_for(name: &str, input: &Value) -> String {
    let field = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| input.get(*k).and_then(Value::as_str))
            .filter(|s| !s.is_empty())
    };
    if name == "Skill" {
        // The skill's name from the listing, then its arguments on the same line.
        return match (field(&["skill"]), field(&["args"])) {
            (Some(skill), Some(args)) => one_line(&format!("{skill} {args}"), MAX_TITLE_CHARS),
            (Some(skill), None) => one_line(skill, MAX_TITLE_CHARS),
            (None, _) => name.to_owned(),
        };
    }
    let raw = match name {
        "Bash" => field(&["command"]),
        "Read" | "Edit" | "Write" | "MultiEdit" => field(&["file_path"]),
        "NotebookEdit" | "NotebookRead" => field(&["notebook_path"]),
        "Glob" | "Grep" => field(&["pattern"]),
        "LS" => field(&["path"]),
        "WebFetch" => field(&["url"]),
        "WebSearch" => field(&["query"]),
        "Task" | "Agent" => field(&["description"]),
        _ => None,
    };
    raw.map_or_else(|| name.to_owned(), |s| one_line(s, MAX_TITLE_CHARS))
}

/// First line of `s`, at most `max` characters, with an ellipsis when cut.
pub(crate) fn one_line(s: &str, max: usize) -> String {
    let first = s.lines().next().unwrap_or("");
    let cut = first.char_indices().nth(max).map(|(at, _)| at);
    let mut out = first[..cut.map_or(first.len(), |at| cut_end(first, at))].to_owned();
    if cut.is_some() || s.lines().nth(1).is_some() {
        out.push('\u{2026}');
    }
    out
}

#[derive(Debug)]
enum SlotKind {
    Text,
    Thinking,
    Tool,
}

#[derive(Debug)]
struct Slot {
    kind: SlotKind,
    item: ItemId,
    tool_use_id: Option<CompactString>,
    finalized: bool,
    /// Streamed reasoning text (bounded).
    streamed: String,
}

#[derive(Debug)]
struct ToolEntry {
    item: ItemId,
    /// Tool-call item this call is nested under (subagent sidechain).
    parent: Option<ItemId>,
    /// `None` for tools mapped elsewhere (`TodoWrite` becomes a plan item).
    call: Option<ToolCall>,
}

/// Stateful converter of content frames.
#[derive(Debug, Default)]
pub(crate) struct Normalizer {
    api_message: Option<CompactString>,
    slots: Vec<Option<Slot>>,
    tools: HashMap<CompactString, ToolEntry>,
    tool_order: VecDeque<CompactString>,
    plan_item: Option<ItemId>,
    /// Items surfaced so far per subagent tool call (`tool_use_id`).
    sidechain: HashMap<CompactString, u32>,
}

impl Normalizer {
    /// The item of a known open tool call.
    pub(crate) fn item_for_tool(&self, tool_use_id: &str) -> Option<ItemId> {
        self.tools.get(tool_use_id).map(|t| t.item)
    }

    /// Per-turn cleanup: the block table goes, open tool calls stay.
    pub(crate) fn end_turn(&mut self) {
        self.api_message = None;
        self.slots.clear();
    }

    /// Number of open tool calls (for tests and diagnostics).
    #[cfg(test)]
    pub(crate) fn open_tools(&self) -> usize {
        self.tools.len()
    }

    /// Converts one `stream_event` / `assistant` / `user` frame. `is_denied`
    /// tells whether a tool call was refused by a permission decision.
    pub(crate) fn on_frame(
        &mut self,
        frame: &Frame<'_>,
        turn: Option<TurnId>,
        is_denied: &mut dyn FnMut(&str) -> bool,
        out: &mut Vec<EventKind>,
    ) -> Result<(), serde_json::Error> {
        match frame.ty.as_ref() {
            "stream_event" => {
                if let Some(raw) = frame.event {
                    let ev: StreamEventBody<'_> = serde_json::from_str(raw.get())?;
                    self.on_stream_event(&ev, turn, out);
                }
            }
            "assistant" => {
                if let Some(raw) = frame.message {
                    let body: AssistantBody<'_> = serde_json::from_str(raw.get())?;
                    self.on_assistant(body, turn, out);
                }
            }
            "user" => {
                if let Some(raw) = frame.message {
                    let body: UserBody<'_> = serde_json::from_str(raw.get())?;
                    if let Some(content) = body.content
                        && content.get().trim_start().starts_with('[')
                    {
                        let blocks: Vec<UserBlock> = serde_json::from_str(content.get())?;
                        for block in blocks {
                            self.on_user_block(block, turn, None, is_denied, out);
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Converts one complete `assistant` / `user` frame of a native
    /// subagent. Frames whose parent tool call is unknown (evicted, or from
    /// before this process) and frames past the per-parent budget are dropped.
    pub(crate) fn on_sidechain(
        &mut self,
        frame: &Frame<'_>,
        parent_tool_use_id: &str,
        turn: Option<TurnId>,
        is_denied: &mut dyn FnMut(&str) -> bool,
        out: &mut Vec<EventKind>,
    ) -> Result<(), serde_json::Error> {
        let Some(parent) = self.tools.get(parent_tool_use_id).map(|t| t.item) else {
            tracing::debug!("dropping subagent frame of an unknown tool call");
            return Ok(());
        };
        let Some(raw) = frame.message else {
            return Ok(());
        };
        match frame.ty.as_ref() {
            "assistant" => {
                let body: AssistantBody<'_> = serde_json::from_str(raw.get())?;
                for block in body.content {
                    match block.ty.as_str() {
                        "text" => {
                            let text = block.text.unwrap_or_default();
                            if !text.is_empty() && self.admit_sidechain(parent_tool_use_id, out) {
                                out.push(upsert_in(
                                    Some(parent),
                                    ItemId::new(),
                                    turn,
                                    None,
                                    assistant_text(text),
                                ));
                            }
                        }
                        "tool_use" if self.admit_sidechain(parent_tool_use_id, out) => {
                            self.on_tool_use(block, false, turn, Some(parent), out);
                        }
                        // A subagent's reasoning is noise in the parent's
                        // transcript; tool calls past the budget are not
                        // surfaced.
                        _ => {}
                    }
                }
            }
            "user" => {
                if let Some(content) = serde_json::from_str::<UserBody<'_>>(raw.get())?.content
                    && content.get().trim_start().starts_with('[')
                {
                    let blocks: Vec<UserBlock> = serde_json::from_str(content.get())?;
                    for block in blocks {
                        self.on_user_block(block, turn, Some(parent), is_denied, out);
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Counts one more item against `parent`'s budget; false once spent. The
    /// first refusal is announced with a single notice.
    fn admit_sidechain(&mut self, parent: &str, out: &mut Vec<EventKind>) -> bool {
        if !self.sidechain.contains_key(parent) {
            if self.sidechain.len() >= MAX_SIDECHAIN_PARENTS {
                return false;
            }
            self.sidechain.insert(CompactString::from(parent), 0);
        }
        let Some(count) = self.sidechain.get_mut(parent) else {
            return false;
        };
        if *count >= MAX_SIDECHAIN_ITEMS {
            if *count == MAX_SIDECHAIN_ITEMS {
                *count += 1;
                out.push(notice(
                    Severity::Info,
                    "subagent_output_truncated",
                    format!("a subagent produced more than {MAX_SIDECHAIN_ITEMS} items; the rest is not shown"),
                ));
            }
            return false;
        }
        *count += 1;
        true
    }

    fn on_stream_event(
        &mut self,
        ev: &StreamEventBody<'_>,
        turn: Option<TurnId>,
        out: &mut Vec<EventKind>,
    ) {
        match ev.ty.as_ref() {
            "message_start" => {
                self.slots.clear();
                self.api_message = ev.message.as_ref().and_then(|m| m.id.clone());
            }
            "content_block_start" => {
                let (Some(index), Some(block)) = (ev.index, ev.content_block.as_ref()) else {
                    return;
                };
                if index >= MAX_BLOCKS {
                    return;
                }
                let slot = match block.ty.as_str() {
                    "text" => {
                        let item = ItemId::new();
                        out.push(upsert(item, turn, None, assistant_text(String::new())));
                        Slot::new(SlotKind::Text, item, None)
                    }
                    "thinking" => {
                        let item = ItemId::new();
                        out.push(upsert(
                            item,
                            turn,
                            None,
                            ItemBody::Reasoning {
                                text: String::new(),
                            },
                        ));
                        Slot::new(SlotKind::Thinking, item, None)
                    }
                    "tool_use" => {
                        let (Some(id), Some(name)) = (block.id.clone(), block.name.as_ref()) else {
                            return;
                        };
                        let item = self.announce_tool(&id, name, turn, out);
                        Slot::new(SlotKind::Tool, item, Some(id))
                    }
                    _ => return,
                };
                if self.slots.len() <= index {
                    self.slots.resize_with(index + 1, || None);
                }
                self.slots[index] = Some(slot);
            }
            "content_block_delta" => {
                let (Some(index), Some(delta)) = (ev.index, ev.delta.as_ref()) else {
                    return;
                };
                let Some(Some(slot)) = self.slots.get_mut(index) else {
                    return;
                };
                let text = match (delta.ty.as_str(), &slot.kind) {
                    ("text_delta", SlotKind::Text) => delta.text.as_deref(),
                    ("thinking_delta", SlotKind::Thinking) => {
                        let t = delta.thinking.as_deref();
                        if let Some(t) = t
                            && slot.streamed.len() < MAX_REASONING_BYTES
                        {
                            slot.streamed.push_str(t);
                        }
                        t
                    }
                    _ => None,
                };
                if let Some(text) = text.filter(|t| !t.is_empty()) {
                    out.push(EventKind::ItemDelta {
                        item: slot.item,
                        delta: Delta::Text {
                            text: text.to_owned(),
                        },
                    });
                }
            }
            "error" => out.push(notice(
                Severity::Warning,
                "stream_error",
                format!(
                    "stream error: {}",
                    ev.error
                        .as_ref()
                        .map_or_else(String::new, ToString::to_string)
                ),
            )),
            // content_block_stop, message_delta, message_stop, ping, and
            // event types added later: nothing to surface.
            _ => {}
        }
    }

    fn on_assistant(
        &mut self,
        body: AssistantBody<'_>,
        turn: Option<TurnId>,
        out: &mut Vec<EventKind>,
    ) {
        let same_message = match (&self.api_message, body.id.as_deref()) {
            (Some(open), Some(id)) => open.as_str() == id,
            _ => false,
        };
        for block in body.content {
            match block.ty.as_str() {
                "text" => {
                    let text = block.text.unwrap_or_default();
                    let slot = self.claim(same_message, &SlotKind::Text, None);
                    if text.is_empty() && slot.is_none() {
                        continue;
                    }
                    let item = slot.map_or_else(ItemId::new, |s| s.0);
                    out.push(upsert(item, turn, None, assistant_text(text)));
                }
                "thinking" => {
                    let text = block.thinking.unwrap_or_default();
                    let slot = self.claim(same_message, &SlotKind::Thinking, None);
                    // The final block often carries an empty string (display
                    // "updates"); keep what was streamed.
                    let (item, text) = match slot {
                        Some((item, mut streamed)) if text.is_empty() => {
                            // At the limit, later deltas were dropped.
                            let max = streamed.len().max(MAX_REASONING_BYTES);
                            streamed.truncate(cut_end(&streamed, max));
                            (item, streamed)
                        }
                        Some((item, _)) => (item, text),
                        None if text.is_empty() => continue,
                        None => (ItemId::new(), text),
                    };
                    out.push(upsert(item, turn, None, ItemBody::Reasoning { text }));
                }
                "tool_use" => self.on_tool_use(block, same_message, turn, None, out),
                _ => {}
            }
        }
    }

    fn on_tool_use(
        &mut self,
        block: AssistantBlock,
        same_message: bool,
        turn: Option<TurnId>,
        parent: Option<ItemId>,
        out: &mut Vec<EventKind>,
    ) {
        let (Some(id), Some(name)) = (block.id, block.name) else {
            return;
        };
        let input = block.input.unwrap_or(Value::Null);
        let _ = self.claim(same_message, &SlotKind::Tool, Some(&id));

        if name.as_str() == TODO_TOOL {
            self.register_tool(
                &id,
                ToolEntry {
                    item: ItemId::new(),
                    parent,
                    call: None,
                },
            );
            if parent.is_some() {
                // A subagent's todo list is not the session's plan.
                return;
            }
            let entries = plan_entries(&input);
            let item = *self.plan_item.get_or_insert_with(ItemId::new);
            out.push(upsert(
                item,
                turn,
                None,
                ItemBody::Plan {
                    entries,
                    markdown: None,
                    explanation: None,
                },
            ));
            return;
        }

        let call = ToolCall {
            kind: classify_tool(&name),
            title: title_for(&name, &input),
            name,
            input,
            status: ToolStatus::Running,
            output: None,
            output_blob: None,
        };
        let item = if let Some(entry) = self.tools.get_mut(&id) {
            entry.call = Some(call.clone());
            entry.item
        } else {
            let item = ItemId::new();
            self.register_tool(
                &id,
                ToolEntry {
                    item,
                    parent,
                    call: Some(call.clone()),
                },
            );
            item
        };
        out.push(upsert_in(
            parent,
            item,
            turn,
            Some(id),
            ItemBody::ToolCall(call),
        ));
    }

    fn on_user_block(
        &mut self,
        block: UserBlock,
        turn: Option<TurnId>,
        sidechain_parent: Option<ItemId>,
        is_denied: &mut dyn FnMut(&str) -> bool,
        out: &mut Vec<EventKind>,
    ) {
        if block.ty.as_str() != "tool_result" {
            return;
        }
        let Some(id) = block.tool_use_id else {
            return;
        };
        let denied = is_denied(&id);
        let output = block
            .content
            .map(crate::wire::Preview::into_text)
            .filter(|s| !s.is_empty());
        let status = match (block.is_error, denied) {
            (false, _) => ToolStatus::Completed,
            (true, true) => ToolStatus::Denied,
            (true, false) => ToolStatus::Failed,
        };
        // A finished call closes its own subagent budget.
        self.sidechain.remove(id.as_str());
        match self.tools.remove(&id) {
            Some(ToolEntry { call: None, .. }) => {}
            Some(ToolEntry {
                item,
                parent,
                call: Some(mut call),
            }) => {
                call.status = status;
                call.output = output;
                out.push(upsert_in(
                    parent,
                    item,
                    turn,
                    Some(id),
                    ItemBody::ToolCall(call),
                ));
            }
            // A subagent's result for a call we never surfaced (budget spent,
            // or evicted): there is nothing to attach it to.
            None if sidechain_parent.is_some() => {}
            None => {
                // Result for a call we never saw (evicted, or started before
                // this process): keep the output rather than drop it.
                let call = ToolCall {
                    name: "tool".into(),
                    kind: ToolKind::Other,
                    title: "tool result".to_owned(),
                    input: Value::Null,
                    status,
                    output,
                    output_blob: None,
                };
                out.push(upsert(
                    ItemId::new(),
                    turn,
                    Some(id),
                    ItemBody::ToolCall(call),
                ));
            }
        }
    }

    /// Registers a tool call announced by `content_block_start` and emits its
    /// `Pending` item.
    fn announce_tool(
        &mut self,
        id: &CompactString,
        name: &CompactString,
        turn: Option<TurnId>,
        out: &mut Vec<EventKind>,
    ) -> ItemId {
        if name.as_str() == TODO_TOOL {
            let item = ItemId::new();
            self.register_tool(
                id,
                ToolEntry {
                    item,
                    parent: None,
                    call: None,
                },
            );
            return item;
        }
        let item = ItemId::new();
        let call = ToolCall {
            name: name.clone(),
            kind: classify_tool(name),
            title: name.to_string(),
            input: Value::Null,
            status: ToolStatus::Pending,
            output: None,
            output_blob: None,
        };
        self.register_tool(
            id,
            ToolEntry {
                item,
                parent: None,
                call: Some(call.clone()),
            },
        );
        out.push(upsert(
            item,
            turn,
            Some(id.clone()),
            ItemBody::ToolCall(call),
        ));
        item
    }

    fn register_tool(&mut self, id: &CompactString, entry: ToolEntry) {
        if self.tools.insert(id.clone(), entry).is_none() {
            self.tool_order.push_back(id.clone());
        }
        // The cap counts calls that are still open. Ids closed by their
        // result stay in the queue until they reach the front (or the queue
        // is compacted), and must not count against the cap.
        while self.tools.len() > MAX_OPEN_TOOLS {
            let Some(old) = self.tool_order.pop_front() else {
                break;
            };
            self.tools.remove(&old);
        }
        if self.tool_order.len() > 2 * MAX_OPEN_TOOLS {
            let tools = &self.tools;
            self.tool_order.retain(|queued| tools.contains_key(queued));
        }
    }

    /// Takes the streamed slot a complete block belongs to: the first
    /// unfinalized slot of the same kind (tool calls: the one with that id).
    /// Returns its item and any streamed reasoning.
    fn claim(
        &mut self,
        same_message: bool,
        kind: &SlotKind,
        tool_use_id: Option<&CompactString>,
    ) -> Option<(ItemId, String)> {
        if !same_message {
            return None;
        }
        let slot = self.slots.iter_mut().flatten().find(|s| {
            !s.finalized
                && std::mem::discriminant(&s.kind) == std::mem::discriminant(kind)
                && (tool_use_id.is_none() || s.tool_use_id.as_ref() == tool_use_id)
        })?;
        slot.finalized = true;
        Some((slot.item, std::mem::take(&mut slot.streamed)))
    }
}

impl Slot {
    fn new(kind: SlotKind, item: ItemId, tool_use_id: Option<CompactString>) -> Self {
        Self {
            kind,
            item,
            tool_use_id,
            finalized: false,
            streamed: String::new(),
        }
    }
}

fn assistant_text(text: String) -> ItemBody {
    ItemBody::Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text { text }],
    }
}

pub(crate) fn proposed_plan(turn: TurnId, markdown: String) -> EventKind {
    upsert(
        ItemId::new(),
        Some(turn),
        None,
        ItemBody::Plan {
            entries: Vec::new(),
            markdown: Some(markdown),
            explanation: None,
        },
    )
}

fn upsert(
    id: ItemId,
    turn: Option<TurnId>,
    native_id: Option<CompactString>,
    body: ItemBody,
) -> EventKind {
    upsert_in(None, id, turn, native_id, body)
}

/// An item upsert nested under `parent` (a subagent's tool call).
fn upsert_in(
    parent: Option<ItemId>,
    id: ItemId,
    turn: Option<TurnId>,
    native_id: Option<CompactString>,
    body: ItemBody,
) -> EventKind {
    EventKind::ItemUpserted {
        item: Item {
            id,
            turn,
            body,
            native_id,
            parent,
            order: None,
            created_at: None,
            source: None,
        },
    }
}

/// A notice event.
pub(crate) fn notice(severity: Severity, code: &str, message: impl Into<String>) -> EventKind {
    EventKind::Notice {
        notice: Notice {
            severity,
            code: code.into(),
            message: message.into(),
            limit: None,
            compaction: None,
        },
    }
}

fn plan_entries(input: &Value) -> Vec<PlanEntry> {
    input
        .get("todos")
        .and_then(Value::as_array)
        .map(|todos| {
            todos
                .iter()
                .filter_map(|t| {
                    let text = t
                        .get("content")
                        .or_else(|| t.get("activeForm"))
                        .and_then(Value::as_str)?;
                    let status = match t.get("status").and_then(Value::as_str) {
                        Some("in_progress") => PlanStatus::InProgress,
                        Some("completed") => PlanStatus::Completed,
                        _ => PlanStatus::Pending,
                    };
                    Some(PlanEntry {
                        text: text.to_owned(),
                        status,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Maps a `result` frame to the turn outcome.
///
/// `interrupted` is true when the adapter sent an interrupt for this turn.
pub(crate) fn outcome_of(r: &ResultMsg, interrupted: bool) -> TurnOutcome {
    let reason = r.terminal_reason.as_deref();
    if !r.is_error && (r.subtype.as_str() == "success" || r.subtype.is_empty()) {
        return TurnOutcome::Completed;
    }
    if r.is_error && (interrupted || matches!(reason, Some("aborted_streaming" | "aborted_tools")))
    {
        return TurnOutcome::Interrupted;
    }
    if r.subtype.as_str() == "error_max_turns" || reason == Some("max_turns") {
        return TurnOutcome::LimitReached {
            limit: "max_turns".into(),
        };
    }
    if r.subtype.as_str() == "error_max_budget_usd" || reason == Some("budget_exhausted") {
        return TurnOutcome::LimitReached {
            limit: "max_budget_usd".into(),
        };
    }
    if !r.is_error {
        return TurnOutcome::Completed;
    }
    let message = if !r.errors.is_empty() {
        r.errors.join("; ")
    } else if let Some(text) = r.result.as_deref().filter(|t| !t.is_empty()) {
        text.to_owned()
    } else {
        format!("claude reported {}", r.subtype)
    };
    let status = r.api_error_status.as_ref().and_then(Value::as_u64);
    let retryable = match status {
        Some(code) => matches!(code, 408 | 409 | 429) || code >= 500,
        None => matches!(reason, Some("api_error" | "model_error")),
    };
    TurnOutcome::Failed { message, retryable }
}

/// Per-turn usage of a `result`. `cost_usd` is the delta of the cumulative
/// `total_cost_usd` (computed by the caller).
pub(crate) fn usage_of(r: &ResultMsg, cost_usd: Option<f64>) -> Usage {
    let u = r.usage.as_ref();
    Usage {
        scope: UsageScope::Turn,
        input_tokens: u.and_then(|u| u.input).unwrap_or(0),
        output_tokens: u.and_then(|u| u.output).unwrap_or(0),
        cache_read_tokens: u.and_then(|u| u.cache_read).unwrap_or(0),
        cache_write_tokens: u.and_then(|u| u.cache_creation).unwrap_or(0),
        cost_usd,
        context_tokens: None,
        tokens: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::event::{Item, ItemBody};

    fn fixture(name: &str) -> Vec<String> {
        let path = format!(
            "{}/tests/fixtures/{name}.ndjson",
            env!("CARGO_MANIFEST_DIR")
        );
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn feed(n: &mut Normalizer, lines: &[String], turn: TurnId) -> Vec<EventKind> {
        let mut out = Vec::new();
        for line in lines {
            let frame: Frame<'_> = serde_json::from_str(line).unwrap();
            if classify(&frame) == Class::Content {
                n.on_frame(&frame, Some(turn), &mut |_| false, &mut out)
                    .unwrap();
            }
        }
        out
    }

    fn items(events: &[EventKind]) -> Vec<&Item> {
        events
            .iter()
            .filter_map(|e| match e {
                EventKind::ItemUpserted { item } => Some(item),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn plain_partial_turn_maps_block_to_one_item_with_delta() {
        let mut n = Normalizer::default();
        let turn = TurnId::new();
        let events = feed(&mut n, &fixture("plain_turn"), turn);
        // empty item at content_block_start, one delta, final upsert.
        assert_eq!(events.len(), 3, "{events:#?}");
        let its = items(&events);
        assert_eq!(its.len(), 2);
        assert_eq!(
            its[0].id, its[1].id,
            "assistant frame reuses the streamed item"
        );
        let EventKind::ItemDelta { item, delta } = &events[1] else {
            panic!("expected delta, got {:?}", events[1]);
        };
        assert_eq!(*item, its[0].id);
        assert_eq!(
            delta,
            &Delta::Text {
                text: "pong".into()
            }
        );
        assert!(matches!(
            &its[1].body,
            ItemBody::Message { role: Role::Assistant, content }
                if content == &[ContentBlock::Text { text: "pong".into() }]
        ));
        assert_eq!(its[1].turn, Some(turn));
    }

    #[test]
    fn tool_use_then_denied_result_ends_denied() {
        let mut n = Normalizer::default();
        let turn = TurnId::new();
        let mut lines = fixture("perm_request");
        lines.extend(fixture("perm_denied_after"));
        let mut out = Vec::new();
        for line in &lines {
            let frame: Frame<'_> = serde_json::from_str(line).unwrap();
            if classify(&frame) == Class::Content {
                n.on_frame(
                    &frame,
                    Some(turn),
                    &mut |id| id == "toolu_FIXTURE0001",
                    &mut out,
                )
                .unwrap();
            }
        }
        let tool_states: Vec<ToolStatus> = items(&out)
            .into_iter()
            .filter_map(|i| match &i.body {
                ItemBody::ToolCall(c) => Some(c.status),
                _ => None,
            })
            .collect();
        assert_eq!(tool_states, [ToolStatus::Running, ToolStatus::Denied]);
        let call = items(&out)
            .into_iter()
            .find_map(|i| match &i.body {
                ItemBody::ToolCall(c) => Some(c.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(call.name, "WebFetch");
        assert_eq!(call.kind, ToolKind::Fetch);
        assert_eq!(call.title, "https://example.com");
        assert_eq!(n.open_tools(), 0, "result closes the call");
        // Final assistant text follows the thinking block.
        assert!(items(&out).iter().any(|i| matches!(
            &i.body,
            ItemBody::Message { content, .. }
                if matches!(content.first(), Some(ContentBlock::Text { text }) if text.contains("couldn't"))
        )));
    }

    #[test]
    fn mcp_result_blocks_become_output_text() {
        let mut n = Normalizer::default();
        let turn = TurnId::new();
        let mut lines = fixture("mcp_turn_a");
        lines.extend(fixture("mcp_turn_b"));
        let out = feed(&mut n, &lines, turn);
        let done = items(&out)
            .into_iter()
            .find_map(|i| match &i.body {
                ItemBody::ToolCall(c) if c.status == ToolStatus::Completed => Some(c.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(done.name, "mcp__fleet__echo");
        assert_eq!(done.kind, ToolKind::Fleet);
        assert_eq!(done.output.as_deref(), Some("echo:hello-fleet"));
    }

    #[test]
    fn streamed_thinking_survives_an_empty_final_block() {
        let mut n = Normalizer::default();
        let turn = TurnId::new();
        let lines: Vec<String> = [
            r#"{"type":"stream_event","event":{"type":"message_start","message":{"id":"msg_1"}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"hmm "}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"ok"}}}"#,
            r#"{"type":"assistant","message":{"id":"msg_1","content":[{"type":"thinking","thinking":"","signature":"S"}]}}"#,
        ]
        .map(str::to_owned)
        .into();
        let out = feed(&mut n, &lines, turn);
        let last = items(&out).pop().unwrap();
        assert_eq!(
            last.body,
            ItemBody::Reasoning {
                text: "hmm ok".into()
            }
        );
    }

    #[test]
    fn streamed_tool_use_is_pending_then_running_with_input() {
        let mut n = Normalizer::default();
        let turn = TurnId::new();
        let lines: Vec<String> = [
            r#"{"type":"stream_event","event":{"type":"message_start","message":{"id":"msg_2"}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_a","name":"Bash","input":{}}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"comm"}}}"#,
            r#"{"type":"assistant","message":{"id":"msg_2","content":[{"type":"tool_use","id":"toolu_a","name":"Bash","input":{"command":"ls -la\npwd"}}]}}"#,
        ]
        .map(str::to_owned)
        .into();
        let out = feed(&mut n, &lines, turn);
        let its = items(&out);
        assert_eq!(its.len(), 2);
        assert_eq!(its[0].id, its[1].id);
        let (ItemBody::ToolCall(a), ItemBody::ToolCall(b)) = (&its[0].body, &its[1].body) else {
            panic!("tool items expected");
        };
        assert_eq!(a.status, ToolStatus::Pending);
        assert_eq!(b.status, ToolStatus::Running);
        assert_eq!(b.kind, ToolKind::Execute);
        assert_eq!(b.title, "ls -la\u{2026}");
        assert_eq!(its[1].native_id.as_deref(), Some("toolu_a"));
    }

    #[test]
    fn todo_write_becomes_a_stable_plan_item() {
        let mut n = Normalizer::default();
        let turn = TurnId::new();
        let todo = |id: &str, status: &str| {
            format!(
                r#"{{"type":"assistant","message":{{"id":"m","content":[{{"type":"tool_use","id":"{id}","name":"TodoWrite","input":{{"todos":[{{"content":"a","status":"{status}","activeForm":"doing a"}}]}}}}]}}}}"#
            )
        };
        let lines = vec![todo("t1", "pending"), todo("t2", "completed")];
        let out = feed(&mut n, &lines, turn);
        let its = items(&out);
        assert_eq!(its.len(), 2);
        assert_eq!(its[0].id, its[1].id);
        assert_eq!(
            its[1].body,
            ItemBody::Plan {
                entries: vec![PlanEntry {
                    text: "a".into(),
                    status: PlanStatus::Completed
                }],
                markdown: None,
                explanation: None,
            }
        );
    }

    #[test]
    fn unknown_tool_result_is_kept_and_subagent_free() {
        let mut n = Normalizer::default();
        let line = r#"{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_zz","content":"late","is_error":true}]}}"#;
        let foreign = fleet_core::SessionId::new();
        let line = line.replace("late", &format!("late {foreign}.{}", "d".repeat(64)));
        let out = feed(&mut n, &[line], TurnId::new());
        let its = items(&out);
        assert_eq!(its.len(), 1);
        let mut item = its[0].clone();
        fleet_core::session_credential::item(&mut item);
        let ItemBody::ToolCall(call) = item.body else {
            panic!("expected tool")
        };
        assert_eq!(call.status, ToolStatus::Failed);
        assert_eq!(call.output.unwrap(), format!("late {foreign}.[redacted]"));
    }

    #[test]
    fn open_tool_table_is_bounded() {
        let mut n = Normalizer::default();
        for i in 0..(MAX_OPEN_TOOLS + 50) {
            let id: CompactString = format!("toolu_{i}").into();
            n.register_tool(&id, entry(None));
        }
        assert!(n.open_tools() <= MAX_OPEN_TOOLS);
        assert!(n.item_for_tool("toolu_0").is_none());
        assert!(
            n.item_for_tool(&format!("toolu_{}", MAX_OPEN_TOOLS + 49))
                .is_some()
        );
    }

    fn entry(parent: Option<ItemId>) -> ToolEntry {
        ToolEntry {
            item: ItemId::new(),
            parent,
            call: None,
        }
    }

    #[test]
    fn closed_tool_ids_do_not_count_against_the_open_cap() {
        let mut n = Normalizer::default();
        // 600 calls stay open...
        for i in 0..600 {
            n.register_tool(&CompactString::from(format!("open_{i}")), entry(None));
        }
        // ...while thousands more come and go, each closed by its result.
        for i in 0..5_000 {
            let id = CompactString::from(format!("short_{i}"));
            n.register_tool(&id, entry(None));
            let result = format!(
                r#"{{"type":"user","message":{{"content":[{{"type":"tool_result","tool_use_id":"{id}","content":"x"}}]}}}}"#
            );
            feed(&mut n, &[result], TurnId::new());
        }
        assert_eq!(n.open_tools(), 600);
        for i in 0..600 {
            assert!(
                n.item_for_tool(&format!("open_{i}")).is_some(),
                "open_{i} was evicted although fewer than {MAX_OPEN_TOOLS} calls are open"
            );
        }
        assert!(
            n.tool_order.len() <= 2 * MAX_OPEN_TOOLS + 1,
            "the eviction queue must stay bounded, got {}",
            n.tool_order.len()
        );
    }

    /// A main-thread `Task` call with a known item, then its sidechain frames.
    fn task_call(n: &mut Normalizer, id: &str) -> ItemId {
        let line = format!(
            r#"{{"type":"assistant","parent_tool_use_id":null,"message":{{"id":"m","content":[{{"type":"tool_use","id":"{id}","name":"Task","input":{{"description":"look around"}}}}]}}}}"#
        );
        let out = feed(n, &[line], TurnId::new());
        items(&out)[0].id
    }

    fn sidechain(
        n: &mut Normalizer,
        parent: &str,
        line: &str,
        denied: &mut dyn FnMut(&str) -> bool,
    ) -> Vec<EventKind> {
        let frame: Frame<'_> = serde_json::from_str(line).unwrap();
        let mut out = Vec::new();
        n.on_sidechain(&frame, parent, Some(TurnId::new()), denied, &mut out)
            .unwrap();
        out
    }

    #[test]
    fn subagent_items_are_nested_under_the_task_call() {
        let mut n = Normalizer::default();
        let task = task_call(&mut n, "toolu_task");
        let text = r#"{"type":"assistant","parent_tool_use_id":"toolu_task","message":{"id":"s1","content":[{"type":"text","text":"found it"},{"type":"thinking","thinking":"hmm"},{"type":"tool_use","id":"toolu_sub","name":"Read","input":{"file_path":"/a.rs"}}]}}"#;
        let out = sidechain(&mut n, "toolu_task", text, &mut |_| false);
        let its = items(&out);
        assert_eq!(its.len(), 2, "text and tool call; reasoning is dropped");
        assert!(its.iter().all(|i| i.parent == Some(task)));
        assert!(matches!(
            &its[0].body,
            ItemBody::Message {
                role: Role::Assistant,
                ..
            }
        ));
        let ItemBody::ToolCall(call) = &its[1].body else {
            panic!("tool call expected");
        };
        assert_eq!(
            (call.name.as_str(), call.status),
            ("Read", ToolStatus::Running)
        );
        let sub_item = its[1].id;

        // The subagent's tool result updates the same item, still nested.
        let result = r#"{"type":"user","parent_tool_use_id":"toolu_task","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_sub","content":"fn main"}]}}"#;
        let out = sidechain(&mut n, "toolu_task", result, &mut |_| false);
        let its = items(&out);
        assert_eq!(its.len(), 1);
        assert_eq!((its[0].id, its[0].parent), (sub_item, Some(task)));
        assert!(matches!(&its[0].body, ItemBody::ToolCall(c) if c.status == ToolStatus::Completed));

        // The main thread's own items are top-level.
        let done = r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_task","content":"done"}]}}"#;
        let out = feed(&mut n, &[done.to_owned()], TurnId::new());
        assert_eq!(items(&out)[0].parent, None);
        assert_eq!(items(&out)[0].id, task);
    }

    #[test]
    fn subagent_traffic_is_bounded_and_unknown_parents_are_dropped() {
        let mut n = Normalizer::default();
        // A parent that was never seen: nothing is surfaced.
        let text = r#"{"type":"assistant","parent_tool_use_id":"toolu_nope","message":{"id":"s","content":[{"type":"text","text":"x"}]}}"#;
        let dropped = sidechain(&mut n, "toolu_nope", text, &mut |_| false);
        assert_eq!(dropped.len(), 0, "{dropped:?}");

        task_call(&mut n, "toolu_task");
        let mut shown = 0;
        let mut notices = 0;
        for _ in 0..(MAX_SIDECHAIN_ITEMS + 50) {
            for ev in sidechain(
                &mut n,
                "toolu_task",
                text.replace("toolu_nope", "toolu_task").as_str(),
                &mut |_| false,
            ) {
                match ev {
                    EventKind::ItemUpserted { .. } => shown += 1,
                    EventKind::Notice { notice } => {
                        assert_eq!(notice.code, "subagent_output_truncated");
                        notices += 1;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        }
        assert_eq!(shown, MAX_SIDECHAIN_ITEMS);
        assert_eq!(notices, 1, "the cut-off is announced once");
        // The parent's result frees its budget entry.
        let done = r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_task","content":"done"}]}}"#;
        feed(&mut n, &[done.to_owned()], TurnId::new());
        assert!(n.sidechain.is_empty());
    }

    #[test]
    fn classification_table() {
        let c = |line: &str| classify(&serde_json::from_str::<Frame<'_>>(line).unwrap());
        assert_eq!(c(r#"{"type":"assistant"}"#), Class::Content);
        assert_eq!(c(r#"{"type":"result"}"#), Class::Result);
        assert_eq!(c(r#"{"type":"keep_alive"}"#), Class::Ignored);
        assert_eq!(c(r#"{"type":"command_lifecycle"}"#), Class::Lifecycle);
        assert_eq!(c(r#"{"type":"from_the_future"}"#), Class::Unknown);
        assert_eq!(
            c(r#"{"type":"system","subtype":"init"}"#),
            Class::System(SystemKind::Init)
        );
        assert_eq!(
            c(r#"{"type":"system","subtype":"commands_changed"}"#),
            Class::System(SystemKind::CommandsChanged)
        );
        assert_eq!(
            c(r#"{"type":"system","subtype":"thinking_tokens"}"#),
            Class::System(SystemKind::Ignored)
        );
        assert_eq!(
            c(r#"{"type":"system","subtype":"model_refusal_started"}"#),
            Class::System(SystemKind::Ignored)
        );
        assert_eq!(
            c(r#"{"type":"system","subtype":"brand_new"}"#),
            Class::System(SystemKind::Unknown)
        );
    }

    fn result(json: &str) -> ResultMsg {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn result_outcomes() {
        let ok = result(r#"{"subtype":"success","is_error":false,"result":"pong"}"#);
        assert_eq!(outcome_of(&ok, false), TurnOutcome::Completed);

        let aborted = result(
            r#"{"subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming","errors":["x"]}"#,
        );
        assert_eq!(outcome_of(&aborted, false), TurnOutcome::Interrupted);
        let plain_err =
            result(r#"{"subtype":"error_during_execution","is_error":true,"errors":["boom"]}"#);
        assert_eq!(outcome_of(&plain_err, true), TurnOutcome::Interrupted);
        assert_eq!(
            outcome_of(&plain_err, false),
            TurnOutcome::Failed {
                message: "boom".into(),
                retryable: false
            }
        );

        let turns = result(r#"{"subtype":"error_max_turns","is_error":true}"#);
        assert_eq!(
            outcome_of(&turns, false),
            TurnOutcome::LimitReached {
                limit: "max_turns".into()
            }
        );
        let budget = result(r#"{"subtype":"error_max_budget_usd","is_error":true}"#);
        assert_eq!(
            outcome_of(&budget, false),
            TurnOutcome::LimitReached {
                limit: "max_budget_usd".into()
            }
        );

        let rate = result(
            r#"{"subtype":"success","is_error":true,"result":"API Error: rate limited","api_error_status":429}"#,
        );
        assert_eq!(
            outcome_of(&rate, false),
            TurnOutcome::Failed {
                message: "API Error: rate limited".into(),
                retryable: true
            }
        );
        let bad_req = result(
            r#"{"subtype":"success","is_error":true,"result":"bad","api_error_status":400}"#,
        );
        assert!(matches!(
            outcome_of(&bad_req, false),
            TurnOutcome::Failed {
                retryable: false,
                ..
            }
        ));
    }

    #[test]
    fn usage_maps_cache_counters() {
        let r = result(
            r#"{"subtype":"success","usage":{"input_tokens":2,"output_tokens":4,"cache_read_input_tokens":11364,"cache_creation_input_tokens":3517}}"#,
        );
        let u = usage_of(&r, Some(0.5));
        assert_eq!(
            (
                u.input_tokens,
                u.output_tokens,
                u.cache_read_tokens,
                u.cache_write_tokens
            ),
            (2, 4, 11364, 3517)
        );
        assert_eq!(u.cost_usd, Some(0.5));
        assert_eq!(u.scope, UsageScope::Turn);
    }

    #[test]
    fn tool_classification_and_titles() {
        assert_eq!(classify_tool("Bash"), ToolKind::Execute);
        assert_eq!(classify_tool("Read"), ToolKind::Read);
        assert_eq!(classify_tool("Grep"), ToolKind::Search);
        assert_eq!(classify_tool("MultiEdit"), ToolKind::Edit);
        assert_eq!(classify_tool("WebSearch"), ToolKind::Search);
        assert_eq!(classify_tool("mcp__fleet__fleet_delegate"), ToolKind::Fleet);
        assert_eq!(classify_tool("mcp__other__x"), ToolKind::Other);
        assert_eq!(
            title_for("Edit", &serde_json::json!({"file_path": "/a/b.rs"})),
            "/a/b.rs"
        );
        assert_eq!(title_for("Whatever", &Value::Null), "Whatever");
        assert_eq!(one_line(&"x".repeat(300), 10).chars().count(), 11);
    }

    #[test]
    fn a_skill_call_is_titled_by_its_skill() {
        let skill = |input| title_for("Skill", &input);
        assert_eq!(
            skill(serde_json::json!({"skill": "commit-messages"})),
            "commit-messages"
        );
        assert_eq!(
            skill(
                serde_json::json!({"skill": "fleet-skills:fleet-speed-run", "args": "--no-merge"})
            ),
            "fleet-skills:fleet-speed-run --no-merge"
        );
        // Empty arguments add nothing; multi-line ones are cut to their first line.
        assert_eq!(skill(serde_json::json!({"skill": "x", "args": ""})), "x");
        assert_eq!(
            skill(serde_json::json!({"skill": "x", "args": "one\ntwo"})),
            "x one\u{2026}"
        );
        // No input yet: the tool name, as for any other call.
        assert_eq!(skill(Value::Null), "Skill");
    }

    #[test]
    fn a_streamed_skill_call_carries_its_skill_as_the_title() {
        let mut n = Normalizer::default();
        let line = r#"{"type":"assistant","message":{"id":"msg_s","content":[{"type":"tool_use","id":"toolu_s","name":"Skill","input":{"skill":"commit-messages"}}]}}"#;
        let out = feed(&mut n, &[line.to_owned()], TurnId::new());
        let its = items(&out);
        assert!(matches!(
            &its[0].body,
            ItemBody::ToolCall(c) if c.name.as_str() == "Skill" && c.title == "commit-messages"
        ));
    }
}

#[cfg(test)]
mod token_usage_contract {
    use super::*;

    #[test]
    fn recorded_result_preserves_reasoning_zero_and_model_metadata() {
        let line = include_str!("../tests/fixtures/plain_turn.ndjson")
            .lines()
            .find(|line| line.contains("\"type\":\"result\""))
            .unwrap();
        let result: ResultMsg = serde_json::from_str(line).unwrap();
        let usage = crate::usage::Tracker::new(true, &Value::Null)
            .report(&result)
            .unwrap();
        assert_eq!(
            (
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens
            ),
            (Some(1175), Some(19), Some(11364), Some(3517))
        );
        assert_eq!(usage.reasoning_tokens, Some(0));
        assert_eq!(usage.model.as_deref(), Some("claude-haiku-5-5"));
        assert_eq!(usage.context_window, Some(1_000_000));
        let missing: ResultMsg =
            serde_json::from_str(r#"{"type":"result","usage":{"input_tokens":0}}"#).unwrap();
        assert!(
            crate::usage::Tracker::new(true, &Value::Null)
                .report(&missing)
                .is_none()
        );
        assert!(usage_of(&ResultMsg::default(), None).tokens.is_none());
    }
}
