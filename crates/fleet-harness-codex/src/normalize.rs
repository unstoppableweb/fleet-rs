//! Codex items / notifications → normalized [`EventKind`]s.
//!
//! [`Normalizer`] is a synchronous state machine owned by one session actor:
//! it maps Codex item ids to fleet [`ItemId`]s for the current turn, remembers
//! the last emitted state of tool calls (so approvals and completion can
//! upsert the full entity), and tracks token usage. It never performs I/O, so
//! it can be driven by recorded fixtures.
//!
//! Item mapping:
//!
//! | Codex item          | Fleet                                                        |
//! |---------------------|--------------------------------------------------------------|
//! | `userMessage`       | `Message{User}`                                              |
//! | `agentMessage`      | `Message{Assistant}` + `Delta::Text` stream                  |
//! | `reasoning`         | `Reasoning` + `Delta::Text` stream (summary parts)           |
//! | `commandExecution`  | `ToolCall{Execute}`, `Delta::ToolOutput`, exit code → status |
//! | `fileChange`        | `ToolCall{Edit}`                                             |
//! | `mcpToolCall`       | `ToolCall{Other}` (`Fleet` for the fleet MCP server)         |
//! | `dynamicToolCall`   | `ToolCall{Fleet}` for injected tools, else `Other`           |
//! | `webSearch`         | `ToolCall{Search}`                                           |
//! | `collabAgentToolCall` | `ToolCall{Other}` (native sub-agent orchestration)         |
//! | `imageView`         | `ToolCall{Read}`                                             |
//! | `plan`              | `Plan` with its `markdown` (a proposed plan)                 |
//! | `turn/plan/updated` | `Plan` (the todo list)                                       |
//! | `contextCompaction` | `Notice{Info}`                                               |
//! | everything else known | ignored (see the match for the per-kind reason)            |

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};

use compact_str::CompactString;
use fleet_core::attachment::{Attachment, AttachmentKind, mime_for_name};
use fleet_core::event::{
    ContentBlock, Delta, EventKind, Item, ItemBody, Notice, PlanEntry, PlanStatus, Role, Severity,
    ToolCall, ToolKind, ToolStatus, Usage, UsageScope,
};
use fleet_core::session_credential::{cut_end, cut_start};
use fleet_core::{ItemId, TurnId};
use fleet_harness::attachments::split_preamble;
use fleet_harness::tools::FLEET_MCP_SERVER_NAME;
use serde_json::{Value, json};

use crate::protocol::items::{
    DynamicContent, FileUpdateChange, ItemStatus, McpError, McpResult, ThreadItem, UserContent,
};
use crate::protocol::notifications::{PlanStep, ThreadTokenUsage, TokenBreakdown};

/// Longest tool-output preview kept in a [`ToolCall`] (bytes).
pub(crate) const OUTPUT_PREVIEW_BYTES: usize = 16 * 1024;

/// Items tracked per turn before the normalizer stops allocating ids.
const MAX_ITEMS_PER_TURN: usize = 4096;

/// Most user-message ids an input's proof fixed before they are shown.
const MAX_BOUND_ECHOES: usize = 256;

/// Accumulated assistant/reasoning text kept per item (for settling an
/// interrupted turn).
const MAX_TEXT_BYTES: usize = 256 * 1024;

/// Which delta stream a text delta belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeltaKind {
    /// Assistant message text.
    Message,
    /// Reasoning summary text for a summary part.
    ReasoningSummary,
    /// Raw reasoning text.
    ReasoningText,
    /// Command output.
    CommandOutput,
    /// File-change output.
    FileChangeOutput,
    /// MCP progress message.
    McpProgress,
}

/// What is kept per item id. Only items that can still change keep their
/// payload; once an item completed it is reduced to `Done` (the fleet id the
/// item keeps, plus the fact that it is final), so a turn with thousands of
/// large tool outputs or messages does not hold them until it ends.
#[derive(Debug)]
enum EntryKind {
    Message(String),
    Reasoning(Vec<String>),
    Tool(ToolCall),
    Other,
    /// Completed: nothing but the id is retained.
    Done,
}

#[derive(Debug)]
struct Entry {
    id: ItemId,
    kind: EntryKind,
}

/// Most attached paths a session remembers for its echoes.
const MAX_ATTACHED: usize = 256;

/// The files this session attached, by the path Codex was given, so the
/// `userMessage` it echoes shows them with the metadata the daemon gave them
/// (a name, a size) instead of a bare path. Bounded: the oldest is forgotten
/// first, and a forgotten path is still shown, with what its name says.
#[derive(Debug, Default)]
pub(crate) struct AttachedPaths {
    by_path: HashMap<String, Attachment>,
    order: VecDeque<String>,
}

impl AttachedPaths {
    /// Remembers what was attached at `path`.
    pub(crate) fn remember(&mut self, path: String, meta: Attachment) {
        if self.by_path.insert(path.clone(), meta).is_none() {
            if self.order.len() == MAX_ATTACHED
                && let Some(old) = self.order.pop_front()
            {
                self.by_path.remove(&old);
            }
            self.order.push_back(path);
        }
    }

    /// The attached block for `path`: as remembered, else described from the
    /// file name alone (`kind` from how Codex was given it, size unknown).
    fn block(&self, path: &str, kind: AttachmentKind) -> ContentBlock {
        let meta = self.by_path.get(path).cloned().unwrap_or_else(|| {
            let name = path.rsplit('/').next().unwrap_or(path);
            Attachment {
                name: name.into(),
                kind,
                mime: mime_for_name(name).into(),
                size: 0,
            }
        });
        ContentBlock::attached(path, meta)
    }

    /// Whether `path` was attached.
    fn contains(&self, path: &str) -> bool {
        self.by_path.contains_key(path)
    }
}

/// Per-session normalization state.
#[derive(Debug, Default)]
pub(crate) struct Normalizer {
    fleet_tools: HashSet<CompactString>,
    attached: AttachedPaths,
    items: HashMap<CompactString, Entry>,
    plan_item: Option<ItemId>,
    prev_total: Option<TokenBreakdown>,
    prev_context: Option<(Option<u64>, Option<u64>)>,
    turn_usage: Option<Usage>,
    cap_reported: bool,
    usage_active: bool,
    /// Transcript ids an input's proof fixed for user messages not shown
    /// yet, oldest first: kept across a turn reset, so the shown item has
    /// the id the proof named. Taken when the item gets its id, under the
    /// per-turn item cap.
    bound: VecDeque<(CompactString, ItemId)>,
    /// The turn whose start shows before Codex sent it back, and the ID of that message.
    pub(crate) start_shown: Option<(TurnId, ItemId)>,
}

impl Normalizer {
    /// A normalizer that classifies calls to `fleet_tools` as [`ToolKind::Fleet`].
    pub(crate) fn new(fleet_tools: impl IntoIterator<Item = CompactString>) -> Self {
        Self {
            fleet_tools: fleet_tools.into_iter().collect(),
            ..Self::default()
        }
    }

    /// Remembers files this session attached (see [`AttachedPaths`]).
    pub(crate) fn remember_attached(
        &mut self,
        attached: impl IntoIterator<Item = (String, Attachment)>,
    ) {
        for (path, meta) in attached {
            self.attached.remember(path, meta);
        }
    }

    /// Fixes the transcript id of the user message Codex knows as
    /// `codex_id` before it is shown (its input's proof names that id).
    pub(crate) fn bind_echo(&mut self, codex_id: &str, id: ItemId) {
        if self.lookup(codex_id).is_some() {
            return;
        }
        if self.bound.len() == MAX_BOUND_ECHOES {
            self.bound.pop_front();
        }
        self.bound.push_back((CompactString::new(codex_id), id));
    }

    /// Whether `tool` is one of the fleet tools this session serves.
    pub(crate) fn is_fleet_tool(&self, tool: &str) -> bool {
        self.fleet_tools.contains(tool)
    }

    /// Resets per-turn state at the start of a turn.
    pub(crate) fn begin_turn(&mut self) {
        self.usage_active = true;
        self.items.clear();
        self.plan_item = None;
        self.turn_usage = None;
        self.cap_reported = false;
    }

    /// Ends the turn: returns its usage and drops per-turn state.
    pub(crate) fn finish_turn(&mut self) -> Option<Usage> {
        self.usage_active = false;
        self.items.clear();
        self.plan_item = None;
        self.cap_reported = false;
        self.turn_usage.take()
    }

    /// The fleet item id and last tool state for a Codex item id.
    pub(crate) fn lookup(&self, codex_id: &str) -> Option<ItemId> {
        self.items.get(codex_id).map(|e| e.id).or_else(|| {
            self.bound
                .iter()
                .find(|(codex, _)| codex == codex_id)
                .map(|(_, id)| *id)
        })
    }

    /// The last emitted tool call for a Codex item id.
    pub(crate) fn tool_call(&self, codex_id: &str) -> Option<&ToolCall> {
        match &self.items.get(codex_id)?.kind {
            EntryKind::Tool(call) => Some(call),
            _ => None,
        }
    }

    // ------------------------------------------------------------------
    // items
    // ------------------------------------------------------------------

    pub(crate) fn item_started(
        &mut self,
        turn: Option<TurnId>,
        item: &ThreadItem,
        out: &mut Vec<EventKind>,
    ) {
        self.item_event(turn, item, false, out);
    }

    pub(crate) fn item_completed(
        &mut self,
        turn: Option<TurnId>,
        item: &ThreadItem,
        out: &mut Vec<EventKind>,
    ) {
        self.item_event(turn, item, true, out);
    }

    fn item_event(
        &mut self,
        turn: Option<TurnId>,
        item: &ThreadItem,
        completed: bool,
        out: &mut Vec<EventKind>,
    ) {
        match item {
            ThreadItem::UserMessage { id, content, .. } => {
                // The first message of the turn is the one of its start. One with a client ID of
                // Fleet has its ID already; this is for a Codex that sends none. A late message
                // of an earlier turn is not the start of this one.
                if let Some((_, start)) = self.start_shown.take_if(|(of, _)| turn == Some(*of)) {
                    self.bind_echo(id, start);
                }
                let body = ItemBody::Message {
                    role: Role::User,
                    content: self.user_blocks(content),
                };
                self.upsert_body(turn, id, EntryKind::Other, body, out);
            }
            ThreadItem::AgentMessage { id, text, .. } => {
                let text = text.clone();
                let body = ItemBody::Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text { text: text.clone() }],
                };
                if completed {
                    self.upsert_body(turn, id, EntryKind::Message(text), body, out);
                    self.retire(id);
                } else {
                    // Started: the body is empty; deltas fill the accumulator.
                    self.upsert_body(turn, id, EntryKind::Message(String::new()), body, out);
                }
            }
            ThreadItem::Reasoning {
                id,
                summary,
                content,
            } => {
                let parts: Vec<String> = if summary.is_empty() {
                    content.clone()
                } else {
                    summary.clone()
                };
                // An item without text (a start after early deltas, or a
                // completion that repeats nothing) keeps what streamed.
                let text = match self.items.get(id.as_str()) {
                    Some(Entry {
                        kind: EntryKind::Reasoning(streamed),
                        ..
                    }) if parts.iter().all(String::is_empty) => streamed.join("\n\n"),
                    _ => parts.join("\n\n"),
                };
                let body = ItemBody::Reasoning { text };
                self.upsert_body(turn, id, EntryKind::Reasoning(parts), body, out);
                if completed {
                    self.retire(id);
                }
            }
            ThreadItem::Plan { id, text } => {
                // Streaming plan text is ignored (`item/plan/delta`); the
                // completed item carries the whole proposal.
                if completed {
                    let body = ItemBody::Plan {
                        entries: plan_entries_from_markdown(text),
                        markdown: Some(text.clone()),
                        explanation: None,
                    };
                    self.upsert_body(turn, id, EntryKind::Other, body, out);
                }
            }
            ThreadItem::CommandExecution { .. }
            | ThreadItem::FileChange { .. }
            | ThreadItem::McpToolCall { .. }
            | ThreadItem::DynamicToolCall { .. }
            | ThreadItem::CollabAgentToolCall { .. }
            | ThreadItem::WebSearch { .. }
            | ThreadItem::ImageView { .. } => {
                if let (Some(id), Some(call)) = (item.id(), self.tool_from_item(item)) {
                    let id = id.to_owned();
                    self.upsert_tool(turn, &id, call, out);
                    if completed {
                        self.retire(&id);
                    }
                }
            }
            ThreadItem::ContextCompaction { .. } if completed => {
                out.push(EventKind::Notice {
                    notice: Notice {
                        severity: Severity::Info,
                        code: "context_compacted".into(),
                        message: "context was compacted".into(),
                        limit: None,
                        // Codex reports no context size here; its token
                        // counts come with `thread/tokenUsage/updated`.
                        compaction: Some(fleet_core::event::Compaction {
                            trigger: fleet_core::event::CompactTrigger::Unknown,
                            tokens_before: None,
                            tokens_after: None,
                        }),
                    },
                });
            }
            // Known, deliberately not surfaced:
            //  - sub-agent lifecycle markers duplicate the collab tool call;
            //  - hook prompts, sleeps and review-mode markers have no
            //    transcript equivalent;
            //  - function-call outputs only appear in history replays, which
            //    we never request (`excludeTurns`).
            ThreadItem::ContextCompaction { .. }
            | ThreadItem::SubAgentActivity { .. }
            | ThreadItem::HookPrompt { .. }
            | ThreadItem::Sleep { .. }
            | ThreadItem::EnteredReviewMode { .. }
            | ThreadItem::ExitedReviewMode { .. }
            | ThreadItem::FunctionCallOutput { .. } => {}
            ThreadItem::Other => {
                out.push(notice(
                    Severity::Debug,
                    "unknown_message",
                    "unknown item type",
                ));
            }
        }
    }

    /// Drops the payload of a completed item (see [`EntryKind::Done`]). A tool
    /// call that completed but is not terminal (cannot happen on the wire, but
    /// the status is data) keeps its state so later events can still settle it.
    fn retire(&mut self, codex_id: &str) {
        let Some(entry) = self.items.get_mut(codex_id) else {
            return;
        };
        match &entry.kind {
            EntryKind::Tool(call) if !call.status.is_terminal() => {}
            EntryKind::Other | EntryKind::Done => {}
            _ => entry.kind = EntryKind::Done,
        }
    }

    /// Bytes of payload still held for items (tests: completed items must not
    /// retain theirs).
    #[cfg(test)]
    pub(crate) fn retained_payload_bytes(&self) -> usize {
        self.items
            .values()
            .map(|e| match &e.kind {
                EntryKind::Message(text) => text.len(),
                EntryKind::Reasoning(parts) => parts.iter().map(String::len).sum(),
                EntryKind::Tool(call) => {
                    call.output.as_deref().map_or(0, str::len) + call.input.to_string().len()
                }
                EntryKind::Other | EntryKind::Done => 0,
            })
            .sum()
    }

    fn tool_from_item(&self, item: &ThreadItem) -> Option<ToolCall> {
        match item {
            ThreadItem::CommandExecution {
                command,
                cwd,
                status,
                aggregated_output,
                exit_code,
                ..
            } => {
                let status = match (status, exit_code) {
                    (ItemStatus::InProgress, _) => ToolStatus::Running,
                    (ItemStatus::Completed, Some(code)) if *code != 0 => ToolStatus::Failed,
                    (ItemStatus::Completed, _) => ToolStatus::Completed,
                    (ItemStatus::Declined, _) => ToolStatus::Denied,
                    (ItemStatus::Failed | ItemStatus::Interrupted | ItemStatus::Other, _) => {
                        ToolStatus::Failed
                    }
                };
                Some(ToolCall {
                    name: "shell".into(),
                    kind: ToolKind::Execute,
                    title: command.clone(),
                    input: json!({ "command": command, "cwd": cwd }),
                    status,
                    output: aggregated_output
                        .as_deref()
                        .map(|o| preview(o).into_owned()),
                    output_blob: None,
                })
            }
            ThreadItem::FileChange {
                changes, status, ..
            } => Some(ToolCall {
                name: "apply_patch".into(),
                kind: ToolKind::Edit,
                title: file_change_title(changes),
                input: file_change_input(changes),
                status: map_status(*status),
                output: (*status == ItemStatus::Completed).then(|| file_change_summary(changes)),
                output_blob: None,
            }),
            ThreadItem::McpToolCall {
                server,
                tool,
                arguments,
                status,
                result,
                error,
                ..
            } => {
                let kind = if server == FLEET_MCP_SERVER_NAME {
                    ToolKind::Fleet
                } else {
                    ToolKind::Other
                };
                Some(ToolCall {
                    name: format!("mcp__{server}__{tool}").into(),
                    kind,
                    title: format!("{server}.{tool}"),
                    input: arguments.clone(),
                    status: map_status(*status),
                    output: mcp_output(result.as_ref(), error.as_ref()),
                    output_blob: None,
                })
            }
            ThreadItem::DynamicToolCall {
                namespace,
                tool,
                arguments,
                status,
                content_items,
                success,
                ..
            } => {
                let name: CompactString = match namespace {
                    Some(ns) if !ns.is_empty() => format!("{ns}__{tool}").into(),
                    _ => tool.as_str().into(),
                };
                let kind = if self.fleet_tools.contains(tool.as_str()) {
                    ToolKind::Fleet
                } else {
                    ToolKind::Other
                };
                let mut status = map_status(*status);
                if status == ToolStatus::Completed && *success == Some(false) {
                    status = ToolStatus::Failed;
                }
                Some(ToolCall {
                    title: name.to_string(),
                    name,
                    kind,
                    input: arguments.clone(),
                    status,
                    output: content_items.as_ref().map(|items| dynamic_output(items)),
                    output_blob: None,
                })
            }
            ThreadItem::CollabAgentToolCall {
                tool,
                status,
                prompt,
                ..
            } => Some(ToolCall {
                name: format!("collab_{tool}").into(),
                kind: ToolKind::Other,
                title: match prompt {
                    Some(p) if !p.is_empty() => format!("{tool}: {}", first_line(p, 120)),
                    _ => tool.clone(),
                },
                input: json!({ "tool": tool, "prompt": prompt }),
                status: map_status(*status),
                output: None,
                output_blob: None,
            }),
            ThreadItem::WebSearch {
                query,
                action,
                results,
                ..
            } => {
                let title = if query.is_empty() {
                    action
                        .as_ref()
                        .map(web_action_title)
                        .filter(|t| !t.is_empty())
                        .unwrap_or_else(|| "web search".to_owned())
                } else {
                    query.clone()
                };
                let done = results.is_some() || !query.is_empty();
                Some(ToolCall {
                    name: "web_search".into(),
                    kind: ToolKind::Search,
                    title,
                    input: json!({ "query": query, "action": action }),
                    status: if done && results.is_some() {
                        ToolStatus::Completed
                    } else {
                        ToolStatus::Running
                    },
                    output: results.as_ref().map(|r| web_results_summary(r)),
                    output_blob: None,
                })
            }
            ThreadItem::ImageView { path, .. } => Some(ToolCall {
                name: "view_image".into(),
                kind: ToolKind::Read,
                title: path.clone(),
                input: json!({ "path": path }),
                status: ToolStatus::Completed,
                output: None,
                output_blob: None,
            }),
            _ => None,
        }
    }

    // ------------------------------------------------------------------
    // deltas
    // ------------------------------------------------------------------

    pub(crate) fn delta(
        &mut self,
        turn: Option<TurnId>,
        kind: DeltaKind,
        codex_id: &str,
        text: &str,
        summary_index: Option<u32>,
        out: &mut Vec<EventKind>,
    ) {
        if text.is_empty() {
            return;
        }
        if !self.items.contains_key(codex_id) {
            // Delta before (or without) the item's start: create it so the
            // stream has a target.
            let (entry, body) = match kind {
                DeltaKind::Message => (
                    EntryKind::Message(String::new()),
                    ItemBody::Message {
                        role: Role::Assistant,
                        content: vec![ContentBlock::Text {
                            text: String::new(),
                        }],
                    },
                ),
                DeltaKind::ReasoningSummary | DeltaKind::ReasoningText => (
                    EntryKind::Reasoning(Vec::new()),
                    ItemBody::Reasoning {
                        text: String::new(),
                    },
                ),
                DeltaKind::CommandOutput | DeltaKind::FileChangeOutput | DeltaKind::McpProgress => {
                    return; // tool deltas without a known tool: nothing to attach to
                }
            };
            self.upsert_body(turn, codex_id, entry, body, out);
        }
        let Some(entry) = self.items.get_mut(codex_id) else {
            return; // per-turn cap reached
        };
        let item = entry.id;
        match (&mut entry.kind, kind) {
            (EntryKind::Message(acc), DeltaKind::Message) => push_capped(acc, text),
            (
                EntryKind::Reasoning(parts),
                DeltaKind::ReasoningSummary | DeltaKind::ReasoningText,
            ) => {
                let idx = summary_index.unwrap_or(0) as usize;
                if parts.len() <= idx {
                    parts.resize(idx + 1, String::new());
                }
                push_capped(&mut parts[idx], text);
            }
            (
                EntryKind::Tool(_),
                DeltaKind::CommandOutput | DeltaKind::FileChangeOutput | DeltaKind::McpProgress,
            ) => {
                out.push(EventKind::ItemDelta {
                    item,
                    delta: Delta::ToolOutput {
                        text: text.to_owned(),
                    },
                });
                return;
            }
            _ => return, // mismatched stream for this item
        }
        out.push(EventKind::ItemDelta {
            item,
            delta: Delta::Text {
                text: text.to_owned(),
            },
        });
    }

    /// A new reasoning summary part began: separate it from the previous one.
    pub(crate) fn reasoning_part_added(
        &mut self,
        codex_id: &str,
        index: u32,
        out: &mut Vec<EventKind>,
    ) {
        let Some(Entry {
            id,
            kind: EntryKind::Reasoning(parts),
        }) = self.items.get_mut(codex_id)
        else {
            return;
        };
        let index = index as usize;
        if parts.len() <= index {
            parts.resize(index + 1, String::new());
        }
        if index > 0 {
            // A plain text delta so streaming UIs stay in sync with the final
            // `parts.join("\n\n")`.
            out.push(EventKind::ItemDelta {
                item: *id,
                delta: Delta::Text {
                    text: "\n\n".to_owned(),
                },
            });
        }
    }

    /// `item/fileChange/patchUpdated`: refresh the edit's input.
    pub(crate) fn patch_updated(
        &mut self,
        turn: Option<TurnId>,
        codex_id: &str,
        changes: &[FileUpdateChange],
        out: &mut Vec<EventKind>,
    ) {
        let Some(EntryKind::Tool(call)) = self.items.get(codex_id).map(|e| &e.kind) else {
            return;
        };
        let mut call = call.clone();
        call.title = file_change_title(changes);
        call.input = file_change_input(changes);
        self.upsert_tool(turn, codex_id, call, out);
    }

    // ------------------------------------------------------------------
    // approvals
    // ------------------------------------------------------------------

    /// A tool call is blocked on an approval.
    pub(crate) fn awaiting_approval(
        &mut self,
        turn: Option<TurnId>,
        codex_id: &str,
        out: &mut Vec<EventKind>,
    ) {
        self.set_tool_status(turn, codex_id, ToolStatus::AwaitingApproval, out);
    }

    /// The approval was answered (allowed → running, otherwise denied).
    pub(crate) fn approval_answered(
        &mut self,
        turn: Option<TurnId>,
        codex_id: &str,
        allowed: bool,
        out: &mut Vec<EventKind>,
    ) {
        let status = if allowed {
            ToolStatus::Running
        } else {
            ToolStatus::Denied
        };
        self.set_tool_status(turn, codex_id, status, out);
    }

    fn set_tool_status(
        &mut self,
        turn: Option<TurnId>,
        codex_id: &str,
        status: ToolStatus,
        out: &mut Vec<EventKind>,
    ) {
        let Some(EntryKind::Tool(call)) = self.items.get(codex_id).map(|e| &e.kind) else {
            return;
        };
        if call.status.is_terminal() || call.status == status {
            return;
        }
        let mut call = call.clone();
        call.status = status;
        self.upsert_tool(turn, codex_id, call, out);
    }

    // ------------------------------------------------------------------
    // plan, usage, settle
    // ------------------------------------------------------------------

    /// `turn/plan/updated`: replace the turn's plan wholesale.
    pub(crate) fn plan_updated(
        &mut self,
        turn: Option<TurnId>,
        codex_turn_id: &str,
        steps: Vec<PlanStep>,
        explanation: Option<String>,
        out: &mut Vec<EventKind>,
    ) {
        let id = *self.plan_item.get_or_insert_with(ItemId::new);
        let entries = steps
            .into_iter()
            .map(|s| PlanEntry {
                text: s.step,
                status: match s.status.as_str() {
                    "completed" => PlanStatus::Completed,
                    "inProgress" => PlanStatus::InProgress,
                    _ => PlanStatus::Pending,
                },
            })
            .collect();
        out.push(EventKind::ItemUpserted {
            item: Item {
                id,
                turn,
                body: ItemBody::Plan {
                    entries,
                    markdown: None,
                    explanation,
                },
                native_id: Some(format!("{codex_turn_id}-plan").into()),
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        });
    }

    /// Excludes a late foreign turn's interval from the active turn. Older
    /// snapshots cannot roll the baseline back after a current-turn report.
    pub(crate) fn advance_usage_baseline(&mut self, usage: &ThreadTokenUsage) {
        if self
            .prev_total
            .is_none_or(|prev| !tokens_decreased(&usage.total, &prev))
        {
            self.prev_total = Some(usage.total);
        }
    }

    /// `thread/tokenUsage/updated`: emit a cumulative snapshot and accumulate
    /// the turn's share.
    pub(crate) fn usage_updated(&mut self, usage: &ThreadTokenUsage, out: &mut Vec<EventKind>) {
        fn diff(a: Option<u64>, b: Option<u64>) -> Option<u64> {
            a.zip(b).and_then(|(a, b)| a.checked_sub(b))
        }
        let duplicate = self.prev_total == Some(usage.total);
        let first_in_turn = self.usage_active && self.turn_usage.is_none();
        let context = (usage.last.total_tokens, usage.model_context_window);
        if duplicate && !first_in_turn && self.prev_context == Some(context) {
            return;
        }
        self.prev_context = Some(context);
        if let Some(tokens) = self.turn_usage.as_mut().and_then(|u| u.tokens.as_mut()) {
            tokens.context_tokens = context.0;
            tokens.context_window = context.1;
        }
        let delta = match self.prev_total {
            Some(prev) if !tokens_decreased(&usage.total, &prev) => TokenBreakdown {
                input_tokens: diff(usage.total.input_tokens, prev.input_tokens),
                cached_input_tokens: diff(
                    usage.total.cached_input_tokens,
                    prev.cached_input_tokens,
                ),
                cache_write_input_tokens: diff(
                    usage.total.cache_write_input_tokens,
                    prev.cache_write_input_tokens,
                ),
                output_tokens: diff(usage.total.output_tokens, prev.output_tokens),
                reasoning_output_tokens: diff(
                    usage.total.reasoning_output_tokens,
                    prev.reasoning_output_tokens,
                ),
                total_tokens: diff(usage.total.total_tokens, prev.total_tokens),
            },
            // A new process/resumed thread or a reset cannot charge inherited history.
            _ => usage.last,
        };
        self.prev_total = Some(usage.total);
        if self.usage_active && (!duplicate || first_in_turn) {
            let mut add = usage_from(&delta, UsageScope::Turn, usage.last.total_tokens);
            if let Some(tokens) = &mut add.tokens {
                tokens.context_window = usage.model_context_window;
            }
            if let Some(turn) = &mut self.turn_usage {
                turn.input_tokens = turn.input_tokens.saturating_add(add.input_tokens);
                turn.output_tokens = turn.output_tokens.saturating_add(add.output_tokens);
                turn.cache_read_tokens =
                    turn.cache_read_tokens.saturating_add(add.cache_read_tokens);
                turn.cache_write_tokens = turn
                    .cache_write_tokens
                    .saturating_add(add.cache_write_tokens);
                turn.context_tokens = add.context_tokens;
                if let (Some(total), Some(next)) = (&mut turn.tokens, &add.tokens) {
                    total.accumulate(next);
                }
            } else {
                self.turn_usage = Some(add);
            }
        }
        let mut snapshot = usage_from(
            &usage.total,
            UsageScope::Cumulative,
            usage.last.total_tokens,
        );
        if let Some(tokens) = &mut snapshot.tokens {
            tokens.context_window = usage.model_context_window;
        }
        out.push(EventKind::Usage { usage: snapshot });
    }

    /// Settles every open item when a turn ends abnormally, so nothing stays
    /// `Running` forever: partial text is upserted, unfinished tools fail.
    pub(crate) fn settle_open_items(&mut self, turn: Option<TurnId>, out: &mut Vec<EventKind>) {
        let mut ids: Vec<(CompactString, ItemId)> =
            self.items.iter().map(|(k, e)| (k.clone(), e.id)).collect();
        // Deterministic order (ids are time-ordered).
        ids.sort_by_key(|(_, id)| *id);
        for (codex_id, _) in ids {
            let Some(entry) = self.items.get(&codex_id) else {
                continue;
            };
            match &entry.kind {
                EntryKind::Tool(call) if !call.status.is_terminal() => {
                    let mut call = call.clone();
                    call.status = if call.status == ToolStatus::AwaitingApproval {
                        ToolStatus::Denied
                    } else {
                        ToolStatus::Failed
                    };
                    self.upsert_tool(turn, &codex_id, call, out);
                }
                EntryKind::Message(text) if !text.is_empty() => {
                    out.push(EventKind::ItemUpserted {
                        item: Item {
                            id: entry.id,
                            turn,
                            body: ItemBody::Message {
                                role: Role::Assistant,
                                content: vec![ContentBlock::Text { text: text.clone() }],
                            },
                            native_id: Some(codex_id.clone()),
                            parent: None,
                            order: None,
                            created_at: None,
                            source: None,
                            hosted_message_id: None,
                        },
                    });
                }
                EntryKind::Reasoning(parts) if parts.iter().any(|p| !p.is_empty()) => {
                    out.push(EventKind::ItemUpserted {
                        item: Item {
                            id: entry.id,
                            turn,
                            body: ItemBody::Reasoning {
                                text: parts.join("\n\n"),
                            },
                            native_id: Some(codex_id.clone()),
                            parent: None,
                            order: None,
                            created_at: None,
                            source: None,
                            hosted_message_id: None,
                        },
                    });
                }
                _ => {}
            }
        }
    }

    // ------------------------------------------------------------------
    // plumbing
    // ------------------------------------------------------------------

    fn entry_id(
        &mut self,
        codex_id: &str,
        kind: EntryKind,
        out: &mut Vec<EventKind>,
    ) -> Option<ItemId> {
        if let Some(entry) = self.items.get_mut(codex_id) {
            match (&mut entry.kind, kind) {
                // A completed item carries the authoritative text.
                (EntryKind::Message(old), EntryKind::Message(new)) => {
                    if !new.is_empty() {
                        *old = new;
                    }
                }
                (EntryKind::Reasoning(old), EntryKind::Reasoning(new)) => {
                    if !new.is_empty() {
                        *old = new;
                    }
                }
                (EntryKind::Tool(old), EntryKind::Tool(new)) => *old = new,
                (EntryKind::Other, EntryKind::Other) => {}
                (slot, new) => *slot = new,
            }
            return Some(entry.id);
        }
        if self.items.len() >= MAX_ITEMS_PER_TURN {
            if !self.cap_reported {
                self.cap_reported = true;
                out.push(notice(
                    Severity::Warning,
                    "item_cap_reached",
                    "too many items in one turn; later items are not tracked",
                ));
            }
            return None;
        }
        let id = match self.bound.iter().position(|(codex, _)| codex == codex_id) {
            Some(at) => self.bound.remove(at).map_or_else(ItemId::new, |(_, id)| id),
            None => ItemId::new(),
        };
        self.items
            .insert(CompactString::new(codex_id), Entry { id, kind });
        Some(id)
    }

    fn upsert_body(
        &mut self,
        turn: Option<TurnId>,
        codex_id: &str,
        kind: EntryKind,
        body: ItemBody,
        out: &mut Vec<EventKind>,
    ) {
        let Some(id) = self.entry_id(codex_id, kind, out) else {
            return;
        };
        out.push(EventKind::ItemUpserted {
            item: Item {
                id,
                turn,
                body,
                native_id: Some(CompactString::new(codex_id)),
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        });
    }

    /// A tool call fleet records itself, for something Codex shows with no
    /// item of its own (a `requestUserInput` question): the transcript keeps
    /// what was asked and, once [`Self::finish_tool`] runs, the answer.
    pub(crate) fn record_tool(
        &mut self,
        turn: Option<TurnId>,
        codex_id: &str,
        call: ToolCall,
        out: &mut Vec<EventKind>,
    ) {
        self.upsert_tool(turn, codex_id, call, out);
    }

    /// Ends a [`Self::record_tool`] call with `status` and `output`, then
    /// drops its payload.
    pub(crate) fn finish_tool(
        &mut self,
        turn: Option<TurnId>,
        codex_id: &str,
        status: ToolStatus,
        output: Option<String>,
        out: &mut Vec<EventKind>,
    ) {
        let Some(EntryKind::Tool(call)) = self.items.get(codex_id).map(|e| &e.kind) else {
            return;
        };
        let mut call = call.clone();
        call.status = status;
        call.output = output;
        self.upsert_tool(turn, codex_id, call, out);
        self.retire(codex_id);
    }

    fn upsert_tool(
        &mut self,
        turn: Option<TurnId>,
        codex_id: &str,
        call: ToolCall,
        out: &mut Vec<EventKind>,
    ) {
        let Some(id) = self.entry_id(codex_id, EntryKind::Tool(call.clone()), out) else {
            return;
        };
        out.push(EventKind::ItemUpserted {
            item: Item {
                id,
                turn,
                body: ItemBody::ToolCall(call),
                native_id: Some(CompactString::new(codex_id)),
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        });
    }
}

fn notice(severity: Severity, code: &str, message: &str) -> EventKind {
    EventKind::Notice {
        notice: Notice {
            severity,
            code: code.into(),
            message: message.to_owned(),
            limit: None,
            compaction: None,
        },
    }
}

fn push_capped(acc: &mut String, text: &str) {
    fleet_core::session_credential::push_capped(acc, text, MAX_TEXT_BYTES);
}

fn map_status(status: ItemStatus) -> ToolStatus {
    match status {
        ItemStatus::InProgress => ToolStatus::Running,
        ItemStatus::Completed => ToolStatus::Completed,
        ItemStatus::Declined => ToolStatus::Denied,
        ItemStatus::Failed | ItemStatus::Interrupted | ItemStatus::Other => ToolStatus::Failed,
    }
}

impl Normalizer {
    /// The blocks of an echoed user message. What fleet attached comes back
    /// as attached blocks after the rest: the attachment block in a text part
    /// (the paths of files) is taken out of the text, and a local image this
    /// session attached is shown as the attachment it was.
    fn user_blocks(&self, content: &[UserContent]) -> Vec<ContentBlock> {
        let mut blocks = Vec::with_capacity(content.len());
        let mut attached = Vec::new();
        for c in content {
            match c {
                UserContent::Text { text } => match split_preamble(text) {
                    Some((paths, rest)) => {
                        attached.extend(
                            paths
                                .into_iter()
                                .map(|p| self.attached.block(p, AttachmentKind::File)),
                        );
                        if !rest.is_empty() {
                            blocks.push(ContentBlock::Text {
                                text: rest.to_owned(),
                            });
                        }
                    }
                    None => blocks.push(ContentBlock::Text {
                        text: crate::engine::split_steer_marker(text)
                            .map_or_else(|| text.clone(), |(_, text)| text.to_owned()),
                    }),
                },
                UserContent::Image { url } => blocks.push(ContentBlock::resource(url.clone())),
                UserContent::LocalImage { path } if self.attached.contains(path) => {
                    attached.push(self.attached.block(path, AttachmentKind::Image));
                }
                UserContent::LocalImage { path } | UserContent::Mention { path } => {
                    blocks.push(ContentBlock::resource(
                        fleet_core::file_uri::path_to_literal_uri(path),
                    ));
                }
                UserContent::Other => {}
            }
        }
        blocks.append(&mut attached);
        blocks
    }
}

fn tokens_decreased(current: &TokenBreakdown, previous: &TokenBreakdown) -> bool {
    [
        (current.input_tokens, previous.input_tokens),
        (current.output_tokens, previous.output_tokens),
        (current.cached_input_tokens, previous.cached_input_tokens),
        (
            current.cache_write_input_tokens,
            previous.cache_write_input_tokens,
        ),
        (
            current.reasoning_output_tokens,
            previous.reasoning_output_tokens,
        ),
    ]
    .into_iter()
    .any(|(current, previous)| {
        current
            .zip(previous)
            .is_some_and(|(current, previous)| current < previous)
    })
}

fn usage_from(b: &TokenBreakdown, scope: UsageScope, context: Option<u64>) -> Usage {
    let input = b
        .input_tokens
        .zip(b.cached_input_tokens)
        .and_then(|(input, cached)| input.checked_sub(cached))
        .and_then(|input| match b.cache_write_input_tokens {
            Some(written) => input.checked_sub(written),
            None => Some(input),
        });
    Usage {
        scope,
        // Codex includes cached tokens in input and reasoning tokens in output.
        input_tokens: b
            .input_tokens
            .unwrap_or(0)
            .saturating_sub(b.cached_input_tokens.unwrap_or(0)),
        output_tokens: b.output_tokens.unwrap_or(0),
        cache_read_tokens: b.cached_input_tokens.unwrap_or(0),
        cache_write_tokens: b.cache_write_input_tokens.unwrap_or(0),
        cost_usd: None,
        context_tokens: context,
        tokens: Some(Box::new(fleet_core::usage::TokenUsage {
            input_tokens: input,
            output_tokens: b.output_tokens,
            input_includes_cache: Some(false),
            output_includes_reasoning: Some(true),
            cache_read_tokens: b.cached_input_tokens,
            cache_write_tokens: b.cache_write_input_tokens,
            reasoning_tokens: b.reasoning_output_tokens,
            context_tokens: context,
            ..fleet_core::usage::TokenUsage::default()
        })),
    }
}

fn first_line(s: &str, max: usize) -> String {
    let line = s.lines().next().unwrap_or("");
    match line.char_indices().nth(max) {
        Some((cut, _)) => format!("{}…", &line[..cut_end(line, cut)]),
        None => line.to_owned(),
    }
}

/// Truncates `s` to [`OUTPUT_PREVIEW_BYTES`], keeping the head and the tail
/// (the end of command output is usually the interesting part) and marking
/// the cut. Always splits on char boundaries.
pub(crate) fn preview(s: &str) -> Cow<'_, str> {
    preview_and_omitted(s).0
}

fn preview_and_omitted(s: &str) -> (Cow<'_, str>, &str) {
    if s.len() <= OUTPUT_PREVIEW_BYTES {
        return (Cow::Borrowed(s), "");
    }
    let marker = |omitted: usize| format!("\n… [{omitted} bytes truncated] …\n");
    // Room for the longest count there can be.
    let budget = OUTPUT_PREVIEW_BYTES.saturating_sub(marker(s.len()).len());
    let head_len = budget / 2;
    let tail_len = budget - head_len;
    let head_end = cut_end(s, head_len);
    let tail_start = cut_start(s, s.len() - tail_len);
    let mut out = String::with_capacity(OUTPUT_PREVIEW_BYTES);
    out.push_str(&s[..head_end]);
    out.push_str(&marker(tail_start - head_end));
    out.push_str(&s[tail_start..]);
    (Cow::Owned(out), &s[head_end..tail_start])
}

fn file_change_title(changes: &[FileUpdateChange]) -> String {
    match changes {
        [] => "file changes".to_owned(),
        [one] => format!("{} {}", one.kind_name(), one.path),
        many => format!("{} files", many.len()),
    }
}

pub(crate) fn change_input(path: &str, kind: &Value, diff: &str) -> Value {
    let (text, omitted) = preview_and_omitted(diff);
    let mut change = json!({"path":path, "kind":kind["type"], "diff":text});
    if !omitted.is_empty() {
        // A line of which only the end is cut is shown.
        let hidden = omitted.strip_prefix('\n').unwrap_or(omitted);
        change["linesNotShown"] = json!(hidden.lines().count());
        change["totalLines"] = json!(diff.lines().count());
    }
    if !kind["move_path"].is_null() {
        change["movePath"] = kind["move_path"].clone();
    }
    change
}

fn file_change_input(changes: &[FileUpdateChange]) -> Value {
    let changes: Vec<Value> = changes
        .iter()
        .map(|change| change_input(&change.path, &change.kind, &change.diff))
        .collect();
    json!({ "changes": changes })
}

pub(crate) fn fit(input: &mut Value, envelope: usize) -> Option<bool> {
    let limit = MAX_TEXT_BYTES - 1024;
    let (mut files, mut lines, mut bytes, mut size) = (0, 0, 0, envelope + 1);
    let command = input["command"].as_str().map(str::len);
    let fields = input.as_object_mut()?;
    let optional = ["environmentId", "additionalPermissions"];
    fields.retain(|key, value| !value.is_null() || !optional.contains(&key.as_str()));
    let mut order = [
        "changes",
        "arguments",
        "argumentsInRequest",
        "reason",
        "messageFromAgent",
        "command",
    ];
    let (mut parts, mut sizes, mut texts) = (HashMap::new(), Vec::new(), Vec::new());
    for (key, value) in fields.iter() {
        size += key.len() + 4;
        if let Some(changes) = value.as_array().filter(|_| key == "changes") {
            sizes.extend(changes.iter().map(|file| file.to_string().len()));
            size += 2 + sizes.iter().sum::<usize>() + sizes.len().saturating_sub(1);
        } else {
            let text = value.to_string();
            size += text.len();
            if !value.is_null() && order.contains(&key.as_str()) {
                parts.insert(key.clone(), text);
            }
        }
    }
    if let Some(Value::Array(changes)) = fields.get_mut("changes") {
        for (file, cost) in changes.iter_mut().zip(&mut sizes).rev() {
            if size > limit
                && let Value::Object(map) = file
                && let Some(Value::String(text)) = map.remove("diff")
            {
                let total = file["totalLines"].as_u64();
                file["linesNotShown"] = json!(total.unwrap_or_else(|| text.lines().count() as u64));
                size -= std::mem::replace(cost, file.to_string().len());
                size += *cost;
            }
            lines += file["linesNotShown"].as_u64().unwrap_or(0);
        }
    }
    // Files go before texts, but not for a text that is too long without them.
    if size.saturating_sub(sizes.iter().sum()) > limit {
        order[..5].rotate_left(1);
    }
    for key in order {
        if size <= limit {
            break;
        }
        if key == "changes" {
            if let Some(Value::Array(changes)) = fields.get_mut(key) {
                while size > limit && !changes.is_empty() {
                    files += 1;
                    changes.pop();
                    size -= sizes[changes.len()] + usize::from(!changes.is_empty());
                }
            }
        } else if let Some(encoded) = parts.get(key) {
            let value = fields.get_mut(key)?;
            let raw = value.as_str().filter(|_| key != "arguments");
            let text = raw.unwrap_or(encoded);
            let room = limit.saturating_sub(size - encoded.len() + 2);
            let end = text.floor_char_boundary(room / if raw.is_some() { 6 } else { 2 });
            bytes += text.len() - end;
            texts.push(key);
            *value = json!(&text[..end]);
            size = size - encoded.len() + value.to_string().len();
        }
    }
    if size > limit {
        let warning = "The requested rights are too large to show. Only Deny is available.";
        *input = json!({"! Not shown":warning});
        return None;
    }
    let cut = files + lines > 0 || bytes > 0;
    if cut {
        let mut notice = json!({"filesNotShown":files, "linesNotShown":lines,
            "bytesNotShown":bytes, "textsCut":texts,
            "see":"Check the agent's files or tool call."});
        let rest = std::mem::take(fields);
        if rest.get("command").and_then(Value::as_str).map(str::len) != command {
            notice["commandBytes"] = json!(command);
        }
        fields.extend(rest);
        fields.insert("! Not shown".into(), notice);
    }
    Some(cut)
}

fn file_change_summary(changes: &[FileUpdateChange]) -> String {
    let text = changes
        .iter()
        .map(|c| format!("{} {}", c.kind_name(), c.path))
        .collect::<Vec<_>>()
        .join("\n");
    preview(&text).into_owned()
}

fn mcp_output(result: Option<&McpResult>, error: Option<&McpError>) -> Option<String> {
    if let Some(error) = error {
        return Some(preview(&error.message).into_owned());
    }
    let result = result?;
    let text = result
        .content
        .iter()
        .filter_map(|block| block.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    Some(preview(&text).into_owned())
}

fn dynamic_output(items: &[DynamicContent]) -> String {
    let text = items
        .iter()
        .filter_map(|c| match c {
            DynamicContent::InputText { text } => Some(text.as_str()),
            DynamicContent::Other => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    preview(&text).into_owned()
}

fn web_action_title(action: &Value) -> String {
    match action.get("type").and_then(Value::as_str) {
        Some("search") => action
            .get("query")
            .and_then(Value::as_str)
            .or_else(|| {
                action
                    .get("queries")
                    .and_then(Value::as_array)
                    .and_then(|q| q.first())
                    .and_then(Value::as_str)
            })
            .unwrap_or("")
            .to_owned(),
        Some("openPage") => format!(
            "open {}",
            action.get("url").and_then(Value::as_str).unwrap_or("")
        ),
        Some("findInPage") => format!(
            "find {} in {}",
            action.get("pattern").and_then(Value::as_str).unwrap_or(""),
            action.get("url").and_then(Value::as_str).unwrap_or("")
        ),
        _ => String::new(),
    }
}

fn web_results_summary(results: &[Value]) -> String {
    let text = results
        .iter()
        .map(|r| {
            let title = r.get("title").and_then(Value::as_str).unwrap_or("");
            let url = r.get("url").and_then(Value::as_str).unwrap_or("");
            format!("{title} — {url}")
        })
        .collect::<Vec<_>>()
        .join("\n");
    preview(&text).into_owned()
}

/// Splits a markdown plan into entries: list items become entries; a plan
/// with no list markup is one entry.
pub(crate) fn plan_entries_from_markdown(text: &str) -> Vec<PlanEntry> {
    let mut entries: Vec<PlanEntry> = text
        .lines()
        .filter_map(|line| {
            let line = line.trim_start();
            let rest = line
                .strip_prefix("- ")
                .or_else(|| line.strip_prefix("* "))
                .or_else(|| {
                    let digits = line.chars().take_while(char::is_ascii_digit).count();
                    (digits > 0)
                        .then(|| {
                            line[digits..]
                                .strip_prefix(". ")
                                .or_else(|| line[digits..].strip_prefix(") "))
                        })
                        .flatten()
                })?;
            // Plans are markdown; entries are plain text.
            let text = rest.replace("**", "");
            let text = text.trim();
            (!text.is_empty()).then(|| PlanEntry {
                text: text.to_owned(),
                status: PlanStatus::Pending,
            })
        })
        .collect();
    if entries.is_empty() && !text.trim().is_empty() {
        entries.push(PlanEntry {
            text: text.trim().to_owned(),
            status: PlanStatus::Pending,
        });
    }
    entries
}

#[cfg(test)]
mod tests;
