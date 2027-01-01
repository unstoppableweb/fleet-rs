//! Wire types of the stream-json control protocol.
//!
//! Inbound (CLI stdout) parsing is two-stage, per
//! `docs/research/claude-stream-json-protocol.md` section 11.5:
//!
//! 1. [`Frame`] peeks at the envelope. Key order on the wire is not stable and
//!    the CLI adds fields almost weekly, so every field is optional and
//!    nothing denies unknown fields. Nested objects stay as borrowed
//!    [`RawValue`] slices (no allocation).
//! 2. Only the nested part a handler needs is parsed into a typed struct.
//!
//! Outbound (CLI stdin) messages are strictly typed and serialized with
//! `serde`, one JSON object per line.

use std::borrow::Cow;
use std::fmt::{self, Write as _};

use compact_str::CompactString;
use fleet_core::session_credential::cut_end;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;

/// Room kept below the sink's preview cap for the truncation marker, so the
/// sink never has to truncate (and re-mark) an already truncated preview.
const MARKER_ROOM: usize = 96;

/// Maximum bytes of tool-result text kept in an item preview. With the
/// truncation marker the preview stays within the sink's 16 KiB cap.
pub(crate) const TOOL_OUTPUT_PREVIEW_BYTES: usize =
    fleet_harness::sink::MAX_TOOL_OUTPUT_PREVIEW - MARKER_ROOM;

// ---------------------------------------------------------------------------
// Inbound, stage one
// ---------------------------------------------------------------------------

/// Envelope of any stdout line.
#[derive(Debug, Deserialize)]
pub(crate) struct Frame<'a> {
    /// Top-level message type.
    #[serde(rename = "type", borrow)]
    pub(crate) ty: Cow<'a, str>,
    #[serde(default, borrow)]
    pub(crate) uuid: Option<Cow<'a, str>>,
    /// Sub-type (`system`, `result`, ...).
    #[serde(default, borrow)]
    pub(crate) subtype: Option<Cow<'a, str>>,
    /// Request id (`control_request`, `control_cancel_request`).
    #[serde(default, borrow)]
    pub(crate) request_id: Option<Cow<'a, str>>,
    /// Set on traffic produced by a native subagent.
    #[serde(default, borrow)]
    pub(crate) parent_tool_use_id: Option<Cow<'a, str>>,
    /// `control_request` payload.
    #[serde(default, borrow)]
    pub(crate) request: Option<&'a RawValue>,
    /// `control_response` payload.
    #[serde(default, borrow)]
    pub(crate) response: Option<&'a RawValue>,
    /// `assistant` / `user` message payload.
    #[serde(default, borrow)]
    pub(crate) message: Option<&'a RawValue>,
    /// `stream_event` payload.
    #[serde(default, borrow)]
    pub(crate) event: Option<&'a RawValue>,
    /// Top-level `error` of an `assistant` frame (an API failure code).
    #[serde(default, borrow)]
    pub(crate) error: Option<&'a RawValue>,
    /// `result`: it is an error, also when its subtype is `success`.
    pub(crate) is_error: Option<bool>,
}

// ---------------------------------------------------------------------------
// Inbound, stage two
// ---------------------------------------------------------------------------

/// `system/init` (whole line).
#[derive(Debug, Default, Deserialize)]
pub(crate) struct InitMsg {
    #[serde(default)]
    pub(crate) session_id: Option<CompactString>,
    #[serde(default)]
    pub(crate) model: Option<CompactString>,
    #[serde(default, rename = "permissionMode")]
    pub(crate) permission_mode: Option<CompactString>,
    #[serde(default)]
    pub(crate) claude_code_version: Option<CompactString>,
    #[serde(default)]
    pub(crate) mcp_servers: Vec<McpServerStatus>,
    #[serde(default)]
    pub(crate) plugin_errors: Vec<Value>,
    /// Names of the commands usable in this session (bare, no `/`).
    /// `None`: absent or not a list.
    #[serde(default, deserialize_with = "lenient_names")]
    pub(crate) slash_commands: Option<Vec<CompactString>>,
    /// Names of the commands that are skills (a subset of `slash_commands`
    /// in practice). `None`: absent or not a list.
    #[serde(default, deserialize_with = "lenient_names")]
    pub(crate) skills: Option<Vec<CompactString>>,
    /// Protocol capabilities the CLI advertises (an open set; e.g.
    /// `ask_user_question_unanswered_v1`). `None`: absent (older CLIs).
    #[serde(default, deserialize_with = "lenient_names")]
    pub(crate) capabilities: Option<Vec<CompactString>>,
}

/// A list of strings, tolerating anything else (`None`) so a CLI that changes
/// the shape of one field cannot make the whole `init` unreadable.
fn lenient_names<'de, D>(d: D) -> Result<Option<Vec<CompactString>>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(match Value::deserialize(d)? {
        Value::Array(items) => Some(
            items
                .into_iter()
                .filter_map(|v| match v {
                    Value::String(s) => Some(CompactString::from(s)),
                    _ => None,
                })
                .collect(),
        ),
        _ => None,
    })
}

/// A string, or the empty string for anything else.
fn lenient_string<'de, D>(d: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(match Value::deserialize(d)? {
        Value::String(s) => s,
        _ => String::new(),
    })
}

/// One entry of a `SlashCommand` list (`initialize.commands`,
/// `commands_changed.commands`, `reload_plugins.commands`). Only what the
/// composer's menu shows is read; `aliases`, `builtin` and whatever the CLI
/// adds are ignored.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct SlashCommandWire {
    #[serde(default, deserialize_with = "lenient_string")]
    pub(crate) name: String,
    #[serde(default, deserialize_with = "lenient_string")]
    pub(crate) description: String,
    #[serde(default, rename = "argumentHint", deserialize_with = "lenient_string")]
    pub(crate) argument_hint: String,
}

/// `system/commands_changed` (whole line): the full command list.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct CommandsChangedMsg {
    #[serde(default)]
    pub(crate) commands: Option<Value>,
}

/// The entries of a `commands` value, skipping the ones that are not objects
/// of the expected shape. `None` when `value` is not a list at all.
pub(crate) fn slash_commands(value: Value) -> Option<Vec<SlashCommandWire>> {
    let Value::Array(items) = value else {
        return None;
    };
    Some(
        items
            .into_iter()
            .filter_map(|v| serde_json::from_value::<SlashCommandWire>(v).ok())
            .collect(),
    )
}

/// One entry of `init.mcp_servers`.
#[derive(Debug, Deserialize)]
pub(crate) struct McpServerStatus {
    #[serde(default)]
    pub(crate) name: CompactString,
    #[serde(default)]
    pub(crate) status: CompactString,
}

/// `system/session_state_changed` (whole line).
#[derive(Debug, Deserialize)]
pub(crate) struct SessionStateMsg {
    #[serde(default)]
    pub(crate) state: CompactString,
}

/// `system/status` (whole line): the permission mode, and how a compaction
/// went (`compact_result` `success` or `failed`, with `compact_error`).
#[derive(Debug, Deserialize)]
pub(crate) struct StatusMsg {
    #[serde(default, rename = "permissionMode")]
    pub(crate) permission_mode: Option<CompactString>,
    #[serde(default)]
    pub(crate) compact_result: Option<CompactString>,
    #[serde(default)]
    pub(crate) compact_error: Option<String>,
}

/// `system/compact_boundary` (whole line): the conversation was compacted.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct CompactBoundaryMsg {
    #[serde(default)]
    pub(crate) compact_metadata: Option<CompactMetadata>,
}

/// `compact_metadata` of [`CompactBoundaryMsg`]: who asked, and the context
/// size before and (when the CLI knows it) after.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct CompactMetadata {
    #[serde(default)]
    pub(crate) trigger: Option<CompactString>,
    #[serde(default)]
    pub(crate) pre_tokens: Option<u64>,
    #[serde(default)]
    pub(crate) post_tokens: Option<u64>,
}

/// `system/background_tasks_changed` (whole line): the full set of live
/// background tasks (replace semantics).
#[derive(Debug, Deserialize)]
pub(crate) struct BackgroundTasksMsg {
    #[serde(default)]
    pub(crate) tasks: Vec<BackgroundTask>,
}

/// One entry of [`BackgroundTasksMsg::tasks`].
#[derive(Debug, Deserialize)]
pub(crate) struct BackgroundTask {
    /// The CLI's id for the task.
    #[serde(default)]
    pub(crate) task_id: CompactString,
    /// The CLI's id for this run of the task, when it gives one.
    #[serde(default)]
    pub(crate) run_id: Option<CompactString>,
    /// `local_bash`, `local_agent`, `local_workflow`, `monitor`, ...
    #[serde(default)]
    pub(crate) task_type: CompactString,
    /// A background agent's type (`general-purpose`, a custom agent's name).
    #[serde(default)]
    pub(crate) subagent_type: Option<CompactString>,
    /// The command, or the agent's description.
    #[serde(default)]
    pub(crate) description: String,
    /// The task whose agent launched this one.
    #[serde(default)]
    pub(crate) parent_task_id: Option<CompactString>,
    /// Housekeeping tasks (live-update watchers) are not activity.
    #[serde(default)]
    pub(crate) ambient: bool,
}

impl BackgroundTask {
    /// The normalized task: the kind from `task_type`, the description
    /// scrubbed and cut to one line.
    pub(crate) fn into_task(self) -> fleet_core::background::BackgroundTask {
        use fleet_core::background::BackgroundKind;
        let kind = match self.task_type.as_str() {
            "local_bash" | "monitor" => BackgroundKind::Shell,
            "local_agent" => BackgroundKind::Agent,
            "local_workflow" => BackgroundKind::Workflow,
            _ => BackgroundKind::Other,
        };
        let mut task =
            fleet_core::background::BackgroundTask::new(self.task_id, kind, &self.description);
        task.parent = self.parent_task_id.filter(|p| !p.is_empty());
        task.agent_type = self.subagent_type.filter(|a| !a.is_empty());
        task.run = self.run_id.filter(|r| !r.is_empty());
        task
    }
}

/// `result` (whole line).
#[derive(Debug, Default, Deserialize)]
pub(crate) struct ResultMsg {
    #[serde(default)]
    pub(crate) subtype: CompactString,
    #[serde(default)]
    pub(crate) is_error: bool,
    #[serde(default)]
    pub(crate) result: Option<String>,
    #[serde(default)]
    pub(crate) errors: Vec<String>,
    #[serde(default)]
    pub(crate) terminal_reason: Option<CompactString>,
    #[serde(default)]
    pub(crate) api_error_status: Option<Value>,
    #[serde(default)]
    pub(crate) total_cost_usd: Option<f64>,
    #[serde(default)]
    pub(crate) usage: Option<UsageBody>,
    #[serde(default, rename = "modelUsage")]
    pub(crate) model_usage: Option<std::collections::BTreeMap<CompactString, ModelUsage>>,
    #[serde(default)]
    pub(crate) model_usage_since_last_result:
        Option<std::collections::BTreeMap<CompactString, ModelUsage>>,
    #[serde(default)]
    pub(crate) result_index: Option<u64>,
    /// Client uuids of the user messages this turn consumed, including those
    /// folded in between tool rounds. Absent from older CLIs.
    #[serde(default)]
    pub(crate) user_message_uuids: Vec<String>,
}

/// `command_lifecycle` (whole line): what became of a user message that
/// carried a client uuid. Observed live; absent from the SDK's typed union.
#[derive(Debug, Deserialize)]
pub(crate) struct LifecycleMsg {
    /// The `uuid` the message was sent under.
    pub(crate) command_uuid: String,
    /// `queued`, `started`, `completed` or `cancelled`.
    #[serde(default)]
    pub(crate) state: String,
}

/// Token counters of a `result`.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct UsageBody {
    #[serde(default, rename = "input_tokens")]
    pub(crate) input: Option<u64>,
    #[serde(default, rename = "output_tokens")]
    pub(crate) output: Option<u64>,
    #[serde(default, rename = "cache_read_input_tokens")]
    pub(crate) cache_read: Option<u64>,
    #[serde(default, rename = "cache_creation_input_tokens")]
    pub(crate) cache_creation: Option<u64>,
}

/// Payload of a `stream_event` frame: the raw Anthropic SSE event.
#[derive(Debug, Deserialize)]
pub(crate) struct StreamEventBody<'a> {
    #[serde(rename = "type", borrow)]
    pub(crate) ty: Cow<'a, str>,
    #[serde(default)]
    pub(crate) index: Option<usize>,
    #[serde(default)]
    pub(crate) content_block: Option<BlockStart>,
    #[serde(default)]
    pub(crate) delta: Option<BlockDelta>,
    #[serde(default)]
    pub(crate) message: Option<MessageStart>,
    #[serde(default)]
    pub(crate) error: Option<Value>,
}

/// `message_start.message`.
#[derive(Debug, Deserialize)]
pub(crate) struct MessageStart {
    #[serde(default)]
    pub(crate) id: Option<CompactString>,
}

/// `content_block_start.content_block`.
#[derive(Debug, Deserialize)]
pub(crate) struct BlockStart {
    #[serde(rename = "type", default)]
    pub(crate) ty: CompactString,
    #[serde(default)]
    pub(crate) id: Option<CompactString>,
    #[serde(default)]
    pub(crate) name: Option<CompactString>,
}

/// `content_block_delta.delta`.
#[derive(Debug, Deserialize)]
pub(crate) struct BlockDelta {
    #[serde(rename = "type", default)]
    pub(crate) ty: CompactString,
    #[serde(default)]
    pub(crate) text: Option<String>,
    #[serde(default)]
    pub(crate) thinking: Option<String>,
}

/// `assistant.message`.
#[derive(Debug, Deserialize)]
pub(crate) struct AssistantBody<'a> {
    #[serde(default, borrow)]
    pub(crate) id: Option<Cow<'a, str>>,
    #[serde(default)]
    pub(crate) content: Vec<AssistantBlock>,
}

/// One content block of an assistant message.
#[derive(Debug, Deserialize)]
pub(crate) struct AssistantBlock {
    #[serde(rename = "type", default)]
    pub(crate) ty: CompactString,
    #[serde(default)]
    pub(crate) text: Option<String>,
    #[serde(default)]
    pub(crate) thinking: Option<String>,
    #[serde(default)]
    pub(crate) id: Option<CompactString>,
    #[serde(default)]
    pub(crate) name: Option<CompactString>,
    #[serde(default)]
    pub(crate) input: Option<Value>,
}

/// `user.message`: only `content` matters.
#[derive(Debug, Deserialize)]
pub(crate) struct UserBody<'a> {
    #[serde(default, borrow)]
    pub(crate) content: Option<&'a RawValue>,
}

/// One block of a user message that carries tool results.
#[derive(Debug, Deserialize)]
pub(crate) struct UserBlock {
    #[serde(rename = "type", default)]
    pub(crate) ty: CompactString,
    #[serde(default)]
    pub(crate) tool_use_id: Option<CompactString>,
    #[serde(default)]
    pub(crate) is_error: bool,
    #[serde(default)]
    pub(crate) content: Option<Preview>,
}

/// `control_response` payload (either direction).
#[derive(Debug, Deserialize)]
pub(crate) struct ControlResponseBody<'a> {
    #[serde(default, borrow)]
    pub(crate) subtype: Cow<'a, str>,
    #[serde(default, borrow)]
    pub(crate) request_id: Cow<'a, str>,
    #[serde(default)]
    pub(crate) error: Option<String>,
    /// The success payload (only read for the requests whose answer matters).
    #[serde(default)]
    pub(crate) response: Option<Value>,
}

/// Peek at a `control_request` payload.
#[derive(Debug, Deserialize)]
pub(crate) struct ControlRequestPeek<'a> {
    #[serde(default, borrow)]
    pub(crate) subtype: Cow<'a, str>,
}

/// `control_request` with `subtype: can_use_tool`.
#[derive(Debug, Deserialize)]
pub(crate) struct CanUseTool {
    pub(crate) tool_name: CompactString,
    #[serde(default)]
    pub(crate) agent_id: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    pub(crate) input: Value,
    #[serde(default)]
    pub(crate) display_name: Option<String>,
    #[serde(default)]
    pub(crate) title: Option<String>,
    #[serde(default)]
    pub(crate) description: Option<String>,
    #[serde(default)]
    pub(crate) permission_suggestions: Vec<Value>,
    #[serde(default)]
    pub(crate) tool_use_id: Option<CompactString>,
    #[serde(default)]
    pub(crate) suppress_always_allow_rule: bool,
}

/// `control_request` with `subtype: mcp_message`.
#[derive(Debug, Deserialize)]
pub(crate) struct McpMessageReq {
    pub(crate) server_name: CompactString,
    pub(crate) message: Box<RawValue>,
}

// ---------------------------------------------------------------------------
// Tool-result preview: bounded text extraction without building the whole
// string tree.
// ---------------------------------------------------------------------------

/// Text of a tool result, truncated to [`TOOL_OUTPUT_PREVIEW_BYTES`].
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Preview {
    /// Kept text (at most [`TOOL_OUTPUT_PREVIEW_BYTES`] bytes).
    pub(crate) text: String,
    /// Bytes of text seen in total.
    pub(crate) total: usize,
}

impl Preview {
    fn push(&mut self, piece: &str) {
        let cut = self.total > self.text.len();
        self.total += piece.len();
        if cut {
            return;
        }
        let room = TOOL_OUTPUT_PREVIEW_BYTES - self.text.len();
        if piece.len() <= room {
            self.text.push_str(piece);
        } else {
            self.text.push_str(&piece[..cut_end(piece, room)]);
        }
    }

    fn separator(&mut self) {
        if self.total > 0 {
            self.push("\n");
        }
    }

    /// Final text with a truncation marker when bytes were dropped.
    pub(crate) fn into_text(self) -> String {
        let mut text = self.text;
        if self.total > text.len() {
            let dropped = self.total - text.len();
            let _ = write!(text, "\n... [truncated {dropped} bytes]");
        }
        text
    }
}

impl<'de> Deserialize<'de> for Preview {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Preview;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string or an array of content blocks")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Preview, E> {
                let mut p = Preview::default();
                p.push(v);
                Ok(p)
            }

            fn visit_unit<E: de::Error>(self) -> Result<Preview, E> {
                Ok(Preview::default())
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Preview, A::Error> {
                let mut p = Preview::default();
                while seq.next_element_seed(PartSeed(&mut p))?.is_some() {}
                Ok(p)
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// Appends one content block's text to a [`Preview`].
struct PartSeed<'p>(&'p mut Preview);

impl<'de> DeserializeSeed<'de> for PartSeed<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        struct V<'p>(&'p mut Preview);
        impl<'de> Visitor<'de> for V<'_> {
            type Value = ();

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a content block object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                let mut ty: Option<CompactString> = None;
                let mut text: Option<String> = None;
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "type" => ty = Some(map.next_value()?),
                        "text" => text = map.next_value()?,
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                match (ty.as_deref(), text) {
                    (Some("text") | None, Some(t)) => {
                        self.0.separator();
                        self.0.push(&t);
                    }
                    (Some("image"), _) => {
                        self.0.separator();
                        self.0.push("[image]");
                    }
                    _ => {}
                }
                Ok(())
            }
        }
        d.deserialize_map(V(self.0))
    }
}

// ---------------------------------------------------------------------------
// Outbound
// ---------------------------------------------------------------------------

/// `{"type":"user",...}` line.
#[derive(Debug, Serialize)]
pub(crate) struct UserLine<'a> {
    #[serde(rename = "type")]
    pub(crate) ty: &'static str,
    pub(crate) session_id: &'a str,
    pub(crate) message: UserMessage<'a>,
    pub(crate) parent_tool_use_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) client_composed: Option<bool>,
    /// Client id of the message. The CLI echoes it in `command_lifecycle` and
    /// lists it in the `result` of the turn that consumed the message, which
    /// is how a message sent mid-turn is told apart from one that ran as its
    /// own turn. Absent for the message that starts a turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) uuid: Option<&'a str>,
}

/// `message` of a [`UserLine`].
#[derive(Debug, Serialize)]
pub(crate) struct UserMessage<'a> {
    pub(crate) role: &'static str,
    pub(crate) content: UserContent<'a>,
}

/// String for a single text block, otherwise a block array.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum UserContent<'a> {
    Text(Cow<'a, str>),
    Blocks(Vec<OutBlock<'a>>),
}

/// Outbound content block.
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum OutBlock<'a> {
    Text {
        text: Cow<'a, str>,
    },
    /// A Messages API image block with base64 data.
    Image {
        source: ImageSource<'a>,
    },
}

/// `source` of an [`OutBlock::Image`]: `{"type":"base64","media_type",...,"data":...}`.
#[derive(Debug, Serialize)]
pub(crate) struct ImageSource<'a> {
    #[serde(rename = "type")]
    pub(crate) ty: &'static str,
    pub(crate) media_type: &'static str,
    pub(crate) data: Cow<'a, str>,
}

/// `{"type":"control_request",...}` line.
#[derive(Serialize)]
pub(crate) struct ControlRequestLine<'a> {
    #[serde(rename = "type")]
    pub(crate) ty: &'static str,
    pub(crate) request_id: &'a str,
    pub(crate) request: OutRequest<'a>,
}

/// Requests the SDK side sends.
#[derive(Serialize)]
#[serde(tag = "subtype", rename_all = "snake_case")]
pub(crate) enum OutRequest<'a> {
    Initialize {
        /// Always serialized (`null`): no hook is registered.
        hooks: Option<()>,
        #[serde(rename = "sdkMcpServers", skip_serializing_if = "Option::is_none")]
        sdk_mcp_servers: Option<&'a [&'a str]>,
        #[serde(rename = "appendSystemPrompt", skip_serializing_if = "Option::is_none")]
        append_system_prompt: Option<&'a str>,
    },
    McpMessage {
        server_name: &'a str,
        message: &'a serde_json::Value,
    },
    Interrupt {
        /// Also drops the messages still queued in the CLI (steering
        /// messages that have not been folded into the turn), which would
        /// otherwise start a turn of their own after the abort. Left out when
        /// false, as for a CLI that predates the field.
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        cancel_queued: bool,
    },
    SetPermissionMode {
        mode: &'a str,
    },
    SetModel {
        model: Option<&'a str>,
    },
    /// Merges settings into the session's flag layer. Verified against
    /// 2.1.316 without a model call: `effortLevel` takes a level and applies
    /// from the next turn, and `null` goes back to the model's default.
    ApplyFlagSettings {
        settings: FlagSettings<'a>,
    },
    /// Re-reads every plugin directory and loads `add_plugins` as well.
    /// Verified against 2.1.316: a switched-off skill disappears, a symlink
    /// re-pointed at another root is followed, an unlinked path is dropped.
    ReloadPlugins {
        #[serde(skip_serializing_if = "<[_]>::is_empty")]
        add_plugins: &'a [LocalPlugin<'a>],
    },
}

/// The settings `apply_flag_settings` is used for.
#[derive(Debug, Serialize)]
pub(crate) struct FlagSettings<'a> {
    /// Always serialized: `null` clears the override.
    #[serde(rename = "effortLevel")]
    pub(crate) effort_level: Option<&'a str>,
}

/// A plugin directory for `reload_plugins` (`SdkPluginConfig`).
#[derive(Debug, Serialize)]
pub(crate) struct LocalPlugin<'a> {
    #[serde(rename = "type")]
    pub(crate) ty: &'static str,
    pub(crate) path: &'a str,
}

/// `{"type":"control_response",...}` line.
#[derive(Debug, Serialize)]
pub(crate) struct ControlResponseLine<'a> {
    #[serde(rename = "type")]
    pub(crate) ty: &'static str,
    pub(crate) response: OutResponse<'a>,
}

/// Body of an outbound `control_response`.
#[derive(Debug, Serialize)]
#[serde(tag = "subtype", rename_all = "snake_case")]
pub(crate) enum OutResponse<'a> {
    Success {
        request_id: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        response: Option<Value>,
    },
    Error {
        request_id: &'a str,
        error: String,
    },
}

/// Answer to `can_use_tool`.
#[derive(Debug, Serialize)]
#[serde(tag = "behavior", rename_all = "snake_case")]
pub(crate) enum PermissionResult {
    Allow {
        #[serde(rename = "updatedInput")]
        updated_input: Value,
        #[serde(rename = "updatedPermissions", skip_serializing_if = "Option::is_none")]
        updated_permissions: Option<Vec<Value>>,
    },
    Deny {
        message: String,
        interrupt: bool,
    },
}

/// Serializes `value` as one NDJSON line (trailing `\n` included).
pub(crate) fn to_line<T: Serialize>(value: &T) -> Vec<u8> {
    // Serializing these plain structs cannot fail (no maps with non-string
    // keys, no custom fallible Serialize); the fallback keeps the writer
    // protocol-valid regardless.
    let mut out = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    out.push(b'\n');
    out
}

/// A `control_response` success line.
pub(crate) fn success_line(request_id: &str, response: Option<Value>) -> Vec<u8> {
    to_line(&ControlResponseLine {
        ty: "control_response",
        response: OutResponse::Success {
            request_id,
            response,
        },
    })
}

/// A `control_response` error line.
pub(crate) fn error_line(request_id: &str, error: impl Into<String>) -> Vec<u8> {
    to_line(&ControlResponseLine {
        ty: "control_response",
        response: OutResponse::Error {
            request_id,
            error: error.into(),
        },
    })
}

/// A `control_request` line.
pub(crate) fn request_line(request_id: &str, request: OutRequest<'_>) -> Vec<u8> {
    to_line(&ControlRequestLine {
        ty: "control_request",
        request_id,
        request,
    })
}

/// Allowlisted query-pipeline counters. Never retain provider or account fields.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct ModelUsage {
    pub(crate) input_tokens: Option<u64>,
    pub(crate) output_tokens: Option<u64>,
    pub(crate) cache_read_input_tokens: Option<u64>,
    pub(crate) cache_creation_input_tokens: Option<u64>,
    pub(crate) thinking_tokens: Option<u64>,
    pub(crate) context_window: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn preview(json: &str) -> Preview {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn frame_ignores_key_order_and_unknown_fields() {
        let line = r#"{"zzz":1,"uuid":"u","type":"result","subtype":"success","parent_tool_use_id":null,"future":{"a":[1,2]}}"#;
        let f: Frame<'_> = serde_json::from_str(line).unwrap();
        assert_eq!(f.ty, "result");
        assert_eq!(f.subtype.as_deref(), Some("success"));
        assert!(f.parent_tool_use_id.is_none());
    }

    #[test]
    fn preview_handles_string_and_block_array() {
        assert_eq!(preview(r#""hello""#).into_text(), "hello");
        let p = preview(
            r#"[{"type":"text","text":"a"},{"type":"image","source":{}},{"type":"text","text":"b"}]"#,
        );
        assert_eq!(p.into_text(), "a\n[image]\nb");
        assert_eq!(preview("null").into_text(), "");
    }

    #[test]
    fn preview_truncates_on_char_boundary_and_reports_dropped() {
        let big = "é".repeat(TOOL_OUTPUT_PREVIEW_BYTES);
        let p = preview(&format!("\"{big}\""));
        assert!(p.text.len() <= TOOL_OUTPUT_PREVIEW_BYTES);
        assert!(p.text.is_char_boundary(p.text.len()));
        let total = p.total;
        let kept = p.text.len();
        let text = p.into_text();
        assert!(text.ends_with(&format!("[truncated {} bytes]", total - kept)));
        assert!(
            text.len() <= fleet_harness::sink::MAX_TOOL_OUTPUT_PREVIEW,
            "marker included, the preview fits the sink cap"
        );
    }

    #[test]
    fn reload_plugins_lists_added_directories_only_when_there_are_any() {
        let none = request_line("r", OutRequest::ReloadPlugins { add_plugins: &[] });
        let v: Value = serde_json::from_slice(&none).unwrap();
        assert_eq!(
            v["request"],
            serde_json::json!({"subtype": "reload_plugins"})
        );
        let dirs = [LocalPlugin {
            ty: "local",
            path: "/live/a",
        }];
        let some = request_line("r", OutRequest::ReloadPlugins { add_plugins: &dirs });
        let v: Value = serde_json::from_slice(&some).unwrap();
        assert_eq!(
            v["request"],
            serde_json::json!({
                "subtype": "reload_plugins",
                "add_plugins": [{"type": "local", "path": "/live/a"}]
            })
        );
    }

    #[test]
    fn initialize_serializes_hooks_null_and_server_list() {
        let servers = ["fleet"];
        let line = request_line(
            "req_1",
            OutRequest::Initialize {
                hooks: None,
                sdk_mcp_servers: Some(&servers),
                append_system_prompt: None,
            },
        );
        let v: Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "type": "control_request",
                "request_id": "req_1",
                "request": {"subtype": "initialize", "hooks": null, "sdkMcpServers": ["fleet"]}
            })
        );
        assert!(line.ends_with(b"\n"));
    }
}
