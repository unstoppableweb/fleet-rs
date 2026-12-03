//! `ThreadItem` — the transcript entity carried by `item/started` and
//! `item/completed` — decoded leniently.
//!
//! Only fields the normalizer reads are modelled; everything else is ignored.
//! An item `type` this client does not know decodes to [`ThreadItem::Other`].

use serde::Deserialize;
use serde_json::Value;

/// Status shared by command, patch, MCP, dynamic and collab items.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ItemStatus {
    /// Running.
    #[default]
    InProgress,
    /// Finished successfully.
    Completed,
    /// Failed.
    Failed,
    /// Declined by the user / policy.
    Declined,
    /// Interrupted with its turn.
    Interrupted,
    /// A status this client does not know.
    #[serde(other)]
    Other,
}

/// One entry of a user message's `content`.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum UserContent {
    /// Text.
    Text {
        /// The text.
        #[serde(default)]
        text: String,
    },
    /// Remote image.
    Image {
        /// Image URL.
        #[serde(default)]
        url: String,
    },
    /// Local image.
    LocalImage {
        /// Path.
        #[serde(default)]
        path: String,
    },
    /// File mention.
    Mention {
        /// Path.
        #[serde(default)]
        path: String,
    },
    /// Anything else (skills, audio).
    #[serde(other)]
    Other,
}

/// A file change of a `fileChange` item.
#[derive(Debug, Clone, Deserialize)]
pub struct FileUpdateChange {
    /// Absolute path.
    #[serde(default)]
    pub path: String,
    /// `{"type": "add" | "delete" | "update", move_path?}`.
    #[serde(default)]
    pub kind: Value,
    /// Unified diff or full contents for adds.
    #[serde(default)]
    pub diff: String,
}

impl FileUpdateChange {
    /// `add`, `delete`, `update` (or `unknown`).
    #[must_use]
    pub fn kind_name(&self) -> &str {
        self.kind
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
    }
}

/// `result` of an `mcpToolCall` item.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct McpResult {
    /// MCP content blocks.
    #[serde(default)]
    pub content: Vec<Value>,
}

/// `error` of an `mcpToolCall` item.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct McpError {
    /// Message.
    #[serde(default)]
    pub message: String,
}

/// A `dynamicToolCall` output item.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum DynamicContent {
    /// Text output.
    InputText {
        /// The text.
        #[serde(default)]
        text: String,
    },
    /// Other (image/audio).
    #[serde(other)]
    Other,
}

/// A question an agent message asks in passing (`AsyncUserInputQuestion`).
#[derive(Debug, Clone, Deserialize)]
pub struct AsyncQuestion {
    /// The question.
    #[serde(default)]
    pub title: String,
    /// Suggested answers, if any.
    #[serde(default)]
    pub options: Option<Vec<String>>,
}

/// A thread item.
#[derive(Debug, Clone, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ThreadItem {
    /// The user's input.
    UserMessage {
        /// Item id.
        id: String,
        /// Client correlation id from the input request.
        #[serde(default)]
        client_id: Option<String>,
        /// Content entries.
        #[serde(default)]
        content: Vec<UserContent>,
    },
    /// Assistant text.
    AgentMessage {
        /// Item id.
        id: String,
        /// Complete text (empty on `item/started`). For a message with
        /// `questions` it already holds them, for clients without question
        /// controls.
        #[serde(default)]
        text: String,
        /// `"async"`: the message asks `questions` while the turn goes on
        /// (`AgentMessageDelivery`). Absent otherwise.
        #[serde(default)]
        delivery: Option<String>,
        /// Questions asked in passing (`AsyncUserInputQuestion`), answered
        /// with an ordinary message.
        #[serde(default)]
        questions: Option<Vec<AsyncQuestion>>,
    },
    /// A proposed plan (plan mode), markdown.
    Plan {
        /// Item id.
        id: String,
        /// Plan text.
        #[serde(default)]
        text: String,
    },
    /// Model reasoning.
    Reasoning {
        /// Item id.
        id: String,
        /// Summary parts.
        #[serde(default)]
        summary: Vec<String>,
        /// Raw content parts.
        #[serde(default)]
        content: Vec<String>,
    },
    /// A shell command.
    CommandExecution {
        /// Item id.
        id: String,
        /// Command line.
        #[serde(default)]
        command: String,
        /// Working directory.
        #[serde(default)]
        cwd: Option<String>,
        /// Status.
        #[serde(default)]
        status: ItemStatus,
        /// Complete output (on completion).
        #[serde(default)]
        aggregated_output: Option<String>,
        /// Exit code, once finished.
        #[serde(default)]
        exit_code: Option<i64>,
    },
    /// A patch.
    FileChange {
        /// Item id.
        id: String,
        /// Changed files.
        #[serde(default)]
        changes: Vec<FileUpdateChange>,
        /// Status.
        #[serde(default)]
        status: ItemStatus,
    },
    /// A call to an MCP server tool.
    McpToolCall {
        /// Item id.
        id: String,
        /// Server name.
        #[serde(default)]
        server: String,
        /// Tool name.
        #[serde(default)]
        tool: String,
        /// Arguments.
        #[serde(default)]
        arguments: Value,
        /// Status.
        #[serde(default)]
        status: ItemStatus,
        /// Result, once finished.
        #[serde(default)]
        result: Option<McpResult>,
        /// Error, if it failed.
        #[serde(default)]
        error: Option<McpError>,
    },
    /// A call to a client-served dynamic tool.
    DynamicToolCall {
        /// Item id.
        id: String,
        /// Optional namespace.
        #[serde(default)]
        namespace: Option<String>,
        /// Tool name.
        #[serde(default)]
        tool: String,
        /// Arguments.
        #[serde(default)]
        arguments: Value,
        /// Status.
        #[serde(default)]
        status: ItemStatus,
        /// Output items.
        #[serde(default)]
        content_items: Option<Vec<DynamicContent>>,
        /// Whether the client reported success.
        #[serde(default)]
        success: Option<bool>,
    },
    /// Native sub-agent orchestration (`spawnAgent`, `wait`, ...).
    CollabAgentToolCall {
        /// Item id.
        id: String,
        /// Tool name.
        #[serde(default)]
        tool: String,
        /// Status.
        #[serde(default)]
        status: ItemStatus,
        /// Prompt given to the sub-agent.
        #[serde(default)]
        prompt: Option<String>,
    },
    /// Sub-agent lifecycle marker.
    SubAgentActivity {
        /// Item id.
        id: String,
    },
    /// A web search.
    WebSearch {
        /// Item id.
        id: String,
        /// Query (may be empty on start).
        #[serde(default)]
        query: String,
        /// `{"type": "search" | "openPage" | "findInPage" | "other", ...}`.
        #[serde(default)]
        action: Option<Value>,
        /// Result entries.
        #[serde(default)]
        results: Option<Vec<Value>>,
    },
    /// An image the agent viewed.
    ImageView {
        /// Item id.
        id: String,
        /// Path.
        #[serde(default)]
        path: String,
    },
    /// Context was compacted.
    ContextCompaction {
        /// Item id.
        id: String,
    },
    /// Hook-injected prompt.
    HookPrompt {
        /// Item id.
        id: String,
    },
    /// A sleep.
    Sleep {
        /// Item id.
        id: String,
    },
    /// Review mode entered.
    EnteredReviewMode {
        /// Item id.
        id: String,
    },
    /// Review mode exited.
    ExitedReviewMode {
        /// Item id.
        id: String,
    },
    /// Output of a function call (history replay only).
    FunctionCallOutput {
        /// Item id.
        id: String,
    },
    /// An item type this client does not know.
    #[serde(other)]
    Other,
}

impl ThreadItem {
    /// The item id, `None` for [`ThreadItem::Other`].
    #[must_use]
    pub fn id(&self) -> Option<&str> {
        match self {
            Self::UserMessage { id, .. }
            | Self::AgentMessage { id, .. }
            | Self::Plan { id, .. }
            | Self::Reasoning { id, .. }
            | Self::CommandExecution { id, .. }
            | Self::FileChange { id, .. }
            | Self::McpToolCall { id, .. }
            | Self::DynamicToolCall { id, .. }
            | Self::CollabAgentToolCall { id, .. }
            | Self::SubAgentActivity { id }
            | Self::WebSearch { id, .. }
            | Self::ImageView { id, .. }
            | Self::ContextCompaction { id }
            | Self::HookPrompt { id }
            | Self::Sleep { id }
            | Self::EnteredReviewMode { id }
            | Self::ExitedReviewMode { id }
            | Self::FunctionCallOutput { id } => Some(id),
            Self::Other => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn decodes_command_execution_and_ignores_extras() {
        let item: ThreadItem = serde_json::from_value(json!({
            "type": "commandExecution", "id": "e1", "pluginId": null, "command": "ls",
            "cwd": "/w", "processId": "1", "source": "agent", "status": "completed",
            "commandActions": [], "aggregatedOutput": "a\n", "exitCode": 0, "durationMs": 3
        }))
        .unwrap();
        assert!(matches!(
            item,
            ThreadItem::CommandExecution {
                status: ItemStatus::Completed,
                exit_code: Some(0),
                ..
            }
        ));
        assert_eq!(item.id(), Some("e1"));
    }

    #[test]
    fn unknown_type_is_other() {
        let item: ThreadItem =
            serde_json::from_value(json!({"type": "holographicProjection", "id": "x"})).unwrap();
        assert!(matches!(item, ThreadItem::Other));
        assert_eq!(item.id(), None);
    }

    #[test]
    fn unknown_status_is_other() {
        let item: ThreadItem = serde_json::from_value(
            json!({"type": "fileChange", "id": "f", "changes": [], "status": "teleported"}),
        )
        .unwrap();
        assert!(matches!(
            item,
            ThreadItem::FileChange {
                status: ItemStatus::Other,
                ..
            }
        ));
    }
}
