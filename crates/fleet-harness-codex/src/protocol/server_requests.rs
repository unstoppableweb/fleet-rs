//! Server → client requests (approvals, questions, dynamic tool calls),
//! decoded leniently, plus builders for the exact reply payloads.

use serde::Deserialize;
use serde_json::{Value, json};

use super::envelope::RpcError;
use super::methods::server_request as m;

/// `item/commandExecution/requestApproval` params.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandApproval {
    pub additional_permissions: Option<Value>,
    pub environment_id: Option<String>,
    /// Thread.
    pub thread_id: String,
    /// Turn.
    #[serde(default)]
    pub turn_id: Option<String>,
    /// The command-execution item being gated.
    #[serde(default)]
    pub item_id: String,
    /// Command line.
    #[serde(default)]
    pub command: Option<String>,
    /// Working directory.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Why approval is needed.
    #[serde(default)]
    pub reason: Option<String>,
    /// `command` or `writeStdin`.
    #[serde(default)]
    pub kind: Option<String>,
    /// Set when the approval gates a managed-network connection rather than
    /// (only) a command.
    #[serde(default)]
    pub network_approval_context: Option<NetworkApprovalContext>,
}

/// Which host and protocol a network approval would open.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkApprovalContext {
    /// Destination host.
    #[serde(default)]
    pub host: String,
    /// `http`, `https`, `socks5Tcp` or `socks5Udp`.
    #[serde(default)]
    pub protocol: String,
}

impl NetworkApprovalContext {
    /// A one-line description for the approval title.
    #[must_use]
    pub fn describe(&self) -> String {
        let scheme = match self.protocol.as_str() {
            "http" | "https" => self.protocol.as_str(),
            "socks5Tcp" => "tcp (socks5)",
            "socks5Udp" => "udp (socks5)",
            other => other,
        };
        format!("{scheme}://{}", self.host)
    }
}

/// `item/fileChange/requestApproval` params.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileChangeApproval {
    /// Thread.
    pub thread_id: String,
    /// Turn.
    #[serde(default)]
    pub turn_id: Option<String>,
    /// The file-change item being gated.
    #[serde(default)]
    pub item_id: String,
    /// Why approval is needed.
    #[serde(default)]
    pub reason: Option<String>,
    /// Directory the approval would cover.
    #[serde(default)]
    pub grant_root: Option<String>,
}

/// `item/permissions/requestApproval` params.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionsApproval {
    pub cwd: Option<String>,
    pub environment_id: Option<String>,
    /// Thread.
    pub thread_id: String,
    /// Turn.
    #[serde(default)]
    pub turn_id: Option<String>,
    /// Item.
    #[serde(default)]
    pub item_id: String,
    /// Why.
    #[serde(default)]
    pub reason: Option<String>,
    /// The requested permission profile (echoed back when granted).
    #[serde(default)]
    pub permissions: Value,
}

/// An option of a question.
#[derive(Debug, Clone, Deserialize)]
pub struct QuestionOption {
    /// Label (also the answer value).
    #[serde(default)]
    pub label: String,
    /// What picking it means.
    #[serde(default)]
    pub description: String,
}

/// One question of `item/tool/requestUserInput`.
#[derive(Debug, Clone, Deserialize)]
pub struct Question {
    /// Question id (key of the answer map).
    pub id: String,
    /// Short header.
    #[serde(default)]
    pub header: String,
    /// Question text.
    #[serde(default)]
    pub question: String,
    /// Selectable options.
    #[serde(default)]
    pub options: Option<Vec<QuestionOption>>,
    /// A typed answer is accepted besides the options.
    #[serde(default, rename = "isOther")]
    pub is_other: bool,
    /// The answer is a secret (typed masked, never shown in clear).
    #[serde(default, rename = "isSecret")]
    pub is_secret: bool,
}

/// `item/tool/requestUserInput` params.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserInputRequest {
    /// Thread.
    pub thread_id: String,
    /// Turn.
    #[serde(default)]
    pub turn_id: Option<String>,
    /// Item.
    #[serde(default)]
    pub item_id: String,
    /// The questions.
    #[serde(default)]
    pub questions: Vec<Question>,
}

/// `mcpServer/elicitation/request` params.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpElicitation {
    /// Thread.
    pub thread_id: String,
    /// Turn.
    #[serde(default)]
    pub turn_id: Option<String>,
    /// Server asking.
    #[serde(default)]
    pub server_name: String,
    /// Message shown to the user.
    #[serde(default)]
    pub message: String,
    /// `_meta` (carries `codex_approval_kind` for tool-call approvals).
    #[serde(default, rename = "_meta")]
    pub meta: Option<Value>,
}

impl McpElicitation {
    /// Whether this is Codex asking permission to call an MCP tool (as opposed
    /// to a genuine form elicitation).
    #[must_use]
    pub fn is_tool_call_approval(&self) -> bool {
        self.meta
            .as_ref()
            .and_then(|m| m.get("codex_approval_kind"))
            .and_then(Value::as_str)
            == Some("mcp_tool_call")
    }
}

/// `item/tool/call` params.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicToolCall {
    /// Thread.
    pub thread_id: String,
    /// Turn.
    #[serde(default)]
    pub turn_id: Option<String>,
    /// Call id (equals the `dynamicToolCall` item id).
    #[serde(default)]
    pub call_id: String,
    /// Optional namespace.
    #[serde(default)]
    pub namespace: Option<String>,
    /// Tool name.
    pub tool: String,
    /// Arguments.
    #[serde(default)]
    pub arguments: Value,
}

/// Legacy `execCommandApproval` params.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyExecApproval {
    /// Thread (named `conversationId` on the wire).
    pub conversation_id: String,
    /// Call id.
    #[serde(default)]
    pub call_id: String,
    /// Argv.
    #[serde(default)]
    pub command: Vec<String>,
    /// Cwd.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Why.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Legacy `applyPatchApproval` params.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyPatchApproval {
    #[serde(default)]
    pub file_changes: std::collections::BTreeMap<String, Value>,
    pub grant_root: Option<String>,
    /// Thread (named `conversationId` on the wire).
    pub conversation_id: String,
    /// Call id.
    #[serde(default)]
    pub call_id: String,
    /// Why.
    #[serde(default)]
    pub reason: Option<String>,
}

/// A decoded server request.
#[derive(Debug, Clone)]
pub enum ServerRequest {
    /// Run a command?
    CommandApproval(CommandApproval),
    /// Apply a patch?
    FileChangeApproval(FileChangeApproval),
    /// Widen permissions?
    PermissionsApproval(PermissionsApproval),
    /// Answer questions.
    UserInput(UserInputRequest),
    /// MCP elicitation.
    McpElicitation(McpElicitation),
    /// Serve a dynamic tool call.
    DynamicToolCall(DynamicToolCall),
    /// Legacy command approval.
    LegacyExecApproval(LegacyExecApproval),
    /// Legacy patch approval.
    LegacyPatchApproval(LegacyPatchApproval),
    /// A request this client does not serve (auth refresh, attestation, or a
    /// method newer than the pinned schema).
    Unsupported {
        /// Method name.
        method: String,
    },
}

impl ServerRequest {
    /// Decodes `params` for `method`. A known method with undecodable params
    /// yields the serde error; callers answer it with a JSON-RPC error.
    pub fn decode(method: &str, params_text: &str) -> Result<Self, serde_json::Error> {
        Ok(match method {
            m::COMMAND_APPROVAL => Self::CommandApproval(serde_json::from_str(params_text)?),
            m::FILE_CHANGE_APPROVAL => Self::FileChangeApproval(serde_json::from_str(params_text)?),
            m::PERMISSIONS_APPROVAL => {
                Self::PermissionsApproval(serde_json::from_str(params_text)?)
            }
            m::USER_INPUT => Self::UserInput(serde_json::from_str(params_text)?),
            m::MCP_ELICITATION => Self::McpElicitation(serde_json::from_str(params_text)?),
            m::DYNAMIC_TOOL_CALL => Self::DynamicToolCall(serde_json::from_str(params_text)?),
            m::LEGACY_EXEC_APPROVAL => Self::LegacyExecApproval(serde_json::from_str(params_text)?),
            m::LEGACY_PATCH_APPROVAL => {
                Self::LegacyPatchApproval(serde_json::from_str(params_text)?)
            }
            other => Self::Unsupported {
                method: other.to_owned(),
            },
        })
    }
}

/// Command / file-change decision strings (`accept`, `acceptForSession`,
/// `decline`, `cancel`) as JSON-RPC results.
#[must_use]
pub fn decision_result(decision: &str) -> Value {
    json!({ "decision": decision })
}

/// Legacy `ReviewDecision` for `execCommandApproval` / `applyPatchApproval`.
#[must_use]
pub fn review_decision_result(decision: &str) -> Value {
    json!({ "decision": decision })
}

/// The reply that denies / declines / answers nothing, for a server request
/// nobody can serve (unknown thread, session gone, unsupported method).
/// Always safe: it never grants anything.
pub fn fail_closed_reply(method: &str) -> Result<Value, RpcError> {
    match method {
        m::COMMAND_APPROVAL | m::FILE_CHANGE_APPROVAL => Ok(decision_result("decline")),
        m::LEGACY_EXEC_APPROVAL | m::LEGACY_PATCH_APPROVAL => Ok(review_decision_result("abort")),
        m::PERMISSIONS_APPROVAL => Ok(json!({ "permissions": {}, "scope": "turn" })),
        m::USER_INPUT => Ok(json!({ "answers": {} })),
        m::MCP_ELICITATION => Ok(json!({ "action": "decline" })),
        m::DYNAMIC_TOOL_CALL => Ok(dynamic_tool_failure("tool unavailable: no active session")),
        other => Err(RpcError::method_not_found(other)),
    }
}

/// The result of a dynamic tool call that failed, with the reason the model
/// reads.
#[must_use]
pub fn dynamic_tool_failure(text: &str) -> Value {
    json!({
        "contentItems": [{ "type": "inputText", "text": text }],
        "success": false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_recorded_command_approval() {
        let text = r#"{"kind":"command","threadId":"t","turnId":"u","itemId":"exec-1","startedAtMs":1,
            "environmentId":"local","reason":"May I?","command":"/bin/bash -lc \"x\"","cwd":"/w",
            "commandActions":[{"type":"unknown","command":"x"}],"proposedExecpolicyAmendment":["a"]}"#;
        match ServerRequest::decode(m::COMMAND_APPROVAL, text).unwrap() {
            ServerRequest::CommandApproval(c) => {
                assert_eq!(c.thread_id, "t");
                assert_eq!(c.item_id, "exec-1");
                assert_eq!(c.reason.as_deref(), Some("May I?"));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn legacy_requests_use_conversation_id() {
        let r = ServerRequest::decode(
            m::LEGACY_EXEC_APPROVAL,
            r#"{"conversationId":"t","callId":"c","command":["ls"],"cwd":"/","parsedCmd":[]}"#,
        )
        .unwrap();
        assert!(matches!(r, ServerRequest::LegacyExecApproval(a) if a.conversation_id == "t"));
    }

    #[test]
    fn unknown_methods_are_unsupported_not_errors() {
        assert!(matches!(
            ServerRequest::decode("brand/new", "{}").unwrap(),
            ServerRequest::Unsupported { .. }
        ));
        assert!(matches!(
            ServerRequest::decode(m::AUTH_TOKENS_REFRESH, "{}").unwrap(),
            ServerRequest::Unsupported { .. }
        ));
    }

    #[test]
    fn elicitation_tool_call_approval_detection() {
        let r = ServerRequest::decode(
            m::MCP_ELICITATION,
            r#"{"serverName":"s","threadId":"t","turnId":null,"mode":"form","message":"ok?",
                "_meta":{"codex_approval_kind":"mcp_tool_call"},"requestedSchema":{}}"#,
        )
        .unwrap();
        assert!(matches!(r, ServerRequest::McpElicitation(e) if e.is_tool_call_approval()));
    }
}
