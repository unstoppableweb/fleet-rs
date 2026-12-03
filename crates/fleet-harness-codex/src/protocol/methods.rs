//! Method names this adapter depends on, plus the exhaustive classification
//! of every server notification / request the pinned schema defines.
//!
//! The pinned list (`tests/data/codex-0.164.0-methods.json`) is a copy of the
//! method names in `references/codex-app-server-schema`. The tests assert:
//!
//! 1. every method we *send* exists in the list;
//! 2. every notification / server request in the list is classified here
//!    (handled, deliberately ignored, or connection-level) so a codex upgrade
//!    that adds one fails a test instead of silently dropping data;
//! 3. when the schema directory is present, the list still matches it.

/// Client → server requests.
pub mod client {
    /// Handshake request.
    pub const INITIALIZE: &str = "initialize";
    /// Handshake completion (a notification, not a request).
    pub const INITIALIZED: &str = "initialized";
    /// Create a thread.
    pub const THREAD_START: &str = "thread/start";
    /// Reattach to a persisted thread.
    pub const THREAD_RESUME: &str = "thread/resume";
    /// Branch a thread.
    pub const THREAD_FORK: &str = "thread/fork";
    /// Read the current thread and its turns.
    pub const THREAD_READ: &str = "thread/read";
    /// Stop receiving a thread's events (the thread stays resumable).
    pub const THREAD_UNSUBSCRIBE: &str = "thread/unsubscribe";
    /// Archive a thread's rollout.
    pub const THREAD_ARCHIVE: &str = "thread/archive";
    /// Undo an archive.
    pub const THREAD_UNARCHIVE: &str = "thread/unarchive";
    /// Append raw Responses API items to a thread's history (the capability
    /// transition replays a conversation into a fresh thread with it).
    pub const THREAD_INJECT_ITEMS: &str = "thread/inject_items";
    /// Start a turn.
    pub const TURN_START: &str = "turn/start";
    /// Compact a thread's history in place; the server runs it as a turn.
    pub const THREAD_COMPACT_START: &str = "thread/compact/start";
    /// Inject input into the running turn.
    pub const TURN_STEER: &str = "turn/steer";
    /// Interrupt the running turn.
    pub const TURN_INTERRUPT: &str = "turn/interrupt";
    /// Read the effective configuration (ambient MCP server discovery).
    pub const CONFIG_READ: &str = "config/read";
    /// List the models the account can use (the model picker).
    pub const MODEL_LIST: &str = "model/list";
    /// List the skills a working directory sees (the composer's `$` menu).
    pub const SKILLS_LIST: &str = "skills/list";

    /// Every request method this crate may send.
    pub const USED_REQUESTS: &[&str] = &[
        INITIALIZE,
        MODEL_LIST,
        THREAD_START,
        THREAD_RESUME,
        THREAD_FORK,
        THREAD_READ,
        THREAD_UNSUBSCRIBE,
        THREAD_ARCHIVE,
        THREAD_UNARCHIVE,
        THREAD_INJECT_ITEMS,
        TURN_START,
        THREAD_COMPACT_START,
        TURN_STEER,
        TURN_INTERRUPT,
        CONFIG_READ,
        SKILLS_LIST,
    ];

    /// Every client notification this crate may send.
    pub const USED_NOTIFICATIONS: &[&str] = &[INITIALIZED];
}

/// Server → client requests.
pub mod server_request {
    /// Approval to run a command.
    pub const COMMAND_APPROVAL: &str = "item/commandExecution/requestApproval";
    /// Approval to apply file changes.
    pub const FILE_CHANGE_APPROVAL: &str = "item/fileChange/requestApproval";
    /// Approval to widen permissions.
    pub const PERMISSIONS_APPROVAL: &str = "item/permissions/requestApproval";
    /// Questions for the user.
    pub const USER_INPUT: &str = "item/tool/requestUserInput";
    /// MCP elicitation (tool-call approval or form).
    pub const MCP_ELICITATION: &str = "mcpServer/elicitation/request";
    /// Dynamic (client-served) tool call.
    pub const DYNAMIC_TOOL_CALL: &str = "item/tool/call";
    /// Legacy command approval.
    pub const LEGACY_EXEC_APPROVAL: &str = "execCommandApproval";
    /// Legacy patch approval.
    pub const LEGACY_PATCH_APPROVAL: &str = "applyPatchApproval";
    /// Token refresh (we never hold `ChatGPT` auth; always answered with an error).
    pub const AUTH_TOKENS_REFRESH: &str = "account/chatgptAuthTokens/refresh";
    /// Attestation (always answered with an error).
    pub const ATTESTATION: &str = "attestation/generate";

    /// Every server request in the pinned schema.
    pub const ALL: &[&str] = &[
        COMMAND_APPROVAL,
        FILE_CHANGE_APPROVAL,
        PERMISSIONS_APPROVAL,
        USER_INPUT,
        MCP_ELICITATION,
        DYNAMIC_TOOL_CALL,
        LEGACY_EXEC_APPROVAL,
        LEGACY_PATCH_APPROVAL,
        AUTH_TOKENS_REFRESH,
        ATTESTATION,
    ];
}

/// Server → client notifications.
pub mod notification {
    /// A turn began.
    pub const TURN_STARTED: &str = "turn/started";
    /// A turn ended: the only authoritative terminal signal.
    pub const TURN_COMPLETED: &str = "turn/completed";
    /// An item began.
    pub const ITEM_STARTED: &str = "item/started";
    /// An item finished (carries the complete entity).
    pub const ITEM_COMPLETED: &str = "item/completed";
    /// Assistant text delta.
    pub const AGENT_MESSAGE_DELTA: &str = "item/agentMessage/delta";
    /// Reasoning summary text delta.
    pub const REASONING_SUMMARY_DELTA: &str = "item/reasoning/summaryTextDelta";
    /// A new reasoning summary part began.
    pub const REASONING_SUMMARY_PART_ADDED: &str = "item/reasoning/summaryPartAdded";
    /// Raw reasoning text delta.
    pub const REASONING_TEXT_DELTA: &str = "item/reasoning/textDelta";
    /// Command output delta.
    pub const COMMAND_OUTPUT_DELTA: &str = "item/commandExecution/outputDelta";
    /// File-change output delta.
    pub const FILE_CHANGE_OUTPUT_DELTA: &str = "item/fileChange/outputDelta";
    /// File-change patch refreshed.
    pub const FILE_CHANGE_PATCH_UPDATED: &str = "item/fileChange/patchUpdated";
    /// MCP tool progress message.
    pub const MCP_TOOL_PROGRESS: &str = "item/mcpToolCall/progress";
    /// Plan / todo list update.
    pub const TURN_PLAN_UPDATED: &str = "turn/plan/updated";
    /// Token usage snapshot.
    pub const TOKEN_USAGE_UPDATED: &str = "thread/tokenUsage/updated";
    /// A server request was settled without (or after) our answer.
    pub const SERVER_REQUEST_RESOLVED: &str = "serverRequest/resolved";
    /// Error (possibly retried by the server).
    pub const ERROR: &str = "error";
    /// Warning.
    pub const WARNING: &str = "warning";
    /// Guardian (auto-review) warning.
    pub const GUARDIAN_WARNING: &str = "guardianWarning";
    /// The server unloaded the thread.
    pub const THREAD_CLOSED: &str = "thread/closed";
    /// Context was compacted.
    pub const THREAD_COMPACTED: &str = "thread/compacted";
    /// The model was rerouted.
    pub const MODEL_REROUTED: &str = "model/rerouted";
    /// Deprecation notice.
    pub const DEPRECATION_NOTICE: &str = "deprecationNotice";
    /// Watched skill files changed. Connection-level (no thread id, no
    /// params): an invalidation signal for every thread's skill list, handled
    /// by the connection reader, never routed to a thread.
    pub const SKILLS_CHANGED: &str = "skills/changed";
}

/// How the adapter treats a server notification method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationClass {
    /// Decoded and normalized into events.
    Handled,
    /// Known and deliberately not surfaced (redundant, out of scope, or
    /// connection-level rather than per-thread).
    Ignored,
    /// Not in the pinned schema: reported as `Notice{Debug, "unknown_message"}`.
    Unknown,
}

/// Classifies a server notification method. Exhaustive over the pinned
/// schema; see the module docs.
#[must_use]
pub fn classify_notification(method: &str) -> NotificationClass {
    use NotificationClass::{Handled, Ignored, Unknown};
    match method {
        notification::TURN_STARTED
        | notification::TURN_COMPLETED
        | notification::ITEM_STARTED
        | notification::ITEM_COMPLETED
        | notification::AGENT_MESSAGE_DELTA
        | notification::REASONING_SUMMARY_DELTA
        | notification::REASONING_SUMMARY_PART_ADDED
        | notification::REASONING_TEXT_DELTA
        | notification::COMMAND_OUTPUT_DELTA
        | notification::FILE_CHANGE_OUTPUT_DELTA
        | notification::FILE_CHANGE_PATCH_UPDATED
        | notification::MCP_TOOL_PROGRESS
        | notification::TURN_PLAN_UPDATED
        | notification::TOKEN_USAGE_UPDATED
        | notification::SERVER_REQUEST_RESOLVED
        | notification::ERROR
        | notification::WARNING
        | notification::GUARDIAN_WARNING
        | notification::THREAD_CLOSED
        | notification::THREAD_COMPACTED
        | notification::MODEL_REROUTED
        | notification::DEPRECATION_NOTICE
        | notification::SKILLS_CHANGED => Handled,
        // Known, intentionally not surfaced.
        "account/gatewayOAuth/changed"
        | "account/login/completed"
        | "account/rateLimits/updated"
        | "account/updated"
        | "app/list/updated"
        | "autoApprovalReview/strictReviewRequired"
        | "command/exec/outputDelta"
        | "configWarning"
        | "externalAgentConfig/import/completed"
        | "externalAgentConfig/import/progress"
        | "fs/changed"
        | "fuzzyFileSearch/sessionCompleted"
        | "fuzzyFileSearch/sessionUpdated"
        | "hook/completed"
        | "hook/started"
        | "item/autoApprovalReview/completed"
        | "item/autoApprovalReview/started"
        | "item/commandExecution/terminalInteraction"
        // Proposed-plan text deltas are high-rate; the completed `plan` item
        // carries the full text.
        | "item/plan/delta"
        | "mcpServer/event/stream/notification"
        | "mcpServer/oauthLogin/completed"
        | "mcpServer/startupStatus/updated"
        | "model/safetyBuffering/updated"
        | "model/verification"
        | "modelProvider/authRecoveryCompleted"
        | "modelProvider/authRecoveryStarted"
        | "process/exited"
        | "process/outputDelta"
        | "project/changed"
        | "remoteControl/status/changed"
        | "thread/archived"
        | "thread/attachment/updated"
        | "thread/deleted"
        | "thread/environment/connected"
        | "thread/environment/disconnected"
        | "thread/goal/cleared"
        | "thread/goal/updated"
        | "thread/name/updated"
        | "thread/prediction/updated"
        | "thread/project/updated"
        | "thread/queue/changed"
        | "thread/readState/changed"
        | "thread/realtime/closed"
        | "thread/realtime/error"
        | "thread/realtime/item/completed"
        | "thread/realtime/item/started"
        | "thread/realtime/item/transcript/delta"
        | "thread/realtime/itemAdded"
        | "thread/realtime/outputAudio/delta"
        | "thread/realtime/sdp"
        | "thread/realtime/started"
        | "thread/realtime/transcript/delta"
        | "thread/realtime/transcript/done"
        | "thread/reverted"
        | "thread/settings/updated"
        | "thread/started"
        | "thread/status/changed"
        | "thread/unarchived"
        | "turn/diff/updated"
        | "turn/moderationMetadata"
        | "windows/worldWritableWarning"
        | "windowsSandbox/setupCompleted" => Ignored,
        _ => Unknown,
    }
}

pub(crate) fn content_free_notification(method: &str) -> bool {
    matches!(
        method,
        "account/updated"
            | "account/rateLimits/updated"
            | notification::SKILLS_CHANGED
            | "thread/archived"
            | notification::THREAD_CLOSED
            | notification::THREAD_COMPACTED
            | "thread/status/changed"
            | notification::TOKEN_USAGE_UPDATED
            | notification::SERVER_REQUEST_RESOLVED
    )
}

/// Offline copy of the method names in the pinned schema.
#[cfg(test)]
pub(crate) const PINNED_METHODS_JSON: &str =
    include_str!("../../tests/data/codex-0.164.0-methods.json");

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::PathBuf;

    use serde::Deserialize;

    use super::*;

    #[derive(Deserialize)]
    struct Pinned {
        client_requests: Vec<String>,
        client_notifications: Vec<String>,
        server_notifications: Vec<String>,
        server_requests: Vec<String>,
    }

    fn pinned() -> Pinned {
        serde_json::from_str(PINNED_METHODS_JSON).unwrap()
    }

    #[test]
    fn every_method_we_send_is_in_the_pinned_list() {
        let p = pinned();
        for m in client::USED_REQUESTS {
            assert!(
                p.client_requests.iter().any(|x| x == m),
                "request {m} not in schema"
            );
        }
        for m in client::USED_NOTIFICATIONS {
            assert!(
                p.client_notifications.iter().any(|x| x == m),
                "client notification {m} not in schema"
            );
        }
    }

    #[test]
    fn every_server_notification_and_request_is_classified() {
        let p = pinned();
        for m in &p.server_notifications {
            assert_ne!(
                classify_notification(m),
                NotificationClass::Unknown,
                "unclassified server notification `{m}`: add it to methods.rs"
            );
        }
        let all: BTreeSet<&str> = server_request::ALL.iter().copied().collect();
        let schema: BTreeSet<&str> = p.server_requests.iter().map(String::as_str).collect();
        assert_eq!(
            all, schema,
            "server request table drifted from the pinned schema"
        );
    }

    #[test]
    fn handled_notifications_exist_in_the_pinned_list() {
        let p = pinned();
        for m in [
            notification::TURN_STARTED,
            notification::TURN_COMPLETED,
            notification::ITEM_STARTED,
            notification::ITEM_COMPLETED,
            notification::AGENT_MESSAGE_DELTA,
            notification::REASONING_SUMMARY_DELTA,
            notification::REASONING_SUMMARY_PART_ADDED,
            notification::REASONING_TEXT_DELTA,
            notification::COMMAND_OUTPUT_DELTA,
            notification::FILE_CHANGE_OUTPUT_DELTA,
            notification::FILE_CHANGE_PATCH_UPDATED,
            notification::MCP_TOOL_PROGRESS,
            notification::TURN_PLAN_UPDATED,
            notification::TOKEN_USAGE_UPDATED,
            notification::SERVER_REQUEST_RESOLVED,
            notification::ERROR,
            notification::WARNING,
            notification::GUARDIAN_WARNING,
            notification::THREAD_CLOSED,
            notification::THREAD_COMPACTED,
            notification::MODEL_REROUTED,
            notification::DEPRECATION_NOTICE,
            notification::SKILLS_CHANGED,
        ] {
            assert!(
                p.server_notifications.iter().any(|x| x == m),
                "notification {m} not in schema"
            );
            assert_eq!(classify_notification(m), NotificationClass::Handled);
        }
        assert_eq!(
            classify_notification("brand/new"),
            NotificationClass::Unknown
        );
    }

    /// Compares the checked-in list with the live schema directory when it is
    /// present (`references/` is gitignored, so skip silently otherwise).
    #[test]
    fn pinned_list_matches_schema_directory_if_present() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../references/codex-app-server-schema");
        if !dir.is_dir() {
            eprintln!("skipping: {} not present", dir.display());
            return;
        }
        let p = pinned();
        let methods_of = |file: &str, definition: Option<&str>| -> BTreeSet<String> {
            let text = std::fs::read_to_string(dir.join(file)).unwrap();
            let mut v: serde_json::Value = serde_json::from_str(&text).unwrap();
            if let Some(def) = definition {
                v = v["definitions"][def].clone();
            }
            v["oneOf"]
                .as_array()
                .unwrap()
                .iter()
                .map(|variant| {
                    variant["properties"]["method"]["enum"][0]
                        .as_str()
                        .unwrap()
                        .to_owned()
                })
                .collect()
        };
        let v2 = "codex_app_server_protocol.v2.schemas.json";
        let cases = [
            (
                "client requests",
                methods_of(v2, Some("ClientRequest")),
                &p.client_requests,
            ),
            (
                "server notifications",
                methods_of(v2, Some("ServerNotification")),
                &p.server_notifications,
            ),
            (
                "server requests",
                methods_of("ServerRequest.json", None),
                &p.server_requests,
            ),
            (
                "client notifications",
                methods_of("ClientNotification.json", None),
                &p.client_notifications,
            ),
        ];
        for (what, live, pinned) in cases {
            let pinned: BTreeSet<String> = pinned.iter().cloned().collect();
            assert_eq!(
                live, pinned,
                "{what}: codex-app-server-schema changed; refresh tests/data/codex-0.164.0-methods.json \
                 and the classification tables in protocol/methods.rs"
            );
        }
    }
}
