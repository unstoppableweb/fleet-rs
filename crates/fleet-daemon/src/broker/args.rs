//! Tool arguments: serde for parsing, schemars for the JSON Schemas models see.
//!
//! Doc comments on fields become the schema `description`s, so they are
//! written for the model that calls the tool. Both the Claude spellings
//! (`prompt`, `description`) and the Codex ones (`message`, `task_name`) are
//! accepted for the same field; only the first is advertised in the schema.
//! Unknown extra fields are ignored (models invent them), but known ones are
//! validated strictly.

use std::str::FromStr;

use compact_str::CompactString;
use fleet_core::model::{HarnessKind, InterruptionCause, PermissionMode};
use schemars::JsonSchema;
use serde::Deserialize;
use serde::de::DeserializeOwned;

use super::error::ToolError;

/// Longest `description`, in characters.
pub(crate) const MAX_TITLE_CHARS: usize = 80;
/// Most rows one listing call returns.
pub(crate) const MAX_LIST_ROWS: u32 = 50;
/// Rows a listing returns without `limit`.
pub(crate) const DEFAULT_LIST_ROWS: u32 = 20;
/// Largest page of `fleet_delegate_output`, in bytes (Codex's tool result
/// limit; the smallest of the consumers).
pub(crate) const MAX_OUTPUT_PAGE: u32 = 64 * 1024;
/// Smallest page of `fleet_delegate_output`, in bytes.
pub(crate) const MIN_OUTPUT_PAGE: u32 = 4;

/// Parses a tool's arguments object (`null` counts as `{}`).
pub(crate) fn parse<T: DeserializeOwned>(args: serde_json::Value) -> Result<T, ToolError> {
    let args = if args.is_null() {
        serde_json::json!({})
    } else {
        args
    };
    serde_json::from_value(args).map_err(|e| ToolError::invalid(format!("invalid arguments: {e}")))
}

/// Parses a typed id argument.
pub(crate) fn parse_id<T: FromStr>(text: &str, what: &str) -> Result<T, ToolError> {
    text.trim()
        .parse()
        .map_err(|_| ToolError::invalid(format!("`{what}` is not a valid id: {text:?}")))
}

/// Trims `text` and rejects empty prompts and ones over `max` bytes (the
/// `max_prompt_bytes` limit in force).
pub(crate) fn prompt_text(text: &str, field: &str, max: usize) -> Result<String, ToolError> {
    let text = text.trim();
    if text.is_empty() {
        return Err(ToolError::invalid(format!("`{field}` must not be empty")));
    }
    if text.len() > max {
        return Err(ToolError::invalid(format!(
            "`{field}` is {} bytes; the limit is {max}",
            text.len()
        )));
    }
    Ok(text.to_owned())
}

/// Read the current session's worktree base; scope is bound by the host.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct GetBaseArgs {}

/// Change the current session's tracked base; scope is bound by the host.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SetBaseArgs {
    /// Existing ref to track. Supply this or clear=true; null alone never clears.
    pub base_branch: Option<String>,
    /// Remove the tracked override and use the project default. Not with `base_branch`.
    pub clear: Option<bool>,
}

impl SetBaseArgs {
    pub(super) fn branch(self) -> Result<Option<CompactString>, ToolError> {
        match (self.base_branch, self.clear.unwrap_or(false)) {
            (Some(branch), false) if !branch.trim().is_empty() => Ok(Some(branch.into())),
            (None, true) => Ok(None),
            _ => Err(ToolError::invalid(
                "provide a nonempty base_branch or clear=true, not both",
            )),
        }
    }
}

/// Agent family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum HarnessArg {
    Claude,
    Codex,
    Acp,
    Fake,
}

impl From<HarnessArg> for HarnessKind {
    fn from(h: HarnessArg) -> Self {
        match h {
            HarnessArg::Claude => Self::Claude,
            HarnessArg::Codex => Self::Codex,
            HarnessArg::Acp => Self::Acp,
            HarnessArg::Fake => Self::Fake,
        }
    }
}

/// Autonomy level, lowest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PermissionArg {
    Plan,
    Ask,
    AcceptEdits,
    FullAccess,
}

impl From<PermissionArg> for PermissionMode {
    fn from(p: PermissionArg) -> Self {
        match p {
            PermissionArg::Plan => Self::Plan,
            PermissionArg::Ask => Self::Ask,
            PermissionArg::AcceptEdits => Self::AcceptEdits,
            PermissionArg::FullAccess => Self::FullAccess,
        }
    }
}

/// Why a session was interrupted. A local enum: the core one decodes any
/// unknown text as `unknown`, which a filter must refuse instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum InterruptionCauseArg {
    Shutdown,
    Crash,
    UsageLimit,
}

impl From<InterruptionCauseArg> for InterruptionCause {
    fn from(c: InterruptionCauseArg) -> Self {
        match c {
            InterruptionCauseArg::Shutdown => Self::Shutdown,
            InterruptionCauseArg::Crash => Self::Crash,
            InterruptionCauseArg::UsageLimit => Self::UsageLimit,
        }
    }
}

/// What to do when the tree is at its concurrency limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum IfBusy {
    /// Wait in line; the work starts when a slot frees up.
    #[default]
    Queue,
    /// Fail at once with `capacity_exceeded`.
    Reject,
}

/// `fleet_delegate`.
#[derive(Debug, Deserialize, JsonSchema)]
pub(crate) struct DelegateArgs {
    /// The complete task for the delegate. It starts with an empty
    /// conversation and none of your context, so include everything it needs:
    /// goal, relevant file paths, constraints, and what to report back.
    #[serde(alias = "message")]
    pub(crate) prompt: Option<String>,
    /// Absolute path to a nonblank UTF-8 file in your checkout or the system temp folder.
    /// Without a checkout, use only the temp folder. Fleet passes file text to the
    /// adapter byte for byte. Do not use links, `..` or protected stores.
    pub(crate) prompt_file: Option<String>,
    /// SHA-256 of the file bytes or trimmed inline prompt (64 hex digits, either case).
    pub(crate) expect_prompt_sha256: Option<String>,
    /// Short label for the task (at most 80 characters), shown in completion
    /// notices and in the UI. For a missing or blank label, Fleet uses the first
    /// nonblank line of an inline prompt. For a file, it uses `prompt file ` plus
    /// the first 12 hex digits of the file hash, never the file text.
    #[serde(default, alias = "task_name", alias = "title", alias = "name")]
    pub(crate) description: Option<String>,
    /// Agent family to run the delegate on: `claude`, `codex`, `acp` or
    /// `fake`. Omit to use your own. Which families are available depends on
    /// the daemon; an unavailable one is reported as `route_unavailable`.
    #[serde(default)]
    pub(crate) harness: Option<HarnessArg>,
    /// Which agent within the family (for example an ACP agent id). Omit for
    /// the family default, or for your own agent when `harness` is omitted.
    #[serde(default)]
    pub(crate) agent: Option<String>,
    /// Recognized only to refuse an override of inherited native sign-in.
    #[schemars(skip)]
    pub(crate) endpoint: Option<serde_json::Value>,
    /// Model id for the delegate. Omit to inherit yours when the delegate
    /// runs on your own family, else the family default.
    #[serde(default)]
    pub(crate) model: Option<String>,
    /// Thinking (reasoning) effort for the delegate. The valid levels depend
    /// on the agent family and model: Claude takes `low`, `medium`, `high`,
    /// `xhigh` or `max`; Codex and ACP agents list their own levels per model
    /// (commonly `low`, `medium`, `high`). A level the delegate's agent or
    /// model does not accept is refused with `invalid_request`, naming the
    /// accepted ones, before anything starts. Omit to inherit yours when the
    /// delegate runs on your own agent and model, else the model's default.
    #[serde(default, alias = "effort", alias = "thinking_effort")]
    pub(crate) reasoning_effort: Option<String>,
    /// Where the delegate works: `inherit` (default; shares your checkout, so
    /// concurrent edits can collide), `new` (a fresh git worktree of your
    /// project on its own branch, for isolated edits), `reuse` (take over a
    /// finished, recycled worktree of your project with its warm build output,
    /// on a fresh branch from the base; falls back to a new worktree when none
    /// is recyclable), `none` (your working directory, not bound to a
    /// worktree; inside a fleet-owned checkout it still holds that checkout,
    /// so it is not recycled or reused under the delegate), or a worktree id.
    /// Your own worktree id acts like `inherit`. Any other id must name a
    /// Fleet-created worktree in your project and caps the delegate at `ask`.
    #[serde(default)]
    pub(crate) worktree: Option<String>,
    /// Base ref for `worktree: "new"` or `worktree: "reuse"` (default: the
    /// project's default branch).
    #[serde(default)]
    pub(crate) base_ref: Option<String>,
    /// Autonomy of the delegate: `plan`, `ask`, `accept_edits` or
    /// `full_access`. It can never exceed yours; the default is yours (or the
    /// highest the delegate's agent supports below it). Naming another existing
    /// worktree caps both explicit and inherited modes at `ask`. Check the
    /// returned `permission_mode` and `permission_note` if lowered.
    #[serde(default)]
    pub(crate) permission_mode: Option<PermissionArg>,
    /// `queue` (default): when the tree already runs its maximum number of
    /// delegates, the task waits in a first-in-first-out line and starts when
    /// a slot frees. `reject`: fail at once with `capacity_exceeded`.
    #[serde(default)]
    pub(crate) if_busy: Option<IfBusy>,
}

/// `fleet_delegate_output`.
#[derive(Debug, Deserialize, JsonSchema)]
pub(crate) struct OutputArgs {
    /// The delegate id returned by `fleet_delegate`.
    #[serde(alias = "delegate_id", alias = "delegation_id", alias = "id")]
    pub(crate) delegate: String,
    /// Which run of the delegate to read (1 = the original task, 2 = its first
    /// follow-up, ...). Default: the latest finished one.
    #[serde(default, alias = "result_index")]
    pub(crate) generation: Option<u32>,
    /// Byte offset into the answer to start at (use the previous page's
    /// `next_offset`). Default 0.
    #[serde(default)]
    pub(crate) offset: Option<u64>,
    /// Most bytes of the answer to return, 4 to 65536 (default 65536 minus
    /// room for the envelope).
    #[serde(default)]
    pub(crate) limit: Option<u32>,
}

/// Which delegates `fleet_delegates` lists.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ListFilter {
    /// Every delegate.
    #[default]
    All,
    /// Only queued or still-running ones.
    Active,
    /// Inspection-only outcomes by child and generation.
    Delivery,
}

/// `fleet_delegates`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
pub(crate) struct DelegatesArgs {
    /// List the direct delegates of this delegate instead of yours (it must
    /// be one of your descendants). When delegates exhaust capacity retries,
    /// use the failed delegate ID for `under`.
    #[serde(default, alias = "under_delegation_id")]
    pub(crate) under: Option<String>,
    /// `all` (default), `active` (queued or running), or `delivery` (inspect exact delivery outcomes).
    #[serde(default)]
    pub(crate) status: Option<ListFilter>,
    /// Rows per call, 1 to 50 (default 20).
    #[serde(default)]
    pub(crate) limit: Option<u32>,
    /// `next_cursor` of the previous call.
    #[serde(default)]
    pub(crate) cursor: Option<String>,
}

/// What `fleet_delegate_message` does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MessageOp {
    /// Give the delegate a new task (a new run). If it is idle this starts
    /// the next run now; if it is working the message waits and starts the
    /// next run when the current one ends.
    #[default]
    FollowUp,
    /// Inject guidance into the run in progress, if the delegate's agent
    /// supports that; otherwise it is queued like a follow-up.
    Steer,
}

/// `fleet_delegate_message`.
#[derive(Debug, Deserialize, JsonSchema)]
pub(crate) struct MessageArgs {
    /// The delegate id returned by `fleet_delegate`.
    #[serde(alias = "delegate_id", alias = "delegation_id", alias = "id")]
    pub(crate) delegate: String,
    /// The message or new task for the delegate.
    #[serde(alias = "prompt", alias = "text")]
    pub(crate) message: String,
    /// `follow_up` (default) or `steer`.
    #[serde(default, alias = "mode")]
    pub(crate) operation: Option<MessageOp>,
    /// `queue` (default) or `reject`: what to do when starting a new run
    /// would exceed the tree's concurrency limit.
    #[serde(default)]
    pub(crate) if_busy: Option<IfBusy>,
    /// Switch the delegate to this model from its next run on (it keeps its
    /// conversation). Omit to leave its model unchanged.
    #[serde(default)]
    pub(crate) model: Option<String>,
    /// Change the delegate's thinking (reasoning) effort from its next run
    /// on. The valid levels depend on its agent family and model: Claude
    /// takes `low`, `medium`, `high`, `xhigh` or `max`; Codex and ACP agents
    /// list their own per model. An unaccepted level is refused with
    /// `invalid_request`, naming the accepted ones, and nothing is sent. Omit
    /// to leave its effort unchanged.
    #[serde(default, alias = "effort", alias = "thinking_effort")]
    pub(crate) reasoning_effort: Option<String>,
}

/// How far `fleet_delegate_stop` reaches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ScopeArg {
    /// Only this delegate; the delegates it started keep running.
    #[default]
    Session,
    /// This delegate and everything below it.
    Tree,
}

/// `fleet_delegate_stop`.
#[derive(Debug, Deserialize, JsonSchema)]
pub(crate) struct StopArgs {
    /// The delegate id returned by `fleet_delegate`.
    #[serde(alias = "delegate_id", alias = "delegation_id", alias = "id")]
    pub(crate) delegate: String,
    /// `session` (default): stop only this delegate, its own delegates keep
    /// running. `tree`: stop it and all its descendants.
    #[serde(default)]
    pub(crate) scope: Option<ScopeArg>,
}

/// `fleet_send_message`.
#[derive(Debug, Deserialize, JsonSchema)]
pub(crate) struct SendArgs {
    /// Id of the session to message (from `fleet_sessions`). It must be in
    /// your project, and not yourself.
    #[serde(alias = "session", alias = "target", alias = "session_id")]
    pub(crate) to: String,
    /// The message. The recipient sees it as a message from you.
    #[serde(alias = "text", alias = "prompt")]
    pub(crate) message: String,
    /// Wake a parked top-level recipient now (default true); `false` holds the message.
    #[serde(default)]
    pub(crate) wake: Option<bool>,
    /// Queue behind a busy recipient's turn instead of steering it. Default false.
    #[serde(default)]
    pub(crate) next_turn: bool,
}

/// Which sessions `fleet_sessions` lists.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SessionsScope {
    /// Every visible session of your project.
    #[default]
    Project,
    /// Only the sessions of your own delegation tree.
    Tree,
    /// Only your direct delegates.
    Children,
}

/// `fleet_sessions`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
pub(crate) struct SessionsArgs {
    /// `project` (default), `tree` (your delegation tree) or `children`.
    #[serde(default)]
    pub(crate) scope: Option<SessionsScope>,
    /// Only sessions whose title contains this text (case-insensitive).
    #[serde(default, alias = "query", alias = "title")]
    pub(crate) title_contains: Option<String>,
    /// When true, only sessions interrupted by a daemon shutdown, a crash or
    /// a usage limit.
    #[serde(default)]
    pub(crate) interrupted: Option<bool>,
    /// Only interrupted sessions with this cause: `shutdown`, `crash` or
    /// `usage_limit` (implies `interrupted`).
    #[serde(default)]
    pub(crate) interrupted_cause: Option<InterruptionCauseArg>,
    /// Rows per call, 1 to 50 (default 20).
    #[serde(default)]
    pub(crate) limit: Option<u32>,
    /// `next_cursor` of the previous call.
    #[serde(default)]
    pub(crate) cursor: Option<String>,
}

/// A model id or effort level as the caller meant it: trimmed, with blank
/// counting as not given.
pub(crate) fn setting(value: Option<&str>) -> Option<CompactString> {
    value
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(CompactString::from)
}

/// Row count for a listing call.
pub(crate) fn list_limit(limit: Option<u32>) -> u32 {
    limit.unwrap_or(DEFAULT_LIST_ROWS).clamp(1, MAX_LIST_ROWS)
}

/// Largest `fleet_send_focused_response` text, in bytes, after trimming.
pub(crate) const MAX_FOCUSED_RESPONSE_BYTES: usize = 32 * 1024;

/// `fleet_send_focused_response`.
#[derive(Debug, Deserialize, JsonSchema)]
pub(crate) struct FocusedResponseArgs {
    /// What the person must see, in Markdown: 1 to 32 KiB after trimming.
    #[serde(alias = "message", alias = "response")]
    pub(crate) text: String,
}

/// Durable usage for one session visible to the caller.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionUsageArgs {
    /// Target session. Omit to read your own usage.
    pub session: Option<String>,
    /// Cursor from the preceding usage page.
    pub cursor: Option<String>,
    /// Maximum turns to return. Default 100, maximum 500.
    pub limit: Option<u32>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn both_argument_spellings_parse() {
        let claude: DelegateArgs =
            parse(json!({"prompt": "do x", "description": "x", "model": "haiku"})).unwrap();
        let codex: DelegateArgs =
            parse(json!({"message": "do x", "task_name": "x", "extra": 1})).unwrap();
        assert_eq!(claude.prompt, codex.prompt);
        assert_eq!(claude.description, codex.description);
        let msg: MessageArgs = parse(json!({"id": "ses_x", "text": "go"})).unwrap();
        assert_eq!(
            (msg.delegate.as_str(), msg.message.as_str()),
            ("ses_x", "go")
        );
    }

    #[test]
    fn effort_is_accepted_under_the_names_models_guess() {
        for key in ["reasoning_effort", "effort", "thinking_effort"] {
            let a: DelegateArgs = parse(json!({"prompt": "x", key: "high"})).unwrap();
            assert_eq!(a.reasoning_effort.as_deref(), Some("high"), "{key}");
            let m: MessageArgs =
                parse(json!({"delegate": "ses_x", "message": "go", "model": "m", key: "low"}))
                    .unwrap();
            assert_eq!(m.reasoning_effort.as_deref(), Some("low"), "{key}");
            assert_eq!(m.model.as_deref(), Some("m"));
        }
        let none: MessageArgs = parse(json!({"delegate": "ses_x", "message": "go"})).unwrap();
        assert_eq!((none.model, none.reasoning_effort), (None, None));
        assert_eq!(setting(Some("  high ")).as_deref(), Some("high"));
        assert_eq!(setting(Some("  ")), None);
        assert_eq!(setting(None), None);
    }

    #[test]
    fn null_arguments_are_an_empty_object() {
        let a: DelegatesArgs = parse(serde_json::Value::Null).unwrap();
        assert!(a.under.is_none());
        assert!(parse::<DelegateArgs>(serde_json::Value::Null).is_ok());
    }

    #[test]
    fn fleet_sessions_interrupted_filter_is_optional_boolean() {
        let omitted: SessionsArgs = parse(json!({})).unwrap();
        assert_eq!(omitted.interrupted, None);

        let filtered: SessionsArgs = parse(json!({ "interrupted": true })).unwrap();
        assert_eq!(filtered.interrupted, Some(true));
    }

    #[test]
    fn prompts_are_validated() {
        let max = 64 * 1024;
        assert!(prompt_text("   ", "prompt", max).is_err());
        assert!(prompt_text(&"x".repeat(max + 1), "prompt", max).is_err());
        assert!(prompt_text(&"x".repeat(max), "prompt", max).is_ok());
        assert_eq!(prompt_text("  hi \n", "prompt", max).unwrap(), "hi");
        assert_eq!(
            prompt_text("hello", "message", 4).unwrap_err().message,
            "`message` is 5 bytes; the limit is 4"
        );
        assert_eq!(list_limit(None), DEFAULT_LIST_ROWS);
        assert_eq!(list_limit(Some(0)), 1);
        assert_eq!(list_limit(Some(9999)), MAX_LIST_ROWS);
    }

    #[test]
    fn enums_reject_unknown_values() {
        let err = parse::<DelegateArgs>(json!({"prompt": "x", "if_busy": "maybe"})).unwrap_err();
        assert_eq!(err.code, "invalid_request");
        let ok: DelegateArgs =
            parse(json!({"prompt": "x", "permission_mode": "accept_edits", "harness": "codex"}))
                .unwrap();
        assert_eq!(
            PermissionMode::from(ok.permission_mode.unwrap()),
            PermissionMode::AcceptEdits
        );
        assert_eq!(HarnessKind::from(ok.harness.unwrap()), HarnessKind::Codex);
    }
}
