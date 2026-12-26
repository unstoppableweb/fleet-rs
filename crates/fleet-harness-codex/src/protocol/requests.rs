//! Client → server request parameters and their responses (the subset this
//! adapter uses). Responses decode leniently: unknown fields are ignored and
//! everything we do not read is optional.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;

use fleet_core::TurnId;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `clientInfo` of `initialize`.
#[derive(Debug, Clone, Serialize)]
pub struct ClientInfo {
    /// Machine name.
    pub name: String,
    /// Display title.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Client version.
    pub version: String,
}

/// `capabilities` of `initialize`.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeCapabilities {
    /// Opt into experimental API fields (dynamic tools on `thread/start`).
    pub experimental_api: bool,
    /// Notification methods the server should not send us at all.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub opt_out_notification_methods: Vec<String>,
}

/// `initialize` params.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeParams {
    /// Who we are.
    pub client_info: ClientInfo,
    /// What we support.
    pub capabilities: InitializeCapabilities,
}

/// `initialize` result.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResponse {
    /// Server user agent (contains the codex version).
    #[serde(default)]
    pub user_agent: String,
    /// The `CODEX_HOME` in use.
    #[serde(default)]
    pub codex_home: Option<String>,
}

/// Approval policy (`AskForApproval`, without the `granular` form).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ApprovalPolicy {
    /// Only known-safe commands run without asking.
    Untrusted,
    /// The model decides when to ask; the sandbox is the boundary.
    OnRequest,
    /// Never ask.
    Never,
}

/// Sandbox mode of `thread/start` / `thread/resume`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SandboxMode {
    /// Read-only filesystem.
    ReadOnly,
    /// Writes inside the workspace.
    WorkspaceWrite,
    /// No sandbox.
    DangerFullAccess,
}

/// Per-turn sandbox policy (`turn/start.sandboxPolicy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SandboxPolicy {
    /// Read-only filesystem.
    ReadOnly {
        /// Allow outbound network.
        network_access: bool,
    },
    /// Writes inside the workspace (cwd and temp dirs).
    WorkspaceWrite {
        /// Allow outbound network.
        network_access: bool,
    },
    /// No sandbox.
    DangerFullAccess,
}

/// Thread-scoped configuration overrides (`config` on `thread/start|resume|fork`).
///
/// A flat map of dotted config paths to JSON values. May carry secrets (bearer
/// headers), so `Debug` prints keys only.
#[derive(Clone, Default, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ThreadConfig(pub BTreeMap<String, Value>);

impl ThreadConfig {
    /// Inserts an override.
    pub fn set(&mut self, key: impl Into<String>, value: impl Into<Value>) {
        self.0.insert(key.into(), value.into());
    }

    /// Whether there are no overrides.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for ThreadConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.0.keys()).finish()
    }
}

/// A dynamic (client-served) tool, experimental API.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum DynamicToolSpec {
    /// A plain function tool.
    Function {
        /// Tool name.
        name: String,
        /// Model-facing description.
        description: String,
        /// JSON Schema of the arguments.
        input_schema: Value,
    },
}

/// `thread/start` params.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadStartParams {
    /// Working directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Model id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Approval policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<ApprovalPolicy>,
    /// Who reviews approvals (`user`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approvals_reviewer: Option<&'static str>,
    /// Sandbox mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<SandboxMode>,
    /// Extra developer instructions (appended to the default prompt).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub developer_instructions: Option<String>,
    /// Thread-scoped config overrides.
    #[serde(skip_serializing_if = "ThreadConfig::is_empty")]
    pub config: ThreadConfig,
    /// Dynamic tools (experimental).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dynamic_tools: Option<Vec<DynamicToolSpec>>,
    /// Do not persist a rollout.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ephemeral: Option<bool>,
    /// Plugin roots the thread loads (experimental API). The thread keeps
    /// them across `thread/resume` (verified against codex-cli 0.164.0), but
    /// `thread/resume` and `thread/fork` cannot change them. Only sent when
    /// non-empty.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_capability_roots: Option<Vec<SelectedCapabilityRoot>>,
}

/// One entry of `thread/start.selectedCapabilityRoots`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SelectedCapabilityRoot {
    /// Stable id (fleet uses the root's content id).
    pub id: String,
    /// Where the root lives.
    pub location: CapabilityRootLocation,
}

/// Where a [`SelectedCapabilityRoot`] is resolved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CapabilityRootLocation {
    /// A path owned by an execution environment (`local` = the machine the
    /// app-server runs on).
    Environment {
        /// Environment id.
        environment_id: String,
        /// Absolute path of the root in that environment.
        path: String,
    },
}

impl SelectedCapabilityRoot {
    /// A root on the local environment. `id` is the directory name when it is
    /// valid UTF-8 (fleet's roots are named by content id).
    #[must_use]
    pub fn local(id: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            location: CapabilityRootLocation::Environment {
                environment_id: "local".to_owned(),
                path: path.into(),
            },
        }
    }
}

/// `thread/inject_items` params: raw Responses API items appended to the
/// thread's model-visible history without starting a turn.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadInjectItemsParams {
    /// Target thread.
    pub thread_id: String,
    /// The items, as found in a rollout's `response_item` payloads.
    pub items: Vec<Value>,
}

/// `thread/resume` params.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadResumeParams {
    /// Thread to resume.
    pub thread_id: String,
    /// Do not return the (potentially huge) turn history.
    pub exclude_turns: bool,
    /// Working directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Model id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Explicit provider overrides the provider saved in the conversation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
    /// Approval policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<ApprovalPolicy>,
    /// Who reviews approvals.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approvals_reviewer: Option<&'static str>,
    /// Sandbox mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<SandboxMode>,
    /// Extra developer instructions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub developer_instructions: Option<String>,
    /// Thread-scoped config overrides (not persisted by Codex: resend them).
    #[serde(skip_serializing_if = "ThreadConfig::is_empty")]
    pub config: ThreadConfig,
}

/// `thread/fork` params.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadForkParams {
    /// Thread to fork.
    pub thread_id: String,
    /// Fork after this turn instead of the end.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_turn_id: Option<String>,
    /// Do not return the turn history.
    pub exclude_turns: bool,
    /// Working directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Model id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Provider to use for the fork, rather than its saved provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
    /// Approval policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<ApprovalPolicy>,
    /// Sandbox mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<SandboxMode>,
    /// Extra developer instructions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub developer_instructions: Option<String>,
    /// Thread-scoped config overrides.
    #[serde(skip_serializing_if = "ThreadConfig::is_empty")]
    pub config: ThreadConfig,
}

/// The `thread` object of start/resume/fork results.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadInfo {
    /// Thread id.
    pub id: String,
    /// Provider the thread uses.
    #[serde(default)]
    pub model_provider: Option<String>,
    /// Model the thread uses.
    #[serde(default)]
    pub model: Option<String>,
}

/// Result of `thread/start`, `thread/resume` and `thread/fork`.
#[derive(Debug, Clone, Deserialize)]
pub struct ThreadOpenResponse {
    /// The opened thread.
    pub thread: ThreadInfo,
}

/// `thread/unsubscribe` / `thread/archive` / `thread/unarchive` params.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadIdParams {
    /// Target thread.
    pub thread_id: String,
}

/// A user input item of `turn/start` / `turn/steer`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum UserInput {
    /// Plain text.
    Text {
        /// The text.
        text: String,
        /// Required by the schema; always empty from us.
        text_elements: Vec<Value>,
    },
    /// A file reference.
    Mention {
        /// Display name.
        name: String,
        /// Absolute path.
        path: String,
    },
    /// A local image.
    LocalImage {
        /// Absolute path.
        path: String,
    },
}

impl UserInput {
    /// A text input.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text {
            text: text.into(),
            text_elements: Vec::new(),
        }
    }
}

/// Collaboration mode (`plan` mode needs a model).
#[derive(Debug, Clone, Serialize)]
pub struct CollaborationMode {
    /// `plan` or `default`.
    pub mode: &'static str,
    /// Mode settings.
    pub settings: CollaborationSettings,
}

/// Settings of a [`CollaborationMode`].
#[derive(Debug, Clone, Serialize)]
pub struct CollaborationSettings {
    /// Model id (required by the schema).
    pub model: String,
    /// Reasoning effort (`Settings.reasoning_effort`, optional in the
    /// schema). The mode's settings replace the turn's own, so a plan-mode
    /// turn runs at the effort sent here, not the `effort` of `turn/start`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Developer instructions of the mode (`Settings.developer_instructions`):
    /// sent, they replace Codex's built-in template for it. Fleet sends
    /// Canopy's plan-mode instructions in plan mode and its default-mode ones
    /// when leaving it (see `plan_mode`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub developer_instructions: Option<Cow<'static, str>>,
}

/// `thread/compact/start` params: the thread only (Codex takes no
/// instructions for its summary). The answer is an empty object.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadCompactStartParams {
    pub thread_id: String,
}

/// `turn/start` params.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnStartParams {
    /// Exact inference tier, including explicit `default` on ordinary turns.
    pub service_tier: &'static str,
    /// Thread.
    pub thread_id: String,
    /// Correlation id echoed on the user's message item.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_user_message_id: Option<TurnId>,
    /// Input items.
    pub input: Vec<UserInput>,
    /// Approval policy for this and subsequent turns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<ApprovalPolicy>,
    /// Who reviews approvals.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approvals_reviewer: Option<&'static str>,
    /// Sandbox policy for this and subsequent turns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox_policy: Option<SandboxPolicy>,
    /// Collaboration mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collaboration_mode: Option<CollaborationMode>,
    /// Model override for this and subsequent turns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Reasoning effort override for this and subsequent turns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// Reasoning summary override for this and subsequent turns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<ReasoningSummary>,
}

/// `ReasoningSummary`: how much of its reasoning the model summarizes in
/// `reasoning` items. Unset (no `model_reasoning_summary` in the user's
/// config), codex-cli 0.164.0 reports `summary: null` in the thread settings
/// and its `reasoning` items arrive with no summary and no content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningSummary {
    /// The most detailed summarizer the model supports.
    Auto,
    /// A short summary.
    Concise,
    /// A long summary.
    Detailed,
    /// No summary.
    None,
}

/// Minimal `Turn` object.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnInfo {
    /// Turn id.
    pub id: String,
    /// Status string (`inProgress`, `completed`, `interrupted`, `failed`).
    #[serde(default)]
    pub status: TurnStatus,
    /// Failure detail.
    #[serde(default)]
    pub error: Option<TurnError>,
    #[serde(
        default,
        rename = "items",
        deserialize_with = "unrepresented_turn_items"
    )]
    pub(crate) has_items: bool,
    /// Fleet had asked for the end of the turn when its completion came.
    #[serde(skip)]
    pub(crate) end_requested: bool,
}

fn unrepresented_turn_items<'de, D: serde::Deserializer<'de>>(input: D) -> Result<bool, D::Error> {
    struct ItemPresence;
    impl<'de> serde::de::Visitor<'de> for ItemPresence {
        type Value = bool;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a list of turn items")
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut items: A) -> Result<bool, A::Error> {
            let present = items.next_element::<serde::de::IgnoredAny>()?.is_some();
            while items.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(present)
        }
    }
    input.deserialize_seq(ItemPresence)
}

/// Turn status.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TurnStatus {
    /// Running.
    #[default]
    InProgress,
    /// Finished.
    Completed,
    /// Interrupted.
    Interrupted,
    /// Failed.
    Failed,
    /// A status this client does not know.
    #[serde(other)]
    Other,
}

/// Failure detail of a turn / `error` notification.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnError {
    /// Message.
    #[serde(default)]
    pub message: String,
    /// Extra detail.
    #[serde(default)]
    pub additional_details: Option<String>,
    /// Machine-readable classification (string or single-key object).
    #[serde(default)]
    pub codex_error_info: Option<Value>,
}

impl TurnError {
    /// The name of the `codexErrorInfo` variant, if any.
    #[must_use]
    pub fn info_name(&self) -> Option<&str> {
        match self.codex_error_info.as_ref()? {
            Value::String(s) => Some(s),
            Value::Object(m) => m.keys().next().map(String::as_str),
            _ => None,
        }
    }

    /// Whether retrying the same input may succeed.
    #[must_use]
    pub fn retryable(&self) -> bool {
        matches!(
            self.info_name(),
            Some(
                "serverOverloaded"
                    | "rateLimitExceeded"
                    | "internalServerError"
                    | "httpConnectionFailed"
                    | "responseStreamConnectionFailed"
                    | "responseStreamDisconnected"
                    | "responseTooManyFailedAttempts"
                    | "flexUnavailable"
            )
        ) || (matches!(self.info_name(), None | Some("other"))
            && self
                .message
                .starts_with("stream disconnected before completion"))
    }

    /// Message plus detail for display.
    #[must_use]
    pub fn display(&self) -> String {
        match &self.additional_details {
            Some(d) if !d.is_empty() && !self.message.contains(d.as_str()) => {
                format!("{} ({d})", self.message)
            }
            _ => self.message.clone(),
        }
    }
}

/// `turn/start` result.
#[derive(Debug, Clone, Deserialize)]
pub struct TurnStartResponse {
    /// The accepted turn.
    pub turn: TurnInfo,
}

/// `turn/steer` params.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnSteerParams {
    /// Thread.
    pub thread_id: String,
    /// The turn the caller believes is running (guards against stale steers).
    pub expected_turn_id: String,
    /// Input items.
    pub input: Vec<UserInput>,
    /// The client's id for this user message, echoed as its `clientId`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_user_message_id: Option<String>,
}

/// `turn/interrupt` params.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnInterruptParams {
    /// Thread.
    pub thread_id: String,
    /// Turn to interrupt.
    pub turn_id: String,
}

/// `model/list` params.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelListParams {
    /// Continue after the last item of the previous page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Page size.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// `model/list` result.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelListResponse {
    /// One page of models.
    #[serde(default)]
    pub data: Vec<ModelView>,
    /// Cursor of the next page; absent at the end.
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// The part of a listed model a picker needs.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelView {
    /// What `turn/start` takes as `model`.
    #[serde(default)]
    pub model: String,
    /// Catalog id (equal to `model` today).
    #[serde(default)]
    pub id: String,
    /// Name for pickers.
    #[serde(default)]
    pub display_name: String,
    /// One line about the model.
    #[serde(default)]
    pub description: String,
    /// Hidden from the default picker.
    #[serde(default)]
    pub hidden: bool,
    /// The model a thread without a choice runs.
    #[serde(default)]
    pub is_default: bool,
    /// The effort used when none is chosen.
    #[serde(default)]
    pub default_reasoning_effort: Option<String>,
    /// Efforts the model accepts.
    #[serde(default)]
    pub supported_reasoning_efforts: Vec<ReasoningEffortView>,
    /// Modern account-advertised tiers; malformed metadata fails closed.
    #[serde(default, deserialize_with = "present_tiers")]
    pub service_tiers: Option<serde_json::Value>,
    /// Compatibility field used only if `serviceTiers` is absent.
    #[serde(default)]
    pub additional_speed_tiers: Option<serde_json::Value>,
}

// Preserve explicit null/malformed modern metadata so it cannot grant a legacy tier.
fn present_tiers<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    serde_json::Value::deserialize(de).map(Some)
}

/// One effort a model accepts.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReasoningEffortView {
    /// The level (`low`, `medium`, ...).
    #[serde(default)]
    pub reasoning_effort: String,
}

/// `skills/list` params.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillsListParams {
    /// Directories to list the skills of.
    pub cwds: Vec<String>,
    /// Bypass the server's skill cache and rescan from disk.
    pub force_reload: bool,
}

/// `skills/list` result (only what the command menu needs).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SkillsListResponse {
    /// One entry per requested directory.
    #[serde(default)]
    pub data: Vec<SkillsListEntry>,
}

/// The skills one directory sees.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SkillsListEntry {
    /// The skills, enabled or not.
    #[serde(default)]
    pub skills: Vec<SkillMetadata>,
}

/// One skill of a `skills/list` entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillMetadata {
    /// The name `$name` invokes.
    pub name: String,
    /// The full description (from `SKILL.md`).
    #[serde(default)]
    pub description: String,
    /// The legacy short description from `SKILL.md`.
    #[serde(default)]
    pub short_description: Option<String>,
    /// The `SKILL.json` interface block.
    #[serde(default)]
    pub interface: Option<SkillInterface>,
    /// Disabled skills are listed but cannot be invoked.
    #[serde(default = "enabled_by_default")]
    pub enabled: bool,
    /// The plugin that owns the skill, for a skill that comes from a plugin
    /// (such a skill is named `plugin:skill`).
    #[serde(default)]
    pub plugin_id: Option<String>,
}

/// The part of a skill's `SKILL.json` interface we read.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillInterface {
    /// The preferred short description.
    #[serde(default)]
    pub short_description: Option<String>,
}

const fn enabled_by_default() -> bool {
    true
}

/// `config/read` params.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigReadParams {
    /// Resolve project-level config for this directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}

/// `config/read` result (the native provider and MCP server table).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ConfigReadResponse {
    /// The effective config.
    #[serde(default)]
    pub config: ConfigView,
}

/// The part of the effective config we read.
#[derive(Clone, Default, Deserialize)]
pub struct ConfigView {
    /// Native provider selected by the effective config; absent means `OpenAI`.
    #[serde(default)]
    pub model_provider: Option<String>,
    /// Explicit native shell environment policy, if present.
    pub shell_environment_policy: Option<Value>,
    /// Configured MCP servers by name.
    #[serde(default)]
    pub mcp_servers: BTreeMap<String, McpServerView>,
}

impl fmt::Debug for ConfigView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfigView")
            .field("model_provider", &self.model_provider)
            .field("mcp_servers", &self.mcp_servers)
            .finish_non_exhaustive()
    }
}

/// One configured MCP server.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct McpServerView {
    /// `false` when already disabled.
    #[serde(default = "default_true")]
    pub enabled: bool,
}

const fn default_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn thread_start_serializes_camel_case_and_skips_unset() {
        let mut config = ThreadConfig::default();
        config.set("features.plugins", false);
        let params = ThreadStartParams {
            cwd: Some("/w".into()),
            approval_policy: Some(ApprovalPolicy::OnRequest),
            approvals_reviewer: Some("user"),
            sandbox: Some(SandboxMode::WorkspaceWrite),
            config,
            dynamic_tools: Some(vec![DynamicToolSpec::Function {
                name: "t".into(),
                description: "d".into(),
                input_schema: json!({"type": "object"}),
            }]),
            ..ThreadStartParams::default()
        };
        assert_eq!(
            serde_json::to_value(&params).unwrap(),
            json!({
                "cwd": "/w",
                "approvalPolicy": "on-request",
                "approvalsReviewer": "user",
                "sandbox": "workspace-write",
                "config": {"features.plugins": false},
                "dynamicTools": [{"type": "function", "name": "t", "description": "d",
                                  "inputSchema": {"type": "object"}}],
            })
        );
    }

    #[test]
    fn turn_start_matches_recorded_shape() {
        let params = TurnStartParams {
            service_tier: "default",
            thread_id: "th".into(),
            client_user_message_id: None,
            input: vec![UserInput::text("hi")],
            approval_policy: Some(ApprovalPolicy::Never),
            approvals_reviewer: Some("user"),
            sandbox_policy: Some(SandboxPolicy::ReadOnly {
                network_access: false,
            }),
            collaboration_mode: None,
            model: None,
            effort: None,
            summary: None,
        };
        assert_eq!(
            serde_json::to_value(&params).unwrap(),
            json!({
                "threadId": "th",
                "input": [{"type": "text", "text": "hi", "text_elements": []}],
                "serviceTier": "default",
                "approvalPolicy": "never",
                "approvalsReviewer": "user",
                "sandboxPolicy": {"type": "readOnly", "networkAccess": false},
            })
        );
        assert_eq!(
            serde_json::to_value(SandboxPolicy::DangerFullAccess).unwrap(),
            json!({"type": "dangerFullAccess"})
        );
        assert_eq!(
            serde_json::to_value(SandboxPolicy::WorkspaceWrite {
                network_access: false
            })
            .unwrap(),
            json!({"type": "workspaceWrite", "networkAccess": false})
        );
    }

    #[test]
    fn responses_ignore_unknown_fields() {
        use crate::protocol::notifications::{Notification, decode};

        let r: ThreadOpenResponse = serde_json::from_value(json!({
            "thread": {"id": "t1", "modelProvider": "openai", "brandNew": 1, "turns": []},
            "model": "m", "sandbox": {"type": "readOnly"}
        }))
        .unwrap();
        assert_eq!(r.thread.id, "t1");
        let t: TurnStartResponse =
            serde_json::from_value(json!({"turn": {"id": "u", "status": "weird", "items": []}}))
                .unwrap();
        assert_eq!(t.turn.status, TurnStatus::Other);

        let params = format!(
            r#"{{"turn":{{"id":"u","status":"failed","durationMs":"{}"}}}}"#,
            "x".repeat(256 * 1024)
        );
        let raw = serde_json::from_str(&params).unwrap();
        assert!(matches!(decode("turn/completed", Some(raw)).unwrap(),
            Notification::TurnCompleted(turn) if turn.id == "u" && turn.status == TurnStatus::Failed));
    }

    #[test]
    fn thread_config_debug_hides_values() {
        let mut c = ThreadConfig::default();
        c.set(
            "model_providers.x.http_headers.Authorization",
            "Bearer hunter2",
        );
        c.set(
            "shell_environment_policy.set.FLEET_SESSION_CREDENTIAL",
            "session.secret-value",
        );
        assert!(!format!("{c:?}").contains("hunter2"));
        let params = ThreadStartParams {
            config: c,
            ..ThreadStartParams::default()
        };
        let debug = format!("{params:?}");
        assert!(!debug.contains("hunter2"));
        assert!(!debug.contains("session.secret-value"));
    }

    #[test]
    fn error_retryability_and_display() {
        let e: TurnError = serde_json::from_value(json!({
            "message": "Reconnecting... 1/5",
            "codexErrorInfo": {"responseStreamDisconnected": {"httpStatusCode": null}},
            "additionalDetails": "high demand"
        }))
        .unwrap();
        assert!(e.retryable());
        assert_eq!(e.info_name(), Some("responseStreamDisconnected"));
        assert_eq!(e.display(), "Reconnecting... 1/5 (high demand)");
        let e: TurnError =
            serde_json::from_value(json!({"message": "x", "codexErrorInfo": "usageLimitExceeded"}))
                .unwrap();
        assert!(!e.retryable());
        let error: TurnError = serde_json::from_value(json!({
            "message": "stream disconnected before completion: stream closed before response.completed"
        }))
        .unwrap();
        assert!(error.retryable());
    }

    /// Every field we send exists in the pinned (stable) schema, so a codex
    /// upgrade that renames one fails here. Three fields are experimental in
    /// 0.164.0 and only appear in the schema generated with `--experimental`
    /// (hence `experimentalApi: true` in `initialize`): `dynamicTools` and
    /// `selectedCapabilityRoots` on `thread/start` and `collaborationMode` on
    /// `turn/start`.
    /// Skips when `references/` (gitignored) is not checked out.
    #[test]
    fn request_fields_exist_in_the_pinned_schema_if_present() {
        use std::collections::BTreeSet;

        const EXPERIMENTAL_FIELDS: [&str; 3] = [
            "dynamicTools",
            "selectedCapabilityRoots",
            "collaborationMode",
        ];
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
            "../../references/codex-app-server-schema/codex_app_server_protocol.v2.schemas.json",
        );
        let Ok(text) = std::fs::read_to_string(&path) else {
            eprintln!("skipping: {} not present", path.display());
            return;
        };
        let schema: Value = serde_json::from_str(&text).unwrap();
        let properties = |definition: &str| -> BTreeSet<String> {
            schema["definitions"][definition]["properties"]
                .as_object()
                .unwrap_or_else(|| panic!("definition {definition} missing from the schema"))
                .keys()
                .cloned()
                .collect()
        };
        let keys = |value: Value| -> BTreeSet<String> {
            value.as_object().unwrap().keys().cloned().collect()
        };
        let mut config = ThreadConfig::default();
        config.set("k", 1);
        let full_start = ThreadStartParams {
            cwd: Some("/".into()),
            model: Some("m".into()),
            approval_policy: Some(ApprovalPolicy::Never),
            approvals_reviewer: Some("user"),
            sandbox: Some(SandboxMode::ReadOnly),
            developer_instructions: Some("d".into()),
            config: config.clone(),
            dynamic_tools: None,
            ephemeral: Some(false),
            selected_capability_roots: Some(vec![SelectedCapabilityRoot::local("r", "/r")]),
        };
        let full_resume = ThreadResumeParams {
            thread_id: "t".into(),
            exclude_turns: true,
            cwd: Some("/".into()),
            model: Some("m".into()),
            model_provider: Some("openai".into()),
            approval_policy: Some(ApprovalPolicy::Never),
            approvals_reviewer: Some("user"),
            sandbox: Some(SandboxMode::ReadOnly),
            developer_instructions: Some("d".into()),
            config: config.clone(),
        };
        let full_fork = ThreadForkParams {
            thread_id: "t".into(),
            last_turn_id: Some("u".into()),
            exclude_turns: true,
            cwd: Some("/".into()),
            model: Some("m".into()),
            model_provider: Some("openai".into()),
            approval_policy: Some(ApprovalPolicy::Never),
            sandbox: Some(SandboxMode::ReadOnly),
            developer_instructions: Some("d".into()),
            config,
        };
        let full_turn = TurnStartParams {
            service_tier: "priority",
            thread_id: "t".into(),
            client_user_message_id: None,
            input: vec![UserInput::text("x")],
            approval_policy: Some(ApprovalPolicy::Never),
            approvals_reviewer: Some("user"),
            sandbox_policy: Some(SandboxPolicy::DangerFullAccess),
            collaboration_mode: Some(CollaborationMode {
                mode: "plan",
                settings: CollaborationSettings {
                    model: "m".into(),
                    reasoning_effort: Some("high".into()),
                    developer_instructions: Some("d".into()),
                },
            }),
            model: Some("m2".into()),
            effort: Some("high".into()),
            summary: Some(ReasoningSummary::Auto),
        };
        let thread_id = ThreadIdParams {
            thread_id: "t".into(),
        };
        let init = InitializeParams {
            client_info: ClientInfo {
                name: "n".into(),
                title: Some("t".into()),
                version: "1".into(),
            },
            capabilities: InitializeCapabilities {
                experimental_api: true,
                opt_out_notification_methods: vec!["x".into()],
            },
        };
        let cases: Vec<(&str, Value)> = vec![
            (
                "ThreadStartParams",
                serde_json::to_value(&full_start).unwrap(),
            ),
            (
                "ThreadResumeParams",
                serde_json::to_value(&full_resume).unwrap(),
            ),
            (
                "ThreadForkParams",
                serde_json::to_value(&full_fork).unwrap(),
            ),
            ("TurnStartParams", serde_json::to_value(&full_turn).unwrap()),
            (
                "TurnSteerParams",
                serde_json::to_value(TurnSteerParams {
                    client_user_message_id: None,
                    thread_id: "t".into(),
                    expected_turn_id: "u".into(),
                    input: vec![],
                })
                .unwrap(),
            ),
            (
                "TurnInterruptParams",
                serde_json::to_value(TurnInterruptParams {
                    thread_id: "t".into(),
                    turn_id: "u".into(),
                })
                .unwrap(),
            ),
            (
                "ThreadInjectItemsParams",
                serde_json::to_value(ThreadInjectItemsParams {
                    thread_id: "t".into(),
                    items: vec![serde_json::json!({"type": "message"})],
                })
                .unwrap(),
            ),
            (
                "ThreadUnsubscribeParams",
                serde_json::to_value(&thread_id).unwrap(),
            ),
            (
                "ThreadArchiveParams",
                serde_json::to_value(&thread_id).unwrap(),
            ),
            (
                "ThreadUnarchiveParams",
                serde_json::to_value(&thread_id).unwrap(),
            ),
            (
                "ConfigReadParams",
                serde_json::to_value(ConfigReadParams {
                    cwd: Some("/".into()),
                })
                .unwrap(),
            ),
            (
                "ModelListParams",
                serde_json::to_value(ModelListParams {
                    cursor: Some("c".into()),
                    limit: Some(100),
                })
                .unwrap(),
            ),
            (
                "SkillsListParams",
                serde_json::to_value(SkillsListParams {
                    cwds: vec!["/".into()],
                    force_reload: true,
                })
                .unwrap(),
            ),
            ("InitializeParams", serde_json::to_value(&init).unwrap()),
            (
                "InitializeCapabilities",
                serde_json::to_value(&init.capabilities).unwrap(),
            ),
            (
                "ClientInfo",
                serde_json::to_value(&init.client_info).unwrap(),
            ),
        ];
        for (definition, sent) in cases {
            let known = properties(definition);
            let mut sent = keys(sent);
            for experimental in EXPERIMENTAL_FIELDS {
                sent.remove(experimental);
            }
            let unknown: Vec<_> = sent.difference(&known).collect();
            assert!(
                unknown.is_empty(),
                "{definition}: fields not in the schema: {unknown:?}"
            );
        }
        // Settings of the collaboration mode require `model`, and know every
        // field fleet sends (`developer_instructions` included).
        let required = &schema["definitions"]["Settings"]["required"];
        assert!(required.as_array().unwrap().iter().any(|r| r == "model"));
        let mode = serde_json::to_value(full_turn.collaboration_mode.as_ref().unwrap()).unwrap();
        let settings = keys(mode["settings"].clone());
        let known = properties("Settings");
        let unknown: Vec<_> = settings.difference(&known).collect();
        assert!(
            unknown.is_empty(),
            "Settings: fields not in the schema: {unknown:?}"
        );
        assert!(settings.contains("developer_instructions"));
        let modes = &schema["definitions"]["ModeKind"]["enum"];
        for mode in ["plan", "default"] {
            assert!(
                modes.as_array().unwrap().iter().any(|m| m == mode),
                "{mode}"
            );
        }
    }
}
