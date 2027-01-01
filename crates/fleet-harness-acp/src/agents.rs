//! ACP agent configuration: how to launch an agent, how to point it at a
//! routed endpoint, and presets for the agents fleet pins.
//!
//! Nothing here touches the network or runs a package manager. The presets
//! describe `node <prefix>/node_modules/<package>/<bin>` where `<prefix>` is
//! an install prefix the operator (or a provisioning step at daemon start)
//! created; resolving that prefix is configuration, never a hard-coded path.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use compact_str::CompactString;
use data_encoding::HEXLOWER;
use fleet_core::endpoint::{AntigravityPreset, EndpointApi};
use fleet_core::model::PermissionMode;
use fleet_harness::HarnessError;
use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, claude_env};
use sha2::{Digest as _, Sha256};
#[cfg(feature = "test-support")]
use tokio::sync::oneshot::{Receiver, Sender};

/// Pinned npm package of the Claude ACP adapter.
pub const CLAUDE_ACP_PACKAGE: &str = "@agentclientprotocol/claude-agent-acp";
/// Pinned version of [`CLAUDE_ACP_PACKAGE`].
pub const CLAUDE_ACP_VERSION: &str = "0.100.0";
/// `bin` entry of [`CLAUDE_ACP_PACKAGE`] relative to the package root.
pub const CLAUDE_ACP_BIN: &str = "dist/index.js";
/// Registry id of the Claude adapter.
pub const CLAUDE_ACP_ID: &str = "claude-acp";

/// Pinned npm package of the Codex ACP adapter.
pub const CODEX_ACP_PACKAGE: &str = "@agentclientprotocol/codex-acp";
/// Pinned version of [`CODEX_ACP_PACKAGE`].
pub const CODEX_ACP_VERSION: &str = "2.5.0";
/// `bin` entry of [`CODEX_ACP_PACKAGE`] relative to the package root.
pub const CODEX_ACP_BIN: &str = "dist/index.js";
/// Registry id of the Codex adapter.
pub const CODEX_ACP_ID: &str = "codex-acp";

/// Registry id of the Antigravity CLI (`agy acp`).
pub const ANTIGRAVITY_ID: &str = "antigravity";
/// The `agy` app-data folder name, inside the fleet-owned `--gemini-dir`
/// (passed explicitly, so the folder fleet checks is the one `agy` uses).
pub const ANTIGRAVITY_APP_DATA_DIR: &str = "antigravity-cli";
/// Subfolder of the agy home holding one read-only folder per plugin
/// selection (see [`AcpAgentConfig::agents_dir_plugins`]).
pub const ANTIGRAVITY_SELECTIONS_DIR: &str = "sel";
/// Oldest `agy` (`major`, `minor`) fleet runs: 1.5 added `session/resume`,
/// steering and the `_meta` system prompt fleet relies on.
pub const ANTIGRAVITY_MIN_VERSION: (u64, u64) = (1, 5);

/// Environment names/prefixes the Claude adapter needs from the daemon
/// (`*` suffix = prefix match) beyond the generic safe set.
pub const CLAUDE_ACP_INHERIT: &[&str] = &["ANTHROPIC_*", "CLAUDE_*"];
/// Environment names/prefixes the Codex adapter needs from the daemon beyond
/// the generic safe set.
pub const CODEX_ACP_INHERIT: &[&str] = &["OPENAI_*", "CODEX_*"];

/// Inherit names the preset for registry id `id` declares (empty = none).
pub(crate) fn preset_inherit(id: &str) -> &'static [&'static str] {
    match id {
        CLAUDE_ACP_ID => CLAUDE_ACP_INHERIT,
        CODEX_ACP_ID => CODEX_ACP_INHERIT,
        _ => &[],
    }
}

/// Default number of sessions multiplexed on one agent process.
pub const DEFAULT_MAX_SESSIONS_PER_PROCESS: u32 = 16;

/// Provider id fleet registers in the Codex adapter's `CODEX_CONFIG`.
const CODEX_PROVIDER_ID: &str = "fleet_endpoint";
/// Environment variable the Codex provider reads its credential from.
const CODEX_KEY_ENV: &str = "FLEET_ENDPOINT_API_KEY";

/// ACP protocol generation to speak.
///
/// Only the stable v1 is implemented: v2 changes the prompt lifecycle (the
/// `session/prompt` response no longer ends the turn) and would be a second
/// connection implementation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AcpProtocol {
    /// Stable protocol version 1.
    #[default]
    V1,
}

/// How an agent receives a routed endpoint (base URL + credential).
///
/// Applied once when the agent *process* is configured; the result is part of
/// the process pool key, so sessions routed differently never share a process.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum EndpointEnvMapping {
    /// Claude Code style: `ANTHROPIC_BASE_URL`, `ANTHROPIC_AUTH_TOKEN`,
    /// blank `ANTHROPIC_API_KEY`, cleared cloud-provider flags (the same
    /// translation the Claude harness uses). `claude-agent-acp` passes its
    /// environment to the `claude` CLI it spawns.
    Claude,
    /// Codex adapter style: a `CODEX_CONFIG` JSON object registering a model
    /// provider plus `MODEL_PROVIDER`; the credential travels in an
    /// environment variable named by the provider's `env_key`, never inside
    /// the JSON.
    ///
    /// `codex-acp` does not expose `codex -c key=value` flags, but documents
    /// `CODEX_CONFIG` as "JSON merged into the Codex session config", which
    /// carries the same `model_providers` table.
    CodexConfig,
    /// Antigravity in Gemini API-key mode, through the loopback gateway.
    Gemini,
    /// Generic: write the base URL and/or credential into named variables.
    Vars {
        /// Variable receiving the base URL.
        base_url: Option<String>,
        /// Variable receiving a bearer credential.
        bearer: Option<String>,
        /// Variable receiving an API-key credential.
        api_key: Option<String>,
    },
}

impl EndpointEnvMapping {
    /// Environment edits (`None` = remove the variable) that route an agent
    /// process through `ep`.
    #[must_use]
    pub fn env_edits(&self, ep: &ResolvedEndpoint) -> Vec<(String, Option<String>)> {
        match self {
            Self::Claude => claude_env(ep),
            Self::CodexConfig => codex_config_env(ep),
            Self::Gemini => {
                let key = match &ep.auth {
                    ResolvedAuth::Bearer(secret) | ResolvedAuth::ApiKey(secret) => {
                        Some(secret.expose().to_owned())
                    }
                    ResolvedAuth::None => None,
                };
                vec![
                    ("GOOGLE_GEMINI_BASE_URL".into(), Some(ep.base_url.clone())),
                    ("GEMINI_API_KEY".into(), key),
                    ("GOOGLE_API_KEY".into(), None),
                ]
            }
            Self::Vars {
                base_url,
                bearer,
                api_key,
            } => {
                let mut env = Vec::new();
                if let Some(var) = base_url {
                    env.push((var.clone(), Some(ep.base_url.clone())));
                }
                match &ep.auth {
                    ResolvedAuth::None => {}
                    ResolvedAuth::Bearer(secret) => {
                        if let Some(var) = bearer.as_ref().or(api_key.as_ref()) {
                            env.push((var.clone(), Some(secret.expose().to_owned())));
                        }
                    }
                    ResolvedAuth::ApiKey(secret) => {
                        if let Some(var) = api_key.as_ref().or(bearer.as_ref()) {
                            env.push((var.clone(), Some(secret.expose().to_owned())));
                        }
                    }
                }
                env
            }
        }
    }
}

fn codex_config_env(ep: &ResolvedEndpoint) -> Vec<(String, Option<String>)> {
    let wire_api = match ep.api {
        EndpointApi::OpenAiChat => "chat",
        EndpointApi::OpenAiResponses | EndpointApi::Anthropic | EndpointApi::Gemini => "responses",
        EndpointApi::Unknown => return Vec::new(),
    };
    let mut provider = serde_json::json!({
        "name": ep.name.as_str(),
        "base_url": ep.base_url,
        "wire_api": wire_api,
        "requires_openai_auth": false,
    });
    let mut env = Vec::new();
    match &ep.auth {
        ResolvedAuth::None => {}
        ResolvedAuth::Bearer(secret) | ResolvedAuth::ApiKey(secret) => {
            provider["env_key"] = serde_json::Value::from(CODEX_KEY_ENV);
            env.push((CODEX_KEY_ENV.to_owned(), Some(secret.expose().to_owned())));
        }
    }
    if !ep.headers.is_empty() {
        let headers: serde_json::Map<String, serde_json::Value> = ep
            .headers
            .iter()
            .map(|(k, v)| (k.to_string(), serde_json::Value::from(v.as_str())))
            .collect();
        provider["http_headers"] = serde_json::Value::Object(headers);
    }
    let mut config = serde_json::json!({
        "model_provider": CODEX_PROVIDER_ID,
        "model_providers": { CODEX_PROVIDER_ID: provider },
    });
    if let Some(model) = &ep.model_override {
        config["model"] = serde_json::Value::from(model.as_str());
    }
    env.push(("CODEX_CONFIG".to_owned(), Some(config.to_string())));
    env.push((
        "MODEL_PROVIDER".to_owned(),
        Some(CODEX_PROVIDER_ID.to_owned()),
    ));
    env
}

/// Capabilities fleet knows about an agent *before* it has been launched.
///
/// Reported by [`AcpDriver::capabilities`](crate::AcpDriver); once a process
/// has initialized, what it actually advertised takes over. The default is
/// `false` (conservative); see [`AcpAgentConfig::known`] for what an agent
/// starts with.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct KnownAgentCaps {
    /// The agent can resume an existing session (`session/load` or
    /// `session/resume`).
    pub resume: bool,
    /// The agent accepts HTTP MCP servers.
    pub mcp_http: bool,
    /// The agent exposes the model as a session config option.
    pub model_select: bool,
    /// The agent takes a system-prompt append through its `_meta` (see
    /// `AgentCaps::system_prompt_meta`).
    pub system_prompt: bool,
}

#[cfg(feature = "test-support")]
pub type SteerInputGate = Arc<parking_lot::Mutex<Option<(Sender<()>, Receiver<()>)>>>;

#[cfg(all(windows, test))]
type WsResolveHook = Arc<dyn Fn(&Path) + Send + Sync>;

#[cfg(windows)]
type ExecutableId = fleet_core::win_fs::StableFileId;
#[cfg(not(windows))]
type ExecutableId = (u64, u64);

/// How to launch and talk to one ACP agent.
#[derive(Clone)]
#[non_exhaustive]
pub struct AcpAgentConfig {
    /// Stable id sessions select with `HarnessRef::agent` (registry id).
    pub id: CompactString,
    /// Human-readable name.
    pub display_name: String,
    /// A startup check refused the agent. Keep it visible but never launch it.
    pub unavailable_reason: Option<String>,
    pub antigravity_preset: Option<AntigravityPreset>,
    /// Agent version, part of the process pool key.
    pub version: String,
    /// Executable to spawn.
    pub command: PathBuf,
    /// Arguments.
    pub args: Vec<String>,
    pub catalog_command: Option<PathBuf>,
    pub catalog_args: Vec<String>,
    pub catalog_home: Option<PathBuf>,
    /// Static environment for the agent process.
    pub env: Vec<(String, String)>,
    /// Extra daemon environment variables this agent needs on top of the
    /// generic safe set (`PATH`, `HOME`, ...): exact names, or prefixes with a
    /// trailing `*` (`ANTHROPIC_*`). Everything else of the daemon's
    /// environment is withheld unless the session asks for
    /// `EnvInherit::All`.
    pub env_inherit: Vec<String>,
    /// How a routed endpoint reaches this agent (`None` = not routable).
    pub env_from_endpoint: Option<EndpointEnvMapping>,
    pub required_account_proxy: Option<(EndpointApi, Option<CompactString>)>,
    pub(crate) routed: Option<Arc<Self>>,
    pub(crate) ri_fleet_home: Option<PathBuf>,
    ri_executable: Option<(PathBuf, ExecutableId)>,
    #[cfg(all(windows, test))]
    pub(crate) launch_check_gate: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(all(windows, test))]
    pub(crate) ws_resolve_hook: Option<WsResolveHook>,
    /// Sessions multiplexed on one process before spilling to another.
    pub max_sessions_per_process: u32,
    pub(crate) peer_request_window_configured: bool,
    #[cfg(any(test, feature = "test-support"))]
    test_request_window: Option<(usize, usize)>,
    #[cfg(feature = "test-support")]
    pub select_deadline: Option<tokio::time::Instant>,
    #[cfg(feature = "test-support")]
    pub select_update: Option<tokio_util::sync::CancellationToken>,
    #[cfg(feature = "test-support")]
    pub mode_report_gate: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(feature = "test-support")]
    pub config_values_gate: Option<Arc<dyn Fn(bool) + Send + Sync>>,
    #[cfg(feature = "test-support")]
    pub mode_withdrawn_gate: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(feature = "test-support")]
    pub mode_edit_planned_gate: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(feature = "test-support")]
    pub prompt_confirmed_gate: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(feature = "test-support")]
    pub steer_input_gate: SteerInputGate,
    /// Preferred protocol generation.
    pub protocol: AcpProtocol,
    /// `authenticate` method id to use automatically when the agent answers
    /// `session/new` with "authentication required" (an `agent`-type method
    /// that needs no human, e.g. an API-key method). `None` = surface
    /// [`HarnessError::Auth`](fleet_harness::HarnessError::Auth).
    pub auth_method: Option<String>,
    /// Permission modes the agent can enforce (reported as capabilities).
    pub permission_modes: Vec<PermissionMode>,
    /// Explicit `PermissionMode` -> ACP session-mode id overrides; unlisted
    /// modes use the built-in name matching (see the crate docs).
    pub mode_overrides: Vec<(PermissionMode, String)>,
    /// What fleet assumes before the first launch. `resume` starts as `true`,
    /// which means "not known yet: start the agent and look". Its `initialize`
    /// answer decides before any session request goes out.
    pub known: KnownAgentCaps,
    /// The agent passes `_meta.claudeCode.options.plugins` of
    /// `session/new` / `session/load` on to the Claude Code SDK it wraps
    /// (`claude-agent-acp`), so fleet can load plugin directories into its
    /// sessions. Every other ACP agent has no plugin injection.
    pub claude_code_plugins: bool,
    /// The agent loads skills and plugins from `.agents/` in each workspace
    /// folder and takes extra ones as `additionalDirectories` (`agy`): fleet
    /// copies each plugin selection into a read-only folder
    /// `<base>/<hash>/.agents/` and passes `<base>/<hash>` on `session/new`,
    /// `load` and `resume` (see `plugin_dir.rs`). `None` = no such injection.
    pub agents_dir_plugins: Option<PluginFolders>,
    /// Oldest agent version (`major`, `minor`) fleet runs, checked against
    /// `agentInfo.version` at `initialize`. `None` = no check.
    pub min_version: Option<(u64, u64)>,
    /// The agent takes HTTP MCP servers although its `initialize` does not
    /// say so (`agy` 1.5.13 omits `mcpCapabilities`): fleet treats it as
    /// advertised.
    pub force_mcp_http: bool,
    /// The agent has no full-access session mode (only a process flag fleet
    /// never passes): `FullAccess` runs on the agent's `Ask` mode, and the
    /// daemon's full-access policy answers each permission request it asks.
    pub full_access_on_ask: bool,
    /// Advertise and handle ACP form elicitation (never URL elicitation).
    pub elicitation_form: bool,
    /// A model or effort the session names must be in place before a prompt
    /// goes out: when it is not, prompts are refused, not only warned about
    /// (`agy` resets both on every resume, to an expensive default).
    pub require_model: bool,
    /// In the live smoke test, refuse a prompt if the agent omits the named effort.
    #[cfg(feature = "live")]
    pub require_effort: bool,
    /// Exercise `session/load` in the live smoke test even if the agent supports resume.
    #[cfg(feature = "live")]
    pub force_session_load: bool,
    /// Record only the outbound session open and restore method names for the smoke tests.
    #[cfg(feature = "live")]
    pub live_session_methods: Option<Arc<parking_lot::Mutex<Vec<&'static str>>>>,
    /// The agent accepts another `session/prompt` during an active turn.
    pub steer_by_prompt: bool,
    /// An advertised `/compact` prompt compacts the session in place.
    pub compact_by_command: bool,
    /// What the person runs to sign in, added to an "authentication
    /// required" error.
    pub login_hint: Option<String>,
    /// Read structured `session/prompt` limit errors and, for native `agy`,
    /// standalone individual quota notices without reported usage.
    pub limit_stops: bool,
}

/// Where an agent's per-selection plugin folders live (see
/// [`AcpAgentConfig::agents_dir_plugins`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginFolders {
    /// `$FLEET_HOME`, the trusted top (it may itself be a symlink). Made
    /// absolute before use.
    pub home: PathBuf,
    /// The base below `home`, as plain relative parts. Each level is checked,
    /// or created, without following a symlink.
    pub under: PathBuf,
}

impl AcpAgentConfig {
    /// A generic agent run as `command`, with default limits.
    #[must_use]
    pub fn new(id: impl Into<CompactString>, command: impl Into<PathBuf>) -> Self {
        let id = id.into();
        Self {
            display_name: id.to_string(),
            unavailable_reason: None,
            antigravity_preset: None,
            id,
            version: String::new(),
            command: command.into(),
            args: Vec::new(),
            catalog_command: None,
            catalog_args: Vec::new(),
            catalog_home: None,
            env: Vec::new(),
            env_inherit: Vec::new(),
            env_from_endpoint: None,
            required_account_proxy: None,
            routed: None,
            ri_fleet_home: None,
            ri_executable: None,
            #[cfg(all(windows, test))]
            launch_check_gate: None,
            #[cfg(all(windows, test))]
            ws_resolve_hook: None,
            max_sessions_per_process: DEFAULT_MAX_SESSIONS_PER_PROCESS,
            peer_request_window_configured: false,
            #[cfg(any(test, feature = "test-support"))]
            test_request_window: None,
            #[cfg(feature = "test-support")]
            select_deadline: None,
            #[cfg(feature = "test-support")]
            select_update: None,
            #[cfg(feature = "test-support")]
            mode_report_gate: None,
            #[cfg(feature = "test-support")]
            config_values_gate: None,
            #[cfg(feature = "test-support")]
            mode_withdrawn_gate: None,
            #[cfg(feature = "test-support")]
            mode_edit_planned_gate: None,
            #[cfg(feature = "test-support")]
            prompt_confirmed_gate: None,
            #[cfg(feature = "test-support")]
            steer_input_gate: Arc::default(),
            protocol: AcpProtocol::V1,
            auth_method: None,
            permission_modes: vec![PermissionMode::Ask],
            mode_overrides: Vec::new(),
            known: KnownAgentCaps {
                resume: true,
                ..KnownAgentCaps::default()
            },
            claude_code_plugins: false,
            agents_dir_plugins: None,
            min_version: None,
            force_mcp_http: false,
            full_access_on_ask: false,
            elicitation_form: false,
            require_model: false,
            #[cfg(feature = "live")]
            require_effort: false,
            #[cfg(feature = "live")]
            force_session_load: false,
            #[cfg(feature = "live")]
            live_session_methods: None,
            steer_by_prompt: false,
            compact_by_command: false,
            login_hint: None,
            limit_stops: false,
        }
    }

    /// Sets the display name.
    #[must_use]
    pub fn display_name(mut self, name: impl Into<String>) -> Self {
        self.display_name = name.into();
        self
    }

    /// Sets the version (part of the pool key).
    #[must_use]
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// Appends arguments.
    #[must_use]
    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    /// Adds a static environment variable.
    #[must_use]
    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    /// Declares daemon environment names (or `PREFIX_*` patterns) the agent
    /// inherits in addition to the generic safe set.
    #[must_use]
    pub fn inherit_env<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.env_inherit.extend(names.into_iter().map(Into::into));
        self
    }

    /// Sets the endpoint mapping.
    #[must_use]
    pub fn endpoint_mapping(mut self, mapping: EndpointEnvMapping) -> Self {
        self.env_from_endpoint = Some(mapping);
        self
    }

    /// Sets the per-process session cap (at least 1).
    #[must_use]
    pub fn max_sessions_per_process(mut self, max: u32) -> Self {
        self.max_sessions_per_process = max.max(1);
        self
    }

    /// Request a peer window. The driver currently refuses this setting and
    /// keeps the adapter at one session per process.
    #[must_use]
    pub fn peer_request_window(mut self, _requests: usize, _bytes_per_request: usize) -> Self {
        self.peer_request_window_configured = true;
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    #[must_use]
    pub fn with_test_request_window(mut self, requests: usize, bytes_per_request: usize) -> Self {
        self.test_request_window = Some((requests, bytes_per_request));
        self
    }

    pub(crate) fn legacy_steer(&self) -> bool {
        self.steer_by_prompt && {
            #[cfg(all(debug_assertions, any(test, feature = "test-support")))]
            {
                self.test_request_window.is_some()
            }
            #[cfg(not(all(debug_assertions, any(test, feature = "test-support"))))]
            false
        }
    }

    #[cfg_attr(
        not(any(test, feature = "test-support")),
        expect(
            clippy::unused_self,
            reason = "uses self when cfg(test) or feature test-support enables shared-window testing"
        )
    )]
    pub(crate) fn effective_sessions_per_process(&self) -> u32 {
        #[cfg(any(test, feature = "test-support"))]
        {
            let max = self.max_sessions_per_process.max(1);
            if !self.peer_request_window_configured
                && self.test_request_window.is_some_and(|(requests, bytes)| {
                    crate::connection::admits_shared_window(max as usize, requests, bytes)
                })
            {
                return max;
            }
        }
        1
    }

    /// Sets the automatic `authenticate` method id.
    #[must_use]
    pub fn auth_method(mut self, method: impl Into<String>) -> Self {
        self.auth_method = Some(method.into());
        self
    }

    /// Sets the statically known capabilities.
    #[must_use]
    pub fn known(mut self, known: KnownAgentCaps) -> Self {
        self.known = known;
        self
    }

    /// Declares that the agent forwards `_meta.claudeCode.options.plugins`
    /// (see [`AcpAgentConfig::claude_code_plugins`]).
    #[must_use]
    pub fn claude_code_plugins(mut self, yes: bool) -> Self {
        self.claude_code_plugins = yes;
        self
    }

    /// Sets the enforceable permission modes.
    #[must_use]
    pub fn permission_modes(mut self, modes: Vec<PermissionMode>) -> Self {
        self.permission_modes = modes;
        self
    }

    /// Adds a `PermissionMode` -> ACP mode id override.
    #[must_use]
    pub fn mode_override(mut self, mode: PermissionMode, acp_mode_id: impl Into<String>) -> Self {
        self.mode_overrides.push((mode, acp_mode_id.into()));
        self
    }

    /// The mode fleet asks the agent for to run a session in `mode`: with
    /// [`full_access_on_ask`](Self::full_access_on_ask), `FullAccess` runs on
    /// the agent's `Ask` mode.
    #[must_use]
    pub(crate) fn wire_mode(&self, mode: PermissionMode) -> PermissionMode {
        if self.full_access_on_ask && mode == PermissionMode::FullAccess {
            PermissionMode::Ask
        } else {
            mode
        }
    }

    /// The `claude-acp` preset: `node <prefix>/node_modules/<pkg>/<bin>` with
    /// the pinned adapter version.
    ///
    /// `node` is the Node.js executable (>= 22) and `prefix` the npm install
    /// prefix the adapter was provisioned into. Nothing is installed or
    /// checked here.
    #[must_use]
    pub fn claude_acp(node: impl Into<PathBuf>, prefix: &Path) -> Self {
        Self::new(CLAUDE_ACP_ID, node)
            .display_name("Claude Agent")
            .version(CLAUDE_ACP_VERSION)
            .args([npm_bin_path(prefix, CLAUDE_ACP_PACKAGE, CLAUDE_ACP_BIN)])
            .inherit_env(CLAUDE_ACP_INHERIT.iter().copied())
            // The agent gets a named file's path and reads it with its tools (Claude Code 2.1.299+).
            .env("CLAUDE_CODE_DISABLE_FILE_MENTIONS", "1")
            .endpoint_mapping(EndpointEnvMapping::Claude)
            .claude_code_plugins(true)
            .permission_modes(vec![
                PermissionMode::Ask,
                PermissionMode::AcceptEdits,
                PermissionMode::Plan,
                PermissionMode::FullAccess,
            ])
            .known(KnownAgentCaps {
                resume: true,
                mcp_http: true,
                model_select: true,
                system_prompt: false,
            })
    }

    /// The opt-in `ri` preset. Use an absolute path to the executable.
    pub fn ri(command: impl Into<PathBuf>, fleet_home: &Path) -> Self {
        let mut agent = Self::new("ri", command)
            .args(["acp"])
            .permission_modes(vec![PermissionMode::FullAccess])
            .endpoint_mapping(EndpointEnvMapping::Vars {
                base_url: Some("RI_OPENAI_BASE_URL".into()),
                bearer: Some("RI_OPENAI_BEARER_TOKEN".into()),
                api_key: None,
            });
        agent.ri_fleet_home = Some(fleet_home.to_path_buf());
        if agent.command.is_absolute() {
            match executable_identity(&agent.command) {
                Ok(id) => agent.ri_executable = Some(id),
                #[cfg(windows)]
                Err(_) => {
                    agent.unavailable_reason =
                        Some("Set [ri].binary to a local .exe executable file".into());
                }
                #[cfg(not(windows))]
                Err(_) => {}
            }
        } else {
            agent.unavailable_reason =
                Some("ri executable not found; ri works after it is installed and the person restarts Fleet".into());
        }
        agent
    }

    #[cfg(windows)]
    pub(crate) fn launch_command(&self) -> Result<VerifiedLaunch, HarnessError> {
        let Some(home) = self.ri_fleet_home.as_deref() else {
            return Ok(VerifiedLaunch {
                path: self.command.clone(),
                home_forms: Vec::new(),
                pin: None,
            });
        };
        #[cfg(test)]
        if let Some(hook) = &self.launch_check_gate {
            hook();
        }
        let changed = || {
            HarnessError::Unavailable(
                "Check [ri].binary; ri works after the person restarts Fleet".into(),
            )
        };
        let expected = self.ri_executable.as_ref().ok_or_else(changed)?;
        let (final_path, identity, parent, file) =
            pin_windows_executable(&self.command).map_err(|_| changed())?;
        if (&final_path, &identity) != (&expected.0, &expected.1) {
            return Err(changed());
        }
        let home_forms = crate::plugin_dir::home_redaction_forms(home);
        Ok(VerifiedLaunch {
            path: final_path,
            home_forms,
            pin: Some((parent, file)),
        })
    }

    #[cfg(not(windows))]
    pub(crate) fn launch_command(&self) -> Result<&Path, HarnessError> {
        if self.ri_fleet_home.is_none() {
            return Ok(&self.command);
        }
        let changed = || {
            HarnessError::Unavailable(
                "Check [ri].binary; ri works after the person restarts Fleet".into(),
            )
        };
        let expected = self.ri_executable.as_ref().ok_or_else(changed)?;
        let current = executable_identity(&self.command).map_err(|_| changed())?;
        if &current != expected {
            return Err(changed());
        }
        Ok(&expected.0)
    }

    pub(crate) async fn ri_launch(&self, cwd: &mut PathBuf) -> Result<Option<Self>, HarnessError> {
        let Some(home) = self.ri_fleet_home.clone() else {
            return Ok(None);
        };
        let mut agent = self.clone();
        let workspace = cwd.clone();
        let (agent, workspace) = tokio::task::spawn_blocking(move || {
            #[cfg(windows)]
            let (workspace, ws_id, ws_h, ws_final) = resolve_windows_ri_workspace(&workspace)?;
            #[cfg(all(windows, test))]
            if let Some(hook) = &agent.ws_resolve_hook {
                hook(&workspace);
            }
            #[cfg(not(windows))]
            let workspace = workspace.canonicalize()?;
            let mask_home =
                |err: String| HarnessError::Unavailable(crate::plugin_dir::hide_home(&err, &home));
            let checked_home = crate::checked_fleet_home(&home).map_err(mask_home)?;
            let digest = Sha256::digest(workspace.as_os_str().as_encoded_bytes());
            let acp_dir = checked_home.join("acp");
            let ri_dir = acp_dir.join("ri");
            let state_name = HEXLOWER.encode(&digest);
            let state = ri_dir.join(&state_name);
            #[cfg(windows)]
            {
                let inside = windows_state_inside_workspace(ws_id, &checked_home, &state_name)
                    .map_err(|err| {
                        let masked = crate::plugin_dir::hide_home(&err, &checked_home);
                        mask_home(masked)
                    })?;
                if inside {
                    return Err(HarnessError::Unsupported("ri state inside workspace"));
                }
                verify_windows_ri_workspace_path(&workspace, &ws_h, &ws_final)?;
            }
            #[cfg(not(windows))]
            if path_is_inside(&state, &checked_home, &workspace) {
                return Err(HarnessError::Unsupported("ri state inside workspace"));
            }
            let paths = [workspace.to_str(), state.to_str()];
            let [Some(workspace_arg), Some(state_arg)] = paths else {
                return Err(HarnessError::Unsupported("ri needs UTF-8 launch paths"));
            };
            let args = ["--workspace", workspace_arg, "--state-dir", state_arg];
            agent.args.extend(args.map(str::to_owned));
            for directory in [&acp_dir, &ri_dir, &state] {
                crate::private_level(directory).map_err(|err| {
                    let masked = crate::plugin_dir::hide_home(&err, &checked_home);
                    mask_home(masked)
                })?;
            }
            #[cfg(windows)]
            drop(ws_h);
            Ok((agent, workspace))
        })
        .await
        .map_err(|error| HarnessError::Unavailable(error.to_string()))??;
        *cwd = workspace;
        Ok(Some(agent))
    }

    /// The `antigravity` preset: `agy acp` with its state in `gemini_dir`.
    ///
    /// `gemini_dir` is a fleet-owned folder (`<fleet_home>/acp/antigravity`),
    /// and plugin selections go to `<fleet_home>/acp/antigravity/sel/`, so fleet's
    /// conversations and settings stay out of the person's `~/.gemini`; `agy`
    /// keeps its app data in its [`ANTIGRAVITY_APP_DATA_DIR`] subfolder. The sign-in is not isolated:
    /// `agy` keeps it in the OS keyring, so an existing login is reused.
    /// `telemetry = false` passes `--disable-telemetry`. No Google or Gemini
    /// variable is inherited. `gemini_dir` is a `str` because it travels as
    /// an argument string: a lossy conversion could name another folder.
    #[must_use]
    pub fn antigravity(
        agy: impl Into<PathBuf>,
        fleet_home: &Path,
        gemini_dir: &str,
        routed_gemini_dir: Option<&str>,
        telemetry: bool,
    ) -> Self {
        let agy = agy.into();
        let login_hint = format!(
            "run `{} acp --login` once to sign in",
            shell_word(&agy.to_string_lossy())
        );
        let args = |dir: &str| {
            let mut args = vec![
                "acp".to_owned(),
                "--gemini-dir".to_owned(),
                dir.to_owned(),
                "--app-data-dir".to_owned(),
                ANTIGRAVITY_APP_DATA_DIR.to_owned(),
            ];
            if !telemetry {
                args.push("--disable-telemetry".to_owned());
            }
            args
        };
        let mut cfg = Self::new(ANTIGRAVITY_ID, agy)
            .display_name("Antigravity")
            .args(args(gemini_dir))
            .permission_modes(vec![
                PermissionMode::Ask,
                PermissionMode::AcceptEdits,
                PermissionMode::Plan,
                PermissionMode::FullAccess,
            ])
            // Name matching would pick `auto`, which runs an extra review
            // agent (and model cost) on every step.
            .mode_override(PermissionMode::AcceptEdits, "accept-edits")
            .known(KnownAgentCaps {
                resume: true,
                mcp_http: true,
                model_select: true,
                system_prompt: true,
            });
        cfg.agents_dir_plugins = Some(PluginFolders {
            home: fleet_home.to_path_buf(),
            under: ["acp", ANTIGRAVITY_ID, ANTIGRAVITY_SELECTIONS_DIR]
                .iter()
                .collect(),
        });
        cfg.min_version = Some(ANTIGRAVITY_MIN_VERSION);
        cfg.force_mcp_http = true;
        cfg.full_access_on_ask = true;
        cfg.elicitation_form = true;
        cfg.require_model = true;
        cfg.steer_by_prompt = true;
        cfg.compact_by_command = true;
        cfg.login_hint = Some(login_hint);
        cfg.limit_stops = true;
        cfg.antigravity_preset = Some(AntigravityPreset::Explicit);
        if let Some(dir) = routed_gemini_dir {
            cfg.env_from_endpoint = Some(EndpointEnvMapping::Gemini);
            let mut routed = cfg.clone();
            routed.args = args(dir);
            routed.login_hint = None;
            cfg.routed = Some(Arc::new(routed));
        }
        cfg
    }

    /// Record how the preset was registered on both launch variants.
    #[must_use]
    pub fn with_antigravity_registration(mut self, registration: AntigravityPreset) -> Self {
        self.antigravity_preset = Some(registration);
        if let Some(routed) = self.routed.as_mut() {
            Arc::make_mut(routed).antigravity_preset = Some(registration);
        }
        self
    }

    /// The `codex-acp` preset (see [`AcpAgentConfig::claude_acp`]).
    #[must_use]
    pub fn codex_acp(node: impl Into<PathBuf>, prefix: &Path) -> Self {
        Self::new(CODEX_ACP_ID, node)
            .display_name("Codex")
            .version(CODEX_ACP_VERSION)
            .args([npm_bin_path(prefix, CODEX_ACP_PACKAGE, CODEX_ACP_BIN)])
            .inherit_env(CODEX_ACP_INHERIT.iter().copied())
            .endpoint_mapping(EndpointEnvMapping::CodexConfig)
            .permission_modes(vec![
                PermissionMode::Ask,
                PermissionMode::Plan,
                PermissionMode::FullAccess,
            ])
            .known(KnownAgentCaps {
                resume: true,
                mcp_http: true,
                model_select: true,
                system_prompt: false,
            })
    }
}

impl fmt::Debug for AcpAgentConfig {
    /// Lists environment variable *names* only: values may be secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let env_keys: Vec<&str> = self.env.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("AcpAgentConfig")
            .field("id", &self.id)
            .field("display_name", &self.display_name)
            .field("version", &self.version)
            .field("command", &self.command)
            .field("args", &self.args)
            .field("env_keys", &env_keys)
            .field("env_inherit", &self.env_inherit)
            .field("env_from_endpoint", &self.env_from_endpoint)
            .field("max_sessions_per_process", &self.max_sessions_per_process)
            .field("protocol", &self.protocol)
            .field("auth_method", &self.auth_method)
            .field("permission_modes", &self.permission_modes)
            .field("known", &self.known)
            .field("claude_code_plugins", &self.claude_code_plugins)
            .field("agents_dir_plugins", &self.agents_dir_plugins)
            .field("min_version", &self.min_version)
            .field("force_mcp_http", &self.force_mcp_http)
            .field("full_access_on_ask", &self.full_access_on_ask)
            .field("elicitation_form", &self.elicitation_form)
            .field("require_model", &self.require_model)
            .field("steer_by_prompt", &self.steer_by_prompt)
            .field("compact_by_command", &self.compact_by_command)
            .field("login_hint", &self.login_hint)
            .field("limit_stops", &self.limit_stops)
            .finish_non_exhaustive()
    }
}

/// `word` as one shell word: as is when it has only safe characters, else in
/// single quotes (for the sign-in hint the person copies).
fn shell_word(word: &str) -> String {
    // No `=` (a leading `NAME=` is an assignment) and no `~` (expansion).
    let safe = |c: char| c.is_ascii_alphanumeric() || "/._-+:@%,".contains(c);
    if !word.is_empty() && word.chars().all(safe) {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

/// `<prefix>/node_modules/<package>/<bin>` as a string argument.
fn npm_bin_path(prefix: &Path, package: &str, bin: &str) -> String {
    let mut path = prefix.join("node_modules");
    for part in package.split('/').chain(bin.split('/')) {
        path.push(part);
    }
    path.to_string_lossy().into_owned()
}

#[cfg(windows)]
fn resolve_windows_ri_workspace(
    workspace: &Path,
) -> Result<
    (
        PathBuf,
        fleet_core::win_fs::StableFileId,
        std::fs::File,
        PathBuf,
    ),
    HarnessError,
> {
    use std::path::{Component, Prefix};

    use fleet_core::win_fs as w;

    let unsupported = || HarnessError::Unsupported("ri requires a local workspace path");
    let abs_ws = std::path::absolute(workspace)?;
    let mut comps = abs_ws.components();
    let drive = match comps.next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => drive,
            _ => return Err(unsupported()),
        },
        _ => return Err(unsupported()),
    };
    if !matches!(comps.next(), Some(Component::RootDir)) {
        return Err(unsupported());
    }
    w::ensure_local_drive_letter(drive).map_err(|_| unsupported())?;
    let ws_h = w::resolve_local_reparse_handle_with(&abs_ws, &mut |d| {
        w::ensure_local_drive_letter(d).is_ok()
    })
    .map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            HarnessError::Io(e)
        } else {
            unsupported()
        }
    })?;
    w::ensure_handle_on_local_disk(&ws_h).map_err(|_| unsupported())?;
    let info = w::file_identity(&ws_h).map_err(|_| unsupported())?;
    if !info.is_dir() || info.is_reparse_point() {
        return Err(unsupported());
    }
    let ws_id = info.stable_id().map_err(|_| unsupported())?;
    let final_ws = w::handle_final_path(&ws_h)?;
    let Some(raw) = final_ws.to_str() else {
        return Err(HarnessError::Unsupported("ri needs UTF-8 launch paths"));
    };
    Ok((PathBuf::from(w::strip_verbatim(raw)), ws_id, ws_h, final_ws))
}

#[cfg(windows)]
fn verify_windows_ri_workspace_path(
    workspace: &Path,
    pinned: &std::fs::File,
    expected_final: &Path,
) -> Result<(), HarnessError> {
    use fleet_core::win_fs as w;

    let changed = || HarnessError::Unsupported("ri workspace changed during launch");
    let pinned_id = w::file_identity(pinned)
        .and_then(|info| info.stable_id())
        .map_err(|_| changed())?;
    let pinned_final = w::handle_final_path(pinned).map_err(|_| changed())?;
    let current = w::resolve_local_reparse_handle_with(workspace, &mut |d| {
        w::ensure_local_drive_letter(d).is_ok()
    })
    .map_err(|_| changed())?;
    w::ensure_handle_on_local_disk(&current).map_err(|_| changed())?;
    let info = w::file_identity(&current).map_err(|_| changed())?;
    let current_final = w::handle_final_path(&current).map_err(|_| changed())?;
    if !info.is_dir()
        || info.is_reparse_point()
        || info.stable_id().map_err(|_| changed())? != pinned_id
        || !w::path_eq_ci(&current_final, &pinned_final)
        || !w::path_eq_ci(&current_final, expected_final)
    {
        return Err(changed());
    }
    Ok(())
}

#[cfg(windows)]
fn windows_state_inside_workspace(
    ws_id: fleet_core::win_fs::StableFileId,
    checked_home: &Path,
    state_name: &str,
) -> Result<bool, String> {
    use fleet_core::win_fs as w;

    let read_err = |e: std::io::Error| format!("reading {}: {e}", checked_home.display());
    let pinned = w::open_dir_walk_pinned_no_follow(checked_home).map_err(read_err)?;
    for ancestor in pinned.ancestors() {
        let id = w::file_identity(ancestor)
            .and_then(|info| info.stable_id())
            .map_err(read_err)?;
        if id == ws_id {
            return Ok(true);
        }
    }
    let mut current: Option<std::fs::File> = None;
    for seg in ["acp", "ri", state_name] {
        let parent = current.as_ref().unwrap_or_else(|| pinned.dir());
        match crate::plugin_dir::retry_sharing(|| {
            w::open_child_no_follow(
                parent,
                std::ffi::OsStr::new(seg),
                w::DIR_READ_ACCESS,
                w::SHARE_ALL,
                w::ChildDisposition::OpenExisting,
                w::ChildKind::Directory,
            )
        }) {
            Ok(next) => {
                let id = w::file_identity(&next)
                    .and_then(|info| info.stable_id())
                    .map_err(read_err)?;
                if id == ws_id {
                    return Ok(true);
                }
                current = Some(next);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
            Err(e) => return Err(read_err(e)),
        }
    }
    Ok(false)
}

#[cfg(not(windows))]
fn path_is_inside(candidate: &Path, _existing_base: &Path, root: &Path) -> bool {
    candidate.starts_with(root)
}

#[cfg(windows)]
fn has_exe_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
}

#[cfg(windows)]
fn validate_windows_local_drive_path(path: &Path) -> std::io::Result<u8> {
    use std::os::windows::ffi::OsStrExt as _;
    use std::path::{Component, Prefix};

    let invalid =
        || std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid executable path");
    if !has_exe_extension(path) {
        return Err(invalid());
    }
    let mut comps = path.components();
    let (drive, is_verbatim) = match comps.next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(drive) => (drive, false),
            Prefix::VerbatimDisk(drive) => (drive, true),
            _ => return Err(invalid()),
        },
        _ => return Err(invalid()),
    };
    if !matches!(comps.next(), Some(Component::RootDir)) {
        return Err(invalid());
    }
    let mut has_leaf = false;
    for comp in comps {
        match comp {
            Component::Normal(seg) if seg != "." && seg != ".." => has_leaf = true,
            _ => return Err(invalid()),
        }
    }
    if !has_leaf {
        return Err(invalid());
    }
    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    if wide.contains(&0) || (is_verbatim && wide.contains(&u16::from(b'/'))) {
        return Err(invalid());
    }
    let body = if is_verbatim { &wide[4..] } else { &wide[..] };
    if body.len() <= 3 {
        return Err(invalid());
    }
    let dot = u16::from(b'.');
    let is_sep = |u: u16| u == u16::from(b'\\') || (!is_verbatim && u == u16::from(b'/'));
    if body[3..]
        .split(|&u| is_sep(u))
        .any(|seg| seg == [dot] || seg == [dot, dot])
    {
        return Err(invalid());
    }
    Ok(drive)
}

#[cfg(windows)]
pub(crate) struct VerifiedLaunch {
    pub(crate) path: PathBuf,
    pub(crate) home_forms: Vec<String>,
    pin: Option<(fleet_core::win_fs::PinnedParent, std::fs::File)>,
}

#[cfg(windows)]
impl fmt::Debug for VerifiedLaunch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedLaunch")
            .field("path", &self.path)
            .field("pinned", &self.pin.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(windows)]
fn pin_windows_executable(
    path: &Path,
) -> std::io::Result<(
    PathBuf,
    ExecutableId,
    fleet_core::win_fs::PinnedParent,
    std::fs::File,
)> {
    let drive = validate_windows_local_drive_path(path)?;
    fleet_core::win_fs::ensure_local_drive_letter(drive)?;
    let (parent, leaf) = fleet_core::win_fs::open_parent_and_leaf_no_follow(path)?;
    let file = fleet_core::win_fs::open_child_no_follow(
        parent.dir(),
        &leaf,
        fleet_core::win_fs::FILE_READ_DATA | fleet_core::win_fs::FILE_READ_ATTRIBUTES,
        fleet_core::win_fs::SHARE_READ,
        fleet_core::win_fs::ChildDisposition::OpenExisting,
        fleet_core::win_fs::ChildKind::File,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&file)?;
    let info = fleet_core::win_fs::file_identity(&file)?;
    if info.is_dir() || info.is_reparse_point() {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    let identity = info.stable_id()?;
    let final_path = fleet_core::win_fs::handle_final_path(&file)?;
    if !has_exe_extension(&final_path) {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    Ok((final_path, identity, parent, file))
}

fn executable_identity(path: &Path) -> std::io::Result<(PathBuf, ExecutableId)> {
    #[cfg(windows)]
    {
        let (final_path, identity, _parent, _file) = pin_windows_executable(path)?;
        Ok((final_path, identity))
    }
    #[cfg(not(windows))]
    {
        let path = path.canonicalize()?;
        let metadata = path.metadata()?;
        if !metadata.is_file() {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        #[cfg(unix)]
        let identity = {
            use std::os::unix::fs::MetadataExt as _;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(not(unix))]
        let identity = (0, 0);
        Ok((path, identity))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use fleet_harness::endpoint::Secret;

    use super::*;

    fn endpoint(auth: ResolvedAuth) -> ResolvedEndpoint {
        ResolvedEndpoint {
            name: "proxy".into(),
            api: EndpointApi::OpenAiResponses,
            base_url: "http://127.0.0.1:9000/r/tok".into(),
            auth,
            headers: BTreeMap::new(),
            compat: fleet_core::endpoint::EndpointCompat::default(),
            model_override: None,
        }
    }

    fn get<'a>(env: &'a [(String, Option<String>)], key: &str) -> Option<&'a Option<String>> {
        env.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    #[test]
    fn claude_preset_runs_node_on_the_pinned_bin() {
        let cfg = AcpAgentConfig::claude_acp("/usr/bin/node", Path::new("/opt/fleet/acp"));
        assert_eq!(cfg.id, "claude-acp");
        assert_eq!(cfg.version, "0.100.0");
        assert_eq!(cfg.command, PathBuf::from("/usr/bin/node"));
        assert_eq!(cfg.args.len(), 1);
        assert_eq!(
            Path::new(&cfg.args[0]),
            Path::new(
                "/opt/fleet/acp/node_modules/@agentclientprotocol/claude-agent-acp/dist/index.js"
            )
        );
        assert_eq!(cfg.max_sessions_per_process, 16);
        assert!(cfg.known.resume && cfg.known.mcp_http);
        assert_eq!(cfg.env_inherit, ["ANTHROPIC_*", "CLAUDE_*"]);
    }

    #[test]
    fn codex_preset_pins_version() {
        let cfg = AcpAgentConfig::codex_acp("node", Path::new("/p"));
        assert_eq!(cfg.id, "codex-acp");
        assert_eq!(cfg.version, "2.5.0");
        assert!(Path::new(&cfg.args[0]).ends_with("@agentclientprotocol/codex-acp/dist/index.js"));
        assert_eq!(cfg.env_inherit, ["OPENAI_*", "CODEX_*"]);
    }

    #[test]
    fn antigravity_launch_isolates_app_data_and_honors_the_telemetry_option() {
        let home = Path::new("fleet home");
        let gemini_dir = "fleet home/acp/antigravity";
        let opted_out = AcpAgentConfig::antigravity("agy", home, gemini_dir, None, false);
        let opted_in = AcpAgentConfig::antigravity("agy", home, gemini_dir, None, true);
        let args = [
            "acp",
            "--gemini-dir",
            gemini_dir,
            "--app-data-dir",
            "antigravity-cli",
        ];

        assert_eq!(opted_in.args, args);
        assert_eq!(
            opted_out.args,
            [args.as_slice(), &["--disable-telemetry"]].concat()
        );
    }

    #[test]
    fn antigravity_registration_keeps_the_routed_origin_and_launch() {
        for origin in [
            AntigravityPreset::AutoRegistered,
            AntigravityPreset::Explicit,
        ] {
            let native = AcpAgentConfig::antigravity(
                "agy",
                Path::new("fleet home"),
                "native",
                Some("routed"),
                false,
            )
            .with_antigravity_registration(origin);
            let routed = native.routed.as_deref().unwrap();
            assert_eq!(native.antigravity_preset, Some(origin));
            assert_eq!(routed.antigravity_preset, Some(origin));
            assert_ne!(native.args, routed.args);
        }
    }

    #[test]
    fn codex_mapping_keeps_the_secret_out_of_the_config_json() {
        let ep = endpoint(ResolvedAuth::Bearer(Secret::new("sk-secret")));
        let env = EndpointEnvMapping::CodexConfig.env_edits(&ep);
        let json = get(&env, "CODEX_CONFIG").unwrap().clone().unwrap();
        assert!(!json.contains("sk-secret"));
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["model_provider"], CODEX_PROVIDER_ID);
        assert_eq!(
            v["model_providers"][CODEX_PROVIDER_ID]["base_url"],
            "http://127.0.0.1:9000/r/tok"
        );
        assert_eq!(
            v["model_providers"][CODEX_PROVIDER_ID]["env_key"],
            CODEX_KEY_ENV
        );
        assert_eq!(get(&env, CODEX_KEY_ENV), Some(&Some("sk-secret".into())));
    }

    #[test]
    fn generic_mapping_writes_named_vars() {
        let ep = endpoint(ResolvedAuth::ApiKey(Secret::new("k")));
        let env = EndpointEnvMapping::Vars {
            base_url: Some("X_URL".into()),
            bearer: None,
            api_key: Some("X_KEY".into()),
        }
        .env_edits(&ep);
        assert_eq!(get(&env, "X_URL"), Some(&Some(ep.base_url.clone())));
        assert_eq!(get(&env, "X_KEY"), Some(&Some("k".into())));
    }

    #[test]
    fn claude_mapping_reuses_the_harness_translation() {
        let env = EndpointEnvMapping::Claude.env_edits(&endpoint(ResolvedAuth::None));
        assert!(get(&env, "ANTHROPIC_BASE_URL").is_some());
    }

    #[test]
    fn debug_hides_env_values() {
        let cfg = AcpAgentConfig::new("x", "/bin/x").env("TOKEN", "hunter2");
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("TOKEN") && !dbg.contains("hunter2"));
    }

    #[test]
    fn ri_executable_identity_detects_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("ri.exe");
        let other = dir.path().join("other.exe");
        std::fs::write(&bin, b"first").unwrap();
        std::fs::write(&other, b"second").unwrap();
        assert!(executable_identity(dir.path()).is_err());

        let agent = AcpAgentConfig::ri(&bin, dir.path());
        assert!(agent.launch_command().is_ok());

        let moved = dir.path().join("moved.exe");
        std::fs::rename(&bin, &moved).unwrap();
        std::fs::rename(&other, &bin).unwrap();
        assert!(agent.launch_command().is_err());

        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt as _;
            use std::process::{Command, Stdio};

            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            let link = dir.path().join("ri-link.exe");
            match std::os::windows::fs::symlink_file(&moved, &link) {
                Ok(()) => {
                    assert!(
                        executable_identity(&link).is_err(),
                        "symlinked executable must be refused"
                    );
                }
                Err(err) if err.raw_os_error() == Some(1314) => {}
                Err(err) => panic!("unexpected symlink error: {err}"),
            }

            let real_dir = dir.path().join("real-dir");
            let junc_dir = dir.path().join("junc-dir");
            std::fs::create_dir(&real_dir).unwrap();
            std::fs::write(real_dir.join("ri.exe"), b"target").unwrap();
            let status = Command::new("powershell.exe")
                .args([
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "New-Item -ItemType Junction -Path $env:FLEET_JUNC_PATH -Target $env:FLEET_JUNC_TARGET | Out-Null",
                ])
                .env("FLEET_JUNC_PATH", &junc_dir)
                .env("FLEET_JUNC_TARGET", &real_dir)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status()
                .unwrap();
            assert!(status.success(), "junction creation failed: {status}");
            let res = executable_identity(&junc_dir.join("ri.exe"));
            let _ = std::fs::remove_dir(&junc_dir);
            assert!(res.is_err(), "executable behind a junction must be refused");
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn ri_launch_refuses_home_inside_workspace_without_creating_state_dir() {
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let workspace = tmp.path().join("ws");
        std::fs::create_dir(&workspace).unwrap();
        let nested_home = workspace.join("fleet-home");
        fleet_core::win_ipc_acl::ensure_private_dir(&nested_home).unwrap();

        let agent = AcpAgentConfig::ri(PathBuf::from("ri.exe"), &nested_home);
        let mut cwd = workspace.clone();
        let err = agent.ri_launch(&mut cwd).await.unwrap_err();
        assert!(
            matches!(err, HarnessError::Unsupported("ri state inside workspace")),
            "expected containment refusal, got {err:?}"
        );
        assert!(
            !nested_home.join("acp").exists(),
            "state directories must not be created inside workspace"
        );

        let mut same_cwd = nested_home.clone();
        let same_err = agent.ri_launch(&mut same_cwd).await.unwrap_err();
        assert!(
            matches!(
                same_err,
                HarnessError::Unsupported("ri state inside workspace")
            ),
            "expected equal-root refusal, got {same_err:?}"
        );
        assert!(!nested_home.join("acp").exists());

        let sibling_home = tmp.path().join("ws2");
        fleet_core::win_ipc_acl::ensure_private_dir(&sibling_home).unwrap();
        let sibling_agent = AcpAgentConfig::ri(PathBuf::from("ri.exe"), &sibling_home);
        let mut sibling_cwd = workspace.clone();
        let launched = sibling_agent
            .ri_launch(&mut sibling_cwd)
            .await
            .unwrap()
            .unwrap();
        assert!(launched.args.iter().any(|arg| arg == "--state-dir"));
        assert!(sibling_home.join("acp").join("ri").is_dir());
    }

    #[cfg(windows)]
    #[test]
    fn ri_launch_command_refuses_replaced_windows_executable() {
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let home = tmp.path().join("home");
        fleet_core::win_ipc_acl::ensure_private_dir(&home).unwrap();
        let binary = tmp.path().join("ri.exe");
        let replacement = tmp.path().join("ri-other.exe");
        let kept_old = tmp.path().join("ri-old.exe");
        std::fs::write(&binary, b"first").unwrap();
        std::fs::write(&replacement, b"second").unwrap();

        let agent = AcpAgentConfig::ri(&binary, &home);
        assert!(agent.launch_command().is_ok());

        // Move the original aside so the replacement carries a distinct file ID.
        std::fs::rename(&binary, &kept_old).unwrap();
        std::fs::rename(&replacement, &binary).unwrap();
        let err = agent.launch_command().unwrap_err();
        assert!(
            matches!(
                err,
                HarnessError::Unavailable(ref msg)
                    if msg == "Check [ri].binary; ri works after the person restarts Fleet"
            ),
            "expected unavailable error for replaced binary, got {err:?}"
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn ri_launch_masks_windows_fleet_home_in_errors() {
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let tmp_str = tmp.path().to_string_lossy().into_owned();
        let workspace = tmp.path().join("ws");
        std::fs::create_dir(&workspace).unwrap();

        // Unprotected home error masks the configured home path.
        let bad_home = tmp.path().join("unprotected-home");
        std::fs::create_dir(&bad_home).unwrap();
        let agent = AcpAgentConfig::ri(PathBuf::from("ri.exe"), &bad_home);
        let mut cwd = workspace.clone();
        let err = agent.ri_launch(&mut cwd).await.unwrap_err();
        let HarnessError::Unavailable(home_msg) = err else {
            panic!("expected unavailable error, got {err:?}");
        };
        assert!(home_msg.contains("$FLEET_HOME"), "{home_msg}");
        assert!(!home_msg.contains(&tmp_str), "{home_msg}");

        // Unprotected state parent under a private home masks the home path.
        let good_home = tmp.path().join("private-home");
        fleet_core::win_ipc_acl::ensure_private_dir(&good_home).unwrap();
        std::fs::create_dir(good_home.join("acp")).unwrap();
        let agent2 = AcpAgentConfig::ri(PathBuf::from("ri.exe"), &good_home);
        let mut cwd2 = workspace.clone();
        let err2 = agent2.ri_launch(&mut cwd2).await.unwrap_err();
        let HarnessError::Unavailable(level_msg) = err2 else {
            panic!("expected unavailable error, got {err2:?}");
        };
        assert!(level_msg.contains("$FLEET_HOME"), "{level_msg}");
        assert!(!level_msg.contains(&tmp_str), "{level_msg}");
    }

    #[cfg(windows)]
    #[test]
    fn windows_executable_identity_rejects_unc_relative_device_and_dot_paths() {
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let binary = tmp.path().join("ri.exe");
        std::fs::write(&binary, b"bin").unwrap();
        assert!(executable_identity(&binary).is_ok());

        let parent_traversal = tmp.path().join("sub").join("..").join("ri.exe");
        let cur_dir_path = tmp.path().join(".").join("ri.exe");
        for rejected in [
            Path::new(r"\\server\share\ri.exe"),
            Path::new(r"\\?\UNC\server\share\ri.exe"),
            Path::new(r"\\.\C:\ri.exe"),
            Path::new(r"\\?\Volume{00000000-0000-0000-0000-000000000000}\ri.exe"),
            Path::new(r"\\?\C:/ri.exe"),
            Path::new("ri.exe"),
            Path::new(r".\ri.exe"),
            Path::new(r"..\ri.exe"),
            Path::new(r"\ri.exe"),
            Path::new(r"C:ri.exe"),
            Path::new(r"C:\"),
            Path::new(r"C:\dir\..\ri.exe"),
            parent_traversal.as_path(),
            cur_dir_path.as_path(),
        ] {
            let err = executable_identity(rejected).unwrap_err();
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::InvalidInput,
                "expected InvalidInput for {}, got {err}",
                rejected.display()
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_ri_requires_exe_and_launches_verified_binary_via_supervisor() {
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let home = tmp.path().join("home");
        fleet_core::win_ipc_acl::ensure_private_dir(&home).unwrap();

        let extless = tmp.path().join("ri");
        let cmd_script = tmp.path().join("ri.cmd");
        let verified_exe = tmp.path().join("ri.exe");
        let suffixed_sibling = tmp.path().join("ri.exe.exe");

        std::fs::write(&extless, b"not-exe").unwrap();
        std::fs::write(&cmd_script, b"@echo off\r\n").unwrap();
        std::fs::copy(std::env::current_exe().unwrap(), &verified_exe).unwrap();
        std::fs::write(&suffixed_sibling, b"not-a-valid-image").unwrap();

        assert_eq!(
            executable_identity(&extless).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            executable_identity(&cmd_script).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        let extless_agent = AcpAgentConfig::ri(&extless, &home);
        assert!(
            extless_agent.unavailable_reason.is_some(),
            "extensionless binary must report unavailable"
        );
        assert!(extless_agent.launch_command().is_err());
        let cmd_agent = AcpAgentConfig::ri(&cmd_script, &home);
        assert!(
            cmd_agent.unavailable_reason.is_some(),
            "batch script must report unavailable"
        );
        let unc_agent = AcpAgentConfig::ri(Path::new(r"\\server\share\ri.exe"), &home);
        assert!(
            unc_agent.unavailable_reason.is_some(),
            "UNC binary must report unavailable"
        );

        let exe_agent = AcpAgentConfig::ri(&verified_exe, &home);
        assert!(
            exe_agent.unavailable_reason.is_none(),
            "local .exe must be available: {:?}",
            exe_agent.unavailable_reason
        );
        let launch = exe_agent.launch_command().unwrap();
        let supervisor = fleet_proc::Supervisor::new();
        let spec = fleet_proc::SpawnSpec::new(&launch.path)
            .args(["--exact", "__nonexistent_probe__"])
            .stdin(fleet_proc::StdioMode::Null)
            .stdout(fleet_proc::StdioMode::Piped)
            .stderr(fleet_proc::StdioMode::Null);
        let child = supervisor.spawn(spec).unwrap();
        drop(launch);
        let status = child.wait().await.unwrap();
        assert!(status.success(), "verified exe exited with {status:?}");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_ri_launch_allows_distinct_case_sensitive_sibling_home() {
        use std::os::windows::process::CommandExt as _;

        let tmp = crate::test_tempdir::tempdir().unwrap();
        let cs_root = tmp.path().join("cs");
        std::fs::create_dir(&cs_root).unwrap();
        let ok = std::process::Command::new("fsutil.exe")
            .args(["file", "setCaseSensitiveInfo"])
            .arg(&cs_root)
            .arg("enable")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(0x0800_0000)
            .status()
            .is_ok_and(|s| s.success());
        if !ok {
            eprintln!("skipping NTFS per-directory case-sensitivity check");
            return;
        }

        let workspace = cs_root.join("Repo");
        let sibling_home = cs_root.join("repo");
        std::fs::create_dir(&workspace).unwrap();
        fleet_core::win_ipc_acl::ensure_private_dir(&sibling_home).unwrap();

        let agent = AcpAgentConfig::ri(PathBuf::from("ri.exe"), &sibling_home);
        let mut cwd = workspace.clone();
        let launched = agent.ri_launch(&mut cwd).await.unwrap().unwrap();
        assert!(launched.args.iter().any(|arg| arg == "--state-dir"));
        assert!(sibling_home.join("acp").join("ri").is_dir());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_ri_launch_refuses_unc_device_junction_alias_and_missing_ws() {
        use std::os::windows::process::CommandExt as _;

        let tmp = crate::test_tempdir::tempdir().unwrap();
        let container = tmp.path().join("container");
        let home = container.join("fleet-home");
        fleet_core::win_ipc_acl::ensure_private_dir(&container).unwrap();
        fleet_core::win_ipc_acl::ensure_private_dir(&home).unwrap();
        let agent = AcpAgentConfig::ri(PathBuf::from("ri.exe"), &home);

        // UNC and device workspace paths fail Unsupported before any network I/O.
        for bad in [
            PathBuf::from(r"\\127.0.0.1\nonexistent_fleet_share\ws"),
            PathBuf::from(r"\\?\UNC\127.0.0.1\nonexistent_fleet_share\ws"),
            PathBuf::from(r"\\.\C:\ws"),
        ] {
            let mut cwd = bad.clone();
            let err = agent.ri_launch(&mut cwd).await.unwrap_err();
            assert!(
                matches!(err, HarnessError::Unsupported(_)),
                "expected Unsupported for {}, got {err:?}",
                bad.display()
            );
        }

        // Missing local workspace path returns HarnessError::Io.
        let mut missing = tmp.path().join("does-not-exist");
        let missing_err = agent.ri_launch(&mut missing).await.unwrap_err();
        assert!(
            matches!(missing_err, HarnessError::Io(_)),
            "expected Io for missing workspace, got {missing_err:?}"
        );

        // Local junction pointing to an ancestor of home is refused by StableFileId.
        let ws_junction = tmp.path().join("ws-alias");
        let status = std::process::Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:J_LINK -Target $env:J_TARGET | Out-Null",
            ])
            .env("J_LINK", &ws_junction)
            .env("J_TARGET", &container)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(0x0800_0000)
            .status()
            .unwrap();
        assert!(status.success(), "create junction failed: {status}");
        let mut j_cwd = ws_junction.clone();
        let j_err = agent.ri_launch(&mut j_cwd).await.unwrap_err();
        assert!(
            matches!(
                j_err,
                HarnessError::Unsupported("ri state inside workspace")
            ),
            "expected containment refusal for junction alias, got {j_err:?}"
        );
        assert!(!home.join("acp").exists());

        // Distinct sibling workspace under home (not containing state) succeeds.
        let sibling_ws = home.join("other-ws");
        std::fs::create_dir(&sibling_ws).unwrap();
        let mut sib_cwd = sibling_ws.clone();
        let launched = agent.ri_launch(&mut sib_cwd).await.unwrap().unwrap();
        assert!(launched.args.iter().any(|arg| arg == "--state-dir"));
        assert!(home.join("acp").join("ri").is_dir());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_ri_containment_retries_sharing_violation_and_refuses_ws_swap() {
        use fleet_core::{win_fs as w, win_ipc_acl as acl};
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let (home, ws) = (tmp.path().join("fleet-home"), tmp.path().join("ws"));
        acl::ensure_private_dir(&home).unwrap();
        std::fs::create_dir(&ws).unwrap();

        let home_h = w::open_dir_walk_no_follow(&home).unwrap();
        let held = acl::create_private_child_dir_new(&home_h, std::ffi::OsStr::new("acp")).unwrap();
        let (_, ws_id, _ws_h, _) = resolve_windows_ri_workspace(&ws).unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let retries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let retries_hook = Arc::clone(&retries);
        let releaser = std::thread::spawn(move || {
            let _ = rx.recv_timeout(std::time::Duration::from_secs(5));
            drop(held);
        });
        let inside = crate::plugin_dir::with_sharing_retry_hook(
            move |_| {
                if retries_hook.fetch_add(1, std::sync::atomic::Ordering::AcqRel) == 0 {
                    let _ = tx.send(());
                }
            },
            || windows_state_inside_workspace(ws_id, &home, "state-id"),
        )
        .unwrap();
        releaser.join().unwrap();
        assert!(!inside);
        assert!(retries.load(std::sync::atomic::Ordering::Acquire) >= 1);

        // Local reparse ancestor matching the pinned handle and final path is accepted.
        let (real_parent, junc_parent) = (
            tmp.path().join("real-parent"),
            tmp.path().join("junc-parent"),
        );
        let nested_ws = real_parent.join("nested-ws");
        std::fs::create_dir_all(&nested_ws).unwrap();
        w::create_ntfs_junction(&junc_parent, &real_parent).unwrap();
        let junc_ws = junc_parent.join("nested-ws");
        let (_, _, nested_h, nested_final) = resolve_windows_ri_workspace(&junc_ws).unwrap();
        verify_windows_ri_workspace_path(&junc_ws, &nested_h, &nested_final).unwrap();
        drop(nested_h);

        // Swapping workspace to a new directory or a junction redirect is refused.
        let other_dir = tmp.path().join("ws-other");
        std::fs::create_dir(&other_dir).unwrap();
        for swap_kind in [0u8, 1u8, 2u8] {
            let swap_home = tmp.path().join(format!("swap-home-{swap_kind}"));
            let swap_ws = tmp.path().join(format!("swap-ws-{swap_kind}"));
            let moved = tmp.path().join(format!("swap-moved-{swap_kind}"));
            acl::ensure_private_dir(&swap_home).unwrap();
            std::fs::create_dir(&swap_ws).unwrap();
            let mut agent = AcpAgentConfig::ri(PathBuf::from("ri.exe"), &swap_home);
            let other = other_dir.clone();
            agent.ws_resolve_hook = Some(Arc::new(move |resolved: &Path| {
                std::fs::rename(resolved, &moved).unwrap();
                match swap_kind {
                    0 => std::fs::create_dir(resolved).unwrap(),
                    1 => w::create_ntfs_junction(resolved, &other).unwrap(),
                    _ => w::create_ntfs_junction(resolved, &moved).unwrap(),
                }
            }));
            let mut cwd = swap_ws;
            let err = agent.ri_launch(&mut cwd).await.unwrap_err();
            assert!(matches!(
                err,
                HarnessError::Unsupported("ri workspace changed during launch")
            ));
            assert!(!swap_home.join("acp").exists());
        }
    }
}
