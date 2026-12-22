//! `$FLEET_HOME/config.toml` and the driver set it selects.
//!
//! ```toml
//! [daemon]                      # fleet_daemon::DaemonConfig
//! git_budget = 8
//! [daemon.limits]               # agent limits: defaults and bounds shown (see below)
//! max_delegation_depth = 10     # how deep delegates nest, 0..=32 (0: no delegation)
//! max_tree_concurrency = 64     # delegates running at once per root session tree, 1..=1024
//! max_tree_delegations = 4096   # delegations one tree may create, 1..=1000000
//! max_tree_queue = 512          # delegations one tree keeps waiting, 1..=65536
//! max_prompt_bytes = 65536      # longest delegate prompt / agent message, 1 KiB..=1 MiB
//! max_queued_bytes = 67108864   # prompts and messages held in queues, daemon-wide, 1 MiB..=1 GiB
//! send_message_burst = 10       # fleet_send_message: a burst of this many per sender...
//! send_message_interval = 3000  # ...then one per this many ms, 100..=600000
//! max_queued_messages = 16      # agent messages held for one recipient, 1..=1024
//! notice_quiet = 750            # ms; completion notices batched after the latest, 0..=60000
//! notice_cap = 2500             # ms; ...but held at most this long, 0..=600000
//! max_live_sessions = 256       # sessions with a live agent, 1..=8192; delegations wait queued for one
//! max_starting = 16             # sessions starting at once, 1..=1024 (applies at start)
//! idle_park_after = 900         # s; idle sessions are parked after this, 10..=604800
//! [daemon.mcp_http]             # opt-in HTTP MCP endpoint (loopback + bearer)
//! enabled = false               # default; the token is run/mcp.token (0600)
//! addr = "127.0.0.1:0"          # default; the URL is in daemon.json / `fleet status`
//!
//! [[endpoints]]                 # generic endpoint profiles (see docs/ARCHITECTURE.md §8)
//! name = "gateway"
//! api = "anthropic"             # anthropic | open_ai_responses | open_ai_chat | gemini
//! base_url = "https://llm.example.com"
//! via = "gateway"               # default; or "direct"
//! auth = { kind = "bearer", secret = "env:GATEWAY_KEY" }   # env:NAME | file:PATH | keychain:SERVICE/ACCOUNT
//!
//! [[account_proxy]]             # a CLIProxyAPI connection -> profiles `cpa-claude`, `cpa-codex`, `cpa-chat`
//! name = "cpa"
//! url = "http://127.0.0.1:8317" # or "env:CPA_URL" in the daemon environment
//! client_key = "env:CPA_CLIENT_KEY"   # omit for a proxy without client keys
//! keep_chat_on_one_account = true     # default: X-Session-ID / X-Parent-Session-ID
//!
//! [gateway]                     # memory bounds (all optional)
//! max_buffered_mib = 256        # request bodies held for replay; over budget = stream through
//! max_request_mib = 8           # replay/rewrite limit; larger bodies stream once (rewrite routes: 413)
//! # Unknown lengths reserve max_request_mib (4x for rewrites); size max_buffered_mib accordingly.
//! request_body_timeout_secs = 60
//! tracked_sessions = 8192       # account-proxy tracker (default 2 x max_live_sessions, >= 4096)
//!
//! [mcp]
//! max_subscriptions = 256       # per MCP bridge connection (others: 64)
//!
//! [mcp_servers]                 # managed MCP servers (`fleet mcp-server`)
//! agent_sign_in = false         # default; true lets local agent sessions start, wait for,
//!                               # finish and cancel OAuth sign-in (read at start; see below)
//!
//! [canopy]
//! origin = "https://app.unstoppable.ai" # default; staging or loopback may be set here
//! [agents.build]                # build environment of fleet-run agents (ARCHITECTURE section 7)
//! enabled = false               # default; set true to use ferric for agent builds
//! # ferric_home = "..."         # absolute path; defaults to FERRIC_HOME or $HOME/.ferric
//! incremental = false           # CARGO_INCREMENTAL=0 for agents (true: add no override)
//!
//! [claude]
//! enabled = true                # default
//! account_proxy = "cpa"         # route Claude sessions through the connection (or: endpoint = "<profile>")
//! quota_account_proxy = "cpa"   # read the account quota of Claude sessions routed through
//!                               # this [[account_proxy]] (its management_key; default: off)
//! binary = "claude"             # default; unset: PATH, then fixed dirs (below)
//! extra_args = ["--effort", "low"]
//! setting_sources = ["project"] # user | project | local (default: none; see below)
//!
//! [acp]
//! node = "node"                 # default
//! prefix = "/opt/fleet-acp"     # npm prefix the adapters were installed into
//!                               # (default: $FLEET_HOME/acp)
//! agents = ["claude-acp", "codex-acp"]   # replaces the default ["antigravity"]
//! default_agent = "claude-acp"
//! [[acp.custom]]
//! id = "my-agent"
//! command = "/usr/local/bin/my-agent"
//! args = ["--acp"]
//! env = { MY_FLAG = "1" }
//! # model_select = true        # allow explicit model changes after creation
//!
//! # Native Antigravity terms: section 6 (https://antigravity.google/terms)
//! # permits running unmodified agy through ACP. agy signs in directly; Fleet
//! # never handles the credential. Violations may suspend Antigravity access,
//! # with an appeal path and no impact on the broader Google account.
//! # Fleet does not cap sessions or automatic turns per account. Your plan
//! # quota limits use, and Fleet respects quota stops.
//! #
//! # Google account risk: A Google-issued Gemini API key does not reuse your sign-in.
//! # If CLIProxyAPI reuses that sign-in for account_proxy or quota_account_proxy, it
//! # holds and uses the credential outside Google's Antigravity client; fleet does
//! # not read or keep it. With quota_account_proxy, the proxy uses that sign-in to
//! # call Google's internal quota endpoint for the same Google account that native
//! # agy uses. Google's Antigravity terms
//! # (https://antigravity.google/terms, section 6) state:
//! # “[…] using entitlements or credentials […] directly within third-party
//! # software, tools, or services outside the official Antigravity runtime; […]”
//! # Use this only with an account you accept losing. Leave both keys unset to
//! # keep the native path off the proxy.
//! # Setting [antigravity] account_proxy in config.toml opts you in for the whole
//! # daemon. An Antigravity root session an agent creates uses that default.
//! # --no-endpoint opts a session and all its Antigravity delegates out of the
//! # default route. If you record an opt-out on an ancestor later, already-running
//! # descendants keep their route until they end or you stop them.
//! [antigravity]                 # the `antigravity` ACP preset (`agy acp`)
//! enabled = true                # default; false disables only the built-in preset
//! delegates = true              # default; opt out with false to control cost and quota
//! auto_resume = true            # default; false skips automatic recovery and usage retries
//! # account_proxy = "cpa"       # optional Gemini API-key mode; native by default
//! binary = "agy"                # default; unset: PATH, then fixed dirs (below)
//! telemetry = false             # default: pass --disable-telemetry
//! # quota_account_proxy = "cpa" # read the account quota through this
//!                               # [[account_proxy]]'s management_key (default: off)
//! # quota_account = "0a1b2c3d"  # with it: the auth_index of that proxy's
//!                               # credential for the account agy signs in with
//!
//! [codex]
//! enabled = true                # default
//! account_proxy = "cpa"         # or: endpoint = "<profile>"
//! quota_account_proxy = "cpa"   # as [claude] quota_account_proxy, for Codex
//! binary = "codex"
//! ```
//!
//! Unknown keys are rejected: a typo in a config that silently does nothing
//! is worse than a daemon that refuses to start with a pointed message.
//!
//! Without `binary` (or `[acp] node`), fleetd runs the bare name from `PATH`,
//! else the first executable in `/opt/homebrew/bin`, `/usr/local/bin`,
//! `~/.local/bin` or `~/.cargo/bin`. It chooses once at startup: restart fleetd
//! after an install. An explicit value, even `binary = "claude"`, turns this off.
//!
//! The account proxy is simpler without this file: `fleet proxy set --url
//! <url> [--key-ref <ref>]` (or the GUI) checks a proxy and stores one
//! connection, `cpa`, in the daemon (URL and key *reference* only), which
//! becomes the default route of new Claude and Codex sessions unless
//! `[claude]`/`[codex]` name an `endpoint` or `account_proxy` here. An
//! `[[account_proxy]]` here wins over it: the API then shows this one
//! (read-only; `fleet proxy test` still refreshes its models) and ignores the
//! stored one. fleetd never rewrites this file. Models are discovered only on
//! `set` and `test`, never automatically (see docs/ARCHITECTURE.md §8).
//!
//! `[claude] setting_sources` is where Claude Code reads settings, memory
//! (`CLAUDE.md`) and skills from (`--setting-sources`). It is only the
//! fallback: the sources in force for a Claude launch are, first match wins,
//!
//! 1. the choice stored in the daemon (`kv` key `claude.setting_sources`),
//!    made in the app's Settings > Harnesses or with `fleet harnesses set
//!    claude --setting-sources`; fleetd never writes this file, and resetting the
//!    choice there forgets it so this key applies again;
//! 2. this key;
//! 3. none (the default): a fleet-run Claude agent then ignores the
//!    repository's `CLAUDE.md`, `.claude/skills` and `.claude/settings.json`.
//!
//! The daemon resolves them at every launch (new session, resume, restart,
//! delegate), so a change applies to the processes started after it; an
//! agent already running keeps its flags until it next starts (ARCHITECTURE
//! section 7, "Claude Code adapter").
//!
//! The agent limits in `[daemon.limits]` (above) work the same way: each one
//! in force is, first match wins, the value stored in the daemon (`kv` key
//! `limits`, set in the app's Settings > Limits or with `fleet daemon limits
//! set`; resetting forgets it), this file's key, the default. A stored value
//! is checked against the bounds above and refused outside them; a value in
//! this file outside them is brought to the nearest bound at start, with a
//! warning saying what it became. Only single values are checked: no
//! combination of limits is ever refused. Every limit applies
//! at once except `max_starting`, which sizes the session admission when
//! fleetd starts and so applies at the next start. Lowering a limit never
//! stops work already admitted; raising the tree concurrency or the live
//! sessions admits queued delegates at once (ARCHITECTURE section 9,
//! "Limits"). A delegation blocked by either waits queued, never fails for
//! it. A note, not a rule: a tree's running delegates hold live sessions
//! that cannot be parked, so with `max_tree_concurrency` near
//! `max_live_sessions` a few busy trees can use every live session and other
//! trees' delegations wait until one frees (the defaults keep a quarter, 64
//! of 256). fleetd allows it, and `fleet daemon limits` and Settings > Limits
//! say so. The other `[daemon.limits]` keys
//! (`item_flush_interval`, `blob_gc_interval`, `blob_gc_min_age`,
//! `catalog_quiet`, `catalog_cap`, `handoff_context_bytes`) are internal
//! tuning, read once at start.
//!
//! `[mcp_servers] agent_sign_in = true` lets a local agent session (one
//! fleet runs, never Remote Control or a caller fleetd cannot verify) call the
//! four managed-MCP OAuth sign-in methods, which are otherwise the person's
//! alone: start, wait, finish and cancel (`fleet mcp-server login`). The
//! person still approves each sign-in in the browser, and each call is audited
//! (`fleet::audit`) with the session and the server. Signing out and every
//! other person-only method stay the person's. It is read once at start, and
//! only from this file: no command, MCP tool or stored setting changes it
//! (ARCHITECTURE section 4, "Callers").

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
#[cfg(unix)]
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, bail};
use fleet_core::endpoint::{AntigravityPreset, EndpointApi};
use fleet_core::model::PermissionMode;
use fleet_daemon::config::CanopyOrigin;
use fleet_daemon::endpoints::{
    AccountProxyConfig, EndpointConfig, EndpointDefaults, RoutingConfig,
};
use fleet_daemon::{DaemonConfig, DriverRegistry};
use fleet_harness::{HarnessDriver as _, fake::FakeDriver};
#[cfg(unix)]
use fleet_harness_acp::ANTIGRAVITY_APP_DATA_DIR;
use fleet_harness_acp::{
    ANTIGRAVITY_ID, AcpAgentConfig, AcpDriver, AcpDriverConfig, CLAUDE_ACP_ID, CODEX_ACP_ID,
    EndpointEnvMapping,
};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver, SettingSource, SettingSources};
use fleet_harness_codex::{CodexConfig, CodexDriver};
use fleet_proc::{HARNESS_FALLBACK_DIRS, Supervisor};
#[cfg(unix)]
use rustix::fs::{self, Access, Mode, OFlags};
use serde::{Deserialize, Deserializer};

/// The whole file.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct FileConfig {
    pub(crate) daemon: DaemonConfig,
    pub(crate) claude: ClaudeSection,
    pub(crate) acp: AcpSection,
    ri: RiSection,
    pub(crate) antigravity: AntigravitySection,
    pub(crate) codex: CodexSection,
    pub(crate) endpoints: Vec<EndpointConfig>,
    pub(crate) account_proxy: Vec<AccountProxyConfig>,
    pub(crate) gateway: GatewaySection,
    pub(crate) mcp: McpSection,
    pub(crate) mcp_servers: McpServersSection,
    pub(crate) canopy: CanopySection,
    pub(crate) agents: crate::build_guard::AgentsSection,
}
/// `[gateway]`: memory bounds of the loopback model-API gateway and the
/// account-proxy tracker.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct GatewaySection {
    /// MiB of request bodies the gateway may hold in memory at once so routes
    /// can replay them (default 256). Requests that cannot reserve space
    /// stream through without replay.
    pub(crate) max_buffered_mib: Option<u64>,
    /// Per-request replay/rewrite buffer limit in MiB (default 8). Larger
    /// bodies stream once; required cache-control rewrites return 413.
    /// Unknown lengths reserve this limit (4x for rewrites), so raise
    /// `max_buffered_mib` accordingly to retain buffering.
    pub(crate) max_request_mib: Option<u64>,
    /// Seconds to wait for a request body being buffered (default 60).
    pub(crate) request_body_timeout_secs: Option<u64>,
    /// Sessions whose serving account the tracker remembers (default: twice
    /// the `max_live_sessions` in force, at least 4096; a smaller value is
    /// raised to twice it, with a warning).
    pub(crate) tracked_sessions: Option<usize>,
}

/// `[mcp]`: the MCP bridges' share of the daemon's connection limits.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct McpSection {
    /// Live subscriptions one MCP bridge connection may hold (default 256;
    /// other clients get 64). Each waiting MCP tool holds one.
    pub(crate) max_subscriptions: Option<usize>,
}

/// `[mcp_servers]`: what agents may do with the managed MCP servers.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct McpServersSection {
    /// Let local agent sessions start, wait for, finish and cancel OAuth
    /// sign-in (default false: the person's alone).
    pub(crate) agent_sign_in: bool,
    cli_read: Vec<fleet_daemon::policy::McpCliReadGrant>,
}

/// `[canopy]`: the validated Canopy web origin.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CanopySection {
    #[serde(deserialize_with = "deserialize_canopy_origin")]
    pub(crate) origin: CanopyOrigin,
}

impl Default for CanopySection {
    fn default() -> Self {
        Self {
            origin: CanopyOrigin::production(),
        }
    }
}

fn deserialize_canopy_origin<'de, D>(deserializer: D) -> Result<CanopyOrigin, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    CanopyOrigin::parse(&raw).map_err(serde::de::Error::custom)
}

/// `[claude]`.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ClaudeSection {
    pub(crate) enabled: bool,
    pub(crate) binary: Option<PathBuf>,
    pub(crate) extra_args: Vec<String>,
    /// `None` when the key is absent, so the daemon can say the sources come
    /// from its default rather than from this file.
    pub(crate) setting_sources: Option<Vec<SettingSourceName>>,
    /// Default `[[endpoints]]` profile for Claude sessions.
    pub(crate) endpoint: Option<compact_str::CompactString>,
    /// Default `[[account_proxy]]` connection for Claude sessions.
    pub(crate) account_proxy: Option<compact_str::CompactString>,
    /// The `[[account_proxy]]` whose management API reads the quota of the
    /// accounts that serve Claude sessions (default: none, no quota reads).
    pub(crate) quota_account_proxy: Option<compact_str::CompactString>,
}

impl Default for ClaudeSection {
    fn default() -> Self {
        Self {
            enabled: true,
            binary: None,
            extra_args: Vec::new(),
            setting_sources: None,
            endpoint: None,
            account_proxy: None,
            quota_account_proxy: None,
        }
    }
}

/// A `--setting-sources` entry.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum SettingSourceName {
    User,
    Project,
    Local,
}

impl From<SettingSourceName> for SettingSource {
    fn from(name: SettingSourceName) -> Self {
        match name {
            SettingSourceName::User => Self::User,
            SettingSourceName::Project => Self::Project,
            SettingSourceName::Local => Self::Local,
        }
    }
}

/// `[acp]`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AcpSection {
    pub(crate) node: Option<PathBuf>,
    pub(crate) prefix: Option<PathBuf>,
    pub(crate) agents: Option<Vec<String>>,
    pub(crate) default_agent: Option<String>,
    pub(crate) custom: Vec<CustomAgent>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RiSection {
    binary: Option<PathBuf>,
}

/// `[antigravity]`: options of the `antigravity` ACP preset.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AntigravitySection {
    pub(crate) enabled: bool,
    pub(crate) delegates: bool,
    /// Allow automatic startup continuations and usage-limit retries (default true).
    pub(crate) auto_resume: bool,
    /// The `agy` executable (default `agy` on `PATH`).
    pub(crate) binary: Option<PathBuf>,
    /// Let `agy` send its telemetry (default false: `--disable-telemetry`).
    pub(crate) telemetry: bool,
    /// Opt in to the named `[[account_proxy]]` in Gemini API-key mode.
    pub(crate) account_proxy: Option<compact_str::CompactString>,
    /// The `[[account_proxy]]` that uses its Google sign-in to call Google's
    /// internal quota endpoint for the same account as native `agy` (default: none).
    pub(crate) quota_account_proxy: Option<compact_str::CompactString>,
    /// The `auth_index` of the proxy credential that is the Google account
    /// `agy` signs in with (needed with `quota_account_proxy`).
    pub(crate) quota_account: Option<compact_str::CompactString>,
}

impl Default for AntigravitySection {
    fn default() -> Self {
        Self {
            enabled: true,
            delegates: true,
            auto_resume: true,
            binary: None,
            telemetry: false,
            account_proxy: None,
            quota_account_proxy: None,
            quota_account: None,
        }
    }
}

/// `[[acp.custom]]`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CustomAgent {
    pub(crate) id: String,
    pub(crate) command: PathBuf,
    catalog_command: Option<PathBuf>,
    #[serde(default)]
    catalog_args: Vec<String>,
    #[serde(default)]
    pub(crate) args: Vec<String>,
    #[serde(default)]
    pub(crate) env: BTreeMap<String, String>,
    #[serde(default)]
    pub(crate) display_name: Option<String>,
    permission_modes: Option<Vec<PermissionMode>>,
    #[serde(default)]
    require_model: bool,
    #[serde(default)]
    model_select: bool,
    required_account_proxy: Option<RequiredAccountProxy>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequiredAccountProxy {
    api: EndpointApi,
    default_profile: Option<compact_str::CompactString>,
    base_url_env: String,
    bearer_env: String,
}

impl RequiredAccountProxy {
    fn mapping(&self) -> EndpointEnvMapping {
        EndpointEnvMapping::Vars {
            base_url: Some(self.base_url_env.clone()),
            bearer: Some(self.bearer_env.clone()),
            api_key: None,
        }
    }
}

impl CustomAgent {
    fn validate(&self) -> anyhow::Result<()> {
        #[cfg(not(unix))]
        if self.catalog_command.is_some() {
            bail!("[[acp.custom]] catalog_command requires Unix");
        }
        if self
            .catalog_command
            .as_deref()
            .is_some_and(Path::is_relative)
        {
            bail!("[[acp.custom]] catalog_command must be an absolute path");
        }
        if self.catalog_command.is_none() && !self.catalog_args.is_empty() {
            bail!("[[acp.custom]] catalog_args requires catalog_command");
        }
        if let Some(modes) = &self.permission_modes
            && modes.as_slice() != [PermissionMode::FullAccess]
        {
            bail!(r#"[[acp.custom]] permission_modes must be ["full_access"]"#);
        }
        let Some(proxy) = &self.required_account_proxy else {
            return Ok(());
        };
        if proxy.api != EndpointApi::Anthropic {
            bail!("[[acp.custom]] required_account_proxy needs api = 'anthropic'");
        }
        if proxy
            .default_profile
            .as_ref()
            .is_none_or(|name| name.trim().is_empty())
        {
            bail!("[[acp.custom]] default_profile must name a profile");
        }
        let vars = [&proxy.base_url_env, &proxy.bearer_env];
        let home = |key: &String| key.eq_ignore_ascii_case(fleet_client::FLEET_HOME_ENV);
        let valid = |key| proxy.mapping().valid_for_required_proxy(key);
        if !valid(None) || vars.into_iter().any(home) {
            bail!("[[acp.custom]] required_account_proxy needs distinct, valid variable names");
        }
        if self.env.keys().any(|key| home(key) || !valid(Some(key))) {
            bail!("[[acp.custom]] literal env needs valid variable names");
        }
        for name in [&proxy.base_url_env, &proxy.bearer_env] {
            if self
                .env
                .keys()
                .any(|key| key == name || (cfg!(windows) && key.eq_ignore_ascii_case(name)))
            {
                bail!("[[acp.custom]] keep proxy variables out of literal env");
            }
        }
        Ok(())
    }
}

/// `[codex]`.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CodexSection {
    pub(crate) enabled: bool,
    /// Keep a configured bare name for PATH lookup at launch.
    pub(crate) binary: Option<PathBuf>,
    /// Default `[[endpoints]]` profile for Codex sessions.
    pub(crate) endpoint: Option<compact_str::CompactString>,
    /// Default `[[account_proxy]]` connection for Codex sessions.
    pub(crate) account_proxy: Option<compact_str::CompactString>,
    /// As [`ClaudeSection::quota_account_proxy`], for Codex sessions.
    pub(crate) quota_account_proxy: Option<compact_str::CompactString>,
}

impl Default for CodexSection {
    fn default() -> Self {
        Self {
            enabled: true,
            binary: None,
            endpoint: None,
            account_proxy: None,
            quota_account_proxy: None,
        }
    }
}

impl ClaudeSection {
    /// `setting_sources` as a set; `None` when the key is absent.
    pub(crate) fn setting_sources(&self) -> Option<SettingSources> {
        self.setting_sources
            .as_ref()
            .map(|names| names.iter().copied().map(SettingSource::from).collect())
    }
}

impl FileConfig {
    /// The `[daemon]` table plus what the kernel takes from other tables
    /// (`[claude] setting_sources`, the fallback for its stored choice;
    /// `[mcp_servers] agent_sign_in`).
    pub(crate) fn daemon_config(&self) -> DaemonConfig {
        DaemonConfig {
            claude_setting_sources: self.claude.setting_sources(),
            canopy_origin: self.canopy.origin.clone(),
            antigravity_delegates: self.antigravity.delegates,
            antigravity_auto_resume: self.antigravity.auto_resume,
            agent_grants: fleet_daemon::policy::AgentGrants {
                mcp_sign_in: self.mcp_servers.agent_sign_in,
                mcp_cli_read: self.mcp_servers.cli_read.clone(),
            },
            ..self.daemon.clone()
        }
    }

    /// The routing part of the file, for `Kernel::open_with`.
    pub(crate) fn routing(&self) -> RoutingConfig {
        RoutingConfig {
            endpoints: self.endpoints.clone(),
            account_proxies: self.account_proxy.clone(),
            defaults: EndpointDefaults {
                claude: self.claude.endpoint.clone(),
                codex: self.codex.endpoint.clone(),
            },
            claude_account_proxy: self.claude.account_proxy.clone(),
            codex_account_proxy: self.codex.account_proxy.clone(),
            antigravity_account_proxy: self.antigravity.account_proxy.clone(),
            antigravity_quota_proxy: self.antigravity.quota_account_proxy.clone(),
            claude_quota_proxy: self.claude.quota_account_proxy.clone(),
            codex_quota_proxy: self.codex.quota_account_proxy.clone(),
            antigravity_quota_account: self.antigravity.quota_account.clone(),
            // The kernel sizes it from the live-session cap in force
            // (`endpoints::tracked_sessions_for`): an explicit value is kept
            // when large enough, never shrunk.
            tracked_sessions: self.gateway.tracked_sessions,
            max_buffered_bytes: self
                .gateway
                .max_buffered_mib
                .map(|mib| usize::try_from(mib.saturating_mul(1024 * 1024)).unwrap_or(usize::MAX)),
            max_request_bytes: self
                .gateway
                .max_request_mib
                .map(|mib| usize::try_from(mib.saturating_mul(1024 * 1024)).unwrap_or(usize::MAX)),
            request_body_timeout: self
                .gateway
                .request_body_timeout_secs
                .map(std::time::Duration::from_secs),
            proxy_check_timeout: None,
        }
    }

    /// Client-facing server limits: the defaults plus `[mcp]`.
    pub(crate) fn server_options(&self) -> fleet_daemon::server::ServerOptions {
        let mut options = fleet_daemon::server::ServerOptions::default();
        if let Some(cap) = self.mcp.max_subscriptions {
            options.max_subscriptions_mcp = cap;
        }
        options
    }

    /// Parses `text`; `origin` names it in errors.
    pub(crate) fn parse(text: &str, origin: &Path) -> anyhow::Result<Self> {
        let config: Self =
            toml::from_str(text).with_context(|| format!("invalid config {}", origin.display()))?;
        if config.ri.binary.as_deref().is_some_and(Path::is_relative) {
            bail!("[ri] binary must be an absolute path");
        }
        for custom in &config.acp.custom {
            custom.validate()?;
        }
        Ok(config)
    }

    /// Loads `path`; a missing file is the default configuration.
    pub(crate) fn load(path: &Path) -> anyhow::Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(text) => Self::parse(&text, path),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("read {}", path.display())),
        }
    }
}

/// The registry plus a human-readable list of what was registered.
pub(crate) struct Drivers {
    pub(crate) registry: DriverRegistry,
    pub(crate) names: Vec<String>,
    pub(crate) antigravity_routing: bool,
}

/// Overrides the Codex `initialize` bound, in whole seconds. A test harness on a
/// loaded host sets it; users keep the driver's default.
const CODEX_INITIALIZE_TIMEOUT_ENV: &str = "FLEET_CODEX_INITIALIZE_TIMEOUT";

/// The largest accepted override, in seconds: a day.
const MAX_CODEX_INITIALIZE_TIMEOUT_SECS: u64 = 86_400;

/// The Codex `initialize` bound for a raw `FLEET_CODEX_INITIALIZE_TIMEOUT`
/// value: `default` unless it is a whole number of seconds from 1 to a day.
fn codex_initialize_timeout(default: Duration, raw: Option<&str>) -> Duration {
    match raw.map(|v| (v, v.parse::<u64>())) {
        None => default,
        Some((_, Ok(secs))) if (1..=MAX_CODEX_INITIALIZE_TIMEOUT_SECS).contains(&secs) => {
            Duration::from_secs(secs)
        }
        Some((value, _)) => {
            tracing::warn!(
                value,
                "ignoring FLEET_CODEX_INITIALIZE_TIMEOUT: want whole seconds from 1 to 86400"
            );
            default
        }
    }
}

/// The Codex driver's config, with what the restart sweep found of the
/// earlier run's app-servers. The sweep did not wait for them to exit: no
/// thread loads until they have. The identities are the
/// processes that run now: when a launcher exited, the app-server it started
/// still runs in its group.
fn codex_config(
    section: &CodexSection,
    home: &Path,
    swept: &fleet_proc::SweepReport,
    fallback_dirs: [&str; 2],
) -> CodexConfig {
    let mut codex = CodexConfig::default();
    if let Some(binary) = &section.binary {
        let path = std::env::var_os("PATH");
        let dirs = fallback_dirs.map(PathBuf::from);
        let fallback = cfg!(unix) && path.as_ref().is_some_and(|path| !path.is_empty());
        let dirs = if fallback { dirs.as_slice() } else { &[] };
        let candidate = locate_bare(binary.clone(), path.as_deref(), dirs);
        warn_if_unresolvable("codex", &candidate, false);
        codex.binary.clone_from(binary);
    } else {
        codex.binary = default_binary("codex");
        warn_if_unresolvable("codex", &codex.binary, true);
    }
    codex.connection.initialize_timeout = codex_initialize_timeout(
        codex.connection.initialize_timeout,
        std::env::var(CODEX_INITIALIZE_TIMEOUT_ENV).ok().as_deref(),
    );
    // Kept beside the child registry: a restart sweeps the old app-server,
    // and this keeps its unconfirmed threads refused until it is gone.
    codex.quarantine_log = Some(
        fleet_daemon::Paths::new(home)
            .run_dir
            .join("codex-quarantine.json"),
    );
    codex.swept_app_servers = swept
        .running
        .iter()
        .filter(|p| p.label == fleet_harness_codex::APP_SERVER_LABEL)
        .map(|p| fleet_harness_codex::EarlierProcess {
            pid: p.pid,
            start_time: p.start_time,
        })
        .collect();
    // A record not proven gone may be an app-server, and a damaged registry
    // may have held one: Codex loads wait for them too.
    codex.swept_unknown = swept
        .incomplete
        .iter()
        .any(|unknown| unknown.record.label == fleet_harness_codex::APP_SERVER_LABEL)
        || swept.registry_problem.is_some();
    codex
}

/// Builds the driver set from `cfg`.
///
/// `FakeDriver` is always registered (harmless; benches and smoke tests use
/// it; with the daemon's supervisor, so `fake:proc=1` sessions hold real
/// supervised children). Real drivers are registered **even when their binary is not found**:
/// the daemon is long-lived, the CLI may be installed or `PATH` fixed after
/// it started, and bare names resolve at spawn (fixed-dir paths at startup), so a missing
/// binary surfaces as a clear per-session spawn error (and a startup warning
/// here) instead of making the whole daemon refuse to start. A driver is
/// skipped only when the config disables it (or, for ACP, lists no agents).
pub(crate) fn build_drivers(
    cfg: &FileConfig,
    home: &Path,
    supervisor: &Supervisor,
    swept: &fleet_proc::SweepReport,
    daemon: &DaemonConfig,
) -> anyhow::Result<Drivers> {
    let mut registry = DriverRegistry::new().with(Arc::new(
        FakeDriver::default().with_supervisor(supervisor.clone()),
    ));
    let mut names = vec!["fake".to_owned()];

    if cfg.claude.enabled {
        let mut claude = ClaudeConfig::default();
        if let Some(binary) = &cfg.claude.binary {
            claude.binary.clone_from(binary);
        } else {
            claude.binary = default_binary("claude");
        }
        claude.extra_args = cfg.claude.extra_args.iter().map(OsString::from).collect();
        // The driver's own default; the daemon names the sources in force on
        // every launch (`SessionSpec::setting_sources`), which wins.
        claude.setting_sources = cfg.claude.setting_sources().unwrap_or_default();
        #[cfg(windows)]
        {
            claude.runtime_dir = Some(fleet_daemon::Paths::new(home).run_dir);
        }
        warn_if_unresolvable("claude", &claude.binary, cfg.claude.binary.is_none());
        registry = registry.with(Arc::new(ClaudeDriver::new(claude, supervisor.clone())));
        names.push("claude".to_owned());
    }

    if cfg.codex.enabled {
        let codex = codex_config(&cfg.codex, home, swept, HARNESS_FALLBACK_DIRS);
        #[cfg(unix)]
        let codex = CodexConfig {
            patch_bin: Some(std::path::absolute(home.join("run/codex-bin"))?),
            ..codex
        };
        let driver = CodexDriver::with_supervisor(codex, supervisor.clone()).with_discovery_env(
            &daemon.agent_env,
            &daemon.agent_build.env_inherit(),
            daemon.agent_build.open_check(),
        );
        registry = registry.with(Arc::new(driver));
        names.push("codex".to_owned());
    }

    let mut antigravity_routing = false;
    if let Some(acp) = build_acp(cfg, home, supervisor)? {
        antigravity_routing = acp.capabilities(Some(ANTIGRAVITY_ID)).endpoint_routing;
        let ids = acp
            .agents()
            .into_iter()
            .map(|agent| agent.id)
            .collect::<Vec<_>>();
        names.push(format!("acp({})", ids.join(",")));
        registry = registry.with(Arc::new(acp));
    }
    Ok(Drivers {
        registry,
        names,
        antigravity_routing,
    })
}

fn build_acp(
    cfg: &FileConfig,
    home: &Path,
    supervisor: &Supervisor,
) -> anyhow::Result<Option<AcpDriver>> {
    let (section, antigravity, ri) = (&cfg.acp, &cfg.antigravity, &cfg.ri.binary);
    let default_presets = [ANTIGRAVITY_ID.to_owned()];
    let presets = section.agents.as_deref().unwrap_or(&default_presets);
    let node = section
        .node
        .clone()
        .unwrap_or_else(|| default_binary("node"));
    let prefix = section.prefix.clone().unwrap_or_else(|| home.join("acp"));
    // A custom entry with a preset's id replaces that preset (as before), so
    // the preset is not built at all (no agy home is made for it). Two custom
    // entries with one id: the last wins (as before). Both are logged.
    let mut custom_ids = HashSet::new();
    for custom in &section.custom {
        if !custom_ids.insert(custom.id.as_str()) {
            tracing::warn!(
                agent = %custom.id,
                "[[acp.custom]] id is used more than once; the last entry wins"
            );
        }
    }
    let mut agents = Vec::new();
    let mut uses_node = false;
    for preset in presets {
        if preset == ANTIGRAVITY_ID && !antigravity.enabled {
            continue;
        }
        let known = [CLAUDE_ACP_ID, CODEX_ACP_ID, ANTIGRAVITY_ID].contains(&preset.as_str());
        if known && custom_ids.contains(preset.as_str()) {
            tracing::warn!(
                agent = %preset,
                "[[acp.custom]] replaces the preset of the same id; the preset's launch settings do not apply"
            );
            continue;
        }
        agents.push(match preset.as_str() {
            CLAUDE_ACP_ID => {
                uses_node = true;
                AcpAgentConfig::claude_acp(&node, &prefix)
            }
            CODEX_ACP_ID => {
                uses_node = true;
                AcpAgentConfig::codex_acp(&node, &prefix)
            }
            ANTIGRAVITY_ID => build_antigravity(antigravity, home).with_antigravity_registration(
                if section.agents.is_none() {
                    AntigravityPreset::AutoRegistered
                } else {
                    AntigravityPreset::Explicit
                },
            ),
            "ri" => continue,
            other => bail!(
                "unknown ACP preset `{other}` in [acp].agents (known: {CLAUDE_ACP_ID}, {CODEX_ACP_ID}, \
                 {ANTIGRAVITY_ID}; use [[acp.custom]] for others)"
            ),
        });
    }
    if let Some(binary) = ri.as_ref().filter(|_| !custom_ids.contains("ri")) {
        let mut agent = AcpAgentConfig::ri(binary, home);
        if agent.unavailable_reason.is_none() && binary.is_absolute() && !is_executable(binary) {
            agent.unavailable_reason = Some("Set [ri].binary to an executable file".into());
        }
        agents.push(agent);
    }
    for custom in &section.custom {
        let mut agent = AcpAgentConfig::new(custom.id.as_str(), &custom.command)
            .args(custom.args.iter().map(String::as_str));
        if let Some(command) = &custom.catalog_command {
            agent.catalog_command = Some(command.clone());
            agent.catalog_args.clone_from(&custom.catalog_args);
            agent.catalog_home = Some(home.to_owned());
        }
        if let Some(name) = &custom.display_name {
            agent = agent.display_name(name);
        }
        for (key, value) in &custom.env {
            agent = agent.env(key, value);
        }
        if let Some(modes) = &custom.permission_modes {
            agent.permission_modes.clone_from(modes);
        }
        agent.require_model = custom.require_model;
        agent.known.model_select = custom.model_select;
        if let Some(proxy) = &custom.required_account_proxy {
            agent.required_account_proxy = Some((proxy.api, proxy.default_profile.clone()));
            agent = agent.endpoint_mapping(proxy.mapping());
        }
        agents.push(agent);
    }
    let mut default_agent = section
        .default_agent
        .as_deref()
        .filter(|&id| id != ANTIGRAVITY_ID || antigravity.enabled || custom_ids.contains(id));
    if let Some(default) = default_agent {
        let configured = agents.iter().find(|agent| agent.id == default);
        if configured.is_some_and(|agent| {
            agent.antigravity_preset == Some(AntigravityPreset::AutoRegistered)
        }) {
            tracing::warn!(
                agent = default,
                "Ignoring [acp].default_agent: list Antigravity in [acp].agents to make it the default"
            );
            default_agent = None;
        } else if configured.is_none() {
            if (agents.is_empty() && ri.is_none())
                || (section.agents.is_none() && section.custom.is_empty())
            {
                tracing::warn!(
                    agent = default,
                    "Ignoring [acp].default_agent: the ACP agent is not configured"
                );
                default_agent = None;
            } else {
                bail!("[acp].default_agent `{default}` is not among the configured ACP agents");
            }
        }
    }
    if agents.is_empty() {
        return Ok(None);
    }
    if uses_node {
        warn_if_unresolvable("acp node", &node, section.node.is_none());
    }

    let mut config = AcpDriverConfig::default();
    config.agents = agents;
    config.default_agent = default_agent.map(Into::into);
    config.supervisor = Some(supervisor.clone());
    Ok(Some(AcpDriver::new(config)))
}

fn build_antigravity(section: &AntigravitySection, home: &Path) -> AcpAgentConfig {
    let agy = section
        .binary
        .clone()
        .unwrap_or_else(|| default_binary("agy"));
    let gemini_dir = match agy_home(home, false) {
        Ok(dir) => dir,
        Err(error) => {
            tracing::warn!(driver = ANTIGRAVITY_ID, error = %format!("{error:#}"), "Antigravity is unavailable: unsafe home");
            let mut agent = AcpAgentConfig::antigravity(agy, home, "", None, section.telemetry);
            agent.unavailable_reason = Some(
                "Antigravity needs a real UTF-8 directory at $FLEET_HOME/acp/antigravity"
                    .to_owned(),
            );
            return agent;
        }
    };
    let available = resolves(&agy);
    let routed = agy_home(home, true)
        .inspect_err(|error| {
            tracing::warn!(error = %format!("{error:#}"), "Antigravity endpoint routing is off");
        })
        .ok();
    let mut agent =
        AcpAgentConfig::antigravity(agy, home, &gemini_dir, routed.as_deref(), section.telemetry);
    if !available {
        tracing::warn!(
            driver = ANTIGRAVITY_ID,
            binary = %agent.command.display(),
            "Antigravity is unavailable: agy was not found or is not executable"
        );
        agent.unavailable_reason =
            Some("agy executable not found; install agy and restart fleetd".to_owned());
    }
    agent
}

/// Fleet's own agy home, `$FLEET_HOME/acp/antigravity[-routed]`: conversations and
/// settings stay out of the person's `~/.gemini` (the sign-in is shared).
/// Each level, `agy`'s app-data subfolder included, is created without
/// following a symlink, so nothing is made outside `$FLEET_HOME`; a symlink,
/// a file, or a path that is not UTF-8 (it is passed as an argument string)
/// is refused. Returns the `--gemini-dir` folder.
#[cfg(unix)]
fn agy_home(home: &Path, routed: bool) -> anyhow::Result<String> {
    if home.to_str().is_none() {
        bail!("the agy home is not UTF-8");
    }
    let profile = if routed {
        "antigravity-routed"
    } else {
        ANTIGRAVITY_ID
    };
    let mut dir = fleet_harness_acp::checked_fleet_home(home).map_err(anyhow::Error::msg)?;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    let mut parent =
        fs::open(&dir, flags | OFlags::NOFOLLOW, Mode::empty()).context("opening FLEET_HOME")?;
    for part in ["acp", profile, ANTIGRAVITY_APP_DATA_DIR] {
        dir.push(part);
        fleet_harness_acp::private_level(&dir).map_err(|e| anyhow::anyhow!("the agy home: {e}"))?;
        parent = fs::openat(&parent, part, flags | OFlags::NOFOLLOW, Mode::empty()).with_context(
            || format!("opening the agy home {} as a real directory", dir.display()),
        )?;
    }
    dir.pop();
    let path = dir
        .into_os_string()
        .into_string()
        .map_err(|path| anyhow::anyhow!("the agy home {} is not UTF-8", path.to_string_lossy()))?;
    if routed {
        gemini_settings(&parent).context("preparing the routed Antigravity settings")?;
    }
    Ok(path)
}

#[cfg(not(unix))]
fn agy_home(_home: &Path, _routed: bool) -> anyhow::Result<String> {
    bail!("preparing the Antigravity home is not implemented on this platform")
}

#[cfg(unix)]
fn gemini_settings(dir: &rustix::fd::OwnedFd) -> anyhow::Result<()> {
    const MAX_SETTINGS_BYTES: usize = 64 * 1024;
    let name = "settings.json";
    let flags = OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    match fs::openat(
        dir,
        name,
        flags | OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
        Mode::RUSR | Mode::WUSR,
    ) {
        Ok(file) => std::fs::File::from(file).write_all(br#"{"modelProvider":"gemini"}"#)?,
        Err(rustix::io::Errno::EXIST) => {
            let file = std::fs::File::from(fs::openat(
                dir,
                name,
                flags | OFlags::RDONLY,
                Mode::empty(),
            )?);
            if !file.metadata()?.is_file() {
                bail!("the routed Antigravity settings must be a regular file");
            }
            let mut bytes = Vec::new();
            file.take(MAX_SETTINGS_BYTES as u64 + 1)
                .read_to_end(&mut bytes)?;
            if bytes.len() > MAX_SETTINGS_BYTES {
                bail!("the routed Antigravity settings exceed 64 KiB");
            }
            let existing: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| {
                anyhow::anyhow!("the routed Antigravity settings are not valid JSON")
            })?;
            if existing["modelProvider"].as_str() != Some("gemini") {
                bail!("the routed Antigravity settings must set modelProvider to gemini");
            }
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

/// Whether `binary` names an executable file (paths) or is found on `PATH`
/// (bare names).
pub(crate) fn resolves(binary: &Path) -> bool {
    resolves_with(binary, is_executable)
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    path.is_file() && fs::access(path, Access::EXEC_OK).is_ok()
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.is_file()
}

fn resolves_with(binary: &Path, accepts: impl Fn(&Path) -> bool) -> bool {
    if binary.components().count() > 1 || binary.is_absolute() {
        return accepts(binary);
    }
    std::env::var_os("PATH")
        .is_some_and(|path| std::env::split_paths(&path).any(|dir| accepts(&dir.join(binary))))
}

/// Fallback directories for bare names, as written and as absolute paths.
fn bin_dirs() -> Vec<(&'static str, PathBuf)> {
    let home = PathBuf::from(std::env::var_os("HOME").unwrap_or_default());
    let dirs = HARNESS_FALLBACK_DIRS
        .into_iter()
        .chain(["~/.local/bin", "~/.cargo/bin"])
        .map(|dir| (dir, home.join(dir.trim_start_matches("~/"))));
    dirs.filter(|(_, dir)| dir.is_absolute()).collect()
}

fn default_binary(name: &str) -> PathBuf {
    let dirs: Vec<PathBuf> = bin_dirs().into_iter().map(|(_, dir)| dir).collect();
    locate_bare(name.into(), std::env::var_os("PATH").as_deref(), &dirs)
}

/// A bare `binary` not on `path` becomes the first executable of that name in `dirs`, else is kept.
fn locate_bare(binary: PathBuf, path: Option<&std::ffi::OsStr>, dirs: &[PathBuf]) -> PathBuf {
    let on_path =
        |p: &std::ffi::OsStr| std::env::split_paths(p).any(|d| is_executable(&d.join(&binary)));
    if binary.components().count() > 1 || binary.is_absolute() || path.is_some_and(on_path) {
        return binary;
    }
    dirs.iter()
        .map(|dir| dir.join(&binary))
        .find(|p| is_executable(p))
        .unwrap_or(binary)
}

fn warn_if_unresolvable(what: &str, binary: &Path, searched: bool) {
    if !resolves(binary) {
        warn_missing_binary(what, binary, searched);
    }
}

fn warn_missing_binary(what: &str, binary: &Path, searched: bool) {
    let dirs: Vec<_> = bin_dirs().into_iter().map(|(dir, _)| dir).collect();
    tracing::warn!(
        driver = what,
        binary = %binary.display(),
        fallback_dirs = searched.then(|| dirs.join(", ")),
        "binary not found; sessions for this harness will fail to start until it is installed"
    );
}

#[cfg(test)]
mod tests {
    use crate::test_tempdir as tempfile;
    use fleet_harness::HarnessDriver;

    use super::*;

    fn parse(text: &str) -> anyhow::Result<FileConfig> {
        FileConfig::parse(text, Path::new("test.toml"))
    }

    #[tokio::test]
    async fn account_proxy_url_reference() -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

        const NAME: &str = "FLEET_TEST_PROXY_ADDRESS";
        const MARKER: &str = "fixture-private-route";
        if let Ok(mode) = std::env::var("FLEET_TEST_PROXY_MODE") {
            let logs = tempfile::tempdir()?;
            let file =
                crate::logging::init(Some("debug,hyper_util=trace"), false, logs.path())?.unwrap();
            tracing::debug!(target: "hyper_util::client::legacy::pool", "{MARKER}");
            tracing::debug!("proxy fixture started");
            check_proxy_address(mode == "present", MARKER).await?;
            let log = std::fs::read_to_string(file)?;
            assert!(log.contains("proxy fixture started"));
            assert!(!log.contains(MARKER));
            return Ok(());
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let url = format!("http://{address}/r/{MARKER}");
            for echo in [
                url.clone(),
                address.to_string(),
                address.ip().to_string(),
                url.clone(),
            ] {
                for probe in 0..3 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut lines = BufReader::new(&mut stream).lines();
                    let request = lines.next_line().await.unwrap().unwrap();
                    assert!(request.starts_with(&format!("GET /r/{MARKER}/v1/models ")));
                    while lines
                        .next_line()
                        .await
                        .unwrap()
                        .is_some_and(|line| !line.is_empty())
                    {}
                    let (status, body) = if probe == 2 {
                        ("302 Found", serde_json::json!({"error":echo}))
                    } else {
                        (
                            "200 OK",
                            serde_json::json!({"data":[{"id":echo},{"id":"safe"},{"id":"owner","owned_by":echo}]}),
                        )
                    };
                    let body = body.to_string();
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nX-CPA-Version: {echo}\r\nX-CPA-Trace-ID: {echo}\r\nLocation: {url}\r\n\r\n{body}",
                        body.len()
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
            }
        });
        for mode in ["present", "missing", "empty"] {
            let mut child = tokio::process::Command::new(std::env::current_exe()?);
            child
                .args([
                    "--exact",
                    "config::tests::account_proxy_url_reference",
                    "--nocapture",
                ])
                .env("FLEET_TEST_PROXY_MODE", mode)
                .env_remove(NAME);
            if mode == "present" {
                child.env(NAME, format!("http://{address}/r/{MARKER}"));
            } else if mode == "empty" {
                child.env(NAME, "");
            }
            let output = child.output().await?;
            let text = String::from_utf8_lossy(&output.stdout).to_string()
                + &String::from_utf8_lossy(&output.stderr);
            assert!(!text.contains(MARKER) && !text.contains(&address.to_string()));
            assert!(output.status.success(), "{mode}: {text}");
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), server).await??;
        Ok(())
    }

    async fn check_proxy_address(present: bool, marker: &str) -> anyhow::Result<()> {
        use fleet_daemon::{Kernel, Paths, bus::Delivery, ctx::RequestCtx};
        use fleet_protocol::{request::RequestBody, response::ResponseBody};

        const REFERENCE: &str = "env:FLEET_TEST_PROXY_ADDRESS";
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("config.toml");
        for step in ["config", "config-restart", "set", "restart"] {
            let text = if step.starts_with("config") {
                format!("[[account_proxy]]\nname='cpa'\nurl='{REFERENCE}'\n")
            } else {
                String::new()
            };
            std::fs::write(&path, &text)?;
            let cfg = FileConfig::load(&path)?;
            let opened = Kernel::open_with(
                Paths::new(dir.path()),
                cfg.daemon_config(),
                DriverRegistry::new(),
                Supervisor::new(),
                cfg.routing(),
            )
            .await;
            if !present {
                let Err(error) = opened else {
                    panic!("accepted missing proxy address")
                };
                assert_eq!(
                    error.message,
                    "account proxy URL variable FLEET_TEST_PROXY_ADDRESS is missing or empty"
                );
                return Ok(());
            }
            let app = opened?;
            if step.ends_with("restart") {
                assert!(app.deps.endpoints.account_proxy().unwrap().check.is_none());
            }
            let mut sub = app
                .deps
                .bus
                .subscribe(fleet_protocol::SubscriptionFilter::default(), None)?;
            let request = if step == "set" {
                RequestBody::SetAccountProxy {
                    url: REFERENCE.into(),
                    key: None,
                }
            } else {
                RequestBody::TestAccountProxy
            };
            let call = async |body| app.handle(&RequestCtx::internal(), body).await;
            let Ok(ResponseBody::AccountProxyResult(result)) = call(request).await else {
                panic!("proxy probe")
            };
            assert!(result.check.ok);
            assert!(result.check.models.iter().any(|model| model.id == "safe"));
            assert!(!serde_json::to_string(&result)?.contains("127.0.0.1"));
            assert_eq!(result.proxy.unwrap().url, REFERENCE);
            let Ok(ResponseBody::Endpoints(list)) = call(RequestBody::ListEndpoints).await else {
                panic!("endpoint list")
            };
            assert!(
                list.len() == 3
                    && list
                        .iter()
                        .all(|entry| entry.profile.base_url.starts_with(REFERENCE))
            );
            let id = fleet_daemon::endpoints::config_profile_id("cpa-codex");
            let Ok(ResponseBody::EndpointTest(probe)) =
                call(RequestBody::TestEndpoint { id }).await
            else {
                panic!("gateway probe")
            };
            assert!(probe.ok);
            assert!(probe.models.iter().any(|model| model == "safe"));
            assert!(!serde_json::to_string(&probe)?.contains("127.0.0.1"));
            check_proxy_redirect(&app).await?;
            while let Some(Some(Delivery::Event(event))) =
                futures::FutureExt::now_or_never(sub.next())
            {
                assert!(!serde_json::to_string(event.body.as_ref())?.contains(marker));
            }
            app.shutdown().await;
            assert_eq!(std::fs::read_to_string(&path)?, text);
            for file in std::fs::read_dir(dir.path())? {
                let file = file?;
                if file.file_type()?.is_file() {
                    assert!(
                        !std::fs::read(file.path())?
                            .windows(marker.len())
                            .any(|part| part == marker.as_bytes())
                    );
                }
            }
        }
        Ok(())
    }

    async fn check_proxy_redirect(app: &fleet_daemon::Kernel) -> anyhow::Result<()> {
        use fleet_core::model::{HarnessKind, HarnessRef};
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let endpoints = &app.deps.endpoints;
        let id = fleet_daemon::endpoints::config_profile_id("cpa-claude");
        let harness = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("custom".into()),
        };
        let prepared = endpoints
            .prepare(
                id,
                &harness,
                None,
                Some(fleet_core::endpoint::EndpointApi::Anthropic),
            )
            .await?;
        let session = fleet_core::SessionId::new();
        let active = endpoints.activate(prepared, session, None).await?;
        let (host, path) = active
            .endpoint
            .base_url
            .trim_start_matches("http://")
            .split_once('/')
            .unwrap();
        let fleet_harness::endpoint::ResolvedAuth::Bearer(token) = &active.endpoint.auth else {
            panic!("expected gateway bearer")
        };
        let mut stream = tokio::net::TcpStream::connect(host).await?;
        let request = format!(
            "GET /{path}/v1/models HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
            token.expose()
        );
        stream.write_all(request.as_bytes()).await?;
        let mut response = String::new();
        stream.read_to_string(&mut response).await?;
        assert!(response.starts_with("HTTP/1.1 302"));
        assert!(!response.to_ascii_lowercase().contains("location:"));
        assert!(!response.contains("127.0.0.1"));
        assert!(!serde_json::to_string(&endpoints.route_stats(session))?.contains("127.0.0.1"));
        Ok(())
    }

    #[test]
    fn custom_agent_uses_configured_model_guard() {
        let home = tempfile::tempdir().unwrap();
        let custom = "[acp]\nagents = []\n[[acp.custom]]\nid = 'custom'\ncommand = 'bridge'\n";
        for (setting, required) in [
            ("require_model = true", true),
            ("require_model = false", false),
            ("", false),
        ] {
            let cfg = parse(&format!("{custom}{setting}")).expect("custom model guard parses");
            let driver = build_acp(&cfg, home.path(), &Supervisor::new())
                .unwrap()
                .unwrap();
            assert_eq!(
                driver.confirms_settings(Some("custom")),
                required,
                "{setting}"
            );
        }
    }

    #[test]
    fn custom_agent_advertises_model_selection_only_when_enabled() {
        let home = tempfile::tempdir().unwrap();
        let custom = "[acp]\nagents = []\n[[acp.custom]]\nid = 'custom'\ncommand = 'bridge'\n";
        for (setting, can_select) in [
            ("model_select = true", true),
            ("model_select = false", false),
            ("", false),
        ] {
            let cfg = parse(&format!("{custom}{setting}")).expect("custom model selection parses");
            let driver = build_acp(&cfg, home.path(), &Supervisor::new())
                .unwrap()
                .unwrap();
            assert_eq!(driver.capabilities(Some("custom")).model_select, can_select);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn custom_guarded_agent_model_update_requires_model_selection() -> anyhow::Result<()> {
        use fleet_core::{Change, event::TurnInput};
        use fleet_daemon::{Kernel, Paths, ctx::RequestCtx};
        use fleet_protocol::{error::ErrorCode, request::RequestBody, response::ResponseBody};

        let probe = r"import json, pathlib, sys
model = {'id': 'model', 'name': 'Model', 'category': 'model', 'type': 'select',
         'currentValue': 'initial',
         'options': [{'value': m, 'name': m} for m in ('initial', 'next')]}
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method = request['method']
    if method == 'initialize':
        result = {'protocolVersion': 1}
    elif method == 'session/new':
        result = {'sessionId': 'probe', 'configOptions': [model]}
    elif method == 'session/set_config_option':
        assert request['params']['configId'] == 'model'
        model['currentValue'] = request['params']['value']
        pathlib.Path(__file__).with_name('confirmed-model').write_text(model['currentValue'])
        result = {'configOptions': [model]}
    elif method == 'session/prompt':
        result = {'stopReason': 'end_turn'}
    else:
        raise AssertionError(method)
    print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)
";
        for model_select in [true, false] {
            let dir = tempfile::tempdir()?;
            let home = dir.path();
            let script = home.join("probe.py");
            std::fs::write(&script, probe)?;
            let cfg = parse(&format!(
                "[acp]\nagents = []\n[[acp.custom]]\nid = 'custom'\ncommand = 'python3'\n\
                 args = [{script:?}]\nrequire_model = true\nmodel_select = {model_select}"
            ))?;
            let sup = Supervisor::new();
            let driver = build_acp(&cfg, home, &sup)?.unwrap();
            let drivers = DriverRegistry::new().with(Arc::new(driver));
            let app = Kernel::open_with(
                Paths::new(home),
                cfg.daemon_config(),
                drivers,
                sup,
                cfg.routing(),
            )
            .await?;
            let ctx = RequestCtx::internal();
            let req = serde_json::from_value(serde_json::json!({
                "harness": {"kind": "acp", "agent": "custom"}, "cwd": home, "model": "initial"
            }))?;
            let session = app.sessions.create(&ctx, req).await?;
            let update = app
                .handle(
                    &ctx,
                    RequestBody::UpdateSessionSettings {
                        id: session.id,
                        model: Change::Set("next".into()),
                        reasoning_effort: Change::Keep,
                        permission_mode: None,
                        speed: None,
                        handoff: None,
                    },
                )
                .await;
            let row = app.sessions.get(session.id).await;
            let turn = app
                .sessions
                .send_turn(&ctx, session.id, TurnInput::text("hello"))
                .await;
            let confirmed = std::fs::read_to_string(home.join("confirmed-model"));
            app.shutdown().await;
            let expected = if model_select {
                let ResponseBody::Session(updated) = update? else {
                    panic!("expected the updated session")
                };
                assert_eq!(updated.model.as_deref(), Some("next"));
                "next"
            } else {
                assert_eq!(update.unwrap_err().code, ErrorCode::Unsupported);
                "initial"
            };
            assert_eq!(row?.model.as_deref(), Some(expected));
            turn?;
            assert_eq!(confirmed?, expected);
        }
        Ok(())
    }

    const CUSTOM: &str = "[[account_proxy]]\nname='cpa'\nurl='http://127.0.0.1:1'\n\
        [[acp.custom]]\nid='custom'\ncommand='python3'\npermission_modes=['full_access']\n\
        required_account_proxy={api='anthropic',default_profile='cpa-claude',base_url_env='ROUTE_URL',bearer_env='ROUTE_TOKEN'}\n";
    #[test]
    fn custom_agent_registers_with_a_required_proxy() -> anyhow::Result<()> {
        let home = tempfile::tempdir()?;
        let cfg = parse(CUSTOM);
        assert!(cfg.is_ok(), "custom proxy parses");
        let driver = build_acp(&cfg?, home.path(), &Supervisor::new())?.unwrap();
        let api = fleet_core::endpoint::EndpointApi::Anthropic;
        let proxy = driver.required_account_proxy(None);
        assert_eq!(proxy, Some((api, Some("cpa-claude"))));
        let full = fleet_core::model::PermissionMode::FullAccess;
        assert_eq!(driver.capabilities(None).permission_modes, [full]);
        Ok(())
    }
    #[test]
    fn custom_agent_rejects_invalid_launch_settings() {
        assert!(parse(CUSTOM).is_ok(), "valid launch settings parse");
        #[cfg(not(unix))]
        assert!(
            parse(&format!(r"{CUSTOM}catalog_command='C:\probe.exe'"))
                .is_err_and(|err| err.to_string().contains("catalog_command requires Unix"))
        );
        let path = parse(&format!("{CUSTOM}env={{PATH='sample'}}"));
        let keeps_path = path.is_ok_and(|cfg| cfg.acp.custom[0].env["PATH"] == "sample");
        assert!(keeps_path, "literal PATH");
        let mut mismatches = Vec::new();
        for (field, value, reason) in [
            ("'full_access'", "", "permission_modes"),
            ("full_access", "ask", "permission_modes"),
            ("anthropic", "gemini", "anthropic"),
            ("cpa-claude", " ", "default_profile"),
            (",default_profile='cpa-claude'", "", "default_profile"),
            (",bearer_env='ROUTE_TOKEN'", "", "missing field"),
            ("ROUTE_URL", "PATH", "variable names"),
            ("ROUTE_TOKEN", "FLEET_HOME", "variable names"),
            ("ROUTE_URL", "ROUTE_TOKEN", "required_account_proxy"),
            ("ROUTE_URL", "FlEeT_HoMe", "required_account_proxy"),
            ("}\n", "}\nenv={FLEET_HOME='sample'}", "literal env"),
            ("}\n", "}\nenv={FlEeT_HoMe='sample'}", "literal env"),
            ("}\n", "}\nenv={' FLEET_HOME '='sample'}", "literal env"),
            ("}\n", "}\nenv={ROUTE_TOKEN='sample'}", "literal env"),
        ] {
            let result = parse(&CUSTOM.replace(field, value));
            let matches = result.is_err_and(|err| format!("{err:#}").contains(reason));
            if !matches {
                mismatches.push(reason);
            }
        }
        assert!(mismatches.is_empty(), "{mismatches:?}");
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn proxy_url_and_bearer_are_absent_from_args_config_session_row_and_ready_events()
    -> anyhow::Result<()> {
        use fleet_daemon::{Kernel, Paths, bus::Delivery, ctx::RequestCtx};
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let dir = tempfile::tempdir()?;
        let home = dir.path();
        let script = home.join("probe.py");
        let probe = r"import json, os, pathlib, socket, sqlite3, sys
home = pathlib.Path(__file__).parent
peer = socket.socket(socket.AF_UNIX)
peer.connect(str(home/'check'))
for line in sys.stdin:
    request = json.loads(line)
    result = {'protocolVersion':1} if request['method']=='initialize' else {'sessionId':'probe'}
    print(json.dumps({'jsonrpc':'2.0','id':request['id'],'result':result}), flush=True)
    if request['method']=='session/new':
        events = peer.makefile().read()
        row, = sqlite3.connect(home/'fleet.db').execute('SELECT data FROM sessions').fetchone()
        url, token = os.getenv('ROUTE_URL',''), os.getenv('ROUTE_TOKEN','')
        data = events + row + (home/'config.toml').read_text()
        valid = sys.argv[1:]==['acp'] and url.startswith('http://127.0.0.1:') and url.endswith('/r/'+token)
        peer.sendall(bytes([valid and 'session_upserted' in events and url not in data and token not in data]))
";
        std::fs::write(&script, probe)?;
        let path = home.join("config.toml");
        std::fs::write(&path, format!("{CUSTOM}args=[{script:?},'acp']"))?;
        let cfg = FileConfig::load(&path);
        assert!(cfg.is_ok(), "route settings parse");
        let cfg = cfg?;
        let sup = Supervisor::new();
        let driver = build_acp(&cfg, home, &sup)?.unwrap();
        let drivers = DriverRegistry::new().with(Arc::new(driver));
        let paths = Paths::new(home);
        let app = Kernel::open_with(paths, cfg.daemon.clone(), drivers, sup, cfg.routing()).await?;
        let filter = fleet_protocol::SubscriptionFilter::default();
        let mut sub = app.deps.bus.subscribe(filter, None)?;
        let req = serde_json::from_value(serde_json::json!({"harness":{"kind":"acp"},"cwd":home}))?;
        let socket = tokio::net::UnixListener::bind(home.join("check"))?;
        app.sessions.create(&RequestCtx::internal(), req).await?;
        let (mut peer, _) = socket.accept().await?;
        while let Some(Some(Delivery::Event(ev))) = futures::FutureExt::now_or_never(sub.next()) {
            peer.write_all(&serde_json::to_vec(ev.body.as_ref())?)
                .await?;
        }
        peer.shutdown().await?;
        assert_eq!(peer.read_u8().await?, 1, "route variables");
        app.shutdown().await;
        Ok(())
    }

    #[test]
    fn ri_preset_requires_an_explicit_absolute_binary() {
        let home = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new();
        let names = |text| {
            build_drivers(
                &parse(text).unwrap(),
                home.path(),
                &supervisor,
                &fleet_proc::SweepReport::default(),
                &DaemonConfig::default(),
            )
            .unwrap()
            .names
        };
        assert!(
            !names("[acp]\nagents = ['ri']")
                .iter()
                .any(|name| name.starts_with("acp("))
        );
        let error = parse("[ri]\nbinary = 'ri'").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("[ri] binary must be an absolute path")
        );
        let binary = home.path().join("ri");
        let text = format!("[antigravity]\nenabled = false\n[ri]\nbinary = {binary:?}");
        assert!(names(&text).iter().any(|name| name == "acp(ri)"));
    }

    #[test]
    fn the_codex_initialize_bound_is_the_default_unless_overridden_with_whole_seconds() {
        let default = Duration::from_secs(30);
        assert_eq!(codex_initialize_timeout(default, None), default);
        assert_eq!(
            codex_initialize_timeout(default, Some("120")),
            Duration::from_secs(120)
        );
        assert_eq!(codex_initialize_timeout(default, Some("0")), default);
        assert_eq!(codex_initialize_timeout(default, Some("soon")), default);
        assert_eq!(
            codex_initialize_timeout(default, Some("18446744073709551615")),
            default
        );
    }

    #[test]
    fn run_mcp_rules_are_exact_and_opt_in() {
        assert_eq!(
            parse("").unwrap().daemon_config().agent_grants.mcp_cli_read,
            []
        );
        let rule = "[[mcp_servers.cli_read]]\nserver = 'docs'\nrevision = 3\ntool = 'search.v2'";
        let cfg = parse(rule).unwrap().daemon_config().agent_grants;
        assert_eq!(cfg.mcp_cli_read.len(), 1);
        let grant = &cfg.mcp_cli_read[0];
        assert_eq!(grant.server.as_str(), "docs");
        assert_eq!(grant.revision.get(), 3);
        assert_eq!(grant.tool, "search.v2");
        for invalid in [
            rule.replace("docs", "*"),
            rule.replace("docs", "plugin-one"),
            rule.replace('3', "0"),
            rule.replace('3', "-1"),
            rule.replace("search.v2", ""),
            rule.replace("search.v2", "search*"),
            rule.replace("search.v2", &"a".repeat(129)),
            rule.replace("tool", "hint"),
            format!("{rule}\nextra = true"),
            rule.replace("mcp_servers.cli_read", "daemon.mcp_cli_read"),
        ] {
            assert!(parse(&invalid).is_err());
        }
    }

    #[test]
    fn empty_file_is_the_default_configuration() {
        let cfg = parse("").unwrap();
        assert!(cfg.claude.enabled && cfg.codex.enabled);
        assert!(cfg.acp.agents.is_none());
        assert!(cfg.antigravity.enabled);
        assert!(cfg.routing().antigravity_account_proxy.is_none());
        assert!(cfg.routing().antigravity_quota_proxy.is_none());
        assert!(!cfg.antigravity.telemetry);
        assert_eq!(cfg.daemon, DaemonConfig::default());
    }

    #[test]
    fn antigravity_launch_policies_are_independent_of_registration() {
        let default = parse("").unwrap().daemon_config();
        assert!(default.antigravity_delegates);
        assert!(default.antigravity_auto_resume);

        let configured = parse("[antigravity]\ndelegates = false\nauto_resume = false")
            .unwrap()
            .daemon_config();
        assert!(!configured.antigravity_delegates);
        assert!(!configured.antigravity_auto_resume);
    }

    #[test]
    fn antigravity_agent_list_and_switch() {
        let home = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new();
        for (text, expected, default) in [
            ("[acp]", &[ANTIGRAVITY_ID][..], None),
            ("[acp]\nagents = []", &[][..], None),
            (
                "[acp]\nagents = []\ndefault_agent = 'unknown'",
                &[][..],
                None,
            ),
            (
                "[acp]\nagents = ['claude-acp']",
                &[CLAUDE_ACP_ID][..],
                Some(CLAUDE_ACP_ID),
            ),
            ("[antigravity]\nenabled = false", &[][..], None),
            (
                "[acp]\nagents = ['claude-acp', 'antigravity']\ndefault_agent = 'antigravity'\n\
                 [antigravity]\nenabled = false",
                &[CLAUDE_ACP_ID][..],
                Some(CLAUDE_ACP_ID),
            ),
            (
                "[acp]\nagents = ['antigravity']",
                &[ANTIGRAVITY_ID][..],
                Some(ANTIGRAVITY_ID),
            ),
            (
                "[acp]\nagents = ['antigravity']\ndefault_agent = 'antigravity'",
                &[ANTIGRAVITY_ID][..],
                Some(ANTIGRAVITY_ID),
            ),
        ] {
            let cfg = parse(text).unwrap();
            let driver = build_acp(&cfg, home.path(), &supervisor).unwrap();
            assert_eq!(driver.is_some(), !expected.is_empty(), "{text}");
            let agents = driver.as_ref().map_or_else(Vec::new, HarnessDriver::agents);
            assert_eq!(
                agents
                    .iter()
                    .map(|agent| agent.id.as_str())
                    .collect::<Vec<_>>(),
                expected,
                "{text}"
            );
            assert_eq!(
                driver
                    .as_ref()
                    .and_then(HarnessDriver::default_agent)
                    .as_deref(),
                default,
                "{text}"
            );
        }
    }

    #[test]
    fn explicit_custom_antigravity_replaces_the_default_preset() {
        let home = tempfile::tempdir().unwrap();
        for switch in ["", "[antigravity]\nenabled = false"] {
            let cfg = parse(&format!(
                "[[acp.custom]]\nid = 'antigravity'\ncommand = 'custom-bridge'\n\
                 display_name = 'Custom bridge'\n{switch}"
            ))
            .unwrap();
            let driver = build_acp(&cfg, home.path(), &Supervisor::new())
                .unwrap()
                .unwrap();
            assert_eq!(driver.agents()[0].display_name, "Custom bridge");
            assert_eq!(driver.default_agent().as_deref(), Some(ANTIGRAVITY_ID));
            assert!(!home.path().join("acp/antigravity").exists());
        }
    }

    #[test]
    fn a_custom_only_configuration_keeps_its_implicit_acp_default() {
        let home = tempfile::tempdir().unwrap();
        let cfg = parse("[[acp.custom]]\nid = 'custom'\ncommand = 'custom-bridge'").unwrap();
        let driver = build_acp(&cfg, home.path(), &Supervisor::new())
            .unwrap()
            .unwrap();
        assert!(
            driver
                .agents()
                .iter()
                .any(|agent| agent.id == ANTIGRAVITY_ID)
        );
        assert_eq!(driver.default_agent().as_deref(), Some("custom"));
    }

    #[test]
    fn a_non_executable_antigravity_program_is_unavailable() {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("agy");
        std::fs::write(&binary, "not executable").unwrap();
        let mut cfg = parse("").unwrap();
        cfg.antigravity.binary = Some(binary);
        let driver = build_acp(&cfg, home.path(), &Supervisor::new())
            .unwrap()
            .unwrap();
        assert!(driver.agents()[0].unavailable_reason.is_some());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn default_antigravity_home_must_be_a_real_utf8_directory() {
        use fleet_core::model::HarnessKind;
        use fleet_harness::{HarnessError, SessionSpec, sink::channel};
        use std::os::unix::ffi::OsStringExt as _;

        let cfg = parse("[antigravity]\nbinary = '/bin/false'").unwrap();
        let supervisor = Supervisor::new();
        let open = |home: &Path| build_acp(&cfg, home, &supervisor);
        let fresh = tempfile::tempdir().unwrap();
        assert!(open(fresh.path()).unwrap().is_some());
        assert!(
            fresh
                .path()
                .join("acp/antigravity/antigravity-cli")
                .is_dir()
        );

        let outside = tempfile::tempdir().unwrap();
        for symlink in [false, true] {
            let home = tempfile::tempdir().unwrap();
            std::fs::create_dir(home.path().join("acp")).unwrap();
            let invalid = home.path().join("acp/antigravity");
            if symlink {
                std::os::unix::fs::symlink(outside.path(), &invalid).unwrap();
            } else {
                std::fs::write(&invalid, "not a directory").unwrap();
            }
            let driver = open(home.path()).unwrap().unwrap();
            assert!(driver.capabilities(Some(ANTIGRAVITY_ID)).resume);
            assert!(
                driver.agents()[0]
                    .unavailable_reason
                    .as_deref()
                    .is_some_and(|reason| reason.contains("real UTF-8 directory"))
            );
            let mut spec = SessionSpec::new(
                fleet_core::SessionId::new(),
                HarnessKind::Acp,
                home.path().into(),
            );
            spec.harness.agent = Some(ANTIGRAVITY_ID.into());
            let (sink, _stream) = channel(1);
            let result = driver.open(spec, sink).await;
            assert!(
                matches!(result, Err(HarnessError::Unavailable(reason)) if reason.contains("real UTF-8 directory"))
            );
            assert_eq!(supervisor.live_count(), 0);
            assert!(!outside.path().join("antigravity-cli").exists());
        }

        let invalid = fresh.path().join(std::ffi::OsString::from_vec(vec![0xff]));
        assert_eq!(
            agy_home(&invalid, false).unwrap_err().to_string(),
            "the agy home is not UTF-8"
        );
        let driver = open(&invalid).unwrap().unwrap();
        assert!(
            driver.agents()[0]
                .unavailable_reason
                .as_deref()
                .is_some_and(|reason| reason.contains("real UTF-8 directory"))
        );
    }

    #[test]
    fn antigravity_launch_disables_telemetry_when_the_setting_is_omitted() {
        let home = tempfile::tempdir().unwrap();
        for config in [
            "[acp]\nagents = [\"antigravity\"]",
            "[acp]\nagents = [\"antigravity\"]\n[antigravity]",
        ] {
            let cfg = parse(config).unwrap();
            let driver = build_acp(&cfg, home.path(), &Supervisor::new())
                .unwrap()
                .expect("the Antigravity preset is enabled");
            assert!(
                format!("{driver:?}").contains(r#""--disable-telemetry""#),
                "the launch must include --disable-telemetry for {config:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn antigravity_spawn_with_the_real_build_guard_excludes_forbidden_environment() {
        use std::os::unix::fs::PermissionsExt as _;

        use fleet_core::SessionId;
        use fleet_core::model::HarnessKind;
        use fleet_daemon::config::AgentBuild;
        use fleet_harness::SessionSpec;
        use fleet_proc::EnvPolicy;

        let home = tempfile::tempdir().unwrap();
        let ferric_home = home.path().join("ferric");
        let bin = ferric_home.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let ferric = r#"#!/bin/sh
case "$*" in
  env) printf "export FERRIC_HOME='%s'\nexport PATH='/usr/bin:/bin'\n" "$FERRIC_HOME" ;;
  'doctor --json') printf '%s\n' '[{"name":"shim","status":"ok"},{"name":"pools","status":"ok"}]' ;;
  *) exit 2 ;;
esac
"#;
        for (name, script) in [("ferric", ferric), ("cargo", "#!/bin/sh\nexit 99\n")] {
            let path = bin.join(name);
            std::fs::write(&path, script).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let cfg = parse(&format!(
            "[acp]\nagents = [\"antigravity\"]\n[agents.build]\nenabled = true\nferric_home = {ferric_home:?}"
        ))
        .unwrap();
        let native_home = agy_home(home.path(), false).unwrap();
        let preset = AcpAgentConfig::antigravity(
            "unused-test-binary",
            home.path(),
            &native_home,
            None,
            cfg.antigravity.telemetry,
        );
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, home.path().into());
        spec.harness.agent = Some(ANTIGRAVITY_ID.into());
        let paths = fleet_daemon::Paths::new(home.path());
        let (agent_build, env) =
            crate::build_guard::prepare(&paths, &cfg.agents.build, &cfg.routing())
                .await
                .unwrap();
        assert!(
            matches!(agent_build, AgentBuild::Ferric(_)),
            "{agent_build:?}"
        );
        spec.env = env;
        spec.env_inherit = agent_build.env_inherit();
        assert!(spec.env.iter().any(|(name, value)| {
            name == "PATH"
                && value
                    .as_ref()
                    .and_then(|path| std::env::split_paths(path).next())
                    .is_some_and(|entry| entry == bin)
        }));
        let expected =
            spec.env
                .iter()
                .fold(EnvPolicy::clean(), |policy, (name, value)| match value {
                    Some(_)
                        if name == "BROWSER"
                            || ["SSH_", "AGY_", "GOOGLE_", "GEMINI_"]
                                .iter()
                                .any(|prefix| name.starts_with(prefix)) =>
                    {
                        policy
                    }
                    Some(value) => policy.set(name, value),
                    None => policy.remove(name),
                });
        let actual = fleet_harness_acp::spawn_env_for_test(&preset, &spec).unwrap();
        assert_eq!(actual, expected);
    }

    #[cfg(unix)]
    #[test]
    fn antigravity_gemini_settings_are_only_in_the_routed_home() {
        let cfg = parse(
            r#"[acp]
            agents = ["antigravity"]
            [antigravity]
            account_proxy = "cpa"
        "#,
        )
        .unwrap();
        assert_eq!(
            cfg.routing().antigravity_account_proxy.as_deref(),
            Some("cpa")
        );
        let home = tempfile::tempdir().unwrap();
        build_acp(&cfg, home.path(), &Supervisor::new()).unwrap();
        let settings = |profile| {
            home.path()
                .join("acp")
                .join(profile)
                .join(ANTIGRAVITY_APP_DATA_DIR)
                .join("settings.json")
        };
        assert!(!settings(ANTIGRAVITY_ID).exists());
        let routed = std::fs::read(settings("antigravity-routed")).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&routed).unwrap(),
            serde_json::json!({"modelProvider": "gemini"})
        );
    }

    #[cfg(unix)]
    #[test]
    fn antigravity_routed_settings_refuse_a_symlink() {
        let home = tempfile::tempdir().unwrap();
        let settings_dir = home.path().join("acp/antigravity-routed/antigravity-cli");
        std::fs::create_dir_all(&settings_dir).unwrap();
        let external = home.path().join("outside-routed-home.json");
        let contents = br#"{"modelProvider":"gemini","keep":true}"#;
        std::fs::write(&external, contents).unwrap();
        std::os::unix::fs::symlink(&external, settings_dir.join("settings.json")).unwrap();
        assert!(agy_home(home.path(), true).is_err());
        assert_eq!(std::fs::read(external).unwrap(), contents);
    }

    #[test]
    fn full_file_maps_onto_sections() {
        let cfg = parse(
            r#"
            [daemon]
            git_budget = 3
            [claude]
            binary = "/opt/claude"
            extra_args = ["--effort", "low"]
            setting_sources = ["project", "local"]
            [acp]
            node = "/usr/bin/node"
            agents = ["claude-acp"]
            default_agent = "claude-acp"
            [[acp.custom]]
            id = "mine"
            command = "/bin/mine"
            args = ["--acp"]
            env = { A = "1" }
            [codex]
            enabled = false
            "#,
        )
        .unwrap();
        assert_eq!(cfg.daemon.git_budget, 3);
        assert_eq!(cfg.claude.binary.as_deref(), Some(Path::new("/opt/claude")));
        assert_eq!(
            cfg.claude.setting_sources(),
            Some("project,local".parse().unwrap())
        );
        assert_eq!(
            cfg.daemon_config().claude_setting_sources,
            cfg.claude.setting_sources()
        );
        assert_eq!(cfg.acp.custom[0].env["A"], "1");
        assert!(!cfg.codex.enabled);
    }

    #[test]
    fn routing_sections_map_onto_the_kernel_config() {
        let cfg = parse(
            r#"
            [[endpoints]]
            name = "gw"
            api = "anthropic"
            base_url = "https://llm.example.com"
            via = "direct"
            auth = { kind = "bearer", secret = "env:GW_KEY" }
            [[account_proxy]]
            name = "cpa"
            url = "http://127.0.0.1:8317"
            client_key = "env:CPA_KEY"
            [claude]
            account_proxy = "cpa"
            [codex]
            endpoint = "gw"
            "#,
        )
        .unwrap();
        let routing = cfg.routing();
        assert_eq!(routing.endpoints[0].name, "gw");
        assert!(routing.account_proxies[0].keep_chat_on_one_account);
        assert_eq!(routing.claude_account_proxy.as_deref(), Some("cpa"));
        assert_eq!(routing.defaults.codex.as_deref(), Some("gw"));
        assert!(routing.defaults.claude.is_none());
    }

    #[test]
    fn gateway_request_limit_is_optional_and_maps_mib_to_bytes() {
        assert_eq!(parse("").unwrap().routing().max_request_bytes, None);
        let cfg = parse("[gateway]\nmax_request_mib = 24").unwrap();
        assert_eq!(cfg.routing().max_request_bytes, Some(24 * 1024 * 1024));
        let cfg = parse("[gateway]\nmax_request_mib = 0").unwrap();
        assert_eq!(cfg.routing().max_request_bytes, Some(0));
        let cfg = parse("[gateway]\nmax_request_mib = 18446744073709551615").unwrap();
        assert_eq!(cfg.routing().max_request_bytes, Some(usize::MAX));
    }

    /// An `[[account_proxy]]` written before the connection was manageable
    /// through the API still works, read-only, with the same profile ids.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_old_account_proxy_section_is_a_read_only_connection() {
        use fleet_core::model::HarnessKind;
        use fleet_daemon::ctx::RequestCtx;
        use fleet_daemon::endpoints::config_profile_id;
        use fleet_protocol::error::ErrorCode;
        use fleet_protocol::request::RequestBody;
        use fleet_protocol::response::ResponseBody;
        use fleet_protocol::routing::EndpointSource;

        let cfg = parse(
            r#"
            [[account_proxy]]
            name = "cpa"
            url = "http://127.0.0.1:8317"
            client_key = "env:CPA_KEY"
            [claude]
            account_proxy = "cpa"
            "#,
        )
        .unwrap();
        let home = tempfile::tempdir().unwrap();
        let kernel = fleet_daemon::Kernel::open_with(
            fleet_daemon::Paths::new(home.path()),
            cfg.daemon_config(),
            fleet_daemon::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            cfg.routing(),
        )
        .await
        .unwrap();
        let call = async |body| kernel.handle(&RequestCtx::internal(), body).await;

        let Ok(ResponseBody::AccountProxy(Some(proxy))) = call(RequestBody::GetAccountProxy).await
        else {
            panic!("expected the config connection")
        };
        assert_eq!(proxy.name, "cpa");
        assert_eq!(proxy.url, "http://127.0.0.1:8317");
        assert_eq!(
            proxy.key.as_ref().map(|k| k.0.as_str()),
            Some("env:CPA_KEY")
        );
        assert_eq!(proxy.source, EndpointSource::Config);
        assert_eq!(proxy.routes, [HarnessKind::Claude]);
        assert_eq!(proxy.check, None, "opening the daemon asks nobody");

        let Ok(ResponseBody::Endpoints(list)) = call(RequestBody::ListEndpoints).await else {
            panic!("expected Endpoints")
        };
        let id_of = |name: &str| {
            list.iter()
                .find(|e| e.profile.name == name)
                .map(|e| e.profile.id)
        };
        for name in ["cpa-claude", "cpa-codex", "cpa-chat"] {
            assert_eq!(id_of(name), Some(config_profile_id(name)), "{name}");
        }
        assert_eq!(list.len(), 3);
        assert!(list.iter().all(|e| e.source == EndpointSource::Config));

        // Refused before any check, so nothing here touches the network.
        for body in [
            RequestBody::SetAccountProxy {
                url: "http://127.0.0.1:1".to_owned(),
                key: None,
            },
            RequestBody::RemoveAccountProxy,
        ] {
            let err = call(body).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidRequest, "{}", err.message);
            assert!(err.message.contains("config.toml"), "{}", err.message);
        }
        kernel.shutdown().await;
    }

    #[test]
    fn setting_sources_tell_an_absent_key_from_an_empty_list() {
        let absent = parse("[claude]\nenabled = true").unwrap();
        assert_eq!(absent.claude.setting_sources(), None);
        assert_eq!(absent.daemon_config().claude_setting_sources, None);
        let empty = parse("[claude]\nsetting_sources = []").unwrap();
        assert_eq!(empty.claude.setting_sources(), Some(SettingSources::NONE));
        assert!(parse("[claude]\nsetting_sources = [\"team\"]").is_err());
    }

    #[test]
    fn agent_limits_parse_in_their_units_and_out_of_bounds_ones_are_named() {
        use fleet_core::limits::LimitKey;
        let cfg = parse(
            "[daemon.limits]\nmax_tree_concurrency = 16\nsend_message_interval = 500\nmax_prompt_bytes = 131072",
        )
        .unwrap();
        let mut limits = cfg.daemon_config().limits;
        assert_eq!(limits.configured(LimitKey::MaxTreeConcurrency), 16);
        assert_eq!(limits.configured(LimitKey::SendMessageInterval), 500);
        assert_eq!(limits.configured(LimitKey::MaxPromptBytes), 131_072);
        assert_eq!(limits.clamp_to_bounds(), []);
        assert_eq!(
            parse("").unwrap().daemon_config().limits.clamp_to_bounds(),
            []
        );

        // What fleetd does at start: values outside their bounds are brought
        // to the nearest bound, each named in a warning.
        let wild = parse(
            "[daemon.limits]\nmax_tree_concurrency = 9999\nmax_delegation_depth = 99\n\
             send_message_interval = 0\nnotice_quiet = 99999999999",
        )
        .unwrap();
        let mut limits = wild.daemon_config().limits;
        let named: Vec<String> = limits
            .clamp_to_bounds()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            named,
            [
                "max_delegation_depth 99 is above its bounds; using 32",
                "max_tree_concurrency 9999 is above its bounds; using 1024",
                "send_message_interval 0 ms is below its bounds; using 100 ms",
                "notice_quiet 99999999999 ms is above its bounds; using 1 min",
            ]
        );
        assert_eq!(limits.configured(LimitKey::SendMessageInterval), 100);
    }

    #[test]
    fn unknown_keys_are_rejected() {
        assert!(parse("[claude]\nbinry = \"x\"").is_err());
        assert!(parse("[nope]\nx = 1").is_err());
    }

    #[tokio::test]
    async fn drivers_follow_the_config() {
        let sup = Supervisor::new();
        let cfg = parse(
            "[codex]\nenabled = false\n[acp]\nagents = [\"claude-acp\"]\ndefault_agent = \"claude-acp\"",
        )
        .unwrap();
        let drivers = build_drivers(
            &cfg,
            Path::new("/tmp/fleet-home"),
            &sup,
            &fleet_proc::SweepReport::default(),
            &DaemonConfig::default(),
        )
        .unwrap();
        // fake + claude + acp (codex is disabled).
        assert_eq!(drivers.registry.iter().count(), 3, "{:?}", drivers.names);
    }

    /// The Codex driver gets the sweep's unknown flag for a damaged registry
    /// and for an unknown app-server record, and only then, from the report
    /// that startup hands to `build_drivers`. Fake reports.
    #[test]
    fn a_damaged_registry_or_an_unknown_app_server_keeps_codex_waiting() {
        let section = parse("").unwrap().codex;
        let home = Path::new("/tmp/fleet-home");
        let unknown = |label: &str| fleet_proc::SweepReport {
            incomplete: vec![fleet_proc::Incomplete {
                record: fleet_proc::OrphanRecord {
                    pid: 500,
                    pgid: 500,
                    start_time: None,
                    label: label.into(),
                    program: "codex".into(),
                    spawned_at: 0,
                },
                why: "no recorded start time",
            }],
            ..fleet_proc::SweepReport::default()
        };
        let damaged = fleet_proc::SweepReport {
            registry_problem: Some("it cannot be parsed".into()),
            ..fleet_proc::SweepReport::default()
        };
        let config = |report| codex_config(&section, home, report, HARNESS_FALLBACK_DIRS);
        assert!(config(&damaged).swept_unknown);
        let app_server = unknown(fleet_harness_codex::APP_SERVER_LABEL);
        assert!(config(&app_server).swept_unknown);
        let claude = unknown("claude");
        assert!(!config(&claude).swept_unknown);
        let clear = fleet_proc::SweepReport::default();
        assert!(!config(&clear).swept_unknown);
    }

    #[tokio::test]
    async fn bad_acp_config_is_an_error() {
        let sup = Supervisor::new();
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let preset = parse("[acp]\nagents = [\"nope\"]").unwrap();
        assert!(
            build_drivers(
                &preset,
                home,
                &sup,
                &fleet_proc::SweepReport::default(),
                &DaemonConfig::default()
            )
            .is_err()
        );
        let default = parse("[acp]\nagents = [\"codex-acp\"]\ndefault_agent = \"x\"").unwrap();
        assert!(
            build_drivers(
                &default,
                home,
                &sup,
                &fleet_proc::SweepReport::default(),
                &DaemonConfig::default()
            )
            .is_err()
        );
    }

    #[test]
    fn bare_names_resolve_on_path_and_paths_must_exist() {
        assert!(!resolves(Path::new("definitely-not-a-real-binary-xyz")));
        assert!(!resolves(Path::new("/definitely/not/here")));
        assert!(resolves(Path::new("/bin/sh")));
    }

    #[cfg(unix)]
    #[test]
    fn configured_bare_codex_uses_startup_fallback() {
        use std::os::unix::fs::PermissionsExt as _;

        const FIXTURE: &str = "FLEET_CODEX_LOOKUP_FIXTURE";
        if std::env::var_os(FIXTURE).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "config::tests::configured_bare_codex_uses_startup_fallback",
                ])
                .env_clear()
                .env(FIXTURE, "1")
                .env("PATH", "/fixture/bin")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let binary = root.path().join("fixture-codex");
        std::fs::write(&binary, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        let section = parse("[codex]\nbinary = 'fixture-codex'").unwrap().codex;
        let warnings = root.path().join("warnings.log");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(std::fs::File::create(&warnings).unwrap())
            .finish();
        let config = tracing::subscriber::with_default(subscriber, || {
            codex_config(
                &section,
                root.path(),
                &fleet_proc::SweepReport::default(),
                [root.path().to_str().unwrap(), "/fixture/other"],
            )
        });
        assert_eq!(
            config.binary,
            Path::new("fixture-codex"),
            "keep the bare name"
        );
        assert!(!resolves(&config.binary));
        assert_eq!(std::fs::metadata(&warnings).unwrap().len(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn bare_default_names_try_path_then_fixed_dirs_in_order_and_need_execute() {
        use std::os::unix::fs::PermissionsExt as _;
        let root = tempfile::tempdir().unwrap();
        let dir = |name: &str, mode: u32| {
            let dir = root.path().join(name);
            std::fs::create_dir(&dir).unwrap();
            std::fs::write(dir.join("h"), "#!/bin/sh\n").unwrap();
            std::fs::set_permissions(dir.join("h"), std::fs::Permissions::from_mode(mode)).unwrap();
            dir
        };
        let (on_path, plain_on_path) = (dir("p1", 0o755), dir("p2", 0o644));
        let fixed = [dir("d1", 0o644), dir("d2", 0o755), dir("d3", 0o755)];
        let bare = PathBuf::from("h");
        let locate =
            |path: &Path, dirs: &[PathBuf]| locate_bare(bare.clone(), Some(path.as_os_str()), dirs);
        assert_eq!(locate(&on_path, &fixed), bare);
        // Not executable in d1 or on PATH: skipped; d2 comes before d3.
        assert_eq!(locate_bare(bare.clone(), None, &fixed), fixed[1].join("h"));
        assert_eq!(locate(&plain_on_path, &fixed), fixed[1].join("h"));
        assert_eq!(locate(&plain_on_path, &[]), bare);
        // The startup warning uses the same check as the choice.
        assert!(!resolves(&fixed[0].join("h")) && resolves(&fixed[1].join("h")));
    }

    /// Gate item 5 (macOS): the agy home levels fleetd creates carry no ACL
    /// entry inherited from `FLEET_HOME`, and are private.
    #[cfg(target_os = "macos")]
    #[test]
    fn agy_home_levels_drop_inherited_acls() {
        use std::os::unix::fs::PermissionsExt as _;
        let home = tempfile::tempdir().unwrap();
        let ok = std::process::Command::new("/bin/chmod")
            .args([
                "+a",
                "everyone allow list,search,file_inherit,directory_inherit",
            ])
            .arg(home.path())
            .status()
            .unwrap()
            .success();
        assert!(ok);
        agy_home(home.path(), false).unwrap();
        for level in ["acp", "acp/antigravity", "acp/antigravity/antigravity-cli"] {
            let path = home.path().join(level);
            let out = std::process::Command::new("/bin/ls")
                .arg("-led")
                .arg(&path)
                .output()
                .unwrap();
            let lines = String::from_utf8_lossy(&out.stdout).lines().count();
            assert_eq!(lines, 1, "{level} has no ACL entry");
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700, "{level}");
        }
    }

    /// Gate re-check item 5: the home is checked before anything below it
    /// is created: a group-writable home is refused and left untouched.
    #[cfg(unix)]
    #[test]
    fn agy_home_refuses_a_group_writable_home_before_creating() {
        use std::os::unix::fs::PermissionsExt as _;
        let home = tempfile::tempdir().unwrap();
        std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o770)).unwrap();
        let error = agy_home(home.path(), false).unwrap_err().to_string();
        assert!(error.contains("writable by group or others"), "{error}");
        assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_build_drivers_wires_claude_runtime_dir_for_mcp_spill() {
        use std::os::windows::process::CommandExt as _;

        use fleet_core::SessionId;
        use fleet_core::model::HarnessKind;
        use fleet_harness::{CloseMode, McpServerSpec, McpTransport, SessionSpec};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("fleet-home");
        let cwd = dir.path().join("work");
        std::fs::create_dir_all(&cwd).unwrap();

        let marker = dir.path().join("seen-spill.txt");
        let fixture_src = dir.path().join("claude_ok_fixture.rs");
        let fixture_exe = dir.path().join("claude_ok_fixture.exe");
        std::fs::write(
            &fixture_src,
            r#"
use std::io::{BufRead as _, Write as _};

fn main() {
    let marker = std::path::PathBuf::from(__MARKER__);
    let spill = std::env::args()
        .find_map(|arg| arg.strip_prefix("--mcp-config=").map(std::path::PathBuf::from))
        .expect("missing --mcp-config flag");
    assert!(spill.is_absolute(), "spill path must be absolute");
    assert!(spill.is_file(), "spill file must exist on disk");
    let body = std::fs::read_to_string(&spill).expect("read spill");
    assert!(body.contains("server_000"), "spill missing server payload");
    std::fs::write(&marker, spill.to_string_lossy().as_bytes()).expect("write marker");

    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line.expect("stdin line");
        if line.contains("\"subtype\":\"initialize\"") {
            let key = "\"request_id\":\"";
            let start = line.find(key).expect("request_id") + key.len();
            let end = line[start..].find('"').expect("closing quote") + start;
            let req_id = &line[start..end];
            writeln!(
                stdout,
                "{{\"type\":\"control_response\",\"response\":{{\"subtype\":\"success\",\"request_id\":\"{req_id}\",\"response\":{{}}}}}}"
            )
            .expect("write init ok");
            stdout.flush().expect("flush");
        }
    }
}
"#
            .replace("__MARKER__", &format!("{marker:?}")),
        )
        .unwrap();
        let output = std::process::Command::new("rustc")
            .creation_flags(CREATE_NO_WINDOW)
            .args(["--edition=2024"])
            .arg(&fixture_src)
            .arg("-o")
            .arg(&fixture_exe)
            .output()
            .expect("compile claude ok fixture");
        assert!(
            output.status.success(),
            "rustc fixture failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let cfg_text = format!(
            "[antigravity]\nenabled = false\n[codex]\nenabled = false\n[claude]\nbinary = {fixture_exe:?}\n"
        );
        let file_cfg = parse(&cfg_text).unwrap();
        let supervisor = Supervisor::new();
        let drivers = build_drivers(
            &file_cfg,
            &home,
            &supervisor,
            &fleet_proc::SweepReport::default(),
            &DaemonConfig::default(),
        )
        .unwrap();
        let claude = drivers
            .registry
            .get(HarnessKind::Claude)
            .expect("claude driver registered");

        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Claude, cwd);
        for i in 0..220 {
            spec.mcp_servers.push(McpServerSpec {
                name: format!("server_{i:03}").into(),
                transport: McpTransport::Stdio {
                    command: "node".into(),
                    args: vec![
                        "--experimental-flag".into(),
                        format!("mcp-server-script-{i:03}.mjs"),
                    ],
                    env: vec![("API_TOKEN".into(), format!("token-{i}"))],
                },
            });
        }
        let (sink, _events) = fleet_harness::sink::channel(16);
        let session = claude
            .open(spec, sink)
            .await
            .expect("daemon-registered Claude driver must spill oversized MCP config into run_dir");
        let run_dir = fleet_daemon::Paths::new(&home).run_dir;
        let seen_spill = std::path::PathBuf::from(std::fs::read_to_string(&marker).unwrap());
        assert!(
            seen_spill.starts_with(std::path::absolute(&run_dir).unwrap()),
            "spill path {} must live under daemon run_dir {}",
            seen_spill.display(),
            run_dir.display()
        );
        assert!(
            seen_spill.is_file(),
            "spill file stays live while session runs"
        );

        let _ = session.close(CloseMode::Stop).await;
        claude.shutdown().await;
        assert!(
            std::fs::read_dir(&run_dir).unwrap().next().is_none(),
            "spill file must be removed once the session exits"
        );
    }
}
