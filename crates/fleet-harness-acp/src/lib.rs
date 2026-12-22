//! Agent Client Protocol (ACP) harness.
//!
//! [`AcpDriver`] runs any ACP v1 agent (Claude and Codex adapters, registry
//! agents, local commands) behind the harness SPI. Agent processes are pooled
//! by `(agent, version, command, environment incl. endpoint routing)` and each
//! hosts up to `max_sessions_per_process` sessions; empty processes are shut
//! down after an idle TTL.
//!
//! Layering:
//!
//! * [`agents`]: [`AcpAgentConfig`], endpoint mappings, the `claude-acp` /
//!   `codex-acp` presets (pre-provisioned installs, never `npx` at session
//!   start) and the `antigravity` preset (`agy acp`, found on `PATH`).
//! * [`registry`]: parsing of the ACP agent registry JSON (no network).
//! * `connection` (private): spawns the agent through `fleet-proc`, runs the
//!   SDK's client side on tokio over a bounded-line `Lines` transport,
//!   negotiates `initialize` (v1, no `fs`, no `terminal`).
//! * `router` (private): enqueue-only dispatch of agent traffic to sessions,
//!   with bounded staging of updates that precede their `session/new` reply.
//!   A session whose inbox stays full past the stall timeout is dropped (it
//!   fails; the agent is told to cancel and close it) so one stuck consumer
//!   cannot hold up the other sessions on the process.
//! * `env` (private): the daemon environment a process inherits: the
//!   `fleet-proc` safe allowlist plus the agent's declared extra names, never
//!   everything unless the session asks for `EnvInherit::All`; part of the
//!   pool key.
//! * `session` (private) / [`AcpSession`]: one actor per session; normalizes
//!   `session/update` into fleet events (`translate`).
//! * `pool` (private): process pool and idle reaping.
//!
//! # Threading
//!
//! `agent-client-protocol` 5 is runtime-agnostic and every handle and future
//! it hands out is `Send`; nothing here needs a `LocalSet` or a dedicated
//! thread. The SDK runs a single dispatch loop per connection, so handlers
//! only enqueue (see `router`); anything that awaits an agent response runs
//! in a spawned task.

pub mod agents;
mod catalog;
mod connection;
mod driver;
mod env;
mod guard;
mod lifecycle;
mod limits;
#[cfg(any(unix, windows))]
mod plugin_dir;
#[cfg(not(any(unix, windows)))]
mod plugin_dir {
    use std::path::{Path, PathBuf};

    use crate::agents::PluginFolders;

    #[derive(Debug)]
    pub(crate) struct Projected {
        pub(crate) dir: Option<(PathBuf, (u64, u64))>,
        pub(crate) skipped: Vec<String>,
    }

    pub(crate) fn project(
        _folders: &PluginFolders,
        _roots: &[PathBuf],
    ) -> Result<Projected, String> {
        Err("ACP plugin directory projection is not implemented on this platform".to_owned())
    }

    /// Resolves and checks `$FLEET_HOME` ownership.
    pub fn checked_fleet_home(_home: &Path) -> Result<PathBuf, String> {
        Err("fleet home ownership checks are not implemented on this platform".to_owned())
    }

    /// Checks or creates one private folder level below `$FLEET_HOME`.
    pub fn private_level(_dir: &Path) -> Result<(), String> {
        Err("private folder creation is not implemented on this platform".to_owned())
    }

    pub(crate) fn is_same_folder(_dir: &Path, _id: (u64, u64)) -> bool {
        false
    }

    pub(crate) fn hide_home(error: &str, _home: &Path) -> String {
        error.to_owned()
    }
}
mod pool;
mod question_form;
mod question_number;
pub mod registry;
mod router;
mod session;
mod translate;

pub use agents::{
    ANTIGRAVITY_APP_DATA_DIR, ANTIGRAVITY_ID, ANTIGRAVITY_MIN_VERSION, ANTIGRAVITY_SELECTIONS_DIR,
    AcpAgentConfig, AcpProtocol, CLAUDE_ACP_ID, CLAUDE_ACP_INHERIT, CLAUDE_ACP_PACKAGE,
    CLAUDE_ACP_VERSION, CODEX_ACP_ID, CODEX_ACP_INHERIT, CODEX_ACP_PACKAGE, CODEX_ACP_VERSION,
    DEFAULT_MAX_SESSIONS_PER_PROCESS, EndpointEnvMapping, KnownAgentCaps, PluginFolders,
};
pub use connection::{AgentCaps, AuthMethodInfo};
pub use driver::{AcpDriver, AcpDriverConfig, DEFAULT_IDLE_TTL, DEFAULT_STALL_TIMEOUT};
#[cfg(feature = "test-support")]
pub use env::spawn_env_for_test;
pub use plugin_dir::{checked_fleet_home, private_level};
pub use session::AcpSession;

#[cfg(all(any(unix, windows), test))]
use ::tempfile as test_tempdir;
