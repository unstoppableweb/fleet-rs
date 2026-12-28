//! Driver configuration.

use std::ffi::OsString;
use std::path::PathBuf;
use std::time::Duration;

use fleet_core::setting_sources::SettingSources;
use fleet_proc::ShutdownLadder;

/// Configuration of a [`ClaudeDriver`](crate::ClaudeDriver).
///
/// The environment the `claude` child inherits is a per-session choice
/// (`SessionSpec::env_inherit`), not driver configuration.
#[derive(Debug, Clone)]
pub struct ClaudeConfig {
    /// The `claude` executable. A bare name is resolved on the daemon's
    /// `PATH`.
    pub binary: PathBuf,
    /// Extra arguments appended after fleet's own (for example
    /// `--max-turns 5`). Never put `--dangerously-skip-permissions` here.
    pub extra_args: Vec<OsString>,
    /// Where the CLI may read settings, memory (`CLAUDE.md`) and skills from
    /// when a session's spec does not say (`SessionSpec::setting_sources`,
    /// which fleetd always fills). Empty (the default) loads none, so a
    /// developer's user/project settings cannot change fleet-driven sessions,
    /// and the repository's `CLAUDE.md` and `.claude/skills` are not read.
    pub setting_sources: SettingSources,
    /// How long `open` waits for the `initialize` handshake.
    pub startup_timeout: Duration,
    /// Longest accepted stdout line; a longer one is a protocol error that
    /// ends the session.
    pub max_line_bytes: usize,
    /// Pass `--include-partial-messages` for token streaming (multiplies the
    /// line volume).
    pub partial_messages: bool,
    /// Pass `--strict-mcp-config` so MCP servers from the user's own config
    /// are not started (each would be an extra process per session).
    pub strict_mcp_config: bool,
    /// Deny Agent, Task and Workflow at launch. Off by default for plugin compatibility.
    pub disable_native_subagents: bool,
    /// Value of `CLAUDE_CODE_ENTRYPOINT`.
    pub entrypoint: String,
    /// Grace periods when stopping a session. stdin is closed first and the
    /// CLI flushes its transcript after EOF, so the first grace is generous.
    pub shutdown: ShutdownLadder,
    /// Deadline for acknowledgements of SDK-originated control requests
    /// (`set_permission_mode`, `set_model`).
    pub control_timeout: Duration,
    /// How long an interrupted turn may take to produce its `result` before
    /// the adapter ends it itself.
    pub interrupt_timeout: Duration,
    /// Optional private runtime directory (typically `$FLEET_HOME/run`) used
    /// on Windows to spill large `--mcp-config` JSON payloads into a private
    /// session-scoped file when the command line approaches the Win32 limit.
    pub runtime_dir: Option<PathBuf>,
}

impl Default for ClaudeConfig {
    fn default() -> Self {
        Self {
            binary: PathBuf::from("claude"),
            extra_args: Vec::new(),
            setting_sources: SettingSources::NONE,
            startup_timeout: Duration::from_secs(60),
            max_line_bytes: 64 * 1024 * 1024,
            partial_messages: true,
            strict_mcp_config: true,
            disable_native_subagents: false,
            entrypoint: "fleet-rs".to_owned(),
            shutdown: ShutdownLadder::default()
                .grace_stdin(Duration::from_secs(5))
                .grace_term(Duration::from_secs(3))
                .grace_kill(Duration::from_secs(5)),
            control_timeout: Duration::from_secs(30),
            interrupt_timeout: Duration::from_secs(15),
            runtime_dir: None,
        }
    }
}

impl ClaudeConfig {
    /// A config running `binary`.
    #[must_use]
    pub fn with_binary(binary: impl Into<PathBuf>) -> Self {
        Self {
            binary: binary.into(),
            ..Self::default()
        }
    }

    /// The `--setting-sources=` argument: `sources` when the session's spec
    /// names them (even none), else this config's.
    pub(crate) fn setting_sources_arg(&self, sources: Option<SettingSources>) -> String {
        format!(
            "--setting-sources={}",
            sources.unwrap_or(self.setting_sources)
        )
    }

    /// Longest the stop ladder can take.
    pub(crate) fn shutdown_budget(&self) -> Duration {
        self.shutdown.grace_stdin + self.shutdown.grace_term + self.shutdown.grace_kill
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use fleet_core::setting_sources::SettingSource;

    #[test]
    fn default_setting_sources_load_nothing() {
        assert_eq!(
            ClaudeConfig::default().setting_sources_arg(None),
            "--setting-sources="
        );
        let cfg = ClaudeConfig {
            setting_sources: [SettingSource::Project, SettingSource::User]
                .into_iter()
                .collect(),
            ..ClaudeConfig::default()
        };
        assert_eq!(
            cfg.setting_sources_arg(None),
            "--setting-sources=user,project"
        );
    }

    #[test]
    fn the_sessions_sources_win_over_the_config_even_when_empty() {
        let cfg = ClaudeConfig {
            setting_sources: SettingSources::NONE.with(SettingSource::User, true),
            ..ClaudeConfig::default()
        };
        let project = SettingSources::NONE.with(SettingSource::Project, true);
        assert_eq!(
            cfg.setting_sources_arg(Some(project)),
            "--setting-sources=project"
        );
        assert_eq!(
            cfg.setting_sources_arg(Some(SettingSources::NONE)),
            "--setting-sources="
        );
    }
}
