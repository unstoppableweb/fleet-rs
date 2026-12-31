//! The fleet-daemon integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").

// Uses Unix shell and GitLog test helpers.
#[cfg(unix)]
mod attach;
mod attachments;
mod branch_follow;
// Uses Unix process and socket test helpers.
#[cfg(unix)]
mod broker;
mod canopy;
// Shares helpers from the Unix-only plugins module.
#[cfg(unix)]
mod catalog_events;
mod commands;
#[path = "../common/mod.rs"]
mod common;
mod compact;
#[path = "../common/ipc.rs"]
mod ipc;
// Uses Unix GitLog shell wrapper helper.
#[cfg(unix)]
mod diff_stats;
// Uses Unix shell and socket test helpers.
#[cfg(unix)]
mod endpoints;
mod github;
// Uses Unix shell and process test helpers.
#[cfg(unix)]
mod handoff;
// Uses Unix symlink and permission test helpers.
#[cfg(unix)]
mod import;
mod interrupted;
mod limits;
// Uses Unix shell script test helpers.
#[cfg(unix)]
mod model_catalog;
// Uses Unix permission and symlink test helpers.
#[cfg(unix)]
mod plugins;
// Uses Unix GitLog, symlink, and /tmp test helpers.
#[cfg(unix)]
mod projects_worktrees;
mod remote_gate;
mod remote_state;
mod session_rows;
// One of every request, from the protocol's own test catalog.
#[path = "../../../fleet-protocol/tests/common/mod.rs"]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "fixed sample values that always parse (the protocol tests' own module)"
)]
mod protocol_samples;
// Uses Unix socket and shell test helpers.
#[cfg(unix)]
mod reach;
mod real_watcher;
// Uses Unix shell and /tmp test helpers.
#[cfg(unix)]
mod reorder;
mod reorder_persistence;
// Uses Unix symlink and permission test helpers.
#[cfg(unix)]
mod reuse;
// Shares helpers from the Unix-only endpoints module.
#[cfg(unix)]
mod scheduled_sends;
// Helper module used only by Unix-only modules.
#[cfg(unix)]
mod send_records;
mod server;
mod session_tools;
// Uses Unix socket, shell, and permission test helpers.
#[cfg(unix)]
mod sessions;
mod setting_sources;
// Uses Unix permission and symlink test helpers.
#[cfg(unix)]
mod settings;
mod shutdown_resume;
// The fixture sets Unix permissions.
#[cfg(unix)]
#[path = "../../../fleet/tests/fixtures/steer_agent.rs"]
mod steer_agent;
mod tabs_transcripts;
mod turn_outcomes;
#[path = "../common/wait.rs"]
mod wait;
mod waits;
mod worktree_groups;
// Uses Unix permission test helpers.
#[cfg(unix)]
mod worktree_labels;

use ::tempfile as test_tempdir;

pub(crate) fn git_cmd() -> std::process::Command {
    let null = if cfg!(windows) { "nul" } else { "/dev/null" };
    let mut cmd = std::process::Command::new("git");
    #[cfg(windows)]
    std::os::windows::process::CommandExt::creation_flags(&mut cmd, 0x0800_0000);
    cmd.args(["-c", &format!("core.hooksPath={null}")])
        .env("GIT_CONFIG_GLOBAL", null)
        .env("GIT_CONFIG_NOSYSTEM", "1");
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_PREFIX",
        "GIT_NAMESPACE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    ] {
        cmd.env_remove(var);
    }
    cmd
}
