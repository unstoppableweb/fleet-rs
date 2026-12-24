//! The fleet-daemon integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").

// Uses Unix shell and GitLog test helpers.
#[cfg(unix)]
mod attach;
// Uses Unix file-mode and symlink test helpers.
#[cfg(unix)]
mod attachments;
// Uses Unix path test setup for git worktrees.
#[cfg(unix)]
mod branch_follow;
// Uses Unix process and socket test helpers.
#[cfg(unix)]
mod broker;
// Uses Unix file-read and path test setup.
#[cfg(unix)]
mod canopy;
// Shares helpers from the Unix-only plugins module.
#[cfg(unix)]
mod catalog_events;
// Uses Unix plugin link-farm test setup.
#[cfg(unix)]
mod commands;
#[path = "../common/mod.rs"]
mod common;
mod compact;
// Uses Unix GitLog shell wrapper helper.
#[cfg(unix)]
mod diff_stats;
// Uses Unix shell and socket test helpers.
#[cfg(unix)]
mod endpoints;
// Uses Unix permission and shell test helpers.
#[cfg(unix)]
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
// Uses Unix socket and permission test helpers.
#[cfg(unix)]
mod remote_gate;
mod remote_state;
mod session_rows;
// One of every request, from the protocol's own test catalog.
#[cfg(unix)]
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
// Uses Unix socket and /tmp test helpers.
#[cfg(unix)]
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
// Uses Unix path test setup for repositories.
#[cfg(unix)]
mod tabs_transcripts;
// Uses Unix path test setup for worktrees.
#[cfg(unix)]
mod turn_outcomes;
#[path = "../common/wait.rs"]
mod wait;
mod waits;
// Uses Unix shell and /tmp test helpers.
#[cfg(unix)]
mod worktree_groups;
// Uses Unix permission test helpers.
#[cfg(unix)]
mod worktree_labels;

use ::tempfile as test_tempdir;
