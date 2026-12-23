//! The fleet-daemon integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").
#![cfg(unix)]

mod attach;
mod attachments;
mod branch_follow;
mod broker;
mod canopy;
mod catalog_events;
mod commands;
#[path = "../common/mod.rs"]
mod common;
mod compact;
mod diff_stats;
mod endpoints;
mod github;
mod handoff;
mod import;
mod interrupted;
mod limits;
mod model_catalog;
mod plugins;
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
mod reach;
mod real_watcher;
mod reorder;
mod reorder_persistence;
mod reuse;
mod scheduled_sends;
mod send_records;
mod server;
mod session_tools;
mod sessions;
mod setting_sources;
mod settings;
mod shutdown_resume;
#[path = "../../../fleet/tests/fixtures/steer_agent.rs"]
mod steer_agent;
mod tabs_transcripts;
mod turn_outcomes;
#[path = "../common/wait.rs"]
mod wait;
mod waits;
mod worktree_groups;
mod worktree_labels;

use ::tempfile as test_tempdir;
