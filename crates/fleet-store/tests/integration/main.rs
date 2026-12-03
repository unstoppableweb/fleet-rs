//! The fleet-store integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").

mod acp_lifecycle;
mod attach;
mod attach_git;
mod canopy_outbox;
#[allow(clippy::unwrap_used, reason = "test helper")]
#[path = "../common/mod.rs"]
mod common;
mod interrupted;
mod item_times_and_turn_user;
mod mcp_servers;
mod message_sources;
mod order;
mod pins;
mod plugins;
mod scheduled_sends;
mod store;
mod tabs;
mod watches;
mod worktree_branch;
mod worktree_groups;
mod worktree_label;
mod worktree_reuse;

mod token_usage;
