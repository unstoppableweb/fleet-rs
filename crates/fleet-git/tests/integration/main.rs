//! The fleet-git integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").

#[path = "../common/mod.rs"]
mod common;
mod diffstat;
mod flow;
mod gate2a;
mod origin_read;
mod rebase;
mod runner;
mod scheduler;
mod seed;
mod source;
mod watch;
mod worktree_creation;
