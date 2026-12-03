//! The fleet-github integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").

#[allow(dead_code, reason = "shared stub server: each module uses a subset")]
#[path = "../common/mod.rs"]
mod common;
mod mapping;
mod planner;
mod recorded_replay;
#[allow(
    clippy::expect_used,
    reason = "offline replay validates fixture invariants"
)]
#[path = "../recording/mod.rs"]
mod recording;
mod simulation;
