//! The fleet-mcp integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").
#![cfg(unix)]

#[path = "../common/mod.rs"]
mod common;
#[path = "../../../../tests/support/mcp_tools.rs"]
mod expected_tools;
mod http;
mod session_route;
mod skill_drift;
mod tools;
mod waits;
