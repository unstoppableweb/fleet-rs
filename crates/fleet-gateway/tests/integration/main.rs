//! The fleet-gateway integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").

mod buffer_budget;
mod canopy_parity;
#[path = "../common/mod.rs"]
mod common;
mod gateway;
mod mcp_profile;
