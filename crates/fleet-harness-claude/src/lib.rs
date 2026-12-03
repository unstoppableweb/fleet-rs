//! Claude Code harness over the stream-json control protocol.
//!
//! One `claude` process per session, spoken to over NDJSON on stdin/stdout
//! (no `-p` flag) exactly like the official Agent SDKs do. The pieces:
//!
//! - [`ClaudeDriver`] / [`ClaudeSession`]: the `fleet-harness` SPI.
//! - `launch`: argv and environment for a `SessionSpec`.
//! - `framing`, `wire`: byte-level `\n` framing and the serde protocol types.
//! - `engine`: the generic (`AsyncRead + AsyncWrite`) protocol engine with a
//!   single stdin writer, control-request tracking, approvals, and the
//!   in-band MCP bridge (`mcp`) that serves fleet tools without an extra
//!   process.
//! - `normalize`: Claude messages to `fleet_core` events.
//!
//! The protocol is documented in `docs/research/claude-stream-json-protocol.md`.

mod ask;
mod catalog;
mod commands;
mod config;
mod driver;
mod engine;
mod framing;
mod help;
mod launch;
mod mcp;
mod normalize;
mod rate_limit;
mod session;
mod shared;
mod usage;
mod version;
mod wire;

#[cfg(test)]
mod engine_tests;

pub use config::ClaudeConfig;
pub use driver::ClaudeDriver;
pub use fleet_core::setting_sources::{SettingSource, SettingSources};
pub use session::ClaudeSession;
