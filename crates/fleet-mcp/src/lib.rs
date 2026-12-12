//! MCP servers exposing fleet's management surface (projects, worktrees,
//! sessions, turns, approvals) to any MCP host, built on `rmcp`.
//!
//! Two transports share one tool set ([`FleetMcp`]):
//!
//! - **stdio** — [`serve_stdio`], for `fleet serve mcp` launched by Claude Desktop,
//!   an IDE or another agent;
//! - **streamable HTTP** — [`http_router`] / [`serve_http`], loopback-only
//!   and bearer-authenticated (see [`http`]).
//!
//! The tools are a thin translation layer over `fleet-client`: no store
//! access, no git, no process management. Queries are read-only tools,
//! mutations are scoped tools that take an `idempotency_key`, and long work
//! returns promptly (`fleet_session_send` with `wait`, `fleet_session_wait`).
//! Every result is bounded: lists are paged and long text is truncated with
//! a note.
//!
//! ```no_run
//! # async fn demo() -> fleet_mcp::Result<()> {
//! use fleet_client::Paths;
//! use fleet_mcp::{McpOptions, serve_stdio};
//!
//! serve_stdio(McpOptions::stdio(Paths::resolve(None))).await
//! # }
//! ```
//!
//! # Tools
//!
//! | tool | purpose |
//! |---|---|
//! | `fleet_status` | daemon health and counters |
//! | `fleet_projects`, `fleet_project_add` | list / register repositories |
//! | `fleet_worktrees`, `fleet_worktree_create`, `fleet_worktree_recycle`, `fleet_worktree_reuse`, `fleet_worktree_hints`, `fleet_worktree_label`, `fleet_worktree_remove` | worktrees with git status; recycle and reuse warm checkouts |
//! | `fleet_worktree_groups`, `fleet_worktree_group`, `fleet_worktree_group_update`, `fleet_worktree_group_remove`, `fleet_worktree_group_move` | list and manage project worktree groups |
//! | `fleet_sessions`, `fleet_session`, `fleet_session_create` | find / inspect / start sessions |
//! | `fleet_session_send`, `fleet_session_steer`, `fleet_session_wait` | run turns and follow them |
//! | `fleet_session_transcript` | paged, truncated history |
//! | `fleet_session_approve` | answer a pending approval |
//! | `fleet_session_interrupt`, `fleet_session_stop`, `fleet_session_park`, `fleet_session_resume`, `fleet_session_fork`, `fleet_session_compact` | control |
//! | `fleet_harnesses`, `fleet_session_set` | models and reasoning efforts on offer; change a session's |
//! | `fleet_session_endpoint` | switch a settled conversation's endpoint or native sign-in |
//!
//! The read-only views are also exposed as resources: `fleet://status`,
//! `fleet://projects`, `fleet://sessions`, `fleet://projects/{project}/worktrees`,
//! `fleet://sessions/{session}` and `fleet://sessions/{session}/transcript`.

mod args;
mod backend;
mod error;
mod format;
mod import;
mod options;
mod params;
mod resource;
mod server;
mod session_route;
mod wait;

pub mod http;

pub use error::{Error, Result};
pub use http::{
    BearerToken, HttpOptions, HttpServer, MIN_TOKEN_LEN, bind_http, http_router, serve_http,
};
pub use options::{Limits, McpOptions, PoolOptions};
pub use server::FleetMcp;
pub use session_route::{SESSION_ROUTE_PATH, bind_session_route, session_route_router};

use rmcp::ServiceExt as _;

/// Serves the fleet MCP tools over this process's stdin/stdout until the
/// host closes the pipe.
///
/// stdout carries the protocol, so nothing else may write to it: send logs
/// to stderr.
///
/// # Errors
///
/// [`Error::Session`] when the MCP handshake fails or the session ends
/// abnormally. A missing daemon is *not* an error here: it is reported per
/// tool call (and started on demand unless `options.spawn` is `None`).
pub async fn serve_stdio(options: McpOptions) -> Result<()> {
    let running = FleetMcp::new(options)
        .serve(rmcp::transport::stdio_pipes())
        .await
        .map_err(|e| Error::Session(e.to_string()))?;
    running
        .waiting()
        .await
        .map_err(|e| Error::Session(e.to_string()))?;
    Ok(())
}
