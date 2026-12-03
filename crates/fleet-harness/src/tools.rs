//! Fleet tools injected into agents (delegation, cross-session messaging).
//!
//! The daemon creates one [`ToolHost`] per session; identity is therefore
//! bound to the transport (the host instance, or the per-session bearer token
//! of the HTTP MCP route), never to arguments the model supplies. Adapters
//! project the host into their harness:
//!
//! - Claude: in-band SDK MCP server over the stream-json control channel.
//! - Codex: dynamic tools on the thread, or the HTTP MCP route.
//! - ACP: the HTTP MCP route in `session/new` `mcpServers`.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use compact_str::CompactString;
use serde::{Deserialize, Serialize};

/// MCP server name fleet tools are exposed under (tool names are prefixed
/// `mcp__fleet__` by Claude).
pub const FLEET_MCP_SERVER_NAME: &str = "fleet";

/// A tool definition in MCP shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolDef {
    /// Tool name (unprefixed, e.g. `fleet_delegate`).
    pub name: CompactString,
    /// Description shown to the model.
    pub description: String,
    /// JSON Schema of the arguments object.
    pub input_schema: serde_json::Value,
}

/// Result of a tool call, in MCP `CallToolResult` shape (text content only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolOutput {
    /// Text returned to the model.
    pub text: String,
    /// Whether the call failed (the model sees the text as an error).
    pub is_error: bool,
}

impl ToolOutput {
    /// A successful result.
    #[must_use]
    pub fn ok(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_error: false,
        }
    }

    /// A failed result.
    #[must_use]
    pub fn error(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_error: true,
        }
    }
}

/// Serves fleet tools for one session.
#[async_trait]
pub trait ToolHost: Send + Sync {
    /// Tools available to this session.
    fn tools(&self) -> Vec<ToolDef>;

    /// Executes a tool. Unknown names and invalid arguments return an error
    /// output rather than failing the transport. The future may be dropped if
    /// the harness cancels the call.
    async fn call(&self, ctx: ToolCallCtx, name: &str, args: serde_json::Value) -> ToolOutput;
}

/// Finds the [`ToolHost`] a bearer token stands for: the identity side of the
/// per-session HTTP MCP route. Implemented by the daemon; served over HTTP by
/// `fleet-mcp`.
pub trait ToolHostResolver: Send + Sync {
    /// The host of the session `bearer` was issued to, or `None` for an
    /// unknown, expired or revoked token. Called on every request, so it must
    /// be cheap and must not block.
    fn resolve(&self, bearer: &str) -> Option<Arc<dyn ToolHost>>;
}

/// Where a tool call came from, so the host can link side effects (e.g. a
/// delegate session) to the transcript.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolCallCtx {
    /// Turn the call happened in, if the adapter knows it.
    pub turn: Option<fleet_core::TurnId>,
    /// Transcript item of the tool call, if the adapter emitted one.
    pub item: Option<fleet_core::ItemId>,
    /// Provider-native call id (Claude `tool_use_id`, Codex call id, …).
    pub native_call_id: Option<CompactString>,
}

/// An additional MCP server to expose to the agent.
#[derive(Clone, PartialEq, Eq)]
pub struct McpServerSpec {
    /// Server name (tool names are usually prefixed with it).
    pub name: CompactString,
    /// How to reach it.
    pub transport: McpTransport,
}

/// Transport of an [`McpServerSpec`].
#[derive(Clone, PartialEq, Eq)]
pub enum McpTransport {
    /// A stdio server the harness spawns.
    Stdio {
        /// Program.
        command: String,
        /// Arguments.
        args: Vec<String>,
        /// Environment (values may be secrets).
        env: Vec<(String, String)>,
    },
    /// A streamable-HTTP server.
    Http {
        /// URL.
        url: String,
        /// Headers (values may be secrets).
        headers: Vec<(String, String)>,
    },
}

impl fmt::Debug for McpServerSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let transport = match &self.transport {
            McpTransport::Stdio { command, args, .. } => format!("stdio {command} {args:?}"),
            McpTransport::Http { url, .. } => format!("http {}", redact_url(url)),
        };
        f.debug_struct("McpServerSpec")
            .field("name", &self.name)
            .field("transport", &transport)
            .finish()
    }
}

impl fmt::Debug for McpTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stdio { command, args, env } => {
                let keys: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
                f.debug_struct("Stdio")
                    .field("command", command)
                    .field("args", args)
                    .field("env_keys", &keys)
                    .finish()
            }
            Self::Http { url, headers } => {
                let names: Vec<&str> = headers.iter().map(|(k, _)| k.as_str()).collect();
                f.debug_struct("Http")
                    .field("url", &redact_url(url))
                    .field("header_names", &names)
                    .finish()
            }
        }
    }
}

/// Keeps scheme and authority of a URL, hiding any path/query (which may
/// carry tokens).
#[must_use]
pub fn redact_url(url: &str) -> String {
    let after_scheme = url.find("://").map_or(0, |i| i + 3);
    let end = url[after_scheme..]
        .find(['/', '?', '#'])
        .map_or(url.len(), |i| after_scheme + i);
    if end < url.len() {
        format!("{}/<redacted>", &url[..end])
    } else {
        url.to_owned()
    }
}

/// An HTTP MCP route the daemon serves for this session.
#[derive(Clone, PartialEq, Eq)]
pub struct McpHttpRoute {
    /// Full URL of the streamable-HTTP MCP endpoint.
    pub url: String,
    /// Per-session bearer token (identity).
    pub bearer: String,
}

impl fmt::Debug for McpHttpRoute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpHttpRoute")
            .field("url", &redact_url(&self.url))
            .field("bearer", &"<redacted>")
            .finish()
    }
}

/// Fleet tools offered to a session, in every projection the daemon provides.
#[derive(Clone)]
pub struct InjectedTools {
    /// In-process host (for in-band projections).
    pub host: Arc<dyn ToolHost>,
    /// HTTP MCP route (for harnesses that can only reach MCP over the network).
    pub http: Option<McpHttpRoute>,
}

impl fmt::Debug for InjectedTools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<CompactString> = self.host.tools().into_iter().map(|t| t.name).collect();
        f.debug_struct("InjectedTools")
            .field("tools", &names)
            .field("http", &self.http)
            .finish()
    }
}
