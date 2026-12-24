//! Configuration shared by the stdio and HTTP servers.

use std::time::Duration;

use fleet_client::{Client, ConnectOptions, Paths, SpawnOptions};
use fleet_protocol::ClientKind;

/// Size and time bounds applied to every tool result. Nothing a tool returns
/// is unbounded: lists are paged, text is truncated with a note.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Page size when the caller gives none.
    pub default_page: u32,
    /// Largest page a caller may ask for.
    pub max_page: u32,
    /// Most characters of one transcript item's text (callers may lower it
    /// per call, or raise it up to [`Limits::max_item_chars_cap`]).
    pub max_item_chars: usize,
    /// Hard ceiling for a caller-supplied `max_chars`.
    pub max_item_chars_cap: usize,
    /// Rough byte budget for one transcript page; per-item text shrinks so
    /// that a full page fits.
    pub transcript_budget: usize,
    /// Most characters of a final assistant reply returned by a waiting tool.
    pub max_reply_chars: usize,
    /// Most characters of one tool-call output / approval input preview.
    pub max_preview_chars: usize,
    /// `timeout_s` when a waiting tool is given none.
    pub default_wait: Duration,
    /// Largest `timeout_s` a caller may ask for.
    pub max_wait: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            default_page: 50,
            max_page: 200,
            max_item_chars: 2_000,
            max_item_chars_cap: 20_000,
            transcript_budget: 48 * 1024,
            max_reply_chars: 8_000,
            max_preview_chars: 600,
            default_wait: Duration::from_secs(60),
            max_wait: Duration::from_secs(600),
        }
    }
}

/// How many daemon connections one MCP server may use, and how many waiting
/// tools each carries.
///
/// A waiting tool (`fleet_session_wait`, or `send`/`approve` with `wait`)
/// holds one daemon subscription for as long as it waits, and the daemon caps
/// subscriptions per connection (256 for MCP clients by default). The server
/// therefore spreads waits over `connections` connections and queues waits
/// beyond `connections * waits_per_connection` until a slot frees (or the
/// tool's own timeout passes) instead of failing them. Keep
/// `waits_per_connection` below the daemon's cap, with headroom for the one
/// extra subscription a wait may open to re-read approvals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolOptions {
    /// Most daemon connections (opened lazily; an idle server uses one).
    pub connections: usize,
    /// Most concurrent waits per connection.
    pub waits_per_connection: usize,
}

impl Default for PoolOptions {
    fn default() -> Self {
        Self {
            connections: 4,
            waits_per_connection: 100,
        }
    }
}

/// How an MCP server reaches the daemon and how it shapes results.
///
/// ```
/// use fleet_client::Paths;
/// use fleet_mcp::McpOptions;
///
/// let opts = McpOptions::stdio(Paths::new("/tmp/fleet-home"));
/// assert!(opts.spawn.is_some()); // starts fleetd on demand
/// ```
#[derive(Debug, Clone)]
pub struct McpOptions {
    /// Data root of the daemon to talk to.
    pub paths: Paths,
    /// Connection identity, codec and timeouts.
    pub connect: ConnectOptions,
    /// How to start `fleetd` when none runs; `None` = never start one, fail
    /// the tool call instead.
    pub spawn: Option<SpawnOptions>,
    /// Result bounds.
    pub limits: Limits,
    /// Daemon connection pool.
    pub pool: PoolOptions,
    /// An already-connected client to use first (it is replaced by a fresh
    /// connection if it drops). Mainly for embedding and tests.
    pub client: Option<Client>,
}

/// Per-request client-side timeout for ordinary (non-waiting) daemon calls.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

impl McpOptions {
    fn with_kind(paths: Paths, kind: ClientKind, name: &str) -> Self {
        use fleet_protocol::handshake::feature::REPLAYED_TURN_REPLIES;
        let mut connect = ConnectOptions::new(kind, name)
            .queued_turn_replies()
            .held_turn_replies()
            .request_timeout(Some(REQUEST_TIMEOUT));
        connect.features.push(REPLAYED_TURN_REPLIES.into());
        Self {
            paths,
            connect,
            spawn: Some(SpawnOptions::default()),
            limits: Limits::default(),
            pool: PoolOptions::default(),
            client: None,
        }
    }

    /// Options for the stdio server (`fleet serve mcp`).
    #[must_use]
    pub fn stdio(paths: Paths) -> Self {
        Self::with_kind(paths, ClientKind::McpStdio, "fleet-mcp")
    }

    /// Options for the HTTP server.
    #[must_use]
    pub fn http(paths: Paths) -> Self {
        Self::with_kind(paths, ClientKind::McpHttp, "fleet-mcp-http")
    }

    /// Never start the daemon; fail tool calls when it is not running.
    #[must_use]
    pub fn without_spawn(mut self) -> Self {
        self.spawn = None;
        self
    }

    /// Sets how the daemon is started when absent.
    #[must_use]
    pub fn spawn(mut self, spawn: SpawnOptions) -> Self {
        self.spawn = Some(spawn);
        self
    }

    /// Sets the result bounds.
    #[must_use]
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Sets the connection pool bounds.
    #[must_use]
    pub fn pool(mut self, pool: PoolOptions) -> Self {
        self.pool = pool;
        self
    }

    /// Uses an existing connection first.
    #[must_use]
    pub fn client(mut self, client: Client) -> Self {
        self.client = Some(client);
        self
    }
}
