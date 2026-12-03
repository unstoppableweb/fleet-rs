//! Loopback HTTP broker that lets harnesses use a different model API base URL
//! (corporate gateways, the CLI auth proxy) without ever seeing the real
//! credential.
//!
//! One [`Gateway`] listener serves every session. Each session gets a route
//! ([`Gateway::register`] -> [`RouteHandle`]) with an unguessable token; the
//! harness is pointed at `http://127.0.0.1:<port>/r/<token>` and sends the
//! token as its bearer. For each request the gateway:
//!
//! 1. looks the token up (unknown or dropped -> 404),
//! 2. rejects traversal and paths outside the route's [`PathPolicy`],
//! 3. drops hop-by-hop headers and the harness's own credential and session
//!    headers, then adds static headers, affinity headers
//!    (`X-Session-ID`, `X-Parent-Session-ID`; always hashed ids, never the raw
//!    fleet session ids) and the *current* credential from the route's
//!    [`CredentialSource`] (so rotation needs no respawn),
//! 4. streams the body upstream and the response back (SSE flows event by
//!    event). The one buffered case is a request a route must replay or
//!    rewrite: it reserves its size against a gateway-wide byte budget
//!    ([`GatewayConfig::max_buffered_bytes`]), and a request that cannot
//!    reserve streams through unreplayed,
//! 5. records attribution headers (e.g. `X-CPA-TRACE-ID`), metrics, and maps
//!    upstream 401/403 to the route's credential-rejected callback.
//!
//! See `docs/ARCHITECTURE.md` section 8.
//!
//! Security: loopback-only by default, the route token and credentials never
//! appear in `Debug` output, logs, or error bodies, and the route token is
//! never forwarded upstream.

mod body;
mod config;
mod credential;
mod error;
mod gateway;
mod loopback;
mod path;
mod probe;
mod proxy;
mod retry;
mod route;
mod state;
mod stats;
mod tls;

pub use config::GatewayConfig;
pub use credential::{
    Credential, CredentialLookup, CredentialSource, NoCredential, StaticCredential,
    SwappableCredential,
};
pub use error::{GatewayError, Result};
pub use gateway::Gateway;
pub use http::{HeaderName, HeaderValue};
pub use loopback::{explicit_port, loopback_address};
pub use path::PathPolicy;
pub use probe::{ProbeAnswer, ProbeError, probe_get, probe_post_json};
pub use retry::{
    CLAUDE_ALLOWED_QUERIES, CLAUDE_FORWARD_HEADERS, CODEX_FORWARD_HEADERS, RETRYABLE_STATUSES,
    RetryPolicy,
};
pub use route::{
    CredentialRejectedFn, HARNESS_SESSION_HEADERS, RequestTiming, ResponseObserverFn, RouteHandle,
    RouteSpec, validate_mcp_upstream,
};
pub use stats::{
    AttributionStat, GatewayStats, LATENCY_BOUNDS_MS, LatencyHistogram, RouteStats, StatsSnapshot,
    StatusClasses,
};
