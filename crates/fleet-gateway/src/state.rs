//! State shared by the accept loop, request handlers, and route handles.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use tokio::sync::Semaphore;

use dashmap::DashMap;
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;

use crate::body::ReqBody;
use crate::config::GatewayConfig;
use crate::route::RouteInner;
use crate::stats::Stats;

/// The one shared upstream client: pooled keep-alive connections, TLS via
/// rustls.
pub(crate) type UpstreamClient = Client<HttpsConnector<crate::loopback::PinnedHttp>, ReqBody>;

pub(crate) struct Shared {
    /// Full route token -> route. Lookup hashes the whole token with a
    /// per-process random `SipHash` key and compares only on a full-hash match,
    /// so response timing does not reveal how much of a guessed token is
    /// right.
    pub(crate) routes: DashMap<Box<str>, Arc<RouteInner>>,
    pub(crate) stats: Arc<Stats>,
    pub(crate) client: UpstreamClient,
    pub(crate) config: GatewayConfig,
    /// Authorities accepted by the MCP route guard. Routes advertise the
    /// numeric loopback address; `localhost` with the same port is also valid.
    pub(crate) gateway_authority: String,
    pub(crate) gateway_localhost_authority: String,
    pub(crate) connections_accepted: AtomicU64,
    pub(crate) connections_active: AtomicU64,
    pub(crate) unmatched: AtomicU64,
    /// Request-body memory budget: one permit per byte
    /// ([`GatewayConfig::max_buffered_bytes`]).
    pub(crate) buffer_budget: Arc<Semaphore>,
    /// Requests streamed without replay (budget spent or per-request limit exceeded).
    pub(crate) unbuffered: AtomicU64,
}
