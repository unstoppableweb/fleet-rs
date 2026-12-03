//! Gateway-wide configuration.

use std::time::Duration;

/// Tunables for a [`crate::Gateway`]. `Default` is safe and sized for
/// thousands of sessions on one listener.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    /// Allow binding a non-loopback address. Off by default: the gateway holds
    /// real credentials and must not be reachable off-box.
    pub allow_non_loopback: bool,
    /// Allow routes whose upstream is plain `http://` on a non-loopback host.
    /// Off by default: the real credential would cross the network in clear
    /// text. `https://` and loopback upstreams are always allowed.
    pub allow_insecure_upstream: bool,
    /// Maximum concurrently served client connections. Further connections
    /// wait in the kernel accept backlog (bounded, no per-connection memory).
    pub max_connections: usize,
    /// Time a client has to send request headers.
    pub header_read_timeout: Duration,
    /// Time allowed to establish an upstream TCP connection.
    pub connect_timeout: Duration,
    /// Time to wait for upstream response *headers* (long: models may think
    /// for minutes before the first byte). Streaming bodies are bounded only
    /// by [`stream_idle_timeout`](Self::stream_idle_timeout).
    pub upstream_response_timeout: Duration,
    /// Gateway-wide budget, in bytes, for request bodies held in memory so a
    /// route can replay or rewrite them (`RouteSpec::retry`,
    /// `strip_cache_control`). A buffered request reserves its body size
    /// (`Content-Length`, or the per-request limit when the length is not
    /// declared) before reading it and releases it when the exchange ends.
    /// A request that cannot reserve its size **streams through** instead:
    /// one attempt, no replay (a route that must rewrite the body answers
    /// `503 gateway_busy` rather than forward it unrewritten). Capped at
    /// `u32::MAX` (4 GiB). Default 256 MiB.
    pub max_buffered_bytes: usize,
    /// Largest request body held for replay or rewrite. Larger requests stream
    /// once without replay; `strip_cache_control` routes return 413 because
    /// forwarding unsupported cache fields would break their contract.
    /// Default 8 MiB. Unknown lengths hold at most this plus one incoming frame.
    /// To buffer unknown lengths, `max_buffered_bytes` must cover this limit
    /// (four times it for rewrites); otherwise they stream once or return 503.
    pub max_request_bytes: usize,
    /// Longest time to read a request body that is being buffered; a client
    /// that stalls longer gets `408` and releases its reservation. Streamed
    /// request bodies are bounded by the upstream response timeout instead.
    pub request_body_timeout: Duration,
    /// Longest gap allowed between response-body frames after the headers
    /// arrived; when exceeded the stream is aborted (the harness sees a
    /// truncated body, not a clean end).
    pub stream_idle_timeout: Duration,
    /// How long an idle pooled upstream connection is kept.
    pub upstream_pool_idle_timeout: Duration,
    /// Idle pooled connections kept per upstream host.
    pub upstream_pool_max_idle_per_host: usize,
    /// Grace period for in-flight requests on [`crate::Gateway::shutdown`]
    /// before connections are dropped.
    pub shutdown_grace: Duration,
    /// Also trust the platform's native root store (corporate CAs), in
    /// addition to the bundled Mozilla roots. Loaded once per process, on first use.
    pub native_root_certs: bool,
    /// Extra trusted root certificates (DER) for https upstreams.
    pub extra_root_certs_der: Vec<Vec<u8>>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            allow_non_loopback: false,
            allow_insecure_upstream: false,
            max_connections: 8192,
            header_read_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            upstream_response_timeout: Duration::from_secs(600),
            max_buffered_bytes: 256 * 1024 * 1024,
            max_request_bytes: 8 * 1024 * 1024,
            request_body_timeout: Duration::from_secs(60),
            stream_idle_timeout: Duration::from_secs(600),
            upstream_pool_idle_timeout: Duration::from_secs(90),
            upstream_pool_max_idle_per_host: 64,
            shutdown_grace: Duration::from_secs(30),
            native_root_certs: true,
            extra_root_certs_der: Vec::new(),
        }
    }
}
