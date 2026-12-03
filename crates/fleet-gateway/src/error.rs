//! Errors returned by the gateway's setup and registration APIs.
//!
//! Request-time failures never surface as Rust errors; they become HTTP
//! responses with a JSON body (see [`crate::proxy`]).

use std::io;
use std::net::SocketAddr;

/// Gateway setup / registration failure. Messages never contain credentials.
#[derive(Debug, thiserror::Error)]
pub enum GatewayError {
    /// A non-loopback bind address was requested without opting in.
    #[error("refusing to bind non-loopback address {0} (set `allow_non_loopback` to override)")]
    NonLoopbackBind(SocketAddr),
    /// The listener could not be bound.
    #[error("failed to bind gateway listener on {addr}")]
    Bind {
        /// Requested address.
        addr: SocketAddr,
        /// Underlying error.
        #[source]
        source: io::Error,
    },
    /// The upstream base URL of a route is unusable.
    #[error("invalid upstream base URL: {0}")]
    InvalidUpstream(&'static str),
    /// A plain-`http` upstream on a non-loopback host without opting in.
    #[error(
        "refusing plain-http upstream on a non-loopback host (set `allow_insecure_upstream` to override)"
    )]
    InsecureUpstream,
    /// A configured header name or value is not valid HTTP.
    #[error("invalid header `{name}`")]
    InvalidHeader {
        /// Header name (values are never echoed).
        name: String,
    },
    /// TLS client configuration failed (bad extra root certificate, no crypto
    /// provider).
    #[error("TLS configuration error: {0}")]
    Tls(String),
}

/// Result alias for gateway setup APIs.
pub type Result<T, E = GatewayError> = std::result::Result<T, E>;
