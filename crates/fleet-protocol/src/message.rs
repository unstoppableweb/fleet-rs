//! Top-level messages exchanged on a connection.

use fleet_core::SessionId;
use serde::{Deserialize, Serialize};

use crate::event::{Cursor, DeltaBatch, EventEnvelope, SubscriptionId};
use crate::handshake::{Auth, Challenge, Hello, Welcome};
use crate::request::Request;
use crate::response::Response;

/// Why the daemon is closing a connection.
///
/// Forward-compatible: unknown reasons decode as [`GoodbyeReason::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoodbyeReason {
    /// The daemon is shutting down.
    Shutdown,
    /// The client's lease expired without a renewal.
    LeaseExpired,
    /// No protocol version in common.
    VersionMismatch,
    /// Authentication failed.
    Unauthorized,
    /// The peer sent something the protocol does not allow.
    ProtocolViolation,
    /// Evicted for not draining its outbound queue.
    SlowConsumer,
    /// The daemon can place this client anew: connect again.
    Reconnect,
    /// A reason newer than this build.
    #[serde(other)]
    Unknown,
}

/// Client to daemon.
///
/// Wire shape: `{"type": "request", "data": {..}}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant, reason = "boxing allocates per request")]
pub enum ClientMessage {
    /// Opens the handshake.
    Hello(Hello),
    /// Answers the daemon's challenge.
    Auth(Auth),
    /// A method call.
    Request(Request),
    /// Renews the client liveness lease (every 15 s; TTL 60 s).
    LeaseRenew,
    /// Orderly disconnect.
    Goodbye,
}

/// Daemon to client.
///
/// Wire shape: `{"type": "response", "data": {..}}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum ServerMessage {
    /// Asks the client to prove it holds the token.
    Challenge(Challenge),
    /// Handshake complete.
    Welcome(Welcome),
    /// Answer to a [`Request`].
    Response(Response),
    /// A subscribed create can stream events before its final response.
    CreateSubscriptionReady(CreateSubscriptionReady),
    /// A pushed durable subscription event.
    Event(EventEnvelope),
    /// Streaming deltas (lossy, not journaled); see [`DeltaBatch`].
    Deltas(DeltaBatch),
    /// The daemon is closing the connection.
    Goodbye {
        /// Why.
        reason: GoodbyeReason,
    },
}

/// The live subscription for a create request that has not finished yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateSubscriptionReady {
    /// Id of the pending create request on this connection.
    pub request: u64,
    /// The daemon-minted session id this subscription covers.
    pub session: SessionId,
    /// Handle used in events and `unsubscribe`.
    pub sub: SubscriptionId,
    /// Journal position at subscription time.
    pub cursor: Cursor,
}
