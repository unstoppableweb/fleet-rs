//! The device relay client: one WebSocket per identity (wire spec §1.1, §1.4, §2).
//!
//! The event stream holds 256 events, with one slot reserved per attempt for
//! `Disconnected`; full regular delivery backpressures socket reads.
//! Outbound data is capped at 64 MiB, including relay frame headers.

mod address;
mod backoff;
mod client;
pub(crate) mod control;
pub(crate) mod frames;

use std::{future::Future, sync::Arc};

use crate::device::{DeviceId, DeviceInfo};
pub use client::{RelayHandle, Reservation, connect};

/// The v2 WebSocket endpoint, replacing the token URL's whole path.
pub const CONNECT_PATH: &str = "/v2/connect";
/// The protocol selected by the relay during upgrade.
pub const SUBPROTOCOL: &str = "canopy-device-relay.v2";
/// Prefix of the offered protocol carrying the opaque token.
pub const TOKEN_SUBPROTOCOL_PREFIX: &str = "canopy-relay-token.";
/// The relay authenticates the announced device kinds.
pub const FEATURE_DEVICE_KIND: &str = "device-kind";
/// Largest relay data frame, including its 24-byte header.
pub const MAX_FRAME_BYTES: usize = 65_536;
/// The data-frame header before each payload: `[0x01][0x16][deviceId 22]`.
pub const FRAME_HEADER_BYTES: usize = 2 + DeviceId::LEN;
/// Maximum queued outbound data bytes, including relay frame headers.
pub const MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;
/// Maximum pending events before the connection stops reading.
pub const EVENT_CAPACITY: usize = 256;

/// A fresh opaque token and the relay URL returned alongside it.
#[derive(Clone)]
pub struct RelayToken {
    /// The opaque credential; never include it in diagnostics.
    pub token: zeroize::Zeroizing<String>,
    /// The destination for this token's connection attempt.
    pub relay_url: String,
}

impl std::fmt::Debug for RelayToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayToken")
            .field("token", &"[redacted]")
            .field("relay_url", &"[redacted]")
            .finish()
    }
}

/// Supplies a new token for each connection attempt.
pub trait TokenSource: Send + Sync + 'static {
    /// Mints a fresh token and its associated relay URL.
    fn mint(&self) -> impl Future<Output = Result<RelayToken, RelayError>> + Send;
}

/// Connection identity, TLS trust and address policy supplied by the caller.
#[derive(Debug)]
pub struct RelayOptions {
    /// TLS trust and cryptographic provider for secure relay connections.
    pub tls: Arc<rustls::ClientConfig>,
    /// The Canopy origin is loopback (development, tests): a loopback relay
    /// is also allowed, with `ws` or `wss`. Public relays keep the `wss` rule.
    pub allow_loopback: bool,
    /// Device announced in the first hello message.
    pub device: DeviceInfo,
}

/// Observable connection state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayStatus {
    /// Minting, connecting, or waiting to retry.
    Connecting,
    /// Hello was accepted and data can be queued.
    Connected,
    /// At least five successive attempts failed.
    Unavailable,
    /// Another socket uses this identity or the account device limit was hit.
    Contested,
    /// Shut down; no automatic reconnect remains.
    Stopped,
}

/// Events delivered in wire order; disconnection makes every peer offline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayEvent {
    /// Hello succeeded and the initial peer map and features arrived.
    Ready {
        /// The identity accepted by the relay.
        device_id: DeviceId,
        /// Capabilities advertised by the relay.
        features: Vec<String>,
        /// Other valid registered devices on the account.
        peers: Vec<DeviceInfo>,
    },
    /// A peer appeared or updated its metadata.
    PeerOnline(DeviceInfo),
    /// A peer disconnected.
    PeerOffline(DeviceId),
    /// The relay could not deliver data; the peer is considered offline.
    Undeliverable(DeviceId),
    /// An opaque payload, addressed by its source identity.
    Data {
        /// Source device, rewritten by the relay.
        from: DeviceId,
        /// Unmodified opaque session data.
        payload: Vec<u8>,
    },
    /// Every peer is offline and every session must end.
    Disconnected(DisconnectReason),
}

/// Why a relay attempt or established socket ended, without secret details.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DisconnectReason {
    /// A newer connection took over this identity.
    #[error("another process uses this identity")]
    Replaced,
    /// The account has too many registered devices.
    #[error("the account has too many connected devices")]
    TooManyDevices,
    /// The token does not authorize this device.
    #[error("the relay rejected this device's authorization")]
    Unauthorized,
    /// WebSocket upgrade was refused with this HTTP status.
    #[error("the relay refused the upgrade (HTTP {0})")]
    UpgradeRefused(u16),
    /// The ready deadline, including token, TCP, TLS and upgrade, expired.
    #[error("the relay did not become ready in time")]
    ReadyTimeout,
    /// No inbound text or binary message arrived for thirty seconds.
    #[error("the relay was silent for thirty seconds")]
    Silence,
    /// The destination failed the address policy.
    #[error("the relay address is not allowed")]
    AddressPolicy,
    /// A fresh token could not be obtained.
    #[error("could not obtain a relay token")]
    Token,
    /// The relay closed the connection because it is shutting down.
    #[error("the relay is shutting down")]
    RelayShuttingDown,
    /// A transport operation failed or the socket closed.
    #[error("the relay connection closed")]
    Network,
    /// A required wire contract, including subprotocol selection, failed.
    #[error("the relay protocol is invalid")]
    Protocol,
    /// The caller explicitly requested a new connection.
    #[error("relay reconnect requested")]
    Reconnect,
    /// The caller shut down the relay.
    #[error("relay shut down")]
    Shutdown,
}

/// A token-source or relay setup failure; never stores credentials or URLs.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RelayError {
    /// Could not mint a token.
    #[error("could not obtain a relay token")]
    Token,
    /// The destination violates the relay address policy.
    #[error("the relay address is not allowed")]
    AddressPolicy,
    /// DNS, TCP, TLS or WebSocket failed.
    #[error("relay network operation failed")]
    Network,
    /// Required wire fields or protocol selection were invalid.
    #[error("invalid relay protocol")]
    Protocol,
}

/// An immediate, nonblocking failure to enqueue a relay data frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RelaySendError {
    /// Hello has not succeeded or the connection is gone.
    #[error("the relay is not connected")]
    NotConnected,
    /// This frame would exceed the 64 MiB outbound budget.
    #[error("the relay outbound byte queue is full")]
    QueueFull,
    /// The payload is shorter than 16 bytes or the frame exceeds 65,536 bytes.
    #[error("invalid relay data frame size")]
    InvalidFrame,
}
