//! Canopy's direct remote-control protocol at the transport level, byte for
//! byte.
//!
//! The layers, from the socket up:
//! - [`relay`]: one WebSocket to Canopy's device relay per identity, its
//!   control frames and data frames;
//! - [`envelope`], [`handshake`], [`channel`]: the signed X25519 handshake and
//!   the AES-256-GCM channel of one session;
//! - [`manager`]: sessions keyed by (peer, session id), admission and aborts;
//! - [`message`], [`codec`]: V8 serialization, raw DEFLATE and fragments;
//! - [`rpc`], [`session`]: requests, events, keepalive and `session.hello`;
//! - [`identity`], [`device`], [`pairing`]: keys, device ids, pairing links;
//! - [`budget`]: the decoded-memory budgets a peer's messages are charged to.
//!
//! It knows no fleet type and no Canopy channel, and depends on no other fleet
//! crate: the caller passes in the rustls config, the relay URL and the token.

pub mod b64;
pub mod budget;
pub mod channel;
pub mod codec;
pub mod delegation;
pub mod device;
pub mod envelope;
pub mod handshake;
pub mod identity;
pub mod manager;
pub mod message;
pub mod pairing;
pub mod relay;
pub mod rpc;
pub mod session;
#[cfg(feature = "testing")]
pub mod testing;

pub use device::{DeviceId, DeviceInfo, DeviceKind, Platform, PublicKey};
pub use identity::Identity;

/// Any error this crate returns, for callers that do not need the layer.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Loading or using the identity key.
    #[error(transparent)]
    Identity(#[from] identity::IdentityError),
    /// V8 serialization.
    #[error(transparent)]
    Codec(#[from] codec::CodecError),
    /// Message framing.
    #[error(transparent)]
    Message(#[from] message::MessageError),
    /// The handshake.
    #[error(transparent)]
    Handshake(#[from] handshake::HandshakeError),
    /// The secure channel.
    #[error(transparent)]
    Channel(#[from] channel::ChannelError),
    /// Pairing links and secrets.
    #[error(transparent)]
    Pairing(#[from] pairing::PairingError),
    /// The relay connection.
    #[error(transparent)]
    Relay(#[from] relay::RelayError),
    /// An RPC request.
    #[error(transparent)]
    Rpc(#[from] rpc::RpcError),
    /// Opening a session as the initiator.
    #[error(transparent)]
    Connect(#[from] manager::ConnectError),
}
