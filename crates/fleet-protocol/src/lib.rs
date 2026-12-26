//! Client-daemon wire protocol: frames, codecs, handshake, typed
//! requests/responses/events.
//!
//! # Wire format
//!
//! A connection carries a stream of **frames**:
//!
//! ```text
//! u32 big-endian length | u8 codec tag | payload
//! ```
//!
//! The length covers the tag and payload (never the 4 length bytes) and is
//! capped at [`MAX_FRAME_LEN`] (8 MiB) by default, and at
//! [`PRE_AUTH_MAX_FRAME_LEN`] (64 KiB) until the peer has authenticated;
//! oversized, zero, or unknown-tag frames are protocol errors, rejected before
//! any body is buffered, and an incomplete body is buffered incrementally (the
//! decoder never reserves more than 64 KiB beyond the bytes received, so a
//! 5-byte header cannot make the daemon allocate the declared length). The tag selects the payload [`Codec`]: `1` = JSON, `2` =
//! `MessagePack` with named fields. Every frame names its own codec, so the
//! framing layer is stateless; the handshake only fixes which codec each side
//! sends.
//!
//! The payload is one [`ClientMessage`] (client to daemon) or
//! [`ServerMessage`] (daemon to client), serialized as an adjacently tagged
//! enum, e.g. `{"type":"request","data":{"id":7,"body":{"method":"ping"}}}`.
//!
//! # Connection lifecycle
//!
//! 1. Client sends [`Hello`] (protocol range, codec, client info).
//! 2. Daemon replies [`Challenge`] with a random [`Nonce`].
//! 3. Client sends [`Auth`] with `HMAC-SHA256(token, nonce)` ([`auth_proof`]).
//! 4. Daemon replies [`Welcome`] (negotiated version, journal [`Epoch`], and
//!    a [`Manifest`] of the methods and events it serves).
//! 5. Client sends [`Request`]s; the daemon answers each with a [`Response`]
//!    carrying the same id, and pushes [`EventEnvelope`]s (durable, with a
//!    journal [`Cursor`]) and [`DeltaBatch`]es (lossy streaming deltas, not
//!    journaled, tied to the journal by `after`) for subscriptions.
//!    Clients renew their lease with [`ClientMessage::LeaseRenew`].
//!
//! Mutating requests can carry an idempotency key in [`Request::meta`]
//! ([`RequestMeta`]) so a retry after a lost response is executed once.
//!
//! # Compatibility policy
//!
//! One bad message must never cost a connection, so decode problems are split
//! by layer:
//!
//! - **Framing errors** (bad length, unknown codec tag, oversize) are fatal
//!   [`CodecError`]s: the byte stream can no longer be trusted.
//! - **Payload errors** in a well-formed frame are non-fatal: the typed
//!   decoder yields `Err(`[`DecodeFailure`]`)` for that frame and continues.
//!   The failure carries a [`Salvage`] (request id and method, response id,
//!   or subscription) from a lenient envelope probe. A daemon answers an
//!   undecodable request with [`DecodeFailure::error_response`] (`Unsupported`
//!   for an unknown method, `InvalidRequest` otherwise); a client that cannot
//!   decode an event skips it and treats that subscription as needing a
//!   snapshot. Before `Welcome`, any decode failure is fatal.
//!
//! Wire enums come in two kinds:
//!
//! - **Leaf unit-like enums** ([`ErrorCode`], [`SnapshotReason`],
//!   [`GoodbyeReason`], [`SessionStateKind`], [`ClientKind`]) are
//!   forward-compatible: they carry a `#[serde(other)]` fallback
//!   (`Unknown`; `Other` for `ClientKind`), so a value from a newer peer
//!   decodes and is handled generically. New variants may be added at any
//!   protocol version.
//! - **Data-carrying enums** ([`RequestBody`], `ResponseBody`, [`EventBody`],
//!   [`ClientMessage`], [`ServerMessage`], and fleet-core's `EventKind` and
//!   `ItemBody`) are **version-gated**: a variant is only ever sent at or
//!   above the protocol version that introduced it. The daemon must not send
//!   variants newer than the version negotiated in `Welcome`, and a client
//!   must not call methods missing from the [`Manifest`]. Struct fields are
//!   added as optional with `#[serde(default)]`; unknown fields are ignored.
//!
//! # Using the codecs
//!
//! [`FrameCodec`] moves raw [`Frame`]s; [`MessageCodec`] (aliased as
//! [`ClientCodec`] / [`ServerCodec`]) plugs into `tokio_util::codec::Framed`
//! and yields typed messages. [`encode_message_into`] serializes directly into
//! a `BytesMut` for the daemon's per-event hot path.

pub mod auth;
pub mod codec;
pub mod error;
pub mod event;
pub mod extension;
pub mod frame;
pub mod handshake;
pub mod message;
pub mod page;
pub mod request;
pub mod response;
pub mod routing;
pub mod version;

fn decode_mcp_payload<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(
    input: D,
) -> Result<T, D::Error> {
    T::deserialize(input).map_err(|_| serde::de::Error::custom("invalid managed MCP payload"))
}

pub use auth::{
    Nonce, Proof, auth_proof, server_remote_proof, server_session_proof, server_token_proof,
    verify_proof, verify_server_remote_proof, verify_server_session_proof,
    verify_server_token_proof,
};
pub use codec::{
    ClientCodec, CodecError, DecodeFailure, MessageCodec, Salvage, ServerCodec, encode_message_into,
};
pub use error::{ErrorCode, ProtoError};
pub use event::{
    Catalog, Cursor, DeltaBatch, DeltaEntry, Epoch, EventBody, EventEnvelope, SnapshotReason,
    SubscriptionFilter, SubscriptionId, Topics, downgrade_approvals, downgrade_items,
};
pub use frame::{
    Codec, Frame, FrameCodec, FrameError, MAX_FRAME_LEN, PRE_AUTH_MAX_FRAME_LEN, RESERVE_STEP,
};
pub use handshake::{
    Auth, Challenge, ClientInfo, ClientKind, DaemonInfo, Hello, Manifest, RemoteController,
    RemoteProof, RemoteSecret, SessionProof, Welcome,
};
pub use message::{ClientMessage, CreateSubscriptionReady, GoodbyeReason, ServerMessage};
pub use page::{DEFAULT_PAGE, MAX_PAGE, Page, PageRequest, transcript_before};
pub use request::{
    CallSessionMcpTool, CreateSession, HandoffChange, LimitChange, MAX_ATTACH_PATHS,
    MAX_BLOB_CHUNK, MAX_IDEMPOTENCY_KEY_LEN, MAX_OPEN_TAIL, MAX_REORDER_TABS, MAX_TRACE_ID_LEN,
    Request, RequestBody, RequestMeta, SessionFilter, SessionStateKind, StopScope, TurnInput,
};
pub use response::{
    AttachOutcome, AttachResult, BlobChunk, CallerKind, CallerView, ClaudeSettingSources,
    DaemonCounters, DaemonStatus, DelegationRow, EARLIER_CHILD_TEXT_BYTES, EARLIER_CHILDREN_SHOWN,
    EarlierChild, GithubAuth, GithubStatus, HarnessAgentInfo, HarnessInfo, InterruptedOutcome,
    LeftoverReason, LimitInfo, LimitOrigin, LimitsInfo, McpHttpInfo, McpReadiness, OnRestartInfo,
    ProjectAdded, RateLimit, Response, ResponseBody, ResumeOutcome, ResumeRefusal, SessionDetail,
    SessionMcpServer, SessionMcpServers, SessionMcpToolResult, SessionOpened, SessionUsage,
    SettingSourcesOrigin, SharedSessionsView, StagedAttachment, TurnUsage, UsageResumeInfo,
    WorktreeBase, WorktreeEntry, WorktreeGroupEntry, leftover_recovery,
};
pub use routing::{
    AccountProxy, AccountProxyResult, EndpointInfo, EndpointSource, EndpointTest, McpSecretSlotId,
    McpSecretValue, ProxyCheck, ProxyFailure, ProxyModel, RouteAccount, RouteAttribution,
    SessionRoute, TestFailure,
};
pub use version::{MIN_SUPPORTED, PROTOCOL_VERSION, ProtocolRange};

// Public, credential-free payloads shared by the MCP OAuth and Canopy account requests.
pub use fleet_core::canopy::{
    CanopyAccount, CanopyAccountState, CanopyEntitlements, CanopyOrgPolicies, CanopyOrganization,
    CanopyPlan, CanopyRole, CanopySignInResult, CanopySignInStarted, CanopySignOutReason,
    CanopySignedIn, CanopySignedOut, CanopyTeam, CanopyTelemetry, CanopyTelemetryScopes,
    CanopyTelemetrySyncPolicy, CanopyTrial, CanopyUsageDataPolicy, CanopyUser,
};
pub use fleet_core::mcp_servers::{
    McpAuthState, McpSignInResult, McpSignInStarted, McpSignOutResult, SignOutReason,
};
pub use fleet_core::remote::{
    RemoteControl, RemoteDevice, RemoteErrorReason, RemoteKind, RemotePairing,
    RemotePairingRequest, RemoteSession, RemoteState,
};
pub use fleet_core::{CanopySignInId, McpSignInId};
