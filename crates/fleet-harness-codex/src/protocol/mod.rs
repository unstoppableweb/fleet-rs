//! Hand-written serde types for the subset of the `codex app-server` protocol
//! this adapter uses, pinned to codex-cli 0.164.0.
//!
//! - [`envelope`]: JSON-RPC-lite framing (no `"jsonrpc"` member).
//! - [`methods`]: method-name constants and the exhaustive notification table.
//! - [`requests`]: client request params / responses.
//! - [`notifications`], [`items`]: server notifications and `ThreadItem`.
//! - [`server_requests`]: approvals, questions and dynamic tool calls.
//!
//! Decoding is lenient everywhere: unknown fields are ignored, unknown
//! notification methods become [`Notification::Unknown`].

pub mod envelope;
pub mod items;
pub mod methods;
pub mod notifications;
pub mod requests;
pub mod server_requests;

pub use envelope::{Frame, FrameError, RequestId, RpcError, parse_frame};
pub use items::{ItemStatus, ThreadItem};
pub use methods::{NotificationClass, classify_notification};
pub use notifications::{Notification, decode as decode_notification};
pub use requests::{
    ApprovalPolicy, SandboxMode, SandboxPolicy, ThreadConfig, ThreadForkParams, ThreadResumeParams,
    ThreadStartParams, TurnStatus,
};
pub use server_requests::ServerRequest;
