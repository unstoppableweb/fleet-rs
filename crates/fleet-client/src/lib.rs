//! Rust client for `fleetd`: discovery, auth, requests, resumable
//! subscriptions.
//!
//! Every fleet interface (CLI, GUI, stdio MCP) is a thin client of the
//! daemon, and this crate is what they share.
//!
//! ```no_run
//! # async fn demo() -> Result<(), fleet_client::ClientError> {
//! use fleet_client::{Client, Paths, SpawnOptions};
//! use fleet_protocol::{PageRequest, SubscriptionFilter};
//!
//! let paths = Paths::resolve(None); // $FLEET_HOME or ~/.fleet
//! let client = Client::connect_or_spawn(&paths, &SpawnOptions::default()).await?;
//!
//! client.ping().await?;
//! let projects = client.list_projects(PageRequest::default()).await?;
//!
//! let mut events = client
//!     .subscribe(SubscriptionFilter::default(), None)
//!     .await?;
//! while let Some(item) = events.next().await {
//!     println!("{item:?}");
//! }
//! # Ok(()) }
//! ```
//!
//! # Connection model
//!
//! [`Client`] is a cheap, `Send + Sync`, cloneable handle. Behind it, one
//! connection runs a writer task (bounded queue, coalesced writes, a
//! `LeaseRenew` every 15 s of silence) and a reader task that demultiplexes
//! responses (by request id, to oneshots), events and deltas (to bounded
//! per-subscription queues) and `Goodbye`. Requests are concurrent; a
//! disconnect fails every pending request with
//! [`ClientError::Disconnected`]. Methods the daemon's manifest lacks fail
//! locally with [`ClientError::Unsupported`].
//!
//! # Spawning
//!
//! [`Client::connect_or_spawn`] starts `fleetd --home <home>` detached when
//! nothing answers, guarded by an advisory lock so that any number of
//! concurrent callers start one daemon; see [`spawn`]. The binary is
//! [`resolve_fleetd`]'d: explicit option, `$FLEETD_BIN`, sibling of the
//! current executable, `PATH`.
//!
//! # Subscriptions
//!
//! [`Client::subscribe`] returns a [`Subscription`] (a `Stream`) that tracks
//! the last durable cursor and unsubscribes on drop. [`ResumableSubscription`]
//! reconnects with backoff and resubscribes from that cursor; when the daemon
//! cannot resume it delivers [`SubscriptionItem::SnapshotRequired`] *after*
//! the new subscription is live, so "subscribe, then re-list" never misses a
//! change. An event that cannot be decoded (a newer daemon) is reported the
//! same way instead of killing the connection.
//!
//! # Back-pressure
//!
//! Everything is bounded. A subscriber that stops reading is cut off with
//! `SnapshotRequired(Lagged)` instead of growing a queue, and delta batches
//! (lossy by contract) are dropped first.

#![cfg_attr(
    windows,
    expect(
        unsafe_code,
        reason = "Windows process liveness wait requires Win32 FFI"
    )
)]

pub mod spawn;
pub mod when;

mod client;
mod conn;
mod error;
mod field;
mod import;
mod methods;
mod options;
mod paths;
mod process;
mod resumable;
mod subscription;
mod transcript;
mod view;

#[cfg(test)]
mod tests;

/// How long `fleet daemon restart` waits for the old daemon to exit. The stop of
/// `fleetd` checks at build time that its fixed limits stay below it.
pub const DAEMON_EXIT_WAIT_SECS: u64 = 90;

pub use client::{Client, Connector, OpenOptions, detach_spawned_daemon, targets_session_home};
pub use error::{ClientError, DisconnectReason, Result, SpawnError};
pub use field::FieldText;
pub use fleet_core::build_id::BuildMatch;
pub use methods::{
    AddProject, CompactResult, CompactStarted, CreateWorktree, ReuseWorktree, TurnSubmission,
    UpdateWorktreeGroup,
};
pub use options::{ConnectOptions, SpawnOptions};
pub use paths::{Discovery, FLEET_HOME_ENV, Paths};
#[cfg(windows)]
pub use paths::{WindowsDaemonIdentity, WindowsStartupState};
pub use resumable::{ResumableSubscription, ResumeOptions};
pub use spawn::{ConnectSpawnStatus, FLEETD_BIN_ENV, resolve_fleetd};
pub use subscription::{Subscription, SubscriptionItem};
pub use transcript::{DEFAULT_WINDOW, LiveText, TranscriptChange, TranscriptModel};
pub use view::OpenedSession;
