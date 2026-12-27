//! SQLite persistence with a single group-committing writer.
//!
//! * **Writes** go through [`Store::write`] / [`Store::write_nowait`] /
//!   [`Store::try_write_nowait`] as typed [`WriteCmd`]s over a bounded queue to
//!   one dedicated writer thread, which applies everything available in one
//!   transaction (group commit) and acks each command after the commit. A
//!   failing command fails only its own ack.
//! * **Reads** run on a small pool of read-only connections via
//!   [`Store::read`] (async, `spawn_blocking`) or [`Store::read_blocking`],
//!   calling the repository functions in [`projects`], [`worktrees`],
//!   [`sessions`], [`turns`], [`items`], [`delegations`], [`operations`],
//!   [`endpoint_profiles`], [`scheduled`], [`watches`] and [`kv`].
//! * The schema is migrated forward on open (embedded steps keyed by
//!   `PRAGMA user_version`), with a `<path>.bak-v<old>` copy first; a
//!   newer-than-known file is refused with [`StoreError::SchemaTooNew`].

pub mod acp_lifecycle;
mod backup;
pub mod broker_delivery;
pub mod canopy_outbox;
mod checkpoint;
pub mod codec;
pub mod config;
mod copy;
pub mod delegations;
pub mod dispatch_repair;
pub mod endpoint_profiles;
pub mod error;
pub mod forks;
pub mod items;
pub mod kv;
mod load;
pub mod mcp_servers;
mod migrate;
pub mod operations;
mod ops;
pub mod page;
pub mod plugins;
pub mod projects;
mod readpool;
mod repo;
pub mod scheduled;
pub mod sessions;
pub mod slot_reservation;
mod store;
pub mod turns;
pub mod types;
pub mod watches;
pub mod worktree_groups;
pub mod worktrees;
mod writer;

pub use config::{StoreConfig, StoreStats};
pub use copy::Copier;
pub use error::{Result, StoreError};
pub use migrate::SCHEMA_VERSION;
pub use ops::{
    HistoryMarkerOwner, HistoryProcess, HistoryWriteFailure, TranscriptCopy, WriteCmd, WriteOutcome,
};
pub use page::{Cursor, MAX_PAGE_LIMIT, Page, Paged};
pub use rusqlite::Connection;
pub use sessions::SessionFilter;
pub use store::Store;
pub use types::{
    ItemRow, NativeConversation, NativeTurnEnd, Operation, OperationState, SelectionScope,
    SessionStateTag, TurnRecord,
};
