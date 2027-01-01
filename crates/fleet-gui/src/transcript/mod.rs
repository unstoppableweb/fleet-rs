//! Transcript logic that does not touch GPUI: markdown parsing, caches, the
//! per-session slot that owns a [`TranscriptModel`](fleet_client::TranscriptModel)
//! and turns its changes into list operations, and synthetic transcripts for the
//! demo and the headless harness.
//!
//! The session view (`views::session`) is the only consumer that draws.

pub mod cache;
pub(crate) mod compaction;
pub mod markdown;
pub mod sample;
pub mod selection;
mod slot;
pub(crate) mod source;
pub mod sticky;
pub mod text;
pub mod turns;

pub(crate) use slot::limit_words;
pub use slot::{ListOp, Phase, SessionSlot, TranscriptUpdate, UsageDismissal, coalesce};
pub use turns::{Collapse, Family};
