//! The model behind the composer's `/` (and `$`) typeahead: pure Rust, no
//! GPUI, so every rule is a unit test.
//!
//! * [`trigger`]: finding the sigil the caret is typing after.
//! * [`rank`]: the prebuilt search index and the ranking (a port of Canopy's
//!   ranker, checked against its conformance vectors).
//! * [`menu`]: the state machine: open/closed, the listed rows, the highlight,
//!   the keys, and the edit accepting a row makes.

pub mod menu;
pub mod rank;
pub mod trigger;

pub use menu::{Body, CommandSet, Edit, Input, Key, Menu, Outcome, View};
pub use trigger::{Trigger, find_trigger};
