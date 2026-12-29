//! Readers for other tools' data, as importable items.
//!
//! "Import from Canopy" (and whatever comes after it) is split in three:
//!
//! 1. **Sources** (this crate). An [`ImportSource`] finds a tool's data roots
//!    on the machine and reads one root into [`SourceItem`]s. Each item has
//!    what an interface shows and an [`Intent`], what fleet has to do to bring
//!    it in: add a repository, ingest a plugin, wrap skills, add a managed MCP
//!    server, or migrate an earlier MCP wrapper. Readers are synchronous,
//!    read-only, never run git and never hand out a secret.
//! 2. **The plan** (`fleet-daemon::import`). The daemon compares the items
//!    with what fleet already has (projects, plugin catalog) and answers a
//!    plan: every item with a state, facts and notes.
//! 3. **Apply** (`fleet-daemon::import`). The daemon executes the intents of
//!    the items the user selected, one at a time and each on its own, through
//!    the services interfaces already use. Managed MCP imports carry unset
//!    secret slots; wrapper migrations accept only whole-value environment
//!    references from fleet's own staging area.
//!
//! A new source is a new [`ImportSource`] and an arm in [`source_for`]; a new
//! kind of item (sessions, endpoints) is a new [`Intent`] variant, a new
//! [`fleet_core::import::ImportItemKind`] and one executor arm in the daemon.
//!
//! This crate reads real files on the user's disk but is written for tests to
//! point it at synthetic data roots: nothing here consults the process
//! environment except [`DetectEnv::from_process`].

pub mod canopy;
pub mod source;

pub use canopy::CanopySource;
#[cfg(windows)]
pub use canopy::{
    GitConfigCheck, WINDOWS_GIT_ALTERNATES_ERROR, WINDOWS_GIT_CONFIG_ERROR,
    WINDOWS_GIT_NO_ANSWER_ERROR, validate_git_config_list, verify_windows_git_entry_with,
    windows_checkout_refusal,
};
pub use source::{
    DetectEnv, GitOrigin, ImportSource, Intent, MarketplaceIntent, McpIntent, McpSpec,
    PluginIntent, ProjectIntent, ScanError, SkillIntent, SourceItem, SourceScan, WorktreeIntent,
    WorktreeLabels, is_valid_local_root, slugify,
};

use fleet_core::import::ImportSourceKind;

/// The reader for `kind`, if this build has one.
#[must_use]
pub fn source_for(kind: ImportSourceKind) -> Option<&'static dyn ImportSource> {
    static CANOPY: CanopySource = CanopySource;
    match kind {
        ImportSourceKind::Canopy => Some(&CANOPY),
        ImportSourceKind::Unknown => None,
    }
}

/// Every reader this build has.
#[must_use]
pub fn all_sources() -> Vec<&'static dyn ImportSource> {
    [ImportSourceKind::Canopy]
        .into_iter()
        .filter_map(source_for)
        .collect()
}
