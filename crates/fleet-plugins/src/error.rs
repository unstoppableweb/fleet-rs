//! Error types for every layer of the crate.

use std::path::PathBuf;

use crate::layout::Layout;
use crate::root::RootId;

/// A path string is not a valid plugin-relative path.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PathError {
    /// The path is empty.
    #[error("path is empty")]
    Empty,
    /// The path starts with `/` (or a drive prefix) instead of being relative.
    #[error("path {0:?} is absolute")]
    Absolute(String),
    /// A component is `..`.
    #[error("path {0:?} contains a `..` component")]
    ParentComponent(String),
    /// A component is `.` or empty (`a//b`, trailing `/`).
    #[error("path {0:?} contains an empty or `.` component")]
    EmptyComponent(String),
    /// The path contains NUL or a backslash.
    #[error("path {0:?} contains a NUL byte or backslash")]
    ForbiddenCharacter(String),
    /// The path exceeds the length cap.
    #[error("path of {0} bytes exceeds the {1}-byte cap")]
    TooLong(usize, usize),
}

/// Reading, validating or writing a [`crate::FileMap`] failed.
#[derive(Debug, thiserror::Error)]
pub enum FileMapError {
    /// A relative path is invalid.
    #[error(transparent)]
    Path(#[from] PathError),
    /// A single file exceeds the per-file cap.
    #[error("file {path} is {size} bytes, over the {limit}-byte per-file cap")]
    FileTooLarge {
        /// Offending path.
        path: String,
        /// Observed size.
        size: u64,
        /// Configured cap.
        limit: u64,
    },
    /// The plugin as a whole exceeds the total size cap.
    #[error("plugin is {size} bytes, over the {limit}-byte per-plugin cap")]
    PluginTooLarge {
        /// Observed size.
        size: u64,
        /// Configured cap.
        limit: u64,
    },
    /// The plugin has too many files.
    #[error("plugin has {count} files, over the {limit}-file cap")]
    TooManyFiles {
        /// Observed count.
        count: usize,
        /// Configured cap.
        limit: usize,
    },
    /// The plugin directory tree has too many entries.
    #[error("plugin tree has {count} entries, over the {limit}-entry cap")]
    TooManyEntries {
        /// Observed count.
        count: usize,
        /// Configured cap.
        limit: usize,
    },
    /// The plugin directory tree exceeds the maximum nesting depth.
    #[error("plugin tree reaches depth {depth}, over the {limit}-level cap")]
    MaxDepthExceeded {
        /// Observed depth.
        depth: usize,
        /// Configured cap.
        limit: usize,
    },
    /// Two paths differ only in ASCII case and would collide on a
    /// case-insensitive filesystem, making the published tree differ from its hash.
    #[error("paths {0:?} and {1:?} differ only in case")]
    CaseCollision(String, String),
    /// A symbolic link or special file was found (never followed).
    #[error("{0} is a symlink or special file; plugins must contain regular files only")]
    NotRegular(PathBuf),
    /// A directory entry name is not valid UTF-8.
    #[error("{0} has a non-UTF-8 name")]
    NonUtf8Name(PathBuf),
    /// An I/O error.
    #[error("{op} {path}: {source}")]
    Io {
        /// What was being done.
        op: &'static str,
        /// The path involved.
        path: PathBuf,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
}

/// A [`crate::FileMap`] could not be interpreted as a plugin.
#[derive(Debug, thiserror::Error)]
pub enum PluginError {
    /// No layout marker file was found.
    #[error(
        "no plugin manifest found (expected `.claude-plugin/plugin.json`, `.codex-plugin/plugin.json` or `plugin.yaml`)"
    )]
    UnrecognizedLayout,
    /// The requested layout is not present in the file map.
    #[error("file map has no {0} manifest")]
    MissingManifest(Layout),
    /// The manifest is malformed.
    #[error("invalid {layout} manifest `{path}`: {reason}")]
    InvalidManifest {
        /// Layout being parsed.
        layout: Layout,
        /// Manifest path.
        path: &'static str,
        /// What is wrong.
        reason: String,
    },
    /// A skill directory has no `SKILL.md`.
    #[error("skill directory `{0}` has no SKILL.md")]
    MissingSkillFile(String),
    /// Two native skills have conflicting identities.
    #[error("conflicting native skill: {0:?}")]
    ConflictingNativeSkill(String),
    /// A path could not be built.
    #[error(transparent)]
    Path(#[from] PathError),
}

/// A projection between layouts failed.
#[derive(Debug, thiserror::Error)]
pub enum ProjectionError {
    /// The requested direction is not implemented (see the crate docs).
    #[error("projection {from} -> {to} is not supported: {reason}")]
    Unsupported {
        /// Source layout.
        from: Layout,
        /// Target layout.
        to: Layout,
        /// Why.
        reason: &'static str,
    },
    /// The input is not a valid plugin of the claimed layout.
    #[error(transparent)]
    Plugin(#[from] PluginError),
    /// A `{% if %}` block is malformed in `path`.
    #[error("template error in `{path}`: {reason}")]
    Template {
        /// File with the problem.
        path: String,
        /// What is wrong.
        reason: &'static str,
    },
    /// A generated path is invalid.
    #[error(transparent)]
    Path(#[from] PathError),
    /// `plugin.yaml` could not be parsed.
    #[error("invalid plugin.yaml: {0}")]
    SourceConfig(String),
    /// JSON (de)serialization of a manifest failed.
    #[error("manifest JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// An MCP reference is not valid for the Antigravity copy.
    #[error("invalid MCP file reference for Antigravity: {0}")]
    AgentsMcpPath(&'static str),
}

/// A [`crate::PluginStore`] operation failed.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// An I/O error.
    #[error("{op} {path}: {source}")]
    Io {
        /// What was being done.
        op: &'static str,
        /// The path involved.
        path: PathBuf,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
    /// The file map could not be read or validated.
    #[error(transparent)]
    FileMap(#[from] FileMapError),
    /// The content is not a recognizable plugin.
    #[error(transparent)]
    Plugin(#[from] PluginError),
    /// The root is not in the store.
    #[error("root {0} is not in the store")]
    RootMissing(RootId),
    /// A root on disk does not hash to its directory name.
    #[error("root {id} is corrupt: on-disk content hashes to {actual}")]
    Corrupt {
        /// Expected id.
        id: RootId,
        /// Hash of what is on disk.
        actual: RootId,
    },
    /// A pin owner string is empty or too long.
    #[error("pin owner must be 1..=256 bytes")]
    InvalidOwner,
    /// A root id string is not 64 hex digits.
    #[error("invalid root id {0:?}")]
    InvalidRootId(String),
}

/// An injection plan cannot be built.
#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    /// The harness has no way to load plugins in this configuration.
    #[error("plugin injection is unsupported for {harness}: {reason}")]
    Unsupported {
        /// Harness name.
        harness: &'static str,
        /// Why.
        reason: &'static str,
    },
    /// A selected root does not carry the layout the harness needs.
    #[error("root {id} has layouts [{has}] but {harness} needs {needs}; project it first")]
    WrongLayout {
        /// Offending root.
        id: RootId,
        /// Harness name.
        harness: &'static str,
        /// Layout required.
        needs: Layout,
        /// Layouts present.
        has: String,
    },
    /// The root is absent from the store.
    #[error("root {0} is not in the store")]
    RootMissing(RootId),
}
