//! Importing from another tool ("Import from Canopy"): sources, installs,
//! plans and reports.
//!
//! The flow is *detect* (which data roots of a source exist on this machine),
//! *scan* (read one root into a plan: a list of [`ImportItem`]s, each with a
//! kind, a state against what fleet already has, display facts and notes) and
//! *apply* (import the items the user selected, answering one
//! [`ImportItemResult`] each). Nothing here touches the disk; the readers are
//! in `fleet-import` and the service in `fleet-daemon`.
//!
//! Wire stability: plans and reports travel in version-gated response
//! variants, but the types inside them are meant to outlive the first source.
//! Every enum a newer daemon could extend (sources, item kinds, states,
//! outcomes) has an `#[serde(other)]` fallback, and every struct field added
//! later must be optional with `#[serde(default)]`.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

/// Most items one `apply_import` request may name.
pub const MAX_IMPORT_ITEMS: usize = 512;

/// Most items a plan carries; a source with more reports the rest in a note.
pub const MAX_PLAN_ITEMS: usize = 4096;

/// Longest accepted [`ImportItemId`], in bytes.
pub const MAX_ITEM_ID_LEN: usize = 256;

/// A tool fleet can import from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportSourceKind {
    /// The Canopy desktop app (and its CLI): `~/.canopy` and its variants.
    Canopy,
    /// A source newer than this build.
    #[serde(other)]
    Unknown,
}

impl ImportSourceKind {
    /// The wire / CLI name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Canopy => "canopy",
            Self::Unknown => "unknown",
        }
    }

    /// Human-readable name.
    #[must_use]
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Canopy => "Canopy",
            Self::Unknown => "Unknown source",
        }
    }
}

impl fmt::Display for ImportSourceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `canopy` is the only source name this build knows.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown import source `{0}` (expected `canopy`)")]
pub struct ImportSourceParseError(pub String);

impl FromStr for ImportSourceKind {
    type Err = ImportSourceParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "canopy" => Ok(Self::Canopy),
            other => Err(ImportSourceParseError(other.to_owned())),
        }
    }
}

/// What kind of thing an item is. The set is open: new kinds (sessions,
/// endpoints, ...) are added here and decode as [`ImportItemKind::Other`] in
/// older clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportItemKind {
    /// A code project (a git repository fleet will manage).
    Project,
    /// A plugin marketplace (a git repository of plugins).
    Marketplace,
    /// One plugin.
    Plugin,
    /// One standalone skill.
    Skill,
    /// One MCP server (configuration).
    McpServer,
    /// An importer-owned MCP wrapper to replace with a managed server.
    McpMigration,
    /// A kind newer than this build.
    #[serde(other)]
    Other,
}

impl ImportItemKind {
    /// The wire / CLI name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Project => "project",
            Self::Marketplace => "marketplace",
            Self::Plugin => "plugin",
            Self::Skill => "skill",
            Self::McpServer => "mcp_server",
            Self::McpMigration => "mcp_migration",
            Self::Other => "other",
        }
    }

    /// Singular label for interfaces.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Project => "Project",
            Self::Marketplace => "Marketplace",
            Self::Plugin => "Plugin",
            Self::Skill => "Skill",
            Self::McpServer => "MCP server",
            Self::McpMigration => "MCP migration",
            Self::Other => "Item",
        }
    }
}

impl fmt::Display for ImportItemKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Stable identity of an item inside one source root, chosen by the source
/// reader from the source's own ids (never from paths or display names), so
/// the same item has the same id on every scan and a client can select by id
/// across a rescan.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ImportItemId(CompactString);

impl ImportItemId {
    /// Wraps an id. Not validated; see [`Self::is_valid`].
    #[must_use]
    pub fn new(id: impl Into<CompactString>) -> Self {
        Self(id.into())
    }

    /// The id text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the id is non-empty, bounded and free of control characters
    /// (what the daemon accepts from a client).
    #[must_use]
    pub fn is_valid(&self) -> bool {
        !self.0.is_empty()
            && self.0.len() <= MAX_ITEM_ID_LEN
            && !self.0.chars().any(char::is_control)
    }
}

impl fmt::Display for ImportItemId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for ImportItemId {
    fn from(s: &str) -> Self {
        Self::new(s)
    }
}

/// What fleet already has for an item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportState {
    /// Not in fleet; can be imported.
    #[default]
    New,
    /// Already in fleet (imported earlier, or added by hand); importing again
    /// changes nothing.
    AlreadyImported,
    /// Something else in fleet is in the way (a different plugin with the
    /// same name); the reason says what.
    Conflict,
    /// Cannot be imported from here (checkout gone, no portable source); the
    /// reason says why.
    Unavailable,
    /// A state newer than this build: treat as not importable.
    #[serde(other)]
    Unknown,
}

impl ImportState {
    /// Whether an import would do something.
    #[must_use]
    pub const fn is_importable(self) -> bool {
        matches!(self, Self::New)
    }

    /// The wire / CLI name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::New => "new",
            Self::AlreadyImported => "already_imported",
            Self::Conflict => "conflict",
            Self::Unavailable => "unavailable",
            Self::Unknown => "unknown",
        }
    }
}

/// How serious a note is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoteLevel {
    /// Worth knowing.
    #[default]
    Info,
    /// The user has something to do or decide (a value was withheld, sign-in
    /// is needed).
    Warning,
    /// A level newer than this build; shown as information.
    #[serde(other)]
    Unknown,
}

/// A line of context on an item, an install or a result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportNote {
    /// Severity.
    #[serde(default)]
    pub level: NoteLevel,
    /// The text. Never carries a secret value; names the variable instead.
    pub text: String,
}

impl ImportNote {
    /// An informational note.
    #[must_use]
    pub fn info(text: impl Into<String>) -> Self {
        Self {
            level: NoteLevel::Info,
            text: text.into(),
        }
    }

    /// A warning.
    #[must_use]
    pub fn warning(text: impl Into<String>) -> Self {
        Self {
            level: NoteLevel::Warning,
            text: text.into(),
        }
    }
}

/// One labelled fact shown with an item (`Repository`, `Remote`, `Source`,
/// `Format`, ...), in display order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportFact {
    /// Short label.
    pub label: CompactString,
    /// Value (a path, URL or count). Never a secret.
    pub value: String,
}

impl ImportFact {
    /// A fact.
    #[must_use]
    pub fn new(label: impl Into<CompactString>, value: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            value: value.into(),
        }
    }
}

/// One importable thing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportItem {
    /// Stable id within the source root.
    pub id: ImportItemId,
    /// What it is.
    pub kind: ImportItemKind,
    /// Display name.
    pub name: String,
    /// Grouping label (the project a repository came from, a skill source),
    /// shown as a subheading.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// What fleet already has.
    #[serde(default)]
    pub state: ImportState,
    /// Why the state is not [`ImportState::New`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// What this item is in fleet (project slug, plugin name) when it already
    /// exists there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fleet_ref: Option<String>,
    /// Whether interfaces should pre-select it.
    #[serde(default)]
    pub selected: bool,
    /// Display facts (paths, remotes, sources, formats).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub facts: Vec<ImportFact>,
    /// Things the user should know before importing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<ImportNote>,
    /// Projects: existing worktrees of the repository that could be attached
    /// after the import (0 for everything else).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub worktrees: u32,
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
const fn is_zero(n: &u32) -> bool {
    *n == 0
}

impl ImportItem {
    /// The first value of the fact called `label`.
    #[must_use]
    pub fn fact(&self, label: &str) -> Option<&str> {
        self.facts
            .iter()
            .find(|f| f.label == label)
            .map(|f| f.value.as_str())
    }

    /// Whether the item has a warning note.
    #[must_use]
    pub fn has_warning(&self) -> bool {
        self.notes.iter().any(|n| n.level == NoteLevel::Warning)
    }
}

/// How many items of each kind a root holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ImportCounts {
    /// Code projects.
    pub projects: u32,
    /// Plugin marketplaces.
    pub marketplaces: u32,
    /// Plugins.
    pub plugins: u32,
    /// Standalone skills.
    pub skills: u32,
    /// MCP servers.
    pub mcp_servers: u32,
}

impl ImportCounts {
    /// Sum over all kinds.
    #[must_use]
    pub const fn total(&self) -> u32 {
        self.projects + self.marketplaces + self.plugins + self.skills + self.mcp_servers
    }

    /// Counts a kind (saturating).
    pub const fn add(&mut self, kind: ImportItemKind) {
        let slot = match kind {
            ImportItemKind::Project => &mut self.projects,
            ImportItemKind::Marketplace => &mut self.marketplaces,
            ImportItemKind::Plugin => &mut self.plugins,
            ImportItemKind::Skill => &mut self.skills,
            ImportItemKind::McpServer => &mut self.mcp_servers,
            ImportItemKind::McpMigration | ImportItemKind::Other => return,
        };
        *slot = slot.saturating_add(1);
    }
}

/// A data root of a source found on this machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportInstall {
    /// Which tool.
    pub source: ImportSourceKind,
    /// The data root (an absolute path), the argument of `scan_import`.
    pub root: PathBuf,
    /// Display label, e.g. `Canopy`, `Canopy (dev)`.
    pub label: String,
    /// What the root holds. From a cheap look at index files at detect time;
    /// exact after a scan.
    #[serde(default)]
    pub counts: ImportCounts,
    /// Problems found while looking (unsupported format versions, legacy
    /// layout).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<ImportNote>,
}

/// The result of scanning one root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportPlan {
    /// Which tool.
    pub source: ImportSourceKind,
    /// The root that was read, with exact counts.
    pub install: ImportInstall,
    /// Importable things, in display order (grouped by kind, then name).
    pub items: Vec<ImportItem>,
    /// Problems that apply to the scan as a whole (a file that could not be
    /// read, a format version this build does not know).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<ImportNote>,
    /// Items beyond [`MAX_PLAN_ITEMS`] that were left out.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub truncated: u32,
}

impl ImportPlan {
    /// Items of one kind.
    pub fn of_kind(&self, kind: ImportItemKind) -> impl Iterator<Item = &ImportItem> {
        self.items.iter().filter(move |i| i.kind == kind)
    }

    /// The item with `id`.
    #[must_use]
    pub fn item(&self, id: &ImportItemId) -> Option<&ImportItem> {
        self.items.iter().find(|i| &i.id == id)
    }
}

/// Switches for `apply_import`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ImportOptions {
    /// After importing a project, attach its existing worktrees (the ones the
    /// source knows about) through the attached-worktree flow. Never scans
    /// the user's repository.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub attach_worktrees: bool,
    /// Report what would happen and change nothing.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
}

/// What happened to one item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportOutcome {
    /// Imported.
    Imported,
    /// Dry run: it would be imported.
    WouldImport,
    /// Already in fleet; nothing changed.
    AlreadyImported,
    /// Not attempted: unavailable, in conflict, or no longer in the source.
    Skipped,
    /// Attempted and failed; the message says why. Safe to retry.
    Failed,
    /// An outcome newer than this build: treat as failed.
    #[serde(other)]
    Unknown,
}

impl ImportOutcome {
    /// Whether the item is in fleet afterwards (or already was).
    #[must_use]
    pub const fn is_ok(self) -> bool {
        matches!(self, Self::Imported | Self::AlreadyImported)
    }

    /// The wire / CLI name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Imported => "imported",
            Self::WouldImport => "would_import",
            Self::AlreadyImported => "already_imported",
            Self::Skipped => "skipped",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

/// What happened to a project's worktrees.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ImportWorktrees {
    /// Worktrees the source knew about.
    pub found: u32,
    /// Newly attached.
    pub attached: u32,
    /// Already tracked.
    pub already: u32,
    /// Refused (the message of the first is in the item's notes).
    pub failed: u32,
}

/// The outcome for one requested item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportItemResult {
    /// The item.
    pub id: ImportItemId,
    /// Its kind (`Other` when the id is not in the source any more).
    pub kind: ImportItemKind,
    /// Its display name (the id when unknown).
    pub name: String,
    /// What happened.
    pub outcome: ImportOutcome,
    /// For [`ImportOutcome::Failed`] / [`ImportOutcome::Skipped`]: why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// What the item is in fleet (project slug, plugin name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fleet_ref: Option<String>,
    /// Things the user still has to do (set a variable, sign in).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<ImportNote>,
    /// Projects imported with `attach_worktrees`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktrees: Option<ImportWorktrees>,
}

impl ImportItemResult {
    /// A result with no message, notes or worktrees.
    #[must_use]
    pub fn new(item: &ImportItem, outcome: ImportOutcome) -> Self {
        Self {
            id: item.id.clone(),
            kind: item.kind,
            name: item.name.clone(),
            outcome,
            message: None,
            fleet_ref: item.fleet_ref.clone(),
            notes: Vec::new(),
            worktrees: None,
        }
    }
}

/// The answer to `apply_import`: one result per requested item, in request
/// order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReport {
    /// Which tool.
    pub source: ImportSourceKind,
    /// Whether this was a dry run.
    #[serde(default)]
    pub dry_run: bool,
    /// Per-item results.
    pub results: Vec<ImportItemResult>,
}

impl ImportReport {
    /// Items with `outcome`.
    #[must_use]
    pub fn count(&self, outcome: ImportOutcome) -> usize {
        self.results.iter().filter(|r| r.outcome == outcome).count()
    }

    /// Whether any item failed.
    #[must_use]
    pub fn has_failures(&self) -> bool {
        self.results
            .iter()
            .any(|r| matches!(r.outcome, ImportOutcome::Failed | ImportOutcome::Unknown))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: &str, kind: ImportItemKind) -> ImportItem {
        ImportItem {
            id: id.into(),
            kind,
            name: id.to_owned(),
            group: None,
            state: ImportState::New,
            reason: None,
            fleet_ref: None,
            selected: true,
            facts: vec![ImportFact::new("Remote", "https://example.test/o/r.git")],
            notes: vec![ImportNote::warning("set TOKEN")],
            worktrees: 2,
        }
    }

    #[test]
    fn items_round_trip_through_json_and_msgpack() {
        let original = item("project:a", ImportItemKind::Project);
        let json = serde_json::to_string(&original).unwrap();
        assert_eq!(serde_json::from_str::<ImportItem>(&json).unwrap(), original);
        let packed = rmp_serde::to_vec_named(&original).unwrap();
        assert_eq!(
            rmp_serde::from_slice::<ImportItem>(&packed).unwrap(),
            original
        );
    }

    #[test]
    fn mcp_migration_is_an_additive_item_kind() {
        let wire = r#"{"id":"mcp_migration:canopy-mcp-demo","kind":"mcp_migration","name":"demo"}"#;
        let parsed: ImportItem = serde_json::from_str(wire).unwrap();
        assert_eq!(parsed.kind.as_str(), "mcp_migration");
        assert_eq!(parsed.kind.label(), "MCP migration");
        let packed = rmp_serde::to_vec_named(&parsed).unwrap();
        assert_eq!(
            rmp_serde::from_slice::<ImportItem>(&packed).unwrap(),
            parsed
        );
        assert_eq!(
            serde_json::to_value(&parsed).unwrap()["kind"],
            "mcp_migration"
        );
    }

    #[test]
    fn optional_fields_are_omitted_and_default_when_absent() {
        let bare = ImportItem {
            facts: Vec::new(),
            notes: Vec::new(),
            worktrees: 0,
            selected: false,
            ..item("skill:x", ImportItemKind::Skill)
        };
        let value = serde_json::to_value(&bare).unwrap();
        let keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert!(!keys.contains(&"group") && !keys.contains(&"worktrees"));
        // An older sender that knew only the required fields.
        let minimal = r#"{"id":"mcp:1","kind":"mcp_server","name":"n"}"#;
        let parsed: ImportItem = serde_json::from_str(minimal).unwrap();
        assert_eq!(parsed.state, ImportState::New);
        assert!(parsed.facts.is_empty() && !parsed.selected);
    }

    #[test]
    fn unknown_enum_values_fall_back_instead_of_failing() {
        let json = r#"{"id":"x","kind":"session","name":"n","state":"archived"}"#;
        let parsed: ImportItem = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.kind, ImportItemKind::Other);
        assert_eq!(parsed.state, ImportState::Unknown);
        assert!(!parsed.state.is_importable());
        assert_eq!(
            serde_json::from_str::<ImportSourceKind>("\"vscode\"").unwrap(),
            ImportSourceKind::Unknown
        );
        assert_eq!(
            serde_json::from_str::<ImportOutcome>("\"queued\"").unwrap(),
            ImportOutcome::Unknown
        );
    }

    #[test]
    fn ids_are_validated_at_the_boundary() {
        assert!(ImportItemId::new("project:abc/def").is_valid());
        assert!(!ImportItemId::new("").is_valid());
        assert!(!ImportItemId::new("a\nb").is_valid());
        assert!(!ImportItemId::new("x".repeat(MAX_ITEM_ID_LEN + 1)).is_valid());
    }

    #[test]
    fn counts_total_and_add() {
        let mut counts = ImportCounts::default();
        for kind in [
            ImportItemKind::Project,
            ImportItemKind::Skill,
            ImportItemKind::Skill,
            ImportItemKind::Other,
        ] {
            counts.add(kind);
        }
        assert_eq!((counts.projects, counts.skills, counts.total()), (1, 2, 3));
    }

    #[test]
    fn source_names_parse() {
        assert_eq!("Canopy".parse(), Ok(ImportSourceKind::Canopy));
        assert!("claude".parse::<ImportSourceKind>().is_err());
        assert_eq!(ImportSourceKind::Canopy.to_string(), "canopy");
    }

    #[test]
    fn report_helpers() {
        let ok = item("a", ImportItemKind::Project);
        let report = ImportReport {
            source: ImportSourceKind::Canopy,
            dry_run: false,
            results: vec![
                ImportItemResult::new(&ok, ImportOutcome::Imported),
                ImportItemResult::new(&ok, ImportOutcome::Failed),
            ],
        };
        assert_eq!(report.count(ImportOutcome::Imported), 1);
        assert!(report.has_failures());
        assert!(ImportOutcome::AlreadyImported.is_ok() && !ImportOutcome::Skipped.is_ok());
    }
}
