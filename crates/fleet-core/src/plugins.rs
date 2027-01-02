//! Plugin catalog entries and per-session / per-project plugin selections.
//!
//! The *catalog* is the set of plugins the daemon ingested (`AddPlugin`); a
//! *selection* says which of them a session (or a project's default) has
//! switched on, and which of their individual skills are switched off again.
//! Nothing here touches the disk: the content-addressed roots, projections and
//! injection plans live in `fleet-plugins`.
//!
//! A plugin is addressed by its manifest `name`. A *skill* is addressed by
//! [`SkillRef`] (`plugin:skill`); the `skill` part names a skill, a command or
//! an agent of the plugin (commands and agents are skills in Codex's layout,
//! so one vocabulary toggles all three).

use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::time::Timestamp;
use crate::{ProjectId, SessionId};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[expect(missing_debug_implementations, reason = "panel titles are private")]
pub struct PanelTab {
    pub id: String,
    pub title: String,
}

/// Longest plugin or skill name accepted.
pub const MAX_NAME_LEN: usize = 128;

/// Most plugins one selection may enable.
pub const MAX_ENABLED_PLUGINS: usize = 256;

/// Most managed MCP servers one selection may enable.
pub const MAX_ENABLED_MCP_SERVERS: usize = 64;

/// What each client says where a person adds a plugin.
pub const ADD_NOTICE: &str =
    "Plugins can run programs on your computer with your rights. Add only plugins that you trust.";

/// Prefix of a catalog warning for a refused extension member.
pub const EXTENSION_WARNING_PREFIX: &str = "extension ignored ";

/// Most disabled-skill entries one selection may carry.
pub const MAX_DISABLED_SKILLS: usize = 4096;

/// Lowercase, non `[a-z0-9-]` runs to `-`, collapse and trim dashes.
pub fn sanitize_kebab(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut pending_dash = false;
    for character in value.chars().flat_map(char::to_lowercase) {
        if character.is_ascii_lowercase() || character.is_ascii_digit() {
            if pending_dash && !out.is_empty() {
                out.push('-');
            }
            pending_dash = false;
            out.push(character);
        } else {
            pending_dash = true;
        }
    }
    out
}

const MAX_SKILL_NAME: usize = 64;

fn with_counter_suffix(candidate: &str, counter: usize) -> String {
    let suffix = format!("-{counter}");
    let max_base = MAX_SKILL_NAME - suffix.len();
    let truncated: String = candidate.chars().take(max_base).collect();
    let truncated = truncated.trim_end_matches('-');
    format!(
        "{}{suffix}",
        if truncated.is_empty() {
            "skill"
        } else {
            truncated
        }
    )
}

/// Deterministic, collision-free skill name for a generated command/agent skill.
pub fn generated_skill_name(source: &str, used: &mut BTreeSet<String>) -> String {
    let sanitized = sanitize_kebab(source);
    let base = if sanitized.is_empty() {
        "skill".to_owned()
    } else {
        sanitized
    };
    let truncated: String = base.chars().take(MAX_SKILL_NAME).collect();
    let mut resolved = truncated.trim_end_matches('-').to_owned();
    if resolved.is_empty() {
        "skill".clone_into(&mut resolved);
    }
    let mut counter = 2;
    while used.contains(&resolved) {
        resolved = with_counter_suffix(&base, counter);
        counter += 1;
    }
    used.insert(resolved.clone());
    resolved
}

/// Where a catalog plugin was read from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PluginSource {
    /// A directory on the daemon's machine.
    Path {
        /// The directory (the plugin root, or a repository holding one).
        path: PathBuf,
        /// The chosen local directory, or the marketplace root containing
        /// `path`. An update checks each folder below it without following a
        /// link. `None` is an add request with no explicit root or a legacy
        /// catalog entry.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root: Option<PathBuf>,
    },
    /// A git repository (cloned into a scratch directory, then ingested).
    Git {
        /// Clone URL.
        url: String,
        /// Branch, tag or commit; `None` = the remote's default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rev: Option<String>,
        /// Plugin directory inside the repository; `None` = the repository root.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subdir: Option<String>,
    },
}

impl PluginSource {
    /// Leaves the address as it may be shown.
    pub fn hide_key(&mut self) {
        if let Self::Git { url, .. } = self {
            *url = crate::address::shown(url);
        }
    }
}

impl fmt::Display for PluginSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Path { path, .. } => write!(f, "{}", path.display()),
            Self::Git { url, rev, subdir } => {
                f.write_str(url)?;
                if let Some(rev) = rev {
                    write!(f, "@{rev}")?;
                }
                if let Some(subdir) = subdir {
                    write!(f, "#{subdir}")?;
                }
                Ok(())
            }
        }
    }
}

/// The on-disk layout a plugin was authored in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginLayoutKind {
    /// `.claude-plugin/plugin.json`.
    Claude,
    /// `.codex-plugin/plugin.json`.
    Codex,
    /// agent-plugins `plugin.yaml` source layout.
    Source,
}

impl fmt::Display for PluginLayoutKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Source => "source",
        })
    }
}

/// One skill, command or agent a plugin provides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginMember {
    /// Name (what [`SkillRef::skill`] refers to).
    pub name: CompactString,
    /// One-line description from the front matter; empty when absent.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// An MCP server a plugin declares. Never carries the command, URL, env or
/// headers: those can hold secrets and stay inside the daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginMcpServer {
    /// Server name.
    pub name: CompactString,
    /// `stdio`, `http` or `sse`.
    pub transport: CompactString,
}

/// An executable member of a plugin's source root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginExtension {
    pub id: CompactString,
    pub executable: bool,
    /// Sorted manifest grants. Older entries have no grant information.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grants: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionMode {
    Declared,
    ToolsOnly,
    PanelOnly,
    StampedDeclared,
    StampedToolsOnly,
    StampedPanelOnly,
    #[serde(untagged)]
    Unknown(String),
}

impl ExtensionMode {
    pub fn mark_stamped(&mut self) {
        match self {
            Self::Declared => *self = Self::StampedDeclared,
            Self::ToolsOnly => *self = Self::StampedToolsOnly,
            Self::PanelOnly => *self = Self::StampedPanelOnly,
            _ => {}
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Declared | Self::StampedDeclared => "declared",
            Self::ToolsOnly | Self::StampedToolsOnly => "tools_only",
            Self::PanelOnly | Self::StampedPanelOnly => "panel_only",
            Self::Unknown(_) => "unknown",
        }
    }

    fn permits(&self, grants: &[String]) -> bool {
        match self {
            Self::Declared | Self::StampedDeclared => true,
            Self::ToolsOnly | Self::StampedToolsOnly => grants.iter().any(|grant| grant == "tools"),
            Self::PanelOnly | Self::StampedPanelOnly => {
                grants.iter().any(|grant| grant == "ui.session_panel")
            }
            Self::Unknown(_) => false,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ApprovalStamp {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_from: Option<ProjectId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inherited_from: Option<ProjectId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed_at: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed_by: Option<CompactString>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<CompactString>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub seen: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalScope {
    Project(ProjectId),
    Session(SessionId),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalKey {
    pub scope: ApprovalScope,
    pub id: CompactString,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalAction {
    Seen,
    Disable,
}

pub type ApprovalCursor = (Option<Timestamp>, ApprovalScope, CompactString);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRow {
    pub key: ApprovalKey,
    pub approval: ExtensionConsent,
    pub enabled: bool,
    pub scope_label: String,
    pub requester: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_copies: Option<String>,
}

impl fmt::Display for ApprovalRow {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scope = &self.scope_label;
        let state = if self.enabled { "on" } else { "off" };
        let stamp = &self.approval.stamp;
        let pending = if stamp.pending_from.is_some() {
            ", pending"
        } else {
            ""
        };
        let time = stamp
            .changed_at
            .map_or_else(|| "unknown time".to_owned(), Timestamp::utc);
        let actor = stamp.changed_by.as_deref().unwrap_or("unknown");
        let name = self.requester.as_deref().unwrap_or("untitled");
        let session = stamp
            .session
            .map(|id| format!(" {name:?} {id}"))
            .unwrap_or_default();
        let origin = stamp.origin.as_deref().unwrap_or("unknown");
        let new = if stamp.seen { "" } else { "new: " };
        write!(
            formatter,
            "{new}{} ({}, {state}{pending}) · {scope} · {time} · {actor}{session} · {origin}",
            crate::source::clean_label_with_limit(&self.key.id, MAX_NAME_LEN),
            self.approval.mode.as_str()
        )
    }
}

pub const STALE_APPROVAL_REASON: &str =
    "approved before the update, or the extension or its source changed";
pub const STALE_APPROVAL_STEPS: &str = "Find it: fleet project plugins <project> or fleet session plugins <session>, with the full ID. In that output, the stale line ends with the mode. Review it: fleet plugin skills <plugin>. Approve it: add --enable-extension <extension review> to the project or session command, but keep the mode of the stale line instead of declared. If Fleet shows two choices, the first keeps only the previous access that is still available. The second allows all current grants. If the review is missing or no longer lists what the mode needs, remove the approval. Remove it: add --disable-extension <plugin>.";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalPage {
    pub rows: Vec<ApprovalRow>,
    pub next: Option<ApprovalCursor>,
    pub unseen: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_totals: Option<(usize, usize)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale_labels: Vec<String>,
}

impl ApprovalPage {
    pub fn stale_notice(&self) -> Option<String> {
        use std::fmt::Write;

        let count = self.stale_count.filter(|count| *count > 0)?;
        let mut notice = format!("Stale extension approvals: {count} ({STALE_APPROVAL_REASON}).");
        for label in &self.stale_labels {
            notice.push('\n');
            notice.push_str(label);
        }
        let shown = self.stale_labels.len();
        if shown > 0 && shown < count {
            let _ = write!(notice, "\n{} more", count - shown);
        }
        Some(notice)
    }
}

/// The member and full grant set the person reviewed, independent of plugin selection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionConsent {
    pub id: CompactString,
    pub digest: String,
    pub grants: Vec<String>,
    pub mode: ExtensionMode,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
    #[serde(flatten)]
    pub stamp: ApprovalStamp,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Copy)]
pub enum ExtensionOperation {
    Tool,
    Panel,
}

impl ExtensionConsent {
    pub fn allows(&self, operation: ExtensionOperation) -> bool {
        use ExtensionMode::{
            Declared, PanelOnly, StampedDeclared, StampedPanelOnly, StampedToolsOnly, ToolsOnly,
        };
        let required = match (operation, &self.mode) {
            (
                ExtensionOperation::Tool,
                Declared | StampedDeclared | ToolsOnly | StampedToolsOnly,
            ) => "tools",
            (
                ExtensionOperation::Panel,
                Declared | StampedDeclared | PanelOnly | StampedPanelOnly,
            ) => "ui.session_panel",
            _ => return false,
        };
        self.grants.iter().any(|grant| grant == required)
    }

    pub fn is_supported(&self) -> bool {
        self.extra.is_empty() && !matches!(self.mode, ExtensionMode::Unknown(_))
    }

    /// Both the root and grants must match. Only a new decision clears `stale`.
    pub fn matches(&self, entry: &PluginEntry) -> bool {
        !self.stale
            && self.extra.is_empty()
            && self.id == entry.name
            && self.digest == entry.root
            && self.mode.permits(&self.grants)
            && entry.inventory.extension.as_ref().is_some_and(|member| {
                member.executable
                    && member.id == self.id
                    && member.grants.as_ref() == Some(&self.grants)
            })
    }
}

fn strict_consent<'de, D: serde::Deserializer<'de>>(de: D) -> Result<ExtensionConsent, D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Review {
        id: CompactString,
        digest: String,
        grants: Vec<String>,
        mode: ExtensionMode,
        #[serde(default)]
        stale: bool,
    }
    let review = Review::deserialize(de)?;
    if !matches!(
        review.mode,
        ExtensionMode::Declared | ExtensionMode::ToolsOnly | ExtensionMode::PanelOnly
    ) {
        return Err(serde::de::Error::custom("unsupported extension approval"));
    }
    Ok(ExtensionConsent {
        id: review.id,
        digest: review.digest,
        grants: review.grants,
        mode: review.mode,
        stale: review.stale,
        stamp: ApprovalStamp::default(),
        extra: serde_json::Map::new(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtensionChange {
    Enable(#[serde(deserialize_with = "strict_consent")] ExtensionConsent),
    SetMode(#[serde(deserialize_with = "strict_consent")] ExtensionConsent),
    Disable { id: CompactString },
}

impl ExtensionChange {
    pub fn id(&self) -> &str {
        match self {
            Self::Enable(review) | Self::SetMode(review) => &review.id,
            Self::Disable { id } => id,
        }
    }
}

/// What a plugin provides, as read from its manifest and files.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PluginInventory {
    /// Skills (`skills/<name>/SKILL.md`), sorted by name.
    pub skills: Vec<PluginMember>,
    /// Commands (`commands/*.md`).
    pub commands: Vec<PluginMember>,
    /// Agents (`agents/*.md`).
    pub agents: Vec<PluginMember>,
    /// MCP servers (run by the daemon, never written into harness config).
    pub mcp_servers: Vec<PluginMcpServer>,
    /// Number of configured hooks (files only: Claude can run them, see `fleet-plugins`).
    pub hooks: u32,
    /// Extension metadata for catalog display.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extension: Option<PluginExtension>,
}

impl PluginInventory {
    /// Whether the plugin has a skill, command or agent called `name`.
    #[must_use]
    pub fn has_member(&self, name: &str) -> bool {
        self.skills
            .iter()
            .chain(&self.commands)
            .chain(&self.agents)
            .any(|m| m.name == name)
    }

    /// Every toggleable member name (skills, then commands, then agents),
    /// without duplicates.
    #[must_use]
    pub fn member_names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = Vec::new();
        for member in self.skills.iter().chain(&self.commands).chain(&self.agents) {
            if !names.contains(&member.name.as_str()) {
                names.push(&member.name);
            }
        }
        names
    }
}

/// A plugin in the daemon's catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginEntry {
    /// Owned by this fleetd build; updated with the daemon, never removed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub builtin: bool,
    /// Catalog key: the manifest name.
    pub name: CompactString,
    /// Manifest version, if declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Manifest description, if declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Where it was added from.
    pub source: PluginSource,
    /// Content id (hex SHA-256) of the stored canonical root.
    pub root: String,
    /// Claude, Codex and source layouts the stored root carries.
    pub layouts: Vec<PluginLayoutKind>,
    /// Whether the stored root also carries a native Antigravity layout.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub agy_layout: bool,
    /// What it provides.
    pub inventory: PluginInventory,
    /// Non-fatal problems found while ingesting.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// When it was added (or last re-added).
    pub added_at: Timestamp,
}

/// Most plugins one marketplace preview or `add_marketplace` handles.
pub const MAX_MARKETPLACE_PLUGINS: usize = 256;

/// Most session ids a [`PluginUsage`] lists (the total is always exact).
pub const MAX_USAGE_SESSIONS: usize = 64;

/// What adding a previewed plugin would do to the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogEffect {
    /// No catalog plugin has this name: it would be added.
    New,
    /// A plugin of this name exists with exactly this content: adding it
    /// changes nothing.
    Unchanged,
    /// A plugin of this name exists with other content: adding it replaces
    /// the entry, and sessions that enabled it pick the new content up at
    /// their next turn.
    Replaces,
    /// A newer daemon's effect this build does not know.
    #[serde(other)]
    Unknown,
}

/// One plugin a marketplace preview found, read but not yet stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginPreview {
    /// Manifest name (the catalog key it would be added under).
    pub name: CompactString,
    /// Manifest version, if declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Manifest description, if declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The source the catalog would record for it (a marketplace's plugin is
    /// a sub-directory of the marketplace's source).
    pub source: PluginSource,
    /// Claude, Codex and source layouts its files carry.
    pub layouts: Vec<PluginLayoutKind>,
    /// Whether its files also carry a native Antigravity layout.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub agy_layout: bool,
    /// What it provides.
    pub inventory: PluginInventory,
    /// Non-fatal problems found while reading it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// What adding it would do.
    pub effect: CatalogEffect,
}

/// A directory of a marketplace that looked like a plugin but could not be
/// read as one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkippedPlugin {
    /// The directory, relative to the marketplace's source.
    pub path: String,
    /// Why it is not a plugin (the message `add_plugin` would answer with).
    pub reason: String,
}

/// What `add_marketplace` would find at a source, without storing anything.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketplacePreview {
    /// The readable plugins, in the order `add_marketplace` would add them.
    pub plugins: Vec<PluginPreview>,
    /// Directories that looked like plugins but were not readable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<SkippedPlugin>,
    /// The source holds more than [`MAX_MARKETPLACE_PLUGINS`] candidates; the
    /// rest are ignored, as `add_marketplace` ignores them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

/// The answer to `update_plugin`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginUpdate {
    /// The catalog entry after the update (the old one when nothing changed
    /// but the timestamp).
    pub plugin: PluginEntry,
    /// The source had different content than the catalog held. Sessions that
    /// enabled the plugin pick the new content up at their next turn.
    pub changed: bool,
}

/// Where one catalog plugin is selected. Answered by `list_plugin_usage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginUsage {
    /// The plugin's catalog name.
    pub plugin: CompactString,
    /// Projects whose default selection enables it.
    pub projects: Vec<ProjectId>,
    /// Sessions whose selection enables it: the newest
    /// [`MAX_USAGE_SESSIONS`], newest first. `sessions_total` is exact.
    pub sessions: Vec<SessionId>,
    /// How many sessions enable it, ended ones included.
    pub sessions_total: u32,
    /// How many of those have a live harness right now.
    pub sessions_live: u32,
}

impl PluginUsage {
    /// Whether any project default or session selects the plugin.
    #[must_use]
    pub fn is_used(&self) -> bool {
        !self.projects.is_empty() || self.sessions_total > 0
    }
}

/// A skill, command or agent of a plugin.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SkillRef {
    /// Plugin name.
    pub plugin: CompactString,
    /// Skill, command or agent name.
    pub skill: CompactString,
}

impl SkillRef {
    /// A reference to `plugin:skill`.
    #[must_use]
    pub fn new(plugin: impl Into<CompactString>, skill: impl Into<CompactString>) -> Self {
        Self {
            plugin: plugin.into(),
            skill: skill.into(),
        }
    }
}

impl fmt::Display for SkillRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.plugin, self.skill)
    }
}

/// `plugin:skill` did not parse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("expected `<plugin>:<skill>`, got `{0}`")]
pub struct SkillRefParseError(pub String);

impl FromStr for SkillRef {
    type Err = SkillRefParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.split_once(':') {
            Some((plugin, skill)) if !plugin.is_empty() && !skill.is_empty() => {
                Ok(Self::new(plugin, skill))
            }
            _ => Err(SkillRefParseError(s.to_owned())),
        }
    }
}

/// Enabled plugins and managed MCP servers, with individually disabled skills.
///
/// Skills default to on when their plugin is on. All lists are kept sorted
/// and without duplicates ([`Self::normalize`]), so equal selections compare
/// and hash equal. Disabled-skill entries survive switching their plugin off,
/// so switching it back on restores the earlier skill choices.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PluginSelection {
    /// Session approvals or project defaults. Disabling a plugin preserves its approval.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<ExtensionConsent>,
    /// Enabled managed MCP server names.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<CompactString>,
    /// Enabled plugins (manifest names).
    pub enabled: Vec<CompactString>,
    /// Individually disabled skills.
    pub disabled_skills: Vec<SkillRef>,
}

/// A change to a [`PluginSelection`]: applied in the order enable, disable,
/// enable skills, disable skills.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PluginPatch {
    /// Only the person can change approvals, including in a mixed patch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<ExtensionChange>,
    /// Managed MCP servers to switch on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enable_mcp: Vec<CompactString>,
    /// Managed MCP servers to switch off.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disable_mcp: Vec<CompactString>,
    /// Plugins to switch on.
    pub enable: Vec<CompactString>,
    /// Plugins to switch off.
    pub disable: Vec<CompactString>,
    /// Skills to switch (back) on.
    pub enable_skills: Vec<SkillRef>,
    /// Skills to switch off.
    pub disable_skills: Vec<SkillRef>,
}

impl PluginPatch {
    pub fn disabled_extensions(&self) -> impl Iterator<Item = &CompactString> {
        self.extensions.iter().filter_map(|change| match change {
            ExtensionChange::Disable { id } => Some(id),
            _ => None,
        })
    }

    /// Whether the patch changes nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.extensions.is_empty()
            && self.enable_mcp.is_empty()
            && self.disable_mcp.is_empty()
            && self.enable.is_empty()
            && self.disable.is_empty()
            && self.enable_skills.is_empty()
            && self.disable_skills.is_empty()
    }
}

impl PluginSelection {
    pub fn deserialize_request<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Approval(#[serde(deserialize_with = "strict_consent")] ExtensionConsent);
        #[derive(Deserialize)]
        struct Replacement {
            #[serde(default)]
            extensions: Vec<Approval>,
            #[serde(flatten)]
            selection: PluginSelection,
        }
        let input = Replacement::deserialize(de)?;
        let mut selection = input.selection;
        selection.extensions = input.extensions.into_iter().map(|item| item.0).collect();
        Ok(selection)
    }

    /// The empty selection: no plugins.
    #[must_use]
    pub fn none() -> Self {
        Self::default()
    }

    /// A selection enabling `plugins` with no skill switched off.
    #[must_use]
    pub fn of(plugins: impl IntoIterator<Item = impl Into<CompactString>>) -> Self {
        let mut selection = Self {
            enabled: plugins.into_iter().map(Into::into).collect(),
            ..Self::default()
        };
        selection.normalize();
        selection
    }

    /// Sorts and de-duplicates all lists.
    pub fn normalize(&mut self) {
        self.extensions
            .sort_unstable_by(|left, right| left.id.cmp(&right.id));
        self.mcp_servers.sort_unstable();
        self.mcp_servers.dedup();
        self.enabled.sort_unstable();
        self.enabled.dedup();
        self.disabled_skills.sort_unstable();
        self.disabled_skills.dedup();
    }

    /// Whether `plugin` is switched on.
    #[must_use]
    pub fn is_enabled(&self, plugin: &str) -> bool {
        self.enabled
            .binary_search_by(|p| p.as_str().cmp(plugin))
            .is_ok()
    }

    pub fn consent(&self, id: &str) -> Option<&ExtensionConsent> {
        self.extensions
            .binary_search_by(|entry| entry.id.as_str().cmp(id))
            .ok()
            .map(|index| &self.extensions[index])
    }

    /// The approval of an enabled plugin, without the check of the catalog root.
    pub fn standing_consent(&self, id: &str) -> Option<&ExtensionConsent> {
        self.consent(id)
            .filter(|approval| !approval.stale && approval.stamp.pending_from.is_none())
            .filter(|_| self.is_enabled(id))
    }

    /// Only call for a plugin in the effective set. The catalog root must still match.
    pub fn active_extension(&self, entry: &PluginEntry) -> Option<&ExtensionConsent> {
        self.standing_consent(&entry.name)
            .filter(|approval| approval.matches(entry))
    }

    /// Whether `plugin:skill` is switched off.
    #[must_use]
    pub fn is_skill_disabled(&self, plugin: &str, skill: &str) -> bool {
        self.disabled_skills
            .iter()
            .any(|s| s.plugin == plugin && s.skill == skill)
    }

    /// The names of `plugin`'s switched-off skills.
    pub fn disabled_of<'a>(&'a self, plugin: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.disabled_skills
            .iter()
            .filter(move |s| s.plugin == plugin)
            .map(|s| s.skill.as_str())
    }

    /// Applies `patch` and re-normalizes.
    pub fn apply(&mut self, patch: &PluginPatch) {
        for change in &patch.extensions {
            let id = change.id();
            match change {
                ExtensionChange::Disable { .. } => self.extensions.retain(|item| item.id != id),
                ExtensionChange::Enable(review) => {
                    self.extensions.retain(|item| item.id != id);
                    self.extensions.push(review.clone());
                }
                ExtensionChange::SetMode(review) => {
                    if let Some(item) = self.extensions.iter_mut().find(|item| item.id == id) {
                        item.mode.clone_from(&review.mode);
                    }
                }
            }
        }
        self.mcp_servers.extend(patch.enable_mcp.iter().cloned());
        self.mcp_servers.retain(|p| !patch.disable_mcp.contains(p));
        self.enabled.extend(patch.enable.iter().cloned());
        self.enabled.retain(|p| !patch.disable.contains(p));
        self.disabled_skills
            .retain(|s| !patch.enable_skills.contains(s));
        self.disabled_skills
            .extend(patch.disable_skills.iter().cloned());
        self.normalize();
    }

    pub fn validate_extensions(&self) -> Result<(), String> {
        if self.extensions.len() > MAX_ENABLED_PLUGINS {
            return Err(format!(
                "a selection holds at most {MAX_ENABLED_PLUGINS} extension approvals"
            ));
        }
        if self
            .extensions
            .windows(2)
            .any(|pair| pair[0].id == pair[1].id)
        {
            return Err("duplicate extension approval".into());
        }
        Ok(())
    }

    /// Checks the size bounds and name syntax (not catalog membership).
    ///
    /// # Errors
    ///
    /// A message naming the offending entry.
    pub fn validate(&self) -> Result<(), String> {
        self.validate_extensions()?;
        if self.mcp_servers.len() > MAX_ENABLED_MCP_SERVERS {
            return Err(format!(
                "a selection enables at most {MAX_ENABLED_MCP_SERVERS} MCP servers"
            ));
        }
        for name in &self.mcp_servers {
            if name.parse::<crate::mcp_servers::McpServerName>().is_err() {
                return Err(format!("invalid MCP server name `{name}`"));
            }
        }
        if self.enabled.len() > MAX_ENABLED_PLUGINS {
            return Err(format!(
                "a selection enables at most {MAX_ENABLED_PLUGINS} plugins"
            ));
        }
        if self.disabled_skills.len() > MAX_DISABLED_SKILLS {
            return Err(format!(
                "a selection disables at most {MAX_DISABLED_SKILLS} skills"
            ));
        }
        let names = self.enabled.iter().map(CompactString::as_str).chain(
            self.disabled_skills
                .iter()
                .flat_map(|s| [s.plugin.as_str(), s.skill.as_str()]),
        );
        for name in names {
            if name.is_empty() || name.len() > MAX_NAME_LEN || name.chars().any(char::is_control) {
                return Err(format!("invalid plugin or skill name `{name}`"));
            }
        }
        Ok(())
    }
}

/// A stored selection: the choice plus how many times it changed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SelectionRecord {
    /// The choice.
    pub selection: PluginSelection,
    /// Increases on every change of the choice (starts at 0 for the initial
    /// selection a session was created with).
    pub generation: u64,
}

/// A session's plugin selection and whether its harness has caught up.
///
/// Sent as the answer to the session-plugin requests, inside session detail,
/// and as the `session_plugins` event whenever it changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionPluginsInfo {
    /// The session.
    pub session: SessionId,
    /// Its project (carried so subscription filtering needs no lookup).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,
    /// The selection the next turn will run with.
    pub selection: PluginSelection,
    /// Increases on every change of the selection.
    pub generation: u64,
    /// A live harness is still running an older selection; it is applied
    /// right before the next turn starts (never mid-turn).
    pub pending: bool,
    /// The session's harness can load plugins at all.
    pub supported: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_approval_labels_are_additive() {
        #[derive(Deserialize)]
        struct LegacyPage {
            stale_count: usize,
        }
        let mut wire = serde_json::json!({"rows": [], "next": null, "unseen": 0, "stale_count": 6});
        let old: ApprovalPage = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&old).unwrap(), wire);
        let count = old.stale_notice().unwrap();
        assert!(count.starts_with("Stale extension approvals: 6"));
        assert!(!count.contains("more"));
        wire["stale_labels"] = serde_json::json!(["notes · project demo", "tasks · project demo"]);
        let page: ApprovalPage = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&page).unwrap(), wire);
        let bytes = rmp_serde::to_vec_named(&page).unwrap();
        let legacy: LegacyPage = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(legacy.stale_count, 6);
        let notice = page.stale_notice().unwrap();
        assert!(notice.contains("notes · project demo\ntasks · project demo"));
        assert!(notice.contains("4 more"));
    }

    #[test]
    fn extension_inventory_is_additive() {
        let marker = serde_json::json!({"id": "checklist", "executable": true});
        let inventory: PluginInventory =
            serde_json::from_value(serde_json::json!({"extension": marker})).unwrap();
        assert_eq!(
            serde_json::to_value(inventory).unwrap()["extension"],
            marker
        );

        let legacy: PluginInventory = serde_json::from_str(r#"{"hooks":1}"#).unwrap();
        let json = serde_json::to_value(legacy).unwrap();
        assert_eq!(json["hooks"], 1);
        assert!(json.get("extension").is_none());
    }

    #[test]
    fn managed_mcp_patch_is_additive_bounded_and_normalized() {
        let mut selection: PluginSelection =
            serde_json::from_str(r#"{"enabled":["plugin"],"disabled_skills":[]}"#).unwrap();
        assert_eq!(selection.mcp_servers, [] as [CompactString; 0]);
        assert!(
            serde_json::to_value(&selection)
                .unwrap()
                .get("mcp_servers")
                .is_none()
        );
        selection.apply(&PluginPatch {
            enable_mcp: vec!["docs".into(), "docs".into(), "remove".into()],
            disable_mcp: vec!["remove".into()],
            ..Default::default()
        });
        assert_eq!(selection.mcp_servers, ["docs"]);
        assert_eq!(selection.enabled, ["plugin"]);
        assert!(
            !PluginPatch {
                disable_mcp: vec!["docs".into()],
                ..Default::default()
            }
            .is_empty()
        );
        selection.validate().unwrap();
        selection.mcp_servers = vec!["docs".into(); MAX_ENABLED_MCP_SERVERS + 1];
        assert!(selection.validate().is_err());
        selection.mcp_servers = vec!["fleet".into()];
        assert!(selection.validate().unwrap_err().contains("fleet"));
    }

    fn sel(enabled: &[&str], off: &[&str]) -> PluginSelection {
        let mut s = PluginSelection {
            enabled: enabled.iter().map(|p| (*p).into()).collect(),
            disabled_skills: off.iter().map(|s| s.parse().unwrap()).collect(),
            ..Default::default()
        };
        s.normalize();
        s
    }

    #[test]
    fn skill_refs_parse_and_print() {
        let r: SkillRef = "ud-perf:memory-audit".parse().unwrap();
        assert_eq!(r, SkillRef::new("ud-perf", "memory-audit"));
        assert_eq!(r.to_string(), "ud-perf:memory-audit");
        assert!("nocolon".parse::<SkillRef>().is_err());
        assert!(":x".parse::<SkillRef>().is_err());
        assert!("x:".parse::<SkillRef>().is_err());
        // Only the first colon splits: skill names may not contain one, but
        // the error is left to catalog validation.
        assert_eq!("a:b:c".parse::<SkillRef>().unwrap().skill, "b:c");
    }

    #[test]
    fn patch_applies_in_order_and_normalizes() {
        let mut s = sel(&["b"], &["b:x"]);
        s.apply(&PluginPatch {
            enable: vec!["a".into(), "b".into()],
            disable: vec!["b".into()],
            enable_skills: vec![],
            disable_skills: vec![SkillRef::new("a", "y"), SkillRef::new("a", "y")],
            ..Default::default()
        });
        assert_eq!(s.enabled, ["a"]);
        // Skill choices of a switched-off plugin are kept.
        assert_eq!(
            s.disabled_skills,
            [SkillRef::new("a", "y"), SkillRef::new("b", "x")]
        );
        s.apply(&PluginPatch {
            enable_skills: vec![SkillRef::new("b", "x")],
            ..PluginPatch::default()
        });
        assert!(!s.is_skill_disabled("b", "x"));
        assert!(s.is_enabled("a") && !s.is_enabled("b"));
    }

    #[test]
    fn equal_selections_are_equal_regardless_of_construction_order() {
        assert_eq!(
            sel(&["z", "a"], &["a:2", "a:1"]),
            sel(&["a", "z", "a"], &["a:1", "a:2"])
        );
    }

    #[test]
    fn validation_bounds() {
        assert!(sel(&["a"], &["a:b"]).validate().is_ok());
        let mut bad = sel(&["a"], &[]);
        bad.enabled.push("x\ny".into());
        assert!(bad.validate().is_err());
        let many = PluginSelection {
            enabled: (0..=MAX_ENABLED_PLUGINS)
                .map(|i| format!("p{i}").into())
                .collect(),
            ..PluginSelection::default()
        };
        assert!(many.validate().is_err());
    }

    #[test]
    fn selection_round_trips_through_json_and_defaults_missing_fields() {
        let s = sel(&["a"], &["a:x"]);
        let json = serde_json::to_string(&s).unwrap();
        assert_eq!(serde_json::from_str::<PluginSelection>(&json).unwrap(), s);
        assert_eq!(
            serde_json::from_str::<PluginSelection>("{}").unwrap(),
            PluginSelection::none()
        );
    }
}
