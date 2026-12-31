//! The plugin manager's state: what the catalog page is waiting for, what it
//! last did, where each plugin is used, and the add forms' pure logic.
//! Pure Rust: no GPUI.
//!
//! # Operations
//!
//! The page runs one catalog operation at a time ([`PluginRequest`]): the
//! daemon serializes catalog changes anyway, and one status line is easier to
//! read than several. [`ManagerModel::begin`] hands out the operation's number
//! and [`ManagerModel::finish`] settles it; an answer for any other number is
//! stale and dropped. The daemon's request cannot be cancelled once sent, so
//! closing a dialog while it runs does not stop it: the page keeps the status
//! and shows the outcome.
//!
//! A [`Previewed`](Outcome::Previewed) outcome belongs to the dialog that
//! asked for it; the page shows a notice for the others.
//!
//! # Forms
//!
//! [`SourceForm`] holds what the user typed for a plugin's or marketplace's
//! source and turns it into a [`PluginSource`], or says what is wrong in the
//! words the form shows. [`Review`] is the marketplace preview's tick list.

use std::collections::HashSet;
use std::path::{Component, Path};

use compact_str::CompactString;
use fleet_core::plugins::{ApprovalKey, ApprovalRow, ApprovalScope};
use fleet_core::plugins::{
    CatalogEffect, MarketplacePreview, PluginEntry, PluginInventory, PluginLayoutKind,
    PluginMember, PluginSource, PluginUpdate, PluginUsage,
};

use super::PluginTarget;

// -- operations ---------------------------------------------------------------

/// What the user asked of the plugin manager.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PluginRequest {
    /// Switch newly added plugins on for their originating project or session.
    Enable(EnableOffer),
    /// Add one plugin.
    Add {
        /// Where to read it from.
        source: PluginSource,
    },
    /// Look inside a marketplace without adding anything.
    Preview {
        /// Where to read it from.
        source: PluginSource,
    },
    /// Add the chosen plugins of a marketplace.
    AddMarketplace {
        /// Where to read it from.
        source: PluginSource,
        /// Manifest names of the plugins to add.
        only: Vec<CompactString>,
    },
    /// Read a plugin again from the source it came from.
    Update {
        /// The plugin.
        name: CompactString,
    },
    /// Take a plugin out of the catalog.
    Remove {
        /// The plugin.
        name: CompactString,
        /// The person confirmed that its saved lists are deleted too.
        delete_lists: bool,
    },
}

impl PluginRequest {
    /// What is happening, for the status line while it runs.
    #[must_use]
    pub fn progress(&self) -> String {
        match self {
            Self::Enable(offer) => {
                format!("Enabling {}", count(offer.names.len(), "plugin", "plugins"))
            }
            Self::Add { source } => format!("{} the plugin", verb_for(source)),
            Self::Preview { source } => format!("{} the marketplace", verb_for(source)),
            Self::AddMarketplace { source, only } => format!(
                "{} {} from the marketplace",
                if matches!(source, PluginSource::Git { .. }) {
                    "Cloning"
                } else {
                    "Adding"
                },
                count(only.len(), "plugin", "plugins"),
            ),
            Self::Update { name } => format!("Updating {name}"),
            Self::Remove { name, .. } => format!("Removing {name}"),
        }
    }

    /// The source being read, if the request reads one.
    #[must_use]
    pub fn source(&self) -> Option<&PluginSource> {
        match self {
            Self::Add { source }
            | Self::Preview { source }
            | Self::AddMarketplace { source, .. } => Some(source),
            Self::Update { .. } | Self::Remove { .. } | Self::Enable(_) => None,
        }
    }

    /// The lead of the failure notice.
    #[must_use]
    pub fn failure(&self) -> String {
        match self {
            Self::Enable(_) => "Could not enable the plugins".to_owned(),
            Self::Add { .. } => "Could not add the plugin".to_owned(),
            Self::Preview { .. } => "Could not read the marketplace".to_owned(),
            Self::AddMarketplace { .. } => "Could not add the marketplace's plugins".to_owned(),
            Self::Update { name } => format!("Could not update {name}"),
            Self::Remove { name, .. } => format!("Could not remove {name}"),
        }
    }

    /// Whether the request changes the catalog (preview and enable do not).
    #[must_use]
    pub const fn mutates(&self) -> bool {
        !matches!(self, Self::Preview { .. } | Self::Enable(_))
    }
}

/// How many saved lists stopped the removal of `plugin`. Only the daemon's
/// refusal has the number; any other text is `None`.
#[must_use]
pub fn saved_lists(refusal: &str, plugin: &str) -> Option<u64> {
    let rest = refusal.strip_prefix("Removing ")?.strip_prefix(plugin)?;
    let (count, _) = rest.strip_prefix(" deletes ")?.split_once(" saved list")?;
    count.parse().ok()
}

fn verb_for(source: &PluginSource) -> &'static str {
    match source {
        PluginSource::Path { .. } => "Reading",
        PluginSource::Git { .. } => "Cloning",
    }
}

/// What the daemon answered to a [`PluginRequest`].
#[derive(Debug, Clone, PartialEq)]
pub enum PluginDone {
    /// The daemon accepted this enable offer.
    Enabled(EnableOffer),
    /// The plugin that was added.
    Added(PluginEntry),
    /// What the marketplace holds.
    Previewed(MarketplacePreview),
    /// The plugins that were added.
    MarketplaceAdded(Vec<PluginEntry>),
    /// The updated plugin.
    Updated(PluginUpdate),
    /// The plugin that was removed.
    Removed(CompactString),
}

/// An operation in flight.
#[derive(Debug, Clone, PartialEq)]
pub struct Running {
    /// Its number.
    pub id: u64,
    /// What it does.
    pub request: PluginRequest,
    /// For an update: the entry as it was, to say what changed.
    before: Option<PluginEntry>,
}

/// How an update changed a plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateChange {
    /// The source holds what the catalog already had.
    Unchanged,
    /// It differs; the phrases say how.
    Changed(Vec<String>),
}

/// How an operation ended.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    /// A plugin was added.
    Added {
        /// Its name.
        name: CompactString,
        /// Problems the daemon found while reading it.
        warnings: Vec<String>,
    },
    /// A marketplace's plugins were added.
    MarketplaceAdded {
        /// Their names.
        names: Vec<CompactString>,
    },
    /// What a marketplace holds (consumed by the dialog that asked).
    Previewed(MarketplacePreview),
    /// A plugin was read again.
    Updated {
        /// Its name.
        name: CompactString,
        /// What changed.
        change: UpdateChange,
    },
    /// A plugin was removed.
    Removed {
        /// Its name.
        name: CompactString,
    },
    /// Plugins were switched on for a project's new sessions or a session.
    Enabled {
        /// The plugins.
        names: Vec<CompactString>,
        /// Where.
        target: PluginTarget,
    },
    /// It did not work; the daemon's reason.
    Failed(String),
}

/// A finished operation, until the user dismisses it or starts another.
#[derive(Debug, Clone, PartialEq)]
pub struct Finished {
    /// The operation's number.
    pub id: u64,
    /// What it was.
    pub request: PluginRequest,
    /// How it ended.
    pub outcome: Outcome,
}

/// An offer to switch newly added plugins on where the user came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnableOffer {
    /// The plugins just added.
    pub names: Vec<CompactString>,
    /// The project or session whose panel sent the user here.
    pub target: PluginTarget,
}

// -- the model ----------------------------------------------------------------

/// The scope label without the session ID at its end.
pub(crate) fn approval_scope(row: &ApprovalRow) -> &str {
    let label = row.scope_label.as_str();
    match row.key.scope {
        ApprovalScope::Project(_) => label,
        ApprovalScope::Session(_) => label.rsplit_once(' ').map_or(label, |pair| pair.0),
    }
}

/// What a kept result is about: the list below it can change.
pub(crate) fn approval_subject(row: &ApprovalRow) -> String {
    format!("Approval for {} in {}", row.key.id, approval_scope(row))
}

/// The manager page's data. Lives in `AppState`.
#[derive(Debug, Default)]
pub struct ManagerModel {
    pub(crate) disable: Option<ApprovalRow>,
    pub(crate) approvals: Option<Result<fleet_core::plugins::ApprovalPage, String>>,
    pub(crate) after: Option<fleet_core::plugins::ApprovalCursor>,
    pub(crate) approval_floor: u64,
    pub(crate) approval_read: u64,
    /// The approval that the running action changes, and whether it removes a project's.
    pub(crate) editing: Option<(String, bool)>,
    pub(crate) approval_note: Option<Result<String, String>>,
    pub(crate) refresh_note: Option<&'static str>,
    usage: Option<Vec<PluginUsage>>,
    running: Option<Running>,
    finished: Option<Finished>,
    next_id: u64,
    expanded: HashSet<CompactString>,
    origin: Option<PluginTarget>,
    removal: Option<CompactString>,
}

impl ManagerModel {
    /// Starts `request`; `None` when another operation is still running.
    /// `catalog` lets an update remember what the plugin looked like.
    pub fn begin(
        &mut self,
        request: PluginRequest,
        catalog: Option<&[PluginEntry]>,
    ) -> Option<u64> {
        if self.is_busy() {
            return None;
        }
        self.next_id += 1;
        let id = self.next_id;
        let before = match (&request, catalog) {
            (PluginRequest::Update { name }, Some(catalog)) => {
                catalog.iter().find(|p| p.name == *name).cloned()
            }
            _ => None,
        };
        self.finished = None;
        self.running = Some(Running {
            id,
            request,
            before,
        });
        Some(id)
    }

    /// Settles operation `id` with the daemon's answer. An answer for any
    /// other operation is stale and ignored (returns `false`).
    pub fn finish(&mut self, id: u64, result: Result<PluginDone, String>) -> bool {
        let Some(running) = self.running.take_if(|r| r.id == id) else {
            return false;
        };
        let outcome = match result {
            Err(message) => Outcome::Failed(message),
            Ok(PluginDone::Enabled(offer)) => Outcome::Enabled {
                names: offer.names,
                target: offer.target,
            },
            Ok(PluginDone::Added(entry)) => Outcome::Added {
                name: entry.name,
                warnings: entry.warnings,
            },
            Ok(PluginDone::Previewed(preview)) => Outcome::Previewed(preview),
            Ok(PluginDone::MarketplaceAdded(entries)) => Outcome::MarketplaceAdded {
                names: entries.into_iter().map(|e| e.name).collect(),
            },
            Ok(PluginDone::Updated(update)) => Outcome::Updated {
                change: if update.changed {
                    running.before.as_ref().map_or_else(
                        || UpdateChange::Changed(vec!["content changed".to_owned()]),
                        |before| describe_update(before, &update.plugin),
                    )
                } else {
                    UpdateChange::Unchanged
                },
                name: update.plugin.name,
            },
            Ok(PluginDone::Removed(name)) => {
                self.expanded.remove(&name);
                Outcome::Removed { name }
            }
        };
        self.finished = Some(Finished {
            id,
            request: running.request,
            outcome,
        });
        true
    }

    /// The operation in flight.
    #[must_use]
    pub const fn running(&self) -> Option<&Running> {
        self.running.as_ref()
    }

    /// Whether an operation is in flight.
    #[must_use]
    pub const fn is_busy(&self) -> bool {
        self.running.is_some() || self.editing.is_some()
    }

    /// The operation that ended last.
    #[must_use]
    pub const fn finished(&self) -> Option<&Finished> {
        self.finished.as_ref()
    }

    /// The outcome of operation `id`, if it is the one that ended last.
    #[must_use]
    pub fn outcome_of(&self, id: u64) -> Option<&Outcome> {
        self.finished
            .as_ref()
            .filter(|f| f.id == id)
            .map(|f| &f.outcome)
    }

    /// The notice to show on the page: the last outcome, unless it belongs
    /// to a dialog (a preview) or the user dismissed it.
    #[must_use]
    pub fn notice(&self) -> Option<&Finished> {
        self.finished
            .as_ref()
            .filter(|f| !matches!(f.outcome, Outcome::Previewed(_)))
    }

    /// Hides the last outcome.
    pub fn dismiss(&mut self) {
        self.finished = None;
    }

    /// Replaces the usage listing.
    pub fn set_usage(&mut self, usage: Vec<PluginUsage>) {
        self.usage = Some(usage);
    }

    /// Forgets where `plugin` was used (the daemon just removed it from the
    /// catalog and from every selection).
    pub fn remove_usage(&mut self, plugin: &str) {
        if let Some(usage) = &mut self.usage {
            usage.retain(|u| u.plugin != plugin);
        }
    }

    /// Where `plugin` is used: `None` when the daemon did not say (it has not
    /// answered, or predates the listing), `Some` of an empty usage when
    /// nothing selects it.
    #[must_use]
    pub fn usage(&self, plugin: &str) -> Option<PluginUsage> {
        let all = self.usage.as_ref()?;
        Some(
            all.iter()
                .find(|u| u.plugin == plugin)
                .cloned()
                .unwrap_or_else(|| PluginUsage {
                    plugin: plugin.into(),
                    projects: Vec::new(),
                    sessions: Vec::new(),
                    sessions_total: 0,
                    sessions_live: 0,
                }),
        )
    }

    /// Opens or closes a plugin's details.
    pub fn toggle_expanded(&mut self, plugin: &str) {
        if !self.expanded.remove(plugin) {
            self.expanded.insert(plugin.into());
        }
    }

    /// Whether a plugin's details are open.
    #[must_use]
    pub fn is_expanded(&self, plugin: &str) -> bool {
        self.expanded.contains(plugin)
    }

    /// Remembers which panel sent the user here (`None`: the sidebar did).
    pub const fn set_origin(&mut self, origin: Option<PluginTarget>) {
        self.origin = origin;
    }

    /// The offer to switch what was just added on where the user came from.
    #[must_use]
    pub fn enable_offer(&self) -> Option<EnableOffer> {
        let target = self.origin?;
        let names = match &self.finished.as_ref()?.outcome {
            Outcome::Added { name, .. } => vec![name.clone()],
            Outcome::MarketplaceAdded { names } if !names.is_empty() => names.clone(),
            _ => return None,
        };
        Some(EnableOffer { names, target })
    }

    /// Stages the plugin the removal dialog is about to ask about.
    pub fn stage_removal(&mut self, plugin: CompactString) {
        self.disable = None;
        self.removal = Some(plugin);
    }

    pub(crate) fn approval(&self, key: &ApprovalKey) -> Option<&ApprovalRow> {
        let rows = &self.approvals.as_ref()?.as_ref().ok()?.rows;
        rows.iter().find(|row| row.key == *key)
    }

    pub(crate) fn confirmation(&self, key: &ApprovalKey) -> Option<String> {
        let row = self.disable.as_ref().filter(|row| row.key == *key)?;
        let copies = row.session_copies.as_ref()?;
        let scope = &row.scope_label;
        Some(format!(
            "{scope} · Session approvals: {copies}. Removal deletes only the pending copies. \
             The other session approvals stay."
        ))
    }

    /// The plugin staged for removal.
    #[must_use]
    pub fn staged_removal(&self) -> Option<&CompactString> {
        self.removal.as_ref()
    }
}

// -- forms --------------------------------------------------------------------

/// Where a source lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SourceKind {
    /// A folder on this machine.
    #[default]
    Folder,
    /// A git repository, cloned by the daemon.
    Repository,
}

/// What is wrong with a source form, in the words it shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SourceError {
    /// The folder field is empty.
    #[error("Choose a folder.")]
    NoFolder,
    /// The folder path is relative.
    #[error("Enter the folder's full path, starting with / or ~/, or choose it with Browse.")]
    NotAbsolute,
    /// The repository field is empty.
    #[error("Enter the repository's URL.")]
    NoUrl,
    /// The repository URL cannot be one.
    #[error("That does not look like a repository URL.")]
    BadUrl,
    /// The revision cannot be a branch or tag.
    #[error("A revision is a branch or tag name, with no spaces.")]
    BadRev,
    /// The sub-directory escapes the repository.
    #[error("The subdirectory is a path inside the repository, without `..`.")]
    BadSubdir,
}

/// What the user typed for a plugin's or marketplace's source.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceForm {
    /// Folder or repository.
    pub kind: SourceKind,
    /// The folder's path.
    pub folder: String,
    /// The repository's URL.
    pub url: String,
    /// Branch or tag; empty is the repository's default.
    pub rev: String,
    /// A directory inside the repository; empty is its root.
    pub subdir: String,
}

impl SourceForm {
    /// The source the fields describe. `home` expands a leading `~/`.
    ///
    /// # Errors
    ///
    /// The first problem, as the form words it.
    pub fn source(&self, home: Option<&Path>) -> Result<PluginSource, SourceError> {
        match self.kind {
            SourceKind::Folder => {
                let text = self.folder.trim();
                if text.is_empty() {
                    return Err(SourceError::NoFolder);
                }
                let path = super::project_input::expand_home(text, home);
                if !path.is_absolute() {
                    return Err(SourceError::NotAbsolute);
                }
                Ok(PluginSource::Path { path, root: None })
            }
            SourceKind::Repository => {
                let url = self.url.trim();
                if url.is_empty() {
                    return Err(SourceError::NoUrl);
                }
                if url.starts_with('-') || url.chars().any(|c| c.is_whitespace() || c.is_control())
                {
                    return Err(SourceError::BadUrl);
                }
                let rev = self.rev.trim();
                if rev.starts_with('-') || rev.chars().any(|c| c.is_whitespace() || c.is_control())
                {
                    return Err(SourceError::BadRev);
                }
                let subdir = self.subdir.trim().trim_matches('/');
                let clean = Path::new(subdir)
                    .components()
                    .all(|c| matches!(c, Component::Normal(_)));
                if !clean || self.subdir.trim().starts_with('/') {
                    return Err(SourceError::BadSubdir);
                }
                Ok(PluginSource::Git {
                    url: url.to_owned(),
                    rev: (!rev.is_empty()).then(|| rev.to_owned()),
                    subdir: (!subdir.is_empty()).then(|| subdir.to_owned()),
                })
            }
        }
    }

    /// The problem to show under the fields: none while the main field is
    /// still empty (nothing to complain about yet).
    #[must_use]
    pub fn hint(&self, home: Option<&Path>) -> Option<SourceError> {
        let main_empty = match self.kind {
            SourceKind::Folder => self.folder.trim().is_empty(),
            SourceKind::Repository => self.url.trim().is_empty(),
        };
        if main_empty {
            return None;
        }
        self.source(home).err()
    }

    /// The folder was chosen with the picker.
    pub fn set_folder(&mut self, path: &Path) {
        self.kind = SourceKind::Folder;
        self.folder = path.display().to_string();
    }
}

/// The tick list of a marketplace preview.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Review {
    rows: Vec<(CompactString, bool)>,
}

impl Review {
    /// Every plugin the preview found, all ticked.
    #[must_use]
    pub fn of(preview: &MarketplacePreview) -> Self {
        Self {
            rows: preview
                .plugins
                .iter()
                .map(|p| (p.name.clone(), true))
                .collect(),
        }
    }

    /// The rows, in the preview's order.
    pub fn rows(&self) -> impl Iterator<Item = (&CompactString, bool)> {
        self.rows.iter().map(|(n, t)| (n, *t))
    }

    /// Flips one plugin.
    pub fn toggle(&mut self, name: &str) {
        if let Some(row) = self.rows.iter_mut().find(|(n, _)| n == name) {
            row.1 = !row.1;
        }
    }

    /// Ticks (or clears) every plugin.
    pub fn set_all(&mut self, ticked: bool) {
        for row in &mut self.rows {
            row.1 = ticked;
        }
    }

    /// The ticked plugins' names.
    #[must_use]
    pub fn ticked(&self) -> Vec<CompactString> {
        self.rows
            .iter()
            .filter(|(_, t)| *t)
            .map(|(n, _)| n.clone())
            .collect()
    }

    /// How many are ticked.
    #[must_use]
    pub fn ticked_count(&self) -> usize {
        self.rows.iter().filter(|(_, t)| *t).count()
    }

    /// How many rows there are.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether the preview found nothing to tick.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

// -- words --------------------------------------------------------------------

fn count(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// A URL without the scheme and without credentials, safe to show. An scp-style
/// address (`git@host:owner/repo`) carries no secret and is shown as is.
#[must_use]
pub fn redact_url(url: &str) -> String {
    let url: &str = &fleet_core::address::shown(url);
    let Some((_, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    match rest.split_once('/') {
        Some((authority, path)) => {
            let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
            format!("{host}/{path}")
        }
        None => rest.rsplit_once('@').map_or(rest, |(_, h)| h).to_owned(),
    }
}

/// `Folder` or `Git`: what kind of place a source is.
#[must_use]
pub const fn source_kind(source: &PluginSource) -> &'static str {
    match source {
        PluginSource::Path { .. } => "Folder",
        PluginSource::Git { .. } => "Git",
    }
}

/// A source as one line: the folder's path, or the repository without its
/// scheme or credentials, with `@revision` and `#subdirectory`.
#[must_use]
pub fn source_summary(source: &PluginSource) -> String {
    match source {
        PluginSource::Path { path, .. } => path.display().to_string(),
        PluginSource::Git { url, rev, subdir } => {
            let mut out = redact_url(url);
            if let Some(rev) = rev {
                out.push('@');
                out.push_str(rev);
            }
            if let Some(subdir) = subdir {
                out.push('#');
                out.push_str(subdir);
            }
            out
        }
    }
}

/// The name of a layout, as people say it.
#[must_use]
pub const fn layout_label(kind: PluginLayoutKind) -> &'static str {
    match kind {
        PluginLayoutKind::Claude => "Claude",
        PluginLayoutKind::Codex => "Codex",
        PluginLayoutKind::Source => "agent-plugins",
    }
}

/// What a plugin provides, as a short sentence fragment.
#[must_use]
pub fn provides_summary(inventory: &PluginInventory) -> String {
    let mut parts = Vec::new();
    let mut part = |n: usize, one: &str, many: &str| {
        if n > 0 {
            parts.push(count(n, one, many));
        }
    };
    part(inventory.skills.len(), "skill", "skills");
    part(inventory.commands.len(), "command", "commands");
    part(inventory.agents.len(), "agent", "agents");
    part(inventory.mcp_servers.len(), "MCP server", "MCP servers");
    if parts.is_empty() {
        "Provides nothing".to_owned()
    } else {
        parts.join(", ")
    }
}

/// Where a plugin is used, as a short sentence fragment.
#[must_use]
pub fn usage_summary(usage: &PluginUsage) -> String {
    if !usage.is_used() {
        return "Not used".to_owned();
    }
    let mut parts = Vec::new();
    if !usage.projects.is_empty() {
        parts.push(count(usage.projects.len(), "project", "projects"));
    }
    if usage.sessions_total > 0 {
        let total = usize::try_from(usage.sessions_total).unwrap_or(usize::MAX);
        let sessions = count(total, "session", "sessions");
        parts.push(if usage.sessions_live > 0 {
            format!("{sessions} ({} live)", usage.sessions_live)
        } else {
            sessions
        });
    }
    format!("Used by {}", parts.join(", "))
}

/// The wording for a catalog effect in the preview.
#[must_use]
pub const fn effect_label(effect: CatalogEffect) -> &'static str {
    match effect {
        CatalogEffect::New => "New",
        CatalogEffect::Unchanged => "Already added",
        CatalogEffect::Replaces => "Replaces",
        CatalogEffect::Unknown => "",
    }
}

/// How `after` differs from `before`: members that came or went, a new
/// version, or just changed files.
#[must_use]
pub fn describe_update(before: &PluginEntry, after: &PluginEntry) -> UpdateChange {
    if before.root == after.root {
        return UpdateChange::Unchanged;
    }
    let mut phrases = Vec::new();
    let mut diff = |was: &[PluginMember], now: &[PluginMember], one: &str, many: &str| {
        let names = |list: &[PluginMember]| -> HashSet<String> {
            list.iter().map(|m| m.name.to_string()).collect()
        };
        let (was, now) = (names(was), names(now));
        let added = now.difference(&was).count();
        let removed = was.difference(&now).count();
        if added > 0 {
            phrases.push(format!("{} added", count(added, one, many)));
        }
        if removed > 0 {
            phrases.push(format!("{} removed", count(removed, one, many)));
        }
    };
    let (b, a) = (&before.inventory, &after.inventory);
    diff(&b.skills, &a.skills, "skill", "skills");
    diff(&b.commands, &a.commands, "command", "commands");
    diff(&b.agents, &a.agents, "agent", "agents");
    let servers = |inv: &PluginInventory| -> HashSet<String> {
        inv.mcp_servers.iter().map(|m| m.name.to_string()).collect()
    };
    let (was, now) = (servers(b), servers(a));
    let (added, removed) = (now.difference(&was).count(), was.difference(&now).count());
    if added > 0 {
        phrases.push(format!(
            "{} added",
            count(added, "MCP server", "MCP servers")
        ));
    }
    if removed > 0 {
        phrases.push(format!(
            "{} removed",
            count(removed, "MCP server", "MCP servers")
        ));
    }
    if before.version != after.version {
        phrases.push(format!(
            "version {} to {}",
            before.version.as_deref().unwrap_or("none"),
            after.version.as_deref().unwrap_or("none"),
        ));
    }
    if phrases.is_empty() {
        phrases.push("content changed".to_owned());
    }
    UpdateChange::Changed(phrases)
}

#[cfg(test)]
mod tests {
    use fleet_core::plugins::{PluginMcpServer, PluginPreview};
    use fleet_core::{ProjectId, SessionId, Timestamp};

    use super::*;

    fn member(name: &str) -> PluginMember {
        PluginMember {
            name: name.into(),
            description: String::new(),
        }
    }

    fn entry(name: &str, root: &str, skills: &[&str]) -> PluginEntry {
        PluginEntry {
            builtin: false,
            name: name.into(),
            version: Some("1.0.0".into()),
            description: None,
            source: PluginSource::Path {
                path: format!("/plugins/{name}").into(),
                root: None,
            },
            root: root.repeat(64)[..64].to_owned(),
            layouts: vec![PluginLayoutKind::Claude],
            agy_layout: false,
            inventory: PluginInventory {
                skills: skills.iter().map(|s| member(s)).collect(),
                ..PluginInventory::default()
            },
            warnings: Vec::new(),
            added_at: Timestamp(0),
        }
    }

    fn remove_p() -> PluginRequest {
        PluginRequest::Remove {
            name: "p".into(),
            delete_lists: false,
        }
    }

    fn add(source: &str) -> PluginRequest {
        PluginRequest::Add {
            source: PluginSource::Path {
                path: source.into(),
                root: None,
            },
        }
    }

    // -- operations --

    #[test]
    fn one_operation_runs_at_a_time_and_a_stale_answer_is_dropped() {
        let mut m = ManagerModel::default();
        let first = m.begin(add("/a"), None).expect("idle");
        assert!(m.begin(add("/b"), None).is_none(), "busy");
        assert!(m.is_busy());
        assert!(!m.finish(first + 1, Err("other".into())), "not ours");
        assert!(m.is_busy(), "the stale answer changed nothing");
        assert!(m.finish(first, Err("nope".into())));
        assert!(!m.is_busy());
        assert!(matches!(
            m.finished().map(|f| &f.outcome),
            Some(Outcome::Failed(message)) if message == "nope"
        ));
        let second = m.begin(add("/b"), None).expect("idle again");
        assert_ne!(first, second, "every operation has its own number");
        assert!(m.finished().is_none(), "starting clears the last outcome");
    }

    #[test]
    fn outcomes_name_what_happened() {
        let mut m = ManagerModel::default();
        let id = m.begin(add("/a"), None).expect("idle");
        let mut added = entry("ud-perf", "a", &["x"]);
        added.warnings = vec!["careful".into()];
        m.finish(id, Ok(PluginDone::Added(added)));
        assert_eq!(
            m.notice().map(|f| &f.outcome),
            Some(&Outcome::Added {
                name: "ud-perf".into(),
                warnings: vec!["careful".into()],
            })
        );
        m.dismiss();
        assert!(m.notice().is_none());

        let id = m
            .begin(
                PluginRequest::AddMarketplace {
                    source: PluginSource::Path {
                        path: "/m".into(),
                        root: None,
                    },
                    only: vec!["a".into(), "b".into()],
                },
                None,
            )
            .expect("idle");
        m.finish(
            id,
            Ok(PluginDone::MarketplaceAdded(vec![
                entry("a", "a", &[]),
                entry("b", "b", &[]),
            ])),
        );
        assert!(matches!(
            m.notice().map(|f| &f.outcome),
            Some(Outcome::MarketplaceAdded { names }) if names.len() == 2
        ));
    }

    #[test]
    fn a_preview_belongs_to_its_dialog_not_the_page() {
        let mut m = ManagerModel::default();
        let id = m
            .begin(
                PluginRequest::Preview {
                    source: PluginSource::Path {
                        path: "/m".into(),
                        root: None,
                    },
                },
                None,
            )
            .expect("idle");
        m.finish(id, Ok(PluginDone::Previewed(MarketplacePreview::default())));
        assert!(m.notice().is_none(), "the page shows no notice for it");
        assert!(matches!(m.outcome_of(id), Some(Outcome::Previewed(_))));
        assert!(m.outcome_of(id + 1).is_none());
        assert!(
            !PluginRequest::Preview {
                source: PluginSource::Path {
                    path: "/m".into(),
                    root: None
                }
            }
            .mutates()
        );
    }

    #[test]
    fn an_update_says_what_changed_or_that_nothing_did() {
        let mut m = ManagerModel::default();
        let before = entry("p", "a", &["one", "two"]);
        let catalog = [before.clone()];
        let update = |m: &mut ManagerModel, after: PluginEntry, changed: bool| {
            let id = m
                .begin(PluginRequest::Update { name: "p".into() }, Some(&catalog))
                .expect("idle");
            m.finish(
                id,
                Ok(PluginDone::Updated(PluginUpdate {
                    plugin: after,
                    changed,
                })),
            );
        };
        update(&mut m, before.clone(), false);
        assert_eq!(
            m.notice().map(|f| &f.outcome),
            Some(&Outcome::Updated {
                name: "p".into(),
                change: UpdateChange::Unchanged,
            })
        );
        update(&mut m, entry("p", "b", &["two", "three", "four"]), true);
        assert_eq!(
            m.notice().map(|f| &f.outcome),
            Some(&Outcome::Updated {
                name: "p".into(),
                change: UpdateChange::Changed(vec![
                    "2 skills added".into(),
                    "1 skill removed".into()
                ]),
            })
        );
    }

    #[test]
    fn describe_update_covers_members_servers_versions_and_bare_content() {
        let before = entry("p", "a", &["s"]);
        assert_eq!(describe_update(&before, &before), UpdateChange::Unchanged);
        let mut after = entry("p", "b", &["s"]);
        assert_eq!(
            describe_update(&before, &after),
            UpdateChange::Changed(vec!["content changed".into()])
        );
        after.version = Some("1.1.0".into());
        after.inventory.mcp_servers.push(PluginMcpServer {
            name: "m".into(),
            transport: "stdio".into(),
        });
        after.inventory.commands.push(member("c"));
        assert_eq!(
            describe_update(&before, &after),
            UpdateChange::Changed(vec![
                "1 command added".into(),
                "1 MCP server added".into(),
                "version 1.0.0 to 1.1.0".into(),
            ])
        );
    }

    #[test]
    fn removing_forgets_the_plugins_open_details_and_the_staged_removal_is_kept_apart() {
        let mut m = ManagerModel::default();
        m.toggle_expanded("p");
        assert!(m.is_expanded("p"));
        m.stage_removal("p".into());
        assert_eq!(m.staged_removal().map(CompactString::as_str), Some("p"));
        let id = m.begin(remove_p(), None).expect("idle");
        m.finish(id, Ok(PluginDone::Removed("p".into())));
        assert!(!m.is_expanded("p"));
        m.toggle_expanded("q");
        m.toggle_expanded("q");
        assert!(!m.is_expanded("q"), "a second click closes it");
    }

    #[test]
    fn newly_added_plugins_can_be_offered_to_the_panel_the_user_came_from() {
        let mut m = ManagerModel::default();
        let project = ProjectId::new();
        m.set_origin(Some(PluginTarget::Project(project)));
        assert!(m.enable_offer().is_none(), "nothing added yet");
        let id = m.begin(add("/a"), None).expect("idle");
        m.finish(id, Ok(PluginDone::Added(entry("p", "a", &[]))));
        let offer = m.enable_offer().expect("added from a project's panel");
        assert_eq!(offer.names, ["p"]);
        assert_eq!(offer.target, PluginTarget::Project(project));
        let id = m
            .begin(PluginRequest::Enable(offer.clone()), None)
            .expect("idle");
        assert!(m.notice().is_none(), "no success before the daemon answers");
        m.finish(id, Ok(PluginDone::Enabled(offer)));
        assert!(matches!(
            m.notice().map(|f| &f.outcome),
            Some(Outcome::Enabled { .. })
        ));
        assert!(m.enable_offer().is_none(), "taken once");
        m.set_origin(None);
        let id = m.begin(add("/b"), None).expect("idle");
        m.finish(id, Ok(PluginDone::Added(entry("q", "b", &[]))));
        assert!(m.enable_offer().is_none(), "the sidebar has no target");
    }

    #[test]
    fn refused_enables_keep_the_reason_and_only_the_current_reply_can_report_success() {
        for target in [
            PluginTarget::Project(ProjectId::new()),
            PluginTarget::Session(SessionId::new()),
        ] {
            let mut m = ManagerModel::default();
            let offer = EnableOffer {
                target,
                names: vec!["p".into()],
            };
            let request = PluginRequest::Enable(offer.clone());
            assert!(!request.mutates(), "enabling is not a catalog mutation");
            let refused = m.begin(request.clone(), None).expect("idle");
            assert!(
                m.notice().is_none(),
                "pending enable must not say Enabled: {target:?}"
            );
            m.finish(refused, Err("The target is no longer available".to_owned()));
            let notice = m.notice().expect("refusal is visible");
            assert_eq!(notice.request.failure(), "Could not enable the plugins");
            assert!(
                matches!(&notice.outcome, Outcome::Failed(reason) if reason == "The target is no longer available")
            );
            m.dismiss();
            assert!(m.notice().is_none(), "refusal is dismissible");
            let current = m.begin(request, None).expect("idle");
            assert!(!m.finish(refused, Ok(PluginDone::Enabled(offer.clone()))));
            assert!(m.is_busy(), "a late answer cannot settle another enable");
            m.finish(current, Ok(PluginDone::Enabled(offer)));
            assert!(
                matches!(m.notice().map(|n| &n.outcome), Some(Outcome::Enabled { target: at, .. }) if *at == target)
            );
        }
    }

    #[test]
    fn usage_is_unknown_until_listed_then_empty_for_plugins_nothing_selects() {
        let mut m = ManagerModel::default();
        assert!(m.usage("p").is_none());
        m.set_usage(vec![PluginUsage {
            plugin: "p".into(),
            projects: vec![ProjectId::new()],
            sessions: vec![SessionId::new()],
            sessions_total: 5,
            sessions_live: 2,
        }]);
        assert_eq!(m.usage("p").map(|u| u.sessions_total), Some(5));
        let q = m.usage("q").expect("listed, so q is simply unused");
        assert!(!q.is_used());
    }

    // -- forms --

    fn form(kind: SourceKind) -> SourceForm {
        SourceForm {
            kind,
            ..SourceForm::default()
        }
    }

    #[test]
    fn a_folder_must_be_absolute_and_expands_a_leading_tilde() {
        #[cfg(windows)]
        let (home, picked) = (Path::new(r"C:\home\me"), Path::new(r"C:\picked"));
        #[cfg(not(windows))]
        let (home, picked) = (Path::new("/home/me"), Path::new("/picked"));
        let mut f = form(SourceKind::Folder);
        assert_eq!(f.source(Some(home)), Err(SourceError::NoFolder));
        assert!(
            f.hint(Some(home)).is_none(),
            "nothing typed, nothing to say"
        );
        f.folder = "plugins/x".into();
        assert_eq!(f.source(Some(home)), Err(SourceError::NotAbsolute));
        assert_eq!(f.hint(Some(home)), Some(SourceError::NotAbsolute));
        f.folder = "  ~/code/plugins  ".into();
        assert_eq!(
            f.source(Some(home)),
            Ok(PluginSource::Path {
                path: home.join("code/plugins"),
                root: None,
            })
        );
        f.folder = "~//repo".into();
        assert_eq!(
            f.source(Some(home)),
            Ok(PluginSource::Path {
                path: home.join("repo"),
                root: None,
            })
        );
        #[cfg(windows)]
        {
            f.folder = r"  ~\code\plugins  ".into();
            assert_eq!(
                f.source(Some(home)),
                Ok(PluginSource::Path {
                    path: home.join(r"code\plugins"),
                    root: None,
                })
            );
            f.folder = r"~\\repo".into();
            assert_eq!(
                f.source(Some(home)),
                Ok(PluginSource::Path {
                    path: home.join("repo"),
                    root: None,
                })
            );
            f.folder = r"~/C:\repo".into();
            assert_eq!(f.source(Some(home)), Err(SourceError::NotAbsolute));
            f.folder = r"~\\C:\repo".into();
            assert_eq!(f.source(Some(home)), Err(SourceError::NotAbsolute));
            f.folder = r"  ~\code\plugins  ".into();
        }
        assert_eq!(
            f.source(None),
            Err(SourceError::NotAbsolute),
            "no home to expand"
        );
        f.set_folder(picked);
        assert_eq!(
            f.source(None),
            Ok(PluginSource::Path {
                path: picked.to_path_buf(),
                root: None,
            })
        );
    }

    #[test]
    fn a_repository_takes_a_url_and_optional_revision_and_subdirectory() {
        let mut f = form(SourceKind::Repository);
        assert_eq!(f.source(None), Err(SourceError::NoUrl));
        f.url = "https://example.com/a/b.git".into();
        assert_eq!(
            f.source(None),
            Ok(PluginSource::Git {
                url: "https://example.com/a/b.git".into(),
                rev: None,
                subdir: None,
            })
        );
        f.rev = " v1.2 ".into();
        f.subdir = "/plugins/ud-perf/".into();
        assert_eq!(f.source(None), Err(SourceError::BadSubdir), "absolute");
        f.subdir = "plugins/ud-perf/".into();
        assert_eq!(
            f.source(None),
            Ok(PluginSource::Git {
                url: "https://example.com/a/b.git".into(),
                rev: Some("v1.2".into()),
                subdir: Some("plugins/ud-perf".into()),
            })
        );
        f.subdir = "../escape".into();
        assert_eq!(f.source(None), Err(SourceError::BadSubdir));
        f.subdir.clear();
        f.rev = "--upload-pack=x".into();
        assert_eq!(f.source(None), Err(SourceError::BadRev));
        f.rev = "two words".into();
        assert_eq!(f.source(None), Err(SourceError::BadRev));
        f.rev.clear();
        f.url = "--config=x".into();
        assert_eq!(f.source(None), Err(SourceError::BadUrl));
        f.url = "https://exa mple.com".into();
        assert_eq!(f.source(None), Err(SourceError::BadUrl));
    }

    #[test]
    fn the_review_starts_with_everything_ticked() {
        let preview = |names: &[&str]| MarketplacePreview {
            plugins: names
                .iter()
                .map(|n| {
                    let e = entry(n, "a", &[]);
                    PluginPreview {
                        name: e.name,
                        version: e.version,
                        description: None,
                        source: e.source,
                        layouts: e.layouts,
                        agy_layout: e.agy_layout,
                        inventory: e.inventory,
                        warnings: Vec::new(),
                        effect: CatalogEffect::New,
                    }
                })
                .collect(),
            ..MarketplacePreview::default()
        };
        let mut r = Review::of(&preview(&["a", "b", "c"]));
        assert_eq!((r.len(), r.ticked_count()), (3, 3));
        r.toggle("b");
        assert_eq!(r.ticked(), ["a", "c"]);
        r.set_all(false);
        assert_eq!(r.ticked_count(), 0);
        r.set_all(true);
        assert_eq!(r.ticked().len(), 3);
        r.toggle("missing");
        assert_eq!(r.ticked_count(), 3, "an unknown name changes nothing");
        assert!(Review::of(&preview(&[])).is_empty());
        assert_eq!(
            r.rows().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
    }

    // -- words --

    #[test]
    fn urls_are_shown_without_scheme_or_credentials() {
        assert_eq!(
            redact_url("https://github.com/x/y.git"),
            "github.com/x/y.git"
        );
        assert_eq!(
            redact_url("https://user:s3cret@github.com/x/y.git"),
            "github.com/x/y.git"
        );
        assert_eq!(redact_url("ssh://git@host:2222/x/y"), "host:2222/x/y");
        assert_eq!(
            redact_url("git@github.com:x/y.git"),
            "git@github.com:x/y.git"
        );
        assert_eq!(redact_url("https://tok@host"), "host");
        assert_eq!(redact_url("https://h/x?made-up-key"), "h/x?***");
        assert!(
            !source_summary(&PluginSource::Git {
                url: "https://u:p@h/x".into(),
                rev: None,
                subdir: None,
            })
            .contains('p')
        );
    }

    #[test]
    fn sources_layouts_and_inventories_read_as_short_phrases() {
        assert_eq!(
            source_summary(&PluginSource::Git {
                url: "https://github.com/x/y.git".into(),
                rev: Some("main".into()),
                subdir: Some("plugins/p".into()),
            }),
            "github.com/x/y.git@main#plugins/p"
        );
        assert_eq!(
            source_summary(&PluginSource::Path {
                path: "/a/b".into(),
                root: None,
            }),
            "/a/b"
        );
        assert_eq!(
            source_kind(&PluginSource::Path {
                path: "/a".into(),
                root: None
            }),
            "Folder"
        );
        assert_eq!(layout_label(PluginLayoutKind::Source), "agent-plugins");

        let mut inv = PluginInventory::default();
        assert_eq!(provides_summary(&inv), "Provides nothing");
        inv.skills = vec![member("a")];
        inv.commands = vec![member("b"), member("c")];
        inv.mcp_servers = vec![PluginMcpServer {
            name: "m".into(),
            transport: "http".into(),
        }];
        assert_eq!(provides_summary(&inv), "1 skill, 2 commands, 1 MCP server");
    }

    #[test]
    fn usage_reads_as_who_uses_it() {
        let mut u = PluginUsage {
            plugin: "p".into(),
            projects: Vec::new(),
            sessions: Vec::new(),
            sessions_total: 0,
            sessions_live: 0,
        };
        assert_eq!(usage_summary(&u), "Not used");
        u.projects = vec![ProjectId::new()];
        assert_eq!(usage_summary(&u), "Used by 1 project");
        u.sessions_total = 12;
        u.sessions_live = 3;
        assert_eq!(usage_summary(&u), "Used by 1 project, 12 sessions (3 live)");
        u.projects.clear();
        u.sessions_total = 1;
        u.sessions_live = 0;
        assert_eq!(usage_summary(&u), "Used by 1 session");
    }

    #[test]
    fn progress_and_failures_name_the_operation() {
        let git = PluginRequest::Add {
            source: PluginSource::Git {
                url: "u".into(),
                rev: None,
                subdir: None,
            },
        };
        assert_eq!(git.progress(), "Cloning the plugin");
        assert_eq!(add("/a").progress(), "Reading the plugin");
        assert_eq!(
            PluginRequest::Update { name: "p".into() }.failure(),
            "Could not update p"
        );
        assert_eq!(
            PluginRequest::AddMarketplace {
                source: PluginSource::Path {
                    path: "/m".into(),
                    root: None
                },
                only: vec!["a".into()],
            }
            .progress(),
            "Adding 1 plugin from the marketplace"
        );
        assert!(git.source().is_some());
        assert!(remove_p().source().is_none());
    }
}
