//! Judging items against what fleet already has.
//!
//! A reader (`fleet-import`) says what a source holds; this module says what
//! each item would be in fleet: new, already there, in the way of something
//! else, or impossible, and, for a new one, the [`Action`] that brings it in.
//! The same judgement produces the plan an interface shows and the work
//! `apply` does, so the two cannot disagree about a name or a source.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};

use fleet_core::ProjectId;
use fleet_core::address::shown;
use fleet_core::import::{ImportFact, ImportItem, ImportNote, ImportState};
use fleet_core::mcp_servers::{McpServerEntry, McpServerSource};
use fleet_core::model::{Project, ProjectSource};
use fleet_core::plugins::{PluginEntry, PluginSource};
use fleet_git::{Priority, attach};
use fleet_import::{GitOrigin, Intent, McpIntent, ProjectIntent, SkillIntent, SourceItem};

use super::wrapper::{StagingDirError, WrapperRejectKind, WrapperRejection};
use crate::kernel::Deps;
use crate::projects::{CheckoutKey, checkout_key};

/// What fleet has, read once per scan or apply.
#[derive(Debug)]
pub(super) struct FleetView {
    /// Every project.
    pub(super) projects: Vec<Project>,
    /// Lookups into `projects`.
    pub(super) index: ProjectIndex,
    /// The plugin catalog, by name.
    pub(super) plugins: HashMap<String, PluginEntry>,
    /// Managed MCP servers, by catalog name.
    pub(super) mcp_servers: HashMap<String, McpServerEntry>,
    /// Where wrapper plugins of this source are staged.
    pub(super) staging: PathBuf,
    /// The configured spelling, retained for catalog paths recorded before
    /// the staging directory existed and could be canonicalized.
    pub(super) configured_staging: PathBuf,
    /// `item id -> wrapper plugin` from the staging ledgers.
    pub(super) ledgers: HashMap<String, String>,
    pub(super) conflicts: HashMap<String, String>,
    /// Wrapper plugins whose directory or staging ledger was rejected.
    pub(super) rejected_ledgers: BTreeMap<String, WrapperRejection>,
    /// Set when the staging directory itself could not be opened safely.
    pub(super) staging_ledger_error: Option<StagingDirError>,
    /// Fleet's own data directory (never a project's checkout).
    pub(super) home: PathBuf,
    /// Whether `AddProject` can seed a remote project from a local clone.
    pub(super) seeding: bool,
}

#[cfg(test)]
thread_local! {
    static PLUGIN_SCAN_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Pre-indexed legacy MCP wrapper lookups built once per [`FleetView`].
#[derive(Debug, Default)]
pub(super) struct McpWrapperIndex {
    /// Set when a staging error prevents verifying an owned legacy MCP wrapper.
    staging_blocks_all: bool,
    /// Server names matched by catalog `canopy-mcp-*` wrappers during a staging error.
    staging_matched_servers: HashSet<String>,
    /// Server name -> lexicographically smallest rejected `canopy-mcp-*` plugin matching it.
    direct_rejected: HashMap<String, String>,
    /// Lexicographically smallest owned rejected `canopy-mcp-*` plugin for fallback conflicts.
    fallback_rejected: Option<String>,
}

impl McpWrapperIndex {
    pub(super) fn build(view: &FleetView) -> Self {
        if view.staging_ledger_error.is_none() && view.rejected_ledgers.is_empty() {
            return Self::default();
        }
        let mut index = Self::default();
        let has_staging_error = view.staging_ledger_error.is_some();
        for (plugin, entry) in &view.plugins {
            #[cfg(test)]
            PLUGIN_SCAN_VISITS.with(|count| count.set(count.get() + 1));

            let Some(suffix) = plugin.strip_prefix("canopy-mcp-") else {
                continue;
            };
            let owned = view.is_owned(entry, plugin);
            if has_staging_error {
                if owned {
                    index.staging_blocks_all = true;
                }
                if !suffix.is_empty() {
                    index.staging_matched_servers.insert(suffix.to_owned());
                }
                for server in &entry.inventory.mcp_servers {
                    index
                        .staging_matched_servers
                        .insert(server.name.to_string());
                }
            } else if view.rejected_ledgers.contains_key(plugin) {
                if !suffix.is_empty() {
                    insert_smallest(&mut index.direct_rejected, suffix, plugin);
                }
                for server in &entry.inventory.mcp_servers {
                    insert_smallest(&mut index.direct_rejected, &server.name, plugin);
                }
                if owned
                    && index
                        .fallback_rejected
                        .as_deref()
                        .is_none_or(|best| plugin.as_str() < best)
                {
                    index.fallback_rejected = Some(plugin.clone());
                }
            }
        }
        index
    }
}

fn insert_smallest(map: &mut HashMap<String, String>, key: &str, plugin: &str) {
    match map.get_mut(key) {
        Some(best) if plugin < best.as_str() => {
            best.clear();
            best.push_str(plugin);
        }
        Some(_) => {}
        None => {
            map.insert(key.to_owned(), plugin.to_owned());
        }
    }
}

impl FleetView {
    pub(super) fn is_owned(&self, entry: &PluginEntry, name: &str) -> bool {
        super::wrapper::owns(entry, name, &self.staging, &self.configured_staging)
    }

    /// Returns a conflict message if a staging-directory error or rejected
    /// legacy MCP wrapper ledger prevents verifying ownership for `intent`.
    pub(super) fn mcp_ledger_conflict(
        &self,
        index: &McpWrapperIndex,
        intent: &McpIntent,
    ) -> Option<String> {
        let action = format!("importing `{}`", intent.name);
        if let Some(error) = &self.staging_ledger_error {
            let blocked =
                index.staging_blocks_all || index.staging_matched_servers.contains(&intent.name);
            return blocked.then(|| staging_dir_conflict_reason(error, &action));
        }
        if let Some(plugin) = index.direct_rejected.get(&intent.name)
            && let Some(rejection) = self.rejected_ledgers.get(plugin)
        {
            return Some(wrapper_rejection_reason(plugin, rejection, &action, true));
        }
        if let Some(plugin) = index.fallback_rejected.as_deref()
            && let Some(rejection) = self.rejected_ledgers.get(plugin)
        {
            return Some(wrapper_rejection_reason(plugin, rejection, &action, false));
        }
        None
    }
}

fn staging_dir_conflict_reason(error: &StagingDirError, action: &str) -> String {
    format!(
        "The {} could not be verified ({}); remove any symbolic link or reparse point \
         and restore directory access, then rescan before {action}",
        error.level.label(),
        error.detail
    )
}

fn wrapper_rejection_reason(
    plugin: &str,
    rejection: &WrapperRejection,
    action: &str,
    direct: bool,
) -> String {
    match rejection.kind {
        WrapperRejectKind::RefusedLink => {
            if direct {
                format!(
                    "Staged wrapper `{plugin}` was refused ({}); remove or replace the \
                     symbolic link or reparse point and rescan before {action}",
                    rejection.detail
                )
            } else {
                format!(
                    "Cannot verify wrapper ownership because staged wrapper `{plugin}` was \
                     refused ({}); remove or replace the symbolic link or reparse point and \
                     rescan before {action}",
                    rejection.detail
                )
            }
        }
        WrapperRejectKind::RejectedLedger => {
            if direct {
                format!(
                    "Wrapper `{plugin}` has a rejected importer ledger ({}); repair or remove \
                     its `import.json` ledger (at most 1 MiB) and rescan before {action}",
                    rejection.detail
                )
            } else {
                format!(
                    "Cannot verify wrapper ownership because legacy wrapper `{plugin}` has a \
                     rejected importer ledger ({}); repair or remove its `import.json` ledger \
                     (at most 1 MiB) and rescan before {action}",
                    rejection.detail
                )
            }
        }
    }
}

/// What the git probe of a checkout found.
#[derive(Debug, Clone, Default)]
pub(super) struct Probe {
    /// The checkout's canonical path.
    pub(super) canonical: Option<PathBuf>,
    /// Resolved checkout key for `canonical` (computed on a blocking worker).
    pub(super) checkout_key: Option<CheckoutKey>,
    /// `remote.origin.url`, credentials removed.
    pub(super) origin: Option<String>,
    /// Why the checkout path cannot be used on this host.
    pub(super) unavailable: Option<String>,
}

#[cfg(windows)]
fn read_origin_bytes(cfg: Option<&[u8]>) -> attach::OriginRead {
    cfg.and_then(|b| std::str::from_utf8(b).ok())
        .map_or(attach::OriginRead::NeedsGit, attach::origin_from_config)
}

#[cfg(windows)]
async fn probe_windows_start(
    repo: &Path,
    home: Option<PathBuf>,
    override_drive: Option<fn(u8) -> bool>,
    read_origin: impl FnOnce(&Path, Option<&[u8]>) -> attach::OriginRead + Send + 'static,
) -> Result<(PathBuf, CheckoutKey, attach::OriginRead), Option<String>> {
    let owned = repo.to_path_buf();
    let res = tokio::task::spawn_blocking(move || {
        let r = crate::projects::resolve_local_checkout_with_config(&owned, override_drive);
        let ok = r.is_ok() || matches!(&r, Err(e) if e.kind() == std::io::ErrorKind::NotFound);
        let p = r.as_ref().map_or(owned.as_path(), |(c, _, _)| c.as_path());
        if ok && home.is_some_and(|h| crate::projects::windows_path_within_dir_deny(p, &h)) {
            return Err(std::io::ErrorKind::AlreadyExists.into());
        }
        let (canon, key, cfgs) = r?;
        let read = read_origin(&canon, cfgs.first().map(Vec::as_slice));
        Ok::<_, std::io::Error>((canon, key, read))
    })
    .await;
    match res {
        Ok(Ok(ok)) => Ok(ok),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(Some(
            "The checkout is inside fleet's own data directory".into(),
        )),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => Err(None),
        Ok(Err(e)) => Err(Some(
            fleet_import::windows_checkout_refusal(&e).map_or_else(
                || format!("Cannot inspect checkout path: {e}"),
                str::to_owned,
            ),
        )),
        Err(_) => Err(Some("Cannot inspect checkout path".to_owned())),
    }
}

/// Reads a checkout without changing it: its canonical path and `origin`.
pub(super) async fn probe(deps: &Deps, repo: &Path) -> Probe {
    #[cfg(windows)]
    let h = Some(deps.paths.home.clone());
    #[cfg(windows)]
    let (canonical, checkout_key, read) =
        match probe_windows_start(repo, h, None, |_, c| read_origin_bytes(c)).await {
            Ok((c, k, r)) => (Some(c), Some(k), r),
            Err(unavailable) => {
                return Probe {
                    unavailable,
                    ..Probe::default()
                };
            }
        };
    #[cfg(not(windows))]
    let canonical = tokio::fs::canonicalize(repo).await.ok();
    let target = canonical.as_deref().unwrap_or(repo);
    // The config file answers almost always, at the cost of a few small reads;
    // `git config` (35-60 ms a process, per project) only for what it cannot
    // read with certainty.
    #[cfg(not(windows))]
    let (read, checkout_key) = {
        let target = target.to_owned();
        let key_path = canonical.clone();
        tokio::task::spawn_blocking(move || {
            let read = attach::read_origin_url(&target);
            let key = key_path.as_deref().map(checkout_key);
            (read, key)
        })
        .await
        .unwrap_or((attach::OriginRead::NeedsGit, None))
    };
    let origin = match read {
        attach::OriginRead::Url(url) => Some(url),
        attach::OriginRead::NoOrigin => None,
        attach::OriginRead::NeedsGit => attach::origin_url(&deps.git, target, Priority::Background)
            .await
            .ok()
            .flatten(),
    }
    .map(|url| strip_credentials(&url))
    .filter(|url| !url.is_empty());
    Probe {
        canonical,
        checkout_key,
        origin,
        unavailable: None,
    }
}

/// `https://user:pass@host/x` -> `https://host/x`.
pub(super) fn strip_credentials(url: &str) -> String {
    let url = url.trim();
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    let (authority, tail) = rest
        .split_once('/')
        .map_or((rest, None), |(a, t)| (a, Some(t)));
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    match tail {
        Some(tail) => format!("{scheme}://{host}/{tail}"),
        None => format!("{scheme}://{host}"),
    }
}

/// What to do to import one item.
#[derive(Debug, Clone)]
pub(super) enum Action {
    /// Nothing: it is settled (already imported, in conflict, unavailable).
    None,
    /// Register a project.
    AddProject {
        source: ProjectSource,
        /// A local clone to seed the mirror from (see [`managed_clone`]).
        seed_from: Option<PathBuf>,
    },
    /// Ingest every plugin of a marketplace repository.
    AddMarketplace { url: String },
    /// Ingest one plugin from git.
    AddPlugin { origin: GitOrigin },
    /// Add a skill to its wrapper plugin.
    AddSkill,
    /// Add one managed server.
    AddMcp { name: String },
    /// Atomically replace an importer-owned wrapper with a managed server.
    MigrateMcp {
        plugin: String,
        expected_root: String,
        source_item: String,
    },
}

/// The verdict on one item.
#[derive(Debug)]
pub(super) struct Judged<'a> {
    pub(super) item: &'a SourceItem,
    pub(super) state: ImportState,
    pub(super) reason: Option<String>,
    pub(super) fleet_ref: Option<String>,
    /// Facts fleet adds to the reader's.
    pub(super) facts: Vec<ImportFact>,
    /// Notes fleet adds to the reader's.
    pub(super) notes: Vec<ImportNote>,
    pub(super) action: Action,
    /// The fleet project the item already is, for attaching its worktrees.
    pub(super) existing_project: Option<ProjectId>,
}

impl Judged<'_> {
    fn settled(item: &SourceItem, state: ImportState, reason: impl Into<String>) -> Judged<'_> {
        Judged {
            item,
            state,
            reason: Some(reason.into()),
            fleet_ref: None,
            facts: Vec::new(),
            notes: Vec::new(),
            action: Action::None,
            existing_project: None,
        }
    }

    fn new_item(item: &SourceItem, action: Action) -> Judged<'_> {
        Judged {
            item,
            state: ImportState::New,
            reason: None,
            fleet_ref: None,
            facts: Vec::new(),
            notes: Vec::new(),
            action,
            existing_project: None,
        }
    }

    fn already<'a>(item: &'a SourceItem, fleet_ref: &str, reason: impl Into<String>) -> Judged<'a> {
        Judged {
            fleet_ref: Some(fleet_ref.to_owned()),
            ..Judged::settled(item, ImportState::AlreadyImported, reason)
        }
    }

    /// The wire item.
    pub(super) fn to_item(&self) -> ImportItem {
        let worktrees = match &self.item.intent {
            Intent::Project(p) => u32::try_from(p.worktrees.len()).unwrap_or(u32::MAX),
            _ => 0,
        };
        let mut out = self.item.to_item(
            self.state,
            self.reason
                .clone()
                .or_else(|| self.item.unavailable.clone()),
            self.fleet_ref.clone(),
            worktrees,
        );
        out.facts.extend(self.facts.iter().cloned());
        out.notes.extend(self.notes.iter().cloned());
        out
    }
}

/// Judges `items`. `probes` holds the git probe of every project item that is
/// to be judged (by index); a project item without one is judged from the
/// source's facts alone.
pub(super) fn judge<'a>(
    view: &FleetView,
    items: &'a [SourceItem],
    probes: &HashMap<usize, Probe>,
) -> Vec<Judged<'a>> {
    let mcp_wrappers = McpWrapperIndex::build(view);
    let mcp_names = assign_mcp_names(view, &mcp_wrappers, items);
    items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            if let Some(reason) = &item.unavailable {
                return Judged::settled(item, ImportState::Unavailable, reason.clone());
            }
            let plugin = match &item.intent {
                Intent::Plugin(p) => Some(&p.name),
                Intent::Skill(s) => Some(&s.plugin),
                Intent::McpMigration { plugin, .. } => Some(plugin),
                _ => view.ledgers.get(item.id.as_str()),
            };
            let entry = plugin.and_then(|name| view.plugins.get(name));
            if let Some(entry) = entry.filter(|entry| entry.root.is_empty()) {
                let error = crate::plugins::unreadable_entry(&entry.name);
                return Judged::settled(item, ImportState::Conflict, error.message);
            }
            match &item.intent {
                Intent::Project(intent) => judge_project(view, item, intent, probes.get(&index)),
                Intent::Marketplace(m) => judge_marketplace(view, item, &m.url),
                Intent::Plugin(p) => judge_plugin(view, item, &p.name, &p.origin),
                Intent::Skill(s) => judge_skill(view, item, s),
                Intent::McpServer(m) => {
                    judge_mcp(view, &mcp_wrappers, item, m, mcp_names.get(&index))
                }
                Intent::McpMigration { plugin, server } => {
                    judge_mcp_migration(view, items, item, plugin, server)
                }
            }
        })
        .collect()
}

// ---- projects ------------------------------------------------------------------

fn judge_project<'a>(
    view: &FleetView,
    item: &'a SourceItem,
    intent: &ProjectIntent,
    probe: Option<&Probe>,
) -> Judged<'a> {
    #[cfg(windows)]
    let probed = probe.is_some();
    let probe = probe.cloned().unwrap_or_default();
    if let Some(reason) = &probe.unavailable {
        return Judged::settled(item, ImportState::Unavailable, reason.clone());
    }
    #[cfg(windows)]
    let in_home = |_: &Path| !probed;
    #[cfg(not(windows))]
    let in_home = |r: &Path| r.starts_with(&view.home);
    if let Some(repo) = probe.canonical.as_ref().or(intent.repo.as_ref())
        && in_home(repo)
    {
        return Judged::settled(
            item,
            ImportState::Unavailable,
            "The checkout is inside fleet's own data directory",
        );
    }
    let remote = probe.origin.clone().or_else(|| {
        intent
            .remote_hint
            .as_deref()
            .map(strip_credentials)
            .filter(|u| !u.is_empty())
    });
    let mut facts = Vec::new();
    if let Some(origin) = &probe.origin {
        facts.push(ImportFact::new("Remote", shown(origin)));
    }
    if let Some(existing) = find_project(
        view,
        probe.checkout_key.as_ref(),
        probe.canonical.as_deref(),
        remote.as_deref(),
    ) {
        let mut judged = Judged::already(
            item,
            existing.slug.as_str(),
            format!("Already a fleet project ({})", existing.slug),
        );
        judged.facts = facts;
        judged.existing_project = Some(existing.id);
        return judged;
    }
    let mapping = match (&intent.repo, &probe, &remote) {
        (Some(path), probe, Some(url)) if intent.managed_by_source => {
            let clone = probe.canonical.clone().unwrap_or_else(|| path.clone());
            managed_clone(url, &clone, view.seeding)
        }
        (Some(path), probe, None) if intent.managed_by_source => {
            let path = probe.canonical.clone().unwrap_or_else(|| path.clone());
            Mapping {
                how: format!("Mirror of {}", path.display()),
                note: Some(ImportNote::warning(
                    "Canopy keeps this clone in its own data directory and it has no remote; \
                     fleet mirrors it from there, so it will not follow upstream changes",
                )),
                source: ProjectSource::Local { path },
                seed_from: None,
            }
        }
        (Some(path), probe, _) => {
            let path = probe.canonical.clone().unwrap_or_else(|| path.clone());
            Mapping {
                how: format!("Mirror of {}", path.display()),
                note: None,
                source: ProjectSource::Local { path },
                seed_from: None,
            }
        }
        (None, _, Some(url)) => Mapping {
            how: format!("Will clone from {}", shown(url)),
            note: None,
            source: ProjectSource::Remote { url: url.clone() },
            seed_from: None,
        },
        (None, _, None) => {
            return Judged::settled(
                item,
                ImportState::Unavailable,
                "There is no checkout and no remote URL to import from",
            );
        }
    };
    facts.push(ImportFact::new("Imported as", mapping.how));
    let mut judged = Judged::new_item(
        item,
        Action::AddProject {
            source: mapping.source,
            seed_from: mapping.seed_from,
        },
    );
    judged.facts = facts;
    judged.notes = mapping.note.into_iter().collect();
    judged
}

/// How a repository enters fleet: what `AddProject` is given, and the words
/// the plan uses for it.
#[derive(Debug, PartialEq, Eq)]
struct Mapping {
    source: ProjectSource,
    /// A local clone to build the mirror from instead of downloading it
    /// (`AddProject` "remote source + local seed"); only ever set while
    /// seeding is available.
    seed_from: Option<PathBuf>,
    /// The plan's "Imported as" fact.
    how: String,
    note: Option<ImportNote>,
}

/// A clone Canopy keeps in its own data directory and that has a remote.
///
/// Mirroring that folder would make the mirror's `origin` a private path that
/// stops updating, so the project is a `Remote` one. With seeding the mirror
/// is built from Canopy's clone (nothing is downloaded, `origin` is the real
/// remote, Canopy's clone is only read); without it, the repository is cloned
/// from the remote.
///
/// `seeding` says whether the daemon can build a mirror from a local clone
/// (`ImportService::seeding_supported`, the `add_project.seed_from` feature).
fn managed_clone(url: &str, clone: &Path, seeding: bool) -> Mapping {
    let source = ProjectSource::Remote {
        url: url.to_owned(),
    };
    if seeding {
        Mapping {
            how: format!(
                "Seeded from Canopy's clone (no download); remote {}",
                shown(url)
            ),
            note: Some(ImportNote::info(
                "Canopy keeps this clone in its own data directory. fleet builds its own \
                 mirror from it and points it at the remote, so nothing is downloaded; \
                 Canopy's clone is only read, and not kept as the project's checkout",
            )),
            source,
            seed_from: Some(clone.to_path_buf()),
        }
    } else {
        Mapping {
            how: format!("Will clone from {}", shown(url)),
            note: Some(ImportNote::info(
                "Canopy keeps this clone in its own data directory, so fleet clones the \
                 repository from its remote instead of mirroring that folder",
            )),
            source,
            seed_from: None,
        }
    }
}

/// The project that is already this repository: same checkout, or a remote
/// project with the same (normalized) URL.
fn find_project<'v>(
    view: &'v FleetView,
    key: Option<&CheckoutKey>,
    canonical: Option<&Path>,
    remote: Option<&str>,
) -> Option<&'v Project> {
    let remote = remote.map(attach::normalize_url);
    view.index
        .find_key(key, canonical, remote.as_deref())
        .map(|at| &view.projects[at])
}

/// Projects by the checkout and the remote they stand for, so judging an item
/// is a lookup and not a walk over every project (with two allocations per
/// project to normalise its URL). Built once per request.
#[derive(Debug, Default)]
pub(super) struct ProjectIndex {
    /// Local path (a project's `local_repo` or `Local` source) -> position of
    /// the first project that has it.
    by_checkout: HashMap<CheckoutKey, usize>,
    /// Normalised URL of a `Remote` project -> position of the first one.
    by_remote: HashMap<String, usize>,
}

impl ProjectIndex {
    #[cfg(test)]
    pub(super) fn build(projects: &[Project]) -> Self {
        Self::build_with(projects, true, checkout_key)
    }

    pub(super) fn build_with<'a>(
        projects: &'a [Project],
        include_checkouts: bool,
        mut key_fn: impl FnMut(&Path) -> CheckoutKey,
    ) -> Self {
        let mut index = Self::default();
        let mut seen: HashMap<&'a Path, CheckoutKey> = HashMap::new();
        let mut resolve = |path: &'a Path| seen.entry(path).or_insert_with(|| key_fn(path)).clone();
        for (at, project) in projects.iter().enumerate() {
            if include_checkouts && let Some(repo) = &project.local_repo {
                index.by_checkout.entry(resolve(repo)).or_insert(at);
            }
            match &project.source {
                ProjectSource::Local { path } => {
                    if include_checkouts {
                        index.by_checkout.entry(resolve(path)).or_insert(at);
                    }
                }
                ProjectSource::Remote { url } => {
                    index
                        .by_remote
                        .entry(attach::normalize_url(url))
                        .or_insert(at);
                }
            }
        }
        index
    }

    /// The earliest project that is the same checkout or the same (already
    /// normalised) remote.
    fn find_key(
        &self,
        key: Option<&CheckoutKey>,
        checkout: Option<&Path>,
        remote: Option<&str>,
    ) -> Option<usize> {
        let by_checkout = if let Some(key) = key {
            self.by_checkout.get(key)
        } else {
            checkout.and_then(|c| self.by_checkout.get(&checkout_key(c)))
        };
        let by_remote = remote.and_then(|r| self.by_remote.get(r));
        by_checkout.into_iter().chain(by_remote).min().copied()
    }

    #[cfg(all(windows, test))]
    fn find(&self, checkout: Option<&Path>, remote: Option<&str>) -> Option<usize> {
        self.find_key(None, checkout, remote)
    }
}

// ---- plugins --------------------------------------------------------------------

fn judge_marketplace<'a>(view: &FleetView, item: &'a SourceItem, url: &str) -> Judged<'a> {
    let wanted = attach::normalize_url(url);
    let existing = view.plugins.values().find(|entry| {
        matches!(&entry.source, PluginSource::Git { url, .. } if attach::normalize_url(url) == wanted)
    });
    match existing {
        Some(entry) => Judged::already(
            item,
            entry.name.as_str(),
            "Plugins from this repository are already in the catalog",
        ),
        None => Judged::new_item(
            item,
            Action::AddMarketplace {
                url: url.to_owned(),
            },
        ),
    }
}

fn judge_plugin<'a>(
    view: &FleetView,
    item: &'a SourceItem,
    name: &str,
    origin: &GitOrigin,
) -> Judged<'a> {
    if let Some(entry) = view.plugins.get(name) {
        return Judged::already(item, entry.name.as_str(), "Already in the plugin catalog");
    }
    Judged::new_item(
        item,
        Action::AddPlugin {
            origin: origin.clone(),
        },
    )
}

fn judge_skill<'a>(view: &FleetView, item: &'a SourceItem, intent: &SkillIntent) -> Judged<'a> {
    if let Some(entry) = view.plugins.get(&intent.plugin)
        && !view.is_owned(entry, &intent.plugin)
    {
        return Judged::settled(
            item,
            ImportState::Conflict,
            format!(
                "A plugin named `{}` is already in the catalog and was not made by an import",
                intent.plugin
            ),
        );
    }
    let action = format!("importing skill `{}`", intent.skill);
    if let Some(error) = &view.staging_ledger_error {
        return Judged::settled(
            item,
            ImportState::Conflict,
            staging_dir_conflict_reason(error, &action),
        );
    }
    if let Some(rejection) = view.rejected_ledgers.get(&intent.plugin) {
        return Judged::settled(
            item,
            ImportState::Conflict,
            wrapper_rejection_reason(&intent.plugin, rejection, &action, true),
        );
    }
    if let Some(reason) = view.conflicts.get(&intent.plugin) {
        return Judged::settled(item, ImportState::Conflict, reason.clone());
    }
    if let Some(entry) = view.plugins.get(&intent.plugin) {
        let in_catalog = entry
            .inventory
            .skills
            .iter()
            .any(|s| s.name == intent.member);
        let ledgered = view.ledgers.get(item.id.as_str()) == Some(&intent.plugin);
        if in_catalog && ledgered {
            return Judged::already(
                item,
                &intent.plugin,
                format!("Already in the plugin `{}`", intent.plugin),
            );
        }
    }
    Judged::new_item(item, Action::AddSkill)
}

fn judge_mcp<'a>(
    view: &FleetView,
    mcp_wrappers: &McpWrapperIndex,
    item: &'a SourceItem,
    intent: &McpIntent,
    name: Option<&Option<String>>,
) -> Judged<'a> {
    if let Some(entry) = imported_mcp(view, item.id.as_str()) {
        return Judged::already(
            item,
            entry.config.name.as_str(),
            format!(
                "Already imported as the managed server `{}`",
                entry.config.name
            ),
        );
    }

    if let Some(plugin) = view.ledgers.get(item.id.as_str())
        && let Some(entry) = view.plugins.get(plugin)
    {
        let reason = if view.is_owned(entry, plugin) {
            format!(
                "This server is already wrapped by `{plugin}`; select its MCP migration item instead"
            )
        } else {
            format!(
                "The import ledger points to `{plugin}`, but fleet cannot verify that wrapper's exact staged path"
            )
        };
        return Judged::settled(item, ImportState::Conflict, reason);
    }

    if let Some(reason) = view.mcp_ledger_conflict(mcp_wrappers, intent) {
        return Judged::settled(item, ImportState::Conflict, reason);
    }

    let Some(Some(name)) = name else {
        return Judged::settled(
            item,
            ImportState::Conflict,
            format!(
                "No managed MCP server name is available for `{}`",
                intent.name
            ),
        );
    };
    if view.mcp_servers.contains_key(name) {
        return Judged::settled(
            item,
            ImportState::Conflict,
            format!("A managed MCP server named `{name}` already exists and was not replaced"),
        );
    }
    let mut judged = Judged::new_item(item, Action::AddMcp { name: name.clone() });
    if name != &intent.name {
        judged
            .facts
            .push(ImportFact::new("Managed name", name.clone()));
    }
    judged
}

fn judge_mcp_migration<'a>(
    view: &FleetView,
    items: &[SourceItem],
    item: &'a SourceItem,
    plugin: &str,
    server: &Result<McpIntent, String>,
) -> Judged<'a> {
    let server = match server {
        Ok(server) => server,
        Err(reason) => return Judged::settled(item, ImportState::Unavailable, reason.clone()),
    };
    let Some(source_item) = source_item_fact(item) else {
        return Judged::settled(
            item,
            ImportState::Conflict,
            "The wrapper ledger does not identify its original MCP item",
        );
    };
    let source_matches = items.iter().any(|candidate| {
        candidate.id.as_str() == source_item
            && matches!(&candidate.intent, Intent::McpServer(scanned) if scanned.name == server.name)
    });
    if !source_matches {
        return Judged::settled(
            item,
            ImportState::Conflict,
            "The wrapper no longer matches its scanned Canopy server; rescan before migrating",
        );
    }
    if let Some(error) = &view.staging_ledger_error {
        return Judged::settled(
            item,
            ImportState::Conflict,
            staging_dir_conflict_reason(error, &format!("migrating `{plugin}`")),
        );
    }
    if view
        .ledgers
        .get(source_item)
        .is_none_or(|ledger_plugin| ledger_plugin != plugin)
    {
        let reason = if let Some(rejection) = view.rejected_ledgers.get(plugin) {
            wrapper_rejection_reason(plugin, rejection, &format!("migrating `{plugin}`"), true)
        } else {
            format!("The original MCP item is not recorded in `{plugin}`'s importer ledger")
        };
        return Judged::settled(item, ImportState::Conflict, reason);
    }
    if let Some(existing) = imported_mcp(view, source_item) {
        return Judged::already(
            item,
            existing.config.name.as_str(),
            format!(
                "Already imported as the managed server `{}`",
                existing.config.name
            ),
        );
    }
    let Some(entry) = view.plugins.get(plugin) else {
        return Judged::settled(
            item,
            ImportState::Conflict,
            format!("The wrapper plugin `{plugin}` is no longer in the catalog"),
        );
    };
    if !view.is_owned(entry, plugin) {
        return Judged::settled(
            item,
            ImportState::Conflict,
            format!("A plugin named `{plugin}` is not the exact staged importer-owned wrapper"),
        );
    }
    if view.mcp_servers.contains_key(&server.name) {
        return Judged::settled(
            item,
            ImportState::Conflict,
            format!(
                "A managed MCP server named `{}` already exists and was not replaced",
                server.name
            ),
        );
    }
    let mut judged = Judged::new_item(
        item,
        Action::MigrateMcp {
            plugin: plugin.to_owned(),
            expected_root: entry.root.clone(),
            source_item: source_item.to_owned(),
        },
    );
    judged.fleet_ref = Some(server.name.clone());
    judged.facts.push(ImportFact::new("Plugin", plugin));
    judged
}

fn source_item_fact(item: &SourceItem) -> Option<&str> {
    item.facts
        .iter()
        .find(|fact| fact.label == "Source item")
        .map(|fact| fact.value.as_str())
}

fn imported_mcp<'a>(view: &'a FleetView, item: &str) -> Option<&'a McpServerEntry> {
    view.mcp_servers.values().find(|entry| {
        matches!(
            &entry.config.source,
            McpServerSource::Import { tool, item: imported }
                if tool == "canopy" && imported == item
        )
    })
}

/// Assign managed-server names in source order. Distinct source items with a
/// repeated candidate get a stable four-hex suffix; an existing catalog name
/// remains a conflict so a user's server is never silently renamed around.
fn assign_mcp_names(
    view: &FleetView,
    mcp_wrappers: &McpWrapperIndex,
    items: &[SourceItem],
) -> HashMap<usize, Option<String>> {
    let mut assigned: HashMap<usize, Option<String>> = HashMap::new();
    let mut used: HashSet<String> = HashSet::new();
    let mcp: Vec<(usize, &McpIntent, &SourceItem)> = items
        .iter()
        .enumerate()
        .filter_map(|(i, item)| match &item.intent {
            Intent::McpServer(m) if item.unavailable.is_none() => Some((i, m, item)),
            _ => None,
        })
        .collect();
    for (index, intent, item) in &mcp {
        if imported_mcp(view, item.id.as_str()).is_some() {
            assigned.insert(*index, None);
            continue;
        }
        if let Some(plugin) = view.ledgers.get(item.id.as_str())
            && view.plugins.contains_key(plugin)
        {
            assigned.insert(*index, None);
            continue;
        }
        if view.mcp_ledger_conflict(mcp_wrappers, intent).is_some() {
            assigned.insert(*index, None);
            continue;
        }
        if view.mcp_servers.contains_key(&intent.name) {
            assigned.insert(*index, Some(intent.name.clone()));
            continue;
        }
        let name = if used.insert(intent.name.clone()) {
            intent.name.clone()
        } else {
            let suffix = &super::short_hash(item.id.as_str())[..4];
            let stem: String = intent.name.chars().take(59).collect();
            let mut candidate = format!("{}-{suffix}", stem.trim_end_matches('-'));
            let mut collision = 0_u32;
            while used.contains(&candidate) || view.mcp_servers.contains_key(&candidate) {
                collision += 1;
                candidate = format!("{}-{suffix}-{collision}", stem.trim_end_matches('-'));
            }
            used.insert(candidate.clone());
            candidate
        };
        assigned.insert(*index, Some(name));
    }
    assigned
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mcp_item(id: &str, name: &str) -> SourceItem {
        use fleet_core::import::ImportItemKind;
        use fleet_core::mcp_servers::McpAuth;
        use fleet_import::{McpIntent, McpSpec};
        SourceItem {
            id: id.into(),
            kind: ImportItemKind::McpServer,
            name: id.to_owned(),
            group: None,
            facts: Vec::new(),
            notes: Vec::new(),
            selected: true,
            unavailable: None,
            intent: Intent::McpServer(McpIntent {
                name: name.to_owned(),
                description: String::new(),
                spec: McpSpec::Http {
                    url: "https://h.test/mcp".into(),
                    headers: std::collections::BTreeMap::new(),
                },
                auth: McpAuth::None,
            }),
        }
    }

    fn view(ledgers: &[(&str, &str)]) -> FleetView {
        FleetView {
            index: ProjectIndex::default(),
            projects: Vec::new(),
            plugins: HashMap::new(),
            mcp_servers: HashMap::new(),
            staging: PathBuf::from("/fleet/imports/canopy"),
            configured_staging: PathBuf::from("/fleet/imports/canopy"),
            ledgers: ledgers
                .iter()
                .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
                .collect(),
            rejected_ledgers: BTreeMap::new(),
            conflicts: HashMap::new(),
            staging_ledger_error: None,
            home: PathBuf::from("/fleet"),
            seeding: false,
        }
    }

    fn project(source: ProjectSource, local_repo: Option<&str>) -> Project {
        Project {
            rank: None,
            id: ProjectId::new(),
            slug: fleet_core::Slug::generate(),
            name: "p".into(),
            source,
            mirror_path: PathBuf::from("/fleet/repos/p.git"),
            default_branch: "main".into(),
            local_repo: local_repo.map(PathBuf::from),
            state: fleet_core::model::ProjectState::Ready,
            created_at: fleet_core::Timestamp::now(),
            reuse: fleet_core::model::WorktreeReuse::default(),
        }
    }

    #[test]
    fn wrapper_ownership_accepts_configured_and_canonical_spellings_only() {
        let mut view = view(&[]);
        view.configured_staging = PathBuf::from("/alias/fleet/imports/canopy");
        let mut entry = PluginEntry {
            builtin: false,
            name: "canopy-custom-skills".into(),
            version: None,
            description: None,
            source: PluginSource::Path {
                path: view.configured_staging.join("canopy-custom-skills/plugin"),
                root: None,
            },
            root: "root".into(),
            layouts: Vec::new(),
            agy_layout: false,
            inventory: fleet_core::plugins::PluginInventory::default(),
            warnings: Vec::new(),
            added_at: fleet_core::Timestamp::now(),
        };
        assert!(view.is_owned(&entry, "canopy-custom-skills"));
        entry.source = PluginSource::Path {
            path: view.staging.join("canopy-custom-skills/plugin"),
            root: None,
        };
        assert!(view.is_owned(&entry, "canopy-custom-skills"));
        entry.source = PluginSource::Path {
            path: view.staging.join("other/plugin"),
            root: None,
        };
        assert!(!view.is_owned(&entry, "canopy-custom-skills"));
    }

    #[test]
    fn projects_are_found_by_checkout_or_normalised_remote_earliest_first() {
        let remote = |url: &str| ProjectSource::Remote { url: url.into() };
        let projects = vec![
            project(remote("https://h.test/o/other.git"), None),
            project(remote("git@H.test:o/Repo.git"), Some("/work/repo")),
            project(
                ProjectSource::Local {
                    path: "/work/local".into(),
                },
                Some("/work/local"),
            ),
            project(remote("https://h.test/o/repo"), None),
        ];
        let mut view = view(&[]);
        view.index = ProjectIndex::build(&projects);
        view.projects = projects;
        let at = |checkout: Option<&str>, remote: Option<&str>| {
            find_project(&view, None, checkout.map(Path::new), remote)
                .map(|p| view.projects.iter().position(|q| q.id == p.id).unwrap())
        };
        // By the remote in any spelling, and by a checkout, both reaching
        // the first project that has them (not the later duplicate).
        assert_eq!(at(None, Some("https://h.test/o/repo.git")), Some(1));
        assert_eq!(at(Some("/work/repo"), None), Some(1));
        assert_eq!(at(Some("/work/local"), None), Some(2));
        // When the two disagree the earliest wins, as a walk in order would.
        assert_eq!(
            at(Some("/work/local"), Some("https://h.test/o/repo")),
            Some(1)
        );
        assert_eq!(at(Some("/work/other"), Some("https://h.test/o/none")), None);
        assert_eq!(at(None, None), None);
    }

    #[test]
    fn project_index_skips_checkouts_when_unneeded_and_deduplicates_paths() {
        let remote = |url: &str| ProjectSource::Remote { url: url.into() };
        let local = |p: &str| ProjectSource::Local { path: p.into() };
        let projects = vec![
            project(local("/work/shared"), Some("/work/shared")),
            project(remote("https://h.test/o/repo.git"), Some("/work/shared")),
            project(local("/work/other"), Some("/work/other")),
        ];
        let mut calls = 0usize;
        let remotes_only = ProjectIndex::build_with(&projects, false, |p| {
            calls += 1;
            checkout_key(p)
        });
        assert_eq!(calls, 0);
        let norm = attach::normalize_url("https://h.test/o/repo");
        assert_eq!(remotes_only.find_key(None, None, Some(&norm)), Some(1));
        assert_eq!(
            remotes_only.find_key(None, Some(Path::new("/work/shared")), None),
            None
        );

        let mut seen_paths = Vec::new();
        let full = ProjectIndex::build_with(&projects, true, |p| {
            seen_paths.push(p.to_path_buf());
            checkout_key(p)
        });
        assert_eq!(seen_paths.len(), 2);
        assert_eq!(
            full.find_key(None, Some(Path::new("/work/shared")), None),
            Some(0)
        );
        assert_eq!(
            full.find_key(None, Some(Path::new("/work/other")), None),
            Some(2)
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_project_index_matches_verbatim_and_ordinary_checkouts() {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt as _;

        let mk = |p: &str| project(ProjectSource::Local { path: p.into() }, Some(p));
        let ps = [r"C:\w\o", r"\\?\C:\w\v", r"\\?\C:\w\d.", r"\\s\sh\r"].map(mk);
        let idx = ProjectIndex::build(&ps);
        let f = |q| idx.find(Some(Path::new(q)), None);
        assert_eq!((f(r"\\?\C:\w\o"), f(r"c:/w/o/")), (Some(0), Some(0)));
        assert_eq!((f(r"C:\w\v"), f(r"\\?\UNC\S\sh\r")), (Some(1), Some(3)));
        assert_eq!((f(r"C:\w\d"), f(r"\\?\C:\w\O")), (None, Some(0)));
        let u = ProjectIndex::build(&[
            mk(r"\\con.example\aux\repo"),
            mk(r"\\?\UNC\srv\sh\con"),
            mk(r"\\?\C:\a\.\b"),
            mk(r"\\?\C:\a\..\b"),
        ]);
        let uf = |q| u.find(Some(Path::new(q)), None);
        assert_eq!(
            (uf(r"\\?\UNC\con.example\aux\repo"), uf(r"\\srv\sh\con")),
            (Some(0), None)
        );
        assert_eq!((uf(r"C:\a\.\b"), uf(r"C:\a\..\b")), (None, None));

        // Existing directory matches across ordinary, verbatim, case-changed, and junction aliases by identity.
        let tmp = tempfile::tempdir().unwrap();
        let real = tmp.path().join("MixedCaseDir");
        std::fs::create_dir(&real).unwrap();
        let canon = std::fs::canonicalize(&real).unwrap();
        let plain = fleet_core::win_fs::strip_verbatim(&canon.to_string_lossy());
        let alias = tmp.path().join("AliasDir");
        crate::win_fs::tests::create_raw_ntfs_junction(&alias, &format!(r"\??\{plain}"), &plain)
            .unwrap();
        let real_proj = project(
            ProjectSource::Local { path: real.clone() },
            Some(&real.to_string_lossy()),
        );
        let live_idx = ProjectIndex::build(&[real_proj]);
        assert_eq!(live_idx.find(Some(&canon), None), Some(0));
        assert_eq!(live_idx.find(Some(&alias), None), Some(0));
        let renamed = tmp.path().join("MIXEDCASEDIR");
        let _ = std::fs::rename(&real, &renamed);
        assert_eq!(live_idx.find(Some(&renamed), None), Some(0));

        // Non-UTF-8 (lone UTF-16 surrogate) paths remain lossless and match across verbatim/case spellings.
        let mut w_lo: Vec<u16> = r"c:\nonutf8\".encode_utf16().collect();
        w_lo.push(0xD800);
        w_lo.extend(r"\repo".encode_utf16());
        let mut w_hi: Vec<u16> = r"\\?\C:\NONUTF8\".encode_utf16().collect();
        w_hi.push(0xD800);
        w_hi.extend(r"\REPO".encode_utf16());
        let mut w_other: Vec<u16> = r"c:\nonutf8\".encode_utf16().collect();
        w_other.push(0xD801);
        w_other.extend(r"\repo".encode_utf16());
        let p_lo = PathBuf::from(OsString::from_wide(&w_lo));
        let p_hi = PathBuf::from(OsString::from_wide(&w_hi));
        let p_other = PathBuf::from(OsString::from_wide(&w_other));
        let nu_proj = project(ProjectSource::Local { path: p_lo.clone() }, None);
        let nu_idx = ProjectIndex::build(&[nu_proj]);
        assert_eq!(nu_idx.find(Some(&p_hi), None), Some(0));
        assert_eq!(nu_idx.find(Some(&p_other), None), None);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_probe_rejects_disallowed_reparse_and_non_local_drive_before_git() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let vol_junc = tmp.path().join("vol_junc");
        let vol = r"\??\Volume{00000000-0000-0000-0000-000000000000}\repo";
        crate::win_fs::tests::create_raw_ntfs_junction(&vol_junc, vol, vol).unwrap();
        let v = view(&[]);
        for (path, drive_fn) in [
            (&vol_junc, None),
            (&repo, Some((|_| false) as fn(u8) -> bool)),
        ] {
            let hit = Arc::new(AtomicBool::new(false));
            let h = Arc::clone(&hit);
            let unavailable = probe_windows_start(path, None, drive_fn, move |_, _| {
                h.store(true, Ordering::Release);
                attach::OriginRead::NoOrigin
            })
            .await
            .unwrap_err();
            assert!(unavailable.is_some() && !hit.load(Ordering::Acquire));
            let res = Probe {
                unavailable,
                ..Probe::default()
            };
            let mut item = mcp_item("project:x", "x");
            item.kind = fleet_core::import::ImportItemKind::Project;
            item.intent = Intent::Project(ProjectIntent {
                name: "x".to_owned(),
                repo: Some(path.clone()),
                managed_by_source: false,
                remote_hint: None,
                worktrees: Vec::new(),
            });
            let items = [item];
            let judged = judge(&v, &items, &HashMap::from([(0, res)]));
            assert_eq!(judged[0].state, ImportState::Unavailable);
            assert!(matches!(judged[0].action, Action::None));
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    #[ignore = "Canopy import is not available on Windows yet"]
    async fn windows_probe_rejects_disallowed_gitdir_and_commondir_before_git() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let tmp = tempfile::tempdir().unwrap();
        let unc = r"\\192.0.2.1\share\repo\.git";

        // Checkout with `.git` file pointing `gitdir:` to UNC.
        let bad_gitdir = tmp.path().join("bad_gitdir");
        std::fs::create_dir_all(&bad_gitdir).unwrap();
        std::fs::write(bad_gitdir.join(".git"), format!("gitdir: {unc}\n")).unwrap();

        // Checkout with `.git` file pointing to local admin dir whose `commondir` points to UNC.
        let bad_common = tmp.path().join("bad_common");
        let bad_admin = tmp.path().join("bad_admin");
        std::fs::create_dir_all(&bad_common).unwrap();
        std::fs::create_dir_all(&bad_admin).unwrap();
        std::fs::write(bad_common.join(".git"), "gitdir: ../bad_admin\n").unwrap();
        std::fs::write(bad_admin.join("commondir"), format!("{unc}\n")).unwrap();

        // Checkout with `.git` file pointing `gitdir:` to a junction redirecting to UNC.
        let junc_unc = tmp.path().join("junc_unc");
        crate::win_fs::tests::create_raw_ntfs_junction(
            &junc_unc,
            r"\??\UNC\192.0.2.1\share\repo",
            r"\\192.0.2.1\share\repo",
        )
        .unwrap();
        let bad_junc_gitdir = tmp.path().join("bad_junc_gitdir");
        std::fs::create_dir_all(&bad_junc_gitdir).unwrap();
        std::fs::write(bad_junc_gitdir.join(".git"), "gitdir: ../junc_unc\n").unwrap();

        let bad_cfg = tmp.path().join("bad_cfg");
        std::fs::create_dir_all(bad_cfg.join(".git")).unwrap();
        std::fs::write(bad_cfg.join(".git/config"), "[include]\n\tpath = other\n").unwrap();

        let v = view(&[]);
        for path in [&bad_gitdir, &bad_common, &bad_junc_gitdir, &bad_cfg] {
            let hit = Arc::new(AtomicBool::new(false));
            let h = Arc::clone(&hit);
            let unavailable = probe_windows_start(path, None, None, move |_, _| {
                h.store(true, Ordering::Release);
                attach::OriginRead::NoOrigin
            })
            .await
            .unwrap_err();
            let expected = if path == &bad_cfg {
                fleet_import::WINDOWS_GIT_CONFIG_ERROR
            } else {
                "The checkout path must stay on a non-removable local drive"
            };
            assert_eq!(unavailable.as_deref(), Some(expected));
            assert!(!hit.load(Ordering::Acquire));
            let res = Probe {
                unavailable,
                ..Probe::default()
            };
            let mut item = mcp_item("project:git", "git");
            item.kind = fleet_core::import::ImportItemKind::Project;
            item.intent = Intent::Project(ProjectIntent {
                name: "git".to_owned(),
                repo: Some(path.clone()),
                managed_by_source: false,
                remote_hint: None,
                worktrees: Vec::new(),
            });
            let items = [item];
            let judged = judge(&v, &items, &HashMap::from([(0, res)]));
            assert_eq!(judged[0].state, ImportState::Unavailable);
            assert!(matches!(judged[0].action, Action::None));
        }

        // Valid relative linked worktree (`gitdir` + `commondir`) passes probe precheck cleanly.
        let ok_repo = tmp.path().join("ok_repo");
        let ok_admin = ok_repo.join(".git").join("worktrees").join("wt1");
        let ok_wt = tmp.path().join("ok_wt");
        std::fs::create_dir_all(&ok_admin).unwrap();
        std::fs::create_dir_all(&ok_wt).unwrap();
        std::fs::write(
            ok_wt.join(".git"),
            "gitdir: ../ok_repo/.git/worktrees/wt1\n",
        )
        .unwrap();
        std::fs::write(ok_admin.join("commondir"), "../..\n").unwrap();
        std::fs::write(
            ok_repo.join(".git").join("config"),
            "[remote \"origin\"]\n\turl = https://example.invalid/o/r.git\n",
        )
        .unwrap();
        let (_, _, read) = probe_windows_start(&ok_wt, None, None, |_, c| read_origin_bytes(c))
            .await
            .unwrap();
        assert_eq!(
            read,
            attach::OriginRead::Url("https://example.invalid/o/r.git".to_owned())
        );
    }

    #[test]
    fn two_servers_with_one_name_get_distinct_stable_managed_names() {
        let items = [
            mcp_item("mcp:a/default", "search"),
            mcp_item("mcp:b/default", "search"),
        ];
        let fresh = assign_mcp_names(&view(&[]), &McpWrapperIndex::default(), &items);
        let first = fresh[&0].clone().unwrap();
        let second = fresh[&1].clone().unwrap();
        assert_eq!(first, "search");
        assert!(second.starts_with("search-") && second.len() == first.len() + 5);
        let later = assign_mcp_names(&view(&[]), &McpWrapperIndex::default(), &items);
        assert_eq!(later[&0].as_deref(), Some(first.as_str()));
        assert_eq!(later[&1].as_deref(), Some(second.as_str()));
    }

    #[test]
    fn a_managed_clone_with_a_remote_is_seeded_when_it_can_be_and_downloaded_when_not() {
        let clone = Path::new("/canopy/repos/app");
        let url = "https://example.test/o/app.git?made-up-key";
        let shown = "https://example.test/o/app.git?***";
        let remote = ProjectSource::Remote {
            url: url.to_owned(),
        };

        let download = managed_clone(url, clone, false);
        assert_eq!(download.source, remote);
        assert_eq!(download.seed_from, None);
        assert_eq!(download.how, format!("Will clone from {shown}"));

        let seeded = managed_clone(url, clone, true);
        assert_eq!(
            seeded.source, remote,
            "the project is the remote one either way"
        );
        assert_eq!(seeded.seed_from.as_deref(), Some(clone));
        assert_eq!(
            seeded.how,
            format!("Seeded from Canopy's clone (no download); remote {shown}")
        );
        assert!(
            seeded
                .note
                .is_some_and(|n| n.text.contains("nothing is downloaded"))
        );
        // This daemon can seed (`add_project.seed_from`), so the plan promises it.
        assert!(super::super::ImportService::seeding_supported());
    }

    #[test]
    fn the_facts_of_a_project_show_no_key() {
        let url = "https://made/up-key@h/r.git?made-up-key";
        let intent = ProjectIntent {
            name: "r".into(),
            repo: None,
            managed_by_source: false,
            remote_hint: None,
            worktrees: Vec::new(),
        };
        let probe = Probe {
            origin: Some(url.into()),
            ..Probe::default()
        };
        let item = mcp_item("project:r", "r");
        let judged = judge_project(&view(&[]), &item, &intent, Some(&probe));
        let facts: Vec<_> = judged.facts.iter().map(|f| f.value.as_str()).collect();
        let shown = "https://***";
        assert_eq!(facts, [shown, &format!("Will clone from {shown}")]);
        // The add gets the full address.
        assert!(format!("{:?}", judged.action).contains(url));
    }

    #[test]
    fn credentials_never_reach_a_project_source() {
        assert_eq!(
            strip_credentials("https://user:token@github.test/o/r.git"),
            "https://github.test/o/r.git"
        );
        assert_eq!(
            strip_credentials("git@github.test:o/r.git"),
            "git@github.test:o/r.git"
        );
        assert_eq!(strip_credentials("/local/path"), "/local/path");
    }

    fn owned_mcp_wrapper(view: &FleetView, plugin: &str, server_name: &str) -> PluginEntry {
        PluginEntry {
            builtin: false,
            name: plugin.into(),
            version: None,
            description: None,
            source: PluginSource::Path {
                path: view.staging.join(plugin).join("plugin"),
                root: None,
            },
            root: "root".into(),
            layouts: Vec::new(),
            agy_layout: false,
            inventory: fleet_core::plugins::PluginInventory {
                mcp_servers: vec![fleet_core::plugins::PluginMcpServer {
                    name: server_name.into(),
                    transport: "stdio".into(),
                }],
                ..fleet_core::plugins::PluginInventory::default()
            },
            warnings: Vec::new(),
            added_at: fleet_core::Timestamp::now(),
        }
    }

    fn reject_view(
        plugin: Option<(&str, &str)>,
        rejected: Option<(&str, WrapperRejectKind, &str)>,
        staging: Option<(super::super::wrapper::StagingLevel, &str)>,
    ) -> FleetView {
        let mut v = view(&[]);
        if let Some((name, server)) = plugin {
            let entry = owned_mcp_wrapper(&v, name, server);
            v.plugins.insert(name.to_owned(), entry);
        }
        if let Some((name, kind, detail)) = rejected {
            v.rejected_ledgers.insert(
                name.to_owned(),
                WrapperRejection {
                    kind,
                    detail: detail.to_owned(),
                },
            );
        }
        if let Some((level, detail)) = staging {
            v.staging_ledger_error = Some(StagingDirError {
                level,
                detail: detail.to_owned(),
            });
        }
        v
    }

    fn assert_conflict_reason(judged: &Judged<'_>, must_contain: &[&str], must_omit: &[&str]) {
        assert_eq!(judged.state, ImportState::Conflict);
        assert!(matches!(judged.action, Action::None));
        let reason = judged.reason.as_deref().unwrap();
        for want in must_contain {
            assert!(reason.contains(want), "missing {want}: {reason}");
        }
        for forbid in must_omit {
            assert!(!reason.contains(forbid), "unexpected {forbid}: {reason}");
        }
    }

    #[test]
    fn rejected_legacy_mcp_wrapper_ledger_produces_conflict_with_repair_guidance() {
        use super::super::wrapper::StagingLevel;

        let items = [
            mcp_item("mcp:search-tool/default", "search"),
            mcp_item("mcp:other-tool/default", "other"),
        ];

        // Direct match and fallback for an owned legacy wrapper whose ledger exceeded 1 MiB.
        let fleet_view = reject_view(
            Some(("canopy-mcp-search", "search")),
            Some((
                "canopy-mcp-search",
                WrapperRejectKind::RejectedLedger,
                "exceeds 1 MiB size limit",
            )),
            None,
        );
        let judged = judge(&fleet_view, &items, &HashMap::new());
        assert_conflict_reason(
            &judged[0],
            &["canopy-mcp-search", "size limit", "import.json", "1 MiB"],
            &[],
        );
        assert_conflict_reason(
            &judged[1],
            &["canopy-mcp-search", "import.json", "1 MiB"],
            &[],
        );

        // RefusedLink guidance asks to remove or replace the link and never mentions 1 MiB.
        let link_view = reject_view(
            Some(("canopy-mcp-search", "search")),
            Some((
                "canopy-mcp-search",
                WrapperRejectKind::RefusedLink,
                "symbolic link or reparse point",
            )),
            None,
        );
        for entry in &judge(&link_view, &items, &HashMap::new()) {
            assert_conflict_reason(
                entry,
                &["symbolic link or reparse point"],
                &["1 MiB", "import.json"],
            );
        }

        // StagingDirUnreadable with an owned legacy wrapper uses staging-dir guidance.
        let staging_err_view = reject_view(
            Some(("canopy-mcp-search", "search")),
            None,
            Some((StagingLevel::Source, "symbolic link or reparse point")),
        );
        assert_conflict_reason(
            &judge(&staging_err_view, &items[..1], &HashMap::new())[0],
            &["source staging directory", "symbolic link or reparse point"],
            &["1 MiB", "import.json"],
        );

        // StagingDirUnreadable without any owned legacy MCP wrapper allows fresh MCP import.
        let no_legacy_view = reject_view(
            None,
            None,
            Some((StagingLevel::Source, "symbolic link or reparse point")),
        );
        let judged_no_legacy = judge(&no_legacy_view, &items[..1], &HashMap::new());
        assert_eq!(judged_no_legacy[0].state, ImportState::New);
        assert!(matches!(judged_no_legacy[0].action, Action::AddMcp { .. }));

        // Once the legacy wrapper plugin is no longer in the catalog, a fresh import is allowed.
        let removed_view = reject_view(
            None,
            Some((
                "canopy-mcp-search",
                WrapperRejectKind::RejectedLedger,
                "exceeds 1 MiB size limit",
            )),
            None,
        );
        let judged_removed = judge(&removed_view, &items[..1], &HashMap::new());
        assert_eq!(judged_removed[0].state, ImportState::New);
        assert!(matches!(judged_removed[0].action, Action::AddMcp { .. }));
    }

    #[test]
    fn skill_and_migration_judgements_follow_state_precedence_and_distinct_guidance() {
        use super::super::wrapper::StagingLevel;
        use fleet_core::import::{ImportFact, ImportItemKind};

        let skill = SourceItem {
            id: "skill:custom:app/demo".into(),
            kind: ImportItemKind::Skill,
            name: "demo".to_owned(),
            group: None,
            facts: Vec::new(),
            notes: Vec::new(),
            selected: true,
            unavailable: None,
            intent: Intent::Skill(SkillIntent {
                plugin: "canopy-custom-skills".to_owned(),
                plugin_description: "desc".to_owned(),
                skill: "demo".to_owned(),
                member: "demo".to_owned(),
                dir: PathBuf::from("/src/demo"),
            }),
        };

        // Non-owned catalog plugin takes precedence over staging errors.
        let mut foreign_view = reject_view(
            Some(("canopy-custom-skills", "none")),
            None,
            Some((StagingLevel::Imports, "symbolic link or reparse point")),
        );
        foreign_view
            .plugins
            .get_mut("canopy-custom-skills")
            .unwrap()
            .source = PluginSource::Path {
            path: PathBuf::from("/user/hand-made/canopy-custom-skills"),
            root: None,
        };
        assert_conflict_reason(
            &judge(&foreign_view, std::slice::from_ref(&skill), &HashMap::new())[0],
            &["was not made by an import"],
            &[],
        );

        // StagingDirUnreadable takes precedence over per-wrapper rejection on skills.
        let staging_view = reject_view(
            None,
            Some((
                "canopy-custom-skills",
                WrapperRejectKind::RejectedLedger,
                "exceeds 1 MiB size limit",
            )),
            Some((StagingLevel::Imports, "not a directory")),
        );
        assert_conflict_reason(
            &judge(&staging_view, std::slice::from_ref(&skill), &HashMap::new())[0],
            &["imports staging directory"],
            &["1 MiB", "import.json"],
        );

        // RefusedLink on skills uses link guidance without 1 MiB.
        let link_view = reject_view(
            None,
            Some((
                "canopy-custom-skills",
                WrapperRejectKind::RefusedLink,
                "symbolic link or reparse point",
            )),
            None,
        );
        assert_conflict_reason(
            &judge(&link_view, std::slice::from_ref(&skill), &HashMap::new())[0],
            &["symbolic link or reparse point"],
            &["1 MiB"],
        );

        // Migration judgement checks staging_error first, then rejected_ledgers.
        let scanned_mcp = mcp_item("mcp:search-tool/default", "search");
        let Intent::McpServer(server_intent) = scanned_mcp.intent.clone() else {
            unreachable!();
        };
        let migration = SourceItem {
            id: "mcp_migration:canopy-mcp-search".into(),
            kind: ImportItemKind::McpMigration,
            name: "canopy-mcp-search".to_owned(),
            group: None,
            facts: vec![ImportFact::new("Source item", "mcp:search-tool/default")],
            notes: Vec::new(),
            selected: false,
            unavailable: None,
            intent: Intent::McpMigration {
                plugin: "canopy-mcp-search".to_owned(),
                server: Ok(server_intent),
            },
        };
        let mig_staging_view = reject_view(
            None,
            Some((
                "canopy-mcp-search",
                WrapperRejectKind::RejectedLedger,
                "exceeds 1 MiB size limit",
            )),
            Some((StagingLevel::Source, "permission denied")),
        );
        assert_conflict_reason(
            &judge(
                &mig_staging_view,
                &[scanned_mcp, migration],
                &HashMap::new(),
            )[1],
            &["source staging directory"],
            &["1 MiB", "import.json"],
        );
    }

    #[test]
    fn staging_error_conflicts_matching_legacy_mcp_wrappers_under_link_target() {
        use super::super::wrapper::StagingLevel;

        let mut link_target_view = reject_view(
            None,
            None,
            Some((StagingLevel::Imports, "symbolic link or reparse point")),
        );
        let mut by_inventory = owned_mcp_wrapper(&link_target_view, "canopy-mcp-alias", "search");
        by_inventory.source = PluginSource::Path {
            path: PathBuf::from("/link-target/canopy/canopy-mcp-alias/plugin"),
            root: None,
        };
        link_target_view
            .plugins
            .insert("canopy-mcp-alias".into(), by_inventory);

        let items = [
            mcp_item("mcp:search-tool/default", "search"),
            mcp_item("mcp:alias-tool/default", "alias"),
            mcp_item("mcp:other-tool/default", "other"),
        ];
        let judged = judge(&link_target_view, &items, &HashMap::new());
        assert_conflict_reason(
            &judged[0],
            &[
                "imports staging directory",
                "symbolic link or reparse point",
            ],
            &["1 MiB", "import.json"],
        );
        assert_conflict_reason(
            &judged[1],
            &[
                "imports staging directory",
                "symbolic link or reparse point",
            ],
            &["1 MiB", "import.json"],
        );
        assert_eq!(judged[2].state, ImportState::New);
        assert!(matches!(judged[2].action, Action::AddMcp { .. }));
    }

    #[test]
    fn mcp_wrapper_index_traverses_catalog_at_most_once_per_view() {
        let items: Vec<_> = (0..10)
            .map(|i| mcp_item(&format!("mcp:srv-{i}/default"), &format!("srv-{i}")))
            .collect();
        let mut clean = view(&[]);
        for i in 0..12 {
            let name = format!("plugin-{i}");
            let entry = owned_mcp_wrapper(&clean, &name, &format!("s-{i}"));
            clean.plugins.insert(name, entry);
        }

        PLUGIN_SCAN_VISITS.with(|c| c.set(0));
        let judged_clean = judge(&clean, &items, &HashMap::new());
        assert_eq!(judged_clean.len(), 10);
        assert_eq!(PLUGIN_SCAN_VISITS.with(std::cell::Cell::get), 0);

        let mut rejected = clean;
        let wrapper = owned_mcp_wrapper(&rejected, "canopy-mcp-srv-0", "srv-0");
        rejected.plugins.insert("canopy-mcp-srv-0".into(), wrapper);
        rejected.rejected_ledgers.insert(
            "canopy-mcp-srv-0".into(),
            WrapperRejection {
                kind: WrapperRejectKind::RejectedLedger,
                detail: "exceeds 1 MiB size limit".into(),
            },
        );
        let plugin_count = rejected.plugins.len();

        PLUGIN_SCAN_VISITS.with(|c| c.set(0));
        let judged_rejected = judge(&rejected, &items, &HashMap::new());
        assert_eq!(judged_rejected[0].state, ImportState::Conflict);
        assert_eq!(PLUGIN_SCAN_VISITS.with(std::cell::Cell::get), plugin_count);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn judge_project_handles_windows_path_forms_and_undecidable() {
        use ImportState::{New as N, Unavailable as U};
        let (_t, [h, c, s, sb]) = crate::projects::tests::windows_path_fixture();
        let mut vw = view(&[]);
        vw.home = h.clone();
        let uc = Path::new(r"\\192.0.2.1\share\x");
        let ms = h.join("m");
        for (pt, want) in [(&*c, U), (&*s, U), (&*ms, U), (uc, U), (&*sb, N)] {
            let no = |_: &Path, _: Option<&[u8]>| attach::OriginRead::NoOrigin;
            let res = probe_windows_start(pt, Some(h.clone()), None, no).await;
            let pr = Probe {
                unavailable: res.err().flatten(),
                ..Probe::default()
            };
            let it = ProjectIntent {
                name: "x".into(),
                repo: Some(pt.to_path_buf()),
                managed_by_source: false,
                remote_hint: None,
                worktrees: Vec::new(),
            };
            let got = judge_project(&vw, &mcp_item("project:x", "x"), &it, Some(&pr)).state;
            assert_eq!(got, want);
        }
    }
}
