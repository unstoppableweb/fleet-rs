//! The source-neutral shape of an import: what a reader hands the daemon.
//!
//! A source (Canopy today) turns its own files into [`SourceItem`]s. An item
//! carries what interfaces show (name, facts, notes, the same fields as
//! [`fleet_core::import::ImportItem`]) and an [`Intent`]: what fleet has to do
//! to bring it in, expressed in fleet's own terms (add this repository, ingest
//! this plugin, wrap these skills in a local plugin). The daemon knows
//! intents, not file formats, so a new source is a new reader and a new kind
//! of item is a new intent plus one executor arm.
//!
//! Readers are synchronous and read-only. Source scans touch the source's data
//! root; migration helpers also read explicitly supplied fleet importer ledgers
//! and wrapper trees. They never run git or hand out a credential value: managed
//! MCP values become unfilled slots inside the reader.

use std::collections::BTreeMap;
#[cfg(not(windows))]
use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};

use fleet_core::WorktreeLabel;
use fleet_core::import::{
    ImportFact, ImportInstall, ImportItem, ImportItemId, ImportItemKind, ImportNote,
    ImportSourceKind, ImportState,
};
use fleet_core::mcp_servers::{McpAuth, SecretSlot};

/// Where to look for installs. Built by the caller so detection is a pure
/// function of its input (tests pass a temporary home).
#[derive(Debug, Clone, Default)]
pub struct DetectEnv {
    /// The user's home directory.
    pub home: Option<PathBuf>,
    /// The user's Windows profile directory (`USERPROFILE`), when also set alongside `HOME`.
    #[cfg(windows)]
    pub user_profile: Option<PathBuf>,
    /// The user's roaming application data directory (`APPDATA`).
    #[cfg(windows)]
    pub app_data: Option<PathBuf>,
    /// The user's local application data directory (`LOCALAPPDATA`).
    #[cfg(windows)]
    pub local_app_data: Option<PathBuf>,
    /// A data-directory override the tool itself honours
    /// (`CANOPY_DATA_DIR`).
    pub data_dir_override: Option<PathBuf>,
    /// Additional roots to inspect (`--home PATH`).
    pub extra_roots: Vec<PathBuf>,
}

#[cfg(windows)]
pub(crate) fn is_valid_env_root(path: &Path) -> bool {
    use std::path::{Component, Prefix};
    path.is_absolute()
        && matches!(
            path.components().next(),
            Some(Component::Prefix(prefix))
                if matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_))
        )
}

#[cfg(not(windows))]
pub(crate) fn is_valid_env_root(path: &Path) -> bool {
    path.is_absolute()
}

/// Reports whether `path` is a valid local data root for this platform.
///
/// On Windows, this requires an absolute drive path (`Disk` or
/// `VerbatimDisk`) whose drive letter identifies a local disk drive.
#[must_use]
pub fn is_valid_local_root(path: &Path) -> bool {
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        if !path.is_absolute() {
            return false;
        }
        match path.components().next() {
            Some(Component::Prefix(prefix)) => match prefix.kind() {
                Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => {
                    fleet_core::win_fs::ensure_local_drive_letter(drive).is_ok()
                }
                _ => false,
            },
            _ => false,
        }
    }
    #[cfg(not(windows))]
    {
        path.is_absolute()
    }
}

impl DetectEnv {
    /// The environment of this process, plus `extra_roots`.
    #[must_use]
    pub fn from_process(extra_roots: Vec<PathBuf>) -> Self {
        Self::from_lookup(extra_roots, |name| std::env::var_os(name))
    }

    pub(crate) fn from_lookup(
        extra_roots: Vec<PathBuf>,
        lookup: impl Fn(&str) -> Option<OsString>,
    ) -> Self {
        let var = |name: &str| lookup(name).filter(|v| !v.is_empty()).map(PathBuf::from);
        #[cfg(windows)]
        let (home, user_profile) = {
            let env_home = var("HOME").filter(|p| is_valid_env_root(p));
            let env_profile = var("USERPROFILE").filter(|p| is_valid_env_root(p));
            match (env_home, env_profile) {
                (Some(h), Some(p)) => (Some(h), Some(p)),
                (Some(h), None) => (Some(h), None),
                (None, Some(p)) => (Some(p), None),
                (None, None) => (None, None),
            }
        };
        #[cfg(not(windows))]
        let home = var("HOME").or_else(|| var("USERPROFILE"));
        Self {
            home,
            #[cfg(windows)]
            user_profile,
            #[cfg(windows)]
            app_data: var("APPDATA").filter(|p| is_valid_env_root(p)),
            #[cfg(windows)]
            local_app_data: var("LOCALAPPDATA").filter(|p| is_valid_env_root(p)),
            data_dir_override: var("CANOPY_DATA_DIR").filter(|p| is_valid_env_root(p)),
            extra_roots: extra_roots
                .into_iter()
                .filter(|p| is_valid_env_root(p))
                .collect(),
        }
    }
}

/// A scan could not even start.
#[derive(Debug, thiserror::Error)]
pub enum ScanError {
    /// The root is not a directory.
    #[error("{} is not a directory", .0.display())]
    NotADirectory(PathBuf),
    /// The root has none of the files the source keeps.
    #[error("{} does not look like a {} data directory", .path.display(), .source_name)]
    NotAnInstall {
        /// The directory.
        path: PathBuf,
        /// The tool.
        source_name: &'static str,
    },
}

/// A tool whose data fleet can import.
pub trait ImportSource: Send + Sync + fmt::Debug {
    /// Which tool.
    fn kind(&self) -> ImportSourceKind;

    /// Data roots of this tool on the machine, with approximate counts.
    /// Looks at a handful of index files; never fails (a root that cannot be
    /// read is reported in its notes or left out).
    fn detect(&self, env: &DetectEnv) -> Vec<ImportInstall>;

    /// Reads one data root.
    ///
    /// # Errors
    ///
    /// [`ScanError`] when `root` is not a directory or holds no data of this
    /// tool. Problems inside individual files are notes on the result.
    fn scan(&self, root: &Path) -> Result<SourceScan, ScanError>;

    /// The data roots of this tool on the machine, without looking inside
    /// them (detection reads index files for counts; this only asks which
    /// directories are installs). Cheap enough to ask per request.
    fn roots(&self, env: &DetectEnv) -> Vec<PathBuf> {
        self.detect(env)
            .into_iter()
            .map(|install| install.root)
            .collect()
    }

    /// The names the tool's user gave worktrees, by checkout directory. Reads
    /// only the files that hold worktree rows; never fails (what cannot be
    /// read is simply not there). The default knows none.
    fn worktree_labels(&self, _root: &Path) -> WorktreeLabels {
        WorktreeLabels::default()
    }

    /// A cheap fingerprint (`stat` only) of the files
    /// [`ImportSource::worktree_labels`] reads: while it is unchanged the
    /// labels last read are still right. `None` (the default) means "cannot
    /// tell".
    fn labels_stamp(&self, _root: &Path) -> Option<u64> {
        None
    }

    /// A cheap fingerprint of the files `root`'s structure comes from: while
    /// it is unchanged a recent [`ImportSource::scan`] of `root` is still a
    /// fair picture of it. `None` (the default) means "cannot tell": the scan
    /// must not be reused.
    ///
    /// It looks at a handful of index files and directories (`stat` only),
    /// never at the contents, so it does not see every edit; callers bound
    /// how long they trust it.
    fn stamp(&self, _root: &Path) -> Option<u64> {
        None
    }
}

/// Everything one root holds.
#[derive(Debug, Clone)]
pub struct SourceScan {
    /// The root, with exact counts.
    pub install: ImportInstall,
    /// Importable things, in display order.
    pub items: Vec<SourceItem>,
    /// Problems that apply to the scan as a whole.
    pub notes: Vec<ImportNote>,
}

/// One importable thing as a reader found it.
#[derive(Debug, Clone)]
pub struct SourceItem {
    /// Stable id within the root.
    pub id: ImportItemId,
    /// What it is.
    pub kind: ImportItemKind,
    /// Display name.
    pub name: String,
    /// Grouping label.
    pub group: Option<String>,
    /// Display facts.
    pub facts: Vec<ImportFact>,
    /// Notes (withheld values, sign-in needed, ...).
    pub notes: Vec<ImportNote>,
    /// Whether it should be pre-selected when it is importable.
    pub selected: bool,
    /// Why the source itself cannot provide this item (no portable source, no
    /// recorded repository). Such an item is listed but never applied.
    pub unavailable: Option<String>,
    /// What fleet must do to import it.
    pub intent: Intent,
}

impl SourceItem {
    /// The wire item, with fleet's side of the story filled in by the caller.
    #[must_use]
    pub fn to_item(
        &self,
        state: ImportState,
        reason: Option<String>,
        fleet_ref: Option<String>,
        worktrees: u32,
    ) -> ImportItem {
        ImportItem {
            id: self.id.clone(),
            kind: self.kind,
            name: self.name.clone(),
            group: self.group.clone(),
            state,
            reason,
            fleet_ref,
            selected: self.selected && state.is_importable(),
            facts: self.facts.clone(),
            notes: self.notes.clone(),
            worktrees,
        }
    }
}

/// What fleet has to do to bring one item in.
#[derive(Debug, Clone)]
pub enum Intent {
    /// Register a repository as a project.
    Project(ProjectIntent),
    /// Ingest every plugin of a git marketplace.
    Marketplace(MarketplaceIntent),
    /// Ingest one plugin from git.
    Plugin(PluginIntent),
    /// Add one skill to a local plugin that wraps skills.
    Skill(SkillIntent),
    /// Add one managed MCP server, with unfilled secret slots.
    McpServer(McpIntent),
    /// Replace an importer-owned MCP wrapper, preserving its selections.
    McpMigration {
        /// Catalog plugin to migrate (ownership is checked again at apply).
        plugin: String,
        /// Managed configuration, or why it cannot safely be migrated.
        server: Result<McpIntent, String>,
    },
}

/// A repository to register.
#[derive(Debug, Clone)]
pub struct ProjectIntent {
    /// Display name for the fleet project.
    pub name: String,
    /// The checkout on disk (absolute), when the source records one.
    pub repo: Option<PathBuf>,
    /// Whether the checkout lies inside the source's own data directory, that
    /// is, is private storage of the other tool rather than the user's own
    /// checkout.
    pub managed_by_source: bool,
    /// A clone URL the source knows besides the checkout (a manifest entry),
    /// used only when there is no checkout.
    pub remote_hint: Option<String>,
    /// Existing worktrees of the repository that may be attached: checkout
    /// directories that exist on disk.
    pub worktrees: Vec<WorktreeIntent>,
}

/// One existing worktree of a repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeIntent {
    /// The checkout directory.
    pub path: PathBuf,
    /// What the source's user called it, fitted to a fleet label, when they
    /// named it.
    pub label: Option<WorktreeLabel>,
}

#[cfg(windows)]
#[derive(Debug, Clone)]
struct WinCiPath(PathBuf);

#[cfg(windows)]
impl PartialEq for WinCiPath {
    fn eq(&self, other: &Self) -> bool {
        fleet_core::win_fs::path_eq_ci(&self.0, &other.0)
    }
}

#[cfg(windows)]
impl Eq for WinCiPath {}

#[cfg(windows)]
impl PartialOrd for WinCiPath {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(windows)]
impl Ord for WinCiPath {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        fleet_core::win_fs::path_cmp_ci(&self.0, &other.0)
    }
}

#[cfg(windows)]
fn is_short_name_like(part: &std::ffi::OsStr) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    let mut prev_tilde = false;
    for unit in part.encode_wide() {
        if prev_tilde && (u16::from(b'0')..=u16::from(b'9')).contains(&unit) {
            return true;
        }
        prev_tilde = unit == u16::from(b'~');
    }
    false
}

#[cfg(windows)]
fn has_non_canonical_component(path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    use std::path::Component;
    if path.components().any(|comp| match comp {
        Component::CurDir | Component::ParentDir => true,
        Component::Normal(part) => is_short_name_like(part),
        Component::Prefix(_) | Component::RootDir => false,
    }) {
        return true;
    }
    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    let is_sep = |u: u16| u == u16::from(b'\\') || u == u16::from(b'/');
    let start = if wide.len() >= 4
        && wide[0] == u16::from(b'\\')
        && wide[1] == u16::from(b'\\')
        && (wide[2] == u16::from(b'?') || wide[2] == u16::from(b'.'))
        && wide[3] == u16::from(b'\\')
    {
        4
    } else if wide.len() >= 2 && is_sep(wide[0]) && is_sep(wide[1]) {
        2
    } else {
        0
    };
    wide[start..]
        .windows(2)
        .any(|pair| is_sep(pair[0]) && is_sep(pair[1]))
}

#[cfg(windows)]
fn local_path_stable_id(path: &Path) -> Option<fleet_core::win_fs::StableFileId> {
    if !is_valid_local_root(path) {
        return None;
    }
    let file = fleet_core::win_fs::open_dir_walk_no_follow(path).ok()?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&file).ok()?;
    fleet_core::win_fs::file_identity(&file)
        .and_then(|info| info.stable_id())
        .ok()
}

/// The names a tool's user gave worktrees, by checkout directory.
///
/// Keys are canonical paths where the directory exists (what `attach`
/// canonicalises to), so a lookup with a canonical path finds them whichever
/// way the source spelled the directory.
#[cfg(not(windows))]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorktreeLabels {
    by_path: HashMap<PathBuf, WorktreeLabel>,
}

/// The names a tool's user gave worktrees, by checkout directory.
///
/// Existing local checkouts are keyed by stable file identity so distinct
/// case-sensitive NTFS directories stay separate while case-insensitive
/// aliases resolve to the same entry. Missing or non-local paths use
/// case-insensitive path keys and stay findable if the directory appears
/// later at the same path.
#[cfg(windows)]
#[derive(Debug, Clone, Default)]
pub struct WorktreeLabels {
    by_id: BTreeMap<fleet_core::win_fs::StableFileId, (PathBuf, WorktreeLabel)>,
    id_by_path: BTreeMap<WinCiPath, Vec<fleet_core::win_fs::StableFileId>>,
    id_parents: BTreeMap<WinCiPath, usize>,
    non_canonical_ids: usize,
    by_path: BTreeMap<WinCiPath, (PathBuf, WorktreeLabel)>,
}

#[cfg(windows)]
impl PartialEq for WorktreeLabels {
    fn eq(&self, other: &Self) -> bool {
        self.by_path.len() == other.by_path.len()
            && self.by_path.iter().all(|(key, (_, label))| {
                other
                    .by_path
                    .get(key)
                    .is_some_and(|(_, other_label)| label == other_label)
            })
            && self.by_id.len() == other.by_id.len()
            && self.by_id.iter().all(|(id, (_, label))| {
                other
                    .by_id
                    .get(id)
                    .is_some_and(|(_, other_label)| label == other_label)
            })
    }
}

#[cfg(windows)]
impl Eq for WorktreeLabels {}

impl WorktreeLabels {
    /// Records a label for a checkout directory.
    pub fn insert(&mut self, path: PathBuf, label: WorktreeLabel) {
        #[cfg(windows)]
        {
            self.insert_with(path, label, local_path_stable_id);
        }
        #[cfg(not(windows))]
        {
            self.by_path.insert(path, label);
        }
    }

    /// The label of the checkout at `path`, if the source's user gave it one.
    #[must_use]
    pub fn get(&self, path: &Path) -> Option<&WorktreeLabel> {
        #[cfg(windows)]
        {
            self.get_with(path, local_path_stable_id)
        }
        #[cfg(not(windows))]
        {
            self.by_path.get(path)
        }
    }

    #[cfg(windows)]
    fn track_id_path(&mut self, path: &Path) {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            *self
                .id_parents
                .entry(WinCiPath(parent.to_path_buf()))
                .or_insert(0) += 1;
        }
        if has_non_canonical_component(path) {
            self.non_canonical_ids += 1;
        }
    }

    #[cfg(windows)]
    fn untrack_id_path(&mut self, path: &Path) {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            let key = WinCiPath(parent.to_path_buf());
            if let Some(count) = self.id_parents.get_mut(&key) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.id_parents.remove(&key);
                }
            }
        }
        if has_non_canonical_component(path) {
            self.non_canonical_ids = self.non_canonical_ids.saturating_sub(1);
        }
    }

    #[cfg(windows)]
    fn may_match_identity(&self, path: &Path, path_key: &WinCiPath) -> bool {
        if self.by_id.is_empty() {
            return false;
        }
        if self.non_canonical_ids > 0
            || self.id_by_path.contains_key(path_key)
            || has_non_canonical_component(path)
        {
            return true;
        }
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .is_some_and(|parent| {
                self.id_parents
                    .contains_key(&WinCiPath(parent.to_path_buf()))
            })
    }

    #[cfg(windows)]
    fn insert_with(
        &mut self,
        path: PathBuf,
        label: WorktreeLabel,
        mut resolve_id: impl FnMut(&Path) -> Option<fleet_core::win_fs::StableFileId>,
    ) {
        let id = resolve_id(&path);
        let path_key = WinCiPath(path.clone());
        match id {
            Some(id) => {
                let remove_fallback = self
                    .by_path
                    .get(&path_key)
                    .is_some_and(|(fallback_path, _)| resolve_id(fallback_path) == Some(id));
                if remove_fallback {
                    self.by_path.remove(&path_key);
                }
            }
            None => {
                self.by_path.remove(&path_key);
            }
        }

        if let Some(prev_ids) = self.id_by_path.remove(&path_key) {
            let mut keep = Vec::with_capacity(prev_ids.len());
            for old_id in prev_ids {
                if Some(old_id) == id {
                    keep.push(old_id);
                    continue;
                }
                let still_bound = self
                    .by_id
                    .get(&old_id)
                    .is_some_and(|(old_path, _)| resolve_id(old_path) == Some(old_id));
                if still_bound {
                    keep.push(old_id);
                } else if let Some((evicted_path, _)) = self.by_id.remove(&old_id) {
                    self.untrack_id_path(&evicted_path);
                }
            }
            if !keep.is_empty() {
                self.id_by_path.insert(path_key.clone(), keep);
            }
        }

        match id {
            Some(id) => {
                self.track_id_path(&path);
                if let Some((old_path, _)) = self.by_id.insert(id, (path, label)) {
                    self.untrack_id_path(&old_path);
                    let old_key = WinCiPath(old_path);
                    if old_key != path_key
                        && let Some(bucket) = self.id_by_path.get_mut(&old_key)
                    {
                        bucket.retain(|&candidate| candidate != id);
                        if bucket.is_empty() {
                            self.id_by_path.remove(&old_key);
                        }
                    }
                }
                let bucket = self.id_by_path.entry(path_key).or_default();
                if !bucket.contains(&id) {
                    bucket.push(id);
                }
            }
            None => {
                self.by_path.insert(path_key, (path, label));
            }
        }
    }

    #[cfg(windows)]
    fn get_with(
        &self,
        path: &Path,
        mut resolve_id: impl FnMut(&Path) -> Option<fleet_core::win_fs::StableFileId>,
    ) -> Option<&WorktreeLabel> {
        if self.is_empty() {
            return None;
        }
        let path_key = WinCiPath(path.to_path_buf());
        if !self.may_match_identity(path, &path_key) {
            return self.by_path.get(&path_key).map(|(_, label)| label);
        }
        if let Some(id) = resolve_id(path) {
            if let Some((_, label)) = self.by_id.get(&id) {
                return Some(label);
            }
            if let Some((fallback_path, label)) = self.by_path.get(&path_key)
                && resolve_id(fallback_path) == Some(id)
            {
                return Some(label);
            }
            if let Some(prev_ids) = self.id_by_path.get(&path_key) {
                for &old_id in prev_ids {
                    if let Some((old_path, label)) = self.by_id.get(&old_id)
                        && resolve_id(old_path) == Some(id)
                    {
                        return Some(label);
                    }
                }
            }
            None
        } else {
            self.by_path.get(&path_key).map(|(_, label)| label)
        }
    }

    #[cfg(windows)]
    fn merge_with(
        &mut self,
        other: Self,
        mut resolve_id: impl FnMut(&Path) -> Option<fleet_core::win_fs::StableFileId>,
    ) {
        for (id, (path, label)) in other.by_id {
            if self.by_id.contains_key(&id) {
                continue;
            }
            let path_key = WinCiPath(path.clone());
            let same_fallback = self
                .by_path
                .get(&path_key)
                .is_some_and(|(fallback_path, _)| resolve_id(fallback_path) == Some(id));
            let label = if same_fallback {
                self.by_path
                    .remove(&path_key)
                    .map_or(label, |(_, existing)| existing)
            } else {
                label
            };
            self.track_id_path(&path);
            self.by_id.insert(id, (path, label));
            let bucket = self.id_by_path.entry(path_key).or_default();
            if !bucket.contains(&id) {
                bucket.push(id);
            }
        }
        for (path_key, (fallback_path, label)) in other.by_path {
            let shadowed_by_id = self.id_by_path.get(&path_key).is_some_and(|ids| {
                resolve_id(&fallback_path).is_some_and(|resolved| ids.contains(&resolved))
            });
            if shadowed_by_id {
                continue;
            }
            self.by_path
                .entry(path_key)
                .or_insert((fallback_path, label));
        }
    }

    /// Folds `other` in; a label already here wins.
    pub fn merge(&mut self, other: Self) {
        #[cfg(windows)]
        {
            self.merge_with(other, local_path_stable_id);
        }
        #[cfg(not(windows))]
        {
            for (path, label) in other.by_path {
                self.by_path.entry(path).or_insert(label);
            }
        }
    }

    /// How many checkouts have a label.
    #[must_use]
    pub fn len(&self) -> usize {
        #[cfg(windows)]
        {
            self.by_id.len() + self.by_path.len()
        }
        #[cfg(not(windows))]
        {
            self.by_path.len()
        }
    }

    /// Whether no checkout has a label.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A git repository of plugins.
#[derive(Debug, Clone)]
pub struct MarketplaceIntent {
    /// Clone URL.
    pub url: String,
    /// Plugins the source lists in it (for display).
    pub plugins: u32,
}

/// Where a plugin comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitOrigin {
    /// Clone URL.
    pub url: String,
    /// Branch or tag; `None` = the remote's default.
    pub rev: Option<String>,
    /// Plugin directory inside the repository; `None` = the root.
    pub subdir: Option<String>,
}

/// One plugin to ingest.
#[derive(Debug, Clone)]
pub struct PluginIntent {
    /// The plugin's name in its marketplace (the catalog key once ingested).
    pub name: String,
    /// The marketplace it was selected from.
    pub marketplace: String,
    /// Where to fetch it from.
    pub origin: GitOrigin,
}

/// One skill to wrap.
#[derive(Debug, Clone)]
pub struct SkillIntent {
    /// Name of the local plugin that wraps the skills of one source.
    pub plugin: String,
    /// What the wrapping plugin says it is (its manifest description).
    pub plugin_description: String,
    /// Skill name (its directory name).
    pub skill: String,
    /// The name the wrapping plugin lists it under: the `name` in `SKILL.md`'s
    /// front matter when there is one, else the directory name (the rule
    /// fleet's plugin parser uses), so "is it in the plugin yet" can be asked
    /// of the catalog.
    pub member: String,
    /// The skill's directory in the source.
    pub dir: PathBuf,
    /// Whether `SKILL.md` failed to read during the scan and may recover without
    /// changing the source's top-level stamp.
    pub descriptor_unreadable: bool,
}

/// One managed MCP server. A fresh scan carries only unfilled slots;
/// a migration may carry references to whole-value wrapper placeholders.
#[derive(Debug, Clone)]
pub struct McpIntent {
    /// Preferred fleet catalog slug (at most 64 bytes).
    pub name: String,
    /// Description shown in the managed catalog.
    pub description: String,
    /// Transport without credential values.
    pub spec: McpSpec,
    /// Public auth settings, with unfilled or reference-only slots.
    pub auth: McpAuth,
}

/// Safe managed transport: values are slots, never imported credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpSpec {
    /// A local process speaking MCP over stdio.
    Stdio {
        /// Executable.
        command: String,
        /// Arguments, with any credentials redacted. Such items are unavailable.
        args: Vec<String>,
        /// Environment keys and unfilled slots (references for a migration).
        env: BTreeMap<String, SecretSlot>,
    },
    /// A remote server.
    Http {
        /// Endpoint without credentials (no userinfo, query or fragment).
        url: String,
        /// Header names and unfilled slots (references for a migration).
        headers: BTreeMap<String, SecretSlot>,
    },
}

impl McpSpec {
    /// `stdio` or `http`.
    #[must_use]
    pub const fn transport(&self) -> &'static str {
        match self {
            Self::Stdio { .. } => "stdio",
            Self::Http { .. } => "http",
        }
    }
}

/// Lower-case `[a-z0-9]` words joined by single dashes, at most `max` bytes,
/// never starting or ending with a dash. Empty when nothing survives.
#[must_use]
pub fn slugify(text: &str, max: usize) -> String {
    let mut out = String::with_capacity(text.len().min(max));
    for c in text.chars().flat_map(char::to_lowercase) {
        if c.is_ascii_alphanumeric() {
            out.push(c);
        } else if !out.is_empty() && !out.ends_with('-') {
            out.push('-');
        }
        if out.len() >= max {
            break;
        }
    }
    out.truncate(max);
    out.trim_end_matches('-').to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugs_are_lowercase_dash_separated_and_bounded() {
        assert_eq!(slugify("My Repo_v2", 64), "my-repo-v2");
        assert_eq!(slugify("--Hello  World--", 64), "hello-world");
        assert_eq!(slugify("日本語", 64), "");
        assert_eq!(slugify("abcdef-ghij", 6), "abcdef");
        assert_eq!(slugify("abc def", 4), "abc");
    }

    #[test]
    fn items_are_preselected_only_when_importable() {
        let item = SourceItem {
            id: "skill:x".into(),
            kind: ImportItemKind::Skill,
            name: "x".into(),
            group: None,
            facts: vec![],
            notes: vec![],
            selected: true,
            unavailable: None,
            intent: Intent::Skill(SkillIntent {
                plugin: "p".into(),
                plugin_description: String::new(),
                skill: "x".into(),
                member: "x".into(),
                dir: PathBuf::from("/s/x"),
                descriptor_unreadable: false,
            }),
        };
        assert!(item.to_item(ImportState::New, None, None, 0).selected);
        assert!(
            !item
                .to_item(ImportState::AlreadyImported, None, None, 0)
                .selected
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_worktree_labels_match_across_case_slashes_and_verbatim() {
        let label = WorktreeLabel::fit("Feature Worktree").unwrap();
        let mut labels = WorktreeLabels::default();
        labels.insert(PathBuf::from(r"\\?\C:\Dev\Repo\Worktree\"), label.clone());
        assert_eq!(labels.len(), 1);
        assert_eq!(labels.get(Path::new(r"C:\Dev\Repo\Worktree")), Some(&label));
        assert_eq!(labels.get(Path::new("c:/dev/repo/worktree")), Some(&label));
        assert_eq!(labels.get(Path::new(r"C:\DEV\REPO\WORKTREE")), Some(&label));

        let mut other = WorktreeLabels::default();
        other.insert(PathBuf::from("c:/dev/repo/worktree"), label.clone());
        assert_eq!(labels, other);

        // Distinct Unicode paths that Rust `to_lowercase()` collapses remain distinct
        // under Windows ordinal case-insensitive path equality.
        for (left, right) in [
            ("C:\\wt\\\u{00DF}", r"C:\wt\ss"),
            ("C:\\wt\\\u{0130}", "C:\\wt\\i\u{0307}"),
            ("C:\\wt\\\u{212A}", r"C:\wt\k"),
        ] {
            let mut distinct = WorktreeLabels::default();
            let l1 = WorktreeLabel::fit("first").unwrap();
            let l2 = WorktreeLabel::fit("second").unwrap();
            distinct.insert(PathBuf::from(left), l1.clone());
            distinct.insert(PathBuf::from(right), l2.clone());
            assert_eq!(distinct.len(), 2, "{left:?} vs {right:?}");
            assert_eq!(distinct.get(Path::new(left)), Some(&l1));
            assert_eq!(distinct.get(Path::new(right)), Some(&l2));
        }

        // Same-length Unicode case variants still fold via CompareStringOrdinal.
        let mut cafe = WorktreeLabels::default();
        let l1 = WorktreeLabel::fit("cafe-one").unwrap();
        let l2 = WorktreeLabel::fit("cafe-two").unwrap();
        cafe.insert(PathBuf::from("C:\\wt\\caf\u{00E9}"), l1.clone());
        assert_eq!(cafe.get(Path::new("c:/WT/CAF\u{00C9}")), Some(&l1));
        let mut merged = WorktreeLabels::default();
        merged.insert(PathBuf::from("c:/wt/CAF\u{00C9}"), l2);
        cafe.merge(merged);
        assert_eq!(cafe.len(), 1);
        assert_eq!(cafe.get(Path::new("C:\\wt\\caf\u{00E9}")), Some(&l1));

        // Large same-length non-ASCII set stays fast via BTreeMap<WinCiPath, _>.
        let mut batch = WorktreeLabels::default();
        for idx in 0..1500u32 {
            let label = WorktreeLabel::fit(&format!("wt-{idx:04}")).unwrap();
            batch.insert(
                PathBuf::from(format!("C:\\wt\\caf\u{00E9}-{idx:04}")),
                label,
            );
        }
        assert_eq!(batch.len(), 1500);
        for idx in [0u32, 749, 1499] {
            let expected = WorktreeLabel::fit(&format!("wt-{idx:04}")).unwrap();
            assert_eq!(
                batch.get(Path::new(&format!("c:/WT/CAF\u{00C9}-{idx:04}"))),
                Some(&expected)
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_worktree_labels_key_existing_dirs_by_identity_and_keep_case_sensitive_siblings_separate()
     {
        let tmp = tempfile::tempdir().unwrap();
        let dir_a = tmp.path().join("RepoA");
        let dir_b = tmp.path().join("RepoB");
        std::fs::create_dir(&dir_a).unwrap();
        std::fs::create_dir(&dir_b).unwrap();

        let id_a = local_path_stable_id(&dir_a).expect("local directory has stable id");
        let id_b = local_path_stable_id(&dir_b).expect("second directory has stable id");
        assert_ne!(id_a, id_b);
        assert_eq!(
            local_path_stable_id(Path::new(r"\\server\share\repo")),
            None
        );

        let l1 = WorktreeLabel::fit("alpha").unwrap();
        let l2 = WorktreeLabel::fit("beta").unwrap();
        let mut real_labels = WorktreeLabels::default();
        let verbatim_trailing = PathBuf::from(format!(r"\\?\{}\", dir_a.display()));
        real_labels.insert(verbatim_trailing, l1.clone());
        real_labels.insert(dir_b.clone(), l2.clone());
        assert_eq!(real_labels.len(), 2);
        assert!(real_labels.by_id.contains_key(&id_a));
        assert!(real_labels.by_id.contains_key(&id_b));
        assert_eq!(real_labels.get(&dir_a), Some(&l1));
        assert_eq!(
            real_labels.get(Path::new(&dir_a.to_string_lossy().to_ascii_uppercase())),
            Some(&l1)
        );
        assert_eq!(
            real_labels.get(Path::new(&dir_a.to_string_lossy().replace('\\', "/"))),
            Some(&l1)
        );
        assert_eq!(real_labels.get(&dir_b), Some(&l2));

        let lookup = |p: &Path| match p.to_str() {
            Some(r"C:\cs\Repo" | r"c:/cs/Repo") => Some((1u64, 100u128)),
            Some(r"C:\cs\repo") => Some((1u64, 200u128)),
            _ => None,
        };
        let mut cs_labels = WorktreeLabels::default();
        cs_labels.insert_with(PathBuf::from(r"C:\cs\Repo"), l1.clone(), lookup);
        cs_labels.insert_with(PathBuf::from(r"C:\cs\repo"), l2.clone(), lookup);
        assert_eq!(cs_labels.len(), 2);
        assert_eq!(
            cs_labels.get_with(Path::new(r"C:\cs\Repo"), lookup),
            Some(&l1)
        );
        assert_eq!(
            cs_labels.get_with(Path::new(r"c:/cs/Repo"), lookup),
            Some(&l1)
        );
        assert_eq!(
            cs_labels.get_with(Path::new(r"C:\cs\repo"), lookup),
            Some(&l2)
        );
        assert_eq!(cs_labels.get_with(Path::new(r"C:\cs\REPO"), lookup), None);

        let mut other = WorktreeLabels::default();
        let l3 = WorktreeLabel::fit("gamma").unwrap();
        other.insert_with(PathBuf::from(r"c:/cs/Repo"), l3, lookup);
        cs_labels.merge(other);
        assert_eq!(cs_labels.len(), 2);
        assert_eq!(
            cs_labels.get_with(Path::new(r"C:\cs\Repo"), lookup),
            Some(&l1)
        );
        assert_eq!(
            cs_labels.get_with(Path::new(r"C:\cs\repo"), lookup),
            Some(&l2)
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_local_path_stable_id_refuses_junctions_without_traversing() {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let make_junction = |link: &Path, target: &Path| {
            let status = Command::new("powershell.exe")
                .args([
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "New-Item -ItemType Junction -Path $env:FLEET_TEST_LINK -Target $env:FLEET_TEST_TARGET | Out-Null",
                ])
                .env("FLEET_TEST_LINK", link)
                .env("FLEET_TEST_TARGET", target)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status()
                .unwrap();
            assert!(
                status.success(),
                "New-Item -ItemType Junction failed: {status}"
            );
        };

        let tmp = tempfile::tempdir().unwrap();
        let real_parent = tmp.path().join("real-parent");
        let real_target = real_parent.join("RepoA");
        std::fs::create_dir_all(&real_target).unwrap();
        let real_id = local_path_stable_id(&real_target).expect("real dir has stable id");

        let leaf_junction = tmp.path().join("leaf-junction");
        make_junction(&leaf_junction, &real_target);
        assert_eq!(local_path_stable_id(&leaf_junction), None);

        let ancestor_junction = tmp.path().join("ancestor-junction");
        make_junction(&ancestor_junction, &real_parent);
        let under_ancestor = ancestor_junction.join("RepoA");
        assert_eq!(local_path_stable_id(&under_ancestor), None);

        let label = WorktreeLabel::fit("alpha").unwrap();
        let mut labels = WorktreeLabels::default();
        labels.insert(real_target.clone(), label.clone());
        assert!(labels.by_id.contains_key(&real_id));
        assert_eq!(labels.get(&real_target), Some(&label));
        assert_eq!(labels.get(&leaf_junction), None);
        assert_eq!(labels.get(&under_ancestor), None);
    }

    #[cfg(windows)]
    #[test]
    fn windows_worktree_labels_empty_map_skips_identity_probe() {
        let empty = WorktreeLabels::default();
        let mut probes = 0usize;
        let got = empty.get_with(Path::new(r"C:\Dev\Repo"), |_| {
            probes += 1;
            Some((1, 1))
        });
        assert_eq!(got, None);
        assert_eq!(probes, 0);
    }

    #[cfg(windows)]
    #[test]
    fn windows_worktree_labels_skip_identity_probe_for_unrelated_paths() {
        let l_alpha = WorktreeLabel::fit("alpha").unwrap();
        let l_offline = WorktreeLabel::fit("offline").unwrap();
        let alpha_path = PathBuf::from(r"C:\Users\alice\.canopy\workspaces\ws1\worktrees\wt-alpha");
        let offline_path = PathBuf::from(r"C:\Offline\absent");

        let mut labels = WorktreeLabels::default();
        labels.insert_with(alpha_path, l_alpha.clone(), |_| Some((1, 100)));
        labels.insert_with(offline_path.clone(), l_offline.clone(), |_| None);

        // Unrelated canonical paths miss without probing filesystem identity.
        for unrelated in [
            Path::new(r"C:\Dev\OtherRepo\wt-new"),
            Path::new(r"\\?\C:\Dev\OtherRepo\wt-new"),
            Path::new(r"D:\Projects\app"),
        ] {
            let mut probes = 0usize;
            let got = labels.get_with(unrelated, |_| {
                probes += 1;
                Some((1, 999))
            });
            assert_eq!(got, None, "{unrelated:?}");
            assert_eq!(probes, 0, "unrelated path must not probe: {unrelated:?}");
        }

        // Unrelated path-keyed entries resolve directly without probing identity.
        let mut offline_probes = 0usize;
        let got_offline = labels.get_with(&offline_path, |_| {
            offline_probes += 1;
            Some((1, 999))
        });
        assert_eq!(got_offline, Some(&l_offline));
        assert_eq!(offline_probes, 0);

        // Casing, slash, verbatim, 8.3 short-name, and dot-segment aliases still probe and resolve.
        for alias in [
            Path::new(r"c:/users/alice/.canopy/workspaces/ws1/worktrees/WT-ALPHA/"),
            Path::new(r"\\?\C:\Users\alice\.canopy\workspaces\ws1\worktrees\wt-alpha"),
            Path::new(r"C:\Users\alice\.canopy\WORKSP~1\ws1\WORKTR~1\WT-ALP~1"),
            Path::new(r"C:\Users\alice\.canopy\workspaces\ws1\other\..\worktrees\wt-alpha"),
        ] {
            let mut probes = 0usize;
            let got = labels.get_with(alias, |_| {
                probes += 1;
                Some((1, 100))
            });
            assert_eq!(got, Some(&l_alpha), "{alias:?}");
            assert_eq!(probes, 1, "alias must probe identity: {alias:?}");
        }

        // Sibling paths under a known parent still probe identity.
        let sibling_other = Path::new(r"C:\Users\alice\.canopy\workspaces\ws1\worktrees\wt-beta");
        let mut sibling_miss_probes = 0usize;
        let got_sibling_miss = labels.get_with(sibling_other, |_| {
            sibling_miss_probes += 1;
            Some((1, 200))
        });
        assert_eq!(got_sibling_miss, None);
        assert_eq!(sibling_miss_probes, 1);

        let sibling_alias =
            Path::new(r"C:\Users\alice\.canopy\workspaces\ws1\worktrees\wt-alpha-link");
        let mut sibling_hit_probes = 0usize;
        let got_sibling_hit = labels.get_with(sibling_alias, |_| {
            sibling_hit_probes += 1;
            Some((1, 100))
        });
        assert_eq!(got_sibling_hit, Some(&l_alpha));
        assert_eq!(sibling_hit_probes, 1);
    }

    #[cfg(windows)]
    #[test]
    fn windows_worktree_labels_merge_keeps_distinct_missing_case_sibling() {
        let l_missing = WorktreeLabel::fit("missing-upper").unwrap();
        let l_live = WorktreeLabel::fit("live-lower").unwrap();
        let missing_upper = PathBuf::from(r"C:\cs\Repo");
        let live_lower = PathBuf::from(r"C:\cs\repo");
        let cs_lookup = |p: &Path| (p == Path::new(r"C:\cs\repo")).then_some((1u64, 200u128));

        let mut first = WorktreeLabels::default();
        first.insert_with(missing_upper.clone(), l_missing.clone(), cs_lookup);
        let mut second = WorktreeLabels::default();
        second.insert_with(live_lower.clone(), l_live.clone(), cs_lookup);

        first.merge(second);
        assert_eq!(first.len(), 2);
        assert_eq!(first.get_with(&live_lower, cs_lookup), Some(&l_live));
        assert_eq!(first.get_with(&missing_upper, cs_lookup), Some(&l_missing));

        let mut rev_first = WorktreeLabels::default();
        rev_first.insert_with(live_lower.clone(), l_live.clone(), cs_lookup);
        let mut rev_second = WorktreeLabels::default();
        rev_second.insert_with(missing_upper.clone(), l_missing.clone(), cs_lookup);
        rev_first.merge(rev_second);
        assert_eq!(rev_first.len(), 2);
        assert_eq!(rev_first.get_with(&live_lower, cs_lookup), Some(&l_live));
        assert_eq!(
            rev_first.get_with(&missing_upper, cs_lookup),
            Some(&l_missing)
        );

        // Same real checkout in a case-insensitive directory still folds with `self` winning.
        let tmp = tempfile::tempdir().unwrap();
        let real_dir = tmp.path().join("Repo");
        let upper_alias = tmp.path().join("REPO");
        let mut ci_first = WorktreeLabels::default();
        ci_first.insert(upper_alias.clone(), l_missing.clone());
        std::fs::create_dir(&real_dir).unwrap();
        let mut ci_second = WorktreeLabels::default();
        ci_second.insert(real_dir.clone(), l_live);
        ci_first.merge(ci_second);
        assert_eq!(ci_first.len(), 1);
        assert_eq!(ci_first.get(&real_dir), Some(&l_missing));
        assert_eq!(ci_first.get(&upper_alias), Some(&l_missing));
    }

    #[cfg(windows)]
    #[test]
    fn windows_worktree_labels_keep_cached_labels_across_recreation_and_evict_replaced_id() {
        let tmp = tempfile::tempdir().unwrap();
        let other_live = tmp.path().join("OtherLive");
        std::fs::create_dir(&other_live).unwrap();
        let recreated = tmp.path().join("Recreated");

        let l_other = WorktreeLabel::fit("other").unwrap();
        let l_first = WorktreeLabel::fit("first").unwrap();
        let l_second = WorktreeLabel::fit("second").unwrap();

        // (a) Absent checkout cached by path remains findable after creation on disk,
        // even when other live identity-keyed entries are present.
        let mut labels = WorktreeLabels::default();
        labels.insert(other_live, l_other);
        labels.insert(recreated.clone(), l_first.clone());
        assert_eq!(labels.len(), 2);
        assert_eq!(labels.by_id.len(), 1);
        assert_eq!(labels.by_path.len(), 1);

        std::fs::create_dir(&recreated).unwrap();
        let id_first = local_path_stable_id(&recreated).expect("recreated dir has stable id");
        assert_eq!(labels.get(&recreated), Some(&l_first));
        assert_eq!(
            labels.get(Path::new(&recreated.to_string_lossy().to_ascii_uppercase())),
            Some(&l_first)
        );

        // Re-inserting after creation migrates from path-keyed to identity-keyed without duplicating.
        labels.insert(recreated.clone(), l_first.clone());
        assert_eq!(labels.len(), 2);
        assert_eq!(labels.by_id.len(), 2);
        assert_eq!(labels.by_path.len(), 0);
        assert!(labels.by_id.contains_key(&id_first));

        // (b) Replacing a live checkout at the same path keeps lookup working and
        // evicts the replaced identity on re-insert.
        std::fs::remove_dir(&recreated).unwrap();
        std::fs::create_dir(&recreated).unwrap();
        let id_second = local_path_stable_id(&recreated).expect("replacement dir has stable id");
        assert_ne!(id_first, id_second);
        assert_eq!(labels.get(&recreated), Some(&l_first));

        labels.insert(recreated.clone(), l_second.clone());
        assert_eq!(labels.len(), 2);
        assert!(!labels.by_id.contains_key(&id_first));
        assert!(labels.by_id.contains_key(&id_second));
        assert_eq!(labels.get(&recreated), Some(&l_second));
    }

    #[cfg(windows)]
    #[test]
    fn windows_detect_env_reads_appdata_and_ignores_invalid_values() {
        let extra_unicode = PathBuf::from("D:\\Extra\\\u{00dc}ser");
        let env = DetectEnv::from_lookup(
            vec![
                PathBuf::from("relative"),
                PathBuf::from(r"\\server\share\canopy"),
                PathBuf::from(r"\\.\C:\device"),
                extra_unicode.clone(),
            ],
            |name| match name {
                "USERPROFILE" => Some(OsString::from(r"C:\Users\alice")),
                "HOME" => Some(OsString::from(r"C:\msys\alice")),
                "APPDATA" => Some(OsString::from(r"C:\Users\alice\AppData\Roaming")),
                "LOCALAPPDATA" => Some(OsString::from(r"C:\Users\alice\AppData\Local")),
                "CANOPY_DATA_DIR" => Some(OsString::from("relative/override")),
                _ => None,
            },
        );
        assert_eq!(env.home.as_deref(), Some(Path::new(r"C:\msys\alice")));
        assert_eq!(
            env.user_profile.as_deref(),
            Some(Path::new(r"C:\Users\alice"))
        );
        assert_eq!(
            env.app_data.as_deref(),
            Some(Path::new(r"C:\Users\alice\AppData\Roaming"))
        );
        assert_eq!(
            env.local_app_data.as_deref(),
            Some(Path::new(r"C:\Users\alice\AppData\Local"))
        );
        assert_eq!(env.data_dir_override, None);
        assert_eq!(env.extra_roots, vec![extra_unicode]);

        let fallback = DetectEnv::from_lookup(Vec::new(), |name| match name {
            "USERPROFILE" => Some(OsString::from(r"relative\profile")),
            "HOME" => Some(OsString::from(r"C:\FallbackHome")),
            "APPDATA" => Some(OsString::from("")),
            "LOCALAPPDATA" => Some(OsString::from(r"\\server\share\local")),
            "CANOPY_DATA_DIR" => Some(OsString::from(r"\\server\share\override")),
            _ => None,
        });
        assert_eq!(
            fallback.home.as_deref(),
            Some(Path::new(r"C:\FallbackHome"))
        );
        assert_eq!(fallback.user_profile, None);
        assert_eq!(fallback.app_data, None);
        assert_eq!(fallback.local_app_data, None);
        assert_eq!(fallback.data_dir_override, None);

        let unc_home = DetectEnv::from_lookup(Vec::new(), |name| match name {
            "HOME" => Some(OsString::from(r"\\server\share\home")),
            "USERPROFILE" => Some(OsString::from(r"C:\Users\alice")),
            _ => None,
        });
        assert_eq!(unc_home.home.as_deref(), Some(Path::new(r"C:\Users\alice")));
        assert_eq!(unc_home.user_profile, None);
    }
}
