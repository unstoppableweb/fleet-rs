//! The names Canopy's user gave worktrees, by checkout directory.
//!
//! Canopy keeps an optional `label` on a worktree row (`worktrees.json`,
//! `WorktreeData.label`): the user's name for it, which the sidebar shows in
//! place of the branch. fleet has the same notion (`Worktree.label`), so when
//! fleet starts tracking a checkout Canopy knows, the name comes along.
//!
//! Unlike a scan, this is asked for per attach request, so it reads only what
//! it needs (the workspace index, the rows of each `worktrees.json`, and
//! `workspace.json` for a multi-repo workspace that has a labelled row) and
//! has a `stat`-only fingerprint to say whether the answer changed.

use std::collections::hash_map::DefaultHasher;
#[cfg(not(windows))]
use std::fs;
#[cfg(windows)]
use std::fs::File;
use std::hash::{Hash as _, Hasher as _};
#[cfg(windows)]
use std::io::Read as _;
use std::path::{Path, PathBuf};

use fleet_core::WorktreeLabel;
#[cfg(windows)]
use serde::de::DeserializeOwned;
#[cfg(windows)]
use serde_json::Value;

use super::files::is_safe_segment;
#[cfg(not(windows))]
use super::files::{Loaded, Notes, read_versioned};
use super::model::{WorkspaceConfig, WorkspaceIndex, WorkspaceKind, WorktreeRow, WorktreesFile};
use crate::source::WorktreeLabels;

/// Every labelled worktree of the Canopy install at `root`.
///
/// A row's checkout is `<root>/workspaces/<ws>/worktrees/<wt>` (and, for a
/// multi-repo workspace, `.../<wt>/repos/<repo>` for each repository), plus
/// whatever checkout paths the row recorded when it was created.
#[cfg(not(windows))]
pub(super) fn read(root: &Path) -> WorktreeLabels {
    // Problems are not reported here: this is a best-effort lookup, and a scan
    // is where a damaged file gets a note.
    let mut notes = Notes::default();
    let Loaded::Found(index): Loaded<WorkspaceIndex> = read_versioned(
        &root.join("workspaces/index.json"),
        "workspaces/index.json",
        &[1],
        &mut notes,
    ) else {
        return WorktreeLabels::default();
    };
    let mut out = WorktreeLabels::default();
    for entry in &index.workspaces {
        if !matches!(
            entry.kind,
            WorkspaceKind::SingleRepo | WorkspaceKind::MultiRepo
        ) || !is_safe_segment(&entry.id)
        {
            continue;
        }
        let rel = format!("workspaces/{}/worktrees.json", entry.id);
        let Loaded::Found(file): Loaded<WorktreesFile> =
            read_versioned(&root.join(&rel), &rel, &[1], &mut notes)
        else {
            continue;
        };
        let labelled: Vec<(WorktreeRow, WorktreeLabel)> = file
            .worktrees
            .into_iter()
            .filter(|row| is_safe_segment(&row.id))
            .filter_map(|row| {
                let label = row.label.as_deref().and_then(WorktreeLabel::fit)?;
                Some((row, label))
            })
            .collect();
        if labelled.is_empty() {
            continue;
        }
        let repos = repo_ids(root, &entry.id, entry.kind, &mut notes);
        let base = root.join("workspaces").join(&entry.id).join("worktrees");
        for (row, label) in labelled {
            let dir = base.join(&row.id);
            let mut checkouts = vec![dir.clone()];
            checkouts.extend(repos.iter().map(|repo| dir.join("repos").join(repo)));
            checkouts.extend(
                row.creation
                    .iter()
                    .flat_map(|c| &c.checkouts)
                    .filter_map(|c| c.checkout_path.as_deref())
                    .map(PathBuf::from)
                    .filter(|p| p.is_absolute()),
            );
            for checkout in checkouts {
                // The key is what `attach` will look up: the canonical path.
                let key = fs::canonicalize(&checkout).unwrap_or(checkout);
                out.insert(key, label.clone());
            }
        }
    }
    out
}

/// Every labelled worktree of the Canopy install at `root`, read through open
/// no-follow directory handles on Windows.
#[cfg(windows)]
pub(super) fn read(root: &Path) -> WorktreeLabels {
    let Ok(root_handle) = super::files::open_dir_no_follow(root) else {
        return WorktreeLabels::default();
    };
    let Ok(ws_handle) = super::files::open_child_dir_no_follow(&root_handle, "workspaces") else {
        return WorktreeLabels::default();
    };
    read_from_workspaces_handle(root, &ws_handle)
}

#[cfg(windows)]
fn handle_leaf_matches(handle: &File, expected: &std::ffi::OsStr) -> bool {
    let Ok(final_path) = fleet_core::win_fs::handle_final_path(handle) else {
        return false;
    };
    let Some(leaf) = final_path.file_name() else {
        return false;
    };
    fleet_core::win_fs::path_eq_ci(Path::new(expected), Path::new(leaf))
}

#[cfg(windows)]
struct ParsedLocalPath {
    drive: u8,
    parts: Vec<std::ffi::OsString>,
}

#[cfg(windows)]
impl ParsedLocalPath {
    fn parse(path: &Path) -> Option<Self> {
        let abs = super::files::local_drive_abs(path).ok()?;
        let (drive, parts) = fleet_core::win_fs::parse_local_drive_path(&abs).ok()?;
        Some(Self { drive, parts })
    }

    fn strip_prefix_ci<'a>(&'a self, base: &Self) -> Option<&'a [std::ffi::OsString]> {
        if !self.drive.eq_ignore_ascii_case(&base.drive) || self.parts.len() < base.parts.len() {
            return None;
        }
        let matches = self
            .parts
            .iter()
            .zip(&base.parts)
            .all(|(a, b)| fleet_core::win_fs::path_eq_ci(Path::new(a), Path::new(b)));
        matches.then_some(&self.parts[base.parts.len()..])
    }

    fn to_path_buf(&self) -> PathBuf {
        let mut out = PathBuf::from(format!("{}:\\", char::from(self.drive)));
        for part in &self.parts {
            out.push(part);
        }
        out
    }
}

#[cfg(windows)]
struct WorkspaceRoots {
    bases: Vec<ParsedLocalPath>,
    fallback: PathBuf,
}

#[cfg(windows)]
impl WorkspaceRoots {
    fn from_handle(root: &Path, ws_handle: &File) -> Self {
        let ws = root.join("workspaces");
        let mut bases = Vec::with_capacity(2);
        let mut fallback = ws.clone();
        if let Some(parsed) = ParsedLocalPath::parse(&ws) {
            fallback = parsed.to_path_buf();
            bases.push(parsed);
        }
        if let Ok(final_path) = fleet_core::win_fs::handle_final_path(ws_handle) {
            if let Some(parsed) = ParsedLocalPath::parse(&final_path) {
                bases.push(parsed);
            }
            fallback = final_path;
        }
        Self { bases, fallback }
    }
}

#[cfg(windows)]
const MAX_INCOMPLETE_ROOTS: usize = 256;

#[cfg(windows)]
fn incomplete_roots()
-> &'static std::sync::Mutex<std::collections::HashSet<fleet_core::win_fs::StableFileId>> {
    static ROOTS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashSet<fleet_core::win_fs::StableFileId>>,
    > = std::sync::OnceLock::new();
    ROOTS.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
}

#[cfg(windows)]
fn set_root_incomplete(ws_handle: &File, incomplete: bool) {
    let Ok(id) = fleet_core::win_fs::file_identity(ws_handle).and_then(|info| info.stable_id())
    else {
        return;
    };
    let mut guard = incomplete_roots()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if incomplete {
        if guard.len() >= MAX_INCOMPLETE_ROOTS {
            guard.clear();
        }
        guard.insert(id);
    } else {
        guard.remove(&id);
    }
}

#[cfg(windows)]
fn is_root_incomplete(ws_handle: &File) -> Option<bool> {
    let id = fleet_core::win_fs::file_identity(ws_handle)
        .and_then(|info| info.stable_id())
        .ok()?;
    let guard = incomplete_roots()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Some(guard.contains(&id))
}

#[cfg(windows)]
fn is_retryable_open_error(err: &std::io::Error) -> bool {
    const ERROR_NOT_READY: i32 = 21;
    const ERROR_SHARING_VIOLATION: i32 = 32;
    const ERROR_LOCK_VIOLATION: i32 = 33;
    const ERROR_DRIVE_LOCKED: i32 = 108;
    const ERROR_BUSY: i32 = 170;
    matches!(
        err.raw_os_error(),
        Some(
            ERROR_NOT_READY
                | ERROR_SHARING_VIOLATION
                | ERROR_LOCK_VIOLATION
                | ERROR_DRIVE_LOCKED
                | ERROR_BUSY
        )
    ) || matches!(
        err.kind(),
        std::io::ErrorKind::Interrupted | std::io::ErrorKind::WouldBlock
    )
}

#[cfg(windows)]
enum ChildRead<T> {
    Found(T),
    Unavailable,
    Retryable,
}

#[cfg(windows)]
enum CheckoutKeyOutcome {
    Resolved(PathBuf),
    Skipped,
    Retryable,
}

#[cfg(windows)]
struct WinReadCtx<'a> {
    root: &'a Path,
    ws_handle: &'a File,
    ws_roots: WorkspaceRoots,
    drive_available: &'a dyn Fn(u8) -> bool,
    open_external: &'a dyn Fn(&Path) -> std::io::Result<File>,
    incomplete: bool,
}

#[cfg(windows)]
fn read_from_workspaces_handle(root: &Path, ws_handle: &File) -> WorktreeLabels {
    read_from_workspaces_handle_with(
        root,
        ws_handle,
        |drive| fleet_core::win_fs::ensure_local_drive_letter(drive).is_ok(),
        super::files::open_dir_no_follow,
    )
}

#[cfg(windows)]
fn read_from_workspaces_handle_with(
    root: &Path,
    ws_handle: &File,
    drive_available: impl Fn(u8) -> bool,
    open_external: impl Fn(&Path) -> std::io::Result<File>,
) -> WorktreeLabels {
    let index: WorkspaceIndex = match read_versioned_child(ws_handle, "index.json", &[1]) {
        ChildRead::Found(index) => index,
        ChildRead::Retryable => {
            set_root_incomplete(ws_handle, true);
            return WorktreeLabels::default();
        }
        ChildRead::Unavailable => {
            set_root_incomplete(ws_handle, false);
            return WorktreeLabels::default();
        }
    };
    let mut ctx = WinReadCtx {
        root,
        ws_handle,
        ws_roots: WorkspaceRoots::from_handle(root, ws_handle),
        drive_available: &drive_available,
        open_external: &open_external,
        incomplete: false,
    };
    let mut out = WorktreeLabels::default();
    for entry in &index.workspaces {
        if !matches!(
            entry.kind,
            WorkspaceKind::SingleRepo | WorkspaceKind::MultiRepo
        ) || !is_safe_segment(&entry.id)
        {
            continue;
        }
        let entry_handle = match super::files::open_child_dir_no_follow(ws_handle, &entry.id) {
            Ok(dir) => dir,
            Err(e) => {
                if is_retryable_open_error(&e) {
                    ctx.incomplete = true;
                }
                continue;
            }
        };
        read_workspace_entry_from_handle_with(&mut ctx, entry, &entry_handle, &mut out);
    }
    set_root_incomplete(ws_handle, ctx.incomplete);
    out
}

#[cfg(windows)]
fn read_workspace_entry_from_handle_with(
    ctx: &mut WinReadCtx<'_>,
    entry: &super::model::IndexEntry,
    entry_handle: &File,
    out: &mut WorktreeLabels,
) {
    if !handle_leaf_matches(entry_handle, entry.id.as_ref()) {
        return;
    }
    let file: WorktreesFile = match read_versioned_child(entry_handle, "worktrees.json", &[1]) {
        ChildRead::Found(file) => file,
        ChildRead::Retryable => {
            ctx.incomplete = true;
            return;
        }
        ChildRead::Unavailable => return,
    };
    let labelled: Vec<(WorktreeRow, WorktreeLabel)> = file
        .worktrees
        .into_iter()
        .filter(|row| is_safe_segment(&row.id))
        .filter_map(|row| {
            let label = row.label.as_deref().and_then(WorktreeLabel::fit)?;
            Some((row, label))
        })
        .collect();
    if labelled.is_empty() {
        return;
    }
    let repos = repo_ids_from_handle(entry_handle, entry.kind, &mut ctx.incomplete);
    insert_workspace_checkouts_windows(
        ctx.root,
        &entry.id,
        entry_handle,
        &repos,
        &labelled,
        &mut ctx.incomplete,
        out,
    );
    for (row, label) in labelled {
        for checkout in row
            .creation
            .iter()
            .flat_map(|c| &c.checkouts)
            .filter_map(|c| c.checkout_path.as_deref())
            .map(Path::new)
            .filter(|p| crate::is_valid_local_root(p))
        {
            match recorded_checkout_key_windows(ctx, checkout) {
                CheckoutKeyOutcome::Resolved(key) => {
                    out.insert(key, label.clone());
                }
                CheckoutKeyOutcome::Retryable => {
                    ctx.incomplete = true;
                }
                CheckoutKeyOutcome::Skipped => {}
            }
        }
    }
}

#[cfg(windows)]
fn recorded_checkout_key_windows(ctx: &WinReadCtx<'_>, checkout: &Path) -> CheckoutKeyOutcome {
    if ctx.ws_roots.bases.is_empty() {
        return CheckoutKeyOutcome::Skipped;
    }
    let Some(parsed) = ParsedLocalPath::parse(checkout) else {
        return CheckoutKeyOutcome::Skipped;
    };
    if let Some(rel) = ctx
        .ws_roots
        .bases
        .iter()
        .find_map(|base| parsed.strip_prefix_ci(base))
    {
        return resolve_under_handle_windows(ctx.ws_handle, &ctx.ws_roots.fallback, rel);
    }
    if !(ctx.drive_available)(parsed.drive) {
        return CheckoutKeyOutcome::Skipped;
    }
    checkout_key_windows(parsed.to_path_buf(), ctx.open_external)
}

#[cfg(windows)]
fn resolve_under_handle_windows(
    base_handle: &File,
    base_fallback: &Path,
    rel: &[std::ffi::OsString],
) -> CheckoutKeyOutcome {
    use fleet_core::win_fs::{
        ChildDisposition, ChildKind, DIR_READ_ACCESS, SHARE_ALL, ensure_handle_on_local_disk,
        handle_final_path, open_child_no_follow,
    };

    let mut current: Option<File> = None;
    let mut iter = rel.iter();
    while let Some(segment) = iter.next() {
        let parent = current.as_ref().unwrap_or(base_handle);
        match open_child_no_follow(
            parent,
            segment,
            DIR_READ_ACCESS,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        ) {
            Ok(dir) => {
                if ensure_handle_on_local_disk(&dir).is_err() || !handle_leaf_matches(&dir, segment)
                {
                    return CheckoutKeyOutcome::Skipped;
                }
                current = Some(dir);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let mut missing =
                    handle_final_path(parent).unwrap_or_else(|_| base_fallback.to_path_buf());
                missing.push(segment);
                for rest in iter {
                    missing.push(rest);
                }
                return CheckoutKeyOutcome::Resolved(missing);
            }
            Err(e) if is_retryable_open_error(&e) => return CheckoutKeyOutcome::Retryable,
            Err(_) => return CheckoutKeyOutcome::Skipped,
        }
    }
    let reached = current.as_ref().unwrap_or(base_handle);
    CheckoutKeyOutcome::Resolved(handle_final_path(reached).unwrap_or_else(|_| {
        let mut fallback = base_fallback.to_path_buf();
        for segment in rel {
            fallback.push(segment);
        }
        fallback
    }))
}

#[cfg(windows)]
fn insert_workspace_checkouts_windows(
    root: &Path,
    entry_id: &str,
    entry_handle: &File,
    repos: &[String],
    labelled: &[(WorktreeRow, WorktreeLabel)],
    incomplete: &mut bool,
    out: &mut WorktreeLabels,
) {
    let fallback_entry = || root.join("workspaces").join(entry_id);
    match super::files::open_child_dir_no_follow(entry_handle, "worktrees") {
        Ok(wt_root) => {
            if !handle_leaf_matches(&wt_root, "worktrees".as_ref()) {
                return;
            }
            let wt_root_base = fleet_core::win_fs::handle_final_path(&wt_root)
                .unwrap_or_else(|_| fallback_entry().join("worktrees"));
            for (row, label) in labelled {
                match super::files::open_child_dir_no_follow(&wt_root, &row.id) {
                    Ok(wt_dir) => {
                        if !handle_leaf_matches(&wt_dir, row.id.as_ref()) {
                            continue;
                        }
                        let wt_path = fleet_core::win_fs::handle_final_path(&wt_dir)
                            .unwrap_or_else(|_| wt_root_base.join(&row.id));
                        out.insert(wt_path.clone(), label.clone());
                        if !repos.is_empty() {
                            insert_repo_checkouts_windows(
                                &wt_dir, &wt_path, repos, label, incomplete, out,
                            );
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        let dir = wt_root_base.join(&row.id);
                        out.insert(dir.clone(), label.clone());
                        for repo in repos {
                            out.insert(dir.join("repos").join(repo), label.clone());
                        }
                    }
                    Err(e) if is_retryable_open_error(&e) => {
                        *incomplete = true;
                    }
                    Err(_) => {}
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let wt_base = fleet_core::win_fs::handle_final_path(entry_handle)
                .unwrap_or_else(|_| fallback_entry())
                .join("worktrees");
            for (row, label) in labelled {
                let dir = wt_base.join(&row.id);
                out.insert(dir.clone(), label.clone());
                for repo in repos {
                    out.insert(dir.join("repos").join(repo), label.clone());
                }
            }
        }
        Err(e) if is_retryable_open_error(&e) => {
            *incomplete = true;
        }
        Err(_) => {}
    }
}

#[cfg(windows)]
fn insert_repo_checkouts_windows(
    wt_dir: &File,
    wt_path: &Path,
    repos: &[String],
    label: &WorktreeLabel,
    incomplete: &mut bool,
    out: &mut WorktreeLabels,
) {
    match super::files::open_child_dir_no_follow(wt_dir, "repos") {
        Ok(repos_dir) => {
            if !handle_leaf_matches(&repos_dir, "repos".as_ref()) {
                return;
            }
            let repos_base = fleet_core::win_fs::handle_final_path(&repos_dir)
                .unwrap_or_else(|_| wt_path.join("repos"));
            for repo in repos {
                match super::files::open_child_dir_no_follow(&repos_dir, repo) {
                    Ok(repo_dir) => {
                        if !handle_leaf_matches(&repo_dir, repo.as_ref()) {
                            continue;
                        }
                        let key = fleet_core::win_fs::handle_final_path(&repo_dir)
                            .unwrap_or_else(|_| repos_base.join(repo));
                        out.insert(key, label.clone());
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        out.insert(repos_base.join(repo), label.clone());
                    }
                    Err(e) if is_retryable_open_error(&e) => {
                        *incomplete = true;
                    }
                    Err(_) => {}
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            for repo in repos {
                out.insert(wt_path.join("repos").join(repo), label.clone());
            }
        }
        Err(e) if is_retryable_open_error(&e) => {
            *incomplete = true;
        }
        Err(_) => {}
    }
}

#[cfg(windows)]
fn read_versioned_child<T: DeserializeOwned>(
    dir: &File,
    name: &str,
    supported: &[u64],
) -> ChildRead<T> {
    let mut file = match super::files::open_child_file_no_follow(dir, name) {
        Ok(file) => file,
        Err(e) if is_retryable_open_error(&e) => return ChildRead::Retryable,
        Err(_) => return ChildRead::Unavailable,
    };
    let Ok(meta) = file.metadata() else {
        return ChildRead::Unavailable;
    };
    if !meta.is_file() || meta.len() > super::files::MAX_JSON_BYTES {
        return ChildRead::Unavailable;
    }
    let mut text = String::new();
    if let Err(e) = file
        .by_ref()
        .take(super::files::MAX_JSON_BYTES)
        .read_to_string(&mut text)
    {
        return if is_retryable_open_error(&e) {
            ChildRead::Retryable
        } else {
            ChildRead::Unavailable
        };
    }
    let Ok(value): Result<Value, _> = serde_json::from_str(&text) else {
        return ChildRead::Unavailable;
    };
    let Some(version) = value.get("version").and_then(Value::as_u64) else {
        return ChildRead::Unavailable;
    };
    if !supported.contains(&version) {
        return ChildRead::Unavailable;
    }
    serde_json::from_value(value).map_or(ChildRead::Unavailable, ChildRead::Found)
}

#[cfg(windows)]
fn repo_ids_from_handle(
    entry_handle: &File,
    kind: WorkspaceKind,
    incomplete: &mut bool,
) -> Vec<String> {
    if kind != WorkspaceKind::MultiRepo {
        return Vec::new();
    }
    match read_versioned_child::<WorkspaceConfig>(entry_handle, "workspace.json", &[1]) {
        ChildRead::Found(config) => config
            .repos
            .into_iter()
            .map(|repo| repo.id)
            .filter(|id| is_safe_segment(id))
            .collect(),
        ChildRead::Retryable => {
            *incomplete = true;
            Vec::new()
        }
        ChildRead::Unavailable => Vec::new(),
    }
}

#[cfg(windows)]
fn checkout_key_windows(
    checkout: PathBuf,
    open_external: &dyn Fn(&Path) -> std::io::Result<File>,
) -> CheckoutKeyOutcome {
    if !crate::is_valid_local_root(&checkout) {
        return CheckoutKeyOutcome::Skipped;
    }
    match open_external(&checkout) {
        Ok(dir) => CheckoutKeyOutcome::Resolved(
            fleet_core::win_fs::handle_final_path(&dir).unwrap_or(checkout),
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            CheckoutKeyOutcome::Resolved(checkout)
        }
        Err(e) if is_retryable_open_error(&e) => CheckoutKeyOutcome::Retryable,
        Err(_) => CheckoutKeyOutcome::Skipped,
    }
}

/// The repository ids of a multi-repo workspace (none for a single-repo one).
#[cfg(not(windows))]
fn repo_ids(root: &Path, workspace: &str, kind: WorkspaceKind, notes: &mut Notes) -> Vec<String> {
    if kind != WorkspaceKind::MultiRepo {
        return Vec::new();
    }
    let rel = format!("workspaces/{workspace}/workspace.json");
    match read_versioned::<WorkspaceConfig>(&root.join(&rel), &rel, &[1], notes) {
        Loaded::Found(config) => config
            .repos
            .into_iter()
            .map(|repo| repo.id)
            .filter(|id| is_safe_segment(id))
            .collect(),
        Loaded::Missing | Loaded::Unusable => Vec::new(),
    }
}

/// A fingerprint of the files [`read`] depends on: size and modification time
/// of the workspace index and of every workspace's `worktrees.json` (and
/// `workspace.json`, which names a multi-repo workspace's repositories). One
/// directory listing and a `stat` per workspace.
#[cfg(not(windows))]
pub(super) fn stamp(root: &Path) -> Option<u64> {
    let workspaces = root.join("workspaces");
    let mut names: Vec<_> = fs::read_dir(&workspaces)
        .ok()?
        .filter_map(|e| e.ok().map(|e| e.file_name()))
        .collect();
    names.sort();
    let mut hasher = DefaultHasher::new();
    let mut add = |path: &Path| -> Option<()> {
        path.hash(&mut hasher);
        if let Ok(meta) = fs::metadata(path) {
            meta.len().hash(&mut hasher);
            meta.modified().ok().hash(&mut hasher);
        }
        Some(())
    };
    add(&workspaces.join("index.json"))?;
    for name in names {
        let dir = workspaces.join(name);
        add(&dir.join("worktrees.json"))?;
        add(&dir.join("workspace.json"))?;
    }
    Some(hasher.finish())
}

/// A fingerprint of the files [`read`] depends on, enumerated and queried
/// directly through open no-follow directory handles on Windows.
#[cfg(windows)]
pub(super) fn stamp(root: &Path) -> Option<u64> {
    let root_handle = super::files::open_dir_no_follow(root).ok()?;
    let ws_handle = super::files::open_child_dir_no_follow(&root_handle, "workspaces").ok()?;
    stamp_from_workspaces_handle(&root.join("workspaces"), &ws_handle)
}

#[cfg(windows)]
fn hash_child_file(dir: &File, key: &Path, name: &str, hasher: &mut DefaultHasher) -> Option<()> {
    key.hash(hasher);
    match super::files::open_child_file_no_follow(dir, name) {
        Ok(file) => {
            let meta = file.metadata().ok()?;
            meta.len().hash(hasher);
            meta.modified().ok().hash(hasher);
            Some(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(()),
        Err(_) => None,
    }
}

#[cfg(windows)]
fn stamp_from_workspaces_handle(workspaces: &Path, ws_handle: &File) -> Option<u64> {
    let drives_stamp = fleet_core::win_fs::local_drives_stamp()?;
    stamp_from_workspaces_handle_with(workspaces, ws_handle, drives_stamp)
}

#[cfg(windows)]
fn stamp_from_workspaces_handle_with(
    workspaces: &Path,
    ws_handle: &File,
    drives_stamp: u64,
) -> Option<u64> {
    use fleet_core::win_fs::{
        ChildDisposition, ChildKind, DIR_READ_ACCESS, FILE_ATTRIBUTE_DIRECTORY,
        FILE_ATTRIBUTE_REPARSE_POINT, SHARE_ALL, ensure_handle_on_local_disk, open_child_no_follow,
        visit_dir_entries,
    };

    if is_root_incomplete(ws_handle)? {
        return None;
    }

    let mut names = Vec::new();
    let mut saw_reparse = false;
    visit_dir_entries(ws_handle, |name, attrs| {
        if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            saw_reparse = true;
            return false;
        }
        if (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 {
            names.push(name);
        }
        true
    })
    .ok()?;
    if saw_reparse {
        return None;
    }
    names.sort();

    let mut hasher = DefaultHasher::new();
    drives_stamp.hash(&mut hasher);
    hash_child_file(
        ws_handle,
        &workspaces.join("index.json"),
        "index.json",
        &mut hasher,
    )?;
    for name in names {
        let child_dir = match open_child_no_follow(
            ws_handle,
            &name,
            DIR_READ_ACCESS,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        ) {
            Ok(dir) => {
                ensure_handle_on_local_disk(&dir).ok()?;
                dir
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                continue;
            }
            Err(_) => return None,
        };
        let dir_key = workspaces.join(&name);
        hash_child_file(
            &child_dir,
            &dir_key.join("worktrees.json"),
            "worktrees.json",
            &mut hasher,
        )?;
        hash_child_file(
            &child_dir,
            &dir_key.join("workspace.json"),
            "workspace.json",
            &mut hasher,
        )?;
    }
    Some(hasher.finish())
}

#[cfg(all(test, windows))]
mod tests {
    use std::fs;
    use std::os::windows::process::CommandExt as _;
    use std::path::Path;
    use std::process::{Command, Stdio};

    use super::*;

    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    fn create_junction(link: &Path, target: &Path) -> std::io::Result<()> {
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
            .status()?;
        assert!(status.success(), "junction creation failed: {status}");
        Ok(())
    }

    #[test]
    fn stamp_and_read_stay_bound_to_verified_workspaces_handle() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let ws = root.join("workspaces");
        let alpha = ws.join("alpha");
        let alpha_wt1 = alpha.join("worktrees/wt1");
        let alpha_recorded = alpha.join("recorded-checkout");
        let external_ok = tmp.path().join("external-ok");
        let external_target = tmp.path().join("external-target");
        let external_junc = tmp.path().join("external-junc");
        fs::create_dir_all(&alpha_wt1).unwrap();
        fs::create_dir_all(&alpha_recorded).unwrap();
        fs::create_dir_all(&external_ok).unwrap();
        fs::create_dir_all(&external_target).unwrap();
        create_junction(&external_junc, &external_target).unwrap();

        let wt1_json = serde_json::to_string(&alpha_wt1).unwrap();
        let recorded_json = serde_json::to_string(&alpha_recorded).unwrap();
        let ok_json = serde_json::to_string(&external_ok).unwrap();
        let junc_json = serde_json::to_string(&external_junc).unwrap();
        fs::write(
            ws.join("index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","type":"single-repo"}]}"#,
        )
        .unwrap();
        fs::write(
            alpha.join("worktrees.json"),
            format!(
                r#"{{"version":1,"worktrees":[{{"id":"wt1","label":"Original Label","creation":{{"checkouts":[{{"checkoutPath":{wt1_json}}},{{"checkoutPath":{recorded_json}}},{{"checkoutPath":{ok_json}}},{{"checkoutPath":{junc_json}}},{{"checkoutPath":"\\\\server\\share\\wt"}}]}}}}]}}"#
            ),
        )
        .unwrap();

        let before_stamp = stamp(&root).unwrap();
        let labels = read(&root);
        assert_eq!(
            labels.get(&alpha_wt1).map(WorktreeLabel::as_str),
            Some("Original Label")
        );
        assert_eq!(
            labels.get(&alpha_recorded).map(WorktreeLabel::as_str),
            Some("Original Label")
        );
        assert_eq!(
            labels.get(&external_ok).map(WorktreeLabel::as_str),
            Some("Original Label")
        );
        assert_eq!(labels.get(&external_junc), None);
        assert_eq!(labels.get(&external_target), None);
        assert_eq!(labels.get(Path::new(r"\\server\share\wt")), None);

        // Hold the verified workspaces handle, then swap the path with a replacement directory.
        let root_h = super::super::files::open_dir_no_follow(&root).unwrap();
        let ws_h = super::super::files::open_child_dir_no_follow(&root_h, "workspaces").unwrap();
        let moved = root.join("workspaces-moved");
        fs::rename(&ws, &moved).unwrap();
        let moved_wt1 = moved.join("alpha/worktrees/wt1");
        let moved_recorded = moved.join("alpha/recorded-checkout");

        let decoy_beta = ws.join("beta");
        let decoy_alpha_wt1 = ws.join("alpha/worktrees/wt1");
        let decoy_alpha_recorded = ws.join("alpha/recorded-checkout");
        fs::create_dir_all(&decoy_beta).unwrap();
        fs::create_dir_all(&decoy_alpha_wt1).unwrap();
        fs::create_dir_all(&decoy_alpha_recorded).unwrap();
        fs::write(
            ws.join("index.json"),
            r#"{"version":1,"workspaces":[{"id":"beta","type":"single-repo"}]}"#,
        )
        .unwrap();
        fs::write(
            decoy_beta.join("worktrees.json"),
            format!(
                r#"{{"version":1,"worktrees":[{{"id":"wt1","label":"Decoy Label","creation":{{"checkouts":[{{"checkoutPath":{ok_json}}}]}}}}]}}"#
            ),
        )
        .unwrap();

        // Both stamp and read must stay bound to `ws_h` and ignore the replacement at `ws`.
        assert_eq!(stamp_from_workspaces_handle(&ws, &ws_h), Some(before_stamp));
        let bound_labels = read_from_workspaces_handle(&root, &ws_h);
        assert_eq!(
            bound_labels.get(&moved_wt1).map(WorktreeLabel::as_str),
            Some("Original Label")
        );
        assert_eq!(
            bound_labels.get(&moved_recorded).map(WorktreeLabel::as_str),
            Some("Original Label")
        );
        assert_eq!(bound_labels.get(&decoy_alpha_wt1), None);
        assert_eq!(bound_labels.get(&decoy_alpha_recorded), None);
        assert_eq!(
            bound_labels.get(&external_ok).map(WorktreeLabel::as_str),
            Some("Original Label")
        );
    }

    #[test]
    fn workspace_entry_leaf_mismatch_is_skipped() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let ws = root.join("workspaces");
        let alpha = ws.join("alpha");
        let alpha_wt1 = alpha.join("worktrees/wt1");
        fs::create_dir_all(&alpha_wt1).unwrap();
        fs::write(
            alpha.join("worktrees.json"),
            r#"{"version":1,"worktrees":[{"id":"wt1","label":"Leaf Label"}]}"#,
        )
        .unwrap();

        let root_h = super::super::files::open_dir_no_follow(&root).unwrap();
        let ws_h = super::super::files::open_child_dir_no_follow(&root_h, "workspaces").unwrap();
        let entry_h = super::super::files::open_child_dir_no_follow(&ws_h, "alpha").unwrap();
        let other = ws.join("other");
        fs::rename(&alpha, &other).unwrap();
        let allow_local = |drive: u8| fleet_core::win_fs::ensure_local_drive_letter(drive).is_ok();
        let mut ctx = WinReadCtx {
            root: &root,
            ws_handle: &ws_h,
            ws_roots: WorkspaceRoots::from_handle(&root, &ws_h),
            drive_available: &allow_local,
            open_external: &super::super::files::open_dir_no_follow,
            incomplete: false,
        };
        let mismatch_entry = super::super::model::IndexEntry {
            id: "alpha".to_owned(),
            name: "alpha".to_owned(),
            kind: WorkspaceKind::SingleRepo,
        };
        let mut skipped = WorktreeLabels::default();
        read_workspace_entry_from_handle_with(&mut ctx, &mismatch_entry, &entry_h, &mut skipped);
        assert!(skipped.is_empty());

        let matched_entry = super::super::model::IndexEntry {
            id: "other".to_owned(),
            name: "other".to_owned(),
            kind: WorkspaceKind::SingleRepo,
        };
        let mut loaded = WorktreeLabels::default();
        read_workspace_entry_from_handle_with(&mut ctx, &matched_entry, &entry_h, &mut loaded);
        assert_eq!(
            loaded
                .get(&other.join("worktrees/wt1"))
                .map(WorktreeLabel::as_str),
            Some("Leaf Label")
        );
    }

    #[test]
    fn stamp_and_read_refuse_junction_workspaces_and_reparse_children() {
        let tmp = tempfile::tempdir().unwrap();
        let real_ws = tmp.path().join("real-workspaces");
        let real_alpha = real_ws.join("alpha");
        fs::create_dir_all(&real_alpha).unwrap();
        fs::write(
            real_ws.join("index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","type":"single-repo"}]}"#,
        )
        .unwrap();
        fs::write(
            real_alpha.join("worktrees.json"),
            r#"{"version":1,"worktrees":[{"id":"wt1","label":"Real"}]}"#,
        )
        .unwrap();

        // Junction at `<root>/workspaces` is refused.
        let root_junc_ws = tmp.path().join("root-junc-ws");
        fs::create_dir_all(&root_junc_ws).unwrap();
        create_junction(&root_junc_ws.join("workspaces"), &real_ws).unwrap();
        assert_eq!(stamp(&root_junc_ws), None);
        assert!(read(&root_junc_ws).is_empty());

        // Junction child inside `<root>/workspaces/<linked>` is refused.
        let root_junc_child = tmp.path().join("root-junc-child");
        let ws_child = root_junc_child.join("workspaces");
        fs::create_dir_all(&ws_child).unwrap();
        fs::write(
            ws_child.join("index.json"),
            r#"{"version":1,"workspaces":[{"id":"linked","type":"single-repo"}]}"#,
        )
        .unwrap();
        create_junction(&ws_child.join("linked"), &real_alpha).unwrap();
        assert_eq!(stamp(&root_junc_child), None);
        assert!(read(&root_junc_child).is_empty());

        // Reparse point in place of `worktrees.json` is refused.
        let root_junc_file = tmp.path().join("root-junc-file");
        let alpha_junc_file = root_junc_file.join("workspaces/alpha");
        fs::create_dir_all(&alpha_junc_file).unwrap();
        fs::write(
            root_junc_file.join("workspaces/index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","type":"single-repo"}]}"#,
        )
        .unwrap();
        create_junction(&alpha_junc_file.join("worktrees.json"), &real_alpha).unwrap();
        assert_eq!(stamp(&root_junc_file), None);
        assert!(read(&root_junc_file).is_empty());

        // Junction at `<root>/workspaces/<ws>/worktrees` omits workspace-owned checkouts.
        let ext_wt_root = tmp.path().join("external-wt-root");
        fs::create_dir_all(ext_wt_root.join("wt1")).unwrap();
        let root_junc_wt = tmp.path().join("root-junc-wt");
        let alpha_junc_wt = root_junc_wt.join("workspaces/alpha");
        fs::create_dir_all(&alpha_junc_wt).unwrap();
        fs::write(
            root_junc_wt.join("workspaces/index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","type":"single-repo"}]}"#,
        )
        .unwrap();
        fs::write(
            alpha_junc_wt.join("worktrees.json"),
            r#"{"version":1,"worktrees":[{"id":"wt1","label":"Real"}]}"#,
        )
        .unwrap();
        create_junction(&alpha_junc_wt.join("worktrees"), &ext_wt_root).unwrap();
        assert!(read(&root_junc_wt).is_empty());
    }

    #[test]
    fn recorded_checkouts_with_repeated_and_mixed_separators_stay_bound_to_handle() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let ws = root.join("workspaces");
        let alpha = ws.join("alpha");
        let cases = [
            "recorded-verbatim-dup",
            "recorded-verbatim-root-dup",
            "recorded-nonverbatim-dup",
            "recorded-mixed-slash",
        ];
        for name in cases {
            fs::create_dir_all(alpha.join(name)).unwrap();
        }

        let root_abs = super::super::files::local_drive_abs(&root).unwrap();
        let root_str = fleet_core::win_fs::strip_verbatim(&root_abs.to_string_lossy());
        let (drive_colon, root_tail) = root_str.split_once('\\').unwrap();
        let spellings = [
            format!(r"\\?\{root_str}\\workspaces\alpha\recorded-verbatim-dup"),
            format!(r"\\?\{drive_colon}\\{root_tail}\workspaces\alpha\recorded-verbatim-root-dup"),
            format!(r"{root_str}\\workspaces\\alpha\\recorded-nonverbatim-dup"),
            format!(
                "{}/workspaces//alpha\\recorded-mixed-slash/",
                root_str.replace('\\', "/").to_ascii_lowercase()
            ),
        ];
        let checkouts_json: Vec<String> = spellings
            .iter()
            .map(|s| {
                format!(
                    r#"{{"checkoutPath":{}}}"#,
                    serde_json::to_string(s).unwrap()
                )
            })
            .collect();
        fs::write(
            ws.join("index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","type":"single-repo"}]}"#,
        )
        .unwrap();
        fs::write(
            alpha.join("worktrees.json"),
            format!(
                r#"{{"version":1,"worktrees":[{{"id":"wt1","label":"Original Label","creation":{{"checkouts":[{}]}}}}]}}"#,
                checkouts_json.join(",")
            ),
        )
        .unwrap();

        let root_h = super::super::files::open_dir_no_follow(&root).unwrap();
        let ws_h = super::super::files::open_child_dir_no_follow(&root_h, "workspaces").unwrap();
        let moved = root.join("workspaces-moved");
        fs::rename(&ws, &moved).unwrap();

        for name in cases {
            fs::create_dir_all(ws.join("alpha").join(name)).unwrap();
        }

        let bound_labels = read_from_workspaces_handle(&root, &ws_h);
        for (name, spelling) in cases.iter().zip(&spellings) {
            let moved_path = moved.join("alpha").join(name);
            let decoy_path = ws.join("alpha").join(name);
            assert_eq!(
                bound_labels.get(&moved_path).map(WorktreeLabel::as_str),
                Some("Original Label"),
                "expected handle-relative resolution for {spelling} -> {}",
                moved_path.display()
            );
            assert_eq!(
                bound_labels.get(&decoy_path),
                None,
                "decoy at {} must not be resolved for {spelling}",
                decoy_path.display()
            );
        }
    }

    #[test]
    fn stamp_moves_when_local_drive_availability_changes_without_json_edit() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let ws = root.join("workspaces");
        let alpha = ws.join("alpha");
        let external_ok = tmp.path().join("external-drive-wt");
        fs::create_dir_all(&alpha).unwrap();
        fs::create_dir_all(&external_ok).unwrap();

        let ext_json = serde_json::to_string(&external_ok).unwrap();
        fs::write(
            ws.join("index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","type":"single-repo"}]}"#,
        )
        .unwrap();
        fs::write(
            alpha.join("worktrees.json"),
            format!(
                r#"{{"version":1,"worktrees":[{{"id":"wt1","label":"External Label","creation":{{"checkouts":[{{"checkoutPath":{ext_json}}}]}}}}]}}"#
            ),
        )
        .unwrap();

        let root_h = super::super::files::open_dir_no_follow(&root).unwrap();
        let ws_h = super::super::files::open_child_dir_no_follow(&root_h, "workspaces").unwrap();

        // Verify production `stamp` incorporates the live local-drives fingerprint.
        let live_drives = fleet_core::win_fs::local_drives_stamp().unwrap();
        assert_eq!(
            stamp(&root),
            stamp_from_workspaces_handle_with(&ws, &ws_h, live_drives)
        );

        // While the recorded checkout's drive is unavailable, the label map omits it.
        let drives_before = live_drives.wrapping_add(1);
        let stamp_before = stamp_from_workspaces_handle_with(&ws, &ws_h, drives_before).unwrap();
        let labels_before = read_from_workspaces_handle_with(
            &root,
            &ws_h,
            |_| false,
            super::super::files::open_dir_no_follow,
        );
        assert_eq!(labels_before.get(&external_ok), None);

        // When local drive availability changes without editing any Canopy JSON file,
        // the stamp moves so a subsequent refresh loads the external checkout's label.
        let stamp_after = stamp_from_workspaces_handle_with(&ws, &ws_h, live_drives).unwrap();
        assert_ne!(stamp_after, stamp_before);
        assert_eq!(
            stamp_from_workspaces_handle_with(&ws, &ws_h, live_drives),
            Some(stamp_after)
        );
        let labels_after = read_from_workspaces_handle_with(
            &root,
            &ws_h,
            |drive| fleet_core::win_fs::ensure_local_drive_letter(drive).is_ok(),
            super::super::files::open_dir_no_follow,
        );
        assert_eq!(
            labels_after.get(&external_ok).map(WorktreeLabel::as_str),
            Some("External Label")
        );
    }

    #[test]
    fn transient_sharing_error_marks_stamp_incomplete_until_next_clean_read() {
        const ERROR_SHARING_VIOLATION: i32 = 32;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let ws = root.join("workspaces");
        let alpha = ws.join("alpha");
        let external_ok = tmp.path().join("external-busy-wt");
        fs::create_dir_all(&alpha).unwrap();
        fs::create_dir_all(&external_ok).unwrap();

        let ext_json = serde_json::to_string(&external_ok).unwrap();
        fs::write(
            ws.join("index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","type":"single-repo"}]}"#,
        )
        .unwrap();
        fs::write(
            alpha.join("worktrees.json"),
            format!(
                r#"{{"version":1,"worktrees":[{{"id":"wt1","label":"Busy Label","creation":{{"checkouts":[{{"checkoutPath":{ext_json}}}]}}}}]}}"#
            ),
        )
        .unwrap();

        let initial_stamp = stamp(&root).unwrap();
        let root_h = super::super::files::open_dir_no_follow(&root).unwrap();
        let ws_h = super::super::files::open_child_dir_no_follow(&root_h, "workspaces").unwrap();

        // A transient sharing violation omits the checkout and marks the root incomplete
        // so `stamp` returns `None` without any JSON or drive change.
        let labels_busy = read_from_workspaces_handle_with(
            &root,
            &ws_h,
            |drive| fleet_core::win_fs::ensure_local_drive_letter(drive).is_ok(),
            |_| Err(std::io::Error::from_raw_os_error(ERROR_SHARING_VIOLATION)),
        );
        assert_eq!(labels_busy.get(&external_ok), None);
        assert_eq!(stamp(&root), None);

        // Once access returns, the next read loads the checkout and clears the incomplete mark.
        let labels_ready = read(&root);
        assert_eq!(
            labels_ready.get(&external_ok).map(WorktreeLabel::as_str),
            Some("Busy Label")
        );
        assert_eq!(stamp(&root), Some(initial_stamp));

        // Permanent open refusals do not mark the root incomplete.
        let labels_denied = read_from_workspaces_handle_with(
            &root,
            &ws_h,
            |drive| fleet_core::win_fs::ensure_local_drive_letter(drive).is_ok(),
            |_| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "reparse point",
                ))
            },
        );
        assert_eq!(labels_denied.get(&external_ok), None);
        assert_eq!(stamp(&root), Some(initial_stamp));
    }

    #[test]
    fn stamp_and_read_refuse_file_symlink_worktrees_json() {
        const ERROR_PRIVILEGE_NOT_HELD: i32 = 1314;

        let tmp = tempfile::tempdir().unwrap();
        let real_target = tmp.path().join("real-worktrees.json");
        fs::write(
            &real_target,
            r#"{"version":1,"worktrees":[{"id":"wt1","label":"Real"}]}"#,
        )
        .unwrap();

        let root = tmp.path().join("root-symlink-file");
        let alpha = root.join("workspaces/alpha");
        fs::create_dir_all(alpha.join("worktrees/wt1")).unwrap();
        fs::write(
            root.join("workspaces/index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","type":"single-repo"}]}"#,
        )
        .unwrap();

        let link = alpha.join("worktrees.json");
        if let Err(err) = std::os::windows::fs::symlink_file(&real_target, &link) {
            if err.raw_os_error() == Some(ERROR_PRIVILEGE_NOT_HELD)
                || err.kind() == std::io::ErrorKind::PermissionDenied
            {
                return;
            }
            panic!("file symlink creation failed unexpectedly: {err}");
        }

        assert_eq!(stamp(&root), None);
        assert!(read(&root).is_empty());
    }
}
