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
use std::fs;
use std::hash::{Hash as _, Hasher as _};
use std::path::{Path, PathBuf};

use fleet_core::WorktreeLabel;

use super::files::{Loaded, Notes, is_safe_segment, read_versioned};
use super::model::{WorkspaceConfig, WorkspaceIndex, WorkspaceKind, WorktreeRow, WorktreesFile};
use crate::source::WorktreeLabels;

/// Every labelled worktree of the Canopy install at `root`.
///
/// A row's checkout is `<root>/workspaces/<ws>/worktrees/<wt>` (and, for a
/// multi-repo workspace, `.../<wt>/repos/<repo>` for each repository), plus
/// whatever checkout paths the row recorded when it was created.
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

/// The repository ids of a multi-repo workspace (none for a single-repo one).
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
pub(super) fn stamp(root: &Path) -> Option<u64> {
    #[cfg(windows)]
    let _root_handle = super::files::open_dir_no_follow(root).ok()?;
    let workspaces = root.join("workspaces");
    #[cfg(windows)]
    let _ws_handle = super::files::open_dir_no_follow(&workspaces).ok()?;
    let mut names: Vec<_> = fs::read_dir(&workspaces)
        .ok()?
        .filter_map(|e| e.ok().map(|e| e.file_name()))
        .collect();
    names.sort();
    let mut hasher = DefaultHasher::new();
    #[cfg(windows)]
    let mut add = |path: &Path| -> Option<()> {
        path.hash(&mut hasher);
        match super::files::open_regular_no_follow(path) {
            Ok(file) => {
                let meta = file.metadata().ok()?;
                meta.len().hash(&mut hasher);
                meta.modified().ok().hash(&mut hasher);
                Some(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(()),
            Err(_) => None,
        }
    };
    #[cfg(not(windows))]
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
        #[cfg(windows)]
        match super::files::open_dir_no_follow(&dir) {
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                continue;
            }
            Err(_) => return None,
        }
        add(&dir.join("worktrees.json"))?;
        add(&dir.join("workspace.json"))?;
    }
    Some(hasher.finish())
}
