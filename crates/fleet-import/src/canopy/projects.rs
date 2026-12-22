//! Canopy workspaces as import items: one per repository.
//!
//! A single-repo workspace is one repository (`repoPath`). A multi-repo
//! workspace is a set of them (`repos[]`); fleet has no multi-repo project, so
//! each repository becomes an item grouped under the workspace's name. A
//! *temporary* multi-repo workspace is an ad-hoc combination of repositories
//! that already belong to other workspaces and is skipped, as are cowork
//! workspaces (no git) and the synthetic `__workspace_root__` repository.

use std::collections::BTreeMap;
use std::path::Path;

use fleet_core::WorktreeLabel;
use fleet_core::import::{ImportFact, ImportItemId, ImportItemKind, ImportNote};

#[cfg(not(windows))]
use super::files::is_dir;
use super::files::{Loaded, Notes, is_safe_segment, read_versioned};
use super::model::{
    IndexEntry, PluginRef, RepoEntry, Selections, WorkspaceConfig, WorkspaceIndex, WorkspaceKind,
    WorktreesFile,
};
use crate::source::{Intent, ProjectIntent, SourceItem, WorktreeIntent};

/// The synthetic repository standing for a multi-repo workspace's own root.
const WORKSPACE_ROOT_REPO_ID: &str = "__workspace_root__";

/// Plugins the user selected by default, and where.
#[derive(Debug, Default)]
pub(super) struct SelectionUse {
    /// Selected for every chat.
    pub(super) global: bool,
    /// Names of the projects that select it by default.
    pub(super) projects: Vec<String>,
}

/// A worktree whose checkout finished being created.
#[derive(Debug)]
struct ReadyWorktree {
    id: String,
    /// The name the user gave it in Canopy, fitted to a fleet label.
    label: Option<WorktreeLabel>,
}

/// What reading the workspaces gave.
#[derive(Debug, Default)]
pub(super) struct Projects {
    pub(super) items: Vec<SourceItem>,
    /// Plugins selected as a project default, keyed by `(marketplace, plugin)`.
    pub(super) selections: BTreeMap<(String, String), SelectionUse>,
}

/// Reads every code workspace under `root`.
pub(super) fn scan(root: &Path, canonical_root: &Path, notes: &mut Notes) -> Projects {
    let index: WorkspaceIndex = match read_versioned(
        &root.join("workspaces/index.json"),
        "workspaces/index.json",
        &[1],
        notes,
    ) {
        Loaded::Found(index) => index,
        Loaded::Missing | Loaded::Unusable => return Projects::default(),
    };
    let mut out = Projects::default();
    let (mut temporary, mut cowork) = (0u32, 0u32);
    for entry in &index.workspaces {
        if matches!(entry.kind, WorkspaceKind::Cowork) {
            cowork += 1;
            continue;
        }
        if !matches!(
            entry.kind,
            WorkspaceKind::SingleRepo | WorkspaceKind::MultiRepo
        ) {
            continue;
        }
        if !is_safe_segment(&entry.id) {
            notes.warn(
                "workspaces/index.json",
                "a workspace id is not a valid directory name; skipped",
            );
            continue;
        }
        let Some(config) = read_config(root, entry, notes) else {
            continue;
        };
        if config.temporary {
            temporary += 1;
            continue;
        }
        out.collect_selections(entry, &config);
        let rows = ready_worktrees(root, &entry.id, notes);
        out.items
            .extend(workspace_items(root, canonical_root, entry, &config, &rows));
    }
    if temporary > 0 {
        notes.info(format!(
            "{temporary} temporary multi-repo workspace(s) skipped: they only combine repositories listed under their own workspaces"
        ));
    }
    if cowork > 0 {
        notes.info(format!(
            "{cowork} cowork workspace(s) skipped: they have no git repository to manage"
        ));
    }
    out
}

fn read_config(root: &Path, entry: &IndexEntry, notes: &mut Notes) -> Option<WorkspaceConfig> {
    let rel = format!("workspaces/{}/workspace.json", entry.id);
    match read_versioned(&root.join(&rel), &rel, &[1], notes) {
        Loaded::Found(config) => Some(config),
        Loaded::Missing => {
            notes.warn(&rel, "is missing; the workspace was skipped");
            None
        }
        Loaded::Unusable => None,
    }
}

impl Projects {
    fn collect_selections(&mut self, entry: &IndexEntry, config: &WorkspaceConfig) {
        let Some(Selections { plugin_refs }) = &config.default_plugin_selections else {
            return;
        };
        for PluginRef {
            marketplace_id,
            plugin_name,
        } in plugin_refs
        {
            let slot = self
                .selections
                .entry((marketplace_id.clone(), plugin_name.clone()))
                .or_default();
            if !slot.projects.contains(&entry.name) {
                slot.projects.push(entry.name.clone());
            }
        }
    }
}

/// The worktrees whose checkout finished being created.
fn ready_worktrees(root: &Path, workspace: &str, notes: &mut Notes) -> Vec<ReadyWorktree> {
    let rel = format!("workspaces/{workspace}/worktrees.json");
    let Loaded::Found(file): Loaded<WorktreesFile> =
        read_versioned(&root.join(&rel), &rel, &[1], notes)
    else {
        return Vec::new();
    };
    file.worktrees
        .into_iter()
        .filter(|row| is_safe_segment(&row.id))
        .filter(|row| {
            row.setup_phase
                .as_deref()
                .is_none_or(|phase| phase == "git-ready")
                && row
                    .creation
                    .as_ref()
                    .and_then(|c| c.state.as_deref())
                    .is_none_or(|state| state == "complete")
        })
        .map(|row| ReadyWorktree {
            label: row.label.as_deref().and_then(WorktreeLabel::fit),
            id: row.id,
        })
        .collect()
}

fn workspace_items(
    root: &Path,
    canonical_root: &Path,
    entry: &IndexEntry,
    config: &WorkspaceConfig,
    worktrees: &[ReadyWorktree],
) -> Vec<SourceItem> {
    let org = config
        .owner
        .as_ref()
        .is_some_and(|o| o.kind == "organization");
    let checkouts = |repo: Option<&str>| -> Vec<WorktreeIntent> {
        let base = root.join("workspaces").join(&entry.id).join("worktrees");
        worktrees
            .iter()
            .map(|wt| WorktreeIntent {
                path: match repo {
                    Some(repo) => base.join(&wt.id).join("repos").join(repo),
                    None => base.join(&wt.id),
                },
                label: wt.label.clone(),
            })
            .filter(|wt| is_checkout_dir(&wt.path))
            .collect()
    };
    match entry.kind {
        WorkspaceKind::SingleRepo => vec![item(
            ItemSpec {
                id: format!("project:{}", entry.id),
                name: &entry.name,
                group: None,
                repo_path: config.repo_path.as_deref().unwrap_or_default(),
                remote_hint: None,
                org,
            },
            canonical_root,
            checkouts(None),
        )],
        WorkspaceKind::MultiRepo => config
            .repos
            .iter()
            .filter(|repo| repo.id != WORKSPACE_ROOT_REPO_ID && is_safe_segment(&repo.id))
            .map(|repo| repo_item(entry, repo, org, canonical_root, checkouts(Some(&repo.id))))
            .collect(),
        WorkspaceKind::Cowork | WorkspaceKind::Other => Vec::new(),
    }
}

fn repo_item(
    entry: &IndexEntry,
    repo: &RepoEntry,
    org: bool,
    canonical_root: &Path,
    worktrees: Vec<WorktreeIntent>,
) -> SourceItem {
    item(
        ItemSpec {
            id: format!("project:{}/{}", entry.id, repo.id),
            name: if repo.name.is_empty() {
                &repo.id
            } else {
                &repo.name
            },
            group: Some(entry.name.clone()),
            repo_path: &repo.repo_path,
            remote_hint: repo.manifest_url.as_deref(),
            org,
        },
        canonical_root,
        worktrees,
    )
}

struct ItemSpec<'a> {
    id: String,
    name: &'a str,
    group: Option<String>,
    repo_path: &'a str,
    remote_hint: Option<&'a str>,
    org: bool,
}

#[cfg(windows)]
fn is_local_windows_drive(drive: u8) -> bool {
    fleet_core::win_fs::ensure_fixed_local_drive_letter(drive).is_ok()
}

#[cfg(windows)]
const POINTER_LIMIT: u64 = 16 * 1024;

#[cfg(windows)]
fn resolve_windows_entry_with(
    path: &Path,
    is_local_drive: &mut dyn FnMut(u8) -> bool,
) -> std::io::Result<(
    std::path::PathBuf,
    fleet_core::win_fs::StableFileId,
    bool,
    bool,
)> {
    use std::path::{Component, Prefix};

    let handle = fleet_core::win_fs::resolve_local_reparse_handle_with(path, is_local_drive)?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&handle)?;
    let id = fleet_core::win_fs::file_identity(&handle)?.stable_id()?;
    let meta = handle.metadata()?;
    let canon = fleet_core::win_fs::handle_final_path(&handle)?;
    let out_drive = match canon.components().next() {
        Some(Component::Prefix(p)) => match p.kind() {
            Prefix::Disk(d) | Prefix::VerbatimDisk(d) => Some(d),
            _ => None,
        },
        _ => None,
    };
    if !out_drive.is_some_and(is_local_drive) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must resolve to a local drive",
        ));
    }
    Ok((canon, id, meta.is_file(), meta.is_dir()))
}

#[cfg(windows)]
fn resolve_windows_dir_with(
    path: &Path,
    is_local_drive: &mut dyn FnMut(u8) -> bool,
) -> std::io::Result<std::path::PathBuf> {
    let (canon, _, _, is_dir) = resolve_windows_entry_with(path, is_local_drive)?;
    if !is_dir {
        return Err(std::io::Error::from(std::io::ErrorKind::NotADirectory));
    }
    Ok(canon)
}

#[cfg(windows)]
fn read_verified_git_pointer(
    canon: &Path,
    expected_id: fleet_core::win_fs::StableFileId,
    prefix: &[u8],
) -> std::io::Result<Option<std::path::PathBuf>> {
    use std::io::Read as _;

    let file = fleet_core::win_fs::open_file_walk_no_follow(
        canon,
        fleet_core::win_fs::FILE_GENERIC_READ | fleet_core::win_fs::SYNCHRONIZE,
        fleet_core::win_fs::SHARE_ALL,
    )?;
    if fleet_core::win_fs::file_identity(&file)?.stable_id()? != expected_id {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "git pointer changed during check",
        ));
    }
    let mut bytes = Vec::new();
    file.take(POINTER_LIMIT).read_to_end(&mut bytes)?;
    if bytes.len() as u64 == POINTER_LIMIT {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    let line = bytes.split(|&b| b == b'\n').next().unwrap_or_default();
    let Some(rest) = line.strip_prefix(prefix) else {
        return Ok(None);
    };
    let raw = std::str::from_utf8(rest)
        .map_err(|_| std::io::ErrorKind::InvalidInput)?
        .trim();
    if raw.is_empty() {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    Ok(Some(std::path::PathBuf::from(raw)))
}

#[cfg(windows)]
fn ordinary_base_path(canon: &Path) -> std::io::Result<std::path::PathBuf> {
    let raw = canon.to_str().ok_or(std::io::ErrorKind::InvalidInput)?;
    Ok(std::path::PathBuf::from(
        fleet_core::win_fs::strip_verbatim(raw),
    ))
}

#[cfg(windows)]
fn verify_windows_git_entry_with(
    canon: &Path,
    is_local_drive: &mut dyn FnMut(u8) -> bool,
) -> std::io::Result<()> {
    let dot_git = resolve_windows_entry_with(&canon.join(".git"), is_local_drive)?;
    let git_dir = if dot_git.2 {
        let Some(target) = read_verified_git_pointer(&dot_git.0, dot_git.1, b"gitdir:")? else {
            return Ok(());
        };
        let joined = ordinary_base_path(canon)?.join(target);
        match resolve_windows_entry_with(&joined, is_local_drive) {
            Ok((dir, _, _, _)) => dir,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        }
    } else {
        dot_git.0
    };
    let common_dir = match resolve_windows_entry_with(&git_dir.join("commondir"), is_local_drive) {
        Ok((common_file, common_id, true, _)) => {
            let Some(rel) = read_verified_git_pointer(&common_file, common_id, b"")? else {
                return Ok(());
            };
            let joined = ordinary_base_path(&git_dir)?.join(rel);
            match resolve_windows_entry_with(&joined, is_local_drive) {
                Ok((dir, _, _, _)) => dir,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        Ok(_) => git_dir,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => git_dir,
        Err(e) => return Err(e),
    };
    match resolve_windows_entry_with(&common_dir.join("config"), is_local_drive) {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(windows)]
fn is_checkout_dir_with(path: &Path, mut is_local_drive: impl FnMut(u8) -> bool) -> bool {
    resolve_windows_dir_with(path, &mut is_local_drive)
        .and_then(|canon| verify_windows_git_entry_with(&canon, &mut is_local_drive))
        .is_ok()
}

fn is_checkout_dir(path: &Path) -> bool {
    #[cfg(windows)]
    {
        is_checkout_dir_with(path, is_local_windows_drive)
    }
    #[cfg(not(windows))]
    {
        is_dir(path) && path.join(".git").exists()
    }
}

enum CheckoutProbe {
    Valid(Option<std::path::PathBuf>),
    Missing,
    NotGit,
    #[cfg(windows)]
    Disallowed,
}

/// Builds one project item and decides, from the files alone, whether the
/// source can provide it.
fn item(spec: ItemSpec<'_>, canonical_root: &Path, worktrees: Vec<WorktreeIntent>) -> SourceItem {
    #[cfg(windows)]
    {
        item_with(spec, canonical_root, worktrees, is_local_windows_drive)
    }
    #[cfg(not(windows))]
    {
        item_with(spec, canonical_root, worktrees)
    }
}

fn item_with(
    spec: ItemSpec<'_>,
    canonical_root: &Path,
    worktrees: Vec<WorktreeIntent>,
    #[cfg(windows)] mut is_local_drive: impl FnMut(u8) -> bool,
) -> SourceItem {
    let ItemSpec {
        id,
        name,
        group,
        repo_path,
        remote_hint,
        org,
    } = spec;
    let path = Path::new(repo_path);
    let mut facts = Vec::new();
    let mut notes: Vec<ImportNote> = Vec::new();
    let mut unavailable = None;
    let mut repo = None;
    let mut managed = false;
    let remote_hint = remote_hint.map(strip_credentials).filter(|u| !u.is_empty());

    if repo_path.is_empty() || !path.is_absolute() {
        unavailable = Some("Canopy does not record a repository path for it".to_owned());
    } else {
        #[cfg(windows)]
        let probed = match resolve_windows_dir_with(path, &mut is_local_drive) {
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                CheckoutProbe::Missing
            }
            Err(_) => CheckoutProbe::Disallowed,
            Ok(canon) => match verify_windows_git_entry_with(&canon, &mut is_local_drive) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => CheckoutProbe::NotGit,
                Err(_) => CheckoutProbe::Disallowed,
                Ok(()) => CheckoutProbe::Valid(Some(canon)),
            },
        };
        #[cfg(not(windows))]
        let probed = if !is_dir(path) {
            CheckoutProbe::Missing
        } else if !path.join(".git").exists() {
            CheckoutProbe::NotGit
        } else {
            CheckoutProbe::Valid(std::fs::canonicalize(path).ok())
        };
        match probed {
            CheckoutProbe::Missing => {
                facts.push(ImportFact::new("Repository", repo_path));
                if remote_hint.is_none() {
                    unavailable = Some("The checkout no longer exists on disk".to_owned());
                } else {
                    notes.push(ImportNote::info(
                        "The checkout is gone; fleet will clone it from the manifest's URL",
                    ));
                }
            }
            CheckoutProbe::NotGit => {
                facts.push(ImportFact::new("Repository", repo_path));
                unavailable = Some("The folder is not a git repository".to_owned());
            }
            #[cfg(windows)]
            CheckoutProbe::Disallowed => {
                facts.push(ImportFact::new("Repository", repo_path));
                unavailable =
                    Some("The checkout path must stay on a non-removable local drive".to_owned());
            }
            CheckoutProbe::Valid(canon) => {
                managed = canon.is_some_and(|p| path_within(&p, canonical_root));
                facts.push(ImportFact::new("Repository", repo_path));
                facts.push(ImportFact::new(
                    "Storage",
                    if managed {
                        "Clone kept by Canopy in its data directory"
                    } else {
                        "Your own checkout"
                    },
                ));
                repo = Some(path.to_path_buf());
            }
        }
    }
    if org {
        facts.push(ImportFact::new("Origin", "Organization project"));
    }
    // Canopy's own worktrees live in its data directory. A fleet session in
    // one would write into Canopy's data and add commits to Canopy's clone, so
    // they are not offered for attaching: the project is imported without
    // them. Anything that cannot be shown to lie outside the data directory
    // counts as inside.
    let (private, worktrees): (Vec<WorktreeIntent>, Vec<WorktreeIntent>) =
        worktrees.into_iter().partition(|wt| {
            #[cfg(windows)]
            let dir = resolve_windows_dir_with(&wt.path, &mut is_local_drive)
                .and_then(|d| verify_windows_git_entry_with(&d, &mut is_local_drive).map(|()| d))
                .ok();
            #[cfg(not(windows))]
            let dir = std::fs::canonicalize(&wt.path).ok();
            dir.is_none_or(|dir| path_within(&dir, canonical_root))
        });
    if !private.is_empty() {
        notes.push(ImportNote::info(format!(
            "Canopy has {} worktree(s) for it inside its own data directory. They are not \
             attached: a fleet session there would write into Canopy's data and add commits \
             to Canopy's clone. The project is imported without them; create worktrees from \
             fleet instead",
            private.len()
        )));
    }
    SourceItem {
        id: ImportItemId::new(id),
        kind: ImportItemKind::Project,
        name: name.to_owned(),
        group,
        facts,
        notes,
        selected: true,
        unavailable,
        intent: Intent::Project(ProjectIntent {
            name: name.to_owned(),
            repo,
            managed_by_source: managed,
            remote_hint,
            worktrees,
        }),
    }
}

fn path_within(path: &Path, root: &Path) -> bool {
    #[cfg(windows)]
    {
        fleet_core::win_fs::path_starts_with_ci(path, root)
    }
    #[cfg(not(windows))]
    {
        path.starts_with(root)
    }
}

/// `https://user:pass@host/x` -> `https://host/x`; anything else unchanged.
pub(super) fn strip_credentials(url: &str) -> String {
    let url = url.trim();
    match url.split_once("://") {
        Some((scheme, rest)) => {
            let (authority, tail) = rest
                .split_once('/')
                .map_or((rest, None), |(a, t)| (a, Some(t)));
            let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
            match tail {
                Some(tail) => format!("{scheme}://{host}/{tail}"),
                None => format!("{scheme}://{host}"),
            }
        }
        None => url.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_are_stripped_from_urls() {
        assert_eq!(
            strip_credentials("https://user:tok@github.com/o/r.git"),
            "https://github.com/o/r.git"
        );
        assert_eq!(
            strip_credentials("git@github.com:o/r.git"),
            "git@github.com:o/r.git"
        );
        assert_eq!(strip_credentials(" ssh://git@h.test "), "ssh://h.test");
    }

    #[cfg(windows)]
    #[test]
    fn windows_item_refuses_disallowed_checkout_without_clone_fallback() {
        fn make_spec(repo_path: &str) -> ItemSpec<'_> {
            ItemSpec {
                id: "project:demo".to_owned(),
                name: "demo",
                group: None,
                repo_path,
                remote_hint: Some("https://example.invalid/o/demo.git"),
                org: false,
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let canonical_root =
            std::fs::canonicalize(tmp.path().join("canopy")).unwrap_or_else(|_| {
                std::fs::create_dir_all(tmp.path().join("canopy")).unwrap();
                std::fs::canonicalize(tmp.path().join("canopy")).unwrap()
            });
        let local_repo = tmp.path().join("repo");
        std::fs::create_dir_all(local_repo.join(".git")).unwrap();

        // UNC checkout path is refused without touching disk or offering a manifest clone.
        let unc = item_with(
            make_spec(r"\\192.0.2.1\share\demo"),
            &canonical_root,
            Vec::new(),
            is_local_windows_drive,
        );
        assert!(unc.unavailable.is_some());
        assert!(matches!(&unc.intent, Intent::Project(p) if p.repo.is_none()));
        assert_eq!(unc.notes.len(), 0);

        // Existing checkout on a rejected drive is refused without offering a manifest clone.
        let rejected = item_with(
            make_spec(&local_repo.to_string_lossy()),
            &canonical_root,
            Vec::new(),
            |_| false,
        );
        assert!(rejected.unavailable.is_some());
        assert!(matches!(&rejected.intent, Intent::Project(p) if p.repo.is_none()));
        assert_eq!(rejected.notes.len(), 0);

        // Valid local checkout is accepted cleanly.
        let ok = item_with(
            make_spec(&local_repo.to_string_lossy()),
            &canonical_root,
            Vec::new(),
            is_local_windows_drive,
        );
        assert!(ok.unavailable.is_none());
        assert!(
            matches!(&ok.intent, Intent::Project(p) if p.repo.as_deref() == Some(local_repo.as_path()))
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_linked_worktree_preflight_rejects_disallowed_gitdir_and_commondir() {
        let tmp = tempfile::tempdir().unwrap();
        let canopy_dir = tmp.path().join("canopy");
        std::fs::create_dir_all(&canopy_dir).unwrap();
        let canonical_root = std::fs::canonicalize(&canopy_dir).unwrap();
        let unc = r"\\192.0.2.1\share\repo\.git";

        // Linked worktree whose `.git` file points `gitdir:` to UNC.
        let bad_gitdir = tmp.path().join("bad_gitdir_wt");
        std::fs::create_dir_all(&bad_gitdir).unwrap();
        std::fs::write(bad_gitdir.join(".git"), format!("gitdir: {unc}\n")).unwrap();

        // Linked worktree whose local `gitdir:` has `commondir` pointing to UNC.
        let bad_common = tmp.path().join("bad_common_wt");
        let bad_admin = tmp.path().join("bad_admin");
        std::fs::create_dir_all(&bad_common).unwrap();
        std::fs::create_dir_all(&bad_admin).unwrap();
        std::fs::write(bad_common.join(".git"), "gitdir: ../bad_admin\n").unwrap();
        std::fs::write(bad_admin.join("commondir"), format!("{unc}\n")).unwrap();

        // Valid local linked worktree (`gitdir:` + `commondir` + local `config`).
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

        assert!(!is_checkout_dir_with(&bad_gitdir, is_local_windows_drive));
        assert!(!is_checkout_dir_with(&bad_common, is_local_windows_drive));
        assert!(is_checkout_dir_with(&ok_wt, is_local_windows_drive));

        // Rejecting the drive of a local linked worktree also skips it.
        assert!(!is_checkout_dir_with(&ok_wt, |_| false));

        // `item_with` retains only the valid local linked worktree.
        let spec = ItemSpec {
            id: "project:ok".to_owned(),
            name: "ok",
            group: None,
            repo_path: &ok_repo.to_string_lossy(),
            remote_hint: None,
            org: false,
        };
        let worktrees = vec![
            WorktreeIntent {
                path: bad_gitdir,
                label: None,
            },
            WorktreeIntent {
                path: bad_common,
                label: None,
            },
            WorktreeIntent {
                path: ok_wt.clone(),
                label: None,
            },
        ];
        let built = item_with(spec, &canonical_root, worktrees, is_local_windows_drive);
        assert!(built.unavailable.is_none());
        let Intent::Project(p) = built.intent else {
            panic!("expected project intent");
        };
        assert_eq!(p.worktrees.len(), 1);
        assert_eq!(p.worktrees[0].path, ok_wt);
    }
}
