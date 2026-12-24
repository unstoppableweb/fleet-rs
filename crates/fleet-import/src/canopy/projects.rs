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
    #[cfg(windows)]
    let _cfg_pass = WindowsGitConfigPass::enter();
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
    #[cfg(windows)]
    let _cfg_pass = WindowsGitConfigPass::enter();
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
    fleet_core::win_fs::ensure_handle_on_local_disk(&handle).map_err(map_local_disk_err)?;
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
pub const WINDOWS_GIT_CONFIG_ERROR: &str = "Fleet on Windows cannot use a checkout whose own Git config has include files or core.worktree. Use a fresh clone of the project instead.";
#[cfg(windows)]
pub const WINDOWS_GIT_ALTERNATES_ERROR: &str = "Fleet on Windows cannot use a checkout that borrows Git objects from another folder (objects/info/alternates). Use a fresh clone of the project instead.";
#[cfg(windows)]
const WINDOWS_LOCAL_DRIVE_ERROR: &str =
    "The checkout path must stay on a non-removable local drive";
#[cfg(windows)]
const CONFIG_LIMIT: u64 = 1024 * 1024;

#[cfg(windows)]
pub fn windows_checkout_refusal(e: &std::io::Error) -> Option<&'static str> {
    let is_alt = e
        .get_ref()
        .is_some_and(|i| i.to_string() == WINDOWS_GIT_ALTERNATES_ERROR);
    match e.kind() {
        std::io::ErrorKind::InvalidData if is_alt => Some(WINDOWS_GIT_ALTERNATES_ERROR),
        std::io::ErrorKind::InvalidData => Some(WINDOWS_GIT_CONFIG_ERROR),
        std::io::ErrorKind::InvalidInput => Some(WINDOWS_LOCAL_DRIVE_ERROR),
        _ => None,
    }
}

#[cfg(windows)]
fn map_local_disk_err(e: std::io::Error) -> std::io::Error {
    let denied = e.kind() == std::io::ErrorKind::PermissionDenied;
    if denied {
        std::io::ErrorKind::InvalidInput.into()
    } else {
        e
    }
}

#[cfg(windows)]
const GIT_CFG_OUT_LIMIT: usize = 4 * 1024 * 1024;
#[cfg(windows)]
const GIT_CFG_CACHE_BYTES_LIMIT: usize = 8 * 1024 * 1024;
#[cfg(windows)]
type GitConfigCacheState = (std::collections::HashMap<Vec<u8>, bool>, usize);
#[cfg(windows)]
static GIT_CFG_SLOT: std::sync::OnceLock<(std::sync::Mutex<bool>, std::sync::Condvar)> =
    std::sync::OnceLock::new();
#[cfg(windows)]
thread_local! {
    static GIT_CFG_CACHE: std::cell::RefCell<Option<GitConfigCacheState>> =
        const { std::cell::RefCell::new(None) };
    #[cfg(test)]
    static GIT_CFG_SPAWNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(windows)]
struct GitConfigSlotGuard;

#[cfg(windows)]
impl Drop for GitConfigSlotGuard {
    fn drop(&mut self) {
        let (mu, cv) = GIT_CFG_SLOT.get_or_init(Default::default);
        *mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = false;
        cv.notify_one();
    }
}

#[cfg(windows)]
fn acquire_git_config_slot(deadline: std::time::Instant) -> Option<GitConfigSlotGuard> {
    let (mu, cv) = GIT_CFG_SLOT.get_or_init(Default::default);
    let mut busy = mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    while *busy {
        let rem = deadline.checked_duration_since(std::time::Instant::now())?;
        if rem.is_zero() {
            return None;
        }
        let (g, res) = cv
            .wait_timeout_while(busy, rem, |b| *b)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        busy = g;
        if *busy && res.timed_out() {
            return None;
        }
    }
    *busy = true;
    Some(GitConfigSlotGuard)
}

/// Scoped per-pass deduplication guard for Windows Git config checks.
#[cfg(windows)]
#[derive(Debug)]
#[must_use]
pub struct WindowsGitConfigPass(bool);

#[cfg(windows)]
impl WindowsGitConfigPass {
    /// Enters a per-pass cache scope; nested guards reuse the outer scope.
    pub fn enter() -> Self {
        Self(GIT_CFG_CACHE.with(|c| {
            let mut s = c.borrow_mut();
            s.is_none()
                .then(|| *s = Some((std::collections::HashMap::new(), 0)))
                .is_some()
        }))
    }
}

#[cfg(windows)]
impl Drop for WindowsGitConfigPass {
    fn drop(&mut self) {
        if self.0 {
            GIT_CFG_CACHE.with(|c| *c.borrow_mut() = None);
        }
    }
}

#[cfg(windows)]
fn configure_git_config_check_env(cmd: &mut std::process::Command) {
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy()
            .get(..4)
            .is_some_and(|p| p.eq_ignore_ascii_case("GIT_"))
        {
            cmd.env_remove(&k);
        }
    }
    let vars = [
        ("GIT_TERMINAL_PROMPT", "0"),
        ("GCM_INTERACTIVE", "never"),
        ("GIT_PAGER", "cat"),
        ("GIT_EDITOR", "true"),
        ("LC_ALL", "C"),
        ("GIT_OPTIONAL_LOCKS", "0"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
        ("GIT_CONFIG_COUNT", "0"),
        ("GIT_CONFIG_GLOBAL", ""),
    ];
    for (k, v) in vars {
        cmd.env(k, v);
    }
}

#[cfg(windows)]
fn validate_git_config_list(out: &[u8], limit: usize) -> bool {
    if out.len() > limit || (!out.is_empty() && !out.ends_with(&[0])) {
        return false;
    }
    let Ok(text) = std::str::from_utf8(out) else {
        return false;
    };
    text.strip_suffix('\0').is_none_or(|body| {
        body.split('\0').all(|rec| {
            let k = rec.split('\n').next().unwrap_or(rec).to_ascii_lowercase();
            !k.is_empty()
                && !matches!(k.as_str(), "core.worktree" | "include" | "includeif")
                && !k.starts_with("include.")
                && !k.starts_with("includeif.")
        })
    })
}

#[cfg(windows)]
fn check_git_config_bytes_with(
    bytes: &[u8],
    extra_env: &[(&str, &std::ffi::OsStr)],
    limit: usize,
) -> bool {
    #[cfg(test)]
    GIT_CFG_SPAWNS.with(|n| n.set(n.get() + 1));

    let mut cmd = std::process::Command::new("git");
    cmd.args(["config", "--file", "-", "--no-includes", "--null", "--list"]);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    configure_git_config_check_env(&mut cmd);
    let tmp = std::env::temp_dir();
    if tmp.is_dir() {
        cmd.current_dir(tmp);
    }
    check_git_config_cmd(&mut cmd, bytes, limit, std::time::Duration::from_secs(10))
}

#[cfg(windows)]
fn check_git_config_cmd(
    cmd: &mut std::process::Command,
    bytes: &[u8],
    limit: usize,
    timeout: std::time::Duration,
) -> bool {
    use std::io::{Read as _, Write as _};
    use std::os::windows::process::CommandExt as _;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let deadline = Instant::now() + timeout;
    let Some(_slot) = acquire_git_config_slot(deadline) else {
        return false;
    };
    cmd.creation_flags(0x0800_0000)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let Ok(mut child) = cmd.spawn() else {
        return false;
    };
    let stop = |c: &mut std::process::Child| {
        let _ = (c.kill(), c.wait());
    };
    let (Some(mut sin), Some(sout)) = (child.stdin.take(), child.stdout.take()) else {
        stop(&mut child);
        return false;
    };
    let input = bytes.to_vec();
    if std::thread::Builder::new()
        .spawn(move || {
            let _ = sin.write_all(&input);
        })
        .is_err()
    {
        stop(&mut child);
        return false;
    }
    let cap = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    let (tx, rx) = std::sync::mpsc::channel();
    if std::thread::Builder::new()
        .spawn(move || {
            let mut out = Vec::new();
            let _ = tx.send(sout.take(cap).read_to_end(&mut out).map(|_| out));
        })
        .is_err()
    {
        stop(&mut child);
        return false;
    }
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            _ => {
                stop(&mut child);
                break None;
            }
        }
    };
    if !status.is_some_and(|st| st.success()) {
        return false;
    }
    let Ok(Ok(out)) = rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) else {
        return false;
    };
    validate_git_config_list(&out, limit)
}

#[cfg(windows)]
fn check_owned_git_config(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    use fleet_core::win_fs as wf;
    use std::io::{Error, ErrorKind, Read as _};
    let dat = |e: Error| Error::new(ErrorKind::InvalidData, e);
    let refuse = || Error::new(ErrorKind::InvalidData, WINDOWS_GIT_CONFIG_ERROR);
    let acc = wf::FILE_GENERIC_READ | wf::SYNCHRONIZE;
    let file = match wf::open_file_walk_no_follow(path, acc, wf::SHARE_ALL) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(dat(e)),
    };
    wf::ensure_handle_on_local_disk(&file).map_err(map_local_disk_err)?;
    let mut bytes = Vec::new();
    file.take(CONFIG_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(dat)?;
    if bytes.len() as u64 > CONFIG_LIMIT {
        return Err(refuse());
    }
    if let Some(ok) = GIT_CFG_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(m, _)| m.get(&bytes).copied())
    }) {
        return if ok { Ok(Some(bytes)) } else { Err(refuse()) };
    }
    let ok = check_git_config_bytes_with(&bytes, &[], GIT_CFG_OUT_LIMIT);
    GIT_CFG_CACHE.with(|c| {
        if let Some((m, used)) = c.borrow_mut().as_mut()
            && !m.contains_key(&bytes)
            && used.saturating_add(bytes.len()) <= GIT_CFG_CACHE_BYTES_LIMIT
        {
            *used += bytes.len();
            m.insert(bytes.clone(), ok);
        }
    });
    if ok { Ok(Some(bytes)) } else { Err(refuse()) }
}

#[cfg(windows)]
fn check_no_git_alternates(common_dir: &Path) -> std::io::Result<()> {
    use fleet_core::win_fs as wf;
    use std::io::{Error, ErrorKind, Read as _};
    let acc = wf::FILE_GENERIC_READ | wf::SYNCHRONIZE;
    let info = common_dir.join("objects").join("info");
    let refuse = || Error::new(ErrorKind::InvalidData, WINDOWS_GIT_ALTERNATES_ERROR);
    let mut file = match wf::open_file_walk_no_follow(&info.join("alternates"), acc, wf::SHARE_ALL)
    {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(refuse()),
    };
    wf::ensure_handle_on_local_disk(&file).map_err(map_local_disk_err)?;
    let mut buf = [0u8; 1];
    if !matches!(file.read(&mut buf), Ok(0)) {
        return Err(refuse());
    }
    Ok(())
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
    let rest = bytes
        .strip_prefix(prefix)
        .ok_or(std::io::ErrorKind::InvalidInput)?;
    let text = std::str::from_utf8(rest).map_err(|_| std::io::ErrorKind::InvalidInput)?;
    let raw = text.strip_suffix('\n').unwrap_or(text);
    let raw = raw.strip_suffix('\r').unwrap_or(raw);
    if raw.is_empty() || raw.contains(['\r', '\n', '\0']) || raw.ends_with(char::is_whitespace) {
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
pub fn verify_windows_git_entry_with(
    canon: &Path,
    require_dot_git: bool,
    is_local_drive: &mut dyn FnMut(u8) -> bool,
) -> std::io::Result<Option<Vec<u8>>> {
    let dot_git = match resolve_windows_entry_with(&canon.join(".git"), is_local_drive) {
        Ok(entry) => entry,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && !require_dot_git => {
            (canon.to_path_buf(), (0, 0), false, true)
        }
        Err(e) => return Err(e),
    };
    let git_dir = if dot_git.2 {
        let Some(target) = read_verified_git_pointer(&dot_git.0, dot_git.1, b"gitdir: ")? else {
            return Ok(None);
        };
        let joined = ordinary_base_path(canon)?.join(target);
        match resolve_windows_entry_with(&joined, is_local_drive) {
            Ok((dir, _, _, true)) => dir,
            Ok(_) => return Err(std::io::ErrorKind::InvalidInput.into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        }
    } else if dot_git.3 {
        dot_git.0
    } else {
        return Err(std::io::ErrorKind::InvalidInput.into());
    };
    let common_dir = match resolve_windows_entry_with(&git_dir.join("commondir"), is_local_drive) {
        Ok((common_file, common_id, true, _)) => {
            let Some(rel) = read_verified_git_pointer(&common_file, common_id, b"")? else {
                return Ok(None);
            };
            let joined = ordinary_base_path(&git_dir)?.join(rel);
            match resolve_windows_entry_with(&joined, is_local_drive) {
                Ok((dir, _, _, true)) => dir,
                Ok(_) => return Err(std::io::ErrorKind::InvalidInput.into()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e),
            }
        }
        Ok(_) => return Err(std::io::ErrorKind::InvalidInput.into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => git_dir.clone(),
        Err(e) => return Err(e),
    };
    let cfg = check_owned_git_config(&common_dir.join("config"))?;
    let _ = check_owned_git_config(&common_dir.join("config.worktree"))?;
    if git_dir != common_dir {
        let _ = check_owned_git_config(&git_dir.join("config.worktree"))?;
    }
    check_no_git_alternates(&common_dir)?;
    Ok(cfg)
}

#[cfg(windows)]
fn is_checkout_dir_with(path: &Path, mut is_local_drive: impl FnMut(u8) -> bool) -> bool {
    use std::io::ErrorKind;
    match resolve_windows_dir_with(path, &mut is_local_drive) {
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => false,
        Err(_) => true,
        Ok(canon) => !matches!(
            verify_windows_git_entry_with(&canon, true, &mut is_local_drive),
            Err(e) if e.kind() == ErrorKind::NotFound
        ),
    }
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
    Disallowed(&'static str),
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
            Err(_) => CheckoutProbe::Disallowed(WINDOWS_LOCAL_DRIVE_ERROR),
            Ok(canon) => match verify_windows_git_entry_with(&canon, true, &mut is_local_drive) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => CheckoutProbe::NotGit,
                Err(e) => CheckoutProbe::Disallowed(
                    windows_checkout_refusal(&e).unwrap_or(WINDOWS_LOCAL_DRIVE_ERROR),
                ),
                Ok(_) => CheckoutProbe::Valid(Some(canon)),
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
            CheckoutProbe::Disallowed(msg) => {
                facts.push(ImportFact::new("Repository", repo_path));
                unavailable = Some(msg.to_owned());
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
    let (mut private, mut kept) = (Vec::new(), Vec::new());
    #[cfg(windows)]
    let mut refused: BTreeMap<&'static str, usize> = BTreeMap::new();
    for wt in worktrees {
        #[cfg(windows)]
        {
            use std::io::ErrorKind::{NotADirectory, NotFound};
            match resolve_windows_dir_with(&wt.path, &mut is_local_drive) {
                Ok(d) if path_within(&d, canonical_root) => private.push(wt),
                Ok(d) => match verify_windows_git_entry_with(&d, true, &mut is_local_drive) {
                    Ok(_) => kept.push(wt),
                    Err(e) if e.kind() == NotFound => private.push(wt),
                    Err(e) => {
                        let m = windows_checkout_refusal(&e).unwrap_or(WINDOWS_LOCAL_DRIVE_ERROR);
                        *refused.entry(m).or_default() += 1;
                    }
                },
                Err(e) if matches!(e.kind(), NotFound | NotADirectory) => private.push(wt),
                Err(_) => *refused.entry(WINDOWS_LOCAL_DRIVE_ERROR).or_default() += 1,
            }
        }
        #[cfg(not(windows))]
        if std::fs::canonicalize(&wt.path)
            .ok()
            .is_none_or(|d| path_within(&d, canonical_root))
        {
            private.push(wt);
        } else {
            kept.push(wt);
        }
    }
    let worktrees = kept;
    #[cfg(windows)]
    for (r, n) in refused {
        notes.push(ImportNote::warning(format!(
            "{n} worktree(s) cannot be attached: {r}"
        )));
    }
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

        let bad_cfg = tmp.path().join("bad_cfg_wt");
        std::fs::create_dir_all(bad_cfg.join(".git")).unwrap();
        std::fs::write(bad_cfg.join(".git/config"), "[include]\n\tpath = other\n").unwrap();
        let miss = tmp.path().join("no");
        let chk_d = |p| is_checkout_dir_with(p, is_local_windows_drive);
        assert!(chk_d(&bad_cfg) && chk_d(&ok_wt) && !chk_d(&miss));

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
                path: bad_cfg.clone(),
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
        let warn = |ns: &[ImportNote], s: &str| {
            ns.iter()
                .any(|n| n.level == fleet_core::import::NoteLevel::Warning && n.text.contains(s))
        };
        assert!(
            built
                .notes
                .iter()
                .all(|n| !n.text.contains("data directory"))
        );
        assert!(warn(&built.notes, WINDOWS_LOCAL_DRIVE_ERROR));
        assert!(warn(&built.notes, WINDOWS_GIT_CONFIG_ERROR));
        let ok_c = resolve_windows_dir_with(&ok_wt, &mut is_local_windows_drive).unwrap();
        let (common_wt, linked_wt) = (
            ok_repo.join(".git/config.worktree"),
            ok_admin.join("config.worktree"),
        );
        for (file, txt) in [
            (common_wt, "[core]\nworktree = x\n"),
            (linked_wt, "[include]\npath = x\n"),
        ] {
            std::fs::write(&file, txt).unwrap();
            let err = verify_windows_git_entry_with(&ok_c, true, &mut is_local_windows_drive)
                .unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
            std::fs::remove_file(&file).unwrap();
        }
        let slot = canopy_dir.join("workspaces/ws1/worktrees/w1");
        std::fs::create_dir_all(slot.parent().unwrap()).unwrap();
        crate::canopy::win_tests::create_junction(&slot, &bad_cfg).unwrap();
        let (idx, ws_cfg): (IndexEntry, WorkspaceConfig) = (
            serde_json::from_str(r#"{"id":"ws1","name":"ws1","type":"single-repo"}"#).unwrap(),
            serde_json::from_value(serde_json::json!({"repoPath": ok_repo})).unwrap(),
        );
        let ready = [ReadyWorktree {
            id: "w1".into(),
            label: None,
        }];
        assert!(warn(
            &workspace_items(&canopy_dir, &canonical_root, &idx, &ws_cfg, &ready)[0].notes,
            WINDOWS_GIT_CONFIG_ERROR
        ));
    }

    #[cfg(windows)]
    #[test]
    fn windows_git_config_stdin_check_matches_real_git_and_caches_per_pass() {
        use std::os::windows::{fs::OpenOptionsExt as _, process::CommandExt as _};
        use std::{fs, io::ErrorKind, process::Command};
        let tmp = tempfile::tempdir().unwrap();
        let tp = tmp.path();
        let chk = |dir: &Path| {
            let can = resolve_windows_dir_with(dir, &mut is_local_windows_drive).unwrap();
            verify_windows_git_entry_with(&can, true, &mut is_local_windows_drive)
        };
        let is_dat = |dir: &Path| chk(dir).unwrap_err().kind() == ErrorKind::InvalidData;
        let git = |dir: &Path, args: &[&str]| {
            let mut cmd = Command::new("git");
            cmd.args(args).current_dir(dir).creation_flags(0x0800_0000);
            cmd.env("GIT_CONFIG_GLOBAL", "nul")
                .env("GIT_CONFIG_NOSYSTEM", "1");
            cmd.output().unwrap().status.success()
        };
        let cases = concat!(
            "[include]\n\tpath = other\n\0",
            "[includeIf \"gitdir:C:/tmp/\"]\n\tpath = other\n\0",
            "[INCLUDE]\n\tpath = other\n\0[include] path = other\n\0",
            "[core]\n\tworktree = ../wt\n\0[core] worktree = ../wt\n\0",
            "[core]\rworktree = ../wt\n\0[core]\r\n\tworktree = ../wt\n\0",
            "[core]\n# comment\nworktree = ../wt\n\0",
            "\u{feff}[include]\n\tpath = other\n\0\u{feff}[core]\nworktree = ../wt\n\0",
            "[core]\n\tworktree = \\\n\t../wt\n\0[core]\n\tWORKTREE = ../wt\n",
        );
        let (pr, pc) = (tp.join("p"), tp.join("p/.git/config"));
        fs::create_dir_all(pr.join(".git")).unwrap();
        let re = r"^(include|includeif|core\.worktree)";
        let args = ["config", "--file", ".git/config", "--get-regexp", re];
        let mut hits = 0usize;
        for raw in cases.as_bytes().split(|&ch| ch == 0) {
            fs::write(&pc, raw).unwrap();
            hits += usize::from(git(&pr, &args));
            assert!(is_dat(&pr));
        }
        assert_eq!(hits, 13);
        let safe = [
            "[extensions]\nworktreeConfig = true\n",
            "[branch \"x/worktree\"]\nremote = o\n",
            "# [include]\n[remote \"origin\"]\n\turl = https://example.com/[include]/repo.git\n",
        ];
        for ok in safe {
            fs::write(&pc, ok).unwrap();
            assert!(!git(&pr, &args) && chk(&pr).unwrap().is_some());
        }
        fs::write(&pc, "[core\n\tbare = false\n").unwrap();
        assert!(is_dat(&pr));
        let (hm, xdg) = (tp.join("hm"), tp.join("xdg"));
        fs::create_dir_all(xdg.join("git")).unwrap();
        fs::create_dir_all(&hm).unwrap();
        fs::write(hm.join(".gitconfig"), "[include]\n\tpath = x\n").unwrap();
        fs::write(xdg.join("git/config"), "[core]\n\tworktree = x\n").unwrap();
        let env = [
            ("HOME", hm.as_os_str()),
            ("USERPROFILE", hm.as_os_str()),
            ("XDG_CONFIG_HOME", xdg.as_os_str()),
        ];
        assert!(check_git_config_bytes_with(
            b"[core]\n\tbare = false\n",
            &env,
            GIT_CFG_OUT_LIMIT
        ));
        let big = format!(
            "[s]\n{}",
            "\tk = 0123456789abcdef0123456789abcdef\n".repeat(2000)
        );
        assert!(
            big.len() > 65_536
                && check_git_config_bytes_with(big.as_bytes(), &[], GIT_CFG_OUT_LIMIT)
        );
        assert!(
            !validate_git_config_list(b"a\n\xff\0", 64)
                && !validate_git_config_list(b"a\nb", 64)
                && !validate_git_config_list(b"a\nb\0", 2)
        );
        let fresh = tp.join("fresh");
        fs::create_dir_all(&fresh).unwrap();
        assert!(git(&fresh, &["init", "-q", "-b", "main"]) && chk(&fresh).unwrap().is_some());
        {
            let _pass = WindowsGitConfigPass::enter();
            let _nested = WindowsGitConfigPass::enter();
            GIT_CFG_SPAWNS.with(|n| n.set(0));
            let first = chk(&fresh).unwrap().unwrap();
            let second = chk(&fresh).unwrap().unwrap();
            assert!(first == second && !first.is_empty() && is_dat(&pr) && is_dat(&pr));
            assert_eq!(GIT_CFG_SPAWNS.with(std::cell::Cell::get), 2);
            let fc = fresh.join(".git/config");
            let saved = fs::read(&fc).unwrap();
            fs::write(&fc, "[include]\n\tpath = x\n").unwrap();
            assert!(is_dat(&fresh) && GIT_CFG_SPAWNS.with(std::cell::Cell::get) == 3);
            fs::write(&fc, &saved).unwrap();
        }
        GIT_CFG_SPAWNS.with(|n| n.set(0));
        assert!(chk(&fresh).is_ok() && GIT_CFG_SPAWNS.with(std::cell::Cell::get) == 1);
        fs::write(&pc, vec![b'#'; 1_048_577]).unwrap();
        assert!(is_dat(&pr));
        fs::write(&pc, "[core]\n\tbare = false\n").unwrap();
        {
            let mut opts = fs::OpenOptions::new();
            let _lk = opts.read(true).write(true).share_mode(0).open(&pc).unwrap();
            assert!(is_dat(&pr));
        }
        fs::create_dir_all(tp.join("dc/.git/config")).unwrap();
        assert!(is_dat(&tp.join("dc")));
        let adm = tp.join("a");
        fs::create_dir_all(&adm).unwrap();
        fs::write(&pc, "[include]\npath = x\n").unwrap();
        let ac = resolve_windows_dir_with(&adm, &mut is_local_windows_drive).unwrap();
        for (p, k) in [
            ("../p/.git\n", ErrorKind::InvalidData),
            ("\\\\s\\s\\c\n", ErrorKind::InvalidInput),
        ] {
            fs::write(adm.join("commondir"), p).unwrap();
            let r = verify_windows_git_entry_with(&ac, false, &mut is_local_windows_drive);
            assert_eq!(r.unwrap_err().kind(), k);
        }
        let (lw, mut g_ok) = (tp.join("lw"), 0usize);
        fs::create_dir_all(&lw).unwrap();
        fs::write(adm.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::write(lw.join(".git"), "gitdir: ../a\n").unwrap();
        fs::write(adm.join("commondir"), "../fresh/.git\n").unwrap();
        assert!(git(&lw, &["rev-parse", "--git-common-dir"]) && chk(&lw).unwrap().is_some());
        for s in [" ", "\t", "\n\n", "\r\n\n"] {
            for (f, b, a) in [
                (adm.join("commondir"), "../fresh/.git", "--git-common-dir"),
                (lw.join(".git"), "gitdir: ../a", "--git-dir"),
            ] {
                fs::write(&f, format!("{b}{s}")).unwrap();
                g_ok += usize::from(git(&lw, &["rev-parse", a]));
                assert_eq!(chk(&lw).unwrap_err().kind(), ErrorKind::InvalidInput);
                fs::write(&f, format!("{b}\n")).unwrap();
            }
        }
        assert!(g_ok > 0);
    }

    #[cfg(windows)]
    #[test]
    fn windows_git_cfg_grandchild_stdout_helper() {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};
        let Some(gate) = std::env::var_os("FLEET_TEST_HOLD_GATE") else {
            return;
        };
        match std::env::var("FLEET_TEST_HOLD_STDOUT").ok().as_deref() {
            Some("parent") => {
                let mut child = Command::new(std::env::current_exe().unwrap());
                child
                    .args([
                        "--exact",
                        "canopy::projects::tests::windows_git_cfg_grandchild_stdout_helper",
                    ])
                    .env("FLEET_TEST_HOLD_STDOUT", "child")
                    .env("FLEET_TEST_HOLD_GATE", gate)
                    .creation_flags(0x0800_0000)
                    .stdin(Stdio::null())
                    .stdout(Stdio::inherit())
                    .stderr(Stdio::null());
                #[allow(
                    clippy::zombie_processes,
                    reason = "grandchild holds stdout open after parent exits"
                )]
                let _ = child.spawn().unwrap();
            }
            Some("child") => {
                let gate = std::path::PathBuf::from(gate);
                let _ = std::fs::write(gate.with_extension("up"), b"");
                for _ in 0..150 {
                    if !gate.exists() {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
            _ => {}
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_git_config_bounds_reader_and_slot() {
        use std::time::{Duration, Instant};
        let tmp = tempfile::tempdir().unwrap();
        let gate = tmp.path().join("hold.gate");
        std::fs::write(&gate, b"").unwrap();
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "canopy::projects::tests::windows_git_cfg_grandchild_stdout_helper",
        ])
        .env("FLEET_TEST_HOLD_STDOUT", "parent")
        .env("FLEET_TEST_HOLD_GATE", &gate);
        let t0 = Instant::now();
        let ok = check_git_config_cmd(&mut cmd, b"", GIT_CFG_OUT_LIMIT, Duration::from_millis(600));
        let elapsed = t0.elapsed();
        let ready = gate.with_extension("up").exists();
        let _ = std::fs::remove_file(&gate);
        std::thread::sleep(Duration::from_millis(60));
        assert!(!ok && ready && elapsed < Duration::from_millis(1800));
        let hold = acquire_git_config_slot(Instant::now() + Duration::from_secs(5)).unwrap();
        let t1 = Instant::now();
        assert!(acquire_git_config_slot(Instant::now() + Duration::from_millis(80)).is_none());
        assert!(!check_git_config_cmd(
            &mut std::process::Command::new("git"),
            b"",
            GIT_CFG_OUT_LIMIT,
            Duration::from_millis(80),
        ));
        assert!(t1.elapsed() < Duration::from_millis(800));
        drop(hold);
        assert!(acquire_git_config_slot(Instant::now() + Duration::from_secs(5)).is_some());
    }

    #[cfg(windows)]
    #[test]
    fn windows_git_object_alternates_refused_and_empty_allowed() {
        use std::os::windows::fs::OpenOptionsExt as _;
        use std::{fs, io::ErrorKind};
        let tmp = tempfile::tempdir().unwrap();
        let tp = tmp.path();
        let chk = |dir: &Path, need_dot: bool| {
            let can = resolve_windows_dir_with(dir, &mut is_local_windows_drive).unwrap();
            verify_windows_git_entry_with(&can, need_dot, &mut is_local_windows_drive)
        };
        let refused = |dir: &Path, need_dot: bool| {
            let e = chk(dir, need_dot).unwrap_err();
            let msg = WINDOWS_GIT_ALTERNATES_ERROR;
            assert!(
                e.kind() == ErrorKind::InvalidData
                    && windows_checkout_refusal(&e) == Some(msg)
                    && e.to_string().contains(msg)
            );
        };
        let (repo, wt, bare) = (tp.join("repo"), tp.join("wt"), tp.join("bare.git"));
        let (info, admin, target) = (
            repo.join(".git/objects/info"),
            repo.join(".git/worktrees/w1"),
            tp.join("jtarget"),
        );
        for d in [&info, &admin, &wt, &bare.join("objects/info"), &target] {
            fs::create_dir_all(d).unwrap();
        }
        let gd = format!("gitdir: {}\n", admin.display());
        for (p, b) in [
            (repo.join(".git/config"), "[core]\n\tbare = false\n"),
            (admin.join("commondir"), "../..\n"),
            (wt.join(".git"), gd.as_str()),
            (bare.join("config"), "[core]\n\tbare = true\n"),
            (bare.join("objects/info/alternates"), "C:\\other\\objects\n"),
        ] {
            fs::write(p, b).unwrap();
        }
        assert!(chk(&repo, true).unwrap().is_some() && chk(&wt, true).unwrap().is_some());
        refused(&bare, false);
        for (name, body, deny) in [
            ("alternates", "", false),
            ("alternates", "\\\\server\\share\\objects\n", true),
            ("alternates", "C:\\other\\objects\n", true),
            (
                "http-alternates",
                "https://example.invalid/objects\n",
                false,
            ),
        ] {
            let p = info.join(name);
            fs::write(&p, body).unwrap();
            if deny {
                refused(&repo, true);
                refused(&wt, true);
                refused(&admin, false);
            } else {
                assert!(chk(&repo, true).unwrap().is_some() && chk(&wt, true).unwrap().is_some());
            }
            fs::remove_file(&p).unwrap();
        }
        let alt = info.join("alternates");
        fs::write(&alt, "").unwrap();
        {
            let mut o = fs::OpenOptions::new();
            let _lk = o.read(true).write(true).share_mode(0).open(&alt).unwrap();
            refused(&repo, true);
        }
        fs::remove_file(&alt).unwrap();
        fs::create_dir(&alt).unwrap();
        refused(&repo, true);
        fs::remove_dir(&alt).unwrap();
        fs::remove_dir(&info).unwrap();
        crate::canopy::win_tests::create_junction(&info, &target).unwrap();
        refused(&repo, true);
        refused(&wt, true);
    }
}
