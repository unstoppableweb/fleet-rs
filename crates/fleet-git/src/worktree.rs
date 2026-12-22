//! Worktree lifecycle against a bare mirror: add, list, fast crash-resumable
//! removal, and mapping between admin directories and checkout paths.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use compact_str::CompactString;

use crate::error::GitError;
use crate::parse::{WorktreeEntry, parse_worktree_list, path_from_bytes};
use crate::reaper::remove_dir_all_repairing;
use crate::runner::{GitCall, GitRunner, Priority, RepoGuard};

// ---------------------------------------------------------------------------
// add
// ---------------------------------------------------------------------------

/// Creates `branch` at `base_ref` and checks it out at `path`:
/// `git branch <branch> <base_ref>`, then `git worktree add <path> <branch>`.
///
/// Refuses an existing `path`. If git's exit is unconfirmed after 500 ms,
/// rollback stops before it can race a live checkout. Otherwise, on failure
/// the partial checkout is removed and, if git may have registered it, the
/// stale admin entry (including its initialization lock) and owned branch
/// are removed. Cancellation runs the same rollback asynchronously under the
/// repository lock. Missing initialization debris is recovered on retry.
/// Request errors that git rejects before it
/// creates anything (existing branch, branch in use, bad ref, existing path)
/// skip both: `git worktree prune` is O(worktrees in the mirror) (about 9 s at
/// 1,000) and must not be paid for a typo.
pub async fn add(
    runner: &GitRunner,
    mirror: &Path,
    path: &Path,
    branch: &str,
    base_ref: &str,
    priority: Priority,
) -> Result<(), GitError> {
    check_ref_arg("branch", branch)?;
    check_ref_arg("base ref", base_ref)?;
    add_impl(runner, mirror, path, branch, Some(base_ref), priority).await
}

/// Checks out the already-existing local `branch` at `path`.
pub async fn add_existing_branch(
    runner: &GitRunner,
    mirror: &Path,
    path: &Path,
    branch: &str,
    priority: Priority,
) -> Result<(), GitError> {
    check_ref_arg("branch", branch)?;
    add_impl(runner, mirror, path, branch, None, priority).await
}

async fn add_impl(
    runner: &GitRunner,
    mirror: &Path,
    path: &Path,
    branch: &str,
    base: Option<&str>,
    priority: Priority,
) -> Result<(), GitError> {
    if !path.is_absolute() {
        return Err(GitError::InvalidInput(format!(
            "worktree path must be absolute: {}",
            path.display()
        )));
    }
    // The task owns rollback and the repo lock even when its caller goes
    // away. Closing the reply cancels git before the rollback decision.
    let (mut reply, result) = tokio::sync::oneshot::channel();
    let (runner, mirror, path, branch, base) = (
        runner.clone(),
        mirror.to_owned(),
        path.to_owned(),
        branch.to_owned(),
        base.map(str::to_owned),
    );
    tokio::spawn(async move {
        let guard = tokio::select! {
            biased;
            () = reply.closed() => return,
            guard = runner.lock_repo(&mirror) => guard,
        };
        let outcome = checkout(
            &guard,
            &mirror,
            &path,
            &branch,
            base.as_deref(),
            priority,
            &mut reply,
        )
        .await;
        let _ = reply.send(outcome);
    });
    result
        .await
        .map_err(|e| GitError::io("worktree create task", io::Error::other(e)))?
}

async fn checkout(
    guard: &RepoGuard,
    mirror: &Path,
    path: &Path,
    branch: &str,
    base: Option<&str>,
    priority: Priority,
    reply: &mut tokio::sync::oneshot::Sender<Result<(), GitError>>,
) -> Result<(), GitError> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => return Err(GitError::PathExists(path.to_owned())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(GitError::io("stat worktree path", e)),
    }
    // Create separately: success proves we own this branch. A failing -b
    // call cannot prove that a branch found afterwards was created by us.
    if let Some(base) = base {
        guard
            .run(
                GitCall::new(["branch", "--", branch, base])
                    .git_dir(mirror)
                    .priority(priority),
            )
            .await
            .map_err(|e| classify_add_error(e, branch, path))?;
    }
    let mut created = None;
    let mut reap_pending = false;
    let result = async {
        if base.is_some() {
            // Fetch can advance the base without this lock, but never
            // writes local branches. Record what creation actually wrote.
            created = Some(
                guard
                    .run(
                        GitCall::new(["rev-parse", "--verify", &format!("refs/heads/{branch}")])
                            .git_dir(mirror)
                            .priority(priority),
                    )
                    .await?
                    .stdout_trimmed(),
            );
        }
        let call = || {
            GitCall::new(["worktree", "add", "--quiet"])
                .arg(path)
                .arg(branch)
                .git_dir(mirror)
                .priority(priority)
                .timeout(guard.long_timeout())
        };
        let mut result = guard
            .run_until(call(), reply.closed(), &mut reap_pending)
            .await
            .map_err(|e| classify_add_error(e, branch, path));
        // Look for stale metadata only after a collision: a fresh checkout
        // must not scan the mirror's thousands of admin directories.
        if result.is_err() && recoverable_collision(result.as_ref().err()) {
            let retry = async {
                if recover_missing(guard, mirror, path, priority).await? {
                    return Ok(true);
                }
                if matches!(result, Err(GitError::BranchInUse(_))) {
                    for entry in list_entries(guard, mirror, priority)
                        .await?
                        .iter()
                        .filter(|e| e.branch_short() == Some(branch))
                    {
                        if recover_missing(guard, mirror, &entry.path, priority).await? {
                            return Ok(true);
                        }
                    }
                }
                Ok::<_, GitError>(false)
            }
            .await;
            match retry {
                Ok(true) => {
                    result = guard
                        .run_until(call(), reply.closed(), &mut reap_pending)
                        .await
                        .map_err(|e| classify_add_error(e, branch, path));
                }
                Ok(false) => {}
                Err(e) => result = Err(e),
            }
        }
        result
    }
    .await;
    if let Err(error) = result {
        let cleanup = async {
            if reap_pending {
                return Err(GitError::io(
                    "cannot confirm git exit",
                    io::ErrorKind::WouldBlock.into(),
                ));
            }
            if may_leave_checkout(&error) && !has_deliberate_lock(mirror, path).await? {
                let target = path.to_owned();
                tokio::task::spawn_blocking(move || remove_dir_all_repairing(&target))
                    .await
                    .map_err(|e| GitError::io("remove partial checkout task", io::Error::other(e)))?
                    .map_err(|e| GitError::io("remove partial checkout", e))?;
                clear_registration(guard, mirror, path, priority).await?;
            }
            if base.is_some() {
                let mut oid = created;
                // Keep a moved branch, a symbolic ref, or a branch in any
                // checkout. update-ref's expected OID closes the ref race.
                let entries = list_entries(guard, mirror, priority).await?;
                let refs = guard
                    .run(
                        GitCall::new([
                            "for-each-ref",
                            "--format=%(refname)%09%(objectname)%09%(symref)",
                        ])
                        .git_dir(mirror)
                        .priority(priority),
                    )
                    .await?;
                let head = guard
                    .run(
                        GitCall::new(["symbolic-ref", "--quiet", "HEAD"])
                            .git_dir(mirror)
                            .priority(priority)
                            .check(false),
                    )
                    .await?;
                let refname = format!("refs/heads/{branch}");
                let mut unchanged = false;
                let mut referenced = head.stdout_trimmed() == refname;
                for line in refs.stdout_lossy().lines() {
                    let mut fields = line.split('\t');
                    if let (Some(name), Some(tip), Some(symref)) =
                        (fields.next(), fields.next(), fields.next())
                    {
                        if name == refname {
                            // A missing snapshot means lookup failed before
                            // checkout started. Recover it from this listing.
                            let expected = oid.get_or_insert_with(|| tip.to_owned());
                            unchanged = tip == expected && symref.is_empty();
                        }
                        referenced |= symref == refname;
                    }
                }
                if let Some(oid) = oid
                    && unchanged
                    && !referenced
                    && !entries.iter().any(|e| e.branch_short() == Some(branch))
                {
                    guard
                        .run(
                            GitCall::new(["update-ref", "--no-deref", "-d", &refname, &oid])
                                .git_dir(mirror)
                                .priority(priority),
                        )
                        .await?;
                }
            }
            Ok::<_, GitError>(())
        }
        .await;
        if let Err(cleanup) = cleanup {
            return Err(GitError::io(
                format!("{error}; rollback incomplete; check {}", path.display()),
                io::Error::other(cleanup),
            ));
        }
        return Err(error);
    }
    Ok(())
}

fn recoverable_collision(error: Option<&GitError>) -> bool {
    match error {
        Some(GitError::BranchInUse(_) | GitError::PathExists(_)) => true,
        Some(GitError::Failed { stderr, .. }) => stderr.contains("missing but"),
        _ => false,
    }
}

async fn list_entries(
    guard: &RepoGuard,
    mirror: &Path,
    priority: Priority,
) -> Result<Vec<WorktreeEntry>, GitError> {
    let out = guard
        .run(
            GitCall::new(["worktree", "list", "--porcelain", "-z"])
                .git_dir(mirror)
                .priority(priority),
        )
        .await?;
    Ok(parse_worktree_list(&out.stdout)?)
}

/// Only recover missing checkouts; a user's explicit portable-worktree lock
/// must survive. Git's temporary `initializing` lock identifies failed adds.
async fn recover_missing(
    guard: &RepoGuard,
    mirror: &Path,
    path: &Path,
    priority: Priority,
) -> Result<bool, GitError> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => return Ok(false),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(GitError::io("stat missing checkout", e)),
    }
    let Some(admin) = admin_for_path(mirror, path)
        .await
        .map_err(|e| GitError::io("find stale registration", e))?
    else {
        return Ok(false);
    };
    match tokio::fs::read_to_string(admin_dir(mirror, &admin).join("locked")).await {
        Ok(reason) if reason.trim() == "initializing" => {}
        Ok(_) => {
            return Err(GitError::InvalidInput(format!(
                "{} is missing but deliberately locked; inspect it before using git worktree unlock and prune",
                path.display()
            )));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(GitError::io("read worktree lock", e)),
    }
    clear_registration(guard, mirror, path, priority).await?;
    Ok(true)
}

// A cancelled call may never have acquired a git permit. In that case
// any deliberate registration lock belongs to an earlier operation.
async fn has_deliberate_lock(mirror: &Path, path: &Path) -> Result<bool, GitError> {
    let Some(admin) = admin_for_path(mirror, path)
        .await
        .map_err(|e| GitError::io("find worktree registration", e))?
    else {
        return Ok(false);
    };
    match tokio::fs::read_to_string(admin_dir(mirror, &admin).join("locked")).await {
        Ok(reason) => Ok(reason.trim() != "initializing"),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(GitError::io("read worktree lock before rollback", e)),
    }
}

async fn clear_registration(
    guard: &RepoGuard,
    mirror: &Path,
    path: &Path,
    priority: Priority,
) -> Result<(), GitError> {
    if let Some(admin) = admin_for_path(mirror, path)
        .await
        .map_err(|e| GitError::io("find partial registration", e))?
    {
        match tokio::fs::remove_file(admin_dir(mirror, &admin).join("locked")).await {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(GitError::io("remove initialization lock", e)),
        }
        guard
            .run(
                GitCall::new(["worktree", "prune", "--expire=now"])
                    .git_dir(mirror)
                    .priority(priority)
                    .timeout(guard.long_timeout()),
            )
            .await?;
    }
    Ok(())
}

/// Whether a failed `worktree add` may have left a directory or an admin
/// entry behind. Git validates branch/ref/path conflicts up front, so those
/// classes cannot.
fn may_leave_checkout(err: &GitError) -> bool {
    !matches!(
        err,
        GitError::PathExists(_)
            | GitError::BranchExists(_)
            | GitError::BranchInUse(_)
            | GitError::BadRef(_)
            | GitError::InvalidInput(_)
    )
}

fn classify_add_error(err: GitError, branch: &str, path: &Path) -> GitError {
    let GitError::Failed { stderr, .. } = &err else {
        return err;
    };
    let s = stderr.as_str();
    if s.contains("a branch named") && s.contains("already exists") {
        GitError::BranchExists(branch.to_owned())
    } else if s.contains("already checked out") || s.contains("already used by worktree") {
        GitError::BranchInUse(branch.to_owned())
    } else if s.contains("invalid reference")
        || s.contains("not a valid reference")
        || s.contains("not a valid object name")
        || s.contains("not a commit")
        || s.contains("unknown revision")
    {
        GitError::BadRef(branch.to_owned())
    } else if s.contains("already exists") {
        GitError::PathExists(path.to_owned())
    } else {
        err
    }
}

/// Rejects values that git would parse as options or that cannot be refs.
fn check_ref_arg(what: &str, value: &str) -> Result<(), GitError> {
    let bad = value.is_empty()
        || value.starts_with('-')
        || value.contains("..")
        || value.chars().any(|c| c.is_control() || c.is_whitespace());
    if bad {
        return Err(GitError::InvalidInput(format!("bad {what}: {value:?}")));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// list / prune
// ---------------------------------------------------------------------------

/// `git worktree list --porcelain -z` (includes the bare repository entry).
pub async fn list(
    runner: &GitRunner,
    mirror: &Path,
    priority: Priority,
) -> Result<Vec<WorktreeEntry>, GitError> {
    let out = runner
        .run(
            GitCall::new(["worktree", "list", "--porcelain", "-z"])
                .git_dir(mirror)
                .priority(priority),
        )
        .await?;
    Ok(parse_worktree_list(&out.stdout)?)
}

/// `git worktree prune` on the mirror: drops admin entries whose checkout is
/// gone. Idempotent; the finishing step of [`remove`] and the recovery step
/// after a crash between rename and prune.
pub async fn prune(runner: &GitRunner, mirror: &Path, priority: Priority) -> Result<(), GitError> {
    runner
        .run_mut(
            mirror,
            GitCall::new(["worktree", "prune"])
                .git_dir(mirror)
                .priority(priority),
        )
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// remove
// ---------------------------------------------------------------------------

static TRASH_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_trash_name(path: &Path) -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let seq = TRASH_SEQ.fetch_add(1, Ordering::Relaxed);
    let base = path
        .file_name()
        .map_or_else(|| "wt".into(), |n| n.to_string_lossy());
    format!("{ms:x}-{:x}-{seq:x}-{base}", std::process::id())
}

/// Whether `path/.git` is a regular file starting with `gitdir:`, i.e. a
/// linked worktree. Guards against trashing an arbitrary directory.
async fn is_linked_worktree(path: &Path) -> bool {
    let Ok(bytes) = tokio::fs::read(path.join(".git")).await else {
        return false;
    };
    bytes.starts_with(b"gitdir:")
}

/// Moves the checkout at `path` into `trash_dir` with one atomic `rename`.
///
/// Returns the trash entry, or `None` when nothing needs reaping: the path
/// was already gone (a resumed removal), or it sat on another filesystem
/// (`EXDEV`) and was deleted in place instead.
pub async fn trash_checkout(path: &Path, trash_dir: &Path) -> Result<Option<PathBuf>, GitError> {
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(GitError::InvalidInput(format!(
            "worktree path must be absolute: {}",
            path.display()
        )));
    }
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(GitError::io(format!("stat {}", path.display()), e)),
    }
    if !is_linked_worktree(path).await {
        return Err(GitError::InvalidInput(format!(
            "{} is not a linked git worktree; refusing to remove it",
            path.display()
        )));
    }
    trash_path(path, trash_dir).await
}

/// Moves the directory at `path` into `trash_dir` with one atomic `rename`,
/// without checking that it is a linked worktree. Only for directories the
/// caller can vouch for (e.g. leftovers of a failed create inside the
/// directory fleet allocated for it). Same return contract as
/// [`trash_checkout`].
pub async fn trash_path(path: &Path, trash_dir: &Path) -> Result<Option<PathBuf>, GitError> {
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(GitError::InvalidInput(format!(
            "path must be absolute: {}",
            path.display()
        )));
    }
    tokio::fs::create_dir_all(trash_dir)
        .await
        .map_err(|e| GitError::io(format!("create {}", trash_dir.display()), e))?;
    let dest = trash_dir.join(unique_trash_name(path));
    match rename_for_trash(path, &dest).await {
        Ok(()) => Ok(Some(dest)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            match tokio::fs::symlink_metadata(path).await {
                Err(check) if check.kind() == io::ErrorKind::NotFound => Ok(None),
                _ => Err(GitError::io("move checkout to trash", e)),
            }
        }
        Err(e) if e.kind() == io::ErrorKind::CrossesDevices => {
            tracing::warn!(path = %path.display(), "trash is on another filesystem; deleting in place");
            let target = path.to_owned();
            tokio::task::spawn_blocking(move || remove_dir_all_repairing(&target))
                .await
                .map_err(|e| GitError::io("delete task", io::Error::other(e)))?
                .map_err(|e| GitError::io(format!("delete {}", path.display()), e))?;
            Ok(None)
        }
        Err(e) => Err(GitError::io(
            format!("rename {} -> {}", path.display(), dest.display()),
            e,
        )),
    }
}

/// What [`remove`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Removal {
    /// Trash entry holding the old checkout, to hand to the
    /// [`Reaper`](crate::reaper::Reaper); `None` if there was nothing to reap.
    pub trashed: Option<PathBuf>,
}

/// Removes a worktree fast: rename the checkout into `trash_dir`, then
/// `git worktree prune` on the mirror (the checkout is gone, so the admin
/// directory is stale). Deleting the trashed bytes is the
/// [`Reaper`](crate::reaper::Reaper)'s job.
///
/// Resumable: if the path is already gone this just prunes, so a journal
/// entry `Removing{op}` can be replayed after a crash at any point. The
/// branch is left in place.
pub async fn remove(
    runner: &GitRunner,
    mirror: &Path,
    path: &Path,
    trash_dir: &Path,
    priority: Priority,
) -> Result<Removal, GitError> {
    let trashed = trash_checkout(path, trash_dir).await?;
    prune(runner, mirror, priority).await?;
    Ok(Removal { trashed })
}

// ---------------------------------------------------------------------------
// admin dir <-> checkout path
// ---------------------------------------------------------------------------

/// `<mirror>/worktrees/<name>`.
#[must_use]
pub fn admin_dir(mirror: &Path, name: &str) -> PathBuf {
    mirror.join("worktrees").join(name)
}

fn valid_admin_name(name: &str) -> bool {
    #[cfg(windows)]
    {
        if fleet_core::file_uri::is_invalid_windows_component(name) {
            return false;
        }
        let mut comps = Path::new(name).components();
        matches!(
            (comps.next(), comps.next()),
            (Some(std::path::Component::Normal(_)), None)
        )
    }
    #[cfg(not(windows))]
    {
        !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\', '\0'])
    }
}

/// Reads `<mirror>/worktrees/<name>/gitdir` and returns the checkout path
/// (the file stores `<checkout>/.git`). `None` if the admin dir is gone.
pub async fn path_for_admin(mirror: &Path, name: &str) -> io::Result<Option<PathBuf>> {
    if !valid_admin_name(name) {
        return Ok(None);
    }
    match tokio::fs::read(admin_dir(mirror, name).join("gitdir")).await {
        Ok(bytes) => Ok(gitdir_to_checkout(&bytes)),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

fn gitdir_to_checkout(bytes: &[u8]) -> Option<PathBuf> {
    let line = bytes.split(|&b| b == b'\n').next()?;
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let git_file = path_from_bytes(line);
    git_file.parent().map(Path::to_owned)
}

async fn rename_for_trash(src: &Path, dst: &Path) -> io::Result<()> {
    #[cfg(not(windows))]
    {
        crate::reaper::rename_into_trash(src, dst).await
    }
    #[cfg(windows)]
    {
        const ERROR_SHARING_VIOLATION: i32 = 32;
        const ERROR_ACCESS_DENIED: i32 = 5;
        for attempt in 0..10 {
            match crate::reaper::rename_into_trash(src, dst).await {
                Ok(()) => return Ok(()),
                Err(e)
                    if attempt < 9
                        && matches!(
                            e.raw_os_error(),
                            Some(ERROR_SHARING_VIOLATION | ERROR_ACCESS_DENIED)
                        ) =>
                {
                    tokio::time::sleep(std::time::Duration::from_millis(15)).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::other("rename retries exhausted"))
    }
}

#[cfg(windows)]
fn open_windows_entry(path: &Path) -> io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt as _;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    std::fs::OpenOptions::new()
        .access_mode(fleet_core::win_fs::FILE_READ_ATTRIBUTES)
        .share_mode(fleet_core::win_fs::SHARE_ALL)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}

#[cfg(windows)]
fn same_windows_open_entries(a: &Path, b: &Path) -> bool {
    let id = |p: &Path| {
        open_windows_entry(p)
            .and_then(|f| fleet_core::win_fs::file_identity(&f))
            .and_then(|info| info.stable_id())
    };
    match (id(a), id(b)) {
        (Ok(id_a), Ok(id_b)) => id_a == id_b,
        _ => match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
            (Ok(ca), Ok(cb)) => ca == cb,
            _ => false,
        },
    }
}

#[cfg(windows)]
fn split_existing_ancestor(path: &Path) -> Option<(PathBuf, Vec<std::ffi::OsString>)> {
    let abs = std::path::absolute(path).ok()?;
    let mut tail = Vec::new();
    let mut cur = abs.as_path();
    while let Some(name) = cur.file_name() {
        tail.push(name.to_os_string());
        let parent = cur.parent()?;
        if !parent.as_os_str().is_empty() && std::fs::metadata(parent).is_ok() {
            tail.reverse();
            return Some((parent.to_path_buf(), tail));
        }
        cur = parent;
    }
    None
}

#[cfg(windows)]
fn same_missing_windows_path(a: &Path, b: &Path) -> bool {
    let (Some((anc_a, tail_a)), Some((anc_b, tail_b))) =
        (split_existing_ancestor(a), split_existing_ancestor(b))
    else {
        return matches!(
            (std::path::absolute(a), std::path::absolute(b)),
            (Ok(aa), Ok(ab)) if fleet_core::win_fs::path_eq_ci(&aa, &ab)
        );
    };
    if tail_a.len() != tail_b.len() || !same_windows_open_entries(&anc_a, &anc_b) {
        return false;
    }
    let case_sensitive = open_windows_entry(&anc_a)
        .and_then(|f| crate::win_path::dir_is_case_sensitive(&f))
        .unwrap_or(false);
    if case_sensitive {
        tail_a == tail_b
    } else {
        tail_a.iter().zip(&tail_b).all(|(x, y)| {
            crate::win_path::fold_ordinal_wide(x) == crate::win_path::fold_ordinal_wide(y)
        })
    }
}

#[cfg(windows)]
fn same_path_windows(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        (Ok(_), Ok(_)) => same_windows_open_entries(a, b),
        (Ok(_), Err(e)) | (Err(e), Ok(_)) if e.kind() == io::ErrorKind::NotFound => false,
        (Err(ea), Err(eb))
            if ea.kind() == io::ErrorKind::NotFound && eb.kind() == io::ErrorKind::NotFound =>
        {
            same_missing_windows_path(a, b)
        }
        _ => match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
            (Ok(ca), Ok(cb)) => ca == cb,
            _ => false,
        },
    }
}

async fn same_path(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        if a == b {
            return true;
        }
        let (a, b) = (a.to_owned(), b.to_owned());
        tokio::task::spawn_blocking(move || same_path_windows(&a, &b))
            .await
            .unwrap_or(false)
    }
    #[cfg(not(windows))]
    {
        if a == b {
            return true;
        }
        match (
            tokio::fs::canonicalize(a).await,
            tokio::fs::canonicalize(b).await,
        ) {
            (Ok(a), Ok(b)) => a == b,
            _ => false,
        }
    }
}

/// Finds the admin directory name of the worktree checked out at `path`.
///
/// Git names the admin dir after the checkout's basename (suffixing digits on
/// collision), so only entries sharing that prefix are inspected: O(1) for
/// the common case, never a scan of every worktree.
pub async fn admin_for_path(mirror: &Path, path: &Path) -> io::Result<Option<CompactString>> {
    let Some(base) = path.file_name().map(|n| n.to_string_lossy().into_owned()) else {
        return Ok(None);
    };
    if let Some(found) = path_for_admin(mirror, &base).await?
        && same_path(&found, path).await
    {
        return Ok(Some(CompactString::from(base)));
    }
    let mut dir = match tokio::fs::read_dir(mirror.join("worktrees")).await {
        Ok(d) => d,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    #[cfg(windows)]
    let base_folded = crate::win_path::fold_ordinal_wide(std::ffi::OsStr::new(&base));
    while let Some(entry) = dir.next_entry().await? {
        let name = entry.file_name().to_string_lossy().into_owned();
        #[cfg(windows)]
        let matches_prefix = crate::win_path::fold_ordinal_wide(std::ffi::OsStr::new(&name))
            .starts_with(&base_folded);
        #[cfg(not(windows))]
        let matches_prefix = name.starts_with(&base);
        if name != base
            && matches_prefix
            && let Some(found) = path_for_admin(mirror, &name).await?
            && same_path(&found, path).await
        {
            return Ok(Some(CompactString::from(name)));
        }
    }
    Ok(None)
}

/// Every `(admin name, checkout path)` registered in the mirror, read
/// straight from `<mirror>/worktrees/*/gitdir` without spawning git.
pub async fn list_admin_dirs(mirror: &Path) -> io::Result<Vec<(CompactString, PathBuf)>> {
    let mut dir = match tokio::fs::read_dir(mirror.join("worktrees")).await {
        Ok(d) => d,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    while let Some(entry) = dir.next_entry().await? {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(path) = path_for_admin(mirror, &name).await? {
            out.push((CompactString::from(name), path));
        }
    }
    out.sort_unstable();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn rollback_preserves_checkout_when_reap_stalls() {
        use crate::runner::RunnerConfig;
        use crate::runner::tests::{FAIL_READ, STALL_REAP};

        let tmp = tempfile::tempdir().unwrap();
        let mirror = tmp.path();
        let path = mirror.join("partial");
        let runner = GitRunner::new(RunnerConfig {
            git_bin: "/usr/bin/true".into(),
            ..RunnerConfig::default()
        });
        let guard = runner.lock_repo(mirror).await;
        let (mut reply, _receiver) = tokio::sync::oneshot::channel();
        let add = checkout(
            &guard,
            mirror,
            &path,
            "topic",
            None,
            Priority::Interactive,
            &mut reply,
        );
        let pending = STALL_REAP.scope((), FAIL_READ.scope((), add));
        tokio::pin!(pending);
        while runner.stats().spawned_total == 0 {
            tokio::select! {
                result = &mut pending => panic!("checkout ended before spawn: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
        std::fs::create_dir(&path).unwrap();
        let error = pending.await.unwrap_err();
        assert!(path.is_dir());
        assert!(error.to_string().contains("rollback incomplete"));
    }

    #[test]
    fn gitdir_file_maps_to_checkout() {
        assert_eq!(
            gitdir_to_checkout(b"/w/otter-k3vq/.git\n"),
            Some(PathBuf::from("/w/otter-k3vq"))
        );
        assert_eq!(
            gitdir_to_checkout(b"/w/a b/.git"),
            Some(PathBuf::from("/w/a b"))
        );
        assert_eq!(
            gitdir_to_checkout(b"C:/work/wt-1/.git\r\n"),
            Some(PathBuf::from("C:/work/wt-1"))
        );
    }

    #[test]
    fn ref_arg_validation() {
        assert!(check_ref_arg("branch", "fleet/otter-k3vq").is_ok());
        assert!(check_ref_arg("branch", "-x").is_err());
        assert!(check_ref_arg("branch", "").is_err());
        assert!(check_ref_arg("branch", "a b").is_err());
        assert!(check_ref_arg("branch", "a..b").is_err());
    }

    #[test]
    fn admin_name_validation() {
        assert!(valid_admin_name("x1"));
        assert!(!valid_admin_name("../x"));
        assert!(!valid_admin_name(".."));
        assert!(!valid_admin_name(""));
        #[cfg(windows)]
        {
            for bad in [
                "C:",
                "C:outside",
                r"C:\outside",
                "foo:stream",
                "CON",
                "con",
                "NUL",
                "NUL.txt",
                "AUX",
                "PRN",
                "CONIN$",
                "CONOUT$",
                "COM1",
                "COM9",
                "com\u{00B2}",
                "LPT0",
                "LPT1",
                "LPT9",
                "lpt\u{00B3}",
                "trail.",
                "trail ",
                "a\nb",
                "a<b",
            ] {
                assert!(!valid_admin_name(bad), "expected rejection for {bad:?}");
            }
            for ok in ["otter-k3vq", "wt.1", "console", "null", "com0", "com10"] {
                assert!(valid_admin_name(ok), "expected acceptance for {ok:?}");
            }
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_path_for_admin_rejects_drive_prefixed_names() {
        let tmp = tempfile::tempdir().unwrap();
        let mirror = tmp.path().join("mirror");
        std::fs::create_dir_all(mirror.join("worktrees")).unwrap();
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("gitdir"), b"C:/escaped/checkout/.git\r\n").unwrap();
        let drive_name = outside.to_str().unwrap();
        assert_eq!(path_for_admin(&mirror, drive_name).await.unwrap(), None);
        assert_eq!(path_for_admin(&mirror, "C:outside").await.unwrap(), None);
        assert_eq!(path_for_admin(&mirror, "NUL").await.unwrap(), None);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_same_path_and_admin_for_path_respect_case_sensitive_dirs() {
        let tmp = tempfile::tempdir().unwrap();
        let norm_dir = tmp.path().join("norm");
        std::fs::create_dir(&norm_dir).unwrap();
        let norm_wt = norm_dir.join("Checkout");
        std::fs::create_dir(&norm_wt).unwrap();
        let alt_case = norm_dir.join("checkout");
        let slash_spell = PathBuf::from(norm_wt.to_string_lossy().replace('\\', "/"));
        assert!(same_path(&norm_wt, &alt_case).await);
        assert!(same_path(&norm_wt, &slash_spell).await);

        let missing_a = norm_dir.join("MissingWt");
        let missing_b = norm_dir.join("missingwt");
        assert!(same_path(&missing_a, &missing_b).await);

        let cs_dir = tmp.path().join("cs");
        std::fs::create_dir(&cs_dir).unwrap();
        if crate::win_test_util::set_dir_case_sensitive(&cs_dir).is_err() {
            return;
        }
        let wt_lower = cs_dir.join("wt");
        let wt_upper = cs_dir.join("WT");
        std::fs::create_dir(&wt_lower).unwrap();
        std::fs::create_dir(&wt_upper).unwrap();

        assert!(!same_path(&wt_lower, &wt_upper).await);
        let wt_lower_slash = PathBuf::from(wt_lower.to_string_lossy().replace('\\', "/"));
        assert!(same_path(&wt_lower, &wt_lower_slash).await);

        let cs_existing = cs_dir.join("only");
        let cs_missing_sibling = cs_dir.join("ONLY");
        std::fs::create_dir(&cs_existing).unwrap();
        assert!(!same_path(&cs_existing, &cs_missing_sibling).await);

        let cs_miss_a = cs_dir.join("gone");
        let cs_miss_b = cs_dir.join("GONE");
        assert!(!same_path(&cs_miss_a, &cs_miss_b).await);
        let cs_miss_a_slash = PathBuf::from(cs_miss_a.to_string_lossy().replace('\\', "/"));
        assert!(same_path(&cs_miss_a, &cs_miss_a_slash).await);

        let mirror = tmp.path().join("mirror");
        std::fs::create_dir_all(mirror.join("worktrees/wt")).unwrap();
        std::fs::create_dir_all(mirror.join("worktrees/wt1")).unwrap();
        std::fs::write(
            mirror.join("worktrees/wt/gitdir"),
            format!("{}/.git\r\n", wt_lower.to_string_lossy().replace('\\', "/")),
        )
        .unwrap();
        std::fs::write(
            mirror.join("worktrees/wt1/gitdir"),
            format!("{}/.git\r\n", wt_upper.to_string_lossy().replace('\\', "/")),
        )
        .unwrap();

        assert_eq!(
            admin_for_path(&mirror, &wt_lower).await.unwrap().as_deref(),
            Some("wt")
        );
        assert_eq!(
            admin_for_path(&mirror, &wt_upper).await.unwrap().as_deref(),
            Some("wt1")
        );
    }

    #[test]
    fn failed_adds_that_cannot_leave_state_skip_cleanup() {
        let failed = GitError::Failed {
            argv: String::new(),
            code: Some(128),
            stderr: "fatal: could not write index".into(),
        };
        assert!(may_leave_checkout(&failed));
        for e in [
            GitError::BranchExists("b".into()),
            GitError::BranchInUse("b".into()),
            GitError::BadRef("b".into()),
            GitError::PathExists("/x".into()),
        ] {
            assert!(!may_leave_checkout(&e), "{e:?}");
        }
    }

    #[test]
    fn add_error_classification() {
        let mk = |s: &str| GitError::Failed {
            argv: String::new(),
            code: Some(128),
            stderr: s.into(),
        };
        let p = Path::new("/x");
        assert!(matches!(
            classify_add_error(mk("fatal: a branch named 'b' already exists"), "b", p),
            GitError::BranchExists(_)
        ));
        assert!(matches!(
            classify_add_error(mk("fatal: 'b' is already checked out at '/y'"), "b", p),
            GitError::BranchInUse(_)
        ));
        assert!(matches!(
            classify_add_error(mk("fatal: invalid reference: nope"), "b", p),
            GitError::BadRef(_)
        ));
        assert!(matches!(
            classify_add_error(mk("fatal: '/x' already exists"), "b", p),
            GitError::PathExists(_)
        ));
        assert!(matches!(
            classify_add_error(mk("fatal: other"), "b", p),
            GitError::Failed { .. }
        ));
    }
}
