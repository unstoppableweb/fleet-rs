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
use crate::runner::{GitCall, GitRunner, Priority, RepoGuard, RunCleanup};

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
    let mut run_cleanup = RunCleanup::default();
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
            .run_until(call(), reply.closed(), &mut run_cleanup)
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
                        .run_until(call(), reply.closed(), &mut run_cleanup)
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
            if run_cleanup.reap_pending {
                return Err(GitError::io(
                    "cannot confirm git exit",
                    io::ErrorKind::WouldBlock.into(),
                ));
            }
            let may_remove_path = may_leave_checkout(&error);
            #[cfg(windows)]
            let may_remove_path = may_remove_path && run_cleanup.may_have_started;
            if may_remove_path && !has_deliberate_lock(mirror, path).await? {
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
    !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\', '\0'])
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
            match tokio::fs::rename(src, dst).await {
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

async fn same_path(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    if fleet_core::win_fs::path_eq_ci(a, b) {
        return true;
    }
    #[cfg(not(windows))]
    if a == b {
        return true;
    }
    match (
        tokio::fs::canonicalize(a).await,
        tokio::fs::canonicalize(b).await,
    ) {
        #[cfg(windows)]
        (Ok(a), Ok(b)) => fleet_core::win_fs::path_eq_ci(&a, &b),
        #[cfg(not(windows))]
        (Ok(a), Ok(b)) => a == b,
        _ => false,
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
    let base_lower = base.to_lowercase();
    while let Some(entry) = dir.next_entry().await? {
        let name = entry.file_name().to_string_lossy().into_owned();
        #[cfg(windows)]
        let matches_prefix = name.to_lowercase().starts_with(&base_lower);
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

    #[cfg(windows)]
    mod windows_rollback_tests {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;

        use parking_lot::Mutex;

        use super::*;
        use crate::runner::RunnerConfig;
        use crate::runner::windows_tests::{
            AFTER_ATTACH_HOOK, AfterAttachHook, BEFORE_SPAWN_HOOK, BeforeSpawnHook, REAP_BUDGET,
        };
        use crate::win_job::tests::{FAIL_THREAD_ENUM, open_sync_handle, wait_handle_dead};

        async fn init_bare_mirror(runner: &GitRunner, mirror: &Path) {
            runner
                .run(GitCall::new(["init", "--bare", "--initial-branch=main"]).arg(mirror))
                .await
                .unwrap();
            let tree = runner
                .run(GitCall::new(["mktree"]).git_dir(mirror).stdin(Vec::new()))
                .await
                .unwrap()
                .stdout_trimmed();
            let commit = runner
                .run(
                    GitCall::new(["commit-tree", &tree, "-m", "init"])
                        .git_dir(mirror)
                        .env("GIT_AUTHOR_NAME", "test")
                        .env("GIT_AUTHOR_EMAIL", "test@example.com")
                        .env("GIT_COMMITTER_NAME", "test")
                        .env("GIT_COMMITTER_EMAIL", "test@example.com"),
                )
                .await
                .unwrap()
                .stdout_trimmed();
            runner
                .run(GitCall::new(["update-ref", "refs/heads/main", &commit]).git_dir(mirror))
                .await
                .unwrap();
        }

        fn is_worktree_add_cmd(cmd: &std::process::Command) -> bool {
            let mut has_worktree = false;
            let mut has_add = false;
            for arg in cmd.get_args() {
                has_worktree |= arg == "worktree";
                has_add |= arg == "add";
            }
            has_worktree && has_add
        }

        fn assert_interrupted_rollback(error: &GitError) {
            assert!(
                matches!(error, GitError::Io { source, .. } if source.kind() == io::ErrorKind::Interrupted),
                "expected Interrupted without rollback error, got {error}"
            );
            assert!(
                !error.to_string().contains("rollback incomplete"),
                "setup cancellation must allow branch rollback: {error}"
            );
        }

        async fn setup_mirror() -> (tempfile::TempDir, PathBuf, PathBuf, GitRunner) {
            let tmp = tempfile::tempdir().unwrap();
            let (mirror, wt_path) = (tmp.path().join("mirror.git"), tmp.path().join("wt"));
            let runner = GitRunner::new(RunnerConfig {
                max_concurrency: 2,
                isolate_config: true,
                ..RunnerConfig::default()
            });
            init_bare_mirror(&runner, &mirror).await;
            (tmp, mirror, wt_path, runner)
        }

        #[tokio::test]
        async fn windows_queued_setup_cancel_rolls_back_branch() {
            let (_tmp, mirror, wt_path, runner) = setup_mirror().await;

            let (queued_tx, mut queued_rx) = tokio::sync::oneshot::channel();
            let queued_tx = Arc::new(Mutex::new(Some(queued_tx)));
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let release_rx = Arc::new(Mutex::new(Some(release_rx)));
            let armed = Arc::new(AtomicBool::new(true));
            let hook: BeforeSpawnHook = Arc::new(move |cmd| {
                if is_worktree_add_cmd(cmd) && armed.swap(false, Ordering::AcqRel) {
                    if let Some(tx) = queued_tx.lock().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = release_rx.lock().take() {
                        let _ = rx.recv_timeout(Duration::from_secs(10));
                    }
                }
            });

            let guard = runner.lock_repo(&mirror).await;
            let branch_ref = mirror.join("refs").join("heads").join("queued-cancel");
            let error = {
                let (mut reply, receiver) = tokio::sync::oneshot::channel();
                let add = checkout(
                    &guard,
                    &mirror,
                    &wt_path,
                    "queued-cancel",
                    Some("HEAD"),
                    Priority::Interactive,
                    &mut reply,
                );
                let pending = BEFORE_SPAWN_HOOK.scope(hook, add);
                tokio::pin!(pending);
                tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::select! {
                        biased;
                        res = &mut pending => panic!("checkout finished early: {res:?}"),
                        signal = &mut queued_rx => signal.expect("queued hook must signal"),
                    }
                })
                .await
                .expect("timed out waiting for queued worktree add");
                assert!(branch_ref.exists());
                drop(receiver);
                tokio::time::timeout(Duration::from_secs(10), pending)
                    .await
                    .expect("cancelled checkout did not finish rollback")
                    .expect_err("cancelled checkout must return Err")
            };
            drop(guard);
            assert_interrupted_rollback(&error);
            assert!(!branch_ref.exists());
            assert!(!wt_path.exists());
            let _ = release_tx.send(());
            let verify = runner
                .run(
                    GitCall::new([
                        "show-ref",
                        "--verify",
                        "--quiet",
                        "refs/heads/queued-cancel",
                    ])
                    .git_dir(&mirror)
                    .check(false),
                )
                .await
                .unwrap();
            assert_ne!(verify.code, 0);
        }

        #[tokio::test]
        async fn windows_unresumed_setup_cancel_rolls_back_branch() {
            static TWO_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
            let (_tmp, mirror, wt_path, runner) = setup_mirror().await;

            let pause_attach = Arc::new(AtomicBool::new(false));
            let armed = Arc::new(AtomicBool::new(true));
            let pause_for_spawn = Arc::clone(&pause_attach);
            let before_hook: BeforeSpawnHook = Arc::new(move |cmd| {
                if is_worktree_add_cmd(cmd) && armed.swap(false, Ordering::AcqRel) {
                    pause_for_spawn.store(true, Ordering::Release);
                }
            });
            let (pid_tx, mut pid_rx) = tokio::sync::oneshot::channel();
            let pid_tx = Arc::new(Mutex::new(Some(pid_tx)));
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let release_rx = Arc::new(Mutex::new(Some(release_rx)));
            let attach_hook: AfterAttachHook = Arc::new(move |pid| {
                if pause_attach.swap(false, Ordering::AcqRel) {
                    if let Some(tx) = pid_tx.lock().take() {
                        let _ = tx.send(pid.expect("spawned git child pid"));
                    }
                    if let Some(rx) = release_rx.lock().take() {
                        let _ = rx.recv_timeout(Duration::from_secs(10));
                    }
                }
            });

            let guard = runner.lock_repo(&mirror).await;
            let branch_ref = mirror.join("refs").join("heads").join("unresumed-cancel");
            let sentinel = wt_path.join("keep.txt");
            let (error, child_handle) = {
                let (mut reply, receiver) = tokio::sync::oneshot::channel();
                let add = checkout(
                    &guard,
                    &mirror,
                    &wt_path,
                    "unresumed-cancel",
                    Some("HEAD"),
                    Priority::Interactive,
                    &mut reply,
                );
                let pending = REAP_BUDGET.scope(
                    &TWO_SLOTS,
                    BEFORE_SPAWN_HOOK.scope(before_hook, AFTER_ATTACH_HOOK.scope(attach_hook, add)),
                );
                tokio::pin!(pending);
                let pid = tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::select! {
                        biased;
                        res = &mut pending => panic!("checkout finished early: {res:?}"),
                        pid = &mut pid_rx => pid.expect("attach hook must report pid"),
                    }
                })
                .await
                .expect("timed out waiting for suspended worktree add");
                let handle = open_sync_handle(pid).expect("suspended git child must exist");
                assert!(!wait_handle_dead(&handle, 0));
                assert!(branch_ref.exists());
                // Create a directory with content at the target path after the
                // initial absence check while the git child is still suspended.
                std::fs::create_dir_all(&wt_path).unwrap();
                std::fs::write(&sentinel, b"external content").unwrap();
                drop(receiver);
                // Keep the suspended child blocked past the 500 ms cleanup window:
                // background cleanup holds one reap slot while rollback deletes the branch.
                let err = tokio::time::timeout(Duration::from_secs(10), pending)
                    .await
                    .expect("cancelled checkout did not finish rollback")
                    .expect_err("cancelled checkout must return Err");
                (err, handle)
            };
            drop(guard);

            assert_interrupted_rollback(&error);
            assert!(!branch_ref.exists());
            assert!(
                wt_path.is_dir(),
                "unresumed rollback must leave external directory intact"
            );
            assert_eq!(std::fs::read(&sentinel).unwrap(), b"external content");
            assert_eq!(TWO_SLOTS.available_permits(), 1);
            assert!(!wait_handle_dead(&child_handle, 0));

            let _ = release_tx.send(());
            let permits = tokio::time::timeout(Duration::from_secs(5), TWO_SLOTS.acquire_many(2))
                .await
                .expect("background cleanup must release reap slot after child exit")
                .unwrap();
            assert!(wait_handle_dead(&child_handle, 0));
            drop(permits);
        }

        #[tokio::test]
        async fn windows_thread_enum_failure_rolls_back_branch_only() {
            let (_tmp, mirror, wt_path, runner) = setup_mirror().await;
            let fail_enum = Arc::new(AtomicBool::new(false));
            let capture_pid = Arc::new(AtomicBool::new(false));
            let child_handle: Arc<Mutex<Option<std::os::windows::io::OwnedHandle>>> =
                Arc::new(Mutex::new(None));
            let sentinel = wt_path.join("keep.txt");
            let before_hook: BeforeSpawnHook = {
                let armed = Arc::new(AtomicBool::new(true));
                let fail_enum = Arc::clone(&fail_enum);
                let capture_pid = Arc::clone(&capture_pid);
                let wt_path = wt_path.clone();
                let sentinel = sentinel.clone();
                Arc::new(move |cmd| {
                    if is_worktree_add_cmd(cmd) && armed.swap(false, Ordering::AcqRel) {
                        std::fs::create_dir_all(&wt_path).unwrap();
                        std::fs::write(&sentinel, b"external content").unwrap();
                        capture_pid.store(true, Ordering::Release);
                        fail_enum.store(true, Ordering::Release);
                    }
                })
            };
            let attach_hook: AfterAttachHook = {
                let child_handle = Arc::clone(&child_handle);
                Arc::new(move |pid| {
                    if capture_pid.swap(false, Ordering::AcqRel) {
                        let handle = open_sync_handle(pid.expect("spawned git child pid"))
                            .expect("suspended git child must exist");
                        *child_handle.lock() = Some(handle);
                    }
                })
            };

            let guard = runner.lock_repo(&mirror).await;
            let branch_ref = mirror.join("refs").join("heads").join("enum-fail");
            let (mut reply, _receiver) = tokio::sync::oneshot::channel();
            let error = tokio::time::timeout(
                Duration::from_secs(10),
                FAIL_THREAD_ENUM.scope(
                    fail_enum,
                    BEFORE_SPAWN_HOOK.scope(
                        before_hook,
                        AFTER_ATTACH_HOOK.scope(
                            attach_hook,
                            checkout(
                                &guard,
                                &mirror,
                                &wt_path,
                                "enum-fail",
                                Some("HEAD"),
                                Priority::Interactive,
                                &mut reply,
                            ),
                        ),
                    ),
                ),
            )
            .await
            .expect("thread enum error checkout timed out")
            .expect_err("thread enum error must return Err");
            drop(guard);

            assert!(
                matches!(error, GitError::Spawn { ref source, .. } if source.kind() == io::ErrorKind::PermissionDenied),
                "expected Spawn PermissionDenied, got {error}"
            );
            assert!(
                !error.to_string().contains("rollback incomplete"),
                "prompt reap on thread enum error must allow branch rollback: {error}"
            );
            assert!(!branch_ref.exists());
            assert!(
                wt_path.is_dir(),
                "thread enum error rollback must leave external directory intact"
            );
            assert_eq!(std::fs::read(&sentinel).unwrap(), b"external content");
            let handle = child_handle
                .lock()
                .take()
                .expect("attach hook must record child handle");
            assert!(
                wait_handle_dead(&handle, 0),
                "suspended child must already be dead after prompt reap"
            );
        }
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
