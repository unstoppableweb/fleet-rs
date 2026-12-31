//! Worktree lifecycle against a bare mirror: add, list, fast crash-resumable
//! removal, and mapping between admin directories and checkout paths.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use compact_str::CompactString;

use crate::error::GitError;
use crate::parse::{WorktreeEntry, parse_worktree_list, path_from_bytes};
use crate::reaper::{DirectoryPin, remove_dir_all_repairing};
use crate::runner::{GitCall, GitRunner, Priority, RepoGuard, RunCleanup};

// ---------------------------------------------------------------------------
// add
// ---------------------------------------------------------------------------

/// Creates `branch` at `base_ref` and checks it out at `path`:
/// `git branch <branch> <base_ref>`, then `git worktree add <path> <branch>`.
///
/// Refuses an existing `path`. If git's exit is unconfirmed after 500 ms,
/// rollback stops before it can race a live checkout. Otherwise, on failure
/// rollback removes the unused branch it created, and the partial checkout and
/// its registration if Git linked them to each other. A folder without that
/// link stays, and the error names it. Cancellation runs asynchronously under
/// the repository lock. Missing initialization debris is recovered on retry.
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
    let git_path = crate::git_path_arg(path)?;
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
                .arg(&git_path)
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
                if recover_missing(guard, mirror, path, path).await? {
                    return Ok(true);
                }
                if matches!(result, Err(GitError::BranchInUse(_))) {
                    for entry in list_entries(guard, mirror, priority)
                        .await?
                        .iter()
                        .filter(|e| e.branch_short() == Some(branch))
                    {
                        if recover_missing(guard, mirror, &entry.path, path).await? {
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
            let unproven = run_cleanup.may_have_started
                && may_leave_checkout(&error)
                && !remove_partial_checkout(guard, mirror, path).await?;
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
            if unproven {
                return Err(GitError::io(
                    "kept",
                    io::Error::other("nothing proves that Fleet made it"),
                ));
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

/// Clears the registration of the missing checkout at `path` if nothing is
/// lost with it. `near` is the path that the new checkout takes.
async fn recover_missing(
    guard: &RepoGuard,
    mirror: &Path,
    path: &Path,
    near: &Path,
) -> Result<bool, GitError> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => return Ok(false),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(GitError::io("stat missing checkout", e)),
    }
    let Some(_admin) = admin_for_path(mirror, path)
        .await
        .map_err(|e| GitError::io("find stale registration", e))?
    else {
        return Ok(false);
    };
    let why = if has_deliberate_lock(mirror, path).await? {
        LOCKED
    } else {
        match Registration::missing(guard, mirror, path, near).await {
            Ok(admin) => {
                if admin.clear_missing(guard).await {
                    return Ok(true);
                }
                UNVERIFIED
            }
            Err(why) => why,
        }
    };
    Err(GitError::MissingCheckout {
        mirror: mirror.to_owned(),
        path: path.to_owned(),
        why,
    })
}

/// Whether somebody locked it: any lock but the one of an add that never ended.
/// It only gives a refusal its words; `Registration::read` decides.
async fn has_deliberate_lock(mirror: &Path, path: &Path) -> Result<bool, GitError> {
    let Some(admin) = admin_for_path(mirror, path)
        .await
        .map_err(|e| GitError::io("find worktree registration", e))?
    else {
        return Ok(false);
    };
    let index = admin_dir(mirror, &admin).join("index");
    match tokio::fs::read_to_string(admin_dir(mirror, &admin).join("locked")).await {
        Ok(reason) => Ok(reason.trim() != "initializing" || !is_missing(&index)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(GitError::io("read worktree lock before rollback", e)),
    }
}

/// Whether Git never ended the add of this registration: its own lock is there,
/// and no index, which Git writes when the folder is full.
pub async fn add_unfinished(mirror: &Path, admin: &str) -> io::Result<bool> {
    let dir = admin_dir(mirror, admin);
    match tokio::fs::read_to_string(dir.join("locked")).await {
        Ok(reason) => Ok(reason.trim() == "initializing" && is_missing(&dir.join("index"))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Deletes what a failed `worktree add` left at `path`, and its registration.
/// Git refuses a path that is already registered, and it links the folder it
/// makes to a new registration before it fills it. So that link proves that the
/// add made the folder, while Git's lock is there. `false`: something is kept.
async fn remove_partial_checkout(
    guard: &RepoGuard,
    mirror: &Path,
    path: &Path,
) -> Result<bool, GitError> {
    let missing = tokio::fs::symlink_metadata(path)
        .await
        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound);
    let cleared = if missing {
        match Registration::missing(guard, mirror, path, path).await {
            Ok(admin) if admin.initializing => admin.clear_missing(guard).await,
            _ => matches!(admin_for_path(mirror, path).await, Ok(None)),
        }
    } else {
        let (repo, target) = (mirror.to_owned(), path.to_owned());
        let removed = tokio::task::spawn_blocking(move || {
            let pin = DirectoryPin::read(&target).ok();
            let admin = Registration::prove(&repo, &target, Way::Create(&target));
            let Some((pin, admin)) = pin.zip(admin) else {
                return Ok(None);
            };
            crate::reaper::delete_pinned(&target, &pin).map(|()| Some(admin))
        })
        .await
        .map_err(|e| GitError::io("remove partial checkout task", io::Error::other(e)))?
        .map_err(|e| GitError::io("remove partial checkout", e))?;
        let Some(admin) = removed else {
            return Ok(false);
        };
        admin.clear_missing(guard).await
    };
    if !cleared {
        tracing::warn!(path = %path.display(), "could not verify or clear registration");
    }
    Ok(cleared)
}

/// Whether a failed `worktree add` may have left a directory or an admin
/// entry behind. Git validates branch/ref/path conflicts up front, so those
/// classes cannot.
fn may_leave_checkout(err: &GitError) -> bool {
    !recoverable_collision(Some(err))
        && !matches!(
            err,
            GitError::BranchExists(_)
                | GitError::BadRef(_)
                | GitError::InvalidInput(_)
                | GitError::MissingCheckout { .. }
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
// list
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
    move_checkout(path, trash_dir, &mut false, None).await
}

type TrashResult = Result<Option<PathBuf>, GitError>;

async fn move_checkout(
    path: &Path,
    trash_dir: &Path,
    deleted: &mut bool,
    check: Option<(&GitRunner, DirectoryPin)>,
) -> TrashResult {
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(GitError::InvalidInput(format!(
            "worktree path must be absolute: {}",
            path.display()
        )));
    }
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => {}
        Err(e) if check.is_none() && e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(GitError::io(format!("stat {}", path.display()), e)),
    }
    if let Some((_, pin)) = &check
        && !DirectoryPin::open(path)
            .await
            .is_ok_and(|now| now.handle == pin.handle)
    {
        return Err(GitError::InvalidInput("checkout directory changed".into()));
    }
    if !is_linked_worktree(path).await {
        if check.is_some() {
            return Err(GitError::RemovalRefused(
                "could not verify checkout link".into(),
            ));
        }
        return Err(GitError::InvalidInput(format!(
            "{} is not a linked git worktree; refusing to remove it",
            path.display()
        )));
    }
    move_path(path, trash_dir, deleted, check).await
}

/// Moves the directory at `path` into `trash_dir` with one atomic `rename`,
/// without checking that it is a linked worktree. Only for directories the
/// caller can vouch for (e.g. leftovers of a failed create inside the
/// directory fleet allocated for it). Same return contract as
/// [`trash_checkout`].
pub async fn trash_path(path: &Path, trash_dir: &Path) -> Result<Option<PathBuf>, GitError> {
    trash_path_with_deletion(path, trash_dir, &mut false).await
}

/// Like [`trash_path`], setting `deleted` on confirmed in-place deletion.
pub async fn trash_path_with_deletion(
    path: &Path,
    trash_dir: &Path,
    deleted: &mut bool,
) -> TrashResult {
    move_path(path, trash_dir, deleted, None).await
}

async fn last_removal_check(
    runner: &GitRunner,
    path: &Path,
    admin: &Path,
    keep: &[CompactString],
) -> Result<(), GitError> {
    crate::status::refuse_ignored_files(runner, path, keep).await?;
    let (status, names, links) = crate::status::status_for_removal(runner, path)
        .await
        .map_err(|e| match e {
            GitError::RemovalRefused(_) => e,
            _ => GitError::RemovalRefused("could not read git status".into()),
        })?;
    if status.is_dirty() {
        return Err(GitError::RemovalRefused(format!(
            "uncommitted changes: {names:?}"
        )));
    }
    // Last, and no Git call from here to the move: such a call can wait for a free slot.
    crate::status::submodule_data(links, admin).await
}

async fn move_path(
    path: &Path,
    trash_dir: &Path,
    deleted: &mut bool,
    check: Option<(&GitRunner, DirectoryPin)>,
) -> TrashResult {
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
    let pin = if let Some((runner, pin)) = check {
        let admin = pin
            .worktree_admin()
            .ok_or_else(|| GitError::RemovalRefused("missing registration".into()))?;
        last_removal_check(runner, path, admin, &pin.keep).await?;
        Some(pin)
    } else {
        None
    };
    match rename_for_trash(path, &dest, pin.clone()).await {
        Ok(()) => Ok(Some(dest)),
        Err(e) if pin.is_none() && e.kind() == io::ErrorKind::NotFound => {
            match tokio::fs::symlink_metadata(path).await {
                Err(check) if check.kind() == io::ErrorKind::NotFound => Ok(None),
                _ => Err(GitError::io("move checkout to trash", e)),
            }
        }
        Err(e) if e.kind() == io::ErrorKind::CrossesDevices => {
            tracing::warn!(path = %path.display(), "trash is on another filesystem; deleting in place");
            let target = path.to_owned();
            *deleted = tokio::task::spawn_blocking(move || delete_checkout(&target, pin))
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
    pub checkout_removed: bool,
    pub registration_cleared: bool,
}

fn delete_checkout(path: &Path, expected: Option<DirectoryPin>) -> io::Result<bool> {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt as _;
    let checked = expected.is_some();
    let pin = if let Some(pin) = expected {
        crate::reaper::delete_pinned(path, &pin)?;
        Some(pin.handle)
    } else {
        let pin = same_file::Handle::from_path(path).ok();
        remove_dir_all_repairing(path)?;
        pin.map(std::sync::Arc::new)
    };
    #[cfg(unix)]
    let links = pin.and_then(|dir| dir.as_file().metadata().ok().map(|meta| meta.nlink()));
    #[cfg(windows)]
    let links =
        pin.and_then(|dir| Some(fleet_core::win_fs::file_identity(dir.as_file()).ok()?.links));
    if checked && links != Some(0) {
        return Err(io::Error::other("could not confirm checkout deletion"));
    }
    Ok(links == Some(0))
}

const UNVERIFIED: &str = "its registration could not be verified";
const UNCHECKED: &str = "could not check it";
/// Git refuses to remove a locked registration.
pub const LOCKED: &str = "it is locked: ask who locked it";

/// The disk of the directory at `path`, if that directory can be read.
fn disk(path: &Path) -> Option<u64> {
    std::fs::read_dir(path).ok()?;
    #[cfg(unix)]
    let id = std::os::unix::fs::MetadataExt::dev(&path.metadata().ok()?);
    #[cfg(windows)]
    let id = open_windows_entry(path)
        .and_then(|dir| fleet_core::win_fs::file_identity(&dir)?.stable_id())
        .ok()?
        .0;
    Some(id)
}

/// Whether the Git links of the registration at `admin` and of the checkout at
/// `path` are absolute. A missing checkout has no link.
#[must_use]
pub fn absolute_links(admin: &Path, path: &Path) -> bool {
    use crate::attach::{read_gitdir, read_small_file};
    read_small_file(&admin.join("gitdir")).is_some_and(|raw| path_from_bytes(&raw).is_absolute())
        && (is_missing(path)
            || read_gitdir(&path.join(".git")).is_some_and(|raw| Path::new(&raw).is_absolute()))
}

fn is_missing(path: &Path) -> bool {
    path.symlink_metadata()
        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
}

/// Whether anything but folders is below `dir`. Git leaves empty folders in
/// `refs` after a bisect or a rebase.
fn holds_file(dir: &Path) -> io::Result<bool> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() || holds_file(&entry.path())? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Who reads a registration to delete something. `Create` is the create of the
/// checkout at this path, its rollback, its recovery and its reattach.
#[derive(Clone, Copy, PartialEq)]
enum Way<'a> {
    Removal,
    Create(&'a Path),
}

type Ended = Result<bool, &'static str>;

#[derive(Debug, PartialEq)]
struct Registration {
    initializing: bool,
    dir: PathBuf,
    pin: DirectoryPin,
    backlink: Vec<u8>,
}

impl Registration {
    /// The one decision what may be deleted. A create needs absolute links, and
    /// `initializing` means Git's own lock and no index, which Git writes last:
    /// the add never ended. Each other lock keeps all.
    fn read(dir: PathBuf, way: Way<'_>) -> Option<Self> {
        let reverse = dir.join("gitdir");
        let lock = dir.join("locked");
        let allowed = match lock.symlink_metadata() {
            Err(e) => e.kind() == io::ErrorKind::NotFound,
            Ok(meta) => {
                way != Way::Removal
                    && is_missing(&dir.join("index"))
                    && meta.is_file()
                    && crate::attach::read_small_file(&lock)?.trim_ascii() == b"initializing"
            }
        };
        if dir.canonicalize().ok()? != dir
            || !reverse.symlink_metadata().ok()?.is_file()
            || !allowed
        {
            return None;
        }
        let pin = DirectoryPin::read(&dir).ok()?;
        let backlink = crate::attach::read_small_file(&reverse)?;
        if matches!(way, Way::Create(path) if !absolute_links(&dir, path)) {
            return None;
        }
        Some(Self {
            initializing: lock.symlink_metadata().is_ok(),
            dir,
            pin,
            backlink,
        })
    }

    /// The registration of the missing checkout at `path`, if nothing is lost
    /// with it; otherwise what keeps it. `near` is a path beside the other
    /// worktrees of the project.
    async fn missing(
        guard: &RepoGuard,
        mirror: &Path,
        path: &Path,
        near: &Path,
    ) -> Result<Self, &'static str> {
        let found = Self::find_missing(mirror, path, near).await;
        let (ended, admin) = found.ok_or(UNVERIFIED)?;
        if !ended? {
            return Ok(admin);
        }
        let git = |args: &'static str| {
            let call = GitCall::new(args.split(' ')).git_dir(&admin.dir);
            guard.run(call.priority(Priority::Interactive))
        };
        let staged = "diff-index --cached --quiet --ignore-submodules=none HEAD";
        match git(staged).await {
            Err(e) if e.exit_code() == Some(1) => return Err("it has staged files"),
            checked => checked.map_err(|_| UNCHECKED)?,
        };
        let lone = git("rev-list --max-count=1 HEAD --not --branches --remotes").await;
        if !lone.map_err(|_| UNCHECKED)?.stdout.is_empty() {
            return Err("its commits are on no branch");
        }
        Ok(admin)
    }

    /// `false` for an add that never ended. `true` if it ended, nothing is in
    /// progress, and the disk of the missing folder is there. A file that Fleet
    /// does not know is only named.
    fn check_ended(&self, path: &Path, near: &Path) -> Ended {
        if self.initializing {
            return Ok(false);
        }
        let parent = path.parent().and_then(disk);
        if parent.is_none() || parent != near.parent().and_then(disk) {
            return Err("its disk may not be connected");
        }
        // Submodules have their own repositories in `modules`.
        let mut blocks = vec!["index.lock", "modules"];
        blocks.extend(crate::status::OPEN_OPERATIONS.map(|(name, _)| name));
        let settled =
            "COMMIT_EDITMSG FETCH_HEAD HEAD MERGE_RR ORIG_HEAD commondir gitdir index logs refs";
        for entry in std::fs::read_dir(&self.dir).map_err(|_| UNCHECKED)? {
            let name = entry.map_err(|_| UNCHECKED)?.file_name();
            if blocks.iter().any(|block| name == *block) {
                return Err("it holds an open Git operation or submodules");
            }
            if !settled.split(' ').any(|known| name == known) {
                tracing::warn!(path = %path.display(), ?name, "unknown file in a Git registration");
            }
        }
        // Git before 2.44 makes no such folder.
        let refs = self.dir.join("refs");
        if !is_missing(&refs) && holds_file(&refs).map_err(|_| UNCHECKED)? {
            return Err("it has refs of its own");
        }
        Ok(true)
    }

    async fn find_missing(mirror: &Path, path: &Path, near: &Path) -> Option<(Ended, Self)> {
        if tokio::fs::symlink_metadata(path).await.err()?.kind() != io::ErrorKind::NotFound {
            return None;
        }
        let target = admin_for_path(mirror, path).await.ok()??;
        for (name, checkout) in list_admin_dirs(mirror).await.ok()? {
            if name != target && same_path(&checkout, path).await {
                return None;
            }
        }
        let dir = admin_dir(&tokio::fs::canonicalize(mirror).await.ok()?, &target);
        let (checkout, near) = (path.to_owned(), near.to_owned());
        let read = move || {
            let admin = Self::read(dir, Way::Create(&checkout))?;
            Some((admin.check_ended(&checkout, &near), admin))
        };
        let (ended, admin) = tokio::task::spawn_blocking(read).await.ok()??;
        let back = path_from_bytes(admin.backlink.trim_ascii_end());
        let same = same_path(&back, &path.join(".git")).await;
        same.then_some((ended, admin))
    }

    async fn clear_missing(self, _guard: &RepoGuard) -> bool {
        tokio::task::spawn_blocking(move || {
            let path = gitdir_to_checkout(&self.backlink)?;
            if Self::read(self.dir.clone(), Way::Create(&path))? != self || !is_missing(&path) {
                return None;
            }
            crate::reaper::delete_pinned(&self.dir, &self.pin).ok()
        })
        .await
        .is_ok_and(|result| result.is_some())
    }

    /// The registration that Git linked to the folder at `path`, both ways.
    fn prove(mirror: &Path, path: &Path, way: Way<'_>) -> Option<Self> {
        let dotgit = path.join(".git");
        let crate::attach::CheckoutLink::GitDir(dir) = crate::attach::resolve_link(path) else {
            return None;
        };
        if !path.symlink_metadata().ok()?.is_dir()
            || !dotgit.symlink_metadata().ok()?.is_file()
            || dir.parent()? != mirror.canonicalize().ok()?.join("worktrees")
        {
            return None;
        }
        let admin = Self::read(dir, way).filter(|a| a.initializing == (way != Way::Removal))?;
        let back = std::str::from_utf8(&admin.backlink).ok()?.trim_end();
        (admin.dir.join(back).canonicalize().ok()? == dotgit.canonicalize().ok()?).then_some(admin)
    }
}

/// Trash the checkout and only its proven, unlocked registration.
pub async fn remove(
    runner: &GitRunner,
    mirror: &Path,
    path: &Path,
    trash_dir: &Path,
    _priority: Priority,
) -> Result<Removal, GitError> {
    remove_checked(runner, mirror, path, trash_dir, None).await
}

pub async fn remove_checked(
    runner: &GitRunner,
    mirror: &Path,
    path: &Path,
    trash_dir: &Path,
    pin: Option<DirectoryPin>,
) -> Result<Removal, GitError> {
    let _guard = runner.lock_repo(mirror).await;
    let (repo, checkout) = (mirror.to_owned(), path.to_owned());
    let proof =
        tokio::task::spawn_blocking(move || Registration::prove(&repo, &checkout, Way::Removal));
    let admin = proof.await.ok().flatten();
    let reaper = crate::Reaper::shared_async(trash_dir, 2).await;
    let mut deleted = false;
    let check = pin.map(|pin| (runner, pin));
    let trashed = move_checkout(path, trash_dir, &mut deleted, check).await?;
    let checkout_removed = trashed.is_some() || deleted;
    let mut registration_cleared = false;
    if checkout_removed {
        let verified = tokio::task::spawn_blocking(move || {
            let admin = admin?;
            (Registration::read(admin.dir.clone(), Way::Removal)? == admin).then_some(admin)
        });
        if let Ok(Some(admin)) = verified.await
            && let dest = trash_dir.join(unique_trash_name(&admin.dir))
            && rename_for_trash(&admin.dir, &dest, Some(admin.pin))
                .await
                .is_ok()
        {
            registration_cleared = true;
            reaper.enqueue(dest).await;
        } else {
            tracing::warn!(path = %path.display(), "left worktree registration in place");
        }
    }
    Ok(Removal {
        trashed,
        checkout_removed,
        registration_cleared,
    })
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
    let admin = admin_dir(mirror, name);
    match crate::attach::read_git_file(admin.join("gitdir")).await {
        Ok(bytes) => match gitdir_to_checkout(&bytes) {
            Some(path) if path.is_relative() => {
                let mut checkout = tokio::fs::canonicalize(admin).await?;
                for part in path.components() {
                    if part == std::path::Component::ParentDir {
                        checkout.pop();
                    } else {
                        checkout.push(part);
                    }
                }
                Ok(Some(checkout))
            }
            path => Ok(path),
        },
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(None)
        }
        Err(e) => {
            let error = format!("registration {name}: {e}");
            Err(io::Error::new(e.kind(), error))
        }
    }
}

fn gitdir_to_checkout(bytes: &[u8]) -> Option<PathBuf> {
    let line = bytes.split(|&b| b == b'\n').next()?;
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let git_file = path_from_bytes(line);
    git_file.parent().map(Path::to_owned)
}

async fn rename_for_trash(src: &Path, dst: &Path, pin: Option<DirectoryPin>) -> io::Result<()> {
    #[cfg(not(windows))]
    {
        crate::reaper::rename_checked(src, dst, pin).await
    }
    #[cfg(windows)]
    {
        const ERROR_SHARING_VIOLATION: i32 = 32;
        const ERROR_ACCESS_DENIED: i32 = 5;
        for attempt in 0..10 {
            match crate::reaper::rename_checked(src, dst, pin.clone()).await {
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
    read_admin_dirs(mirror, false, None).await
}

/// For indexing only: keep readable registrations and record the first read error.
pub async fn discover_admin_dirs(
    mirror: &Path,
    skipped: &mut Option<String>,
    warn: bool,
) -> io::Result<Vec<(CompactString, PathBuf)>> {
    read_admin_dirs(mirror, false, Some((skipped, warn))).await
}

/// [`list_admin_dirs`]; `strict` fails on a registration that names no
/// checkout. Git and the other callers leave it out.
pub(crate) async fn read_admin_dirs(
    mirror: &Path,
    strict: bool,
    mut skipped: Option<(&mut Option<String>, bool)>,
) -> io::Result<Vec<(CompactString, PathBuf)>> {
    let mut dir = match tokio::fs::read_dir(mirror.join("worktrees")).await {
        Ok(d) => d,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    while let Some(entry) = dir.next_entry().await? {
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = path_for_admin(mirror, &name).await;
        if !strict && let (Err(error), Some((first, warn))) = (&path, skipped.as_mut()) {
            if *warn {
                tracing::warn!(?mirror, ?name, ?error, "skipping unreadable registration");
            } else {
                tracing::debug!(?mirror, ?name, ?error, "skipping unreadable registration");
            }
            first.get_or_insert_with(|| format!("cannot list worktree admin directories: {error}"));
            continue;
        }
        if let Some(path) = path? {
            out.push((CompactString::from(name), path));
        } else if strict && entry.file_type().await?.is_dir() {
            let why = format!("registration {name} has no readable gitdir");
            return Err(io::Error::other(why));
        }
    }
    out.sort_unstable();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn partial_registration_discovery_is_only_for_indexing() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        #[cfg(windows)]
        let root = crate::strip_verbatim_path(&root);
        let mirror = root.join("mirror");
        let checkout = root.join("good");
        let admin = admin_dir(&mirror, "good");
        std::fs::create_dir_all(&admin)?;
        std::fs::write(
            admin.join("gitdir"),
            format!("{}/.git\n", checkout.display()),
        )?;
        std::fs::write(admin.join("locked"), "initializing")?;
        let missing = || Registration::find_missing(&mirror, &checkout, &checkout);
        assert!(missing().await.is_some());

        std::fs::create_dir_all(admin_dir(&mirror, "other").join("gitdir"))?;
        let mut skipped = None;
        let entries = discover_admin_dirs(&mirror, &mut skipped, true).await?;
        assert_eq!(entries, [(CompactString::from("good"), checkout.clone())]);
        assert!(skipped.is_some_and(|reason| reason.contains("other")));
        assert!(admin_for_path(&mirror, &root.join("other")).await.is_err());
        assert!(list_admin_dirs(&mirror).await.is_err());
        assert!(read_admin_dirs(&mirror, true, None).await.is_err());
        assert!(missing().await.is_none());

        let other = admin_dir(&mirror, "other").join("gitdir");
        std::fs::rename(&other, root.join("blocked"))?;
        assert_eq!(path_for_admin(&mirror, "other").await?, None);
        let target = root.join("other");
        let oversized = format!("{}/.git\n{}", target.display(), "\n".repeat(4096));
        std::fs::write(other, oversized)?;
        assert!(missing().await.is_none());
        assert!(path_for_admin(&mirror, "other").await.is_err());
        assert!(admin_for_path(&mirror, &target).await.is_err());
        assert!(list_admin_dirs(&mirror).await.is_err());
        assert!(read_admin_dirs(&mirror, true, None).await.is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn relative_registration_uses_real_admin_root_not_checkout_target() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let alias = root.join("alias");
        std::os::unix::fs::symlink(&root, &alias)?;
        let mirror = alias.join("mirror");
        let admin = admin_dir(&mirror, "wt");
        std::fs::create_dir_all(&admin)?;
        let checkout = root.join("wt");
        std::os::unix::fs::symlink(root.join("elsewhere"), &checkout)?;
        std::fs::write(admin.join("gitdir"), "../../../wt/.git\n")?;
        let name = admin_for_path(&mirror, &checkout).await?;
        assert_eq!(name.as_deref(), Some("wt"));
        let expected = [(CompactString::from("wt"), checkout)];
        assert_eq!(list_admin_dirs(&mirror).await?, expected);
        Ok(())
    }

    /// Only the rest of an add that never ended goes, between absolute links.
    #[tokio::test]
    async fn only_a_proved_rest_is_deleted() {
        let runner = GitRunner::new(crate::runner::RunnerConfig::default());
        for row in 0..256_usize {
            let lock = ["initializing", "portable disk", "", ""][row >> 6];
            let [rollback, same, there, back, link, index] =
                [0, 1, 2, 3, 4, 5].map(|bit| row & (1 << bit) != 0);
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().canonicalize().unwrap();
            #[cfg(windows)]
            let root = crate::strip_verbatim_path(&root);
            let (mirror, path, new) = (root.join("p.git"), root.join("rest"), root.join("new"));
            let admin = admin_dir(&mirror, "rest");
            let up = [Path::new("../../../rest"), &path][usize::from(back)].display();
            let down = [Path::new("../p.git/worktrees/rest"), &admin][usize::from(link)].display();
            std::fs::create_dir_all(&admin).unwrap();
            std::fs::write(admin.join("gitdir"), format!("{up}/.git\n")).unwrap();
            if !lock.is_empty() {
                std::fs::write(admin.join("locked"), lock).unwrap();
            }
            if index {
                std::fs::write(admin.join("index"), "").unwrap();
            }
            if there {
                std::fs::create_dir(&path).unwrap();
                std::fs::write(path.join(".git"), format!("gitdir: {down}\n")).unwrap();
            }
            let guard = runner.lock_repo(&mirror).await;
            let deleted = if rollback {
                remove_partial_checkout(&guard, &mirror, &path).await
            } else {
                recover_missing(&guard, &mirror, &path, [&new, &path][usize::from(same)]).await
            };
            let rest = back && (link || !there) && lock == "initializing" && !index;
            let expected = rest && (rollback || !there);
            assert_eq!(deleted.unwrap_or(false), expected, "{row:#b}");
            assert_eq!(admin.exists(), !expected, "{row:#b}");
            assert_eq!(path.join(".git").exists(), there && !expected, "{row:#b}");
        }
    }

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
