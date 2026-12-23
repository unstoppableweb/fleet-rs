//! Bare mirror lifecycle: clone, fetch, default-branch handling.
//!
//! A mirror is `$FLEET_HOME/repos/<project>.git`. Its `refs/heads/` holds only
//! fleet's own branches (`fleet/<slug>`); upstream branches live under
//! `refs/remotes/origin/` so a fetch can never clobber local work.

use std::path::{Path, PathBuf};

use compact_str::CompactString;

use crate::error::GitError;
use crate::reaper::Reaper;
use crate::runner::{GitCall, GitRunner, Priority, RepoGuard};

/// On-disk state of a mirror's [`mirror_keep_path`] sidecar.
#[derive(Debug)]
pub enum KeepState {
    Absent,
    Present,
    Unreadable(std::io::Error),
}

fn sidecar_path(mirror: &Path, ext: &str) -> PathBuf {
    let mut name = mirror.file_name().unwrap_or_default().to_os_string();
    name.push(ext);
    mirror.with_file_name(name)
}

/// Sidecar marker left beside a mirror whose cleanup was aborted.
#[must_use]
pub fn mirror_keep_path(mirror: &Path) -> PathBuf {
    sidecar_path(mirror, ".keep")
}

/// Pre-created marker renamed to [`mirror_keep_path`] during seed cleanup.
#[must_use]
pub fn mirror_guard_path(mirror: &Path) -> PathBuf {
    sidecar_path(mirror, ".guard")
}

/// Inspects [`mirror_keep_path`] without following symlinks.
pub async fn keep_marker_state(mirror: &Path) -> KeepState {
    match tokio::fs::symlink_metadata(mirror_keep_path(mirror)).await {
        Ok(_) => KeepState::Present,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => KeepState::Absent,
        Err(e) => KeepState::Unreadable(e),
    }
}

/// Removes or trashes `mirror` unless its keep marker is present or unreadable.
pub async fn remove_mirror(mirror: &Path, trash: Option<(&Path, &str, &Reaper)>) {
    match keep_marker_state(mirror).await {
        KeepState::Absent => {}
        KeepState::Present => {
            tracing::warn!(mirror = %mirror.display(), "keep marker present; leaving mirror in place");
            return;
        }
        KeepState::Unreadable(e) => {
            tracing::warn!(mirror = %mirror.display(), error = %e, "keep marker unreadable; leaving mirror in place");
            return;
        }
    }
    if let Some((trash_dir, tag, reaper)) = trash {
        if let Err(e) = tokio::fs::create_dir_all(trash_dir).await {
            tracing::warn!(error = %e, "could not create trash dir; mirror left in place");
            return;
        }
        let dest = trash_dir.join(tag);
        match crate::reaper::rename_into_trash(mirror, &dest).await {
            Ok(()) => {
                reaper.enqueue(dest).await;
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && tokio::fs::symlink_metadata(mirror)
                        .await
                        .is_err_and(|c| c.kind() == std::io::ErrorKind::NotFound) => {}
            Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                let path = mirror.to_owned();
                tokio::spawn(remove_mirror_direct(path));
            }
            Err(e) => {
                tracing::warn!(mirror = %mirror.display(), error = %e, "could not trash mirror");
            }
        }
        return;
    }
    remove_mirror_direct(mirror.to_owned()).await;
}

async fn remove_mirror_direct(path: PathBuf) {
    if !matches!(keep_marker_state(&path).await, KeepState::Absent) {
        return;
    }
    let mirror = path.clone();
    match tokio::task::spawn_blocking(move || std::fs::remove_dir_all(&path)).await {
        Ok(Err(e)) if e.kind() != std::io::ErrorKind::NotFound => {
            tracing::warn!(mirror = %mirror.display(), error = %e, "could not remove mirror");
        }
        Err(e) => tracing::warn!(error = %e, "mirror removal task failed"),
        Ok(_) => {}
    }
}

/// `remote.origin.fetch` for a mirror: upstream heads land in
/// `refs/remotes/origin/*`, never in `refs/heads/*`.
pub const MIRROR_REFSPEC: &str = "+refs/heads/*:refs/remotes/origin/*";

/// Result of [`clone_mirror`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloneOutcome {
    /// The source repository's default branch.
    pub default_branch: CompactString,
}

/// Clones `source` (URL or absolute path) as a bare mirror at `mirror`.
///
/// Steps, all under the mirror's mutating lock:
/// 1. `git clone --bare` (keeps the hardlink fast path for local sources;
///    tags are kept so `git describe` works in worktrees), with
///    [`MIRROR_REFSPEC`] and `core.logAllRefUpdates=true` set by the clone
///    itself (bare repos default the latter off, which would leave worktree
///    `logs/HEAD` empty and blind the watcher to commits),
/// 2. read the default branch from the fresh `HEAD` file (no process),
/// 3. move the clone's `refs/heads/*` to `refs/remotes/origin/*` in one
///    `update-ref --stdin` transaction, so the mirror's local namespace is
///    fleet's alone. This replaces a `fetch --prune` that re-negotiated what
///    the clone had just copied.
///
/// Three git processes in all (clone, `for-each-ref`, `update-ref`); each
/// costs a fixed start-up of tens of milliseconds, which is most of what is
/// left once the clone itself is done (`docs/perf/worktrees.md`, "Adding a
/// project").
///
/// A failure removes the partial mirror directory.
pub async fn clone_mirror(
    runner: &GitRunner,
    source: &str,
    mirror: &Path,
) -> Result<CloneOutcome, GitError> {
    if source.starts_with('-') {
        return Err(GitError::InvalidInput(format!(
            "source {source:?} looks like an option"
        )));
    }
    if !mirror.is_absolute() {
        return Err(GitError::InvalidInput(
            "mirror path must be absolute".into(),
        ));
    }
    let guard = runner.lock_repo(mirror).await;
    match keep_marker_state(mirror).await {
        KeepState::Absent => {}
        KeepState::Present => return Err(GitError::PathExists(mirror.to_owned())),
        KeepState::Unreadable(e) => {
            return Err(GitError::io(
                format!("stat {}", mirror_keep_path(mirror).display()),
                e,
            ));
        }
    }
    if tokio::fs::try_exists(mirror)
        .await
        .map_err(|e| GitError::io(format!("stat {}", mirror.display()), e))?
    {
        return Err(GitError::PathExists(mirror.to_owned()));
    }
    if let Some(parent) = mirror.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| GitError::io(format!("create {}", parent.display()), e))?;
    }
    let result = clone_steps(runner, &guard, source, mirror).await;
    if result.is_err() {
        remove_mirror(mirror, None).await;
    }
    result
}

async fn clone_steps(
    runner: &GitRunner,
    guard: &RepoGuard,
    source: &str,
    mirror: &Path,
) -> Result<CloneOutcome, GitError> {
    let p = Priority::Interactive;
    guard
        .run(
            GitCall::new(["clone", "--bare", "--quiet", "-c"])
                .arg(format!("remote.origin.fetch={MIRROR_REFSPEC}"))
                .arg("-c")
                .arg("core.logAllRefUpdates=true")
                .arg("--")
                .arg(source)
                .arg(mirror)
                .priority(p)
                .timeout(runner.config().long_timeout),
        )
        .await?;

    let default_branch = match head_branch(mirror).await {
        Some(branch) => branch,
        // Detached or unreadable: let git say what is wrong.
        None => read_default_branch(runner, mirror, p).await?,
    };
    adopt_clone_heads(guard, mirror).await?;
    Ok(CloneOutcome { default_branch })
}

/// The branch a bare repository's `HEAD` names (`ref: refs/heads/<branch>`),
/// read from the file, or `None` when `HEAD` is detached or unreadable.
async fn head_branch(git_dir: &Path) -> Option<CompactString> {
    let head = tokio::fs::read_to_string(git_dir.join("HEAD")).await.ok()?;
    parse_head_branch(&head).map(CompactString::from)
}

/// `main` from `ref: refs/heads/main\n`.
fn parse_head_branch(head: &str) -> Option<&str> {
    head.trim_end()
        .strip_prefix("ref: refs/heads/")
        .filter(|branch| !branch.is_empty())
}

/// Moves every `refs/heads/<b>` to `refs/remotes/origin/<b>` in one
/// `update-ref --stdin` transaction: the clone's branches become the mirror's
/// remote-tracking refs, and its own `refs/heads/` is left empty.
async fn adopt_clone_heads(guard: &RepoGuard, mirror: &Path) -> Result<(), GitError> {
    let heads = guard
        .run(
            GitCall::new([
                "for-each-ref",
                "--format=%(refname:lstrip=2) %(objectname)",
                "refs/heads",
            ])
            .git_dir(mirror)
            .priority(Priority::Interactive),
        )
        .await?;
    let Some(transaction) = adoption_transaction(&heads.stdout_lossy()) else {
        return Ok(());
    };
    guard
        .run(
            GitCall::new(["update-ref", "--stdin"])
                .git_dir(mirror)
                .stdin(transaction.into_bytes())
                .priority(Priority::Interactive),
        )
        .await?;
    Ok(())
}

/// The `update-ref --stdin` script that points a remote-tracking ref at each
/// `<branch> <oid>` line and deletes the local head. `None` when there are no
/// branches (an empty repository).
///
/// `update` rather than `create`: with `remote.origin.fetch` configured by
/// the clone itself, git (2.50) already maps the heads to
/// `refs/remotes/origin/*` while cloning; another version may not. Setting a
/// ref to the value it has is a no-op, so both come out the same.
fn adoption_transaction(heads: &str) -> Option<String> {
    let mut script = String::new();
    for line in heads.lines() {
        let Some((branch, oid)) = line.rsplit_once(' ') else {
            continue;
        };
        script.extend([
            "update refs/remotes/origin/",
            branch,
            " ",
            oid,
            "\ndelete refs/heads/",
            branch,
            " ",
            oid,
            "\n",
        ]);
    }
    (!script.is_empty()).then_some(script)
}

async fn read_default_branch(
    runner: &GitRunner,
    mirror: &Path,
    priority: Priority,
) -> Result<CompactString, GitError> {
    let out = runner
        .run(
            GitCall::new(["symbolic-ref", "--short", "HEAD"])
                .git_dir(mirror)
                .priority(priority),
        )
        .await?;
    Ok(CompactString::from(out.stdout_trimmed()))
}

/// The mirror's recorded default branch (its `HEAD` symref); no network.
pub async fn default_branch(
    runner: &GitRunner,
    mirror: &Path,
    priority: Priority,
) -> Result<CompactString, GitError> {
    read_default_branch(runner, mirror, priority).await
}

/// The fetch invocation. `gc.auto=0` / `maintenance.auto=false`: fetch must
/// never fork a detached `git maintenance` that outlives the call and our
/// timeout.
fn fetch_call(mirror: &Path, priority: Priority, timeout: std::time::Duration) -> GitCall {
    GitCall::new([
        "-c",
        "gc.auto=0",
        "-c",
        "maintenance.auto=false",
        "fetch",
        "--prune",
        "--quiet",
        "--no-write-fetch-head",
        "origin",
    ])
    .git_dir(mirror)
    .priority(priority)
    .timeout(timeout)
}

/// `git fetch --prune origin` on the mirror. The caller owns scheduling and
/// failure backoff.
///
/// Deliberately does **not** take the mirror's mutating lock: a fetch can run
/// for minutes (`long_timeout`) and would stall every `worktree add` / `prune`
/// queued behind it (the lock is FIFO, so priority classes would not help).
/// It only writes `refs/remotes/origin/*` and objects, which git protects with
/// its own ref and object locking; fleet's own ref writes (`refs/heads/fleet/*`
/// from `worktree add`) touch disjoint refs. Callers must not run two fetches
/// of one mirror at once (the project fetch loop is single-flight per project).
pub async fn fetch(runner: &GitRunner, mirror: &Path, priority: Priority) -> Result<(), GitError> {
    runner
        .run_self_locking(fetch_call(mirror, priority, runner.config().long_timeout))
        .await?;
    Ok(())
}

/// `refs/remotes/origin/<branch>`.
#[must_use]
pub fn remote_ref(branch: &str) -> String {
    format!("refs/remotes/origin/{branch}")
}

/// The ref new worktrees should branch from: `refs/remotes/origin/<branch>`,
/// or `refs/heads/<branch>` when the mirror has no such remote-tracking ref
/// (e.g. before the first fetch, or a source without an `origin`).
pub async fn default_base_ref(
    runner: &GitRunner,
    mirror: &Path,
    default_branch: &str,
    priority: Priority,
) -> Result<String, GitError> {
    for candidate in [
        remote_ref(default_branch),
        format!("refs/heads/{default_branch}"),
    ] {
        let probe = format!("{candidate}^{{commit}}");
        let out = runner
            .run(
                GitCall::new(["rev-parse", "--verify", "--quiet", probe.as_str()])
                    .git_dir(mirror)
                    .priority(priority)
                    .check(false),
            )
            .await?;
        if out.code == 0 {
            return Ok(candidate);
        }
    }
    Err(GitError::BadRef(default_branch.to_owned()))
}

/// Re-reads the remote's default branch (`ls-remote --symref origin HEAD`,
/// network) and repoints the mirror's `HEAD` when it changed. Returns the
/// current default branch.
pub async fn refresh_default_branch(
    runner: &GitRunner,
    mirror: &Path,
    priority: Priority,
) -> Result<CompactString, GitError> {
    let out = runner
        .run(
            GitCall::new(["ls-remote", "--symref", "origin", "HEAD"])
                .git_dir(mirror)
                .priority(priority)
                .timeout(runner.config().long_timeout),
        )
        .await?;
    let remote = parse_ls_remote_symref(&out.stdout_lossy()).map(str::to_owned);
    let current = read_default_branch(runner, mirror, priority).await.ok();
    match remote {
        Some(b) if current.as_deref() != Some(b.as_str()) => {
            let target = format!("refs/heads/{b}");
            runner
                .run_mut(
                    mirror,
                    GitCall::new(["symbolic-ref", "HEAD", target.as_str()])
                        .git_dir(mirror)
                        .priority(priority),
                )
                .await?;
            Ok(CompactString::from(b))
        }
        Some(b) => Ok(CompactString::from(b)),
        None => current.ok_or_else(|| GitError::BadRef("HEAD".into())),
    }
}

/// Extracts `main` from `ref: refs/heads/main\tHEAD`.
fn parse_ls_remote_symref(out: &str) -> Option<&str> {
    out.lines()
        .find_map(|l| l.strip_prefix("ref: refs/heads/"))
        .and_then(|l| l.split('\t').next())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ls_remote_symref() {
        let out = "ref: refs/heads/trunk\tHEAD\nabc123\tHEAD\n";
        assert_eq!(parse_ls_remote_symref(out), Some("trunk"));
        assert_eq!(parse_ls_remote_symref("abc\tHEAD\n"), None);
        assert_eq!(
            parse_ls_remote_symref("ref: refs/heads/feat/x y\tHEAD\n"),
            Some("feat/x y")
        );
    }

    #[test]
    fn head_file_names_the_default_branch() {
        assert_eq!(parse_head_branch("ref: refs/heads/main\n"), Some("main"));
        assert_eq!(
            parse_head_branch("ref: refs/heads/feat/x\r\n"),
            Some("feat/x")
        );
        // Detached, or something that is not a branch: left to git to explain.
        assert_eq!(parse_head_branch("0123abc\n"), None);
        assert_eq!(parse_head_branch("ref: refs/tags/v1\n"), None);
        assert_eq!(parse_head_branch("ref: refs/heads/\n"), None);
        assert_eq!(parse_head_branch(""), None);
    }

    #[test]
    fn clone_heads_become_remote_tracking_refs_in_one_transaction() {
        let heads = "main 1111\nfeature/x 2222\n";
        assert_eq!(
            adoption_transaction(heads).as_deref(),
            Some(
                "update refs/remotes/origin/main 1111\ndelete refs/heads/main 1111\n\
                 update refs/remotes/origin/feature/x 2222\ndelete refs/heads/feature/x 2222\n"
            )
        );
        // An empty repository has no branches to move.
        assert_eq!(adoption_transaction(""), None);
    }

    #[tokio::test]
    async fn remove_mirror_respects_keep_marker() {
        let tmp = tempfile::tempdir().unwrap();
        let mirror = tmp.path().join("p1.git");
        let keep = mirror_keep_path(&mirror);
        std::fs::create_dir_all(&mirror).unwrap();
        std::fs::write(mirror.join("f"), "x").unwrap();
        std::fs::write(&keep, "").unwrap();
        remove_mirror(&mirror, None).await;
        assert!(mirror.join("f").is_file() && keep.is_file());
        std::fs::remove_file(&keep).unwrap();
        remove_mirror(&mirror, None).await;
        assert!(!mirror.exists());
    }
}
