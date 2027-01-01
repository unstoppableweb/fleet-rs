//! Bare mirror lifecycle: clone, fetch, default-branch handling.
//!
//! A mirror is `$FLEET_HOME/repos/<project>.git`. Its `refs/heads/` holds only
//! fleet's own branches (`fleet/<slug>`); upstream branches live under
//! `refs/remotes/origin/` so a fetch can never clobber local work.

use std::path::Path;

use compact_str::CompactString;
use fleet_core::model::{LocalWork, LocalWorkKind};

use crate::error::GitError;
use crate::parse::parse_local_commits;
use crate::runner::{GitCall, GitRunner, Priority, RepoGuard};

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
    let git_source = crate::git_clone_source_arg(source)?;
    let git_mirror = crate::git_path_arg(mirror)?;
    let guard = runner.lock_repo(mirror).await;
    if tokio::fs::try_exists(mirror)
        .await
        .map_err(|e| GitError::io(format!("stat {}", mirror.display()), e))?
    {
        return Err(GitError::PathExists(mirror.to_owned()));
    }
    // `clone_call` starts Git in it.
    tokio::fs::create_dir_all(mirror)
        .await
        .map_err(|e| GitError::io(format!("create {}", mirror.display()), e))?;
    let result = clone_steps(runner, &guard, &git_source, &git_mirror, mirror).await;
    if result.is_err()
        && let Err(e) = tokio::fs::remove_dir_all(mirror).await
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(mirror = %mirror.display(), error = %e, "failed to clean up partial mirror");
    }
    result
}

/// `git clone` of `source` into the new and empty folder `mirror`. Git starts in
/// it, with `.` as the target: what it removes after an error is then always the
/// folder that it began in. Windows ends Git with Fleet, and it does not remove
/// the work folder of a program that still ends: there Git gets the path.
pub(crate) fn clone_call(source: impl Into<std::ffi::OsString>, mirror: &Path) -> GitCall {
    let call = GitCall::new(["clone", "--bare", "--quiet", "-c"])
        .arg(format!("remote.origin.fetch={MIRROR_REFSPEC}"))
        .arg("-c")
        .arg("core.logAllRefUpdates=true")
        .arg("--")
        .arg(source);
    if cfg!(windows) {
        call.arg(mirror)
    } else {
        call.arg(".").cwd(mirror)
    }
}

async fn clone_steps(
    runner: &GitRunner,
    guard: &RepoGuard,
    git_source: &std::ffi::OsStr,
    git_mirror: &Path,
    mirror: &Path,
) -> Result<CloneOutcome, GitError> {
    let p = Priority::Interactive;
    guard
        .run(
            clone_call(git_source, git_mirror)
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

/// What only this mirror has: the commits of branches, tags, the stash and
/// registered worktrees that no branch under `refs/remotes/` can reach, newest
/// first, then files staged in a registered worktree. Reads only; no fetch.
pub async fn local_work(runner: &GitRunner, mirror: &Path) -> Result<Vec<LocalWork>, GitError> {
    let read = |args: &[&str]| {
        let call = GitCall::new(args.iter().copied()).git_dir(mirror);
        // Git before 2.34 skips a broken ref without this.
        let call = call.env("GIT_REF_PARANOIA", "1");
        runner.run(call.priority(Priority::Interactive))
    };
    // One call for every ref. `--all` includes the `HEAD` of each worktree.
    let format = "--format=%H%x00%P%x00%D";
    let log = ["log", "--no-show-signature", "--decorate=full", format];
    let log = read(&[&log[..], &["--all", "--not", "--remotes"]].concat()).await?;
    let limit = runner.config().default_timeout;
    let count = move || parse_local_commits(&log.stdout_lossy(), limit);
    let mut work = tokio::task::spawn_blocking(count)
        .await
        .map_err(|e| GitError::io("read local commits", std::io::Error::other(e)))??;
    let registered = crate::worktree::read_admin_dirs(mirror, true, None).await;
    if !registered
        .map_err(|e| GitError::io("list worktrees", e))?
        .is_empty()
    {
        // The objects of every index that no ref's or `HEAD`'s commit has.
        let edges = "--objects-edge-aggressive";
        let staged = read(&["rev-list", edges, "--indexed-objects", "--not", "--all"]).await?;
        for line in staged.stdout_lossy().lines() {
            if let Some((_, path)) = line.split_once(' ').filter(|(_, path)| !path.is_empty()) {
                work.push(LocalWork {
                    kind: LocalWorkKind::StagedFile,
                    name: path.to_owned(),
                    commits: 0,
                });
            }
        }
    }
    Ok(work)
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
}
