//! Safely reuse a checkout while preserving selected, untracked paths.

use std::ffi::OsString;
use std::path::Path;

use compact_str::CompactString;

use crate::{GitCall, GitError, GitRunner, Priority, RepoGuard};

const QUIT_COMMANDS: &[&[&str]] = &[
    &["rebase", "--quit"],
    &["merge", "--quit"],
    &["cherry-pick", "--quit"],
    &["revert", "--quit"],
    &["bisect", "reset"],
    // A previous task's sparse checkout would make the reused one sparse.
    &["sparse-checkout", "disable"],
];

/// Per-worktree state in the checkout's admin dir that outlives `switch` and
/// `clean`: `git config --worktree` settings and sparse-checkout patterns.
const PER_WORKTREE_STATE: &[&str] = &["config.worktree", "info/sparse-checkout"];

/// Refuses kept paths tracked either by `oid` or by the checkout's index, and
/// submodules in either (a reset does not reset them).
///
/// `keep` contains top-level paths and must include the target directory.
/// Literal, root-anchored pathspecs keep Git's pathspec syntax from broadening
/// a caller-supplied path; both checks ignore case, as the checkout's volume
/// may.
pub async fn preflight_keep(
    runner: &GitRunner,
    mirror: &Path,
    path: &Path,
    oid: &str,
    keep: &[CompactString],
) -> Result<(), GitError> {
    // A case-insensitive volume (the macOS default) gives `Target/x` and
    // `target/x` one directory, so a tracked path that differs from a kept
    // root only in case would still be written into it by the switch. Kept
    // roots are top-level, so the commit's top-level names are enough (and
    // `ls-tree` accepts no `icase` pathspec magic).
    let tree = runner
        .run(
            GitCall::new(["ls-tree", "-z", "--name-only", oid])
                .git_dir(mirror)
                .priority(Priority::Interactive),
        )
        .await?;
    if let Some(root) = tree
        .stdout
        .split(|byte| *byte == 0)
        .find(|name| !name.is_empty() && matches_kept_root(name, keep))
    {
        // Name the first tracked file under it, in the commit's own case.
        let root = String::from_utf8_lossy(root).into_owned();
        let files = runner
            .run(
                GitCall::new([
                    "ls-tree".to_owned(),
                    "-r".to_owned(),
                    "--name-only".to_owned(),
                    "-z".to_owned(),
                    oid.to_owned(),
                    "--".to_owned(),
                    format!(":(top,literal){root}"),
                ])
                .git_dir(mirror)
                .priority(Priority::Interactive),
            )
            .await?;
        let offending = first_nul_record(&files.stdout).unwrap_or(root.as_bytes());
        return Err(tracked_keep_error(offending, "target commit"));
    }

    // Submodules are not reset by `switch`/`clean`: their checkouts would
    // keep the previous task's contents, or fail the final status check after
    // the old row is retired. Refuse them up front.
    if tree
        .stdout
        .split(|byte| *byte == 0)
        .any(|name| name == b".gitmodules")
    {
        return Err(submodule_error(".gitmodules", "target commit"));
    }
    let tree_all = runner
        .run(
            GitCall::new(["ls-tree", "-r", "-z", oid])
                .git_dir(mirror)
                .priority(Priority::Interactive),
        )
        .await?;
    if let Some(link) = first_gitlink(&tree_all.stdout) {
        return Err(submodule_error(
            &String::from_utf8_lossy(link),
            "target commit",
        ));
    }
    let staged = runner
        .run(
            GitCall::new(["ls-files", "-s", "-z"])
                .cwd(path)
                .priority(Priority::Interactive),
        )
        .await?;
    if let Some(link) = first_gitlink(&staged.stdout) {
        return Err(submodule_error(
            &String::from_utf8_lossy(link),
            "checkout index",
        ));
    }
    if tokio::fs::symlink_metadata(path.join(".gitmodules"))
        .await
        .is_ok()
    {
        return Err(submodule_error(".gitmodules", "checkout"));
    }

    let pathspecs = literal_pathspecs(keep);
    let mut index_args = vec![
        OsString::from("ls-files"),
        OsString::from("-z"),
        OsString::from("--"),
    ];
    index_args.extend(pathspecs);
    let index = runner
        .run(
            GitCall::new(index_args)
                .cwd(path)
                .priority(Priority::Interactive),
        )
        .await?;
    if let Some(offending) = first_nul_record(&index.stdout) {
        return Err(tracked_keep_error(offending, "checkout index"));
    }
    Ok(())
}

/// What a reset may delete.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Reset {
    /// Everything: the caller used force.
    Force,
    /// The ignored files of a clean checkout: it was recycled.
    Recycled,
    /// Nothing outside the kept roots: an earlier reset did not end, and nobody
    /// knows who used the checkout since then.
    #[default]
    Again,
}

/// Resets `path` to the existing `branch` under a held mirror [`RepoGuard`],
/// keeping the ignored kept roots. First refuses what `reset` does not allow.
///
/// In-progress Git operations are quit best-effort before switching. The
/// branch is never created or forced, and the final status check rejects any
/// remaining change other than ignored entries inside a kept root.
pub async fn reset_locked(
    runner: &GitRunner,
    guard: &RepoGuard,
    path: &Path,
    branch: &str,
    keep: &[CompactString],
    reset: Reset,
) -> Result<(), GitError> {
    crate::status::check_reset(runner, path, keep, reset).await?;
    for &args in QUIT_COMMANDS {
        // Without force, the check has refused each open operation.
        if reset != Reset::Force && !args.contains(&"sparse-checkout") {
            continue;
        }
        let _ = guard
            .run(
                GitCall::new(args.iter().copied())
                    .cwd(path)
                    .priority(Priority::Interactive)
                    .check(false),
            )
            .await;
    }

    let git_dir = guard
        .run(
            GitCall::new(["rev-parse", "--absolute-git-dir"])
                .cwd(path)
                .priority(Priority::Interactive),
        )
        .await?;
    let git_dir = std::path::PathBuf::from(String::from_utf8_lossy(&git_dir.stdout).trim());
    for name in PER_WORKTREE_STATE {
        match tokio::fs::remove_file(git_dir.join(name)).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(GitError::io("clearing per-worktree git state", e)),
        }
    }

    // Without force Git itself refuses to overwrite a change that is new now. A
    // retry deletes nothing, so an ignored file that is new now stays, too.
    let switch: &[&str] = match reset {
        Reset::Force => &["switch", "--discard-changes", "--", branch],
        Reset::Recycled => &["switch", "--", branch],
        Reset::Again => &["switch", "--no-overwrite-ignore", "--", branch],
    };
    guard
        .run(
            GitCall::new(switch.iter().copied())
                .cwd(path)
                .priority(Priority::Interactive),
        )
        .await?;

    let mut clean_args = vec![OsString::from("clean"), OsString::from("-ffdx")];
    for root in keep {
        let root = root.trim_matches('/');
        // The checks ask the same function, so all agree on what stays.
        if !is_inside_kept_root(root.as_bytes(), keep) {
            continue;
        }
        clean_args.push(OsString::from("-e"));
        let mut pattern = String::from("/");
        for ch in root.chars() {
            if matches!(ch, '*' | '?' | '[' | ']' | '\\' | ' ') {
                pattern.push('\\');
            }
            pattern.push(ch);
        }
        clean_args.push(OsString::from(pattern));
    }
    // The check found nothing to delete: a new file fails the last status.
    if reset != Reset::Again {
        let clean = GitCall::new(clean_args).cwd(path);
        let clean = clean.priority(Priority::Interactive);
        guard.run(clean.timeout(guard.long_timeout())).await?;
    }

    let status = guard
        .run(
            GitCall::new([
                "status",
                "--porcelain=v1",
                "-z",
                "--ignored=matching",
                "--untracked-files=normal",
            ])
            .cwd(path)
            .priority(Priority::Interactive),
        )
        .await?;
    ensure_reset_status(&status.stdout, keep)
}

/// Acquires the mirror lock and resets `path` to the existing `branch`.
pub async fn reset(
    runner: &GitRunner,
    mirror: &Path,
    path: &Path,
    branch: &str,
    keep: &[CompactString],
    reset: Reset,
) -> Result<(), GitError> {
    let guard = runner.lock_repo(mirror).await;
    reset_locked(runner, &guard, path, branch, keep, reset).await
}

/// Creates `branch` at `oid` if it does not already exist.
///
/// This is a separate, non-overwriting `git branch` operation so a collision
/// is reported as [`GitError::BranchExists`] without moving an existing ref.
pub async fn reserve_branch(
    runner: &GitRunner,
    mirror: &Path,
    branch: &str,
    oid: &str,
) -> Result<(), GitError> {
    let guard = runner.lock_repo(mirror).await;
    match guard
        .run(
            GitCall::new(["branch", "--", branch, oid])
                .git_dir(mirror)
                .priority(Priority::Interactive),
        )
        .await
    {
        Err(error)
            if error.stderr().is_some_and(|stderr| {
                stderr.contains("a branch named") && stderr.contains("already exists")
            }) =>
        {
            Err(GitError::BranchExists(branch.to_owned()))
        }
        Err(error) => Err(error),
        Ok(_) => Ok(()),
    }
}

fn literal_pathspecs(keep: &[CompactString]) -> Vec<OsString> {
    keep.iter()
        .map(|root| OsString::from(format!(":(top,literal,icase){root}")))
        .collect()
}

/// Whether a top-level tree name is a kept root's first component, ignoring
/// case (see [`preflight_keep`]).
fn matches_kept_root(name: &[u8], keep: &[CompactString]) -> bool {
    let name = String::from_utf8_lossy(name).to_lowercase();
    keep.iter().any(|root| {
        root.split('/')
            .find(|part| !part.is_empty())
            .is_some_and(|first| first.to_lowercase() == name)
    })
}

fn first_nul_record(bytes: &[u8]) -> Option<&[u8]> {
    bytes
        .split(|byte| *byte == 0)
        .find(|record| !record.is_empty())
}

/// The path of the first gitlink (mode `160000`) in `ls-tree -r -z` or
/// `ls-files -s [-v] -z` output: `[<tag> ]<mode> <rest>\t<path>` records.
fn first_gitlink(records: &[u8]) -> Option<&[u8]> {
    gitlinks(records).next()
}

pub(crate) fn gitlinks(records: &[u8]) -> impl Iterator<Item = &[u8]> {
    records
        .split(|byte| *byte == 0)
        .filter(|record| record.split(|b| *b == b' ').take(2).any(|f| f == b"160000"))
        .filter_map(|record| {
            let tab = record.iter().position(|byte| *byte == b'\t')?;
            Some(&record[tab + 1..])
        })
}

pub(crate) fn submodule_error(path: &str, source: &str) -> GitError {
    GitError::InvalidInput(format!(
        "worktree reuse does not support submodules ({path} in the {source}); create a new \
         worktree instead"
    ))
}

fn tracked_keep_error(path: &[u8], source: &str) -> GitError {
    GitError::InvalidInput(format!(
        "kept path {} is tracked by {source}",
        String::from_utf8_lossy(path)
    ))
}

fn ensure_reset_status(status: &[u8], keep: &[CompactString]) -> Result<(), GitError> {
    for record in status
        .split(|byte| *byte == 0)
        .filter(|record| !record.is_empty())
    {
        // A kept root survives `clean` by design whether or not the project
        // ignores it: a repository that never listed `target/` in
        // `.gitignore` reports it untracked (`??`), not ignored (`!!`).
        if record.len() >= 3 && (record.starts_with(b"!! ") || record.starts_with(b"?? ")) {
            let path = &record[3..];
            if is_inside_kept_root(path, keep) {
                continue;
            }
            if record.starts_with(b"!! ") {
                return Err(GitError::InvalidInput(format!(
                    "reset left ignored path {} outside kept roots",
                    String::from_utf8_lossy(path)
                )));
            }
        }

        let path = record.get(3..).unwrap_or(record);
        return Err(GitError::InvalidInput(format!(
            "reset left changed path {}",
            String::from_utf8_lossy(path)
        )));
    }
    Ok(())
}

pub(crate) fn is_inside_kept_root(path: &[u8], keep: &[CompactString]) -> bool {
    let path = path.strip_suffix(b"/").unwrap_or(path);
    keep.iter().any(|root| {
        let root = root
            .as_bytes()
            .strip_suffix(b"/")
            .unwrap_or(root.as_bytes());
        !root.is_empty()
            && (path == root || (path.starts_with(root) && path.get(root.len()) == Some(&b'/')))
    })
}
