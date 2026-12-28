//! Status primitives: one worktree's status, one mirror's branch tracking,
//! and a single-flight scheduler that drains dirty worktrees through the
//! [`GitRunner`] with bounded concurrency.

use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::hash::Hash;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use compact_str::CompactString;
use fleet_core::Timestamp;
use fleet_core::model::{DiffStats, LineDelta, WorktreeStatus};
use parking_lot::Mutex;
use tokio::sync::{Notify, mpsc};

use crate::diffstat::{
    CommittedCache, DiffBase, DiffCache, DiffInputs, UncommittedCache, parse_shortstat,
};
use crate::error::GitError;
use crate::parse::{
    TRACKING_FORMAT, Tracking, parse_status_v2, parse_tracking, path_from_bytes, status_paths,
};
use crate::reuse::{Reset, gitlinks, is_inside_kept_root, submodule_error};
use crate::runner::{GitCall, GitRunner, Priority, STDERR_CAP};
use crate::untracked::{MAX_UNTRACKED_LISTING_BYTES, count_untracked, fingerprint};

/// Per-key lookup used by diff-aware [`StatusScheduler`] instances.
pub type DiffInputsProvider<K> = Arc<dyn Fn(&K) -> Option<DiffInputs> + Send + Sync>;

/// Computes the git status of one worktree (read-only, no index writes).
///
/// Runs `git status --porcelain=v2 --branch -z --untracked-files=normal
/// --no-renames` with `GIT_OPTIONAL_LOCKS=0`.
///
/// Repository discovery is fenced with `GIT_CEILING_DIRECTORIES` set to the
/// worktree's parent: if `worktree` is not itself a checkout (deleted `.git`,
/// leftovers of a failed create), git must fail rather than walk up into an
/// unrelated enclosing repository (a dotfiles repo in `~`) and report *its*
/// status. `worktree` should be a real (canonical) path, as git compares
/// ceilings textually against the process's real cwd.
///
/// `observed_at` is the time the scan *started*: the result reflects the
/// repository at least as of then, so a file whose mtime is older than
/// `observed_at` cannot have changed unseen (see the daemon's status snapshot).
pub async fn status(
    runner: &GitRunner,
    worktree: &Path,
    priority: Priority,
) -> Result<WorktreeStatus, GitError> {
    status_snapshot(runner, worktree, priority, &[])
        .await
        .map(|(status, ..)| status)
}

/// Status arguments of a check before a deletion.
const REMOVAL: &[&str] = &["--ignore-submodules=none"];

/// The status that decides whether a checkout may be removed or reused.
/// Refuses a clean one whose detached `HEAD` has commits that no ref has. Also
/// names changed paths, and the submodule folders for [`submodule_data`].
pub async fn status_for_removal(
    git: &GitRunner,
    path: &Path,
) -> Result<(WorktreeStatus, Vec<PathBuf>, Vec<PathBuf>), GitError> {
    let (status, raw, links) = status_snapshot(git, path, Priority::Interactive, REMOVAL).await?;
    let mut paths = status_paths(&raw)?.paths;
    paths.truncate(5);
    if status.branch.is_none() && !status.is_dirty() {
        refuse_unnamed_commits(git, path).await?;
    }
    Ok((status, paths, links))
}

/// Refuses when a file that Git ignores lies directly in the checkout: a note or
/// a record, for example. No status before a deletion names it. Folders, links,
/// `.DS_Store` and the `keep` paths do not count.
pub async fn refuse_ignored_files(
    git: &GitRunner,
    path: &Path,
    keep: &[CompactString],
) -> Result<(), GitError> {
    let failed = |why: String| {
        GitError::RemovalRefused(format!("could not look for files that Git ignores: {why}"))
    };
    let root = path.to_owned();
    let files = tokio::task::spawn_blocking(move || {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            if entry.file_type()?.is_file() && name != ".git" && name != ".DS_Store" {
                // Git reads a name that starts with `:` as a pattern.
                files.extend_from_slice(b"./");
                files.extend_from_slice(name.as_encoded_bytes());
                files.push(0);
            }
        }
        std::io::Result::Ok(files)
    });
    let files = files.await.map_err(|e| failed(e.to_string()))?;
    let files = files.map_err(|e| failed(e.to_string()))?;
    // The look at the index would read each name as a pattern, so a tracked
    // `a1` would hide an ignored `a[1]`. The next call asks for the tracked ones.
    let args = ["check-ignore", "--no-index", "-z", "--stdin"];
    let call = worktree_call(path, Priority::Interactive, args);
    let out = git.run(call.stdin(files).check(false)).await;
    let out = out.map_err(|e| failed(e.to_string()))?;
    // 0: some are ignored. 1: none is.
    if !matches!(out.code, 0 | 1) {
        return Err(failed(
            String::from_utf8_lossy(&out.stderr).trim().to_owned(),
        ));
    }
    let names = out.stdout.split(|byte| *byte == 0);
    let names = names.filter_map(|name| name.strip_prefix(b"./"));
    let mut names: Vec<_> = names
        .filter(|name| !is_inside_kept_root(name, keep))
        .collect();
    if names.is_empty() {
        return Ok(());
    }
    let args = ["ls-files", "-z", "--"].map(std::ffi::OsString::from);
    let paths = names
        .iter()
        .map(|name| path_from_bytes(name).into_os_string());
    let call = worktree_call(path, Priority::Interactive, args.into_iter().chain(paths));
    let tracked = git.run(call.env("GIT_LITERAL_PATHSPECS", "1")).await;
    let tracked = tracked.map_err(|e| failed(e.to_string()))?.stdout;
    names.retain(|name| !tracked.split(|byte| *byte == 0).any(|other| other == *name));
    let names: Vec<_> = names
        .into_iter()
        .map(String::from_utf8_lossy)
        .take(5)
        .collect();
    if names.is_empty() {
        return Ok(());
    }
    Err(GitError::RemovalRefused(format!(
        "it has files that Git ignores: {names:?}. Move them out. Or list \
         them in the paths that a reuse keeps (`fleet project set <project> --reuse-keep`), \
         together with the paths that are in that list now: the flag replaces it. A removal \
         deletes the listed files"
    )))
}

/// Refuses a reset that would delete more than `reset` allows.
pub async fn check_reset(
    git: &GitRunner,
    path: &Path,
    keep: &[CompactString],
    reset: Reset,
) -> Result<(), GitError> {
    let args: &[&str] = match reset {
        Reset::Force => return Ok(()),
        Reset::Recycled => REMOVAL,
        Reset::Again => &["--ignore-submodules=none", "--ignored=matching"],
    };
    let (status, raw, links) = status_snapshot(git, path, Priority::Interactive, args).await?;
    let names = raw.split(|byte| *byte == 0).filter_map(|record| {
        let fields = match record.first()? {
            b'#' => return None,
            b'1' => 9,
            b'u' => 11,
            b'?' | b'!' => 2,
            _ => 1,
        };
        record.splitn(fields, |byte| *byte == b' ').last()
    });
    let lost: Vec<_> = names
        .filter(|name| reset != Reset::Again || !is_inside_kept_root(name, keep))
        .map(String::from_utf8_lossy)
        .collect();
    if !lost.is_empty() {
        let names = &lost[..lost.len().min(5)];
        let more = match lost.len() - names.len() {
            0 => String::new(),
            more => format!(" and {more} more"),
        };
        return Err(GitError::RemovalRefused(format!(
            "a reset would delete files in it: {names:?}{more}"
        )));
    }
    if let Some(link) = links.first() {
        return Err(submodule_error(&link.to_string_lossy(), "checkout index"));
    }
    if status.branch.is_none() {
        refuse_unnamed_commits(git, path).await?;
    }
    if reset == Reset::Recycled {
        refuse_ignored_files(git, path, keep).await?;
    }
    Ok(())
}

/// Refuses when `HEAD` reaches a commit that no branch, tag, stash or known
/// remote branch reaches. The refs are listed one kind at a time because
/// `--all` includes the `HEAD` of every worktree, and those keep nothing.
async fn refuse_unnamed_commits(git: &GitRunner, path: &Path) -> Result<(), GitError> {
    let args = [
        "rev-list",
        "--abbrev-commit",
        "HEAD",
        "--not",
        "--branches",
        "--tags",
        "--remotes",
        "--glob=refs/stash*",
        "--",
    ];
    // Git before 2.34 skips a broken ref without this.
    let call = worktree_call(path, Priority::Interactive, args).env("GIT_REF_PARANOIA", "1");
    let found = git.run(call).await.map_err(|e| {
        GitError::RemovalRefused(format!("could not check for commits on no branch: {e}"))
    })?;
    let found = found.stdout_lossy();
    // `HEAD` itself comes first: every other commit here is its ancestor.
    let Some(newest) = found.lines().next() else {
        return Ok(());
    };
    Err(GitError::RemovalRefused(format!(
        "its detached HEAD has commits on no branch, tag, stash or known remote branch \
         (number: {}, newest: {newest}). To keep them, run `git branch <name> {newest}` there",
        found.lines().count()
    )))
}

/// Refuses a removal that would drop local submodule data: the folder of a gitlink
/// or `modules` in the admin directory holds anything or is a link. No Git command
/// names a file in a folder that was never filled. An unreadable answer refuses.
pub async fn submodule_data(mut folders: Vec<PathBuf>, admin: &Path) -> Result<(), GitError> {
    folders.push(admin.join("modules"));
    for folder in folders {
        let link = tokio::fs::read_link(&folder).await.is_ok();
        let empty = match tokio::fs::read_dir(&folder).await {
            Ok(mut entries) => matches!(entries.next_entry().await, Ok(None)),
            Err(e) => e.kind() == std::io::ErrorKind::NotFound,
        };
        if link || !empty {
            let (what, path) = ("it may have local submodule data in", folder.display());
            let how = "Move its files out, and push or save its commits";
            return Err(GitError::RemovalRefused(format!("{what} {path}. {how}")));
        }
    }
    Ok(())
}

/// Computes status and line statistics, reusing committed and uncommitted
/// cache entries when their inputs are unchanged. A committed diff failure
/// retains the previous diff and caches. An uncommitted failure keeps only
/// the previous uncommitted counts. Only a status failure returns an error.
pub async fn status_with_diff(
    runner: &GitRunner,
    worktree: &Path,
    priority: Priority,
    inputs: DiffInputs,
) -> Result<(WorktreeStatus, DiffCache), GitError> {
    let (status, cache, _) = scan_with_diff(runner, worktree, priority, inputs).await?;
    Ok((status, cache))
}

enum DiffScan {
    Complete,
    UncommittedFailed,
    CommittedFailed,
}

async fn scan_with_diff(
    runner: &GitRunner,
    worktree: &Path,
    priority: Priority,
    inputs: DiffInputs,
) -> Result<(WorktreeStatus, DiffCache, DiffScan), GitError> {
    let (mut status, porcelain, _) = status_snapshot(runner, worktree, priority, &[]).await?;
    let head = status.head.clone().unwrap_or_default();
    let (committed, committed_cache) = match committed_delta(
        runner,
        worktree,
        priority,
        &head,
        status.head.is_some(),
        inputs.base,
        inputs.cache.committed.clone(),
    )
    .await
    {
        Ok(committed) => committed,
        Err(error) => {
            tracing::warn!(stage = "committed", "diff stats refresh failed");
            tracing::debug!(worktree = %worktree.display(), %error, "diff stats refresh failure details");
            status.diff = inputs.previous_diff;
            return Ok((status, inputs.cache, DiffScan::CommittedFailed));
        }
    };
    let (uncommitted, untracked_capped, uncommitted_cache, outcome) = match uncommitted_delta(
        runner,
        worktree,
        priority,
        &status,
        porcelain,
        &head,
        inputs.cache.uncommitted.as_ref(),
    )
    .await
    {
        Ok((delta, capped, cache)) => (delta, capped, cache, DiffScan::Complete),
        Err(error) => {
            tracing::warn!(stage = "uncommitted", "diff stats refresh failed");
            tracing::debug!(worktree = %worktree.display(), %error, "diff stats refresh failure details");
            let (delta, capped) = inputs
                .previous_diff
                .map_or((LineDelta::default(), true), |diff| {
                    (diff.uncommitted, diff.untracked_capped)
                });
            (delta, capped, None, DiffScan::UncommittedFailed)
        }
    };
    status.diff = Some(DiffStats {
        base: committed_cache
            .base
            .as_ref()
            .map_or_else(CompactString::default, |base| base.reference.clone()),
        committed,
        uncommitted,
        untracked_capped,
    });
    Ok((
        status,
        DiffCache {
            committed: Some(committed_cache),
            uncommitted: uncommitted_cache,
        },
        outcome,
    ))
}

async fn uncommitted_delta(
    runner: &GitRunner,
    worktree: &Path,
    priority: Priority,
    status: &WorktreeStatus,
    porcelain: Vec<u8>,
    head: &CompactString,
    previous: Option<&UncommittedCache>,
) -> Result<(LineDelta, bool, Option<UncommittedCache>), GitError> {
    let fingerprint_head = status.head.clone();
    let needs_expanded_listing =
        status.untracked > 0 && status_paths(&porcelain)?.collapsed_untracked_directory;
    let preloaded_listing = if needs_expanded_listing {
        let output = runner
            .run(untracked_listing_call(worktree, priority))
            .await?;
        Some((output.stdout, output.stdout_capped))
    } else {
        None
    };
    let cache_path = worktree.to_owned();
    let (before, preloaded, porcelain, scan_head) = tokio::task::spawn_blocking(move || {
        let expanded_untracked = preloaded_listing
            .as_ref()
            .filter(|(_, capped)| !capped)
            .map(|(listing, _)| listing.as_slice());
        let before = fingerprint(
            &cache_path,
            fingerprint_head.as_ref(),
            &porcelain,
            expanded_untracked,
        );
        (before, preloaded_listing, porcelain, fingerprint_head)
    })
    .await
    .map_err(|error| {
        GitError::io(
            "join status fingerprint worker",
            std::io::Error::other(error),
        )
    })?;
    let cache_fingerprint = before?;

    if !status.is_dirty() {
        let cached = cache_fingerprint.map(|fingerprint| UncommittedCache {
            head: head.clone(),
            fingerprint,
            delta: LineDelta::default(),
            untracked_capped: false,
        });
        Ok((LineDelta::default(), false, cached))
    } else if let (Some(fingerprint), Some(cached)) = (cache_fingerprint, previous)
        && cached.head == *head
        && cached.fingerprint == fingerprint
    {
        Ok((cached.delta, cached.untracked_capped, Some(cached.clone())))
    } else {
        let has_tracked_changes = status.staged > 0 || status.unstaged > 0 || status.conflicted > 0;
        let mut delta = if has_tracked_changes {
            uncommitted_tracked_delta(runner, worktree, priority, status.head.is_some()).await?
        } else {
            LineDelta::default()
        };
        let mut capped = false;
        let mut cacheable = true;
        if status.untracked > 0 {
            let (paths, stdout_capped) = if let Some(listing) = preloaded {
                listing
            } else {
                let output = runner
                    .run(untracked_listing_call(worktree, priority))
                    .await?;
                (output.stdout, output.stdout_capped)
            };
            let path = worktree.to_owned();
            let summary = tokio::task::spawn_blocking(move || {
                let summary = count_untracked(&path, &paths);
                if cache_fingerprint.is_some()
                    && fingerprint(&path, scan_head.as_ref(), &porcelain, Some(&paths))?
                        != cache_fingerprint
                {
                    return Err(GitError::io(
                        "worktree changed during untracked count",
                        std::io::ErrorKind::Interrupted.into(),
                    ));
                }
                Ok(summary)
            })
            .await
            .map_err(|error| {
                GitError::io("join untracked-file counter", std::io::Error::other(error))
            })??;
            delta = delta.saturating_add(summary.delta);
            capped = summary.capped || stdout_capped;
            cacheable = summary.cacheable;
        }
        let cached = if cacheable {
            cache_fingerprint.map(|fingerprint| UncommittedCache {
                head: head.clone(),
                fingerprint,
                delta,
                untracked_capped: capped,
            })
        } else {
            None
        };
        Ok((delta, capped, cached))
    }
}

fn untracked_listing_call(worktree: &Path, priority: Priority) -> GitCall {
    worktree_call(
        worktree,
        priority,
        ["ls-files", "--others", "--exclude-standard", "-z"],
    )
    .stdout_nul_records(MAX_UNTRACKED_LISTING_BYTES)
}

async fn status_snapshot(
    runner: &GitRunner,
    worktree: &Path,
    priority: Priority,
    extra: &[&str],
) -> Result<(WorktreeStatus, Vec<u8>, Vec<PathBuf>), GitError> {
    let started = Timestamp::now();
    let args = [
        "status",
        "--porcelain=v2",
        "--branch",
        "-z",
        "--untracked-files=normal",
        "--no-renames",
    ];
    // Before a deletion, no setting may hide an edit that kept the size and the file
    // time. Git then reads each file again whose other file data changed.
    let stat = ["-c", "core.checkStat=default", "-c", "core.trustctime=true"];
    let stat = stat.iter().filter(|_| !extra.is_empty());
    let call = worktree_call(worktree, priority, stat.chain(&args).chain(extra).copied());
    // Before the status, which then sees what is saved during this look.
    let unseen = refuse_unseen_changes(runner, worktree, extra).await;
    let out = runner.run(call).await?;
    let mut st = parse_status_v2(&out.stdout)?;
    let mut links = Vec::new();
    let complete = out.stdout.starts_with(b"# branch.oid ") && out.stdout.ends_with(&[0]);
    if !extra.is_empty() && !complete {
        return Err(GitError::InvalidInput("incomplete git status".into()));
    }
    if !extra.is_empty() {
        // A good status leaves out what Git cannot read: `<path>: <error>`.
        let unread = |line: &&str| match line.split_once(": ") {
            Some(("warning", why)) => why.starts_with("could not open directory"),
            found => found.is_some_and(|(path, _)| path != "hint"),
        };
        let errors = String::from_utf8_lossy(&out.stderr);
        let line = errors.lines().find(unread);
        let line = line.map(|line| format!("Git cannot read a folder or a file in it: {line}"));
        // The rest of a text that was cut can name one.
        let cut = (out.stderr.len() >= STDERR_CAP).then(|| {
            "Git reported more than 1 MiB of errors, too many to check each folder".into()
        });
        if let Some(why) = line.or(cut) {
            return Err(GitError::RemovalRefused(why));
        }
        let root = worktree.to_owned();
        let open = tokio::task::spawn_blocking(move || open_operation(&root)).await;
        let failed = |e| Some(format!("could not check for an open Git operation: {e}"));
        if let Some(why) = open.unwrap_or_else(failed) {
            return Err(GitError::RemovalRefused(why));
        }
        // The status was good: an error here never means a missing checkout.
        links = unseen.map_err(|e| match e {
            GitError::RemovalRefused(_) => e,
            e => GitError::RemovalRefused(format!(
                "could not check for changes that Git status does not show: {e}"
            )),
        })?;
    }
    st.observed_at = Some(started);
    if st.branch.is_none() {
        // Detached: say which branch a rebase in progress returns to. A few
        // small file reads, only on this (rare) path, and no git process.
        let worktree = worktree.to_owned();
        st.rebasing = tokio::task::spawn_blocking(move || rebasing_branch(&worktree))
            .await
            .ok()
            .flatten();
    }
    Ok((st, out.stdout, links))
}

/// What Git keeps in a registration while an operation is open. The first one
/// counts: a rebase can also have the names below it.
pub(crate) const OPEN_OPERATIONS: [(&str, &str); 9] = [
    ("rebase-merge", "rebase"),
    ("rebase-apply", "rebase"),
    ("MERGE_HEAD", "merge"),
    ("MERGE_AUTOSTASH", "merge"),
    ("CHERRY_PICK_HEAD", "cherry-pick"),
    ("REVERT_HEAD", "revert"),
    ("sequencer", "cherry-pick"),
    ("BISECT_LOG", "bisect"),
    ("BISECT_START", "bisect"),
];

/// The open Git operation in a checkout, and the commands that end it.
fn open_operation(checkout: &Path) -> Option<String> {
    let crate::attach::CheckoutLink::GitDir(dir) = crate::attach::resolve_link(checkout) else {
        // Without a checkout, the proof of ownership refuses.
        let why = "could not check for an open Git operation: no Git registration";
        return checkout.exists().then(|| why.into());
    };
    let missing = |e: std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
    let there = |name: &str| !dir.join(name).symlink_metadata().is_err_and(missing);
    let (name, operation) = OPEN_OPERATIONS.into_iter().find(|(name, _)| there(name))?;
    let todo = || std::fs::read(dir.join("sequencer/todo")).unwrap_or_default();
    let git = match name {
        "rebase-apply" if there("rebase-apply/applying") => "am",
        "sequencer" if todo().starts_with(b"revert") => "revert",
        _ => operation,
    };
    let end = match name {
        "BISECT_LOG" | "BISECT_START" => "`git bisect reset`".into(),
        "MERGE_AUTOSTASH" => "`git commit` or `git merge --quit`".into(),
        // After a `git commit` of one, the next ones are still missing.
        "sequencer" => {
            format!("`git {git} --continue` or, if no commit is missing, `git {git} --quit`")
        }
        _ => format!("`git {git} --continue` or `git {git} --abort`"),
    };
    Some(format!(
        "a Git operation is open in it: {git} ({name}). Its owner ends it there with {end}"
    ))
}

/// Refuses what a status before a deletion does not name: a changed file
/// that Git is told not to look at. Only reads and only looks with `extra`. A
/// marked file that is not there is no change: a sparse checkout has many.
/// The same list names the submodule folders, so no later Git call is necessary.
async fn refuse_unseen_changes(
    git: &GitRunner,
    path: &Path,
    extra: &[&str],
) -> Result<Vec<PathBuf>, GitError> {
    let refuse = |why| Err(GitError::RemovalRefused(why));
    if extra.is_empty() {
        return Ok(Vec::new());
    }
    let call = |args: &'static str| worktree_call(path, Priority::Interactive, args.split(' '));
    let index = git.run(call("ls-files -s -v -z")).await?.stdout;
    let links = gitlinks(&index).map(|link| path.join(path_from_bytes(link)));
    let links = links.collect();
    let root = path.to_owned();
    // `<tag> <mode> <object> <stage>\t<name>`: `S` is skip-worktree, a small letter
    // is assume-unchanged. A name that is not UTF-8 fails in `hash-object`.
    let marked = move |record: &str| {
        let (head, name) = record.split_once('\t')?;
        let mark = head.starts_with(|tag: char| tag == 'S' || tag.is_ascii_lowercase());
        let missing = |e: std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
        let found = || root.join(name).symlink_metadata();
        let there = || name.contains('\u{fffd}') || !found().is_err_and(missing);
        let object = head.split(' ').nth(2)?;
        (mark && there()).then(|| (object.to_owned(), name.to_owned()))
    };
    let marked = tokio::task::spawn_blocking(move || {
        let index = String::from_utf8_lossy(&index);
        index.split('\0').filter_map(marked).collect::<Vec<_>>()
    });
    let marked = marked.await;
    let marked = marked.map_err(|e| GitError::io("marked files", std::io::Error::other(e)))?;
    if marked.is_empty() {
        return Ok(links);
    }
    let (objects, names): (Vec<_>, Vec<_>) = marked.into_iter().unzip();
    let hashes = call("hash-object --stdin-paths").stdin(names.join("\n").into_bytes());
    let hashes = git.run(hashes).await?.stdout;
    let mut hashes = hashes.split(|byte| *byte == b'\n');
    let changed = |(_, object): &(&String, String)| hashes.next() != Some(object.as_bytes());
    let changed = names.iter().zip(objects).filter(changed);
    let names: Vec<_> = changed.map(|(name, _)| name).take(5).collect();
    if names.is_empty() {
        return Ok(links);
    }
    refuse(format!("Git is told not to look at changes in: {names:?}"))
}

async fn committed_delta(
    runner: &GitRunner,
    worktree: &Path,
    priority: Priority,
    head: &CompactString,
    has_head: bool,
    base: Option<DiffBase>,
    cached: Option<CommittedCache>,
) -> Result<(LineDelta, CommittedCache), GitError> {
    if let Some(cached) = cached.filter(|cached| {
        cached.reusable
            && cached.head == *head
            && cached.base.as_ref().map(|base| base.oid.as_str())
                == base.as_ref().map(|base| base.oid.as_str())
    }) {
        return Ok((cached.delta, CommittedCache { base, ..cached }));
    }

    let delta = match (&base, has_head) {
        (Some(base), true) => {
            let revision = format!("{}...{head}", base.oid);
            let output = runner
                .run(worktree_call(
                    worktree,
                    priority,
                    [
                        "diff",
                        "--shortstat",
                        "-M",
                        "--no-ext-diff",
                        revision.as_str(),
                        "--",
                    ],
                ))
                .await;
            match output {
                Ok(output) => parse_shortstat(&output.stdout)?,
                Err(GitError::Failed { stderr, .. })
                    if stderr.trim_end().ends_with(": no merge base") =>
                {
                    LineDelta::default()
                }
                Err(error) => return Err(error),
            }
        }
        _ => LineDelta::default(),
    };
    // In a shallow repository deepening the history can move the merge base
    // (or reveal one) with both tips unchanged, so nothing computed there may
    // seed a reusable (HEAD, base) entry. Fleet's mirrors are never shallow.
    let path = worktree.to_owned();
    let reusable = tokio::task::spawn_blocking(move || history_is_complete(&path))
        .await
        .unwrap_or(false);
    Ok((
        delta,
        CommittedCache {
            reusable,
            head: head.clone(),
            base,
            delta,
        },
    ))
}

// Whether the repository is not shallow. Blocking (a few small reads, the
// `commondir` one bounded and non-blocking like every gitfile read); run it
// off the async workers.
fn history_is_complete(worktree: &Path) -> bool {
    let crate::attach::CheckoutLink::GitDir(git_dir) = crate::attach::resolve_link(worktree) else {
        return false;
    };
    let commondir = git_dir.join("commondir");
    let common = match std::fs::symlink_metadata(&commondir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => git_dir,
        Err(_) => return false,
        Ok(_) => match crate::attach::read_small_file(&commondir)
            .as_deref()
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
        {
            Some(relative) => git_dir.join(relative.trim()),
            None => return false,
        },
    };
    matches!(
        std::fs::symlink_metadata(common.join("shallow")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    )
}

async fn uncommitted_tracked_delta(
    runner: &GitRunner,
    worktree: &Path,
    priority: Priority,
    has_head: bool,
) -> Result<LineDelta, GitError> {
    // `--` ends the revisions: a work-tree file named `HEAD` must not be
    // taken for one (or make the revision ambiguous).
    let from = if has_head {
        OsString::from("HEAD")
    } else {
        // No commit yet: measure the work tree against the empty tree in one
        // diff (summing `--cached` and the unstaged diff would count a file
        // staged and then deleted twice). Its id depends on the repository's
        // hash, so ask git; this costs a process only on an unborn branch.
        let empty = runner
            .run(
                worktree_call(worktree, priority, ["hash-object", "-t", "tree", "--stdin"])
                    .stdin(Vec::new()),
            )
            .await?;
        OsString::from(empty.stdout_trimmed())
    };
    let output = runner
        .run(worktree_call(
            worktree,
            priority,
            [
                OsString::from("diff"),
                OsString::from("--shortstat"),
                OsString::from("-M"),
                OsString::from("--no-ext-diff"),
                from,
                OsString::from("--"),
            ],
        ))
        .await?;
    parse_shortstat(&output.stdout).map_err(Into::into)
}

fn worktree_call<I, S>(worktree: &Path, priority: Priority, args: I) -> GitCall
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    let mut command_args = vec![OsString::from("-c"), OsString::from("core.fsmonitor=")];
    command_args.extend(args.into_iter().map(Into::into));
    GitCall::new(command_args)
        .cwd(worktree)
        .priority(priority)
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .env(
            "GIT_CEILING_DIRECTORIES",
            worktree.parent().unwrap_or(worktree),
        )
}

/// The branch a rebase in progress in the checkout at `worktree` is
/// rewriting, from `rebase-merge/head-name` (the merge backend, the default)
/// or `rebase-apply/head-name` (the apply backend) in the checkout's git dir.
///
/// `None` when no rebase is in progress, when it was started on a detached
/// `HEAD`, and for `git am`, which shares `rebase-apply` with the apply
/// backend (git tells them apart by `rebase-apply/applying`, and so does
/// this). Reads only: nothing is written in the repository, which may be the
/// user's. Blocking; call it off the async workers.
#[must_use]
pub fn rebasing_branch(worktree: &Path) -> Option<CompactString> {
    let crate::attach::CheckoutLink::GitDir(git_dir) = crate::attach::resolve_link(worktree) else {
        return None;
    };
    let head_name = |dir: &str| {
        crate::attach::read_small_file(&git_dir.join(dir).join("head-name"))
            .and_then(|bytes| crate::parse::parse_head_name(&bytes))
    };
    head_name("rebase-merge").or_else(|| {
        let applying = git_dir.join("rebase-apply").join("applying");
        if std::fs::symlink_metadata(applying).is_ok() {
            return None;
        }
        head_name("rebase-apply")
    })
}

/// Tracking (upstream, ahead/behind, head) of every local branch in the
/// mirror from a single `git for-each-ref`.
pub async fn tracking(
    runner: &GitRunner,
    mirror: &Path,
    priority: Priority,
) -> Result<HashMap<CompactString, Tracking>, GitError> {
    let out = runner
        .run(
            GitCall::new(["for-each-ref", TRACKING_FORMAT, "refs/heads"])
                .git_dir(mirror)
                .priority(priority),
        )
        .await?;
    Ok(parse_tracking(&out.stdout)?)
}

/// One finished refresh.
#[derive(Debug)]
pub struct StatusUpdate<K> {
    /// The caller's key for the worktree.
    pub key: K,
    /// Path that was inspected.
    pub path: PathBuf,
    /// Outcome.
    pub result: Result<WorktreeStatus, GitError>,
    /// Candidate cache for a future diff-aware refresh, absent if the
    /// committed part failed or no diff was requested.
    pub diff_cache: Option<DiffCache>,
    /// At least one part of the diff failed after a successful status scan.
    /// Retry the failed part on the next status pass.
    pub diff_failed: bool,
}

/// Scheduler counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchedulerStats {
    /// Worktrees waiting for a worker.
    pub pending: usize,
    /// Refreshes executing now.
    pub running: usize,
    /// Refreshes completed (results produced).
    pub refreshed_total: u64,
    /// `mark_dirty` calls absorbed into an already pending/rerun request.
    pub coalesced_total: u64,
}

const SWEEP: usize = Priority::ALL.len();

#[derive(Debug)]
struct Entry {
    path: PathBuf,
    priority: usize,
    /// Ticket of this request's slot in `queues`; a queue slot with another
    /// ticket belongs to a superseded request of the same key.
    ticket: u64,
}

#[derive(Debug)]
struct State<K> {
    pending: HashMap<K, Entry>,
    /// `(key, ticket)` per class. Upgrading a key to a better class leaves
    /// its old slot behind (removing it would be O(queue)); the ticket makes
    /// that slot unmistakably stale, so it can neither run the key early nor
    /// be mistaken for a later request of the same key, and it is dropped
    /// when popped. At most one live slot per pending key.
    queues: [VecDeque<(K, u64)>; SWEEP + 1],
    sweeping: usize,
    /// Running keys; `Some` means marked dirty again while running.
    running: HashMap<K, Option<Entry>>,
    workers: usize,
    next_ticket: u64,
}

impl<K: Eq + Hash + Clone> State<K> {
    fn ticket(&mut self) -> u64 {
        self.next_ticket += 1;
        self.next_ticket
    }

    /// Queues a request that carries no ticket yet.
    fn enqueue(&mut self, key: K, path: PathBuf, priority: usize) {
        let ticket = self.ticket();
        self.queues[priority].push_back((key.clone(), ticket));
        self.pending.insert(
            key,
            Entry {
                path,
                priority,
                ticket,
            },
        );
    }

    /// Best pending job; stale queue slots (upgraded, forgotten or taken) are
    /// skipped.
    fn pop(&mut self, sweep_limit: usize) -> Option<(K, Entry)> {
        for class in 0..=SWEEP {
            if class == SWEEP && self.sweeping >= sweep_limit {
                break;
            }
            while let Some((key, ticket)) = self.queues[class].pop_front() {
                if self.pending.get(&key).is_some_and(|e| e.ticket == ticket)
                    && let Some(entry) = self.pending.remove(&key)
                {
                    if class == SWEEP {
                        self.sweeping += 1;
                    }
                    return Some((key, entry));
                }
            }
        }
        None
    }
}

#[derive(Debug)]
struct Inner<K> {
    runner: GitRunner,
    concurrency: usize,
    sweep_limit: usize,
    results: mpsc::Sender<StatusUpdate<K>>,
    diff_inputs: Option<DiffInputsLookup<K>>,
    state: Mutex<State<K>>,
    idle: Notify,
    refreshed: AtomicU64,
    coalesced: AtomicU64,
}

#[derive(Clone)]
struct DiffInputsLookup<K>(DiffInputsProvider<K>);

impl<K> std::fmt::Debug for DiffInputsLookup<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DiffInputsLookup(..)")
    }
}

/// Drains "this worktree is dirty" marks into [`status`] calls.
///
/// * single-flight per key: a mark that arrives while the key is being
///   refreshed schedules exactly one more refresh after it,
/// * duplicate marks of a queued key collapse into one (latest path wins,
///   best priority wins),
/// * at most `concurrency` refreshes run at once (the runner's budget and
///   priority classes apply on top),
/// * results go to a bounded channel; a slow consumer pauses workers, not
///   the producers of marks.
///
/// Must be used inside a tokio runtime.
#[derive(Debug)]
pub struct StatusScheduler<K> {
    inner: Arc<Inner<K>>,
}

impl<K> Clone for StatusScheduler<K> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<K: Eq + Hash + Clone + Send + 'static> StatusScheduler<K> {
    /// Creates a scheduler delivering to `results`.
    #[must_use]
    pub fn new(
        runner: GitRunner,
        concurrency: usize,
        results: mpsc::Sender<StatusUpdate<K>>,
    ) -> Self {
        Self::with_lookup(runner, concurrency, results, None)
    }

    /// Creates a scheduler whose worker looks up diff inputs as each refresh
    /// starts. Returning `None` preserves the legacy status-only behavior.
    #[must_use]
    pub fn with_diff_inputs(
        runner: GitRunner,
        concurrency: usize,
        results: mpsc::Sender<StatusUpdate<K>>,
        lookup: DiffInputsProvider<K>,
    ) -> Self {
        Self::with_lookup(runner, concurrency, results, Some(DiffInputsLookup(lookup)))
    }

    fn with_lookup(
        runner: GitRunner,
        concurrency: usize,
        results: mpsc::Sender<StatusUpdate<K>>,
        diff_inputs: Option<DiffInputsLookup<K>>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                sweep_limit: concurrency
                    .min(runner.config().max_concurrency)
                    .saturating_sub(1)
                    .clamp(1, 2),
                runner,
                concurrency: concurrency.max(1),
                results,
                diff_inputs,
                state: Mutex::new(State {
                    pending: HashMap::new(),
                    queues: Default::default(),
                    sweeping: 0,
                    running: HashMap::new(),
                    workers: 0,
                    next_ticket: 0,
                }),
                idle: Notify::new(),
                refreshed: AtomicU64::new(0),
                coalesced: AtomicU64::new(0),
            }),
        }
    }

    pub fn mark_sweep(&self, key: K, path: PathBuf) {
        self.mark(key, path, SWEEP);
    }

    /// Marks `key` (whose checkout is at `path`) as needing a refresh.
    pub fn mark_dirty(&self, key: K, path: PathBuf, priority: Priority) {
        self.mark(key, path, priority.index());
    }

    fn mark(&self, key: K, path: PathBuf, priority: usize) {
        let inner = &self.inner;
        let spawn_worker = {
            let mut st = inner.state.lock();
            if let Some(rerun) = st.running.get_mut(&key) {
                let priority = rerun
                    .as_ref()
                    .map_or(priority, |e| e.priority.min(priority));
                // Ticket 0: a rerun owns no queue slot until it is enqueued.
                *rerun = Some(Entry {
                    path,
                    priority,
                    ticket: 0,
                });
                inner.coalesced.fetch_add(1, Ordering::Relaxed);
                return;
            }
            let ticket = st.ticket();
            let State {
                pending, queues, ..
            } = &mut *st;
            if let Some(existing) = pending.get_mut(&key) {
                existing.path = path;
                inner.coalesced.fetch_add(1, Ordering::Relaxed);
                if priority >= existing.priority {
                    return;
                }
                existing.priority = priority;
                existing.ticket = ticket;
                queues[priority].push_back((key, ticket));
            } else {
                st.enqueue(key, path, priority);
            }
            if st.workers < inner.concurrency
                && (priority != SWEEP || st.sweeping < inner.sweep_limit)
            {
                st.workers += 1;
                true
            } else {
                false
            }
        };
        if spawn_worker {
            tokio::spawn(worker(Arc::clone(&self.inner)));
        }
    }

    /// Drops a queued request and any pending rerun for `key` (e.g. the
    /// worktree was removed). A refresh already running still completes.
    pub fn forget(&self, key: &K) {
        let mut st = self.inner.state.lock();
        st.pending.remove(key);
        if let Some(rerun) = st.running.get_mut(key) {
            *rerun = None;
        }
    }

    /// Completes when nothing is pending or running.
    pub async fn wait_idle(&self) {
        loop {
            let notified = self.inner.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.inner.state.lock();
                if st.pending.is_empty() && st.running.is_empty() {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Current counters.
    #[must_use]
    pub fn stats(&self) -> SchedulerStats {
        let st = self.inner.state.lock();
        SchedulerStats {
            pending: st.pending.len(),
            running: st.running.len(),
            refreshed_total: self.inner.refreshed.load(Ordering::Relaxed),
            coalesced_total: self.inner.coalesced.load(Ordering::Relaxed),
        }
    }
}

async fn worker<K: Eq + Hash + Clone + Send + 'static>(inner: Arc<Inner<K>>) {
    loop {
        let job = {
            let mut st = inner.state.lock();
            if let Some((key, entry)) = st.pop(inner.sweep_limit) {
                st.running.insert(key.clone(), None);
                Some((key, entry))
            } else {
                st.workers -= 1;
                None
            }
        };
        let Some((key, entry)) = job else { return };
        let priority = Priority::ALL
            .get(entry.priority)
            .copied()
            .unwrap_or(Priority::Background);

        let (result, diff_cache, diff_failed) = match &inner.diff_inputs {
            Some(lookup) => match (lookup.0)(&key) {
                Some(inputs) => {
                    match scan_with_diff(&inner.runner, &entry.path, priority, inputs).await {
                        Ok((status, cache, outcome)) => (
                            Ok(status),
                            (!matches!(outcome, DiffScan::CommittedFailed)).then_some(cache),
                            !matches!(outcome, DiffScan::Complete),
                        ),
                        Err(error) => (Err(error), None, false),
                    }
                }
                None => (
                    status(&inner.runner, &entry.path, priority).await,
                    None,
                    false,
                ),
            },
            None => (
                status(&inner.runner, &entry.path, priority).await,
                None,
                false,
            ),
        };
        inner.refreshed.fetch_add(1, Ordering::Relaxed);
        let delivered = inner
            .results
            .send(StatusUpdate {
                key: key.clone(),
                path: entry.path,
                result,
                diff_cache,
                diff_failed,
            })
            .await
            .is_ok();

        let idle = {
            let mut st = inner.state.lock();
            if entry.priority == SWEEP {
                st.sweeping -= 1;
            }
            if let Some(Some(again)) = st.running.remove(&key)
                && delivered
            {
                st.enqueue(key, again.path, again.priority);
            }
            if !delivered {
                // Nobody is listening any more: drop all queued work.
                st.pending.clear();
                st.queues.iter_mut().for_each(VecDeque::clear);
            }
            st.pending.is_empty() && st.running.is_empty()
        };
        if idle {
            inner.idle.notify_waiters();
        }
        if !delivered {
            inner.state.lock().workers -= 1;
            return;
        }
    }
}
