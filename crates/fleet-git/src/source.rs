//! In-place mirror source changes, validated without writing the mirror.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::Path;

use crate::mirror::{clone_mirror, remote_ref};
use crate::{GitCall, GitError, GitRunner, Priority, RepoGuard};

/// The origin and tracking refs before a source change, for store-failure rollback.
#[derive(Debug)]
pub struct PreviousSource {
    url: String,
    refs: TrackingRefs,
}

#[derive(Debug, Default)]
struct TrackingRefs {
    direct: BTreeMap<String, String>,
    symbolic: BTreeMap<String, String>,
}

impl TrackingRefs {
    fn names(&self) -> impl Iterator<Item = &str> {
        self.direct
            .keys()
            .chain(self.symbolic.keys())
            .map(String::as_str)
    }
}

/// Refs that prevent creating the target namespace on git's files backend.
/// Check ancestors and the first lexicographic descendant, not every pair.
fn conflicting_refs<'a>(current: &'a TrackingRefs, target: &TrackingRefs) -> BTreeSet<&'a str> {
    let target: BTreeSet<_> = target.names().collect();
    current
        .names()
        .filter(|name| {
            if target.contains(name) {
                return false;
            }
            let mut parent = *name;
            while let Some((ancestor, _)) = parent.rsplit_once('/') {
                if target.contains(ancestor) {
                    return true;
                }
                parent = ancestor;
            }
            let prefix = format!("{name}/");
            target
                .range(prefix.as_str()..)
                .next()
                .is_some_and(|n| n.starts_with(&prefix))
        })
        .collect()
}

async fn delete_refs(
    guard: &RepoGuard,
    mirror: &Path,
    names: &BTreeSet<&str>,
) -> Result<(), GitError> {
    if names.is_empty() {
        return Ok(());
    }
    let mut script = String::new();
    for name in names {
        script.extend(["delete ", name, "\n"]);
    }
    guard
        .run(
            GitCall::new(["update-ref", "--no-deref", "--stdin"])
                .git_dir(mirror)
                .stdin(script.into_bytes())
                .priority(Priority::Interactive),
        )
        .await?;
    Ok(())
}

async fn tracking(guard: &RepoGuard, mirror: &Path) -> Result<TrackingRefs, GitError> {
    let listing = guard
        .run(
            GitCall::new([
                "for-each-ref",
                "--format=%(refname) %(objectname) %(symref)",
                "refs/remotes/origin/",
            ])
            .git_dir(mirror)
            .priority(Priority::Interactive),
        )
        .await?;
    let mut refs = TrackingRefs::default();
    for line in listing.stdout_lossy().lines() {
        let mut fields = line.split_whitespace();
        if let (Some(name), Some(oid)) = (fields.next(), fields.next()) {
            if let Some(target) = fields.next() {
                refs.symbolic.insert(name.to_owned(), target.to_owned());
            } else {
                refs.direct.insert(name.to_owned(), oid.to_owned());
            }
        }
    }
    Ok(refs)
}

/// Validates the URL in a disposable bare clone, requiring shared history
/// unless explicitly allowed, then changes origin and fetches that snapshot. Only
/// `refs/remotes/origin/*` are updated/pruned; worktree branches and tags stay.
///
/// The caller holds the mirror's mutating guard and serializes fetches until
/// its project row is durable. `scratch` must be a fresh absolute path and is
/// removed on both success and error. The caller must not cancel this future.
pub async fn set_source(
    runner: &GitRunner,
    guard: &RepoGuard,
    mirror: &Path,
    default_branch: &str,
    url: &str,
    scratch: &Path,
    allow_unrelated_history: bool,
) -> Result<PreviousSource, GitError> {
    if !scratch.is_absolute() {
        return Err(GitError::InvalidInput(
            "validation path must be absolute".into(),
        ));
    }
    let clone = crate::git_path_arg(&scratch.join("repo.git"))?;
    // Own an exclusive root before attempting any cleanup. Even an early
    // validation failure must never delete a pre-existing directory.
    tokio::fs::create_dir(scratch).await.map_err(|error| {
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            GitError::PathExists(scratch.to_owned())
        } else {
            GitError::io("create source validation directory", error)
        }
    })?;
    let result = change(
        runner,
        guard,
        mirror,
        default_branch,
        url,
        &clone,
        allow_unrelated_history,
    )
    .await;
    if let Err(error) = tokio::fs::remove_dir_all(scratch).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(error = %error, "could not remove source validation clone");
    }
    result
}

async fn change(
    runner: &GitRunner,
    guard: &RepoGuard,
    mirror: &Path,
    default_branch: &str,
    url: &str,
    scratch: &Path,
    allow_unrelated_history: bool,
) -> Result<PreviousSource, GitError> {
    let p = Priority::Interactive;
    let old = guard
        .run(
            GitCall::new(["rev-parse", "--verify"])
                .arg(format!("{}^{{commit}}", remote_ref(default_branch)))
                .git_dir(mirror)
                .priority(p),
        )
        .await?;
    let cloned = clone_mirror(runner, url, scratch).await?;
    // The alternate is process-local and read-only: neither repository's
    // config nor objects are changed to compare the two histories.
    let related = runner
        .run(
            GitCall::new(["merge-base"])
                .arg(old.stdout_trimmed())
                .arg(remote_ref(&cloned.default_branch))
                .git_dir(scratch)
                .env("GIT_ALTERNATE_OBJECT_DIRECTORIES", mirror.join("objects"))
                .priority(p)
                .check(false),
        )
        .await?;
    match related.code {
        0 => {}
        1 if allow_unrelated_history => {}
        1 => return Err(GitError::InvalidInput(
            "source is a different repository: its default branch shares no history with this project's default branch".into(),
        )),
        _ => return Err(GitError::InvalidInput(
            "could not compare the source's default-branch history".into(),
        )),
    }
    // Keep the project's configured default usable after pruning, without
    // silently changing that setting or retaining a fictitious upstream ref.
    let reference = remote_ref(default_branch);
    let exact = runner
        .run(
            GitCall::new(["show-ref", "--verify", "--quiet", reference.as_str()])
                .git_dir(scratch)
                .priority(p)
                .check(false),
        )
        .await?;
    let present = exact.code == 0
        && runner
            .run(
                GitCall::new(["rev-parse", "--verify", "--quiet"])
                    .arg(format!("{reference}^{{commit}}"))
                    .git_dir(scratch)
                    .priority(p)
                    .check(false),
            )
            .await?
            .code
            == 0;
    if !present {
        return Err(GitError::InvalidInput(format!(
            "source does not contain the project's configured default branch {default_branch:?}",
        )));
    }
    let previous = PreviousSource {
        url: guard
            .run(
                GitCall::new(["config", "--get", "remote.origin.url"])
                    .git_dir(mirror)
                    .priority(p),
            )
            .await?
            .stdout_trimmed(),
        refs: tracking(guard, mirror).await?,
    };
    let incoming = tracking(guard, scratch).await?;
    // A files-backend ref cannot replace its own parent/child in one
    // transaction, even with fetch --atomic --prune. Remove only those stale
    // conflicts first; the snapshot above keeps them available for rollback.
    {
        let conflicts = conflicting_refs(&previous.refs, &incoming);
        delete_refs(guard, mirror, &conflicts).await?;
    }
    let result = async {
        set_url(guard, mirror, crate::git_clone_source_arg(url)?).await?;
        // Fetch the snapshot we checked, avoiding a second network fetch whose
        // history could have changed since validation. Explicit destinations
        // keep refs/heads (and thus every checked-out branch) out of reach.
        guard
            .run(
                GitCall::new([
                    "-c",
                    "gc.auto=0",
                    "-c",
                    "maintenance.auto=false",
                    "fetch",
                    "--atomic",
                    "--prune",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--quiet",
                ])
                .arg(scratch)
                .arg("+refs/remotes/origin/*:refs/remotes/origin/*")
                .git_dir(mirror)
                .priority(p)
                .timeout(runner.config().long_timeout),
            )
            .await?;
        Ok::<(), GitError>(())
    }
    .await;
    if let Err(error) = result {
        restore_source(guard, mirror, previous).await?;
        return Err(error);
    }
    Ok(previous)
}

async fn set_url(guard: &RepoGuard, mirror: &Path, url: impl AsRef<OsStr>) -> Result<(), GitError> {
    guard
        .run(
            GitCall::new(["remote", "set-url", "origin"])
                .arg(url.as_ref())
                .git_dir(mirror)
                .priority(Priority::Interactive),
        )
        .await?;
    Ok(())
}

/// Restores origin and its tracking refs if persisting the new project failed.
/// The same mirror guard and fetch serialization must still be held.
pub async fn restore_source(
    guard: &RepoGuard,
    mirror: &Path,
    previous: PreviousSource,
) -> Result<(), GitError> {
    let current = tracking(guard, mirror).await?;
    let conflicts = conflicting_refs(&current, &previous.refs);
    delete_refs(guard, mirror, &conflicts).await?;
    let mut script = String::new();
    for name in current.names() {
        if !previous.refs.direct.contains_key(name)
            && !previous.refs.symbolic.contains_key(name)
            && !conflicts.contains(name)
        {
            script.extend(["delete ", name, "\n"]);
        }
    }
    for (name, oid) in &previous.refs.direct {
        script.extend(["update ", name, " ", oid, "\n"]);
    }
    guard
        .run(
            GitCall::new(["update-ref", "--no-deref", "--stdin"])
                .git_dir(mirror)
                .stdin(script.into_bytes())
                .priority(Priority::Interactive),
        )
        .await?;
    for (name, target) in &previous.refs.symbolic {
        guard
            .run(
                GitCall::new(["symbolic-ref", name, target])
                    .git_dir(mirror)
                    .priority(Priority::Interactive),
            )
            .await?;
    }
    set_url(guard, mirror, &previous.url).await
}

#[cfg(test)]
mod tests {
    #[cfg(windows)]
    #[tokio::test]
    async fn windows_set_source_strips_verbatim_paths_and_refuses_unc() -> anyhow::Result<()> {
        use super::*;
        let (tmp, can) = (tempfile::tempdir()?, std::fs::canonicalize);
        let (root, run) = (tmp.path(), GitRunner::new(crate::RunnerConfig::default()));
        let (src, dst, mir) = (root.join("a"), root.join("b"), root.join("m.git"));
        let cmt = "-c user.name=t -c user.email=t@t -c commit.gpgsign=0 commit --allow-empty -qm";
        let git = |dir: &Path, args: &str| run.run(GitCall::new(args.split(' ')).cwd(dir));
        git(root, "init -q -b main a").await?;
        git(&src, &format!("{cmt} 0")).await?;
        git(root, "clone -q a b").await?;
        git(&src, &format!("{cmt} a")).await?;
        git(&dst, &format!("{cmt} b")).await?;
        clone_mirror(&run, src.to_str().unwrap(), &mir).await?;
        let (rv, mv, bv) = (can(root)?, can(&mir)?, can(&dst)?);
        let (bs, grd) = (bv.to_str().unwrap(), run.lock_repo(&mv).await);
        assert!(mv.to_str().unwrap().starts_with(r"\\?\") && bs.starts_with(r"\\?\"));
        set_source(&run, &grd, &mv, "main", bs, &rv.join("v"), false).await?;
        let url = git(&mv, "remote get-url origin").await?;
        let oid = git(&mv, "rev-parse origin/main").await?;
        let head = git(&dst, "rev-parse HEAD").await?.stdout_trimmed();
        assert_ne!(git(&src, "rev-parse HEAD").await?.stdout_trimmed(), head);
        assert!(url.stdout_trimmed() == bs[4..] && oid.stdout_trimmed() == head);
        let k = "GIT_ALTERNATE_OBJECT_DIRECTORIES";
        let alt = GitCall::new(["-c", &format!("alias.e=!printenv {k}"), "e"]).env(k, r"\\?\C:\x");
        assert_eq!(run.run(alt).await?.stdout_trimmed(), r"C:\x");
        let (cnt, unc) = (run.stats().spawned_total, Path::new(r"\\?\UNC\s\sh\v"));
        let err = set_source(&run, &grd, &mv, "main", bs, unc, false).await;
        assert!(matches!(err, Err(GitError::InvalidInput(_))) && run.stats().spawned_total == cnt);
        Ok(())
    }
}
