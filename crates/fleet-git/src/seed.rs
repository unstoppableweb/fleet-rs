//! Building a mirror from a local clone of the repository (a *seed*) instead
//! of downloading it.
//!
//! A user who already has a clone of a repository on disk (an IDE's, another
//! tool's) has most of the history fleet needs. [`seed_mirror`] makes the
//! bare mirror from that clone with no network: `git clone --bare` of a local
//! path hard-links the object store (and copies it where a link cannot be
//! made, e.g. across file systems), so the cost is a link per object file
//! rather than a download. The mirror then looks exactly like one made by
//! [`clone_mirror`](crate::mirror::clone_mirror) from the URL: upstream
//! branches in `refs/remotes/origin/*`, nothing in `refs/heads/*`, `HEAD` on
//! the default branch, and `remote.origin.url` the **URL** (not the seed), so
//! the first fetch brings it up to date.
//!
//! The seed is only read. Its own branches are not imported (they are the
//! user's work, not upstream); its remote-tracking refs are what it last knew
//! of the upstream, and the mirror inherits that.
//!
//! A seed that cannot stand in for the URL (not a repository, shallow,
//! borrowing objects from another repository, a partial clone, another
//! project's clone, no branches) is refused with [`SeedError::Unusable`] before anything is
//! written, and the caller clones from the URL.

use std::path::Path;

use compact_str::CompactString;

use crate::attach::{normalize_url, origin_url};
use crate::error::GitError;
use crate::mirror::{CloneOutcome, MIRROR_REFSPEC};
use crate::runner::{GitCall, GitRunner, Priority, RepoGuard};

/// Why [`seed_mirror`] did not produce a mirror.
#[derive(Debug, thiserror::Error)]
pub enum SeedError {
    /// The seed cannot stand in for the URL. The text says why, for the user.
    #[error("{0}")]
    Unusable(String),
    /// Git failed while using the seed (a corrupt object store, a full disk).
    #[error(transparent)]
    Git(#[from] GitError),
}

/// What the seed knows of the upstream.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Upstream {
    /// `(branch, commit)` for every upstream branch.
    heads: Vec<(String, String)>,
    default_branch: String,
}

/// The refs of a repository, from `for-each-ref
/// --format=%(refname)%09%(objectname)%09%(symref)`.
#[derive(Debug, Default, PartialEq, Eq)]
struct Refs {
    /// `refs/remotes/origin/<branch>`.
    tracking: Vec<(String, String)>,
    /// What `refs/remotes/origin/HEAD` points at, as a branch name.
    origin_head: Option<String>,
    /// `refs/heads/<branch>`.
    local: Vec<(String, String)>,
}

const LISTING: &str = "--format=%(refname)%09%(objectname)%09%(symref)";

fn parse_refs(listing: &str) -> Refs {
    let mut refs = Refs::default();
    for line in listing.lines() {
        let mut fields = line.split('\t');
        let (Some(name), Some(oid)) = (fields.next(), fields.next()) else {
            continue;
        };
        let symref = fields.next().unwrap_or_default();
        if let Some(branch) = name.strip_prefix("refs/remotes/origin/") {
            if branch == "HEAD" {
                refs.origin_head = symref
                    .strip_prefix("refs/remotes/origin/")
                    .map(str::to_owned);
            } else {
                refs.tracking.push((branch.to_owned(), oid.to_owned()));
            }
        } else if let Some(branch) = name.strip_prefix("refs/heads/") {
            refs.local.push((branch.to_owned(), oid.to_owned()));
        }
    }
    refs
}

/// The upstream a seed describes: its remote-tracking branches, else (a
/// clone made without them) its own branches. The default branch is what
/// `origin/HEAD` names, else `main`, `master`, or the first by name.
fn upstream_of(refs: Refs) -> Option<Upstream> {
    let from_tracking = !refs.tracking.is_empty();
    let mut heads = if from_tracking {
        refs.tracking
    } else {
        refs.local
    };
    heads.sort();
    heads.dedup_by(|a, b| a.0 == b.0);
    let has = |name: &str| heads.iter().any(|(b, _)| b == name);
    let default_branch = refs
        .origin_head
        .filter(|b| from_tracking && has(b))
        .or_else(|| {
            ["main", "master"]
                .into_iter()
                .find(|b| has(b))
                .map(str::to_owned)
        })
        .or_else(|| heads.first().map(|(b, _)| b.clone()))?;
    Some(Upstream {
        heads,
        default_branch,
    })
}

/// The `update-ref --no-deref --stdin` script that leaves exactly the
/// upstream branches in the mirror's `refs/heads` / `refs/remotes`: whatever
/// the clone brought there is deleted, then each upstream branch is set.
fn seed_transaction(existing: &str, upstream: &Upstream) -> String {
    let mut script = String::new();
    for line in existing.lines() {
        let Some(name) = line.split('\t').next().filter(|n| !n.is_empty()) else {
            continue;
        };
        let kept = name
            .strip_prefix("refs/remotes/origin/")
            .is_some_and(|b| upstream.heads.iter().any(|(h, _)| h == b));
        if !kept {
            script.extend(["delete ", name, "\n"]);
        }
    }
    for (branch, oid) in &upstream.heads {
        script.extend(["update refs/remotes/origin/", branch, " ", oid, "\n"]);
    }
    script
}

/// A `git` call that runs inside the seed and cannot wander up into a
/// repository that merely contains it.
fn in_seed<const N: usize>(args: [&str; N], seed: &Path) -> GitCall {
    let mut call = GitCall::new(args)
        .cwd(seed)
        .priority(Priority::Interactive)
        .check(false);
    if let Some(parent) = seed.parent() {
        call = call.env("GIT_CEILING_DIRECTORIES", parent);
    }
    call
}

const PARTIAL_CLONE: &str = "it is a partial clone (some objects are fetched on demand), which \
     would leave the mirror with missing objects";

/// Whether a repository config declares a partial clone:
/// `extensions.partialClone`, `remote.<name>.promisor` or
/// `remote.<name>.partialCloneFilter`. Deliberately loose (any section, any
/// case): refusing a usable seed only costs a download, accepting a partial
/// one breaks the project.
fn declares_partial_clone(config: &str) -> bool {
    config.lines().any(|line| {
        line.split_once('=').is_some_and(|(key, _)| {
            ["partialclone", "promisor", "partialclonefilter"]
                .iter()
                .any(|k| key.trim().eq_ignore_ascii_case(k))
        })
    })
}

/// Whether `objects/pack` holds a `.promisor` marker (what a partial clone
/// leaves next to each pack it fetched from the promisor remote).
async fn has_promisor_pack(packs: &Path) -> bool {
    let Ok(mut dir) = tokio::fs::read_dir(packs).await else {
        return false;
    };
    while let Ok(Some(entry)) = dir.next_entry().await {
        if entry.path().extension().is_some_and(|e| e == "promisor") {
            return true;
        }
    }
    false
}

/// Checks that `seed` can stand in for `url` and reads what it knows of the
/// upstream. Writes nothing.
async fn inspect(runner: &GitRunner, url: &str, seed: &Path) -> Result<Upstream, SeedError> {
    let unusable = |why: &str| SeedError::Unusable(why.to_owned());

    match tokio::fs::metadata(seed).await {
        Ok(m) if m.is_dir() => {}
        Err(e)
            if crate::WINDOWS_SEED_REFUSAL_IS_FINAL && e.kind() != std::io::ErrorKind::NotFound =>
        {
            return Err(GitError::io("stat seed", e).into());
        }
        Ok(_) | Err(_) => return Err(unusable("it is not a directory that exists")),
    }

    // One process: is it a repository, is it shallow, does it borrow objects?
    let probe = runner
        .run(in_seed(
            [
                "rev-parse",
                "--is-shallow-repository",
                "--git-path",
                "objects/info/alternates",
                "--git-path",
                "config",
                "--git-path",
                "objects/pack",
            ],
            seed,
        ))
        .await?;
    if probe.code != 0 {
        return Err(unusable("it is not a git repository"));
    }
    let probe = probe.stdout_lossy();
    let mut lines = probe.lines();
    if lines.next().map(str::trim) == Some("true") {
        return Err(unusable(
            "it is a shallow clone, which is missing history the mirror needs",
        ));
    }
    if let Some(alternates) = lines.next() {
        let alternates = seed.join(alternates.trim());
        if tokio::fs::try_exists(&alternates).await.unwrap_or(false) {
            return Err(unusable(
                "it borrows objects from another repository (alternates)",
            ));
        }
    }
    // A partial clone (`--filter=blob:none`, which Canopy makes) holds only
    // some objects and fetches the rest from its promisor remote on demand.
    // The hard-linked mirror would have the same holes and no promisor to
    // fill them, so every checkout from it would fail. Two cheap signs, no
    // extra process: the repository config, and `.promisor` marker files
    // next to the packs.
    let config = lines.next().map(|l| seed.join(l.trim()));
    let packs = lines.next().map(|l| seed.join(l.trim()));
    if let Some(config) = config
        && let Ok(text) = tokio::fs::read_to_string(&config).await
        && declares_partial_clone(&text)
    {
        return Err(unusable(PARTIAL_CLONE));
    }
    if let Some(packs) = packs
        && has_promisor_pack(&packs).await
    {
        return Err(unusable(PARTIAL_CLONE));
    }

    let listing = runner
        .run(in_seed(
            ["for-each-ref", LISTING, "refs/remotes/origin", "refs/heads"],
            seed,
        ))
        .await?;
    if listing.code != 0 {
        return Err(unusable("its branches cannot be read"));
    }
    let refs = parse_refs(&listing.stdout_lossy());
    let upstream = upstream_of(refs).ok_or_else(|| unusable("it has no branches"))?;

    // Same repository? Its origin is the URL; failing that, it must hold the
    // commit the URL's HEAD is at (a fork or a mirror of the same history).
    let origin = match origin_url(runner, seed, Priority::Interactive).await {
        Ok(origin) => origin,
        Err(e) if crate::WINDOWS_SEED_REFUSAL_IS_FINAL => return Err(e.into()),
        Err(_) => None,
    };
    let matches = origin
        .as_deref()
        .is_some_and(|o| normalize_url(o) == normalize_url(url));
    if !matches && !holds_remote_head(runner, url, seed).await? {
        // No address in the text: it can hold a key.
        return Err(unusable(if origin.is_some() {
            "its origin is another repository"
        } else {
            "it has no origin remote"
        }));
    }
    Ok(upstream)
}

/// Whether `seed` holds the commit the remote's `HEAD` is at. One round trip
/// to the remote, no objects; `false` when the remote cannot be asked, or
/// propagates runner errors when [`crate::WINDOWS_SEED_REFUSAL_IS_FINAL`].
async fn holds_remote_head(runner: &GitRunner, url: &str, seed: &Path) -> Result<bool, GitError> {
    let asked = match runner
        .run(
            GitCall::new(["ls-remote", url, "HEAD"])
                .priority(Priority::Interactive)
                .timeout(runner.config().default_timeout)
                .check(crate::WINDOWS_SEED_REFUSAL_IS_FINAL),
        )
        .await
    {
        Ok(asked) => asked,
        Err(e) if crate::WINDOWS_SEED_REFUSAL_IS_FINAL => return Err(e),
        Err(_) => return Ok(false),
    };
    let head = asked.stdout_lossy();
    let Some(oid) = head
        .lines()
        .find_map(|l| l.split('\t').next())
        .filter(|o| !o.is_empty() && o.bytes().all(|b| b.is_ascii_hexdigit()))
    else {
        return Ok(false);
    };
    let commit = format!("{oid}^{{commit}}");
    match runner
        .run(in_seed(["rev-parse", "--verify", "--quiet", &commit], seed))
        .await
    {
        Ok(o) if crate::WINDOWS_SEED_REFUSAL_IS_FINAL && o.code != 0 && o.code != 1 => {
            Err(GitError::Failed {
                argv: "git rev-parse --verify --quiet".into(),
                code: Some(o.code),
                stderr: crate::error::redact(&String::from_utf8_lossy(&o.stderr)),
            })
        }
        Ok(o) => Ok(o.code == 0),
        Err(e) if crate::WINDOWS_SEED_REFUSAL_IS_FINAL => Err(e),
        Err(_) => Ok(false),
    }
}

/// Makes the bare mirror at `mirror` from `seed`, a local clone of `url`.
///
/// Under the mirror's mutating lock: checks the seed ([`SeedError::Unusable`]
/// if it cannot stand in for the URL; nothing is written), `git clone --bare`
/// of the seed path (hard-linked objects), one `update-ref` transaction that
/// leaves exactly the upstream branches as `refs/remotes/origin/*`, `HEAD` on
/// the default branch, and `remote.origin.url` set to `url`.
///
/// A failure after the check removes the partial mirror, so the caller can
/// clone from the URL straight away.
pub async fn seed_mirror(
    runner: &GitRunner,
    url: &str,
    seed: &Path,
    mirror: &Path,
) -> Result<CloneOutcome, SeedError> {
    if url.is_empty() || url.starts_with('-') {
        return Err(GitError::InvalidInput(format!("source {url:?} looks like an option")).into());
    }
    if !mirror.is_absolute() || !seed.is_absolute() {
        return Err(GitError::InvalidInput("seed and mirror paths must be absolute".into()).into());
    }
    let git_seed = crate::git_path_arg(seed)?;
    let git_mirror = crate::git_path_arg(mirror)?;
    let upstream = inspect(runner, url, seed).await?;
    let guard = runner.lock_repo(mirror).await;
    if tokio::fs::try_exists(mirror)
        .await
        .map_err(|e| GitError::io(format!("stat {}", mirror.display()), e))?
    {
        return Err(GitError::PathExists(mirror.to_owned()).into());
    }
    // Git clones into `.`: the folder that it removes after an error is then
    // always the one that it began in.
    tokio::fs::create_dir_all(mirror)
        .await
        .map_err(|e| GitError::io(format!("create {}", mirror.display()), e))?;
    let result = seed_steps(
        runner,
        &guard,
        url,
        &git_seed,
        &git_mirror,
        mirror,
        &upstream,
    )
    .await;
    if result.is_err() {
        let target = mirror.to_owned();
        match tokio::task::spawn_blocking(move || crate::reaper::remove_dir_all_repairing(&target))
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::warn!(kind = ?e.kind(), "failed to clean up partial mirror");
            }
            Err(e) => {
                tracing::warn!(panic = e.is_panic(), "partial mirror cleanup task failed");
            }
        }
    }
    Ok(result?)
}

async fn seed_steps(
    runner: &GitRunner,
    guard: &RepoGuard,
    url: &str,
    git_seed: &Path,
    git_mirror: &Path,
    mirror: &Path,
    upstream: &Upstream,
) -> Result<CloneOutcome, GitError> {
    let p = Priority::Interactive;
    guard
        .run(
            GitCall::new(["clone", "--bare", "--quiet", "-c"])
                .arg(format!("remote.origin.fetch={MIRROR_REFSPEC}"))
                .arg("-c")
                .arg("core.logAllRefUpdates=true")
                .arg("--")
                .arg(git_seed)
                .arg(".")
                .cwd(git_mirror)
                .priority(p)
                .timeout(runner.config().long_timeout),
        )
        .await?;

    // Whatever refs the clone made (git versions differ in where a bare
    // clone puts a source's branches) are replaced by the seed's upstream.
    let existing = guard
        .run(
            GitCall::new(["for-each-ref", LISTING, "refs/heads", "refs/remotes"])
                .git_dir(mirror)
                .priority(p),
        )
        .await?;
    guard
        .run(
            GitCall::new(["update-ref", "--no-deref", "--stdin"])
                .git_dir(mirror)
                .stdin(seed_transaction(&existing.stdout_lossy(), upstream).into_bytes())
                .priority(p),
        )
        .await?;
    guard
        .run(
            GitCall::new(["symbolic-ref", "HEAD"])
                .arg(format!("refs/heads/{}", upstream.default_branch))
                .git_dir(mirror)
                .priority(p),
        )
        .await?;
    // From here on the mirror belongs to the URL, not to the seed.
    guard
        .run(
            GitCall::new(["config", "remote.origin.url"])
                .arg(url)
                .git_dir(mirror)
                .priority(p),
        )
        .await?;
    Ok(CloneOutcome {
        default_branch: CompactString::from(&upstream.default_branch),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn oid(n: u8) -> String {
        format!("{n:040x}")
    }

    #[test]
    fn partial_clone_config_is_recognised() {
        let partial = "[core]\n\trepositoryformatversion = 1\n[extensions]\n\tpartialClone = origin\n\
                       [remote \"origin\"]\n\tpromisor = true\n\tpartialclonefilter = blob:none\n";
        assert!(declares_partial_clone(partial));
        assert!(declares_partial_clone("[remote \"o\"]\n  Promisor=true\n"));
        let full = "[core]\n\tbare = false\n[remote \"origin\"]\n\turl = /x/promisor\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n";
        assert!(!declares_partial_clone(full));
    }

    #[test]
    fn upstream_comes_from_remote_tracking_refs_not_local_branches() {
        let listing = format!(
            "refs/heads/wip\t{}\t\nrefs/heads/main\t{}\t\n\
             refs/remotes/origin/HEAD\t{}\trefs/remotes/origin/trunk\n\
             refs/remotes/origin/trunk\t{}\t\nrefs/remotes/origin/feature/x\t{}\t\n",
            oid(1),
            oid(2),
            oid(3),
            oid(3),
            oid(4)
        );
        let up = upstream_of(parse_refs(&listing)).expect("an upstream");
        assert_eq!(
            up.heads,
            [
                ("feature/x".to_owned(), oid(4)),
                ("trunk".to_owned(), oid(3))
            ]
        );
        // `origin/HEAD` wins over the usual names.
        assert_eq!(up.default_branch, "trunk");
    }

    #[test]
    fn a_clone_without_tracking_refs_offers_its_own_branches() {
        let listing = format!(
            "refs/heads/dev\t{}\t\nrefs/heads/master\t{}\t\n",
            oid(1),
            oid(2)
        );
        let up = upstream_of(parse_refs(&listing)).expect("an upstream");
        assert_eq!(up.heads.len(), 2);
        assert_eq!(up.default_branch, "master");
        // Neither main nor master: the first by name.
        let up = upstream_of(parse_refs(&format!(
            "refs/heads/zeta\t{}\t\nrefs/heads/alpha\t{}\t\n",
            oid(1),
            oid(2)
        )))
        .expect("an upstream");
        assert_eq!(up.default_branch, "alpha");
        // A dangling `origin/HEAD` is not trusted.
        let up = upstream_of(parse_refs(&format!(
            "refs/remotes/origin/HEAD\t{}\trefs/remotes/origin/gone\nrefs/remotes/origin/main\t{}\t\n",
            oid(1),
            oid(1)
        )))
        .expect("an upstream");
        assert_eq!(up.default_branch, "main");
        assert_eq!(upstream_of(parse_refs("")), None);
    }

    #[test]
    fn the_transaction_keeps_only_upstream() {
        let up = Upstream {
            heads: vec![("main".into(), oid(1)), ("dev".into(), oid(2))],
            default_branch: "main".into(),
        };
        // The clone left a local head, a stale tracking ref and a symref.
        let existing = format!(
            "refs/heads/wip\t{}\t\nrefs/remotes/origin/main\t{}\t\n\
             refs/remotes/origin/old\t{}\t\nrefs/remotes/origin/HEAD\t{}\trefs/remotes/origin/main\n",
            oid(9),
            oid(1),
            oid(8),
            oid(1)
        );
        let script = seed_transaction(&existing, &up);
        assert_eq!(
            script,
            format!(
                "delete refs/heads/wip\ndelete refs/remotes/origin/old\n\
                 delete refs/remotes/origin/HEAD\n\
                 update refs/remotes/origin/main {}\nupdate refs/remotes/origin/dev {}\n",
                oid(1),
                oid(2)
            )
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn unix_origin_timeout_still_uses_seed_via_remote_head() {
        use std::os::unix::fs::PermissionsExt as _;
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path();
        let (sd, mir, bin) = (p.join("sd"), p.join("m"), p.join("g"));
        let r0 = GitRunner::new(crate::RunnerConfig::default());
        let init = ["init", "-b", "main", sd.to_str().unwrap()];
        r0.run(GitCall::new(init)).await.unwrap();
        let cmd = "-c user.name=a -c user.email=a@b commit --allow-empty -m x";
        r0.run(GitCall::new(cmd.split(' ')).cwd(&sd)).await.unwrap();
        let sh = "#!/bin/sh\ncase \"$*\" in *\"--get remote.origin.url\"*) exec sleep 60;; esac\nexec git \"$@\"\n";
        std::fs::write(&bin, sh).unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut cfg = crate::RunnerConfig::default();
        (cfg.git_bin, cfg.default_timeout) = (bin, std::time::Duration::from_secs(3));
        let (run, url) = (GitRunner::new(cfg), format!("file://{}", sd.display()));
        let out = seed_mirror(&run, &url, &sd, &mir).await.unwrap();
        assert_eq!(out.default_branch, "main");
    }

    async fn inspect_with_stalled_remote_head() -> SeedError {
        let tmp = tempfile::tempdir().unwrap();
        let sd = tmp.path().join("sd");
        let r0 = GitRunner::new(crate::RunnerConfig::default());
        r0.run(GitCall::new(["init", "-b", "main"]).arg(&sd))
            .await
            .unwrap();
        let cmd = "-c user.name=a -c user.email=a@b commit --allow-empty -m x";
        r0.run(GitCall::new(cmd.split(' ')).cwd(&sd)).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            if let Ok((_sock, _)) = listener.accept().await {
                let _ = tx.send(());
                std::future::pending::<()>().await;
            }
        });
        let cfg = crate::RunnerConfig {
            default_timeout: std::time::Duration::from_millis(1500),
            extra_env: vec![
                ("HTTP_PROXY".into(), "".into()),
                ("http_proxy".into(), "".into()),
                ("NO_PROXY".into(), "127.0.0.1".into()),
                ("no_proxy".into(), "127.0.0.1".into()),
            ],
            ..crate::RunnerConfig::default()
        };
        let run = GitRunner::new(cfg);
        let url = format!("http://127.0.0.1:{port}/repo.git");
        let err = inspect(&run, &url, &sd).await.unwrap_err();
        server.abort();
        assert!(rx.await.is_ok(), "ls-remote did not reach local listener");
        err
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_remote_head_timeout_propagates_git_error() {
        let err = inspect_with_stalled_remote_head().await;
        assert!(
            matches!(err, SeedError::Git(GitError::Timeout { .. })),
            "{err}"
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn unix_remote_head_timeout_remains_unusable() {
        let err = inspect_with_stalled_remote_head().await;
        assert!(matches!(err, SeedError::Unusable(_)), "{err}");
    }

    async fn inspect_with_missing_remote_head() -> SeedError {
        let (tmp, cfg) = (tempfile::tempdir().unwrap(), crate::RunnerConfig::default());
        let (sd, run) = (tmp.path().join("sd"), GitRunner::new(cfg));
        std::fs::create_dir(&sd).unwrap();
        let ci = "init -b main|-c user.name=a -c user.email=a@b commit --allow-empty -m x";
        for a in ci.split('|') {
            run.run(GitCall::new(a.split(' ')).cwd(&sd)).await.unwrap();
        }
        let m = tmp.path().join("m.git");
        let raw = m.to_string_lossy().replace('\\', "/");
        let pre = if raw.starts_with('/') { "" } else { "/" };
        inspect(&run, &format!("file://{pre}{raw}"), &sd)
            .await
            .unwrap_err()
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_remote_head_nonzero_exit_propagates_failed() {
        let e = inspect_with_missing_remote_head().await;
        assert!(matches!(e, SeedError::Git(GitError::Failed { .. })), "{e}");
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn unix_remote_head_nonzero_exit_remains_unusable() {
        let e = inspect_with_missing_remote_head().await;
        assert!(matches!(e, SeedError::Unusable(_)), "{e}");
    }
}
