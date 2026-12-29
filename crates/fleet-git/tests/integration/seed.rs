//! Building a mirror from a local clone (a seed), against real git on temp
//! repositories only.

use crate::common;

#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};

use anyhow::Result;
use common::{commit_file, git, make_source, test_runner};
use fleet_git::seed::{SeedError, seed_mirror};
use fleet_git::{GitError, Priority, mirror};

const P: Priority = Priority::Interactive;

struct World {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    /// The "remote": a repository the seed was cloned from.
    upstream: PathBuf,
    /// `upstream`, as the URL a project is added with.
    url: String,
    seed: PathBuf,
    mirror: PathBuf,
}

/// An upstream with `main`, `feature/x` and a tag, and a clone of it that has
/// work of its own: a local branch, an uncommitted file. The upstream then
/// moves on, which the seed does not know.
fn world() -> Result<World> {
    let tmp = tempfile::tempdir()?;
    let root = common::canon(tmp.path())?;
    let upstream = root.join("upstream");
    make_source(&upstream, "main", 40)?;
    git(&upstream, &["branch", "feature/x"])?;
    git(&upstream, &["tag", "v1"])?;
    commit_file(&upstream, "second")?;
    let seed = root.join("seed");
    git(
        &root,
        &["clone", "-q", upstream.to_str().unwrap_or_default(), "seed"],
    )?;
    git(&seed, &["checkout", "-q", "-b", "wip"])?;
    commit_file(&seed, "my-work")?;
    std::fs::write(seed.join("untracked.txt"), "keep me")?;
    commit_file(&upstream, "third")?;
    let url = upstream.to_str().unwrap_or_default().to_owned();
    Ok(World {
        mirror: root.join("m").join("p.git"),
        _tmp: tmp,
        root,
        upstream,
        url,
        seed,
    })
}

/// Everything about a repository the seed must keep exactly as it was.
fn fingerprint(repo: &Path) -> Result<String> {
    Ok([
        git(repo, &["for-each-ref"])?,
        git(repo, &["status", "--porcelain=v1", "-uall"])?,
        git(repo, &["rev-parse", "HEAD"])?,
        git(repo, &["config", "--list", "--local"])?,
    ]
    .join("\n--\n"))
}

fn refs(mirror: &Path) -> Result<Vec<String>> {
    Ok(git(mirror, &["for-each-ref", "--format=%(refname)"])?
        .lines()
        .map(str::to_owned)
        .collect())
}

/// A file under `objects/` (a pack or a loose object).
#[cfg(unix)]
fn first_object_file(objects: &Path) -> Result<PathBuf> {
    for entry in std::fs::read_dir(objects)? {
        let path = entry?.path();
        if path.file_name().is_some_and(|n| n == "info") {
            continue;
        }
        if path.is_dir() {
            if let Ok(found) = first_object_file(&path) {
                return Ok(found);
            }
        } else {
            return Ok(path);
        }
    }
    anyhow::bail!("no object file under {}", objects.display())
}

#[tokio::test]
async fn a_seeded_mirror_looks_like_a_cloned_one_and_fetches_from_the_url() -> Result<()> {
    let w = world()?;
    let runner = test_runner();
    let before = fingerprint(&w.seed)?;

    let out = seed_mirror(&runner, &w.url, &w.seed, &w.mirror).await?;
    assert_eq!(out.default_branch, "main");
    let spawned = runner.stats().spawned_total;

    // The same ref namespace a network clone makes: upstream branches and
    // tags only, none of the seed's own work.
    let refs = refs(&w.mirror)?;
    assert!(
        refs.contains(&"refs/remotes/origin/main".to_owned()),
        "{refs:?}"
    );
    assert!(
        refs.contains(&"refs/remotes/origin/feature/x".to_owned()),
        "{refs:?}"
    );
    assert!(refs.contains(&"refs/tags/v1".to_owned()), "{refs:?}");
    assert!(
        !refs
            .iter()
            .any(|r| r.starts_with("refs/heads/") || r.contains("wip")),
        "the seed's own branches are not upstream: {refs:?}"
    );
    assert_eq!(
        git(&w.mirror, &["symbolic-ref", "HEAD"])?,
        "refs/heads/main"
    );
    assert_eq!(mirror::default_branch(&runner, &w.mirror, P).await?, "main");
    assert_eq!(
        mirror::default_base_ref(&runner, &w.mirror, "main", P).await?,
        "refs/remotes/origin/main"
    );

    // The mirror belongs to the URL now.
    assert_eq!(
        git(&w.mirror, &["config", "--get", "remote.origin.url"])?,
        w.url
    );
    assert_eq!(
        git(&w.mirror, &["config", "--get-all", "remote.origin.fetch"])?,
        mirror::MIRROR_REFSPEC
    );
    assert_eq!(
        git(&w.mirror, &["config", "--get", "core.logAllRefUpdates"])?,
        "true"
    );
    assert!(
        git(&w.mirror, &["config", "--get", "remote.origin.mirror"]).is_err(),
        "a seeded mirror is not a `--mirror` clone"
    );

    // No download: the object files are the seed's own, hard-linked.
    #[cfg(unix)]
    {
        let object = first_object_file(&w.seed.join(".git").join("objects"))?;
        let rel = object.strip_prefix(w.seed.join(".git"))?;
        let linked = std::fs::metadata(w.mirror.join(rel))?;
        let original = std::fs::metadata(&object)?;
        assert_eq!(
            (linked.dev(), linked.ino()),
            (original.dev(), original.ino())
        );
    }

    // Behind by the commit the upstream made after the seed was cloned; one
    // fetch from the URL brings it up to date.
    let stale = git(&w.mirror, &["rev-parse", "refs/remotes/origin/main"])?;
    mirror::fetch(&runner, &w.mirror, P).await?;
    let now = git(&w.mirror, &["rev-parse", "refs/remotes/origin/main"])?;
    assert_ne!(stale, now);
    assert_eq!(now, git(&w.upstream, &["rev-parse", "main"])?);

    // The seed is exactly as it was: branches, files, config.
    assert_eq!(fingerprint(&w.seed)?, before);
    assert_eq!(
        std::fs::read_to_string(w.seed.join("untracked.txt"))?,
        "keep me"
    );
    // 8 processes: probe, refs and origin of the seed, then clone, refs,
    // update-ref, symbolic-ref and config of the mirror.
    assert_eq!(spawned, 8, "{:?}", runner.stats());
    Ok(())
}

async fn refused(w: &World, seed: &Path, url: &str) -> Result<String> {
    let runner = test_runner();
    match seed_mirror(&runner, url, seed, &w.mirror).await {
        Err(SeedError::Unusable(why)) => {
            assert!(!w.mirror.exists(), "a refused seed leaves nothing behind");
            Ok(why)
        }
        other => anyhow::bail!("expected the seed to be refused, got {other:?}"),
    }
}

#[tokio::test]
async fn seeds_that_cannot_stand_in_for_the_url_are_refused_before_anything_is_written()
-> Result<()> {
    let w = world()?;

    let missing = w.root.join("nope");
    assert!(refused(&w, &missing, &w.url).await?.contains("exists"));

    // A plain directory inside some other repository is not a repository.
    let inside = w.upstream.join("plain");
    std::fs::create_dir_all(&inside)?;
    assert!(
        refused(&w, &inside, &w.url)
            .await?
            .contains("not a git repository")
    );

    // Shallow: history the mirror would be missing.
    let shallow = w.root.join("shallow");
    git(
        &w.root,
        &[
            "clone",
            "-q",
            "--depth",
            "1",
            &format!("file://{}", w.url),
            "shallow",
        ],
    )?;
    assert!(refused(&w, &shallow, &w.url).await?.contains("shallow"));

    // Partial (Canopy clones with `--filter=blob:none`): the mirror would
    // inherit the missing objects without the promisor remote that fills them.
    git(&w.upstream, &["config", "uploadpack.allowFilter", "true"])?;
    let partial = w.root.join("partial");
    git(
        &w.root,
        &[
            "clone",
            "-q",
            "--filter=blob:none",
            &format!("file://{}", w.url),
            "partial",
        ],
    )?;
    assert!(
        refused(&w, &partial, &w.url).await?.contains("partial"),
        "the config check"
    );
    // Even with the config scrubbed, the `.promisor` pack markers give it away.
    for key in ["remote.origin.promisor", "remote.origin.partialclonefilter"] {
        git(&partial, &["config", "--unset-all", key])?;
    }
    assert!(
        refused(&w, &partial, &w.url).await?.contains("partial"),
        "the .promisor marker check"
    );

    // Objects that live in another repository.
    let shared = w.root.join("shared");
    git(&w.root, &["clone", "-q", "--shared", &w.url, "shared"])?;
    assert!(refused(&w, &shared, &w.url).await?.contains("alternates"));

    // Another project's clone.
    let other_remote = w.root.join("other");
    make_source(&other_remote, "main", 3)?;
    let other = w.root.join("other-clone");
    git(
        &w.root,
        &[
            "clone",
            "-q",
            other_remote.to_str().unwrap_or_default(),
            "other-clone",
        ],
    )?;
    let address = "https://example.invalid/o/r.git?token=made-up-key";
    git(&other, &["remote", "set-url", "origin", address])?;
    let why = refused(&w, &other, &w.url).await?;
    assert_eq!(why, "its origin is another repository");

    // No branches at all.
    let empty = w.root.join("empty");
    std::fs::create_dir_all(&empty)?;
    git(&empty, &["init", "-q"])?;
    git(&empty, &["remote", "add", "origin", &w.url])?;
    assert!(refused(&w, &empty, &w.url).await?.contains("no branches"));

    // Options and relative paths are not smuggled in.
    let runner = test_runner();
    for (url, seed) in [
        ("--upload-pack=x", w.seed.as_path()),
        (w.url.as_str(), Path::new("seed")),
    ] {
        let err = seed_mirror(&runner, url, seed, &w.mirror)
            .await
            .expect_err("refused");
        assert!(
            matches!(err, SeedError::Git(GitError::InvalidInput(_))),
            "{err:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_clone_with_another_origin_is_accepted_when_it_holds_the_remote_head() -> Result<()> {
    let w = world()?;
    // A fork or a relocated clone: same history, origin named differently.
    git(
        &w.seed,
        &[
            "remote",
            "set-url",
            "origin",
            "https://example.invalid/fork.git",
        ],
    )?;
    // The upstream's `HEAD` commit is `third`, which the seed has not got.
    let why = refused(&w, &w.seed, &w.url).await?;
    assert!(why.contains("another repository"), "{why}");
    // Once the seed has the commit the URL's HEAD is at, it qualifies.
    git(&w.seed, &["fetch", "-q", &w.url, "main"])?;
    let runner = test_runner();
    let out = seed_mirror(&runner, &w.url, &w.seed, &w.mirror).await?;
    assert_eq!(out.default_branch, "main");
    assert_eq!(
        git(&w.mirror, &["config", "--get", "remote.origin.url"])?,
        w.url
    );
    Ok(())
}

#[tokio::test]
async fn a_second_seeding_into_the_same_place_is_refused_and_the_first_stays() -> Result<()> {
    let w = world()?;
    let runner = test_runner();
    seed_mirror(&runner, &w.url, &w.seed, &w.mirror).await?;
    let err = seed_mirror(&runner, &w.url, &w.seed, &w.mirror)
        .await
        .expect_err("exists");
    assert!(
        matches!(err, SeedError::Git(GitError::PathExists(_))),
        "{err:?}"
    );
    assert!(w.mirror.join("HEAD").exists());
    Ok(())
}
