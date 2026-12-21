//! `read_origin_url` (config files, no process) against `git config --get`
//! (the reference) on real repositories.

use crate::common;

use std::path::Path;

use anyhow::Result;
use common::{git, make_source, test_runner};
use fleet_git::Priority;
use fleet_git::attach::{OriginRead, origin_url, read_origin_url};

/// What the fast reader and git say about `checkout`; they must agree
/// whenever the reader decides.
async fn both(checkout: &Path) -> Result<(OriginRead, Option<String>)> {
    let runner = test_runner();
    let by_git = origin_url(&runner, checkout, Priority::Interactive).await?;
    Ok((read_origin_url(checkout), by_git))
}

#[tokio::test]
async fn the_reader_agrees_with_git_wherever_it_decides() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = common::canon(tmp.path())?;

    // A main checkout with an origin.
    let main = root.join("main");
    make_source(&main, "main", 2)?;
    git(
        &main,
        &["remote", "add", "origin", "https://h.test/o/r.git"],
    )?;
    git(&main, &["remote", "add", "up", "https://h.test/o/up.git"])?;
    let (fast, slow) = both(&main).await?;
    assert_eq!(fast, OriginRead::Url("https://h.test/o/r.git".into()));
    assert_eq!(slow.as_deref(), Some("https://h.test/o/r.git"));

    // A linked worktree reads the common dir's config.
    let linked = root.join("linked");
    git(
        &main,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "feat",
            linked.to_str().unwrap_or_default(),
        ],
    )?;
    let (fast, slow) = both(&linked).await?;
    assert_eq!(fast, OriginRead::Url("https://h.test/o/r.git".into()));
    assert_eq!(slow.as_deref(), Some("https://h.test/o/r.git"));

    // A checkout whose git dir lives elsewhere (`.git` is a file).
    // Use forward slashes on Windows so `git clone` writes a plain (unescaped)
    // `remote.origin.url` that the fast config reader can parse directly; backslashed
    // Windows paths are escaped in git config and intentionally fall back to `NeedsGit`.
    let separate = root.join("separate");
    let gitdir = root.join("separate-git-dir");
    let main_source = if cfg!(windows) {
        main.to_string_lossy().replace('\\', "/")
    } else {
        main.to_str().unwrap_or_default().to_owned()
    };
    git(
        &root,
        &[
            "clone",
            "-q",
            "--separate-git-dir",
            gitdir.to_str().unwrap_or_default(),
            &main_source,
            "separate",
        ],
    )?;
    let (fast, slow) = both(&separate).await?;
    assert_eq!(slow.as_deref(), Some(main_source.as_str()));
    assert_eq!(fast, OriginRead::Url(main_source));

    // No origin at all.
    let bare_remote = root.join("lonely");
    make_source(&bare_remote, "main", 1)?;
    let (fast, slow) = both(&bare_remote).await?;
    assert_eq!((fast, slow), (OriginRead::NoOrigin, None));

    // An include makes the reader step back: git decides.
    let included = root.join("included");
    make_source(&included, "main", 1)?;
    std::fs::write(
        included.join(".git/extra"),
        "[remote \"origin\"]\n\turl = https://inc.test/x.git\n",
    )?;
    git(&included, &["config", "include.path", "extra"])?;
    let (fast, slow) = both(&included).await?;
    assert_eq!(fast, OriginRead::NeedsGit);
    assert_eq!(slow.as_deref(), Some("https://inc.test/x.git"));

    // Not a checkout, or a subdirectory of one: git decides.
    assert_eq!(read_origin_url(&root.join("missing")), OriginRead::NeedsGit);
    assert_eq!(read_origin_url(&main.join("d0")), OriginRead::NeedsGit);
    Ok(())
}
