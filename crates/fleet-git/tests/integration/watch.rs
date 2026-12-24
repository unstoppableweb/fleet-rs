//! `MirrorWatcher` against a real mirror and real worktrees, through the real
//! OS watcher (`FSEvents` on macOS): a small set of end-to-end checks.
//!
//! What the watcher decides without the OS (which paths mean what, how events
//! coalesce and flush, the start-up probe's rules) is pinned deterministically
//! by the unit tests in `src/watch.rs` (virtual time, synthetic events); this
//! file is for what only the real thing can show. It never assumes how soon
//! the OS reports a change: a test waits for the event it needs, with a
//! deadline that is only reached when something is really broken, and an
//! action whose event does not come is repeated with a fresh change (a stream
//! on a loaded machine can swallow one). Negative checks ("nothing else was
//! reported") are not made here at all: stale events from building the fixture
//! reach a new stream late and in no useful order, so silence proves nothing.

use crate::common;

use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use common::{add_wt, commit_file, fixture, git};
use fleet_git::{MirrorWatcher, Priority, Roots, WatchConfig, WatchEvent, status, worktree};
use tokio::sync::mpsc::Receiver;

/// Holds the process's one turn at watching a directory: several `FSEvents`
/// streams being set up and torn down at once starve each other on a loaded
/// machine, so the tests of this file take turns whatever `RUST_TEST_THREADS`
/// is.
async fn exclusive() -> tokio::sync::MutexGuard<'static, ()> {
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    TURN.lock().await
}

/// How long to wait for the OS to report something. `FSEvents` can be minutes
/// behind on a loaded host; this is only reached when the event is missing.
const EVENT_WAIT: Duration = Duration::from_secs(300);

/// How long one attempt waits before repeating its action, so a slow event can
/// arrive before another filesystem change is made.
const ATTEMPT: Duration = Duration::from_secs(60);

/// Whether `ev` names the worktree `name`.
fn names(ev: &WatchEvent, name: &str) -> bool {
    matches!(ev, WatchEvent::WorktreesDirty(names) if names.iter().any(|n| n == name))
}

/// Waits up to `limit` for an event satisfying `hit`; returns whether it came.
async fn heard(
    rx: &mut Receiver<WatchEvent>,
    limit: Duration,
    hit: impl Fn(&WatchEvent) -> bool,
) -> Result<bool> {
    let deadline = Instant::now() + limit;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left, rx.recv()).await {
            Ok(Some(ev)) if hit(&ev) => return Ok(true),
            Ok(Some(_)) => {}
            Ok(None) => bail!("the channel closed"),
            Err(_) => return Ok(false),
        }
    }
}

/// Waits up to [`EVENT_WAIT`] for an event satisfying `hit`.
async fn wait_for(
    rx: &mut Receiver<WatchEvent>,
    what: &str,
    hit: impl Fn(&WatchEvent) -> bool,
) -> Result<()> {
    if heard(rx, EVENT_WAIT, hit).await? {
        Ok(())
    } else {
        bail!("no {what} within {EVENT_WAIT:?}")
    }
}

/// Runs `act` (with its round number), waiting [`ATTEMPT`] for an event
/// satisfying `hit` after each, until one comes or [`EVENT_WAIT`] passes.
async fn until(
    rx: &mut Receiver<WatchEvent>,
    what: &str,
    mut act: impl AsyncFnMut(u32) -> Result<()>,
    hit: impl Fn(&WatchEvent) -> bool,
) -> Result<()> {
    let deadline = Instant::now() + EVENT_WAIT;
    for round in 0.. {
        act(round).await?;
        if heard(rx, ATTEMPT, &hit).await? {
            return Ok(());
        }
        if Instant::now() > deadline {
            break;
        }
    }
    bail!("no {what} within {EVENT_WAIT:?}")
}

/// The watcher of `mirror`, with its control directory beside the fixture.
fn watch(fx: &common::Fixture, cfg: WatchConfig) -> Result<(MirrorWatcher, Receiver<WatchEvent>)> {
    Ok(MirrorWatcher::start(&fx.mirror, &fx.path("control"), cfg)?)
}

/// Gives a real `FSEvents` stream enough time to prove it is live under load.
fn test_watch_config() -> WatchConfig {
    WatchConfig {
        probe_wait: EVENT_WAIT,
        ..WatchConfig::default()
    }
}

/// A proven watch reports the first change made after `start`, and the probe
/// leaves nothing behind. If `start` had to return an unproven stream, confirm
/// delivery for `worktrees/` before making the one-shot write.
#[tokio::test]
async fn a_change_made_right_after_start_is_reported() -> Result<()> {
    let _alone = exclusive().await;
    let fx = fixture().await?;
    let a = add_wt(&fx, "early").await?;
    let admin = worktree::admin_for_path(&fx.mirror, &a)
        .await?
        .ok_or_else(|| anyhow::anyhow!("worktree not registered"))?;
    let (w, mut rx) = watch(&fx, test_watch_config())?;
    if !w.has_delivered(Roots::WORKTREES) {
        let worktrees = fx.mirror.join("worktrees");
        until(
            &mut rx,
            "delivery for worktrees/ after an unproven start",
            async |round| {
                std::fs::create_dir(worktrees.join(format!("ready-{round}")))?;
                Ok(())
            },
            |ev| match ev {
                WatchEvent::WorktreesDirty(names) => {
                    names.iter().any(|name| name.starts_with("ready-"))
                }
                _ => false,
            },
        )
        .await?;
    }
    // Any worktree-state file will do; `ORIG_HEAD` is one the watcher reports.
    std::fs::write(
        fx.mirror
            .join("worktrees")
            .join(admin.as_str())
            .join("ORIG_HEAD"),
        "0000000000000000000000000000000000000000\n",
    )?;
    wait_for(&mut rx, &format!("WorktreesDirty({admin})"), |ev| {
        names(ev, &admin)
    })
    .await?;
    // The probe, which writes into every watched root, left nothing behind.
    // Only macOS probes, so elsewhere the control directory is never made.
    for dir in [
        fx.mirror.clone(),
        fx.mirror.join("worktrees"),
        fx.mirror.join("refs"),
        fx.path("control"),
    ] {
        if !dir.exists() {
            continue;
        }
        let strays: Vec<_> = std::fs::read_dir(&dir)?
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with(".fleet-probe"))
            .collect();
        assert!(
            strays.is_empty(),
            "probe files left behind in {}: {strays:?}",
            dir.display()
        );
    }
    Ok(())
}

/// The same for a user's repository, which the probe must never write to: it
/// uses the control directory it is given. Once a real event has come the
/// stream says so.
#[tokio::test]
async fn a_change_right_after_start_repo_is_reported_and_the_repo_is_not_written_to() -> Result<()>
{
    let _alone = exclusive().await;
    let fx = fixture().await?;
    let common = fx.source.join(".git");
    let (w, mut rx) = MirrorWatcher::start_repo(&common, &fx.path("control"), test_watch_config())?;
    // No probe file was ever put in the repository.
    let inside: Vec<_> = std::fs::read_dir(&common)?
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with(".fleet-probe"))
        .collect();
    assert!(
        inside.is_empty(),
        "the user's repository was written to: {inside:?}"
    );
    // A commit in the main checkout, at once, is reported as the main checkout.
    commit_file(&fx.source, "right-away.txt")?;
    wait_for(&mut rx, "WorktreesDirty(.)", |ev| names(ev, ".")).await?;
    assert!(
        w.has_delivered(Roots::COMMON),
        "a real event arrived, so the stream has delivered for the common dir"
    );
    // ... but a commit in the main checkout says nothing about `worktrees/`,
    // where the linked worktrees' state is.
    assert!(
        !cfg!(target_os = "macos") || !w.has_delivered(Roots::WORKTREES),
        "one root's event must not vouch for another"
    );
    Ok(())
}

/// A commit in a worktree is reported as that worktree.
#[tokio::test]
async fn a_commit_in_a_worktree_is_reported_as_that_worktree() -> Result<()> {
    let _alone = exclusive().await;
    let fx = fixture().await?;
    let a = add_wt(&fx, "alpha").await?;
    let local_ref = git(&a, &["symbolic-ref", "HEAD"])?;
    let (_w, mut rx) = watch(&fx, test_watch_config())?;
    until(
        &mut rx,
        "WorktreesDirty(alpha)",
        async |round| commit_file(&a, &format!("x{round}.txt")),
        |ev| names(ev, "alpha"),
    )
    .await?;
    until(
        &mut rx,
        "LocalRefsChanged(alpha)",
        async |round| commit_file(&a, &format!("local-ref{round}.txt")),
        |ev| matches!(ev, WatchEvent::LocalRefsChanged(refs) if refs.iter().any(|reference| reference == local_ref.trim())),
    )
    .await
}

/// A remote-tracking ref update, which is what a fetch writes, is reported.
#[tokio::test]
async fn a_remote_ref_update_is_reported() -> Result<()> {
    let _alone = exclusive().await;
    let fx = fixture().await?;
    let (_w, mut rx) = watch(&fx, test_watch_config())?;
    let tip = git(&fx.mirror, &["rev-parse", "refs/remotes/origin/main"])?;
    until(
        &mut rx,
        "RefsChanged",
        async |round| {
            git(
                &fx.mirror,
                &["update-ref", &format!("refs/remotes/origin/m{round}"), &tip],
            )
            .map(drop)
        },
        |ev| *ev == WatchEvent::RefsChanged,
    )
    .await
}

/// Adds worktrees until one is reported (see [`until`]) or `wait` passes;
/// returns it. One that is not reported is removed again and replaced.
async fn add_until_reported(
    fx: &common::Fixture,
    rx: &mut Receiver<WatchEvent>,
    base: &str,
    wait: Duration,
) -> Result<std::path::PathBuf> {
    let deadline = Instant::now() + wait;
    for n in 0.. {
        let path = add_wt(fx, &format!("{base}{n}")).await?;
        let name = worktree::admin_for_path(&fx.mirror, &path)
            .await?
            .ok_or_else(|| anyhow::anyhow!("worktree not registered"))?;
        if heard(rx, ATTEMPT, |ev| names(ev, &name)).await? {
            return Ok(path);
        }
        worktree::remove(
            &fx.runner,
            &fx.mirror,
            &path,
            &fx.path("trash"),
            Priority::Interactive,
        )
        .await?;
        if Instant::now() > deadline {
            break;
        }
    }
    bail!("no added worktree was reported within {wait:?}")
}

/// How long one watcher gets to show it works on this host before it is
/// replaced by a fresh one (see the test below).
const STREAM_WAIT: Duration = EVENT_WAIT;

/// One run of the re-watch scenario on one watcher; `false` if the host's
/// event service did not deliver what the scenario needs in time.
async fn rewatch_scenario(fx: &common::Fixture) -> Result<bool> {
    let (_w, mut rx) = watch(fx, test_watch_config())?;
    let deadline = Instant::now() + 2 * STREAM_WAIT;
    for round in 0.. {
        let Ok(a) = add_until_reported(fx, &mut rx, &format!("first{round}-"), STREAM_WAIT).await
        else {
            return Ok(false);
        };
        worktree::remove(
            &fx.runner,
            &fx.mirror,
            &a,
            &fx.path("trash"),
            Priority::Interactive,
        )
        .await?;
        std::fs::remove_dir(fx.mirror.join("worktrees"))?;
        // The watcher rebuilds the stream before it delivers the `Overflow` for
        // the loss of `worktrees/`, so a worktree added after that is the
        // stream's own to report.
        if heard(&mut rx, ATTEMPT, |ev| *ev == WatchEvent::Overflow).await? {
            break;
        }
        if Instant::now() > deadline {
            return Ok(false);
        }
    }
    Ok(add_until_reported(fx, &mut rx, "second", STREAM_WAIT)
        .await
        .is_ok())
}

/// After the fixture deletes the empty `worktrees/` directory, the watcher
/// rebuilds its stream (probed like the first) and still sees the next one.
///
/// What this needs from the host is more than the other tests do: the deletion
/// of `worktrees/` must itself be *reported* (that is what triggers the
/// rebuild), and on a machine so loaded that `fseventsd` is minutes behind (load
/// in the 40s and up on this laptop) it is not, or the stream is not live at all
/// (a watcher can only report a worktree it was live for). A watcher that does
/// not get through the scenario in that time is replaced by a fresh one, and the
/// test fails only if three of them in a row do not.
#[tokio::test]
async fn the_next_worktree_is_seen_after_worktrees_dir_was_deleted() -> Result<()> {
    let _alone = exclusive().await;
    for _ in 0..3 {
        let fx = fixture().await?;
        if rewatch_scenario(&fx).await? {
            return Ok(());
        }
    }
    bail!(
        "no watcher got through the scenario (an Overflow after the deletion, then the next worktree)"
    )
}

/// Dropping the watcher closes the channel (after whatever was on its way).
#[tokio::test]
async fn dropping_the_watcher_closes_the_channel() -> Result<()> {
    let _alone = exclusive().await;
    let fx = fixture().await?;
    let (w, mut rx) = watch(&fx, test_watch_config())?;
    drop(w);
    let closed =
        tokio::time::timeout(EVENT_WAIT, async { while rx.recv().await.is_some() {} }).await;
    assert!(closed.is_ok(), "the channel stayed open after the drop");
    Ok(())
}

/// Reading status is read-only: it writes nothing into the worktree's admin
/// directory, so it cannot feed back into the watcher. (Checked on the files
/// themselves, which is deterministic; watching for the absence of an event
/// would not be.)
#[tokio::test]
async fn reading_status_does_not_write_into_the_admin_dir() -> Result<()> {
    let fx = fixture().await?;
    let a = add_wt(&fx, "quiet").await?;
    std::fs::write(a.join("u.txt"), "x")?;
    let admin = worktree::admin_for_path(&fx.mirror, &a)
        .await?
        .ok_or_else(|| anyhow::anyhow!("worktree not registered"))?;
    let dir = fx.mirror.join("worktrees").join(admin.as_str());
    let snapshot = |dir: &Path| -> Result<Vec<(String, std::time::SystemTime)>> {
        let mut out = Vec::new();
        for entry in walk(dir)? {
            out.push((
                entry.display().to_string(),
                std::fs::metadata(&entry)?.modified()?,
            ));
        }
        out.sort();
        Ok(out)
    };
    let before = snapshot(&dir)?;
    for _ in 0..5 {
        status(&fx.runner, &a, Priority::Visible).await?;
    }
    assert_eq!(
        before,
        snapshot(&dir)?,
        "status wrote into {}",
        dir.display()
    );
    Ok(())
}

/// Every file under `dir`.
fn walk(dir: &Path) -> Result<Vec<std::path::PathBuf>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            out.extend(walk(&path)?);
        } else {
            out.push(path);
        }
    }
    Ok(out)
}
