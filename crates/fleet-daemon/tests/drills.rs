//! Failure drills (PLAN Phase 8.2) that can run inside one process: a harness
//! process dying mid-turn, a subscriber that stops reading, and a full disk.
//! The drills that need a real daemon process (SIGKILL, SIGTERM with hundreds
//! of live sessions) are in `crates/fleetd/tests/drills.rs`.
//!
//! The question each one answers is the same: what does a client see, what
//! stays consistent, and does the system recover by itself.

#![expect(
    clippy::unwrap_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::event::{EventKind, TurnInput, TurnOutcome};
use fleet_core::model::{
    HarnessKind, HarnessRef, ProjectSource, Session, SessionState, WorktreeOrigin,
};
use fleet_core::{ProjectId, SessionId, WorktreeId};
use fleet_daemon::bus::Delivery;
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::Topics;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::CreateSession;
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const WAIT: Duration = Duration::from_secs(30);
/// Sessions in the slow-subscriber drill.
const SESSIONS: u32 = 130;

// ---- rig ---------------------------------------------------------------------

struct Rig {
    kernel: Arc<Kernel>,
    supervisor: Supervisor,
    cwd: TempDir,
    /// Keeps the data root alive (unless it lives on a custom volume).
    _home: Option<TempDir>,
}

fn limits(max_live: u32) -> Limits {
    Limits {
        max_live_sessions: max_live,
        max_starting: 16,
        idle_park_after: Duration::from_secs(3600),
        ..Limits::default()
    }
}

async fn open_at(home: &Path, max_live: u32) -> TestResult<(Arc<Kernel>, Supervisor)> {
    let supervisor = Supervisor::new();
    let drivers = DriverRegistry::new().with(Arc::new(
        FakeDriver::new(FakeConfig::default()).with_supervisor(supervisor.clone()),
    ));
    let config = DaemonConfig {
        limits: limits(max_live).into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    let kernel =
        fleet_daemon::test_support::open(Paths::new(home), config, drivers, supervisor.clone())
            .await?;
    Ok((kernel, supervisor))
}

async fn rig(max_live: u32) -> TestResult<Rig> {
    let home = tempfile::tempdir()?;
    let (kernel, supervisor) = open_at(home.path(), max_live).await?;
    Ok(Rig {
        kernel,
        supervisor,
        cwd: tempfile::tempdir()?,
        _home: Some(home),
    })
}

fn create_req(cwd: &Path, agent: &str, worktree: Option<WorktreeId>) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        speed: None,
        mcp_servers: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: Some(agent.into()),
        },
        worktree,
        cwd: worktree.is_none().then(|| cwd.to_owned()),
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        initial_prompt: None,
        no_endpoint: true,
        reasoning_effort: None,
        plugins: Some(Vec::new()),
        disabled_skills: Vec::new(),
    }
}

impl Rig {
    async fn create(&self, agent: &str) -> Result<Session, ServiceError> {
        self.kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                create_req(self.cwd.path(), agent, None),
            )
            .await
    }

    async fn send(&self, id: SessionId, text: &str) -> Result<fleet_core::TurnId, ServiceError> {
        self.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
            .await
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.kernel.sessions.get(id).await.unwrap().state
    }

    async fn wait(&self, what: &str, mut ready: impl AsyncFnMut() -> bool) -> TestResult {
        let start = Instant::now();
        while !ready().await {
            if start.elapsed() > WAIT {
                return Err(format!("timed out waiting for {what}").into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

use ::tempfile as test_tempdir;

// ---- 1. a subscriber that stops reading ------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_that_stops_reading_is_lagged_and_the_others_lose_nothing() -> TestResult {
    let rig = rig(256).await?;
    let bus = rig.kernel.bus().clone();
    let filter = SubscriptionFilter {
        topics: Topics {
            sessions: true,
            projects: false,
            worktrees: false,
            session_rows: false,
        },
        ..SubscriptionFilter::default()
    };
    // One subscriber that keeps up, and one that never reads.
    let mut healthy = bus.subscribe(filter.clone(), None).unwrap();
    let mut stalled = bus.subscribe(filter, None).unwrap();
    let base = bus.stats();

    let reader = tokio::spawn(async move {
        let (mut events, mut gaps, mut ended, mut last) = (0u64, 0u64, 0u32, None::<u64>);
        let mut lagged = false;
        // `SESSIONS` sessions run one turn each; `TurnEnded` is the last event
        // of a turn, so after that many the healthy reader has seen everything.
        while ended < SESSIONS {
            match healthy.next().await {
                Some(Delivery::Event(j)) => {
                    events += 1;
                    if last.is_some_and(|prev| j.cursor.seq != prev + 1) {
                        gaps += 1;
                    }
                    last = Some(j.cursor.seq);
                    if let EventBody::Session { event, .. } = &*j.body
                        && matches!(event.kind, EventKind::TurnEnded { .. })
                    {
                        ended += 1;
                    }
                }
                Some(Delivery::Deltas { .. }) => {}
                Some(Delivery::Lagged) => {
                    lagged = true;
                    break;
                }
                None => break,
            }
        }
        (events, gaps, lagged, ended)
    });

    // Sessions each streaming 200 durable upserts as fast as they can (a
    // 1,194-byte prompt echoes as 1,200 characters: exactly 200 chunks of 6):
    // over 26,000 events, well past the 16,384-event lane of a subscriber.
    for _ in 0..SESSIONS {
        let s = rig.create("fake:chunks=200,live=1").await?;
        rig.send(s.id, &"x".repeat(1194)).await?;
    }
    rig.wait("every turn to end", async || {
        rig.kernel.sessions.counters().running == 0
    })
    .await?;

    let (events, gaps, lagged, ended) = tokio::time::timeout(WAIT, reader).await??;
    let stats = bus.stats();
    assert!(!lagged, "the subscriber that keeps up must not be lagged");
    assert_eq!(ended, SESSIONS, "it saw every turn end");
    assert_eq!(gaps, 0, "no gap in the healthy subscriber's journal view");
    assert!(
        events >= u64::from(SESSIONS) * 200,
        "the healthy subscriber saw {events} events"
    );
    assert_eq!(
        stats.lagged - base.lagged,
        1,
        "exactly the stalled subscriber overflowed its lane"
    );

    // The stalled one finds out when it comes back: `Lagged`, the instruction
    // to re-list, rather than a silently incomplete stream. (Whatever sat in
    // its lane is not delivered after that: it must re-list anyway.)
    let end = tokio::time::timeout(WAIT, stalled.next()).await?;
    assert!(
        matches!(end, Some(Delivery::Lagged)),
        "the stalled subscriber is told to re-list, got {end:?}"
    );
    let again = tokio::time::timeout(WAIT, stalled.next()).await?;
    assert!(
        matches!(again, Some(Delivery::Lagged)),
        "and it stays lagged until it resubscribes, got {again:?}"
    );

    // And the daemon is unharmed: a new session still runs a turn.
    let s = rig.create("fake:chunks=2").await?;
    rig.send(s.id, "still fine").await?;
    rig.wait("a turn after the drill", async || {
        matches!(rig.state(s.id).await, SessionState::Idle)
    })
    .await?;
    Ok(())
}

// ---- 2. a harness process dying mid-turn -------------------------------------------

fn git(dir: &Path, args: &[&str]) -> TestResult<()> {
    let mut cmd = Command::new("git");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let out = cmd
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()?;
    if !out.status.success() {
        return Err(format!(
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
    Ok(())
}

/// A user repository with one linked worktree, attached to a project.
async fn attached_worktree(rig: &Rig, root: &Path) -> TestResult<(ProjectId, WorktreeId, PathBuf)> {
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo)?;
    git(&repo, &["init", "-q", "-b", "main"])?;
    std::fs::write(repo.join("README"), "hello\n")?;
    git(&repo, &["add", "."])?;
    git(&repo, &["commit", "-q", "-m", "initial"])?;
    let wt = root.join("repo-feature");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "feature",
            wt.to_str().unwrap(),
        ],
    )?;
    let project = rig
        .kernel
        .projects
        .add(
            &RequestCtx::internal(),
            None,
            ProjectSource::Local { path: repo },
            None,
        )
        .await?;
    let entry = rig
        .kernel
        .worktrees
        .attach(&RequestCtx::internal(), project.id, wt.clone(), None)
        .await?;
    assert_eq!(entry.worktree.origin, WorktreeOrigin::Attached);
    Ok((project.id, entry.worktree.id, wt))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_harness_process_crashing_mid_turn_fails_the_turn_and_leaks_nothing() -> TestResult {
    let rig = rig(4).await?;
    let root = tempfile::tempdir()?;
    let (_project, worktree, _path) = attached_worktree(&rig, root.path()).await?;
    let mut events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();

    // A live session in the worktree, holding a real child, mid-turn.
    let session = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            create_req(
                rig.cwd.path(),
                "fake:chunks=400,interval_ms=20,live=1,proc=1",
                Some(worktree),
            ),
        )
        .await?;
    // The fake never makes more chunks than the reply has characters: pad the
    // prompt so the turn really lasts (400 chunks x 20 ms = 8 s) and only the
    // kill ends it.
    let prompt = format!("work for a long while {}", "x".repeat(400));
    let turn = rig.send(session.id, &prompt).await?;
    rig.wait("the turn to be running", async || {
        matches!(rig.state(session.id).await, SessionState::Running { .. })
    })
    .await?;
    assert!(rig.kernel.sessions.live_in_worktree(worktree));
    assert_eq!(rig.supervisor.live_count(), 1, "one harness process");
    let pid = rig.supervisor.children()[0].pid;

    // The harness process is killed from outside.
    #[cfg(unix)]
    let status = Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()?;
    #[cfg(windows)]
    let status = {
        use std::os::windows::process::CommandExt as _;
        use std::process::Stdio;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        Command::new("taskkill.exe")
            .args(["/F", "/PID", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?
    };
    assert!(status.success());

    // The turn fails (retryably) and the session is left resumable.
    let ended = loop {
        match tokio::time::timeout(WAIT, events.next()).await? {
            Some(Delivery::Event(j)) => {
                if let EventBody::Session { event, .. } = &*j.body
                    && event.session == session.id
                    && let EventKind::TurnEnded {
                        turn: t, outcome, ..
                    } = &event.kind
                {
                    break (*t, outcome.clone());
                }
            }
            Some(_) => {}
            None => return Err("bus closed".into()),
        }
    };
    assert_eq!(ended.0, turn);
    assert!(
        matches!(&ended.1, TurnOutcome::Failed { retryable: true, message } if message.contains("exited unexpectedly")),
        "{:?}",
        ended.1
    );
    rig.wait("the session to leave the live set", async || {
        rig.kernel.sessions.counters().live == 0
    })
    .await?;
    assert_eq!(
        rig.state(session.id).await,
        SessionState::Parked,
        "left resumable"
    );

    // Nothing is left behind: no lease on the worktree, no permit, no child,
    // no route, no delegation slot.
    assert!(!rig.kernel.sessions.live_in_worktree(worktree), "lease");
    assert_eq!(rig.supervisor.live_count(), 0, "child process");
    assert_eq!(
        rig.kernel.deps.endpoints.route_counters().active,
        0,
        "route"
    );
    assert_eq!(rig.kernel.sessions.counters().running, 0);
    let stats = rig.kernel.broker.tree_stats(session.id);
    assert_eq!((stats.running, stats.queued), (0, 0), "delegation slots");
    // Fresh sessions fill every permit: none leaked.
    let mut made = Vec::new();
    for _ in 0..4 {
        made.push(rig.create("fake:chunks=2").await?);
    }
    assert_eq!(rig.kernel.sessions.counters().live, 4);

    // The crashed session resumes on its next turn, with a new process
    // (admission parks an idle session to make room).
    rig.send(session.id, "carry on").await?;
    rig.wait("the resumed session to hold a new process", async || {
        rig.supervisor.live_count() == 1
    })
    .await?;
    assert!(
        rig.kernel.sessions.live_in_worktree(worktree),
        "lease again"
    );
    rig.kernel.sessions.stop(session.id).await?;
    rig.wait("the process to go", async || {
        rig.supervisor.live_count() == 0
    })
    .await?;
    assert!(
        !rig.kernel.sessions.live_in_worktree(worktree),
        "lease gone"
    );
    Ok(())
}

// ---- 3. a full disk (macOS: a real, tiny volume via hdiutil) -----------------------------
//
// Opt-in: it attaches a disk image (diskarbitrationd, a mount, ~500 `df`
// calls), which has no business running on every `cargo test` on someone's
// desktop. `FLEET_DRILLS=1 cargo test -p fleet-daemon --test drills -- --ignored`.
// If a run is killed before `Drop` can detach the image, find the leftover with
// `hdiutil info | grep fleetdrill` and `hdiutil detach -force <mountpoint>`.

#[cfg(target_os = "macos")]
mod disk_full {
    use super::*;
    use fleet_protocol::PageRequest;
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::SessionFilter;

    // ---- 3. a full disk ------------------------------------------------------------------

    /// A small disk image mounted privately, so writes really hit `ENOSPC`.
    struct TinyVolume {
        dir: TempDir,
        mount: PathBuf,
    }

    impl TinyVolume {
        fn new(megabytes: u32) -> Option<Self> {
            let dir = tempfile::Builder::new().prefix("fld").tempdir().ok()?;
            let image = dir.path().join("vol");
            let status = Command::new("hdiutil")
                .args(["create", "-size", &format!("{megabytes}m"), "-fs", "HFS+"])
                .args(["-volname", "fleetdrill", "-type", "SPARSE", "-quiet"])
                .arg(&image)
                .status()
                .ok()?;
            if !status.success() {
                return None;
            }
            let mount = dir.path().join("mnt");
            std::fs::create_dir(&mount).ok()?;
            // `-nobrowse`: no Finder window or desktop icon, ever.
            let status = Command::new("hdiutil")
                .args(["attach", "-nobrowse", "-noverify", "-noautofsck", "-quiet"])
                .arg("-mountpoint")
                .arg(&mount)
                .arg(dir.path().join("vol.sparseimage"))
                .status()
                .ok()?;
            if !status.success() {
                return None;
            }
            // Keep Spotlight from indexing (and slowing the detach).
            let _ = std::fs::write(mount.join(".metadata_never_index"), b"");
            Some(Self { dir, mount })
        }

        /// Writes ballast until the volume has about `keep` bytes left.
        fn fill_leaving(&self, keep: u64) -> TestResult {
            use std::io::Write as _;
            let mut file = std::fs::File::create(self.mount.join("ballast"))?;
            let block = vec![0u8; 16 * 1024];
            // `df` is a process: ask once per MiB, not per block.
            let mut written = 0_u64;
            loop {
                if written.is_multiple_of(64) && self.free_bytes()? <= keep {
                    return Ok(());
                }
                if let Err(e) = file.write_all(&block) {
                    if e.raw_os_error() == Some(28) {
                        return Ok(());
                    }
                    return Err(e.into());
                }
                written += 1;
            }
        }

        fn free_bytes(&self) -> TestResult<u64> {
            let out = Command::new("df").arg("-k").arg(&self.mount).output()?;
            let text = String::from_utf8_lossy(&out.stdout);
            let line = text.lines().nth(1).ok_or("df printed nothing")?;
            let kib: u64 = line
                .split_whitespace()
                .nth(3)
                .ok_or("df has no free column")?
                .parse()?;
            Ok(kib * 1024)
        }

        fn free_up(&self) {
            let _ = std::fs::remove_file(self.mount.join("ballast"));
        }
    }

    impl Drop for TinyVolume {
        fn drop(&mut self) {
            let _ = Command::new("hdiutil")
                .args(["detach", "-force", "-quiet"])
                .arg(&self.mount)
                .status();
            let _ = &self.dir;
        }
    }

    /// `PRAGMA integrity_check` over a fresh read connection.
    async fn integrity(kernel: &Kernel) -> TestResult<String> {
        Ok(kernel
            .deps
            .store
            .read(|conn| {
                Ok(conn.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))?)
            })
            .await?)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "mounts a disk image with hdiutil: FLEET_DRILLS=1 cargo test -p fleet-daemon --test drills -- --ignored"]
    async fn a_full_disk_surfaces_typed_errors_corrupts_nothing_and_recovers() -> TestResult {
        if std::env::var("FLEET_DRILLS").as_deref() != Ok("1") {
            eprintln!("FLEET_DRILLS=1 not set; skipping");
            return Ok(());
        }
        // Opted in: a volume that cannot be made is a failure, not a skip.
        let volume = TinyVolume::new(8).ok_or("could not create a disk image with hdiutil")?;
        let home = volume.mount.join("fleet");
        let (kernel, supervisor) = open_at(&home, 64).await?;
        let rig = Rig {
            kernel,
            supervisor,
            cwd: tempfile::tempdir()?,
            _home: None,
        };

        // Some history written while there is room.
        let mut before = Vec::new();
        for _ in 0..5 {
            let s = rig.create("fake:chunks=3").await?;
            rig.send(s.id, "history").await?;
            before.push(s.id);
        }
        rig.wait("history turns to end", async || {
            rig.kernel.sessions.counters().running == 0
        })
        .await?;
        rig.kernel.deps.store.flush().await?;

        // A live session with a turn in flight (40 chunks, 150 ms apart): it
        // is mid-turn when the disk fills and must finish it with the disk full.
        let live = rig.create("fake:chunks=40,interval_ms=150,live=1").await?;
        let mut live_events = rig
            .kernel
            .bus()
            .subscribe(
                SubscriptionFilter {
                    sessions: vec![live.id],
                    ..SubscriptionFilter::default()
                },
                None,
            )
            .unwrap();
        rig.send(live.id, &"z".repeat(234)).await?;
        rig.wait("the live turn to be running", async || {
            matches!(rig.state(live.id).await, SessionState::Running { .. })
        })
        .await?;

        // The disk fills up.
        volume.fill_leaving(0)?;
        assert!(volume.free_bytes()? < 64 * 1024, "the volume is full");
        assert!(
            matches!(rig.state(live.id).await, SessionState::Running { .. }),
            "the turn is still in flight when the disk is full"
        );

        // Writes now fail with a *typed, transient* error that says why.
        let mut seen_full = false;
        for _ in 0..200 {
            match rig.create("fake:chunks=3").await {
                Ok(_) => {}
                Err(e) => {
                    assert_eq!(e.code, ErrorCode::ResourceExhausted, "{e:?}");
                    assert!(e.code.is_transient());
                    assert!(e.message.contains("storage is full"), "{}", e.message);
                    assert_eq!(e.retry_after_ms, Some(5_000), "the retry hint");
                    eprintln!("disk full surfaced as: {e}");
                    seen_full = true;
                    break;
                }
            }
        }
        assert!(seen_full, "a create must fail once the disk is full");
        // Reads keep working, and everything written before is intact.
        let listed = rig
            .kernel
            .sessions
            .list(SessionFilter::default(), PageRequest::first(200))
            .await?;
        for id in &before {
            assert!(listed.items.iter().any(|s| s.id == *id), "{id} is listed");
        }
        // The daemon is still serving: the live session's turn, in flight when
        // the disk filled, ends normally while it is still full.
        let outcome = loop {
            match tokio::time::timeout(WAIT, live_events.next()).await? {
                Some(Delivery::Event(j)) => {
                    if let EventBody::Session { event, .. } = &*j.body
                        && let EventKind::TurnEnded { outcome, .. } = &event.kind
                    {
                        break outcome.clone();
                    }
                }
                Some(other) => return Err(format!("unexpected {other:?}").into()),
                None => return Err("bus closed".into()),
            }
        };
        eprintln!("live turn ended during the outage: {outcome:?}");
        assert_eq!(outcome, TurnOutcome::Completed);
        assert!(
            volume.free_bytes()? < 64 * 1024,
            "...and the disk is still full"
        );
        rig.wait("the live session to be idle", async || {
            matches!(rig.state(live.id).await, SessionState::Idle)
        })
        .await?;

        // Space comes back; writes work again with no restart.
        volume.free_up();
        let mut recovered = None;
        for _ in 0..100 {
            match rig.create("fake:chunks=3").await {
                Ok(s) => {
                    recovered = Some(s);
                    break;
                }
                Err(e) => assert_eq!(e.code, ErrorCode::ResourceExhausted, "{e:?}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let recovered = recovered.expect("writes resume once space is freed");
        eprintln!("writes resumed after space was freed");
        rig.send(recovered.id, "after the outage").await?;
        rig.wait("the recovery turn to end", async || {
            matches!(rig.state(recovered.id).await, SessionState::Idle)
        })
        .await?;

        // No corruption, then or after a restart on the same volume.
        assert_eq!(integrity(&rig.kernel).await?, "ok");
        let Rig { kernel, .. } = rig;
        kernel.shutdown().await;
        drop(kernel);
        let (kernel, _) = open_at(&home, 64).await?;
        assert_eq!(integrity(&kernel).await?, "ok");
        let listed = kernel
            .sessions
            .list(SessionFilter::default(), PageRequest::first(200))
            .await?;
        for id in &before {
            assert!(listed.items.iter().any(|s| s.id == *id), "{id} survived");
        }
        assert!(
            listed.items.iter().any(|s| s.id == recovered.id),
            "the post-recovery session is durable"
        );
        kernel.shutdown().await;
        Ok(())
    }
}
