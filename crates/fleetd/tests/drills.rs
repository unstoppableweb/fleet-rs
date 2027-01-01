//! Failure drills against the real `fleetd` binary (PLAN Phase 8.2): the
//! daemon killed with SIGKILL in the middle of work, a graceful SIGTERM with
//! hundreds of live sessions and their processes, and a client that stops
//! reading its socket.
//!
//! Every drill asserts what a user would care about: no process left
//! running, no session stuck "live", no delegation stuck "running", nothing
//! held that blocks the next action, and clients are told what to do.

#![cfg(unix)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::HashSet;
use std::io::{Read as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::OwnedFd;
#[path = "../../../tests/support/daemon.rs"]
mod daemon_guard;

use daemon_guard::{ChildGuard, TEST_CONFIG};
use std::path::Path;
use std::pin::Pin;
use std::process::{Command as StdCommand, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use fleet_client::{
    AddProject, Client, ConnectOptions, CreateWorktree, Paths, ResumeOptions, SubscriptionItem,
};
use fleet_core::SessionId;
use fleet_core::event::TurnOutcome;
use fleet_core::model::{DelegationStatus, HarnessKind, HarnessRef, SessionState, WorktreeOrigin};
use fleet_daemon::server::InstanceLock;
use fleet_proc::{OrphanRecord, OrphanRegistry, StartTime, process_exists, process_start_time};
use fleet_protocol::{
    ClientKind, CreateSession, EventBody, SessionFilter, SnapshotReason, SubscriptionFilter,
    Topics, TurnInput,
};
use futures::StreamExt as _;
use parking_lot::Mutex;
use std::process::Command;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::UnixStream;

const WAIT: Duration = Duration::from_secs(60);
const STALLED_CLIENT_WAIT: Duration = Duration::from_secs(300);

/// Characters to append to a prompt so a fake turn with `chunks=4000` really
/// has thousands of chunks (the fake splits the echoed reply into at most one
/// chunk per character): at 25 ms each, a turn of at least 50 s.
const LONG_PROMPT_PAD: usize = 4000;

// ---- harness ---------------------------------------------------------------------

/// A running `fleetd` and the data root it serves.
struct Daemon {
    child: ChildGuard,
    paths: Paths,
}

fn short_home() -> tempfile::TempDir {
    // Unix socket paths are limited to ~104 bytes.
    tempfile::Builder::new().prefix("fld").tempdir().unwrap()
}

fn write_config(home: &Path, extra_limits: &str) {
    std::fs::write(
        home.join("config.toml"),
        format!(
            "{TEST_CONFIG}[daemon.limits]\n{extra_limits}\n[claude]\nenabled = false\n[codex]\nenabled = false\n"
        ),
    )
    .unwrap();
}

impl Daemon {
    async fn start(home: &Path) -> Self {
        let log = std::fs::File::create(home.join("fleetd.stderr")).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_fleetd"))
            .arg("--home")
            .arg(home)
            // As `fleet` starts it, so the drill's client is the person
            // (`set_on_restart`, `shutdown`; ARCHITECTURE §4, "Callers").
            .arg("--detach")
            .args(["--log-level", "warn"])
            .env_remove("FLEET_LOG")
            .env_remove("FLEET_HOME")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .expect("spawn fleetd");
        let paths = Paths::new(home);
        let daemon = Self {
            child: ChildGuard(child),
            paths,
        };
        // Ready when it answers (a SIGKILLed predecessor leaves a stale
        // discovery file behind, so the file alone proves nothing).
        let deadline = Instant::now() + WAIT;
        loop {
            if let Ok(client) = daemon.try_client().await
                && client.ping().await.is_ok()
            {
                return daemon;
            }
            assert!(Instant::now() < deadline, "fleetd did not start");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn try_client(&self) -> fleet_client::Result<Client> {
        Client::connect_with(
            &self.paths,
            &ConnectOptions::new(ClientKind::Other, "drill")
                .request_timeout(Some(Duration::from_secs(60))),
        )
        .await
    }

    async fn client(&self) -> Client {
        self.try_client().await.expect("connect")
    }

    fn pid(&self) -> u32 {
        self.child.0.id()
    }

    /// SIGKILL: the process is gone at once, with no chance to clean up.
    fn kill9(&mut self) {
        self.child.0.kill().unwrap();
        self.child.0.wait().unwrap();
    }

    /// SIGTERM, then waits for the exit; returns how long it took.
    async fn terminate(&mut self, limit: Duration) -> (Duration, std::process::ExitStatus) {
        let pid = self.child.0.id();
        let started = Instant::now();
        let status = StdCommand::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        let exit = self
            .child
            .wait_with_timeout(limit)
            .await
            .unwrap_or_else(|e| panic!("fleetd did not exit within {limit:?} of SIGTERM: {e}"));
        (started.elapsed(), exit)
    }

    fn stderr(&self) -> String {
        std::fs::read_to_string(self.paths.home.join("fleetd.stderr")).unwrap_or_default()
    }
}

fn fake_session(
    cwd: Option<&Path>,
    worktree: Option<fleet_core::WorktreeId>,
    agent: &str,
) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: Some(agent.into()),
        },
        worktree,
        cwd: cwd.map(Path::to_owned),
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        initial_prompt: None,
        no_endpoint: true,
        reasoning_effort: None,
        plugins: Some(Vec::new()),
        mcp_servers: Some(Vec::new()),
        disabled_skills: Vec::new(),
    }
}

/// Polls `f` until it yields a value.
async fn eventually<T>(what: &str, limit: Duration, mut f: impl AsyncFnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Whether `pid` still exists (a zombie counts). Reads the process table;
/// sends nothing. Unknown counts as alive.
fn alive(pid: u32) -> bool {
    process_exists(pid) != Some(false)
}

/// A child of this test that stands in for an earlier daemon's child that
/// ignores the EOF of its stdin. Like a real one it runs outside the
/// person's Unix session (a crashed fleetd's children are in fleetd's own
/// session): it starts a session of its own, then becomes `sleep`. Stopped
/// through its own handle when dropped.
struct OwnSurvivor(std::process::Child);

impl OwnSurvivor {
    fn spawn() -> Self {
        let child = StdCommand::new("python3")
            .args([
                "-c",
                "import os; os.setsid(); os.execvp('sleep', ['sleep', '600'])",
            ])
            .stdin(Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        let deadline = Instant::now() + Duration::from_secs(10);
        while fleet_proc::session_id(pid) != Some(pid) {
            assert!(
                Instant::now() < deadline,
                "the survivor never left the session"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        Self(child)
    }

    fn pid(&self) -> u32 {
        self.0.id()
    }

    /// Still running, not merely unreaped: a signal would have made it
    /// waitable.
    fn running(&mut self) -> bool {
        self.0.try_wait().unwrap().is_none()
    }
}

impl Drop for OwnSurvivor {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Pids of the direct children of `parent` named exactly `cat` (the
/// sessions' harness processes). Anything else the daemon runs meanwhile, a
/// short-lived `git` for instance, is not a session process and may exit at
/// any moment.
fn children_of(parent: u32) -> Vec<u32> {
    let out = StdCommand::new("pgrep")
        .args(["-P", &parent.to_string(), "-x", "cat"])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .filter_map(|p| p.parse().ok())
        .collect()
}

/// Kills the given processes when dropped, so a failed drill never leaves a
/// daemon's `cat` children behind.
///
/// A pid is signalled only while it is still the process that was recorded
/// (same start time): once a child is reaped its pid is free for reuse, and
/// SIGKILL to whoever holds it now would hit an unrelated process on the
/// machine. A drill that has verified its children are gone calls
/// [`disarm`](Self::disarm).
struct ReapOnDrop(Vec<(u32, StartTime)>);

impl ReapOnDrop {
    /// Records the processes that exist now; any that is already gone is not
    /// recorded.
    fn new(pids: &[u32]) -> Self {
        Self(
            pids.iter()
                .filter_map(|&pid| process_start_time(pid).map(|started| (pid, started)))
                .collect(),
        )
    }

    /// The test saw every child exit: signal nothing.
    fn disarm(&mut self) {
        self.0.clear();
    }
}

impl Drop for ReapOnDrop {
    fn drop(&mut self) {
        for (pid, started) in &self.0 {
            if process_start_time(*pid) == Some(*started) {
                let _ = StdCommand::new("kill")
                    .args(["-9", &pid.to_string()])
                    .stderr(Stdio::null())
                    .status();
            }
        }
    }
}

fn git(dir: &Path, args: &[&str]) {
    let out = StdCommand::new("git")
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
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

// ---- drill 1: SIGKILL in the middle of work ----------------------------------------------

/// Sessions with running turns and live processes, a delegation tree with
/// running and finished-but-unreported delegates, an attached worktree --
/// then `kill -9` on the daemon.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigkill_mid_turn_then_restart_recovers_everything() {
    let home = short_home();
    // Hold completion notices back for a while, so the kill lands while
    // some are still unreported.
    write_config(
        home.path(),
        "max_live_sessions = 128\nnotice_quiet = 4000\nnotice_cap = 8000",
    );
    let fixture = tempfile::tempdir().unwrap();
    let repo = fixture.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("README"), "hello\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-q", "-m", "initial"]);
    let wt_path = fixture.path().join("repo-feature");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "feature",
            wt_path.to_str().unwrap(),
        ],
    );

    let mut daemon = Daemon::start(home.path()).await;
    let client = daemon.client().await;
    // This drill checks what recovery leaves behind, so nothing may resume.
    client
        .set_on_restart(Some(fleet_core::model::OnRestart::Manual))
        .await
        .unwrap();
    let epoch_before = client.epoch();
    let mut watcher = client
        .subscribe_resumable(
            SubscriptionFilter {
                // No session events: nothing here reads the lane until after
                // the kill, and 28 turns streaming durable items fill its
                // 16,384 slots in seconds -- a client that fell behind that
                // way is told `Lagged`, not `EpochChanged` (the stalled-client
                // drill covers that). The epoch notice does not need a topic.
                topics: Topics {
                    sessions: false,
                    projects: false,
                    worktrees: true,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
            ResumeOptions {
                initial_backoff: Duration::from_millis(50),
                max_backoff: Duration::from_millis(250),
                ..ResumeOptions::default()
            },
        )
        .await
        .unwrap();

    // An attached worktree with sessions in it.
    let project = client
        .add_project(AddProject::local(&repo).name("drill"))
        .await
        .unwrap();
    let worktree = client
        .attach_worktree(project.id, &wt_path, None)
        .await
        .unwrap()
        .worktree;
    assert_eq!(worktree.origin, WorktreeOrigin::Attached);

    // 24 sessions in the worktree, each running a long turn on a real child;
    // 6 idle ones with a child but no turn.
    //
    // The fake never splits a reply into more chunks than it has characters,
    // so `chunks=4000` alone is a ~0.8 s turn for a short prompt, and the
    // whole setup would have to fit inside it (it does on an idle machine,
    // not on a loaded one). The prompts are padded so that every turn runs
    // for at least 50 s: the kill, not the clock, ends them.
    let long_turn = "fake:chunks=4000,interval_ms=25,live=1,proc=1";
    let long_prompt = |what: &str| format!("{what} {}", "x".repeat(LONG_PROMPT_PAD));
    let mut running = Vec::new();
    for _ in 0..24 {
        let s = client
            .create_session(fake_session(None, Some(worktree.id), long_turn))
            .await
            .unwrap();
        client
            .send_turn(
                s.id,
                TurnInput::text(long_prompt("work for a very long while")),
            )
            .await
            .unwrap();
        running.push(s.id);
    }
    let mut idle = Vec::new();
    for _ in 0..6 {
        let s = client
            .create_session(fake_session(
                None,
                Some(worktree.id),
                "fake:chunks=2,proc=1",
            ))
            .await
            .unwrap();
        idle.push(s.id);
    }

    // A delegation tree: three quick delegates (done at once, report held
    // back by the 4 s quiet period) and four long ones (still running).
    let cwd = fixture.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let root = client
        .create_session(fake_session(Some(&cwd), None, "fake:chunks=2"))
        .await
        .unwrap();
    let delegate = |prompt: &str, description: String, agent: &str| {
        format!(
            "!tool fleet_delegate {}\n",
            serde_json::json!({"prompt": prompt, "description": description, "agent": agent})
        )
    };
    let mut prompt = String::new();
    for i in 0..3 {
        prompt += &delegate("quick", format!("quick{i}"), "fake:chunks=2");
    }
    for i in 0..4 {
        prompt += &delegate(
            &long_prompt("slow"),
            format!("slow{i}"),
            "fake:chunks=4000,interval_ms=25",
        );
    }
    client
        .send_turn(root.id, TurnInput::text(prompt))
        .await
        .unwrap();
    let delegations = eventually("the tree to be in flight", WAIT, async || {
        let ds = client.all_delegations(root.id).await.ok()?;
        let done = ds
            .iter()
            .filter(|d| d.status == DelegationStatus::Completed && !d.notified)
            .count();
        let going = ds
            .iter()
            .filter(|d| d.status == DelegationStatus::Running)
            .count();
        (ds.len() == 7 && done == 3 && going == 4).then_some(ds)
    })
    .await;
    assert_eq!(delegations.len(), 7);

    // Everything is live. The root's own turn is over (its delegates are
    // what is left in flight), so the turns still open at the kill are the 24
    // long ones and the 4 slow delegates', and the only processes are the 30
    // `cat` children of the 24 + 6 sessions that asked for one.
    eventually("the root's turn to be over", WAIT, async || {
        matches!(
            client.get_session(root.id).await.ok()?.state,
            SessionState::Idle
        )
        .then_some(())
    })
    .await;
    let status = client.daemon_status().await.unwrap();
    assert!(
        status.counters.sessions_running >= 24 + 4,
        "{:?}",
        status.counters
    );
    assert_eq!(status.counters.child_processes, 30, "{:?}", status.counters);
    let daemon_pid = daemon.pid();
    let kids: Vec<u32> = children_of(daemon_pid);
    assert_eq!(kids.len(), 30, "`cat` children of the daemon");
    let mut reaper = ReapOnDrop::new(&kids);
    // The crash registry has to know them, or the restart could not report them.
    let registry_copy = home.path().join("children.copy.json");
    eventually(
        "the orphan registry to list the children",
        WAIT,
        async || {
            std::fs::copy(daemon.paths.run_dir.join("children.json"), &registry_copy).ok()?;
            (OrphanRegistry::open(&registry_copy).ok()?.inherited().len() >= kids.len())
                .then_some(())
        },
    )
    .await;

    // ---- the crash --------------------------------------------------------------
    daemon.kill9();

    // 1a. Before the restart: no child of the dead daemon is left running.
    // Each one exits on the EOF of the stdin its daemon held, as a real agent
    // does, with no sweep involved (no daemon runs now).
    eventually("the dead daemon's children to exit", WAIT, async || {
        kids.iter().all(|p| !alive(*p)).then_some(())
    })
    .await;
    reaper.disarm();
    // A child that does not exit on EOF, recorded as the dead daemon's: the
    // restart must report it and must not signal it.
    let mut survivor = OwnSurvivor::spawn();
    let crash_registry = OrphanRegistry::open(daemon.paths.run_dir.join("children.json")).unwrap();
    crash_registry.record(
        OrphanRecord::for_pid(survivor.pid(), survivor.pid(), "drill-survivor")
            .with_program("sleep"),
    );
    crash_registry.flush_now();
    drop(crash_registry);

    // The watcher notices the loss and keeps trying; the daemon comes back.
    // It sweeps before it answers, so the sweep is over once `start` returns.
    let mut daemon = Daemon::start(home.path()).await;

    // 1b. After the restart sweep: the survivor is reported and still runs.
    // A SIGKILL would have landed long before this wait ends.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(survivor.running(), "the restart signalled a saved pid");
    let client = daemon.client().await;
    let mut last_unknown_rows = Vec::new();
    let reported = eventually(
        "the read-only recheck to clear unknown children",
        WAIT,
        async || {
            let status = client.daemon_status().await.ok()?;
            if status
                .earlier_children
                .iter()
                .any(|child| child.reason == fleet_protocol::LeftoverReason::Unknown)
            {
                if last_unknown_rows != status.earlier_children {
                    eprintln!(
                        "earlier children during the recheck: {:?}",
                        status.earlier_children
                    );
                    last_unknown_rows = status.earlier_children;
                }
                return None;
            }
            Some(status)
        },
    )
    .await;
    let earlier: Vec<&str> = reported
        .earlier_children
        .iter()
        .map(|c| c.pid.as_str())
        .collect();
    assert_eq!(
        earlier,
        [survivor.pid().to_string()],
        "only the survivor is reported"
    );
    assert_eq!(reported.earlier_children[0].program, "sleep");
    assert_eq!(
        reported.earlier_children[0].reason,
        fleet_protocol::LeftoverReason::Survivor
    );
    // While it may be alive, no outside caller is the person.
    assert!(
        reported.outside_callers_limited,
        "the leftover limits callers"
    );
    // Stopped through the test's own handle; the daemon's read-only recheck
    // then lifts the limit by itself.
    drop(survivor);
    eventually("the leftover limit to lift", WAIT, async || {
        let status = daemon.client().await.daemon_status().await.ok()?;
        (!status.outside_callers_limited && status.earlier_children.is_empty()).then_some(())
    })
    .await;
    eventually("exit proof acknowledgement", WAIT, async || {
        std::fs::copy(daemon.paths.run_dir.join("children.json"), &registry_copy).ok()?;
        let registry = OrphanRegistry::open(&registry_copy).ok()?;
        (!registry.has_unproven_inherited() && registry.recheck().gone.is_empty()).then_some(())
    })
    .await;

    // 2. Clients reconnect and are told to re-list (the epoch changed).
    let notice = tokio::time::timeout(WAIT, async {
        loop {
            match watcher.next().await {
                Some(SubscriptionItem::SnapshotRequired(reason)) => return reason,
                Some(_) => {}
                None => panic!("the resumable subscription ended: {:?}", watcher.error()),
            }
        }
    })
    .await
    .expect("a SnapshotRequired after the restart");
    assert_eq!(notice, SnapshotReason::EpochChanged);
    let client = daemon.client().await;
    assert_ne!(client.epoch(), epoch_before, "a new journal epoch");

    // 3. No session is live: the ones that were live are Parked, and the
    // daemon holds no process.
    let status = client.daemon_status().await.unwrap();
    assert_eq!(status.counters.sessions_live, 0, "{:?}", status.counters);
    assert_eq!(status.counters.child_processes, 0);
    let all = client
        .all_sessions(SessionFilter {
            include_hidden: true,
            ..SessionFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(all.len(), 24 + 6 + 1 + 7);
    for s in &all {
        assert_eq!(
            s.state,
            SessionState::Parked,
            "{} is {:?} after a crash, not resumable",
            s.id,
            s.state
        );
        // Every session the crash cut off is listed for the person.
        assert_eq!(
            s.interrupted.as_ref().map(|i| i.cause),
            Some(fleet_core::model::InterruptionCause::Crash),
            "{} carries no crash record",
            s.id
        );
    }

    // 4. Open turns were closed as failed, retryably; none is left open. The
    // 28 that were open (24 long turns + 4 slow delegates) are exactly the
    // ones the restart failed.
    let (open, restart_outcomes) = {
        let db = rusqlite::Connection::open_with_flags(
            home.path().join("fleet.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let open: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM turns WHERE ended_at IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let mut stmt = db
            .prepare("SELECT outcome FROM turns WHERE outcome LIKE '%daemon restarted%'")
            .unwrap();
        let outcomes: Vec<TurnOutcome> = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|json| serde_json::from_str(&json.unwrap()).unwrap())
            .collect();
        (open, outcomes)
    };
    assert_eq!(open, 0, "no turn is left open");
    assert_eq!(
        restart_outcomes.len(),
        24 + 4,
        "turns failed by the restart: {restart_outcomes:?}"
    );
    assert!(
        restart_outcomes.iter().all(|o| matches!(
            o,
            TurnOutcome::Failed { message, retryable: true } if message == "daemon restarted"
        )),
        "{restart_outcomes:?}"
    );

    // 5. Delegations: nothing is left queued or running; the ones that were
    // in flight are stopped with the restart as the reason. The parent is a
    // user's tab, which nobody resumes just to tell it something, so every
    // report is *held* (`notified: false`, recovered from the store) until the
    // parent's next turn carries it.
    let settled = eventually("delegations to settle", WAIT, async || {
        let ds = client.all_delegations(root.id).await.ok()?;
        (ds.len() == 7 && ds.iter().all(|d| d.status.is_terminal())).then_some(ds)
    })
    .await;
    let stopped: Vec<_> = settled
        .iter()
        .filter(|d| d.status == DelegationStatus::Stopped)
        .collect();
    assert_eq!(stopped.len(), 4, "the four long delegates were stopped");
    assert!(
        stopped
            .iter()
            .all(|d| d.reason.as_deref() == Some("daemon_restarted")),
        "{stopped:?}"
    );
    assert_eq!(
        settled
            .iter()
            .filter(|d| d.status == DelegationStatus::Completed)
            .count(),
        3,
        "the finished ones stayed finished"
    );
    assert!(
        settled.iter().all(|d| !d.notified),
        "all seven reports are held for the parent: {settled:?}"
    );
    // The parent's next turn picks them up, from the recovered store state.
    client
        .send_turn(root.id, TurnInput::text("what happened?"))
        .await
        .unwrap();
    eventually("the held reports to be delivered", WAIT, async || {
        let ds = client.all_delegations(root.id).await.ok()?;
        ds.iter().all(|d| d.notified).then_some(())
    })
    .await;
    // (The transcript row is written behind the event; wait for it.)
    eventually(
        "the parent's transcript to name the restart",
        WAIT,
        async || {
            let transcript = client.all_transcript(root.id).await.ok()?;
            let text = format!("{transcript:?}");
            text.contains("7 delegates reported (4 interrupted because the daemon restarted)")
                .then_some(())
        },
    )
    .await;

    // 6. The worktree is consistent and not held: it is listed, its checkout
    // is intact, and it is not leased by anything.
    let entries = client.all_worktrees(Some(project.id)).await.unwrap();
    let entry = entries
        .iter()
        .find(|e| e.worktree.id == worktree.id)
        .expect("the worktree is still tracked");
    assert_eq!(entry.worktree.origin, WorktreeOrigin::Attached);
    assert!(wt_path.join("README").is_file(), "checkout untouched");
    let listing = StdCommand::new("git")
        .args(["worktree", "list", "--porcelain"])
        .current_dir(&repo)
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&listing.stdout).contains("repo-feature"),
        "git still knows the worktree"
    );

    // 7. A session that was running at the crash resumes and finishes a turn.
    let again = running[0];
    client
        .send_turn(again, TurnInput::text("welcome back"))
        .await
        .unwrap();
    eventually("a resumed session to finish a turn", WAIT, async || {
        let s = client.get_session(again).await.ok()?;
        matches!(s.state, SessionState::Idle).then_some(())
    })
    .await;

    // 8. And with every session stopped, the worktree can be detached: no
    // lease outlived the crash.
    for id in running.iter().chain(&idle).chain(std::iter::once(&root.id)) {
        let _ = client.stop_session(*id).await;
    }
    eventually("the worktree to be detachable", WAIT, async || {
        client.detach_worktree(worktree.id, false).await.ok()
    })
    .await;
    assert!(
        wt_path.join("README").is_file(),
        "detach never touches files"
    );

    let log = daemon.stderr();
    assert!(!log.contains("panicked"), "daemon log: {log}");
    let (_, exit) = daemon.terminate(Duration::from_secs(30)).await;
    assert!(exit.success());
}

// ---- drill 2: SIGTERM with 500 live sessions --------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigterm_with_500_live_sessions_and_processes_finishes_within_its_budget() {
    const SESSIONS: usize = 500;
    // `SHUTDOWN_SESSIONS_BUDGET` (20 s) + driver shutdown + connection grace
    // is the daemon's own ceiling; a healthy shutdown is far below it.
    const BUDGET: Duration = Duration::from_secs(25);
    let home = short_home();
    write_config(home.path(), "max_live_sessions = 600\nmax_starting = 32");
    let cwd = tempfile::tempdir().unwrap();
    let mut daemon = Daemon::start(home.path()).await;

    let mut clients = Vec::new();
    for _ in 0..8 {
        clients.push(daemon.client().await);
    }
    let created: Vec<SessionId> = futures::stream::iter(0..SESSIONS)
        .map(|i| {
            let client = clients[i % clients.len()].clone();
            // A turn takes 6 s once started (20 chunks 300 ms apart), far
            // longer than the shutdown it has to survive.
            let req = fake_session(
                Some(cwd.path()),
                None,
                "fake:chunks=20,interval_ms=300,proc=1",
            );
            async move { client.create_session(req).await.unwrap().id }
        })
        .buffer_unordered(48)
        .collect()
        .await;
    assert_eq!(created.len(), SESSIONS);
    let ctl = daemon.client().await;
    // This drill checks the parked rows a restart finds, so nothing may resume.
    ctl.set_on_restart(Some(fleet_core::model::OnRestart::Manual))
        .await
        .unwrap();
    eventually("500 live sessions with a process each", WAIT, async || {
        let c = ctl.daemon_status().await.ok()?.counters;
        (c.sessions_live == SESSIONS as u64 && c.child_processes == SESSIONS as u64).then_some(())
    })
    .await;
    // Twenty are mid-turn when the signal arrives.
    for id in created.iter().take(20) {
        ctl.send_turn(*id, TurnInput::text("x")).await.unwrap();
    }
    eventually("20 turns to be running", WAIT, async || {
        let c = ctl.daemon_status().await.ok()?.counters;
        (c.sessions_running == 20).then_some(())
    })
    .await;
    let kids = children_of(daemon.pid());
    assert_eq!(kids.len(), SESSIONS);
    let mut reaper = ReapOnDrop::new(&kids);
    drop(clients);
    drop(ctl);

    let (took, exit) = daemon.terminate(BUDGET).await;
    eprintln!("SIGTERM with {SESSIONS} live sessions: exited in {took:?}");
    assert!(exit.success(), "exit status {exit}");
    assert!(took < BUDGET, "shutdown took {took:?}");
    assert!(
        kids.iter().all(|p| !alive(*p)),
        "every session process is gone after a graceful shutdown"
    );
    reaper.disarm();
    let log = daemon.stderr();
    assert!(!log.contains("timed out"), "daemon log: {log}");
    assert!(!log.contains("outlived"), "daemon log: {log}");

    // A restart finds them all parked, nothing swept (nothing was orphaned).
    let daemon = Daemon::start(home.path()).await;
    let client = daemon.client().await;
    let c = client.daemon_status().await.unwrap().counters;
    assert_eq!(c.sessions, SESSIONS as u64);
    assert_eq!(c.sessions_live, 0);
    let parked = client
        .all_sessions(SessionFilter::default())
        .await
        .unwrap()
        .into_iter()
        .filter(|s| s.state == SessionState::Parked && s.interrupted.is_some())
        .count();
    assert_eq!(
        parked, SESSIONS,
        "all sessions were parked and listed as interrupted, none failed"
    );
}

/// The lock of the data root is free only when no work of the old daemon lives.
/// A create hangs in its checkout, so only the last step of the stop ends its
/// git. An unfinished MCP request keeps the step before that at its limit of
/// 2 s: a lock that goes too early is free for that long next to a live git.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lock_is_free_only_after_the_last_git_has_ended() {
    let home = short_home();
    write_config(
        home.path(),
        "[daemon.mcp_http]\nenabled = true\naddr = \"127.0.0.1:0\"",
    );
    let fixture = tempfile::tempdir().unwrap();
    let repo = fixture.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("README"), "hello\n").unwrap();
    std::fs::write(repo.join(".gitattributes"), "README filter=hang\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-q", "-m", "initial"]);

    let mut daemon = Daemon::start(home.path()).await;
    let client = daemon.client().await;
    let project = client.add_project(AddProject::local(&repo)).await.unwrap();
    // Fleet runs no hooks, but it runs filters. This one writes down itself,
    // the git that waits for it and the leader of their process group.
    let pid_file = fixture.path().join("pids");
    let file = pid_file.display();
    let hang = format!(
        "echo $$ $PPID $(ps -o pgid= -p $$) > '{file}.new' && mv '{file}.new' '{file}' \
         && exec sleep 120"
    );
    git(
        &project.mirror_path,
        &["config", "filter.hang.smudge", &hang],
    );

    let url = client.daemon_status().await.unwrap().mcp_http.unwrap().url;
    let addr = url.trim_start_matches("http://").trim_end_matches("/mcp");
    let token = std::fs::read_to_string(&daemon.paths.mcp_token).unwrap();
    let head = format!(
        "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\n\
         Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n\
         Content-Length: 1\r\n\r\n"
    );
    let mut unfinished = std::net::TcpStream::connect(addr).unwrap();
    unfinished.write_all(head.as_bytes()).unwrap();

    let create = tokio::spawn(async move {
        client
            .create_worktree(CreateWorktree::new(project.id))
            .await
    });
    let text = eventually("the git filter", WAIT, async || {
        std::fs::read_to_string(&pid_file).ok()
    })
    .await;
    let pids: Vec<u32> = text
        .split_whitespace()
        .map(|p| p.parse().unwrap())
        .collect();
    let mut reaper = ReapOnDrop::new(&pids);
    assert_eq!(pids.len(), 3);

    let paths = fleet_daemon::Paths::new(home.path());
    let next_daemon = async {
        let lock = eventually("the lock", WAIT, async || {
            InstanceLock::acquire(&paths).await.ok()
        })
        .await;
        // They were killed before the lock went; the system needs a moment to
        // remove them. Less than the 2 s above.
        eventually(
            "the end of the old git",
            Duration::from_secs(1),
            async || pids.iter().all(|p| !alive(*p)).then_some(()),
        )
        .await;
        drop(lock);
    };
    let ((_, exit), ()) = tokio::join!(daemon.terminate(WAIT), next_daemon);
    reaper.disarm();
    assert!(exit.success(), "exit status {exit}");
    assert!(create.await.unwrap().is_err(), "the stop ended the create");
}

// ---- drill 3: a client that stops reading its socket --------------------------------------

/// A socket whose reads can be paused: the daemon sees a peer that stopped
/// consuming, which no amount of slow polling in the client can imitate
/// (the client's own reader would keep draining the socket).
struct Pausable {
    inner: UnixStream,
    paused: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
}

impl AsyncRead for Pausable {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.paused.load(Ordering::Acquire) {
            *self.waker.lock() = Some(cx.waker().clone());
            if self.paused.load(Ordering::Acquire) {
                return Poll::Pending;
            }
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Pausable {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_client_is_lagged_by_the_daemon_and_the_others_see_everything() {
    let home = short_home();
    write_config(home.path(), "max_live_sessions = 256");
    let cwd = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(home.path()).await;
    let ctl = daemon.client().await;
    let filter = SubscriptionFilter {
        topics: Topics {
            sessions: true,
            projects: false,
            worktrees: false,
            session_rows: false,
        },
        ..SubscriptionFilter::default()
    };

    // A client whose socket reads we can switch off, subscribed to all.
    let token = std::fs::read(&daemon.paths.token).unwrap();
    let stream = UnixStream::connect(&daemon.paths.socket).await.unwrap();
    let paused = Arc::new(AtomicBool::new(false));
    let waker = Arc::new(Mutex::new(None));
    let stalled_client = Client::handshake_over(
        Pausable {
            inner: stream,
            paused: Arc::clone(&paused),
            waker: Arc::clone(&waker),
        },
        token.trim_ascii(),
        // A queue as deep as the healthy one's: when this client resumes it
        // must be the *daemon's* lane overflow that it learns about, not its
        // own queue running over while it catches up on the socket's backlog.
        &ConnectOptions::new(ClientKind::Other, "stalled").subscription_queue(1 << 20),
    )
    .await
    .unwrap();
    let mut stalled = stalled_client
        .subscribe(filter.clone(), None)
        .await
        .unwrap();

    // And a healthy one.
    // A queue deep enough for the burst: this drill is about the *other*
    // client's socket, not about this one keeping up with 30,000 events.
    let healthy_client = Client::connect_with(
        &daemon.paths,
        &ConnectOptions::new(ClientKind::Other, "healthy").subscription_queue(1 << 20),
    )
    .await
    .unwrap();
    let mut healthy = healthy_client.subscribe(filter, None).await.unwrap();
    let reader = tokio::spawn(async move {
        let (mut ended, mut events, mut gaps, mut last) = (0u32, 0u64, 0u64, None::<u64>);
        let mut snapshots = 0;
        while ended < 120 {
            match healthy.next().await {
                Some(SubscriptionItem::Event(env)) => {
                    events += 1;
                    if last.is_some_and(|p| env.cursor.seq != p + 1) {
                        gaps += 1;
                    }
                    last = Some(env.cursor.seq);
                    if let EventBody::Session { event, .. } = &env.body
                        && matches!(event.kind, fleet_core::EventKind::TurnEnded { .. })
                    {
                        ended += 1;
                    }
                }
                Some(SubscriptionItem::Deltas(_)) => {}
                Some(SubscriptionItem::SnapshotRequired(r)) => {
                    eprintln!("healthy: SnapshotRequired({r:?}) after {events} events");
                    snapshots += 1;
                }
                None => {
                    eprintln!("healthy: stream ended after {events} events, {ended} turn ends");
                    break;
                }
            }
        }
        (ended, events, gaps, snapshots)
    });

    // The stalled client stops reading, then 120 sessions stream ~38,000
    // durable events at about 6,000 a second (20 ms between chunks): more than
    // the 16,384 the daemon queues for one subscriber, so the stalled lane
    // overflows, at a rate the healthy client's lane has seconds of slack for
    // even on a loaded machine (a flood with no pacing at all would overflow
    // any lane, the healthy one too -- that is the next test up).
    paused.store(true, Ordering::Release);
    let mut ids = Vec::new();
    for _ in 0..120 {
        let s = ctl
            .create_session(fake_session(
                Some(cwd.path()),
                None,
                "fake:chunks=300,interval_ms=20,live=1",
            ))
            .await
            .unwrap();
        ids.push(s.id);
    }
    for id in &ids {
        ctl.send_turn(*id, TurnInput::text("y".repeat(1800)))
            .await
            .unwrap();
    }
    let (ended, events, gaps, snapshots) = tokio::time::timeout(STALLED_CLIENT_WAIT, reader)
        .await
        .expect("the healthy subscriber finishes")
        .unwrap();
    assert_eq!(ended, 120, "the healthy subscriber saw every turn end");
    assert_eq!(gaps, 0, "...with no gap in the journal ({events} events)");
    assert_eq!(snapshots, 0, "...and was never lagged");
    assert!(events > 120 * 250, "{events} events");

    // The daemon recorded the overflow of exactly one lane.
    let counters = ctl.daemon_status().await.unwrap().counters;
    assert_eq!(counters.subscriber_resets, 1, "{counters:?}");

    // The stalled client comes back: it is told to re-list, not left with a
    // silently incomplete picture.
    paused.store(false, Ordering::Release);
    if let Some(w) = waker.lock().take() {
        w.wake();
    }
    let verdict = tokio::time::timeout(STALLED_CLIENT_WAIT, async {
        let mut seen = HashSet::new();
        loop {
            match stalled.next().await {
                Some(SubscriptionItem::SnapshotRequired(reason)) => return Some(reason),
                Some(SubscriptionItem::Event(env)) => {
                    seen.insert(env.cursor.seq);
                }
                Some(SubscriptionItem::Deltas(_)) => {}
                None => return None,
            }
        }
    })
    .await
    .expect("the stalled client resolves");
    assert_eq!(
        verdict,
        Some(SnapshotReason::Lagged),
        "the stalled client is told to re-list"
    );

    // The daemon serves new clients as before.
    let fresh = daemon.client().await;
    fresh.ping().await.unwrap();
    let s = fresh
        .create_session(fake_session(Some(cwd.path()), None, "fake:chunks=2"))
        .await
        .unwrap();
    fresh.send_turn(s.id, TurnInput::text("ok")).await.unwrap();
    eventually("a turn after the drill", WAIT, async || {
        matches!(
            fresh.get_session(s.id).await.ok()?.state,
            SessionState::Idle
        )
        .then_some(())
    })
    .await;
}

#[tokio::test]
async fn a_panicking_or_timed_out_drill_reaps_its_daemon() {
    use futures::FutureExt as _;
    for timeout in [false, true] {
        let home = short_home();
        write_config(home.path(), "");
        let mut daemon = Daemon::start(home.path()).await;
        let pid = daemon.pid();
        let kids = if timeout {
            Vec::new()
        } else {
            let client = daemon.client().await;
            client
                .create_session(fake_session(Some(home.path()), None, "fake:proc=1"))
                .await
                .unwrap();
            eventually("panic drill's agent process", WAIT, async || {
                let kids = children_of(pid);
                (!kids.is_empty()).then_some(kids)
            })
            .await
        };
        let mut reaper = ReapOnDrop::new(&kids);
        let result = std::panic::AssertUnwindSafe(async move {
            if timeout {
                // A stopped child cannot handle SIGTERM, so terminate must
                // time out. Its owner must retain the child across that wait.
                assert!(
                    StdCommand::new("kill")
                        .args(["-STOP", &pid.to_string()])
                        .status()
                        .unwrap()
                        .success()
                );
                daemon.terminate(Duration::from_millis(20)).await;
            } else {
                panic!("simulated mid-drill assertion failure");
            }
        })
        .catch_unwind()
        .await;
        assert!(result.is_err(), "the drill must unwind");
        let pid = rustix::process::Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
        assert!(
            rustix::process::test_kill_process(pid).is_err(),
            "daemon survived unwind (timeout={timeout})"
        );
        assert_eq!(daemon_guard::pids_for_home(home.path()), Vec::new());
        assert!(kids.iter().all(|pid| !alive(*pid)), "agent survived unwind");
        reaper.disarm();
    }
}

// ---- drill 4: two clones of one project --------------------------------------------------

/// Reads the first line of a git client: its length in four digits, then the rest.
fn read_request(mut client: &TcpStream) -> std::io::Result<()> {
    let mut size = [0; 4];
    client.read_exact(&mut size)?;
    let size = usize::from_str_radix(std::str::from_utf8(&size).unwrap(), 16).unwrap();
    client.read_exact(&mut vec![0; size - 4])
}

/// A clone goes on after a SIGKILL of its daemon, and the next daemon clones the
/// project again. When the first clone ends, the second mirror stays complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_clone_that_ends_late_leaves_the_second_mirror_complete() {
    let fixture = tempfile::tempdir().unwrap();
    let repo = fixture.path().to_owned();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["commit", "-q", "--allow-empty", "-m", "initial"]);
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    server.set_nonblocking(true).unwrap();
    let url = format!("git://{}/source", server.local_addr().unwrap());

    let home = short_home();
    write_config(home.path(), "");
    let mut daemon = Daemon::start(home.path()).await;
    let client = daemon.client().await;
    let add = AddProject::remote(url).in_background();
    let project = client.add_project(add).await.unwrap();
    drop(client);
    // Git makes the folder of the mirror, then it asks. This answer never comes.
    let (mut first, _) = eventually("the first clone to connect", WAIT, async || {
        server.accept().ok()
    })
    .await;
    first.set_nonblocking(false).unwrap();
    let limit = Duration::from_secs(30);
    first.set_read_timeout(Some(limit)).unwrap();
    read_request(&first).expect("the first clone asks");
    assert!(project.mirror_path.join("HEAD").is_file());
    let waits = |mut first: &TcpStream| {
        first.set_nonblocking(true).unwrap();
        let read = first.read(&mut [0; 1]);
        first.set_nonblocking(false).unwrap();
        read.is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
    };
    daemon.kill9();
    assert!(waits(&first), "the first clone goes on");

    // Each later clone gets its answer from git.
    server.set_nonblocking(false).unwrap();
    std::thread::spawn(move || {
        for client in server.incoming().flatten() {
            let _ = read_request(&client);
            let answer = client.try_clone().unwrap();
            let _ = StdCommand::new("git")
                .arg("upload-pack")
                .arg(&repo)
                .stdin(OwnedFd::from(client))
                .stdout(OwnedFd::from(answer))
                .status();
        }
    });
    let mut daemon = Daemon::start(home.path()).await;
    let client = daemon.client().await;
    eventually("the project to be ready", WAIT, async || {
        let all = client.all_projects().await.ok()?;
        let now = all.into_iter().find(|p| p.id == project.id)?;
        now.is_ready().then_some(())
    })
    .await;
    let create = CreateWorktree::new(project.id);
    let path = client.create_worktree(create).await.unwrap().worktree.path;
    std::fs::write(path.join("work"), "work\n").unwrap();
    git(&path, &["add", "work"]);
    git(&path, &["commit", "-q", "-m", "work"]);
    assert!(waits(&first), "the first clone still waits");

    // Git closes its connection after its clean-up.
    first.shutdown(Shutdown::Write).unwrap();
    let end = first.read(&mut [0; 1]).expect("the first clone ends");
    assert_eq!(end, 0);
    git(&path, &["fsck", "--full", "--no-dangling", "--no-progress"]);
    git(&path, &["cat-file", "-e", "HEAD:work"]);
    drop(client);
    let (_, exit) = daemon.terminate(WAIT).await;
    assert!(exit.success(), "exit status {exit}");
}

use ::fleet_test_tempdir as test_tempdir;
