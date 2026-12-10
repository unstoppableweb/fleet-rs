//! Integration tests against a real `fleetd` in a temporary `FLEET_HOME`.
//!
//! These need the daemon binary. Build it first:
//!
//! ```text
//! CARGO_TARGET_DIR=... cargo build -p fleetd
//! ```
//!
//! and the tests find it via, in order: `$FLEETD_BIN`;
//! `$CARGO_TARGET_DIR/debug/fleetd`; a sibling of the test executable's
//! target directory (`target/debug/fleetd`, which is where a plain
//! `cargo build -p fleetd` puts it).

#![cfg(any(unix, windows))]
#![cfg_attr(
    windows,
    expect(
        unsafe_code,
        reason = "Windows test helper checks daemon process exit via OpenProcess/WaitForSingleObject"
    )
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

#[path = "../../../tests/support/daemon.rs"]
mod daemon_guard;

use crate::test_tempdir as tempfile;

use daemon_guard::HomeGuard;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use fleet_client::{
    AddProject, Client, ClientError, ConnectOptions, CreateWorktree, Paths, ResumableSubscription,
    ResumeOptions, SpawnOptions, SubscriptionItem,
};
use fleet_core::model::WorktreeState;
use fleet_protocol::{Codec, EventBody, PageRequest, SnapshotReason, SubscriptionFilter, Topics};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(30);

fn fleetd_bin() -> PathBuf {
    let bin_name = if cfg!(windows) {
        "fleetd.exe"
    } else {
        "fleetd"
    };
    if let Some(bin) = std::env::var_os("FLEETD_BIN").filter(|v| !v.is_empty()) {
        return PathBuf::from(bin);
    }
    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR").filter(|v| !v.is_empty()) {
        let bin = Path::new(&dir).join("debug").join(bin_name);
        if bin.is_file() {
            return bin;
        }
    }
    fleet_client::resolve_fleetd(None).unwrap_or_else(|e| {
        panic!("{e}\nbuild the daemon first: cargo build -p fleetd (same CARGO_TARGET_DIR)")
    })
}

/// A throwaway data root with a daemon that is killed when the test ends.
struct Env {
    _daemon: HomeGuard,
    _dir: TempDir,
    paths: Paths,
    spawn: SpawnOptions,
}

impl Env {
    fn new() -> Self {
        let dir = tempfile::Builder::new().prefix("fc").tempdir().unwrap();
        let paths = Paths::new(dir.path().join("home"));
        std::fs::create_dir(&paths.home).unwrap();
        std::fs::write(
            paths.home.join("config.toml"),
            "[agents.build]\nenabled = false\n",
        )
        .unwrap();
        let spawn = SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT);
        Self {
            _daemon: HomeGuard::new(&paths.home),
            _dir: dir,
            paths,
            spawn,
        }
    }

    async fn client(&self) -> Client {
        Client::connect_or_spawn(&self.paths, &self.spawn)
            .await
            .expect("connect_or_spawn")
    }

    fn pid(&self) -> Option<u32> {
        fleet_client::Discovery::read(&self.paths)
            .ok()
            .flatten()
            .map(|d| d.pid)
    }

    /// Terminates the daemon (simulating a crash) and waits until it is gone.
    async fn crash(&self) {
        let pid = self.pid().expect("a daemon to crash");
        kill(pid);
        let deadline = std::time::Instant::now() + WAIT;
        while alive(pid) {
            assert!(std::time::Instant::now() < deadline, "daemon did not die");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[cfg(unix)]
fn kill(pid: u32) {
    if let Some(pid) = i32::try_from(pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
    }
}

#[cfg(windows)]
fn kill(pid: u32) {
    let _ = fleet_core::win_fs::terminate_and_wait(pid, WAIT);
}

#[cfg(unix)]
fn alive(pid: u32) -> bool {
    i32::try_from(pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .is_some_and(|pid| rustix::process::test_kill_process(pid).is_ok())
}

#[cfg(windows)]
fn alive(pid: u32) -> bool {
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use windows_sys::Win32::Foundation::{ERROR_INVALID_PARAMETER, GetLastError, WAIT_OBJECT_0};
    use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
    use windows_sys::Win32::System::Threading::{
        OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject,
    };

    if pid == 0 {
        return false;
    }
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) };
    if raw.is_null() {
        // SAFETY: Reads thread-local Win32 error set by `OpenProcess`.
        return unsafe { GetLastError() } != ERROR_INVALID_PARAMETER;
    }
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    // SAFETY: `handle` is a valid process handle with `SYNCHRONIZE`.
    unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), 0) != WAIT_OBJECT_0 }
}

fn git(dir: &Path, args: &[&str]) {
    let mut cmd = Command::new("git");
    cmd.args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        cmd.creation_flags(0x0800_0000);
    }
    let status = cmd.status().expect("run git");
    assert!(status.success(), "git {args:?} failed");
}

/// A tiny repository with one commit on `main`.
fn temp_repo() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(dir.path().join("README.md"), "hello\n").unwrap();
    git(dir.path(), &["add", "."]);
    git(dir.path(), &["commit", "-q", "-m", "init"]);
    dir
}

async fn within<T>(what: &str, fut: impl Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, fut)
        .await
        .unwrap_or_else(|_| panic!("timed out: {what}"))
}

#[tokio::test]
async fn runtime_build_identity_survives_a_reconnect_and_detects_a_stale_daemon() {
    use fleet_client::BuildMatch;

    let env = Env::new();
    let initial = env.client().await;
    let build = initial
        .daemon()
        .build
        .clone()
        .expect("fleetd announces its binary build");
    assert!(!build.is_empty());
    // A library has no compiled-in git identity. The binary opts into comparison.
    assert_eq!(initial.build_match(), BuildMatch::Unknown);
    let same = Client::connect_with(
        &env.paths,
        &ConnectOptions::default().build_id(build.clone()),
    )
    .await
    .unwrap();
    assert_eq!(same.build_match(), BuildMatch::Same);
    assert_eq!(
        same.daemon_status().await.unwrap().daemon.build.as_deref(),
        Some(build.as_str())
    );
    let connector = same.connector().unwrap();
    same.close();
    let reconnected = connector.connect().await.unwrap();
    assert_eq!(reconnected.build_match(), BuildMatch::Same);

    let different = Client::connect_with(
        &env.paths,
        &ConnectOptions::default().build_id(format!("{build}-another-build")),
    )
    .await
    .unwrap();
    assert_eq!(different.build_match(), BuildMatch::Differs);
    assert!(different.build_match().is_stale());
    different.ping().await.unwrap(); // warning only, never a handshake rejection
}

#[tokio::test]
async fn connect_or_spawn_starts_a_daemon_and_serves_requests() {
    let env = Env::new();
    let missing = Client::connect(&env.paths).await.unwrap_err();
    assert!(missing.is_not_running(), "{missing:?}");

    let client = env.client().await;
    client.ping().await.unwrap();
    let status = client.daemon_status().await.unwrap();
    assert_eq!(status.daemon.pid, client.daemon().pid);
    assert_eq!(Some(status.daemon.pid), env.pid());
    assert_eq!(status.counters.connections, 1);
    assert!(client.manifest().serves_method("create_session"));
    assert_eq!(client.protocol(), 1);
    // The binary announces its build; a default library caller has no own id.
    assert!(
        client
            .daemon()
            .build
            .as_ref()
            .is_some_and(|id| !id.is_empty())
    );
    assert_eq!(client.build_match(), fleet_client::BuildMatch::Unknown);

    // A second caller finds the same daemon without spawning.
    let again = Client::connect(&env.paths).await.unwrap();
    assert_eq!(again.daemon().pid, client.daemon().pid);

    // A daemon a person's client starts detaches (`--detach`: its own Unix
    // session and process group). One an agent starts does not: it stays in
    // the agent's session, so the agent's own daemon still sees it as an
    // agent (ARCHITECTURE §4, "Callers"). Which caller this test is depends on
    // where it runs, so it asserts the rule for the caller it actually is.
    #[cfg(unix)]
    {
        let in_agent_session = [
            fleet_core::session_credential::SESSION_CREDENTIAL_ENV,
            fleet_core::session_credential::SESSION_HOME_ENV,
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
        let daemon_group = rustix::process::getpgid(rustix::process::Pid::from_raw(
            i32::try_from(client.daemon().pid).unwrap(),
        ))
        .unwrap();
        if in_agent_session {
            assert_eq!(
                daemon_group,
                rustix::process::getpgrp(),
                "an agent's daemon must not detach"
            );
        } else {
            assert_ne!(
                daemon_group,
                rustix::process::getpgrp(),
                "a person's daemon detaches"
            );
        }
    }
}

#[tokio::test]
async fn json_codec_works_against_the_real_daemon() {
    let env = Env::new();
    drop(env.client().await);
    let options = ConnectOptions::default().codec(Codec::Json);
    let client = Client::connect_with(&env.paths, &options).await.unwrap();
    assert_eq!(client.codec(), Codec::Json);
    client.ping().await.unwrap();
    client.daemon_status().await.unwrap();
}

#[tokio::test]
async fn concurrent_spawners_start_exactly_one_daemon() {
    let env = Env::new();
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let paths = env.paths.clone();
        let spawn = env.spawn.clone();
        tasks.push(tokio::spawn(async move {
            let client = Client::connect_or_spawn(&paths, &spawn).await.unwrap();
            client.ping().await.unwrap();
            client.daemon().pid
        }));
    }
    let mut pids = Vec::new();
    for task in tasks {
        pids.push(within("spawner", task).await.unwrap());
    }
    pids.dedup();
    assert_eq!(pids.len(), 1, "all callers share one daemon: {pids:?}");

    // The spawn lock means no second `fleetd` was even started (a losing
    // daemon would log "fleetd starting" before failing on the instance lock).
    let started: usize = std::fs::read_dir(&env.paths.logs)
        .unwrap()
        .map(|e| std::fs::read_to_string(e.unwrap().path()).unwrap())
        .map(|log| log.matches("fleetd starting").count())
        .sum();
    assert_eq!(started, 1, "fleetd was started {started} times");
}

#[tokio::test]
async fn startup_owner_exits_before_serving_so_the_waiter_launches_once() {
    let env = Env::new();
    std::fs::create_dir_all(&env.paths.run_dir).unwrap();
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let owner = opts.open(env.paths.run_dir.join("fleetd.lock")).unwrap();
    owner.try_lock().unwrap();
    let paths = env.paths.clone();
    let spawn = env.spawn.clone();
    let waiter = tokio::spawn(async move { Client::connect_or_spawn(&paths, &spawn).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "wait for the existing owner");
    // Model shutdown/migration failure: the owner releases its lock without
    // publishing a socket. The waiting caller still has its one launch left.
    drop(owner);
    let client = within("start after owner exit", waiter)
        .await
        .unwrap()
        .unwrap();
    client.ping().await.unwrap();
    let started: usize = std::fs::read_dir(&env.paths.logs)
        .unwrap()
        .map(|e| std::fs::read_to_string(e.unwrap().path()).unwrap())
        .map(|log| log.matches("fleetd starting").count())
        .sum();
    assert_eq!(started, 1, "the waiter launches exactly once");
    client.shutdown_and_wait(WAIT).await.unwrap();
}

#[tokio::test]
async fn shutdown_stops_the_daemon_and_frees_the_data_root() {
    let env = Env::new();
    let client = env.client().await;
    let pid = client.daemon().pid;
    client.shutdown_and_wait(WAIT).await.unwrap();
    assert!(!alive(pid));
    assert!(client.ping().await.unwrap_err().is_disconnected());
    let error = Client::connect(&env.paths).await.unwrap_err();
    assert!(error.is_not_running(), "{error:?}");

    // And a fresh daemon starts cleanly afterwards.
    let again = env.client().await;
    assert_ne!(again.daemon().pid, pid);
}

#[tokio::test]
async fn a_crashed_daemons_stale_files_do_not_block_a_new_one() {
    let env = Env::new();
    let first = env.client().await.daemon().pid;
    env.crash().await;
    // Stale socket, token and discovery file are still on disk.
    assert!(env.paths.discovery.exists());
    let error = Client::connect(&env.paths).await.unwrap_err();
    assert!(error.is_not_running(), "{error:?}");

    let client = env.client().await;
    assert_ne!(client.daemon().pid, first);
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_missing_fleetd_binary_is_a_clear_error() {
    let env = Env::new();
    let spawn = SpawnOptions::with_bin(env.paths.home.join("no-such-fleetd")).timeout(WAIT);
    let error = Client::connect_or_spawn(&env.paths, &spawn)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Spawn(fleet_client::SpawnError::Launch { .. })
        ),
        "{error:?}"
    );
}

/// Runs a freshly written script once, so its first exec is not inside a timed
/// call, retrying while another test's fork still holds it open for writing
/// (Linux ETXTBSY, errno 26). The script answers `__warm_up__` at once.
#[cfg(unix)]
fn warm_up(path: &std::path::Path) {
    for _ in 0..500 {
        match std::process::Command::new(path).arg("__warm_up__").status() {
            Err(e) if e.raw_os_error() == Some(26) => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            status => {
                assert!(status.is_ok(), "{}: {status:?}", path.display());
                return;
            }
        }
    }
    panic!("{} stayed busy (ETXTBSY) for 5 s", path.display());
}

#[tokio::test]
async fn a_daemon_that_dies_on_startup_is_reported_with_its_stderr() {
    let env = Env::new();
    #[cfg(unix)]
    let script = {
        use std::os::unix::fs::PermissionsExt as _;

        let script = env.paths.home.parent().unwrap().join("bad-fleetd");
        std::fs::write(
            &script,
            "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\necho 'fleetd: invalid config.toml: unknown key' >&2\nexit 7\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        warm_up(&script);
        script
    };
    #[cfg(windows)]
    let script = {
        use std::os::windows::process::CommandExt as _;

        let parent = env.paths.home.parent().unwrap();
        let src = parent.join("bad-fleetd.rs");
        let exe = parent.join("bad-fleetd.exe");
        std::fs::write(
            &src,
            "fn main() { eprintln!(\"fleetd: invalid config.toml: unknown key\"); std::process::exit(7); }\n",
        )
        .unwrap();
        let status = Command::new("rustc")
            .creation_flags(0x0800_0000)
            .args([
                "--edition=2024",
                "-C",
                "debuginfo=0",
                src.to_str().unwrap(),
                "-o",
                exe.to_str().unwrap(),
            ])
            .status()
            .expect("compile bad-fleetd.exe");
        assert!(status.success(), "rustc failed to build bad-fleetd.exe");
        exe
    };
    let spawn = SpawnOptions::with_bin(&script).timeout(WAIT);

    let started = std::time::Instant::now();
    let error = Client::connect_or_spawn(&env.paths, &spawn)
        .await
        .unwrap_err();
    let ClientError::Spawn(fleet_client::SpawnError::Exited { status, log }) = &error else {
        panic!("expected Exited, got {error:?}");
    };
    assert_eq!(status.code(), Some(7));
    assert!(log.contains("invalid config.toml"), "{log}");
    assert!(error.to_string().contains("invalid config.toml"), "{error}");
    // A dead daemon is reported soon, not after the full startup timeout (WAIT,
    // 30 s). 20 s still separates the two on a loaded host.
    assert!(started.elapsed() < Duration::from_secs(20));
}

#[tokio::test]
async fn projects_worktrees_and_events_flow_through_a_subscription() {
    let env = Env::new();
    let client = env.client().await;
    let repo = temp_repo();

    // Subscribe first so nothing below can be missed.
    let mut events = client
        .subscribe(
            SubscriptionFilter {
                topics: Topics::ALL,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await
        .unwrap();

    let project = client
        .add_project(AddProject::local(repo.path()).name("demo"))
        .await
        .unwrap();
    assert_eq!(project.name, "demo");
    let listed = client.list_projects(PageRequest::default()).await.unwrap();
    assert_eq!(listed.items.len(), 1);
    assert_eq!(client.all_projects().await.unwrap()[0].id, project.id);

    let entry = client
        .create_worktree(CreateWorktree::new(project.id))
        .await
        .unwrap();
    let id = entry.worktree.id;

    // Events: the project upsert, then the worktree reaching Ready.
    let mut saw_project = false;
    let mut ready = false;
    let mut last = events.last_cursor();
    within("worktree ready", async {
        while !(saw_project && ready) {
            let Some(SubscriptionItem::Event(envelope)) = events.next().await else {
                panic!("subscription ended early");
            };
            assert!(envelope.cursor > last, "cursors increase");
            last = envelope.cursor;
            match envelope.body {
                EventBody::ProjectUpserted(p) if p.id == project.id => saw_project = true,
                EventBody::WorktreeUpserted(w)
                    if w.id == id && matches!(w.state, WorktreeState::Ready) =>
                {
                    ready = true;
                }
                _ => {}
            }
        }
    })
    .await;
    assert_eq!(events.last_cursor(), last);

    let worktrees = client.all_worktrees(Some(project.id)).await.unwrap();
    assert_eq!(worktrees.len(), 1);
    assert!(matches!(worktrees[0].worktree.state, WorktreeState::Ready));

    client.remove_worktree(id, true).await.unwrap();
    client.remove_project(project.id).await.unwrap();
}

#[tokio::test]
async fn delegations_are_listed_and_announced_over_the_wire() {
    use fleet_core::event::TurnInput;
    use fleet_core::model::{DelegationStatus, HarnessKind, HarnessRef};
    use fleet_protocol::CreateSession;

    let env = Env::new();
    let client = env.client().await;
    let cwd = tempfile::tempdir().unwrap();
    let mut events = client
        .subscribe(SubscriptionFilter::default(), None)
        .await
        .unwrap();
    let parent = client
        .create_session(CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            harness: HarnessRef::new(HarnessKind::Fake),
            worktree: None,
            cwd: Some(cwd.path().to_owned()),
            model: None,
            permission_mode: None,
            endpoint: None,
            title: None,
            no_endpoint: false,
            reasoning_effort: None,
            speed: None,
            plugins: None,
            mcp_servers: None,
            disabled_skills: Vec::new(),
            initial_prompt: None,
        })
        .await
        .unwrap();
    // The fake harness calls the injected fleet tool named on a `!tool` line.
    client
        .send_turn(
            parent.id,
            TurnInput::text(
                r#"!tool fleet_delegate {"prompt": "wire work", "description": "over the wire"}"#,
            ),
        )
        .await
        .unwrap();

    // The delegation is announced as it changes, up to its settled state.
    let settled = within("delegation settled", async {
        loop {
            let Some(SubscriptionItem::Event(envelope)) = events.next().await else {
                panic!("subscription ended early");
            };
            if let EventBody::DelegationUpserted(d) = envelope.body
                && d.status == DelegationStatus::Completed
            {
                break d;
            }
        }
    })
    .await;
    assert_eq!(settled.parent, parent.id);
    assert_eq!(settled.description, "over the wire");
    assert_eq!(settled.results[0].excerpt, "echo: wire work");

    // And listed on request.
    let listed = client
        .list_delegations(parent.id, PageRequest::default())
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 1);
    assert_eq!(listed.items[0].child, settled.child);
    assert_eq!(client.all_delegations(parent.id).await.unwrap().len(), 1);
    assert_eq!(client.all_delegations(settled.child).await.unwrap(), vec![]);
}

#[tokio::test]
async fn daemon_errors_are_typed() {
    let env = Env::new();
    let client = env.client().await;
    let error = client
        .get_session(fleet_core::SessionId::new())
        .await
        .unwrap_err();
    assert!(error.is_not_found(), "{error:?}");
}

#[tokio::test]
async fn a_resumable_subscription_reconnects_after_a_daemon_restart() {
    let env = Env::new();
    let client = env.client().await;
    let old_pid = client.daemon().pid;
    let options = ResumeOptions {
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(200),
        ..ResumeOptions::default()
    };
    let mut subscription = client
        .subscribe_resumable(SubscriptionFilter::default(), None, options)
        .await
        .unwrap();
    let cursor_before = subscription.cursor().unwrap();
    drop(client);

    // Restart the daemon underneath it.
    let admin = env.client().await;
    admin.shutdown_and_wait(WAIT).await.unwrap();
    drop(admin);
    let fresh = env.client().await;
    assert_ne!(fresh.daemon().pid, old_pid);

    // The new daemon cannot resume the old cursor, and says so.
    let item = within("snapshot notice", subscription.next()).await;
    assert!(
        matches!(
            item,
            Some(SubscriptionItem::SnapshotRequired(
                SnapshotReason::EpochChanged
            ))
        ),
        "{item:?}"
    );
    assert_eq!(subscription.reconnects(), 1);
    assert_ne!(subscription.cursor().unwrap().epoch, cursor_before.epoch);

    // The re-established subscription is live: new events arrive.
    let repo = temp_repo();
    fresh
        .add_project(AddProject::local(repo.path()))
        .await
        .unwrap();
    let item = within("event after restart", subscription.next()).await;
    assert!(
        matches!(&item, Some(SubscriptionItem::Event(e)) if matches!(e.body, EventBody::ProjectUpserted(_))),
        "{item:?}"
    );
}

#[tokio::test]
async fn a_resumable_subscription_resumes_without_loss_after_a_dropped_connection() {
    let env = Env::new();
    let client = env.client().await;
    let mut subscription = ResumableSubscription::connect(
        client.connector().unwrap(),
        SubscriptionFilter::default(),
        None,
        ResumeOptions {
            initial_backoff: Duration::from_millis(20),
            ..ResumeOptions::default()
        },
    )
    .await
    .unwrap();

    // Kill the subscription's connection (not the daemon), then make an
    // event happen while it is down.
    subscription.client().unwrap().close();
    let repo = temp_repo();
    let project = client
        .add_project(AddProject::local(repo.path()))
        .await
        .unwrap();

    // Journal replay delivers it on the new connection; no snapshot needed.
    let item = within("replayed event", subscription.next()).await;
    assert!(
        matches!(&item, Some(SubscriptionItem::Event(e)) if matches!(&e.body, EventBody::ProjectUpserted(p) if p.id == project.id)),
        "{item:?}"
    );
    assert_eq!(subscription.reconnects(), 1);
}

#[tokio::test]
#[allow(
    clippy::assert_is_empty,
    reason = "\"nothing is pending\" reads better than comparing with an empty array"
)]
async fn session_detail_and_harnesses_are_served() {
    use fleet_core::event::TurnInput;
    use fleet_core::model::HarnessKind;
    use fleet_protocol::CreateSession;

    let env = Env::new();
    let client = env.client().await;

    let harnesses = client.list_harnesses().await.unwrap();
    let fake = harnesses
        .iter()
        .find(|h| h.kind == HarnessKind::Fake)
        .expect("the fake harness is registered");
    assert!(fake.capabilities.in_band_tools);
    assert!(harnesses.iter().any(|h| h.kind == HarnessKind::Claude));

    let cwd = tempfile::tempdir().unwrap();
    let session = client
        .create_session(
            serde_json::from_value::<CreateSession>(serde_json::json!({
                "harness": {"kind": "fake", "agent": "fake:tools=1,approval=1"},
                "cwd": cwd.path(),
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let detail = client.get_session_detail(session.id).await.unwrap();
    assert_eq!(detail.session.id, session.id);
    assert!(detail.capabilities.unwrap().in_band_tools);
    assert_eq!(detail.pending_approvals, vec![]);

    client
        .send_turn(session.id, TurnInput::text("go"))
        .await
        .unwrap();
    let blocked = within("an approval is pending", async {
        loop {
            let (detail, real) = client.get_session_detail_or_row(session.id).await.unwrap();
            assert!(real, "this daemon serves get_session_detail");
            if !detail.pending_approvals.is_empty() {
                break detail;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(blocked.pending_approvals.len(), 1);
    assert!(!blocked.pending_approvals[0].options.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_approval_is_listed_by_every_open_and_answerable_after_a_reconnect() {
    use fleet_core::event::{Decision, DecisionEffect, EventKind, TurnInput};
    use fleet_core::model::SessionState;
    use fleet_protocol::CreateSession;

    let env = Env::new();
    let client = env.client().await;
    let cwd = tempfile::tempdir().unwrap();
    let session = client
        .create_session(
            serde_json::from_value::<CreateSession>(serde_json::json!({
                "harness": {"kind": "fake", "agent": "fake:tools=1,approval=1"},
                "cwd": cwd.path(),
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    client
        .send_turn(session.id, TurnInput::text("go"))
        .await
        .unwrap();
    // The approval is requested while nobody has the session open: the view
    // that opens it later only gets the request from the snapshot.
    within("the session is waiting on an approval", async {
        loop {
            let detail = client.get_session_detail(session.id).await.unwrap();
            if matches!(detail.session.state, SessionState::AwaitingApproval { .. }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;

    // A first view opens it and sees the request, with something to click.
    let mut first = client.open_session(session.id, 50, false).await.unwrap();
    let listed = first.take_approvals();
    assert_eq!(listed.len(), 1, "the snapshot lists the pending request");
    let request = listed[0].clone();
    let options: Vec<_> = request.options.iter().map(|o| o.effect).collect();
    assert!(
        options.contains(&DecisionEffect::AllowOnce) && options.contains(&DecisionEffect::DenyOnce),
        "{options:?}"
    );
    assert!(request.item.is_some(), "tied to the tool row it gates");
    assert!(first.take_approvals().is_empty(), "taken, not copied");

    // The view goes away (a tab switch, a dropped connection) and another
    // opens the same session: the request is still there, the same one.
    drop(first);
    let mut second = client.open_session(session.id, 50, false).await.unwrap();
    assert_eq!(second.take_approvals(), listed);
    drop(second);
    let again = client.get_session_detail(session.id).await.unwrap();
    assert_eq!(again.pending_approvals, listed);

    // And it can be answered by a view that opened after all that: the turn
    // goes on and the open stream says the request is resolved.
    let mut third = client.open_session(session.id, 50, false).await.unwrap();
    assert_eq!(third.take_approvals(), listed);
    let allow = request
        .options
        .iter()
        .find(|o| o.effect == DecisionEffect::AllowOnce)
        .unwrap();
    client
        .respond_approval(
            session.id,
            request.id,
            Decision::Selected {
                option: allow.id.clone(),
                effect: allow.effect,
                message: None,
            },
        )
        .await
        .unwrap();
    within("the answer resolves the request on the stream", async {
        let mut changes = Vec::new();
        loop {
            let item = third
                .next_item(&mut changes)
                .await
                .expect("the subscription is alive");
            if let SubscriptionItem::Event(envelope) = item
                && let EventBody::Session { event, .. } = envelope.body
                && matches!(
                    event.kind,
                    EventKind::ApprovalResolved { request: r, .. } if r == request.id
                )
            {
                break;
            }
        }
    })
    .await;
    within("the turn ends after the answer", async {
        loop {
            let detail = client.get_session_detail(session.id).await.unwrap();
            if matches!(detail.session.state, SessionState::Idle) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        client
            .open_session(session.id, 50, false)
            .await
            .unwrap()
            .take_approvals()
            .is_empty(),
        "nothing is pending once answered"
    );
}

/// A question as the fake harness's `!ask` directive takes it.
fn planet_question() -> serde_json::Value {
    serde_json::json!([{
        "id": "planet",
        "header": "Planet",
        "prompt": "Which planet is closest to the Sun?",
        "input": {"kind": "choice", "options": [
            {"label": "Venus", "description": "Second"},
            {"label": "Mercury", "description": "First"}
        ], "other": true}
    }])
}

/// The decision of the next `ApprovalResolved` on `sub`.
async fn resolved(sub: &mut fleet_client::Subscription) -> fleet_core::event::Decision {
    within("the request is resolved on the stream", async {
        loop {
            if let Some(SubscriptionItem::Event(envelope)) = sub.next().await
                && let EventBody::Session { event, .. } = envelope.body
                && let fleet_core::event::EventKind::ApprovalResolved { decision, .. } = event.kind
            {
                break decision;
            }
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn questions_reach_new_clients_whole_and_old_clients_in_the_older_shape() {
    use fleet_core::event::{ApprovalSubject, Decision, DecisionEffect, TurnInput};
    use fleet_core::model::SessionState;
    use fleet_core::question::{Answer, Reply};
    use fleet_protocol::CreateSession;

    let env = Env::new();
    let new = env.client().await;
    assert!(new.can_answer_questions(), "this daemon serves them");
    // An older client: it lists no features in its Hello.
    let old = Client::connect_with(&env.paths, &ConnectOptions::default().features(Vec::new()))
        .await
        .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let session = new
        .create_session(
            serde_json::from_value::<CreateSession>(serde_json::json!({
                "harness": {"kind": "fake"},
                "cwd": cwd.path(),
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let filter = SubscriptionFilter {
        sessions: vec![session.id],
        ..SubscriptionFilter::default()
    };
    let mut old_events = old.subscribe(filter.clone(), None).await.unwrap();
    let mut new_events = new.subscribe(filter, None).await.unwrap();
    new.send_turn(
        session.id,
        TurnInput::text(format!("go\n!ask {}", planet_question())),
    )
    .await
    .unwrap();
    let pending = |client: &Client| {
        let client = client.clone();
        async move {
            within("the question is pending", async {
                loop {
                    // The request is listed a moment before the row says
                    // the session is waiting: wait for both (a blocking
                    // question does put it in that state).
                    let detail = client.get_session_detail(session.id).await.unwrap();
                    if let Some(request) = detail.pending_approvals.first()
                        && matches!(detail.session.state, SessionState::AwaitingApproval { .. })
                    {
                        break request.clone();
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
        }
    };
    // The new client gets the structured questions; the old one a question
    // whose lone choice is offered as options, which it already knows how
    // to answer.
    let whole = pending(&new).await;
    let (_, questions) = whole.subject.questions().expect("structured");
    assert_eq!(questions[0].options().len(), 2);
    assert_eq!(whole.options, vec![]);
    let older = pending(&old).await;
    let ApprovalSubject::Question { prompt } = &older.subject else {
        panic!("downgraded subject expected, got {:?}", older.subject);
    };
    assert!(prompt.contains("Which planet") && prompt.contains("2) Mercury: First"));
    let ids: Vec<&str> = older.options.iter().map(|o| o.id.as_str()).collect();
    assert_eq!(ids, ["choice:0", "choice:1"]);
    assert_eq!(older.id, whole.id);

    // The old client answers the way it always did; the daemon turns the
    // pick into an answer the harness takes.
    old.respond_approval(
        session.id,
        older.id,
        Decision::Selected {
            option: "choice:1".into(),
            effect: DecisionEffect::AllowOnce,
            message: None,
        },
    )
    .await
    .unwrap();

    // Each stream says how it was answered, in the shape it understands.
    assert_eq!(
        resolved(&mut new_events).await,
        Decision::Answers {
            answers: vec![Answer {
                question: "planet".into(),
                reply: Reply::chosen(vec!["Mercury".into()]),
            }]
        }
    );
    assert_eq!(
        resolved(&mut old_events).await,
        Decision::Answered {
            text: "planet: Mercury".into()
        }
    );
    within("the turn ends after the answer", async {
        loop {
            let detail = new.get_session_detail(session.id).await.unwrap();
            if matches!(detail.session.state, SessionState::Idle) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    // `open_session` writes what the session holds before it reads, so the
    // reply is there (a plain transcript read can run ahead of the store).
    let (transcript, _) = new
        .open_session(session.id, 50, false)
        .await
        .unwrap()
        .into_parts();
    let items: Vec<_> = transcript.iter().collect();
    let reply = serde_json::to_string(&items).unwrap();
    assert!(reply.contains("[answers -> planet: Mercury]"), "{reply}");
}

#[tokio::test]
async fn a_panicking_client_test_reaps_its_daemon_even_without_discovery() {
    use futures::FutureExt as _;
    #[cfg(unix)]
    let modes = [false, true];
    #[cfg(not(unix))]
    let modes = [false];
    for stopped in modes {
        let env = Env::new();
        let home = env.paths.home.clone();
        let client = env.client().await;
        let pid = client.daemon().pid;
        #[cfg(unix)]
        if stopped {
            let native = rustix::process::Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
            rustix::process::kill_process(native, rustix::process::Signal::STOP).unwrap();
        }
        #[cfg(not(unix))]
        let _ = stopped;
        // A startup/crash can leave no discovery file; cleanup still owns the home.
        std::fs::remove_file(&env.paths.discovery).unwrap();
        let result = std::panic::AssertUnwindSafe(async move {
            let _env = env;
            let _client = client;
            panic!("simulated mid-test assertion failure");
        })
        .catch_unwind()
        .await;
        assert!(result.is_err());
        assert!(!alive(pid), "test daemon survived panic");
        assert!(
            daemon_guard::pids_for_home(&home).is_empty(),
            "no daemon pids left for home"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proposed_plans_reach_new_clients_whole_and_older_ones_as_a_question() {
    use fleet_core::event::{ApprovalSubject, Decision, DecisionEffect, TurnInput};
    use fleet_core::model::{PermissionMode, SessionState};
    use fleet_core::{Change, plan};
    use fleet_protocol::CreateSession;
    use fleet_protocol::handshake::feature;

    let env = Env::new();
    let new = env.client().await;
    // A client from before proposed plans: it knows structured questions only.
    let older = Client::connect_with(
        &env.paths,
        &ConnectOptions::default().features(vec![feature::APPROVAL_QUESTIONS.into()]),
    )
    .await
    .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let session = new
        .create_session(
            serde_json::from_value::<CreateSession>(serde_json::json!({
                "harness": {"kind": "fake", "agent": "fake:plan=1"},
                "cwd": cwd.path(),
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    new.update_session_settings(
        session.id,
        Change::Keep,
        Change::Keep,
        Some(PermissionMode::Plan),
        None,
    )
    .await
    .unwrap();
    let filter = SubscriptionFilter {
        sessions: vec![session.id],
        ..SubscriptionFilter::default()
    };
    let mut older_events = older.subscribe(filter, None).await.unwrap();
    new.send_turn(
        session.id,
        TurnInput::text("plan\n!plan \"# Clamp\\n\\n1. Clamp\""),
    )
    .await
    .unwrap();
    let pending = |client: &Client| {
        let client = client.clone();
        async move {
            within("the plan is offered", async {
                loop {
                    let detail = client.get_session_detail(session.id).await.unwrap();
                    if let Some(request) = detail.pending_approvals.first()
                        && matches!(detail.session.state, SessionState::Idle)
                    {
                        break request.clone();
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
        }
    };
    let whole = pending(&new).await;
    assert_eq!(whole.subject.plan(), Some("# Clamp\n\n1. Clamp"));
    let down = pending(&older).await;
    assert_eq!(
        down.subject,
        ApprovalSubject::Question {
            prompt: "Implement this plan?\n\n# Clamp\n\n1. Clamp".into()
        }
    );
    assert_eq!(down.options, whole.options);
    // The event stream downgrades it the same way.
    let streamed = within("the request on the older stream", async {
        loop {
            if let Some(SubscriptionItem::Event(envelope)) = older_events.next().await
                && let EventBody::Session { event, .. } = envelope.body
                && let fleet_core::event::EventKind::ApprovalRequested { request } = event.kind
            {
                break request;
            }
        }
    })
    .await;
    assert_eq!(streamed, down);

    // The older client implements it with the option it was shown.
    older
        .respond_approval(
            session.id,
            down.id,
            Decision::Selected {
                option: plan::IMPLEMENT.into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
        )
        .await
        .unwrap();
    within("implementing runs a turn", async {
        loop {
            if let Some(SubscriptionItem::Event(envelope)) = older_events.next().await
                && let EventBody::Session { event, .. } = envelope.body
                && let fleet_core::event::EventKind::TurnEnded { .. } = event.kind
            {
                break;
            }
        }
    })
    .await;
    let detail = new.get_session_detail(session.id).await.unwrap();
    assert_eq!(detail.session.permission_mode, PermissionMode::Ask);
    assert_eq!(detail.pending_approvals, vec![]);
}

use ::tempfile as test_tempdir;
