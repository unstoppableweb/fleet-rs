//! Pool tests with a fake connector (no processes).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::split;

use super::*;
use crate::connection::ConnectionConfig;
use crate::connection::tests::Server;
use crate::framing::{LineReader, Next};
use crate::process::ProcessControl;

#[derive(Debug, Default)]
struct FakeControl {
    shutdowns: Arc<AtomicUsize>,
    /// When set, a stop waits for a permit.
    stop_gate: Option<Arc<tokio::sync::Semaphore>>,
}

#[async_trait]
impl ProcessControl for FakeControl {
    async fn shutdown(&self) -> Result<(), CodexError> {
        if let Some(gate) = &self.stop_gate {
            gate.acquire().await.unwrap().forget();
        }
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct FakeConnector {
    connects: AtomicUsize,
    expected_program: Option<PathBuf>,
    shutdowns: Arc<AtomicUsize>,
    fail: parking_lot::Mutex<Option<CodexError>>,
    delay: Duration,
    /// Server ends of started processes, so tests can kill them.
    servers: parking_lot::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// Given to every process's control (see [`FakeControl::stop_gate`]).
    stop_gate: Option<Arc<tokio::sync::Semaphore>>,
    /// Report this test process's own pid as the app-server's, so the pool
    /// can read a real identity. Only read, never signalled: stops go to
    /// [`FakeControl`].
    own_pid: bool,
}

/// Reports this test process's pid (see [`FakeConnector::own_pid`]).
pub(crate) struct OwnPid;

#[async_trait]
impl crate::connection::ExitProbe for OwnPid {
    fn pid(&self) -> Option<u32> {
        Some(std::process::id())
    }

    async fn describe(&self) -> String {
        "test process".to_owned()
    }
}

#[async_trait]
impl Connector for FakeConnector {
    async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
        if let Some(program) = &self.expected_program {
            assert_eq!(profile.binary(), program.as_os_str());
        }
        self.connects.fetch_add(1, Ordering::SeqCst);
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        if let Some(err) = self.fail.lock().clone() {
            return Err(err);
        }
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (cr, cw) = split(client_io);
        let (sr, sw) = split(server_io);
        let mut server = Server::new(LineReader::new(sr, 1 << 20), sw);
        let task = tokio::spawn(async move {
            server.handshake().await;
            // Drain until the client closes its write half.
            while let Ok(Next::Line(_)) = server.next_line().await {}
        });
        self.servers.lock().push(task);
        let probe = self
            .own_pid
            .then(|| Arc::new(OwnPid) as Arc<dyn crate::connection::ExitProbe>);
        let connection = Connection::connect(cr, cw, ConnectionConfig::default(), probe).await?;
        Ok(Process {
            connection,
            control: Box::new(FakeControl {
                shutdowns: Arc::clone(&self.shutdowns),
                stop_gate: self.stop_gate.clone(),
            }),
        })
    }
}

/// Holds the queue of the log writes, after the ones asked for so far.
pub(crate) async fn hold_log(pool: &Pool) -> tokio::sync::OwnedMutexGuard<()> {
    tokio::task::yield_now().await;
    let turn = Arc::clone(&pool.inner.log.as_ref().unwrap().turn);
    turn.lock_owned().await
}

thread_local! {
    /// Runs once, when a quarantine has given `state` free.
    pub(super) static STATE_IS_FREE: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

fn profile(tag: &str) -> SpawnProfile {
    mode_profile(tag, PermissionMode::Ask)
}

fn mode_profile(tag: &str, mode: PermissionMode) -> SpawnProfile {
    SpawnProfile::new(
        "codex",
        mode,
        [("model".to_owned(), format!("\"{tag}\""))],
        [],
    )
}

fn pool(connector: &Arc<FakeConnector>, max: usize, ttl: Duration) -> Pool {
    Pool::new(
        Arc::clone(connector) as Arc<dyn Connector>,
        PoolConfig {
            max_threads_per_process: max,
            idle_ttl: ttl,
        },
    )
}

#[tokio::test]
async fn app_server_policy_is_refreshed_on_pool_retry() {
    use fleet_harness::endpoint::GatewayEnvNames;
    use fleet_harness::{HarnessDriver as _, SessionSpec};

    const NAME: &str = "OPENAI_FLEET_TEST_RETRY_POLICY";

    #[derive(Default)]
    struct RetryConnector {
        inner: FakeConnector,
        names: GatewayEnvNames,
        observed: parking_lot::Mutex<Vec<bool>>,
    }

    #[async_trait]
    impl Connector for RetryConnector {
        async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
            let removed = profile
                .env()
                .iter()
                .any(|(name, value)| name == NAME && value.is_none());
            self.observed.lock().push(removed);
            if self.inner.connects.load(Ordering::SeqCst) == 0 {
                let process = self.inner.connect(profile).await?;
                self.names.write().insert(NAME.to_owned());
                process.connection.close("test startup closed");
                return Ok(process);
            }
            Err(CodexError::Launch {
                program: "fake-app-server".into(),
                message: "profile recorded".into(),
            })
        }
    }

    for model_list in [false, true] {
        let connector = Arc::new(RetryConnector::default());
        let driver =
            crate::CodexDriver::with_connector(crate::CodexConfig::default(), connector.clone());
        driver
            .set_gateway_env_names(Arc::clone(&connector.names))
            .unwrap();
        if model_list {
            let _ = driver.models_for_speed(None).await;
        } else {
            let spec = SessionSpec::new(
                fleet_core::SessionId::new(),
                fleet_core::model::HarnessKind::Codex,
                "/work/tree".into(),
            );
            let (sink, _stream) = fleet_harness::sink::channel(1);
            assert!(matches!(
                driver.open(spec, sink).await,
                Err(fleet_harness::HarnessError::Launch { .. })
            ));
        }
        assert_eq!(
            connector.observed.lock().as_slice(),
            [false, true],
            "model list: {model_list}"
        );
    }
}

#[tokio::test]
async fn session_literals_keep_distinct_processes_under_gateway_policy() {
    const NAME: &str = "OPENAI_FLEET_TEST_SYNTHETIC_SESSION";
    let pool = pool(
        &Arc::new(FakeConnector::default()),
        8,
        Duration::from_secs(60),
    );
    let names = GatewayEnvNames::default();
    names.write().insert(NAME.into());
    pool.set_gateway_env_names(&names).unwrap();
    let cfg = crate::CodexConfig::default();
    for value in [
        None,
        Some("synthetic-first"),
        Some("synthetic-second"),
        Some("synthetic-first"),
    ] {
        let edits = value
            .into_iter()
            .map(|value| (NAME.into(), Some(value.into())))
            .collect();
        let profile = cfg.app_server_profile(
            PermissionMode::Ask,
            Vec::new(),
            edits,
            crate::process::EnvScope::default(),
        );
        drop(pool.acquire(&profile).await.unwrap());
    }
    assert_eq!(pool.stats().spawned_total, 3);
    pool.shutdown().await;
}

#[tokio::test]
async fn pool_retry_does_not_reuse_a_newly_available_old_policy_slot() {
    const NAME: &str = "OPENAI_FLEET_TEST_RETRY_SELECTION";

    #[derive(Default)]
    struct RetryConnector {
        inner: FakeConnector,
        names: GatewayEnvNames,
        observed: Mutex<Vec<bool>>,
        warm: Mutex<Option<Lease>>,
    }

    #[async_trait]
    impl Connector for RetryConnector {
        async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
            let attempt = {
                let mut observed = self.observed.lock();
                observed.push(
                    profile
                        .env()
                        .iter()
                        .any(|(name, value)| name == NAME && value.is_none()),
                );
                observed.len()
            };
            let process = self.inner.connect(profile).await?;
            if attempt == 2 {
                self.names.write().insert(NAME.into());
                process.connection.close("test startup closed");
                drop(self.warm.lock().take().unwrap());
            }
            Ok(process)
        }
    }

    let connector = Arc::new(RetryConnector::default());
    let pool = Pool::new(
        connector.clone(),
        PoolConfig {
            max_threads_per_process: 1,
            ..PoolConfig::default()
        },
    );
    pool.set_gateway_env_names(&connector.names).unwrap();
    let profile = profile("retry");
    let warm = pool.acquire(&profile).await.unwrap();
    let warm_slot = warm.release.slot;
    *connector.warm.lock() = Some(warm);

    let retry = pool.acquire(&profile).await.unwrap();
    assert_ne!(retry.release.slot, warm_slot);
    assert_eq!(connector.observed.lock().as_slice(), [false, false, true]);
}

#[tokio::test]
async fn app_server_policy_is_refreshed_on_initializer_handoff() {
    use fleet_harness::endpoint::GatewayEnvNames;
    use fleet_harness::{HarnessDriver as _, SessionSpec};

    const NAME: &str = "OPENAI_FLEET_TEST_HANDOFF_POLICY";

    #[derive(Default)]
    struct HandoffConnector(Mutex<Vec<bool>>);

    #[async_trait]
    impl Connector for HandoffConnector {
        async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
            let first = {
                let mut seen = self.0.lock();
                seen.push(
                    profile
                        .env()
                        .iter()
                        .any(|(name, value)| name == NAME && value.is_none()),
                );
                seen.len() == 1
            };
            if first {
                std::future::pending().await
            } else {
                Err(CodexError::Launch {
                    program: "fake-app-server".into(),
                    message: "profile recorded".into(),
                })
            }
        }
    }

    let connector = Arc::new(HandoffConnector::default());
    let driver =
        crate::CodexDriver::with_connector(crate::CodexConfig::default(), connector.clone());
    let names = GatewayEnvNames::default();
    driver.set_gateway_env_names(Arc::clone(&names)).unwrap();
    let open = || {
        let spec = SessionSpec::new(
            fleet_core::SessionId::new(),
            fleet_core::model::HarnessKind::Codex,
            ".".into(),
        );
        let (sink, _) = fleet_harness::sink::channel(1);
        Box::pin(driver.open(spec, sink))
    };
    let mut initializer = open();
    let mut waiter = open();
    for (open, leased) in [(&mut initializer, 1), (&mut waiter, 2)] {
        tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                assert!(open.as_mut().poll(cx).is_pending());
                if driver.pool().stats().leased == leased {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
    }
    assert_eq!(*connector.0.lock(), [false]);
    names.write().insert(NAME.into());
    drop(initializer);
    assert!(waiter.await.is_err());
    assert_eq!(*connector.0.lock(), [false, true]);
}

#[tokio::test]
async fn threads_share_a_process_until_full_then_spill() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 3, Duration::from_secs(300));
    let p = profile("a");
    let mut leases = Vec::new();
    for _ in 0..7 {
        leases.push(pool.acquire(&p).await.unwrap());
    }
    // 7 threads at 3 per process: 3 processes.
    assert_eq!(connector.connects.load(Ordering::SeqCst), 3);
    let stats = pool.stats();
    assert_eq!((stats.processes, stats.leased), (3, 7));
    // Same connection for the first three.
    assert_eq!(
        leases[0]
            .connection()
            .server_info()
            .map(|s| s.user_agent.clone()),
        leases[1]
            .connection()
            .server_info()
            .map(|s| s.user_agent.clone())
    );
    // Releasing frees a slot that the next acquire reuses (no new process).
    leases.remove(0);
    let _again = pool.acquire(&p).await.unwrap();
    assert_eq!(connector.connects.load(Ordering::SeqCst), 3);
}

/// Modes never share a process; a thread lowered below its
/// profile's mode drains its process (no placements, resumes included) and
/// it stops when its last thread leaves; a raise above the floor is refused.
#[tokio::test]
async fn a_process_lowered_below_its_mode_drains_and_stops_when_empty() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 64, Duration::from_secs(300));
    let full = mode_profile("a", PermissionMode::FullAccess);
    let _plan = pool
        .acquire(&mode_profile("a", PermissionMode::Plan))
        .await
        .unwrap();
    let lowered = pool.acquire(&full).await.unwrap();
    let neighbour = pool.acquire(&full).await.unwrap();
    assert_eq!(connector.connects.load(Ordering::SeqCst), 2, "one per mode");

    let floor = lowered.process_floor();
    assert_eq!(floor.get(), PermissionMode::FullAccess);
    floor.lower(PermissionMode::Plan);
    assert_eq!(floor.get(), PermissionMode::Plan);
    assert_eq!(neighbour.process_floor().get(), PermissionMode::Plan);
    floor.lower(PermissionMode::FullAccess);
    assert_eq!(floor.get(), PermissionMode::Plan, "a floor never rises");
    assert_eq!(pool.stats().draining, 1);

    // Nothing lands on the drained process: a new thread (or a resume) of
    // the same profile starts another.
    let fresh = pool.acquire(&full).await.unwrap();
    assert_eq!(connector.connects.load(Ordering::SeqCst), 3);
    assert_eq!(fresh.process_floor().get(), PermissionMode::FullAccess);

    // It stops as soon as its last thread leaves, not after `idle_ttl`.
    drop(lowered);
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 0);
    drop(neighbour);
    tokio::time::timeout(Duration::from_secs(5), async {
        while connector.shutdowns.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the drained process was not stopped");
    let stats = pool.stats();
    assert_eq!((stats.processes, stats.draining), (2, 0));
}

#[tokio::test]
async fn different_profiles_never_share_a_process() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 64, Duration::from_secs(300));
    let _a = pool.acquire(&profile("a")).await.unwrap();
    let _b = pool.acquire(&profile("b")).await.unwrap();
    let _a2 = pool.acquire(&profile("a")).await.unwrap();
    assert_eq!(connector.connects.load(Ordering::SeqCst), 2);
}

#[cfg(unix)]
#[tokio::test]
async fn codex_pool_rechecks_retargeted_launcher() {
    use std::fs;
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let launcher = dir.path().join("codex");
    let alias = dir.path().join("alias");
    for (link, version) in [(&launcher, "old"), (&alias, "new")] {
        let binary = dir.path().join(version);
        fs::write(&binary, []).unwrap();
        symlink(&binary, link).unwrap();
    }
    let profile = SpawnProfile::new(&launcher, PermissionMode::Ask, [], []);
    let connector = Arc::new(FakeConnector {
        expected_program: Some(launcher.clone()),
        ..FakeConnector::default()
    });
    let pool = pool(&connector, 64, Duration::from_secs(300));
    let old_lease = pool.acquire(&profile).await.unwrap();
    let sibling = pool.acquire(&profile).await.unwrap();
    assert!(!profile.install_moved(old_lease.profile()));

    fs::rename(&alias, &launcher).unwrap();
    assert!(profile.install_moved(old_lease.profile()));
    drop(old_lease);
    let new = pool.acquire(&profile).await.unwrap();
    assert_eq!(connector.connects.load(Ordering::SeqCst), 2);
    assert!(!sibling.connection().is_closed());

    fs::rename(&launcher, dir.path().join("gone")).unwrap();
    assert!(
        !profile.install_moved(new.profile()),
        "no replacement resolves"
    );
}

#[cfg(unix)]
#[test]
fn codex_pool_uses_current_gateway_policy_after_install_lookup() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let connector = Arc::new(FakeConnector::default());
        let pool = pool(&connector, 64, Duration::from_secs(300));
        let names = GatewayEnvNames::default();
        pool.set_gateway_env_names(&names).unwrap();
        let profile = profile("policy");
        let warm = pool.acquire(&profile).await.unwrap();

        let (release, hold) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            hold.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        let acquire = pool.acquire(&profile);
        tokio::pin!(acquire);
        assert!(futures::poll!(&mut acquire).is_pending());
        names
            .write()
            .insert("OPENAI_FLEET_TEST_INSTALL_POLICY".into());
        release.send(()).unwrap();
        blocker.await.unwrap();

        let fresh = acquire.await.unwrap();
        assert_ne!(fresh.release.slot, warm.release.slot);
    });
}

#[cfg(unix)]
#[tokio::test]
async fn codex_pool_rechecks_replaced_executable() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("codex");
    let replacement = dir.path().join("replacement");
    std::fs::write(&binary, []).unwrap();
    std::fs::write(&replacement, []).unwrap();

    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 64, Duration::from_secs(300));
    let profile = SpawnProfile::new(&binary, PermissionMode::Ask, [], []);
    let old = pool.acquire(&profile).await.unwrap();

    std::fs::rename(&replacement, &binary).unwrap();
    let fresh = pool.acquire(&profile).await.unwrap();
    assert_ne!(fresh.release.slot, old.release.slot);
    assert!(!old.connection().is_closed());
}

#[tokio::test]
async fn a_burst_starts_each_process_once() {
    let connector = Arc::new(FakeConnector {
        delay: Duration::from_millis(20),
        ..FakeConnector::default()
    });
    let pool = pool(&connector, 10, Duration::from_secs(300));
    let p = profile("a");
    let acquires = (0..25).map(|_| {
        let pool = pool.clone();
        let p = p.clone();
        tokio::spawn(async move { pool.acquire(&p).await.unwrap() })
    });
    let leases: Vec<Lease> = futures::future::join_all(acquires)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect();
    assert_eq!(leases.len(), 25);
    assert_eq!(
        connector.connects.load(Ordering::SeqCst),
        3,
        "ceil(25/10) processes"
    );
    assert_eq!(pool.stats().spawned_total, 3);
}

#[tokio::test(start_paused = true)]
async fn idle_processes_are_reaped_after_the_ttl() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 4, Duration::from_secs(300));
    let p = profile("a");
    let lease = pool.acquire(&p).await.unwrap();
    let conn = lease.connection().clone();
    drop(lease);
    assert_eq!(pool.stats().processes, 1);

    tokio::time::sleep(Duration::from_secs(299)).await;
    assert_eq!(pool.stats().processes, 1, "reaped too early");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(pool.stats().processes, 0);
    assert_eq!(pool.stats().reaped_total, 1);
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 1);
    assert!(conn.is_closed() && conn.closed_by_shutdown());
}

#[tokio::test(start_paused = true)]
async fn reacquiring_cancels_the_reap_and_restarts_the_clock() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 4, Duration::from_secs(300));
    let p = profile("a");
    drop(pool.acquire(&p).await.unwrap());
    tokio::time::sleep(Duration::from_secs(200)).await;
    let lease = pool.acquire(&p).await.unwrap(); // busy again
    tokio::time::sleep(Duration::from_secs(400)).await;
    assert_eq!(pool.stats().processes, 1, "busy process was reaped");
    drop(lease); // idle clock restarts now
    tokio::time::sleep(Duration::from_secs(299)).await;
    assert_eq!(pool.stats().processes, 1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(pool.stats().processes, 0);
    assert_eq!(connector.connects.load(Ordering::SeqCst), 1);
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn startup_failure_is_reported_to_every_waiter_and_not_cached() {
    let connector = Arc::new(FakeConnector {
        delay: Duration::from_millis(10),
        ..FakeConnector::default()
    });
    *connector.fail.lock() = Some(CodexError::Launch {
        program: "codex".into(),
        message: "no such file".into(),
    });
    let pool = pool(&connector, 8, Duration::from_secs(300));
    let p = profile("a");
    let results = futures::future::join_all((0..4).map(|_| pool.acquire(&p))).await;
    assert!(
        results
            .iter()
            .all(|r| matches!(r, Err(CodexError::Launch { .. })))
    );
    assert_eq!(pool.stats().processes, 0, "failed slot must not linger");
    assert_eq!(pool.stats().leased, 0);
    // Not cached: after the fix a later acquire works.
    *connector.fail.lock() = None;
    assert!(pool.acquire(&p).await.is_ok());
}

#[tokio::test]
async fn a_dead_process_is_not_handed_out_again() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 8, Duration::from_secs(300));
    let p = profile("a");
    let first = pool.acquire(&p).await.unwrap();
    first.connection().close("child exited");
    let second = pool.acquire(&p).await.unwrap();
    assert!(!second.connection().is_closed());
    assert_eq!(connector.connects.load(Ordering::SeqCst), 2);
    drop(first); // releasing the dead process's last slot removes it
    assert_eq!(pool.stats().processes, 1);
}

#[tokio::test]
async fn shutdown_stops_everything_and_refuses_new_leases() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 2, Duration::from_secs(300));
    let leases = [
        pool.acquire(&profile("a")).await.unwrap(),
        pool.acquire(&profile("a")).await.unwrap(),
        pool.acquire(&profile("a")).await.unwrap(),
        pool.acquire(&profile("b")).await.unwrap(),
    ];
    pool.shutdown().await;
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 3);
    assert!(leases.iter().all(|l| l.connection().is_closed()));
    assert!(matches!(
        pool.acquire(&profile("a")).await,
        Err(CodexError::ShuttingDown)
    ));
    assert_eq!(pool.stats().processes, 0);
}

#[tokio::test]
async fn shutdown_racing_an_in_flight_start_does_not_leak_the_process() {
    // Regression (Gate 2b nit): `shutdown` drained the slot table while a
    // start was in flight; the process then started with nobody left to stop
    // it.
    let connector = Arc::new(FakeConnector {
        delay: Duration::from_millis(100),
        ..FakeConnector::default()
    });
    let pool = pool(&connector, 4, Duration::from_secs(300));
    let acquiring = {
        let pool = pool.clone();
        tokio::spawn(async move { pool.acquire(&profile("a")).await.map(|_| ()) })
    };
    // Let the start begin, then shut down while it is still in flight.
    while connector.connects.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    pool.shutdown().await;
    assert!(matches!(
        acquiring.await.unwrap(),
        Err(CodexError::ShuttingDown)
    ));
    // The process that finished starting was stopped, not left running.
    tokio::time::timeout(Duration::from_secs(2), async {
        while connector.shutdowns.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the in-flight process leaked");
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 1);
    assert_eq!(pool.stats().processes, 0);
    assert_eq!(pool.stats().leased, 0);
}

#[tokio::test]
async fn sessions_with_different_env_policies_never_share_a_process() {
    use crate::process::EnvScope;
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 8, Duration::from_secs(300));
    let minimal = profile("a");
    let all = profile("a").with_env_scope(EnvScope::All);
    let plus = profile("a").with_env_scope(EnvScope::MinimalPlus(vec!["SSH_AUTH_SOCK".into()]));
    let _l = [
        pool.acquire(&minimal).await.unwrap(),
        pool.acquire(&minimal).await.unwrap(),
        pool.acquire(&all).await.unwrap(),
        pool.acquire(&plus).await.unwrap(),
    ];
    assert_eq!(
        connector.connects.load(Ordering::SeqCst),
        3,
        "one process per distinct env policy; equal policies share"
    );
}

#[tokio::test]
async fn shutdown_waits_for_a_drained_process_after_its_quarantine_cleared() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let connector = Arc::new(FakeConnector {
        stop_gate: Some(Arc::clone(&gate)),
        ..FakeConnector::default()
    });
    let pool = pool(&connector, 4, Duration::from_secs(300));
    let lease = pool.acquire(&profile("a")).await.unwrap();
    let quarantine = lease
        .quarantine("th-1", "archive timed out", Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(pool.stats().draining, 1);
    // A late archive confirms the unload, then the last lease leaves: the
    // drained process is in neither the slot table nor the quarantine.
    quarantine.clear();
    drop(lease);
    let stats = pool.stats();
    assert_eq!((stats.processes, stats.quarantined), (0, 0));
    let shutdown = tokio::spawn({
        let pool = pool.clone();
        async move { pool.shutdown().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !shutdown.is_finished(),
        "shutdown missed a stop in progress"
    );
    gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), shutdown)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_stop_of_an_old_process_does_not_release_a_newer_quarantine() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 4, Duration::from_secs(300));
    let first = pool.acquire(&profile("a")).await.unwrap();
    let old = first
        .quarantine("th-1", "archive timed out", Duration::from_secs(1))
        .await
        .unwrap();
    let wait = pool.await_release("th-1", Duration::from_secs(5));
    tokio::pin!(wait);
    assert!(futures::poll!(&mut wait).is_pending());
    // The first quarantine clears, and the thread is quarantined again on a
    // second process before the waiter runs.
    old.clear();
    let second = pool.acquire(&profile("b")).await.unwrap();
    let newer = second
        .quarantine("th-1", "archive timed out", Duration::from_secs(1))
        .await
        .unwrap();
    // The first process then stops. Its stop and the cleared entry are both
    // ready when the waiter runs, and the stop is taken first (`biased`):
    // it must not release the newer quarantine.
    drop(first);
    while connector.shutdowns.load(Ordering::SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    assert!(futures::poll!(&mut wait).is_pending());
    newer.clear();
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .unwrap()
        .unwrap();
    drop(second);
}

#[tokio::test]
async fn shutdown_waits_for_a_process_removed_but_not_yet_stopping() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let connector = Arc::new(FakeConnector {
        stop_gate: Some(Arc::clone(&gate)),
        ..FakeConnector::default()
    });
    let pool = pool(&connector, 4, Duration::from_secs(300));
    let lease = pool.acquire(&profile("a")).await.unwrap();
    let (profile, slot) = (Arc::clone(&lease.release.profile), lease.release.slot);
    // What the last release does, stopped between its two halves: the slot
    // is removed under the state lock, and its stop has not started yet.
    let removed = {
        let mut state = pool.inner.state.lock();
        remove_slot(&mut state, &profile, slot)
    }
    .unwrap();
    assert_eq!(pool.stats().processes, 0);
    let shutdown = tokio::spawn({
        let pool = pool.clone();
        async move { pool.shutdown().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!shutdown.is_finished(), "shutdown missed a removed process");
    pool.inner.stop_removed(slot, &removed);
    gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), shutdown)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 1);
    drop(lease);
}

#[tokio::test]
async fn a_quarantine_waits_for_an_open_of_its_thread_and_retires_after_the_limit() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 4, Duration::from_secs(300));
    let lease = pool.acquire(&profile("a")).await.unwrap();
    // An open of the thread is between its quarantine check and its load.
    let open = pool
        .lock_thread("th-1", Duration::from_secs(1))
        .await
        .unwrap();
    let quarantine = lease.quarantine("th-1", "archive timed out", Duration::from_secs(5));
    tokio::pin!(quarantine);
    assert!(futures::poll!(&mut quarantine).is_pending());
    assert_eq!(pool.stats().quarantined, 0);
    drop(open);
    let quarantine = tokio::time::timeout(Duration::from_secs(5), quarantine)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pool.stats().quarantined, 1);
    quarantine.clear();
    // With the lock still held at the limit, the caller is told to retire,
    // and the thread stays refused until that stop is confirmed.
    let open = pool
        .lock_thread("th-1", Duration::from_secs(1))
        .await
        .unwrap();
    // That open ends when `state` is free, and the next one does not load.
    let (seen, result) = std::sync::mpsc::channel();
    let next = pool.clone();
    STATE_IS_FREE.set(Some(Box::new(move || {
        drop(open);
        let check = async {
            let _lock = next.lock_thread("th-1", Duration::ZERO).await?;
            next.await_release("th-1", Duration::ZERO).await
        };
        let loads = matches!(check.now_or_never(), Some(Ok(())));
        seen.send((next.stats().draining, loads)).unwrap();
    })));
    let lease = pool.acquire(&profile("b")).await.unwrap();
    assert!(
        lease
            .quarantine("th-1", "archive timed out", Duration::from_millis(50))
            .await
            .is_err()
    );
    assert_eq!(result.try_recv(), Ok((2, false)));
    assert_eq!(pool.stats().quarantined, 1);
}

#[tokio::test]
async fn a_lock_waiter_that_gives_up_leaves_no_table_entry() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 4, Duration::from_secs(300));
    let held = pool
        .lock_thread("th-1", Duration::from_secs(1))
        .await
        .unwrap();
    // One waiter times out, one is cancelled.
    assert!(
        pool.lock_thread("th-1", Duration::from_millis(20))
            .await
            .is_err()
    );
    let cancelled = tokio::spawn({
        let pool = pool.clone();
        async move { pool.lock_thread("th-1", Duration::from_secs(60)).await }
    });
    tokio::task::yield_now().await;
    cancelled.abort();
    let _ = cancelled.await;
    assert_eq!(pool.inner.thread_locks.lock().len(), 1);
    drop(held);
    assert!(pool.inner.thread_locks.lock().is_empty());
    // The other order: the holder lets go first, handing the lock to a
    // waiter whose task is then cancelled before it runs.
    let held = pool
        .lock_thread("th-1", Duration::from_secs(1))
        .await
        .unwrap();
    let waiter = tokio::spawn({
        let pool = pool.clone();
        async move { pool.lock_thread("th-1", Duration::from_secs(60)).await }
    });
    tokio::task::yield_now().await;
    drop(held);
    waiter.abort();
    let _ = waiter.await;
    assert!(pool.inner.thread_locks.lock().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lock_waiters_cancelled_at_the_same_time_leave_no_table_entry() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 4, Duration::from_secs(300));
    for _ in 0..50 {
        let held = pool
            .lock_thread("th-1", Duration::from_secs(1))
            .await
            .unwrap();
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { pool.lock_thread("th-1", Duration::from_secs(60)).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(2)).await;
        for waiter in &waiters {
            waiter.abort();
        }
        for waiter in waiters {
            let _ = waiter.await;
        }
        drop(held);
        assert!(pool.inner.thread_locks.lock().is_empty());
    }
}

#[tokio::test]
async fn a_logged_quarantine_is_written_and_refuses_its_thread_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("codex-quarantine.json");
    let connector = Arc::new(FakeConnector {
        own_pid: true,
        ..FakeConnector::default()
    });
    let first = Pool::with_quarantine_log(
        Arc::clone(&connector) as Arc<dyn Connector>,
        PoolConfig::default(),
        path.clone(),
    );
    let lease = first.acquire(&profile("a")).await.unwrap();
    let _quarantine = lease
        .quarantine("th-1", "archive timed out", Duration::from_secs(1))
        .await
        .unwrap();
    let logged = std::fs::read_to_string(&path).unwrap();
    assert!(logged.contains("th-1"), "{logged}");
    // Changes during a write share the next one, and it has all of them.
    let late = async |thread| lease.quarantine(thread, "", Duration::ZERO).await.unwrap();
    let hung = hold_log(&first).await;
    let shared = first.inner.persist_soon(Instant::now()).unwrap();
    late("th-2").await.clear();
    let _third = late("th-3").await;
    assert!(shared.ptr_eq(&first.inner.persist_soon(Instant::now()).unwrap()));
    drop(hung);
    let hung = hold_log(&first).await;
    let logged = std::fs::read_to_string(&path).unwrap();
    assert!(logged.contains("th-3") && !logged.contains("th-2"));
    // A write fails: one session still waits for it, and one has left.
    let mut waits = Box::pin(lease.quarantine("th-4", "", Duration::from_mins(1)));
    assert!(futures::poll!(&mut waits).is_pending());
    let _fifth = late("th-5").await;
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    std::fs::create_dir(&tmp).unwrap();
    drop(hung);
    assert!(waits.await.is_err());
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 0);
    std::fs::remove_dir(&tmp).unwrap();
    // Nor does a file that takes each write and refuses the sync.
    #[cfg(unix)]
    {
        let before = std::fs::read(&path).unwrap();
        std::os::unix::fs::symlink("/dev/null", &tmp).unwrap();
        assert!(first.inner.persist().is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        std::fs::remove_file(&tmp).unwrap();
    }
    // A write after the shutdown began does not replace the file.
    first.shutdown().await;
    first.inner.state.lock().quarantined.clear();
    let write = first.inner.persist_soon(Instant::now()).unwrap();
    write.await.unwrap();
    for end in ["tmp.1", "tmp.+1", "tmp.001", "tmp.0"] {
        std::fs::write(path.with_extension(end), "left").unwrap();
    }
    // A new pool (a restarted daemon) reads it: the recorded process (this
    // test process) still exists, so the thread stays refused.
    let second = Pool::with_quarantine_log(
        Arc::clone(&connector) as Arc<dyn Connector>,
        PoolConfig::default(),
        path,
    );
    assert!(matches!(
        second
            .await_release("th-1", Duration::from_millis(600))
            .await,
        Err(CodexError::Quarantined(_))
    ));
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 4);
    drop(lease);
}

#[tokio::test]
async fn with_a_log_an_unsafe_quarantine_is_refused_so_the_caller_retires() {
    let dir = tempfile::tempdir().unwrap();
    // No process identity: the record could not be checked after a restart.
    let unknown = Arc::new(FakeConnector::default());
    let pool = Pool::with_quarantine_log(
        Arc::clone(&unknown) as Arc<dyn Connector>,
        PoolConfig::default(),
        dir.path().join("a.json"),
    );
    let lease = pool.acquire(&profile("a")).await.unwrap();
    assert!(
        lease
            .quarantine("th-1", "archive timed out", Duration::from_secs(1))
            .await
            .is_err()
    );
    // Still refused in memory until the caller's stop is confirmed.
    assert_eq!(pool.stats().quarantined, 1);
    drop(lease);
    // The log cannot be written (its directory does not exist).
    let known = Arc::new(FakeConnector {
        own_pid: true,
        ..FakeConnector::default()
    });
    let pool = Pool::with_quarantine_log(
        Arc::clone(&known) as Arc<dyn Connector>,
        PoolConfig::default(),
        dir.path().join("missing").join("b.json"),
    );
    let lease = pool.acquire(&profile("a")).await.unwrap();
    assert!(
        lease
            .quarantine("th-1", "archive timed out", Duration::from_secs(1))
            .await
            .is_err()
    );
    // Still refused in memory until the caller's stop is confirmed.
    assert_eq!(pool.stats().quarantined, 1);
    drop(lease);
}

#[tokio::test]
async fn a_fallback_retire_keeps_the_thread_refused_until_the_stop_is_confirmed() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let connector = Arc::new(FakeConnector {
        own_pid: true,
        stop_gate: Some(Arc::clone(&gate)),
        ..FakeConnector::default()
    });
    // The log cannot be written: the quarantine is not durable, so the
    // caller is told to retire.
    let pool = Pool::with_quarantine_log(
        Arc::clone(&connector) as Arc<dyn Connector>,
        PoolConfig::default(),
        dir.path().join("missing").join("log.json"),
    );
    let lease = pool.acquire(&profile("a")).await.unwrap();
    assert!(
        lease
            .quarantine("th-1", "archive timed out", Duration::from_secs(1))
            .await
            .is_err()
    );
    // A fork of the thread waits, before and after the retire starts.
    let fork = pool.await_release("th-1", Duration::from_secs(10));
    tokio::pin!(fork);
    assert!(futures::poll!(&mut fork).is_pending());
    lease.retire("the thread could not be quarantined");
    for _ in 0..10 {
        tokio::task::yield_now().await;
        assert!(
            futures::poll!(&mut fork).is_pending(),
            "loaded before the stop"
        );
    }
    // The stop is confirmed: the fork goes ahead.
    gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), fork)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(connector.shutdowns.load(Ordering::SeqCst), 1);
    drop(lease);
}

#[tokio::test]
async fn an_unreadable_log_refuses_every_thread_and_is_not_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("codex-quarantine.json");
    let connector = Arc::new(FakeConnector {
        own_pid: true,
        ..FakeConnector::default()
    });
    let cut = br#"{"threads":[{"thread":"th-"#;
    for bytes in [&[][..], &[0; 40][..], &cut[..]] {
        std::fs::write(&path, bytes).unwrap();
        let pool = Pool::with_quarantine_log(
            Arc::clone(&connector) as Arc<dyn Connector>,
            PoolConfig::default(),
            path.clone(),
        );
        let wait = Duration::from_millis(100);
        let refused = pool.await_release("any-thread", wait).await.unwrap_err();
        assert!(matches!(refused, CodexError::QuarantineLog(_)));
        // An agent can read it: whom to ask, and no file.
        let text = refused.to_string();
        // The MCP bridge looks for these words (fleet-mcp, `client_message`).
        assert!(text.contains("An agent asks the person"), "{text}");
        assert!(text.contains("The person runs `fleet daemon status` in a terminal"));
        assert!(!text.contains("codex-quarantine"), "{text}");
        // The status shows the same reason.
        let problem = pool.log_problem().expect("a reason for the status");
        assert!(text.contains(&format!("is damaged ({problem})")), "{text}");
        let lease = pool.acquire(&profile("a")).await.unwrap();
        assert!(
            lease
                .quarantine("th-1", "archive timed out", Duration::from_secs(1))
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        drop(lease);
    }
}

#[tokio::test]
async fn a_logged_quarantine_refuses_its_thread_while_the_old_process_exists() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("codex-quarantine.json");
    // A process that still exists: this test process (only read, never
    // signalled). A process that is gone: a child this test started and
    // that exited on its own.
    let me = std::process::id();
    let me_start = fleet_proc::process_start_time(me).unwrap();
    let mut child = std::process::Command::new("sleep")
        .arg("0.2")
        .spawn()
        .unwrap();
    let gone = child.id();
    let gone_start = fleet_proc::process_start_time(gone).unwrap();
    child.wait().unwrap();
    std::fs::write(
        &path,
        serde_json::to_vec(&serde_json::json!({"threads": [
            {"thread": "th-alive", "pid": me, "start_time": me_start},
            {"thread": "th-gone", "pid": gone, "start_time": gone_start},
        ]}))
        .unwrap(),
    )
    .unwrap();
    let connector = Arc::new(FakeConnector::default());
    let pool = Pool::with_quarantine_log(
        Arc::clone(&connector) as Arc<dyn Connector>,
        PoolConfig::default(),
        path.clone(),
    );
    // The gone process's entry was dropped at load; the other one holds.
    pool.await_release("th-gone", Duration::from_millis(100))
        .await
        .unwrap();
    assert!(matches!(
        pool.await_release("th-alive", Duration::from_millis(600))
            .await,
        Err(CodexError::Quarantined(_))
    ));
    let logged: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let threads: Vec<&str> = logged["threads"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["thread"].as_str())
        .collect();
    assert_eq!(threads, ["th-alive"]);
}

/// A record the restart could not prove gone may be an app-server: thread
/// loads stay refused (retryable), as for one that never exits.
#[tokio::test]
async fn an_unknown_earlier_app_server_keeps_threads_refused() {
    let connector = Arc::new(FakeConnector::default());
    let pool = pool(&connector, 4, Duration::from_secs(300));
    pool.await_release("th-any", Duration::from_millis(50))
        .await
        .unwrap();
    pool.expect_unknown();
    assert!(matches!(
        pool.await_release("th-any", Duration::from_millis(100))
            .await,
        Err(CodexError::Quarantined(_))
    ));
}

#[tokio::test]
async fn a_restarted_pool_refuses_threads_until_the_swept_app_servers_have_exited() {
    let connector = Arc::new(FakeConnector::default());
    // An earlier app-server: a child this test started, held on a stdin
    // pipe the test owns. It exits only when the test closes that pipe
    // (end of input, no signal), and a thread reaps it.
    let mut child = std::process::Command::new("cat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let hold = child.stdin.take().unwrap();
    let swept = (
        child.id(),
        fleet_proc::process_start_time(child.id()).unwrap(),
    );
    let reaper = std::thread::spawn(move || child.wait());
    let pool = pool(&connector, 4, Duration::from_secs(300));
    pool.expect_gone([swept]);
    // Every existing thread is refused while it runs, also one that no
    // quarantine log names (a crash before the log was written).
    assert!(matches!(
        pool.await_release("th-any", Duration::from_millis(100))
            .await,
        Err(CodexError::Quarantined(_))
    ));
    // Once it has exited, loads go ahead.
    drop(hold);
    pool.await_release("th-any", Duration::from_secs(5))
        .await
        .unwrap();
    reaper.join().unwrap().unwrap();
    // An earlier app-server that is still there (this test process, only
    // read) keeps every thread refused.
    let me = std::process::id();
    let pool = pool_with(&connector);
    pool.expect_gone([(me, fleet_proc::process_start_time(me).unwrap())]);
    assert!(matches!(
        pool.await_release("th-any", Duration::from_millis(600))
            .await,
        Err(CodexError::Quarantined(_))
    ));
}

fn pool_with(connector: &Arc<FakeConnector>) -> Pool {
    pool(connector, 4, Duration::from_secs(300))
}

#[tokio::test]
async fn swept_app_servers_stay_refused_across_a_second_restart_until_they_exit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("codex-quarantine.json");
    let connector = Arc::new(FakeConnector::default());
    // An earlier app-server: a child this test started, held on a stdin
    // pipe the test owns (end of input ends it; no signal), reaped by a
    // thread.
    let mut child = std::process::Command::new("cat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let hold = child.stdin.take().unwrap();
    let swept = (
        child.id(),
        fleet_proc::process_start_time(child.id()).unwrap(),
    );
    let reaper = std::thread::spawn(move || child.wait());
    // The first restart's sweep hands it over.
    let first = Pool::with_quarantine_log(
        Arc::clone(&connector) as Arc<dyn Connector>,
        PoolConfig::default(),
        path.clone(),
    );
    first.expect_gone([swept]);
    drop(first);
    // A second restart before it exits: the sweep cleared the child
    // registry, so only the log still names it. Loads stay refused.
    let second = Pool::with_quarantine_log(
        Arc::clone(&connector) as Arc<dyn Connector>,
        PoolConfig::default(),
        path.clone(),
    );
    assert!(matches!(
        second
            .await_release("th-any", Duration::from_millis(100))
            .await,
        Err(CodexError::Quarantined(_))
    ));
    // Once it has exited, loads go ahead and the log no longer names it.
    drop(hold);
    second
        .await_release("th-any", Duration::from_secs(5))
        .await
        .unwrap();
    reaper.join().unwrap().unwrap();
    drop(hold_log(&second).await);
    let logged: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(logged["swept"], serde_json::json!([]));
}

#[tokio::test]
async fn the_driver_hands_swept_app_servers_to_its_pool() {
    // An earlier app-server that is still there: this test process, only
    // read.
    let me = std::process::id();
    let connector = Arc::new(FakeConnector::default());
    let driver = crate::CodexDriver::with_connector(
        crate::CodexConfig {
            swept_app_servers: vec![crate::EarlierProcess {
                pid: me,
                start_time: fleet_proc::process_start_time(me).unwrap(),
            }],
            ..crate::CodexConfig::default()
        },
        Arc::clone(&connector) as Arc<dyn Connector>,
    );
    assert!(matches!(
        driver
            .pool()
            .await_release("th-any", Duration::from_millis(300))
            .await,
        Err(CodexError::Quarantined(_))
    ));
}
