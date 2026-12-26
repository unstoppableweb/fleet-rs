//! Windows job-object fallback and caller isolation tests against real `fleetd`.
#![cfg(windows)]
#![expect(clippy::unwrap_used, reason = "tests panic on setup failure")]

use fleet_client::{Client, ClientError, ConnectOptions, Paths, SpawnOptions};
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV};
use fleet_daemon::{
    DaemonConfig, DriverRegistry,
    server::{Server, ServerOptions},
    test_support::open,
};
use fleet_proc::{
    EnvPolicy, SpawnSpec, StdioMode, Supervisor, SupervisorConfig, create_agents_job,
};
use fleet_protocol::{CallerKind, ClientKind, ErrorCode, RequestBody};
use std::path::{Path, PathBuf};
use std::time::Duration;

fn job_sup() -> Supervisor {
    Supervisor::with_outer_job(SupervisorConfig::default(), create_agents_job().unwrap())
}
async fn run_role(sup: &Supervisor, role: &str, home: &Path) {
    let env = EnvPolicy::inherit()
        .set("FLEET_JOB_TEST_ROLE", role)
        .set("FLEET_JOB_TEST_HOME", home)
        .remove(SESSION_CREDENTIAL_ENV)
        .remove(SESSION_HOME_ENV);
    let args = ["--exact", "job_helper", "--ignored"];
    let spec = SpawnSpec::new(std::env::current_exe().unwrap())
        .args(args)
        .env(env)
        .stdin(StdioMode::Null)
        .stdout(StdioMode::Null)
        .stderr(StdioMode::Piped);
    let ch = sup.spawn(spec).unwrap();
    let ex = tokio::time::timeout(Duration::from_secs(30), ch.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(ex.success(), "{role} {ex:?}: {}", ch.stderr_tail());
}
#[tokio::test]
#[ignore = "subprocess helper"]
async fn job_helper() {
    let Ok(role) = std::env::var("FLEET_JOB_TEST_ROLE") else {
        return;
    };
    let home = PathBuf::from(std::env::var_os("FLEET_JOB_TEST_HOME").unwrap());
    let (paths, wait) = (Paths::new(&home), Duration::from_secs(20));
    let mut opts = ConnectOptions::new(ClientKind::Cli, "job-test");
    (opts.session_credential, opts.session_homes) = (None, Vec::new());
    match role.as_str() {
        "person_a" => {
            let mut sp = SpawnOptions::default().timeout(wait);
            sp.fleetd_bin = Some(PathBuf::from(env!("CARGO_BIN_EXE_fleetd")));
            let (cli, st) = Client::connect_or_spawn_with_status(&paths, &opts, &sp)
                .await
                .unwrap();
            assert!(st.connected_to_spawned());
            let ds = cli.daemon_status().await.unwrap();
            assert!(ds.in_job && ds.caller.map(|c| c.kind) == Some(CallerKind::Person));
            cli.shutdown_and_wait(wait).await.unwrap();
        }
        "daemon_c" => {
            let dp = fleet_daemon::Paths::new(&home);
            let (cfg, drv) = (DaemonConfig::default(), DriverRegistry::new());
            let k = open(dp, cfg, drv, job_sup()).await.unwrap();
            let srv = Server::bind(k.clone(), ServerOptions::default())
                .await
                .unwrap();
            let (stop, task) = (srv.stop_token(), tokio::spawn(srv.run()));
            run_role(&k.deps.supervisor, "agent_c", &home).await;
            stop.cancel();
            task.await.unwrap().unwrap();
            k.shutdown().await;
        }
        "agent_c" => {
            let cli = Client::connect_with(&paths, &opts).await.unwrap();
            let ds = cli.daemon_status().await.unwrap();
            assert!(ds.in_job && ds.caller.map(|c| c.kind) == Some(CallerKind::Session));
            let err = cli.request(RequestBody::Shutdown).await.unwrap_err();
            assert!(matches!(err, ClientError::Daemon(ref e) if e.code == ErrorCode::Unauthorized));
        }
        other => panic!("unknown role: {other}"),
    }
}
#[tokio::test]
async fn windows_job_fallback_person_and_agent_isolation() {
    let outer = job_sup();
    for role in ["person_a", "daemon_c"] {
        run_role(&outer, role, fleet_test_tempdir::tempdir().unwrap().path()).await;
    }
}
