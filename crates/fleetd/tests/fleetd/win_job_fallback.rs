//! Windows job-object fallback and caller isolation tests against real `fleetd`.
#![expect(clippy::unwrap_used, reason = "tests panic on setup failure")]

use fleet_client::{Client, ClientError, ConnectOptions, Paths, SpawnError, SpawnOptions};
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV};
use fleet_daemon::{DaemonConfig, DriverRegistry, server, test_support::open};
use fleet_proc::{EnvPolicy, SpawnSpec, StdioMode, Supervisor, SupervisorConfig};
use fleet_protocol::{CallerKind, ClientKind, CreateSession, ErrorCode, RequestBody};
use std::os::windows::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = (self.0.kill(), self.0.wait());
    }
}
fn ev(k: &str) -> String {
    std::env::var(k).unwrap()
}
fn job_sup() -> Supervisor {
    let job = fleet_proc::create_anonymous_job().unwrap();
    Supervisor::with_outer_job(SupervisorConfig::default(), job)
}
fn cli_opts() -> (ConnectOptions, SpawnOptions, Duration) {
    let wait = Duration::from_secs(20);
    let mut o = ConnectOptions::new(ClientKind::Cli, "job-test");
    (o.session_credential, o.session_homes) = (None, Vec::new());
    let mut sp = SpawnOptions::default().timeout(wait);
    sp.fleetd_bin = Some(PathBuf::from(env!("CARGO_BIN_EXE_fleetd")));
    (o, sp, wait)
}
const HELPER: &str = "win_job_fallback::job_helper";
fn self_cmd(role: &str) -> Command {
    let (mut c, n) = (Command::new(std::env::current_exe().unwrap()), Stdio::null);
    c.args(["--exact", HELPER, "--ignored"]);
    c.env("FJ_ROLE", role).stdin(n()).stdout(n()).stderr(n());
    c.creation_flags(0x0800_0000);
    c
}
fn self_spec(env: EnvPolicy, err: StdioMode) -> SpawnSpec {
    SpawnSpec::new(std::env::current_exe().unwrap())
        .args(["--exact", HELPER, "--ignored"])
        .env(env)
        .stdin(StdioMode::Null)
        .stdout(StdioMode::Null)
        .stderr(err)
}
fn spawn_fleetd(home: &Path) -> Guard {
    let (mut c, n) = (Command::new(env!("CARGO_BIN_EXE_fleetd")), Stdio::null);
    c.arg("--home")
        .arg(home)
        .arg("--detach")
        .env("FLEET_VAULT_KEYS", "ephemeral");
    c.stdin(n()).stdout(n()).stderr(n());
    Guard(c.creation_flags(0x0800_0200).spawn().unwrap())
}
async fn wait_connect(home: &Path, opts: &ConnectOptions, d: &mut Guard) -> Client {
    let (p, dead) = (Paths::new(home), Instant::now() + Duration::from_secs(15));
    loop {
        if let Ok(c) = Client::connect_with(&p, opts).await {
            return c;
        }
        assert!(d.0.try_wait().unwrap().is_none() && Instant::now() < dead);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
async fn run_role(sup: &Supervisor, role: &str, home: &Path) {
    let env = EnvPolicy::inherit()
        .set("FJ_ROLE", role)
        .set("FJ_HOME", home)
        .remove(SESSION_CREDENTIAL_ENV)
        .remove(SESSION_HOME_ENV);
    let ch = sup.spawn(self_spec(env, StdioMode::Piped)).unwrap();
    let t = Duration::from_secs(30);
    let ex = tokio::time::timeout(t, ch.wait()).await.unwrap().unwrap();
    assert!(ex.success(), "{role} {ex:?}: {}", ch.stderr_tail());
}
async fn wait_done(done: &Path) {
    let dead = Instant::now() + Duration::from_secs(25);
    while !done.exists() && Instant::now() < dead {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
#[tokio::test]
#[ignore = "subprocess helper"]
async fn job_helper() {
    let Ok(role) = std::env::var("FJ_ROLE") else {
        return;
    };
    let home = PathBuf::from(ev("FJ_HOME"));
    let (paths, (opts, sp, wait)) = (Paths::new(&home), cli_opts());
    match role.as_str() {
        "person_a" => {
            let (cli, st) = Client::connect_or_spawn_with_status(&paths, &opts, &sp)
                .await
                .unwrap();
            let ds = cli.daemon_status().await.unwrap();
            assert!(st.connected_to_spawned() && ds.in_job);
            assert_eq!(ds.caller.map(|c| c.kind), Some(CallerKind::Person));
            cli.shutdown_and_wait(wait).await.unwrap();
        }
        "daemon_c" => {
            let (dp, dc) = (fleet_daemon::Paths::new(&home), DaemonConfig::default());
            let k = open(dp, dc, DriverRegistry::new(), job_sup())
                .await
                .unwrap();
            let srv = server::Server::bind(k.clone(), server::ServerOptions::default())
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
        "agent_d1" => {
            let inner = job_sup();
            let env = EnvPolicy::inherit().set("FJ_ROLE", "inner_keeper");
            let _ch = inner.spawn(self_spec(env, StdioMode::Null)).unwrap();
            wait_done(Path::new(&ev("FJ_DONE"))).await;
        }
        "inner_keeper" => {
            let _ = self_cmd("mid").spawn().unwrap().wait();
            wait_done(Path::new(&ev("FJ_DONE"))).await;
        }
        "mid" => {
            #[expect(clippy::zombie_processes, reason = "mid exits to orphan grandchild")]
            let _ = self_cmd("grandchild")
                .env("FJ_MID", std::process::id().to_string())
                .env_remove(SESSION_CREDENTIAL_ENV)
                .env_remove(SESSION_HOME_ENV)
                .spawn()
                .unwrap();
        }
        "grandchild" => {
            let (done, h3, mid) = (ev("FJ_DONE"), ev("FJ_HOME3"), ev("FJ_MID").parse().unwrap());
            let dead = Instant::now() + Duration::from_secs(5);
            while fleet_proc::process_exists(mid) != Some(false) && Instant::now() < dead {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let fb = Client::connect_or_spawn_with_status(&Paths::new(&h3), &opts, &sp).await;
            let pd = std::io::ErrorKind::PermissionDenied;
            let fb_ok = matches!(&fb, Err(ClientError::Spawn(SpawnError::Launch { source, .. })) if source.kind() == pd);
            if let Ok((c, _)) = fb {
                let _ = c.shutdown_and_wait(wait).await;
            }
            let mut d2_ok = false;
            if let Ok(c2) = Client::connect_with(&paths, &opts).await {
                let k = c2
                    .daemon_status()
                    .await
                    .ok()
                    .and_then(|s| s.caller)
                    .map(|c| c.kind);
                let sd = c2.request(RequestBody::Shutdown).await;
                d2_ok = k == Some(CallerKind::Session)
                    && matches!(sd, Err(ClientError::Daemon(ref e)) if e.code == ErrorCode::Unauthorized);
            }
            let msg = if fb_ok && d2_ok {
                "OK".into()
            } else {
                format!("fb={fb_ok}; d2={d2_ok}")
            };
            let _ = std::fs::write(&done, msg);
        }
        other => panic!("unknown role: {other}"),
    }
}
#[tokio::test]
async fn windows_job_fallback_person_and_agent_isolation() {
    let _lock = super::FLEETD_LOCK.lock().await;
    let outer = job_sup();
    for role in ["person_a", "daemon_c"] {
        run_role(&outer, role, super::test_tempdir::tempdir().unwrap().path()).await;
    }
}
#[tokio::test]
async fn windows_cross_daemon_inner_job_orphan_is_isolated() {
    let _lock = super::FLEETD_LOCK.lock().await;
    let [t1, t2, t3] = [0, 1, 2].map(|_| super::test_tempdir::tempdir().unwrap());
    let (done, exe) = (t1.path().join("done.txt"), std::env::current_exe().unwrap());
    let (opts, _, wait) = cli_opts();
    let (e, d) = (exe.display(), done.display());
    let (h2, h3) = (t2.path().display(), t3.path().display());
    let cfg = format!(
        "[claude]\nenabled = false\n[codex]\nenabled = false\n[acp]\nagents = []\n\
         [[acp.custom]]\nid = 'job-test'\ncommand = '{e}'\nargs = ['--exact', '{HELPER}', '--ignored']\n\
         env = {{ FJ_ROLE = 'agent_d1', FJ_HOME = '{h2}', FJ_HOME3 = '{h3}', FJ_DONE = '{d}' }}\n"
    );
    std::fs::write(t1.path().join("config.toml"), cfg).unwrap();
    let (mut p1, mut p2) = (spawn_fleetd(t1.path()), spawn_fleetd(t2.path()));
    let d1 = wait_connect(t1.path(), &opts, &mut p1).await;
    let d2 = wait_connect(t2.path(), &opts, &mut p2).await;
    let req: CreateSession = serde_json::from_value(serde_json::json!({
        "harness": { "kind": "acp", "agent": "job-test" }, "cwd": t1.path(), "permission_mode": "ask"
    })).unwrap();
    let c1 = d1.clone();
    let _s = tokio::spawn(async move { c1.request(RequestBody::CreateSession(req)).await });
    wait_done(&done).await;
    let res = std::fs::read_to_string(&done).unwrap_or_else(|_| "TIMEOUT".into());
    let _ = d1.shutdown_and_wait(wait).await;
    let _ = d2.shutdown_and_wait(wait).await;
    drop((p1, p2));
    assert_eq!(res, "OK");
}
