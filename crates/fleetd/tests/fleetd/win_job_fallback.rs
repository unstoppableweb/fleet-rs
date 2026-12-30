//! Windows job-object fallback and caller isolation tests against real `fleetd`.
#![expect(clippy::unwrap_used, reason = "tests panic on setup failure")]

use fleet_client::{Client, ClientError, ConnectOptions, Paths, SpawnError, SpawnOptions};
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV};
use fleet_daemon::{DaemonConfig, DriverRegistry, server, test_support::open};
use fleet_proc::{EnvPolicy, SpawnSpec, StdioMode, Supervisor, SupervisorConfig};
use fleet_protocol::{CallerKind, ClientKind, CreateSession, ErrorCode, RequestBody};
use std::os::windows::{
    io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle},
    process::CommandExt as _,
};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const HELPER: &str = "win_job_fallback::job_helper";
const FD_BIN: &str = env!("CARGO_BIN_EXE_fleetd");
struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = (self.0.kill(), self.0.wait());
    }
}
fn job_sup() -> Supervisor {
    let j = fleet_proc::create_anonymous_job().unwrap();
    Supervisor::with_outer_job(SupervisorConfig::default(), j)
}
fn cli_opts() -> (ConnectOptions, SpawnOptions, Duration) {
    let wait = Duration::from_secs(20);
    let mut o = ConnectOptions::new(ClientKind::Cli, "job-test");
    (o.session_credential, o.session_homes) = (None, Vec::new());
    let mut sp = SpawnOptions::default().timeout(wait);
    sp.fleetd_bin = Some(PathBuf::from(FD_BIN));
    (o, sp, wait)
}
fn spec(env: EnvPolicy, err: StdioMode) -> SpawnSpec {
    let s = SpawnSpec::new(std::env::current_exe().unwrap());
    let s = s.args(["--exact", HELPER, "--ignored"]).env(env);
    s.stdin(StdioMode::Null).stdout(StdioMode::Null).stderr(err)
}
#[expect(unsafe_code, reason = "test creates inner breakaway-ok job object")]
fn enter_breakaway_job() -> OwnedHandle {
    use std::ffi::c_void;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateJobObjectW(a: *const c_void, n: *const u16) -> *mut c_void;
        fn SetInformationJobObject(j: *mut c_void, c: u32, i: *const c_void, l: u32) -> i32;
        fn AssignProcessToJobObject(j: *mut c_void, p: *mut c_void) -> i32;
        fn GetCurrentProcess() -> *mut c_void;
    }
    // SAFETY: Creates anonymous local breakaway-ok job and assigns current process.
    unsafe {
        let raw = CreateJobObjectW(std::ptr::null(), std::ptr::null());
        assert!(!raw.is_null());
        let (job, mut info) = (OwnedHandle::from_raw_handle(raw), [0u64; 18]);
        info[2] = 0x2800; // KILL_ON_JOB_CLOSE | BREAKAWAY_OK
        let h = job.as_raw_handle();
        assert_ne!(SetInformationJobObject(h, 9, info.as_ptr().cast(), 144), 0);
        assert_ne!(AssignProcessToJobObject(h, GetCurrentProcess()), 0);
        job
    }
}
async fn run_role(sup: &Supervisor, role: &str, home: &Path) {
    let res = home.join(format!("{role}.res"));
    let e = EnvPolicy::inherit()
        .set("FJ_ROLE", role)
        .set("FJ_HOME", home)
        .set("FJ_RES", &res)
        .set(super::WIN_PREVIEW.0, super::WIN_PREVIEW.1);
    let e = e.remove(SESSION_CREDENTIAL_ENV).remove(SESSION_HOME_ENV);
    let ch = sup.spawn(spec(e, StdioMode::Piped)).unwrap();
    let ex = tokio::time::timeout(Duration::from_secs(30), ch.wait()).await;
    assert!(
        ex.unwrap().unwrap().success(),
        "{role}: {}",
        ch.stderr_tail()
    );
    assert_eq!(
        std::fs::read_to_string(&res).unwrap_or_default(),
        "OK",
        "{role} missing OK result"
    );
}
async fn conn(h: &Path, g: &mut Guard, opts: &ConnectOptions) -> Client {
    let (p, dead) = (Paths::new(h), Instant::now() + Duration::from_secs(15));
    loop {
        if let Ok(c) = Client::connect_with(&p, opts).await {
            return c;
        }
        assert!(g.0.try_wait().unwrap().is_none() && Instant::now() < dead);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
async fn wait_until(mut ok: impl FnMut() -> bool, secs: u64, what: &str) {
    let dead = Instant::now() + Duration::from_secs(secs);
    while !ok() {
        assert!(Instant::now() < dead, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
#[tokio::test]
#[ignore = "subprocess helper"]
async fn job_helper() {
    let Ok(role) = std::env::var("FJ_ROLE") else {
        return;
    };
    let ev = |k| std::env::var(k).unwrap();
    let (home, (opts, sp, wait)) = (PathBuf::from(ev("FJ_HOME")), cli_opts());
    let paths = Paths::new(&home);
    let cmd = |r: &str| {
        let (mut c, n) = (Command::new(std::env::current_exe().unwrap()), Stdio::null);
        c.args(["--exact", HELPER, "--ignored"]).env("FJ_ROLE", r);
        c.stdin(n()).stdout(n()).stderr(n());
        c.creation_flags(0x0800_0000);
        c
    };
    match role.as_str() {
        "person_a" | "person_nested" => {
            let _in = (role == "person_nested").then(enter_breakaway_job);
            let res = Client::connect_or_spawn_with_status(&paths, &opts, &sp).await;
            let (c, st) = res.unwrap();
            let ds = c.daemon_status().await.unwrap();
            assert!(st.connected_to_spawned() && ds.in_job);
            assert_eq!(ds.caller.map(|x| x.kind), Some(CallerKind::Person));
            c.shutdown_and_wait(wait).await.unwrap();
            std::fs::write(ev("FJ_RES"), "OK").unwrap();
        }
        "daemon_c" => {
            let (dp, dc) = (fleet_daemon::Paths::new(&home), DaemonConfig::default());
            let k = open(dp, dc, DriverRegistry::new(), job_sup())
                .await
                .unwrap();
            let opt = server::ServerOptions::default();
            let srv = server::Server::bind(k.clone(), opt).await.unwrap();
            let (stop, task) = (srv.stop_token(), tokio::spawn(srv.run()));
            run_role(&k.deps.supervisor, "agent_c", &home).await;
            stop.cancel();
            task.await.unwrap().unwrap();
            k.shutdown().await;
            std::fs::write(ev("FJ_RES"), "OK").unwrap();
        }
        "agent_c" => {
            let c = Client::connect_with(&paths, &opts).await.unwrap();
            let ds = c.daemon_status().await.unwrap();
            assert!(ds.in_job && ds.caller.map(|x| x.kind) == Some(CallerKind::Session));
            let e = c.request(RequestBody::Shutdown).await.unwrap_err();
            assert!(matches!(e, ClientError::Daemon(ref d) if d.code == ErrorCode::Unauthorized));
            std::fs::write(ev("FJ_RES"), "OK").unwrap();
        }
        "agent_d1" => {
            let e = EnvPolicy::inherit().set("FJ_ROLE", "inner_keeper");
            let _c = job_sup().spawn(spec(e, StdioMode::Null)).unwrap();
            wait_until(|| Path::new(&ev("FJ_DONE")).exists(), 25, "agent_d1 done").await;
        }
        "inner_keeper" => {
            let _ = cmd("mid").spawn().unwrap().wait();
            wait_until(|| Path::new(&ev("FJ_DONE")).exists(), 25, "keeper done").await;
        }
        "mid" => {
            let mut c = cmd("grandchild");
            c.env("FJ_MID", std::process::id().to_string());
            c.env_remove(SESSION_CREDENTIAL_ENV)
                .env_remove(SESSION_HOME_ENV);
            #[expect(clippy::zombie_processes, reason = "mid exits to orphan grandchild")]
            let _ = c.spawn().unwrap();
        }
        "grandchild" => {
            let (done, h3, mid) = (ev("FJ_DONE"), ev("FJ_HOME3"), ev("FJ_MID").parse().unwrap());
            wait_until(|| fleet_proc::process_exists(mid) == Some(false), 5, "mid").await;
            let fb = Client::connect_or_spawn_with_status(&Paths::new(&h3), &opts, &sp).await;
            let fb_ok = matches!(&fb, Err(ClientError::Spawn(SpawnError::Launch { source, .. })) if source.kind() == std::io::ErrorKind::PermissionDenied && source.to_string().contains("running fleetd's Windows job object"));
            if let Ok((c, _)) = fb {
                let _ = c.shutdown_and_wait(wait).await;
            }
            let mut d2_ok = false;
            if let Ok(c2) = Client::connect_with(&paths, &opts).await {
                let ds = c2.daemon_status().await.ok();
                let k = ds.and_then(|s| s.caller).map(|x| x.kind);
                let sd = c2.request(RequestBody::Shutdown).await;
                let u =
                    matches!(sd, Err(ClientError::Daemon(e)) if e.code == ErrorCode::Unauthorized);
                d2_ok = k == Some(CallerKind::Session) && u;
            }
            let msg = format!("fb={fb_ok}; d2={d2_ok}");
            let _ = std::fs::write(&done, if fb_ok && d2_ok { "OK" } else { &msg });
        }
        other => panic!("unknown role: {other}"),
    }
}
#[tokio::test]
async fn windows_job_fallback_person_and_agent_isolation() {
    let _lock = super::FLEETD_LOCK.lock().await;
    let outer = job_sup();
    for role in ["person_a", "person_nested", "daemon_c"] {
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
        "[claude]\nenabled = false\n[codex]\nenabled = false\n[acp]\nagents = []\n[[acp.custom]]\nid = 'job-test'\ncommand = '{e}'\nargs = ['--exact', '{HELPER}', '--ignored']\nenv = {{ FJ_ROLE = 'agent_d1', FJ_HOME = '{h2}', FJ_HOME3 = '{h3}', FJ_DONE = '{d}' }}\n"
    );
    std::fs::write(t1.path().join("config.toml"), cfg).unwrap();
    let spawn_fd = |h: &Path| {
        let (mut c, n) = (super::preview_fleetd(FD_BIN), Stdio::null);
        c.args(["--home"]).arg(h).arg("--detach");
        c.env("FLEET_VAULT_KEYS", "ephemeral")
            .stdin(n())
            .stdout(n())
            .stderr(n());
        Guard(c.creation_flags(0x0800_0200).spawn().unwrap())
    };
    let (mut p1, mut p2) = (spawn_fd(t1.path()), spawn_fd(t2.path()));
    let d1 = conn(t1.path(), &mut p1, &opts).await;
    let d2 = conn(t2.path(), &mut p2, &opts).await;
    let j = serde_json::json!({"harness":{"kind":"acp","agent":"job-test"},"cwd":t1.path(),"permission_mode":"ask"});
    let req: CreateSession = serde_json::from_value(j).unwrap();
    let c1 = d1.clone();
    let _s = tokio::spawn(async move { c1.request(RequestBody::CreateSession(req)).await });
    wait_until(|| done.exists(), 25, "grandchild done").await;
    let res = std::fs::read_to_string(&done).unwrap_or_else(|_| "TIMEOUT".into());
    let _ = d1.shutdown_and_wait(wait).await;
    let _ = d2.shutdown_and_wait(wait).await;
    drop((p1, p2));
    assert_eq!(res, "OK");
}
