//! Windows named agents Job Object tests against real `fleetd`.
use crate::test_tempdir as tempfile;
use fleet_client::{Client, ConnectOptions, Paths};
use fleet_proc as fp;
use std::os::windows::process::CommandExt as _;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = (self.0.kill(), self.0.wait());
    }
}
fn try_poll<T>(mut f: impl FnMut() -> Option<T>) -> Option<T> {
    for _ in 0..750 {
        if let Some(v) = f() {
            return Some(v);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    None
}
#[test]
fn child_probe() {
    if let Some(out) = std::env::var_os("FLEET_JOB_PROBE_OUT") {
        let chk = fp::check_process_in_any_agents_job(None, None);
        let _ = std::fs::write(&out, format!("{chk:?}:{}", std::process::id()));
        std::thread::sleep(Duration::from_secs(30));
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn early_agents_job_cleans_up_on_failed_start() {
    let _lock = super::FLEETD_LOCK.lock().await;
    let [t0, t1, t2] = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
    let fd = env!("CARGO_BIN_EXE_fleetd");
    let ren = t0.path().join("custom-daemon.exe");
    std::fs::copy(fd, &ren).unwrap();
    let (out, exe) = (t0.path().join("p.txt"), std::env::current_exe().unwrap());
    let (ed, od) = (exe.display(), out.display());
    let cfg = format!(
        "[[acp.custom]]\nid='p'\ncommand='{ed}'\nargs=['--exact','win_agents_job::child_probe','--nocapture']\nenv={{FLEET_JOB_PROBE_OUT='{od}'}}\n"
    );
    std::fs::write(t1.path().join("config.toml"), cfg).unwrap();
    let (p1_p, p2_p) = (Paths::new(t1.path()), fleet_daemon::Paths::new(t2.path()));
    p2_p.create_private_dirs().unwrap();
    let db = rusqlite::Connection::open(&p2_p.db).unwrap();
    db.execute_batch("BEGIN EXCLUSIVE;PRAGMA user_version=999999;")
        .unwrap();
    let run = |bin: &std::ffi::OsStr, h: &std::path::Path| {
        let (mut c, n) = (Command::new(bin), Stdio::null);
        c.args(["--detach", "--home"])
            .arg(h)
            .env("FLEET_VAULT_KEYS", "ephemeral");
        c.stdin(n()).stdout(n()).stderr(n());
        let g = Guard(c.creation_flags(0x0800_0000).spawn().unwrap());
        (g.0.id(), fp::process_start_time(g.0.id()).unwrap(), g)
    };
    let (p1, s1, mut d1) = run(ren.as_os_str(), t1.path());
    let (mut o, mut n) = (ConnectOptions::new(fleet_protocol::ClientKind::Cli, "t"), 0);
    (o.session_credential, o.session_homes) = (None, Vec::new());
    let cli = loop {
        if let Ok(c) = Client::connect_with(&p1_p, &o).await {
            break c;
        }
        assert!(d1.0.try_wait().unwrap().is_none() && n < 300);
        n += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let (p2, s2, mut ch) = run(fd.as_ref(), t2.path());
    assert!(try_poll(|| fp::agents_job_exists(p2, s2).then_some(())).is_some());
    assert!(ch.0.try_wait().unwrap().is_none() && s2 != 0 && fp::agents_job_exists(p1, s1));
    drop((db.execute_batch("COMMIT;").unwrap(), db));
    assert!(!ch.0.wait().unwrap().success() && !fp::agents_job_exists(p2, s2));
    let (p3, s3, mut dup) = run(fd.as_ref(), t1.path());
    assert!(!dup.0.wait().unwrap().success() && !fp::agents_job_exists(p3, s3));
    assert!(fp::agents_job_exists(p1, s1) && cli.daemon_status().await.unwrap().daemon.pid == p1);
    let j = serde_json::json!({"harness":{"kind":"acp","agent":"p"},"cwd":t0.path()});
    let _open = tokio::spawn(async move {
        let _ = cli.create_session(serde_json::from_value(j).unwrap()).await;
    });
    let rd = || std::fs::read_to_string(&out).ok().filter(|s| !s.is_empty());
    let s = try_poll(rd).unwrap();
    let cpid: u32 = s.strip_prefix("InJob:").unwrap().parse().unwrap();
    let (stop, scans, mut gone) = (AtomicBool::new(false), AtomicUsize::new(0), false);
    std::thread::scope(|sc| {
        sc.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                let _ = fp::check_process_in_any_agents_job(None, None);
                scans.fetch_add(1, Ordering::Release);
            }
        });
        while scans.load(Ordering::Acquire) == 0 {
            std::thread::yield_now();
        }
        drop(d1);
        gone = try_poll(|| (fp::process_exists(cpid) == Some(false)).then_some(())).is_some();
        stop.store(true, Ordering::Relaxed);
    });
    assert!(gone && !fp::agents_job_exists(p1, s1));
}
