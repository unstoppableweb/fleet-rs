//! Windows named agents Job Object startup cleanup tests against real `fleetd`.
#![cfg(windows)]

use fleet_client::{Client, ConnectOptions, Paths};
use fleet_proc as fp;
use std::os::windows::process::CommandExt as _;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = (self.0.kill(), self.0.wait());
    }
}

#[tokio::test]
async fn early_agents_job_cleans_up_on_failed_start() {
    let [t1, t2] = [0, 1].map(|_| fleet_test_tempdir::tempdir().unwrap());
    std::fs::write(t2.path().join("config.toml"), "invalid = [toml\n").unwrap();
    let run = |h: &std::path::Path| {
        let (mut c, n) = (Command::new(env!("CARGO_BIN_EXE_fleetd")), Stdio::null);
        c.arg("--home").arg(h).env("FLEET_VAULT_KEYS", "ephemeral");
        c.stdin(n()).stdout(n()).stderr(n());
        Guard(c.creation_flags(0x0800_0000).spawn().unwrap())
    };
    let mut d1 = run(t1.path());
    let (p1, s1) = (d1.0.id(), fp::process_start_time(d1.0.id()).unwrap());
    let mut o = ConnectOptions::new(fleet_protocol::ClientKind::Cli, "t");
    (o.session_credential, o.session_homes) = (None, Vec::new());
    let p = Paths::new(t1.path());
    let dead = Instant::now() + Duration::from_secs(15);
    let cli = loop {
        if let Ok(c) = Client::connect_with(&p, &o).await {
            break c;
        }
        assert!(d1.0.try_wait().unwrap().is_none() && Instant::now() < dead);
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let (has, scan) = (fp::agents_job_exists, fp::check_process_in_any_agents_job);
    let ok1 = || has(p1, s1) && scan(None, None) == fp::AgentsJobCheck::Clear;
    assert!(ok1());
    for h in [t1.path(), t2.path()] {
        let mut ch = run(h);
        let (p2, s2) = (ch.0.id(), fp::process_start_time(ch.0.id()).unwrap());
        assert!(s2 != 0 && !ch.0.wait().unwrap().success() && !has(p2, s2) && ok1());
        assert_eq!(cli.daemon_status().await.unwrap().daemon.pid, p1);
    }
    drop(d1);
    assert!(!has(p1, s1));
}
