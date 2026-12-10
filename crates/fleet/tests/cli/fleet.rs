use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use fleet_test_tempdir as tempfile;
use serde_json::Value;

use crate::daemon_guard::{ChildGuard, HomeGuard};

pub(super) fn fleetd_bin() -> PathBuf {
    if let Some(bin) = std::env::var_os("FLEETD_BIN").filter(|v| !v.is_empty()) {
        return PathBuf::from(bin);
    }
    let name = format!("fleetd{}", std::env::consts::EXE_SUFFIX);
    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR").filter(|v| !v.is_empty()) {
        let bin = Path::new(&dir).join("debug").join(&name);
        if bin.is_file() {
            return bin;
        }
    }
    let beside = Path::new(env!("CARGO_BIN_EXE_fleet")).with_file_name(&name);
    assert!(
        beside.is_file(),
        "fleetd not found; build it first: cargo build -p fleetd (same CARGO_TARGET_DIR), \
         or set FLEETD_BIN"
    );
    beside
}

/// A throwaway data root; the daemon it starts is stopped when it drops.
pub(super) struct Fleet {
    daemon: Daemon,
    pub(super) home: tempfile::TempDir,
}

enum Daemon {
    Automatic {
        _guard: HomeGuard,
    },
    #[allow(dead_code, reason = "cli_churn does not test the person path")]
    Person {
        _child: ChildGuard,
    },
}

fn without_session_env(cmd: &mut Command) -> &mut Command {
    cmd.env_remove("FLEET_SESSION_CREDENTIAL")
        .env_remove("FLEET_SESSION_HOME")
}

impl Fleet {
    fn temp_home() -> tempfile::TempDir {
        #[cfg(unix)]
        let home = tempfile::Builder::new()
            .prefix("fl")
            .tempdir_in("/tmp")
            .unwrap();
        #[cfg(not(unix))]
        let home = tempfile::Builder::new().prefix("fl").tempdir().unwrap();
        std::fs::write(
            home.path().join("config.toml"),
            "[agents.build]\nenabled = false\n",
        )
        .expect("disable ferric in the CLI test home");
        home
    }

    pub(super) fn new() -> Self {
        let home = Self::temp_home();
        Self {
            daemon: Daemon::Automatic {
                _guard: HomeGuard::new(home.path()),
            },
            home,
        }
    }

    #[allow(dead_code, reason = "only the cli test binary tests the person path")]
    pub(super) fn new_as_person() -> Self {
        let home = Self::temp_home();
        let mut cmd = Command::new(fleetd_bin());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt as _;
            cmd.creation_flags(0x0800_0000);
        }
        let mut child = ChildGuard(
            without_session_env(&mut cmd)
                .arg("--detach")
                .arg("--home")
                .arg(home.path())
                .env("FLEET_HOME", home.path())
                .env("FLEET_VAULT_KEYS", "ephemeral")
                .env("TOKIO_WORKER_THREADS", "2")
                .env_remove("FLEET_LOG")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("start the fixture daemon"),
        );
        let discovery = fleet_client::Paths::new(home.path()).discovery;
        let deadline = Instant::now() + Duration::from_secs(120);
        while !discovery.is_file() {
            assert!(child.try_wait().unwrap().is_none(), "fixture daemon exited");
            assert!(Instant::now() < deadline, "fixture daemon did not start");
            std::thread::sleep(Duration::from_millis(10));
        }
        Self {
            daemon: Daemon::Person { _child: child },
            home,
        }
    }

    pub(super) fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_fleet"));
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt as _;
            cmd.creation_flags(0x0800_0000);
        }
        cmd.args(args)
            .env("FLEET_HOME", self.home.path())
            // Never the person's OS keychain: seal sign-ins with a memory key.
            .env("FLEET_VAULT_KEYS", "ephemeral")
            // Parallel CLI tests otherwise start one runtime worker per host
            // CPU in both the CLI and its daemon, exhausting startup budgets.
            .env("TOKIO_WORKER_THREADS", "2")
            // Bound daemon startup on a loaded test host. A real hang still
            // fails at this budget.
            .env("FLEET_SPAWN_TIMEOUT", "120")
            // The product's 30 s Codex initialize bound, for a stub that is
            // slow to answer under host load. Daemons inherit this from here.
            .env("FLEET_CODEX_INITIALIZE_TIMEOUT", "120")
            .env_remove("FLEET_LOG")
            .stdin(Stdio::null());
        match &self.daemon {
            Daemon::Automatic { .. } => cmd.env("FLEETD_BIN", fleetd_bin()),
            Daemon::Person { .. } => without_session_env(&mut cmd)
                .env("FLEETD_BIN", self.home.path().join("no-auto-start")),
        };
        if args.first() == Some(&"bench") {
            cmd.env("TMPDIR", self.home.path());
        }
        cmd
    }

    pub(super) fn output(&self, args: &[&str]) -> Output {
        self.cmd(args).output().expect("run fleet")
    }

    /// Runs `fleet args...`, requires success, returns stdout.
    pub(super) fn ok(&self, args: &[&str]) -> String {
        let out = self.output(args);
        assert!(
            out.status.success(),
            "fleet {args:?} failed ({}):\n{}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    /// Runs `fleet args... --json` and parses stdout as one JSON value.
    pub(super) fn json(&self, args: &[&str]) -> Value {
        let mut args = args.to_vec();
        args.push("--json");
        let text = self.ok(&args);
        serde_json::from_str(text.trim())
            .unwrap_or_else(|e| panic!("fleet {args:?} printed invalid JSON ({e}):\n{text}"))
    }
}

/// Runs `fleet bench <args> --json` (it starts its own daemon in its own
/// temporary data root) and returns the JSON report.
#[cfg(unix)]
pub(super) fn bench(args: &[&str]) -> Value {
    let fleet = Fleet::new();
    let mut all = vec!["bench"];
    all.extend_from_slice(args);
    fleet.json(&all)
}

#[cfg(unix)]
pub(super) fn metric(report: &Value, section: &str, name: &str) -> f64 {
    report["sections"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["title"].as_str().is_some_and(|t| t.starts_with(section)))
        .unwrap_or_else(|| panic!("no section `{section}` in {report}"))["metrics"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == name)
        .unwrap_or_else(|| panic!("no metric `{name}` in section `{section}`"))["value"]
        .as_f64()
        .unwrap_or(f64::NAN)
}
