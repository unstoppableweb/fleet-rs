//! The agent build guard: the `cargo` shim (fleetd run through a symlink)
//! and the build environment fleetd gives harness processes, and only them.

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use fleet_client::{AddProject, Client, ConnectOptions};
use fleet_core::model::{HarnessKind, HarnessRef, ProjectSource};
use fleet_proc::build_slots::{self, Entry};
use fleet_protocol::{ClientKind, CreateSession};

use crate::test_tempdir::TempDir;

fn script(path: &Path, body: &str) {
    std::fs::write(path, format!("#!/bin/sh\n{body}")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// A shim directory (`cargo` -> fleetd) ahead of a stand-in real cargo that
/// echoes its arguments, exits 7, and with `build hold` holds on.
struct Shim {
    dir: tempfile::TempDir,
}

impl Shim {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        for sub in ["shim", "real", "slots", "other/build-guard/bin"] {
            std::fs::create_dir_all(dir.path().join(sub)).unwrap();
        }
        // Another fleet's shim directory: never taken for the real cargo.
        script(&dir.path().join("other/build-guard/bin/cargo"), "exit 99\n");
        std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_fleetd"), dir.path().join("shim/cargo"))
            .unwrap();
        script(
            &dir.path().join("real/cargo"),
            &format!(
                "printf 'real %s\\n' \"$*\"\n[ \"$2\" = hold ] && exec /bin/sleep 1000\n\
                 [ \"$2\" = orphan ] && {{ /bin/sleep 1000 >/dev/null 2>&1 & echo $! > '{}/orphan'; }}\n\
                 exit 7\n",
                dir.path().display()
            ),
        );
        Self { dir }
    }

    fn slots(&self) -> PathBuf {
        self.dir.path().join("slots")
    }

    fn cargo(&self, args: &[&str]) -> Command {
        let d = self.dir.path();
        let mut cmd = Command::new(d.join("shim/cargo"));
        cmd.args(args)
            .env(
                "PATH",
                format!(
                    "{}:{}:{}",
                    d.join("shim").display(),
                    d.join("other/build-guard/bin").display(),
                    d.join("real").display()
                ),
            )
            .env(build_slots::SLOTS_ENV, "1")
            .env(build_slots::SLOT_DIR_ENV, self.slots())
            .env_remove(build_slots::HELD_ENV)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd
    }

    fn spawn(&self, args: &[&str]) -> Child {
        self.cargo(args).spawn().unwrap()
    }
}

fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn finish(child: Child) -> Output {
    child.wait_with_output().unwrap()
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn light_commands_pass_through_and_the_shim_never_runs_itself() {
    let shim = Shim::new();
    // Every slot taken: a light command must not wait for one.
    let _held = build_slots::try_acquire(&shim.slots(), 1, 0, &Entry::current("build"))
        .unwrap()
        .unwrap();
    for args in [&["fmt", "--check"][..], &["--version"], &["metadata"]] {
        let out = shim.cargo(args).output().unwrap();
        assert_eq!(out.status.code(), Some(7), "{args:?}");
        assert_eq!(stdout(&out), format!("real {}\n", args.join(" ")));
        assert!(out.stderr.is_empty(), "{args:?}");
    }
}

#[test]
fn heavy_commands_wait_for_a_slot_on_stderr_only() {
    let shim = Shim::new();
    let held = build_slots::try_acquire(&shim.slots(), 1, 0, &Entry::current("build"))
        .unwrap()
        .unwrap();
    let waiter = shim.spawn(&["+stable", "check", "--message-format", "json"]);
    eventually("a waiter", || {
        build_slots::usage(&shim.slots()).unwrap().waiting.len() == 1
    });
    drop(held);
    let out = finish(waiter);
    assert_eq!(out.status.code(), Some(7));
    assert_eq!(stdout(&out), "real +stable check --message-format json\n");
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "fleet: waiting for a build slot (1 in use)\n"
    );
    assert_eq!(build_slots::usage(&shim.slots()).unwrap().waiting, []);
}

#[test]
fn a_killed_holder_frees_its_slot() {
    let shim = Shim::new();
    let mut holder = shim.spawn(&["build", "hold"]);
    let pid = holder.id();
    eventually("the holder's slot", || {
        build_slots::usage(&shim.slots())
            .unwrap()
            .held
            .iter()
            .any(|h| {
                h.entry
                    .as_ref()
                    .is_some_and(|e| e.pid == pid && e.command == "build")
            })
    });
    let waiter = shim.spawn(&["test"]);
    eventually("a waiter", || {
        build_slots::usage(&shim.slots()).unwrap().waiting.len() == 1
    });
    holder.kill().unwrap();
    holder.wait().unwrap();
    let out = finish(waiter);
    assert_eq!(out.status.code(), Some(7));
    assert_eq!(stdout(&out), "real test\n");
}

// ---- injection -----------------------------------------------------------------

/// A stand-in `claude` that records the environment of a session launch
/// (not of other invocations) and answers `initialize`.
const CLAUDE: &str = r#"case " $* " in *" stream-json "*) ;; *) echo "2.1.0 (Claude Code)"; exit 0 ;; esac
env > "$OUT/claude-env.txt"
while IFS= read -r line; do
  case "$line" in
    *'"subtype":"initialize"'*)
      id=$(printf '%s' "$line" | sed 's/.*"request_id":"\([^"]*\)".*/\1/')
      printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":{}}}\n' "$id" ;;
  esac
done
"#;

/// Starts fleetd with `build` as its `[agents.build]`, adds a project (so
/// the daemon runs git through a recording wrapper) and opens a Claude
/// session; returns the session's and git's environments.
async fn environments(build: &str) -> (TempDir, String, String) {
    let home = TempDir::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let o = out.path().display().to_string();
    script(&out.path().join("claude"), &CLAUDE.replace("$OUT", &o));
    let real_git =
        String::from_utf8(Command::new("which").arg("git").output().unwrap().stdout).unwrap();
    script(
        &out.path().join("git"),
        &format!(
            "env >> '{o}/git-env.txt'\nexec {} \"$@\"\n",
            real_git.trim()
        ),
    );
    std::fs::write(
        home.path().join("config.toml"),
        format!(
            "[daemon]\ngit_bin = \"{o}/git\"\n[claude]\nbinary = \"{o}/claude\"\n\
             [codex]\nenabled = false\n[agents.build]\n{build}\n"
        ),
    )
    .unwrap();
    let repo = out.path().join("repo");
    let git = |args: &[&str]| {
        let ok = Command::new(real_git.trim())
            .args(args)
            .current_dir(&repo)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .output()
            .unwrap()
            .status
            .success();
        assert!(ok, "git {args:?}");
    };
    std::fs::create_dir(&repo).unwrap();
    git(&["init", "-q", "-b", "main"]);
    git(&[
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.com",
        "commit",
        "-q",
        "--allow-empty",
        "-m",
        "x",
    ]);

    let daemon = super::Daemon::start(home.path()).await;
    let client = Client::connect_with(
        &fleet_client::Paths::new(home.path()),
        &ConnectOptions::new(ClientKind::Other, "build-guard"),
    )
    .await
    .unwrap();
    client
        .add_project(AddProject::new(ProjectSource::Local { path: repo.clone() }))
        .await
        .unwrap();
    let _session = client
        .create_session(CreateSession {
            speed: None,
            harness: HarnessRef {
                kind: HarnessKind::Claude,
                agent: None,
            },
            worktree: None,
            cwd: Some(repo),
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
        })
        .await;
    let session_env = out.path().join("claude-env.txt");
    eventually("the session's harness process", || session_env.exists());
    std::thread::sleep(Duration::from_millis(100));
    drop(daemon);
    (
        home,
        std::fs::read_to_string(session_env).unwrap(),
        std::fs::read_to_string(out.path().join("git-env.txt")).unwrap(),
    )
}

fn var<'a>(env: &'a str, name: &str) -> Option<&'a str> {
    env.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix('='))
}

#[tokio::test]
async fn only_harness_processes_get_the_build_environment() {
    let (_home, session, git) = environments("jobs = 5").await;
    let path = var(&session, "PATH").unwrap();
    let first = path.split(':').next().unwrap();
    assert!(
        first.ends_with("build-guard/bin"),
        "PATH starts with {first}"
    );
    assert!(Path::new(first).join("cargo").exists());
    assert_eq!(var(&session, "CARGO_BUILD_JOBS"), Some("5"));
    assert_eq!(var(&session, "CARGO_INCREMENTAL"), Some("0"));
    assert_eq!(var(&session, build_slots::SLOTS_ENV), Some("3"));
    let env_file = std::fs::read_to_string(var(&session, "CLAUDE_ENV_FILE").unwrap()).unwrap();
    assert!(env_file.contains(first));
    // The daemon's own children (git here) and so the daemon itself: untouched.
    assert!(
        !var(&git, "PATH").unwrap().contains(first),
        "git saw the shim"
    );
    assert!(var(&git, build_slots::SLOTS_ENV).is_none());
    assert_ne!(var(&git, "CARGO_BUILD_JOBS"), Some("5"));
    assert!(var(&git, "CARGO_INCREMENTAL").is_none());

    // Explicit false has the same effect as the default.
    let (_home, session, _) = environments("incremental = false").await;
    assert_eq!(var(&session, "CARGO_INCREMENTAL"), Some("0"));

    // True adds no override.
    let (_home, session, git) = environments("jobs = 5\nincremental = true").await;
    assert_eq!(var(&session, "CARGO_BUILD_JOBS"), Some("5"));
    assert!(var(&session, "CARGO_INCREMENTAL").is_none());
    assert!(var(&git, "CARGO_INCREMENTAL").is_none());

    // Turned off: plain behaviour.
    let (home, session, _) = environments("enabled = false\njobs = 5").await;
    let shim = home.path().join(build_slots::DIR);
    assert!(
        !session.contains(shim.to_str().unwrap()),
        "disabled guard still injected"
    );
    assert_ne!(var(&session, "CARGO_BUILD_JOBS"), Some("5"));
    assert!(var(&session, "CARGO_INCREMENTAL").is_none());
    assert!(var(&session, "CLAUDE_ENV_FILE").is_none());
}

#[test]
fn a_process_left_behind_by_a_build_does_not_keep_its_slot() {
    let shim = Shim::new();
    let out = shim.cargo(&["build", "orphan"]).output().unwrap();
    assert_eq!(out.status.code(), Some(7));
    let orphan = std::fs::read_to_string(shim.dir.path().join("orphan")).unwrap();
    // The build is over (its holder within ~100 ms); the orphan lives on.
    eventually("the slot to free", || {
        build_slots::usage(&shim.slots()).unwrap().held.is_empty()
    });
    let next = shim.cargo(&["check"]).output().unwrap();
    let _ = Command::new("kill").arg(orphan.trim()).status();
    assert_eq!(next.status.code(), Some(7));
    assert!(next.stderr.is_empty(), "the next build waited");
}
