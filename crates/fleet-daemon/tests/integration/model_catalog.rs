//! The Claude model list across a daemon restart.
//!
//! Claude Code only reveals its models in the `initialize` answer of a running
//! session. The daemon keeps the newest answer in its store and hands it back
//! at boot, so a restarted daemon lists the real models (with versions)
//! before any session has run. The real driver runs against a scripted
//! stand-in for `claude` that prints a help text and answers `initialize`.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::wait;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_core::capabilities::ModelInfo;
use fleet_core::model::{HarnessKind, HarnessRef};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::request::CreateSession;
use tempfile::TempDir;

/// The part of `claude --help` (2.1.316) that names the model aliases.
const HELP: &str = "\
Options:
  --model <model>                       Model for the current session. Provide
                                        an alias for the latest model (e.g.
                                        'fable', 'opus', or 'sonnet') or a
                                        model's full name.
  -n, --name <name>                     Set a display name for this session
";

/// A `claude` that prints [`HELP`] and answers `initialize` with models in the
/// shape of 2.1.316 (scrubbed): the account has no Fable.
#[cfg(unix)]
const SCRIPT: &str = r#"#!/bin/sh
if [ "$1" = "--help" ]; then exec cat "${0%/*}/help.txt"; fi
while IFS= read -r line; do
  case "$line" in
    *'"subtype":"initialize"'*)
      # The fixture wire is compact JSON with an ASCII request id. Avoid
      # extra forks in the initialize handshake during process-load drills.
      id=${line#*\"request_id\":\"}
      id=${id%%\"*}
      printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":{"commands":[],"models":[{"value":"default","resolvedModel":"claude-opus-5-5","displayName":"Default (recommended)","description":"Use the default model","supportsEffort":true,"supportedEffortLevels":["low","medium","high","xhigh","max"]},{"value":"opus","resolvedModel":"claude-opus-5-5","displayName":"Opus","description":"Opus 5.5","supportsEffort":true,"supportedEffortLevels":["low","medium","high","xhigh","max"]},{"value":"sonnet","resolvedModel":"claude-sonnet-5-5","displayName":"Sonnet","description":"Efficient for routine tasks","supportsEffort":true,"supportedEffortLevels":["low","medium","high"]},{"value":"haiku","resolvedModel":"claude-haiku-4-5-20251001","displayName":"Haiku","description":"Fastest for quick answers"}]}}}\n' "$id" ;;
  esac
done
"#;

/// Runs a freshly written script once, so its first exec is not inside a timed
/// call, retrying while another test's fork still holds it open for writing
/// (Linux ETXTBSY, errno 26). The script answers `__warm_up__` at once.
#[cfg(unix)]
fn warm_up(path: &Path) {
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

#[cfg(windows)]
fn cached_stand_in_exe() -> &'static Path {
    static BIN: std::sync::OnceLock<(TempDir, PathBuf)> = std::sync::OnceLock::new();
    const SRC: &str = r#"
use std::env;
use std::fs;
use std::io::{self, BufRead, Write};

fn main() {
    let exe = env::current_exe().unwrap();
    if env::args().nth(1).as_deref() == Some("--help") {
        let help = fs::read_to_string(exe.parent().unwrap().join("help.txt")).unwrap();
        print!("{help}");
        let _ = io::stdout().flush();
        return;
    }
    let stdin = io::stdin();
    for line in stdin.lock().lines().map_while(Result::ok) {
        if line.contains("\"subtype\":\"initialize\"") {
            let needle = "\"request_id\":\"";
            let id = line
                .find(needle)
                .and_then(|i| {
                    let rest = &line[i + needle.len()..];
                    rest.find('"').map(|e| &rest[..e])
                })
                .unwrap_or("");
            println!(
                "{{\"type\":\"control_response\",\"response\":{{\"subtype\":\"success\",\"request_id\":\"{id}\",\"response\":{{\"commands\":[],\"models\":[{{\"value\":\"default\",\"resolvedModel\":\"claude-opus-5-5\",\"displayName\":\"Default (recommended)\",\"description\":\"Use the default model\",\"supportsEffort\":true,\"supportedEffortLevels\":[\"low\",\"medium\",\"high\",\"xhigh\",\"max\"]}},{{\"value\":\"opus\",\"resolvedModel\":\"claude-opus-5-5\",\"displayName\":\"Opus\",\"description\":\"Opus 5.5\",\"supportsEffort\":true,\"supportedEffortLevels\":[\"low\",\"medium\",\"high\",\"xhigh\",\"max\"]}},{{\"value\":\"sonnet\",\"resolvedModel\":\"claude-sonnet-5-5\",\"displayName\":\"Sonnet\",\"description\":\"Efficient for routine tasks\",\"supportsEffort\":true,\"supportedEffortLevels\":[\"low\",\"medium\",\"high\"]}},{{\"value\":\"haiku\",\"resolvedModel\":\"claude-haiku-4-5-20251001\",\"displayName\":\"Haiku\",\"description\":\"Fastest for quick answers\"}}]}}}}}}"
            );
            let _ = io::stdout().flush();
        }
    }
}
"#;
    let (_, path) = BIN.get_or_init(|| {
        let dir = TempDir::new().unwrap();
        let bin = crate::common::compile_win_exe(dir.path(), "claude_catalog_stub", SRC);
        (dir, bin)
    });
    path.as_path()
}

fn stand_in(dir: &Path) -> PathBuf {
    std::fs::write(dir.join("help.txt"), HELP).unwrap();
    #[cfg(unix)]
    {
        let binary = dir.join("claude");
        let script = SCRIPT.replacen(
            "#!/bin/sh\n",
            "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\n",
            1,
        );
        std::fs::write(&binary, script).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        warm_up(&binary);
        binary
    }
    #[cfg(windows)]
    {
        let binary = dir.join("claude.exe");
        let base = cached_stand_in_exe();
        if std::fs::hard_link(base, &binary).is_err() {
            std::fs::copy(base, &binary).unwrap();
        }
        binary
    }
}

async fn open(paths: &Paths, binary: PathBuf) -> Arc<Kernel> {
    let mut claude = ClaudeConfig::with_binary(binary);
    claude.startup_timeout = Duration::from_secs(10);
    let supervisor = Supervisor::new();
    let drivers =
        DriverRegistry::new().with(Arc::new(ClaudeDriver::new(claude, supervisor.clone())));
    let config = DaemonConfig {
        limits: Limits {
            idle_park_after: Duration::from_hours(1),
            ..Limits::default()
        }
        .into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    fleet_daemon::test_support::open(paths.clone(), config, drivers, supervisor)
        .await
        .expect("kernel opens")
}

async fn claude_models(kernel: &Kernel) -> Vec<ModelInfo> {
    kernel
        .harnesses()
        .await
        .into_iter()
        .find(|h| h.kind == HarnessKind::Claude)
        .expect("claude is listed")
        .models
}

fn ids(models: &[ModelInfo]) -> Vec<&str> {
    models.iter().map(|m| m.id.as_str()).collect()
}

fn names(models: &[ModelInfo]) -> Vec<&str> {
    models.iter().map(|m| m.name.as_str()).collect()
}

#[tokio::test]
async fn the_learned_claude_models_survive_a_daemon_restart() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    let paths = Paths::new(root.join("fleet"));
    let binary = stand_in(&root);

    // A fresh daemon has only the aliases `claude --help` documents.
    let first = open(&paths, binary.clone()).await;
    let before = claude_models(&first).await;
    assert_eq!(ids(&before), ["fable", "opus", "sonnet", "haiku"]);
    assert_eq!(names(&before), ["Fable", "Opus", "Sonnet", "Haiku"]);
    assert_eq!(before.iter().filter(|m| m.is_default).count(), 1);

    // A session starts: the answer to `initialize` names the account's models.
    let request = CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        speed: None,
        mcp_servers: None,
        harness: HarnessRef::new(HarnessKind::Claude),
        worktree: None,
        cwd: Some(cwd),
        model: None,
        reasoning_effort: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    };
    first
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .expect("a session opens");
    let learned = claude_models(&first).await;
    // The learned models first, with versions; the documented alias the
    // answer left out after them. Efforts come through as answered.
    assert_eq!(ids(&learned), ["opus", "sonnet", "haiku", "fable"]);
    assert_eq!(
        names(&learned),
        ["Opus 5.5", "Sonnet 5.5", "Haiku 4.5", "Fable"]
    );
    assert_eq!(
        learned[0].efforts,
        ["low", "medium", "high", "xhigh", "max"]
    );
    assert_eq!(learned[1].efforts, ["low", "medium", "high"]);
    assert!(learned[0].is_default && learned.iter().filter(|m| m.is_default).count() == 1);

    // The list reaches the store without anyone asking for it.
    let store = first.deps.store.clone();
    wait::wait_for("learned models persisted", || async {
        store
            .read(|conn| fleet_store::kv::get(conn, "models.claude"))
            .await
            .unwrap()
    })
    .await;

    first.shutdown().await;
    drop(first);

    // A restarted daemon whose `claude` cannot even print its help (moved, or
    // not yet on PATH) still lists the models the last run learned, and the
    // built-in aliases fill in what that list lacked.
    let second = open(&paths, root.join("absent").join("claude")).await;
    let after = claude_models(&second).await;
    assert_eq!(ids(&after), ["opus", "sonnet", "haiku", "fable"]);
    assert_eq!(
        names(&after),
        ["Opus 5.5", "Sonnet 5.5", "Haiku 4.5", "Fable"]
    );
    assert_eq!(after[0].efforts, ["low", "medium", "high", "xhigh", "max"]);
    assert!(after[0].is_default);
    second.shutdown().await;
}

#[tokio::test]
async fn a_corrupt_saved_list_is_ignored() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let paths = Paths::new(root.join("fleet"));
    let binary = stand_in(&root);

    let first = open(&paths, binary.clone()).await;
    first
        .deps
        .store
        .write(fleet_store::WriteCmd::PutKv {
            key: "models.claude".to_owned(),
            value: b"not json".to_vec(),
        })
        .await
        .unwrap();
    first.shutdown().await;
    drop(first);

    let second = open(&paths, binary).await;
    let models = claude_models(&second).await;
    assert_eq!(ids(&models), ["fable", "opus", "sonnet", "haiku"]);
    second.shutdown().await;
}
