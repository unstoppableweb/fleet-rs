//! Shared harness for the integration tests: a throwaway `FLEET_HOME` with a
//! real `fleetd`, a temp git repository, and an in-process rmcp client wired
//! to the fleet MCP server over an in-memory duplex pipe.
//!
//! The daemon binary is found via `$FLEETD_BIN`, then
//! `$CARGO_TARGET_DIR/debug/fleetd`, then the usual `fleet-client` lookup.
//! Build it first: `cargo build -p fleetd` with the same `CARGO_TARGET_DIR`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]
#![allow(dead_code, reason = "each test binary uses a different subset")]

#[path = "../../../../tests/support/daemon.rs"]
pub(crate) mod daemon_guard;

use self::test_tempdir as tempfile;

use daemon_guard::HomeGuard;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use fleet_client::{Paths, SpawnOptions};
use fleet_mcp::{FleetMcp, McpOptions};
use rmcp::model::{CallToolRequestParams, Tool};
use rmcp::service::RunningService;
use rmcp::{RoleClient, ServiceExt as _};
use serde_json::{Value, json};
use tempfile::TempDir;

pub(crate) const WAIT: Duration = Duration::from_secs(60);

pub(crate) fn fleetd_bin() -> PathBuf {
    if let Some(bin) = std::env::var_os("FLEETD_BIN").filter(|v| !v.is_empty()) {
        return PathBuf::from(bin);
    }
    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR").filter(|v| !v.is_empty()) {
        let bin = Path::new(&dir)
            .join("debug")
            .join(format!("fleetd{}", std::env::consts::EXE_SUFFIX));
        if bin.is_file() {
            return bin;
        }
    }
    fleet_client::resolve_fleetd(None).unwrap_or_else(|e| {
        panic!("{e}\nbuild the daemon first: cargo build -p fleetd (same CARGO_TARGET_DIR)")
    })
}

/// A data root whose daemon (started on demand by the MCP server) is killed
/// when the test ends.
pub(crate) struct Env {
    _daemon: HomeGuard,
    pub(crate) dir: TempDir,
    pub(crate) paths: Paths,
}

impl Env {
    pub(crate) fn new() -> Self {
        let dir = tempfile::Builder::new().prefix("fm").tempdir().unwrap();
        let paths = Paths::new(dir.path().join("home"));
        std::fs::create_dir(&paths.home).unwrap();
        std::fs::write(
            paths.home.join("config.toml"),
            "[agents.build]\nenabled = false\n",
        )
        .unwrap();
        Self {
            _daemon: HomeGuard::new(&paths.home),
            dir,
            paths,
        }
    }

    pub(crate) fn options(&self) -> McpOptions {
        McpOptions::stdio(self.paths.clone())
            .spawn(SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT))
    }

    pub(crate) fn append_config(&self, extra: &str) {
        use std::io::Write as _;

        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(self.paths.home.join("config.toml"))
            .unwrap();
        writeln!(file, "\n{extra}").unwrap();
    }
}

pub(crate) fn git(dir: &Path, args: &[&str]) {
    let mut cmd = Command::new("git");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        cmd.creation_flags(0x0800_0000);
    }
    let status = cmd
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .status()
        .expect("run git");
    assert!(status.success(), "git {args:?} failed");
}

/// A tiny repository with one commit on `main`.
pub(crate) fn temp_repo() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(dir.path().join("README.md"), "hello\n").unwrap();
    git(dir.path(), &["add", "."]);
    git(dir.path(), &["commit", "-q", "-m", "init"]);
    dir
}

/// What a tool call returned.
#[derive(Debug)]
pub(crate) struct Out {
    pub(crate) is_error: bool,
    pub(crate) text: String,
}

impl Out {
    /// The result parsed as JSON (panics with the text when it is not).
    pub(crate) fn json(&self) -> Value {
        serde_json::from_str(&self.text)
            .unwrap_or_else(|e| panic!("result is not JSON ({e}): {}", self.text))
    }

    /// The result as JSON, asserting the call succeeded.
    pub(crate) fn ok(&self) -> Value {
        assert!(!self.is_error, "tool error: {}", self.text);
        self.json()
    }
}

/// An rmcp client connected in-process to a fresh [`FleetMcp`].
pub(crate) struct Mcp {
    pub(crate) client: RunningService<RoleClient, ()>,
}

impl Mcp {
    pub(crate) async fn connect(options: McpOptions) -> Self {
        let (server_io, client_io) = tokio::io::duplex(1 << 16);
        tokio::spawn(async move {
            let running = FleetMcp::new(options).serve(server_io).await.unwrap();
            let _ = running.waiting().await;
        });
        let client = ().serve(client_io).await.unwrap();
        Self { client }
    }

    pub(crate) async fn tools(&self) -> Vec<Tool> {
        self.client.list_all_tools().await.unwrap()
    }

    pub(crate) async fn call(&self, name: &'static str, args: Value) -> Out {
        let Value::Object(arguments) = args else {
            panic!("tool arguments must be an object");
        };
        let result = tokio::time::timeout(
            WAIT,
            self.client
                .call_tool(CallToolRequestParams::new(name).with_arguments(arguments)),
        )
        .await
        .unwrap_or_else(|_| panic!("timed out calling {name}"))
        .unwrap_or_else(|e| panic!("protocol error calling {name}: {e}"));
        let text = result
            .content
            .iter()
            .filter_map(|c| c.as_text().map(|t| t.text.as_str()))
            .collect::<Vec<_>>()
            .join("\n");
        Out {
            is_error: result.is_error == Some(true),
            text,
        }
    }

    /// Registers `repo` and creates a ready worktree; returns
    /// `(project_id, worktree_id)`.
    pub(crate) async fn project_and_worktree(&self, repo: &Path) -> (String, String) {
        let project = self
            .call("fleet_project_add", json!({ "path": repo, "name": "demo" }))
            .await
            .ok();
        let project = project["id"].as_str().unwrap().to_owned();
        let worktree = self
            .call("fleet_worktree_create", json!({ "project": project }))
            .await
            .ok();
        let worktree = worktree["worktree"]["id"].as_str().unwrap().to_owned();
        (project, worktree)
    }
}

pub(crate) fn no_daemons_for_home(home: &Path) -> bool {
    daemon_guard::pids_for_home(home).is_empty()
}

use ::tempfile as test_tempdir;
