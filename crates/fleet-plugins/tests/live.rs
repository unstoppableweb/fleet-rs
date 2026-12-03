//! Live checks against the installed `claude` and `codex` binaries.
//!
//! `#[ignore]`d and gated on `FLEET_LIVE_TESTS=1`; they spend no model tokens
//! and write only into temp directories (`CLAUDE_CONFIG_DIR` / `CODEX_HOME`
//! are pointed at them, so `~/.claude` and `~/.codex` are never touched).
//!
//! `FLEET_LIVE_TESTS=1 cargo test -p fleet-plugins --features live --test live -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "live-test helpers outside #[test] functions may unwrap"
)]

use crate::test_tempdir as tempfile;

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use fleet_plugins::{FileMap, FileMapExt, InjectionPlan, Layout, PluginStore};
use serde_json::{Value, json};

fn enabled() -> bool {
    std::env::var("FLEET_LIVE_TESTS").is_ok_and(|v| v == "1")
}

fn probe_plugin(layout: Layout) -> FileMap {
    let mut m = FileMap::new();
    let marker = layout.marker_path();
    m.insert_text(
        marker,
        r#"{"name":"fleet-probe","version":"1.0.0","description":"probe","skills":"./skills/","mcpServers":"./.mcp.json"}"#,
    )
    .unwrap();
    m.insert_text(
        "skills/hello-probe/SKILL.md",
        "---\nname: hello-probe\ndescription: Probe skill.\n---\n# Probe\n",
    )
    .unwrap();
    m.insert_text(
        ".mcp.json",
        r#"{"mcpServers":{"fleet-probe-mcp":{"command":"/usr/bin/true"}}}"#,
    )
    .unwrap();
    m
}

#[test]
#[ignore = "live: needs `claude` on PATH and FLEET_LIVE_TESTS=1"]
fn claude_accepts_a_published_root() {
    if !enabled() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let store = PluginStore::open(tmp.path().join("plugins")).unwrap();
    let mut files = probe_plugin(Layout::Claude);
    files
        .insert_text(
            ".claude-plugin/plugin.json",
            r#"{"name":"fleet-probe","version":"1.0.0","description":"probe"}"#,
        )
        .unwrap();
    let plugin = store.ingest_map(&files).unwrap();
    let plan = InjectionPlan::for_claude(&store, &[plugin]).unwrap();
    assert_eq!(plan.args[0], "--plugin-dir");
    let out = Command::new("claude")
        .args(["plugin", "validate"])
        .arg(&plan.args[1])
        .env("CLAUDE_CONFIG_DIR", tmp.path().join("claude-config"))
        .output()
        .expect("run claude");
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("plugin.json"), "{text}");
    assert!(
        !text.contains('\u{2718}') || text.contains("README"),
        "unexpected validation failure:\n{text}"
    );
}

struct AppServer {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<Value>,
    next_id: u64,
}

impl AppServer {
    fn start(codex_home: &Path, cwd: &Path) -> Self {
        let mut child = Command::new("codex")
            .args(["app-server", "--listen", "stdio://"])
            .env("CODEX_HOME", codex_home)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn codex app-server");
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(v) = serde_json::from_str::<Value>(&line)
                    && tx.send(v).is_err()
                {
                    break;
                }
            }
        });
        let mut server = Self {
            child,
            stdin,
            lines,
            next_id: 1,
        };
        let init = server.call(
            "initialize",
            &json!({"clientInfo": {"name": "fleet-plugins-live", "version": "0"}, "capabilities": {"experimentalApi": true}}),
        );
        let reported = init["codexHome"]
            .as_str()
            .map(|p| std::fs::canonicalize(p).unwrap());
        assert_eq!(
            reported,
            Some(std::fs::canonicalize(codex_home).unwrap()),
            "must run with the isolated home"
        );
        server.send(&json!({"method": "initialized"}));
        server
    }

    fn send(&mut self, v: &Value) {
        writeln!(self.stdin, "{v}").unwrap();
        self.stdin.flush().unwrap();
    }

    fn call(&mut self, method: &str, params: &Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send(&json!({"id": id, "method": method, "params": params}));
        loop {
            let msg = self
                .lines
                .recv_timeout(Duration::from_secs(30))
                .expect("app-server response");
            if msg["id"] == id {
                assert!(msg.get("error").is_none(), "{method}: {msg}");
                return msg["result"].clone();
            }
        }
    }
}

impl Drop for AppServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn plugin_servers(server: &mut AppServer, params: &Value) -> Vec<(String, String)> {
    let thread = server.call("thread/start", params);
    let id = thread["thread"]["id"].as_str().unwrap().to_owned();
    let status = server.call("mcpServerStatus/list", &json!({"threadId": id}));
    status["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["name"].as_str().unwrap().to_owned(),
                s["pluginId"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect()
}

#[test]
#[ignore = "live: needs `codex` on PATH and FLEET_LIVE_TESTS=1"]
fn codex_loads_a_selected_root_in_that_thread_only() {
    if !enabled() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("codex-home");
    let cwd = tmp.path().join("work");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let store = PluginStore::open(tmp.path().join("plugins")).unwrap();
    let plugin = store.ingest_map(&probe_plugin(Layout::Codex)).unwrap();
    let plan = InjectionPlan::for_codex(&store, &[plugin]).unwrap();
    let codex = plan.codex.as_ref().unwrap();
    let mut config = serde_json::Map::new();
    for (k, v) in &codex.thread_config {
        config.insert(k.clone(), v.clone());
    }
    let with_roots = |config: &serde_json::Map<String, Value>| {
        let mut params = serde_json::Map::new();
        params.insert("cwd".into(), json!(cwd));
        params.insert("config".into(), Value::Object(config.clone()));
        params.extend(codex.thread_start_params());
        Value::Object(params)
    };

    let mut server = AppServer::start(&home, &cwd);
    // 1. The plan's params load the root (its MCP server is reported under the root id).
    let servers = plugin_servers(&mut server, &with_roots(&config));
    assert_eq!(
        servers,
        [("fleet-probe-mcp".to_owned(), plugin.id().to_hex())],
        "root not loaded"
    );
    // 2. The plugins feature must be on, which is why the plan sets it.
    let mut off = config.clone();
    off.insert("features.plugins".into(), json!(false));
    assert!(
        plugin_servers(&mut server, &with_roots(&off)).is_empty(),
        "features.plugins=false must disable roots"
    );
    // 3. Thread scoping: a thread started without roots does not see them.
    let bare = plugin_servers(&mut server, &json!({"cwd": cwd}));
    assert!(bare.is_empty(), "roots must be thread-scoped, got {bare:?}");
    // 4. The same root also loads from a file:// URL.
    let url_plan =
        InjectionPlan::for_codex_with(&store, &[plugin], fleet_plugins::CodexPathStyle::FileUrl)
            .unwrap();
    let mut params = serde_json::Map::new();
    params.insert("cwd".into(), json!(cwd));
    params.insert("config".into(), Value::Object(config.clone()));
    params.extend(url_plan.codex.unwrap().thread_start_params());
    assert_eq!(plugin_servers(&mut server, &Value::Object(params)).len(), 1);
    // Nothing was written into the read-only root.
    store.verify(&plugin).unwrap();
}

use fleet_test_tempdir as test_tempdir;
