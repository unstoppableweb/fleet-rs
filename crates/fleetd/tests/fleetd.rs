//! Runs the real `fleetd` binary against a temporary data root and talks to
//! it over its socket with `fleet-protocol`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

#[path = "../../../tests/support/daemon.rs"]
mod daemon_guard;

#[cfg(unix)]
mod build_guard;

use crate::test_tempdir as tempfile;

use daemon_guard::ChildGuard;
use std::io::Read as _;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use fleet_daemon::Paths;
use fleet_protocol::{
    Auth, ClientCodec, ClientInfo, ClientKind, ClientMessage, Codec, GoodbyeReason, Hello, Proof,
    ProtocolRange, Request, RequestBody, ResponseBody, ServerMessage, SessionProof, auth_proof,
};
use futures::{SinkExt as _, StreamExt as _};
use tokio::process::Command;
use tokio_util::codec::Framed;

#[cfg(unix)]
type Transport = tokio::net::UnixStream;
#[cfg(windows)]
type Transport = tokio::net::windows::named_pipe::NamedPipeClient;

const WAIT: Duration = Duration::from_secs(30);

struct Daemon {
    child: ChildGuard,
    paths: Paths,
}

fn command(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fleetd"));
    #[cfg(windows)]
    cmd.creation_flags(0x0800_0000);
    cmd.arg("--home")
        .arg(home)
        // As `fleet` starts it: outside an agent session the daemon leads its
        // own Unix session and takes this test for the person (person-only
        // calls such as `shutdown` go through). Inside one it stays in the
        // agent's session, and the handshake below proves the inherited
        // credential instead (ARCHITECTURE §4, "Callers").
        .arg("--detach")
        .args(["--log-level", "warn"])
        .env("FLEET_VAULT_KEYS", "ephemeral")
        .env_remove("FLEET_LOG")
        .env_remove("FLEET_HOME")
        // An outer fleet's agent environment (these tests may run in one).
        .env("FERRIC_HOME", home.join("no-ferric"))
        .env_remove("FLEET_BUILD_SLOTS")
        .env_remove("FLEET_BUILD_SLOT_DIR")
        .env_remove("FLEET_BUILD_SLOT_HELD")
        .env_remove("CLAUDE_ENV_FILE")
        .env_remove("CARGO_INCREMENTAL")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    cmd
}

async fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !ready() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

impl Daemon {
    /// Starts fleetd and waits until it is serving (the discovery file is
    /// written last during bind).
    async fn start(home: &Path) -> Self {
        Self::start_with(home, &mut command(home)).await
    }

    async fn start_with(home: &Path, command: &mut Command) -> Self {
        let child = command.as_std_mut().spawn().expect("spawn fleetd");
        let daemon = Self {
            child: ChildGuard(child),
            paths: Paths::new(home),
        };
        wait_until("discovery file", || daemon.paths.discovery.exists()).await;
        daemon
    }

    async fn connect(&self) -> Framed<Transport, ClientCodec> {
        #[cfg(unix)]
        let stream = tokio::net::UnixStream::connect(&self.paths.socket)
            .await
            .expect("connect");
        #[cfg(windows)]
        let stream = {
            let pipe = read_discovery(&self.paths)["socket"]
                .as_str()
                .expect("discovery carries pipe name")
                .to_owned();
            let deadline = tokio::time::Instant::now() + WAIT;
            loop {
                match tokio::net::windows::named_pipe::ClientOptions::new().open(&pipe) {
                    Ok(client) => break client,
                    Err(err) if err.raw_os_error() == Some(231) => {
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "timed out waiting for busy pipe {pipe}"
                        );
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(err) => panic!("connect to {pipe}: {err}"),
                }
            }
        };
        let mut io = Framed::new(stream, ClientCodec::new(Codec::MessagePack));
        io.send(ClientMessage::Hello(Hello {
            protocol: ProtocolRange::CURRENT,
            codec: Codec::MessagePack,
            client: ClientInfo {
                kind: ClientKind::Cli,
                name: "fleetd-test".into(),
                version: "0".into(),
            },
            features: Vec::new(),
        }))
        .await
        .unwrap();
        let Some(Ok(Ok(ServerMessage::Challenge(challenge)))) = io.next().await else {
            panic!("expected Challenge");
        };
        let token = std::fs::read_to_string(&self.paths.token).unwrap();
        let proof = Proof(auth_proof(
            token.trim().as_bytes(),
            challenge.nonce.as_bytes(),
        ));
        // The credential of an agent session these tests may run in, as
        // `fleet-client` proves it.
        let session =
            fleet_core::session_credential::SessionCredential::from_env().map(|credential| {
                SessionProof {
                    session: *credential.session(),
                    proof: Proof::compute(credential.secret(), &challenge.nonce),
                }
            });
        io.send(ClientMessage::Auth(Auth {
            proof,
            session,
            remote: None,
        }))
        .await
        .unwrap();
        let Some(Ok(Ok(ServerMessage::Welcome(_)))) = io.next().await else {
            panic!("expected Welcome");
        };
        io
    }

    async fn wait_exit(&mut self) -> std::process::ExitStatus {
        self.child
            .wait_with_timeout(WAIT)
            .await
            .expect("fleetd exits")
    }
}

async fn call(io: &mut Framed<Transport, ClientCodec>, id: u64, body: RequestBody) -> ResponseBody {
    io.send(ClientMessage::Request(Request::new(id, body)))
        .await
        .unwrap();
    loop {
        match io.next().await {
            Some(Ok(Ok(ServerMessage::Response(r)))) if r.id == id => {
                return r.result.expect("request succeeds");
            }
            Some(Ok(Ok(_))) => {}
            other => panic!("connection ended: {other:?}"),
        }
    }
}

#[tokio::test]
async fn missing_agy_keeps_the_daemon_running_and_the_preset_visible() {
    let home = tempfile::tempdir().unwrap();
    let empty_path = tempfile::tempdir().unwrap();
    // No host harness counts: claude and codex are off, and an explicit bare
    // agy skips the fixed install dirs (PATH and HOME are empty too).
    std::fs::write(
        home.path().join("config.toml"),
        "[claude]\nenabled = false\n[codex]\nenabled = false\n[antigravity]\nbinary = \"agy\"\n",
    )
    .unwrap();
    let mut cmd = command(home.path());
    cmd.arg("--log-json")
        .env("PATH", empty_path.path())
        .env("HOME", empty_path.path())
        .env("FLEET_VAULT_KEYS", "ephemeral");
    #[cfg(windows)]
    cmd.env("USERPROFILE", empty_path.path())
        .env("LOCALAPPDATA", empty_path.path())
        .env("APPDATA", empty_path.path());
    let mut daemon = Daemon::start_with(home.path(), &mut cmd).await;
    let mut io = daemon.connect().await;
    for id in 1..=3 {
        let ResponseBody::Harnesses(harnesses) =
            call(&mut io, id, RequestBody::ListHarnesses).await
        else {
            panic!("expected the harness catalog");
        };
        let acp = harnesses
            .iter()
            .find(|harness| harness.kind == fleet_core::model::HarnessKind::Acp)
            .expect("ACP is registered without an [acp] section");
        let antigravity = acp
            .agents
            .iter()
            .find(|agent| agent.id == "antigravity")
            .expect("Antigravity is registered without an executable");
        assert_eq!(antigravity.display_name, "Antigravity");
        assert_eq!(
            antigravity.unavailable_reason.as_deref(),
            Some("agy executable not found; install agy and restart fleetd")
        );
        assert_eq!(acp.default_agent, None);
    }
    assert!(matches!(
        call(&mut io, 4, RequestBody::Ping).await,
        ResponseBody::Pong
    ));
    call(&mut io, 5, RequestBody::Shutdown).await;
    assert!(daemon.wait_exit().await.success());
    let mut stderr = String::new();
    daemon
        .child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    let events: Vec<serde_json::Value> = stderr
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let agy_events: Vec<_> = events
        .iter()
        .filter(|event| event["fields"]["driver"] == "antigravity")
        .collect();
    assert_eq!(agy_events.len(), 1);
    assert_eq!(agy_events[0]["level"], "WARN");
    assert!(events.iter().all(|event| {
        event["level"] != "ERROR"
            || event["fields"]["message"] == "agent session opens are disabled"
    }));
}

#[tokio::test]
async fn antigravity_registration_does_not_make_an_unlisted_acp_default_fatal() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        "[acp]\ndefault_agent = 'claude-acp'\n",
    )
    .unwrap();
    let mut daemon = Daemon::start(home.path()).await;
    let mut io = daemon.connect().await;
    assert!(matches!(
        call(&mut io, 1, RequestBody::Ping).await,
        ResponseBody::Pong
    ));
    let ResponseBody::Harnesses(harnesses) = call(&mut io, 2, RequestBody::ListHarnesses).await
    else {
        panic!("expected the harness catalog");
    };
    let acp = harnesses
        .iter()
        .find(|harness| harness.kind == fleet_core::model::HarnessKind::Acp)
        .expect("ACP is still registered");
    assert_eq!(acp.default_agent, None);
    call(&mut io, 3, RequestBody::Shutdown).await;
    assert!(daemon.wait_exit().await.success());
}

#[tokio::test]
async fn an_old_default_key_cannot_select_the_auto_registered_antigravity_preset() {
    for (selection, expected, warnings) in [
        ("", None, 1),
        ("agents = ['antigravity']\n", Some("antigravity"), 0),
        (
            "[[acp.custom]]\nid = 'custom'\ncommand = 'custom-bridge'\n",
            Some("custom"),
            1,
        ),
        (
            "[[acp.custom]]\nid = 'antigravity'\ncommand = 'custom-bridge'\n",
            Some("antigravity"),
            0,
        ),
    ] {
        let home = tempfile::tempdir().unwrap();
        let empty_path = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join("config.toml"),
            format!("[acp]\ndefault_agent = 'antigravity'\n{selection}"),
        )
        .unwrap();
        let mut cmd = command(home.path());
        cmd.arg("--log-json")
            .env("PATH", empty_path.path())
            .env("FLEET_VAULT_KEYS", "ephemeral");
        #[cfg(windows)]
        cmd.env("USERPROFILE", empty_path.path())
            .env("LOCALAPPDATA", empty_path.path())
            .env("APPDATA", empty_path.path());
        let mut daemon = Daemon::start_with(home.path(), &mut cmd).await;
        let mut io = daemon.connect().await;
        let ResponseBody::Harnesses(harnesses) = call(&mut io, 1, RequestBody::ListHarnesses).await
        else {
            panic!("expected the harness catalog");
        };
        let acp = harnesses
            .iter()
            .find(|harness| harness.kind == fleet_core::model::HarnessKind::Acp)
            .expect("ACP is still registered");
        assert!(acp.agents.iter().any(|agent| agent.id == "antigravity"));
        call(&mut io, 2, RequestBody::Shutdown).await;
        assert!(daemon.wait_exit().await.success());
        let mut stderr = String::new();
        daemon
            .child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert_eq!(acp.default_agent.as_deref(), expected, "{selection:?}");
        let default_warnings = stderr
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|event| {
                event["level"] == "WARN"
                    && event["fields"]["message"]
                        .as_str()
                        .is_some_and(|message| message.starts_with("Ignoring [acp].default_agent"))
            })
            .count();
        assert_eq!(default_warnings, warnings, "{stderr}");
    }
}

#[tokio::test]
async fn unsafe_antigravity_home_does_not_take_other_harnesses_offline() {
    use fleet_core::model::{HarnessKind, SessionState};

    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        "[agents.build]\nenabled = false\n",
    )
    .unwrap();
    let acp_home = home.path().join("acp");
    std::fs::create_dir(&acp_home).unwrap();
    std::fs::write(acp_home.join("antigravity"), "not a directory").unwrap();
    let mut daemon = Daemon::start_with(
        home.path(),
        command(home.path())
            .arg("--log-json")
            .env("FLEET_VAULT_KEYS", "ephemeral"),
    )
    .await;
    let mut io = daemon.connect().await;
    let ResponseBody::Harnesses(harnesses) = call(&mut io, 1, RequestBody::ListHarnesses).await
    else {
        panic!("expected the harness catalog");
    };
    let fake = serde_json::from_value(
        serde_json::json!({"harness": {"kind": "fake"}, "cwd": home.path()}),
    )
    .unwrap();
    let ResponseBody::Session(session) = call(&mut io, 2, RequestBody::CreateSession(fake)).await
    else {
        panic!("expected the fake harness to open a session");
    };
    assert_eq!(session.state, SessionState::Idle);
    call(&mut io, 3, RequestBody::Shutdown).await;
    assert!(daemon.wait_exit().await.success());
    for kind in [HarnessKind::Claude, HarnessKind::Codex, HarnessKind::Fake] {
        assert!(harnesses.iter().any(|harness| harness.kind == kind));
    }
    let antigravity = harnesses
        .iter()
        .flat_map(|harness| &harness.agents)
        .find(|agent| agent.id == "antigravity")
        .unwrap();
    assert_eq!(antigravity.display_name, "Antigravity");
    assert_eq!(
        antigravity.unavailable_reason.as_deref(),
        Some("Antigravity needs a real UTF-8 directory at $FLEET_HOME/acp/antigravity")
    );
    let mut stderr = String::new();
    daemon
        .child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    let warnings = stderr
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|event| event["level"] == "WARN" && event["fields"]["driver"] == "antigravity")
        .count();
    assert_eq!(warnings, 1);
}

#[tokio::test]
async fn serves_pings_and_exits_cleanly_on_shutdown_request() {
    let home = tempfile::tempdir().unwrap();
    let mut daemon = Daemon::start(home.path()).await;
    #[cfg(unix)]
    assert!(daemon.paths.socket.exists());
    #[cfg(windows)]
    assert!(
        read_discovery(&daemon.paths)["socket"]
            .as_str()
            .is_some_and(|s| s.starts_with(r"\\.\pipe\"))
    );

    let mut io = daemon.connect().await;
    assert!(matches!(
        call(&mut io, 1, RequestBody::Ping).await,
        ResponseBody::Pong
    ));
    let ResponseBody::DaemonStatus(status) = call(&mut io, 2, RequestBody::DaemonStatus).await
    else {
        panic!("expected DaemonStatus");
    };
    assert_eq!(status.daemon.pid, daemon.child.0.id());
    assert_eq!(status.counters.connections, 1);

    assert!(matches!(
        call(&mut io, 3, RequestBody::Shutdown).await,
        ResponseBody::Ok
    ));
    let mut goodbye = None;
    while let Some(Ok(Ok(msg))) = io.next().await {
        if let ServerMessage::Goodbye { reason } = msg {
            goodbye = Some(reason);
        }
    }
    assert_eq!(goodbye, Some(GoodbyeReason::Shutdown));

    let status = daemon.wait_exit().await;
    assert!(status.success(), "exit status {status}");
    #[cfg(unix)]
    assert!(!daemon.paths.socket.exists(), "socket removed");
    assert!(!daemon.paths.discovery.exists(), "discovery removed");
    // The log file lives under the data root.
    assert!(daemon.paths.logs.is_dir());
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_shuts_down_gracefully() {
    let home = tempfile::tempdir().unwrap();
    let mut daemon = Daemon::start(home.path()).await;
    let mut io = daemon.connect().await;

    let pid = daemon.child.0.id();
    let killed = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(killed.success());

    let mut goodbye = None;
    while let Some(Ok(Ok(msg))) = io.next().await {
        if let ServerMessage::Goodbye { reason } = msg {
            goodbye = Some(reason);
        }
    }
    assert_eq!(goodbye, Some(GoodbyeReason::Shutdown));
    let status = daemon.wait_exit().await;
    assert!(status.success(), "exit status {status}");
    assert!(!daemon.paths.socket.exists());
}

#[tokio::test]
async fn a_second_daemon_on_the_same_home_refuses_to_start() {
    let home = tempfile::tempdir().unwrap();
    let mut first = Daemon::start(home.path()).await;

    let second = command(home.path())
        .output()
        .await
        .expect("run second fleetd");
    assert!(!second.status.success());
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("already running"), "stderr: {stderr}");

    // The first one is unharmed and still answers.
    let mut io = first.connect().await;
    assert!(matches!(
        call(&mut io, 1, RequestBody::Ping).await,
        ResponseBody::Pong
    ));
    assert!(matches!(
        call(&mut io, 2, RequestBody::Shutdown).await,
        ResponseBody::Ok
    ));
    assert!(first.wait_exit().await.success());
}

#[tokio::test]
async fn invalid_config_fails_fast_with_a_message() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("config.toml"), "[claude]\nbinry = \"x\"\n").unwrap();
    let out = command(home.path()).output().await.expect("run fleetd");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("config.toml"), "stderr: {stderr}");
    #[cfg(unix)]
    assert!(!Paths::new(home.path()).socket.exists());
    assert!(!Paths::new(home.path()).discovery.exists());
}

#[tokio::test]
async fn config_selects_drivers_and_missing_binaries_do_not_block_startup() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        "[claude]\nbinary = \"/nonexistent/claude\"\n[codex]\nbinary = \"/nonexistent/codex\"\n\
         [acp]\nagents = [\"claude-acp\"]\n",
    )
    .unwrap();
    let mut daemon = Daemon::start(home.path()).await;
    let mut io = daemon.connect().await;
    assert!(matches!(
        call(&mut io, 1, RequestBody::Ping).await,
        ResponseBody::Pong
    ));
    assert!(matches!(
        call(&mut io, 2, RequestBody::Shutdown).await,
        ResponseBody::Ok
    ));
    assert!(daemon.wait_exit().await.success());
}

#[cfg(unix)]
#[tokio::test]
async fn sighup_shuts_down_gracefully_like_sigterm() {
    let home = tempfile::tempdir().unwrap();
    let mut daemon = Daemon::start(home.path()).await;
    let mut io = daemon.connect().await;

    let pid = daemon.child.0.id();
    let sent = std::process::Command::new("kill")
        .args(["-HUP", &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(sent.success());

    let mut goodbye = None;
    while let Some(Ok(Ok(msg))) = io.next().await {
        if let ServerMessage::Goodbye { reason } = msg {
            goodbye = Some(reason);
        }
    }
    assert_eq!(goodbye, Some(GoodbyeReason::Shutdown));
    let status = daemon.wait_exit().await;
    assert!(status.success(), "exit status {status}");
}

#[tokio::test]
async fn data_root_and_every_directory_in_it_are_private() {
    let parent = tempfile::tempdir().unwrap();
    let home = parent.path().join("fleet-home");
    let mut daemon = Daemon::start(&home).await;
    let mut io = daemon.connect().await;
    let paths = Paths::new(&home);
    for dir in paths.private_dirs() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(dir)
                .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o700, "{} is {mode:o}", dir.display());
        }
        #[cfg(windows)]
        {
            let handle = fleet_core::win_fs::open_dir_no_follow(dir)
                .unwrap_or_else(|e| panic!("{}: {e}", dir.display()));
            fleet_core::win_fs::verify_private_handle(&handle, true)
                .unwrap_or_else(|e| panic!("{}: {e}", dir.display()));
        }
    }
    assert!(matches!(
        call(&mut io, 1, RequestBody::Shutdown).await,
        ResponseBody::Ok
    ));
    assert!(daemon.wait_exit().await.success());
}

#[tokio::test]
async fn idle_exit_after_stops_a_daemon_nobody_uses() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        "[daemon]\nidle_exit_after = 1\n",
    )
    .unwrap();
    let mut daemon = Daemon::start(home.path()).await;
    // No client ever connects: the daemon leaves on its own.
    let status = daemon.wait_exit().await;
    assert!(status.success(), "exit status {status}");
    #[cfg(unix)]
    assert!(!daemon.paths.socket.exists());
    assert!(!daemon.paths.discovery.exists());
}

#[tokio::test]
async fn antigravity_proxy_risk_warns_once_at_startup() {
    for (keys, expected) in [
        ("", 0),
        ("account_proxy = 'cpa'\n", 1),
        ("quota_account_proxy = 'cpa'\n", 1),
        ("account_proxy = 'cpa'\nquota_account_proxy = 'cpa'\n", 1),
    ] {
        #[cfg(unix)]
        let home = tempfile::Builder::new()
            .prefix("fl.")
            .tempdir_in("/tmp")
            .unwrap();
        #[cfg(not(unix))]
        let home = tempfile::Builder::new().prefix("fl.").tempdir().unwrap();
        std::fs::write(
            home.path().join("config.toml"),
            format!(
                "[daemon]\nidle_exit_after = 1\n[acp]\nagents = []\n\
                 [[account_proxy]]\nname = 'cpa'\nurl = 'http://127.0.0.1:1'\n\
                 management_key = 'env:FLEET_TEST_UNUSED'\n\
                 [antigravity]\nquota_account = 'abcd'\n{keys}"
            ),
        )
        .unwrap();
        let out = tokio::time::timeout(
            WAIT,
            command(home.path())
                .arg("--log-json")
                .env("FLEET_VAULT_KEYS", "ephemeral")
                .output(),
        )
        .await
        .expect("fleetd exits on idle")
        .expect("run fleetd");
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            out.status.success(),
            "config keys: {keys:?}, exit status {}: {stderr}",
            out.status
        );
        let warnings = stderr
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|event| {
                event["fields"]["message"]
                    .as_str()
                    .is_some_and(|message| message.starts_with("Google account risk."))
            })
            .collect::<Vec<_>>();
        assert_eq!(warnings.len(), expected, "config keys: {keys:?}");
        assert!(warnings.iter().all(|event| event["level"] == "WARN"));
    }
}

#[tokio::test]
async fn unknown_daemon_config_keys_are_rejected() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        "[daemon]\nidle_exit_adter = 5\n",
    )
    .unwrap();
    let out = command(home.path()).output().await.expect("run fleetd");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("idle_exit_adter"), "stderr: {stderr}");
}

// ---- HTTP MCP endpoint -------------------------------------------------------

/// One HTTP/1.1 POST to `addr`; returns the status code and what was read of
/// the body (an MCP reply may be an event stream that stays open, so reading
/// stops once a JSON-RPC result has arrived).
async fn http_post(addr: &str, path: &str, bearer: Option<&str>, body: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let auth = bearer.map_or_else(String::new, |t| format!("Authorization: Bearer {t}\r\n"));
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\n\
         Accept: application/json, text/event-stream\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut text = String::new();
    let mut buf = [0u8; 4096];
    let read = async {
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            text.push_str(&String::from_utf8_lossy(&buf[..n]));
            if text.contains("\"result\"") {
                break;
            }
        }
    };
    tokio::time::timeout(WAIT, read).await.expect("http reply");
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("status line");
    (status, text)
}

fn read_discovery(paths: &Paths) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(&paths.discovery).unwrap()).unwrap()
}

#[tokio::test]
async fn http_mcp_is_off_unless_configured() {
    let home = tempfile::tempdir().unwrap();
    let mut daemon = Daemon::start(home.path()).await;
    assert!(read_discovery(&daemon.paths).get("mcp_http").is_none());
    assert!(!daemon.paths.mcp_token.exists());
    let mut io = daemon.connect().await;
    let ResponseBody::DaemonStatus(status) = call(&mut io, 1, RequestBody::DaemonStatus).await
    else {
        panic!("expected DaemonStatus");
    };
    assert_eq!(status.mcp_http, None);
    assert!(matches!(
        call(&mut io, 2, RequestBody::Shutdown).await,
        ResponseBody::Ok
    ));
    assert!(daemon.wait_exit().await.success());
}

#[tokio::test]
async fn http_mcp_endpoint_is_published_private_and_authenticated() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        "[daemon.mcp_http]\nenabled = true\naddr = \"127.0.0.1:0\"\n",
    )
    .unwrap();
    let mut daemon = Daemon::start(home.path()).await;

    // Published in the discovery file and in daemon_status, with the real port.
    let url = read_discovery(&daemon.paths)["mcp_http"]["url"]
        .as_str()
        .expect("discovery carries the MCP url")
        .to_owned();
    let addr = url
        .strip_prefix("http://")
        .and_then(|rest| rest.strip_suffix("/mcp"))
        .expect("http://<addr>/mcp");
    assert!(
        !addr.ends_with(":0") && addr.starts_with("127.0.0.1:"),
        "{addr}"
    );
    let mut io = daemon.connect().await;
    let ResponseBody::DaemonStatus(status) = call(&mut io, 1, RequestBody::DaemonStatus).await
    else {
        panic!("expected DaemonStatus");
    };
    assert_eq!(status.mcp_http.map(|m| m.url), Some(url.clone()));

    // The token: fresh, 64 hex characters, mode 0600 (or private owner-only DACL on Windows).
    let token = std::fs::read_to_string(&daemon.paths.mcp_token).unwrap();
    assert_eq!(token.len(), 64, "token file holds only the token");
    assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&daemon.paths.mcp_token)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
    #[cfg(windows)]
    {
        let handle = fleet_core::win_fs::open_file_no_follow(&daemon.paths.mcp_token).unwrap();
        fleet_core::win_fs::verify_private_handle(&handle, false).unwrap();
    }
    assert_ne!(
        token.trim(),
        std::fs::read_to_string(&daemon.paths.token).unwrap().trim()
    );

    // Authenticated: no token and a wrong token are refused; the right one
    // gets an MCP session.
    let init = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}"#;
    let (status, _) = http_post(addr, "/mcp", None, init).await;
    assert_eq!(status, 401);
    let (status, _) = http_post(addr, "/mcp", Some(&"0".repeat(64)), init).await;
    assert_eq!(status, 401);
    let (status, body) = http_post(addr, "/mcp", Some(&token), init).await;
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("fleet-mcp"), "{body}");

    assert!(matches!(
        call(&mut io, 2, RequestBody::Shutdown).await,
        ResponseBody::Ok
    ));
    assert!(daemon.wait_exit().await.success());
    assert!(!daemon.paths.mcp_token.exists(), "token removed at exit");
}

#[tokio::test]
async fn a_non_loopback_mcp_address_fails_startup_with_a_message() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        "[daemon.mcp_http]\nenabled = true\naddr = \"0.0.0.0:0\"\n",
    )
    .unwrap();
    let out = command(home.path()).output().await.expect("run fleetd");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("HTTP MCP"), "stderr: {stderr}");
    #[cfg(unix)]
    assert!(!Paths::new(home.path()).socket.exists());
    assert!(!Paths::new(home.path()).discovery.exists());
}

#[tokio::test]
async fn a_taken_mcp_port_degrades_instead_of_aborting_startup() {
    // Something else already listens where the endpoint wants to bind.
    let squatter = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = squatter.local_addr().unwrap();
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        format!("[daemon.mcp_http]\nenabled = true\naddr = \"{taken}\"\n"),
    )
    .unwrap();
    let mut daemon = Daemon::start(home.path()).await;

    // No token was published for an endpoint that is not listening.
    assert!(!daemon.paths.mcp_token.exists());
    let discovery = read_discovery(&daemon.paths);
    assert!(
        discovery["mcp_http"]["error"]
            .as_str()
            .is_some_and(|e| e.contains("HTTP MCP")),
        "{discovery}"
    );
    let mut io = daemon.connect().await;
    let ResponseBody::DaemonStatus(status) = call(&mut io, 1, RequestBody::DaemonStatus).await
    else {
        panic!("expected DaemonStatus");
    };
    let mcp = status.mcp_http.expect("the failure is reported");
    assert!(mcp.url.is_empty(), "{mcp:?}");
    assert!(
        mcp.error.as_deref().is_some_and(|e| e.contains("bind")),
        "{mcp:?}"
    );
    // The daemon itself is fine.
    assert!(matches!(
        call(&mut io, 2, RequestBody::Ping).await,
        ResponseBody::Pong
    ));
    assert!(matches!(
        call(&mut io, 3, RequestBody::Shutdown).await,
        ResponseBody::Ok
    ));
    assert!(daemon.wait_exit().await.success());
    drop(squatter);
}

#[tokio::test]
async fn startup_releases_orphan_recheck_notices() {
    use fleet_core::model::{HarnessKind, HarnessRef};
    use fleet_daemon::{DaemonConfig, DriverRegistry, ctx::RequestCtx, secrets::sealed::VaultKeys};
    use fleet_harness::fake::FakeDriver;
    use fleet_proc::{OrphanRecord, OrphanRegistry, Supervisor};
    use fleet_protocol::{CreateSession, TurnInput};
    use rusqlite::{Connection, OpenFlags, OptionalExtension as _};
    use serde_json::json;

    let short_home = || {
        #[cfg(unix)]
        {
            tempfile::Builder::new()
                .prefix("fl.")
                .tempdir_in("/tmp")
                .unwrap()
        }
        #[cfg(not(unix))]
        {
            tempfile::Builder::new().prefix("fl.").tempdir().unwrap()
        }
    };
    let source = short_home();
    let home = short_home();
    let source_paths = Paths::new(source.path());
    let paths = Paths::new(home.path());
    let seed = fleet_daemon::test_support::open(
        source_paths.clone(),
        DaemonConfig {
            vault_keys: VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(std::sync::Arc::new(FakeDriver::default())),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let agent = "fake:chunks=1";
    let track_prompt = r#"!ask [{"id":"gate","prompt":"Continue?","input":{"kind":"text"}}]"#;
    let root = seed
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                harness: HarnessRef {
                    kind: HarnessKind::Fake,
                    agent: Some(agent.into()),
                },
                #[cfg(windows)]
                cwd: Some(fleet_core::win_fs::canonicalize(source.path()).unwrap()),
                #[cfg(not(windows))]
                cwd: Some(source.path().canonicalize().unwrap()),
                initial_prompt: Some(TurnInput::text(format!(
                    "!tool fleet_delegate {}",
                    json!({"agent": agent, "description": "track", "prompt": track_prompt}),
                ))),
                worktree: None,
                model: None,
                reasoning_effort: None,
                speed: None,
                permission_mode: None,
                endpoint: None,
                title: None,
                no_endpoint: true,
                plugins: None,
                mcp_servers: None,
                disabled_skills: Vec::new(),
            },
        )
        .await
        .unwrap();

    let db =
        Connection::open_with_flags(&source_paths.db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut track = None;
    let root_id = root.id.as_bytes().as_slice();
    let parent_idle = |db: &Connection| {
        db.query_row(
            "SELECT state = 'idle' FROM sessions WHERE id = ?1",
            [root_id],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    wait_until("an idle parent and an executing delegate", || {
        track = db
            .query_row(
                "SELECT session_id FROM broker_delivery_turn_owners
                 WHERE parent_id = ?1 AND phase = 'running'",
                [root_id],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()
            .unwrap();
        track.is_some() && parent_idle(&db)
    })
    .await;
    let track = track.unwrap();
    db.execute("VACUUM INTO ?1", [paths.db.to_str().unwrap()])
        .unwrap();
    drop(db);
    seed.shutdown().await;

    #[cfg(unix)]
    let mut survivor = Command::new("cat")
        .process_group(0)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    #[cfg(windows)]
    let mut survivor = {
        let program = std::env::var_os("SystemRoot").map_or_else(
            || std::path::PathBuf::from(r"C:\Windows\System32\sort.exe"),
            |root| std::path::PathBuf::from(root).join(r"System32\sort.exe"),
        );
        Command::new(program)
            .creation_flags(0x0800_0000 | 0x0000_0200)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let pid = survivor.id().unwrap();
    let record = OrphanRecord::for_pid(pid, pid, "test transport");
    let transport = json!({"Process": {"pid": pid, "start_time": record.start_time.unwrap()}});
    let registry = OrphanRegistry::in_run_dir(&paths.run_dir).unwrap();
    registry.record(record);
    registry.flush().await;
    drop(registry);
    let db = Connection::open(&paths.db).unwrap();
    assert_eq!(db.execute(
        "UPDATE broker_delivery_owner_operations SET outcome = json_set(outcome, '$.transport', json(?1))
         WHERE session_id = ?2 AND kind = 'dispatch' AND substr(outcome, 1, 1) = '{'",
        rusqlite::params![transport.to_string(), track],
    ).unwrap(), 1);
    drop(db);

    std::fs::write(
        home.path().join("config.toml"),
        "[agents.build]\nenabled = false\n[daemon.limits]\nnotice_quiet = 0\nnotice_cap = 0\n[claude]\nenabled = false\n[codex]\nenabled = false\n",
    )
    .unwrap();
    let _daemon = Daemon::start_with(
        home.path(),
        command(home.path()).env("FLEET_VAULT_KEYS", "ephemeral"),
    )
    .await;
    let db = Connection::open_with_flags(paths.db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let report = || {
        db.query_row(
            "SELECT state, accepted_by IS NOT NULL FROM broker_delivery_generations WHERE child_id = ?1",
            [track.as_slice()],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
        )
        .unwrap()
    };
    wait_until("the parent to resume after restart", || parent_idle(&db)).await;
    assert_eq!(report(), ("active".into(), false));
    drop(survivor.stdin.take());
    assert!(survivor.wait().await.unwrap().success());
    let delivered = tokio::time::timeout(WAIT, async {
        while !report().1 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(
        report().0,
        "settled",
        "the orphan recheck settled the track"
    );
    delivered.expect("startup did not release the orphan recheck notice");
}

use ::fleet_test_tempdir as test_tempdir;
