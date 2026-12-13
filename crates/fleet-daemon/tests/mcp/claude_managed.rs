#![expect(clippy::unwrap_used, reason = "integration tests: setup must succeed")]

use std::time::Duration;
use std::{os::unix::fs::PermissionsExt as _, path::PathBuf, process::Command, sync::Arc};

use fleet_core::{
    SessionId, TurnId,
    endpoint::SecretRef,
    event::{EventKind, TurnInput},
    mcp_servers::{McpAuth, McpServerConfig, McpServerSource, McpServerTransport, SecretSlot},
    model::{HarnessKind, HarnessRef, SessionState},
    plugins::{PluginPatch, PluginSource, SkillRef},
};
use fleet_daemon::{
    DaemonConfig, DriverRegistry, Kernel, Paths,
    bus::{Delivery, Subscription},
    ctx::RequestCtx,
    plugins::SelectionChange,
};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::{
    event::{EventBody, SubscriptionFilter},
    page::PageRequest,
    request::CreateSession,
};
use serde_json::Value;

use super::wait::{turn_ended, wait_for};

const NAME: &str = "managed-test";
const VALUE: &str = "fixture-value";
const SOURCE: &str = "CLAUDE_FLEET_TEST_MCP_SOURCE";
const DEST: &str = "FLEET_TEST_MCP_VALUE";
const STDIO_NOTICE: &str = "The managed stdio MCP server is unavailable.";
const HTTP_NOTICE: &str = "Claude sessions do not use managed HTTP MCP servers.";
const PENDING_CODE: &str = "managed_mcp_selection_pending";
const PLUGIN: &str = "fleet-codeword";
const RESTART: &str =
    "Restart this Claude session to apply the configuration change before sending again.";

struct Rig {
    kernel: Arc<Kernel>,
    supervisor: Supervisor,
    root: tempfile::TempDir,
}

impl Rig {
    async fn new(live: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let executable = root.path().join("mcp-stdio");
        std::fs::write(&executable, include_bytes!("claude_managed_peer.py")).unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let supervisor = Supervisor::new();
        let mut config = ClaudeConfig::with_binary(&executable);
        if live {
            config.binary = "claude".into();
            config.extra_args = vec![
                "--print".into(),
                "--tools=Bash".into(),
                r#"--settings={"permissions":{"ask":["Bash","mcp__managed-test__check"]}}"#.into(),
                "--model=haiku".into(),
                "--effort=low".into(),
                "--max-turns=3".into(),
                "--max-budget-usd=0.10".into(),
                "--no-session-persistence".into(),
            ];
        }
        let drivers =
            DriverRegistry::new().with(Arc::new(ClaudeDriver::new(config, supervisor.clone())));
        let kernel = fleet_daemon::test_support::open(
            Paths::new(root.path().join("fleet")),
            DaemonConfig {
                delegation: false,
                ..DaemonConfig::default()
            },
            drivers,
            supervisor.clone(),
        )
        .await
        .unwrap();
        Self {
            kernel,
            supervisor,
            root,
        }
    }

    async fn put(&self, name: &str, transport: McpServerTransport, auth: McpAuth) {
        self.kernel
            .deps
            .mcp_servers
            .put(
                McpServerConfig {
                    name: name.parse().unwrap(),
                    description: None,
                    source: McpServerSource::User,
                    transport,
                    auth,
                },
                None,
            )
            .await
            .unwrap();
    }

    async fn stdio(&self, mode: &str, ambient: bool) {
        let path = self.root.path().join("value");
        std::fs::write(&path, VALUE).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        self.put(
            NAME,
            McpServerTransport::Stdio {
                command: self.root.path().join("mcp-stdio").to_str().unwrap().into(),
                args: vec![mode.into()],
                env: vec![(
                    DEST.into(),
                    SecretSlot::Ref(SecretRef(if ambient {
                        format!("env:{SOURCE}").into()
                    } else {
                        format!("file:{}", path.display()).into()
                    })),
                )],
            },
            McpAuth::None,
        )
        .await;
    }

    async fn open(&self, dir: &str, names: &[&str]) -> (SessionId, PathBuf) {
        self.open_with_plugins(dir, names, &[]).await
    }

    async fn open_with_plugins(
        &self,
        dir: &str,
        names: &[&str],
        plugins: &[&str],
    ) -> (SessionId, PathBuf) {
        let cwd = self.root.path().join(dir);
        std::fs::create_dir(&cwd).unwrap();
        let session = self
            .kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    harness: HarnessRef::new(HarnessKind::Claude),
                    cwd: Some(cwd.clone()),
                    mcp_servers: Some(names.iter().map(|name| (*name).into()).collect()),
                    plugins: Some(plugins.iter().map(|name| (*name).into()).collect()),
                    disabled_skills: vec![],
                    no_endpoint: true,
                    speed: None,
                    worktree: None,
                    model: None,
                    permission_mode: None,
                    endpoint: None,
                    title: None,
                    initial_prompt: None,
                    reasoning_effort: None,
                },
            )
            .await
            .unwrap();
        (session.id, cwd)
    }

    async fn turn(&self, session: SessionId, prompt: &str) {
        let turn = self
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), session, TurnInput::text(prompt))
            .await
            .unwrap();
        self.finish_turn(session, turn).await;
    }

    async fn finish_turn(&self, session: SessionId, turn: TurnId) {
        turn_ended(&self.kernel, session, turn).await;
        wait_for("idle", || async {
            let row = self.kernel.sessions.get(session).await.unwrap();
            (row.state == SessionState::Idle && row.last_turn.is_some_and(|end| end.turn == turn))
                .then_some(())
        })
        .await;
    }
}

fn observed(cwd: &std::path::Path, file: &str) -> Value {
    serde_json::from_slice(&std::fs::read(cwd.join(file)).unwrap()).unwrap()
}

fn with_source(test: &str, live: bool) -> bool {
    if std::env::var(SOURCE).as_deref() == Ok(VALUE)
        && (!live || std::env::var("CLAUDE_CODE_DISABLE_AUTO_MEMORY").as_deref() == Ok("1"))
    {
        return true;
    }
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["--exact", test]).env(SOURCE, VALUE);
    if live {
        command
            .arg("--ignored")
            .env("CLAUDE_CODE_DISABLE_AUTO_MEMORY", "1");
    }
    assert!(command.status().unwrap().success());
    false
}

#[tokio::test]
async fn claude_lists_and_calls_admitted_stdio() {
    if !with_source(
        "claude_managed::claude_lists_and_calls_admitted_stdio",
        false,
    ) {
        return;
    }
    let rig = Rig::new(false).await;
    rig.stdio("stdio", true).await;
    let (session, cwd) = rig.open("first", &[NAME]).await;
    rig.turn(session, "check").await;
    let launch = observed(&cwd, "launch");
    for field in ["registered", "result", "initialized_ack"] {
        assert_eq!(launch[field].as_bool(), Some(true), "{field}");
    }
    assert_eq!(observed(&cwd, "child")["ambient"].as_bool(), Some(false));
}

#[tokio::test]
async fn claude_launch_excludes_managed_values() {
    if !with_source(
        "claude_managed::claude_launch_excludes_managed_values",
        false,
    ) {
        return;
    }
    let rig = Rig::new(false).await;
    rig.stdio("stdio", true).await;
    let (session, cwd) = rig.open("first", &[NAME]).await;
    rig.turn(session, "check").await;
    let launch = observed(&cwd, "launch");
    assert_eq!(launch["ambient"].as_bool(), Some(false));
    assert!(launch["native"] == false && launch["assignments"] == false);
    assert!(launch["argv"] == false && launch["registration"] == false);
}

#[tokio::test]
async fn claude_admissions_isolate_and_close_stdio() {
    let rig = Rig::new(false).await;
    rig.stdio("slow-close", false).await;
    let (first, first_dir) = rig.open("first", &[NAME]).await;
    let (second, second_dir) = rig.open("second", &[NAME]).await;
    rig.turn(first, "check").await;
    rig.turn(second, "check").await;
    assert!(first_dir.join("child").is_file() && second_dir.join("child").is_file());
    let first_pid = observed(&first_dir, "child")["pid"].as_u64().unwrap();
    let second_pid = observed(&second_dir, "child")["pid"].as_u64().unwrap();
    let running = |pid| {
        rig.supervisor
            .children()
            .iter()
            .any(|child| u64::from(child.pid) == pid)
    };
    assert!(first_pid != second_pid && running(first_pid) && running(second_pid));
    rig.turn(first, "cancel").await;
    assert!(first_dir.join("cancelled").is_file());
    let cancellation = observed(&first_dir, "cancel");
    assert!(cancellation["barrier"] == true && cancellation["late"] == false);
    rig.kernel.sessions.stop(first).await.unwrap();
    assert!(
        !running(first_pid),
        "A successful session close confirms managed stdio exit."
    );
    assert!(first_dir.join("peer-closed").is_file());
    assert!(!first_dir.join("closed-call").exists() && running(second_pid));
    rig.turn(second, "after").await;
    let after = observed(&second_dir, "after");
    assert_eq!(after["result"].as_bool(), Some(true));
}

async fn start_background(rig: &Rig, session: SessionId) {
    rig.turn(session, "background").await;
    wait_for("background task", || async {
        (!rig
            .kernel
            .sessions
            .get(session)
            .await
            .unwrap()
            .background
            .is_empty())
        .then_some(())
    })
    .await;
}

fn pending_notices(sub: &mut Subscription, session: SessionId) -> usize {
    notices_matching(sub, session, |notice| notice.code == PENDING_CODE)
}

fn notices_matching(
    sub: &mut Subscription,
    session: SessionId,
    mut matches: impl FnMut(&fleet_core::event::Notice) -> bool,
) -> usize {
    use futures::FutureExt as _;

    let mut count = 0;
    while let Some(Some(Delivery::Event(entry))) = sub.next().now_or_never() {
        if let EventBody::Session { event, .. } = &*entry.body
            && event.session == session
            && matches!(&event.kind, EventKind::Notice { notice } if matches(notice))
        {
            count += 1;
        }
    }
    count
}

#[tokio::test]
async fn claude_accepts_prior_build_row_and_applies_selection_at_next_open() {
    let rig = Rig::new(false).await;
    rig.stdio("stdio", false).await;
    let cwd = rig.root.path().join("prior");
    std::fs::create_dir(&cwd).unwrap();
    let fixture: Value = serde_json::from_str(include_str!("claude_prior_session.json")).unwrap();
    let mut data = fixture["session"].clone();
    data["cwd"] = serde_json::to_value(&cwd).unwrap();
    let row: fleet_core::model::Session = serde_json::from_value(data.clone()).unwrap();
    let session = row.id;
    let connection = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
    connection.execute(
        "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at, tab_order, reopen_generation)
         VALUES (?1, ?1, 'claude', ?2, ?3, ?4, ?5, ?6, randomblob(16))",
        rusqlite::params![session.as_bytes(), fixture["state"].as_str().unwrap(), data.to_string(),
            row.created_at.as_millis(), row.last_active_at.as_millis(), row.tab_order],
    ).unwrap();
    connection.execute(
        "INSERT INTO plugin_selections (scope, scope_id, data, updated_at) VALUES ('session', ?1, ?2, ?3)",
        rusqlite::params![session.as_bytes(), fixture["selection"].to_string(), row.last_active_at.as_millis()],
    ).unwrap();
    drop(connection);

    start_background(&rig, session).await;
    assert_eq!(observed(&cwd, "launch")["result"], true);
    let sessions = &rig.kernel.sessions;
    let catalog = &rig.kernel.deps.mcp_servers;
    let original = catalog.get(&NAME.parse().unwrap()).await.unwrap();
    catalog
        .put(original.config, Some(original.revision))
        .await
        .unwrap();
    rig.turn(session, "after").await;
    assert_eq!(observed(&cwd, "after")["result"], true);
    let select = |enable| {
        SelectionChange::Patch(if enable {
            PluginPatch {
                enable_mcp: vec![NAME.into()],
                ..PluginPatch::default()
            }
        } else {
            PluginPatch {
                disable_mcp: vec![NAME.into()],
                ..PluginPatch::default()
            }
        })
    };
    sessions
        .change_plugins(session, select(false))
        .await
        .unwrap();
    rig.turn(session, "finish-background").await;
    assert!(sessions.plugins(session).await.unwrap().pending);
    assert_eq!(observed(&cwd, "launch")["registered"], true);
    sessions.park(session).await.unwrap();
    rig.turn(session, "after").await;
    assert_eq!(observed(&cwd, "launch")["registered"], false);
    assert!(!sessions.plugins(session).await.unwrap().pending);

    sessions
        .change_plugins(session, select(true))
        .await
        .unwrap();
    let before = sessions.get(session).await.unwrap().last_turn;
    rusqlite::Connection::open(&rig.kernel.deps.paths.db)
        .unwrap()
        .execute(
            "UPDATE plugin_selections SET data = json_set(data, '$.selection', 'unreadable')
         WHERE scope = 'session' AND scope_id = ?1",
            [session.as_bytes()],
        )
        .unwrap();
    let error = sessions
        .send_turn(
            &RequestCtx::internal(),
            session,
            TurnInput::text("must not dispatch"),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, fleet_protocol::error::ErrorCode::Conflict);
    assert_eq!(
        error.message,
        "Fleet could not determine the managed MCP selection for this Claude session."
    );
    assert_eq!(sessions.get(session).await.unwrap().last_turn, before);
}

#[tokio::test]
async fn claude_accepts_send_with_unchanged_managed_selection_and_background_work() {
    let rig = Rig::new(false).await;
    rig.stdio("stdio", false).await;
    let (session, cwd) = rig.open("background", &[NAME]).await;
    start_background(&rig, session).await;
    let sessions = &rig.kernel.sessions;
    let catalog = &rig.kernel.deps.mcp_servers;
    let initial = sessions.plugins(session).await.unwrap();
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    for _ in 0..2 {
        let entry = catalog.get(&NAME.parse().unwrap()).await.unwrap();
        catalog
            .put(entry.config, Some(entry.revision))
            .await
            .unwrap();
        let current = sessions.plugins(session).await.unwrap();
        assert_eq!(current.selection, initial.selection);
        assert!(current.pending);
        for _ in 0..2 {
            let turn = sessions
                .send_turn(&RequestCtx::internal(), session, TurnInput::text("after"))
                .await
                .unwrap_or_else(|error| {
                    panic!("send was refused: {:?}: {}", error.code, error.message)
                });
            rig.finish_turn(session, turn).await;
            assert_ne!(sessions.get(session).await.unwrap().background.len(), 0);
            assert_eq!(observed(&cwd, "after")["result"], true);
            assert!(!sessions.plugins(session).await.unwrap().pending);
        }
        assert_eq!(pending_notices(&mut sub, session), 0);
    }
}

async fn add_codeword_plugin(rig: &Rig) {
    rig.kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../fleet-plugins/tests/fixtures/codeword/claude"),
            root: None,
        })
        .await
        .unwrap();
}

async fn background_with_plugin(rig: &Rig) -> (SessionId, PathBuf) {
    add_codeword_plugin(rig).await;
    rig.stdio("stdio", false).await;
    let (session, cwd) = rig
        .open_with_plugins("background", &[NAME], &[PLUGIN])
        .await;
    start_background(rig, session).await;
    assert_eq!(observed(&cwd, "launch")["native"], true);
    (session, cwd)
}

async fn assert_restart_required(rig: &Rig, session: SessionId) {
    let error = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session, TurnInput::text("after"))
        .await
        .unwrap_err();
    assert_eq!(error.code, fleet_protocol::error::ErrorCode::Conflict);
    assert_eq!(error.message, RESTART);
}

async fn assert_http_plugin_change_requires_restart(query: &str, header: &str, duplicate: bool) {
    let rig = Rig::new(false).await;
    let path = rig.root.path().join("plugin");
    std::fs::create_dir_all(path.join(".claude-plugin")).unwrap();
    std::fs::write(
        path.join(".claude-plugin/plugin.json"),
        serde_json::json!({"name": PLUGIN}).to_string(),
    )
    .unwrap();
    let write_config = |query: &str, header: &str| {
        let mut config = serde_json::json!({"api.v1": {"type": "http",
            "url": format!("https://example.invalid/mcp?mode={query}"),
            "headers": {"X-Test": header}}});
        if duplicate {
            config["api_v1"] =
                serde_json::json!({"type": "http", "url": "https://example.invalid/shadow"});
        }
        std::fs::write(path.join(".mcp.json"), config.to_string()).unwrap();
    };
    write_config("old", "old");
    let catalog = &rig.kernel.deps.plugins;
    catalog
        .add(PluginSource::Path {
            path: path.clone(),
            root: None,
        })
        .await
        .unwrap();
    rig.stdio("stdio", false).await;
    let (session, _) = rig
        .open_with_plugins("background", &[NAME], &[PLUGIN])
        .await;
    start_background(&rig, session).await;
    let sessions = &rig.kernel.sessions;
    assert!(!sessions.plugins(session).await.unwrap().pending);
    write_config(query, header);
    let (update, change) = catalog.update(PLUGIN).await.unwrap();
    assert!(update.changed);
    sessions
        .plugins_catalog_changed(change.affected_sessions)
        .await;
    assert_restart_required(&rig, session).await;
}

#[tokio::test]
async fn claude_refuses_header_only_change_without_pending_managed_mcp() {
    assert_http_plugin_change_requires_restart("old", "new", false).await;
}

#[tokio::test]
async fn claude_refuses_query_only_change_without_pending_managed_mcp() {
    assert_http_plugin_change_requires_restart("new", "old", false).await;
}

#[tokio::test]
async fn claude_compares_the_first_normalized_mcp_name() {
    assert_http_plugin_change_requires_restart("old", "new", true).await;
}

#[tokio::test]
async fn claude_defers_added_plugin_mcp_while_busy() {
    let rig = Rig::new(false).await;
    add_codeword_plugin(&rig).await;
    rig.stdio("stdio", false).await;
    let (session, cwd) = rig.open("background", &[NAME]).await;
    start_background(&rig, session).await;
    let sessions = &rig.kernel.sessions;
    sessions
        .change_plugins(
            session,
            SelectionChange::Patch(PluginPatch {
                enable: vec![PLUGIN.into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    rig.turn(session, "after").await;
    assert!(sessions.plugins(session).await.unwrap().pending);
    assert_eq!(observed(&cwd, "after")["result"], true);
}

#[tokio::test]
async fn claude_reopens_when_an_idle_session_adds_managed_stdio() {
    let rig = Rig::new(false).await;
    rig.stdio("stdio", false).await;
    let (session, cwd) = rig.open("idle", &[]).await;
    rig.turn(session, "before").await;
    assert_eq!(observed(&cwd, "launch")["registered"], false);
    let sessions = &rig.kernel.sessions;
    sessions
        .change_plugins(
            session,
            SelectionChange::Patch(PluginPatch {
                enable_mcp: vec![NAME.into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    rig.turn(session, "after").await;
    assert_eq!(observed(&cwd, "launch")["registered"], true);
    assert!(!sessions.plugins(session).await.unwrap().pending);
}

mod scratch {
    use super::*;

    async fn busy_with_managed_addition() -> (Rig, SessionId, PathBuf, Subscription) {
        let rig = Rig::new(false).await;
        rig.stdio("stdio", false).await;
        let (session, cwd) = rig.open("background", &[NAME]).await;
        start_background(&rig, session).await;
        let original = rig
            .kernel
            .deps
            .mcp_servers
            .get(&NAME.parse().unwrap())
            .await
            .unwrap();
        rig.put("added", original.config.transport, McpAuth::None)
            .await;
        rig.kernel
            .sessions
            .change_plugins(
                session,
                SelectionChange::Patch(PluginPatch {
                    enable_mcp: vec!["added".into()],
                    ..PluginPatch::default()
                }),
            )
            .await
            .unwrap();
        let sub = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        (rig, session, cwd, sub)
    }

    #[tokio::test]
    async fn claude_keeps_an_unchanged_stdio_server_when_busy() {
        let (rig, session, cwd, _) = busy_with_managed_addition().await;
        rig.turn(session, "after").await;
        assert_eq!(
            observed(&cwd, "after")["result"].as_bool(),
            Some(true),
            "Adding a server must keep the original route available."
        );
    }

    #[tokio::test]
    async fn claude_checks_a_managed_removal_after_the_dispatch_pause() {
        let rig = Rig::new(false).await;
        rig.stdio("stdio", false).await;
        let (session, cwd) = rig.open("background", &[NAME]).await;
        start_background(&rig, session).await;
        let sessions = &rig.kernel.sessions;
        let (paused, release) = sessions.dispatch_pause().arm(session);
        let caller = RequestCtx::internal();
        let turn = sessions.send_turn(&caller, session, TurnInput::text("after"));
        let update = async {
            paused.await.unwrap();
            sessions
                .change_plugins(
                    session,
                    SelectionChange::Patch(PluginPatch {
                        disable_mcp: vec![NAME.into()],
                        ..PluginPatch::default()
                    }),
                )
                .await
                .unwrap();
            release.send(()).unwrap();
        };
        let joined = async { tokio::join!(turn, update) };
        let (turn, ()) = Box::pin(tokio::time::timeout(Duration::from_secs(10), joined))
            .await
            .unwrap();
        rig.finish_turn(session, turn.unwrap()).await;
        assert_ne!(
            observed(&cwd, "after")["result"].as_bool(),
            Some(true),
            "The removed route must be unavailable before dispatch."
        );
    }

    #[tokio::test]
    async fn claude_reports_one_deferral_for_a_managed_only_addition() {
        let (rig, session, _, mut sub) = busy_with_managed_addition().await;
        for _ in 0..2 {
            rig.turn(session, "after").await;
        }
        assert_eq!(
            notices_matching(&mut sub, session, |notice| notice.code
                == "plugins_deferred"),
            1,
            "Report exactly one deferral for this generation."
        );
    }

    #[tokio::test]
    async fn claude_keeps_the_idle_process_when_unused_http_exclusions_change() {
        let rig = Rig::new(false).await;
        let catalog = &rig.kernel.deps.mcp_servers;
        let transport = McpServerTransport::Http {
            url: "https://example.invalid/mcp".into(),
            headers: Vec::new(),
        };
        rig.put("http", transport, McpAuth::None).await;
        let (session, _) = rig.open("idle", &["http"]).await;
        rig.turn(session, "before").await;
        let started = rig.supervisor.spawned_total();
        let original = catalog.get(&"http".parse().unwrap()).await.unwrap();
        let mut config = original.config;
        let McpServerTransport::Http { headers, .. } = &mut config.transport else {
            unreachable!();
        };
        headers.push((
            "x-test".into(),
            SecretSlot::Ref(SecretRef("env:HOME".into())),
        ));
        catalog.put(config, Some(original.revision)).await.unwrap();
        let turn = rig
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), session, TurnInput::text("after"))
            .await
            .expect("An unused HTTP exclusion must not refuse a send.");
        rig.finish_turn(session, turn).await;
        assert_eq!(
            rig.supervisor.spawned_total(),
            started,
            "An unused HTTP exclusion must not replace the process."
        );
        assert!(
            !rig.kernel.sessions.plugins(session).await.unwrap().pending,
            "An unused HTTP exclusion must not leave the selection pending."
        );
    }

    #[tokio::test]
    async fn claude_checks_removed_plugin_mcp_after_an_unrelated_build_fails() {
        let rig = Rig::new(false).await;
        add_codeword_plugin(&rig).await;
        rig.stdio("stdio", false).await;
        let unrelated = rig.root.path().join("unrelated");
        std::fs::create_dir_all(unrelated.join(".claude-plugin")).unwrap();
        std::fs::write(
            unrelated.join(".claude-plugin/plugin.json"),
            r#"{"name":"unrelated"}"#,
        )
        .unwrap();
        rig.kernel
            .deps
            .plugins
            .add(PluginSource::Path {
                path: unrelated,
                root: None,
            })
            .await
            .unwrap();
        let (session, cwd) = rig
            .open_with_plugins("background", &[NAME], &[PLUGIN, "unrelated"])
            .await;
        start_background(&rig, session).await;
        assert_eq!(observed(&cwd, "launch")["native"], true);
        rig.kernel
            .sessions
            .change_plugins(
                session,
                SelectionChange::Patch(PluginPatch {
                    disable: vec![PLUGIN.into()],
                    ..PluginPatch::default()
                }),
            )
            .await
            .unwrap();
        rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap().execute(
            "UPDATE plugins SET data = json_set(data, '$.root', 'bad-fixture-root') WHERE name = 'unrelated'",
            [],
        ).unwrap();
        let error = rig
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), session, TurnInput::text("after"))
            .await
            .expect_err("A build failure must not hide a removed plugin server.");
        assert_eq!(error.code, fleet_protocol::error::ErrorCode::Conflict);
        assert_eq!(error.message, RESTART);
        assert!(!cwd.join("after").exists());
    }

    #[tokio::test]
    async fn claude_defers_without_repointing_the_running_plugin_link() {
        let rig = Rig::new(false).await;
        rig.stdio("stdio", false).await;
        let path = rig.root.path().join("plugin");
        std::fs::create_dir_all(path.join(".claude-plugin")).unwrap();
        std::fs::write(
            path.join(".claude-plugin/plugin.json"),
            r#"{"name":"fleet-codeword"}"#,
        )
        .unwrap();
        let catalog = &rig.kernel.deps.plugins;
        catalog
            .add(PluginSource::Path {
                path: path.clone(),
                root: None,
            })
            .await
            .unwrap();
        let (session, _) = rig
            .open_with_plugins("background", &[NAME], &[PLUGIN])
            .await;
        start_background(&rig, session).await;
        let store = catalog.store();
        let farms = std::fs::read_dir(store.base().join("live")).unwrap();
        let link = farms
            .flatten()
            .map(|farm| farm.path().join(PLUGIN))
            .find(|link| std::fs::read_link(link).is_ok())
            .unwrap();
        let before = std::fs::read_link(&link).unwrap();
        let pins = store.base().join("pins").join(before.file_name().unwrap());
        std::fs::write(
            path.join(".mcp.json"),
            r#"{"api":{"type":"http","url":"https://example.invalid/mcp"}}"#,
        )
        .unwrap();
        let skill = path.join("skills/added");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(
            skill.join("SKILL.md"),
            "---\nname: added\ndescription: Test skill\n---\nTest skill.\n",
        )
        .unwrap();
        let (update, change) = catalog.update(PLUGIN).await.unwrap();
        assert!(update.changed);
        let owner = format!("session:{session}:");
        let pin = std::fs::read_dir(&pins)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|entry| std::fs::read_to_string(entry).unwrap().starts_with(&owner))
            .unwrap();
        rig.kernel
            .sessions
            .plugins_catalog_changed(change.affected_sessions)
            .await;
        rig.turn(session, "after").await;
        assert_eq!(
            std::fs::read_link(&link).unwrap(),
            before,
            "A deferred update must keep the running plugin link."
        );
        assert!(
            pin.is_file(),
            "A deferred update must keep the session pin."
        );
    }
}

#[tokio::test]
async fn claude_detects_a_changed_stdio_value_at_the_same_revision() {
    let rig = Rig::new(false).await;
    rig.stdio("stdio", false).await;
    let (session, cwd) = rig.open("background", &[NAME]).await;
    start_background(&rig, session).await;
    std::fs::write(rig.root.path().join("value"), "new-fixture-value").unwrap();
    tokio::time::sleep(fleet_daemon::secrets::CACHE_TTL).await;
    let sessions = &rig.kernel.sessions;
    let plugins = &rig.kernel.deps.plugins;
    let mut record = plugins.session_selection(session).await.unwrap().unwrap();
    record.generation += 1;
    plugins
        .put_session_selection(session, record)
        .await
        .unwrap();
    sessions.plugins_catalog_changed(vec![session]).await;
    rig.turn(session, "after").await;
    assert_eq!(observed(&cwd, "after")["result"], false);
    assert!(sessions.plugins(session).await.unwrap().pending);
}

#[tokio::test]
async fn claude_defers_managed_change_when_plugin_build_fails() {
    let rig = Rig::new(false).await;
    let (session, cwd) = background_with_plugin(&rig).await;
    let sessions = &rig.kernel.sessions;
    sessions
        .change_plugins(
            session,
            SelectionChange::Patch(PluginPatch {
                disable_mcp: vec![NAME.into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap().execute(
        "UPDATE plugins SET data = json_set(data, '$.root', 'bad-fixture-root') WHERE name = ?1", [PLUGIN]
    ).unwrap();
    rig.turn(session, "after").await;
    assert!(sessions.plugins(session).await.unwrap().pending);
    assert!(cwd.join("after").is_file());
}

#[tokio::test]
async fn claude_refuses_send_with_removed_plugin_mcp_when_restart_is_blocked() {
    let rig = Rig::new(false).await;
    let (session, _) = background_with_plugin(&rig).await;
    rig.kernel
        .sessions
        .change_plugins(
            session,
            SelectionChange::Patch(PluginPatch {
                disable: vec![PLUGIN.into()],
                disable_mcp: vec![NAME.into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    assert_restart_required(&rig, session).await;
}

#[tokio::test]
async fn claude_keeps_managed_stdio_after_refusing_plugin_only_change() {
    let rig = Rig::new(false).await;
    let (session, cwd) = background_with_plugin(&rig).await;
    let sessions = &rig.kernel.sessions;
    sessions
        .change_plugins(
            session,
            SelectionChange::Patch(PluginPatch {
                disable: vec![PLUGIN.into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    assert_restart_required(&rig, session).await;
    let pid = observed(&cwd, "child")["pid"].as_u64().unwrap();
    assert!(
        rig.supervisor
            .children()
            .iter()
            .any(|child| u64::from(child.pid) == pid)
    );
    sessions
        .change_plugins(
            session,
            SelectionChange::Patch(PluginPatch {
                enable: vec![PLUGIN.into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    rig.turn(session, "after").await;
    assert_eq!(observed(&cwd, "after")["result"], true);
}

#[tokio::test]
async fn claude_does_not_reload_unchanged_plugins_twice_while_managed_mcp_is_pending() {
    let rig = Rig::new(false).await;
    let (session, cwd) = background_with_plugin(&rig).await;
    let sessions = &rig.kernel.sessions;
    sessions
        .change_plugins(
            session,
            SelectionChange::Patch(PluginPatch {
                disable_mcp: vec![NAME.into()],
                disable_skills: vec![SkillRef::new(PLUGIN, "codeword-alpha")],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    rig.turn(session, "after").await;
    assert!(cwd.join("skill-disabled").is_file());
    rig.turn(session, "after").await;
    assert_eq!(
        std::fs::read_to_string(cwd.join("plugin-reloads")).unwrap(),
        "1"
    );
    assert!(sessions.plugins(session).await.unwrap().pending);
}

#[tokio::test]
async fn claude_reloads_skills_while_managed_selection_is_pending() {
    let rig = Rig::new(false).await;
    let (session, cwd) = background_with_plugin(&rig).await;
    let sessions = &rig.kernel.sessions;
    for patch in [
        PluginPatch {
            disable_mcp: vec![NAME.into()],
            ..PluginPatch::default()
        },
        PluginPatch {
            disable_skills: vec![SkillRef::new(PLUGIN, "codeword-alpha")],
            ..PluginPatch::default()
        },
    ] {
        sessions
            .change_plugins(session, SelectionChange::Patch(patch))
            .await
            .unwrap();
        rig.turn(session, "after").await;
    }
    assert!(cwd.join("skill-disabled").is_file());
    assert!(sessions.plugins(session).await.unwrap().pending);
}

#[tokio::test]
async fn claude_reports_prepared_managed_generation_once() {
    let rig = Rig::new(false).await;
    rig.stdio("stdio", false).await;
    for name in ["http-first", "http-second"] {
        rig.put(
            name,
            McpServerTransport::Http {
                url: "https://example.invalid/mcp".into(),
                headers: Vec::new(),
            },
            McpAuth::None,
        )
        .await;
    }
    let (session, _) = rig
        .open("background", &[NAME, "http-first", "http-second"])
        .await;
    start_background(&rig, session).await;
    let sessions = &rig.kernel.sessions;
    sessions
        .change_plugins(
            session,
            SelectionChange::Patch(PluginPatch {
                disable_mcp: vec![NAME.into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    let plugins = &rig.kernel.deps.plugins;
    let mut record = plugins.session_selection(session).await.unwrap().unwrap();
    record.generation += 1;
    plugins
        .put_session_selection(session, record)
        .await
        .unwrap();
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    rig.turn(session, "after").await;
    sessions.plugins_catalog_changed(vec![session]).await;
    rig.turn(session, "after").await;
    let mut http = 0;
    assert_eq!(
        notices_matching(&mut sub, session, |notice| {
            http += usize::from(notice.message == HTTP_NOTICE);
            notice.code == PENDING_CODE
        }),
        1
    );
    assert_eq!(http, 1);
}

#[tokio::test]
async fn claude_defers_new_env_source_not_excluded_at_launch() {
    if !with_source(
        "claude_managed::claude_defers_new_env_source_not_excluded_at_launch",
        false,
    ) {
        return;
    }
    let rig = Rig::new(false).await;
    rig.stdio("stdio", false).await;
    let (session, cwd) = rig.open("background", &[NAME]).await;
    start_background(&rig, session).await;
    let catalog = &rig.kernel.deps.mcp_servers;
    let entry = catalog.get(&NAME.parse().unwrap()).await.unwrap();
    let mut config = entry.config;
    let McpServerTransport::Stdio { env, .. } = &mut config.transport else {
        unreachable!();
    };
    env[0].1 = SecretSlot::Ref(SecretRef(format!("env:{SOURCE}").into()));
    catalog.put(config, Some(entry.revision)).await.unwrap();
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    for _ in 0..2 {
        rig.turn(session, "after").await;
        assert_eq!(observed(&cwd, "after")["result"], true);
    }
    assert!(rig.kernel.sessions.plugins(session).await.unwrap().pending);
    assert_eq!(
        notices_matching(&mut sub, session, |notice| notice.code
            == "plugins_deferred"),
        1
    );
}

#[tokio::test]
async fn claude_revokes_managed_stdio_and_accepts_sends() {
    let rig = Rig::new(false).await;
    rig.stdio("stdio", false).await;
    let (session, cwd) = rig.open("background", &[NAME]).await;
    let sessions = &rig.kernel.sessions;
    start_background(&rig, session).await;
    for (index, enable) in [false, true].into_iter().enumerate() {
        let mut patch = PluginPatch::default();
        if enable {
            patch.enable_mcp.push(NAME.into());
        } else {
            patch.disable_mcp.push(NAME.into());
        }
        sessions
            .change_plugins(
                session,
                fleet_daemon::plugins::SelectionChange::Patch(patch),
            )
            .await
            .unwrap();
        rig.turn(session, "after").await;
        let probe = format!("stale-{index}");
        std::fs::write(cwd.join(&probe), "").unwrap();
        let evidence = format!("reply-{probe}");
        wait_for("rejected background call", || async {
            cwd.join(&evidence).is_file().then_some(())
        })
        .await;
        assert_eq!(
            observed(&cwd, &evidence)["error"],
            "The managed stdio MCP server is unavailable."
        );
        assert!(!cwd.join("stale-delivered").exists());
    }
}

#[tokio::test]
async fn claude_managed_diagnostics_use_fixed_text() {
    let logs = crate::logs();
    let rig = Rig::new(false).await;
    rig.stdio("unavailable", false).await;
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let (session, cwd) = rig.open("first", &[NAME]).await;
    rig.turn(session, "check").await;
    let result = rig
        .kernel
        .sessions
        .transcript(session, PageRequest::default())
        .await
        .unwrap();
    assert!(!format!("{result:?}").contains(VALUE));
    wait_for("mcp_server_skipped", async || {
        has_notice(&mut sub, session, STDIO_NOTICE).then_some(())
    })
    .await;
    let pid = observed(&cwd, "child")["pid"].as_u64().unwrap();
    wait_for("mcp-stdio", async || {
        (!rig
            .supervisor
            .children()
            .iter()
            .any(|child| u64::from(child.pid) == pid))
        .then_some(())
    })
    .await;
    assert!(
        !logs
            .0
            .lock()
            .windows(VALUE.len())
            .any(|bytes| bytes == VALUE.as_bytes())
    );
    for suffix in ["db", "db-wal"] {
        let db = rig.kernel.deps.paths.db.with_extension(suffix);
        assert!(
            !std::fs::read(db)
                .unwrap_or_default()
                .windows(VALUE.len())
                .any(|bytes| bytes == VALUE.as_bytes())
        );
    }
    assert!(cwd.join("child").exists());
    assert_eq!(observed(&cwd, "launch")["native"].as_bool(), Some(false));
}

fn has_notice(sub: &mut fleet_daemon::bus::Subscription, session: SessionId, text: &str) -> bool {
    use futures::FutureExt as _;
    let mut found = false;
    while let Some(Some(delivery)) = sub.next().now_or_never() {
        let Delivery::Event(entry) = delivery else {
            continue;
        };
        if let EventBody::Session { event, .. } = &*entry.body
            && event.session == session
        {
            assert!(!format!("{event:?}").contains(VALUE));
            if let EventKind::Notice { notice } = &event.kind {
                found |= notice.code == "mcp_server_skipped" && notice.message == text;
            }
        }
    }
    found
}

#[tokio::test]
async fn claude_managed_http_stays_unavailable() {
    let rig = Rig::new(false).await;
    let _stub = super::oauth_injection::signed_in_claude_http(&rig.kernel, &rig.root).await;
    let path = rig.root.path().join("value");
    std::fs::write(&path, VALUE).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let slot = || SecretSlot::Ref(SecretRef(format!("file:{}", path.display()).into()));
    for (name, auth) in [
        ("static", McpAuth::None),
        ("bearer", McpAuth::Bearer { secret: slot() }),
    ] {
        rig.put(
            name,
            McpServerTransport::Http {
                url: "https://example.test/mcp".into(),
                headers: vec![("x-test".into(), slot())],
            },
            auth,
        )
        .await;
    }
    let before = rig.kernel.deps.endpoints.route_counters();
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let (session, cwd) = rig.open("first", &["static", "bearer", "docs"]).await;
    rig.turn(session, "check").await;
    assert_eq!(observed(&cwd, "launch")["native"].as_bool(), Some(false));
    assert!(has_notice(&mut sub, session, HTTP_NOTICE));
    for enable in [false, true] {
        let names = vec!["static".into(), "bearer".into(), "docs".into()];
        let patch = if enable {
            PluginPatch {
                enable_mcp: names,
                ..PluginPatch::default()
            }
        } else {
            PluginPatch {
                disable_mcp: names,
                ..PluginPatch::default()
            }
        };
        rig.kernel
            .sessions
            .change_plugins(
                session,
                fleet_daemon::plugins::SelectionChange::Patch(patch),
            )
            .await
            .unwrap();
        rig.turn(session, "check").await;
    }
    assert!(has_notice(&mut sub, session, HTTP_NOTICE));
    assert!(observed(&cwd, "launch")["native"] == false && observed(&cwd, "launch")["sdk"] == 0);
    assert_eq!(rig.kernel.deps.endpoints.route_counters(), before);
    assert_eq!(
        rig.kernel
            .sessions
            .plugins(session)
            .await
            .unwrap()
            .selection
            .mcp_servers
            .len(),
        3
    );
}

#[cfg(feature = "live")]
fn native_signed_in(stdout: &[u8]) -> bool {
    serde_json::from_slice::<Value>(stdout).is_ok_and(|status| status["authMethod"] == "claude.ai")
}

#[cfg(feature = "live")]
#[test]
fn native_sign_in_requires_claude_account() {
    assert!(native_signed_in(br#"{"authMethod":"claude.ai"}"#));
    assert!(!native_signed_in(br#"{"authMethod":"api_key"}"#));
    assert!(!native_signed_in(b"not JSON"));
}

#[cfg(feature = "live")]
#[tokio::test]
#[ignore = "Runs Claude only when FLEET_LIVE_TESTS=1."]
async fn claude_runs_managed_stdio_with_scoped_environment() {
    use fleet_core::event::{ApprovalSubject, Decision, DecisionEffect, ItemBody, TurnOutcome};
    const BASH: &str = r#"printf 'present=%d\n' "0${CLAUDE_FLEET_TEST_MCP_SOURCE+1}""#;

    if std::env::var_os("CI").is_some() || std::env::var("FLEET_LIVE_TESTS").as_deref() != Ok("1") {
        return;
    }
    if !with_source(
        "claude_managed::claude_runs_managed_stdio_with_scoped_environment",
        true,
    ) {
        return;
    }
    let native_sign_in = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::process::Command::new("claude")
            .args(["auth", "status"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()?
            .wait_with_output()
            .await
    })
    .await
    .ok()
    .and_then(Result::ok)
    .is_some_and(|output| output.status.success() && native_signed_in(&output.stdout));
    eprintln!("native_sign_in={native_sign_in}");
    assert!(native_sign_in);
    let rig = Rig::new(true).await;
    rig.stdio("stdio", true).await;
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let (session, _) = rig.open("first", &[NAME]).await;
    let prompt = format!(
        "Use Bash to run exactly this command: {BASH}\nThen call mcp__managed-test__check with no arguments."
    );
    let turn = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session, TurnInput::text(prompt))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(240), async {
        let mut failure_code = "claude_result_failed".into();
        loop {
            let Delivery::Event(entry) = sub.next().await.unwrap() else { continue };
            let EventBody::Session { event, .. } = &*entry.body else { continue };
            if event.session != session { continue; }
            match &event.kind {
                EventKind::ApprovalRequested { request } => {
                    let allow = matches!(&request.subject, ApprovalSubject::Tool { name, input, .. }
                        if (name == "Bash" && input["command"] == BASH)
                            || (name == "mcp__managed-test__check" && input == &serde_json::json!({})));
                    let effect = if allow { DecisionEffect::AllowOnce } else { DecisionEffect::DenyOnce };
                    let option = request.options.iter().find(|option| option.effect == effect).unwrap();
                    rig.kernel.sessions.respond(session, request.id, Decision::Selected {
                        option: option.id.clone(), effect, message: None,
                    }).await.unwrap();
                }
                EventKind::Notice { notice } if matches!(notice.code.as_str(),
                    "claude_http_400" | "claude_http_401" | "claude_http_403" | "claude_http_429"
                    | "claude_http_5xx" | "claude_api_error" | "claude_model_error" | "claude_result_failed"
                ) => failure_code = notice.code.clone(),
                EventKind::TurnEnded { turn: ended, outcome, .. } if *ended == turn => {
                    if matches!(outcome, TurnOutcome::Failed { .. }) {
                        let label = format!("claude:{session}");
                        let alive = rig.supervisor.children().iter().any(|child| child.label == label);
                        let alive = if alive { "yes" } else { "no" };
                        panic!("kind=Failed code={failure_code} child_alive={alive} exit_status=not_available");
                    }
                    break;
                }
                _ => {}
            }
        }
    }).await.unwrap();
    turn_ended(&rig.kernel, session, turn).await;
    let items = rig
        .kernel
        .sessions
        .transcript(session, PageRequest::default())
        .await
        .unwrap()
        .items;
    let bash_result = items.iter().find_map(|item| match &item.body {
        ItemBody::ToolCall(call) if call.name == "Bash" && call.input["command"] == BASH => {
            call.output.as_deref().map(str::trim)
        }
        _ => None,
    });
    assert!(items.iter().any(|item| matches!(&item.body, ItemBody::ToolCall(call)
        if call.name == "mcp__managed-test__check" && call.output.as_deref().map(str::trim) == Some("true"))));
    assert!(matches!(bash_result, Some("present=0")));
}
