//! Pure planning tests: spawn profile, thread parameters, tool projection.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use fleet_core::SessionId;
use fleet_core::endpoint::{EndpointApi, EndpointCompat};
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode};
use fleet_harness::EnvInherit;
use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, Secret};
use fleet_harness::tools::{InjectedTools, McpHttpRoute, ToolDef, ToolHost, ToolOutput};
use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;
use crate::protocol::requests::{ApprovalPolicy, SandboxMode};

fn spec() -> SessionSpec {
    SessionSpec::new(SessionId::new(), HarnessKind::Codex, "/work/tree".into())
}

#[cfg(unix)]
mod patch_shim {
    use super::*;
    use pretty_assertions::assert_eq;
    use std::os::unix::ffi::OsStringExt as _;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::path::{Path, PathBuf};
    use std::{env, fs};

    const PATH_KEY: &str = "shell_environment_policy.set.PATH";

    fn config(root: &Path) -> CodexConfig {
        CodexConfig {
            binary: "/bin/sh".into(),
            patch_bin: Some(root.to_owned()),
            ..CodexConfig::default()
        }
    }

    fn session_with_path(path: &str) -> SessionSpec {
        let mut session = spec();
        session.env.push(("PATH".into(), Some(path.into())));
        session
    }

    fn process_path(profile: &SpawnProfile) -> Vec<PathBuf> {
        let path = profile
            .env()
            .iter()
            .find(|(name, _)| name == "PATH")
            .unwrap();
        env::split_paths(path.1.as_ref().unwrap()).collect()
    }

    #[test]
    fn patch_shim_keeps_fallbacks_in_ordinary_shells() {
        const FIXTURE: &str = "FLEET_CODEX_SHIM_PATH_FIXTURE";
        if env::var_os(FIXTURE).is_none() {
            let output = std::process::Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "driver::tests::patch_shim::patch_shim_keeps_fallbacks_in_ordinary_shells",
                ])
                .env_clear()
                .env(FIXTURE, "1")
                .env("PATH", "/fixture/bin")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let plan = plan_open(&config(temp.path()), &spec()).unwrap();
        let paths = process_path(&plan.profile);
        assert!(paths[0].starts_with(temp.path()) && paths[0].join("apply_patch").is_file());
        assert_eq!(
            paths[1..],
            ["/fixture/bin", "/opt/homebrew/bin", "/usr/local/bin"].map(Path::new),
            "inherited process PATH must keep the fixed fallback directories"
        );
        let expected = env::join_paths(&paths).unwrap();
        assert!(
            plan.config.0.get(PATH_KEY).and_then(Value::as_str) == expected.to_str(),
            "ordinary Codex shell PATH must include the shim and ordered fallbacks"
        );
        for policy in [json!({"inherit": "none"}), json!({"exclude": ["PATH"]})] {
            let mut cfg = config(temp.path());
            cfg.extra_thread_config
                .push(("shell_environment_policy".into(), policy.clone()));
            let plan = plan_open(&cfg, &session_with_path("/fixture/bin")).unwrap();
            assert!(
                !plan.config.0.contains_key(PATH_KEY),
                "fallback must not set the shell PATH"
            );
            assert_eq!(plan.config.0.get("shell_environment_policy"), Some(&policy));
            assert!(!plan.config.0.contains_key("allow_login_shell"));
            let paths = process_path(&plan.profile);
            assert!(paths[0].starts_with(temp.path()) && paths[0].join("apply_patch").is_file());
            assert_eq!(
                paths[1..],
                ["/fixture/bin", "/opt/homebrew/bin", "/usr/local/bin"].map(Path::new)
            );
        }
        let mut session = spec();
        session.env.push(("PATH".into(), None));
        let plan = plan_open(&config(temp.path()), &session).unwrap();
        assert!(
            plan.profile
                .env()
                .iter()
                .any(|(name, value)| name == "PATH" && value.is_none())
        );
        assert!(!plan.config.0.contains_key(PATH_KEY));
    }

    #[test]
    fn patch_shim_rejects_non_utf8_path() {
        const FIXTURE: &str = "FLEET_CODEX_INVALID_PATH_FIXTURE";
        if env::var_os(FIXTURE).is_none() {
            let output = std::process::Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "driver::tests::patch_shim::patch_shim_rejects_non_utf8_path",
                ])
                .env_clear()
                .env(FIXTURE, "1")
                .env(
                    "PATH",
                    std::ffi::OsString::from_vec(b"/fixture/\xff".to_vec()),
                )
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        assert!(
            matches!(plan_open(&config(temp.path()), &spec()),
                     Err(HarnessError::Unavailable(message)) if message == "invalid Codex PATH"),
            "patch shim must reject a non-UTF-8 PATH"
        );
    }

    #[tokio::test]
    async fn patch_shim_pool_separates_distinct_targets() {
        let temp = tempfile::tempdir().unwrap();
        let first_cfg = config(temp.path());
        let second_cfg = CodexConfig {
            binary: "/bin/cat".into(),
            ..first_cfg.clone()
        };
        let session = session_with_path("/fixture/bin");
        let first = plan_open(&first_cfg, &session).unwrap().profile;
        let second = plan_open(&second_cfg, &session).unwrap().profile;
        let first_path = process_path(&first);
        let second_path = process_path(&second);
        assert!(
            first_path[0] != second_path[0],
            "pooled targets must have distinct shim directories on process PATH"
        );
        let driver = CodexDriver::with_connector(
            first_cfg,
            Arc::new(crate::pool::tests::FakeConnector::default()),
        );
        let first_lease = driver.pool.acquire(&first).await.unwrap();
        let same_lease = driver.pool.acquire(&first).await.unwrap();
        assert_eq!(driver.pool.stats().spawned_total, 1);
        let second_lease = driver.pool.acquire(&second).await.unwrap();
        assert_eq!(driver.pool.stats().spawned_total, 2);
        drop((first_lease, same_lease, second_lease));
        driver.pool.shutdown().await;
    }

    #[test]
    fn codex_install_check_follows_the_configured_search_path() {
        let temp = tempfile::tempdir().unwrap();
        let dirs = [temp.path().join("a"), temp.path().join("b")];
        for dir in &dirs {
            fs::create_dir(dir).unwrap();
            fs::copy("/bin/sh", dir.join("codex")).unwrap();
        }
        let mut cfg = config(temp.path());
        cfg.binary = "codex".into();
        let search = env::join_paths(&dirs).unwrap().into_string().unwrap();
        let plan = plan_open(&cfg, &session_with_path(&search)).unwrap();
        let key = plan.profile.with_install_key();
        assert!(!plan.configured.install_moved(&key));
        fs::rename(dirs[0].join("codex"), temp.path().join("gone")).unwrap();
        let moved = plan.configured.install_moved(&key);
        assert!(moved, "the configured search now finds b/codex");
    }

    #[test]
    fn patch_shim_reuses_matching_file() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("run/codex-bin");
        let target = "/bin/sh";
        let dir = publish_patch_shim(&root, target).unwrap();
        let modes = || [&root, &dir].map(|path| path.metadata().unwrap().mode() & 0o7777);
        assert_eq!(modes(), [0o700; 2], "shim directory modes");
        let shim = dir.join("apply_patch");
        let first = fs::File::open(&shim).unwrap();
        let expected = fs::read(&shim).unwrap();
        for path in [&root, &dir] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        publish_patch_shim(&root, target).unwrap();
        assert_eq!(modes(), [0o700; 2], "reused shim directory modes");
        assert_eq!(
            first.metadata().unwrap().ino(),
            shim.metadata().unwrap().ino(),
            "equal shim was replaced"
        );
        fs::write(&shim, b"different").unwrap();
        publish_patch_shim(&root, target).unwrap();
        assert_eq!(fs::read(&shim).unwrap(), expected);
        fs::set_permissions(&shim, fs::Permissions::from_mode(0o755)).unwrap();
        publish_patch_shim(&root, target).unwrap();
        assert_eq!(shim.metadata().unwrap().mode() & 0o777, 0o700);
    }

    #[test]
    fn patch_shim_refuses_symlinked_target_directory() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("codex-bin");
        let target = "/bin/sh";
        let dir = publish_patch_shim(&root, target).unwrap();
        let outside = temp.path().join("outside");
        fs::rename(&dir, &outside).unwrap();
        fs::set_permissions(&outside, fs::Permissions::from_mode(0o755)).unwrap();
        std::os::unix::fs::symlink(&outside, &dir).unwrap();

        let result = publish_patch_shim(&root, target);
        assert_eq!(outside.metadata().unwrap().mode() & 0o7777, 0o755);
        assert!(result.is_err(), "the shim accepted a symlinked directory");
    }
}

fn endpoint(base_url: &str, secret: &str) -> ResolvedEndpoint {
    ResolvedEndpoint {
        name: "proxy".into(),
        api: EndpointApi::OpenAiResponses,
        base_url: base_url.to_owned(),
        auth: ResolvedAuth::Bearer(Secret::new(secret)),
        headers: BTreeMap::new(),
        compat: EndpointCompat::default(),
        model_override: None,
    }
}

#[tokio::test]
async fn open_reads_gateway_policy_after_the_thread_wait() {
    const NAME: &str = "OPENAI_FLEET_TEST_LATE_POLICY";
    #[derive(Default)]
    struct CheckPolicy {
        warm: crate::pool::tests::FakeConnector,
        attempts: parking_lot::Mutex<Vec<bool>>,
    }

    #[async_trait]
    impl Connector for CheckPolicy {
        async fn connect(
            &self,
            profile: &SpawnProfile,
        ) -> Result<crate::process::Process, CodexError> {
            let removed = profile
                .env()
                .iter()
                .any(|(name, value)| name == NAME && value.is_none());
            self.attempts.lock().push(removed);
            if removed {
                Err(CodexError::Launch {
                    program: "fake-app-server".into(),
                    message: "replacement profile checked".into(),
                })
            } else {
                self.warm.connect(profile).await
            }
        }
    }

    let connector = Arc::new(CheckPolicy::default());
    let driver = CodexDriver::with_connector(
        CodexConfig {
            extra_env: vec![(NAME.into(), Some("obvious-fake-value".into()))],
            ..CodexConfig::default()
        },
        connector.clone(),
    );
    let names = GatewayEnvNames::default();
    driver.set_gateway_env_names(Arc::clone(&names)).unwrap();
    let mut session = spec();
    session.resume = Some(NativeRef {
        id: Some("th-1".into()),
        extra: Value::Null,
    });
    let profile = plan_open(&driver.cfg, &session).unwrap().profile;
    let warm = driver.pool.acquire(&profile).await.unwrap();
    drop(warm);
    let reused = driver.pool.acquire(&profile).await.unwrap();
    drop(reused);
    assert_eq!(connector.attempts.lock().as_slice(), [false]);
    let lock = driver
        .pool
        .lock_thread("th-1", Duration::from_secs(1))
        .await
        .unwrap();
    let (sink, _stream) = fleet_harness::sink::channel(1);
    let open = driver.open(session, sink);
    tokio::pin!(open);
    assert!(futures::poll!(&mut open).is_pending());
    names.write().insert(NAME.into());
    drop(lock);
    let outcome = tokio::time::timeout(Duration::from_secs(1), open).await;
    driver.pool.shutdown().await;
    assert_eq!(connector.attempts.lock().as_slice(), [false, true]);
    assert!(matches!(outcome, Ok(Err(HarnessError::Launch { .. }))));
}

#[tokio::test(start_paused = true)]
async fn fork_discard_checks_admission_before_starting_codex() {
    let driver = CodexDriver::with_connector(
        CodexConfig::default(),
        Arc::new(crate::pool::tests::FakeConnector::default()),
    );
    let spec = spec();
    let now = fleet_core::Timestamp::now();
    let source = serde_json::from_value(json!({
        "id": spec.session, "root": spec.session, "depth": 0, "cwd": spec.cwd,
        "harness": spec.harness, "permission_mode": spec.permission_mode,
        "title": "Synthetic source", "state": { "state": "parked" }, "native": {},
        "created_at": now, "last_active_at": now,
    }))
    .unwrap();
    let child = NativeRef {
        id: Some("fork-child".into()),
        ..NativeRef::default()
    };
    let result = driver
        .discard_fork(
            &source,
            &child,
            fleet_harness::spi::ForkLaunch {
                endpoint: None,
                env: &[],
                env_inherit: &EnvInherit::default(),
                check_open: Some(Arc::new(|| {
                    Err(HarnessError::Unavailable("build check refused".into()))
                })),
            },
        )
        .await;
    driver.shutdown().await;
    assert!(
        matches!(result, Err(HarnessError::Unavailable(reason)) if reason == "build check refused")
    );
    assert_eq!(driver.pool.stats().spawned_total, 0);
}

struct Host;

#[async_trait]
impl ToolHost for Host {
    fn tools(&self) -> Vec<ToolDef> {
        vec![ToolDef {
            name: "fleet_delegate".into(),
            description: "Start a child".to_owned(),
            input_schema: json!({"type": "object", "properties": {"prompt": {"type": "string"}}}),
        }]
    }
    async fn call(
        &self,
        _ctx: fleet_harness::ToolCallCtx,
        _name: &str,
        _args: serde_json::Value,
    ) -> ToolOutput {
        ToolOutput::ok("ok")
    }
}

fn tools(http: bool) -> InjectedTools {
    InjectedTools {
        host: Arc::new(Host),
        http: http.then(|| McpHttpRoute {
            url: "http://127.0.0.1:9/mcp".to_owned(),
            bearer: "route-token".to_owned(),
        }),
    }
}

#[test]
fn defaults_disable_ambient_mcp_and_map_the_permission_mode() {
    let cfg = CodexConfig::default();
    let mut s = spec();
    s.model = Some("gpt-test".into());
    s.system_prompt_append = Some("Be terse.".to_owned());
    for (mode, approval, sandbox) in [
        (
            PermissionMode::Ask,
            ApprovalPolicy::Untrusted,
            SandboxMode::ReadOnly,
        ),
        (
            PermissionMode::AcceptEdits,
            ApprovalPolicy::OnRequest,
            SandboxMode::WorkspaceWrite,
        ),
        (
            PermissionMode::Plan,
            ApprovalPolicy::Never,
            SandboxMode::ReadOnly,
        ),
        (
            PermissionMode::FullAccess,
            ApprovalPolicy::Never,
            SandboxMode::DangerFullAccess,
        ),
    ] {
        s.permission_mode = mode;
        let plan = plan_open(&cfg, &s).unwrap();
        assert_eq!(
            (plan.policy.approval, plan.policy.sandbox),
            (approval, sandbox),
            "{mode:?}"
        );
    }
    let plan = plan_open(&cfg, &s).unwrap();
    assert_eq!(plan.kind, OpenKind::Start);
    assert_eq!(plan.cwd, "/work/tree");
    assert_eq!(plan.model.as_deref(), Some("gpt-test"));
    assert_eq!(plan.developer_instructions.as_deref(), Some("Be terse."));
    assert_eq!(plan.config.0["features.plugins"], false);
    assert_eq!(plan.config.0["features.apps"], false);
    let profile = &plan.profile;
    assert_eq!(profile.config_overrides().len(), 0);
    assert_eq!(profile.binary(), "codex");
}

#[test]
fn guarded_threads_request_the_prepared_shell_path() {
    let mut spec = spec();
    spec.env = vec![
        ("FERRIC_HOME".into(), Some("/ferric".into())),
        ("PATH".into(), Some("/ferric/bin:/bin".into())),
        ("CARGO_BUILD_JOBS".into(), Some("6".into())),
    ];
    let plan = plan_open(&CodexConfig::default(), &spec).unwrap();
    assert_eq!(plan.config.0["allow_login_shell"], false);
    let expected = if cfg!(unix) {
        "/ferric/bin:/bin:/opt/homebrew/bin:/usr/local/bin"
    } else {
        "/ferric/bin:/bin"
    };
    assert!(
        plan.config.0["shell_environment_policy.set.PATH"] == expected,
        "guarded Codex shell PATH must keep the Ferric prefix and append fallbacks"
    );
    assert_eq!(
        plan.config.0["shell_environment_policy.set.CARGO_BUILD_JOBS"],
        "6"
    );
}

#[test]
fn ambient_mcp_stays_enabled_when_configured_off() {
    let cfg = CodexConfig {
        disable_ambient_mcp: false,
        ..CodexConfig::default()
    };
    let mut session = spec();
    session.env.push(("PATH".into(), None));
    let plan = plan_open(&cfg, &session).unwrap();
    assert!(!plan.config.0.contains_key("features.apps"));
    assert!(!plan.config.0.contains_key("features.plugins"));
}

#[test]
fn extra_overrides_env_and_thread_config_land_in_the_right_place() {
    let cfg = CodexConfig {
        binary: "/opt/codex".into(),
        extra_config_overrides: vec![("analytics.enabled".to_owned(), "false".to_owned())],
        extra_env: vec![
            ("CODEX_HOME".to_owned(), Some("/fleet/codex".to_owned())),
            ("FLEET_BUILD_SLOT_CONFIG".to_owned(), Some("old".to_owned())),
        ],
        extra_thread_config: vec![("project_doc_max_bytes".to_owned(), json!(131_072))],
        ..CodexConfig::default()
    };
    let mut s = spec();
    s.env = vec![
        ("HTTPS_PROXY".to_owned(), None),
        (
            "FLEET_BUILD_SLOT_SESSION".to_owned(),
            Some("old".to_owned()),
        ),
    ];
    let plan = plan_open(&cfg, &s).unwrap();
    let profile = &plan.profile;
    assert_eq!(
        profile.config_overrides(),
        [("analytics.enabled".to_owned(), "false".to_owned())]
    );
    assert_eq!(
        profile.env(),
        [
            ("CODEX_HOME".to_owned(), Some("/fleet/codex".to_owned())),
            ("FLEET_BUILD_SLOT_CONFIG".to_owned(), None),
            ("FLEET_BUILD_SLOT_SESSION".to_owned(), None),
            ("FLEET_SESSION_ID".to_owned(), None),
            ("HTTPS_PROXY".to_owned(), None)
        ]
    );
    assert_eq!(profile.binary(), "/opt/codex");
    assert_eq!(plan.config.0["project_doc_max_bytes"], 131_072);
}

#[test]
fn thread_scoped_endpoint_keeps_one_process_profile_for_every_endpoint() {
    let cfg = CodexConfig::default();
    let mut a = spec();
    a.endpoint = Some(endpoint("http://127.0.0.1:1/r/a", "tok-a"));
    let mut b = spec();
    b.endpoint = Some(endpoint("http://127.0.0.1:1/r/b", "tok-b"));
    let plain = spec();
    let (pa, pb, pp) = (
        plan_open(&cfg, &a).unwrap(),
        plan_open(&cfg, &b).unwrap(),
        plan_open(&cfg, &plain).unwrap(),
    );
    assert_eq!(pa.profile, pb.profile);
    assert_eq!(pa.profile, pp.profile);

    let c = &pa.config.0;
    assert_eq!(c["model_provider"], "fleet_endpoint");
    assert_eq!(
        c["model_providers.fleet_endpoint.base_url"],
        "http://127.0.0.1:1/r/a"
    );
    assert_eq!(c["model_providers.fleet_endpoint.wire_api"], "responses");
    assert_eq!(
        c["model_providers.fleet_endpoint.requires_openai_auth"],
        false
    );
    // The credential rides in this thread's bearer header, not in env or argv.
    assert_eq!(
        c["model_providers.fleet_endpoint.http_headers.Authorization"],
        "Bearer tok-a"
    );
    assert!(!c.contains_key("model_providers.fleet_endpoint.env_key"));
    assert_eq!(pa.profile.env(), [("FLEET_SESSION_ID".to_owned(), None)]);
    assert_eq!(
        c["model_providers.fleet_endpoint.http_headers.X-Session-ID"],
        fleet_harness::endpoint::opaque_session_id(a.session).as_str()
    );
    assert!(
        !format!("{:?}", pa.config).contains("tok-a"),
        "debug must not leak the secret"
    );
}

#[test]
fn thread_scoped_endpoint_model_override_replaces_the_session_model() {
    let mut s = spec();
    s.model = Some("gpt-original".into());
    let mut ep = endpoint("http://127.0.0.1:1", "t");
    ep.model_override = Some("gpt-remapped".into());
    s.endpoint = Some(ep);
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert_eq!(plan.model.as_deref(), Some("gpt-remapped"));
    assert!(!plan.config.0.contains_key("model"));
}

#[test]
fn process_scoped_endpoint_splits_the_pool_by_endpoint() {
    let cfg = CodexConfig {
        endpoint_scope: EndpointScope::Process,
        ..CodexConfig::default()
    };
    let mut a = spec();
    a.endpoint = Some(endpoint("http://127.0.0.1:1/r/a", "tok-a"));
    let mut b = spec();
    b.endpoint = Some(endpoint("http://127.0.0.1:1/r/b", "tok-b"));
    let (pa, pb) = (plan_open(&cfg, &a).unwrap(), plan_open(&cfg, &b).unwrap());
    let profile = &pa.profile;
    assert_ne!(profile, &pb.profile);
    assert!(
        profile
            .config_overrides()
            .iter()
            .any(|(k, v)| k == "model_provider" && v == "\"fleet_endpoint\"")
    );
    assert!(
        profile
            .env()
            .iter()
            .any(|(k, v)| k == "FLEET_ENDPOINT_API_KEY" && v.as_deref() == Some("tok-a"))
    );
    assert!(!pa.config.0.contains_key("model_provider"));
}

#[test]
fn resume_and_fork_are_selected_from_the_native_ref() {
    let cfg = CodexConfig::default();
    let mut s = spec();
    s.resume = Some(NativeRef {
        id: Some("th-1".to_owned()),
        extra: serde_json::Value::Null,
    });
    assert_eq!(
        plan_open(&cfg, &s).unwrap().kind,
        OpenKind::Resume {
            thread_id: "th-1".into()
        }
    );
    // Forking is the typed `ResumeMode`; the native ref's `extra` is not read.
    s.resume = Some(NativeRef {
        id: Some("th-1".to_owned()),
        extra: json!({"fork": true, "last_turn_id": "ignored"}),
    });
    assert_eq!(
        plan_open(&cfg, &s).unwrap().kind,
        OpenKind::Resume {
            thread_id: "th-1".into()
        }
    );
    s.resume_mode = ResumeMode::Fork {
        at: Some("t-9".into()),
    };
    assert_eq!(
        plan_open(&cfg, &s).unwrap().kind,
        OpenKind::Fork {
            thread_id: "th-1".into(),
            last_turn_id: Some("t-9".into())
        }
    );
    s.resume_mode = ResumeMode::Fork { at: None };
    assert_eq!(
        plan_open(&cfg, &s).unwrap().kind,
        OpenKind::Fork {
            thread_id: "th-1".into(),
            last_turn_id: None
        }
    );
    // A fork mode without something to fork starts a new thread.
    s.resume = None;
    assert_eq!(plan_open(&cfg, &s).unwrap().kind, OpenKind::Start);
    s.resume = Some(NativeRef::default());
    assert!(plan_open(&cfg, &s).is_err());
}

#[test]
fn env_inherit_is_part_of_the_process_identity() {
    use crate::process::EnvScope;
    let cfg = CodexConfig::default();
    let mut s = spec();
    let profile_for = |spec: &SessionSpec| plan_open(&cfg, spec).unwrap().profile;
    let minimal = profile_for(&s);
    assert_eq!(minimal.env_scope(), &EnvScope::Minimal);

    s.env_inherit = EnvInherit::All;
    let all = profile_for(&s);
    assert_eq!(all.env_scope(), &EnvScope::All);
    assert_ne!(minimal, all, "must not share a process with `All`");

    s.env_inherit = EnvInherit::MinimalPlus(vec!["B".into(), "A".into(), "B".into()]);
    let plus = profile_for(&s);
    assert_eq!(
        plus.env_scope(),
        &EnvScope::MinimalPlus(vec!["A".into(), "B".into()])
    );
    assert_ne!(minimal, plus);

    // Equal intent compares equal (order and duplicates do not matter), and an
    // empty extra list is just `Minimal`.
    s.env_inherit = EnvInherit::MinimalPlus(vec!["A".into(), "B".into()]);
    assert_eq!(profile_for(&s), plus);
    s.env_inherit = EnvInherit::MinimalPlus(Vec::new());
    assert_eq!(profile_for(&s), minimal);
}

#[test]
fn reasoning_effort_reaches_the_session_config() {
    let mut s = spec();
    assert_eq!(
        plan_open(&CodexConfig::default(), &s)
            .unwrap()
            .reasoning_effort,
        None
    );
    s.reasoning_effort = Some("low".into());
    assert_eq!(
        plan_open(&CodexConfig::default(), &s)
            .unwrap()
            .reasoning_effort
            .as_deref(),
        Some("low")
    );
}

#[test]
fn extra_mcp_servers_become_thread_scoped_config() {
    use fleet_harness::tools::{McpServerSpec, McpTransport};
    let mut s = spec();
    s.plugin_fingerprint = Some("managed-mcp-revision".into());
    s.mcp_servers = vec![
        McpServerSpec {
            name: "docs".into(),
            transport: McpTransport::Stdio {
                command: "docs-mcp".into(),
                args: vec!["--stdio".into()],
                env: vec![("DOCS_TOKEN".into(), "s3cret".into())],
            },
        },
        McpServerSpec {
            name: "web-search".into(),
            transport: McpTransport::Http {
                url: "https://mcp.example/mcp".into(),
                headers: vec![("Authorization".into(), "Bearer t0k".into())],
            },
        },
    ];
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert_eq!(plan.config.0["features.plugins"], false);
    assert_eq!(
        plan.config.0["mcp_servers.docs"],
        json!({"command": "docs-mcp", "args": ["--stdio"], "enabled": true,
               "env": {"DOCS_TOKEN": "s3cret"}})
    );
    assert_eq!(
        plan.config.0["mcp_servers.web-search"],
        json!({"url": "https://mcp.example/mcp", "enabled": true,
               "http_headers": {"Authorization": "Bearer t0k"}})
    );
    // Secrets never reach a Debug of the plan's config.
    assert!(!format!("{:?}", plan.config).contains("s3cret"));

    // Names that cannot be addressed in a config path, or that would shadow
    // the fleet tools, are refused.
    for bad in ["", "a.b", "a b", "q\"x", "fleet"] {
        s.mcp_servers = vec![McpServerSpec {
            name: bad.into(),
            transport: McpTransport::Http {
                url: "http://x".into(),
                headers: Vec::new(),
            },
        }];
        assert!(
            matches!(
                plan_open(&CodexConfig::default(), &s),
                Err(HarnessError::Protocol(_))
            ),
            "{bad:?}"
        );
    }
}

#[test]
fn fleet_tools_prefer_dynamic_tools_on_a_new_thread() {
    let mut s = spec();
    s.tools = Some(tools(true));
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    let specs = plan.dynamic_tools.as_ref().unwrap();
    assert_eq!(specs.len(), 1);
    assert!(plan.host.is_some());
    assert_eq!(plan.fleet_tool_names, ["fleet_delegate"]);
    // Only one projection: no MCP server alongside the dynamic tools.
    assert!(!plan.config.0.contains_key("mcp_servers.fleet"));
    assert_eq!(
        serde_json::to_value(&specs[0]).unwrap(),
        json!({"type": "function", "name": "fleet_delegate", "description": "Start a child",
               "inputSchema": {"type": "object", "properties": {"prompt": {"type": "string"}}}})
    );
}

#[test]
fn fleet_tools_fall_back_to_the_http_route_where_dynamic_tools_cannot_go() {
    // Resume cannot add dynamic tools.
    let mut s = spec();
    s.tools = Some(tools(true));
    s.resume = Some(NativeRef {
        id: Some("th".into()),
        extra: serde_json::Value::Null,
    });
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    // Nothing is declared, but a thread that already has fleet tools can
    // still call them, so the host stays attached (see the persisted tests).
    assert!(plan.dynamic_tools.is_none() && plan.host.is_some());
    assert_eq!(
        plan.config.0["mcp_servers.fleet"],
        json!({"url": "http://127.0.0.1:9/mcp",
               "http_headers": {"Authorization": "Bearer route-token"},
               "enabled": true, "required": false})
    );
    assert_eq!(plan.config.0["mcp_optional_startup_grace_ms"], 10_000);

    // Explicit MCP injection.
    let cfg = CodexConfig {
        tool_injection: ToolInjection::McpHttp,
        ..CodexConfig::default()
    };
    let mut s = spec();
    s.tools = Some(tools(true));
    let plan = plan_open(&cfg, &s).unwrap();
    assert!(plan.dynamic_tools.is_none());
    assert!(plan.config.0.contains_key("mcp_servers.fleet"));
    assert!(!CodexDriver::new(cfg).capabilities(None).in_band_tools);
}

#[test]
fn tools_with_no_way_in_are_reported() {
    let mut s = spec();
    s.tools = Some(tools(false));
    s.resume = Some(NativeRef {
        id: Some("th".into()),
        extra: serde_json::Value::Null,
    });
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert!(matches!(
        plan.notices.as_slice(),
        [EventKind::Notice { notice }] if notice.code == "tools_unavailable"
    ));
}

/// The plan for opening `kind` of a thread whose ref carries `extra`, with
/// fleet tools (and an HTTP route when `http`).
fn tool_plan(extra: serde_json::Value, mode: ResumeMode, http: bool) -> OpenPlan {
    let mut s = spec();
    s.tools = Some(tools(http));
    s.resume = Some(NativeRef {
        id: Some("th".into()),
        extra,
    });
    s.resume_mode = mode;
    plan_open(&CodexConfig::default(), &s).unwrap()
}

const DYNAMIC: &str = r#"{"dynamic_tools": ["fleet_delegate"]}"#;

fn dynamic_record() -> serde_json::Value {
    serde_json::from_str(DYNAMIC).unwrap()
}

#[test]
fn a_start_declares_the_tools_and_records_them_in_the_native_ref() {
    let mut s = spec();
    s.tools = Some(tools(true));
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert!(matches!(plan.kind, OpenKind::Start));
    assert!(plan.dynamic_tools.is_some() && plan.host.is_some());
    assert_eq!(plan.native_extra, dynamic_record());

    // Nothing declared (MCP-only injection): nothing recorded.
    let cfg = CodexConfig {
        tool_injection: ToolInjection::McpHttp,
        ..CodexConfig::default()
    };
    assert_eq!(
        plan_open(&cfg, &s).unwrap().native_extra,
        serde_json::Value::Null
    );
}

#[test]
fn a_resume_of_a_thread_with_dynamic_tools_serves_them_and_adds_no_second_route() {
    let plan = tool_plan(dynamic_record(), ResumeMode::Continue, true);
    assert!(matches!(plan.kind, OpenKind::Resume { .. }));
    // `thread/resume` takes no `dynamicTools`...
    assert!(plan.dynamic_tools.is_none());
    // ...but the thread still calls them: the host and the names are there.
    assert!(plan.host.is_some());
    assert_eq!(plan.fleet_tool_names, ["fleet_delegate"]);
    // No duplicate surface, and nothing to warn about without a route.
    assert!(!plan.config.0.contains_key("mcp_servers.fleet"));
    assert!(!plan.config.0.contains_key("mcp_optional_startup_grace_ms"));
    assert_eq!(plan.native_extra, dynamic_record());
    let no_route = tool_plan(dynamic_record(), ResumeMode::Continue, false);
    assert!(no_route.notices.is_empty() && no_route.host.is_some());
}

#[test]
fn a_legacy_resume_without_the_record_serves_tools_and_keeps_the_route() {
    // Rows from before the record cannot say whether the thread has dynamic
    // tools: keep the route so it is never left without tools, and serve any
    // dynamic call for a current tool.
    let plan = tool_plan(serde_json::Value::Null, ResumeMode::Continue, true);
    assert!(matches!(plan.kind, OpenKind::Resume { .. }));
    assert!(plan.dynamic_tools.is_none());
    assert!(plan.host.is_some());
    assert_eq!(plan.fleet_tool_names, ["fleet_delegate"]);
    assert!(plan.config.0.contains_key("mcp_servers.fleet"));
    assert_eq!(plan.native_extra, serde_json::Value::Null);
}

#[test]
fn a_fork_serves_tools_but_does_not_assume_the_source_thread_s_record() {
    let plan = tool_plan(dynamic_record(), ResumeMode::Fork { at: None }, true);
    assert!(matches!(plan.kind, OpenKind::Fork { .. }));
    assert!(plan.dynamic_tools.is_none() && plan.host.is_some());
    assert_eq!(plan.fleet_tool_names, ["fleet_delegate"]);
    // Whether Codex carries dynamic tools into a fork is unverified: keep the
    // route and do not copy the record to the new thread.
    assert!(plan.config.0.contains_key("mcp_servers.fleet"));
    assert_eq!(plan.native_extra, serde_json::Value::Null);
}

#[test]
fn a_resume_with_no_route_and_no_record_still_reports_it() {
    let plan = tool_plan(serde_json::Value::Null, ResumeMode::Continue, false);
    assert!(plan.host.is_some());
    assert!(matches!(
        plan.notices.as_slice(),
        [EventKind::Notice { notice }] if notice.code == "tools_unavailable"
    ));
}

#[test]
fn a_rebuilt_thread_re_declares_the_tools_and_replaces_the_record() {
    let mut s = with_plugins(&["/r/aa"], "fp2");
    s.tools = Some(tools(true));
    s.resume = Some(resuming(
        json!({"plugins": "fp1", "dynamic_tools": ["fleet_old"]}),
    ));
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert!(matches!(plan.kind, OpenKind::Transition { .. }));
    assert_eq!(
        plan.native_extra,
        json!({"plugins": "fp2", "dynamic_tools": ["fleet_delegate"]})
    );
}

#[test]
fn a_resume_keeps_the_record_next_to_the_plugin_fingerprint() {
    let mut s = with_plugins(&["/r/aa"], "fp1");
    s.tools = Some(tools(true));
    s.resume = Some(resuming(
        json!({"plugins": "fp1", "dynamic_tools": ["fleet_delegate"]}),
    ));
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert!(matches!(plan.kind, OpenKind::Resume { .. }));
    assert_eq!(
        plan.native_extra,
        json!({"plugins": "fp1", "dynamic_tools": ["fleet_delegate"]})
    );
    assert!(!plan.config.0.contains_key("mcp_servers.fleet"));
}

#[test]
fn capabilities_reflect_the_protocol() {
    let driver = CodexDriver::new(CodexConfig {
        max_threads_per_process: 12,
        ..CodexConfig::default()
    });
    let caps = driver.capabilities(None);
    assert!(caps.steer_mid_turn && caps.interrupt && caps.resume && caps.fork);
    assert!(caps.in_band_tools && caps.mcp_http && caps.endpoint_routing && caps.model_select);
    assert!(
        caps.mcp_stdio,
        "stdio MCP servers are passed through thread config"
    );
    assert!(caps.plan_updates && caps.native_subagents && caps.plugins);
    assert_eq!(caps.usage, UsageReporting::Cumulative);
    assert_eq!(caps.sessions_per_process, 12);
    assert_eq!(caps.permission_modes.len(), 4);
    assert_eq!(driver.kind(), HarnessKind::Codex);
}

#[test]
fn toml_literals_convert_to_json() {
    assert_eq!(toml_literal_to_json("\"a b\""), json!("a b"));
    assert_eq!(
        toml_literal_to_json("\"q\\\"uo\\\\te\\n\\u0041\""),
        json!("q\"uo\\te\nA")
    );
    assert_eq!(toml_literal_to_json("true"), json!(true));
    assert_eq!(toml_literal_to_json("false"), json!(false));
    assert_eq!(toml_literal_to_json("42"), json!(42));
    assert_eq!(toml_literal_to_json("1.5"), json!(1.5));
    assert_eq!(toml_literal_to_json("bare"), json!("bare"));
}

// ---- plugins -----------------------------------------------------------------

fn with_plugins(roots: &[&str], fingerprint: &str) -> SessionSpec {
    let mut s = spec();
    s.plugin_roots = roots.iter().map(Into::into).collect();
    s.plugin_fingerprint = Some(fingerprint.to_owned());
    s
}

fn resuming(extra: serde_json::Value) -> NativeRef {
    NativeRef {
        id: Some("th-old".into()),
        extra,
    }
}

#[test]
fn a_plugin_selection_turns_the_plugins_feature_on_and_lists_the_roots() {
    let s = with_plugins(&["/store/roots/aa11", "/store/roots/bb22"], "fp1");
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert_eq!(plan.kind, OpenKind::Start);
    // On for this thread only; apps stay off.
    assert_eq!(plan.config.0["features.plugins"], true);
    assert_eq!(plan.config.0["features.apps"], false);
    let expected_a = std::path::absolute("/store/roots/aa11")
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let expected_b = std::path::absolute("/store/roots/bb22")
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert_eq!(
        serde_json::to_value(&plan.plugin_roots).unwrap(),
        json!([
            {"id": "aa11", "location": {"type": "environment", "environmentId": "local", "path": expected_a}},
            {"id": "bb22", "location": {"type": "environment", "environmentId": "local", "path": expected_b}},
        ])
    );
    assert_eq!(plan.native_extra, json!({"plugins": "fp1"}));
    // The wire form of thread/start carries them.
    let params = ThreadStartParams {
        selected_capability_roots: Some(plan.plugin_roots.clone()),
        ..ThreadStartParams::default()
    };
    assert_eq!(
        serde_json::to_value(&params).unwrap()["selectedCapabilityRoots"][0]["id"],
        "aa11"
    );
}

#[test]
fn without_a_selection_nothing_changes() {
    let plan = plan_open(&CodexConfig::default(), &spec()).unwrap();
    assert_eq!(plan.config.0["features.plugins"], false);
    assert_eq!(plan.plugin_roots.len(), 0);
    assert_eq!(plan.native_extra, serde_json::Value::Null);
    // An MCP-only fingerprint must not load ambient user plugins.
    let plan = plan_open(&CodexConfig::default(), &with_plugins(&[], "fp0")).unwrap();
    assert_eq!(plan.config.0["features.plugins"], false);
    assert_eq!(plan.plugin_roots.len(), 0);
}

#[test]
fn an_operator_override_of_the_plugins_feature_wins() {
    let cfg = CodexConfig {
        extra_thread_config: vec![("features.plugins".to_owned(), json!(false))],
        ..CodexConfig::default()
    };
    let plan = plan_open(&cfg, &with_plugins(&["/r/aa"], "fp1")).unwrap();
    assert_eq!(plan.config.0["features.plugins"], false);
    // With ambient disabling off the feature is only forced on for a selection.
    let cfg = CodexConfig {
        disable_ambient_mcp: false,
        ..CodexConfig::default()
    };
    let mut session = spec();
    session.env.push(("PATH".into(), None));
    let plan = plan_open(&cfg, &session).unwrap();
    assert!(!plan.config.0.contains_key("features.plugins"));
    assert_eq!(
        plan_open(&cfg, &with_plugins(&["/r/aa"], "fp1"))
            .unwrap()
            .config
            .0["features.plugins"],
        true
    );
}

#[test]
fn a_non_utf8_or_nameless_root_is_refused() {
    let mut s = spec();
    let nameless = if cfg!(windows) { r"C:\" } else { "/" };
    s.plugin_roots = vec![nameless.into()];
    let err = plan_open(&CodexConfig::default(), &s).err().unwrap();
    assert!(
        matches!(err, HarnessError::Protocol(ref msg) if msg == "plugin root has no name"),
        "unexpected nameless root error: {err:?}"
    );

    #[cfg(windows)]
    let non_utf8 = {
        use std::ffi::OsString;
        use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};

        let units: Vec<u16> = std::ffi::OsStr::new(r"C:\sentinel-dir\bad-")
            .encode_wide()
            .chain(Some(0xD800))
            .collect();
        PathBuf::from(OsString::from_wide(&units))
    };
    #[cfg(unix)]
    let non_utf8 = {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt as _;

        PathBuf::from(OsString::from_vec(b"/sentinel-dir/bad-\xff".to_vec()))
    };
    #[cfg(any(unix, windows))]
    {
        s.plugin_roots = vec![non_utf8];
        let err = plan_open(&CodexConfig::default(), &s).err().unwrap();
        assert!(
            matches!(
                err,
                HarnessError::Protocol(ref msg)
                    if msg == "plugin root is not valid UTF-8, which the app-server protocol requires"
                        && !msg.contains("sentinel-dir")
            ),
            "unexpected non-UTF-8 root error: {err:?}"
        );
    }
}

#[test]
fn resuming_with_the_same_fingerprint_is_a_plain_resume() {
    let mut s = with_plugins(&["/r/aa"], "fp1");
    s.resume = Some(resuming(json!({"plugins": "fp1", "k": 1})));
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert_eq!(
        plan.kind,
        OpenKind::Resume {
            thread_id: "th-old".into()
        }
    );
    // The thread keeps the roots it was started with; the feature stays on
    // and the other keys of the ref survive.
    assert_eq!(plan.config.0["features.plugins"], true);
    assert_eq!(plan.native_extra, json!({"plugins": "fp1", "k": 1}));
}

#[test]
fn missing_none_and_empty_fingerprints_are_the_same() {
    for (extra, desired) in [
        (serde_json::Value::Null, None),
        (json!({"plugins": ""}), None),
        (serde_json::Value::Null, Some("")),
        (json!({"other": true}), None),
    ] {
        let mut s = spec();
        s.plugin_fingerprint = desired.map(str::to_owned);
        s.resume = Some(resuming(extra.clone()));
        let plan = plan_open(&CodexConfig::default(), &s).unwrap();
        assert!(
            matches!(plan.kind, OpenKind::Resume { .. }),
            "{extra} / {desired:?}"
        );
    }
}

#[test]
fn a_different_fingerprint_rebuilds_the_thread() {
    for (had, want) in [("fp1", "fp2"), ("", "fp2"), ("fp1", "")] {
        let mut s = if want.is_empty() {
            spec()
        } else {
            with_plugins(&["/r/aa"], want)
        };
        s.resume = Some(resuming(if had.is_empty() {
            serde_json::Value::Null
        } else {
            json!({"plugins": had})
        }));
        let plan = plan_open(&CodexConfig::default(), &s).unwrap();
        assert_eq!(
            plan.kind,
            OpenKind::Transition {
                source: "th-old".into(),
                release_source: true
            },
            "{had} -> {want}"
        );
        assert_eq!(plan.config.0["features.plugins"], !want.is_empty());
        let expect = if want.is_empty() {
            serde_json::Value::Null
        } else {
            json!({"plugins": want})
        };
        assert_eq!(plan.native_extra, expect);
    }
}

#[test]
fn a_transition_is_a_start_so_dynamic_tools_are_available_again() {
    let mut s = with_plugins(&["/r/aa"], "fp2");
    s.tools = Some(tools(false));
    s.resume = Some(resuming(json!({"plugins": "fp1"})));
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert!(matches!(plan.kind, OpenKind::Transition { .. }));
    assert_eq!(plan.fleet_tool_names, ["fleet_delegate"]);
    assert!(plan.dynamic_tools.is_some() && plan.host.is_some());
    assert_eq!(plan.notices.len(), 0);
}

#[test]
fn forks_inherit_roots_so_only_a_different_selection_needs_a_rebuild() {
    // Same selection: a native fork.
    let mut s = with_plugins(&["/r/aa"], "fp1");
    s.resume = Some(resuming(json!({"plugins": "fp1"})));
    s.resume_mode = ResumeMode::Fork { at: None };
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert!(matches!(plan.kind, OpenKind::Fork { .. }));
    assert_eq!(plan.native_extra, json!({"plugins": "fp1"}));

    // Another selection from the latest point: replay, keep the source.
    s.plugin_fingerprint = Some("fp2".into());
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert_eq!(
        plan.kind,
        OpenKind::Transition {
            source: "th-old".into(),
            release_source: false
        }
    );

    // Another selection at an earlier point cannot be replayed: a native fork
    // that says what it did not do and records the roots it really has.
    s.resume_mode = ResumeMode::Fork {
        at: Some("turn-3".into()),
    };
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert!(matches!(plan.kind, OpenKind::Fork { .. }));
    assert_eq!(plan.native_extra, json!({"plugins": "fp1"}));
    assert_eq!(plan.config.0["features.plugins"], true);
    assert!(matches!(
        &plan.notices[..],
        [EventKind::Notice { notice }] if notice.code == "plugins_deferred"
    ));
}

#[test]
fn mcp_only_historical_fork_does_not_enable_plugins() {
    let mut s = with_plugins(&[], "mcp-new");
    s.resume = Some(resuming(
        json!({"plugins": "mcp-old", "plugins_have_roots": false}),
    ));
    s.resume_mode = ResumeMode::Fork {
        at: Some("turn-1".into()),
    };
    let plan = plan_open(&CodexConfig::default(), &s).unwrap();
    assert_eq!(plan.config.0["features.plugins"], false);
    assert_eq!(plan.native_extra["plugins_have_roots"], false);
}

#[tokio::test(start_paused = true)]
async fn seed_read_timeout_bounds_blocking_tasks_globally_and_per_source() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    // Use capacity 2 so same-source serialization is tested while a spare
    // global permit remains open for a distinct source.
    let limiter = SeedReadLimiter::new(2);
    assert_eq!(
        await_seed_task(&limiter, "th-ok", Duration::from_secs(5), || Ok(
            Seed::default()
        ))
        .await
        .unwrap(),
        Seed::default()
    );
    assert_eq!(limiter.available_global_permits(), 2);
    assert_eq!(limiter.tracked_sources(), 0);

    let spawned_a = Arc::new(AtomicUsize::new(0));
    let (entered_a_tx, entered_a_rx) = tokio::sync::oneshot::channel();
    let (release_a_tx, release_a_rx) = std::sync::mpsc::channel::<()>();
    let spawned_a_first = Arc::clone(&spawned_a);
    let mut first = std::pin::pin!(await_seed_task(
        &limiter,
        "th-1",
        Duration::from_secs(5),
        move || {
            spawned_a_first.fetch_add(1, Ordering::SeqCst);
            let _ = entered_a_tx.send(());
            let _ = release_a_rx.recv();
            Ok(Seed::default())
        }
    ));
    assert!(futures::poll!(&mut first).is_pending());
    entered_a_rx.await.unwrap();
    assert_eq!(spawned_a.load(Ordering::SeqCst), 1);
    assert_eq!(limiter.available_global_permits(), 1);

    tokio::time::advance(Duration::from_secs(6)).await;
    let first_outcome = futures::poll!(&mut first);
    let std::task::Poll::Ready(Err(err)) = first_outcome else {
        let _ = release_a_tx.send(());
        panic!("expected rollout read timeout, got {first_outcome:?}");
    };
    assert!(
        matches!(err, HarnessError::Protocol(ref msg) if msg.contains("timed out")),
        "expected timeout error, got {err:?}"
    );
    // The running blocking read keeps its per-source and global permits until exit.
    assert_eq!(limiter.available_global_permits(), 1);
    assert_eq!(limiter.tracked_sources(), 1);

    // A same-source retry stays queued and cancels on timeout even with a spare
    // global permit open.
    let spawned_a_retry = Arc::clone(&spawned_a);
    let mut same_source_retry = std::pin::pin!(await_seed_task(
        &limiter,
        "th-1",
        Duration::from_secs(5),
        move || {
            spawned_a_retry.fetch_add(1, Ordering::SeqCst);
            Ok(Seed::default())
        }
    ));
    assert!(futures::poll!(&mut same_source_retry).is_pending());
    // Blocked on the per-source permit, so the spare global permit stays free.
    assert_eq!(limiter.available_global_permits(), 1);
    tokio::time::advance(Duration::from_secs(6)).await;
    let retry_outcome = futures::poll!(&mut same_source_retry);
    let std::task::Poll::Ready(Err(err)) = retry_outcome else {
        let _ = release_a_tx.send(());
        panic!("expected same-source retry timeout, got {retry_outcome:?}");
    };
    assert!(
        matches!(err, HarnessError::Protocol(ref msg) if msg.contains("timed out")),
        "expected same-source timeout error, got {err:?}"
    );
    assert_eq!(spawned_a.load(Ordering::SeqCst), 1);

    // While `th-1` holds one slot, a different source uses the spare global permit.
    assert_eq!(
        await_seed_task(&limiter, "th-2", Duration::from_secs(5), || Ok(
            Seed::default()
        ))
        .await
        .unwrap(),
        Seed::default()
    );
    assert_eq!(limiter.available_global_permits(), 1);
    assert_eq!(limiter.tracked_sources(), 1);

    // Exhaust the remaining global permit with `th-2`, then verify `th-3`
    // cancels cleanly on timeout without spawning a third blocking task.
    let (entered_b_tx, entered_b_rx) = tokio::sync::oneshot::channel();
    let (release_b_tx, release_b_rx) = std::sync::mpsc::channel::<()>();
    let mut second = std::pin::pin!(await_seed_task(
        &limiter,
        "th-2",
        Duration::from_secs(5),
        move || {
            let _ = entered_b_tx.send(());
            let _ = release_b_rx.recv();
            Ok(Seed::default())
        }
    ));
    assert!(futures::poll!(&mut second).is_pending());
    entered_b_rx.await.unwrap();
    assert_eq!(limiter.available_global_permits(), 0);

    let spawned_c = Arc::new(AtomicUsize::new(0));
    let spawned_c_queued = Arc::clone(&spawned_c);
    let mut third = std::pin::pin!(await_seed_task(
        &limiter,
        "th-3",
        Duration::from_secs(5),
        move || {
            spawned_c_queued.fetch_add(1, Ordering::SeqCst);
            Ok(Seed::default())
        }
    ));
    assert!(futures::poll!(&mut third).is_pending());
    tokio::time::advance(Duration::from_secs(6)).await;
    let third_outcome = futures::poll!(&mut third);
    assert!(
        matches!(third_outcome, std::task::Poll::Ready(Err(HarnessError::Protocol(ref msg))) if msg.contains("timed out")),
        "expected global-cap timeout for th-3, got {third_outcome:?}"
    );
    assert_eq!(spawned_c.load(Ordering::SeqCst), 0);

    // Release both active blocking reads and confirm permits return cleanly.
    let _ = release_a_tx.send(());
    let _ = release_b_tx.send(());
    let _ = second.await;
    let spawned_a_next = Arc::clone(&spawned_a);
    let recovered = await_seed_task(&limiter, "th-1", Duration::from_secs(5), move || {
        spawned_a_next.fetch_add(1, Ordering::SeqCst);
        Ok(Seed::default())
    })
    .await
    .unwrap();
    assert_eq!(recovered, Seed::default());
    assert_eq!(spawned_a.load(Ordering::SeqCst), 2);
    assert_eq!(limiter.available_global_permits(), 2);
    assert_eq!(limiter.tracked_sources(), 0);

    // A lookup whose deadline expires before submission or while queued skips
    // invoking the blocking task and releases all permits.
    let expired_calls = Arc::new(AtomicUsize::new(0));
    let expired_calls_inner = Arc::clone(&expired_calls);
    let err = await_seed_task(&limiter, "th-zero", Duration::ZERO, move || {
        expired_calls_inner.fetch_add(1, Ordering::SeqCst);
        Ok(Seed::default())
    })
    .await
    .unwrap_err();
    assert!(matches!(err, HarnessError::Protocol(ref msg) if msg.contains("timed out")));
    assert_eq!(expired_calls.load(Ordering::SeqCst), 0);
    assert_eq!(limiter.available_global_permits(), 2);
    assert_eq!(limiter.tracked_sources(), 0);

    let permits = limiter.acquire("th-cancel").await.unwrap();
    let cancelled = AtomicBool::new(true);
    let future_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let cancelled_calls = AtomicUsize::new(0);
    let err = run_seed_blocking(permits, &cancelled, future_deadline, || {
        cancelled_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Seed::default())
    })
    .unwrap_err();
    assert!(matches!(err, HarnessError::Protocol(ref msg) if msg.contains("timed out")));
    assert_eq!(cancelled_calls.load(Ordering::SeqCst), 0);
    assert_eq!(limiter.available_global_permits(), 2);
    assert_eq!(limiter.tracked_sources(), 0);

    let permits = limiter.acquire("th-past").await.unwrap();
    let not_cancelled = AtomicBool::new(false);
    let expired_deadline = tokio::time::Instant::now();
    let past_calls = AtomicUsize::new(0);
    let err = run_seed_blocking(permits, &not_cancelled, expired_deadline, || {
        past_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Seed::default())
    })
    .unwrap_err();
    assert!(matches!(err, HarnessError::Protocol(ref msg) if msg.contains("timed out")));
    assert_eq!(past_calls.load(Ordering::SeqCst), 0);
    assert_eq!(limiter.available_global_permits(), 2);
    assert_eq!(limiter.tracked_sources(), 0);
}

#[test]
fn seed_read_limiter_cleans_up_source_entries_on_concurrent_release() {
    let limiter = SeedReadLimiter::new(2);
    let first = limiter.source_handle("th-dup");
    let second = limiter.source_handle("th-dup");
    assert!(Arc::ptr_eq(&first.sem, &second.sem));
    assert_eq!(limiter.tracked_sources(), 1);
    drop(first);
    assert_eq!(limiter.tracked_sources(), 1);
    drop(second);
    assert_eq!(limiter.tracked_sources(), 0);

    for iteration in 0..32 {
        let source = format!("th-race-{iteration}");
        let h1 = limiter.source_handle(&source);
        let h2 = limiter.source_handle(&source);
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                drop(h1);
            });
            scope.spawn(|| {
                barrier.wait();
                drop(h2);
            });
        });
        assert_eq!(limiter.tracked_sources(), 0);
    }
}

#[cfg(windows)]
#[test]
fn windows_capability_roots_strips_verbatim_drive_prefix() {
    let roots = capability_roots(&[
        PathBuf::from(r"\\?\C:\store\roots\aa11"),
        PathBuf::from(r"\\?\UNC\filesrv\plugins\bb22"),
    ])
    .unwrap();
    assert_eq!(
        roots,
        vec![
            SelectedCapabilityRoot::local("aa11", r"C:\store\roots\aa11"),
            SelectedCapabilityRoot::local("bb22", r"\\filesrv\plugins\bb22"),
        ]
    );
}

#[cfg(windows)]
#[test]
fn win_capability_roots_keeps_verbatim_for_trailing_dot_space_or_device_names() {
    let long_dir = "a".repeat(240);
    let long_at_248 = format!(r"\\?\C:\{long_dir}\aa11");
    assert_eq!(
        fleet_core::win_fs::strip_verbatim(&long_at_248)
            .encode_utf16()
            .count(),
        248
    );
    let under_dir = "a".repeat(239);
    let under_248 = format!(r"\\?\C:\{under_dir}\aa11");
    let under_248_stripped = format!(r"C:\{under_dir}\aa11");
    assert_eq!(under_248_stripped.encode_utf16().count(), 247);
    assert_eq!(
        capability_roots(&[PathBuf::from(&under_248)]).unwrap(),
        vec![SelectedCapabilityRoot::local("aa11", under_248_stripped)]
    );

    for (raw, expected_id) in [
        (r"\\?\C:\store\roots\aa11.", "aa11."),
        (r"\\?\C:\store\roots\aa11 ", "aa11 "),
        (r"\\?\C:\store\dir.\aa11", "aa11"),
        (r"\\?\C:\store\dir \aa11", "aa11"),
        (r"\\?\C:\store\CON\aa11", "aa11"),
        (r"\\?\C:\store\roots\NUL", "NUL"),
        (r"\\?\UNC\filesrv\plugins\dir.\aa11", "aa11"),
        (r"\\?\UNC\file/srv\plugins\aa11", "aa11"),
        (r"\\?\UNC\filesrv\plug/ins\aa11", "aa11"),
        (long_at_248.as_str(), "aa11"),
    ] {
        let roots = capability_roots(&[PathBuf::from(raw)]).unwrap();
        assert_eq!(
            roots,
            vec![SelectedCapabilityRoot::local(expected_id, raw)],
            "{raw}"
        );
    }
}

#[cfg(windows)]
#[test]
fn windows_clear_old_slots_matches_case_variants() {
    let cfg = CodexConfig {
        extra_env: vec![(
            "fleet_build_slot_config".to_owned(),
            Some("old-cfg".to_owned()),
        )],
        ..CodexConfig::default()
    };
    let mut s = spec();
    s.env = vec![(
        "Fleet_Build_Slot_Session".to_owned(),
        Some("old-sess".to_owned()),
    )];
    let plan = plan_open(&cfg, &s).unwrap();
    assert_eq!(
        plan.profile.env(),
        [
            ("fleet_build_slot_config".to_owned(), None),
            ("Fleet_Build_Slot_Session".to_owned(), None),
            ("FLEET_SESSION_ID".to_owned(), None),
        ]
    );
}
