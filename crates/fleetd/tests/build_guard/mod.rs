use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::Stdio;

use fleet_client::{Client, ConnectOptions};
use fleet_core::event::TurnInput;
use fleet_core::model::{HarnessKind, HarnessRef, Session};
use fleet_protocol::ClientKind;
use fleet_protocol::request::CreateSession;

use crate::test_tempdir as tempfile;

const FERRIC: &str = r#"case "$*" in
  env) printf 'env\n' >> "$FERRIC_HOME/calls"; printf '%s' "$PATH" > "$FERRIC_HOME/env-input-path"; /bin/cat "$FERRIC_HOME/env-output" ;;
  'doctor --json') printf 'doctor\n' >> "$FERRIC_HOME/calls"; /bin/cat "$FERRIC_HOME/doctor-output"; exit "$(/bin/cat "$FERRIC_HOME/doctor-exit")" ;;
  *) exit 2 ;;
esac
"#;

const CLAUDE: &str = r#"case " $* " in *" stream-json "*) ;; *) echo '2.1.0 (Claude Code)'; exit 0 ;; esac
printf '%s\n' "$PATH" "${FERRIC_HOME-unset}" "${CARGO_BUILD_JOBS-unset}" "${CARGO_INCREMENTAL-unset}" "${CLAUDE_ENV_FILE-unset}" "${FERRIC_REAL_CARGO-unset}" "${FERRIC_SPACE_FLOORS-unset}" "${FERRIC_PRUNE_SWEEP-unset}" "${FERRIC_KACHE-unset}" > "$CLAUDE_TEST_OBSERVATION"
while IFS= read -r line; do
  case "$line" in
    *'"subtype":"initialize"'*)
      id=$(printf '%s' "$line" | /usr/bin/sed 's/.*"request_id":"\([^"]*\)".*/\1/')
      printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":{}}}\n' "$id" ;;
  esac
done
"#;

const ACP: &str = r#"printf '%s\n' "$PATH" "${FERRIC_KACHE-unset}" "${FLEET_BUILD_SLOTS-unset}" "${FLEET_BUILD_SLOT_DIR-unset}" "${FLEET_BUILD_SLOT_HELD-unset}" "${FLEET_BUILD_SLOT_EXTRA-unset}" "${FERRIC_SHIM_DEPTH-unset}" "${FERRIC_SHIM_CHAIN-unset}" "${FERRIC_BUILD_TOKEN-unset}" "${FERRIC_SLOT_HELD-unset}" "${CARGO-unset}" "${FLEET_BUILD_SLOT_CUSTOM_ONLY-unset}" > "$OBSERVATION"
while IFS= read -r line; do
  case "$line" in
    *'"initialize"'*)
      if [ -f "$OBSERVATION.disable-shim" ]; then
        /bin/chmod a-x "${OBSERVATION%/*}/ferric's home/bin/cargo" || exit 2
      fi
      result='{"protocolVersion":1}' ;;
    *'"session/new"'*)
      printf 'session/new\n' > "$OBSERVATION.requests"
      result='{"sessionId":"probe"}' ;;
    *'"session/prompt"'*)
      printf 'session/prompt\n' >> "$OBSERVATION.requests"
      result='{"stopReason":"end_turn"}' ;;
    *) continue ;;
  esac
  id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id"[[:space:]]*:[[:space:]]*("[^"]*"|-?[0-9]+)[[:space:]]*[,}].*/\1/p')
  if [ -z "$id" ]; then
    printf '%s\n' 'Missing request ID' >> "$OBSERVATION"
    exit 2
  fi
  printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$result"
done
"#;

const CODEX: &str = r#"if [ "$1" != app-server ]; then echo 'codex-cli 0.164.0'; exit 0; fi
printf '%s\n' "${FERRIC_HOME-unset}" "$PATH" "${CARGO_BUILD_JOBS-unset}" >> "$OBSERVATION"
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[[:space:]]*([0-9]+)[[:space:]]*[,}].*/\1/p')
  case "$line" in
    *'"initialize"'*) result='{"userAgent":"mock"}' ;;
    *'"model/list"'*)
      if [ -f "$OBSERVATION.disable-shim" ]; then
        /bin/chmod a-x "${OBSERVATION%/*}/ferric's home/bin/cargo" || exit 2
      fi
      result='{"data":[{"id":"probe","model":"probe","displayName":"Probe","description":"Fixture"}]}' ;;
    *) continue ;;
  esac
  printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$result"
done
"#;

const OWNER_VARIABLES: &[&str] = &[
    "FERRIC_REAL_CARGO",
    "FERRIC_SPACE_FLOORS",
    "FERRIC_PRUNE_SWEEP",
    "FERRIC_KACHE",
];

const STALE_VARIABLES: &[&str] = &[
    "FLEET_BUILD_SLOTS",
    "FLEET_BUILD_SLOT_DIR",
    "FLEET_BUILD_SLOT_HELD",
    "FLEET_BUILD_SLOT_EXTRA",
    "FERRIC_SHIM_DEPTH",
    "FERRIC_SHIM_CHAIN",
    "FERRIC_BUILD_TOKEN",
    "FERRIC_SLOT_HELD",
    "CARGO",
];

fn script(path: &Path, body: &str) {
    fs::write(path, format!("#!/bin/sh\n{body}")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

struct Rig {
    daemon: super::Daemon,
    client: Client,
    dir: tempfile::TempDir,
}

impl Rig {
    async fn start(build: &str, configure: impl FnOnce(&Path, &mut String)) -> Self {
        Self::start_with_acp(build, configure, false).await
    }

    async fn start_with_acp(
        build: &str,
        configure: impl FnOnce(&Path, &mut String),
        acp: bool,
    ) -> Self {
        Self::start_configured(build, configure, acp.then_some("/custom"), false).await
    }

    async fn start_configured(
        build: &str,
        configure: impl FnOnce(&Path, &mut String),
        acp_path: Option<&str>,
        codex: bool,
    ) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("fl.")
            .tempdir_in("/tmp")
            .unwrap();
        let home = dir.path();
        let ferric = home.join("ferric's home");
        let bin = ferric.join("bin");
        fs::create_dir_all(&bin).unwrap();
        script(&bin.join("ferric"), FERRIC);
        script(&bin.join("cargo"), "exit 99\n");
        script(&home.join("claude"), CLAUDE);
        fs::write(
            ferric.join("doctor-output"),
            r#"[{"name":"shim","status":"ok"},{"name":"pools","status":"ok"},{"name":"space","status":"warn","detail":"test warning"}]"#,
        )
        .unwrap();
        fs::write(ferric.join("doctor-exit"), "0").unwrap();
        let quoted = |path: &Path| path.to_str().unwrap().replace('\'', r"'\''");
        let quoted_home = quoted(&ferric);
        let quoted_bin = quoted(&bin);
        let mut env = format!(
            "export FERRIC_HOME='{quoted_home}'\nexport PATH='{quoted_bin}:/usr/bin:/bin:{quoted_bin}'\nexport CARGO_BUILD_JOBS='6'\n# ferric: scratch fixture\n"
        );
        configure(&ferric, &mut env);
        fs::write(ferric.join("env-output"), env).unwrap();
        let mut config = format!(
            "[claude]\nbinary = \"{}/claude\"\n[codex]\nenabled = {codex}\nbinary = \"{}/codex\"\n[agents.build]\nferric_home = \"{}\"\n{build}\n",
            home.display(),
            home.display(),
            ferric.display()
        );
        if codex {
            script(
                &home.join("codex"),
                &format!("OBSERVATION=\"{}/observed-codex\"\n{CODEX}", home.display()),
            );
        }
        if let Some(acp_path) = acp_path {
            use std::fmt::Write as _;
            script(&home.join("acp-observer"), ACP);
            write!(config, "\n[[acp.custom]]\nid = \"observer\"\ncommand = \"{}/acp-observer\"\n[acp.custom.env]\nPATH = \"{acp_path}\"\nOBSERVATION = \"{}/observed-acp\"\nFLEET_BUILD_SLOT_CUSTOM_ONLY = \"stale\"\n", home.display(), home.display()).unwrap();
            writeln!(config, "FERRIC_KACHE = \"agent\"").unwrap();
            for name in STALE_VARIABLES {
                writeln!(config, "{name} = \"stale\"").unwrap();
            }
        }
        fs::write(home.join("config.toml"), config).unwrap();
        let (daemon, client) = start_daemon(home).await;
        Self {
            daemon,
            client,
            dir,
        }
    }

    async fn open(&self) -> fleet_client::Result<Session> {
        self.open_with(HarnessKind::Claude, None).await
    }

    async fn open_with(
        &self,
        kind: HarnessKind,
        agent: Option<&str>,
    ) -> fleet_client::Result<Session> {
        self.open_at(kind, agent, None).await
    }

    async fn open_at(
        &self,
        kind: HarnessKind,
        agent: Option<&str>,
        endpoint: Option<fleet_core::EndpointId>,
    ) -> fleet_client::Result<Session> {
        self.client
            .create_session(CreateSession {
                harness: HarnessRef {
                    kind,
                    agent: agent.map(Into::into),
                },
                cwd: Some(self.dir.path().to_owned()),
                worktree: None,
                model: None,
                permission_mode: None,
                endpoint,
                title: None,
                initial_prompt: None,
                no_endpoint: endpoint.is_none(),
                reasoning_effort: None,
                plugins: Some(Vec::new()),
                mcp_servers: Some(Vec::new()),
                disabled_skills: Vec::new(),
                speed: None,
            })
            .await
    }

    async fn stop(&mut self) {
        self.client.shutdown().await.unwrap();
        assert!(self.daemon.wait_exit().await.success());
    }

    async fn restart(&mut self) {
        self.stop().await;
        (self.daemon, self.client) = start_daemon(self.dir.path()).await;
    }
}

async fn start_daemon(home: &Path) -> (super::Daemon, Client) {
    let mut command = super::command(home);
    command.envs(STALE_VARIABLES.iter().map(|name| (name, "stale")));
    command.envs(OWNER_VARIABLES.iter().map(|name| (name, "owner")));
    command
        .env("PATH", "/inherited/build-guard/bin:/usr/bin:/bin")
        .env("FERRIC_HOME", home.join("must-not-use"))
        .env("CLAUDE_TEST_OBSERVATION", home.join("observed"))
        .env("FLEET_VAULT_KEYS", "ephemeral")
        .stderr(Stdio::from(fs::File::create(home.join("stderr")).unwrap()));
    let daemon = super::Daemon::start_with(home, &mut command).await;
    let client = Client::connect_with(
        &fleet_client::Paths::new(home),
        &ConnectOptions::new(ClientKind::Other, "ferric-test"),
    )
    .await
    .unwrap();
    (daemon, client)
}

#[tokio::test]
async fn ferric_exports_are_applied_and_old_config_keys_only_warn() {
    let mut rig = Rig::start_with_acp("jobs = 15\nslots = 2", |_, _| {}, true).await;
    let opened = rig.open().await;
    let acp_opened = rig.open_with(HarnessKind::Acp, Some("observer")).await;
    rig.stop().await;
    opened.unwrap();
    let root = rig.dir.path();
    let acp = fs::read_to_string(root.join("observed-acp"));
    acp_opened.unwrap_or_else(|error| panic!("ACP fixture did not open: {error}; probe: {acp:?}"));
    let acp = acp.unwrap();
    let bin = root.join("ferric's home/bin");
    let observed = fs::read_to_string(root.join("observed")).unwrap();
    let lines: Vec<_> = observed.lines().collect();
    assert_eq!(lines[0], format!("{}:/usr/bin:/bin", bin.display()));
    assert_eq!(lines[1], root.join("ferric's home").to_str().unwrap());
    assert_eq!(lines[2..4], ["6", "0"]);
    assert_eq!(lines[5..], ["owner"; OWNER_VARIABLES.len()]);
    let file = Path::new(lines[4]);
    assert_eq!(
        fs::metadata(file).unwrap().permissions().mode() & 0o777,
        0o400
    );
    assert_eq!(
        source_claude_env(file),
        [lines[0], lines[1], "6", "unset", "unset", "unset"]
    );
    let mut acp_lines = acp.lines();
    assert_eq!(
        acp_lines.next().unwrap(),
        format!("{}:/custom:/usr/bin:/bin", bin.display())
    );
    assert_eq!(acp_lines.next(), Some("agent"));
    assert!(
        acp_lines.eq(std::iter::repeat_n("unset", STALE_VARIABLES.len() + 1)),
        "{acp}"
    );
    assert_eq!(
        fs::read_to_string(root.join("ferric's home/env-input-path")).unwrap(),
        "/usr/bin:/bin"
    );
    assert_eq!(
        fs::read_to_string(root.join("ferric's home/calls")).unwrap(),
        "env\ndoctor\n"
    );
    let log = fs::read_to_string(root.join("stderr")).unwrap();
    assert!(log.contains("[agents.build] jobs is deprecated"));
    assert!(log.contains("[agents.build] slots is deprecated"));
    assert!(!root.join("build-guard/bin").exists());
}

fn source_claude_env(file: &Path) -> Vec<String> {
    let output = std::process::Command::new("/bin/bash")
        .env_clear()
        .env("PATH", "/login/bin:/login/build-guard/bin:/usr/bin:/bin")
        .env("CARGO_BUILD_JOBS", "99")
        .env("CARGO", "stale")
        .env("FERRIC_SLOT_HELD", "stale")
        .env("FLEET_BUILD_SLOT_FROM_PROFILE", "stale")
        .args(["-c", r#". "$1"; printf '%s\n' "$PATH" "$FERRIC_HOME" "${CARGO_BUILD_JOBS-unset}" "${CARGO-unset}" "${FERRIC_SLOT_HELD-unset}" "${FLEET_BUILD_SLOT_FROM_PROFILE-unset}""#, "bash"])
        .arg(file)
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn ferric_comments_and_omitted_jobs_are_supported() {
    let mut rig = Rig::start("", |_, env| {
        env.insert_str(0, "# leading comment\n");
        *env = env.replace("export PATH=", "# comment between exports\nexport PATH=");
        *env = env.replace(
            "export CARGO_BUILD_JOBS='6'",
            "# jobs omitted\n# another comment",
        );
    })
    .await;
    let opened = rig.open().await;
    rig.stop().await;
    opened.unwrap();
    let shell = source_claude_env(&rig.dir.path().join("claude-env.sh"));
    assert_eq!(&shell[2..], ["unset"; 4]);
}

#[tokio::test]
async fn untrusted_path_entries_refuse_before_spawn() {
    for entry in ["", "relative", "/old/build-guard/bin/."] {
        let mut rig = Rig::start("", |_, env| {
            *env = env.replace(":/usr/bin", &format!(":{entry}:/usr/bin"));
        })
        .await;
        let opened = rig.open().await;
        rig.stop().await;
        assert_refused(opened);
        assert!(!rig.dir.path().join("observed").exists());
    }

    for path in ["", "relative:/custom", "/custom:/old/build-guard/bin"] {
        let mut rig = Rig::start_configured("", |_, _| {}, Some(path), false).await;
        let opened = rig.open_with(HarnessKind::Acp, Some("observer")).await;
        rig.stop().await;
        let error = opened.unwrap_err().to_string();
        assert!(error.contains("ACP PATH"), "{error}");
        assert!(!rig.dir.path().join("observed-acp").exists());
    }
}

#[tokio::test]
async fn a_path_alias_to_the_old_shim_refuses_before_spawn() {
    let mut rig = Rig::start("", |home, env| {
        let root = home.parent().unwrap();
        let old_bin = root.join("build-guard/bin");
        fs::create_dir_all(&old_bin).unwrap();
        let alias = root.join("old-shim-alias");
        std::os::unix::fs::symlink(old_bin, &alias).unwrap();
        *env = env.replace(":/usr/bin", &format!(":{}:/usr/bin", alias.display()));
    })
    .await;
    let opened = rig.open().await;
    rig.stop().await;
    assert_refused(opened);
    assert!(!rig.dir.path().join("observed").exists());

    let alias = rig.dir.path().join("old-shim-alias");
    let mut acp = Rig::start_configured("", |_, _| {}, alias.to_str(), false).await;
    let opened = acp.open_with(HarnessKind::Acp, Some("observer")).await;
    acp.stop().await;
    let error = opened.unwrap_err().to_string();
    assert!(error.contains("ACP PATH"), "{error}");
    assert!(!acp.dir.path().join("observed-acp").exists());
}

#[tokio::test]
async fn replaced_ferric_refuses_session_open() {
    let mut rig = Rig::start("", |_, _| {}).await;
    let bin = rig.dir.path().join("ferric's home/bin");
    script(&bin.join("replacement"), FERRIC);
    fs::rename(bin.join("replacement"), bin.join("ferric")).unwrap();
    let opened = rig.open().await;
    rig.stop().await;
    assert_refused(opened);
    assert!(!rig.dir.path().join("observed").exists());
}

#[tokio::test]
async fn changed_install_refuses_turn_in_open_claude_session() {
    let mut rig = Rig::start("", |_, _| {}).await;
    let session = rig.open().await.unwrap();
    fs::remove_file(rig.dir.path().join("ferric's home/bin/cargo")).unwrap();
    let started = rig
        .client
        .send_turn(session.id, TurnInput::text("probe"))
        .await;
    rig.stop().await;
    assert_refused(started);
}

#[tokio::test]
async fn changed_install_refuses_turn_in_open_acp_session() {
    let mut rig = Rig::start_with_acp("", |_, _| {}, true).await;
    let session = rig
        .open_with(HarnessKind::Acp, Some("observer"))
        .await
        .unwrap();
    fs::remove_file(rig.dir.path().join("ferric's home/bin/cargo")).unwrap();
    let started = rig
        .client
        .send_turn(session.id, TurnInput::text("probe"))
        .await;
    rig.stop().await;
    assert_refused(started);
    let requests = fs::read_to_string(rig.dir.path().join("observed-acp.requests")).unwrap();
    assert_eq!(requests, "session/new\n");
}

#[tokio::test]
async fn model_discovery_uses_the_prepared_environment_and_refuses_changes() {
    let mut rig = Rig::start_configured("", |_, _| {}, None, true).await;
    let root = rig.dir.path();
    let home = root.join("ferric's home");
    let models = rig.client.list_harnesses().await;
    rig.stop().await;
    assert!(
        models
            .unwrap()
            .iter()
            .any(|item| item.kind == HarnessKind::Codex
                && item.models.iter().any(|model| model.id == "probe"))
    );
    let actual = fs::read_to_string(rig.dir.path().join("observed-codex")).unwrap();
    assert_eq!(
        actual,
        format!(
            "{}\n{}:/usr/bin:/bin\n6\n",
            home.display(),
            home.join("bin").display()
        )
    );

    let mut rig = Rig::start_configured("", |_, _| {}, None, true).await;
    fs::remove_file(rig.dir.path().join("ferric's home/bin/ferric")).unwrap();
    rig.client.list_harnesses().await.unwrap();
    rig.stop().await;
    assert!(!rig.dir.path().join("observed-codex").exists());
}

#[tokio::test]
async fn ultrafast_admission_reports_a_ferric_change_during_discovery() {
    let mut rig = Rig::start_configured("", |_, _| {}, None, true).await;
    fs::write(rig.dir.path().join("observed-codex.disable-shim"), "").unwrap();
    let opened = rig
        .client
        .create_session(CreateSession {
            harness: HarnessRef {
                kind: HarnessKind::Codex,
                agent: None,
            },
            cwd: Some(rig.dir.path().to_owned()),
            worktree: None,
            model: Some("probe".into()),
            permission_mode: None,
            endpoint: None,
            title: None,
            initial_prompt: None,
            no_endpoint: true,
            reasoning_effort: None,
            plugins: Some(Vec::new()),
            mcp_servers: Some(Vec::new()),
            disabled_skills: Vec::new(),
            speed: Some(fleet_core::SessionSpeed::Ultrafast),
        })
        .await;
    rig.stop().await;
    assert!(rig.dir.path().join("observed-codex").exists());
    assert_refused(opened);
}

#[tokio::test]
async fn a_gateway_credential_reserves_a_build_variable_only_when_enabled() {
    check_build_credential("", true).await;
    check_build_credential("enabled = false", false).await;
}

async fn check_build_credential(build: &str, reserved: bool) {
    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
    };

    let mut rig = Rig::start(build, |_, _| {}).await;
    let id = fleet_core::EndpointId::new();
    rig.client
        .put_endpoint(EndpointProfile {
            id,
            name: "scratch".into(),
            api: EndpointApi::Anthropic,
            base_url: "http://127.0.0.1:9".into(),
            auth: EndpointAuth::Bearer {
                secret: SecretRef("env:FERRIC_REAL_CARGO".into()),
            },
            headers: std::collections::BTreeMap::new(),
            model_map: std::collections::BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Gateway,
        })
        .await
        .unwrap();
    let opened = rig.open_at(HarnessKind::Claude, None, Some(id)).await;
    rig.stop().await;
    if !reserved {
        opened.unwrap();
        return;
    }
    let message = opened.unwrap_err().to_string();
    assert!(
        message.contains("Gateway credentials cannot use an agent build variable"),
        "{message}"
    );
    assert!(!rig.dir.path().join("observed").exists());
}

#[tokio::test]
async fn fake_child_uses_new_ferric_exports_after_daemon_restart() {
    let mut rig = Rig::start("", |home, _| {
        script(
            &home.join("bin/cat"),
            r#"
printf '%s %s\n' "$CARGO_BUILD_JOBS" "$PATH" >> "$FERRIC_HOME/fake-child"
exec /bin/cat
"#,
        );
    })
    .await;
    rig.client
        .set_on_restart(Some(fleet_core::model::OnRestart::Manual))
        .await
        .unwrap();
    let session = rig
        .open_with(HarnessKind::Fake, Some("fake:proc=1"))
        .await
        .unwrap();
    let home = rig.dir.path().join("ferric's home");
    let observed = home.join("fake-child");
    let exports = home.join("env-output");
    let initial = format!("6 {}:/usr/bin:/bin\n", home.join("bin").display());
    super::wait_until("initial Fake child env", || {
        fs::read_to_string(&observed).is_ok_and(|record| record == initial)
    })
    .await;
    let next = fs::read_to_string(&exports)
        .unwrap()
        .replace("='6'", "='9'")
        .replace(":/usr/bin", ":/new:/usr/bin");
    fs::write(&exports, next).unwrap();
    rig.restart().await;
    rig.client
        .send_turn(session.id, TurnInput::text("resume probe"))
        .await
        .unwrap();
    let expected = format!(
        "{initial}9 {}:/new:/usr/bin:/bin\n",
        home.join("bin").display()
    );
    super::wait_until("resumed Fake child env", || {
        fs::read_to_string(&observed).is_ok_and(|record| record == expected)
    })
    .await;
    fs::write(home.join("doctor-exit"), "1").unwrap();
    rig.restart().await;
    let reopened = rig
        .client
        .send_turn(session.id, TurnInput::text("refusal probe"))
        .await;
    rig.stop().await;
    assert_refused(reopened);
    assert_eq!(fs::read_to_string(observed).unwrap(), expected);
}

fn assert_refused<T: std::fmt::Debug>(open: fleet_client::Result<T>) {
    let error = open.unwrap_err().to_string();
    assert!(error.contains("ferric setup"), "{error}");
    assert!(error.contains("[agents.build] enabled = false"), "{error}");
    assert_eq!(error.lines().count(), 1);
}

#[tokio::test]
async fn acp_refuses_if_ferric_becomes_unusable_during_initialize() {
    let mut rig = Rig::start_with_acp("", |_, _| {}, true).await;
    let root = rig.dir.path();
    fs::write(root.join("observed-acp.disable-shim"), "").unwrap();
    let opened = rig.open_with(HarnessKind::Acp, Some("observer")).await;
    rig.stop().await;
    assert_refused(opened);
    let root = rig.dir.path();
    assert!(root.join("observed-acp").exists());
    assert!(!root.join("observed-acp.requests").exists());
    assert_eq!(
        fs::metadata(root.join("ferric's home/bin/cargo"))
            .unwrap()
            .permissions()
            .mode()
            & 0o111,
        0
    );
}

#[tokio::test]
async fn malformed_ferric_output_refuses_session_open() {
    for change in [
        |env: &mut String| env.insert_str(0, "export CARGO='cargo'\n"),
        |env: &mut String| *env = env.replace("='6'", "='6'junk'"),
        |env: &mut String| env.retain(|_| false),
        |env: &mut String| env.insert_str(0, "export CARGO_BUILD_JOBS='6'\n"),
        |env: &mut String| {
            *env = env
                .lines()
                .filter(|line| !line.starts_with("export PATH="))
                .collect::<Vec<_>>()
                .join("\n");
        },
    ] {
        let mut rig = Rig::start("", |_, env| change(env)).await;
        let opened = rig.open().await;
        rig.stop().await;
        assert_refused(opened);
        assert!(!rig.dir.path().join("observed").exists());
    }
}

#[tokio::test]
async fn missing_and_unhealthy_installs_refuse_session_open() {
    let mut missing = Rig::start("", |home, _| {
        fs::remove_file(home.join("bin/ferric")).unwrap();
    })
    .await;
    let opened = missing.open().await;
    missing.stop().await;
    assert_refused(opened);

    let mut unhealthy = Rig::start("", |home, _| {
        fs::write(
            home.join("doctor-output"),
            r#"[{"name":"shim","status":"ok"},{"name":"pools","status":"fail","detail":"test failure"}]"#,
        )
        .unwrap();
        fs::write(home.join("doctor-exit"), "1").unwrap();
    })
    .await;
    let status = unhealthy.client.daemon_status().await.unwrap();
    let opened = unhealthy.open().await;
    unhealthy.stop().await;
    assert_refused(opened);
    let error = status.agent_build_error.unwrap();
    assert!(error.contains("failed check"), "{error}");
    assert!(error.contains("restart fleetd"), "{error}");

    let mut removed = Rig::start("", |_, _| {}).await;
    fs::remove_file(removed.dir.path().join("ferric's home/bin/cargo")).unwrap();
    let opened = removed.open().await;
    removed.stop().await;
    assert_refused(opened);
    assert!(!removed.dir.path().join("observed").exists());
}

#[tokio::test]
async fn a_changed_cargo_shim_refuses_session_open() {
    let mut rig = Rig::start("", |_, _| {}).await;
    let root = rig.dir.path();
    let bin = root.join("ferric's home/bin");
    let replacement = bin.join("cargo-next");
    script(&replacement, "exit 0\n");
    fs::rename(replacement, bin.join("cargo")).unwrap();
    let opened = rig.open().await;
    rig.stop().await;
    assert!(
        opened
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("restart fleetd")
    );
    assert_refused(opened);
    assert!(!rig.dir.path().join("observed").exists());
}

#[tokio::test]
async fn incomplete_doctor_reports_refuse_session_open() {
    for report in [
        "[]",
        r#"[{"name":"pools","status":"ok"}]"#,
        r#"[{"name":"shim","status":"ok"}]"#,
    ] {
        let mut rig = Rig::start("", |home, _| {
            fs::write(home.join("doctor-output"), report).unwrap();
        })
        .await;
        let status = rig.client.daemon_status().await.unwrap();
        let opened = rig.open().await;
        rig.stop().await;
        assert_refused(opened);
        assert!(status.agent_build_error.unwrap().contains("missing"));
        assert!(!rig.dir.path().join("observed").exists());
    }
}

#[tokio::test]
async fn unsuccessful_doctor_with_no_failed_check_refuses_session_open() {
    let mut rig = Rig::start("", |home, _| {
        fs::write(home.join("doctor-exit"), "2").unwrap();
    })
    .await;
    let log = fs::read_to_string(rig.dir.path().join("stderr")).unwrap();
    if !log.contains("ferric doctor did not succeed") {
        rig.stop().await;
        panic!("fleetd accepted a doctor report from an unsuccessful command");
    }
    let opened = rig.open().await;
    rig.stop().await;
    assert_refused(opened);
}
