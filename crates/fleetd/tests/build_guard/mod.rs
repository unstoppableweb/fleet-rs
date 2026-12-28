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
  env) probe=env ;;
  'doctor --json') probe=doctor ;;
  *) exit 2 ;;
esac
printf '%s\n' "$probe" >> "$FERRIC_HOME/calls"
/usr/bin/env > "$FERRIC_HOME/$probe-observed"
if [ "$probe" = env ]; then printf '%s' "$PATH" > "$FERRIC_HOME/env-input-path"; fi
/bin/cat "$FERRIC_HOME/$probe-output" || exit $?
if [ "$probe" = doctor ]; then exit "$(/bin/cat "$FERRIC_HOME/doctor-exit")"; fi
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
    *'"config/read"'*) result='{"config":{}}' ;;
    *'"skills/list"'*) result='{"data":[]}' ;;
    *'"thread/unsubscribe"'*) result='{}' ;;
    *'"model/list"'*)
      if [ -f "$OBSERVATION.disable-shim" ]; then
        /bin/chmod a-x "${OBSERVATION%/*}/ferric's home/bin/cargo" || exit 2
      fi
      result='{"data":[{"id":"probe","model":"probe","displayName":"Probe","description":"Fixture"}]}' ;;
    *'"thread/start"'*)
      printf '%s\n' "$PATH" "${FERRIC_PRUNE_SWEEP-unset}" "${FLEET_BUILD_SLOTS-unset}" "${FLEET_BUILD_SLOT_DIR-unset}" "${FLEET_BUILD_SLOT_HELD-unset}" "${FLEET_BUILD_SLOT_EXTRA-unset}" "${FERRIC_SHIM_DEPTH-unset}" "${FERRIC_SHIM_CHAIN-unset}" "${FERRIC_BUILD_TOKEN-unset}" "${FERRIC_SLOT_HELD-unset}" "${CARGO-unset}" "${UNRELATED_TEST_KEY-unset}" > "$OBSERVATION.thread-start"
      result='{"thread":{"id":"probe"}}' ;;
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
const FALLBACKS: &str = "/opt/homebrew/bin:/usr/local/bin";
const REAL_CARGO_SAMPLE: &str = "fleet-probe-fixture-value";
const KACHE_SAMPLE: &str = "fleet-kache-fixture-value";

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
        Self::start_with_build(
            Some(&format!("enabled = true\n{build}")),
            configure,
            acp_path,
            codex,
        )
        .await
    }

    async fn start_with_build(
        build: Option<&str>,
        configure: impl FnOnce(&Path, &mut String),
        acp_path: Option<&str>,
        codex: bool,
    ) -> Self {
        use std::fmt::Write as _;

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
            "[claude]\nbinary = \"{}/claude\"\n[codex]\nenabled = {codex}\nbinary = \"{}/codex\"\n",
            home.display(),
            home.display(),
        );
        if let Some(build) = build {
            writeln!(
                config,
                "[agents.build]\nferric_home = {:?}\n{build}",
                ferric.to_str().unwrap()
            )
            .unwrap();
        }
        if codex {
            script(
                &home.join("codex"),
                &format!("OBSERVATION=\"{}/observed-codex\"\n{CODEX}", home.display()),
            );
        }
        if let Some(acp_path) = acp_path {
            script(&home.join("acp-observer"), ACP);
            write!(config, "\n[[acp.custom]]\nid = \"observer\"\ncommand = \"{}/acp-observer\"\n[acp.custom.env]\nPATH = \"{acp_path}\"\nOBSERVATION = \"{}/observed-acp\"\nFLEET_BUILD_SLOT_CUSTOM_ONLY = \"stale\"\n", home.display(), home.display()).unwrap();
            writeln!(config, "FERRIC_KACHE = \"agent\"").unwrap();
            for name in STALE_VARIABLES {
                writeln!(config, "{name} = \"stale\"").unwrap();
            }
        }
        fs::write(home.join("config.toml"), config).unwrap();
        let (daemon, client) = start_daemon(home, None).await;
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
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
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
        (self.daemon, self.client) = start_daemon(self.dir.path(), None).await;
    }
}

async fn start_daemon(home: &Path, ferric_home: Option<&str>) -> (super::Daemon, Client) {
    let mut command = super::command(home);
    let alias = home.join("inherited-shim-alias");
    let path = std::env::join_paths(
        [home.join("build-guard/bin")]
            .into_iter()
            .chain(alias.is_symlink().then_some(alias))
            .chain(["/usr/bin".into(), "/bin".into()]),
    )
    .unwrap();
    command.envs(STALE_VARIABLES.iter().map(|name| (name, "stale")));
    command.envs(OWNER_VARIABLES.iter().map(|name| (name, "owner")));
    command
        .env_remove("FLEET_BUILD_SLOT_HELD")
        .env("HOME", home)
        .env("TMPDIR", home)
        .env("LANG", "C")
        .env("PATH", path)
        .env("FERRIC_HOME", home.join("must-not-use"))
        .env("FERRIC_REAL_CARGO", REAL_CARGO_SAMPLE)
        .env("FERRIC_KACHE", KACHE_SAMPLE)
        .env("LC_CTYPE", "C")
        .env("LC_FLEET_FIXTURE", "sample")
        .env("UNRELATED_TEST_KEY", "sample")
        .env("CLAUDE_TEST_OBSERVATION", home.join("observed"))
        .env("FLEET_VAULT_KEYS", "ephemeral")
        .stderr(Stdio::from(fs::File::create(home.join("stderr")).unwrap()));
    if let Some(ferric_home) = ferric_home {
        command.env("FERRIC_HOME", ferric_home);
    }
    let file = home.join("build-guard/claude-env.sh");
    if file.is_file() {
        command.env("CLAUDE_ENV_FILE", file);
    }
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
async fn prune_sweep_false() {
    check_sweep("prune_sweep = false", "0").await;
}

#[tokio::test]
async fn prune_sweep_true() {
    check_sweep("prune_sweep = true", "1").await;
}

async fn check_sweep(build: &str, expected: &str) {
    let mut rig = Rig::start(build, |_, _| {}).await;
    rig.open().await.unwrap();
    rig.stop().await;
    let root = rig.dir.path();
    let observed = fs::read_to_string(root.join("observed")).unwrap();
    assert_eq!(observed.lines().nth(7), Some(expected));
    let script = fs::read_to_string(root.join("claude-env.sh")).unwrap();
    assert!(script.contains(&format!("export FERRIC_PRUNE_SWEEP='{expected}'")));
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
    assert_eq!(
        lines[0],
        format!("{}:/usr/bin:/bin:{FALLBACKS}", bin.display())
    );
    assert_eq!(lines[1], root.join("ferric's home").to_str().unwrap());
    assert_eq!(lines[2..4], ["6", "0"]);
    assert_eq!(
        lines[5..],
        [REAL_CARGO_SAMPLE, "owner", "owner", KACHE_SAMPLE]
    );
    let file = Path::new(lines[4]);
    assert_eq!(
        fs::metadata(file).unwrap().permissions().mode() & 0o777,
        0o400
    );
    source_claude_env(file, &[lines[0], lines[1], "6"]);
    let mut acp_lines = acp.lines();
    assert_eq!(
        acp_lines.next().unwrap(),
        format!("{}:/custom:/usr/bin:/bin:{FALLBACKS}", bin.display())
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

#[tokio::test]
async fn ferric_probes_receive_only_allowed_environment() {
    let mut rig = Rig::start("", |_, _| {}).await;
    rig.restart().await;
    rig.stop().await;
    let home = rig.dir.path().join("ferric's home");
    let marker = format!("FERRIC_REAL_CARGO={REAL_CARGO_SAMPLE}");
    for probe in ["env", "doctor"] {
        let observed = fs::read_to_string(home.join(format!("{probe}-observed"))).unwrap();
        assert!(observed.lines().any(|line| line == "LC_CTYPE=C"));
        assert_eq!(
            observed.lines().any(|line| line == marker),
            probe == "doctor"
        );
        for name in [
            "FERRIC_PRUNE_SWEEP=",
            "FERRIC_SPACE_FLOORS=",
            "UNRELATED_TEST_KEY=",
            "LC_FLEET_FIXTURE=",
        ] {
            assert!(!observed.lines().any(|line| line.starts_with(name)));
        }
    }
}

#[tokio::test]
async fn probes_use_limited_settings_when_the_store_is_missing() {
    let mut rig = Rig::start("", |_, _| {}).await;
    assert_limited_probes(&mut rig, "The store is missing.").await;
}

#[tokio::test]
async fn probes_use_limited_settings_before_store_migration() {
    let mut original = Vec::new();
    let mut rig = Rig::start("", |ferric, _| {
        let path = ferric.parent().unwrap().join("fleet.db");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(include_str!(
                "../../../fleet-store/src/migrations/0001_init.sql"
            ))
            .unwrap();
            conn.pragma_update(None, "user_version", 1).unwrap();
        }
        original = fs::read(path).unwrap();
        let copy = r#"/bin/cat "$FERRIC_HOME/../fleet.db" > "$FERRIC_HOME/$1-db" || exit $?"#;
        script(&ferric.join("bin/ferric"), &format!("{copy}\n{FERRIC}"));
    })
    .await;
    assert_limited_probes(&mut rig, "The store schema is older.").await;
    let ferric = rig.dir.path().join("ferric's home");
    for probe in ["env", "doctor"] {
        assert_eq!(
            fs::read(ferric.join(format!("{probe}-db"))).unwrap(),
            original
        );
    }
}

async fn assert_limited_probes(rig: &mut Rig, warning: &str) {
    let status = rig.client.daemon_status().await.unwrap();
    rig.stop().await;
    assert!(status.agent_build_error.is_none());
    let home = rig.dir.path();
    let ferric = home.join("ferric's home");
    let log = fs::read_to_string(home.join("stderr")).unwrap();
    assert_eq!(log.matches(warning).count(), 1);
    for probe in ["env", "doctor"] {
        let observed = fs::read_to_string(ferric.join(format!("{probe}-observed"))).unwrap();
        for expected in [
            format!("HOME={}", home.display()),
            format!("TMPDIR={}", home.display()),
            format!("FERRIC_HOME={}", ferric.display()),
            "PATH=/usr/bin:/bin".to_owned(),
            "LANG=C".to_owned(),
        ] {
            assert!(observed.lines().any(|line| line == expected));
        }
        assert!(!observed.contains(REAL_CARGO_SAMPLE));
        assert!(!observed.contains(KACHE_SAMPLE));
        assert!(
            !observed
                .lines()
                .filter_map(|line| line.split_once('='))
                .any(|(name, _)| name.starts_with("LC_") || OWNER_VARIABLES.contains(&name))
        );
    }
}

#[tokio::test]
async fn persisted_endpoint_setting_stays_out_of_both_probes() {
    let mut rig = Rig::start_with_build(Some("enabled = false"), |_, _| {}, None, false).await;
    rig.client
        .put_endpoint(build_variable_endpoint())
        .await
        .unwrap();
    let home = rig.dir.path();
    let file = home.join("config.toml");
    let config = fs::read_to_string(&file).unwrap();
    let config = config.strip_suffix("enabled = false\n").unwrap();
    fs::write(file, format!("{config}enabled = true\n")).unwrap();
    rig.restart().await;
    assert!(
        rig.client
            .daemon_status()
            .await
            .unwrap()
            .agent_build_error
            .is_none()
    );
    rig.stop().await;
    let home = rig.dir.path().join("ferric's home");
    for probe in ["env", "doctor"] {
        let observed = fs::read_to_string(home.join(format!("{probe}-observed"))).unwrap();
        assert!(!observed.contains(REAL_CARGO_SAMPLE));
        assert!(
            !observed
                .lines()
                .any(|line| line.starts_with("FERRIC_REAL_CARGO="))
        );
    }
}

#[tokio::test]
async fn agent_path_omits_retired_shims_with_or_without_ferric() {
    for enabled in [false, true] {
        let mut rig = Rig::start_with_build(
            Some(&format!("enabled = {enabled}")),
            |home, _| {
                let root = home.parent().unwrap();
                let old_bin = root.join("build-guard/bin");
                fs::create_dir_all(&old_bin).unwrap();
                std::os::unix::fs::symlink(old_bin, root.join("inherited-shim-alias")).unwrap();
                fs::write(root.join("build-guard/claude-env.sh"), "").unwrap();
            },
            None,
            false,
        )
        .await;
        rig.open().await.unwrap();
        rig.stop().await;
        let observed = fs::read_to_string(rig.dir.path().join("observed")).unwrap();
        let expected = if enabled {
            format!(
                "{}:/usr/bin:/bin:{FALLBACKS}",
                rig.dir.path().join("ferric's home/bin").display()
            )
        } else {
            format!("/usr/bin:/bin:{FALLBACKS}")
        };
        assert_eq!(observed.lines().next(), Some(expected.as_str()));
        if enabled {
            let path =
                fs::read_to_string(rig.dir.path().join("ferric's home/env-input-path")).unwrap();
            assert_eq!(path, "/usr/bin:/bin");
        } else {
            assert_eq!(observed.lines().nth(4), Some("unset"));
        }
    }
}

#[tokio::test]
async fn disabled_build_guard_opens_acp_and_retires_slot_settings() {
    for build in [None, Some("enabled = false")] {
        let mut rig = Rig::start_with_build(
            build,
            |home, _| {
                fs::remove_file(home.join("bin/ferric")).unwrap();
            },
            Some("/custom"),
            false,
        )
        .await;
        let status = rig.client.daemon_status().await.unwrap();
        let opened = rig.open_with(HarnessKind::Acp, Some("observer")).await;
        rig.stop().await;
        opened.unwrap();
        assert!(status.agent_build_error.is_none());
        assert!(!rig.dir.path().join("ferric's home/calls").exists());
        let env = fs::read_to_string(rig.dir.path().join("observed-acp")).unwrap();
        let lines: Vec<_> = env.lines().collect();
        assert_eq!(lines[0], format!("/custom:{FALLBACKS}"));
        assert_eq!(&lines[2..6], ["unset"; 4]);
        assert_eq!(lines[11], "unset");
    }
}

fn source_claude_env(file: &Path, expected: &[&str]) {
    let env = fs::read_to_string(file).unwrap();
    let cmd = format!(
        r#"{env} && printf '%s\n' "$PATH" "$FERRIC_HOME" "${{CARGO_BUILD_JOBS-unset}}" "${{CARGO-unset}}" "${{FERRIC_SLOT_HELD-unset}}" "${{FLEET_BUILD_SLOTS-unset}}" "${{FLEET_BUILD_SLOT_DIR-unset}}" "${{FLEET_BUILD_SLOT_HELD-unset}}" "${{FLEET_BUILD_SLOT_EXTRA-unset}}""#
    );
    let zsh = std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
        .chain(["/bin".into(), "/usr/bin".into()])
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join("zsh"))
        .find(|path| path.is_file());
    if zsh.is_none() {
        eprintln!("Skipping zsh: not installed");
    }
    for shell in [std::path::PathBuf::from("/bin/sh")].into_iter().chain(zsh) {
        let mut command = std::process::Command::new(&shell);
        if shell.ends_with("zsh") {
            command.arg("-f");
        }
        let output = command
            .env_clear()
            .env("PATH", "/login/bin:/login/build-guard/bin:/usr/bin:/bin")
            .env("CARGO_BUILD_JOBS", "99")
            .envs(STALE_VARIABLES.iter().map(|name| (name, "stale")))
            .args(["-c", &cmd])
            .output()
            .unwrap();
        assert!(output.status.success());
        let text = String::from_utf8(output.stdout).unwrap();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(
            &lines[..3],
            expected,
            "Claude shell must restore the prepared PATH and Ferric values"
        );
        assert_eq!(lines[3..], ["unset"; 6]);
    }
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
    let home = rig.dir.path().join("ferric's home");
    let path = format!("{}:/usr/bin:/bin:{FALLBACKS}", home.join("bin").display());
    source_claude_env(
        &rig.dir.path().join("claude-env.sh"),
        &[&path, home.to_str().unwrap(), "unset"],
    );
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
            "{}\n{}:/usr/bin:/bin:{FALLBACKS}\n6\n",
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
async fn codex_thread_start_uses_the_guarded_process_environment() {
    let mut rig = Rig::start_configured("", |_, _| {}, None, true).await;
    let opened = rig.open_with(HarnessKind::Codex, None).await;
    rig.stop().await;
    assert_eq!(opened.unwrap().native.id.as_deref(), Some("probe"));
    let root = rig.dir.path();
    let env = fs::read_to_string(root.join("observed-codex.thread-start")).unwrap();
    let mut lines = env.lines();
    let path = format!(
        "{}:/usr/bin:/bin:{FALLBACKS}",
        root.join("ferric's home/bin").display()
    );
    assert_eq!(lines.next(), Some(path.as_str()));
    assert_eq!(lines.next(), Some("owner"));
    assert!(lines.eq(std::iter::repeat_n("unset", STALE_VARIABLES.len() + 1)));
}

#[tokio::test]
async fn ultrafast_admission_reports_a_ferric_change_during_discovery() {
    let mut rig = Rig::start_configured("", |_, _| {}, None, true).await;
    fs::write(rig.dir.path().join("observed-codex.disable-shim"), "").unwrap();
    let opened = rig
        .client
        .create_session(CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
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
async fn gateway_build_variables_are_reserved_only_when_enabled() {
    check_build_variable("enabled = true", true).await;
    check_build_variable("enabled = false", false).await;
}

async fn check_build_variable(build: &str, reserved: bool) {
    let mut rig = Rig::start_with_build(Some(build), |_, _| {}, None, false).await;
    let profile = build_variable_endpoint();
    let id = profile.id;
    rig.client.put_endpoint(profile).await.unwrap();
    let opened = rig.open_at(HarnessKind::Claude, None, Some(id)).await;
    rig.stop().await;
    if !reserved {
        opened.unwrap();
        return;
    }
    let message = opened.unwrap_err().to_string();
    assert!(
        message.contains("The selected endpoint cannot use an agent build variable"),
        "{message}"
    );
    assert!(!rig.dir.path().join("observed").exists());
}

fn build_variable_endpoint() -> fleet_core::endpoint::EndpointProfile {
    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
    };

    EndpointProfile {
        id: fleet_core::EndpointId::new(),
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
    }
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
    let initial = format!(
        "6 {}:/usr/bin:/bin:{FALLBACKS}\n",
        home.join("bin").display()
    );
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
        "{initial}9 {}:/new:/usr/bin:/bin:{FALLBACKS}\n",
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
async fn oversized_output_refuses_startup_and_names_the_probe() {
    for (probe, redirect) in [("env", ""), ("doctor --json", ">&2")] {
        let mut rig = Rig::start("", |home, _| {
            fs::write(home.join("oversized-output"), vec![b'x'; 64 * 1024 + 1]).unwrap();
            script(&home.join("bin/ferric"), &format!(
                "if [ \"$*\" = {probe:?} ]; then\n/bin/cat \"$FERRIC_HOME/oversized-output\" {redirect}\nexit 0\nfi\n{FERRIC}"
            ));
        }).await;
        let error = rig
            .client
            .daemon_status()
            .await
            .unwrap()
            .agent_build_error
            .unwrap();
        let opened = rig.open().await;
        rig.stop().await;
        assert_refused(opened);
        assert!(error.contains(&format!("ferric {probe}: probe output exceeds 64 KiB")));
        assert!(!rig.dir.path().join("observed").exists());
    }
}

#[tokio::test]
async fn ferric_refusal_names_settings_not_values() {
    let mut missing = Rig::start("", |home, _| {
        fs::remove_file(home.join("bin/ferric")).unwrap();
    })
    .await;
    let value = missing.dir.path().to_str().unwrap().to_owned();
    check_refusal_diagnostics(&mut missing, &value).await;

    let mut invalid = Rig::start_with_build(None, |_, _| {}, None, false).await;
    invalid.stop().await;
    let home = invalid.dir.path();
    let file = home.join("config.toml");
    let mut config = fs::read_to_string(&file).unwrap();
    config.push_str("\n[agents.build]\nenabled = true\n");
    fs::write(file, config).unwrap();
    let value = "sample-invalid:setting-value";
    (invalid.daemon, invalid.client) = start_daemon(home, Some(value)).await;
    check_refusal_diagnostics(&mut invalid, value).await;
}

async fn check_refusal_diagnostics(rig: &mut Rig, value: &str) {
    let status = rig
        .client
        .daemon_status()
        .await
        .unwrap()
        .agent_build_error
        .unwrap();
    let error = rig.open().await.unwrap_err().to_string();
    rig.stop().await;
    let log = fs::read_to_string(rig.dir.path().join("stderr")).unwrap();
    let line = log
        .lines()
        .find(|line| line.contains("agent session opens are disabled"))
        .unwrap();
    for diagnostic in [&status, &error, line] {
        assert!(diagnostic.contains("FERRIC_HOME"));
        assert!(diagnostic.contains("[agents.build] ferric_home"));
        assert!(!diagnostic.contains(value));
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
    assert!(error.contains("after the person restarts Fleet"), "{error}");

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
            .contains("after the person restarts Fleet")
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
