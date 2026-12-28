//! Where Claude Code sessions read settings from (ARCHITECTURE section 7,
//! "Claude Code adapter"): a choice stored through `set_claude_setting_sources`
//! wins over `config.toml`, survives a restart, and reaches every Claude
//! process started after it (a new session, a resume) while an agent that is
//! running keeps what it was started with. A recording wrapper around the
//! fake harness, registered as the Claude family, shows exactly what each
//! launch was handed; no real `claude` runs.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::Capabilities;
use fleet_core::capabilities::ModelInfo;
use fleet_core::model::{HarnessKind, HarnessRef, Session, SessionState};
use fleet_core::setting_sources::SettingSources;
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::NativeSubagents::{self, Disabled, HarnessDefault, Unrestricted};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use fleet_proc::Supervisor;
use fleet_protocol::request::{CreateSession, RequestBody, StopScope};
use fleet_protocol::response::ResponseBody;
use fleet_protocol::{ClaudeSettingSources, SettingSourcesOrigin};
use parking_lot::Mutex;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

/// What each launch of a family was handed, in order.
type Launches = Arc<Mutex<Vec<(Option<SettingSources>, NativeSubagents)>>>;

/// The fake harness under another family's name, recording every launch.
struct Rec {
    inner: FakeDriver,
    kind: HarnessKind,
    launches: Launches,
}

#[async_trait]
impl HarnessDriver for Rec {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        Capabilities {
            native_subagents: self.kind == HarnessKind::Claude,
            ..self.inner.capabilities(agent)
        }
    }

    async fn models(&self, agent: Option<&str>) -> Vec<ModelInfo> {
        self.inner.models(agent).await
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.launches
            .lock()
            .push((spec.setting_sources, spec.native_subagents));
        self.inner.open(spec, sink).await
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    claude: Launches,
    fake: Launches,
    cwd: PathBuf,
    home: PathBuf,
    _tmp: TempDir,
}

fn sources(s: &str) -> SettingSources {
    s.parse().unwrap()
}

async fn open(home: PathBuf, config: Option<SettingSources>) -> (Arc<Kernel>, Launches, Launches) {
    let claude = Launches::default();
    let fake = Launches::default();
    let registry = DriverRegistry::new()
        .with(Arc::new(Rec {
            inner: FakeDriver::default(),
            kind: HarnessKind::Claude,
            launches: Arc::clone(&claude),
        }))
        .with(Arc::new(Rec {
            inner: FakeDriver::default(),
            kind: HarnessKind::Fake,
            launches: Arc::clone(&fake),
        }));
    let config = DaemonConfig {
        limits: Limits {
            idle_park_after: Duration::from_hours(1),
            ..Limits::default()
        }
        .into(),
        fetch_interval: Duration::from_hours(24),
        claude_setting_sources: config,
        ..DaemonConfig::default()
    };
    let kernel =
        fleet_daemon::test_support::open(Paths::new(home), config, registry, Supervisor::new())
            .await
            .expect("kernel opens");
    (kernel, claude, fake)
}

async fn rig(config: Option<SettingSources>) -> Rig {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    let home = root.join("fleet");
    let (kernel, claude, fake) = open(home.clone(), config).await;
    Rig {
        kernel,
        claude,
        fake,
        cwd,
        home,
        _tmp: tmp,
    }
}

impl Rig {
    async fn get(&self) -> ClaudeSettingSources {
        match self
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::GetClaudeSettingSources,
            )
            .await
            .unwrap()
        {
            ResponseBody::ClaudeSettingSources(info) => info,
            other => panic!("unexpected answer {other:?}"),
        }
    }

    async fn set(&self, sources: Option<SettingSources>) -> ClaudeSettingSources {
        match self
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::SetClaudeSettingSources { sources },
            )
            .await
            .unwrap()
        {
            ResponseBody::ClaudeSettingSources(info) => info,
            other => panic!("unexpected answer {other:?}"),
        }
    }

    async fn restart(&mut self, config: Option<SettingSources>) {
        self.kernel.shutdown().await;
        let (kernel, claude, fake) = open(self.home.clone(), config).await;
        self.kernel = kernel;
        self.claude = claude;
        self.fake = fake;
    }

    async fn create(&self, kind: HarnessKind, disable_native_subagents: Option<bool>) -> Session {
        let req = CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: fleet_core::capabilities::HarnessSelection::from_parts(
                None,
                disable_native_subagents,
            )
            .unwrap(),
            speed: None,
            mcp_servers: None,
            harness: HarnessRef::new(kind),
            worktree: None,
            cwd: Some(self.cwd.clone()),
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
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap()
    }

    async fn wait_state(&self, session: &Session, want: SessionState) {
        let start = Instant::now();
        while self.kernel.sessions.get(session.id).await.unwrap().state != want {
            assert!(start.elapsed() < WAIT, "timed out waiting for {want:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

#[tokio::test]
async fn a_stored_choice_wins_over_config_survives_a_restart_and_resets_to_config() {
    let config = Some(sources("user"));
    let mut rig = rig(config).await;
    assert_eq!(
        rig.get().await,
        ClaudeSettingSources {
            sources: sources("user"),
            origin: SettingSourcesOrigin::Config,
            config,
        }
    );

    let chosen = rig.set(Some(sources("project,local"))).await;
    assert_eq!(
        (chosen.sources, chosen.origin),
        (sources("project,local"), SettingSourcesOrigin::Stored)
    );

    // fleetd restarted with the same config.toml: the choice is still there.
    rig.restart(config).await;
    assert_eq!(
        rig.get().await,
        ClaudeSettingSources {
            sources: sources("project,local"),
            origin: SettingSourcesOrigin::Stored,
            config,
        }
    );

    // "None" is a choice like any other, and it outranks the config too.
    let none = rig.set(Some(SettingSources::NONE)).await;
    assert_eq!(
        (none.sources, none.origin),
        (SettingSources::NONE, SettingSourcesOrigin::Stored)
    );

    // A reset forgets the stored choice, for good: config.toml applies.
    let reset = rig.set(None).await;
    assert_eq!(
        (reset.sources, reset.origin),
        (sources("user"), SettingSourcesOrigin::Config)
    );
    rig.restart(config).await;
    assert_eq!(rig.get().await.origin, SettingSourcesOrigin::Config);

    // Without the key in config.toml, a reset loads nothing.
    rig.restart(None).await;
    assert_eq!(
        rig.get().await,
        ClaudeSettingSources {
            sources: SettingSources::NONE,
            origin: SettingSourcesOrigin::Default,
            config: None,
        }
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_change_reaches_the_next_claude_launch_and_leaves_a_live_agent_alone() {
    let rig = rig(None).await;

    // Before any choice: Claude is handed "none" explicitly; other families
    // are handed nothing at all.
    let first = rig.create(HarnessKind::Claude, Some(true)).await;
    rig.wait_state(&first, SessionState::Idle).await;
    let other = rig.create(HarnessKind::Fake, None).await;
    rig.wait_state(&other, SessionState::Idle).await;
    assert_eq!(*rig.claude.lock(), [(Some(SettingSources::NONE), Disabled)]);
    assert_eq!(*rig.fake.lock(), [(None, HarnessDefault)]);

    // The change: the live agent is not restarted, the next one gets it.
    rig.set(Some(sources("project"))).await;
    assert_eq!(rig.claude.lock().len(), 1, "a live agent was relaunched");
    assert_eq!(
        rig.kernel.sessions.get(first.id).await.unwrap().state,
        SessionState::Idle
    );
    let second = rig.create(HarnessKind::Claude, Some(false)).await;
    rig.wait_state(&second, SessionState::Idle).await;
    assert_eq!(
        *rig.claude.lock(),
        [
            (Some(SettingSources::NONE), Disabled),
            (Some(sources("project")), Unrestricted)
        ]
    );

    // The first agent picks the change up when it next starts: a resume.
    rig.kernel.sessions.park(first.id).await.unwrap();
    rig.wait_state(&first, SessionState::Parked).await;
    rig.set(Some(sources("project,local"))).await;
    rig.kernel
        .sessions
        .resume(&RequestCtx::internal(), first.id, StopScope::Session)
        .await
        .unwrap();
    rig.wait_state(&first, SessionState::Idle).await;
    assert_eq!(
        rig.claude.lock().last().copied(),
        Some((Some(sources("project,local")), Disabled))
    );
    assert_eq!(rig.claude.lock().len(), 3);
    let inherited = rig.create(HarnessKind::Claude, None).await;
    rig.wait_state(&inherited, SessionState::Idle).await;
    assert_eq!(rig.claude.lock().last().unwrap().1, HarnessDefault);
    assert_eq!(
        *rig.fake.lock(),
        [(None, HarnessDefault)],
        "other families are never told"
    );
    rig.kernel.shutdown().await;
}
