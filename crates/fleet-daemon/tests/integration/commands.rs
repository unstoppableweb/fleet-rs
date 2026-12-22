//! A session's skills and commands (the composer's `/` menu), end to end
//! through a real server and `fleet-client` with the fake harness: what the
//! harness reports, what a client is told, and when.
//!
//! The fake reports a small fixed set at open with `fake:commands=1`
//! (`dollar=1` for Codex's syntax). A [`GateDriver`] wraps it so a test can
//! hold that report back, which is how "no report of its own yet" is staged.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::wait;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_client::{Client, OpenOptions, OpenedSession, SubscriptionItem};
use fleet_core::commands::{
    CommandInfo, CommandKind, CommandReport, CommandSyntax, SessionCommands,
};
use fleet_core::model::{HarnessKind, HarnessRef, Session, SessionState};
use fleet_core::plugins::{PluginEntry, PluginPatch, PluginSource, SkillRef};
use fleet_core::{Capabilities, SessionId};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::server::{Server, ServerOptions};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::FakeDriver;
use fleet_harness::sink::{DEFAULT_SINK_CAPACITY, channel};
use fleet_harness::{
    EventSink, HarnessDriver, HarnessError, HarnessEvent, HarnessSession, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, RequestBody};
use tempfile::TempDir;
use tokio::sync::watch;

const WAIT: Duration = Duration::from_secs(20);
/// How long "nothing more arrives" is observed for.
const QUIET: Duration = Duration::from_millis(400);

const REPORTS: &str = "fake:commands=1";
const REPORTS_DOLLAR: &str = "fake:commands=1,dollar=1";
const FAKE_NAMES: [&str; 3] = ["compact", "init", "review"];
const PLUGIN: &str = "fleet-codeword";

// ---- a harness whose command report can be held back -------------------------------

/// The fake harness with a gate in front of its command report: while the gate
/// is closed the `HarnessEvent::Commands` of every session is held; everything
/// else flows.
struct GateDriver {
    inner: FakeDriver,
    kind: HarnessKind,
    gate: watch::Sender<bool>,
    extra_command: Option<CommandInfo>,
}

#[async_trait]
impl HarnessDriver for GateDriver {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.inner.capabilities(agent)
    }

    fn command_syntax(&self, agent: Option<&str>) -> CommandSyntax {
        self.inner.command_syntax(agent)
    }

    async fn open(
        &self,
        mut spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let (inner_sink, mut stream) = channel(DEFAULT_SINK_CAPACITY);
        let mut extra_commands: Vec<_> = self.extra_command.iter().cloned().collect();
        if self.kind == HarnessKind::Acp {
            spec.harness.agent = Some(REPORTS.into());
            extra_commands.extend(spec.plugin_roots.iter().flat_map(|root| {
                std::fs::read_dir(root.join("skills"))
                    .into_iter()
                    .flatten()
                    .filter_map(Result::ok)
                    .filter(|entry| entry.path().join("SKILL.md").is_file())
                    .filter_map(|entry| entry.file_name().into_string().ok())
                    .map(|name| CommandInfo::new(name, CommandKind::Skill))
            }));
        }
        let session = self.inner.open(spec, inner_sink).await?;
        let mut gate = self.gate.subscribe();
        tokio::spawn(async move {
            while let Some(mut event) = stream.recv().await {
                if let HarnessEvent::Commands(report) = &mut event {
                    let _ = gate.wait_for(|open| *open).await;
                    if !extra_commands.is_empty() {
                        let commands = std::mem::take(&mut report.commands);
                        *report = CommandReport::new(
                            report.syntax,
                            commands.into_iter().chain(extra_commands.iter().cloned()),
                        );
                    }
                }
                if sink.send(event).await.is_err() {
                    break;
                }
            }
        });
        Ok(session)
    }
}

// ---- rig --------------------------------------------------------------------------

struct Rig {
    kernel: Arc<Kernel>,
    client: Client,
    gate: watch::Sender<bool>,
    root: PathBuf,
    stop: tokio_util::sync::CancellationToken,
    task: tokio::task::JoinHandle<Result<(), fleet_daemon::server::ServerError>>,
    _tmp: TempDir,
}

async fn rig() -> Rig {
    rig_with_extra_command(None).await
}

async fn rig_with_extra_command(extra_command: Option<CommandInfo>) -> Rig {
    rig_with_commands(HarnessKind::Fake, extra_command).await
}

async fn rig_with_commands(kind: HarnessKind, extra_command: Option<CommandInfo>) -> Rig {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let home = root.join("fleet");
    let config = DaemonConfig {
        limits: Limits {
            idle_park_after: Duration::from_hours(1),
            ..Limits::default()
        }
        .into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    let (gate, _) = watch::channel(true);
    let registry = DriverRegistry::new().with(Arc::new(GateDriver {
        inner: FakeDriver::default(),
        kind,
        gate: gate.clone(),
        extra_command,
    }));
    let kernel =
        fleet_daemon::test_support::open(Paths::new(&home), config, registry, Supervisor::new())
            .await
            .expect("kernel opens");
    let server = Server::bind(Arc::clone(&kernel), ServerOptions::default())
        .await
        .expect("server binds");
    let stop = server.stop_token();
    let task = tokio::spawn(server.run());
    let options = fleet_client::ConnectOptions::default().subscription_queue(4_096);
    let client = Client::connect_with(&fleet_client::Paths::new(&home), &options)
        .await
        .expect("connect");
    Rig {
        kernel,
        client,
        gate,
        root,
        stop,
        task,
        _tmp: tmp,
    }
}

impl Rig {
    async fn finish(self) {
        self.stop.cancel();
        let _ = tokio::time::timeout(WAIT, self.task).await;
    }

    fn dir(&self, name: &str) -> PathBuf {
        let dir = self.root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    async fn create(&self, agent: &str, cwd: &Path) -> Session {
        self.create_for(HarnessKind::Fake, agent, cwd).await
    }

    async fn create_for(&self, kind: HarnessKind, agent: &str, cwd: &Path) -> Session {
        self.create_with_plugins(kind, agent, cwd, None).await
    }

    async fn create_with_plugins(
        &self,
        kind: HarnessKind,
        agent: &str,
        cwd: &Path,
        plugins: Option<Vec<compact_str::CompactString>>,
    ) -> Session {
        self.client
            .create_session(CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                speed: None,
                mcp_servers: None,
                harness: HarnessRef {
                    kind,
                    agent: Some(agent.into()),
                },
                worktree: None,
                cwd: Some(cwd.to_path_buf()),
                model: None,
                reasoning_effort: None,
                permission_mode: None,
                endpoint: None,
                title: None,
                no_endpoint: false,
                disable_native_subagents: None,
                plugins,
                disabled_skills: Vec::new(),
                initial_prompt: None,
            })
            .await
            .expect("create session")
    }

    /// The commands of `id` once the daemon has a harness list for it.
    async fn loaded(&self, id: SessionId) -> SessionCommands {
        let start = Instant::now();
        loop {
            let set = self.client.session_commands(id).await.expect("commands");
            if set.loaded {
                return set;
            }
            assert!(start.elapsed() < WAIT, "the harness never reported");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn open(&self, id: SessionId) -> OpenedSession {
        self.client
            .open_session_with(
                id,
                10,
                OpenOptions {
                    include_deltas: false,
                    include_commands: true,
                },
            )
            .await
            .expect("open session")
    }

    async fn add_plugin(&self, dir: &Path) -> PluginEntry {
        self.client
            .add_plugin(PluginSource::Path {
                path: dir.to_path_buf(),
                root: None,
            })
            .await
            .expect("add plugin")
    }

    async fn patch(&self, id: SessionId, patch: PluginPatch) {
        self.client
            .update_session_plugins(id, patch)
            .await
            .expect("update plugins");
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.client.get_session(id).await.unwrap().state
    }
}

fn codeword_fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../fleet-plugins/tests/fixtures/codeword/claude")
}

/// A private copy of the fixture, so a test can change the plugin's content.
fn codeword_copy(into: &Path) -> PathBuf {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap().flatten() {
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), &target).unwrap();
            }
        }
    }
    let dir = into.join("codeword-copy");
    copy(&codeword_fixture(), &dir);
    dir
}

fn names(set: &SessionCommands) -> Vec<&str> {
    set.commands.iter().map(|c| c.name.as_str()).collect()
}

fn plugin_names(set: &SessionCommands) -> Vec<&str> {
    set.commands
        .iter()
        .map(|c| c.name.as_str())
        .filter(|n| n.starts_with("fleet-codeword:"))
        .collect()
}

fn entry<'a>(set: &'a SessionCommands, name: &str) -> &'a fleet_core::commands::CommandInfo {
    set.commands
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("`{name}` missing from {:?}", names(set)))
}

/// The next `session_commands` event of the subscription newer than
/// `floor`, as a client applies them: one with a revision at or below what it
/// already holds (the snapshot, or an earlier event) is stale and skipped. A
/// stale one can follow the snapshot because the subscription is registered
/// before the snapshot is computed.
async fn next_set(view: &mut OpenedSession, floor: u64) -> SessionCommands {
    loop {
        let mut changes = Vec::new();
        let item = tokio::time::timeout(WAIT, view.next_item(&mut changes))
            .await
            .expect("timed out waiting for a command set")
            .expect("subscription ended");
        if let SubscriptionItem::Event(envelope) = item
            && let EventBody::SessionCommands(set) = envelope.body
            && set.rev > floor
        {
            return set;
        }
    }
}

/// Every command set that arrives until `QUIET` passes without one.
async fn sets_until_quiet(view: &mut OpenedSession) -> Vec<SessionCommands> {
    let mut out = Vec::new();
    loop {
        let mut changes = Vec::new();
        match tokio::time::timeout(QUIET, view.next_item(&mut changes)).await {
            Err(_) => return out,
            Ok(None) => panic!("subscription ended"),
            Ok(Some(SubscriptionItem::Event(envelope))) => {
                if let EventBody::SessionCommands(set) = envelope.body {
                    out.push(set);
                }
            }
            Ok(Some(_)) => {}
        }
    }
}

// ---- a: what the harness reported ------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_serves_what_its_harness_reported() {
    let rig = rig().await;
    let cwd = rig.dir("a");
    let session = rig.create(REPORTS, &cwd).await;
    let set = rig.loaded(session.id).await;

    // Sorted, with kinds and hints, in `/` syntax, stamped with a revision.
    assert_eq!(names(&set), FAKE_NAMES);
    assert_eq!(set.session, session.id);
    assert_eq!(set.syntax, CommandSyntax::Slash);
    assert!(set.loaded && !set.truncated && set.rev > 0);
    assert_eq!(entry(&set, "review").kind, CommandKind::Skill);
    assert_eq!(entry(&set, "review").description, "Review the current diff");
    assert_eq!(entry(&set, "init").kind, CommandKind::Command);
    assert_eq!(entry(&set, "init").argument_hint, "[path]");

    // A new revision on every computation; the same content.
    let again = rig.client.session_commands(session.id).await.unwrap();
    assert!(again.rev > set.rev);
    assert_eq!(again.commands, set.commands);

    // Codex's syntax is the set's, not a client's guess.
    let codex = rig.create(REPORTS_DOLLAR, &rig.dir("a-dollar")).await;
    let dollar = rig.loaded(codex.id).await;
    assert_eq!(dollar.syntax, CommandSyntax::Dollar);
    assert_eq!(names(&dollar), FAKE_NAMES);

    // A session whose harness reports nothing has an empty set that says it is
    // still discovering, in the family's own syntax.
    let silent = rig.create("fake", &rig.dir("a-silent")).await;
    let none = rig.client.session_commands(silent.id).await.unwrap();
    assert!(!none.loaded && none.commands.is_empty());
    assert_eq!(none.syntax, CommandSyntax::Slash);

    // An unknown session is an error, not an empty set.
    let err = rig
        .client
        .session_commands(SessionId::new())
        .await
        .unwrap_err();
    assert!(err.is_not_found(), "{err}");
    let err = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::GetSessionCommands {
                session: SessionId::new(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    rig.finish().await;
}

// ---- a (cache): before the session's own report ---------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn before_its_own_report_a_session_uses_the_list_of_its_harness_and_directory() {
    let rig = rig().await;
    let shared = rig.dir("shared");

    // Order 1: a sibling reported first. A second session of the same harness
    // agent and directory has the list while its own report is still held.
    let first = rig.create(REPORTS, &shared).await;
    rig.loaded(first.id).await;
    rig.gate.send_replace(false);
    let second = rig.create(REPORTS, &shared).await;
    let early = rig.client.session_commands(second.id).await.unwrap();
    assert!(early.loaded, "the sibling's list is used");
    assert_eq!(names(&early), FAKE_NAMES);

    // Order 2: nothing reported anywhere yet (a new directory): empty and still
    // discovering, in the syntax the family declares (Codex's here).
    let fresh = rig.create(REPORTS_DOLLAR, &rig.dir("fresh")).await;
    let pending = rig.client.session_commands(fresh.id).await.unwrap();
    assert!(!pending.loaded && pending.commands.is_empty());
    assert_eq!(pending.syntax, CommandSyntax::Dollar);

    // The key is the harness *and* its agent *and* the directory: another agent
    // string in the same directory does not borrow the list.
    let other_agent = rig.create("fake:commands=1,chunks=2", &shared).await;
    let apart = rig.client.session_commands(other_agent.id).await.unwrap();
    assert!(!apart.loaded, "{:?}", names(&apart));

    // Released, the held reports arrive and are pushed to a watcher.
    let mut view = rig.open(fresh.id).await;
    let floor = view.take_commands().map_or(0, |s| s.rev);
    rig.gate.send_replace(true);
    let set = next_set(&mut view, floor).await;
    assert!(set.loaded);
    assert_eq!(names(&set), FAKE_NAMES);
    assert_eq!(set.syntax, CommandSyntax::Dollar);
    assert!(rig.loaded(other_agent.id).await.loaded);
    rig.finish().await;
}

// ---- d: parked sessions -----------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_session_keeps_its_menu_without_holding_any_live_state() {
    let rig = rig().await;
    let session = rig.create(REPORTS, &rig.dir("parked")).await;
    let live = rig.loaded(session.id).await;
    assert_eq!(rig.kernel.sessions.counters().live, 1);

    rig.client.park_session(session.id).await.unwrap();
    let start = Instant::now();
    while rig.state(session.id).await != SessionState::Parked {
        assert!(start.elapsed() < WAIT, "never parked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.kernel.sessions.counters().live, 0, "nothing is live");

    // The list comes from the shared cache; it is the same list.
    let parked = rig.client.session_commands(session.id).await.unwrap();
    assert!(parked.loaded);
    assert_eq!(parked.commands, live.commands);

    // And it still follows the plugin selection, pushed to a watcher, with no
    // harness behind the session.
    let mut view = rig.open(session.id).await;
    let snapshot = view.take_commands().unwrap();
    assert_eq!(snapshot.commands, live.commands);
    rig.add_plugin(&codeword_fixture()).await;
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec![PLUGIN.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    let set = next_set(&mut view, snapshot.rev).await;
    assert_eq!(plugin_names(&set).len(), 4, "{:?}", names(&set));
    assert_eq!(rig.kernel.sessions.counters().live, 0, "still nothing live");
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_session_keeps_its_menu_with_only_incompatible_plugins_selected() {
    let rig = rig().await;
    let native = rig.dir("native");
    std::fs::write(native.join("plugin.json"), r#"{"name":"native"}"#).unwrap();
    rig.add_plugin(&native).await;
    let session = rig.create(REPORTS, &rig.dir("parked")).await;
    let live = rig.loaded(session.id).await;
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec!["native".into()],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.client.park_session(session.id).await.unwrap();
    let start = Instant::now();
    while rig.state(session.id).await != SessionState::Parked {
        assert!(start.elapsed() < WAIT, "never parked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.kernel.sessions.counters().live, 0);

    let parked = rig.client.session_commands(session.id).await.unwrap();
    assert!(parked.loaded);
    assert_eq!(parked.commands, live.commands);
    rig.finish().await;
}

// ---- b: who gets the event ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_session_carries_the_set_and_only_opted_in_explicit_subscriptions_get_changes() {
    let rig = rig().await;
    let session = rig.create(REPORTS, &rig.dir("b")).await;
    let other = rig.create(REPORTS, &rig.dir("b-other")).await;
    let reported = rig.loaded(session.id).await;
    rig.loaded(other.id).await;
    rig.add_plugin(&codeword_fixture()).await;

    // Opted in: the answer carries the set, and a change arrives as an event.
    let mut view = rig.open(session.id).await;
    let snapshot = view.take_commands().expect("the answer carries the set");
    assert_eq!(snapshot.commands, reported.commands);
    assert!(snapshot.loaded);
    assert!(snapshot.rev > reported.rev);

    // Not opted in: a plain open (an older client) pays for no command
    // computation and gets neither the snapshot's list nor an event; it can
    // still ask for the list.
    let mut plain = rig
        .client
        .open_session(session.id, 10, false)
        .await
        .unwrap();
    assert!(plain.take_commands().is_none());
    assert!(rig.client.session_commands(session.id).await.is_ok());

    // Everything-subscriptions and ones that name another session, with the
    // flag set, and the opted-in session-scoped one without the flag.
    let everything = rig
        .client
        .subscribe(
            SubscriptionFilter {
                include_commands: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await
        .unwrap();
    let elsewhere = rig
        .client
        .subscribe(
            SubscriptionFilter {
                sessions: vec![other.id],
                include_commands: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await
        .unwrap();
    let unflagged = rig
        .client
        .subscribe(
            SubscriptionFilter {
                sessions: vec![session.id],
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await
        .unwrap();
    let mut watchers = [everything, elsewhere, unflagged];

    let enable = PluginPatch {
        enable: vec![PLUGIN.into()],
        ..PluginPatch::default()
    };
    rig.patch(session.id, enable).await;
    let set = next_set(&mut view, snapshot.rev).await;
    assert_eq!(set.session, session.id);
    assert_eq!(plugin_names(&set).len(), 4);

    // A second change, so the watchers have seen later durable events than the
    // command set (lane order is publish order).
    rig.patch(
        session.id,
        PluginPatch {
            disable: vec![PLUGIN.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    let off = next_set(&mut view, set.rev).await;
    assert_eq!(plugin_names(&off).len(), 0);

    let mut plain_changes = Vec::new();
    let plain_saw_plugins = tokio::time::timeout(WAIT, async {
        loop {
            let item = plain.next_item(&mut plain_changes).await.expect("alive");
            if let SubscriptionItem::Event(e) = item {
                match e.body {
                    EventBody::SessionCommands(_) => return false,
                    // The second change's announcement: nothing else follows.
                    EventBody::SessionPlugins(info) if info.generation >= 2 => return true,
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("timed out");
    assert!(plain_saw_plugins, "a plain open got a command event");

    for watcher in &mut watchers {
        // Drain what is queued: durable events only, never a command set.
        while let Ok(Some(item)) =
            tokio::time::timeout(Duration::from_millis(100), watcher.next()).await
        {
            if let SubscriptionItem::Event(e) = item {
                assert!(
                    !matches!(e.body, EventBody::SessionCommands(_)),
                    "a subscription that must not have it got a command set"
                );
            }
        }
    }
    rig.finish().await;
}

// ---- c: the plugin selection laid over the list ---------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_plugin_selection_changes_the_menu_before_the_harness_applies_it() {
    let rig = rig().await;
    let session = rig.create(REPORTS, &rig.dir("c")).await;
    rig.loaded(session.id).await;
    rig.add_plugin(&codeword_fixture()).await;
    let mut view = rig.open(session.id).await;
    let first = view.take_commands().unwrap();
    assert_eq!(names(&first), FAKE_NAMES);

    // Enabled: the plugin's skills and command are there at once, though the
    // session's harness has not been told (the plugins are pending).
    let enable = PluginPatch {
        enable: vec![PLUGIN.into()],
        ..PluginPatch::default()
    };
    rig.patch(session.id, enable).await;
    let on = next_set(&mut view, first.rev).await;
    assert!(
        rig.client
            .session_plugins(session.id)
            .await
            .unwrap()
            .pending,
        "the harness has not applied it"
    );
    assert_eq!(
        plugin_names(&on),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-beta",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma",
        ]
    );
    let alpha = entry(&on, "fleet-codeword:codeword-alpha");
    assert_eq!(alpha.kind, CommandKind::Skill);
    assert!(
        alpha.description.starts_with("Tells the codeword alpha"),
        "{}",
        alpha.description
    );
    let cmd = entry(&on, "fleet-codeword:codeword-cmd");
    assert_eq!(cmd.kind, CommandKind::Command);
    assert_eq!(cmd.description, "Prints the delta codeword.");
    // The harness's own entries stay, and the list stays sorted.
    for own in FAKE_NAMES {
        assert!(names(&on).contains(&own));
    }
    let sorted = {
        let mut v = names(&on);
        v.sort_by_key(|n| n.to_lowercase());
        v
    };
    assert_eq!(names(&on), sorted);
    assert!(on.rev > first.rev);

    // A skill switched off is gone; its siblings stay.
    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new(PLUGIN, "codeword-beta")],
            ..PluginPatch::default()
        },
    )
    .await;
    let one_off = next_set(&mut view, on.rev).await;
    assert_eq!(
        plugin_names(&one_off),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma",
        ]
    );

    // The plugin switched off: all of it is gone, the harness's own stay.
    rig.patch(
        session.id,
        PluginPatch {
            disable: vec![PLUGIN.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    let off = next_set(&mut view, one_off.rev).await;
    assert_eq!(names(&off), FAKE_NAMES);

    // What a fresh reader asks for is the same.
    let asked = rig.client.session_commands(session.id).await.unwrap();
    assert_eq!(asked.commands, off.commands);
    assert!(asked.rev > off.rev);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn skipped_native_plugins_do_not_claim_or_synthesize_commands() {
    let own = "native:reported";
    let synthesized = "native:catalog-skill";
    let rig = rig_with_extra_command(Some(CommandInfo::new(own, CommandKind::Skill))).await;
    let native = rig.dir("native");
    let skill = native.join("skills/catalog-skill");
    std::fs::create_dir_all(&skill).unwrap();
    std::fs::write(native.join("plugin.json"), r#"{"name":"native"}"#).unwrap();
    std::fs::write(skill.join("SKILL.md"), "A catalog skill.").unwrap();
    rig.add_plugin(&native).await;
    let session = rig.create(REPORTS, &rig.dir("work")).await;
    let off = rig.loaded(session.id).await;
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec!["native".into()],
            ..PluginPatch::default()
        },
    )
    .await;
    let on = rig.client.session_commands(session.id).await.unwrap();
    let selection = rig.client.session_plugins(session.id).await.unwrap();
    assert!(selection.selection.is_enabled("native"));
    assert_eq!(
        (
            names(&off).contains(&own),
            names(&on).contains(&own),
            names(&on).contains(&synthesized)
        ),
        (true, true, false)
    );
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn antigravity_uses_only_reported_skill_spellings() {
    let bare = "catalog-skill";
    let rig = rig_with_commands(
        HarnessKind::Acp,
        Some(CommandInfo::new(bare, CommandKind::Skill)),
    )
    .await;
    let native = rig.dir("native");
    let skill = native.join("skills/catalog-skill");
    std::fs::create_dir_all(&skill).unwrap();
    std::fs::write(native.join("plugin.json"), r#"{"name":"native"}"#).unwrap();
    std::fs::write(skill.join("SKILL.md"), "A catalog skill.").unwrap();
    rig.add_plugin(&native).await;
    let session = rig
        .create_for(HarnessKind::Acp, "antigravity", &rig.dir("work"))
        .await;
    rig.loaded(session.id).await;
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec!["native".into()],
            ..PluginPatch::default()
        },
    )
    .await;
    let enabled = rig.client.session_commands(session.id).await.unwrap();
    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new("native", bare)],
            ..PluginPatch::default()
        },
    )
    .await;
    let disabled = rig.client.session_commands(session.id).await.unwrap();
    for menu in [&enabled, &disabled] {
        assert_eq!(
            names(menu)
                .into_iter()
                .filter(|name| name.ends_with(bare))
                .collect::<Vec<_>>(),
            [bare],
        );
    }
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_antigravity_session_keeps_only_its_selection_report() {
    let rig = rig_with_commands(HarnessKind::Acp, None).await;
    let work = rig.dir("shared");
    let mut sessions = Vec::new();
    for (plugin, skill) in [("first", "first-skill"), ("second", "second-skill")] {
        let dir = rig.dir(plugin);
        let skills = dir.join("skills").join(skill);
        std::fs::create_dir_all(&skills).unwrap();
        std::fs::write(
            dir.join("plugin.json"),
            serde_json::json!({"name": plugin}).to_string(),
        )
        .unwrap();
        std::fs::write(skills.join("SKILL.md"), "A skill.").unwrap();
        rig.add_plugin(&dir).await;
        let session = rig
            .create_with_plugins(
                HarnessKind::Acp,
                "antigravity",
                &work,
                Some(vec![plugin.into()]),
            )
            .await;
        let start = Instant::now();
        loop {
            let menu = rig.client.session_commands(session.id).await.unwrap();
            if names(&menu).contains(&skill) {
                break;
            }
            assert!(start.elapsed() < WAIT, "the harness did not report {skill}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sessions.push(session);
    }
    let parked = sessions[0].id;
    rig.client.park_session(parked).await.unwrap();
    let start = Instant::now();
    while rig.kernel.sessions.counters().live != 1 {
        assert!(start.elapsed() < WAIT, "the session is still live");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.state(parked).await, SessionState::Parked);
    let menu = rig.client.session_commands(parked).await.unwrap();
    assert_eq!(
        names(&menu)
            .into_iter()
            .filter(|name| name.ends_with("-skill"))
            .collect::<Vec<_>>(),
        ["first-skill"]
    );
    rig.patch(
        parked,
        PluginPatch {
            disable_skills: vec![SkillRef::new("first", "first-skill")],
            ..PluginPatch::default()
        },
    )
    .await;
    let changed = rig.client.session_commands(parked).await.unwrap();
    assert!(!changed.loaded);
    assert_eq!(changed.commands, [] as [CommandInfo; 0]);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_or_removed_catalog_plugin_re_announces_to_sessions_that_enabled_it() {
    let rig = rig().await;
    let work = rig.dir("c-catalog");
    let plugin_dir = codeword_copy(&work);
    let session = rig.create(REPORTS, &work).await;
    rig.loaded(session.id).await;
    rig.add_plugin(&plugin_dir).await;
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec![PLUGIN.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    let mut view = rig.open(session.id).await;
    let on = view.take_commands().unwrap();
    assert_eq!(plugin_names(&on).len(), 4);

    // The plugin changes on disk and is added again under the same name: the
    // new member shows up without anyone touching the session.
    std::fs::write(
        plugin_dir.join("commands/codeword-extra.md"),
        "---\ndescription: A command added later.\n---\nReply with `EXTRA`.\n",
    )
    .unwrap();
    rig.add_plugin(&plugin_dir).await;
    let replaced = next_set(&mut view, on.rev).await;
    assert!(replaced.rev > on.rev);
    assert!(plugin_names(&replaced).contains(&"fleet-codeword:codeword-extra"));
    assert_eq!(
        entry(&replaced, "fleet-codeword:codeword-extra").description,
        "A command added later."
    );

    // Removed from the catalog: scrubbed from the selection, gone from the menu.
    rig.client.remove_plugin(PLUGIN).await.unwrap();
    let removed = next_set(&mut view, replaced.rev).await;
    assert!(removed.rev > replaced.rev);
    assert_eq!(names(&removed), FAKE_NAMES);
    rig.finish().await;
}

// ---- e: ordering and coalescing -------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revisions_only_increase_and_a_burst_of_changes_ends_on_the_final_state() {
    let rig = rig().await;
    let session = rig.create(REPORTS, &rig.dir("e")).await;
    rig.loaded(session.id).await;
    rig.add_plugin(&codeword_fixture()).await;
    let mut view = rig.open(session.id).await;
    let snapshot = view.take_commands().unwrap();
    let mut revs = vec![snapshot.rev];

    // Many changes at once, racing each other: the plugin on, then beta and
    // gamma flipped back and forth. Whatever order they land in, the last
    // event must reflect the stored selection they ended on.
    let mut calls = Vec::new();
    calls.push(PluginPatch {
        enable: vec![PLUGIN.into()],
        ..PluginPatch::default()
    });
    for i in 0..12 {
        let skill = SkillRef::new(
            PLUGIN,
            if i % 2 == 0 {
                "codeword-beta"
            } else {
                "codeword-gamma"
            },
        );
        calls.push(if i % 3 == 0 {
            PluginPatch {
                enable_skills: vec![skill],
                ..PluginPatch::default()
            }
        } else {
            PluginPatch {
                disable_skills: vec![skill],
                ..PluginPatch::default()
            }
        });
    }
    let count = calls.len();
    let results = futures::future::join_all(calls.into_iter().map(|patch| {
        let client = rig.client.clone();
        let id = session.id;
        async move { client.update_session_plugins(id, patch).await }
    }))
    .await;
    for result in results {
        result.expect("a change applies");
    }

    // The last event is the final state: ask the daemon what the selection
    // ended as and derive what the menu must list.
    let info = rig.client.session_plugins(session.id).await.unwrap();
    assert!(info.selection.is_enabled(PLUGIN));
    let mut expected = vec![
        "fleet-codeword:codeword-alpha",
        "fleet-codeword:codeword-beta",
        "fleet-codeword:codeword-cmd",
        "fleet-codeword:codeword-gamma",
    ];
    expected.retain(|n| {
        let skill = n.trim_start_matches("fleet-codeword:");
        !info.selection.is_skill_disabled(PLUGIN, skill)
    });
    // A quiet interval can elapse before the worker publishes anything. Wait
    // for the final selection's event, then retain the burst-order checks.
    let mut sets = Vec::new();
    wait::wait_for("the final command selection announced", async || {
        sets.extend(
            sets_until_quiet(&mut view)
                .await
                .into_iter()
                .filter(|s| s.rev > snapshot.rev),
        );
        sets.last()
            .filter(|set| plugin_names(set) == expected)
            .map(|_| ())
    })
    .await;
    assert!(sets.last().is_some(), "no event arrived");
    assert!(
        sets.len() <= count,
        "{} events for {count} changes: never more than one per change",
        sets.len()
    );
    for set in &sets {
        revs.push(set.rev);
    }
    assert!(
        revs.windows(2).all(|w| w[0] < w[1]),
        "revisions must strictly increase: {revs:?}"
    );

    let last = sets.last().unwrap();
    assert_eq!(
        plugin_names(last),
        expected,
        "selection: {:?}",
        info.selection
    );
    let now = rig.client.session_commands(session.id).await.unwrap();
    assert_eq!(now.commands, last.commands);
    assert!(now.rev > last.rev);
    rig.finish().await;
}

// ---- g: nothing changed for clients that do not ask --------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_that_do_not_ask_see_the_same_event_stream_as_before() {
    let rig = rig().await;
    let session = rig.create(REPORTS, &rig.dir("g")).await;
    rig.loaded(session.id).await;
    rig.add_plugin(&codeword_fixture()).await;
    let mut sub = rig
        .client
        .subscribe(SubscriptionFilter::default(), None)
        .await
        .unwrap();
    for patch in [
        PluginPatch {
            enable: vec![PLUGIN.into()],
            ..PluginPatch::default()
        },
        PluginPatch {
            disable: vec![PLUGIN.into()],
            ..PluginPatch::default()
        },
    ] {
        rig.patch(session.id, patch).await;
    }
    let mut plugin_events = 0;
    // Harness reports and plugin changes make no difference to a default
    // subscription: the two `session_plugins` events arrive, nothing new does.
    while plugin_events < 2 {
        let item = tokio::time::timeout(WAIT, sub.next())
            .await
            .expect("timed out")
            .expect("alive");
        if let SubscriptionItem::Event(e) = item {
            match e.body {
                EventBody::SessionPlugins(_) => plugin_events += 1,
                EventBody::SessionCommands(_) => panic!("a default subscription got a command set"),
                _ => {}
            }
        }
    }
    // The manifest advertises the new names, and the old request shape (no
    // `include_commands`) is accepted by the daemon: `open_session` above and
    // below this line both work through the same decoder.
    assert!(rig.client.manifest().serves_method("get_session_commands"));
    assert!(
        rig.client
            .manifest()
            .events
            .iter()
            .any(|e| e == "session_commands")
    );
    // A request without the flag is answered without the list (it costs
    // store reads the client never asked for); `get_session_commands` has it.
    let mut old_style = rig.client.open_session(session.id, 5, true).await.unwrap();
    assert!(old_style.take_commands().is_none());
    rig.finish().await;
}

// ---- f: nobody watching, nothing computed ------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_report_or_plugin_change_nobody_watches_computes_nothing_until_asked() {
    let rig = rig().await;
    rig.add_plugin(&codeword_fixture()).await;
    let session = rig.create(REPORTS, &rig.dir("quiet")).await;
    // The harness has reported (the fake does at once) and nobody listed the
    // session: no computation took a revision.
    tokio::time::sleep(QUIET).await;
    let first = rig.client.session_commands(session.id).await.unwrap();
    assert_eq!(first.rev, 1, "only this read computed anything");
    assert!(first.loaded);

    // A selection change with no watcher computes nothing either ...
    let enable = PluginPatch {
        enable: vec![PLUGIN.into()],
        ..PluginPatch::default()
    };
    rig.patch(session.id, enable).await;
    tokio::time::sleep(QUIET).await;
    // ... and the next read sees it, computed from the state at that moment.
    let asked = rig.client.session_commands(session.id).await.unwrap();
    assert_eq!(asked.rev, 2, "the change cost no computation of its own");
    assert_eq!(plugin_names(&asked).len(), 4);

    // Once a subscription lists the session, changes are computed and pushed.
    let mut view = rig.open(session.id).await;
    let floor = view.take_commands().unwrap().rev;
    rig.patch(
        session.id,
        PluginPatch {
            disable: vec![PLUGIN.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    let off = next_set(&mut view, floor).await;
    assert_eq!(names(&off), FAKE_NAMES);
    rig.finish().await;
}

// ---- g: the cache key knows whether plugins are loaded --------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_without_plugins_does_not_borrow_the_list_of_one_that_loads_them() {
    let rig = rig().await;
    rig.add_plugin(&codeword_fixture()).await;
    let shared = rig.dir("plugins-shared");
    let with_plugins = rig
        .client
        .create_session(CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            speed: None,
            mcp_servers: None,
            harness: HarnessRef {
                kind: HarnessKind::Fake,
                agent: Some(REPORTS.into()),
            },
            worktree: None,
            cwd: Some(shared.clone()),
            model: None,
            reasoning_effort: None,
            permission_mode: None,
            endpoint: None,
            title: None,
            no_endpoint: false,
            disable_native_subagents: None,
            plugins: Some(vec![PLUGIN.into()]),
            disabled_skills: Vec::new(),
            initial_prompt: None,
        })
        .await
        .expect("create session");
    rig.loaded(with_plugins.id).await;

    // Same harness, agent and directory, but its harness loads no plugins:
    // the sibling's report is not its own.
    rig.gate.send_replace(false);
    let plain = rig.create(REPORTS, &shared).await;
    let early = rig.client.session_commands(plain.id).await.unwrap();
    assert!(!early.loaded, "{:?}", names(&early));
    assert_eq!(plugin_names(&early).len(), 0);

    // A session that loads plugins too does share it.
    let twin = rig
        .client
        .create_session(CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            speed: None,
            mcp_servers: None,
            harness: HarnessRef {
                kind: HarnessKind::Fake,
                agent: Some(REPORTS.into()),
            },
            worktree: None,
            cwd: Some(shared),
            model: None,
            reasoning_effort: None,
            permission_mode: None,
            endpoint: None,
            title: None,
            no_endpoint: false,
            disable_native_subagents: None,
            plugins: Some(vec![PLUGIN.into()]),
            disabled_skills: Vec::new(),
            initial_prompt: None,
        })
        .await
        .expect("create session");
    assert!(rig.client.session_commands(twin.id).await.unwrap().loaded);
    rig.gate.send_replace(true);
    rig.finish().await;
}
