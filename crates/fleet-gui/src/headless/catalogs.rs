//! The catalog-change check: `catalog_changed` events make an open page read
//! its list again, once per batch, and make a closed page do nothing at all
//! (no request, no notification, no frame); a re-list (after a gap in the
//! events) re-reads every open list; the plugin manager's "used by" follows
//! what it counts. The Canopy account is the app's (an account change toasts
//! on any page): every change and re-list reads fleetd's memory of it once,
//! whatever is open. Driven through the real state, views and mailbox; the
//! requests the app would send are what it records (there is no bridge
//! headlessly).

use std::cell::Cell;
use std::rc::Rc;

use anyhow::{Result, anyhow};
use fleet_core::ProjectId;
use fleet_core::model::{NativeRef, Session, SessionState};
use fleet_core::plugins::ApprovalPage;
use fleet_protocol::{Catalog, EventBody};

use super::{HeadlessApp, expect};
use crate::bridge::{Command, DemoWorld, Update, demo_plugin_catalog};
use crate::model::{ExpandDefaults, Model, PluginDone, PluginRequest, SessionRow, SettingsSection};
use crate::state::OverlayRequest;
use crate::theme::ThemeMode;

/// One step of the check: what was on screen, what the batch asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogStep {
    /// What was on screen.
    pub name: &'static str,
    /// The requests the batch made.
    pub sent: Vec<Command>,
    /// Notifications of the app state the batch caused.
    pub notifies: u64,
}

/// Every catalog only a page shows, plus one this build does not know.
fn every_page_catalog(project: ProjectId) -> Vec<Catalog> {
    vec![
        Catalog::Plugins,
        Catalog::Endpoints,
        Catalog::ClaudeSettingSources,
        Catalog::Limits,
        Catalog::ProjectPlugins { project },
        Catalog::ProjectPlugins {
            project: ProjectId::new(),
        },
        Catalog::Unknown,
    ]
}

/// `catalogs`, each `times` times, as the bridge delivers them.
fn events(catalogs: &[Catalog], times: usize) -> Vec<Update> {
    (0..times)
        .flat_map(|_| catalogs.iter())
        .map(|c| Update::Event(EventBody::CatalogChanged(*c)))
        .collect()
}

/// What a re-list delivers: a whole new model.
fn relist() -> Update {
    Update::Model(Box::new(Model::from_snapshot(
        DemoWorld::new(40).snapshot(),
        ExpandDefaults::default(),
    )))
}

/// The session a top-level `row` shows, as the daemon would send it.
pub(super) fn session_of(row: &SessionRow) -> Session {
    Session {
        pinned: false,
        id: row.id,
        parent: None,
        root: row.id,
        depth: row.depth,
        project_id: row.project,
        worktree_id: row.worktree,
        cwd: row.cwd.clone(),
        harness: row.harness.clone(),
        model: row.model.clone(),
        reasoning_effort: row.reasoning_effort.clone(),
        speed: row.speed,
        permission_mode: row.permission_mode,
        endpoint: row.endpoint,
        title: row.title.clone(),
        state: row.state.clone(),
        native: NativeRef {
            id: row.has_native.then(|| format!("demo-{}", row.id)),
            extra: serde_json::Value::Null,
        },
        created_at: row.created_at,
        last_active_at: row.last_active_at,
        tab_order: row.tab_order,
        hidden: row.hidden,
        background: row.background.clone(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

/// Whether the step may notify: only catalog events must not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Notify {
    Never,
    Allowed,
}

struct Check {
    app: HeadlessApp,
    notifies: Rc<Cell<u64>>,
    _observe: gpui::Subscription,
    steps: Vec<CatalogStep>,
}

impl Check {
    fn new() -> Result<Self> {
        let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
        let notifies = Rc::new(Cell::new(0));
        let counter = Rc::clone(&notifies);
        let state = app.state.clone();
        let observe = app
            .cx
            .update(|cx| cx.observe(&state, move |_, _| counter.set(counter.get() + 1)));
        app.settle();
        Ok(Self {
            app,
            notifies,
            _observe: observe,
            steps: Vec::new(),
        })
    }

    /// Delivers `batch` as one batch, as the bridge would, and records what
    /// the app asked for and whether it notified.
    fn deliver(&mut self, name: &'static str, mut batch: Vec<Update>) -> CatalogStep {
        self.app.with_state(|s, _| s.commands.clear());
        self.notifies.set(0);
        self.app.push(&mut batch);
        self.app.settle();
        let step = CatalogStep {
            name,
            sent: self.app.with_state(|s, _| s.commands.clone()),
            notifies: self.notifies.get(),
        };
        self.steps.push(step.clone());
        step
    }

    fn expect_sent(
        &mut self,
        name: &'static str,
        batch: Vec<Update>,
        notify: Notify,
        want: &[Command],
    ) -> Result<()> {
        let step = self.deliver(name, batch);
        expect(
            step.sent == want,
            &format!("{name}: sent {:?}, wanted {want:?}", step.sent),
        )?;
        Self::expect_quiet(name, &step, notify)
    }

    /// As [`Self::expect_sent`], and then one cached Canopy read (numbered
    /// by the account's own counter).
    fn expect_sent_and_canopy(
        &mut self,
        name: &'static str,
        batch: Vec<Update>,
        notify: Notify,
        want: &[Command],
    ) -> Result<()> {
        let step = self.deliver(name, batch);
        let ok = step
            .sent
            .split_last()
            .is_some_and(|(last, rest)| matches!(last, Command::ReadCanopy { .. }) && rest == want);
        expect(
            ok,
            &format!(
                "{name}: sent {:?}, wanted {want:?} and one ReadCanopy",
                step.sent
            ),
        )?;
        Self::expect_quiet(name, &step, notify)
    }

    fn expect_quiet(name: &'static str, step: &CatalogStep, notify: Notify) -> Result<()> {
        expect(
            notify == Notify::Allowed || step.notifies == 0,
            &format!(
                "{name}: the events notified {} time(s); only answers may",
                step.notifies
            ),
        )
    }
}

/// Runs the check and returns what each step sent.
///
/// # Errors
///
/// When the headless app cannot be created (see [`HeadlessApp::new`]) or a
/// step sends something other than what its page shows, or notifies.
#[expect(
    clippy::too_many_lines,
    reason = "one scripted walk through every page, in order"
)]
pub fn run_catalog_check() -> Result<Vec<CatalogStep>> {
    let mut check = Check::new()?;
    let project = check
        .app
        .with_state(|s, _| s.model.newest_project())
        .ok_or_else(|| anyhow!("the demo fleet has no project"))?;
    let all = every_page_catalog(project);

    // The fleet, nothing that shows a catalog open: nothing is read.
    check.app.select_worktree();
    check.expect_sent("fleet", events(&all, 20), Notify::Never, &[])?;
    check.expect_sent_and_canopy(
        "fleet, the Canopy account changed",
        events(&[Catalog::Canopy], 20),
        Notify::Never,
        &[],
    )?;
    check.expect_sent(
        "fleet, a project removed",
        vec![Update::Event(EventBody::ProjectRemoved {
            id: ProjectId::new(),
        })],
        Notify::Never,
        &[],
    )?;

    // The plugin manager: the catalog and its usage, once for fifty events.
    check.app.with_state(|s, cx| s.open_plugins_page(None, cx));
    let first = check.app.with_state(|s, _| s.manager.approval_read);
    check.expect_sent(
        "plugin manager, 50 plugin changes",
        events(&[Catalog::Plugins], 50),
        Notify::Never,
        &[
            Command::ListPlugins,
            Command::ListPluginUsage,
            Command::ListApprovals(0, None),
        ],
    )?;
    check.deliver(
        "plugin manager, page one while a refresh waits",
        vec![Update::Approvals(first, Ok(ApprovalPage::default()))],
    );
    check.expect_sent(
        "plugin manager, a project's defaults",
        events(&[Catalog::ProjectPlugins { project }], 3),
        Notify::Never,
        &[Command::ListPluginUsage, Command::ListApprovals(0, None)],
    )?;
    expect(
        check
            .app
            .with_state(|s, _| matches!(s.manager.approvals, Some(Ok(_)))),
        "a queued refresh must not hide the completed approval page",
    )?;
    // What "used by" counts beyond the selections: a project going away
    // (with its defaults), a session starting or ending.
    check.expect_sent(
        "plugin manager, a project removed",
        vec![Update::Event(EventBody::ProjectRemoved {
            id: ProjectId::new(),
        })],
        Notify::Allowed,
        &[Command::ListPluginUsage, Command::ListApprovals(0, None)],
    )?;
    let live = check.app.with_state(|s, _| {
        s.model
            .sessions()
            .find(|row| row.parent.is_none() && row.state.is_live())
            .map(session_of)
    });
    let Some(live) = live else {
        return Err(anyhow!("the demo fleet has no live top-level session"));
    };
    let mut renamed = live.clone();
    renamed.title = "renamed".into();
    check.expect_sent(
        "plugin manager, a session renamed",
        vec![Update::Event(EventBody::SessionUpserted(renamed))],
        Notify::Allowed,
        &[],
    )?;
    let mut stopped = live;
    stopped.state = SessionState::Stopped;
    check.expect_sent(
        "plugin manager, a session stopped",
        vec![Update::Event(EventBody::SessionUpserted(stopped))],
        Notify::Allowed,
        &[Command::ListPluginUsage, Command::ListApprovals(0, None)],
    )?;

    // The user removes a plugin here: the row is gone in the very update
    // that says so (the answer is applied, not the event's re-read awaited),
    // so nothing on the page offers to act on a plugin that is gone.
    check.deliver(
        "plugin manager, the catalog listed",
        vec![Update::PluginCatalog(demo_plugin_catalog())],
    );
    let name = check
        .app
        .with_state(|s, _| {
            s.plugins
                .catalog()
                .and_then(|c| c.first())
                .map(|e| e.name.clone())
        })
        .ok_or_else(|| anyhow!("the demo catalog is empty"))?;
    let remove = PluginRequest::Remove {
        name: name.clone(),
        delete_lists: false,
    };
    let id = check
        .app
        .with_state(|s, cx| s.run_plugin(remove, cx))
        .ok_or_else(|| anyhow!("the removal did not start"))?;
    check.app.push(&mut vec![Update::PluginDone {
        id,
        result: Ok(PluginDone::Removed(name.clone())),
    }]);
    check.app.step();
    let (listed, finished) = check.app.with_state(|s, _| {
        let listed = s
            .plugins
            .catalog()
            .is_some_and(|c| c.iter().any(|e| e.name == name));
        (listed, s.manager.outcome_of(id).is_some())
    });
    expect(finished, "the removal's outcome was not recorded")?;
    expect(
        !listed,
        "the removed plugin was still listed when its removal was reported",
    )?;

    // Settings: each section reads its own list, and only that.
    for (section, name, want) in [
        (
            SettingsSection::Endpoints,
            "settings: account proxy",
            vec![Command::ListEndpoints],
        ),
        (
            SettingsSection::Harnesses,
            "settings: harnesses",
            vec![Command::LoadSettingSources],
        ),
        (
            SettingsSection::Limits,
            "settings: limits",
            vec![Command::LoadLimits],
        ),
        (
            SettingsSection::Plugins,
            "settings: plugins",
            vec![Command::ListPlugins, Command::ListPluginUsage],
        ),
        (SettingsSection::Daemon, "settings: daemon", Vec::new()),
        (SettingsSection::General, "settings: general", Vec::new()),
    ] {
        check
            .app
            .with_state(|s, cx| s.open_settings_page(Some(section), cx));
        check.expect_sent(name, events(&all, 10), Notify::Never, &want)?;
    }
    // Canopy: opening asks Canopy (the network refresh); a change while it
    // shows reads fleetd's memory, once, and never the network.
    check
        .app
        .with_state(|s, cx| s.open_settings_page(Some(SettingsSection::Canopy), cx));
    let opened = check.app.with_state(|s, _| s.commands.last().cloned());
    let Some(Command::RefreshCanopy { seq }) = opened else {
        return Err(anyhow!(
            "opening Settings > Canopy sent {opened:?}, not a refresh"
        ));
    };
    check.expect_sent(
        "settings: canopy",
        events(&[Catalog::Canopy], 10),
        Notify::Never,
        &[Command::ReadCanopy { seq: seq + 1 }],
    )?;
    check.expect_sent(
        "settings: canopy, re-listed",
        vec![relist()],
        Notify::Allowed,
        &[
            Command::ListHarnesses(0),
            Command::LoadOnRestart,
            Command::LoadUsageResume,
            Command::LoadScheduled,
            Command::ReadCanopy { seq: seq + 2 },
        ],
    )?;
    // A re-list (catalog changes may have been lost in the gap) reads the
    // open list again, the app's harness list and the restart choice (the
    // sidebar's Interrupted Sessions entry depends on it on every page).
    check
        .app
        .with_state(|s, cx| s.open_settings_page(Some(SettingsSection::Endpoints), cx));
    check.expect_sent_and_canopy(
        "settings: account proxy, re-listed",
        vec![relist()],
        Notify::Allowed,
        &[
            Command::ListEndpoints,
            Command::ListHarnesses(0),
            Command::LoadOnRestart,
            Command::LoadUsageResume,
            Command::LoadScheduled,
        ],
    )?;

    // A project's plugins panel: the catalog and that project's defaults.
    check.app.select_worktree();
    check
        .app
        .open_overlay(OverlayRequest::ProjectPlugins(project));
    check.expect_sent(
        "project plugins panel",
        events(&all, 10),
        Notify::Never,
        &[Command::ListPlugins, Command::LoadProjectPlugins(project)],
    )?;
    check.expect_sent_and_canopy(
        "project plugins panel, re-listed",
        vec![relist()],
        Notify::Allowed,
        &[
            Command::ListPlugins,
            Command::LoadProjectPlugins(project),
            Command::ListHarnesses(0),
            Command::ListMcpServers,
            Command::LoadOnRestart,
            Command::LoadUsageResume,
            Command::LoadScheduled,
        ],
    )?;
    // Closed again: nothing.
    check.app.dismiss_overlay();
    check.expect_sent(
        "project plugins panel closed",
        events(&all, 10),
        Notify::Never,
        &[],
    )?;

    // The harness list is the app's, not a page's: always read again.
    check.expect_sent(
        "harness models",
        events(&[Catalog::Harnesses], 5),
        Notify::Never,
        &[Command::ListHarnesses(0)],
    )?;
    Ok(check.steps)
}
