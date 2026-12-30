//! The idle-frame check: a connected window draws nothing while nothing on it
//! changes (`docs/design/motion.md`, "An idle window draws nothing").
//!
//! Every frame costs a full render, and on Apple GPUs every render pass also
//! wakes the Metal driver's per-process render heap (about 384 MB on the
//! owner's M3 Ultra, whatever the window size), so a window that redraws on a
//! timer keeps that memory in its footprint. This check simulates minutes of a
//! connected app whose daemon is idle but keeps talking: a `daemon_status`
//! poll every two seconds (uptime and memory move a little, nothing shown
//! does), entity events that re-send what the app already holds, and catalog
//! changes (plugins, endpoints, setting sources, a project's defaults) that no
//! page on screen shows. It counts the frames drawn and passes only if they
//! are exactly the clock's minute wakes where a clock is shown (the Daemon
//! settings' uptime turning over) and none elsewhere, with no notification of
//! the app state at all and no request to the daemon.
//!
//! # How a frame is detected
//!
//! The harness platform has no display link, so nothing draws on its own, and
//! GPUI's "is this window dirty" is not public. The check makes the app's
//! [`Workspace`] a *cached* view under a thin root: drawing the window then
//! re-renders the workspace only when something in it was notified, or the
//! window was refreshed (as the clock's wake does), which are the cases in
//! which the real window draws a frame. A frame is counted when the
//! workspace's frame-end probe paints ([`Perf`]).

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use fleet_core::Timestamp;
use fleet_core::event::{Item, ItemBody};
use fleet_core::model::SessionState;
use fleet_protocol::handshake::DaemonInfo;
use fleet_protocol::{Catalog, DaemonCounters, DaemonStatus, Epoch, EventBody};
use gpui::{
    AppContext as _, Context, Entity, HeadlessAppContext, IntoElement, ListOffset,
    ParentElement as _, Render, StyleRefinement, Styled as _, Subscription, Window, WindowHandle,
    div, px, relative, size,
};

use super::{Booted, SHOT_SIZE, boot};
use crate::bridge::{Command, DemoWorld, Mailbox, Update};
use crate::clock;
use crate::model::{ExpandDefaults, Model, SettingsSection, Snapshot};
use crate::perf::Perf;
use crate::state::AppState;
use crate::theme::ThemeMode;
use crate::transcript::sticky::Pinned;
use crate::transcript::{SessionSlot, TranscriptUpdate, sample};
use crate::views::Workspace;

/// How often the live bridge polls `daemon_status` (`bridge/live.rs`).
const POLL_EVERY: Duration = Duration::from_secs(2);
/// The simulated time step: the live bridge's pump tick.
const TICK: Duration = Duration::from_millis(500);
/// Simulated time given to one-shot timers (a skeleton's delay, a menu's
/// grace period) before counting starts.
const WARMUP: Duration = Duration::from_secs(10);
/// The daemon's uptime when the app starts: 5h 07m 00s.
const UPTIME_AT_START: Duration = Duration::from_mins(5 * 60 + 7);

/// The root of the checked window: the workspace, cached, so drawing the
/// window re-renders it only when it would really draw a frame.
struct FrameProbe {
    workspace: Entity<Workspace>,
}

impl Render for FrameProbe {
    fn render(&mut self, _: &mut Window, _: &mut Context<'_, Self>) -> impl IntoElement {
        let mut style = StyleRefinement::default();
        style.size.width = Some(relative(1.).into());
        style.size.height = Some(relative(1.).into());
        div()
            .size_full()
            .child(self.workspace.clone().cached(style))
    }
}

/// What one scene of the check saw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdleScene {
    /// What was on screen.
    pub name: &'static str,
    /// Simulated seconds counted.
    pub seconds: u64,
    /// Heartbeats (a status poll and no-op events) applied meanwhile.
    pub heartbeats: u64,
    /// Frames drawn.
    pub frames: u64,
    /// Frames the clock owed: one per minute boundary of the uptime, on a
    /// screen that shows it, else none.
    pub expected_frames: u64,
    /// Notifications of the app state (each one is a frame).
    pub notifies: u64,
    /// Requests sent to the daemon meanwhile, other than Canopy account reads
    /// (the heartbeat's catalog changes concern no page on screen, so none may
    /// be read).
    pub requests: u64,
    /// Cached Canopy account reads (`get_canopy_account`) meanwhile. The
    /// account-change toast needs one per `catalog_changed{canopy}` whatever
    /// page shows; an answer equal to what is held draws nothing.
    pub canopy_reads: u64,
}

impl IdleScene {
    /// Whether the scene drew exactly the clock's frames and nothing else,
    /// and asked the daemon for nothing.
    #[must_use]
    pub const fn passed(&self) -> bool {
        self.frames == self.expected_frames
            && self.notifies == 0
            && self.requests == 0
            && self.canopy_reads <= self.heartbeats
    }
}

/// The app under the check: the real workspace and state, fed through the
/// real mailbox, drawn under [`FrameProbe`].
struct IdleApp {
    cx: HeadlessAppContext,
    window: WindowHandle<FrameProbe>,
    state: Entity<AppState>,
    mailbox: Arc<Mailbox>,
    notifies: Rc<Cell<u64>>,
    _observe: Subscription,
    /// When the simulated daemon started, on the app's clock.
    started_at: Timestamp,
    snapshot: Snapshot,
    /// Worktree groups the daemon holds (re-sent, unchanged, each heartbeat).
    groups: Vec<fleet_core::group::WorktreeGroup>,
    heartbeats: u64,
}

impl IdleApp {
    fn new(sessions: usize) -> Result<Self> {
        let world = DemoWorld::new(sessions);
        let snapshot = world.snapshot();
        let model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
        let Booted {
            mut cx,
            window,
            state,
            mailbox,
        } = boot(
            size(px(SHOT_SIZE.0), px(SHOT_SIZE.1)),
            ThemeMode::Dark,
            model,
            |workspace, _, cx| cx.new(|_| FrameProbe { workspace }),
        )?;
        let notifies = Rc::new(Cell::new(0));
        let counter = Rc::clone(&notifies);
        let observe =
            cx.update(|cx| cx.observe(&state, move |_, _| counter.set(counter.get() + 1)));
        let started_at = cx.update(|cx| {
            let up = i64::try_from(UPTIME_AT_START.as_millis()).unwrap_or(i64::MAX);
            Timestamp(clock::now(cx).as_millis() - up)
        });
        let mut app = Self {
            cx,
            window,
            state,
            mailbox,
            notifies,
            _observe: observe,
            started_at,
            snapshot,
            groups: Vec::new(),
            heartbeats: 0,
        };
        app.heartbeat();
        app.run(TICK);
        Ok(app)
    }

    /// Advances simulated time by `span`, a pump tick at a time: due timers
    /// fire, the drain applies what was pushed, and the window draws if, and
    /// only if, something asked it to.
    fn run(&mut self, span: Duration) {
        let mut left = span;
        while !left.is_zero() {
            let step = left.min(TICK);
            self.cx.advance_clock(step);
            self.cx.run_until_parked();
            let window = self.window;
            self.cx
                .update_window(window.into(), |_, window, cx| window.draw(cx).clear(cx))
                .ok();
            left -= step;
        }
    }

    /// The daemon's uptime now, on the app's clock.
    fn uptime_ms(&mut self) -> u64 {
        let started_at = self.started_at;
        self.cx.update(|cx| {
            u64::try_from(clock::now(cx).since(started_at).as_millis()).unwrap_or(u64::MAX)
        })
    }

    /// What an idle, connected daemon sends in two seconds: a status poll whose
    /// uptime and memory moved a little, and events that re-send entities the
    /// app already holds.
    fn heartbeat(&mut self) {
        const MB: u64 = 1024 * 1024;
        self.heartbeats += 1;
        let status = DaemonStatus {
            daemon: DaemonInfo {
                pid: 4242,
                version: "0.0.0".into(),
                started_at: self.started_at,
                build: None,
            },
            epoch: Epoch(1),
            uptime_ms: self.uptime_ms(),
            caller: None,
            shared_sessions: None,
            earlier_children: Vec::new(),
            earlier_children_total: 0,
            outside_callers_limited: false,
            earlier_registry_problem: None,
            codex_threads_problem: None,
            agent_build_error: None,
            store_copy: None,
            in_job: false,
            // Allocator noise: a few hundred KB around 30 MB.
            rss_bytes: Some(30 * MB + (self.heartbeats % 5) * 64 * 1024),
            counters: DaemonCounters {
                child_processes: 3,
                events_published: 1_000,
                ..DaemonCounters::default()
            },
            mcp_http: None,
            github: None,
        };
        let conn = self.state.read_with(&self.cx, |s, _| s.conn.clone());
        let mut batch = vec![
            Update::Status {
                at: self.cx.background_executor().now(),
                status: Box::new(status),
            },
            // The connection, unchanged.
            Update::Conn(conn),
        ];
        if let Some(project) = self.snapshot.projects.first() {
            batch.push(Update::Event(EventBody::ProjectUpserted(project.clone())));
            // Another client changing the catalogs no page on screen shows.
            batch.push(Update::Event(EventBody::CatalogChanged(
                Catalog::ProjectPlugins {
                    project: project.id,
                },
            )));
        }
        for catalog in [
            Catalog::Plugins,
            Catalog::Endpoints,
            Catalog::ClaudeSettingSources,
            Catalog::Limits,
            Catalog::Canopy,
            Catalog::Unknown,
        ] {
            batch.push(Update::Event(EventBody::CatalogChanged(catalog)));
        }
        if let Some(entry) = self.snapshot.worktrees.first() {
            let worktree = &entry.worktree;
            batch.push(Update::Event(EventBody::WorktreeUpserted(worktree.clone())));
            if let Some(status) = &entry.status {
                batch.push(Update::Event(EventBody::WorktreeStatus {
                    id: worktree.id,
                    project: worktree.project_id,
                    status: status.clone(),
                }));
            }
        }
        for group in &self.groups {
            batch.push(Update::Event(EventBody::WorktreeGroupUpserted(
                group.clone(),
            )));
        }
        // A delivery for a slot that is no longer open is dropped.
        if let Some(row) = self.snapshot.sessions.first() {
            batch.push(Update::Transcript {
                session: row.id,
                serial: u64::MAX,
                update: TranscriptUpdate::Items(Vec::new()),
            });
        }
        self.mailbox.push_batch(&mut batch);
    }

    /// Lets one-shot timers of what is on screen run out, then counts frames
    /// over `seconds` of heartbeats. `uptime_shown` says whether the screen
    /// reads the uptime, and so owes the clock's minute frames.
    fn count(&mut self, name: &'static str, seconds: u64, uptime_shown: bool) -> IdleScene {
        self.run(WARMUP);
        self.cx.update(|cx| cx.set_global(Perf::new()));
        self.notifies.set(0);
        self.state.update(&mut self.cx, |s, _| s.commands.clear());
        let start_ms = self.uptime_ms();
        let heartbeats_before = self.heartbeats;
        for _ in 0..seconds / POLL_EVERY.as_secs() {
            self.heartbeat();
            self.run(POLL_EVERY);
        }
        let end_ms = self.uptime_ms();
        IdleScene {
            name,
            seconds,
            heartbeats: self.heartbeats - heartbeats_before,
            frames: self.cx.update(|cx| cx.global::<Perf>().summary().frame.n) as u64,
            expected_frames: if uptime_shown {
                end_ms / 60_000 - start_ms / 60_000
            } else {
                0
            },
            notifies: self.notifies.get(),
            requests: self.state.read_with(&self.cx, |s, _| {
                s.commands
                    .iter()
                    .filter(|command| !matches!(command, Command::ReadCanopy { .. }))
                    .count() as u64
            }),
            canopy_reads: self.state.read_with(&self.cx, |s, _| {
                s.commands
                    .iter()
                    .filter(|command| matches!(command, Command::ReadCanopy { .. }))
                    .count() as u64
            }),
        }
    }

    /// Turns worktree groups on for the first project: an open group of two
    /// worktrees, a collapsed one, and a retained empty one, shown in the
    /// sidebar with the project selected.
    fn show_groups(&mut self) -> Result<()> {
        use fleet_core::group::{GroupColor, GroupLabel, WorktreeGroup};
        let project = self
            .snapshot
            .projects
            .first()
            .ok_or_else(|| anyhow!("the demo fleet has no project"))?
            .id;
        let group = |label: &str, color, retain, at| -> Result<WorktreeGroup> {
            Ok(WorktreeGroup {
                id: fleet_core::WorktreeGroupId::new(),
                project_id: project,
                label: GroupLabel::parse(label)?,
                color,
                retain,
                rank: None,
                created_at: Timestamp(at),
            })
        };
        self.groups = vec![
            group("Review", GroupColor::Categorical1, false, 0)?,
            group("Parked", GroupColor::Categorical4, false, 1)?,
            group("Later", GroupColor::Neutral, true, 2)?,
        ];
        let members = [self.groups[0].id, self.groups[0].id, self.groups[1].id];
        let mut events = Vec::new();
        for (entry, group) in self
            .snapshot
            .worktrees
            .iter_mut()
            .filter(|entry| entry.worktree.project_id == project)
            .zip(members)
        {
            entry.worktree.group = Some(group);
            events.push(Update::Event(EventBody::WorktreeUpserted(
                entry.worktree.clone(),
            )));
        }
        let groups = self.groups.clone();
        let collapsed = self.groups[1].id;
        self.state.update(&mut self.cx, |s, cx| {
            s.model.set_groups(groups);
            s.toggle_group(collapsed, cx);
            s.model.select_key(crate::model::NodeKey::Project(project));
            s.reveal = true;
            cx.notify();
        });
        self.mailbox.push_batch(&mut events);
        self.run(TICK);
        Ok(())
    }

    /// Adds a running session with an idle group of delegates (every idle
    /// state, last active days ago, so their ages turn over only daily) and
    /// shows the group's Idle Agents page.
    fn show_idle_agents(&mut self) -> Result<()> {
        use crate::headless_idle_page::{Builder, DAY, running};
        let project = self
            .snapshot
            .projects
            .first()
            .ok_or_else(|| anyhow!("the demo fleet has no project"))?;
        let worktree = self
            .snapshot
            .worktrees
            .iter()
            .find(|e| e.worktree.project_id == project.id)
            .ok_or_else(|| anyhow!("the demo project has no worktree"))?;
        let mut fleet = Builder::at(project.clone(), worktree.worktree.clone());
        let claude = (fleet_core::model::HarnessKind::Claude, None);
        let root = fleet.add(None, "Idle page check", claude, None, running(), 0);
        let states = [
            SessionState::Idle,
            SessionState::Parked,
            SessionState::Stopped,
            SessionState::Failed {
                reason: "boom".into(),
            },
        ];
        for (days, state) in (1..).zip(states) {
            let title = format!("Idle for {days} days");
            fleet.add(
                Some(root),
                &title,
                claude,
                None,
                state,
                days * DAY + DAY / 3,
            );
        }
        for session in fleet.into_sessions() {
            self.mailbox
                .push(Update::Event(EventBody::SessionUpserted(session)));
        }
        self.run(TICK);
        let members = self.state.update(&mut self.cx, |s, cx| {
            s.model.select_key(crate::model::NodeKey::IdleGroup(root));
            cx.notify();
            s.model.idle_members(root).count()
        });
        self.run(TICK);
        super::expect(members == 4, "the idle page check shows a group of four")
    }

    /// Selects a top-level session and opens its transcript, as the daemon's
    /// `open_session` answer would.
    fn open_session(&mut self, items: Vec<Item>) -> Result<()> {
        self.open_session_before(items, None)
    }

    /// As [`Self::open_session`], with older history behind `before`.
    fn open_session_before(&mut self, items: Vec<Item>, before: Option<String>) -> Result<()> {
        let id = self
            .snapshot
            .sessions
            .iter()
            .find(|s| s.parent.is_none())
            .map(|s| s.id)
            .ok_or_else(|| anyhow!("the demo fleet has no session"))?;
        let serial = self.state.update(&mut self.cx, |state, cx| {
            state.select_session(id);
            state.sync_session(cx);
            cx.notify();
            state
                .session
                .as_ref()
                .map_or(0, crate::transcript::SessionSlot::serial)
        });
        self.mailbox.push(Update::Transcript {
            session: id,
            serial,
            update: TranscriptUpdate::Opened(Box::new(sample::model_for(id, items, before))),
        });
        self.run(TICK);
        Ok(())
    }
}

/// Runs the idle check over a demo fleet of `sessions` sessions, `seconds`
/// simulated seconds per scene: the fleet as it opens, a session's page with
/// its transcript, and the Daemon settings (uptime, "started … ago", memory).
///
/// # Errors
///
/// Fails when the headless app cannot be created (see
/// [`HeadlessApp::new`](super::HeadlessApp::new)) or the demo fleet has no
/// session to open.
pub fn run_idle_check(sessions: usize, seconds: u64) -> Result<Vec<IdleScene>> {
    let mut app = IdleApp::new(sessions)?;
    let mut scenes = vec![app.count("fleet", seconds, false)];
    let at = Timestamp::now();
    app.open_session(vec![
        Item::session_created(fleet_core::SessionId::new(), at),
        sample::user("Tidy the release notes."),
        sample::assistant("Done: grouped by crate, newest first."),
        Item {
            id: fleet_core::ItemId::new(),
            turn: None,
            parent: None,
            native_id: None,
            order: None,
            body: ItemBody::SessionState {
                at,
                previous: Some(SessionState::Starting),
                state: SessionState::Idle,
            },
            created_at: None,
            source: None,
            hosted_message_id: None,
        },
        Item {
            id: fleet_core::ItemId::new(),
            turn: None,
            parent: None,
            native_id: None,
            order: None,
            body: ItemBody::Notice(fleet_core::event::Notice {
                severity: fleet_core::event::Severity::Info,
                code: "context_compacted".into(),
                message: "context was compacted".into(),
                limit: None,
                compaction: None,
            }),
            created_at: None,
            source: None,
            hosted_message_id: None,
        },
    ])?;
    scenes.push(app.count("session", seconds, false));
    // The "Sent from" headers and focused responses, then the focus view of
    // the same history.
    let mut row = app
        .snapshot
        .sessions
        .iter()
        .find(|session| session.parent.is_none())
        .cloned()
        .ok_or_else(|| anyhow!("the demo fleet has no session for the focus scene"))?;
    let peer = app
        .snapshot
        .sessions
        .iter()
        .find(|s| s.id != row.id)
        .map(|s| s.id);
    // The focus view applies only with a daemon that lists `session.focus`:
    // connect to the demo daemon for these two scenes (the heartbeat re-sends
    // the state the app started with, which is not connected).
    let earlier = app.state.read_with(&app.cx, |s, _| s.conn.clone());
    app.mailbox
        .push(Update::Conn(crate::bridge::ConnState::Connected(
            crate::bridge::demo_daemon_summary(),
        )));
    app.run(TICK);
    // Older history exists, so the focus view shows its "Load earlier
    // messages" row (no bridge here, so the whole history pages nothing).
    app.open_session_before(sample::focus_mode(peer), Some("older-0".into()))?;
    scenes.push(app.count("session-sources", seconds, false));
    row.focus = true;
    app.state.update(&mut app.cx, |state, cx| {
        state.model.upsert_session(row.clone());
        state.sync_focus();
        cx.notify();
    });
    app.run(TICK);
    let shown = app.state.read_with(&app.cx, |state, _| {
        state
            .session
            .as_ref()
            .map(|slot| (slot.focus(), slot.len()))
    });
    anyhow::ensure!(
        shown == Some((true, 5)),
        "focus idle scene shows {shown:?}, not the 5 focus rows"
    );
    scenes.push(app.count("focus", seconds, false));
    // Back to the whole history while connected, then to the connection
    // state the other scenes use.
    row.focus = false;
    app.state.update(&mut app.cx, |state, cx| {
        state.model.upsert_session(row);
        state.sync_focus();
        cx.notify();
    });
    app.mailbox.push(Update::Conn(earlier));
    app.run(TICK);
    let session = app
        .snapshot
        .sessions
        .iter_mut()
        .find(|session| session.parent.is_none())
        .ok_or_else(|| anyhow!("the demo fleet has no session for the handoff scene"))?;
    session.harness = fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Codex);
    session.state = SessionState::Idle;
    session.handoff = Some(super::handoff::pending(
        fleet_core::model::HarnessKind::Claude,
        "opus",
    ));
    app.mailbox.push(Update::Harnesses(
        crate::bridge::next_harness_read(),
        Box::new(crate::bridge::demo_harnesses().with_handoff(true)),
    ));
    app.state.update(&mut app.cx, |state, cx| {
        state.model.upsert_session(session.clone());
        cx.notify();
    });
    crate::views::SessionControls::take_warning_bounds();
    app.open_session(vec![super::handoff::transition(at, false)])?;
    anyhow::ensure!(
        crate::views::SessionControls::take_warning_bounds().is_some(),
        "handoff idle scene did not draw the pending warning"
    );
    let view = app.window.read_with(&app.cx, |probe, cx| {
        probe.workspace.read(cx).session_view(cx)
    })?;
    anyhow::ensure!(
        view.read_with(&app.cx, |view, _| {
            view.transcript_hits()
                .runs()
                .iter()
                .any(|(_, text, _)| text.text() == "Handed off from Claude to Codex")
        }),
        "handoff idle scene did not draw the transition"
    );
    scenes.push(app.count("handoff", seconds, false));
    app.state.update(&mut app.cx, |state, cx| {
        state.open_settings_page(Some(SettingsSection::Daemon), cx);
        cx.notify();
    });
    scenes.push(app.count("settings-daemon", seconds, true));
    // Worktree lifecycle leaves no repaint behind after Ready, even when
    // motion is enabled. Sidebar setup labels and working glyphs are still.
    app.cx.update(|cx| cx.set_reduce_motion(false));
    for (name, state) in [
        ("worktree-ready", fleet_core::model::WorktreeState::Ready),
        (
            "worktree-failed",
            fleet_core::model::WorktreeState::Failed {
                reason: "Checkout failed".to_owned(),
            },
        ),
        (
            "worktree-archived",
            fleet_core::model::WorktreeState::Archived,
        ),
        (
            "worktree-creating",
            fleet_core::model::WorktreeState::Creating {
                op: fleet_core::OperationId::new(),
            },
        ),
        (
            "worktree-removing",
            fleet_core::model::WorktreeState::Removing {
                op: fleet_core::OperationId::new(),
            },
        ),
    ] {
        let entry = app
            .snapshot
            .worktrees
            .first_mut()
            .ok_or_else(|| anyhow!("no worktree"))?;
        let id = entry.worktree.id;
        entry.worktree.state = fleet_core::model::WorktreeState::Creating {
            op: fleet_core::OperationId::new(),
        };
        app.state.update(&mut app.cx, |s, cx| {
            s.model.select_key(crate::model::NodeKey::Worktree(id));
            cx.notify();
        });
        app.mailbox.push(Update::Event(EventBody::WorktreeUpserted(
            entry.worktree.clone(),
        )));
        app.run(TICK);
        let entry = &mut app.snapshot.worktrees[0];
        entry.worktree.state = state;
        app.mailbox.push(Update::Event(EventBody::WorktreeUpserted(
            entry.worktree.clone(),
        )));
        scenes.push(app.count(name, seconds, false));
    }
    let entry = &mut app.snapshot.worktrees[0];
    entry.worktree.state = fleet_core::model::WorktreeState::Creating {
        op: fleet_core::OperationId::new(),
    };
    let project = entry.worktree.project_id;
    app.mailbox.push(Update::Event(EventBody::WorktreeUpserted(
        entry.worktree.clone(),
    )));
    app.state.update(&mut app.cx, |s, cx| {
        s.model.select_key(crate::model::NodeKey::Project(project));
        cx.notify();
    });
    scenes.push(app.count("setup-off-page", seconds, false));
    app.mailbox.push(Update::WorktreeActionFailed {
        worktree: app.snapshot.worktrees[0].worktree.id,
        message: "Could not move the worktree".to_owned(),
        precondition: false,
    });
    scenes.push(app.count("row-action-error", seconds, false));

    let project = app
        .snapshot
        .projects
        .first()
        .ok_or_else(|| anyhow!("no project for the worktree-origin scene"))?
        .id;
    let worktrees: Vec<_> = app
        .snapshot
        .worktrees
        .iter()
        .filter(|entry| entry.worktree.project_id == project)
        .take(3)
        .map(|entry| entry.worktree.id)
        .collect();
    let [origin, delegate, missing] = worktrees.as_slice() else {
        return Err(anyhow!("the project has fewer than three worktrees"));
    };
    let origin = *origin;
    let delegate = *delegate;
    let missing = *missing;
    let creator = app
        .snapshot
        .sessions
        .iter()
        .find(|session| session.worktree == Some(origin) && session.parent.is_none())
        .map(|session| session.id)
        .ok_or_else(|| anyhow!("the origin worktree has no top-level session"))?;
    let now = Timestamp::now();
    let mut worktree_events = Vec::with_capacity(2);
    for (id, session) in [
        (delegate, Some(creator)),
        (missing, Some(fleet_core::SessionId::new())),
    ] {
        let entry = app
            .snapshot
            .worktrees
            .iter_mut()
            .find(|entry| entry.worktree.id == id)
            .ok_or_else(|| anyhow!("worktree {id} disappeared from the snapshot"))?;
        entry.worktree.created_at = Timestamp(now.0.saturating_sub(3 * 60 * 60 * 1_000));
        entry.worktree.created_by = Some(fleet_core::model::WorktreeCreation {
            via: fleet_core::model::CreatedVia::Delegate,
            kind: fleet_core::model::CreationKind::Create,
            client: None,
            session,
            worktree: None,
            agent: false,
            reused_from: None,
            reused_branch: None,
        });
        worktree_events.push(entry.worktree.clone());
    }
    for worktree in worktree_events {
        app.mailbox
            .push(Update::Event(EventBody::WorktreeUpserted(worktree)));
    }
    app.run(TICK);
    app.state.update(&mut app.cx, |state, cx| {
        state
            .model
            .set_side_worktrees(crate::prefs::SideWorktrees::Nested);
        state
            .model
            .select_key(crate::model::NodeKey::Worktree(delegate));
        state.reveal = true;
        cx.notify();
    });
    app.run(TICK);
    scenes.push(app.count("worktree-origin", seconds, false));

    app.show_groups()?;
    scenes.push(app.count("groups", seconds, false));

    app.show_idle_agents()?;
    scenes.push(app.count("idle-agents", seconds, false));

    // A query and a filter on: still nothing to draw while nothing changes.
    app.state.update(&mut app.cx, |state, cx| {
        state.model.update_nav_filter(|f| {
            "fix".clone_into(&mut f.query);
            f.states = vec![
                crate::model::StateKind::Running,
                crate::model::StateKind::Idle,
            ];
        });
        cx.notify();
    });
    app.run(TICK);
    scenes.push(app.count("nav-filter", seconds, false));
    Ok(scenes)
}

/// The idle check over a session page whose transcript (`items`, ended
/// turns, so collapsed) is scrolled to `top` with a user message pinned:
/// `seconds` simulated seconds must draw nothing. Also returns the pin.
///
/// # Errors
///
/// As [`run_idle_check`], and when `top` picks no row.
pub fn run_pinned_idle_check(
    items: Vec<Item>,
    seconds: u64,
    top: impl FnOnce(&mut SessionSlot) -> Option<ListOffset>,
) -> Result<(IdleScene, Option<Pinned>)> {
    let mut app = IdleApp::new(40)?;
    app.open_session(items)?;
    let offset = app
        .state
        .update(&mut app.cx, |s, _| s.session.as_mut().and_then(top))
        .ok_or_else(|| anyhow!("no row to scroll to"))?;
    let view = app
        .window
        .read_with(&app.cx, |probe, cx| {
            probe.workspace.read(cx).session_view(cx)
        })
        .map_err(|e| anyhow!("reading the window: {e}"))?;
    view.update(&mut app.cx, |v, cx| {
        v.list().scroll_to(offset);
        cx.notify();
    });
    app.run(TICK);
    let pinned = view.read_with(&app.cx, |v, _| v.pinned());
    Ok((app.count("session-pinned", seconds, false), pinned))
}
