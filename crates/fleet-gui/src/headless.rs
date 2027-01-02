//! Headless rendering: screenshots and frame timing without a window.
//!
//! **Agents and CI must use this instead of running `fleet-gui`**, which opens
//! an on-screen window (`AGENTS.md`). Nothing here calls
//! `gpui_platform::application()` or creates a native window: the app runs in
//! GPUI's [`HeadlessAppContext`] (a test platform with a deterministic
//! dispatcher), shapes text with the platform's real text system (`CoreText` on
//! macOS), and renders PNGs through the platform's headless GPU renderer
//! ([`gpui_platform::current_headless_renderer`], Metal on macOS) into an
//! offscreen texture.
//!
//! [`HeadlessApp`] builds the same [`Workspace`] over the same [`AppState`] as
//! the real app, with the bundled fonts and icons registered, fed through the
//! same [`Mailbox`]. Time is simulated: [`HeadlessApp::step`] advances the
//! drain timer by one frame so batches pushed between frames are applied
//! exactly as in the live app.
//!
//! # Threads
//!
//! Creating the platform text system needs the process main thread, so drive
//! this from `fn main` (the `headless_shots` and `headless_bench` examples),
//! not from a `#[test]`, which runs on a worker thread.
//!
//! # Scale
//!
//! The headless window has a 2x scale factor (a Retina display), so a
//! 1360x860 window yields a 2720x1720 PNG.

mod attachments;
pub(crate) mod focus_mode;
pub(crate) mod handoff;
mod idle;
mod interaction;
mod lifecycle;
mod scroll;
mod selection;
mod transcript_selection;
mod turns;
mod typeahead;

pub use attachments::render_attachment_shots;
pub use focus_mode::render_focus_mode_shots;
pub(crate) use handoff::render_handoff_control_shots;
pub use idle::{IdleScene, run_idle_check, run_pinned_idle_check};
pub use interaction::expect;
pub use lifecycle::render_lifecycle_shots;
pub use scroll::render_scroll_shots;
pub use selection::render_selection_shots;
pub use transcript_selection::run_transcript_selection_check;
pub use turns::{ScrollBench, render_turn_shots, run_turns_scroll_bench};
pub(crate) use typeahead::TypeaheadRowBounds;
pub use typeahead::render_typeahead_shots;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context as _, Result, anyhow};
use fleet_client::SubscriptionItem;
use fleet_core::event::{EventKind, Item};
use fleet_core::model::SessionState;
use fleet_core::{SessionId, Timestamp, TurnId};
use fleet_protocol::EventBody;
use gpui::{AppContext as _, Entity, HeadlessAppContext, Size, WindowHandle, px, size};

use crate::assets::{self, Assets};
use crate::bridge::{ConnState, DemoWorld, Mailbox, Update, demo_daemon_summary, demo_harnesses};
use crate::model::{ExpandDefaults, Model, NodeKey, ScanPhase, StateKind};
use crate::perf::{Percentiles, Perf, Summary};
use crate::state::{AppState, DRAIN_INTERVAL, OverlayRequest};
use crate::theme::{Theme, ThemeMode};
use crate::transcript::{TranscriptUpdate, sample};
use crate::views::{AddProjectStep, Workspace};

mod catalogs;
mod focus;
mod groups;
mod header;
mod import;
mod interrupted;
mod labels;
mod links;
mod manager;
mod markdown;
mod marks;
mod mcp_servers;
mod mcp_toggles;
mod nav_filter;
mod origin;
mod pins;
mod plans;
mod pr_status;
mod questions;
mod readiness;
mod reorder;
mod rows;
mod scheduled;
mod session_auth;
mod settings;
pub use groups::render_group_shots;
pub use session_auth::render_session_auth_shots;
mod worktree_page;

/// Renders worktree headers, PR details and the app picker without launching apps.
///
/// # Errors
/// Returns renderer or screenshot write failures.
pub fn render_worktree_page_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    worktree_page::render(dir)
}

pub use catalogs::{CatalogStep, run_catalog_check};
pub use focus::run_focus_check;
pub use header::render_header_shots;
pub use import::{ImportBench, render_import_shots, run_import_bench};
pub use interrupted::render_interrupted_shots;
pub use labels::render_label_shots;
pub use links::run_link_check;
pub use manager::render_manager_shots;
pub use markdown::render_markdown_shots;
pub use marks::render_mark_tip_shots;
pub use mcp_servers::render_mcp_server_shots;
pub use mcp_toggles::render_mcp_toggle_shots;
pub use nav_filter::render_nav_filter_shots;
pub use origin::render_origin_shots;
pub use pins::render_pin_shots;
pub use plans::render_plan_shots;
pub use pr_status::render_pr_status_shots;
pub use questions::render_question_shots;
pub use readiness::render_readiness_shots;
pub use reorder::render_reorder_shots;
pub use rows::render_state_shots;
pub use scheduled::render_scheduled_shots;
pub use settings::render_settings_shots;

/// The window size of the design screenshots (logical pixels).
pub const SHOT_SIZE: (f32, f32) = (1360.0, 860.0);

/// Sessions in the demo fleet the design screenshots show.
pub const SHOT_SESSIONS: usize = 400;

/// A headless context set up as the real app sets itself up (fonts, theme,
/// globals, key bindings), with a `size` window whose root is `root` over the
/// app's [`Workspace`], and the first listing of `model` queued (not applied).
struct Booted<V: 'static> {
    cx: HeadlessAppContext,
    window: WindowHandle<V>,
    state: Entity<AppState>,
    mailbox: Arc<Mailbox>,
}

fn boot<V: gpui::Render + 'static>(
    size: Size<gpui::Pixels>,
    theme: ThemeMode,
    model: Model,
    root: impl FnOnce(Entity<Workspace>, &mut gpui::Window, &mut gpui::App) -> Entity<V>,
) -> Result<Booted<V>> {
    let text_system = gpui_platform::current_platform(true).text_system();
    let mut cx = HeadlessAppContext::with_platform(
        text_system,
        Arc::new(Assets),
        gpui_platform::current_headless_renderer,
    );
    let mailbox = Mailbox::new(crate::bridge::MAILBOX_CAPACITY);
    let defaults = ExpandDefaults::default();
    cx.update(|cx| {
        assets::load_fonts(cx)?;
        // Deterministic frames: no animation in flight when a shot is taken.
        cx.set_reduce_motion(true);
        cx.set_global(Theme::resolve(theme, gpui::WindowAppearance::Dark));
        cx.set_global(Perf::new());
        cx.set_global(crate::clock::Clock::new(cx));
        // No folder dialog may ever open where nobody can answer it.
        crate::picker::set_picker(cx, crate::picker::FixedPicker(None));
        // No browser may open either: a link click is recorded instead.
        crate::opener::set_opener(cx, crate::opener::RecordingOpener::default());
        // The real key bindings, so keys can be pressed through them.
        crate::actions::bind_keys(cx);
        Ok::<_, anyhow::Error>(())
    })?;

    let mut state = None;
    let window = cx.open_window(size, |window, cx| {
        let entity = cx.new(|cx| AppState::new(cx, Arc::clone(&mailbox), defaults, true));
        state = Some(entity.clone());
        let workspace = cx.new(|cx| Workspace::new(entity, window, cx));
        root(workspace, window, cx)
    })?;
    let state = state.ok_or_else(|| anyhow!("window builder did not run"))?;

    mailbox.push(Update::Model(Box::new(model)));
    mailbox.push(Update::Conn(ConnState::Connected(demo_daemon_summary())));
    // What a connected daemon lists: the pickers' models and efforts.
    mailbox.push(Update::Harnesses(
        crate::bridge::next_harness_read(),
        Box::new(demo_harnesses()),
    ));
    Ok(Booted {
        cx,
        window,
        state,
        mailbox,
    })
}

/// The real app, rendering into an offscreen window.
pub struct HeadlessApp {
    cx: HeadlessAppContext,
    window: WindowHandle<Workspace>,
    state: Entity<AppState>,
    mailbox: Arc<Mailbox>,
}

impl HeadlessApp {
    /// Opens a `size` window showing `model` in `theme`, and renders the first
    /// frame.
    ///
    /// # Errors
    ///
    /// Fails when the platform text system, the headless GPU renderer or the
    /// window cannot be created, or the bundled fonts cannot be parsed.
    pub fn new(size: Size<gpui::Pixels>, theme: ThemeMode, model: Model) -> Result<Self> {
        let Booted {
            cx,
            window,
            state,
            mailbox,
        } = boot(size, theme, model, |workspace, _, _| workspace)?;
        let mut app = Self {
            cx,
            window,
            state,
            mailbox,
        };
        app.step();
        Ok(app)
    }

    /// A [`SHOT_SIZE`] window over a demo fleet of `sessions` sessions.
    ///
    /// # Errors
    ///
    /// See [`Self::new`].
    pub fn demo(sessions: usize, theme: ThemeMode) -> Result<Self> {
        let world = DemoWorld::new(sessions);
        let model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
        Self::new(size(px(SHOT_SIZE.0), px(SHOT_SIZE.1)), theme, model)
    }

    /// Queues updates for the next frame (what the bridge task does live).
    pub fn push(&self, batch: &mut Vec<Update>) {
        self.mailbox.push_batch(batch);
    }

    /// One simulated frame: advance the clock so the drain task applies what
    /// was pushed, run every task that became ready, then draw.
    pub fn step(&mut self) {
        self.cx.advance_clock(DRAIN_INTERVAL);
        self.cx.run_until_parked();
        self.draw();
    }

    /// Runs the app until it is idle: applies pending updates and redraws until
    /// a frame changes nothing.
    pub fn settle(&mut self) {
        for _ in 0..3 {
            self.step();
        }
    }

    /// Draws the window now (view render, layout, prepaint, paint).
    pub fn draw(&mut self) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| window.draw(cx).clear(cx))
            .ok();
    }

    /// Flips dark and light, as the toggle-theme action does.
    pub fn toggle_theme(&mut self) {
        self.cx.update(Theme::toggle);
        self.settle();
    }

    /// Selects the first row `pick` accepts and reveals it; returns whether one
    /// matched.
    pub fn select_first(&mut self, pick: impl Fn(&Model, NodeKey) -> bool) -> bool {
        let found = self.state.update(&mut self.cx, |state, cx| {
            let ix = state
                .model
                .rows()
                .iter()
                .position(|row| pick(&state.model, row.key))?;
            state.model.select_ix(ix);
            state.reveal = true;
            cx.notify();
            Some(ix)
        });
        self.settle();
        found.is_some()
    }

    /// Selects the first worktree row.
    pub fn select_worktree(&mut self) -> bool {
        self.select_first(|_, key| matches!(key, NodeKey::Worktree(_)))
    }

    /// Selects the first session whose state is `kind`, else the first
    /// session.
    pub fn select_session(&mut self, kind: StateKind) -> bool {
        let of_kind = |model: &Model, key: NodeKey| {
            matches!(key, NodeKey::Session(id)
                if model.session(id).is_some_and(|s| s.kind() == kind))
        };
        self.select_first(of_kind) || self.select_first(|_, key| matches!(key, NodeKey::Session(_)))
    }

    /// Runs `f` on the shared state (the headless equivalent of a click).
    pub fn with_state<R>(
        &mut self,
        f: impl FnOnce(&mut AppState, &mut gpui::Context<'_, AppState>) -> R,
    ) -> R {
        let out = self.state.update(&mut self.cx, f);
        self.settle();
        out
    }

    /// The selected session, if the selection is one.
    #[must_use]
    pub fn selected_session(&mut self) -> Option<SessionId> {
        self.state
            .read_with(&self.cx, |state, _| match state.model.selection() {
                Some(NodeKey::Session(id)) => Some(id),
                _ => None,
            })
    }

    /// Sets a session's state, as a daemon `State` event would.
    pub fn set_session_state(&mut self, id: SessionId, state: SessionState) {
        let event = fleet_core::SessionEvent {
            session: id,
            seq: 1,
            at: Timestamp::now(),
            kind: EventKind::State { state },
        };
        let mut batch = vec![Update::Event(EventBody::Session {
            project: None,
            event,
        })];
        self.push(&mut batch);
        self.settle();
    }

    /// Opens the selected session's transcript with `items` (oldest first), as
    /// the daemon's `open_session` answer would. Needs a selected session.
    ///
    /// # Errors
    ///
    /// Fails when no session is selected.
    pub fn open_transcript(
        &mut self,
        items: Vec<Item>,
        before: Option<String>,
    ) -> Result<SessionId> {
        let id = self
            .selected_session()
            .ok_or_else(|| anyhow!("no session selected"))?;
        self.settle();
        // The transcript's session in the state the shot set, so a running
        // turn shows its steps instead of collapsing.
        let state = self.state.read_with(&self.cx, |s, _| {
            s.model
                .session(id)
                .map_or(SessionState::Idle, |row| row.state.clone())
        });
        let model = sample::model_in(id, state, items, before);
        let serial = self.open_serial();
        self.push(&mut vec![Update::Transcript {
            session: id,
            serial,
            update: TranscriptUpdate::Opened(Box::new(model)),
        }]);
        self.settle();
        Ok(id)
    }

    /// Delivers the approval requests `open_session` listed as pending, as
    /// the bridge does right after the snapshot.
    pub fn deliver_pending_approvals(
        &mut self,
        id: SessionId,
        approvals: Vec<fleet_core::event::ApprovalRequest>,
    ) {
        let serial = self.open_serial();
        self.push(&mut vec![Update::Transcript {
            session: id,
            serial,
            update: TranscriptUpdate::Approvals(approvals),
        }]);
        self.settle();
    }

    /// Delivers the account plan `open_session` carried, as the bridge does
    /// right after the snapshot.
    pub fn deliver_plan(&mut self, id: SessionId, plan: Option<fleet_core::AccountPlan>) {
        let serial = self.open_serial();
        self.push(&mut vec![Update::Transcript {
            session: id,
            serial,
            update: TranscriptUpdate::Plan(plan.map(Box::new)),
        }]);
        self.settle();
    }

    /// Delivers subscription items to the open session.
    pub fn deliver(&mut self, id: SessionId, items: Vec<SubscriptionItem>) {
        let serial = self.open_serial();
        self.push(&mut vec![Update::Transcript {
            session: id,
            serial,
            update: TranscriptUpdate::Items(items),
        }]);
    }

    /// The serial of the open session's slot (what a bridge reply carries).
    fn open_serial(&mut self) -> u64 {
        self.state.read_with(&self.cx, |s, _| {
            s.session
                .as_ref()
                .map_or(0, crate::transcript::SessionSlot::serial)
        })
    }

    /// Asks the workspace for an overlay, as a click would, and draws it.
    pub fn open_overlay(&mut self, request: OverlayRequest) {
        self.state.update(&mut self.cx, |s, cx| {
            s.overlay = Some(request);
            cx.notify();
        });
        self.settle();
    }

    /// Expands a plugin in the open plugins & skills panel.
    pub fn expand_plugin(&mut self, plugin: &str) {
        let window = self.window;
        let plugin = plugin.to_owned();
        window
            .update(&mut self.cx, |ws, _, cx| ws.expand_plugin(&plugin, cx))
            .ok();
        self.settle();
    }

    /// Opens the `which` ("model" or "effort") dropdown of the open
    /// new-session picker, as a click on it would.
    pub fn open_picker_menu(&mut self, which: &str) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, window, cx| {
                ws.open_picker_menu(which, window, cx);
            })
            .ok();
        self.settle();
    }

    /// Opens or closes the session page's background drawer.
    pub fn set_background_open(&mut self, open: bool) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| ws.set_background_open(open, cx))
            .ok();
        self.settle();
    }

    /// Opens or closes a transcript row's disclosure, as a click does.
    pub fn toggle_transcript_item(&mut self, item: fleet_core::ItemId) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.toggle_transcript_item(item, cx);
            })
            .ok();
        self.settle();
    }

    /// Opens the `which` dropdown of the composer footer.
    pub fn open_composer_menu(&mut self, which: &str) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, window, cx| {
                ws.open_composer_menu(which, window, cx);
            })
            .ok();
        self.settle();
    }

    /// One step in the open add-project dialog.
    pub fn add_project_step(&mut self, step: AddProjectStep<'_>) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| ws.drive_add_project(step, cx))
            .ok();
        self.settle();
    }

    /// Whether an overlay is on screen.
    pub fn has_overlay(&mut self) -> bool {
        let window = self.window;
        window
            .read_with(&self.cx, |ws, _| ws.has_overlay())
            .unwrap_or(false)
    }

    /// The group whose configure popover is open.
    pub fn group_editor_open(&mut self) -> Option<fleet_core::WorktreeGroupId> {
        let window = self.window;
        window
            .read_with(&self.cx, crate::views::Workspace::group_editor_open)
            .ok()
            .flatten()
    }

    /// The row whose context menu is open, and whether its group submenu shows.
    pub fn row_menu_open(&mut self) -> Option<(NodeKey, bool)> {
        let window = self.window;
        window
            .read_with(&self.cx, crate::views::Workspace::row_menu_open)
            .ok()
            .flatten()
    }

    /// Whether the light theme is in effect.
    pub fn is_light(&mut self) -> bool {
        self.cx.update(|cx| !cx.global::<Theme>().dark)
    }

    /// Closes the overlay, as Escape or a click away does.
    pub fn dismiss_overlay(&mut self) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| ws.close_overlay(cx))
            .ok();
        self.settle();
    }

    /// Types `text` into the composer and focuses it (the caret shows).
    pub fn type_in_composer(&mut self, text: &str) {
        let window = self.window;
        let text = text.to_owned();
        window
            .update(&mut self.cx, |ws, window, cx| {
                let input = ws.composer_input(cx);
                input.update(cx, |i, cx| i.set_text(&text, cx));
                ws.focus_composer(window, cx);
            })
            .ok();
        self.settle();
    }

    /// Selects the first top-level session that has subagents; returns its id.
    pub fn select_session_with_children(&mut self) -> Option<SessionId> {
        let found = self.select_first(|m, key| {
            matches!(key, NodeKey::Session(id)
                if m.session(id).is_some_and(|s| s.parent.is_none()) && m.children(id).next().is_some())
        });
        found.then(|| self.selected_session()).flatten()
    }

    /// Rows in the open transcript and its list.
    #[must_use]
    pub fn transcript_len(&mut self) -> usize {
        self.state.read_with(&self.cx, |s, _| {
            s.session
                .as_ref()
                .map_or(0, crate::transcript::SessionSlot::len)
        })
    }

    /// Renders the last drawn frame offscreen and writes it to `path` as a PNG.
    ///
    /// # Errors
    ///
    /// Fails when the headless renderer is unavailable or `path` cannot be
    /// written.
    pub fn screenshot(&mut self, path: &Path) -> Result<()> {
        self.settle();
        let image = self
            .cx
            .capture_screenshot(self.window.into())
            .context("capturing the offscreen frame")?;
        image
            .save(path)
            .with_context(|| format!("writing {}", path.display()))
    }

    /// Renders the last drawn frame on the GPU (offscreen) and discards the
    /// pixels: what presenting one frame costs the GPU, for measuring it.
    ///
    /// # Errors
    ///
    /// Fails when the headless renderer is unavailable.
    pub fn render_gpu_frame(&mut self) -> Result<()> {
        self.cx
            .capture_screenshot(self.window.into())
            .context("rendering the offscreen frame")?;
        Ok(())
    }

    /// Frame and apply statistics since the window opened (or since
    /// [`Self::reset_stats`]).
    #[must_use]
    pub fn summary(&mut self) -> Summary {
        self.cx.update(|cx| cx.global::<Perf>().summary())
    }

    /// Forgets the statistics so far (to drop warm-up frames).
    pub fn reset_stats(&mut self) {
        self.cx.update(|cx| cx.set_global(Perf::new()));
    }

    /// Visible sidebar rows.
    #[must_use]
    pub fn rows(&mut self) -> usize {
        self.state
            .read_with(&self.cx, |state, _| state.model.rows().len())
    }
}

/// The design screenshots: `design-{dark,light}-{session,worktree}.png` in
/// `dir`. Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`].
pub fn render_design_shots(dir: &Path, sessions: usize) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(sessions, ThemeMode::Dark)?;
    let mut written = Vec::with_capacity(4);
    for (theme, session_first) in [("dark", true), ("light", false)] {
        if theme == "light" {
            app.toggle_theme();
        }
        let order: [&str; 2] = if session_first {
            ["session", "worktree"]
        } else {
            ["worktree", "session"]
        };
        for target in order {
            let selected = match target {
                "session" => app.select_session(StateKind::Failed),
                _ => app.select_worktree(),
            };
            if !selected {
                return Err(anyhow!("demo fleet has no {target} row"));
            }
            let path = dir.join(format!("design-{theme}-{target}.png"));
            app.screenshot(&path)?;
            written.push(path);
        }
    }
    Ok(written)
}

/// The session-view screenshots: the transcript showcase, the approval card,
/// the composer with text, the new-session picker, a tab menu and the
/// remove-worktree dialog, each in dark and light. Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`].
pub fn render_session_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();

    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(
        id,
        SessionState::Running {
            turn: TurnId::new(),
        },
    );
    // Multi-line shell commands between Thinking rows: each collapsed row must
    // stay one line.
    app.open_transcript(sample::shell_commands(), None)?;
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        let path = dir.join(format!("session-shell-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    app.toggle_theme();

    app.open_transcript(sample::showcase(), Some("older".into()))?;
    app.type_in_composer("Also check the jitter path in the scheduler,\nit uses the same helper.");

    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        let path = dir.join(format!("session-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }

    // The approval card, with a bash command to approve.
    app.set_session_state(
        id,
        SessionState::AwaitingApproval {
            turn: TurnId::new(),
        },
    );
    app.type_in_composer("");
    let folder = serde_json::json!({"command":"make build","cwd":"/work/other","dangerouslyDisableSandbox":true});
    let unknown = serde_json::json!({"command": "make build", "target": {"name": "staging"}});
    let long = serde_json::json!({"command": "echo item ".repeat(1000)});
    let file = serde_json::json!({"file_path": "src/main.rs", "content": "build();\n".repeat(900)});
    for (case, input) in [
        ("small", long.clone()),
        ("small-open", long.clone()),
        ("files", sample::changes(6)),
        ("file", file),
        ("folder", folder),
        ("unknown", unknown),
        ("long", long.clone()),
        ("open", long),
    ] {
        let small = case.starts_with("small");
        let height = if small { 500. } else { SHOT_SIZE.1 };
        app.window.update(&mut app.cx, |_, window, cx| {
            window.resize(size(px(SHOT_SIZE.0), px(height)));
            window.bounds_changed(cx);
        })?;
        let request = sample::approval_with(input);
        let request_id = request.id;
        app.deliver_pending_approvals(id, vec![request]);
        if case.ends_with("open") {
            let view = app.window.read_with(&app.cx, Workspace::session_view)?;
            view.update(&mut app.cx, |view, cx| view.toggle_all(request_id, cx));
        }
        for theme in ["light", "dark"] {
            let path = dir.join(format!("approval-{case}-{theme}.png"));
            app.screenshot(&path)?;
            written.push(path);
            app.toggle_theme();
        }
        app.open_transcript(sample::showcase(), Some("older".into()))?;
    }
    let request = sample::approval_for("cargo build --release && ./scripts/deploy.sh staging");
    app.deliver(
        id,
        vec![sample::event(
            id,
            2,
            EventKind::ApprovalRequested { request },
        )],
    );
    for theme in ["light", "dark"] {
        if theme == "dark" {
            app.toggle_theme();
        }
        let path = dir.join(format!("approval-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }

    // Overlays over the same fleet.
    let worktree = app.with_state(|s, _| s.model.selected_worktree());
    if let Some(worktree) = worktree {
        for theme in ["dark", "light"] {
            if theme == "light" {
                app.toggle_theme();
            }
            for (name, request) in [
                ("picker", OverlayRequest::NewSession(worktree)),
                ("remove-worktree", OverlayRequest::RemoveWorktree(worktree)),
                (
                    "tab-menu",
                    OverlayRequest::TabMenu {
                        session: id,
                        at: gpui::point(px(520.), px(34.)),
                    },
                ),
            ] {
                app.open_overlay(request);
                let path = dir.join(format!("{name}-{theme}.png"));
                app.screenshot(&path)?;
                written.push(path);
                // A click on the scrim dismisses it, as the real layer does.
                app.dismiss_overlay();
            }
        }
    }

    // Dark: the inline rename, the picker with closed tabs, the pages and forms.
    if app.is_light() {
        app.toggle_theme();
    }
    app.with_state(|s, cx| {
        s.renaming = Some(id);
        cx.notify();
    });
    app.settle();
    let path = dir.join("rename-dark.png");
    app.screenshot(&path)?;
    written.push(path);
    app.with_state(|s, cx| {
        s.renaming = None;
        cx.notify();
    });

    if let Some(worktree) = worktree {
        let closed = app.with_state(|s, _| {
            s.model
                .tabs(worktree)
                .skip(1)
                .take(2)
                .cloned()
                .map(|mut r| {
                    r.hidden = true;
                    r
                })
                .collect::<Vec<_>>()
        });
        app.push(&mut vec![Update::ClosedTabs {
            worktree,
            sessions: closed,
        }]);
        app.open_overlay(OverlayRequest::NewSession(worktree));
        let path = dir.join("picker-closed-tabs-dark.png");
        app.screenshot(&path)?;
        written.push(path);
        app.dismiss_overlay();
    }

    if app.select_first(|_, key| matches!(key, NodeKey::Project(_))) {
        let project = app.with_state(|s, _| match s.model.selection() {
            Some(NodeKey::Project(p)) => Some(p),
            _ => None,
        });
        let path = dir.join("project-page-dark.png");
        app.screenshot(&path)?;
        written.push(path);
        if let Some(project) = project {
            app.open_overlay(OverlayRequest::NewWorktree(project));
            let path = dir.join("form-new-worktree-dark.png");
            app.screenshot(&path)?;
            written.push(path);
            app.dismiss_overlay();
        }
    }
    if app.select_worktree() {
        let path = dir.join("worktree-page-dark.png");
        app.screenshot(&path)?;
        written.push(path);
    }
    Ok(written)
}

/// The attached-worktree screenshots, in dark and light: a project page with
/// its "Existing worktrees" section, the "open existing worktree" form, an
/// attached worktree's page (sidebar marker, Detach), the detach
/// confirmation, and the page of a checkout that Fleet can't use with a
/// refused session start. Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`].
pub fn render_attach_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    use fleet_core::model::{WorktreeCandidate, WorktreeOrigin, WorktreeStatus};

    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();

    if !app.select_first(|_, key| matches!(key, NodeKey::Project(_))) {
        return Err(anyhow!("demo fleet has no project"));
    }
    let project = app
        .with_state(|s, _| match s.model.selection() {
            Some(NodeKey::Project(p)) => Some(p),
            _ => None,
        })
        .ok_or_else(|| anyhow!("no project selected"))?;
    // The project's first worktree becomes one the user already had: attached.
    let (mut attached, repo) = app
        .with_state(|s, _| {
            let w = s.model.project_worktrees(project).next()?.worktree.clone();
            let repo = s.model.project(project)?.local_repo.clone()?;
            Some((w, repo))
        })
        .ok_or_else(|| anyhow!("demo project has no worktree"))?;
    let base = repo.display().to_string();
    attached.origin = WorktreeOrigin::Attached;
    attached.path = format!("{base}-fix-parser").into();
    attached.branch = "fix/parser".into();
    let candidate = |path: String, branch: Option<&str>, main: bool| WorktreeCandidate {
        path: path.into(),
        branch: branch.map(Into::into),
        head: Some("3f9c2ab41d7e".into()),
        detached: branch.is_none(),
        locked: false,
        prunable: false,
        unverified: false,
        is_main_checkout: main,
        tracked: None,
    };
    let mut candidates = vec![
        candidate(base.clone(), Some("main"), true),
        WorktreeCandidate {
            tracked: Some(attached.id),
            ..candidate(
                attached.path.display().to_string(),
                Some("fix/parser"),
                false,
            )
        },
        candidate(format!("{base}-release-2.4"), Some("release/2.4"), false),
        candidate(format!("{base}-bisect"), None, false),
        WorktreeCandidate {
            prunable: true,
            ..candidate(
                format!("{base}-old-experiment"),
                Some("old/experiment"),
                false,
            )
        },
    ];
    candidates.truncate(5);
    let (attached_id, attached_path) = (attached.id, attached.path.clone());
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(
        attached,
    ))]);
    app.settle();

    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        app.select_first(|_, key| key == NodeKey::Project(project));
        // Nothing has scanned the user's repository: the page only offers to.
        if !matches!(
            app.with_state(|s, _| s.scan.phase(project).clone()),
            ScanPhase::Idle
        ) {
            return Err(anyhow!("selecting a project scanned its repository"));
        }
        let path = dir.join(format!("attach-project-page-before-scan-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);

        // The user presses "Scan", the answer arrives, two rows are picked.
        check_scan_wiring(&mut app, project, &candidates)?;
        let path = dir.join(format!("attach-project-page-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);

        app.open_overlay(OverlayRequest::AttachWorktree(project));
        let path = dir.join(format!("attach-open-existing-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
        app.dismiss_overlay();

        app.select_first(|_, key| key == NodeKey::Worktree(attached_id));
        // Opening an attached worktree's page asked for a status refresh
        // (the project page and the scan did not).
        if app.with_state(|s, _| s.refresh.last()) != Some(attached_id) {
            return Err(anyhow!(
                "opening an attached worktree's page did not ask for a refresh"
            ));
        }
        let path = dir.join(format!("attach-worktree-page-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);

        app.open_overlay(OverlayRequest::DetachWorktree(attached_id));
        let path = dir.join(format!("attach-detach-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
        app.dismiss_overlay();
    }

    // The daemon's refusal (`check_leaseable`), as the app words it.
    let refusal = format!(
        "Could not create the session: Conflict: Fleet can't use the worktree folder {}. Check that it is there, that it is still a worktree of its project and that Fleet may open it, then try again.",
        attached_path.display()
    );
    app.push(&mut vec![
        Update::Event(EventBody::WorktreeStatus {
            id: attached_id,
            project,
            status: WorktreeStatus {
                missing: true,
                ..WorktreeStatus::default()
            },
        }),
        Update::SessionStartFailed {
            worktree: attached_id,
            message: refusal,
            precondition: true,
        },
    ]);
    app.settle();
    for theme in ["light", "dark"] {
        if theme == "dark" {
            app.toggle_theme();
        }
        let path = dir.join(format!("attach-refused-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    Ok(written)
}

/// The click path of the project page's scan, end to end through the real
/// state: pressing the button starts a scan (once), the daemon's answer shows
/// the results, only rows that can be attached can be picked, and a worktree
/// event for a picked row flips it to attached without scanning again.
fn check_scan_wiring(
    app: &mut HeadlessApp,
    project: fleet_core::ProjectId,
    candidates: &[fleet_core::model::WorktreeCandidate],
) -> Result<()> {
    let phase = |app: &mut HeadlessApp| app.with_state(|s, _| s.scan.phase(project).clone());
    app.with_state(|s, cx| s.scan_project(project, cx));
    if phase(app) != ScanPhase::Scanning {
        return Err(anyhow!("pressing the scan button did not start a scan"));
    }
    // An answer to an earlier scan (numbers only go up) is not this scan's.
    let scan = app.with_state(|s, _| s.scan.generation());
    app.push(&mut vec![Update::Scan {
        project,
        scan: scan.saturating_sub(1),
        result: Ok(Vec::new()),
    }]);
    app.settle();
    if phase(app) != ScanPhase::Scanning {
        return Err(anyhow!("a superseded scan's answer was taken"));
    }
    app.push(&mut vec![Update::Scan {
        project,
        scan,
        result: Ok(candidates.to_vec()),
    }]);
    app.settle();
    if !matches!(phase(app), ScanPhase::Found(_)) {
        return Err(anyhow!("the scan answer did not show the results"));
    }
    for candidate in candidates {
        app.with_state(|s, cx| s.toggle_scan_result(&candidate.path, cx));
    }
    // Every row that could be attached is now picked; the tracked one and
    // the one whose checkout is gone never are.
    let (picked, attachable) = app.with_state(|s, _| {
        s.scan
            .found()
            .map(|f| (f.picked_count(), f.attachable_count()))
            .unwrap_or_default()
    });
    if picked != attachable || picked == 0 {
        return Err(anyhow!("picked {picked} of {attachable} attachable rows"));
    }
    // Leave one row unpicked, as a user choosing a few would.
    if let Some(last) = candidates
        .iter()
        .rev()
        .find(|c| crate::model::attachable(c))
    {
        app.with_state(|s, cx| s.toggle_scan_result(&last.path, cx));
    }
    Ok(())
}

/// The click path of the open session panel, end to end through the real
/// state: a toggle flips the screen at once and queues the daemon request
/// (none here: no bridge), and the daemon's `session_plugins` event settles
/// the pending flag. `caught_up` is what that event carries.
fn check_plugin_wiring(
    app: &mut HeadlessApp,
    caught_up: &fleet_core::plugins::SessionPluginsInfo,
) -> Result<()> {
    let skill = ("ud-perf", "react-memory-patterns");
    let flipped = |app: &mut HeadlessApp| {
        app.with_state(|s, _| {
            s.plugins
                .selection()
                .is_some_and(|sel| sel.is_skill_disabled(skill.0, skill.1))
        })
    };
    if flipped(app) {
        return Err(anyhow!("the skill started switched off"));
    }
    app.with_state(|s, cx| s.toggle_skill(skill.0, skill.1, cx));
    if !flipped(app) {
        return Err(anyhow!("clicking a skill did not switch it off on screen"));
    }
    if !app.with_state(|s, _| s.plugins.pending()) {
        return Err(anyhow!(
            "the panel lost the pending flag before the daemon answered"
        ));
    }
    // The daemon's event carries the stored selection (our click was not
    // applied there in this check) and says the harness caught up.
    app.push(&mut vec![Update::Event(EventBody::SessionPlugins(
        caught_up.clone(),
    ))]);
    app.settle();
    if app.with_state(|s, _| s.plugins.pending()) {
        return Err(anyhow!("the event did not clear the pending notice"));
    }
    if flipped(app) {
        return Err(anyhow!(
            "the event did not replace the optimistic selection"
        ));
    }
    Ok(())
}

/// The plugins & skills screenshots: a session's panel with one plugin
/// expanded, a skill off and the pending notice (dark and light), the same for
/// a harness without plugin support, a project's defaults and the empty
/// catalog (dark). Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`].
pub fn render_plugin_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    use fleet_core::plugins::{PluginSelection, SessionPluginsInfo};

    use crate::bridge::demo_plugin_catalog;

    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();

    let session = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(
        session,
        SessionState::Running {
            turn: TurnId::new(),
        },
    );
    let selection = {
        let mut s = PluginSelection::of(["ud-perf", "ud-canopy-data"]);
        s.disabled_skills.push(fleet_core::plugins::SkillRef::new(
            "ud-perf",
            "memory-audit",
        ));
        s.normalize();
        s
    };
    let info = |supported: bool, pending: bool| SessionPluginsInfo {
        session,
        project: None,
        selection: selection.clone(),
        generation: 3,
        pending,
        supported,
    };

    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        app.open_overlay(OverlayRequest::SessionPlugins(session));
        app.push(&mut vec![
            Update::PluginCatalog(demo_plugin_catalog()),
            Update::SessionPlugins(Box::new(info(true, true))),
        ]);
        app.expand_plugin("ud-perf");
        let path = dir.join(format!("plugins-session-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
        if theme == "dark" {
            check_plugin_wiring(&mut app, &info(true, false))?;
        }
        app.dismiss_overlay();
    }

    // The same selection on an agent that cannot load plugins.
    if app.is_light() {
        app.toggle_theme();
    }
    app.open_overlay(OverlayRequest::SessionPlugins(session));
    app.push(&mut vec![
        Update::PluginCatalog(demo_plugin_catalog()),
        Update::SessionPlugins(Box::new(info(false, false))),
    ]);
    let path = dir.join("plugins-unsupported-dark.png");
    app.screenshot(&path)?;
    written.push(path);
    app.dismiss_overlay();

    // A project's defaults, and an empty catalog.
    if app.select_first(|_, key| matches!(key, NodeKey::Project(_))) {
        let project = app.with_state(|s, _| match s.model.selection() {
            Some(NodeKey::Project(p)) => Some(p),
            _ => None,
        });
        if let Some(project) = project {
            let defaults = PluginSelection::of(["ud-canopy-data", "ud-internal-mcps"]);
            app.open_overlay(OverlayRequest::ProjectPlugins(project));
            app.push(&mut vec![
                Update::PluginCatalog(demo_plugin_catalog()),
                Update::ProjectPlugins {
                    project,
                    selection: defaults,
                },
            ]);
            app.expand_plugin("ud-internal-mcps");
            let path = dir.join("plugins-project-dark.png");
            app.screenshot(&path)?;
            written.push(path);
            app.dismiss_overlay();

            app.open_overlay(OverlayRequest::ProjectPlugins(project));
            app.push(&mut vec![
                Update::PluginCatalog(Vec::new()),
                Update::ProjectPlugins {
                    project,
                    selection: PluginSelection::none(),
                },
            ]);
            let path = dir.join("plugins-empty-dark.png");
            app.screenshot(&path)?;
            written.push(path);
            app.dismiss_overlay();
        }
    }
    Ok(written)
}

/// What [`run_bench`] renders.
#[derive(Debug, Clone, Copy)]
pub struct BenchConfig {
    /// Sessions in the demo fleet.
    pub sessions: usize,
    /// Frames measured.
    pub frames: usize,
    /// Frames rendered first and discarded (glyph atlas, caches).
    pub warmup: usize,
    /// Synthetic events applied between consecutive frames.
    pub events_per_frame: usize,
    /// A sidebar search kept on for the whole run.
    pub query: Option<&'static str>,
    /// Scroll the sidebar a little before every frame (the sticky rows).
    pub scroll: bool,
}

impl Default for BenchConfig {
    /// 10,000 sessions at about 2,000 events/s (33 per 60 Hz frame).
    fn default() -> Self {
        Self {
            sessions: 10_000,
            frames: 600,
            warmup: 60,
            events_per_frame: 33,
            query: None,
            scroll: false,
        }
    }
}

/// Result of [`run_bench`]. Times are CPU milliseconds on one thread; GPU time
/// and presentation are not included.
#[derive(Debug, Clone, Copy)]
pub struct BenchReport {
    /// Sidebar rows at the end.
    pub rows: usize,
    /// Frames measured.
    pub frames: usize,
    /// Events applied.
    pub events: u64,
    /// Render start to paint end of the root view.
    pub frame: Percentiles,
    /// Apply of one batch to the model.
    pub apply: Percentiles,
    /// A whole simulated frame: apply + draw (event generation excluded).
    pub total: Percentiles,
    /// Resident set size of this process afterwards.
    pub rss_bytes: Option<u64>,
}

/// Renders `config.frames` frames of a demo fleet with a synthetic event batch
/// applied before each, and reports CPU time per frame.
///
/// # Errors
///
/// See [`HeadlessApp::new`].
pub fn run_bench(config: BenchConfig) -> Result<BenchReport> {
    let mut world = DemoWorld::new(config.sessions);
    let model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
    let mut app = HeadlessApp::new(
        size(px(SHOT_SIZE.0), px(SHOT_SIZE.1)),
        ThemeMode::Dark,
        model,
    )?;
    app.select_worktree();
    if let Some(query) = config.query {
        app.with_state(|s, cx| {
            s.model
                .update_nav_filter(|f| query.clone_into(&mut f.query));
            cx.notify();
        });
    }

    let started = Instant::now();
    let mut events = Vec::with_capacity(config.events_per_frame);
    let mut batch: Vec<Update> = Vec::with_capacity(config.events_per_frame + 1);
    let mut totals_ms = Vec::with_capacity(config.frames);
    let mut applied = 0u64;
    for frame in 0..config.warmup + config.frames {
        if frame == config.warmup {
            app.reset_stats();
            applied = 0;
        }
        events.clear();
        world.step(config.events_per_frame, &mut events);
        applied += events.len() as u64;
        batch.extend(events.drain(..).map(Update::Event));
        if frame % 120 == 0 {
            batch.push(Update::Status {
                at: Instant::now(),
                status: Box::new(world.status(started)),
            });
        }
        app.push(&mut batch);
        let t = Instant::now();
        if config.scroll {
            // Down for two seconds, then back up: rows pin and unpin.
            let dy = if (frame / 120) % 2 == 0 { -24.0 } else { 24.0 };
            app.wheel(
                gpui::point(px(120.0), px(crate::views::SIDEBAR_LIST_TOP + 200.0)),
                dy,
            );
        }
        app.step();
        if frame >= config.warmup {
            totals_ms.push(t.elapsed().as_secs_f32() * 1000.0);
        }
    }
    let Summary { frame, apply } = app.summary();
    Ok(BenchReport {
        rows: app.rows(),
        frames: config.frames,
        events: applied,
        frame,
        apply,
        total: crate::perf::percentiles(&mut totals_ms),
        rss_bytes: rss_bytes(),
    })
}

/// What [`run_session_bench`] renders.
#[derive(Debug, Clone, Copy)]
pub struct SessionBenchConfig {
    /// Items in the transcript when the session opens.
    pub items: usize,
    /// Frames measured (60 per second of simulated time).
    pub frames: usize,
    /// Frames rendered first and discarded.
    pub warmup: usize,
    /// Items appended per second while following the tail.
    pub appends_per_sec: usize,
    /// Fill the transcript with replies holding 20-row tables
    /// ([`sample::bulk_tables`]) instead of the mixed working session.
    pub tables: bool,
}

impl Default for SessionBenchConfig {
    /// A 10,000-item transcript, 50 new items per second, 10 s of frames.
    fn default() -> Self {
        Self {
            items: 10_000,
            frames: 600,
            warmup: 60,
            appends_per_sec: 50,
            tables: false,
        }
    }
}

/// Result of [`run_session_bench`]. Times are CPU milliseconds on one thread.
#[derive(Debug, Clone, Copy)]
pub struct SessionBenchReport {
    /// Rows in the transcript at the end.
    pub rows: usize,
    /// Items appended during the measured frames.
    pub appended: usize,
    /// Stream deltas delivered during the measured frames.
    pub deltas: usize,
    /// Render start to paint end of the root view.
    pub frame: Percentiles,
    /// A whole simulated frame: apply + draw.
    pub total: Percentiles,
    /// The same frames with nothing arriving (the floor).
    pub idle_total: Percentiles,
    /// Resident set size of this process afterwards.
    pub rss_bytes: Option<u64>,
    /// Whether the list was still following the tail at the end.
    pub following: bool,
}

/// Opens a session with a long transcript and renders frames while items are
/// appended and the last row streams text.
///
/// # Errors
///
/// See [`HeadlessApp::new`].
pub fn run_session_bench(config: SessionBenchConfig) -> Result<SessionBenchReport> {
    let mut app = HeadlessApp::demo(400, ThemeMode::Dark)?;
    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(
        id,
        SessionState::Running {
            turn: TurnId::new(),
        },
    );
    let items = if config.tables {
        sample::bulk_tables(config.items)
    } else {
        sample::bulk(config.items)
    };
    app.open_transcript(items, Some("older".into()))?;
    app.type_in_composer("");
    for _ in 0..30 {
        app.step();
    }

    // Idle floor: the same session, nothing arriving.
    let mut idle_ms = Vec::with_capacity(config.frames);
    for _ in 0..config.frames {
        let t = Instant::now();
        app.step();
        idle_ms.push(t.elapsed().as_secs_f32() * 1000.0);
    }

    let mut seq = 10u64;
    let mut carry = 0.0f64;
    #[expect(clippy::cast_precision_loss, reason = "a rate")]
    let per_frame = config.appends_per_sec as f64 / 60.0;
    let mut streaming = sample::assistant("");
    let mut totals_ms = Vec::with_capacity(config.frames);
    let (mut appended, mut deltas) = (0usize, 0usize);
    for frame in 0..config.warmup + config.frames {
        if frame == config.warmup {
            app.reset_stats();
            appended = 0;
            deltas = 0;
            totals_ms.clear();
        }
        let mut batch = Vec::new();
        carry += per_frame;
        while carry >= 1.0 {
            carry -= 1.0;
            seq += 1;
            appended += 1;
            // Mostly finished steps; every fifth is a new streaming answer.
            if appended % 5 == 0 {
                streaming = sample::assistant("");
                batch.push(sample::upsert(id, seq, streaming.clone()));
            } else {
                let call = sample::tool(
                    fleet_core::event::ToolKind::Read,
                    "Read",
                    "src/lib.rs",
                    fleet_core::event::ToolStatus::Completed,
                    Some("pub fn run() {}\n"),
                );
                batch.push(sample::upsert(id, seq, call));
            }
        }
        // The last streaming row grows every frame.
        batch.push(sample::delta(
            id,
            streaming.id,
            "words arriving in the last row ",
        ));
        deltas += 1;
        app.deliver(id, batch);
        let t = Instant::now();
        app.step();
        if frame >= config.warmup {
            totals_ms.push(t.elapsed().as_secs_f32() * 1000.0);
        }
    }
    let Summary { frame, .. } = app.summary();
    let window = app.window;
    let following = window
        .read_with(&app.cx, Workspace::following_tail)
        .unwrap_or(false);
    Ok(SessionBenchReport {
        rows: app.transcript_len(),
        appended,
        deltas,
        frame,
        total: crate::perf::percentiles(&mut totals_ms),
        idle_total: crate::perf::percentiles(&mut idle_ms),
        rss_bytes: rss_bytes(),
        following,
    })
}

/// This process's resident set size, from `ps` (no libc dependency).
fn rss_bytes() -> Option<u64> {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    let kib: u64 = String::from_utf8_lossy(&out.stdout).trim().parse().ok()?;
    Some(kib * 1024)
}
