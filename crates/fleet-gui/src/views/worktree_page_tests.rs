//! Real workspace interaction with fake desktop discovery and launch.
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use fleet_core::pull_request::{PullRequest, PullRequestState};
use fleet_core::{Timestamp, WorktreeId, WorktreeLabel};
use fleet_test_tempdir as tempfile;
use gpui::{AppContext as _, Bounds, Entity, TestAppContext, VisualTestContext, WindowHandle, px};

use crate::bridge::{DemoWorld, MAILBOX_CAPACITY, Mailbox};
use crate::model::{ExpandDefaults, Model, NodeKey, PrefsState};
use crate::open_in::{DesktopApps, LaunchError, OpenIn, Target};
use crate::prefs::{Locks, Prefs};
use crate::state::{AppState, DRAIN_INTERVAL};
use crate::theme::{Theme, ThemeMode};
use crate::views::Workspace;

#[derive(Debug, Default)]
struct FakeApps {
    calls: Mutex<Vec<PathBuf>>,
    missing: std::sync::atomic::AtomicBool,
    fail: bool,
}

impl DesktopApps for FakeApps {
    fn detect(&self) -> Vec<Target> {
        if self.missing.load(std::sync::atomic::Ordering::Relaxed) {
            return vec![];
        }
        vec![Target {
            id: "cursor",
            name: "Cursor",
            path: "/Applications/Cursor.app".into(),
            icon: None,
        }]
    }
    fn launch(&self, _: &Target, cwd: &Path) -> Result<(), LaunchError> {
        if self.missing.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(LaunchError::Unavailable);
        }
        if self.fail {
            return Err(LaunchError::Failed("Launch refused".into()));
        }
        self.calls.lock().expect("calls").push(cwd.to_owned());
        Ok(())
    }
}

struct Gui {
    window: WindowHandle<Workspace>,
    state: Entity<AppState>,
    worktree: WorktreeId,
    cwd: PathBuf,
}
impl Gui {
    fn boot(cx: &mut TestAppContext, pr: bool, fake: Arc<FakeApps>, path: PathBuf) -> Self {
        cx.update(|cx| {
            cx.set_global(Theme::resolve(
                ThemeMode::Dark,
                gpui::WindowAppearance::Dark,
            ));
            cx.set_global(crate::perf::Perf::new());
            cx.set_global(crate::clock::Clock::new(cx));
            crate::actions::bind_keys(cx);
        });
        let mut snapshot = DemoWorld::new(4).snapshot();
        let entry = &mut snapshot.worktrees[0];
        entry.worktree.label = WorktreeLabel::fit(
            "A very long worktree title with enough words to overflow the header without moving its actions anywhere",
        );
        entry.pull_request = pr.then(|| {
            Box::new(PullRequest {
                number: 7,
                url: "https://github.com/acme/widgets/pull/7".into(),
                title: "Improve widgets".into(),
                state: PullRequestState::Open,
                merge_queue: None,
                checks: None,
                body_preview: String::new(),
                author: None,
                updated_at: Timestamp(0),
                base_ref: "main".into(),
            })
        });
        let worktree = entry.worktree.id;
        let cwd = entry.worktree.path.clone();
        let mut model = Model::from_snapshot(snapshot, ExpandDefaults::default());
        model.select_key(NodeKey::Worktree(worktree));
        let state = cx.new(|cx| {
            let mut state = AppState::new(
                cx,
                Mailbox::new(MAILBOX_CAPACITY),
                ExpandDefaults::default(),
                true,
            );
            state.model = model;
            state.open_in = OpenIn::new(fake);
            state.open_in.targets = state.open_in.desktop.as_ref().expect("fake").detect();
            state.settings.prefs = PrefsState::new(
                Prefs::default(),
                Locks::default(),
                ThemeMode::Dark,
                Some(path),
            );
            state
        });
        let window = cx.add_window(|window, cx| Workspace::new(state.clone(), window, cx));
        let gui = Self {
            window,
            state,
            worktree,
            cwd,
        };
        gui.settle(cx);
        gui
    }
    fn settle(&self, cx: &mut TestAppContext) {
        for _ in 0..4 {
            cx.executor().advance_clock(DRAIN_INTERVAL);
            cx.run_until_parked();
            cx.update_window(self.window.into(), |_, window, cx| {
                window.draw(cx).clear(cx);
            })
            .expect("test window");
        }
    }
    fn bounds(
        &self,
        cx: &mut TestAppContext,
        selector: &'static str,
    ) -> Option<Bounds<gpui::Pixels>> {
        VisualTestContext::from_window(self.window.into(), cx).debug_bounds(selector)
    }
    fn click(&self, cx: &mut TestAppContext, selector: &'static str) {
        let at = self.bounds(cx, selector).expect("painted control").center();
        let mut visual = VisualTestContext::from_window(self.window.into(), cx);
        visual.simulate_mouse_move(at, None, gpui::Modifiers::default());
        visual.simulate_mouse_down(at, gpui::MouseButton::Left, gpui::Modifiers::default());
        visual.simulate_mouse_up(at, gpui::MouseButton::Left, gpui::Modifiers::default());
        self.settle(cx);
    }
}

#[gpui::test]
fn worktree_actions_have_their_own_row_and_pr_has_its_own_section(cx: &mut TestAppContext) {
    let dir = tempfile::tempdir().expect("home");
    let gui = Gui::boot(
        cx,
        true,
        Arc::new(FakeApps::default()),
        dir.path().join("gui.json"),
    );
    let selectors = [
        "refresh-status",
        "worktree-open-app",
        "worktree-open-menu",
        "remove-worktree",
        "new-session",
    ];
    let bounds: Vec<_> = selectors
        .iter()
        .map(|s| gui.bounds(cx, s).expect("action"))
        .collect();
    for pair in bounds.windows(2) {
        assert!(pair[0].right() <= pair[1].left(), "action order: {pair:?}");
        assert_eq!(pair[0].top(), pair[1].top());
    }
    let title = gui.bounds(cx, "header-title").expect("title");
    assert!(title.top() >= bounds[0].bottom());
    let text = gui.bounds(cx, "header-title-text").expect("text");
    let pencil = gui.bounds(cx, "label-worktree").expect("pencil");
    assert!(pencil.left() >= text.right());
    assert!(pencil.left() - text.right() <= px(8.));
    let git = gui.bounds(cx, "facts-Git").expect("git");
    let pr = gui.bounds(cx, "facts-Pull request").expect("PR subsection");
    assert!(pr.top() > git.bottom());
    assert!(gui.bounds(cx, "facts-Sessions").expect("sessions").top() > pr.bottom());
}

#[gpui::test]
fn no_pr_means_no_pr_section(cx: &mut TestAppContext) {
    let dir = tempfile::tempdir().expect("home");
    let gui = Gui::boot(
        cx,
        false,
        Arc::new(FakeApps::default()),
        dir.path().join("gui.json"),
    );
    assert!(gui.bounds(cx, "facts-Pull request").is_none());
    assert!(gui.bounds(cx, "facts-Git").is_some());
}

#[gpui::test]
fn removal_offers_optional_force_when_status_is_unknown_or_worktree_failed(
    cx: &mut TestAppContext,
) {
    let dir = tempfile::tempdir().expect("home");
    let gui = Gui::boot(
        cx,
        false,
        Arc::new(FakeApps::default()),
        dir.path().join("gui.json"),
    );
    for (failed, known_status, optional_force) in [
        (false, false, true),
        (true, true, true),
        (false, true, false),
    ] {
        let mut snapshot = DemoWorld::new(4).snapshot();
        snapshot.sessions.clear();
        let entry = &mut snapshot.worktrees[0];
        entry.status = known_status.then(fleet_core::model::WorktreeStatus::default);
        if failed {
            entry.worktree.state = fleet_core::model::WorktreeState::Failed {
                reason: "Removal needs force".to_owned(),
            };
        }
        let worktree = entry.worktree.id;
        gui.state.update(cx, |state, cx| {
            state.model = Model::from_snapshot(snapshot, ExpandDefaults::default());
            state.model.select_key(NodeKey::Worktree(worktree));
            cx.notify();
        });
        gui.settle(cx);
        for &force in if optional_force {
            &[false, true][..]
        } else {
            &[false]
        } {
            gui.click(cx, "remove-worktree");
            assert_eq!(gui.bounds(cx, "force-remove").is_some(), optional_force);
            if force {
                gui.click(cx, "force-remove");
            }
            gui.click(cx, "confirm-remove");
            gui.state.read_with(cx, |state, _| {
                assert_eq!(
                    state.sent.last(),
                    Some(&crate::bridge::Action::RemoveWorktree { worktree, force })
                );
            });
        }
        if !optional_force {
            // The daemon refuses on its fresh check; the row stays the same.
            gui.click(cx, "remove-worktree");
            gui.click(cx, "force-remove");
            gui.click(cx, "confirm-remove");
            gui.state.read_with(cx, |state, _| {
                assert_eq!(
                    state.sent.last(),
                    Some(&crate::bridge::Action::RemoveWorktree {
                        worktree,
                        force: true
                    })
                );
            });
        }
    }
}

#[gpui::test]
fn menu_choice_persists_then_primary_opens_the_worktree_directory(cx: &mut TestAppContext) {
    let dir = tempfile::tempdir().expect("home");
    let path = dir.path().join("gui.json");
    let fake = Arc::new(FakeApps::default());
    let gui = Gui::boot(cx, false, fake.clone(), path.clone());
    gui.click(cx, "worktree-open-app");
    assert!(
        fake.calls.lock().expect("calls").is_empty(),
        "first click is the menu"
    );
    VisualTestContext::from_window(gui.window.into(), cx).simulate_keystrokes("down enter");
    gui.settle(cx);
    assert_eq!(
        fake.calls.lock().expect("calls").as_slice(),
        std::slice::from_ref(&gui.cwd)
    );
    let mut saved = Prefs::load(&path).expect("saved preference");
    assert_eq!(saved.last_open_app.as_deref(), Some("cursor"));
    // A geometry or General write preserves the pick.
    saved.reduce_motion = Some(true);
    saved.save(&path).expect("save General");
    gui.state.update(cx, |state, _| {
        state.settings.prefs = PrefsState::new(
            Prefs::load(&path).expect("reload"),
            Locks::default(),
            ThemeMode::Dark,
            Some(path.clone()),
        );
    });
    gui.click(cx, "worktree-open-app");
    assert_eq!(fake.calls.lock().expect("calls").len(), 2);
    gui.click(cx, "worktree-open-menu");
    assert_eq!(
        fake.calls.lock().expect("calls").len(),
        2,
        "chevron never launches"
    );
}

#[gpui::test]
fn an_uninstalled_remembered_app_reopens_the_menu_without_changing_preferences(
    cx: &mut TestAppContext,
) {
    let dir = tempfile::tempdir().expect("home");
    let fake = Arc::new(FakeApps::default());
    let gui = Gui::boot(cx, false, fake.clone(), dir.path().join("gui.json"));
    gui.state.update(cx, |state, _| {
        state.settings.prefs.set_open_app("cursor".into());
    });
    fake.missing
        .store(true, std::sync::atomic::Ordering::Relaxed);
    gui.click(cx, "worktree-open-app");
    assert!(fake.calls.lock().expect("calls").is_empty());
    assert!(
        gui.bounds(cx, "worktree-open-picker").is_some(),
        "async missing-app completion opens the picker"
    );
    gui.state.read_with(cx, |state, _| {
        assert!(state.open_in.targets.is_empty());
        assert_eq!(
            state.settings.prefs.prefs().last_open_app.as_deref(),
            Some("cursor")
        );
        assert!(!state.open_in.launching);
    });
}

#[gpui::test]
fn failed_launch_keeps_the_previous_pick_and_reports_the_failure(cx: &mut TestAppContext) {
    let dir = tempfile::tempdir().expect("home");
    let path = dir.path().join("gui.json");
    let gui = Gui::boot(
        cx,
        false,
        Arc::new(FakeApps {
            fail: true,
            ..FakeApps::default()
        }),
        path.clone(),
    );
    gui.state.update(cx, |state, cx| {
        state.settings.prefs.set_open_app("finder".into());
        state.open_worktree_in(gui.worktree, Some("cursor"), Bounds::default(), cx);
    });
    gui.settle(cx);
    gui.state.read_with(cx, |state, _| {
        assert_eq!(
            state.settings.prefs.prefs().last_open_app.as_deref(),
            Some("finder")
        );
        assert_eq!(state.page_error(), Some("Launch refused"));
        assert!(!state.open_in.launching);
    });
    assert!(
        !path.exists(),
        "failed launches do not write a new preference"
    );
}

#[gpui::test]
fn the_app_picker_dismisses_on_escape_and_when_its_page_leaves(cx: &mut TestAppContext) {
    let dir = tempfile::tempdir().expect("home");
    let gui = Gui::boot(
        cx,
        false,
        Arc::new(FakeApps::default()),
        dir.path().join("gui.json"),
    );
    gui.click(cx, "worktree-open-menu");
    assert!(gui.bounds(cx, "worktree-open-picker").is_some());
    VisualTestContext::from_window(gui.window.into(), cx).simulate_keystrokes("escape");
    gui.settle(cx);
    assert!(gui.bounds(cx, "worktree-open-picker").is_none());
    gui.click(cx, "worktree-open-menu");
    gui.state.update(cx, |state, cx| {
        state.open_settings_page(None, cx);
    });
    gui.settle(cx);
    assert!(gui.bounds(cx, "worktree-open-picker").is_none());
}

#[gpui::test]
fn a_highlighted_copy_path_stays_selected_when_discovery_finishes(cx: &mut TestAppContext) {
    let dir = tempfile::tempdir().expect("home");
    let fake = Arc::new(FakeApps::default());
    let gui = Gui::boot(cx, false, fake.clone(), dir.path().join("gui.json"));
    // Hold discovery in flight until the user has highlighted the only action.
    gui.state.update(cx, |state, _| {
        state.open_in.targets.clear();
        state.open_in.loading = true;
    });
    gui.click(cx, "worktree-open-menu");
    VisualTestContext::from_window(gui.window.into(), cx).simulate_keystrokes("down");
    // Deliver the background discovery result between Down and Enter.
    gui.state.update(cx, |state, cx| {
        state.open_in.targets = fake.detect();
        state.open_in.loading = false;
        cx.notify();
    });
    gui.settle(cx);
    VisualTestContext::from_window(gui.window.into(), cx).simulate_keystrokes("enter");
    gui.settle(cx);
    assert!(
        fake.calls.lock().expect("calls").is_empty(),
        "Copy path must not become an application launch"
    );
    let copied = cx.update(|cx| cx.read_from_clipboard().and_then(|item| item.text()));
    assert_eq!(copied.as_deref(), Some(gui.cwd.to_string_lossy().as_ref()));
}
