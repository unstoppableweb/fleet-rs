//! Worktree labels, headlessly: the shots (the page header with the label as
//! its title and the branch under it, the inline field, the sidebar rows, the
//! project page's list, a worktree mid-rebase titled by the branch being
//! rebased) and the checks of the edit flow, driven through the real state
//! and views.
//!
//! The daemon's answers are pushed through the mailbox the way the bridge
//! would, so what is checked is the page's own behaviour: nothing is shown
//! until the daemon has accepted it, a refusal leaves the old title and says
//! why, Escape cancels, and the branch is the title again once the label is
//! cleared.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Project, ProjectSource, ProjectState,
    Session, SessionState, Worktree, WorktreeOrigin, WorktreeState, WorktreeStatus,
};
use fleet_core::{
    Change, ProjectId, SessionId, Slug, Timestamp, TurnId, WorktreeId, WorktreeLabel,
};
use fleet_protocol::{EventBody, WorktreeEntry};
use gpui::{px, size};

use super::{HeadlessApp, expect};
use crate::bridge::{Action, Update};
use crate::model::{ExpandDefaults, Model, NodeKey, SessionRow, Snapshot};
use crate::theme::ThemeMode;
use crate::views::Workspace;

/// A window tall enough for the page and the whole sidebar tree.
const SIZE: (f32, f32) = (1360.0, 760.0);

/// A label that cannot fit on a row or in a header.
const LONG: &str = "Investigate the intermittent timeout in the nightly build that only \
                    fails on the EU runners";

struct Fleet {
    model: Model,
    project: ProjectId,
    /// No label: the branch is the title.
    plain: WorktreeId,
    /// An owned worktree with a label.
    named: WorktreeId,
    /// An attached one with a label.
    attached: WorktreeId,
    /// A label too long for its row.
    long: WorktreeId,
    /// Mid-rebase (HEAD detached) after its branch was renamed: the row still
    /// records the old name.
    rebasing: WorktreeId,
}

fn worktree(
    project: ProjectId,
    branch: &str,
    label: Option<&str>,
    origin: WorktreeOrigin,
) -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        rank: None,
        id: WorktreeId::new(),
        project_id: project,
        slug: Slug::generate(),
        branch: branch.into(),
        base_ref: "main".into(),
        path: PathBuf::from(format!("/work/fleet/{}", branch.replace('/', "-"))),
        state: WorktreeState::Ready,
        created_at: Timestamp(1_760_000_000_000),
        origin,
        label: label.and_then(|l| WorktreeLabel::parse(l).ok().flatten()),
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

fn status(branch: &str, ahead: u32, staged: u32) -> WorktreeStatus {
    WorktreeStatus {
        branch: Some(branch.into()),
        head: Some("3f9c2ab41d7e".into()),
        upstream: Some(format!("origin/{branch}").into()),
        ahead,
        staged,
        ..WorktreeStatus::default()
    }
}

fn session(project: ProjectId, worktree: WorktreeId, title: &str, state: SessionState) -> Session {
    let id = SessionId::new();
    Session {
        pinned: false,
        background: Vec::new(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        disable_native_subagents: None,
        id,
        parent: None,
        root: id,
        depth: 0,
        project_id: Some(project),
        worktree_id: Some(worktree),
        cwd: PathBuf::from("/work/fleet"),
        harness: HarnessRef {
            kind: HarnessKind::Claude,
            agent: None,
        },
        model: None,
        reasoning_effort: None,
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: title.into(),
        state,
        native: NativeRef::default(),
        created_at: Timestamp(0),
        last_active_at: Timestamp(0),
        tab_order: 0,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

fn fleet() -> Fleet {
    let project = Project {
        rank: None,
        id: ProjectId::new(),
        slug: Slug::generate(),
        name: "fleet".into(),
        source: ProjectSource::Local {
            path: PathBuf::from("/work/fleet"),
        },
        mirror_path: PathBuf::from("/fleet/repos/fleet.git"),
        default_branch: "main".into(),
        local_repo: Some(PathBuf::from("/work/fleet")),
        state: ProjectState::Ready,
        created_at: Timestamp(0),
        reuse: fleet_core::model::WorktreeReuse::default(),
    };
    let pid = project.id;
    let plain = worktree(pid, "fix/login-redirect", None, WorktreeOrigin::Owned);
    let named = worktree(
        pid,
        "feat/onboarding-v2",
        Some("Redesign onboarding"),
        WorktreeOrigin::Owned,
    );
    let attached = worktree(
        pid,
        "hotfix/cache-ttl",
        Some("Production cache hotfix"),
        WorktreeOrigin::Attached,
    );
    let long = worktree(pid, "chore/ci-flake", Some(LONG), WorktreeOrigin::Owned);
    let running = SessionState::Running {
        turn: TurnId::new(),
    };
    let sessions = vec![
        session(pid, named.id, "Implement the new steps", running),
        session(pid, attached.id, "Check the TTL math", SessionState::Idle),
    ];
    let rebasing = worktree(pid, "fleet/oak-phyd", None, WorktreeOrigin::Owned);
    let ids = (plain.id, named.id, attached.id, long.id, rebasing.id);
    let entries: Vec<WorktreeEntry> = [
        (plain, status("fix/login-redirect", 0, 0)),
        (named, status("feat/onboarding-v2", 2, 1)),
        (attached, status("hotfix/cache-ttl", 1, 0)),
        (long, status("chore/ci-flake", 0, 0)),
        (
            rebasing,
            WorktreeStatus {
                branch: None,
                upstream: None,
                rebasing: Some("permission-mode-switching".into()),
                conflicted: 1,
                ..status("permission-mode-switching", 0, 0)
            },
        ),
    ]
    .into_iter()
    .map(|(worktree, status)| WorktreeEntry {
        worktree,
        status: Some(status),
        pull_request: None,
        diff_provenance: None,
    })
    .collect();
    let model = Model::from_snapshot(
        Snapshot {
            projects: vec![project],
            worktrees: entries,
            sessions: sessions.into_iter().map(SessionRow::from).collect(),
        },
        ExpandDefaults::default(),
    );
    Fleet {
        model,
        project: pid,
        plain: ids.0,
        named: ids.1,
        attached: ids.2,
        long: ids.3,
        rebasing: ids.4,
    }
}

impl HeadlessApp {
    /// The text in the open label field, if there is one.
    fn label_field(&mut self) -> Option<String> {
        let window = self.window;
        window
            .read_with(&self.cx, |ws, cx| {
                ws.label_input(cx)
                    .map(|input| input.read(cx).text().to_owned())
            })
            .ok()
            .flatten()
    }

    /// Types `text` into the open label field (replacing what it holds).
    fn type_in_label(&mut self, text: &str) -> Result<()> {
        let window = self.window;
        let text = text.to_owned();
        let typed = window
            .update(&mut self.cx, |ws: &mut Workspace, _, cx| {
                ws.label_input(cx).map(|input| {
                    input.update(cx, |i, cx| i.set_text(&text, cx));
                })
            })
            .ok()
            .flatten();
        self.settle();
        typed.ok_or_else(|| anyhow!("no label field is open"))
    }

    /// What the selected worktree's page and row are called now.
    fn title_of(&mut self, id: WorktreeId) -> Option<String> {
        self.with_state(|s, _| s.model.worktree(id).map(|n| n.title().to_owned()))
    }

    /// The pencil on the page header: asks for the label field.
    fn press_pencil(&mut self, id: WorktreeId) {
        self.with_state(|s, cx| {
            s.labelling = Some(id);
            cx.notify();
        });
    }

    /// What the daemon's `worktree_upserted` for `id` with `label` does.
    fn daemon_labelled(&mut self, id: WorktreeId, label: Option<&str>) {
        let row = self
            .with_state(|s, _| s.model.worktree(id).map(|n| n.worktree.clone()))
            .map(|w| Worktree {
                label: label.and_then(|l| WorktreeLabel::parse(l).ok().flatten()),
                ..w
            });
        if let Some(row) = row {
            self.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(row))]);
            self.settle();
        }
    }

    fn sent_actions(&mut self) -> Vec<Action> {
        self.with_state(|s, _| std::mem::take(&mut s.sent))
    }
}

fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, written: &mut Vec<PathBuf>) -> Result<()> {
    let path = dir.join(name);
    app.screenshot(&path)?;
    written.push(path);
    Ok(())
}

/// The label screenshots (dark and light) and the edit-flow checks. Returns
/// the files written.
///
/// # Errors
///
/// Fails when a check does not hold, or when the headless renderer or the
/// directory is unavailable.
pub fn render_label_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let fleet = fleet();
    let (project, plain, named, attached, long, rebasing) = (
        fleet.project,
        fleet.plain,
        fleet.named,
        fleet.attached,
        fleet.long,
        fleet.rebasing,
    );
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), ThemeMode::Dark, fleet.model)?;
    let mut written = Vec::new();

    expect(
        app.title_of(plain).as_deref() == Some("fix/login-redirect")
            && app.title_of(named).as_deref() == Some("Redesign onboarding"),
        "a worktree is titled by its label, else by its branch",
    )?;
    expect(
        app.title_of(rebasing).as_deref() == Some("permission-mode-switching"),
        "mid-rebase the title is the branch being rebased, not the row's old one",
    )?;

    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        // The page of a worktree with a label: the label is the title, the
        // branch (mono) the line under it; the sidebar rows show the labels.
        app.select_first(|_, key| key == NodeKey::Worktree(named));
        shot(
            &mut app,
            dir,
            &format!("label-page-{theme}.png"),
            &mut written,
        )?;
        // An attached worktree's page: the same, with Detach.
        app.select_first(|_, key| key == NodeKey::Worktree(attached));
        shot(
            &mut app,
            dir,
            &format!("label-page-attached-{theme}.png"),
            &mut written,
        )?;
        // Without a label the branch is the title, as it always was.
        app.select_first(|_, key| key == NodeKey::Worktree(plain));
        shot(
            &mut app,
            dir,
            &format!("label-page-plain-{theme}.png"),
            &mut written,
        )?;
        // A label longer than the header truncates; its row too.
        app.select_first(|_, key| key == NodeKey::Worktree(long));
        shot(
            &mut app,
            dir,
            &format!("label-page-long-{theme}.png"),
            &mut written,
        )?;
        // Mid-rebase: titled by the branch being rebased, with `Rebasing`
        // leading the Git facts (HEAD is detached until it ends).
        app.select_first(|_, key| key == NodeKey::Worktree(rebasing));
        shot(
            &mut app,
            dir,
            &format!("label-page-rebasing-{theme}.png"),
            &mut written,
        )?;
        // The field, over the labelled worktree.
        app.select_first(|_, key| key == NodeKey::Worktree(named));
        app.press_pencil(named);
        expect(
            app.label_field().as_deref() == Some("Redesign onboarding"),
            "the pencil opens the field with the current label",
        )?;
        shot(
            &mut app,
            dir,
            &format!("label-edit-{theme}.png"),
            &mut written,
        )?;
        app.press("escape")?;
        // The project page lists them by label, branch after it.
        app.select_first(|_, key| key == NodeKey::Project(project));
        shot(
            &mut app,
            dir,
            &format!("label-project-page-{theme}.png"),
            &mut written,
        )?;
    }

    check_edit_flow(&mut app, named, plain, attached)?;
    Ok(written)
}

/// The behaviour behind the pencil, field by field.
fn check_edit_flow(
    app: &mut HeadlessApp,
    named: WorktreeId,
    plain: WorktreeId,
    other: WorktreeId,
) -> Result<()> {
    app.select_first(|_, key| key == NodeKey::Worktree(named));
    app.sent_actions();

    // Escape cancels: nothing is sent and the field goes away.
    app.press_pencil(named);
    app.type_in_label("Something else")?;
    app.press("escape")?;
    expect(
        app.label_field().is_none() && app.sent_actions().is_empty(),
        "Escape cancels the edit and sends nothing",
    )?;

    // Enter on an unchanged label sends nothing either.
    app.press_pencil(named);
    app.press("enter")?;
    expect(
        app.label_field().is_none() && app.sent_actions().is_empty(),
        "saving what is already there sends nothing",
    )?;

    // Enter sends the label, and the page keeps the old title until the
    // daemon says it accepted the new one.
    app.press_pencil(named);
    app.type_in_label("  Rework the first-run flow  ")?;
    app.press("enter")?;
    let sent = app.sent_actions();
    expect(
        matches!(
            sent.as_slice(),
            [Action::SetWorktreeLabel { worktree, label: Change::Set(text) }]
                if *worktree == named && text == "Rework the first-run flow"
        ),
        &format!("Enter sends the trimmed label, sent {sent:?}"),
    )?;
    expect(
        app.label_field().is_none()
            && app.title_of(named).as_deref() == Some("Redesign onboarding"),
        "the old title stays until the daemon accepts",
    )?;
    app.daemon_labelled(named, Some("Rework the first-run flow"));
    expect(
        app.title_of(named).as_deref() == Some("Rework the first-run flow"),
        "the accepted label becomes the title",
    )?;

    // A refusal leaves the title and says why.
    app.press_pencil(named);
    app.type_in_label("Will be refused")?;
    app.press("enter")?;
    app.sent_actions();
    app.push(&mut vec![Update::ActionFailed(
        "Could not label the worktree: worktree is being removed".to_owned(),
    )]);
    app.settle();
    expect(
        app.title_of(named).as_deref() == Some("Rework the first-run flow")
            && app
                .with_state(|s, _| s.page_error().map(str::to_owned))
                .is_some_and(|e| e.contains("being removed")),
        "a refused label leaves the title and shows the reason",
    )?;

    // A label the rules refuse (too long) is caught here: the field stays
    // open, nothing is sent, and the reason shows.
    app.press_pencil(named);
    app.type_in_label(&"x".repeat(121))?;
    app.press("enter")?;
    expect(
        app.label_field().is_some()
            && app.sent_actions().is_empty()
            && app
                .with_state(|s, _| s.page_error().map(str::to_owned))
                .is_some_and(|e| e.contains("120")),
        "a label that breaks the rules keeps the field open with the reason",
    )?;
    app.press("escape")?;

    // An empty field clears it: the daemon is asked to reset, and the branch
    // is the title once it has.
    app.press_pencil(named);
    app.type_in_label("   ")?;
    app.press("enter")?;
    let sent = app.sent_actions();
    expect(
        matches!(
            sent.as_slice(),
            [Action::SetWorktreeLabel {
                label: Change::Reset,
                ..
            }]
        ),
        &format!("an empty label clears it, sent {sent:?}"),
    )?;
    app.daemon_labelled(named, None);
    expect(
        app.title_of(named).as_deref() == Some("feat/onboarding-v2"),
        "clearing restores the branch as the title",
    )?;

    // Moving to another worktree drops an edit in progress.
    app.press_pencil(named);
    expect(app.label_field().is_some(), "the field is open")?;
    app.select_first(|_, key| key == NodeKey::Worktree(other));
    expect(
        app.label_field().is_none() && app.with_state(|s, _| s.labelling).is_none(),
        "selecting another node closes the field",
    )?;

    // An unlabelled worktree starts with an empty field.
    app.select_first(|_, key| key == NodeKey::Worktree(plain));
    app.press_pencil(plain);
    expect(
        app.label_field().as_deref() == Some(""),
        "an unlabelled worktree opens an empty field",
    )?;
    app.press("escape")?;
    Ok(())
}
