//! Lifecycle shots and event-driven regression checks for session admission.

use std::path::{Path, PathBuf};

use anyhow::{Result, anyhow};
use fleet_core::model::{ProjectState, WorktreeState};
use fleet_core::{OperationId, WorktreeId};
use fleet_protocol::EventBody;

use super::{HeadlessApp, expect};
use crate::bridge::{Action, DemoWorld, NewSession, NewSessionRoute, Update};
use crate::model::{ExpandDefaults, Model, NodeKey};
use crate::state::OverlayRequest;
use crate::theme::ThemeMode;

/// Renders each lifecycle state in both themes, and checks that events update
/// admission and resolve failures without navigating or reloading.
///
/// # Errors
/// Fails on a rendering error or a regression in admission/error handling.
pub fn render_readiness_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut snapshot = DemoWorld::new(80).snapshot();
    let project = snapshot.projects.remove(0);
    let mut template = snapshot.worktrees.remove(0);
    template.worktree.project_id = project.id;
    template.worktree.label = None;
    template.status = None;
    snapshot.projects = vec![project.clone()];
    snapshot.sessions.clear();
    let states = [
        (
            "creating",
            WorktreeState::Creating {
                op: OperationId::new(),
            },
        ),
        ("ready", WorktreeState::Ready),
        (
            "failed",
            WorktreeState::Failed {
                reason: "Could not check out the base branch: branch not found".to_owned(),
            },
        ),
        (
            "removing",
            WorktreeState::Removing {
                op: OperationId::new(),
            },
        ),
    ];
    snapshot.worktrees = states
        .iter()
        .map(|(name, state)| {
            let mut entry = template.clone();
            entry.worktree.id = WorktreeId::new();
            entry.worktree.branch = format!("fleet/{name}").into();
            entry.worktree.state = state.clone();
            entry
        })
        .collect();
    let worktrees = snapshot.worktrees.clone();
    let mut app = HeadlessApp::new(
        gpui::size(gpui::px(1360.), gpui::px(860.)),
        ThemeMode::Dark,
        Model::from_snapshot(snapshot, ExpandDefaults::default()),
    )?;
    app.settle();
    let mut paths = Vec::new();
    for theme in ["dark", "light"] {
        for ((name, _), entry) in states.iter().zip(&worktrees) {
            let id = entry.worktree.id;
            expect(
                app.select_first(|_, key| key == NodeKey::Worktree(id)),
                "worktree is visible",
            )?;
            let path = dir.join(format!("worktree-{name}-{theme}.png"));
            app.screenshot(&path)?;
            paths.push(path);
            if *name != "ready" {
                app.click_at(1138., 82.);
                expect(
                    !app.has_overlay(),
                    "disabled page button does not open the picker",
                )?;
                app.click_at(1342., 18.);
                expect(
                    !app.has_overlay(),
                    "disabled tab-bar plus does not open the picker",
                )?;
                app.press(crate::primary_key!("t"))?;
                expect(
                    !app.has_overlay(),
                    "Cmd-T cannot open a picker on an unready worktree",
                )?;
                app.with_state(|s, cx| s.request_session_in(id, cx));
                expect(
                    !app.has_overlay(),
                    "explicit picker request respects admission",
                )?;
            }
        }
        if theme == "dark" {
            app.toggle_theme();
        }
    }
    let mut creating = worktrees[0].worktree.clone();
    let id = creating.id;
    app.select_first(|_, key| key == NodeKey::Worktree(id));
    app.push(&mut vec![Update::WorktreeNotReady(id)]);
    app.settle();
    expect(
        app.with_state(|s, _| {
            s.page_error()
                .is_some_and(|e| e.contains("still being set up"))
        }),
        "not-ready backstop uses plain words",
    )?;
    // Identical events and an unrelated worktree do not resolve the failure.
    app.push(&mut vec![
        Update::Event(EventBody::WorktreeUpserted(creating.clone())),
        Update::Event(EventBody::WorktreeUpserted(worktrees[1].worktree.clone())),
        Update::Event(EventBody::WorktreeStatus {
            id,
            project: creating.project_id,
            status: fleet_core::model::WorktreeStatus::default(),
        }),
    ]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "unrelated/no-op events preserve the failure",
    )?;
    creating.state = WorktreeState::Ready;
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(
        creating.clone(),
    ))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.action_error.is_none() && s.session_disabled_reason(id).is_none()),
        "Ready event clears the stale banner and enables sessions live",
    )?;
    app.press(crate::primary_key!("t"))?;
    expect(app.has_overlay(), "Ready enables Cmd-T without a reload")?;
    app.dismiss_overlay();
    app.click_at(1342., 18.);
    expect(
        app.has_overlay(),
        "Ready enables the tab-bar plus without a reload",
    )?;
    app.dismiss_overlay();
    app.click_at(1138., 82.);
    expect(
        app.has_overlay(),
        "Ready enables the page button without a reload",
    )?;
    // An already-open picker must follow removal, and its action gate is a
    // second check even if a stale handler runs before the redraw.
    creating.state = WorktreeState::Removing {
        op: OperationId::new(),
    };
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(
        creating.clone(),
    ))]);
    app.settle();
    let path = dir.join("worktree-removing-open-picker-light.png");
    app.screenshot(&path)?;
    paths.push(path);
    app.click_at(1286., 290.);
    let blocked = app.with_state(|s, cx| {
        s.act(
            Action::CreateSession(NewSession {
                worktree: id,
                harness: s.new_session.harness.clone(),
                route: NewSessionRoute::Default,
                select: None,
                model: None,
                reasoning_effort: None,
                permission_mode: None,
            }),
            cx,
        );
        s.sent.is_empty()
    });
    expect(
        blocked && app.has_overlay(),
        "picker cannot submit after removal starts",
    )?;
    app.dismiss_overlay();
    // A late not-ready response after Ready cannot resurrect the banner.
    creating.state = WorktreeState::Ready;
    app.push(&mut vec![
        Update::Event(EventBody::WorktreeUpserted(creating.clone())),
        Update::WorktreeNotReady(id),
    ]);
    app.settle();
    expect(
        app.with_state(|s, _| s.action_error.is_none()),
        "late not-ready response is already resolved",
    )?;
    // Cmd-T is global, including while Settings covers the selected worktree.
    app.with_state(|s, cx| s.open_settings_page(Some(crate::model::SettingsSection::General), cx));
    app.press(crate::primary_key!("t"))?;
    expect(
        app.has_overlay(),
        "Cmd-T opens the ready worktree's picker from Settings",
    )?;
    app.dismiss_overlay();
    app.push(&mut vec![Update::SessionStartFailed {
        worktree: id,
        message: "This worktree is being removed".to_owned(),
        precondition: true,
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "a session-start refusal remains visible when started from Settings",
    )?;
    app.select_first(|_, key| key == NodeKey::Worktree(worktrees[1].worktree.id));
    app.select_first(|_, key| key == NodeKey::Worktree(id));
    // Draining is a daemon-side mark that precedes the Removing row. Unlike
    // not-ready, a refusal while the mirror is Ready must remain visible.
    app.push(&mut vec![Update::SessionStartFailed {
        worktree: id,
        message: "This worktree is being removed".to_owned(),
        precondition: true,
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error() == Some("This worktree is being removed")),
        "a removal refusal is visible even while the mirrored row is Ready",
    )?;
    let path = dir.join("worktree-draining-refused-light.png");
    app.screenshot(&path)?;
    paths.push(path);
    creating.state = WorktreeState::Removing {
        op: OperationId::new(),
    };
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(
        creating.clone(),
    ))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.action_error.is_none()),
        "the Removing event replaces the refusal with lifecycle feedback",
    )?;
    creating.state = WorktreeState::Ready;
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(
        creating.clone(),
    ))]);
    app.settle();
    // A re-list after a subscription gap resolves the same condition.
    creating.state = WorktreeState::Creating {
        op: OperationId::new(),
    };
    app.push(&mut vec![
        Update::Event(EventBody::WorktreeUpserted(creating.clone())),
        Update::WorktreeNotReady(id),
    ]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "precondition error before relist",
    )?;
    let mut relisted = worktrees.clone();
    relisted[0].worktree.state = WorktreeState::Ready;
    app.push(&mut vec![Update::Model(Box::new(Model::from_snapshot(
        crate::model::Snapshot {
            projects: vec![project.clone()],
            worktrees: relisted,
            sessions: Vec::new(),
        },
        ExpandDefaults::default(),
    )))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.action_error.is_none()),
        "relist resolves the stale failure too",
    )?;

    // Transport/validation failures remain until dismissed, even if git or
    // lifecycle changes; only precondition refusals follow those conditions.
    app.push(&mut vec![Update::WorktreeActionFailed {
        worktree: id,
        message: "Could not refresh: connection lost".to_owned(),
        precondition: false,
    }]);
    app.settle();
    creating.state = WorktreeState::Failed {
        reason: "Checkout failed".to_owned(),
    };
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(
        creating,
    ))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "unrelated failure is retained for manual dismissal",
    )?;
    // Use a ready page for a stable, single-notice dismissal target.
    app.select_first(|_, key| key == NodeKey::Worktree(worktrees[1].worktree.id));
    app.push(&mut vec![Update::ActionFailed(
        "Could not refresh: disconnected".to_owned(),
    )]);
    app.settle();
    let path = dir.join("worktree-dismissible-error-light.png");
    app.screenshot(&path)?;
    paths.push(path);
    app.click_at(1174., 166.);
    expect(
        app.with_state(|s, _| s.action_error.is_none()),
        "action banner can be dismissed",
    )?;
    // Project Retry/Remove/New-worktree/Attach conflicts use the same lifecycle
    // policy and must disappear as the preparation progresses.
    app.select_first(|_, key| key == NodeKey::Project(project.id));
    app.with_state(|s, cx| s.scan_project(project.id, cx));
    let scan = app.with_state(|s, _| s.scan.generation());
    app.push(&mut vec![Update::Scan {
        project: project.id,
        scan,
        result: Err("Could not scan the repository".to_owned()),
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| {
            matches!(s.scan.phase(project.id), crate::model::ScanPhase::Failed(_))
        }),
        "scan failure is visible before the project readiness changes",
    )?;
    let mut project = project;
    project.state = ProjectState::Failed {
        reason: "Clone failed".to_owned(),
    };
    app.push(&mut vec![
        Update::Event(EventBody::ProjectUpserted(project.clone())),
        Update::ProjectActionFailed {
            project: project.id,
            message: "Could not retry: project busy".to_owned(),
            precondition: true,
        },
    ]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "project conflict is visible",
    )?;
    expect(
        app.with_state(|s, _| matches!(s.scan.phase(project.id), crate::model::ScanPhase::Idle)),
        "scan failure expires when its project is no longer ready",
    )?;
    let path = dir.join("project-dismissible-error-light.png");
    app.screenshot(&path)?;
    paths.push(path);
    project.state = ProjectState::Ready;
    app.push(&mut vec![Update::Event(EventBody::ProjectUpserted(
        project,
    ))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.action_error.is_none()),
        "project lifecycle resolves its conflict",
    )?;
    // A refused create reserves a Creating row and then rolls it back. That
    // rollback changes the count, but does not resolve a branch/path conflict.
    let mut reserved = worktrees[3].worktree.clone();
    reserved.id = WorktreeId::new();
    reserved.branch = "fleet/refused-create".into();
    reserved.path = PathBuf::from("/tmp/refused-create");
    reserved.state = WorktreeState::Creating {
        op: OperationId::new(),
    };
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(
        reserved.clone(),
    ))]);
    app.settle();
    app.push(&mut vec![Update::ProjectActionFailed {
        project: reserved.project_id,
        message: "Could not create the worktree: branch is already checked out".to_owned(),
        precondition: true,
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "create refusal is shown before rollback",
    )?;
    app.push(&mut vec![Update::Event(EventBody::WorktreeRemoved {
        id: reserved.id,
        project: reserved.project_id,
    })]);
    app.settle();
    expect(
        app.with_state(|s, _| {
            s.page_error()
                .is_some_and(|message| message.contains("already checked out"))
        }),
        "create refusal survives its own rollback",
    )?;
    for theme in ["light", "dark"] {
        let path = dir.join(format!("project-create-refusal-{theme}.png"));
        app.screenshot(&path)?;
        paths.push(path);
        app.toggle_theme();
    }
    // A per-path attach refusal does not depend on unrelated worktree counts.
    app.push(&mut vec![Update::Attached {
        project: worktrees[0].worktree.project_id,
        results: vec![fleet_protocol::response::AttachResult {
            path: PathBuf::from("/tmp/checkout"),
            outcome: fleet_protocol::response::AttachOutcome::Failed(
                fleet_protocol::ProtoError::conflict("checkout already tracked"),
            ),
        }],
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "batch attach conflict is visible on its project",
    )?;
    app.push(&mut vec![Update::Event(EventBody::WorktreeRemoved {
        id: worktrees[3].worktree.id,
        project: worktrees[3].worktree.project_id,
    })]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "another worktree's removal does not resolve an attach refusal",
    )?;
    // Removal really does depend on worktree count. Its distinct failure
    // context must still expire when a worktree leaves the project.
    reserved.id = WorktreeId::new();
    reserved.state = WorktreeState::Ready;
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(
        reserved.clone(),
    ))]);
    app.settle();
    app.push(&mut vec![Update::ProjectRemovalFailed {
        project: reserved.project_id,
        message: "Could not remove the project: project still has worktrees".to_owned(),
        precondition: true,
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| {
            s.page_error()
                .is_some_and(|message| message.contains("project still has worktrees"))
        }),
        "project removal refusal is shown",
    )?;
    app.push(&mut vec![Update::Event(EventBody::WorktreeRemoved {
        id: reserved.id,
        project: reserved.project_id,
    })]);
    app.settle();
    expect(
        app.with_state(|s, _| s.action_error.is_none()),
        "project removal still follows worktree count",
    )?;
    // A successful path is not recovery for another path's refusal. Replies
    // and subscription events have separate delivery paths; exercise both
    // orders so an upsert from this same batch cannot erase its failure.
    for reply_first in [true, false] {
        app.with_state(|s, _| s.action_error = None);
        let mut attached = worktrees[3].clone();
        attached.worktree.id = WorktreeId::new();
        attached.worktree.state = WorktreeState::Ready;
        attached.worktree.branch = if reply_first {
            "fleet/attached-before-event"
        } else {
            "fleet/attached-before-reply"
        }
        .into();
        attached.worktree.path = PathBuf::from(if reply_first {
            "/tmp/attached-before-event"
        } else {
            "/tmp/attached-before-reply"
        });
        let event = Update::Event(EventBody::WorktreeUpserted(attached.worktree.clone()));
        let reply = Update::Attached {
            project: attached.worktree.project_id,
            results: vec![
                fleet_protocol::response::AttachResult {
                    path: attached.worktree.path.clone(),
                    outcome: fleet_protocol::response::AttachOutcome::Attached(attached),
                },
                fleet_protocol::response::AttachResult {
                    path: PathBuf::from("/tmp/refused-checkout"),
                    outcome: fleet_protocol::response::AttachOutcome::Failed(
                        fleet_protocol::ProtoError::conflict(
                            "checkout is already attached to another project",
                        ),
                    ),
                },
            ],
        };
        let (first, second) = if reply_first {
            (reply, event)
        } else {
            (event, reply)
        };
        app.push(&mut vec![first]);
        app.settle();
        app.push(&mut vec![second]);
        app.settle();
        expect(
            app.with_state(|s, _| {
                s.page_error()
                    .is_some_and(|message| message.contains("another project"))
            }),
            "partial attach refusals survive their own successful upserts",
        )?;
    }
    for theme in ["light", "dark"] {
        let path = dir.join(format!("project-partial-attach-refusal-{theme}.png"));
        app.screenshot(&path)?;
        paths.push(path);
        app.toggle_theme();
    }
    // A reply for another worktree must not attach to the page showing now.
    app.push(&mut vec![Update::WorktreeActionFailed {
        worktree: id,
        message: "Wrong page".to_owned(),
        precondition: true,
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_none()),
        "late failures stay with their target",
    )?;
    expect(
        app.with_state(|s, _| {
            s.action_error
                .as_ref()
                .is_some_and(|error| error.message == "Wrong page")
        }),
        "off-page worktree refusal is retained for its row",
    )?;
    // Opening a picker directly is possible in the test harness; its own gate
    // still applies even without a ready entry-point control.
    app.open_overlay(OverlayRequest::NewSession(worktrees[2].worktree.id));
    app.click_at(1286., 290.);
    expect(
        app.with_state(|s, _| s.sent.is_empty()),
        "failed worktree picker cannot start a session",
    )?;
    app.dismiss_overlay();
    expect(
        app.with_state(|s, _| s.row_error(NodeKey::Worktree(id)) == Some("Wrong page")),
        "unselected worktree failure has a sidebar mark",
    )?;
    let mut ready = app
        .with_state(|s, _| s.model.worktree(id).map(|node| node.worktree.clone()))
        .ok_or_else(|| anyhow!("the move target disappeared"))?;
    ready.state = WorktreeState::Ready;
    app.push(&mut vec![Update::Event(EventBody::WorktreeUpserted(ready))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.action_error.is_none()),
        "off-page precondition recovery clears the row mark",
    )?;

    // A refused drag move must remain discoverable without selecting its row.
    let moved = worktrees[1].worktree.id;
    app.with_state(|s, cx| {
        s.act(
            Action::MoveWorktree {
                worktree: moved,
                anchor: id,
                place: fleet_core::order::Place::Before,
            },
            cx,
        );
    });
    app.push(&mut vec![Update::WorktreeActionFailed {
        worktree: moved,
        message: "Could not move the worktree: connection closed".to_owned(),
        precondition: false,
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| {
            s.page_error().is_none() && s.row_error(NodeKey::Worktree(moved)).is_some()
        }),
        "refused off-page move marks its row without contaminating the project page",
    )?;
    for theme in ["light", "dark"] {
        let path = dir.join(format!("worktree-off-page-refusal-{theme}.png"));
        app.screenshot(&path)?;
        paths.push(path);
        app.toggle_theme();
    }
    app.select_first(|_, key| key == NodeKey::Worktree(moved));
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "visiting the move target reveals its refusal",
    )?;
    for theme in ["light", "dark"] {
        let path = dir.join(format!("worktree-retained-refusal-{theme}.png"));
        app.screenshot(&path)?;
        paths.push(path);
        app.toggle_theme();
    }
    app.select_first(|_, key| key == NodeKey::Project(worktrees[0].worktree.project_id));
    app.select_first(|_, key| key == NodeKey::Worktree(moved));
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "navigation does not lose a retained target refusal",
    )?;
    app.click_at(1174., 166.);
    expect(
        app.with_state(|s, _| {
            s.action_error.is_none() && s.row_error(NodeKey::Worktree(moved)).is_none()
        }),
        "dismissing the target notice also removes its row mark",
    )?;

    let project_id = worktrees[0].worktree.project_id;
    let mut failed = app
        .with_state(|s, _| s.model.project(project_id).cloned())
        .ok_or_else(|| anyhow!("the retry target disappeared"))?;
    failed.state = ProjectState::Failed {
        reason: "Could not fetch the repository".to_owned(),
    };
    app.push(&mut vec![Update::Event(EventBody::ProjectUpserted(failed))]);
    app.settle();
    app.with_state(|s, cx| s.act(Action::RetryProject(project_id), cx));
    app.push(&mut vec![Update::ProjectActionFailed {
        project: project_id,
        message: "Could not retry the project: connection closed".to_owned(),
        precondition: false,
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| {
            s.page_error().is_none() && s.row_error(NodeKey::Project(project_id)).is_some()
        }),
        "off-page retry failure is retained on the project row",
    )?;
    for theme in ["light", "dark"] {
        let path = dir.join(format!("project-off-page-refusal-{theme}.png"));
        app.screenshot(&path)?;
        paths.push(path);
        app.toggle_theme();
    }
    app.select_first(|_, key| key == NodeKey::Project(project_id));
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "visiting the retry target reveals its refusal",
    )?;
    // Sidebar actions still work under Settings: retain the reply, without
    // showing the target's banner in the Settings page.
    app.with_state(|s, cx| s.open_settings_page(None, cx));
    app.push(&mut vec![Update::ProjectActionFailed {
        project: project_id,
        message: "Could not move the project".to_owned(),
        precondition: false,
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| {
            s.page_error().is_none() && s.row_error(NodeKey::Project(project_id)).is_some()
        }),
        "target failure under Settings stays in the sidebar",
    )?;
    app.push(&mut vec![Update::Event(EventBody::ProjectRemoved {
        id: project_id,
    })]);
    app.settle();
    expect(
        app.with_state(|s, _| s.action_error.is_none()),
        "removing a target clears even a transport failure",
    )?;
    Ok(paths)
}
