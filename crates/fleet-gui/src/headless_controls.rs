//! Screenshots of the add-project dialog, projects being prepared, and the
//! model and thinking-effort controls (new-session picker, composer footer),
//! rendered headlessly like [`crate::headless`]'s.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use fleet_client::BuildMatch;
use fleet_core::capabilities::HarnessSelection;
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PrepareStep, Project, ProjectSource, ProjectState, Session,
    SessionState,
};
use fleet_core::{ProjectId, SessionId, Slug, Timestamp};
use fleet_protocol::{CreateSession, EventBody, Manifest};
use gpui::{px, size};

use crate::bridge::{Action, Command, ConnState, DaemonSummary, Update, next_harness_read};
use crate::headless::{HeadlessApp, SHOT_SIZE, expect};
use crate::model::{ExpandDefaults, Model};
use crate::model::{NodeKey, StateKind};
use crate::state::{OverlayRequest, StaleKind};
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::views::AddProjectStep;

fn project(name: &str, source: ProjectSource, state: ProjectState) -> Project {
    Project {
        rank: None,
        id: ProjectId::new(),
        slug: Slug::parse(name).unwrap_or_else(Slug::generate),
        name: name.into(),
        local_repo: match &source {
            ProjectSource::Local { path } => Some(path.clone()),
            ProjectSource::Remote { .. } => None,
        },
        source,
        mirror_path: format!("/fleet/repos/{name}.git").into(),
        default_branch: if state.is_ready() {
            "main".into()
        } else {
            "".into()
        },
        state,
        created_at: Timestamp::now(),
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

/// Writes `session` over the selected session's row, as the daemon's
/// `session_upserted` would (the harness, model and effort of a shot).
fn retarget(
    app: &mut HeadlessApp,
    harness: HarnessRef,
    model: Option<&str>,
    effort: Option<&str>,
    state: SessionState,
) -> Result<SessionId> {
    retarget_with_native(app, harness, model, effort, state, None)
}

/// [`retarget`] with the native conversation id the daemon recorded for the
/// session (a stopped session without one has nothing to resume).
fn retarget_with_native(
    app: &mut HeadlessApp,
    harness: HarnessRef,
    model: Option<&str>,
    effort: Option<&str>,
    state: SessionState,
    native: Option<&str>,
) -> Result<SessionId> {
    let session = retargeted(app, harness, model, effort, state, native)?;
    let id = session.id;
    app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
        session,
    ))]);
    app.settle();
    Ok(id)
}

/// The selected session's row as [`retarget_with_native`] sends it.
fn retargeted(
    app: &mut HeadlessApp,
    harness: HarnessRef,
    model: Option<&str>,
    effort: Option<&str>,
    state: SessionState,
    native: Option<&str>,
) -> Result<Session> {
    let id = app
        .selected_session()
        .ok_or_else(|| anyhow!("no session selected"))?;
    let row = app
        .with_state(|s, _| s.model.session(id).cloned())
        .ok_or_else(|| anyhow!("selected session is not in the model"))?;
    let session = Session {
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
        id,
        parent: None,
        root: id,
        depth: 0,
        project_id: row.project,
        worktree_id: row.worktree,
        cwd: row.cwd,
        harness,
        model: model.map(Into::into),
        reasoning_effort: effort.map(Into::into),
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: row.permission_mode,
        endpoint: None,
        title: row.title,
        state,
        native: NativeRef {
            id: native.map(str::to_owned),
            extra: serde_json::Value::Null,
        },
        created_at: row.created_at,
        last_active_at: row.last_active_at,
        tab_order: row.tab_order,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    };
    Ok(session)
}

/// The pointer position of the composer model menu's header row (`Claude`),
/// in logical pixels of the 1360x860 window (read off the shot).
const MODEL_MENU_HEADER: (f32, f32) = (635.0, 549.0);

/// The composer footer's dropdowns through the real key bindings: Escape
/// closes the menu, choosing hands the keyboard back to the composer (typing
/// goes there and Enter does not reopen the menu), and a shortcut that moves
/// the keyboard elsewhere takes the open menu with it.
fn check_footer_keyboard(app: &mut HeadlessApp) -> Result<()> {
    app.type_in_composer("");
    expect(app.composer_focused(), "the composer starts focused")?;

    app.open_composer_menu("model");
    expect(
        app.composer_menu_open("model") && !app.composer_focused(),
        "an open footer menu holds the keyboard",
    )?;
    app.press("escape")?;
    expect(
        !app.composer_menu_open("model") && app.composer_focused(),
        "Escape closes the footer menu and gives the keyboard back",
    )?;

    app.open_composer_menu("model");
    app.press("down enter")?;
    expect(
        !app.composer_menu_open("model") && app.composer_focused(),
        "choosing a model hands the keyboard back to the composer",
    )?;
    app.press("h->h i->i")?;
    expect(
        app.composer_text() == "hi",
        &format!(
            "typing after choosing goes to the composer, got {:?}",
            app.composer_text()
        ),
    )?;
    app.press("enter")?;
    expect(
        !app.composer_menu_open("model") && !app.composer_menu_open("effort"),
        "Enter in the composer does not reopen a footer menu",
    )?;

    // The model menu's header is no choice: the keyboard climbs to the
    // Default row and stops there, so four "up"s and Enter choose Default. A
    // header that took the highlight would swallow the Enter and stay open.
    app.with_state(|s, _| s.sent.clear());
    app.open_composer_menu("model");
    app.press("up up up up enter")?;
    let sent = app.with_state(|s, _| std::mem::take(&mut s.sent));
    expect(
        !app.composer_menu_open("model")
            && matches!(
                sent.as_slice(),
                [Action::SetSessionSettings {
                    model: fleet_core::Change::Reset,
                    ..
                }]
            ),
        &format!("the keyboard stops at the Default row, sent {sent:?}"),
    )?;

    // A click on the header is no choice either: the menu stays open, nothing
    // is sent, and Escape still closes it.
    app.with_state(|s, _| s.sent.clear());
    app.open_composer_menu("model");
    app.click_at(MODEL_MENU_HEADER.0, MODEL_MENU_HEADER.1);
    let sent = app.with_state(|s, _| std::mem::take(&mut s.sent));
    expect(
        app.composer_menu_open("model") && sent.is_empty(),
        &format!("a click on the menu's header chooses nothing, sent {sent:?}"),
    )?;
    app.press("escape")?;
    expect(
        !app.composer_menu_open("model"),
        "Escape closes the menu after a click on its header",
    )?;

    // A shortcut to the sidebar takes the open menu with the keyboard.
    app.open_composer_menu("effort");
    app.press(crate::primary_key!("1"))?;
    expect(
        !app.composer_menu_open("effort") && !app.composer_focused(),
        "a menu does not outlive the keyboard leaving its dropdown",
    )?;
    app.type_in_composer("");
    Ok(())
}

/// Adding a project follows its own request: a project another request made
/// landing first, or a failure that is not its own, neither closes the dialog
/// nor shows in it; its own answer does, once the project is in the model.
fn check_add_project_follows_its_own_request(app: &mut HeadlessApp) -> Result<()> {
    let local = |name: &str| {
        project(
            name,
            ProjectSource::Local {
                path: format!("/Users/me/{name}").into(),
            },
            ProjectState::Preparing {
                step: PrepareStep::Queued,
                note: None,
            },
        )
    };
    let (mine, theirs) = (local("mine"), local("theirs"));
    let upsert = |p: &Project| Update::Event(EventBody::ProjectUpserted(p.clone()));

    app.open_overlay(OverlayRequest::AddProject);
    app.add_project_step(AddProjectStep::Type("/Users/me/mine"));
    app.add_project_step(AddProjectStep::Submit);

    // An import's project lands first, an unrelated action fails, and another
    // add-project request is refused.
    app.push(&mut vec![upsert(&theirs)]);
    app.settle();
    expect(
        app.has_overlay(),
        "another project landing is not this dialog's answer",
    )?;
    app.push(&mut vec![
        Update::ActionFailed("Could not send the message: boom".to_owned()),
        Update::ProjectAdded {
            source: "/Users/me/theirs".to_owned(),
            result: Err("Could not add the project: nope".to_owned()),
        },
    ]);
    app.settle();
    expect(
        app.has_overlay() && app.add_project_error().is_none(),
        "a failure that is not this request's stays out of the dialog",
    )?;

    // Its own answer arrives before its project does: the dialog waits for
    // the row, then selects it (not the project that landed first).
    app.push(&mut vec![Update::ProjectAdded {
        source: "/Users/me/mine".to_owned(),
        result: Ok(mine.id),
    }]);
    app.settle();
    expect(app.has_overlay(), "the dialog waits for the project's row")?;
    app.push(&mut vec![upsert(&mine)]);
    app.settle();
    expect(!app.has_overlay(), "its own answer closes the dialog")?;
    let selected = app.with_state(|s, _| s.model.selection());
    expect(
        selected == Some(NodeKey::Project(mine.id)),
        "the project it made is the one selected",
    )?;

    // Its own refusal shows, with the reason.
    app.with_state(|s, _| s.action_error = None);
    app.open_overlay(OverlayRequest::AddProject);
    app.add_project_step(AddProjectStep::Type("/Users/me/bad"));
    app.add_project_step(AddProjectStep::Submit);
    app.push(&mut vec![Update::ProjectAdded {
        source: "/Users/me/bad".to_owned(),
        result: Err("Could not add the project: invalid request: not a git repository".to_owned()),
    }]);
    app.settle();
    expect(
        app.has_overlay() && app.add_project_error().as_deref() == Some("not a git repository"),
        "its own refusal shows in the dialog",
    )?;
    app.dismiss_overlay();
    Ok(())
}

/// Hides `id`'s tab, as closing it does (the daemon's `session_upserted`).
fn hide_tab(app: &mut HeadlessApp, id: SessionId) -> Result<()> {
    let row = app
        .with_state(|s, _| s.model.session(id).cloned())
        .ok_or_else(|| anyhow!("session is not in the model"))?;
    let session = Session {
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
        id,
        parent: None,
        root: id,
        depth: 0,
        project_id: row.project,
        worktree_id: row.worktree,
        cwd: row.cwd,
        harness: row.harness,
        model: row.model,
        reasoning_effort: row.reasoning_effort,
        speed: row.speed,
        permission_mode: row.permission_mode,
        endpoint: None,
        title: row.title,
        state: SessionState::Stopped,
        native: NativeRef::default(),
        created_at: row.created_at,
        last_active_at: row.last_active_at,
        tab_order: row.tab_order,
        hidden: true,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    };
    app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
        session,
    ))]);
    app.settle();
    Ok(())
}

/// What the composer offers a stopped session, and what it does with the
/// text when the daemon refuses a message or takes it.
///
/// Regression: a stopped session's composer was disabled ("Resume it to
/// continue"), and every message was cleared from the box the moment it was
/// sent, so one the daemon then refused (a turn already running, a session
/// that could not start) was lost with only a notice to show for it.
fn check_composer_sends_and_resumes(dir: &Path) -> Result<()> {
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    app.select_session(StateKind::Idle);
    let claude = || HarnessRef::new(HarnessKind::Claude);

    // A stopped session that has a conversation to go back to takes a message.
    let id = retarget_with_native(
        &mut app,
        claude(),
        Some("opus"),
        None,
        SessionState::Stopped,
        Some("conversation-1"),
    )?;
    app.open_transcript(sample::showcase(), None)?;
    app.type_in_composer("carry on please");
    expect(
        !app.composer_disabled(),
        "a stopped session that can resume takes a message",
    )?;
    app.screenshot(&dir.join("composer-stopped-resumable-dark.png"))?;

    // One that cannot says so and keeps the box shut.
    retarget_with_native(
        &mut app,
        claude(),
        Some("opus"),
        None,
        SessionState::Stopped,
        None,
    )?;
    expect(
        app.composer_disabled(),
        "a stopped session with no conversation cannot take a message",
    )?;
    app.screenshot(&dir.join("composer-stopped-blocked-dark.png"))?;
    // With a handoff pending it takes one: the new harness opens, the old
    // one need not resume.
    let mut handing_off = retargeted(
        &mut app,
        claude(),
        Some("opus"),
        None,
        SessionState::Stopped,
        None,
    )?;
    handing_off.handoff = Some(crate::headless::handoff::pending(
        HarnessKind::Codex,
        "gpt-5",
    ));
    app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
        handing_off,
    ))]);
    app.settle();
    expect(
        !app.composer_disabled(),
        "a stopped session with a pending handoff takes a message",
    )?;
    retarget_with_native(
        &mut app,
        claude(),
        Some("opus"),
        None,
        SessionState::Stopped,
        Some("conversation-1"),
    )?;
    expect(!app.composer_disabled(), "and it takes one again")?;

    // Sending: the text stays, held, until the daemon answers.
    app.with_state(|s, _| s.sent.clear());
    app.press("enter")?;
    let sent = app.with_state(|s, _| std::mem::take(&mut s.sent));
    expect(
        matches!(
            sent.as_slice(),
            [Action::SendTurn { session, text, .. }] if *session == id && text == "carry on please"
        ),
        &format!("Enter sends the message as a turn, sent {sent:?}"),
    )?;
    expect(
        app.composer_text() == "carry on please" && app.composer_disabled(),
        "the text stays in the box, held, while the daemon decides",
    )?;
    app.screenshot(&dir.join("composer-sending-dark.png"))?;

    // The daemon refuses it: nothing is lost, the box is free again and the
    // reason is on the page.
    app.push(&mut vec![Update::MessageSettled {
        session: id,
        result: Err("Could not send the message: Conflict: session busy".to_owned()),
    }]);
    app.settle();
    expect(
        app.composer_text() == "carry on please" && !app.composer_disabled(),
        &format!(
            "a refused message stays in the box, got {:?}",
            app.composer_text()
        ),
    )?;
    expect(
        app.with_state(|s, _| s.session_error(id).map(str::to_owned))
            .is_some_and(|e| e.contains("session busy")),
        "the daemon's reason is shown",
    )?;
    app.screenshot(&dir.join("composer-refused-dark.png"))?;

    // Another try goes through, and only then is the box emptied.
    app.press("enter")?;
    expect(
        app.composer_text() == "carry on please",
        "still there until the daemon answers",
    )?;
    app.push(&mut vec![Update::MessageSettled {
        session: id,
        result: Ok(()),
    }]);
    app.settle();
    expect(
        app.composer_text().is_empty() && !app.composer_disabled(),
        &format!(
            "an accepted message leaves the box, got {:?}",
            app.composer_text()
        ),
    )?;

    // A running turn of an agent that cannot take a message (an ACP agent):
    // the box takes a draft and Send waits (a refusal would only have cleared
    // it).
    retarget_with_native(
        &mut app,
        HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("gemini".into()),
        },
        Some("flash"),
        None,
        SessionState::Running {
            turn: fleet_core::TurnId::new(),
        },
        Some("conversation-1"),
    )?;
    app.type_in_composer("and then run the tests");
    app.with_state(|s, _| s.sent.clear());
    app.press("enter")?;
    expect(
        app.with_state(|s, _| s.sent.is_empty()) && app.composer_text() == "and then run the tests",
        "no steer is attempted for an agent that cannot take one; the draft stays",
    )?;
    app.screenshot(&dir.join("composer-wait-dark.png"))?;
    // Codex and Claude can steer.
    for (harness, model, native) in [
        (HarnessKind::Codex, "gpt-5-codex", "thread-1"),
        (HarnessKind::Claude, "opus", "conversation-1"),
    ] {
        retarget_with_native(
            &mut app,
            HarnessRef::new(harness),
            Some(model),
            None,
            SessionState::Running {
                turn: fleet_core::TurnId::new(),
            },
            Some(native),
        )?;
        app.press("enter")?;
        let sent = app.with_state(|s, _| std::mem::take(&mut s.sent));
        expect(
            matches!(sent.as_slice(), [Action::Steer { session, .. }] if *session == id),
            &format!("a steerable running {harness:?} turn is steered, sent {sent:?}"),
        )?;
        // The daemon refused it (or has not answered): the box is held, then
        // freed, and the next harness starts from the same draft.
        app.push(&mut vec![Update::MessageSettled {
            session: id,
            result: Err("Could not steer the session: Conflict".to_owned()),
        }]);
        app.settle();
    }
    Ok(())
}

/// The pointer positions of the approval card's choices, in logical pixels
/// of the 1360x860 window (read off the shot: a click goes through the real
/// hit test), and of the Interrupt button of the notice that stands in for a
/// request nobody can answer.
const APPROVAL_ALLOW: (f32, f32) = (514.0, 651.0);
const APPROVAL_DENY: (f32, f32) = (745.0, 651.0);
const ORPHAN_INTERRUPT: (f32, f32) = (1210.0, 647.0);

/// A Codex session in `ask` mode that ran `pwd` and waits on the approval:
/// the page shows Allow / Allow for this session / Deny (not "not available
/// after reopening"), the composer says to answer them, a click on Allow
/// sends the answer as a decision for that request, and the request comes
/// back with the session when it is reopened. A session that waits on a
/// request nobody can answer offers Interrupt instead of a dead composer.
fn check_codex_approval_is_answerable(dir: &Path) -> Result<()> {
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    app.select_session(StateKind::Idle);
    let codex = || HarnessRef::new(HarnessKind::Codex);
    let id = retarget_with_native(
        &mut app,
        codex(),
        Some("gpt-5-codex"),
        None,
        SessionState::AwaitingApproval {
            turn: fleet_core::TurnId::new(),
        },
        Some("thread-1"),
    )?;
    // The tool row the question glyph is on, and the request that gates it.
    let tool = sample::tool(
        fleet_core::event::ToolKind::Execute,
        "shell",
        "pwd",
        fleet_core::event::ToolStatus::AwaitingApproval,
        None,
    );
    let request = sample::codex_command_approval(Some(tool.id));
    let transcript = || {
        let mut items = sample::showcase();
        items.push(tool.clone());
        items
    };
    // The session was opened (a tab switch, a reconnect) after the request
    // was made: it comes with the snapshot, as the bridge delivers it.
    app.open_transcript(transcript(), None)?;
    app.deliver_pending_approvals(id, vec![request.clone()]);
    app.screenshot(&dir.join("approval-codex-dark.png"))?;
    expect(
        app.composer_disabled(),
        "the composer waits for the approval above",
    )?;

    app.with_state(|s, _| s.sent.clear());
    app.click_at(APPROVAL_ALLOW.0, APPROVAL_ALLOW.1);
    let sent = app.with_state(|s, _| std::mem::take(&mut s.sent));
    expect(
        matches!(
            sent.as_slice(),
            [Action::RespondApproval { session, request: r, decision: fleet_core::event::Decision::Selected { option, effect, .. } }]
                if *session == id && *r == request.id && option == "allow"
                    && *effect == fleet_core::event::DecisionEffect::AllowOnce
        ),
        &format!("Allow answers the request, sent {sent:?}"),
    )?;
    // The daemon refused the answer: the card is back, answerable again.
    app.push(&mut vec![Update::ApprovalFailed {
        session: id,
        request: request.id,
        message: "Could not answer the approval: Conflict".to_owned(),
    }]);
    app.settle();
    app.click_at(APPROVAL_DENY.0, APPROVAL_DENY.1);
    let sent = app.with_state(|s, _| std::mem::take(&mut s.sent));
    expect(
        matches!(
            sent.as_slice(),
            [Action::RespondApproval { request: r, decision: fleet_core::event::Decision::Selected { option, .. }, .. }]
                if *r == request.id && option == "deny"
        ),
        &format!("Deny answers the same request, sent {sent:?}"),
    )?;

    // A request the daemon cannot list (it lost it): the page says so and
    // offers the way out, and so does the composer.
    app.open_transcript(transcript(), None)?;
    app.screenshot(&dir.join("approval-unanswerable-dark.png"))?;
    expect(
        app.composer_disabled(),
        "the composer is shut for a request nobody can answer",
    )?;
    app.with_state(|s, _| s.sent.clear());
    app.click_at(ORPHAN_INTERRUPT.0, ORPHAN_INTERRUPT.1);
    let sent = app.with_state(|s, _| std::mem::take(&mut s.sent));
    expect(
        matches!(sent.as_slice(), [Action::Interrupt { session, .. }] if *session == id),
        &format!("Interrupt is offered when there is nothing to answer, sent {sent:?}"),
    )?;
    Ok(())
}

/// A refused message is the failure of the session it was sent to: the
/// "Could not steer the session" of a Claude tab does not show on the Codex
/// tab next to it (nor on a worktree page), and is there again on return.
fn check_action_errors_stay_with_their_session() -> Result<()> {
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    app.select_session(StateKind::Idle);
    let claude = retarget(
        &mut app,
        HarnessRef::new(HarnessKind::Claude),
        Some("opus"),
        None,
        SessionState::Running {
            turn: fleet_core::TurnId::new(),
        },
    )?;
    app.push(&mut vec![Update::MessageSettled {
        session: claude,
        result: Err("Could not steer the session: Unsupported".to_owned()),
    }]);
    app.settle();
    expect(
        app.with_state(|s, _| s.session_error(claude).is_some()),
        "the Claude tab shows its own failure",
    )?;
    // Another session's tab.
    app.select_first(|_, key| matches!(key, NodeKey::Session(id) if id != claude));
    let codex = app
        .selected_session()
        .ok_or_else(|| anyhow!("no second session to select"))?;
    expect(codex != claude, "another session is selected")?;
    expect(
        app.with_state(|s, _| s.session_error(codex).is_none() && s.page_error().is_none()),
        "the Codex tab does not show the Claude tab's failure",
    )?;
    // Back on the Claude tab it is still there until dismissed.
    app.select_first(|_, key| key == NodeKey::Session(claude));
    expect(
        app.with_state(|s, _| s.session_error(claude).is_some()),
        "the failure is still on the Claude tab",
    )?;
    // A failure of an action on a page goes when the selection moves.
    app.push(&mut vec![Update::ActionFailed(
        "Could not remove the worktree: busy".to_owned(),
    )]);
    app.settle();
    expect(
        app.with_state(|s, _| s.page_error().is_some()),
        "a page failure shows where it happened",
    )?;
    app.select_first(|_, key| matches!(key, NodeKey::Session(id) if id != claude));
    expect(
        app.with_state(|s, _| s.page_error().is_none()),
        "and not after the selection moved",
    )?;
    Ok(())
}

/// The pointer position of the worktree page's "New session" button and of
/// the picker's "Start session", in logical pixels of the 1360x860 window
/// (read off the shots: a click goes through the real hit test).
const NEW_SESSION_BUTTON: (f32, f32) = (1138.0, 82.0);
const START_SESSION_BUTTON: (f32, f32) = (1286.0, 320.0);

/// "New session" works from a worktree with no open tab however the keyboard
/// focus got lost, with the catalog present or arriving late, and "Start
/// session" sends the creation. Regression: the page's button used to
/// dispatch `NewTab` along the focus path, which is empty once what had the
/// keyboard (a closed overlay, a tab's composer) is gone, so neither the
/// button nor `cmd-t` did anything until the user clicked the sidebar.
fn check_new_session_entry_points(dir: &Path) -> Result<()> {
    let click_new_session =
        |app: &mut HeadlessApp| app.click_at(NEW_SESSION_BUTTON.0, NEW_SESSION_BUTTON.1);

    // The open session's composer has the keyboard, then every tab of its
    // worktree is closed: the worktree page is showing and the keyboard is
    // nowhere.
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    app.with_state(|s, cx| {
        s.dev_harnesses = false;
        s.new_session.harness = HarnessRef::new(HarnessKind::Claude);
        cx.notify();
    });
    app.select_session(StateKind::Idle);
    app.type_in_composer("");
    let (worktree, tabs) = app.with_state(|s, _| {
        let w = s.model.selected_worktree();
        let tabs: Vec<SessionId> = w
            .into_iter()
            .flat_map(|w| s.model.tabs(w).map(|t| t.id).collect::<Vec<_>>())
            .collect();
        (w, tabs)
    });
    let worktree = worktree.ok_or_else(|| anyhow!("demo fleet has no worktree"))?;
    for id in tabs {
        hide_tab(&mut app, id)?;
    }
    app.select_first(|_, key| key == NodeKey::Worktree(worktree));
    expect(!app.has_overlay(), "no overlay before the click")?;
    click_new_session(&mut app);
    expect(
        app.has_overlay(),
        "New session opens the picker from a worktree whose tabs are all closed",
    )?;
    app.screenshot(&dir.join("new-session-from-worktree-page-dark.png"))?;
    app.click_at(START_SESSION_BUTTON.0, START_SESSION_BUTTON.1);
    expect(!app.has_overlay(), "Start session closes the picker")?;
    let sent = app.with_state(|s, _| std::mem::take(&mut s.sent));
    expect(
        matches!(
            sent.as_slice(),
            [Action::CreateSession(new)] if new.worktree == worktree
                && new.harness == HarnessRef::new(HarnessKind::Claude)
        ),
        &format!("Start session asks for a Claude session in the worktree, sent {sent:?}"),
    )?;

    // After any overlay has been closed the keyboard is nowhere too: the
    // button and `cmd-t` still work.
    app.open_overlay(OverlayRequest::AddProject);
    app.dismiss_overlay();
    click_new_session(&mut app);
    expect(
        app.has_overlay(),
        "New session after closing another overlay",
    )?;
    app.dismiss_overlay();
    app.press(crate::primary_key!("t"))?;
    expect(app.has_overlay(), "cmd-t after closing an overlay")?;
    app.dismiss_overlay();

    // The picker opened before the daemon listed its harnesses, which then
    // arrive: it keeps working and takes the list.
    app.with_state(|s, cx| {
        s.harnesses = crate::model::HarnessCatalog::default();
        s.harnesses_rev += 1;
        cx.notify();
    });
    click_new_session(&mut app);
    expect(app.has_overlay(), "the picker opens before any catalog")?;
    app.push(&mut vec![Update::Harnesses(
        next_harness_read(),
        Box::new(crate::bridge::demo_harnesses()),
    )]);
    app.settle();
    expect(
        app.has_overlay(),
        "a catalog arriving does not close the picker",
    )?;
    app.open_picker_menu("model");
    app.press("escape")?;
    app.dismiss_overlay();
    Ok(())
}

fn check_explicit_acp_routes_do_not_become_defaults() -> Result<()> {
    let mut app = HeadlessApp::demo(4, ThemeMode::Dark)?;
    app.select_worktree();
    let endpoint = fleet_core::EndpointId::new();
    let list = serde_json::from_value(serde_json::json!([{
        "kind": "acp", "capabilities": {}, "agents": [{
            "id": "custom", "display_name": "Custom",
            "capabilities": {"model_select": true, "permission_modes": ["full_access"]},
            "routed_catalogs": {"shared_models": true, "routes": [{
                "endpoint": endpoint, "reasoning_effort": false,
                "select_options": [{"id": "review", "name": "Review model",
                    "values": [{"id": "deep", "name": "Thorough"}]}]
            }]}
        }]
    }]))?;
    let daemon = crate::bridge::demo_daemon_summary();
    let catalog = crate::model::HarnessCatalog::from_list(list, true)
        .with_routed_select(daemon.select_source(), &Manifest::current());
    let harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("custom".into()),
    };
    assert_eq!(catalog.default_endpoint(&harness), None);
    let route = catalog.entry_for_session(&harness, Some(endpoint));
    let route = route.context("explicit route")?;
    assert_eq!(route.select_options[0].values[0].id, "deep");
    let update = Update::Harnesses(next_harness_read(), Box::new(catalog));
    app.push(&mut vec![update]);
    app.settle();
    let selected = app.with_state(|state, _| state.model.selected_worktree());
    app.open_overlay(OverlayRequest::NewSession(selected.context("worktree")?));
    app.click_at(1200., 176.);
    app.press("escape")?;
    expect(!app.has_overlay(), "explicit route became the default")
}

fn check_second_model_dropdown_sends_only_the_selected_route_choice() -> Result<()> {
    let mut app = HeadlessApp::demo(4, ThemeMode::Dark)?;
    app.select_worktree();
    let worktree = app
        .with_state(|state, _| state.model.selected_worktree())
        .context("demo worktree")?;
    let endpoint = fleet_core::EndpointId::new();
    let cold = fleet_core::EndpointId::new();
    let quick = serde_json::json!({"id": "quick", "name": "Swift"});
    let deep = serde_json::json!({"id": "deep", "name": "Thorough"});
    let alternate = serde_json::json!({"id": "alternate", "name": "Alternate"});
    let mut daemon = crate::bridge::demo_daemon_summary();
    let reply = |seq, route, values, manifest, daemon: &DaemonSummary| -> Result<Update> {
        let list = serde_json::from_value(serde_json::json!([{
            "kind": "acp", "capabilities": {}, "agents": [{
                "id": "ri", "display_name": "Ri",
                "capabilities": {"model_select": true, "permission_modes": ["full_access"]},
                "select_options": [{"id": "native", "name": "Native model",
                    "values": [{"id": "local", "name": "Local"}]}],
                "routed_catalogs": {"shared_models": true, "default_endpoint": route,
                    "routes": [{"endpoint": endpoint, "reasoning_effort": false,
                        "select_options": [{"id": "review", "name": "Review model",
                            "default_value": "quick", "values": values}]}]}
            }]
        }]))?;
        let catalog = crate::model::HarnessCatalog::from_list(list, true)
            .with_routed_select(daemon.select_source(), manifest);
        Ok(Update::Harnesses(seq, Box::new(catalog)))
    };
    let legacy = Manifest {
        features: vec!["session.select".into()],
        ..Manifest::default()
    };
    let seq = next_harness_read();
    let unfiltered = reply(seq, endpoint, [&quick, &deep], &legacy, &daemon)?;
    app.push(&mut vec![unfiltered]);
    app.settle();
    app.open_overlay(OverlayRequest::NewSession(worktree));
    app.click_at(1200., 176.);
    app.press("escape")?;
    assert!(!app.has_overlay(), "unfiltered select choices visible");
    let current = Manifest::current();
    let catalog = |route, values, daemon: &DaemonSummary| {
        reply(next_harness_read(), route, values, &current, daemon)
    };
    let pending = serde_json::from_value(serde_json::json!([{
        "kind": "acp", "capabilities": {}, "agents": [{
            "id": "ri", "display_name": "Ri",
            "capabilities": {"model_select": true, "permission_modes": ["full_access"]},
            "routed_catalogs": {"shared_models": true, "default_endpoint": endpoint}
        }]
    }]))?;
    let pending = crate::model::HarnessCatalog::from_list(pending, true)
        .with_routed_select(daemon.select_source(), &current);
    app.push(&mut vec![Update::Harnesses(
        next_harness_read(),
        Box::new(pending),
    )]);
    app.settle();
    app.open_overlay(OverlayRequest::NewSession(worktree));
    let stale = catalog(endpoint, [&alternate, &quick], &daemon)?;
    let revision = app.with_state(|state, _| {
        state.commands.clear();
        state.harnesses_rev
    });
    app.push(&mut vec![Update::Event(EventBody::CatalogChanged(
        fleet_protocol::Catalog::Harnesses,
    ))]);
    app.settle();
    app.with_state(|state, _| assert_eq!(state.commands, [Command::ListHarnesses(0)]));
    app.push(&mut vec![stale]);
    app.settle();
    assert_eq!(
        app.with_state(|state, _| state.harnesses_rev),
        revision,
        "pre-invalidation reply reached the cold picker"
    );
    app.push(&mut vec![catalog(endpoint, [&quick, &deep], &daemon)?]);
    app.settle();
    app.click_at(1200., 176.);
    app.press("down down enter")?;
    app.click_at(1286., 306.);
    let sent = app.with_state(|state, _| std::mem::take(&mut state.sent));
    let [Action::CreateSession(choice)] = sent.as_slice() else {
        panic!("cold picker did not create exactly one session");
    };
    let request = choice
        .clone()
        .send_to(daemon.select_source(), &current, CreateSession::from)
        .context("cold picker lost the connection")?;
    assert_eq!(request.endpoint, Some(endpoint));
    let choice = request
        .select
        .as_deref()
        .and_then(HarnessSelection::acp)
        .context("cold dropdown did not send its choice")?;
    assert_eq!(
        (choice.id.as_str(), choice.value.as_str()),
        ("review", "deep")
    );
    app.push(&mut vec![catalog(endpoint, [&quick, &deep], &daemon)?]);
    app.settle();
    app.open_overlay(OverlayRequest::NewSession(worktree));
    app.click_at(1200., 176.);
    app.press("escape")?;
    assert!(app.has_overlay(), "second model dropdown did not open");
    for (keys, expected, route) in [
        ("enter", None, endpoint),
        ("down enter", Some("quick"), endpoint),
        ("down down enter", Some("deep"), endpoint),
        ("down enter", None, endpoint),
        ("down enter", None, cold),
    ] {
        if !app.has_overlay() {
            app.open_overlay(OverlayRequest::NewSession(worktree));
        }
        if route != cold {
            app.click_at(1200., 176.);
            app.press(keys)?;
        }
        if keys == "down enter" && route == endpoint {
            let (bridge, mut receiver) = crate::bridge::Bridge::single_slot();
            bridge.send(Command::list_harnesses());
            let Command::ListHarnesses(seq) = receiver.try_recv()? else {
                panic!("expected a catalog read");
            };
            let late = reply(seq, endpoint, [&deep, &quick], &current, &daemon)?;
            bridge.send(Command::ListPlugins);
            bridge.send(Command::list_harnesses());
            let mut failures = Vec::new();
            bridge.mailbox().take(&mut failures);
            app.push(&mut failures);
            app.settle();
            let rev = app.with_state(|state, _| {
                assert!(state.harnesses_failed, "missing queue failure");
                state.harnesses_rev
            });
            app.push(&mut vec![late]);
            app.settle();
            let failed = app.with_state(|state, _| state.harnesses_failed);
            assert!(failed, "late catalog cleared the queue failure");
            assert_eq!(app.with_state(|state, _| state.harnesses_rev), rev);
            app.click_at(1286., 306.);
            assert!(app.has_overlay(), "Start accepted a failed refresh");
            let first = if expected.is_some() {
                &quick
            } else {
                &alternate
            };
            app.push(&mut vec![catalog(endpoint, [first, &deep], &daemon)?]);
            app.settle();
        }
        if expected == Some("deep") {
            app.click_at(1200., 176.);
            app.push(&mut vec![catalog(endpoint, [&deep, &quick], &daemon)?]);
            app.settle();
            app.press("enter")?;
            daemon.connection += 1;
            for state in [
                ConnState::Reconnecting { attempt: 1 },
                ConnState::Connected(daemon.clone()),
            ] {
                app.push(&mut vec![Update::Conn(state)]);
                app.settle();
                app.click_at(1286., 254.);
                assert!(app.has_overlay(), "Start did not wait for the catalog");
            }
            app.push(&mut vec![Update::HarnessesFailed(next_harness_read())]);
            app.settle();
            app.with_state(|state, _| state.commands.clear());
            app.click_at(1286., 254.);
            assert!(app.has_overlay(), "Start accepted a stale catalog");
            app.click_at(1300., 298.);
            let retried = app.with_state(|state, _| state.commands == [Command::ListHarnesses(0)]);
            assert!(retried, "Retry did not request the harness list");
            assert!(app.has_overlay(), "Retry closed the picker");
            app.push(&mut vec![catalog(endpoint, [&quick, &deep], &daemon)?]);
            app.settle();
        }
        if route == cold {
            app.push(&mut vec![catalog(cold, [&quick, &deep], &daemon)?]);
            app.settle();
        }
        app.click_at(1286., if route == cold { 254. } else { 306. });
        let sent = app.with_state(|state, _| std::mem::take(&mut state.sent));
        let [Action::CreateSession(choice)] = sent.as_slice() else {
            panic!("expected one session request at the visible Start button");
        };
        let source = daemon.select_source();
        let send = |id, manifest| choice.clone().send_to(id, manifest, CreateSession::from);
        if expected == Some("quick") {
            let mut other = source;
            other.daemon.0 += 1;
            assert!(send(other, &current).is_none(), "sent to another daemon");
            assert!(send(source, &legacy).is_none(), "sent to a legacy daemon");
        }
        let request = send(source, &current).context("matching daemon refused the session")?;
        assert_eq!(request.endpoint, Some(route));
        assert_eq!(request.model, None);
        assert_eq!(
            request
                .select
                .as_deref()
                .and_then(HarnessSelection::acp)
                .map(|pair| (pair.id.as_str(), pair.value.as_str())),
            expected.map(|value| ("review", value))
        );
    }
    let stale = catalog(endpoint, [&alternate, &quick], &daemon)?;
    let revision = app.with_state(|state, _| state.harnesses_rev);
    app.push(&mut vec![
        Update::Model(Box::default()),
        Update::Event(EventBody::CatalogChanged(
            fleet_protocol::Catalog::Harnesses,
        )),
        stale,
    ]);
    app.settle();
    assert_eq!(
        app.with_state(|state, _| state.harnesses_rev),
        revision,
        "model refresh masked harness invalidation"
    );
    Ok(())
}

/// Where the stale-daemon notice's "Restart daemon" button and the
/// confirmation's primary sit, and the sidebar header's "+" and the menu's
/// "Import from Canopy" row (logical pixels; read off the shots).
const RESTART_BUTTON: (f32, f32) = (1268.0, 30.0);
const CONFIRM_RESTART_BUTTON: (f32, f32) = (807.0, 494.0);
const PROJECTS_PLUS: (f32, f32) = (360.0, 17.0);
const IMPORT_ROW: (f32, f32) = (300.0, 82.0);

fn daemon_summary(build: BuildMatch, started_ago_ms: i64) -> DaemonSummary {
    DaemonSummary {
        pid: 25455,
        version: "0.1.0".into(),
        started_at: Timestamp(Timestamp::now().as_millis() - started_ago_ms),
        build,
        reorder: false,
        pins: false,
        fork: false,
        dismiss_plan: false,
        created_by: false,
        created_by_session: false,
        focus: false,
        panel: false,
        connection: 0,
        session_endpoint: false,
        usage_limited: false,
        canopy_telemetry: false,
        canopy_ingest: false,
        canopy_web: false,
        mcp: crate::model::McpFeatures::default(),
    }
}

/// A daemon left running from an older build is said so, persistently and
/// without a dialog, and **Restart daemon** asks first only when a turn would
/// be cut off. The sidebar's "+" reaches both ways to bring projects in.
fn check_daemon_notice_and_projects_menu(dir: &Path) -> Result<()> {
    const FIVE_HOURS_MS: i64 = 5 * 3_600_000;
    // A busy fleet: turns are running, so the restart is confirmed.
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    app.with_state(|s, cx| {
        s.demo = false;
        cx.notify();
    });
    expect(
        app.with_state(|s, _| s.stale_daemon().is_none()),
        "a daemon of this build is not flagged",
    )?;
    app.push(&mut vec![Update::Conn(ConnState::Connected(
        daemon_summary(BuildMatch::Same, FIVE_HOURS_MS),
    ))]);
    app.settle();
    app.screenshot(&dir.join("daemon-current-dark.png"))?;
    app.push(&mut vec![Update::Conn(ConnState::Connected(
        daemon_summary(BuildMatch::DaemonPredates, FIVE_HOURS_MS),
    ))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.stale_daemon().is_some()),
        "a daemon without a build id is flagged",
    )?;
    app.screenshot(&dir.join("daemon-stale-notice-dark.png"))?;
    app.click_at(RESTART_BUTTON.0, RESTART_BUTTON.1);
    expect(
        app.has_overlay() && app.with_state(|s, _| s.restarts) == 0,
        "running turns: Restart daemon asks first and restarts nothing yet",
    )?;
    app.screenshot(&dir.join("daemon-restart-confirm-dark.png"))?;
    app.click_at(CONFIRM_RESTART_BUTTON.0, CONFIRM_RESTART_BUTTON.1);
    expect(
        !app.has_overlay() && app.with_state(|s, _| s.restarts) == 1,
        "confirming restarts once",
    )?;

    // Idle fleet: no turn to cut off, no question.
    let mut idle = HeadlessApp::new(
        size(px(SHOT_SIZE.0), px(SHOT_SIZE.1)),
        ThemeMode::Dark,
        Model::new(ExpandDefaults::default()),
    )?;
    idle.push(&mut vec![Update::Conn(ConnState::Connected(
        daemon_summary(BuildMatch::Differs, 60_000),
    ))]);
    idle.with_state(|s, cx| {
        s.demo = false;
        cx.notify();
    });
    idle.click_at(RESTART_BUTTON.0, RESTART_BUTTON.1);
    expect(
        !idle.has_overlay() && idle.with_state(|s, _| s.restarts) == 1,
        "no turn running: Restart daemon restarts at once",
    )?;
    // A call the daemon refused locally flags it even when its build id
    // cannot say so.
    idle.push(&mut vec![
        Update::Conn(ConnState::Connected(daemon_summary(
            BuildMatch::Unknown,
            60_000,
        ))),
        Update::DaemonOutdated,
    ]);
    idle.settle();
    expect(
        idle.with_state(|s, _| s.stale_daemon().map(|d| d.kind)) == Some(StaleKind::Refused),
        "a refused method flags the daemon",
    )?;

    // The sidebar's "+" works whatever the fleet holds.
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    app.screenshot(&dir.join("sidebar-header-dark.png"))?;
    app.click_at(PROJECTS_PLUS.0, PROJECTS_PLUS.1);
    expect(app.has_overlay(), "the sidebar's + opens its menu")?;
    app.screenshot(&dir.join("projects-menu-dark.png"))?;
    app.click_at(IMPORT_ROW.0, IMPORT_ROW.1);
    expect(
        app.has_overlay() && app.with_state(|s, _| s.import.is_open()),
        "Import from Canopy opens from the menu while projects exist",
    )?;
    app.dismiss_overlay();
    app.press(crate::primary_key!("shift-i"))?;
    expect(app.has_overlay(), "cmd-shift-i opens the import flow")?;
    app.dismiss_overlay();
    app.press(crate::primary_key!("shift-o"))?;
    expect(app.has_overlay(), "cmd-shift-o opens add project")?;
    app.dismiss_overlay();
    Ok(())
}

/// `{name}-{theme}.png` shots; returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`].
pub fn render_control_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    check_explicit_acp_routes_do_not_become_defaults()?;
    check_second_model_dropdown_sends_only_the_selected_route_choice()?;
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();
    let mut shot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        let theme = if app.is_light() { "light" } else { "dark" };
        let path = dir.join(format!("{name}-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
        Ok(())
    };

    // -- add project ---------------------------------------------------------
    app.open_overlay(OverlayRequest::AddProject);
    shot(&mut app, "add-project-empty")?;
    // The folder chooser answered.
    app.add_project_step(AddProjectStep::Picked("/Users/me/Development/fleet-rs"));
    shot(&mut app, "add-project-browsed")?;
    app.add_project_step(AddProjectStep::Type(
        "https://github.com/unstoppableweb/fleet-rs.git",
    ));
    shot(&mut app, "add-project-url")?;
    // The daemon refused it: the reason shows under the field.
    app.add_project_step(AddProjectStep::Type("/Users/me/notes"));
    app.add_project_step(AddProjectStep::Submit);
    shot(&mut app, "add-project-adding")?;
    app.push(&mut vec![Update::ProjectAdded {
        source: "/Users/me/notes".to_owned(),
        result: Err(
            "Could not add the project: invalid request: /Users/me/notes is not a git repository"
                .to_owned(),
        ),
    }]);
    app.settle();
    shot(&mut app, "add-project-error")?;
    app.dismiss_overlay();

    // -- a project being prepared --------------------------------------------
    app.with_state(|s, cx| {
        s.model.collapse_all();
        cx.notify();
    });
    let fresh = project(
        "fleet-rs",
        ProjectSource::Local {
            path: "/Users/me/Development/fleet-rs".into(),
        },
        ProjectState::Preparing {
            step: PrepareStep::Cloning,
            note: None,
        },
    );
    let id = fresh.id;
    app.push(&mut vec![Update::Event(EventBody::ProjectUpserted(
        fresh.clone(),
    ))]);
    app.settle();
    app.select_first(|_, key| key == NodeKey::Project(id));
    shot(&mut app, "project-preparing")?;
    // The clone failed.
    let failed = Project {
        state: ProjectState::Failed {
            reason: "could not clone the repository: fatal: repository \
                     '/Users/me/Development/fleet-rs' does not exist"
                .to_owned(),
        },
        ..fresh.clone()
    };
    app.push(&mut vec![Update::Event(EventBody::ProjectUpserted(failed))]);
    app.settle();
    shot(&mut app, "project-failed")?;
    // And a retry made it.
    let ready = Project {
        state: ProjectState::Ready,
        default_branch: "main".into(),
        ..fresh
    };
    app.push(&mut vec![Update::Event(EventBody::ProjectUpserted(ready))]);
    app.settle();
    shot(&mut app, "project-ready")?;

    // -- the new-session picker ----------------------------------------------
    app.with_state(|s, cx| {
        s.model.expand_all();
        s.dev_harnesses = false;
        s.new_session.harness = HarnessRef::new(HarnessKind::Claude);
        cx.notify();
    });
    app.select_worktree();
    let worktree = app
        .with_state(|s, _| s.model.selected_worktree())
        .ok_or_else(|| anyhow!("demo fleet has no worktree"))?;
    app.open_overlay(OverlayRequest::NewSession(worktree));
    shot(&mut app, "picker-no-fake")?;
    app.open_picker_menu("model");
    shot(&mut app, "picker-model-menu")?;
    app.dismiss_overlay();
    app.open_overlay(OverlayRequest::NewSession(worktree));
    app.open_picker_menu("effort");
    shot(&mut app, "picker-effort-menu")?;
    app.dismiss_overlay();
    // With the launch option the scripted harness is offered too.
    app.with_state(|s, cx| {
        s.dev_harnesses = true;
        cx.notify();
    });
    app.open_overlay(OverlayRequest::NewSession(worktree));
    shot(&mut app, "picker-dev-harnesses")?;
    app.dismiss_overlay();

    // -- the composer footer --------------------------------------------------
    app.select_session(StateKind::Idle);
    retarget(
        &mut app,
        HarnessRef::new(HarnessKind::Claude),
        Some("opus"),
        Some("high"),
        SessionState::Idle,
    )?;
    app.open_transcript(sample::showcase(), None)?;
    shot(&mut app, "composer-controls")?;
    // A harness with no effort setting: the chip is off (its tooltip says why).
    retarget(
        &mut app,
        HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("gemini".into()),
        },
        Some("flash"),
        None,
        SessionState::Idle,
    )?;
    app.open_transcript(sample::showcase(), None)?;
    shot(&mut app, "composer-effort-off")?;
    retarget(
        &mut app,
        HarnessRef::new(HarnessKind::Claude),
        Some("opus"),
        Some("high"),
        SessionState::Idle,
    )?;
    app.open_transcript(sample::showcase(), None)?;
    app.open_composer_menu("model");
    shot(&mut app, "composer-model-menu")?;
    app.open_transcript(sample::showcase(), None)?;
    app.open_composer_menu("effort");
    shot(&mut app, "composer-effort-menu")?;
    check_footer_keyboard(&mut app)?;
    // The same footer for a Codex session: its model chip and menu name it.
    retarget(
        &mut app,
        HarnessRef::new(HarnessKind::Codex),
        Some("gpt-5-codex"),
        None,
        SessionState::Idle,
    )?;
    app.open_transcript(sample::showcase(), None)?;
    shot(&mut app, "composer-controls-codex")?;
    app.open_composer_menu("model");
    shot(&mut app, "composer-model-menu-codex")?;
    retarget(
        &mut app,
        HarnessRef::new(HarnessKind::Claude),
        Some("opus"),
        Some("high"),
        SessionState::Idle,
    )?;
    app.open_transcript(sample::showcase(), None)?;

    // Light, for the surfaces that are new.
    app.toggle_theme();
    app.open_composer_menu("model");
    shot(&mut app, "composer-model-menu")?;
    app.open_overlay(OverlayRequest::NewSession(worktree));
    app.open_picker_menu("model");
    shot(&mut app, "picker-model-menu")?;
    app.dismiss_overlay();
    app.open_overlay(OverlayRequest::AddProject);
    app.add_project_step(AddProjectStep::Picked("/Users/me/Development/fleet-rs"));
    shot(&mut app, "add-project-browsed")?;
    app.dismiss_overlay();

    // -- remove session --------------------------------------------------------
    let mut remove = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let session = remove
        .select_session_with_children()
        .context("the demo fleet has a session with delegates")?;
    remove.open_overlay(OverlayRequest::ConfirmRemoveSession { session });
    expect(remove.has_overlay(), "Remove… opens its confirmation")?;
    shot(&mut remove, "remove-session")?;
    remove.toggle_theme();
    shot(&mut remove, "remove-session")?;

    check_new_session_entry_points(dir)?;
    check_composer_sends_and_resumes(dir)?;
    check_codex_approval_is_answerable(dir)?;
    check_action_errors_stay_with_their_session()?;
    check_daemon_notice_and_projects_menu(dir)?;

    // Last: it selects the project it adds.
    check_add_project_follows_its_own_request(&mut app)?;

    written.extend(crate::headless::render_handoff_control_shots(dir)?);
    Ok(written)
}
