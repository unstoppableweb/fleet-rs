//! Focus Mode screenshots, entirely headless: the whole history with "Sent
//! from" headers and focused responses, the focus view, the empty focus view
//! and the toggle the daemon refused, in dark and light.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Result, anyhow, ensure};
use fleet_core::event::{ToolKind, ToolStatus};
use fleet_core::scheduled::ScheduledClient;
use fleet_core::source::{MessageSource, SentSource};
use gpui::{InputEvent as _, Modifiers, MouseMoveEvent, point, px};

use super::HeadlessApp;
use crate::bridge::{ConnState, Update};
use crate::model::StateKind;
use crate::theme::ThemeMode;
use crate::transcript::{SessionSlot, sample};
use crate::ui::ShownTooltip;
use crate::views::Workspace;

#[cfg(target_os = "macos")]
const SELECT_ALL: &str = "cmd-a";
#[cfg(not(target_os = "macos"))]
const SELECT_ALL: &str = "ctrl-a";
/// How long the pointer rests before a tooltip shows.
const TOOLTIP_WAIT: Duration = Duration::from_millis(700);

/// Writes the Focus Mode screenshots into `dir` and returns their paths.
///
/// # Errors
///
/// Fails when the headless app cannot render, or a view does not show what
/// it must.
pub fn render_focus_mode_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut written = render_theme(dir, "dark", ThemeMode::Dark)?;
    written.extend(render_theme(dir, "light", ThemeMode::Light)?);
    Ok(written)
}

fn render_theme(dir: &Path, theme: &str, mode: ThemeMode) -> Result<Vec<PathBuf>> {
    let mut written = Vec::new();
    let mut shot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        let path = dir.join(format!("focus-mode-{name}-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
        Ok(())
    };
    let mut app = HeadlessApp::demo(12, mode)?;
    ensure!(app.select_session(StateKind::Idle), "an idle session");
    let me = app
        .selected_session()
        .ok_or_else(|| anyhow!("no session selected"))?;
    let peer = app.with_state(|s, _| s.model.sessions().map(|row| row.id).find(|id| *id != me));
    // The first rows alone: the list follows the tail, so only these show.
    let items = sample::focus_mode(peer);
    app.open_transcript(items[..10].to_vec(), None)?;
    let runs = texts(&mut app)?;
    for want in [
        "Sent from the CLI",
        "Sent from fleet board",
        "Sent from MCP",
        "Sent from Remote Control",
        "Focused Response",
    ] {
        ensure!(
            runs.iter().any(|r| r == want),
            "{theme}: no {want:?} in {runs:?}"
        );
    }
    ensure!(
        runs.iter()
            .any(|r| r.starts_with("Sent via the CLI from session ")),
        "{theme}: no agent CLI header"
    );
    shot(&mut app, "history-top")?;
    app.open_transcript(items, Some("older-0".into()))?;
    let runs = texts(&mut app)?;
    for want in ["Sent by fleet", "Focused Response"] {
        ensure!(
            runs.iter().any(|r| r == want),
            "{theme}: no {want:?} in {runs:?}"
        );
    }
    for kind in [
        "Sent from session ",
        "Sent from parent session ",
        "Report from delegate ",
    ] {
        ensure!(
            runs.iter().any(|r| r.starts_with(kind)),
            "{theme}: no {kind:?} header in {runs:?}"
        );
    }
    shot(&mut app, "history")?;

    // A selection made in one view is not carried into the other: the
    // header lines would shift its runs.
    let at = app.text_point("PR opened.")?;
    app.click_point(at);
    app.press(SELECT_ALL)?;
    ensure!(
        app.selected_transcript_text()?.is_some(),
        "{theme}: select all selected nothing"
    );
    set_focus(&mut app, true);
    ensure!(
        app.selected_transcript_text()?.is_none(),
        "{theme}: a selection outlived the Focus Mode toggle"
    );
    ensure!(app.transcript_len() == 5, "the focus view shows its 5 rows");
    let runs = texts(&mut app)?;
    ensure!(
        !runs
            .iter()
            .any(|r| r.starts_with("Sent ") || r == "Focused Response"),
        "{theme}: the focus view shows a header: {runs:?}"
    );
    shot(&mut app, "focus")?;

    // A report and mail in front of the person's words: a note above the
    // bubble in the whole history, left out of the focus view.
    let held = "[delegate update]\ndelegate Synthesis finished: completed\n\n";
    let mail = "[message from agent session ses_1]\nThe branch is pushed.";
    let mut asked = sample::user_blocks(&[held, mail, "what about now?"]);
    asked.source = Some(SentSource::of(MessageSource::Gui));
    app.open_transcript(vec![asked], None)?;
    let runs = texts(&mut app)?;
    ensure!(runs == ["what about now?"], "{theme}: focus: {runs:?}");
    shot(&mut app, "held-focus")?;
    set_focus(&mut app, false);
    let runs = texts(&mut app)?;
    let want = [format!("{held}{mail}"), "what about now?".into()];
    ensure!(runs == want, "{theme}: whole history: {runs:?}");
    shot(&mut app, "held-history")?;
    set_focus(&mut app, true);

    // What the person answered on a card: the question or the plan in one line, then the answer.
    // The whole history has the tool row of the card, and nothing more.
    let answers = [
        ("Which database should the cache use?", "SQLite"),
        (
            "What should the command be called?",
            "Call it cache warm, not prefetch.",
        ),
        (
            "2 questions",
            "Which region?  \nWest\n\nWhich tiers?  \nFree, Pro",
        ),
        (
            "Implement this plan? Add retries",
            "Keep the old timeout. Retry only on 503.",
        ),
    ];
    let mut rows = Vec::new();
    for (asked, said) in answers {
        let name = ["AskUserQuestion", "ExitPlanMode"][usize::from(asked.starts_with("Implement"))];
        let done = ToolStatus::Completed;
        rows.push(sample::tool(ToolKind::Other, name, asked, done, Some(said)));
        rows.push(sample::person_answer(asked, said));
    }
    app.open_transcript(rows, None)?;
    let runs = texts(&mut app)?;
    // A question, a line break and its answer: a paragraph for each pair, without the two spaces.
    let want = answers.map(|(asked, said)| format!("{asked}\n\n{}", said.replace("  \n", "\n")));
    ensure!(
        runs.join("\n\n") == want.join("\n\n"),
        "{theme}: answers in focus: {runs:?}"
    );
    shot(&mut app, "answers-focus")?;
    set_focus(&mut app, false);
    let runs = texts(&mut app)?;
    let said = |run: &String| answers.iter().any(|(_, said)| run == said);
    ensure!(
        !runs.is_empty() && !runs.iter().any(said),
        "{theme}: the whole history shows an answer again: {runs:?}"
    );
    shot(&mut app, "answers-history")?;
    set_focus(&mut app, true);

    app.open_transcript(
        vec![
            sample::user("from an older daemon"),
            sample::assistant("working"),
        ],
        None,
    )?;
    ensure!(app.transcript_len() == 0, "nothing to focus on");
    shot(&mut app, "empty")?;

    // A scheduled send is the person's own only when they scheduled it from
    // the app: the focus view keeps that one and not one from the CLI. The
    // whole history names where each came from and that it was scheduled.
    let scheduled = |text: &str, client| {
        sample::user_from(
            text,
            MessageSource::Scheduled {
                by_person: true,
                client: Some(client),
            },
            None,
        )
    };
    app.open_transcript(
        vec![
            scheduled("Daily check: is CI green?", ScheduledClient::Cli),
            scheduled(
                "Remind me to review the release notes.",
                ScheduledClient::Gui,
            ),
        ],
        None,
    )?;
    let runs = texts(&mut app)?;
    ensure!(
        app.transcript_len() == 1
            && runs.iter().any(|r| r.contains("Remind me"))
            && !runs.iter().any(|r| r.contains("Daily check")),
        "{theme}: the focus view does not keep only the app-scheduled send: {runs:?}"
    );
    shot(&mut app, "scheduled-focus")?;
    set_focus(&mut app, false);
    let runs = texts(&mut app)?;
    for want in [
        "Sent from the CLI, scheduled",
        "Sent from the app, scheduled",
    ] {
        ensure!(
            runs.iter().any(|r| r == want),
            "{theme}: no {want:?} in {runs:?}"
        );
    }
    shot(&mut app, "scheduled-history")?;

    set_focus(&mut app, false);
    // The pinned copy of a user message keeps its "Sent from" line, so an
    // agent's message does not read as the person's own. The person's own
    // message has no "Sent from" line.
    let peer_title = app
        .with_state(|s, _| {
            peer.and_then(|p| s.model.session(p))
                .map(|r| r.title.to_string())
        })
        .and_then(|title| fleet_core::source::clean_label(&title))
        .ok_or_else(|| anyhow!("the peer session has no title"))?;
    for (head, want) in [
        (
            sample::user_from("Rebase now.", MessageSource::Agent { from: peer }, None),
            Some(format!("Sent from session {peer_title}")),
        ),
        (
            sample::user_from("Rebase now.", MessageSource::Gui, None),
            None,
        ),
    ] {
        let mut items = vec![head];
        items.extend((0..40).map(|i| sample::assistant(&format!("Step {i} of the rebase."))));
        app.open_transcript(items, None)?;
        let view = app.window.read_with(&app.cx, Workspace::session_view)?;
        let (pinned, header) = view.read_with(&app.cx, |v, _| (v.pinned(), v.pinned_header()));
        ensure!(pinned.is_some(), "{theme}: the head is not pinned");
        ensure!(
            header.as_deref() == want.as_deref(),
            "{theme}: the pinned copy shows {header:?}, not {want:?}"
        );
        if want.is_some() {
            shot(&mut app, "pinned")?;
        }
    }
    app.open_transcript(sample::focus_mode(peer), None)?;
    // The daemon's refusal, as the bridge delivers it. It stays with the
    // session across a switch away and back.
    let route = app
        .with_state(|s, _| s.focus_route(me))
        .ok_or_else(|| anyhow!("no route for the session"))?;
    app.push(&mut vec![Update::FocusRefused {
        session: me,
        route,
        reason: "this Codex thread started before focused responses existed; start a new \
                 session to use Focus Mode"
            .into(),
    }]);
    app.settle();
    let other = peer.ok_or_else(|| anyhow!("no other session"))?;
    // Each switch opens that session's transcript through the mailbox, as
    // the bridge would, so updates apply while the other session is open.
    for id in [other, me] {
        app.with_state(|s, cx| {
            s.select_session(id);
            s.sync_session(cx);
            cx.notify();
        });
        app.open_transcript(sample::focus_mode(peer), None)?;
    }
    let anchor = app
        .window
        .read_with(&app.cx, |ws, cx| ws.session_view(cx).read(cx).menu_anchor())?;
    let y = f32::from(anchor.center().y);
    let left = f32::from(anchor.left());
    let mut x = left - 120.;
    let mut tip = None;
    while x < left && tip.is_none() {
        tip = hover_tooltip(&mut app, x, y)
            .filter(|t| format!("{t:?}").contains("Focus Mode is not available"));
        x += 4.;
    }
    ensure!(tip.is_some(), "{theme}: the refused toggle has no reason");
    shot(&mut app, "refused")?;

    // A new connection drops the refusal: another daemon may serve Focus
    // Mode, so the toggle tries again.
    app.push(&mut vec![
        Update::Conn(ConnState::Reconnecting { attempt: 1 }),
        Update::Conn(ConnState::Connected(crate::bridge::demo_daemon_summary())),
    ]);
    app.settle();
    ensure!(
        app.with_state(|s, _| s.focus_refused(me).is_none()),
        "{theme}: a refusal outlived a reconnect"
    );

    // Ignore a refusal that answers a request about an earlier thread.
    let earlier = app
        .with_state(|s, _| s.focus_route(me))
        .ok_or_else(|| anyhow!("no route for the session"))?;
    app.with_state(|s, cx| {
        if let Some(mut row) = s.model.session(me).cloned() {
            row.native_key = row.native_key.wrapping_add(1);
            s.model.upsert_session(row);
        }
        cx.notify();
    });
    // Nor does it add an error to the session.
    let error_before = app.with_state(|s, _| s.session_error(me).map(str::to_owned));
    app.push(&mut vec![Update::FocusRefused {
        session: me,
        reason: "late".into(),
        route: earlier,
    }]);
    app.settle();
    ensure!(
        app.with_state(|s, _| s.focus_refused(me).is_none()),
        "{theme}: a late refusal disabled the toggle for a new thread"
    );
    ensure!(
        app.with_state(|s, _| s.session_error(me).map(str::to_owned)) == error_before,
        "{theme}: a late refusal added an error to the session"
    );

    // A daemon without `session.focus` offers no toggle, so a stored flag
    // must not filter the history.
    // The reconnect above left the transcript to reopen: open it again.
    app.open_transcript(sample::focus_mode(peer), None)?;
    set_focus(&mut app, true);
    ensure!(app.transcript_len() == 5, "{theme}: the focus view is on");
    let without = crate::bridge::DaemonSummary {
        focus: false,
        ..crate::bridge::demo_daemon_summary()
    };
    app.push(&mut vec![Update::Conn(ConnState::Connected(without))]);
    app.settle();
    ensure!(
        app.transcript_len() > 4,
        "{theme}: a daemon without session.focus left the history filtered"
    );

    // A client replaced with no disconnected state between is another
    // connection: its manifest counts, and the last one's refusals do not.
    set_focus(&mut app, false);
    app.push(&mut vec![Update::Conn(ConnState::Connected(
        crate::bridge::demo_daemon_summary(),
    ))]);
    app.settle();
    let route = app
        .with_state(|s, _| s.focus_route(me))
        .ok_or_else(|| anyhow!("no route for the session"))?;
    app.push(&mut vec![Update::FocusRefused {
        session: me,
        reason: "not on this thread".into(),
        route,
    }]);
    app.settle();
    ensure!(
        app.with_state(|s, _| s.focus_refused(me).is_some()),
        "{theme}: the refusal was not kept"
    );
    let replaced = crate::bridge::DaemonSummary {
        connection: 1,
        focus: false,
        ..crate::bridge::demo_daemon_summary()
    };
    app.push(&mut vec![Update::Conn(ConnState::Connected(replaced))]);
    app.settle();
    ensure!(
        app.with_state(|s, _| s.focus_refused(me).is_none() && !s.can_focus()),
        "{theme}: a replaced connection kept the last one's refusal or manifest"
    );

    // The same connection seen again (a retry on the same client) keeps the
    // transcript and the refusal.
    refuse(&mut app, me, "kept")?;
    let serial = app.with_state(|s, _| s.session.as_ref().map(SessionSlot::serial));
    let conn = app.with_state(|s, _| s.conn.clone());
    app.push(&mut vec![Update::Conn(conn.clone())]);
    app.settle();
    ensure!(
        app.with_state(|s, _| s.focus_refused(me).is_some()
            && s.session.as_ref().map(SessionSlot::serial) == serial),
        "{theme}: the same connection dropped the transcript or the refusal"
    );

    // A route change or a new connection clears the refusal and its error.
    // Other action errors stay.
    let banner = "Could not turn Focus Mode on: kept";
    ensure!(
        app.with_state(|s, _| s.session_error(me) == Some(banner)),
        "{theme}: the refusal shows no error"
    );
    new_thread(&mut app, me, &conn);
    ensure!(
        app.with_state(|s, _| s.focus_refused(me).is_none() && s.session_error(me).is_none()),
        "{theme}: the refusal's error outlived a route change"
    );
    refuse(&mut app, me, "other")?;
    app.with_state(|s, cx| {
        s.fail_in_session(me, "Could not rename the session: offline".into());
        cx.notify();
    });
    new_thread(&mut app, me, &conn);
    ensure!(
        app.with_state(|s, _| s.session_error(me) == Some("Could not rename the session: offline")),
        "{theme}: a route change took another action's error"
    );
    refuse(&mut app, me, "again")?;
    let next = crate::bridge::DaemonSummary {
        connection: 2,
        ..crate::bridge::demo_daemon_summary()
    };
    app.push(&mut vec![
        Update::Conn(ConnState::Reconnecting { attempt: 1 }),
        Update::Conn(ConnState::Connected(next)),
    ]);
    app.settle();
    ensure!(
        app.with_state(|s, _| s.focus_refused(me).is_none() && s.session_error(me).is_none()),
        "{theme}: the refusal's error outlived a new connection"
    );
    Ok(written)
}

/// Delivers the daemon's refusal of Focus Mode for `session` on its route now.
fn refuse(app: &mut HeadlessApp, session: fleet_core::SessionId, reason: &str) -> Result<()> {
    let route = app
        .with_state(|s, _| s.focus_route(session))
        .ok_or_else(|| anyhow!("no route for the session"))?;
    app.push(&mut vec![Update::FocusRefused {
        session,
        reason: reason.into(),
        route,
    }]);
    app.settle();
    ensure!(
        app.with_state(|s, _| s.focus_refused(session).is_some()),
        "the refusal was not kept"
    );
    Ok(())
}

/// Moves `session` to another native thread, as a daemon row would, and lets
/// the next update batch apply (`conn`, unchanged, carries it).
fn new_thread(app: &mut HeadlessApp, session: fleet_core::SessionId, conn: &ConnState) {
    app.with_state(|s, cx| {
        if let Some(mut row) = s.model.session(session).cloned() {
            row.native_key = row.native_key.wrapping_add(1);
            s.model.upsert_session(row);
        }
        cx.notify();
    });
    app.push(&mut vec![Update::Conn(conn.clone())]);
    app.settle();
}

/// Sets the open session's row `focus`, as a daemon event would.
pub(crate) fn set_focus(app: &mut HeadlessApp, on: bool) {
    app.with_state(|state, cx| {
        let id = state.session.as_ref().map(SessionSlot::id);
        if let Some(mut row) = id.and_then(|id| state.model.session(id).cloned()) {
            row.focus = on;
            state.model.upsert_session(row);
        }
        state.sync_focus();
        cx.notify();
    });
}

/// The transcript's text runs as last painted.
fn texts(app: &mut HeadlessApp) -> Result<Vec<String>> {
    let view = app.window.read_with(&app.cx, Workspace::session_view)?;
    Ok(view.read_with(&app.cx, |view, _| {
        view.transcript_hits()
            .runs()
            .iter()
            .map(|(_, text, _)| text.text().clone())
            .collect()
    }))
}

/// The tooltip shown after the pointer rests at (`x`, `y`).
fn hover_tooltip(app: &mut HeadlessApp, x: f32, y: f32) -> Option<crate::ui::Tooltip> {
    app.cx.update(|cx| cx.set_global(ShownTooltip(None)));
    let window = app.window;
    app.cx
        .update_window(window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseMoveEvent {
                    position: point(px(x), px(y)),
                    pressed_button: None,
                    modifiers: Modifiers::default(),
                }
                .to_platform_input(),
                cx,
            );
        })
        .ok();
    app.settle();
    app.advance(TOOLTIP_WAIT);
    app.cx
        .update(|cx| cx.try_global::<ShownTooltip>().and_then(|s| s.0.clone()))
}
