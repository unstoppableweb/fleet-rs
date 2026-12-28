//! Lifecycle screenshots and local interaction proof, entirely headless.

use std::path::{Path, PathBuf};

use anyhow::{Result, anyhow, ensure};
use fleet_core::event::{EventKind, Item, ItemBody, Notice, Severity, ToolKind, ToolStatus};
use fleet_core::model::SessionState;
use fleet_core::{ItemId, Timestamp, TurnId};

use super::HeadlessApp;
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::views::Workspace;

fn state(at: i64, previous: Option<SessionState>, state: SessionState) -> Item {
    Item {
        id: ItemId::new(),
        turn: None,
        parent: None,
        native_id: None,
        order: None,
        body: ItemBody::SessionState {
            at: Timestamp(at),
            previous,
            state,
        },
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

fn account(at: i64, from: &str, to: &str, label: Option<&str>) -> Item {
    Item {
        id: ItemId::new(),
        turn: None,
        parent: None,
        native_id: None,
        order: None,
        body: ItemBody::AccountTransition(fleet_core::event::AccountTransition {
            at: Timestamp(at),
            first_at: None,
            count: 1,
            connection: "cpa".into(),
            from: from.into(),
            to: to.into(),
            from_label: None,
            to_label: label.map(str::to_owned),
        }),
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

/// Renders creation, merged state rows and multi-change tooltips in both themes.
///
/// # Errors
/// Fails if a row is missing, consecutive changes fail to merge, a tooltip loses
/// a change, or the renderer cannot write a screenshot.
pub fn render_lifecycle_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut written = render_theme(dir, "dark", ThemeMode::Dark)?;
    written.extend(render_theme(dir, "light", ThemeMode::Light)?);
    written.extend(render_handoff(dir, "dark", ThemeMode::Dark)?);
    written.extend(render_handoff(dir, "light", ThemeMode::Light)?);
    Ok(written)
}

fn render_handoff(dir: &Path, theme: &str, mode: ThemeMode) -> Result<Vec<PathBuf>> {
    let mut written = Vec::new();
    for (name, label, detail) in [
        (
            "applied",
            "Handed off from Claude to Codex",
            "Sent 8 items (4.2 KB). 3 earlier items were not sent.",
        ),
        (
            "failed",
            "Handoff to Codex failed · the new harness could not sign in",
            "Nothing was sent; the session stayed on its harness.",
        ),
        (
            "rebuilt",
            "Handoff to Codex failed · the new harness did not open",
            "Claude could not resume its conversation, so on the next message it opens fresh and gets the history again.",
        ),
    ] {
        let mut app = HeadlessApp::demo(12, mode)?;
        ensure!(
            app.select_session(crate::model::StateKind::Idle),
            "idle fixture"
        );
        let at = 1_794_330_000_000;
        let running = SessionState::Running {
            turn: TurnId::new(),
        };
        app.open_transcript(
            vec![
                state(at, None, SessionState::Starting),
                state(at + 1000, Some(SessionState::Starting), SessionState::Idle),
                super::handoff::transition(Timestamp(at + 2000), false),
                state(at + 3000, Some(SessionState::Idle), running.clone()),
                state(at + 4000, Some(running), SessionState::Idle),
                super::handoff::transition(Timestamp(at + 5000), true),
                state(at + 6000, Some(SessionState::Idle), SessionState::Parked),
                super::handoff::rebuilt(Timestamp(at + 7000)),
            ],
            None,
        )?;
        let view = app.window.read_with(&app.cx, Workspace::session_view)?;
        let runs = view.read_with(&app.cx, |view, _| view.transcript_hits().runs());
        ensure!(
            runs.iter()
                .filter(|(_, text, _)| text.text() == "Session is now idle")
                .count()
                == 2,
            "a handoff must split a state run"
        );
        let (_, _, bounds) = runs
            .iter()
            .find(|(_, text, _)| text.text() == label)
            .ok_or_else(|| anyhow!("missing lifecycle text {label}"))?;
        let point = bounds.center();
        let tip = app
            .rich_tip_at(1010., f32::from(point.y))
            .ok_or_else(|| anyhow!("missing {name} handoff tooltip"))?;
        ensure!(
            tip.body().contains(detail),
            "handoff tooltip lacks {detail}"
        );
        if name == "applied" {
            for text in [
                "Claude (opus) to Codex (gpt-5-codex)",
                "claude-thread-42",
                "Resumed the earlier Codex conversation",
                "Stopped background work:\nshell build, started",
                "\nagent re?view, started",
            ] {
                ensure!(tip.body().contains(text), "handoff tooltip lacks {text}");
            }
            for text in [super::handoff::LEAK, "Review the draft", "\u{1b}"] {
                ensure!(!tip.body().contains(text), "handoff tooltip shows {text:?}");
            }
        } else {
            // The failed fixture tried a return (`resumed`): no success words.
            ensure!(
                !tip.body().contains("Resumed"),
                "a failed handoff says it resumed"
            );
        }
        let path = dir.join(format!("handoff-{name}-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    Ok(written)
}

fn render_theme(dir: &Path, theme: &str, mode: ThemeMode) -> Result<Vec<PathBuf>> {
    let mut app = HeadlessApp::demo(12, mode)?;
    ensure!(
        app.select_session(crate::model::StateKind::Idle),
        "idle fixture"
    );
    let turn = TurnId::new();
    let running = SessionState::Running { turn };
    let at = 1_794_330_000_000;
    let created = Item {
        id: ItemId::new(),
        turn: None,
        parent: None,
        native_id: None,
        order: None,
        body: ItemBody::SessionCreated { at: Timestamp(at) },
        created_at: None,
        source: None,
        hosted_message_id: None,
    };
    let tool = sample::tool(
        ToolKind::Read,
        "Read",
        "src/session.rs",
        ToolStatus::Completed,
        Some("session lifecycle"),
    );
    let tool_id = tool.id;
    let session = app.open_transcript(
        vec![
            created,
            state(at + 10, None, SessionState::Starting),
            state(at + 300, Some(SessionState::Starting), SessionState::Idle),
            account(at + 10_000, "9174096c", "1ffb2679", None),
            account(
                at + 20_000,
                "1ffb2679",
                "aaddee00",
                Some("developer@example.invalid"),
            ),
            sample::user("Show session state changes in the chat history."),
            state(at + 60_000, Some(SessionState::Idle), running.clone()),
            tool,
            state(
                at + 62_000,
                Some(running.clone()),
                SessionState::AwaitingApproval { turn },
            ),
            state(
                at + 65_000,
                Some(SessionState::AwaitingApproval { turn }),
                running.clone(),
            ),
            state(at + 90_000, Some(running), SessionState::Idle),
        ],
        None,
    )?;
    let mut compaction = sample::event(
        session,
        100,
        EventKind::Notice {
            notice: Notice {
                severity: Severity::Info,
                code: "compact_boundary".into(),
                message: "Automatic compaction: 124,000 → 8,000 tokens; trigger: context limit"
                    .into(),
                limit: None,
                compaction: None,
            },
        },
    );
    if let fleet_client::SubscriptionItem::Event(envelope) = &mut compaction
        && let fleet_protocol::EventBody::Session { event, .. } = &mut envelope.body
    {
        event.at = Timestamp(at + 100_000);
    }
    app.deliver(
        session,
        vec![
            compaction,
            sample::event(
                session,
                101,
                EventKind::ItemUpserted {
                    item: sample::assistant(
                        "State changes and compaction now share quiet history markers.",
                    ),
                },
            ),
            sample::event(
                session,
                102,
                EventKind::ItemUpserted {
                    item: state(at + 120_000, Some(SessionState::Idle), SessionState::Parked),
                },
            ),
        ],
    );
    let mut written = Vec::new();
    // Each theme gets a fresh headless app, and unhovered scenes come first:
    // hoverable tooltip tasks can survive layout changes in the event driver.
    let path = dir.join(format!("lifecycle-rows-{theme}.png"));
    app.screenshot(&path)?;
    written.push(path);
    // Expand/collapse leaves lifecycle rows visible and does not invent a run
    // across the hidden tool row. Tool expansion itself keeps normal behavior.
    app.toggle_transcript_item(tool_id);
    let path = dir.join(format!("lifecycle-expanded-{theme}.png"));
    app.screenshot(&path)?;
    written.push(path);
    app.window.update(&mut app.cx, |workspace, window, cx| {
        window.resize(gpui::size(gpui::px(520.), gpui::px(860.)));
        window.bounds_changed(cx);
        workspace.set_sidebar_width(220., window, cx);
    })?;
    app.settle();
    let path = dir.join(format!("lifecycle-narrow-{theme}.png"));
    app.screenshot(&path)?;
    written.push(path);
    app.window.update(&mut app.cx, |workspace, window, cx| {
        window.resize(gpui::size(
            gpui::px(super::SHOT_SIZE.0),
            gpui::px(super::SHOT_SIZE.1),
        ));
        window.bounds_changed(cx);
        workspace.set_sidebar_width(380., window, cx);
    })?;
    app.toggle_transcript_item(tool_id);
    app.settle();
    // Capture account history before any other rich hover: GPUI's test
    // platform can retain a prior hover's painted entity across pointer moves.
    for (needle, expected, name) in [
        (
            "Switched to developer@example.invalid",
            "from 9174096c to 1ffb2679",
            "accounts",
        ),
        ("Session created", "Session created", "created"),
        (
            "Session is now idle",
            "Session changed from running to awaiting approval",
            "merged",
        ),
        ("Context compaction", "124,000 → 8,000 tokens", "compaction"),
    ] {
        let view = app.window.read_with(&app.cx, Workspace::session_view)?;
        let runs = view.read_with(&app.cx, |view, _| view.transcript_hits().runs());
        let (_, _, bounds) = runs
            .iter()
            .rev()
            .find(|(_, text, _)| text.text().contains(needle))
            .ok_or_else(|| anyhow!("missing lifecycle text {needle}"))?;
        let point = bounds.center();
        let tip = app
            .rich_tip_at(f32::from(point.x), f32::from(point.y))
            .ok_or_else(|| anyhow!("missing {name} tooltip"))?;
        ensure!(
            tip.body().contains(expected),
            "tooltip lost a transition: {}",
            tip.body()
        );
        if name == "merged" {
            ensure!(
                tip.body().lines().count() == 3,
                "all three changes are retained"
            );
        }
        if name == "accounts" {
            ensure!(
                tip.body()
                    .contains("from 1ffb2679 to developer@example.invalid"),
                "latest account retained"
            );
            ensure!(
                tip.body().matches("The account proxy").count() == 2,
                "both account changes retained"
            );
        }
        if name == "compaction" {
            ensure!(
                tip.body().contains("trigger: context limit"),
                "compaction trigger was lost"
            );
            ensure!(
                tip.title().is_some_and(|title| title.contains("2026")),
                "compaction needs its full original date"
            );
        }
        let path = dir.join(format!("lifecycle-tip-{name}-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    let view = app.window.read_with(&app.cx, Workspace::session_view)?;
    let runs = view.read_with(&app.cx, |view, _| view.transcript_hits().runs());
    let (_, _, bounds) = runs
        .iter()
        .find(|(_, text, _)| text.text().contains("Session created"))
        .ok_or_else(|| anyhow!("creation text is selectable"))?;
    app.click(bounds.center());
    app.press(if cfg!(target_os = "macos") {
        "cmd-a"
    } else {
        "ctrl-a"
    })?;
    app.press(if cfg!(target_os = "macos") {
        "cmd-c"
    } else {
        "ctrl-c"
    })?;
    let copied = app
        .cx
        .update(|cx| cx.read_from_clipboard().and_then(|item| item.text()))
        .ok_or_else(|| anyhow!("selecting lifecycle rows copied no text"))?;
    ensure!(
        copied.contains("Session created · "),
        "creation includes its selected time"
    );
    ensure!(
        copied.matches("Session is now").count() == 4,
        "only the four merged rows copy: {copied}"
    );
    ensure!(
        copied
            .matches("Switched to developer@example.invalid · ")
            .count()
            == 1,
        "only the final account row copies"
    );
    ensure!(
        !copied.contains("9174096c"),
        "hidden account detail stays in the tooltip"
    );
    ensure!(
        copied.contains("Context compaction · "),
        "compaction and its time are selectable"
    );
    ensure!(
        !copied.contains("124,000"),
        "tooltip-only compaction details are chrome"
    );
    ensure!(
        !copied.contains("awaiting approval"),
        "tooltip-only intermediate states are chrome"
    );
    Ok(written)
}
