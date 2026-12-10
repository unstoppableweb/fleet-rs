//! The scheduled-send screenshots and their end-to-end checks, headlessly:
//! the sidebar row, the Scheduled page, a session's chips above its composer
//! and the edit dialog. The demo fleet stands in for the daemon; its answers
//! and events are pushed through the mailbox as the bridge would.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use fleet_core::event::TurnInput;
use fleet_core::model::SendOptions;
use fleet_core::scheduled::{ScheduledBy, ScheduledSend, ScheduledState};
use fleet_core::{ScheduledSendId, SessionId, Timestamp};
use fleet_protocol::EventBody;
use gpui::{px, size};

use super::{HeadlessApp, SHOT_SIZE, expect};
use crate::bridge::{Command, DemoWorld, Update};
use crate::model::{ExpandDefaults, Model, NodeKey};
use crate::state::OverlayRequest;
use crate::theme::ThemeMode;

fn send(session: SessionId, minutes: i64, text: &str) -> ScheduledSend {
    let now = Timestamp::now().0;
    ScheduledSend {
        id: ScheduledSendId::new(),
        session,
        project: None,
        input: TurnInput::text(text),
        options: SendOptions::default(),
        due_at: Timestamp(now + minutes * 60_000),
        every_s: None,
        last_occurrence: None,
        created_by: ScheduledBy::Client {
            client: "fleet".into(),
        },
        state: ScheduledState::Pending,
        turn: None,
        error: None,
        created_at: Timestamp(now),
        updated_at: Timestamp(now),
        revision: 1,
        by_person: false,
        client: None,
        creator: None,
    }
}

#[test]
fn scheduled_model_merges_page_revisions() {
    let session = SessionId::new();
    let mut older = send(session, 1, "Recurring send");
    older.every_s = Some(120);
    let other = send(session, 2, "One-shot send");
    let mut newer = older.clone();
    newer.due_at = Timestamp(other.due_at.0 + 60_000);
    newer.revision += 1;
    let mut model = crate::model::ScheduledModel::default();
    for (first, last) in [(&older, &newer), (&newer, &older)] {
        model.begin_load();
        model.loaded(Some(vec![first.clone(), other.clone(), last.clone()]));
        let listed: Vec<_> = model
            .of_session(session)
            .map(|row| (row.id, row.revision))
            .collect();
        assert_eq!(
            listed,
            [(other.id, other.revision), (newer.id, newer.revision)]
        );
    }
    model.begin_load();
    let mut cancelled = newer.clone();
    cancelled.revision += 1;
    cancelled.state = ScheduledState::Cancelled;
    model.apply(cancelled);
    model.loaded(Some(vec![older, other.clone(), newer]));
    assert_eq!(
        model
            .of_session(session)
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        [other.id]
    );
}

fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, out: &mut Vec<PathBuf>) -> Result<()> {
    let theme = if app.is_light() { "light" } else { "dark" };
    let path = dir.join(format!("{name}-{theme}.png"));
    app.screenshot(&path)?;
    out.push(path);
    Ok(())
}

/// The shots: `scheduled-page-`, `scheduled-chips-` and `scheduled-edit-` in
/// dark and light. Checks on the way that the row and the chips show only
/// what is open, that Cancel and the dialog's Save send what they say (Save
/// against the revision it opened at, and only what changed), that a send
/// that goes out leaves, and that nothing animates. Returns the files written.
///
/// # Errors
///
/// When a shot cannot be written or a check fails.
pub fn render_scheduled_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut written = Vec::new();
    let model = Model::from_snapshot(DemoWorld::new(40).snapshot(), ExpandDefaults::default());
    let mut app = HeadlessApp::new(
        size(px(SHOT_SIZE.0), px(SHOT_SIZE.1)),
        ThemeMode::Dark,
        model,
    )?;
    app.settle();
    expect(
        !app.with_state(|s, _| s.shows_scheduled()),
        "no row before the daemon lists any",
    )?;
    let (first, second) = app.with_state(|s, _| {
        let mut top = s.model.rows().iter().filter_map(|row| match row.key {
            NodeKey::Session(id) if s.model.session(id).is_some_and(|r| r.parent.is_none()) => {
                Some(id)
            }
            _ => None,
        });
        (top.next(), top.next())
    });
    let (Some(first), Some(second)) = (first, second) else {
        anyhow::bail!("the demo fleet has two top-level sessions");
    };
    let soon = send(first, 25, "Check the CI run and fix anything red.");
    let later = send(
        first,
        180,
        "Rebase on main, run the full suite again and open the PR if it is green.\nThen ask for review.",
    );
    // fleetd's own resume after a usage limit: labelled as such.
    let mut other = send(
        second,
        60,
        "Your usage limit has reset. Continue where you left off.",
    );
    other.created_by = ScheduledBy::UsageLimit {
        attempt: 1,
        resets_at: Some(other.due_at.as_millis() / 1000 - 60),
        limit_kind: fleet_core::model::UsageLimitKind::Unknown,
        stop_at: None,
    };
    app.push(&mut vec![Update::ScheduledSends(Ok(Some(vec![
        later.clone(),
        soon.clone(),
        other.clone(),
    ])))]);
    app.settle();
    let (shows, len) = app.with_state(|s, _| (s.shows_scheduled(), s.scheduled.len()));
    expect(
        shows && len == 3,
        &format!("three open sends listed, got {len}"),
    )?;

    app.with_state(crate::state::AppState::open_scheduled_page);
    expect(
        app.with_state(|s, _| s.scheduled_page_open()),
        "the page opens",
    )?;
    for _ in 0..2 {
        shot(&mut app, dir, "scheduled-page", &mut written)?;
        app.toggle_theme();
    }

    // The session's page: its two sends as chips, soonest first.
    app.with_state(|s, cx| {
        s.select_session(first);
        cx.notify();
    });
    app.settle();
    let order: Vec<_> =
        app.with_state(|s, _| s.scheduled.of_session(first).map(|x| x.id).collect());
    expect(
        order == [soon.id, later.id],
        "the session's chips are its own, soonest first",
    )?;
    for _ in 0..2 {
        shot(&mut app, dir, "scheduled-chips", &mut written)?;
        app.toggle_theme();
    }

    app.with_state(|s, cx| {
        s.commands.clear();
        s.cancel_scheduled(other.id, cx);
        // Nothing changed: Save sends nothing.
        s.save_scheduled(soon.id, None, None, soon.revision, cx);
        s.save_scheduled(soon.id, None, Some("Check CI.".into()), soon.revision, cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(
            sent.as_slice(),
            [
                Command::CancelScheduled(cancelled),
                Command::UpdateScheduled { id, due_at: None, text: Some(text), revision: 1 },
            ] if *cancelled == other.id && *id == soon.id && text.as_str() == "Check CI."
        ),
        &format!("Cancel and Save send what they say, sent {sent:?}"),
    )?;

    // The Settings choice: shown once the daemon says, and it sends the
    // change once (not again while it is out, nor for what is in force).
    app.push(&mut vec![Update::UsageResume(Ok(Some(
        fleet_protocol::UsageResumeInfo {
            enabled: true,
            stored: false,
        },
    )))]);
    app.settle();
    app.with_state(|s, cx| {
        s.commands.clear();
        s.choose_usage_resume(true, cx);
        s.choose_usage_resume(false, cx);
        s.choose_usage_resume(false, cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(sent.as_slice(), [Command::SetUsageResume(false)]),
        &format!("the usage-resume choice sends one change, sent {sent:?}"),
    )?;

    app.open_overlay(OverlayRequest::EditScheduled(soon.id));
    for _ in 0..2 {
        shot(&mut app, dir, "scheduled-edit", &mut written)?;
        app.toggle_theme();
    }
    app.dismiss_overlay();

    // The daemon sends one and cancels another: both leave.
    let mut gone = soon.clone();
    gone.state = ScheduledState::Sent;
    gone.revision = 2;
    let mut cancelled = other.clone();
    cancelled.state = ScheduledState::Cancelled;
    cancelled.revision = 2;
    app.push(&mut vec![
        Update::Event(EventBody::ScheduledSendUpserted(Box::new(gone))),
        Update::Event(EventBody::ScheduledSendUpserted(Box::new(cancelled))),
    ]);
    app.settle();
    let left: Vec<_> = app.with_state(|s, _| s.scheduled.sorted());
    expect(
        left == [later.id],
        &format!("only the later send is left, {left:?}"),
    )?;
    let waiting = app.pending_frames();
    expect(
        waiting == 0,
        &format!("nothing animates, {waiting} frames waiting"),
    )?;
    Ok(written)
}
