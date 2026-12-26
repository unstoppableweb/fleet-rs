use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, ensure};
use fleet_core::background::{BackgroundKind, BackgroundTask};
use fleet_core::event::{Item, ItemBody};
use fleet_core::handoff::{
    Handoff, HandoffFailure, HarnessTransition, PendingHandoff, TransitionOutcome,
};
use fleet_core::model::{HarnessKind, HarnessRef, SessionState};
use fleet_core::{Change, ItemId, Timestamp};
use fleet_protocol::{EventBody, HandoffChange};

use super::{HeadlessApp, SHOT_SIZE};
use crate::bridge::{Action, DemoWorld, Update, demo_harnesses};
use crate::model::{ExpandDefaults, Model};
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::views::SessionControls;

/// A signed URL the description scrubber does not catch: no view may show it.
pub(super) const LEAK: &str = "X-Amz-Signature=fixture-signature";

/// The daemon's tokens for [`background`]'s tasks: the same on every call,
/// as a daemon keeps them while the tasks run.
static TOKENS: std::sync::LazyLock<[ItemId; 2]> =
    std::sync::LazyLock::new(|| [ItemId::new(), ItemId::new()]);

pub(super) fn background() -> Vec<BackgroundTask> {
    let mut shell = BackgroundTask::new("build", BackgroundKind::Shell, "fetch");
    // Set after `new`, as if the scrubber missed it.
    shell.description = format!("curl -o notes https://example.invalid/notes?{LEAK}");
    shell.token = Some(TOKENS[0]);
    // An id with a control character: no view may print it raw.
    let mut agent = BackgroundTask::new("re\u{1b}view", BackgroundKind::Agent, "Review the draft");
    agent.token = Some(TOKENS[1]);
    vec![shell, agent]
}

/// What every view shows for [`background`] instead of its descriptions.
pub(super) const SUMMARY: &str = "1 shell command and 1 background agent; the oldest started";

pub(crate) fn pending(target: HarnessKind, model: &str) -> Box<Handoff> {
    Box::new(Handoff {
        pending: Some(PendingHandoff {
            id: ItemId::new(),
            harness: HarnessRef::new(target),
            model: Some(model.into()),
            reasoning_effort: None,
            force: true,
            covers: Vec::new(),
            requested_at: Timestamp::now(),
        }),
        ..Handoff::default()
    })
}

pub(super) fn transition(at: Timestamp, failed: bool) -> Item {
    Item {
        created_at: None,
        source: None,
        id: ItemId::new(),
        turn: None,
        parent: None,
        native_id: None,
        order: None,
        body: ItemBody::HarnessTransition(Box::new(HarnessTransition {
            at,
            from: HarnessRef::new(HarnessKind::Claude),
            from_model: Some("opus".into()),
            to: HarnessRef::new(HarnessKind::Codex),
            to_model: Some("gpt-5-codex".into()),
            context_bytes: if failed { 0 } else { 4200 },
            items_sent: if failed { 0 } else { 8 },
            items_omitted: (!failed).then_some(3),
            from_native: Some("claude-thread-42".to_owned()),
            // A failed return attempt still says it tried to resume.
            resumed: true,
            impacted: if failed {
                Vec::new()
            } else {
                background()
                    .iter()
                    .map(fleet_core::handoff::StoppedTask::of)
                    .collect()
            },
            rebuilt: false,
            outcome: if failed {
                TransitionOutcome::Failed {
                    code: HandoffFailure::SignIn,
                }
            } else {
                TransitionOutcome::Applied
            },
        })),
        hosted_message_id: None,
    }
}

/// The way back of a failed apply: the old harness opens fresh and gets the
/// history again.
pub(super) fn rebuilt(at: Timestamp) -> Item {
    let mut item = transition(at, true);
    if let ItemBody::HarnessTransition(t) = &mut item.body {
        t.rebuilt = true;
        t.outcome = TransitionOutcome::Failed {
            code: HandoffFailure::Open,
        };
    }
    item
}

pub(crate) fn render_handoff_control_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for (theme, mode) in [("dark", ThemeMode::Dark), ("light", ThemeMode::Light)] {
        let world = DemoWorld::new(12);
        let mut session = world.sessions().first().context("no demo session")?.clone();
        session.harness = HarnessRef::new(HarnessKind::Claude);
        session.model = Some("opus".into());
        session.state = SessionState::Idle;
        session.background = background();
        let id = session.id;
        let target = HarnessRef::new(HarnessKind::Codex);
        let model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
        let mut app = HeadlessApp::new(
            gpui::size(gpui::px(SHOT_SIZE.0), gpui::px(SHOT_SIZE.1)),
            mode,
            model,
        )?;
        app.push(&mut vec![
            Update::Harnesses(
                crate::bridge::next_harness_read(),
                Box::new(demo_harnesses().with_handoff(true)),
            ),
            Update::Event(EventBody::SessionUpserted(session.clone())),
        ]);
        app.with_state(|state, cx| {
            state.dev_harnesses = false;
            cx.notify();
        });
        app.settle();
        ensure!(app.select_first(|_, key| key == crate::model::NodeKey::Session(id)));
        app.open_transcript(vec![sample::user("Check the release notes.")], None)?;
        // A plain pick sends no covers; the accepted warning sends exactly
        // the tasks it showed.
        let queue = |force: bool| Action::QueueHandoff {
            session: id,
            handoff: HandoffChange::Queue {
                harness: target.clone(),
                force,
                covers: force.then(|| background().into_iter().filter_map(|t| t.token).collect()),
            },
            model: Change::Keep,
            effort: Change::Keep,
        };

        // No background work: the pick queues without force, so the daemon
        // still refuses if work started meanwhile.
        session.background = Vec::new();
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            session.clone(),
        ))]);
        app.settle();
        app.open_composer_menu("harness");
        ensure!(
            app.composer_menu_open("harness"),
            "harness menu did not open"
        );
        app.with_state(|state, _| state.sent.clear());
        app.press("down enter")?;
        ensure!(
            app.with_state(|state, _| state.sent == [queue(false)]),
            "a pick with no background work must not force"
        );
        settle_handoffs(&mut app, id);

        // Background work: the pick only opens the warning; its accept
        // sends force, its cancel sends nothing.
        session.background = background();
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            session.clone(),
        ))]);
        app.settle();
        app.open_composer_menu("harness");
        app.with_state(|state, _| state.sent.clear());
        app.press("down enter")?;
        ensure!(
            app.with_state(|state, _| state.sent.is_empty()),
            "a pick over background work sent before the warning was accepted"
        );
        ensure!(
            app.window
                .read_with(&app.cx, |ws, _| ws.handoff_confirm_open())?,
            "a pick over background work did not open the warning"
        );
        let warning = app
            .window
            .read_with(&app.cx, crate::views::Workspace::handoff_confirm_text)?
            .context("the warning has text")?;
        ensure!(
            warning.contains(SUMMARY),
            "the warning lacks the summary: {warning}"
        );
        for text in [LEAK, "Review the draft"] {
            ensure!(
                !warning.contains(text),
                "the warning shows {text}: {warning}"
            );
        }
        let shot = dir.join(format!("handoff-confirm-{theme}.png"));
        app.screenshot(&shot)?;
        paths.push(shot);
        app.press("escape")?;
        ensure!(
            app.with_state(|state, _| state.sent.is_empty() && state.handoff_confirm.is_none()),
            "cancelling the warning sent a handoff"
        );
        // The work changes while the warning is open. Two clicks with no
        // repaint between them send nothing: the first finds the change and
        // stages the new list, the second still carries the old frame's
        // list. After the repaint the warning says the tasks changed and
        // shows the new list; one click then sends exactly that list.
        app.open_composer_menu("harness");
        app.press("down enter")?;
        let mut more = session.clone();
        let mut late = BackgroundTask::new("late", BackgroundKind::Shell, "x");
        late.token = Some(ItemId::new());
        more.background.push(late);
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            more.clone(),
        ))]);
        app.settle();
        let window = app.window;
        window.update(&mut app.cx, |ws, _, cx| {
            ws.accept_handoff(cx);
            ws.accept_handoff(cx);
        })?;
        ensure!(
            app.with_state(|state, _| state.sent.is_empty()),
            "a click sent a list the warning had not drawn"
        );
        app.settle();
        let again = app
            .window
            .read_with(&app.cx, crate::views::Workspace::handoff_confirm_text)?
            .context("the warning stays open with the new list")?;
        ensure!(
            again.contains("The running tasks changed") && again.contains("2 shell commands"),
            "the warning does not show the new list: {again}"
        );
        window.update(&mut app.cx, |ws, _, cx| ws.accept_handoff(cx))?;
        app.settle();
        let new_list = Action::QueueHandoff {
            session: id,
            handoff: HandoffChange::Queue {
                harness: target.clone(),
                force: true,
                covers: Some(more.background.iter().filter_map(|t| t.token).collect()),
            },
            model: Change::Keep,
            effort: Change::Keep,
        };
        ensure!(
            app.with_state(|state, _| state.sent == [new_list.clone()]),
            "the click on the new list did not send it"
        );
        // That edit is answered before the next pick (the chip waits for
        // an unanswered handoff edit).
        settle_handoffs(&mut app, id);
        app.with_state(|state, _| state.sent.clear());
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            session.clone(),
        ))]);
        app.settle();

        app.open_composer_menu("harness");
        app.press("down enter")?;
        // A click lands on a drawn warning: its button carries the list it
        // shows.
        app.settle();
        window.update(&mut app.cx, |ws, _, cx| ws.accept_handoff(cx))?;
        app.settle();
        ensure!(
            app.with_state(|state, _| state.sent == [queue(true)]),
            "accepting the warning did not send a forced handoff"
        );

        // Send waits until the handoff edit settles: a message must not
        // reach the daemon before the edit it follows.
        app.type_in_composer("go on");
        app.with_state(|state, _| state.sent.clear());
        app.press("enter")?;
        ensure!(
            app.with_state(|state, _| state.sent.is_empty()),
            "Send went out before the handoff edit settled"
        );
        settle_handoffs(&mut app, id);
        app.press("enter")?;
        ensure!(
            app.with_state(|state, _| matches!(
                state.sent.as_slice(),
                [Action::SendTurn { text, .. }] if text == "go on"
            )),
            "Send stayed held after the handoff edit settled"
        );
        // While the message is unanswered, the harness chip waits: a pick
        // now could redirect that message to another provider.
        app.open_composer_menu("harness");
        app.press("down enter")?;
        ensure!(
            app.with_state(|state, _| state.handoff_confirm.is_none()
                && !state
                    .sent
                    .iter()
                    .any(|a| matches!(a, Action::QueueHandoff { .. }))),
            "a harness pick went out while a message was unanswered"
        );
        app.press("escape")?;
        app.push(&mut vec![Update::MessageSettled {
            session: id,
            result: Ok(()),
        }]);
        app.settle();

        session.handoff = Some(pending(HarnessKind::Codex, "gpt-5-codex"));
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            session.clone(),
        ))]);
        app.settle();
        app.open_composer_menu("harness");
        ensure!(
            app.composer_menu_open("harness"),
            "harness menu did not reopen"
        );
        let menu = dir.join(format!("handoff-menu-{theme}.png"));
        app.screenshot(&menu)?;
        paths.push(menu);
        app.press("escape")?;

        let point = SessionControls::take_warning_bounds()
            .context("pending warning was not drawn")?
            .center();
        let tip = app
            .rich_tip_at(f32::from(point.x), f32::from(point.y))
            .with_context(|| format!("pending warning at {point:?} did not show a tooltip"))?;
        ensure!(
            tip.title()
                .is_some_and(|title| title == "Harness change pending")
        );
        for text in [
            "Codex (gpt-5-codex)",
            "Pick Claude again to cancel",
            SUMMARY,
        ] {
            ensure!(tip.body().contains(text), "pending tooltip lacks {text}");
        }
        for text in [LEAK, "Review the draft"] {
            ensure!(!tip.body().contains(text), "pending tooltip shows {text}");
        }
        let pending = dir.join(format!("handoff-pending-{theme}.png"));
        app.screenshot(&pending)?;
        paths.push(pending);

        // While a handoff edit is unanswered, the pending model chip waits:
        // a stale edit could land after a cancel and bring the handoff back.
        app.with_state(|state, cx| {
            state.handoffs_settling.push(id);
            state.sent.clear();
            cx.notify();
        });
        app.settle();
        app.open_composer_menu("model");
        app.press("down enter")?;
        ensure!(
            app.with_state(|state, _| state.sent.is_empty()),
            "a model pick went out while a handoff edit was unanswered"
        );
        app.press("escape")?;
        settle_handoffs(&mut app, id);
        app.open_composer_menu("model");
        app.press("down enter")?;
        ensure!(
            app.with_state(|state, _| state.sent.contains(&Action::QueueHandoff {
                session: id,
                handoff: HandoffChange::Queue {
                    harness: target.clone(),
                    force: true,
                    // A model edit never resends the list: `None` asks the
                    // daemon to keep the pending force's list, bound to that
                    // record (a cancel or retarget first refuses the edit).
                    covers: None,
                },
                model: Change::Set("gpt-5".into()),
                effort: Change::Reset,
            })),
            "model pick did not change the pending handoff"
        );
        settle_handoffs(&mut app, id);
        // The effort chip, like the model chip, edits the pending handoff,
        // never the current session.
        app.with_state(|state, cx| {
            state.sent.clear();
            cx.notify();
        });
        app.settle();
        app.open_composer_menu("effort");
        app.press("down enter")?;
        ensure!(
            app.with_state(|state, _| {
                let edits_pending = state.sent.iter().any(|a| {
                    matches!(a, Action::QueueHandoff {
                        // The list is never resent (see the model pick).
                        handoff: HandoffChange::Queue { harness, force: true, covers: None },
                        effort: Change::Set(_) | Change::Reset,
                        ..
                    } if *harness == target)
                });
                let touches_session = state
                    .sent
                    .iter()
                    .any(|a| matches!(a, Action::SetSessionSettings { .. }));
                edits_pending && !touches_session
            }),
            "effort pick did not edit the pending handoff"
        );
        settle_handoffs(&mut app, id);
        app.open_composer_menu("harness");
        app.press("enter")?;
        ensure!(
            app.with_state(|state, _| state.sent.contains(&Action::QueueHandoff {
                session: id,
                handoff: HandoffChange::Cancel,
                model: Change::Keep,
                effort: Change::Keep,
            })),
            "picking the current harness did not cancel the handoff"
        );
        // The daemon answers the cancel with the row (no pending handoff),
        // and its event has not arrived yet: the guard is released only with
        // that row applied, so a model pick now cannot bring the forced
        // handoff back.
        let mut cancelled = session.clone();
        cancelled.handoff = Some(Box::new(Handoff {
            rev: 2,
            ..Handoff::default()
        }));
        app.push(&mut vec![Update::HandoffSettled {
            session: id,
            result: Ok(Some(Box::new(cancelled))),
        }]);
        app.settle();
        // A row from before the cancel arrives late (a lower revision): it
        // must not bring the forced handoff back.
        let mut stale = session.clone();
        if let Some(h) = stale.handoff.as_mut() {
            h.rev = 1;
        }
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(stale))]);
        app.settle();
        app.with_state(|state, _| state.sent.clear());
        app.open_composer_menu("model");
        app.press("down enter")?;
        ensure!(
            app.with_state(|state, _| !state
                .sent
                .iter()
                .any(|a| matches!(a, Action::QueueHandoff { .. }))),
            "a model pick after an answered cancel queued the handoff again"
        );
        app.press("escape")?;
        // Put the pending row back for the checks below (a newer revision).
        if let Some(h) = session.handoff.as_mut() {
            h.rev = 3;
        }
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            session.clone(),
        ))]);
        app.settle();

        // Queued without the stop accepted: the daemon refuses the turn while
        // the work runs, and the tooltip says so.
        let mut unforced = self::pending(HarnessKind::Codex, "gpt-5-codex");
        unforced.rev = 4;
        if let Some(p) = unforced.pending.as_mut() {
            p.force = false;
        }
        session.handoff = Some(unforced);
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            session.clone(),
        ))]);
        app.settle();
        let point = SessionControls::take_warning_bounds()
            .context("unforced warning was not drawn")?
            .center();
        let tip = app
            .rich_tip_at(f32::from(point.x), f32::from(point.y))
            .context("unforced warning did not show a tooltip")?;
        for text in [
            "fleet refuses your next message",
            "accept stopping the work",
            SUMMARY,
        ] {
            ensure!(tip.body().contains(text), "unforced tooltip lacks {text}");
        }
        ensure!(
            !tip.body().contains(LEAK),
            "unforced tooltip shows a description"
        );

        // Forced, but the snapshot covers only one task: the tooltip says
        // which work the force stops and that the other needs a new yes.
        let mut partial = self::pending(HarnessKind::Codex, "gpt-5-codex");
        partial.rev = 5;
        if let Some(p) = partial.pending.as_mut() {
            p.covers = vec![TOKENS[0]];
        }
        session.handoff = Some(partial);
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            session.clone(),
        ))]);
        app.settle();
        let point = SessionControls::take_warning_bounds()
            .context("partial warning was not drawn")?
            .center();
        let tip = app
            .rich_tip_at(f32::from(point.x), f32::from(point.y))
            .context("partial warning did not show a tooltip")?;
        for text in [
            "work you accepted: 1 shell command",
            "Work started since (1 background agent",
            "is not covered",
        ] {
            ensure!(tip.body().contains(text), "partial tooltip lacks {text}");
        }
    }
    Ok(paths)
}

/// Answers every handoff edit sent for `id`, as the daemon would.
fn settle_handoffs(app: &mut HeadlessApp, id: fleet_core::SessionId) {
    let waiting =
        app.with_state(|state, _| state.handoffs_settling.iter().filter(|s| **s == id).count());
    app.push(
        &mut (0..waiting)
            .map(|_| Update::HandoffSettled {
                session: id,
                result: Ok(None),
            })
            .collect(),
    );
    app.settle();
}
