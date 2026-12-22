//! Headless screenshots and checks of the plan card: a plan Codex proposed
//! in plan mode (`ApprovalSubject::Plan`, answered by the daemon; the plan
//! itself is in the transcript, the card asks and links to it), and Claude's
//! `ExitPlanMode` asking to leave plan mode with one (its card shows the
//! plan, which has no readable home in the transcript).
//!
//! The requests arrive as the bridge delivers a daemon's events, and every
//! answer is read back from what the app sent, so the options, the field and
//! the decision are exercised, not just painted.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, Decision, DecisionEffect, ItemBody, ToolKind,
    ToolStatus,
};
use fleet_core::model::SessionState;
use fleet_core::{SessionId, TurnId, plan};

use super::HeadlessApp;
use super::interaction::expect;
use crate::bridge::Action;
use crate::model::{NodeKey, StateKind};
use crate::theme::ThemeMode;
use crate::transcript::sample;

/// A plan the way Canopy's plan-mode instructions ask for one.
const PLAN: &str = "# Clamp retry backoff\n\n\
## Key Decisions\n\
- Cap the delay at **30 s**; jitter stays on.\n\
- Keep `Backoff` public; only `next` changes.\n\n\
## Motivation And Goals\n\
Attempt 40 overflows the exponent and the client sleeps for hours.\n\n\
## Phase 1: Clamp\n\
1. In `crates/fleet-client/src/backoff.rs`, clamp the exponent in `Backoff::next` before the shift.\n\
2. Add `MAX_DELAY: Duration = Duration::from_secs(30)`.\n\n\
## Phase 2: Tests\n\
1. Add `attempt_40_waits_at_most_the_cap` beside the existing tests.\n\
2. Run `cargo test -p fleet-client`.\n\n\
## Verifications\n\
| Check | How |\n\
|:--|:--|\n\
| No overflow | the new test |\n\
| Same early delays | the existing tests |\n\n\
## Risks\n\
- Callers that relied on long sleeps now retry sooner.";

fn codex_plan(item: Option<fleet_core::ItemId>) -> ApprovalRequest {
    ApprovalRequest {
        id: fleet_core::RequestId::new(),
        turn: TurnId::new(),
        item,
        subject: ApprovalSubject::Plan { plan: PLAN.into() },
        options: plan::options(),
    }
}

/// Claude's `ExitPlanMode` permission request, with the options the Claude
/// adapter offers for it.
fn claude_exit_plan() -> ApprovalRequest {
    ApprovalRequest {
        id: fleet_core::RequestId::new(),
        turn: TurnId::new(),
        item: None,
        subject: ApprovalSubject::Tool {
            name: "ExitPlanMode".into(),
            tool_kind: ToolKind::Other,
            title: "ExitPlanMode".into(),
            input: serde_json::json!({ "plan": PLAN }),
        },
        options: vec![
            ApprovalOption {
                id: "allow_once".into(),
                label: "Allow".into(),
                effect: DecisionEffect::AllowOnce,
            },
            ApprovalOption {
                id: "deny_once".into(),
                label: "Deny".into(),
                effect: DecisionEffect::DenyOnce,
            },
        ],
    }
}

fn transcript(with_plan_item: bool) -> (Vec<fleet_core::event::Item>, Option<fleet_core::ItemId>) {
    // Earlier conversation, so the plan starts below the fold.
    let mut items: Vec<_> = (0..12)
        .map(|n| sample::assistant(&format!("Earlier step {n}: read and noted.")))
        .collect();
    items.extend([
        sample::user("Plan how to clamp the retry backoff. Don't change anything yet."),
        sample::assistant(
            "I read `crates/fleet-client/src/backoff.rs`: the exponent is never clamped, so a long outage overflows it.",
        ),
    ]);
    let mut id = None;
    if with_plan_item {
        let plan = sample::proposed_plan(PLAN);
        id = Some(plan.id);
        items.push(plan);
    }
    (items, id)
}

impl HeadlessApp {
    /// Types `text` into the plan card's field.
    fn type_plan_feedback(&mut self, text: &str) {
        let window = self.window;
        let text = text.to_owned();
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.plan_feedback(cx)
                    .update(cx, |i, cx| i.set_text(&text, cx));
            })
            .ok();
        self.settle();
    }

    /// "Show plan": scrolls to the plan's transcript row.
    fn show_plan(&mut self, item: fleet_core::ItemId) -> bool {
        let window = self.window;
        let shown = window
            .update(&mut self.cx, |ws, _, cx| ws.reveal_item(item, cx))
            .unwrap_or(false);
        self.settle();
        shown
    }

    /// Whether `item`'s row starts below the pinned user message.
    fn clear_of_pin(&mut self, item: fleet_core::ItemId) -> Option<bool> {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| ws.row_clear_of_pin(item, cx))
            .ok()
            .flatten()
    }

    /// Whether the transcript follows its tail.
    fn following(&mut self) -> bool {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| ws.following_tail(cx))
            .unwrap_or(true)
    }

    /// Picks `option` on the plan card; `false` when none is shown.
    fn pick_plan_option(&mut self, option: &str) -> bool {
        let window = self.window;
        let option = option.to_owned();
        let picked = window
            .update(&mut self.cx, |ws, _, cx| ws.answer_plan(&option, cx))
            .unwrap_or(false);
        self.settle();
        picked
    }
}

/// The daemon announces session `id`'s row in `state`, with `pending` as its
/// waiting plan.
fn mark_plan(
    app: &mut HeadlessApp,
    id: SessionId,
    state: SessionState,
    pending: Option<plan::PendingPlan>,
) -> Result<()> {
    let row = app
        .with_state(|s, _| s.model.session(id).cloned())
        .context("the session's row")?;
    let mut session = super::catalogs::session_of(&row);
    session.state = state;
    session.background.clear();
    session.pending_plan = pending;
    // A plan comes from a session in plan mode: the composer says so.
    session.permission_mode = fleet_core::model::PermissionMode::Plan;
    app.push(&mut vec![crate::bridge::Update::Event(
        fleet_protocol::EventBody::SessionUpserted(session),
    )]);
    app.settle();
    Ok(())
}

fn needs_plan_answer(app: &mut HeadlessApp, id: SessionId) -> bool {
    app.with_state(|s, _| {
        s.model
            .session(id)
            .is_some_and(crate::model::SessionRow::needs_plan_answer)
    })
}

/// The one `RespondApproval` in `sent` for `request`.
fn sent_decision(sent: &[Action], request: fleet_core::RequestId) -> Option<Decision> {
    match sent {
        [
            Action::RespondApproval {
                request: r,
                decision,
                ..
            },
        ] if *r == request => Some(decision.clone()),
        _ => None,
    }
}

fn shots(
    app: &mut HeadlessApp,
    dir: &Path,
    name: &str,
    themes: &[&str],
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    for theme in themes {
        if (*theme == "light") != app.is_light() {
            app.toggle_theme();
        }
        let path = dir.join(format!("plan-{name}-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    if app.is_light() {
        app.toggle_theme();
    }
    Ok(())
}

fn resolved(
    app: &mut HeadlessApp,
    id: SessionId,
    seq: u64,
    request: &ApprovalRequest,
    decision: Decision,
) {
    app.resolved(id, seq, request.id, decision);
}

/// The plan-card screenshots and the answer-path checks. Returns the files
/// written: `plan-{codex,shown,claude,parked}-{dark,light}.png`,
/// `plan-{feedback,unloaded}-dark.png` and `plan-transcript-{dark,light}.png`.
///
/// # Errors
///
/// Fails when the headless app cannot render or a step does not behave.
pub fn render_plan_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();
    // An idle session with no delegates and no background work, so the
    // shots show only what the plan changes.
    expect(
        app.select_first(|m, key| match key {
            NodeKey::Session(id) => {
                m.child_count(key) == 0
                    && m.session(id).is_some_and(|s| {
                        s.kind() == StateKind::Idle && s.parent.is_none() && !s.has_background()
                    })
            }
            _ => false,
        }),
        "the demo fleet has a quiet idle session",
    )?;

    // Codex: the plan-mode turn ended with a proposal. The session is idle
    // and the composer stays usable (a message keeps planning).
    let (codex_items, plan_item) = transcript(true);
    let id = app.open_transcript(codex_items.clone(), None)?;
    app.set_session_state(id, SessionState::Idle);
    let first = codex_plan(plan_item);
    let attention_before = app.with_state(|s, _| s.model.totals().attention);
    app.ask(id, 10, &first);
    let pending = plan::PendingPlan {
        request: first.id,
        turn: first.turn,
        item: plan_item.context("the plan item")?,
        implementing: None,
        claim: None,
    };
    mark_plan(&mut app, id, SessionState::Idle, Some(pending))?;
    expect(
        !app.composer_disabled(),
        "a proposed plan leaves the composer usable",
    )?;
    expect(
        needs_plan_answer(&mut app, id),
        "an idle session with a plan needs the person",
    )?;
    expect(
        app.with_state(|s, _| s.model.totals().attention) == attention_before + 1,
        "the status bar includes the idle plan in 'needs you'",
    )?;
    shots(&mut app, dir, "codex", &["dark", "light"], &mut written)?;
    // "Show plan" takes the transcript to the plan.
    expect(
        plan_item.is_some_and(|item| app.show_plan(item)),
        "Show plan finds the plan's row",
    )?;
    expect(!app.following(), "the transcript stops at the plan")?;
    expect(
        plan_item.and_then(|item| app.clear_of_pin(item)) == Some(true),
        "the plan's row starts below the pinned user message",
    )?;
    shots(&mut app, dir, "shown", &["dark", "light"], &mut written)?;
    app.take_sent();
    expect(
        app.pick_plan_option(plan::IMPLEMENT),
        "the plan card offers implement",
    )?;
    let sent = app.take_sent();
    expect(
        matches!(
            sent_decision(&sent, first.id),
            Some(Decision::Selected { ref option, effect: DecisionEffect::AllowOnce, message: None })
                if option == plan::IMPLEMENT
        ),
        &format!("implement is sent as the allowing option, sent {sent:?}"),
    )?;
    resolved(
        &mut app,
        id,
        11,
        &first,
        Decision::Selected {
            option: plan::IMPLEMENT.into(),
            effect: DecisionEffect::AllowOnce,
            message: None,
        },
    );

    // Keep planning with feedback: the field's text goes with the option.
    let second = codex_plan(plan_item);
    app.ask(id, 20, &second);
    app.type_plan_feedback("Cap it at 60 s and keep the old test");
    shots(&mut app, dir, "feedback", &["dark"], &mut written)?;
    app.take_sent();
    expect(
        app.pick_plan_option(plan::KEEP_PLANNING),
        "the plan card offers keep planning",
    )?;
    let sent = app.take_sent();
    let feedback = sent_decision(&sent, second.id);
    expect(
        matches!(
            &feedback,
            Some(Decision::Selected { option, effect: DecisionEffect::DenyOnce, message: Some(m) })
                if option == plan::KEEP_PLANNING && m == "Cap it at 60 s and keep the old test"
        ),
        &format!("keep planning carries the feedback, sent {sent:?}"),
    )?;
    resolved(
        &mut app,
        id,
        21,
        &second,
        feedback.unwrap_or(Decision::Cancelled),
    );

    // Answered: the card is gone; the transcript keeps the plan, open.
    shots(
        &mut app,
        dir,
        "transcript",
        &["dark", "light"],
        &mut written,
    )?;

    // Claude: `ExitPlanMode` waits on the person; the same card shows its
    // plan as markdown with the adapter's options.
    let (items, _) = transcript(false);
    let mut call = sample::tool(
        ToolKind::Other,
        "ExitPlanMode",
        "ExitPlanMode",
        ToolStatus::AwaitingApproval,
        None,
    );
    if let ItemBody::ToolCall(c) = &mut call.body {
        c.input = serde_json::json!({ "plan": PLAN });
    }
    let mut items = items;
    items.push(call);
    app.open_transcript(items, None)?;
    let turn = TurnId::new();
    app.set_session_state(id, SessionState::AwaitingApproval { turn });
    let exit = claude_exit_plan();
    app.ask(id, 30, &exit);
    shots(&mut app, dir, "claude", &["dark", "light"], &mut written)?;
    app.take_sent();
    app.type_plan_feedback("Split phase 2 into its own change");
    expect(
        app.pick_plan_option("deny_once"),
        "Claude's plan is answered on the plan card",
    )?;
    let sent = app.take_sent();
    expect(
        matches!(
            sent_decision(&sent, exit.id),
            Some(Decision::Selected { ref option, message: Some(ref m), .. })
                if option == "deny_once" && m == "Split phase 2 into its own change"
        ),
        &format!("a denial carries what to change, sent {sent:?}"),
    )?;
    resolved(&mut app, id, 31, &exit, Decision::Cancelled);
    app.set_session_state(id, SessionState::Idle);

    // A parked session that keeps a plan needs the person: the sidebar, the
    // tab and the status bar say so, and its card is still there, linking to
    // the plan in the transcript the session reopened with.
    mark_plan(&mut app, id, SessionState::Idle, None)?;
    let attention_before = app.with_state(|s, _| s.model.totals().attention);
    mark_plan(&mut app, id, SessionState::Parked, Some(pending))?;
    app.open_transcript(codex_items, None)?;
    app.deliver_pending_approvals(id, vec![first.clone()]);
    expect(
        needs_plan_answer(&mut app, id),
        "a parked session with a plan needs the person",
    )?;
    expect(
        app.with_state(|s, _| s.model.totals().attention) == attention_before + 1,
        "the status bar includes the parked plan in 'needs you'",
    )?;
    shots(&mut app, dir, "parked", &["dark", "light"], &mut written)?;
    app.filter(|filter| filter.states.push(StateKind::AwaitingApproval));
    app.settle();
    expect(
        app.with_state(|state, _| {
            let rows = state.model.rows();
            rows.iter().any(|row| row.key == NodeKey::Session(id))
        }),
        "Needs you reveals the parked plan",
    )?;
    app.filter(crate::model::NavFilter::clear_filters);
    app.settle();

    // A plan whose row is not loaded (an older page): the card shows it.
    app.resolved(id, 40, first.id, Decision::Cancelled);
    let (older, _) = transcript(false);
    app.open_transcript(older, None)?;
    app.deliver_pending_approvals(id, vec![codex_plan(Some(fleet_core::ItemId::new()))]);
    shots(&mut app, dir, "unloaded", &["dark"], &mut written)?;
    Ok(written)
}
