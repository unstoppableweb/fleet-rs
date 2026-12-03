//! Headless screenshots and checks of the question card.
//!
//! The questions arrive as the bridge delivers a daemon's events
//! (`ApprovalRequested` with a `questions` subject), keys go through GPUI's
//! bindings, and every answer is read back from what the app sent, so the
//! key context, the drafts and the `answers` decision are exercised, not just
//! painted.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use fleet_core::event::{
    ApprovalRequest, ApprovalSubject, Decision, EventKind, ItemBody, ToolKind, ToolStatus,
};
use fleet_core::model::SessionState;
use fleet_core::question::{
    Answer, Question, QuestionDelivery, QuestionInput, QuestionOption, Reply, Unanswered,
};
use fleet_core::{RequestId, SessionId, TurnId};

use super::HeadlessApp;
use super::interaction::expect;
use crate::bridge::Action;
use crate::model::StateKind;
use crate::theme::ThemeMode;
use crate::transcript::sample;

fn option(label: &str, description: &str) -> QuestionOption {
    QuestionOption {
        label: label.into(),
        description: Some(description.into()),
        preview: None,
    }
}

fn choice(id: &str, header: &str, prompt: &str, options: Vec<QuestionOption>) -> Question {
    Question {
        id: id.into(),
        header: header.into(),
        prompt: prompt.into(),
        input: QuestionInput::Choice {
            options,
            multi_select: false,
            other: true,
        },
        required: false,
        secret: false,
        placeholder: None,
    }
}

/// Canopy's example: one optional question, four options.
fn planet() -> Question {
    choice(
        "Which planet is closest to the Sun?",
        "Planet",
        "Which planet is closest to the Sun?",
        vec![
            option("Venus", "The second planet from the Sun."),
            option("Mercury", "The first planet from the Sun."),
            option("Mars", "The fourth planet from the Sun."),
            option("Earth", "The third planet from the Sun."),
        ],
    )
}

/// Five questions, one of each kind the card draws.
fn many() -> Vec<Question> {
    let mut colors = choice(
        "colors",
        "Colors",
        "Which colors should the status dots use?",
        vec![
            option("Red", "Failed sessions."),
            option("Green", "Running sessions."),
            option("Blue", "Ready sessions."),
            option("Purple", "Sessions with background work."),
        ],
    );
    colors.input = QuestionInput::Choice {
        options: colors.options().to_vec(),
        multi_select: true,
        other: true,
    };
    let mut layout = choice(
        "layout",
        "Layout",
        "fleet-rs worktrees push to your local checkout because the project was registered from that path. fleet can't change a project's source in place. How should I fix it?",
        vec![
            option(
                "Re-register now",
                "Remove the clean, fully merged worktrees, remove the fleet-rs project, then re-add it from the GitHub URL, seeded from ~/Development/fleet-rs, under the same name. Works immediately, but orphans those two worktrees' old sessions.",
            ),
            option(
                "Product fix first (Recommended)",
                "A worker adds `fleet project set-source <project> <url>` (Local to Remote), checks it is the same repo, keeps the worktrees and sessions, emits an event. After you install and restart, I switch fleet-rs in place.",
            ),
            option(
                "Both",
                "Re-register now so work can start immediately, and also have a worker build set-source for next time.",
            ),
        ],
    );
    if let QuestionInput::Choice { options, .. } = &mut layout.input {
        options[1].preview = Some(
            "$ fleet project set-source fleet-rs https://github.com/acme/fleet-rs\nchecked: same repository (8f3a1c2)\nworktrees kept: 2, sessions kept: 41"
                .into(),
        );
    }
    let token = Question {
        id: "token".into(),
        header: "Token".into(),
        prompt: "Paste the staging deploy token".into(),
        input: QuestionInput::Text { multiline: false },
        required: false,
        secret: true,
        placeholder: None,
    };
    let retries = Question {
        id: "retries".into(),
        header: String::new().into(),
        prompt: "How many retries before a deploy step fails?".into(),
        input: QuestionInput::Number,
        required: true,
        secret: false,
        placeholder: None,
    };
    vec![
        choice(
            "approach",
            "Approach",
            "Where should the retry policy live?",
            vec![
                option(
                    "In the client",
                    "Every caller gets it, the daemon stays simple.",
                ),
                option(
                    "In the daemon",
                    "One policy for every client, harder to tune per call.",
                ),
            ],
        ),
        colors,
        layout,
        token,
        retries,
    ]
}

fn request(delivery: QuestionDelivery, questions: Vec<Question>) -> ApprovalRequest {
    ApprovalRequest {
        id: RequestId::new(),
        turn: TurnId::new(),
        item: None,
        subject: ApprovalSubject::Questions {
            delivery,
            questions,
        },
        options: Vec::new(),
    }
}

/// The transcript before the question: Claude's `AskUserQuestion` call
/// waiting on the person.
fn asked_transcript(question: &Question) -> Vec<fleet_core::event::Item> {
    let mut call = sample::tool(
        ToolKind::Other,
        "AskUserQuestion",
        "AskUserQuestion",
        ToolStatus::AwaitingApproval,
        None,
    );
    if let ItemBody::ToolCall(c) = &mut call.body {
        c.input = serde_json::json!({"questions": [{
            "question": question.prompt,
            "header": question.header,
            "options": question.options().iter().map(|o| serde_json::json!({
                "label": o.label, "description": o.description
            })).collect::<Vec<_>>(),
            "multiSelect": false,
        }]});
    }
    vec![
        sample::user("Set up the demo data. Ask me anything you need."),
        sample::assistant("Before I write the fixtures I need one fact from you."),
        call,
    ]
}

impl HeadlessApp {
    /// Whether the question card's options have the keyboard.
    fn question_focused(&mut self) -> bool {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, window, cx| {
                ws.question_view(cx).read(cx).options_focused(window)
            })
            .unwrap_or(false)
    }

    /// Whether the card's surface holds the keyboard (waiting for `tab`).
    fn question_surface_focused(&mut self) -> bool {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, window, cx| {
                ws.question_view(cx).read(cx).surface_focused(window)
            })
            .unwrap_or(false)
    }

    /// Types `text` into the question's field and gives it the keyboard.
    fn type_in_question(&mut self, text: &str) {
        let window = self.window;
        let text = text.to_owned();
        window
            .update(&mut self.cx, |ws, window, cx| {
                use gpui::Focusable as _;
                let field = ws.question_view(cx).read(cx).field().clone();
                field.update(cx, |i, cx| i.set_text(&text, cx));
                let focus = field.focus_handle(cx);
                window.focus(&focus, cx);
            })
            .ok();
        self.settle();
    }

    /// The text in the question's field.
    fn question_text(&mut self) -> String {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.question_view(cx)
                    .read(cx)
                    .field()
                    .read(cx)
                    .text()
                    .to_owned()
            })
            .unwrap_or_default()
    }

    /// Runs `f` on the card (what its buttons call).
    fn on_question(
        &mut self,
        f: impl FnOnce(
            &mut crate::views::QuestionView,
            &mut gpui::Context<'_, crate::views::QuestionView>,
        ),
    ) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.question_view(cx).update(cx, f);
            })
            .ok();
        self.settle();
    }

    /// What the app sent since the last call.
    pub(super) fn take_sent(&mut self) -> Vec<Action> {
        self.with_state(|s, _| std::mem::take(&mut s.sent))
    }

    /// Asks `request` of session `id`, as the daemon announces it.
    pub(super) fn ask(&mut self, id: SessionId, seq: u64, request: &ApprovalRequest) {
        self.deliver(
            id,
            vec![sample::event(
                id,
                seq,
                EventKind::ApprovalRequested {
                    request: request.clone(),
                },
            )],
        );
        self.settle();
    }

    /// The daemon confirms `request` was answered.
    pub(super) fn resolved(
        &mut self,
        id: SessionId,
        seq: u64,
        request: RequestId,
        decision: Decision,
    ) {
        self.deliver(
            id,
            vec![sample::event(
                id,
                seq,
                EventKind::ApprovalResolved { request, decision },
            )],
        );
        self.settle();
    }
}

/// The answers of the one `RespondApproval` in `sent` for `request`.
fn sent_answers(sent: &[Action], request: RequestId) -> Option<Vec<Answer>> {
    match sent {
        [
            Action::RespondApproval {
                request: r,
                decision: Decision::Answers { answers },
                ..
            },
        ] if *r == request => Some(answers.clone()),
        _ => None,
    }
}

fn shots(app: &mut HeadlessApp, dir: &Path, name: &str, written: &mut Vec<PathBuf>) -> Result<()> {
    for theme in ["dark", "light"] {
        if (theme == "light") != app.is_light() {
            app.toggle_theme();
        }
        let path = dir.join(format!("question-{name}-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    app.toggle_theme();
    Ok(())
}

/// The question screenshots (dark and light) and the answer-path checks.
/// Returns the files written.
///
/// # Errors
///
/// Fails when the headless app cannot render or a step does not behave.
pub fn render_question_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();
    expect(
        app.select_session(StateKind::Idle),
        "the demo fleet has a session",
    )?;
    let planet = planet();
    let id = app.open_transcript(asked_transcript(&planet), None)?;
    let turn = TurnId::new();
    app.set_session_state(id, SessionState::AwaitingApproval { turn });

    // One blocking question: the card stands in the composer's place.
    let single = request(QuestionDelivery::Blocking, vec![planet.clone()]);
    app.ask(id, 10, &single);
    expect(
        app.composer_disabled(),
        "a blocking question shuts the composer",
    )?;
    expect(app.question_focused(), "the options take the keyboard")?;
    shots(&mut app, dir, "single", &mut written)?;
    app.take_sent();
    app.press("2")?;
    let sent = app.take_sent();
    expect(
        sent_answers(&sent, single.id).is_some_and(|a| {
            a == [Answer {
                question: planet.id.clone(),
                reply: Reply::chosen(vec!["Mercury".into()]),
            }]
        }),
        &format!("key 2 answers Mercury, sent {sent:?}"),
    )?;
    let decision = Decision::Answers {
        answers: vec![Answer {
            question: planet.id.clone(),
            reply: Reply::chosen(vec!["Mercury".into()]),
        }],
    };
    app.resolved(id, 11, single.id, decision);
    app.set_session_state(id, SessionState::Running { turn });
    // The transcript keeps the record: the question's tool row, answered.
    let mut items = asked_transcript(&planet);
    if let Some(ItemBody::ToolCall(c)) = items.last_mut().map(|i| &mut i.body) {
        c.status = ToolStatus::Completed;
        c.output =
            Some("The user answered: \"Which planet is closest to the Sun?\"=\"Mercury\".".into());
    }
    items.push(sample::assistant(
        "Mercury it is. Writing the fixtures now.",
    ));
    app.open_transcript(items, None)?;
    expect(
        !app.composer_disabled(),
        "the composer is back once answered",
    )?;
    shots(&mut app, dir, "answered", &mut written)?;

    // Five questions: the stepper, with drafts kept per question.
    app.set_session_state(id, SessionState::AwaitingApproval { turn });
    let questions = many();
    let set = request(QuestionDelivery::Blocking, questions.clone());
    app.ask(id, 20, &set);
    app.press("1")?; // approach: In the client, moves on
    app.press("1 3")?; // colors: Red and Blue, ticked
    shots(&mut app, dir, "stepper-multi", &mut written)?;
    expect(
        app.take_sent().is_empty(),
        "nothing is sent before the last step",
    )?;
    app.type_in_question("");
    app.press("enter")?; // Next
    app.press("down down")?; // the recommended option, with its preview
    expect(
        app.question_focused(),
        "the layout question's options have the keyboard",
    )?;
    shots(&mut app, dir, "preview", &mut written)?;
    app.press("enter")?; // picks it, moves on to the secret
    app.type_in_question("hunter2");
    shots(&mut app, dir, "secret", &mut written)?;
    app.press("enter")?; // the secret question, answered
    // Back keeps the draft (masked, but still what was typed).
    app.on_question(crate::views::QuestionView::back);
    expect(
        app.question_text() == "hunter2",
        "Back shows the secret draft again",
    )?;
    app.type_in_question("hunter2");
    app.press("enter")?;
    // The last question is required: Submit waits for an answer.
    app.on_question(crate::views::QuestionView::commit_step);
    expect(
        app.take_sent().is_empty(),
        "a required question cannot be skipped",
    )?;
    app.type_in_question("3");
    shots(&mut app, dir, "stepper-last", &mut written)?;
    app.press("enter")?;
    let sent = app.take_sent();
    let answers = sent_answers(&sent, set.id)
        .with_context(|| format!("the last step submits the set, sent {sent:?}"))?;
    let expected = [
        Reply::chosen(vec!["In the client".into()]),
        Reply::chosen(vec!["Red".into(), "Blue".into()]),
        Reply::chosen(vec!["Product fix first (Recommended)".into()]),
        Reply::text("hunter2"),
        Reply::text("3"),
    ];
    expect(
        answers.iter().map(|a| &a.reply).eq(expected.iter()),
        &format!("one answer per question, in order: {answers:?}"),
    )?;
    expect(
        fleet_core::question::vet(&questions, answers.clone()).is_ok(),
        "the daemon accepts what the card sends",
    )?;
    app.resolved(id, 21, set.id, Decision::Answers { answers });

    // An async question: the agent keeps working, the composer stays usable,
    // and the keyboard stays where the person is typing.
    app.set_session_state(id, SessionState::Running { turn });
    let async_set = request(
        QuestionDelivery::Async,
        vec![
            choice(
                "1",
                "",
                "Should the migration also backfill old rows?",
                vec![QuestionOption::new("Yes"), QuestionOption::new("No")],
            ),
            Question {
                id: "2".into(),
                header: String::new().into(),
                prompt: "Anything I should avoid touching?".into(),
                input: QuestionInput::Text { multiline: true },
                required: false,
                secret: false,
                placeholder: None,
            },
        ],
    );
    app.type_in_composer("Also keep the old index until the backfill is done");
    app.ask(id, 30, &async_set);
    expect(
        !app.composer_disabled(),
        "an async question leaves the composer usable",
    )?;
    expect(
        app.composer_focused(),
        "an async question does not take the keyboard",
    )?;
    shots(&mut app, dir, "async", &mut written)?;
    // Closing it answers nothing: every question dismissed.
    app.take_sent();
    app.on_question(crate::views::QuestionView::dismiss);
    let sent = app.take_sent();
    expect(
        sent_answers(&sent, async_set.id).is_some_and(|a| {
            a.iter().all(|a| {
                a.reply
                    == Reply::Unanswered {
                        reason: Unanswered::Dismissed,
                    }
            })
        }),
        &format!("the close button dismisses, sent {sent:?}"),
    )?;
    let dismissed = sent_answers(&sent, async_set.id).unwrap_or_default();
    app.resolved(
        id,
        31,
        async_set.id,
        Decision::Answers { answers: dismissed },
    );

    // A blocking question that arrives while the person is typing does not
    // take the keyboard into its options: "...version 1" must not pick.
    app.type_in_composer("Pin it to version 1");
    app.set_session_state(id, SessionState::AwaitingApproval { turn });
    let mid_sentence = request(QuestionDelivery::Blocking, vec![planet.clone()]);
    app.ask(id, 40, &mid_sentence);
    expect(
        !app.question_focused() && app.question_surface_focused(),
        "the card waits on its surface while the composer holds a message",
    )?;
    app.take_sent();
    app.press("1")?;
    expect(
        app.take_sent().is_empty(),
        "a digit typed on the card's surface picks nothing",
    )?;
    app.press("tab")?;
    expect(app.question_focused(), "tab moves into the options")?;
    app.press("2")?;
    let sent = app.take_sent();
    expect(
        sent_answers(&sent, mid_sentence.id).is_some(),
        &format!("once in the options, a key picks, sent {sent:?}"),
    )?;
    app.resolved(
        id,
        41,
        mid_sentence.id,
        Decision::Answers {
            answers: sent_answers(&sent, mid_sentence.id).unwrap_or_default(),
        },
    );
    long_answer(&mut app, id, turn, dir, &mut written)?;
    Ok(written)
}

/// A long free-text answer grows the card's field to six rows and scrolls
/// inside them: the wheel keeps its place, Enter sends the line breaks, and a
/// secret stays one row. Writes `question-long-answer-*`.
fn long_answer(
    app: &mut HeadlessApp,
    id: SessionId,
    turn: TurnId,
    dir: &Path,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    const FIELD_ROWS: usize = 6;
    let essay_q = Question {
        id: "essay".into(),
        header: "Notes".into(),
        prompt: "Describe the change in your own words.".into(),
        input: QuestionInput::Text { multiline: true },
        required: false,
        secret: false,
        placeholder: None,
    };
    let essay = request(QuestionDelivery::Blocking, vec![essay_q.clone()]);
    app.set_session_state(id, SessionState::AwaitingApproval { turn });
    app.ask(id, 50, &essay);
    let answer = (1..=30)
        .map(|n| format!("Point {n}: one sentence about the change in some detail."))
        .collect::<Vec<_>>()
        .join("\n");
    app.type_in_question(&answer);
    let probe = question_probe(app)?;
    expect(
        probe.rows.len() > FIELD_ROWS,
        &format!("a long answer lays out {} rows", probe.rows.len()),
    )?;
    expect(
        probe.bounds.size.height == probe.line_height * FIELD_ROWS,
        &format!(
            "the field grows to {FIELD_ROWS} rows, is {:?} tall",
            probe.bounds.size.height
        ),
    )?;
    expect(
        probe.scroll_y > gpui::px(0.),
        "the field scrolls to the caret at its end",
    )?;
    let at = probe.bounds.center();
    app.wheel(at, 100_000.);
    for _ in 0..3 {
        app.settle();
        expect(
            question_probe(app)?.scroll_y == gpui::px(0.),
            "the field keeps the wheel's top",
        )?;
    }
    shots(app, dir, "long-answer", written)?;

    // Enter sends the answer with its line breaks, as they were typed.
    app.take_sent();
    app.press("enter")?;
    let sent = app.take_sent();
    expect(
        sent_answers(&sent, essay.id).is_some_and(|a| {
            a.first()
                .is_some_and(|a| a.reply == Reply::text(answer.as_str()))
        }),
        &format!("Enter sends the answer with its line breaks, sent {sent:?}"),
    )?;
    app.resolved(
        id,
        51,
        essay.id,
        Decision::Answers {
            answers: sent_answers(&sent, essay.id).unwrap_or_default(),
        },
    );

    // A secret stays one row, however long it is.
    let secret = request(
        QuestionDelivery::Blocking,
        vec![Question {
            id: "secret".into(),
            secret: true,
            ..essay_q
        }],
    );
    app.set_session_state(id, SessionState::AwaitingApproval { turn });
    app.ask(id, 52, &secret);
    app.type_in_question(&answer);
    let probe = question_probe(app)?;
    expect(
        probe.bounds.size.height == probe.line_height,
        "a secret answer is one row",
    )?;
    app.resolved(
        id,
        53,
        secret.id,
        Decision::Answers {
            answers: Vec::new(),
        },
    );
    Ok(())
}

/// What the card's answer field showed in its last frame.
fn question_probe(app: &mut HeadlessApp) -> Result<crate::ui::Probe> {
    let window = app.window;
    window
        .read_with(&app.cx, |ws, cx| {
            ws.question_view(cx).read(cx).field().read(cx).probe()
        })
        .ok()
        .flatten()
        .ok_or_else(|| anyhow::anyhow!("the question's field was not drawn"))
}
