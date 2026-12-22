//! The question card's state: the questions an agent asked (a pending
//! approval whose subject is `Questions`), stepped through one at a time with
//! a draft per question, answered with `Decision::Answers`.
//!
//! - **Blocking** questions (the turn waits: Claude's `AskUserQuestion`,
//!   Codex's `requestUserInput`) take the composer's place: the composer
//!   keeps only its footer row under the card.
//! - **Async** questions (a Codex message that asks while the agent keeps
//!   working) sit above the composer, which stays usable; the answer reaches
//!   the agent as a message, and closing the card sends nothing.
//!
//! One question at a time, with "2 of 5", Back and Next: a stepper rather
//! than a stacked form, because the card stands where the composer stood and
//! must stay short enough to keep the transcript in view whatever the agent
//! asks (fleet sets no cap on questions or options), and because the number
//! keys then always mean the options in view. Each question keeps its draft
//! (picks and typed text) until the whole set is submitted, so Back loses
//! nothing.
//!
//! Keys, while the options have the keyboard (they take it when a blocking
//! question arrives, and on a click): `1`-`9` pick, `up`/`down` move, `enter`
//! and `space` pick the one moved to. The text field is outside that key
//! context, so digits typed there stay text.
//!
//! A blocking question that arrives while the person is typing in the
//! composer (it has the keyboard, or holds unsent text) does not take the
//! keyboard into its options: "...version 1" would pick option 1, and may
//! submit. The card's surface gets it instead, where no key picks anything;
//! `tab` or a click moves into the options.
//!
//! The typed answer keeps the composer's keys: Enter takes the answer and moves
//! on (or submits on the last question), Shift+Enter adds a line, and
//! Cmd/Ctrl+Enter submits. A free answer (a choice's "Or type your own answer",
//! a multi-line text question) grows to six lines and then scrolls; a secret, a
//! single-line text, a number or a date stays one line.

use std::sync::Arc;

use fleet_core::event::{ApprovalRequest, Decision};
use fleet_core::question::{self, Answer, Question, QuestionInput, Reply, Unanswered};
use fleet_core::{RequestId, SessionId};
use gpui::{
    AnyElement, App, AppContext as _, Context, Entity, FocusHandle, Focusable as _,
    InteractiveElement as _, IntoElement, KeyBinding, ParentElement as _, Render, SharedString,
    Styled as _, Subscription, Window, actions, div,
};

use crate::bridge::Action;
use crate::state::AppState;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, CodeBlock, QuestionCard, QuestionField, QuestionOptionRow,
    TextInput, TextInputEvent, question_options, question_preview,
};

actions!(
    question_card,
    [
        Pick1,
        Pick2,
        Pick3,
        Pick4,
        Pick5,
        Pick6,
        Pick7,
        Pick8,
        Pick9,
        NextOption,
        PrevOption,
        PickFocused,
        EnterOptions
    ]
);

/// Key context of the card's surface (where the keyboard waits when the
/// card arrived while the person was typing).
const CARD_CONTEXT: &str = "QuestionCard";

/// Key context of a question's options (the card's keyboard target).
pub const QUESTION_CONTEXT: &str = "QuestionOptions";

/// The most rows the typed answer grows to before it scrolls.
const FIELD_MAX_ROWS: usize = 6;

/// Registers the card's key bindings.
pub fn bind_keys(cx: &mut App) {
    let c = Some(QUESTION_CONTEXT);
    cx.bind_keys([
        KeyBinding::new("1", Pick1, c),
        KeyBinding::new("2", Pick2, c),
        KeyBinding::new("3", Pick3, c),
        KeyBinding::new("4", Pick4, c),
        KeyBinding::new("5", Pick5, c),
        KeyBinding::new("6", Pick6, c),
        KeyBinding::new("7", Pick7, c),
        KeyBinding::new("8", Pick8, c),
        KeyBinding::new("9", Pick9, c),
        KeyBinding::new("down", NextOption, c),
        KeyBinding::new("up", PrevOption, c),
        KeyBinding::new("enter", PickFocused, c),
        KeyBinding::new("space", PickFocused, c),
        KeyBinding::new("tab", EnterOptions, Some(CARD_CONTEXT)),
    ]);
}

/// The questions a session page shows: the first blocking set, else the
/// first async one.
#[must_use]
pub fn pending_question(approvals: &[ApprovalRequest]) -> Option<&ApprovalRequest> {
    approvals
        .iter()
        .find(|r| r.subject.questions().is_some_and(|(d, _)| d.is_blocking()))
        .or_else(|| approvals.iter().find(|r| r.subject.questions().is_some()))
}

/// Whether `request` holds the turn (anything but an async question or a
/// proposed plan).
#[must_use]
pub const fn blocks(request: &ApprovalRequest) -> bool {
    request.subject.blocks_turn()
}

/// What the person has given one question so far.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Draft {
    /// Picked options, by index.
    chosen: Vec<usize>,
    /// Typed text (the field's, saved when the step changes).
    text: String,
    /// Skipped on purpose.
    skipped: bool,
}

impl Draft {
    fn reply(&self, q: &Question) -> Reply {
        let text = self.text.trim();
        let text = (q.takes_text() && !text.is_empty()).then(|| text.to_owned());
        let chosen: Vec<String> = q
            .options()
            .iter()
            .enumerate()
            .filter(|(i, _)| self.chosen.contains(i))
            .map(|(_, o)| o.label.clone())
            .collect();
        if self.skipped || (chosen.is_empty() && text.is_none()) {
            Reply::skipped()
        } else {
            Reply::Given {
                chosen,
                text,
                notes: None,
            }
        }
    }
}

/// The answers the drafts make, one per question.
fn answers_of(questions: &[Question], drafts: &[Draft]) -> Vec<Answer> {
    questions
        .iter()
        .zip(drafts)
        .map(|(q, d)| Answer {
            question: q.id.clone(),
            reply: d.reply(q),
        })
        .collect()
}

/// The placeholder of a question's field.
fn placeholder(q: &Question) -> &'static str {
    match (&q.input, q.secret) {
        (_, true) => "Type the secret (it is not shown)",
        (QuestionInput::Choice { .. }, false) => "Or type your own answer",
        (QuestionInput::Number, false) => "Type a number",
        (QuestionInput::Date, false) => "Type a date",
        _ => "Type your answer",
    }
}

/// Whether a question's typed answer may run to several lines: a choice's own
/// answer and a text question that allows it. A secret is always one line, and
/// so are a single-line text, a number and a date.
fn spans_lines(q: &Question) -> bool {
    let lines = match &q.input {
        QuestionInput::Choice { .. } => true,
        QuestionInput::Text { multiline } => *multiline,
        _ => false,
    };
    lines && !q.secret
}

/// The question card view. See the module docs.
pub struct QuestionView {
    state: Entity<AppState>,
    /// The composer's input: a card that arrives while it is in use does not
    /// take the keyboard into its options.
    composer: Entity<TextInput>,
    /// The options' keyboard target.
    focus: FocusHandle,
    /// The card surface's keyboard target (no key picks anything there).
    card_focus: FocusHandle,
    /// The request on screen, copied once when it arrives (a request never
    /// changes), so a frame shares it instead of copying it.
    shown: Option<Arc<ApprovalRequest>>,
    text: Entity<TextInput>,
    /// The request the drafts belong to.
    request: Option<RequestId>,
    step: usize,
    drafts: Vec<Draft>,
    /// The active option, shared by pointer and keyboard: its highlight and
    /// preview always move together. Leaving a row keeps the last active one.
    cursor: Option<usize>,
    /// The step changed: the next frame gives the keyboard to its options
    /// (or its field, for a question without options).
    refocus: bool,
    _subs: Vec<Subscription>,
}

impl std::fmt::Debug for QuestionView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuestionView")
            .field("request", &self.request)
            .field("step", &self.step)
            .finish_non_exhaustive()
    }
}

impl QuestionView {
    /// A card over `state`, beside the composer whose input is `composer`.
    pub fn new(
        state: Entity<AppState>,
        composer: Entity<TextInput>,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let text = cx.new(|cx| TextInput::multi_line(FIELD_MAX_ROWS, cx));
        let subs = vec![
            cx.subscribe(&text, |this, _, event: &TextInputEvent, cx| match event {
                TextInputEvent::Submit => this.commit_step(cx),
                // The primary's state follows what is typed.
                TextInputEvent::Changed => cx.notify(),
                TextInputEvent::Cancel => {}
            }),
            cx.observe(&state, |_, _, cx| cx.notify()),
        ];
        Self {
            state,
            composer,
            focus: cx.focus_handle(),
            card_focus: cx.focus_handle(),
            shown: None,
            text,
            request: None,
            step: 0,
            drafts: Vec::new(),
            cursor: None,
            refocus: false,
            _subs: subs,
        }
    }

    /// The open session's question set, and whether its answer is on its way.
    fn current(&mut self, cx: &App) -> Option<(SessionId, Arc<ApprovalRequest>, bool)> {
        let s = self.state.read(cx);
        let slot = s.session.as_ref()?;
        let request = pending_question(slot.approvals())?;
        let busy = slot.answering() == Some(request.id);
        let shown = match &self.shown {
            Some(shown) if shown.id == request.id => Arc::clone(shown),
            _ => {
                let shown = Arc::new(request.clone());
                self.shown = Some(Arc::clone(&shown));
                shown
            }
        };
        Some((slot.id(), shown, busy))
    }

    /// Whether the person is typing a message: the composer has the keyboard
    /// or holds unsent text.
    fn composer_in_use(&self, window: &Window, cx: &App) -> bool {
        self.composer.focus_handle(cx).is_focused(window)
            || !self.composer.read(cx).text().trim().is_empty()
    }

    /// Gives the keyboard to the step's options, or its field when it has
    /// none.
    fn focus_step(&self, request: &ApprovalRequest, window: &mut Window, cx: &mut App) {
        let has_options = Self::questions(request)
            .get(self.step)
            .is_some_and(|q| !q.options().is_empty());
        if has_options {
            window.focus(&self.focus, cx);
        } else {
            let focus = self.text.focus_handle(cx);
            window.focus(&focus, cx);
        }
    }

    /// Whether the card's surface holds the keyboard, waiting for `tab`
    /// (the headless checks).
    #[must_use]
    pub fn surface_focused(&self, window: &Window) -> bool {
        self.card_focus.is_focused(window)
    }

    /// The questions of `request` (empty when it has none).
    fn questions(request: &ApprovalRequest) -> &[Question] {
        request.subject.questions().map_or(&[], |(_, q)| q)
    }

    /// Starts over for a new request; returns whether it was new.
    fn sync(&mut self, request: &ApprovalRequest, cx: &mut Context<'_, Self>) -> bool {
        if self.request == Some(request.id) {
            return false;
        }
        self.request = Some(request.id);
        self.drafts = vec![Draft::default(); Self::questions(request).len()];
        self.step = 0;
        self.cursor = None;
        self.load_step(request, cx);
        true
    }

    /// Puts the step's draft text in the field, masked for a secret.
    fn load_step(&self, request: &ApprovalRequest, cx: &mut Context<'_, Self>) {
        let Some(q) = Self::questions(request).get(self.step) else {
            return;
        };
        let draft = self.drafts.get(self.step).map_or("", |d| d.text.as_str());
        let (secret, hint) = (q.secret, placeholder(q));
        let draft = draft.to_owned();
        let one_line = !spans_lines(q);
        self.text.update(cx, |input, cx| {
            input.set_masked(secret, cx);
            input.set_one_line(one_line, cx);
            input.set_placeholder(hint, cx);
            input.set_text(&draft, cx);
        });
    }

    fn save_text(&mut self, cx: &App) {
        let text = self.text.read(cx).text().to_owned();
        if let Some(d) = self.drafts.get_mut(self.step) {
            d.text = text;
        }
    }

    /// The open request, if it is still the one the drafts are for and its
    /// answer is not on its way.
    fn open(&mut self, cx: &App) -> Option<(SessionId, Arc<ApprovalRequest>)> {
        let (session, request, answering) = self.current(cx)?;
        (Some(request.id) == self.request && !answering).then_some((session, request))
    }

    /// Picks option `ix` of the question in view: a single pick moves on (or
    /// submits on the last question); a multi-select pick toggles.
    fn pick(&mut self, ix: usize, window: &mut Window, cx: &mut Context<'_, Self>) {
        let Some((_, request)) = self.open(cx) else {
            return;
        };
        let Some(q) = Self::questions(&request).get(self.step) else {
            return;
        };
        if ix >= q.options().len() {
            return;
        }
        self.cursor = Some(ix);
        window.focus(&self.focus, cx);
        let multi = q.multi_select();
        let Some(d) = self.drafts.get_mut(self.step) else {
            return;
        };
        d.skipped = false;
        if multi {
            if let Some(at) = d.chosen.iter().position(|&c| c == ix) {
                d.chosen.remove(at);
            } else {
                d.chosen.push(ix);
            }
            cx.notify();
        } else {
            // A pick replaces anything typed.
            d.chosen = vec![ix];
            d.text.clear();
            self.text.update(cx, TextInput::clear);
            self.advance(&request, cx);
        }
    }

    /// Takes what the field holds as the step's answer (for a single pick it
    /// replaces the pick) and moves on.
    pub(crate) fn commit_step(&mut self, cx: &mut Context<'_, Self>) {
        let Some((_, request)) = self.open(cx) else {
            return;
        };
        let Some(q) = Self::questions(&request).get(self.step) else {
            return;
        };
        let multi = q.multi_select();
        let required = q.required;
        self.save_text(cx);
        let Some(d) = self.drafts.get_mut(self.step) else {
            return;
        };
        let typed = !d.text.trim().is_empty();
        if typed && !multi {
            d.chosen.clear();
        }
        if required && !typed && d.chosen.is_empty() {
            return;
        }
        d.skipped = false;
        self.advance(&request, cx);
    }

    pub(crate) fn skip(&mut self, cx: &mut Context<'_, Self>) {
        let Some((_, request)) = self.open(cx) else {
            return;
        };
        if Self::questions(&request)
            .get(self.step)
            .is_none_or(|q| q.required)
        {
            return;
        }
        if let Some(d) = self.drafts.get_mut(self.step) {
            *d = Draft {
                skipped: true,
                ..Draft::default()
            };
        }
        self.text.update(cx, TextInput::clear);
        self.advance(&request, cx);
    }

    pub(crate) fn back(&mut self, cx: &mut Context<'_, Self>) {
        let Some((_, request)) = self.open(cx) else {
            return;
        };
        if self.step == 0 {
            return;
        }
        self.save_text(cx);
        self.step -= 1;
        self.cursor = None;
        self.refocus = true;
        self.load_step(&request, cx);
        cx.notify();
    }

    /// The next question, or the answers on the last one.
    fn advance(&mut self, request: &ApprovalRequest, cx: &mut Context<'_, Self>) {
        self.save_text(cx);
        if self.step + 1 < self.drafts.len() {
            self.step += 1;
            self.cursor = None;
            self.refocus = true;
            self.load_step(request, cx);
            cx.notify();
        } else {
            let answers = answers_of(Self::questions(request), &self.drafts);
            self.send(Decision::Answers { answers }, cx);
        }
    }

    /// Closes the card without answering.
    pub(crate) fn dismiss(&mut self, cx: &mut Context<'_, Self>) {
        let Some((_, request)) = self.open(cx) else {
            return;
        };
        let answers = question::unanswered(Self::questions(&request), Unanswered::Dismissed);
        self.send(Decision::Answers { answers }, cx);
    }

    /// Sends the decision. The card stays (marked as sending) until the
    /// daemon confirms; a refusal brings it back with the drafts as they were.
    fn send(&mut self, decision: Decision, cx: &mut Context<'_, Self>) {
        let Some((session, request)) = self.open(cx) else {
            return;
        };
        let request = request.id;
        self.state.update(cx, |s, cx| {
            let accepted = s
                .session
                .as_mut()
                .is_some_and(|slot| slot.begin_answer(request));
            if accepted {
                s.act(
                    Action::RespondApproval {
                        unanswered_only: false,
                        session,
                        request,
                        decision,
                    },
                    cx,
                );
                cx.notify();
            }
        });
    }

    fn move_cursor(&mut self, down: bool, cx: &mut Context<'_, Self>) {
        let Some((_, request)) = self.open(cx) else {
            return;
        };
        let count = Self::questions(&request)
            .get(self.step)
            .map_or(0, |q| q.options().len());
        if count == 0 {
            return;
        }
        self.cursor = Some(match (self.cursor, down) {
            (None, true) => 0,
            (None, false) => count - 1,
            (Some(c), true) => (c + 1) % count,
            (Some(c), false) => (c + count - 1) % count,
        });
        cx.notify();
    }

    /// The options of the question in view, as the keyboard target.
    fn options(
        &self,
        q: &Question,
        draft: &Draft,
        busy: bool,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let multi = q.multi_select();
        let rows: Vec<AnyElement> = q
            .options()
            .iter()
            .enumerate()
            .map(|(i, o)| {
                QuestionOptionRow::new(("question-option", i), i + 1, o.label.clone())
                    .description(o.description.clone())
                    .selected(draft.chosen.contains(&i))
                    .focused(self.cursor == Some(i))
                    .multi(multi)
                    .disabled(busy)
                    .on_click(cx.listener(move |this, _, window, cx| this.pick(i, window, cx)))
                    .on_hover(cx.listener(move |this, over: &bool, _, cx| {
                        // Do not restore a different preview on mouse-out:
                        // one active row owns both the highlight and preview.
                        if *over && this.cursor != Some(i) {
                            this.cursor = Some(i);
                            cx.notify();
                        }
                    }))
                    .into_any_element()
            })
            .collect();
        macro_rules! pick {
            ($d:expr, $action:ty, $ix:expr) => {
                $d.on_action(
                    cx.listener(|this, _: &$action, window, cx| this.pick($ix, window, cx)),
                )
            };
        }
        let d = div()
            .w_full()
            .key_context(QUESTION_CONTEXT)
            .track_focus(&self.focus);
        let d = pick!(d, Pick1, 0);
        let d = pick!(d, Pick2, 1);
        let d = pick!(d, Pick3, 2);
        let d = pick!(d, Pick4, 3);
        let d = pick!(d, Pick5, 4);
        let d = pick!(d, Pick6, 5);
        let d = pick!(d, Pick7, 6);
        let d = pick!(d, Pick8, 7);
        let d = pick!(d, Pick9, 8);
        d.on_action(cx.listener(|this, _: &NextOption, _, cx| this.move_cursor(true, cx)))
            .on_action(cx.listener(|this, _: &PrevOption, _, cx| this.move_cursor(false, cx)))
            .on_action(cx.listener(|this, _: &PickFocused, window, cx| {
                if let Some(c) = this.cursor {
                    this.pick(c, window, cx);
                }
            }))
            .child(question_options("question-options", rows))
            .into_any_element()
    }

    /// Whether the card's options have the keyboard (the headless checks).
    #[must_use]
    pub fn options_focused(&self, window: &Window) -> bool {
        self.focus.is_focused(window)
    }

    /// The field (the headless checks type into it).
    #[must_use]
    pub const fn field(&self) -> &Entity<TextInput> {
        &self.text
    }
}

impl Render for QuestionView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let Some((_, request, busy)) = self.current(cx) else {
            self.request = None;
            self.shown = None;
            return div().into_any_element();
        };
        let Some((delivery, questions)) = request.subject.questions() else {
            return div().into_any_element();
        };
        // A blocking question takes the keyboard (the composer is gone); an
        // async one leaves it where the person is typing until they step
        // through the card.
        let fresh = self.sync(&request, cx);
        let count = questions.len();
        let Some(q) = questions.get(self.step) else {
            return div().into_any_element();
        };
        if std::mem::take(&mut self.refocus) {
            self.focus_step(&request, window, cx);
        } else if fresh && delivery.is_blocking() {
            if self.composer_in_use(window, cx) {
                window.focus(&self.card_focus, cx);
            } else {
                self.focus_step(&request, window, cx);
            }
        }
        let draft = self.drafts.get(self.step).cloned().unwrap_or_default();
        let last = self.step + 1 == count;
        let multi = q.multi_select();
        let has_options = !q.options().is_empty();
        let typed = !self.text.read(cx).text().trim().is_empty();
        let empty = draft.chosen.is_empty() && !typed;

        let mut card = QuestionCard::new(SharedString::from(q.prompt.clone()))
            .header(SharedString::from(q.header.to_string()))
            .optional(!q.required)
            .on_close(cx.listener(|this, _, _, cx| this.dismiss(cx)));
        if count > 1 {
            card = card.progress(self.step + 1, count);
        }
        if busy {
            card = card.note("Sending your answer…");
        } else if !delivery.is_blocking() {
            card = card.note("The agent keeps working; your answer is sent as a message from you.");
        }
        if has_options {
            card = card.child(self.options(q, &draft, busy, cx));
            // Reserve the same bounded slot even for an active option without
            // a preview. The card is bottom-anchored: changing its height on
            // hover would move rows under the pointer and retrigger hover.
            if q.options().iter().any(|o| o.preview.is_some()) {
                let preview = self
                    .cursor
                    .and_then(|i| q.options().get(i))
                    .and_then(|o| o.preview.clone());
                card = card.child(question_preview(
                    "question-preview",
                    preview.map(|p| CodeBlock::new(SharedString::from(p))),
                ));
            }
        }
        let skip = (!q.required).then(|| {
            Button::new("question-skip", "Skip")
                .variant(ButtonVariant::Secondary)
                .size(ButtonSize::Compact)
                .disabled(busy)
                .on_click(cx.listener(|this, _, _, cx| this.skip(cx)))
        });
        let mut skip = skip;
        if q.takes_text() {
            let mut field = QuestionField::new(self.text.clone());
            if let Some(skip) = skip.take() {
                field = field.trailing(skip);
            }
            card = card.child(field);
        }
        if count > 1 && self.step > 0 {
            card = card.action(
                Button::new("question-back", "Back")
                    .variant(ButtonVariant::Secondary)
                    .size(ButtonSize::Compact)
                    .disabled(busy)
                    .on_click(cx.listener(|this, _, _, cx| this.back(cx))),
            );
        }
        if let Some(skip) = skip {
            card = card.action(skip);
        }
        // A single pick answers on click (or moves on); a primary is needed
        // to finish a multi-select, a typed answer, or to step forward.
        if multi || !has_options || count > 1 {
            let label = if last { "Submit" } else { "Next" };
            // The page's one primary: the card's while it stands in the
            // composer's place, the composer's send while that is live.
            let variant = if delivery.is_blocking() {
                ButtonVariant::Primary
            } else {
                ButtonVariant::Secondary
            };
            card = card.action(
                Button::new("question-next", label)
                    .variant(variant)
                    .size(ButtonSize::Compact)
                    .disabled(busy || (q.required && empty))
                    .on_click(cx.listener(|this, _, _, cx| this.commit_step(cx))),
            );
        }
        let entered = Arc::clone(&request);
        let clicked = Arc::clone(&request);
        div()
            .w_full()
            .key_context(CARD_CONTEXT)
            .track_focus(&self.card_focus)
            .on_action(cx.listener(move |this, _: &EnterOptions, window, cx| {
                this.focus_step(&entered, window, cx);
            }))
            // A click on the card (not on an option, which picks it) takes the
            // keyboard into its options.
            .on_mouse_down(
                gpui::MouseButton::Left,
                cx.listener(move |this, _, window, cx| {
                    if this.card_focus.is_focused(window) {
                        this.focus_step(&clicked, window, cx);
                    }
                }),
            )
            .child(card)
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::question::{QuestionDelivery, QuestionOption};
    use fleet_core::{RequestId, TurnId};

    use super::*;

    fn choice(id: &str, multi: bool) -> Question {
        Question {
            id: id.into(),
            header: "".into(),
            prompt: format!("{id}?"),
            input: QuestionInput::Choice {
                options: vec![QuestionOption::new("A"), QuestionOption::new("B")],
                multi_select: multi,
                other: true,
            },
            required: false,
            secret: false,
            placeholder: None,
        }
    }

    fn request(delivery: QuestionDelivery) -> ApprovalRequest {
        ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: None,
            subject: fleet_core::event::ApprovalSubject::Questions {
                delivery,
                questions: vec![choice("q", false)],
            },
            options: Vec::new(),
        }
    }

    #[test]
    fn drafts_make_one_answer_per_question() {
        let qs = [
            choice("one", false),
            choice("many", true),
            choice("none", false),
        ];
        let drafts = [
            Draft {
                chosen: vec![1],
                ..Draft::default()
            },
            Draft {
                chosen: vec![1, 0],
                text: "  also C ".into(),
                skipped: false,
            },
            Draft::default(),
        ];
        let answers = answers_of(&qs, &drafts);
        assert_eq!(answers[0].reply, Reply::chosen(vec!["B".into()]));
        assert_eq!(
            answers[1].reply,
            Reply::Given {
                chosen: vec!["A".into(), "B".into()],
                text: Some("also C".into()),
                notes: None
            }
        );
        assert_eq!(answers[2].reply, Reply::skipped());
        // A question vetted by the daemon accepts what the drafts make.
        assert!(question::vet(&qs, answers).is_ok());
    }

    #[test]
    fn a_blocking_set_is_shown_before_an_async_one_and_only_it_blocks() {
        let early_async = request(QuestionDelivery::Async);
        let blocking = request(QuestionDelivery::Blocking);
        let list = [early_async.clone(), blocking.clone()];
        assert_eq!(pending_question(&list).map(|r| r.id), Some(blocking.id));
        assert_eq!(
            pending_question(std::slice::from_ref(&early_async)).map(|r| r.id),
            Some(early_async.id)
        );
        assert!(blocks(&blocking) && !blocks(&early_async));
    }

    #[test]
    fn a_typed_answer_keeps_its_line_breaks_and_drops_its_ends() {
        let q = choice("q", false);
        let draft = Draft {
            text: "  first line\nsecond line \n".into(),
            ..Draft::default()
        };
        assert_eq!(
            draft.reply(&q),
            Reply::Given {
                chosen: Vec::new(),
                text: Some("first line\nsecond line".into()),
                notes: None,
            }
        );
    }

    #[test]
    fn only_a_free_answer_may_run_to_several_lines() {
        let question = |input, secret| Question {
            id: "q".into(),
            header: "".into(),
            prompt: "q?".into(),
            input,
            required: false,
            secret,
            placeholder: None,
        };
        let other = || QuestionInput::Choice {
            options: vec![QuestionOption::new("A")],
            multi_select: false,
            other: true,
        };
        let cases = [
            (question(other(), false), true, "a choice's own answer"),
            (
                question(QuestionInput::Text { multiline: true }, false),
                true,
                "a text that may span lines",
            ),
            (
                question(QuestionInput::Text { multiline: false }, false),
                false,
                "a line of text",
            ),
            (question(QuestionInput::Number, false), false, "a number"),
            (question(QuestionInput::Date, false), false, "a date"),
            (
                question(QuestionInput::Text { multiline: true }, true),
                false,
                "a secret",
            ),
        ];
        for (q, lines, what) in cases {
            assert_eq!(spans_lines(&q), lines, "{what}");
        }
    }
}
