//! The composer: the multi-line input and the send, steer and interrupt
//! controls under the transcript.
//!
//! What it offers follows the session's state ([`mode_for`]): a running turn
//! can be steered (where the agent can take input mid-turn) or interrupted, a
//! parked session is resumed by sending, and so is a stopped one that can
//! resume; a stopped one that cannot, a failed one and one waiting on an
//! approval cannot take input and say why (one waiting on an approval nobody
//! can answer also offers Interrupt, so the session is never left stuck).
//!
//! A message is never lost to a refusal: the text stays in the box, held
//! (read-only) while the daemon decides, and is cleared only when the daemon
//! accepts it. A refusal leaves the text for another try, with the daemon's
//! reason in the page's notice.
//!
//! Files can go with the message: dropped, pasted or picked into the tray
//! above the input (see `attachments.rs`). They are held and cleared with
//! the text.

mod attachments;
mod typeahead;

use std::collections::HashMap;

use fleet_client::FieldText;
use fleet_core::SessionId;
use fleet_core::model::SessionState;
use fleet_protocol::StopScope;
use gpui::{
    AppContext as _, Context, Entity, EventEmitter, IntoElement, ParentElement as _, Render,
    Styled as _, Subscription, Window, div, px,
};

use crate::bridge::Action;
use crate::state::AppState;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};
use crate::ui::{Button, ButtonSize, ButtonVariant, IconName, TextInput, TextInputEvent, space};
use crate::views::SessionControls;

pub use attachments::{AttachFiles, bind_keys as bind_attachment_keys};
use typeahead::TypeaheadView;
pub use typeahead::bind_keys as bind_typeahead_keys;

/// Most drafts kept for sessions the user switched away from.
const MAX_DRAFTS: usize = 32;
/// Most rows the input grows to before it scrolls.
const MAX_ROWS: usize = 8;

/// What the composer can do for a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Send starts a turn.
    Ready,
    /// The session is parked, or stopped and able to resume; sending resumes
    /// it and runs the message as the turn.
    Resume,
    /// A turn is running; send steers it, and it can be interrupted.
    Steer,
    /// A turn is running and the agent cannot take input mid-turn: the box
    /// takes a draft, Send waits for the turn to end (or an interrupt), and
    /// the reason is said. The daemon never queues a message, so neither
    /// does the app.
    Wait(&'static str),
    /// Nothing can be sent, and why.
    Blocked(&'static str),
    /// The session waits on an approval nobody can answer (the daemon has no
    /// request for it): nothing can be sent, and the way out is to interrupt
    /// (or stop) it.
    Orphaned(&'static str),
}

/// What the composer needs to know about a session besides its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Facts {
    /// The page has an approval card to answer (an async question does not
    /// count: the agent keeps working and the box stays usable).
    pub approval_pending: bool,
    /// Authentication is changing; drafts stay editable while sending waits.
    pub auth_switching: bool,
    /// A harness handoff edit is on its way to the daemon: a message sent
    /// now could arrive before it, so sending waits.
    pub handoff_settling: bool,
    /// A blocking question is shown in the composer's place: only the footer
    /// row (harness, model, effort, mode) stays, under the question card.
    pub asking: bool,
    /// The agent takes input into a running turn (`steer_mid_turn`). Unknown
    /// (the catalog has not loaded) counts as yes: the daemon decides, and a
    /// refusal keeps the text.
    pub steerable: bool,
    /// Why a stopped session cannot be resumed, if it cannot.
    pub resume_blocker: Option<&'static str>,
}

impl Facts {
    /// Nothing special: steerable, resumable, no approval waiting.
    pub const OPEN: Self = Self {
        approval_pending: false,
        auth_switching: false,
        handoff_settling: false,
        asking: false,
        steerable: true,
        resume_blocker: None,
    };
}

/// Whether the composer offers Interrupt: a turn to steer, wait out or get
/// past. Not while only an authentication switch or a handoff edit is on
/// its way and no turn runs: there is nothing to interrupt then.
const fn shows_interrupt(mode: Mode, state: &SessionState, facts: Facts) -> bool {
    let turn = matches!(
        state,
        SessionState::Running { .. } | SessionState::AwaitingApproval { .. }
    );
    matches!(mode, Mode::Steer | Mode::Wait(_) | Mode::Orphaned(_))
        && !facts.auth_switching
        && (turn || !facts.handoff_settling)
}

/// The composer's mode for a session in `state`.
#[must_use]
pub const fn mode_for(state: &SessionState, facts: Facts) -> Mode {
    if facts.auth_switching {
        return Mode::Wait("Changing authentication...");
    }
    if facts.handoff_settling {
        return Mode::Wait("Changing the harness...");
    }
    match state {
        SessionState::Idle => Mode::Ready,
        SessionState::Parked => Mode::Resume,
        SessionState::Running { .. } if facts.steerable => Mode::Steer,
        SessionState::Running { .. } => Mode::Wait(
            "This agent can't take a message mid-turn. Interrupt it, or send when it finishes",
        ),
        SessionState::Starting => Mode::Blocked("Starting the session"),
        SessionState::AwaitingApproval { .. } if facts.asking => {
            Mode::Blocked("Answer the question above to continue")
        }
        SessionState::AwaitingApproval { .. } if facts.approval_pending => {
            Mode::Blocked("Answer the approval above to continue")
        }
        SessionState::AwaitingApproval { .. } => {
            Mode::Orphaned("The approval can't be answered here. Interrupt the turn to go on")
        }
        SessionState::Stopped => match facts.resume_blocker {
            None => Mode::Resume,
            Some(why) => Mode::Blocked(why),
        },
        SessionState::Failed { .. } => Mode::Blocked(match facts.resume_blocker {
            None => "This session failed. Resume it to send a message",
            Some(_) => "This session failed. Start a new session to go on",
        }),
    }
}

/// Whether the input takes typing in `mode`: everything but a blocked session
/// (the input is disabled and says why).
const fn takes_input(mode: Mode) -> bool {
    !matches!(mode, Mode::Blocked(_) | Mode::Orphaned(_))
}

/// A draft kept for a session the user looked away from: its text, and the
/// selection's anchor and caret as byte offsets into it.
#[derive(Debug)]
struct Draft {
    text: String,
    anchor: usize,
    cursor: usize,
}

/// What the composer tells its owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComposerEvent {
    /// A message was sent: follow the tail.
    Sent,
}

/// The composer view.
#[derive(Debug)]
pub struct Composer {
    state: Entity<AppState>,
    input: Entity<TextInput>,
    /// The `/` and `$` list over the input (see `typeahead.rs`).
    typeahead: Entity<TypeaheadView>,
    session: Option<SessionId>,
    drafts: HashMap<SessionId, Draft>,
    /// The session a message was sent to and the daemon has not answered
    /// for: its text is still in the box, held until the answer.
    sending: Option<SessionId>,
    /// The footer's model and thinking-effort controls.
    controls: Entity<SessionControls>,
    /// The files the message will carry, per session (see `attachments.rs`).
    trays: attachments::Trays,
    _input_events: Subscription,
    _answers: Subscription,
}

impl EventEmitter<ComposerEvent> for Composer {}

impl Composer {
    /// A composer over `state`.
    pub fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let input = cx.new(|cx| TextInput::multi_line(MAX_ROWS, cx));
        let events = cx.subscribe(&input, |this, _, event: &TextInputEvent, cx| {
            if *event == TextInputEvent::Submit {
                this.send(cx);
            }
        });
        // The daemon's answers reach the app state; the composer listens for
        // the one it is waiting on.
        let answers = cx.observe(&state, |this, _, cx| this.settle_send(cx));
        let controls = cx.new(|cx| SessionControls::new(state.clone(), cx));
        let typeahead = cx.new(|_| TypeaheadView::new(state.clone(), input.clone()));
        Self {
            state,
            input,
            typeahead,
            session: None,
            drafts: HashMap::new(),
            sending: None,
            controls,
            trays: attachments::Trays::default(),
            _input_events: events,
            _answers: answers,
        }
    }

    /// The text input (the headless harness types into it).
    #[must_use]
    pub const fn input(&self) -> &Entity<TextInput> {
        &self.input
    }

    /// The footer's model and effort controls (the headless harness opens
    /// their menus).
    #[cfg(feature = "headless")]
    #[must_use]
    pub const fn controls(&self) -> &Entity<SessionControls> {
        &self.controls
    }

    /// The input's focus handle.
    #[must_use]
    pub fn focus_handle(&self, cx: &gpui::App) -> gpui::FocusHandle {
        use gpui::Focusable as _;
        self.input.focus_handle(cx)
    }

    fn current(&self, cx: &gpui::App) -> Option<(SessionId, SessionState, Facts)> {
        let s = self.state.read(cx);
        let slot = s.session.as_ref()?;
        let row = s.model.session(slot.id())?;
        let caps = s.harnesses.entry(&row.harness).map(|e| &e.caps);
        let approvals = slot.approvals();
        let facts = Facts {
            approval_pending: approvals.iter().any(crate::views::approval_blocks),
            auth_switching: s.session_endpoint_pending == Some(slot.id()),
            handoff_settling: s.handoffs_settling.contains(&slot.id()),
            asking: crate::views::pending_question(approvals)
                .is_some_and(crate::views::approval_blocks),
            steerable: caps.is_none_or(|c| c.steer_mid_turn),
            // A pending handoff opens the new harness: the old one need not
            // resume (the daemon skips that check for the person's send).
            resume_blocker: if row.pending_handoff().is_some() {
                None
            } else if !row.has_native {
                Some("Stopped before it began a conversation, so there is nothing to resume")
            } else if caps.is_some_and(|c| !c.resume) {
                Some("Stopped, and its agent cannot resume a conversation")
            } else {
                None
            },
        };
        Some((slot.id(), row.state.clone(), facts))
    }

    /// Swaps the draft when the open session changed: the text comes back with
    /// its selection where the user left it.
    fn follow_session(&mut self, now: Option<SessionId>, cx: &mut Context<'_, Self>) {
        if self.session == now {
            return;
        }
        if let Some(prev) = self.session {
            let input = self.input.read(cx);
            let text = input.text();
            if text.is_empty() {
                self.drafts.remove(&prev);
            } else {
                if self.drafts.len() >= MAX_DRAFTS {
                    self.drafts.clear();
                }
                let (anchor, cursor) = input.anchor_and_cursor();
                let text = text.to_owned();
                self.drafts.insert(
                    prev,
                    Draft {
                        text,
                        anchor,
                        cursor,
                    },
                );
            }
        }
        let draft = now.and_then(|id| self.drafts.remove(&id));
        self.input.update(cx, |input, cx| match draft {
            Some(draft) => {
                input.set_text(&draft.text, cx);
                input.select_between(draft.anchor, draft.cursor, cx);
            }
            None => input.clear(cx),
        });
        self.trays.switch(self.session, now);
        self.session = now;
    }

    /// The composer's mode for the open session.
    fn mode(&self, cx: &gpui::App) -> Mode {
        self.current(cx)
            .map_or(Mode::Blocked("No session"), |(_, s, f)| mode_for(&s, f))
    }

    /// Whether the input takes typing for `session` now: it is the open
    /// session, the input is on screen (a question card stands in its place
    /// when one blocks) and enabled (not blocked, no message held in flight).
    #[must_use]
    pub fn takes_text(&self, session: SessionId, cx: &gpui::App) -> bool {
        self.current(cx).is_some_and(|(id, state, facts)| {
            id == session
                && !facts.asking
                && self.sending != Some(id)
                && takes_input(mode_for(&state, facts))
        })
    }

    /// The open session's tray: the names, and why something was left out
    /// (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn tray_summary(&self) -> (Vec<String>, Option<String>) {
        let tray = &self.trays.current;
        (
            tray.items().iter().map(|i| i.name.to_string()).collect(),
            tray.error().map(str::to_owned),
        )
    }

    /// Sends the text. It stays in the box, held, until the daemon answers:
    /// [`Composer::settle_send`] clears it for an acceptance and leaves it for
    /// a refusal.
    fn send(&mut self, cx: &mut Context<'_, Self>) {
        let Some((session, state, facts)) = self.current(cx) else {
            return;
        };
        let mode = mode_for(&state, facts);
        let text = self.input.read(cx).text().trim().to_owned();
        let attachments = self.trays.current.items().to_vec();
        if (text.is_empty() && attachments.is_empty())
            || self.sending.is_some()
            || matches!(mode, Mode::Blocked(_) | Mode::Orphaned(_) | Mode::Wait(_))
        {
            return;
        }
        let action = if mode == Mode::Steer {
            Action::Steer {
                session,
                text,
                attachments,
            }
        } else {
            Action::SendTurn {
                session,
                text,
                attachments,
            }
        };
        self.sending = Some(session);
        self.state.update(cx, |s, cx| s.act(action, cx));
        cx.notify();
    }

    /// Applies the daemon's answer to the message in flight, if that is what
    /// the app state just received.
    fn settle_send(&mut self, cx: &mut Context<'_, Self>) {
        let Some(session) = self.sending else {
            return;
        };
        let Some(accepted) = self
            .state
            .update(cx, |s, _| s.take_message_outcome(session))
        else {
            return;
        };
        self.sending = None;
        if accepted {
            self.trays.sent(self.session, session);
        }
        match FieldText::after(accepted, session, self.session) {
            FieldText::Clear => {
                self.input.update(cx, TextInput::clear);
                cx.emit(ComposerEvent::Sent);
            }
            FieldText::DropDraft => drop(self.drafts.remove(&session)),
            FieldText::Keep => {}
        }
        // A refusal leaves the text where it was; the page shows the reason.
        cx.notify();
    }

    fn interrupt(&mut self, cx: &mut Context<'_, Self>) {
        if let Some((session, ..)) = self.current(cx) {
            self.state.update(cx, |s, cx| {
                s.act(
                    Action::Interrupt {
                        session,
                        scope: StopScope::Session,
                    },
                    cx,
                );
            });
        }
    }
}

impl Render for Composer {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let current = self.current(cx);
        self.follow_session(current.as_ref().map(|c| c.0), cx);
        let mode = current
            .as_ref()
            .map_or(Mode::Blocked("No session"), |(_, s, f)| mode_for(s, *f));
        let placeholder = match mode {
            Mode::Ready => "Message the agent",
            Mode::Resume => "Send a message to resume this session",
            Mode::Steer => "Steer the running turn",
            Mode::Wait(why) | Mode::Blocked(why) | Mode::Orphaned(why) => why,
        };
        let disabled = !takes_input(mode);
        // The text of a message in flight stays in the box, read-only.
        let held = self.sending.is_some() && self.sending == self.session;
        self.input.update(cx, |input, cx| {
            input.set_placeholder(placeholder, cx);
            input.set_disabled(disabled || held, cx);
        });
        let empty = self.input.read(cx).is_empty() && self.trays.current.is_empty();
        // One message is in flight at a time, whichever session it went to.
        let can_send =
            !disabled && self.sending.is_none() && !empty && !matches!(mode, Mode::Wait(_));
        let caps = self.attach_caps(mode, cx);
        let caps = attachments::AttachCaps {
            blocked: caps
                .blocked
                .or(held.then_some("Wait until the message is sent")),
            ..caps
        };
        let tray = self.tray_view(caps, held, cx);
        let attach = Self::attach_button(caps, cx);
        let drop_layer = self.drop_layer(cx);
        let mut buttons = div()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::INLINE));
        if current
            .as_ref()
            .is_some_and(|(_, state, facts)| shows_interrupt(mode, state, *facts))
        {
            buttons = buttons.child(
                Button::new("interrupt", "Interrupt")
                    .icon(IconName::Square)
                    .variant(ButtonVariant::Secondary)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| this.interrupt(cx))),
            );
        }
        buttons = buttons.child(
            Button::icon_only("send", IconName::ArrowUp)
                .variant(ButtonVariant::Primary)
                .size(ButtonSize::Md)
                .disabled(!can_send)
                .on_click(cx.listener(|this, _, _, cx| this.send(cx))),
        );

        let footer = div()
            .w_full()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(space::INLINE))
            .child(
                div()
                    .min_w_0()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::TIGHT))
                    .child(attach)
                    .child(self.controls.clone()),
            )
            .child(buttons);
        if current.as_ref().is_some_and(|c| c.2.asking) {
            // The question card stands in the box's place: the footer row
            // stays, on the page surface, aligned with the card's content.
            return div()
                .w_full()
                .px(px(space::ITEM))
                .type_s()
                .text_color(t.fg_primary)
                .child(footer)
                .into_any_element();
        }
        let root = typeahead::attach(div(), &self.typeahead);
        Self::wire_attachments(root, cx)
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::INLINE))
            .p(px(space::ITEM))
            .rounded(px(radius::LG))
            .hairline(hw)
            .border_color(t.line_secondary)
            .bg(t.bg_tertiary)
            .type_s()
            .text_color(t.fg_primary)
            // Out of flow: the `/` list floats above the box.
            .child(self.typeahead.clone())
            .children(tray)
            .child(div().w_full().min_h(px(20.)).child(self.input.clone()))
            .child(footer)
            .children(drop_layer)
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::TurnId;

    use super::*;

    #[test]
    fn the_mode_follows_the_session_state() {
        let turn = TurnId::new();
        let open = Facts::OPEN;
        assert_eq!(mode_for(&SessionState::Idle, open), Mode::Ready);
        assert_eq!(mode_for(&SessionState::Parked, open), Mode::Resume);
        assert_eq!(mode_for(&SessionState::Running { turn }, open), Mode::Steer);
        // A stopped session that can resume takes a message: it resumes it.
        assert_eq!(mode_for(&SessionState::Stopped, open), Mode::Resume);
        for blocked in [
            SessionState::Starting,
            SessionState::Failed { reason: "x".into() },
        ] {
            assert!(
                matches!(mode_for(&blocked, open), Mode::Blocked(_)),
                "{blocked:?}"
            );
        }
        // Waiting on an approval that is on the page: answer it there.
        let answerable = Facts {
            approval_pending: true,
            ..open
        };
        assert!(matches!(
            mode_for(&SessionState::AwaitingApproval { turn }, answerable),
            Mode::Blocked(_)
        ));
    }

    #[test]
    fn session_auth_switch_keeps_a_draft_editable_but_waits_to_send() {
        let mode = mode_for(
            &SessionState::Idle,
            Facts {
                auth_switching: true,
                ..Facts::OPEN
            },
        );
        assert!(matches!(mode, Mode::Wait("Changing authentication...")));
        assert!(takes_input(mode));
    }

    #[test]
    fn a_stopped_session_that_cannot_resume_is_blocked_with_the_reason() {
        let facts = Facts {
            resume_blocker: Some("no conversation"),
            ..Facts::OPEN
        };
        assert_eq!(
            mode_for(&SessionState::Stopped, facts),
            Mode::Blocked("no conversation")
        );
        let failed = SessionState::Failed { reason: "x".into() };
        let mode = mode_for(&failed, facts);
        assert!(matches!(mode, Mode::Blocked(why) if why.contains("Start a new session")));
        // The blocker is about an ended session only.
        assert_eq!(mode_for(&SessionState::Parked, facts), Mode::Resume);
    }

    #[test]
    fn a_running_turn_that_cannot_be_steered_takes_a_draft_and_waits() {
        let turn = TurnId::new();
        let facts = Facts {
            steerable: false,
            ..Facts::OPEN
        };
        assert!(matches!(
            mode_for(&SessionState::Running { turn }, facts),
            Mode::Wait(_)
        ));
    }

    #[test]
    fn an_approval_nobody_can_answer_offers_the_way_out_not_a_dead_box() {
        let turn = TurnId::new();
        let state = SessionState::AwaitingApproval { turn };
        // The daemon listed no request for it: the composer is shut, but it
        // says to interrupt (and the page shows the Interrupt button), which
        // is not what a request on the page gets.
        let orphaned = mode_for(&state, Facts::OPEN);
        assert!(matches!(orphaned, Mode::Orphaned(why) if why.contains("Interrupt")));
        let answerable = mode_for(
            &state,
            Facts {
                approval_pending: true,
                ..Facts::OPEN
            },
        );
        assert!(matches!(answerable, Mode::Blocked(_)));
        assert_ne!(orphaned, answerable);
    }
}
