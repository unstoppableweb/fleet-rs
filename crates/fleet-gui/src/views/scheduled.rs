//! Scheduled sends in the app: the Scheduled page (every message still to be
//! sent, opened from the sidebar row above Plugins), the chip a session's page
//! shows for each of its own (above the composer), and the dialog that moves
//! one and replaces its text.
//!
//! The page is one measured list (`gpui::list`, so only the visible rows cost
//! anything) of [`ScheduledModel`](crate::model::ScheduledModel), soonest due
//! first. A row goes away when its send is sent, fails or is cancelled
//! (through its event); what the daemon refuses is the page's action error,
//! or shows in the edit dialog while that is open.

use fleet_client::when;
use fleet_core::scheduled::{ScheduledBy, ScheduledSend};
use fleet_core::{ScheduledSendId, Timestamp};
use gpui::{
    AnyElement, App, AppContext as _, ClickEvent, Context, DismissEvent, Entity, EventEmitter,
    FocusHandle, Focusable, InteractiveElement as _, IntoElement, ListAlignment, ListState,
    ParentElement as _, Render, Styled as _, Subscription, Window, div, list, px,
};

use super::Detail;
use super::idle_agents::plural;
use crate::actions::OVERLAY_CONTEXT;
use crate::model::Model;
use crate::state::AppState;
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, Dialog, EmptyState, Field, IconName, ListRow, Notice,
    NoticeIntent, PageHeader, TextInput, TextInputEvent, space, trailing,
};

/// Longest the overdraw of the list is, in px.
const OVERDRAW: f32 = 600.0;
/// Most characters of a message a row or a chip shows.
const PREVIEW_CHARS: usize = 120;

/// The page's state between frames: the rows in order and the list that
/// measures them.
#[derive(Debug)]
pub(super) struct ScheduledPage {
    rows: Vec<ScheduledSendId>,
    list: ListState,
    /// The [`ScheduledModel::version`](crate::model::ScheduledModel::version)
    /// the rows were sorted and measured for.
    listed: Option<u64>,
}

impl Default for ScheduledPage {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            list: ListState::new(0, ListAlignment::Top, px(OVERDRAW)),
            listed: None,
        }
    }
}

impl ScheduledPage {
    fn sync(&mut self, app: &AppState) {
        let set = &app.scheduled;
        if self.listed == Some(set.version()) {
            return;
        }
        self.rows = set.sorted();
        self.list.reset(self.rows.len());
        self.listed = Some(set.version());
    }
}

/// The first line of a message, cut to [`PREVIEW_CHARS`].
fn preview(send: &ScheduledSend) -> String {
    let text = send.text();
    let line = text.lines().find(|l| !l.trim().is_empty()).unwrap_or("");
    let mut out: String = line.chars().take(PREVIEW_CHARS).collect();
    if line.chars().count() > PREVIEW_CHARS || text.lines().count() > 1 {
        out.push('\u{2026}');
    }
    out
}

/// "Sends at 2026-11-10 09:00 -05:00", the due time in local time; the
/// daemon's own resume after a usage limit says what it is.
fn due_text(send: &ScheduledSend) -> String {
    let at = when::local(send.due_at);
    if is_usage_resume(send) {
        format!("Resumes after the usage limit resets \u{00b7} {at}")
    } else {
        format!("Sends at {at}")
    }
}

/// Whether fleetd scheduled `send` itself, after a usage limit stopped a turn.
fn is_usage_resume(send: &ScheduledSend) -> bool {
    matches!(send.created_by, ScheduledBy::UsageLimit { .. })
}

/// The page.
pub(super) fn page(detail: &mut Detail, cx: &Context<'_, Detail>) -> AnyElement {
    let state = detail.state.clone();
    let app = state.read(cx);
    detail.scheduled.sync(app);
    let total = app.scheduled.len();
    let header = PageHeader::new("Scheduled Messages")
        .leading(crate::ui::Icon::new(IconName::Clock))
        .state(plural(u32::try_from(total).unwrap_or(u32::MAX), "message"))
        .description(
            "Messages waiting to be sent to a session. Each goes out at its time, as if you sent it then.",
        );
    let error = app
        .page_error()
        .map(|error| super::action_error::notice(error.to_owned(), &state));
    let body = if total == 0 {
        EmptyState::new(IconName::Clock, "Nothing scheduled")
            .description(
                "Schedule a message with `fleet session schedule`, or let an agent do it with fleet_schedule_send.",
            )
            .into_any_element()
    } else {
        list(
            detail.scheduled.list.clone(),
            cx.processor(Detail::scheduled_row),
        )
        .w_full()
        .flex_1()
        .into_any_element()
    };
    div()
        .flex_1()
        .min_h_0()
        .flex()
        .child(
            div()
                .w_full()
                .max_w(px(720.))
                .mx_auto()
                .px(px(space::PAGE))
                .pt(px(space::PAGE))
                .pb(px(space::SECTION))
                .flex()
                .flex_col()
                .gap(px(space::SECTION))
                .child(header)
                .children(error)
                .child(div().flex_1().min_h_0().flex().flex_col().child(body)),
        )
        .into_any_element()
}

/// Edit and Cancel for one send, as a row or a chip ends with them.
fn actions(id: ScheduledSendId, key: usize, state: &Entity<AppState>) -> gpui::Div {
    let edit = state.clone();
    let cancel = state.clone();
    div()
        .flex_none()
        .flex()
        .flex_row()
        .gap(px(space::INLINE))
        .child(
            Button::new(("scheduled-edit", key), "Edit")
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .on_click(move |_: &ClickEvent, _: &mut Window, cx: &mut App| {
                    edit.update(cx, |s, cx| s.edit_scheduled(id, cx));
                }),
        )
        .child(
            Button::new(("scheduled-cancel", key), "Cancel")
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .on_click(move |_: &ClickEvent, _: &mut Window, cx: &mut App| {
                    cancel.update(cx, |s, cx| s.cancel_scheduled(id, cx));
                }),
        )
}

/// The chips of `session`'s scheduled sends, for its page: one notice each,
/// soonest first, with the time and the start of the message.
pub(super) fn chips(
    state: &Entity<AppState>,
    session: fleet_core::SessionId,
    cx: &App,
) -> Vec<Notice> {
    let app = state.read(cx);
    app.scheduled
        .of_session(session)
        .enumerate()
        .map(|(ix, send)| {
            Notice::new(NoticeIntent::Neutral, due_text(send))
                .body(preview(send))
                .trailing(actions(send.id, ix, state))
        })
        .collect()
}

impl Detail {
    fn scheduled_row(
        &mut self,
        ix: usize,
        _: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let t = *cx.global::<Theme>();
        let app = self.state.read(cx);
        let Some(send) = self
            .scheduled
            .rows
            .get(ix)
            .and_then(|&id| app.scheduled.get(id))
        else {
            return div().into_any_element();
        };
        let title = session_title(&app.model, send);
        let line = div()
            .h(px(18.))
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::INLINE))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .text_color(t.fg_primary)
                    .child(title),
            )
            .child(trailing(when::local(send.due_at), cx));
        let text = div()
            .min_w_0()
            .truncate()
            .type_2xs()
            .text_color(t.fg_tertiary)
            .child(if is_usage_resume(send) {
                format!("After a usage limit \u{00b7} {}", preview(send))
            } else {
                preview(send)
            });
        let body = div()
            .min_w_0()
            .flex_1()
            .flex()
            .flex_col()
            .gap(px(2.))
            .child(line)
            .child(text);
        ListRow::new(("scheduled", ix))
            .grows(true)
            .child(div().flex_none().w(px(16.)))
            .child(body)
            .child(actions(send.id, ix, &self.state))
            .into_any_element()
    }
}

/// The title of the session a send goes to, or its id when the app does not
/// know the session (yet).
fn session_title(model: &Model, send: &ScheduledSend) -> String {
    model
        .session(send.session)
        .map_or_else(|| send.session.to_string(), |row| row.title.to_string())
}

// -- the edit dialog ------------------------------------------------------------

/// Moves a scheduled send and replaces its text, against the revision it
/// opened at. It stays open until the daemon has taken the change: a refusal
/// shows in it, with the fields as typed.
pub(super) struct ScheduledEditDialog {
    state: Entity<AppState>,
    id: ScheduledSendId,
    revision: u64,
    /// What the time field showed when it opened (unchanged: not sent).
    when_text: String,
    /// The text when it opened (unchanged: not sent).
    text: String,
    when: Entity<TextInput>,
    message: Entity<TextInput>,
    /// Save was pressed and the daemon has not answered.
    saving: bool,
    focus: FocusHandle,
    _subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for ScheduledEditDialog {}

impl Focusable for ScheduledEditDialog {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ScheduledEditDialog {
    /// The dialog for `id` (empty, and it saves nothing, if the send is gone).
    pub(super) fn new(
        state: Entity<AppState>,
        id: ScheduledSendId,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let (revision, when_text, text) = state
            .read(cx)
            .scheduled
            .get(id)
            .map_or((0, String::new(), String::new()), |send| {
                (send.revision, when::rfc3339(send.due_at), send.text())
            });
        let when_input = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_placeholder("09:00, 2026-11-10T09:00:00-05:00 or 15m".to_owned(), cx);
            input.set_text(&when_text, cx);
            input
        });
        let message = cx.new(|cx| {
            let mut input = TextInput::multi_line(8, cx);
            input.set_text(&text, cx);
            input
        });
        let mut subs: Vec<_> = [&when_input, &message]
            .into_iter()
            .map(|input| {
                cx.subscribe(input, |this, _, event: &TextInputEvent, cx| match event {
                    TextInputEvent::Submit => this.submit(cx),
                    TextInputEvent::Cancel => cx.emit(DismissEvent),
                    TextInputEvent::Changed => cx.notify(),
                })
            })
            .collect();
        subs.push(cx.observe(&state, |this, _, cx| this.settle(cx)));
        // Closed in any way: nobody waits for an answer any more.
        subs.push(cx.on_release(|this, cx| this.state.update(cx, |s, _| s.scheduled_save = None)));
        Self {
            state,
            id,
            revision,
            when_text,
            text,
            when: when_input,
            message,
            saving: false,
            focus: cx.focus_handle(),
            _subs: subs,
        }
    }

    /// The time field's focus handle, for the workspace to focus on open.
    #[must_use]
    pub(super) fn first_focus(&self, cx: &App) -> FocusHandle {
        self.when.focus_handle(cx)
    }

    /// The new due time (`None`: unchanged), or why the field is not one.
    fn due(&self, cx: &App) -> Result<Option<Timestamp>, String> {
        let typed = self.when.read(cx).text().trim().to_owned();
        if typed == self.when_text {
            return Ok(None);
        }
        when::at_local(&typed)
            .or_else(|_| when::after(&typed, Timestamp::now()))
            .map(Some)
            .map_err(|_| {
                "Give a local HH:MM, an RFC 3339 time, or a duration such as 15m or 2h".to_owned()
            })
    }

    /// The new text (`None`: unchanged), or why it cannot be saved (an
    /// emptied message: cancelling is how a message is withdrawn).
    fn new_text(&self, cx: &App) -> Result<Option<String>, String> {
        let typed = self.message.read(cx).text();
        if typed == self.text {
            return Ok(None);
        }
        if typed.trim().is_empty() {
            return Err("Write a message, or cancel the send instead".to_owned());
        }
        Ok(Some(typed.to_owned()))
    }

    fn submit(&mut self, cx: &mut Context<'_, Self>) {
        let (false, Ok(due_at), Ok(text)) = (self.saving, self.due(cx), self.new_text(cx)) else {
            return;
        };
        let (id, revision) = (self.id, self.revision);
        self.state
            .update(cx, |s, cx| s.save_scheduled(id, due_at, text, revision, cx));
        self.saving = true;
        self.settle(cx);
    }

    /// Closes when the daemon has taken the save (or there was nothing to
    /// save); a refusal gives the fields back as typed. A field whose lock
    /// changes draws the window again, and the reason with it.
    fn settle(&mut self, cx: &mut Context<'_, Self>) {
        let save = self.state.read(cx).scheduled_save.clone();
        if self.saving && save.is_none() {
            cx.emit(DismissEvent);
        }
        self.saving &= matches!(save, Some(Ok(_)));
        for input in [&self.when, &self.message] {
            input.update(cx, |input, cx| input.set_disabled(self.saving, cx));
        }
    }
}

impl Render for ScheduledEditDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let (due, text) = (self.due(cx), self.new_text(cx));
        let error = due.as_ref().err().cloned();
        let refused = self.state.read(cx).scheduled_save.clone();
        let text_error = text.clone().err().or(refused.and_then(Result::err));
        let changed = (matches!(due, Ok(Some(_))) || matches!(text, Ok(Some(_))))
            && due.is_ok()
            && text.is_ok();
        let when_focused = self.when.focus_handle(cx).is_focused(window);
        let message_focused = self.message.focus_handle(cx).is_focused(window);
        let dialog = Dialog::new("Edit scheduled message")
            .subtitle("Change when it is sent or what it says.")
            .body(
                Field::new(self.when.clone())
                    .label("When")
                    .description("A local HH:MM (today, or tomorrow once it has passed), an RFC 3339 time, or 15m or 2h from now.")
                    .mono()
                    .error(error)
                    .focused(when_focused),
            )
            .body(
                Field::new(self.message.clone())
                    .label("Message")
                    .error(text_error)
                    .focused(message_focused),
            )
            .action(
                Button::new("scheduled-edit-close", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("scheduled-edit-save", "Save")
                    .variant(ButtonVariant::Primary)
                    .size(ButtonSize::Compact)
                    .disabled(!changed || self.saving)
                    .on_click(cx.listener(|this, _, _, cx| this.submit(cx))),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(dialog)
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc, sync::Arc};

    use super::*;
    use crate::bridge::{Mailbox, Update};
    use crate::{model::ExpandDefaults, state::DRAIN_INTERVAL};

    #[gpui::test]
    fn the_edit_dialog_stays_until_the_save_is_taken(cx: &mut gpui::TestAppContext) {
        let (mailbox, defaults) = (Mailbox::new(8), ExpandDefaults::default());
        let state = cx.new(|cx| AppState::new(cx, Arc::clone(&mailbox), defaults, true));
        let id = ScheduledSendId::new();
        let dialog = cx.new(|cx| ScheduledEditDialog::new(state.clone(), id, cx));
        let closed = Rc::new(Cell::new(false));
        let seen = Rc::clone(&closed);
        cx.update(|cx| cx.subscribe(&dialog, move |_, _: &DismissEvent, _| seen.set(true)))
            .detach();
        let typed = dialog.read_with(cx, |d, _| d.message.clone());
        typed.update(cx, |i, cx| i.set_text("a long new text", cx));
        for answer in [Err("it was sent".to_owned()), Ok(())] {
            dialog.update(cx, ScheduledEditDialog::submit);
            mailbox.push(Update::ScheduledSaved(id, answer.clone()));
            cx.executor().advance_clock(DRAIN_INTERVAL);
            cx.run_until_parked();
            assert_eq!(closed.get(), answer.is_ok(), "{answer:?}");
            let reason = state.read_with(cx, |s, _| s.scheduled_save.clone());
            assert_eq!(reason, answer.err().map(Err), "the reason for the dialog");
            typed.read_with(cx, |i, _| assert_eq!(i.text(), "a long new text"));
        }
    }
}
