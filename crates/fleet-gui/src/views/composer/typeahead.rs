//! The composer's `/` (and `$`) typeahead: the list of the session's skills
//! and commands that floats over the composer while the user types a trigger.
//!
//! It is the composer's, not the workspace overlay layer's: it never takes
//! focus (the caret stays in the input the whole time), it is placed against
//! the composer box (full width, above it, like Canopy's), and its keys are
//! the input's own while it is open, so it lives next to the input rather than
//! behind a dismissal contract. See `docs/design/overlays.md` ("Typeahead").
//!
//! # How it stays cheap
//!
//! * The search index is built once per revision of the set, in the slot
//!   (`model::typeahead::CommandSet`), not here.
//! * [`TypeaheadView::sync`] runs on every frame and on every key, but does a
//!   bounded scan of the text near the caret and a search only when the
//!   query or the set changed.
//! * The list belongs to the focused input: it closes when the input loses
//!   the keyboard (a shortcut to the sidebar, another surface opening) and
//!   comes back with it.
//! * "Discovering…" is bounded: a timer repaints at the end of the grace
//!   period, so the line goes away on time even when nothing else repaints.
//! * The list is a `uniform_list` of 32px rows: only the visible rows are
//!   built, and nothing about the panel changes the composer's layout (it is
//!   absolutely positioned and out of flow, so opening it never moves the
//!   transcript or the input).
//!
//! # Keys
//!
//! While a list is open the input's key context gains `typeahead`
//! ([`TextInput::set_typeahead`]) and the bindings below apply; the composer
//! routes the actions here ([`attach`]). With nothing listed (no rows) the
//! handlers decline, and the input gets the key as usual: Enter sends, the
//! arrows move the caret.

use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::SessionId;
use fleet_core::commands::CommandKind;
use gpui::{
    AnyElement, App, Context, Entity, Focusable as _, InteractiveElement, IntoElement, KeyBinding,
    MouseDownEvent, MouseMoveEvent, ParentElement as _, Render, ScrollStrategy, SharedString,
    Styled as _, Task, UniformListScrollHandle, Window, actions, deferred, div, px, relative,
    uniform_list,
};

use crate::model::typeahead::{Body, CommandSet, Input, Key, Menu, Outcome};
use crate::state::AppState;
use crate::ui::{
    IconName, TYPEAHEAD_VISIBLE_ROWS, TextInput, TypeaheadMore, TypeaheadPanel, TypeaheadRow,
    typeahead_note,
};

actions!(typeahead, [Next, Prev, Accept, AcceptTab, Dismiss]);

/// How long an empty, not yet reported set is said to be "discovering". A
/// harness that never reports its commands then gets no menu at all instead of
/// a promise that is never kept.
const DISCOVERY_GRACE: Duration = Duration::from_secs(15);

/// Gap between the panel and the composer box.
const GAP: f32 = 8.0;

/// Registers the typeahead's key bindings. Call after the text input's own
/// (the later binding wins at equal depth).
pub fn bind_keys(cx: &mut App) {
    // Both identifiers of `TYPEAHEAD_CONTEXT`.
    let open = Some("TextInput && typeahead");
    cx.bind_keys([
        KeyBinding::new("down", Next, open),
        KeyBinding::new("up", Prev, open),
        KeyBinding::new("enter", Accept, open),
        KeyBinding::new("tab", AcceptTab, open),
        KeyBinding::new("escape", Dismiss, open),
    ]);
}

/// Routes the typeahead's actions to `view`: add this to an ancestor of the
/// input (the actions bubble up from the focused input).
pub(super) fn attach<E: InteractiveElement>(element: E, view: &Entity<TypeaheadView>) -> E {
    fn route(view: &Entity<TypeaheadView>, key: Key) -> impl Fn(&mut Window, &mut App) + 'static {
        let view = view.clone();
        move |window, cx| {
            view.update(cx, |this, cx| this.press(key, window, cx));
        }
    }
    let next = route(view, Key::Next);
    let prev = route(view, Key::Prev);
    let enter = route(view, Key::Enter);
    let tab = route(view, Key::Tab);
    let escape = route(view, Key::Escape);
    element
        .on_action(move |_: &Next, window, cx| next(window, cx))
        .on_action(move |_: &Prev, window, cx| prev(window, cx))
        .on_action(move |_: &Accept, window, cx| enter(window, cx))
        .on_action(move |_: &AcceptTab, window, cx| tab(window, cx))
        .on_action(move |_: &Dismiss, window, cx| escape(window, cx))
}

/// The typeahead over one composer input.
pub(super) struct TypeaheadView {
    state: Entity<AppState>,
    input: Entity<TextInput>,
    menu: Menu,
    /// The slot the menu belongs to; a different one starts the menu over.
    slot: Option<(SessionId, u64)>,
    set: Option<Arc<CommandSet>>,
    /// When this slot's set was first seen empty and unreported (by the
    /// executor's clock, which the headless harness advances).
    waiting_since: Option<Instant>,
    /// Repaints when the grace period of `waiting_since` is over. Dropped
    /// (cancelled) as soon as the set is no longer waited for.
    expiry: Option<Task<()>>,
    scroll: UniformListScrollHandle,
    /// Keep the highlighted row in view at the next paint (a key moved it).
    reveal: bool,
    /// What the input was last told ([`TextInput::set_typeahead`]), so a frame
    /// with nothing to change does not touch the input at all.
    told_open: bool,
}

impl TypeaheadView {
    /// A typeahead for `input`, reading the open session's commands from
    /// `state`.
    pub(super) fn new(state: Entity<AppState>, input: Entity<TextInput>) -> Self {
        Self {
            state,
            input,
            menu: Menu::new(),
            slot: None,
            set: None,
            waiting_since: None,
            expiry: None,
            scroll: UniformListScrollHandle::new(),
            reveal: false,
            told_open: false,
        }
    }

    /// Brings the menu up to date with the input and the session's set, and
    /// tells the input whether a list is open over it. Idempotent.
    pub(super) fn sync(&mut self, window: &Window, cx: &mut Context<'_, Self>) {
        let slot_now = self
            .state
            .read(cx)
            .session
            .as_ref()
            .map(|s| (s.id(), s.serial()));
        if slot_now != self.slot {
            self.slot = slot_now;
            self.menu = Menu::new();
            self.set = None;
            self.waiting_since = None;
            self.expiry = None;
        }
        self.set = self
            .state
            .read(cx)
            .session
            .as_ref()
            .and_then(|s| s.commands().cloned());
        let waiting = self
            .set
            .as_ref()
            .is_some_and(|set| set.is_empty() && !set.loaded());
        let now = cx.background_executor().now();
        if waiting {
            if self.waiting_since.is_none() {
                self.waiting_since = Some(now);
                let timer = cx.background_executor().timer(DISCOVERY_GRACE);
                self.expiry = Some(cx.spawn_in(window, async move |this, cx| {
                    timer.await;
                    // Bring the menu up to date now, not at the next paint
                    // (which may be a long way off), then repaint.
                    this.update_in(cx, |this, window, cx| {
                        this.sync(window, cx);
                        cx.notify();
                    })
                    .ok();
                }));
            }
        } else {
            self.waiting_since = None;
            self.expiry = None;
        }
        let discovering = self
            .waiting_since
            .is_some_and(|since| now.saturating_duration_since(since) < DISCOVERY_GRACE);

        let focused = self.input.focus_handle(cx).is_focused(window);
        let input = self.input.read(cx);
        self.menu.sync(Input {
            text: input.text(),
            caret: input.cursor(),
            collapsed: input.is_caret(),
            enabled: slot_now.is_some() && !input.is_disabled(),
            focused,
            set: self.set.as_ref(),
            discovering,
        });
        let open = self.menu.is_open();
        if open != self.told_open {
            self.told_open = open;
            self.input
                .update(cx, |input, cx| input.set_typeahead(open, cx));
        }
    }

    /// A menu key. Declines (lets the input have it) when the list has nothing
    /// to choose from or an IME composition is in progress.
    pub(super) fn press(&mut self, key: Key, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.sync(window, cx);
        let Some(set) = self.set.clone() else {
            cx.propagate();
            return;
        };
        let input = self.input.read(cx);
        if input.is_composing() {
            cx.propagate();
            return;
        }
        let outcome = self.menu.press(key, input.text(), &set);
        self.finish(outcome, key != Key::Escape, window, cx);
    }

    fn click(&mut self, position: usize, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.sync(window, cx);
        let Some(set) = self.set.clone() else {
            return;
        };
        let outcome = self.menu.click(position, self.input.read(cx).text(), &set);
        self.finish(outcome, false, window, cx);
    }

    fn finish(
        &mut self,
        outcome: Outcome,
        reveal: bool,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        match outcome {
            Outcome::Ignored => cx.propagate(),
            Outcome::Handled => {
                self.reveal = reveal;
                cx.notify();
            }
            Outcome::Edit(edit) => {
                self.input.update(cx, |input, cx| {
                    input.replace_range(edit.range, &edit.text, window, cx);
                });
                self.sync(window, cx);
                cx.notify();
            }
        }
    }

    fn render_rows(
        &mut self,
        range: Range<usize>,
        _window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> Vec<AnyElement> {
        let (Some(set), Some(view)) = (self.set.clone(), self.menu.view()) else {
            return Vec::new();
        };
        let sigil = set.syntax().sigil();
        let end = range
            .end
            .min(view.rows.len() + usize::from(view.show_all.is_some()));
        let mut out = Vec::with_capacity(end.saturating_sub(range.start));
        for position in range.start..end {
            let highlighted = position == view.position;
            let pointer = cx.listener(move |this, _: &MouseMoveEvent, _, cx| {
                if this.menu.hover(position) {
                    this.reveal = false;
                    cx.notify();
                }
            });
            let press = cx.listener(move |this, _: &MouseDownEvent, window, cx| {
                this.click(position, window, cx);
            });
            let element = match view.rows.get(position).and_then(|&row| set.get(row)) {
                Some(command) => {
                    let icon = match command.kind {
                        CommandKind::Skill => IconName::Puzzle,
                        CommandKind::Command => IconName::Terminal,
                    };
                    TypeaheadRow::new(
                        ("typeahead-row", position),
                        icon,
                        SharedString::from(format!("{sigil}{}", command.name)),
                        SharedString::from(command.description.clone()),
                    )
                    .highlighted(highlighted)
                    .on_pointer(pointer)
                    .on_press(press)
                    .into_any_element()
                }
                None => TypeaheadMore::new(
                    ("typeahead-row", position),
                    format!("Show all {}", view.show_all.unwrap_or_default()),
                )
                .highlighted(highlighted)
                .on_pointer(pointer)
                .on_press(press)
                .into_any_element(),
            };
            // Release headless checks need actual row geometry; GPUI's debug
            // selectors are only recorded in debug builds. No hitbox or notify.
            #[cfg(feature = "headless")]
            let element = if position == 0 {
                div()
                    .relative()
                    .w_full()
                    .child(element)
                    .child(
                        gpui::canvas(
                            |bounds, _, cx| {
                                cx.set_global(crate::headless::TypeaheadRowBounds(Some(bounds)));
                            },
                            |_, (), _, _| {},
                        )
                        .absolute()
                        .top_0()
                        .left_0()
                        .size_full(),
                    )
                    .into_any_element()
            } else {
                element
            };
            out.push(element);
        }
        out
    }
}

impl Render for TypeaheadView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        self.sync(window, cx);
        #[cfg(feature = "headless")]
        cx.set_global(crate::headless::TypeaheadRowBounds::default());
        // Always an out-of-flow element: the composer's column never sees it,
        // so opening or closing the list moves nothing.
        let Some(view) = self.menu.view() else {
            return div().absolute().into_any_element();
        };
        let body = match view.body {
            Body::Rows => {
                let positions = view.rows.len() + usize::from(view.show_all.is_some());
                if std::mem::take(&mut self.reveal) {
                    self.scroll
                        .scroll_to_item(view.position, ScrollStrategy::Nearest);
                }
                let visible = u8::try_from(positions)
                    .unwrap_or(TYPEAHEAD_VISIBLE_ROWS)
                    .min(TYPEAHEAD_VISIBLE_ROWS);
                uniform_list("typeahead-list", positions, cx.processor(Self::render_rows))
                    .track_scroll(&self.scroll)
                    .w_full()
                    .h(px(f32::from(visible) * crate::ui::ROW_HEIGHT))
                    .into_any_element()
            }
            Body::Discovering => {
                typeahead_note("Discovering skills and commands…", cx).into_any_element()
            }
            Body::NoMatch => {
                typeahead_note("No matching skills or commands", cx).into_any_element()
            }
            Body::NoCommands => typeahead_note("This agent has no skills or commands to offer", cx)
                .into_any_element(),
        };
        let panel = TypeaheadPanel::new(body);
        let panel = if view.heading && view.body == Body::Rows {
            panel.heading("Skills and commands")
        } else {
            panel
        };
        deferred(
            div()
                .absolute()
                .left_0()
                .right_0()
                .bottom(relative(1.))
                .pb(px(GAP))
                .child(panel),
        )
        .into_any_element()
    }
}
