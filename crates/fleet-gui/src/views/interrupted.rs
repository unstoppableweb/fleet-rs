//! The Interrupted Sessions page: the sessions a daemon restart or a usage
//! limit stopped. Opened from the sidebar row above Plugins; selecting
//! anything in the tree takes it away.
//!
//! Under the header, a row of actions (**Dismiss selected**, **Resume
//! selected**, **Resume all**); then one measured list (`gpui::list`, so hundreds of rows cost
//! only the visible ones) holds a row per top-level interrupted session
//! ([`Interrupted`](crate::model::Interrupted)), with a box to tick it. A
//! cause filter changes which members group together. Rows go away as their
//! records clear; refusals appear as the page's action error.

use std::cmp::Reverse;

use fleet_core::model::{Interruption, InterruptionCause};
use fleet_core::{SessionId, Timestamp};
use gpui::{
    AnyElement, App, AppContext as _, ClickEvent, Context, Entity, IntoElement, ListAlignment,
    ListState, ParentElement as _, Styled as _, Subscription, Window, div, list, px,
};

use super::Detail;
use super::detail::harness_text;
use super::idle_agents::plural;
use crate::model::{InterruptedFilter, Model, SessionRow};
use crate::state::AppState;
use crate::theme::{TextStyle as _, Theme};
use crate::ui::{
    Button, ButtonSize, ButtonVariant, CheckMark, Dropdown, DropdownEvent, DropdownOption,
    DropdownStyle, EmptyState, HarnessMark, IconName, InlineNote, ListRow, NoteTone, PageHeader,
    space, trailing,
};
use crate::{clock, format};

/// Longest the overdraw of the list is, in px.
const OVERDRAW: f32 = 600.0;

/// The page's state between frames: the rows in order and the list that
/// measures them.
#[derive(Debug)]
pub(super) struct InterruptedPage {
    rows: Vec<SessionId>,
    list: ListState,
    filter_menu: Option<Entity<Dropdown>>,
    filter_events: Option<Subscription>,
    /// The [`Interrupted::version`](crate::model::Interrupted::version) the
    /// rows were sorted and measured for.
    listed: Option<(u64, InterruptedFilter)>,
}

impl Default for InterruptedPage {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            list: ListState::new(0, ListAlignment::Top, px(OVERDRAW)),
            filter_menu: None,
            filter_events: None,
            listed: None,
        }
    }
}

impl InterruptedPage {
    /// Creates and keeps the cause picker for the life of the page.
    fn filter_menu(
        &mut self,
        state: &Entity<AppState>,
        filter: InterruptedFilter,
        cx: &mut Context<'_, Detail>,
    ) -> Entity<Dropdown> {
        let menu = if let Some(menu) = &self.filter_menu {
            menu.clone()
        } else {
            let menu = cx.new(|cx| {
                let mut menu = Dropdown::new("interrupted-filter", cx).style(DropdownStyle::Chip);
                menu.set_options(
                    vec![
                        DropdownOption::new("all", "Any cause"),
                        DropdownOption::new("usage-limit", "Usage limit"),
                        DropdownOption::new("restart", "Restart"),
                    ],
                    cx,
                );
                menu
            });
            let state = state.clone();
            self.filter_events =
                Some(cx.subscribe(&menu, move |_, _, event: &DropdownEvent, cx| {
                    let DropdownEvent::Changed(value) = event;
                    let Some(value) = value.as_deref() else {
                        return;
                    };
                    let filter = interrupted_filter(value);
                    state.update(cx, |state, cx| state.set_interrupted_filter(filter, cx));
                }));
            self.filter_menu = Some(menu.clone());
            menu
        };
        menu.update(cx, |menu, cx| {
            menu.set_value(Some(filter_value(filter).into()), cx);
        });
        menu
    }

    /// Re-sorts the rows (newest interruption first) when the set or a
    /// record changed since the last frame.
    fn sync(&mut self, model: &Model, filter: InterruptedFilter) {
        let set = model.interrupted();
        if self.listed == Some((set.version(), filter)) {
            return;
        }
        self.rows.clear();
        if filter == InterruptedFilter::All {
            self.rows.extend(set.rows());
        } else {
            self.rows.extend(set.rows_for(filter));
        }
        self.rows.sort_unstable_by_key(|&id| {
            let at = model
                .session(id)
                .and_then(|row| row.interrupted.as_ref())
                .map(|i| i.at);
            (Reverse(at), id)
        });
        self.list.reset(self.rows.len());
        self.listed = Some((set.version(), filter));
    }
}

/// The page.
pub(super) fn page(detail: &mut Detail, cx: &mut Context<'_, Detail>) -> AnyElement {
    let state = detail.state.clone();
    let (filter, set_empty, picked, error, queued_count) = {
        let app = state.read(cx);
        let filter = app.interrupted_filter;
        detail.interrupted.sync(&app.model, filter);
        let set = app.model.interrupted();
        (
            filter,
            set.is_empty(),
            set.picked_len_for(filter),
            app.page_error().map(str::to_owned),
            app.interrupted_queued,
        )
    };
    let total = detail.interrupted.rows.len();
    let filter_menu = detail.interrupted.filter_menu(&state, filter, cx);
    let on = |f: fn(&mut AppState, &mut Context<'_, AppState>)| {
        let state = state.clone();
        move |_: &ClickEvent, _: &mut Window, cx: &mut App| state.update(cx, f)
    };
    let on_filter = |filter| {
        let state = state.clone();
        move |_: &ClickEvent, _: &mut Window, cx: &mut App| {
            state.update(cx, |s, cx| s.set_interrupted_filter(filter, cx));
        }
    };
    let header = PageHeader::new("Interrupted Sessions")
        .leading(crate::ui::Icon::new(IconName::Bot))
        .state(plural(u32::try_from(total).unwrap_or(u32::MAX), "session"))
        .description("A daemon restart or a usage limit stopped these. Resuming continues any turn that was running.");
    let filters = div().flex().flex_row().child(filter_menu);
    // The actions get a row of their own: three buttons in the title row
    // would truncate the title.
    let actions = div()
        .flex()
        .flex_row()
        .justify_end()
        .gap(px(space::INLINE))
        .child(
            Button::new(
                "interrupted-dismiss",
                format!("Dismiss selected ({picked})"),
            )
            .size(ButtonSize::Compact)
            .variant(ButtonVariant::Secondary)
            .disabled(picked == 0)
            .on_click(on(AppState::dismiss_interrupted)),
        )
        .child(
            Button::new("interrupted-resume", format!("Resume selected ({picked})"))
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .disabled(picked == 0)
                .on_click(on(|s, cx| s.resume_interrupted(false, cx))),
        )
        .child(
            Button::new("interrupted-resume-all", "Resume all")
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Primary)
                .disabled(total == 0)
                .on_click(on(|s, cx| s.resume_interrupted(true, cx))),
        );
    let error = error.map(|error| super::action_error::notice(error, &state));
    let queued = queued_count.map(|count| {
        InlineNote::new(
            NoteTone::Info,
            format!(
                "Continuation queued for {}.",
                plural(u32::try_from(count).unwrap_or(u32::MAX), "session")
            ),
        )
        .into_any_element()
    });
    let body = if total == 0 {
        if set_empty {
            EmptyState::new(IconName::Bot, "Nothing to resume")
                .description(
                    "Sessions a daemon restart or a usage limit stops are listed here until you resume or dismiss them.",
                )
                .into_any_element()
        } else {
            EmptyState::new(IconName::Bot, "No matching sessions")
                .description("No interrupted sessions match this filter.")
                .action(
                    Button::new("interrupted-clear-filter", "Clear filter")
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .on_click(on_filter(InterruptedFilter::All)),
                )
                .into_any_element()
        }
    } else {
        list(
            detail.interrupted.list.clone(),
            cx.processor(Detail::interrupted_row),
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
                .child(filters)
                .children(error)
                .children(queued)
                .children((total > 0).then_some(actions))
                .child(div().flex_1().min_h_0().flex().flex_col().child(body)),
        )
        .into_any_element()
}

fn filter_value(filter: InterruptedFilter) -> &'static str {
    match filter {
        InterruptedFilter::All => "all",
        InterruptedFilter::UsageLimit => "usage-limit",
        InterruptedFilter::Restart => "restart",
    }
}

fn interrupted_filter(value: &str) -> InterruptedFilter {
    match value {
        "usage-limit" => InterruptedFilter::UsageLimit,
        "restart" => InterruptedFilter::Restart,
        _ => InterruptedFilter::All,
    }
}

impl Detail {
    fn interrupted_row(
        &mut self,
        ix: usize,
        _: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let t = *cx.global::<Theme>();
        let app = self.state.read(cx);
        let model = &app.model;
        let Some((id, row)) = self
            .interrupted
            .rows
            .get(ix)
            .and_then(|&id| Some((id, model.session(id)?)))
        else {
            return div().into_any_element();
        };
        let Some(record) = row.interrupted.as_deref() else {
            return div().into_any_element();
        };
        let set = model.interrupted();
        let now = clock::now(cx);
        clock::redraw_in(cx, format::ago_changes_in(record.at, now));
        let when = format!(
            "{} \u{b7} {}",
            if record.mid_turn { "Mid-turn" } else { "Idle" },
            format::ago(record.at, now)
        );
        let delegates = set.delegates_of_for(id, app.interrupted_filter);
        let mut line = div()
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
                    .child(row.title.to_string()),
            );
        if delegates > 0 {
            line = line.child(trailing(plural(delegates, "delegate"), cx));
        }
        line = line.child(trailing(when, cx));
        let mut facts = div()
            .min_w_0()
            .flex()
            .flex_row()
            .gap(px(space::INLINE))
            .type_2xs()
            .text_color(t.fg_tertiary)
            .child(
                div()
                    .min_w_0()
                    .truncate()
                    .mono()
                    .child(location(model, row)),
            )
            .child(div().flex_none().child(harness_text(&row.harness)));
        if let Some(name) = &row.model {
            facts = facts.child(div().flex_none().mono().child(name.to_string()));
        }
        facts = facts.child(div().flex_none().child(interruption_cause_text(record)));
        let mut body = div()
            .min_w_0()
            .flex_1()
            .flex()
            .flex_col()
            .gap(px(2.))
            .child(line)
            .child(facts);
        if let Some(reason) = &record.resume_error {
            body = body.child(InlineNote::new(
                NoteTone::Destructive,
                format!("Could not resume: {reason}"),
            ));
        }
        let state = self.state.clone();
        ListRow::new(("interrupted", ix))
            .grows(true)
            .on_click(move |_: &ClickEvent, _: &mut Window, cx: &mut App| {
                state.update(cx, |s, cx| s.toggle_interrupted(id, cx));
            })
            .child(div().flex_none().w(px(16.)))
            .child(
                div()
                    .flex_none()
                    .h(px(18.))
                    .flex()
                    .items_center()
                    .child(CheckMark::new(set.is_picked(id))),
            )
            .child(
                div()
                    .flex_none()
                    .h(px(18.))
                    .flex()
                    .items_center()
                    .child(HarnessMark::new(&row.harness).labelled(("interrupted-harness", ix))),
            )
            .child(body)
            .into_any_element()
    }
}

/// Where the session works: its worktree, else its project, else its
/// directory.
fn location(model: &Model, row: &SessionRow) -> String {
    if let Some(w) = row.worktree.and_then(|w| model.worktree(w)) {
        return w.title().to_owned();
    }
    if let Some(p) = row.project.and_then(|p| model.project(p)) {
        return p.name.to_string();
    }
    row.cwd.display().to_string()
}

fn interruption_cause_text(record: &Interruption) -> String {
    match record.cause {
        InterruptionCause::UsageLimit => record
            .limit
            .as_ref()
            .and_then(|limit| limit.resets_at)
            .and_then(|seconds| seconds.checked_mul(1_000))
            .map_or_else(
                || "Usage limit · reset unknown".to_owned(),
                |milliseconds| {
                    format!(
                        "Usage limit · resets {}",
                        crate::local_time::format(Timestamp(milliseconds), false)
                    )
                },
            ),
        InterruptionCause::Shutdown | InterruptionCause::Crash => "Daemon restart".to_owned(),
        InterruptionCause::Unknown => "Interrupted".to_owned(),
    }
}
