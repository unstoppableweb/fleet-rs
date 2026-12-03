//! The "Idle Agents" page: what a session's `Idle Agents` row folds away.
//!
//! The header names the group and the session it is under; one facts section
//! breaks the folded sessions down (delegates and those nested below them,
//! state, harness, model, last active); a virtualized list shows each folded
//! session as a row that opens it. The breakdown comes from
//! [`idle_stats`](crate::model::idle_stats), cached between frames, so an
//! unchanged page costs the rows on screen only.

use std::fmt::Write as _;
use std::ops::Range;

use fleet_core::{SessionId, Timestamp};
use gpui::{
    AnyElement, App, Context, Entity, IntoElement, ParentElement as _, Styled as _,
    UniformListScrollHandle, Window, div, px, uniform_list,
};

use super::Detail;
use super::detail::{harness_text, sentence};
use crate::model::{IdleStats, IdleStatsCache};
use crate::state::AppState;
use crate::theme::Theme;
use crate::ui::{
    Fact, FactsSection, GlyphSize, GlyphState, HarnessMark, ListHeader, ListRow, PageHeader,
    ROW_HEIGHT, StatusGlyph, space, trailing,
};
use crate::{clock, format};

/// Width of the empty chevron slot every row reserves (`ListRow`'s grid), so
/// the glyphs line up under the list heading's label column.
const CHEVRON_SLOT: f32 = 16.0;
/// Rows the list keeps visible however short the window is.
const MIN_ROWS: f32 = 4.0;

/// The page's state between frames: the breakdown and the list's scroll.
#[derive(Debug, Default)]
pub(super) struct IdlePage {
    cache: IdleStatsCache,
    scroll: UniformListScrollHandle,
}

/// The page of `parent`'s "Idle Agents" group, or `None` when the parent is
/// gone (the selection then falls back to the empty pane).
pub(super) fn page(
    detail: &mut Detail,
    parent: SessionId,
    cx: &Context<'_, Detail>,
) -> Option<AnyElement> {
    let app = detail.state.read(cx);
    let owner = app.model.session(parent)?;
    let stats = detail.idle.cache.get(&app.model, parent, app.relists);
    let now = clock::now(cx);
    let glyph = if stats.failed > 0 {
        GlyphState::IdleFailed
    } else {
        GlyphState::Idle
    };
    let header = PageHeader::new("Idle Agents")
        .leading(StatusGlyph::new(glyph).size(GlyphSize::Regular))
        .state(plural(stats.members, "delegate"))
        .description(format!(
            "Under {}: delegates with nothing running in or below them.",
            owner.title
        ));
    let total = stats.total();
    let rows = uniform_list(
        "idle-agents",
        total as usize,
        cx.processor(move |this: &mut Detail, range, window, cx| {
            this.idle_rows(parent, range, window, cx)
        }),
    )
    .track_scroll(&detail.idle.scroll)
    .flex_1();
    Some(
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
                    .child(breakdown(stats, now, cx))
                    .child(
                        div()
                            .flex_1()
                            .min_h(px(ROW_HEIGHT * (MIN_ROWS + 1.)))
                            .flex()
                            .flex_col()
                            .child(ListHeader::new("idle-agents-heading", "Agents").count(total))
                            .child(rows),
                    ),
            )
            .into_any_element(),
    )
}

/// The facts section: one fact per question, families of counts as one line.
fn breakdown(stats: &IdleStats, now: Timestamp, cx: &App) -> FactsSection {
    let mut delegates = format::int(u64::from(stats.members));
    if stats.nested > 0 {
        let _ = write!(
            delegates,
            ", with {} nested below them",
            format::int(u64::from(stats.nested))
        );
    }
    let states = counts([
        (stats.idle, "idle"),
        (stats.parked, "parked"),
        (stats.stopped, "stopped"),
        (stats.failed, "failed"),
    ]);
    let harnesses = stats
        .by_harness
        .iter()
        .map(|(h, n)| format!("{} {}", format::int(u64::from(*n)), harness_text(h)))
        .collect::<Vec<_>>()
        .join(", ");
    let models = stats
        .by_model
        .iter()
        .map(|(m, n)| {
            format!(
                "{} {}",
                format::int(u64::from(*n)),
                m.as_deref().unwrap_or("default")
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut section = FactsSection::new("Breakdown")
        .fact(Fact::new("Delegates", delegates))
        .fact(Fact::new("State", states))
        .fact(Fact::new("Harness", harnesses))
        .fact(Fact::new("Model", models).mono());
    if let (Some(newest), Some(oldest)) = (stats.newest, stats.oldest) {
        // Both ages read the clock: draw again when the sooner one changes.
        clock::redraw_in(cx, format::ago_changes_in(newest, now));
        clock::redraw_in(cx, format::ago_changes_in(oldest, now));
        let (newest, oldest) = (format::ago(newest, now), format::ago(oldest, now));
        let range = if newest == oldest {
            newest
        } else {
            format!("{newest} to {oldest}")
        };
        section = section.fact(Fact::new("Last active", range));
    }
    section
}

/// `"3 idle, 1 failed"`: the non-zero counts, in order.
fn counts<const N: usize>(parts: [(u32, &str); N]) -> String {
    parts
        .iter()
        .filter(|(n, _)| *n > 0)
        .map(|(n, word)| format!("{} {word}", format::int(u64::from(*n))))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `"1 delegate"`, `"3 delegates"`.
pub(super) fn plural(n: u32, noun: &str) -> String {
    let s = if n == 1 { "" } else { "s" };
    format!("{} {noun}{s}", format::int(u64::from(n)))
}

impl Detail {
    /// The visible rows of the list: state glyph, harness mark, title, then
    /// the state and last activity, quiet. A click opens the session.
    fn idle_rows(
        &mut self,
        parent: SessionId,
        range: Range<usize>,
        _window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> Vec<AnyElement> {
        let theme = *cx.global::<Theme>();
        let state = &self.state;
        let app = state.read(cx);
        let model = &app.model;
        let stats = self.idle.cache.get(model, parent, app.relists);
        let now = clock::now(cx);
        let end = range.end.min(stats.rows.len());
        let mut out = Vec::with_capacity(end.saturating_sub(range.start));
        for (ix, &(id, depth)) in stats.rows.iter().enumerate().take(end).skip(range.start) {
            let Some(row) = model.session(id) else {
                continue;
            };
            let ended = row.kind().is_ended();
            let word = if row.is_idle_after_failure() {
                "Idle, last turn failed".to_owned()
            } else {
                sentence(row.kind().label())
            };
            clock::redraw_in(cx, format::ago_changes_in(row.last_active_at, now));
            let meta = format!("{word} · {}", format::ago(row.last_active_at, now));
            out.push(
                ListRow::new(("idle-agent", ix))
                    .depth(depth)
                    .on_click(open_session(state, id))
                    .child(div().flex_none().w(px(CHEVRON_SLOT)))
                    .child(StatusGlyph::new(GlyphState::for_session(model, row)))
                    .child(
                        HarnessMark::new(&row.harness)
                            .ended(ended)
                            .labelled(("idle-agent-harness", ix)),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .truncate()
                            .text_color(if ended {
                                theme.fg_tertiary
                            } else {
                                theme.fg_secondary
                            })
                            .child(row.title.to_string()),
                    )
                    .child(trailing(meta, cx))
                    .into_any_element(),
            );
        }
        out
    }
}

/// Selects session `id` and reveals it in the sidebar, as a sidebar click does.
fn open_session(
    state: &Entity<AppState>,
    id: SessionId,
) -> impl Fn(&gpui::ClickEvent, &mut Window, &mut App) + 'static {
    let state = state.clone();
    move |_, _, cx| {
        state.update(cx, |s, cx| {
            s.select_session(id);
            cx.notify();
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{counts, plural};

    #[test]
    fn counts_leave_out_zeros_and_keep_order() {
        assert_eq!(
            counts([(3, "idle"), (0, "parked"), (1, "failed")]),
            "3 idle, 1 failed"
        );
        assert_eq!(counts([(0, "idle")]), "");
    }

    #[test]
    fn plural_agrees_with_the_count() {
        assert_eq!(plural(1, "delegate"), "1 delegate");
        assert_eq!(plural(1_200, "delegate"), "1,200 delegates");
    }
}
