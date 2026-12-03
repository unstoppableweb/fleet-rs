//! Muted, selectable history rows and their timestamped details.

use std::sync::Arc;

use fleet_core::Timestamp;
use fleet_core::model::SessionState;
use gpui::{
    App, AppContext as _, ElementId, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, RenderOnce, SharedString, StatefulInteractiveElement as _, Styled as _, StyledText,
    Window, div, prelude::FluentBuilder as _, px,
};

use super::{
    GlyphSize, GlyphState, Icon, IconName, IconSize, Selectable, SelectableText, StatusGlyph,
    StepRow, Tooltip, TooltipCard, space,
};
use crate::local_time;
use crate::model::StateKind;
use crate::theme::{TextStyle as _, Theme};

/// A historical change, displayed only in the tooltip of a merged run.
#[derive(Debug, Clone)]
pub struct StateChange {
    /// Original daemon observation time.
    pub at: Timestamp,
    /// Absent for the first state after creation.
    pub previous: Option<SessionState>,
    /// State entered.
    pub state: SessionState,
}

/// One timestamped point in a merged history marker's tooltip.
#[derive(Debug, Clone)]
pub struct HistoryPoint {
    /// Original observation time.
    pub at: Timestamp,
    /// Full explanation, retained even when the row shows a later change.
    pub detail: SharedString,
}

#[derive(Clone)]
enum History {
    Created(Timestamp),
    Points {
        icon: IconName,
        changes: Arc<[HistoryPoint]>,
    },
    Changes(Arc<[StateChange]>),
    Point {
        at: Option<Timestamp>,
        icon: IconName,
        label: SharedString,
        detail: SharedString,
    },
}

/// One transcript row. Its text participates in normal transcript selection.
#[derive(IntoElement)]
pub struct LifecycleRow {
    id: ElementId,
    text: Selectable,
    time: Selectable,
    model: Option<Selectable>,
    failed: bool,
    history: History,
}

impl LifecycleRow {
    /// Creation stays separate from the consecutive status run after it.
    #[must_use]
    pub fn new(
        id: impl Into<ElementId>,
        text: Selectable,
        time: Selectable,
        created: Option<Timestamp>,
        changes: Arc<[StateChange]>,
    ) -> Self {
        Self {
            id: id.into(),
            text,
            time,
            model: None,
            failed: false,
            history: created.map_or_else(|| History::Changes(changes), History::Created),
        }
    }

    /// Consecutive point-in-time changes share one row and a scrollable tooltip.
    #[must_use]
    pub fn points(
        id: impl Into<ElementId>,
        text: Selectable,
        time: Selectable,
        icon: IconName,
        changes: Arc<[HistoryPoint]>,
    ) -> Self {
        Self {
            id: id.into(),
            text,
            time,
            model: None,
            failed: false,
            history: History::Points { icon, changes },
        }
    }

    /// A point-in-time marker, using the same row and tooltip as session state.
    #[must_use]
    pub fn point(
        id: impl Into<ElementId>,
        text: Selectable,
        time: Selectable,
        at: Option<Timestamp>,
        icon: IconName,
        detail: SharedString,
    ) -> Self {
        let label = text.text.clone();
        Self {
            id: id.into(),
            text,
            time,
            model: None,
            failed: false,
            history: History::Point {
                at,
                icon,
                label,
                detail,
            },
        }
    }

    /// Model ID in mono, after the row's label.
    #[must_use]
    pub fn with_model(mut self, model: Option<Selectable>) -> Self {
        self.model = model;
        self
    }

    /// Shows a failed lifecycle action with error ink.
    #[must_use]
    pub const fn failed(mut self, failed: bool) -> Self {
        self.failed = failed;
        self
    }
}

impl RenderOnce for LifecycleRow {
    fn render(self, _: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let ink = if self.failed {
            t.fg_destructive
        } else {
            t.fg_tertiary
        };
        let history = self.history;
        let state = match &history {
            History::Changes(changes) => changes.last(),
            _ => None,
        };
        let icon = match &history {
            History::Point { icon, .. } | History::Points { icon, .. } => *icon,
            _ => IconName::Plus,
        };
        let glyph = state.map_or_else(
            || {
                Icon::new(icon)
                    .size(IconSize::Sm)
                    .color(ink)
                    .into_any_element()
            },
            |change| {
                StatusGlyph::new(GlyphState::from(StateKind::of(&change.state)))
                    .size(GlyphSize::Row)
                    .into_any_element()
            },
        );
        let body = div()
            .w_full()
            .min_w_0()
            .flex()
            .items_center()
            .gap(px(space::INLINE))
            .text_color(ink)
            .child(glyph)
            .child(div().min_w_0().truncate().child(SelectableText::new(
                StyledText::new(self.text.text.clone()),
                self.text,
            )))
            .when_some(self.model, |row, model| {
                row.child(div().min_w_0().truncate().mono().child(SelectableText::new(
                    StyledText::new(model.text.clone()),
                    model,
                )))
            })
            .child(div().flex_none().child(SelectableText::new(
                StyledText::new(self.time.text.clone()),
                self.time,
            )));
        div()
            .id(self.id.clone())
            .hoverable_tooltip(move |_, cx| {
                let count = match &history {
                    History::Changes(changes) => changes.len(),
                    History::Points { changes, .. } => changes.len(),
                    _ => 0,
                };
                let tip = LifecycleTip {
                    history: history.clone(),
                    list: gpui::ListState::new(count, gpui::ListAlignment::Top, px(80.)),
                };
                #[cfg(feature = "headless")]
                cx.set_global(super::tooltip::ShownTooltip(Some(Tooltip::titled(
                    tip.title(),
                    tip.description(),
                ))));
                cx.new(|_| tip).into()
            })
            .child(StepRow::new(self.id, "").body(body))
    }
}

struct LifecycleTip {
    list: gpui::ListState,
    history: History,
}

impl LifecycleTip {
    fn title(&self) -> SharedString {
        let (at, fallback) = match &self.history {
            History::Created(at) => (Some(*at), SharedString::from("Session created")),
            History::Changes(changes) => (
                changes.last().map(|c| c.at),
                SharedString::from("Session history"),
            ),
            History::Point { at, label, .. } => (*at, label.clone()),
            History::Points { changes, .. } => {
                (changes.last().map(|c| c.at), "Account history".into())
            }
        };
        at.map_or(fallback, |at| local_time::format(at, true).into())
    }

    #[cfg(feature = "headless")]
    fn description(&self) -> String {
        let changes = match &self.history {
            History::Created(_) => return "Session created".to_owned(),
            History::Points { changes, .. } => {
                return changes
                    .iter()
                    .map(|c| format!("{}\n{}", local_time::format(c.at, true), c.detail))
                    .collect::<Vec<_>>()
                    .join("\n");
            }
            History::Point { label, detail, .. } => return format!("{label}\n{detail}"),
            History::Changes(changes) => changes,
        };
        changes
            .iter()
            .map(|c| {
                let from = c
                    .previous
                    .as_ref()
                    .map_or_else(String::new, |s| format!(" from {}", s.label()));
                format!(
                    "{} Session changed{from} to {}",
                    local_time::format(c.at, true),
                    c.state.label()
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn row(
        &mut self,
        ix: usize,
        _: &mut Window,
        _: &mut gpui::Context<'_, Self>,
    ) -> gpui::AnyElement {
        if let History::Points { changes, .. } = &self.history {
            return changes.get(ix).map_or_else(
                || div().into_any_element(),
                |c| {
                    div()
                        .w_full()
                        .pb(px(space::INLINE))
                        .flex()
                        .flex_col()
                        .gap(px(space::TIGHT))
                        .child(local_time::format(c.at, true))
                        .child(c.detail.clone())
                        .into_any_element()
                },
            );
        }
        let History::Changes(changes) = &self.history else {
            return div().into_any_element();
        };
        let Some(change) = changes.get(ix) else {
            return div().into_any_element();
        };
        let mut line = div()
            .flex()
            .flex_wrap()
            .items_center()
            .gap(px(space::TIGHT));
        if let Some(previous) = &change.previous {
            line = line
                .child("Session changed from")
                .child(
                    StatusGlyph::new(GlyphState::from(StateKind::of(previous)))
                        .size(GlyphSize::Dense),
                )
                .child(previous.label())
                .child("to");
        } else {
            line = line.child("Session changed to");
        }
        line = line
            .child(
                StatusGlyph::new(GlyphState::from(StateKind::of(&change.state)))
                    .size(GlyphSize::Dense),
            )
            .child(change.state.label());
        div()
            .w_full()
            .pb(px(space::INLINE))
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(local_time::format(change.at, true))
            .child(line)
            .into_any_element()
    }
}

impl Render for LifecycleTip {
    fn render(
        &mut self,
        window: &mut Window,
        cx: &mut gpui::Context<'_, Self>,
    ) -> impl IntoElement {
        let card = TooltipCard::new(Tooltip::titled(self.title(), ""));
        match &self.history {
            History::Created(_) => card,
            History::Point {
                at, label, detail, ..
            } => card.body(
                div()
                    .id("lifecycle-point-content")
                    .w_full()
                    .max_h(window.viewport_size().height * 0.6)
                    .overflow_y_scroll()
                    .flex()
                    .flex_col()
                    .gap(px(space::TIGHT))
                    .children(at.map(|_| label.clone()))
                    .child(detail.clone()),
            ),
            History::Changes(_) | History::Points { .. } => card.body(
                gpui::list(self.list.clone(), cx.processor(Self::row))
                    .with_sizing_behavior(gpui::ListSizingBehavior::Auto)
                    .w_full()
                    .h(px(f32::from(
                        u16::try_from(match &self.history {
                            History::Changes(changes) => changes.len(),
                            History::Points { changes, .. } => changes.len(),
                            _ => 0,
                        })
                        .unwrap_or(6)
                        .min(6),
                    ) * 80.))
                    .max_h(window.viewport_size().height * 0.7),
            ),
        }
    }
}
