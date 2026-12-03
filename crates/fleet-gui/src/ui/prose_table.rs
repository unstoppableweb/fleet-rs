//! A table of prose cells, for the markdown tables an agent writes.
//!
//! The columns take their width from the content: each has a preferred width
//! (its widest cell on one line) and a floor (its longest word). When the
//! message column is wide enough the table is as wide as its content and no
//! wider; when it is not, every column shrinks in proportion to its preferred
//! width, so a long cell wraps instead of stretching the table, and the short
//! columns keep close to what they need. Below the sum of the floors the table
//! stops shrinking and scrolls horizontally inside its own box: the page, the
//! transcript list and the message column never scroll sideways.
//!
//! Rows are separate flex rows whose cells carry the same basis, shrink and
//! floor, which is what keeps the columns aligned from row to row.

use gpui::{
    AnyElement, App, ElementId, InteractiveElement as _, IntoElement, ParentElement as _,
    RenderOnce, SharedString, StatefulInteractiveElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};

use super::page_header::space;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

/// Horizontal padding of a cell.
const CELL_PAD_X: f32 = 10.0;
/// Vertical padding of a cell.
const CELL_PAD_Y: f32 = 5.0;

/// How a column's text sits in its cells.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ColumnAlign {
    /// Text starts at the cell's leading edge.
    #[default]
    Start,
    /// Text is centred.
    Center,
    /// Text ends at the cell's trailing edge (numbers).
    End,
}

/// Width facts of one column, in logical pixels of text (cell padding is the
/// component's own).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ColumnSpec {
    /// Alignment of the column's text.
    pub align: ColumnAlign,
    /// The width at which the widest cell fits on one line.
    pub preferred: f32,
    /// The width the column does not shrink below.
    pub min: f32,
}

/// A table: a header row and body rows of ready elements, one per column.
#[derive(IntoElement)]
pub struct ProseTable {
    id: ElementId,
    columns: Vec<ColumnSpec>,
    header: Vec<AnyElement>,
    rows: Vec<Vec<AnyElement>>,
    note: Option<SharedString>,
}

impl ProseTable {
    /// A table whose columns are `columns`. `id` must be unique among the
    /// elements on screen: it keys the horizontal scroll position.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, columns: Vec<ColumnSpec>) -> Self {
        Self {
            id: id.into(),
            columns,
            header: Vec::new(),
            rows: Vec::new(),
            note: None,
        }
    }

    /// The header cells, one element per column.
    #[must_use]
    pub fn header(mut self, cells: Vec<AnyElement>) -> Self {
        self.header = cells;
        self
    }

    /// The body rows, one element per column in each.
    #[must_use]
    pub fn rows(mut self, rows: Vec<Vec<AnyElement>>) -> Self {
        self.rows = rows;
        self
    }

    /// A note under the table ("12 more rows").
    #[must_use]
    pub fn note(mut self, note: impl Into<SharedString>) -> Self {
        self.note = Some(note.into());
        self
    }
}

impl RenderOnce for ProseTable {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let pad = 2.0 * CELL_PAD_X;
        let natural: f32 = self.columns.iter().map(|c| c.preferred + pad).sum();
        let floor: f32 = self.columns.iter().map(|c| c.min + pad).sum();
        let last = self.columns.len().saturating_sub(1);
        let columns = self.columns;
        let row = |cells: Vec<AnyElement>, head: bool| {
            div()
                .w_full()
                .flex()
                .flex_row()
                .when(head, |d| {
                    d.bg(t.bg_subtle).medium().rounded_t(px(radius::MD - 1.0))
                })
                .when(!head, |d| d.hairline_t(hw).border_color(t.line_base))
                .children(cells.into_iter().zip(&columns).enumerate().map(
                    |(ix, (cell, column))| {
                        let cell = div()
                            .flex_basis(px(column.preferred + pad))
                            .flex_grow(0.0)
                            .flex_shrink(1.0)
                            .min_w(px(column.min + pad))
                            .px(px(CELL_PAD_X))
                            .py(px(CELL_PAD_Y))
                            .when(ix != last, |d| d.hairline_r(hw).border_color(t.line_base))
                            .child(cell);
                        match column.align {
                            ColumnAlign::Start => cell,
                            ColumnAlign::Center => cell.text_center(),
                            ColumnAlign::End => cell.text_right(),
                        }
                    },
                ))
        };
        let header = row(self.header, true);
        let body = self.rows.into_iter().map(|cells| row(cells, false));
        div()
            .w_full()
            .flex()
            .flex_col()
            .type_xs()
            .child(
                div()
                    .id(self.id)
                    .w_full()
                    // A table of short cells is as wide as they are, no wider
                    // (the 2px is the box's own border).
                    .max_w(px(natural + 2.0))
                    .overflow_x_scroll()
                    // Only sideways wheel input scrolls the table, so the
                    // transcript still scrolls when the pointer is over it.
                    .restrict_scroll_to_axis()
                    .rounded(px(radius::MD))
                    .hairline(hw)
                    .border_color(t.line_base)
                    .child(
                        div()
                            .w_full()
                            .min_w(px(floor))
                            .flex()
                            .flex_col()
                            .child(header)
                            .children(body),
                    ),
            )
            .children(self.note.map(|note| {
                div()
                    .pt(px(space::TIGHT))
                    .type_2xs()
                    .text_color(t.fg_tertiary)
                    .child(note)
            }))
    }
}
