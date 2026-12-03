//! The pure geometry of text over wrapped rows: which visual rows a selected
//! byte range touches, where in a row a highlight starts and ends, which row
//! a caret at a soft wrap belongs to, and where a drag that left the input
//! points. No text system, so it is unit tested; `Shaped` feeds it the rows.

use std::ops::Range;

use gpui::{Pixels, px};

/// One visual row of the shaped text: a whole paragraph, or one soft-wrapped
/// piece of one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct VisualRow {
    /// The bytes of the row. A soft-wrapped row ends where the next begins; a
    /// paragraph's last row ends before its `\n`.
    pub range: Range<usize>,
    /// The paragraph continues on the next row (the row ended by soft wrap).
    pub soft_wrapped: bool,
    /// A `\n` follows the row (it is not the last row of the text).
    pub newline: bool,
}

/// The highlighted part of one visual row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RowSpan {
    /// Index of the row, counted from the top of the text.
    pub row: usize,
    /// First selected byte in the row (the row's start, if the selection
    /// began above it).
    pub start: usize,
    /// End of the selected bytes in the row.
    pub end: usize,
    /// The highlight runs to the right edge: the row soft-wrapped, and the
    /// selection goes through its end.
    pub to_edge: bool,
    /// The `\n` after the row is selected too: the highlight is extended past
    /// the text so a selected line break shows.
    pub newline: bool,
}

/// The rows `selection` touches, top to bottom. The selection is the
/// normalised byte range (start before end), never the anchor and head.
pub(super) fn selection_spans(rows: &[VisualRow], selection: &Range<usize>) -> Vec<RowSpan> {
    if selection.start >= selection.end {
        return Vec::new();
    }
    rows.iter()
        .enumerate()
        .filter_map(|(row, r)| {
            let start = selection.start.max(r.range.start);
            let end = selection.end.min(r.range.end);
            let has_text = start < end;
            let newline =
                r.newline && selection.start <= r.range.end && selection.end > r.range.end;
            (has_text || newline).then_some(RowSpan {
                row,
                start,
                end: end.max(start),
                to_edge: has_text && r.soft_wrapped && end == r.range.end,
                newline,
            })
        })
        .collect()
}

/// The x of byte `offset` within the row that starts at `row_start`, given
/// `measure`, the shaped line's own x for an offset.
///
/// GPUI's `position_for_index` attributes the offset where a soft wrap begins
/// to the end of the row above it, so it must not be asked for the start of a
/// row: that is x 0 by definition.
pub(super) fn x_in_row(
    offset: usize,
    row_start: usize,
    measure: impl FnOnce(usize) -> Pixels,
) -> Pixels {
    if offset <= row_start {
        px(0.)
    } else {
        measure(offset)
    }
}

/// Which side of a soft wrap a caret sits on when its offset is the start of
/// one row and the end of the row above (the same byte, two places on screen).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Affinity {
    /// The caret sticks to the text before it: at the end of the row above.
    /// This is what GPUI reports for such an offset.
    #[default]
    Upstream,
    /// The caret sticks to the text after it: at x 0 of the row below.
    Downstream,
}

/// The row a caret at `offset` is drawn on.
///
/// Only a soft-wrap boundary is ambiguous; everywhere else the row is the one
/// holding the offset. An empty `rows` has row 0.
pub(super) fn caret_row(rows: &[VisualRow], offset: usize, affinity: Affinity) -> usize {
    let ix = rows
        .partition_point(|r| r.range.end < offset)
        .min(rows.len().saturating_sub(1));
    match rows.get(ix) {
        Some(row)
            if affinity == Affinity::Downstream && row.soft_wrapped && row.range.end == offset =>
        {
            ix + 1
        }
        _ => ix,
    }
}

/// Where Home goes from a caret at `offset`: the start of its visual row.
pub(super) fn row_start(rows: &[VisualRow], offset: usize, affinity: Affinity) -> usize {
    rows.get(caret_row(rows, offset, affinity))
        .map_or(offset, |r| r.range.start)
}

/// Where End goes from a caret at `offset`: the end of its visual row.
pub(super) fn row_end(rows: &[VisualRow], offset: usize, affinity: Affinity) -> usize {
    rows.get(caret_row(rows, offset, affinity))
        .map_or(offset, |r| r.range.end)
}

/// The index of the row at `y` below the top of a paragraph (negative is the
/// first row).
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a row index; negatives are clamped first"
)]
pub(super) fn row_index(y: Pixels, line_height: Pixels) -> usize {
    (y / line_height).max(0.).floor() as usize
}

/// How far a drag pointer is past the top or bottom of the visible text.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Beyond {
    /// Above the top edge, by this much.
    Above(Pixels),
    /// Below the bottom edge, by this much.
    Below(Pixels),
}

/// Where the pointer at `y` (from the top of the view) is relative to a view
/// `view` tall, if outside it.
pub(super) fn beyond(y: Pixels, view: Pixels) -> Option<Beyond> {
    if y < px(0.) {
        Some(Beyond::Above(-y))
    } else if y >= view {
        Some(Beyond::Below(y - view))
    } else {
        None
    }
}

/// The y within the content that a drag selects up to, for a pointer at `y`
/// from the top of a view `view` tall showing `content` scrolled by `scroll`.
///
/// Inside the view that is the pointer's own row. Outside it is the nearest
/// fully visible row, so the caret never needs the view to jump to show it,
/// and once the content cannot scroll further that way, the edge of the text
/// itself: its start above, its end below.
pub(super) fn drag_target_y(
    y: Pixels,
    view: Pixels,
    scroll: Pixels,
    content: Pixels,
    line_height: Pixels,
) -> Pixels {
    match beyond(y, view) {
        None => scroll + y,
        Some(Beyond::Above(_)) if scroll <= px(0.) => px(-1.),
        Some(Beyond::Above(_)) => line_height * (scroll / line_height).ceil() + line_height / 2.,
        Some(Beyond::Below(_)) if scroll + view >= content => content,
        Some(Beyond::Below(_)) => {
            let bottom = line_height * ((scroll + view) / line_height).floor();
            (bottom - line_height / 2.).max(scroll)
        }
    }
}

/// How far one auto-scroll tick moves the text when the pointer is `overshoot`
/// past the edge: a crawl at the edge, faster the further out, never more than
/// a row and a half.
pub(super) fn autoscroll_step(overshoot: Pixels, line_height: Pixels) -> Pixels {
    (line_height * 0.25 + overshoot * 0.1).min(line_height * 1.5)
}

/// The offset the text is drawn at in one layout.
///
/// `held` is the offset the input holds, which a wheel or a drag may have
/// moved; it is clamped to the text. `caret` is the caret's y and the row
/// height, but only when the caret has been asked for (an edit, a move, the
/// field gaining the keyboard): then the offset moves the least it takes to
/// show that row. A scroll asks for nothing, so the offset it set stands.
pub(super) fn scroll_for_layout(
    held: Pixels,
    overflow: Pixels,
    view: Pixels,
    caret: Option<(Pixels, Pixels)>,
) -> Pixels {
    let mut scroll = held.clamp(px(0.), overflow);
    if let Some((y, row)) = caret {
        if y < scroll {
            scroll = y;
        } else if y + row > scroll + view {
            scroll = y + row - view;
        }
    }
    scroll.clamp(px(0.), overflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows of `text` where every paragraph is cut into pieces of at most
    /// `width` bytes (on char boundaries), as a soft wrap would.
    fn rows_of(text: &str, width: usize) -> Vec<VisualRow> {
        let paragraphs: Vec<&str> = text.split('\n').collect();
        let mut rows = Vec::new();
        let mut at = 0;
        for (p, paragraph) in paragraphs.iter().enumerate() {
            let mut cuts = vec![0];
            let mut piece = 0;
            for (i, c) in paragraph.char_indices() {
                if piece + c.len_utf8() > width {
                    cuts.push(i);
                    piece = 0;
                }
                piece += c.len_utf8();
            }
            cuts.push(paragraph.len());
            let pieces = cuts.len() - 1;
            for (k, w) in cuts.windows(2).enumerate() {
                rows.push(VisualRow {
                    range: at + w[0]..at + w[1],
                    soft_wrapped: k + 1 < pieces,
                    newline: k + 1 == pieces && p + 1 < paragraphs.len(),
                });
            }
            at += paragraph.len() + 1;
        }
        rows
    }

    fn span(row: usize, start: usize, end: usize, to_edge: bool, newline: bool) -> RowSpan {
        RowSpan {
            row,
            start,
            end,
            to_edge,
            newline,
        }
    }

    #[test]
    fn a_caret_touches_no_row() {
        let rows = rows_of("abc\ndef", 10);
        assert_eq!(selection_spans(&rows, &(2..2)), Vec::new());
    }

    #[test]
    fn a_selection_over_explicit_lines_covers_each_row_and_its_break() {
        // rows: "alpha" 0..5, "bravo" 6..11, "charlie" 12..19
        let rows = rows_of("alpha\nbravo\ncharlie", 100);
        let spans = selection_spans(&rows, &(8..15));
        assert_eq!(
            spans,
            [span(1, 8, 11, false, true), span(2, 12, 15, false, false)]
        );
    }

    #[test]
    fn a_reversed_range_paints_nothing_instead_of_a_shifted_highlight() {
        // The buffer hands over the normalised range whichever way the drag
        // went (`EditBuffer::move_to`); a range that is not normalised is
        // empty, so it can never paint rows above the ones selected.
        let rows = rows_of("alpha\nbravo\ncharlie", 100);
        let reversed = Range { start: 15, end: 8 };
        assert_eq!(selection_spans(&rows, &reversed), Vec::new());
        assert_eq!(selection_spans(&rows, &(8..15)).len(), 2);
    }

    #[test]
    fn a_soft_wrapped_paragraph_highlights_every_row_to_the_edge() {
        // "abcdefghij" cut at 4: rows 0..4, 4..8, 8..10; then "xyz".
        let rows = rows_of("abcdefghij\nxyz", 4);
        let spans = selection_spans(&rows, &(2..13));
        assert_eq!(
            spans,
            [
                span(0, 2, 4, true, false),
                span(1, 4, 8, true, false),
                span(2, 8, 10, false, true),
                span(3, 11, 13, false, false),
            ]
        );
    }

    #[test]
    fn a_selection_ending_on_a_wrap_boundary_leaves_the_next_row_alone() {
        let rows = rows_of("abcdefghij", 4);
        // 1..4 stops where row 1 begins: only row 0, to the edge.
        assert_eq!(
            selection_spans(&rows, &(1..4)),
            [span(0, 1, 4, true, false)]
        );
        // 4..6 starts where row 1 begins: only row 1.
        assert_eq!(
            selection_spans(&rows, &(4..6)),
            [span(1, 4, 6, false, false)]
        );
    }

    #[test]
    fn a_blank_line_shows_when_its_break_is_selected() {
        let rows = rows_of("a\n\nb", 10);
        // rows: "a" 0..1, "" 2..2, "b" 3..4
        let spans = selection_spans(&rows, &(1..4));
        assert_eq!(
            spans,
            [
                span(0, 1, 1, false, true),
                span(1, 2, 2, false, true),
                span(2, 3, 4, false, false),
            ]
        );
    }

    #[test]
    fn the_last_row_without_a_trailing_newline_has_no_break() {
        let rows = rows_of("one\ntwo", 10);
        assert_eq!(
            selection_spans(&rows, &(4..7)),
            [span(1, 4, 7, false, false)]
        );
        // With a trailing newline the empty last row exists and is not
        // extended: there is no break after it.
        let rows = rows_of("one\n", 10);
        assert_eq!(
            selection_spans(&rows, &(0..4)),
            [span(0, 0, 3, false, true)]
        );
    }

    #[test]
    fn multi_byte_text_is_measured_in_bytes() {
        // "héllo" is 6 bytes, "日本語" 9. Rows hold at most 4 bytes.
        let text = "héllo\n日本語";
        let rows = rows_of(text, 4);
        assert_eq!(
            rows.iter().map(|r| r.range.clone()).collect::<Vec<_>>(),
            [0..4, 4..6, 7..10, 10..13, 13..16]
        );
        // From inside "é" to the end of the second CJK row.
        let spans = selection_spans(&rows, &(1..13));
        assert_eq!(
            spans.iter().map(|s| s.row).collect::<Vec<_>>(),
            [0, 1, 2, 3]
        );
        assert_eq!(spans[0], span(0, 1, 4, true, false));
        assert_eq!(spans[1], span(1, 4, 6, false, true));
        assert_eq!(spans[3], span(3, 10, 13, true, false));
    }

    /// A stand-in for GPUI's `position_for_index`: ten pixels per byte, but
    /// the offset where a row begins reports the end of the row above.
    fn gpui_like(rows: &[VisualRow], offset: usize) -> Pixels {
        let ix = rows
            .iter()
            .position(|r| offset <= r.range.end)
            .unwrap_or(rows.len() - 1);
        let bytes = u8::try_from(offset.saturating_sub(rows[ix].range.start)).unwrap();
        px(10. * f32::from(bytes))
    }

    #[test]
    fn the_start_of_a_row_is_x_zero_not_the_end_of_the_row_above() {
        let rows = rows_of("abcdefghij", 4);
        // The quirk this guards against: 4 is the start of row 1 but GPUI
        // measures it as the end of row 0.
        assert_eq!(gpui_like(&rows, 4), px(40.));
        assert_eq!(x_in_row(4, 4, |o| gpui_like(&rows, o)), px(0.));
        assert_eq!(x_in_row(0, 0, |o| gpui_like(&rows, o)), px(0.));
        assert_eq!(x_in_row(6, 4, |o| gpui_like(&rows, o)), px(20.));
        // The end of a row is still the end of that row.
        assert_eq!(x_in_row(8, 4, |o| gpui_like(&rows, o)), px(40.));
    }

    use Affinity::{Downstream, Upstream};

    #[test]
    fn a_wrap_boundary_caret_is_on_the_row_its_affinity_names() {
        // rows: 0..4, 4..8, 8..10
        let rows = rows_of("abcdefghij", 4);
        assert_eq!(caret_row(&rows, 4, Upstream), 0);
        assert_eq!(caret_row(&rows, 4, Downstream), 1);
        assert_eq!(caret_row(&rows, 8, Upstream), 1);
        assert_eq!(caret_row(&rows, 8, Downstream), 2);
    }

    #[test]
    fn affinity_changes_nothing_away_from_a_wrap_boundary() {
        let rows = rows_of("abcdefghij", 4);
        for offset in [0, 1, 3, 5, 7, 9] {
            assert_eq!(
                caret_row(&rows, offset, Upstream),
                caret_row(&rows, offset, Downstream),
                "offset {offset}"
            );
        }
        // The very end of the text is the end of its last row, whichever way.
        assert_eq!(caret_row(&rows, 10, Upstream), 2);
        assert_eq!(caret_row(&rows, 10, Downstream), 2);
        assert_eq!(caret_row(&rows, 0, Downstream), 0);
    }

    #[test]
    fn a_paragraph_end_is_not_a_wrap_boundary() {
        // "ab" 0..2 ends at a line break, not a soft wrap: the caret after it
        // stays on its row, and the next paragraph starts at 3.
        let rows = rows_of("ab\ncd", 10);
        assert_eq!(caret_row(&rows, 2, Downstream), 0);
        assert_eq!(caret_row(&rows, 3, Upstream), 1);
        assert_eq!(caret_row(&rows, 3, Downstream), 1);
        // A blank line is its own row.
        let rows = rows_of("a\n\nb", 10);
        assert_eq!(caret_row(&rows, 2, Downstream), 1);
    }

    #[test]
    fn no_rows_means_row_zero() {
        assert_eq!(caret_row(&[], 0, Downstream), 0);
        assert_eq!(row_start(&[], 3, Downstream), 3);
        assert_eq!(row_end(&[], 3, Upstream), 3);
    }

    #[test]
    fn home_and_end_work_on_the_visual_row() {
        let rows = rows_of("abcdefghij\nxyz", 4);
        // rows: 0..4, 4..8, 8..10, 11..14
        assert_eq!(row_start(&rows, 6, Upstream), 4);
        assert_eq!(row_end(&rows, 6, Upstream), 8);
        assert_eq!(row_start(&rows, 9, Downstream), 8);
        assert_eq!(row_end(&rows, 9, Downstream), 10);
        assert_eq!(row_start(&rows, 12, Upstream), 11);
        assert_eq!(row_end(&rows, 12, Upstream), 14);
    }

    #[test]
    fn home_and_end_at_a_wrap_boundary_follow_the_row_the_caret_is_drawn_on() {
        let rows = rows_of("abcdefghij", 4);
        // Offset 4 drawn at the end of row 0: Home is 0, End stays put.
        assert_eq!(row_start(&rows, 4, Upstream), 0);
        assert_eq!(row_end(&rows, 4, Upstream), 4);
        // Drawn at the start of row 1: Home stays put, End is the row's end.
        assert_eq!(row_start(&rows, 4, Downstream), 4);
        assert_eq!(row_end(&rows, 4, Downstream), 8);
    }

    #[test]
    fn row_index_floors_and_never_goes_negative() {
        assert_eq!(row_index(px(0.), px(20.)), 0);
        assert_eq!(row_index(px(19.9), px(20.)), 0);
        assert_eq!(row_index(px(20.), px(20.)), 1);
        assert_eq!(row_index(px(-5.), px(20.)), 0);
    }

    #[test]
    fn beyond_is_none_inside_and_measures_the_overshoot_outside() {
        let view = px(60.);
        assert_eq!(beyond(px(0.), view), None);
        assert_eq!(beyond(px(59.), view), None);
        assert_eq!(beyond(px(-12.), view), Some(Beyond::Above(px(12.))));
        assert_eq!(beyond(px(60.), view), Some(Beyond::Below(px(0.))));
        assert_eq!(beyond(px(95.), view), Some(Beyond::Below(px(35.))));
    }

    #[test]
    fn a_drag_inside_the_view_selects_the_row_under_the_pointer() {
        assert_eq!(
            drag_target_y(px(30.), px(60.), px(40.), px(200.), px(20.)),
            px(70.)
        );
    }

    #[test]
    fn a_drag_past_the_text_selects_its_edge() {
        let (view, line) = (px(60.), px(20.));
        // Above, scrolled to the top: before the first row (the start).
        assert_eq!(
            drag_target_y(px(-30.), view, px(0.), px(200.), line),
            px(-1.)
        );
        // Below, scrolled to the bottom (200 - 60): the end of the content.
        assert_eq!(
            drag_target_y(px(90.), view, px(140.), px(200.), line),
            px(200.)
        );
        // Content that fits the view cannot scroll either way.
        assert_eq!(drag_target_y(px(90.), view, px(0.), px(30.), line), px(30.));
    }

    #[test]
    fn a_drag_past_a_scrolled_view_selects_the_nearest_fully_visible_row() {
        let (view, line, content) = (px(60.), px(20.), px(400.));
        for half_rows in 0..=32_u8 {
            // Scrolled by whole and half rows, never to either end.
            let scroll = px(10.) * f32::from(half_rows + 1);
            for y in [px(-40.), px(-1.), px(60.), px(200.)] {
                let target = drag_target_y(y, view, scroll, content, line);
                let top = line * (target / line).floor();
                assert!(
                    top >= scroll && top + line <= scroll + view,
                    "scroll {scroll:?}, pointer {y:?}: row {top:?} is not fully visible"
                );
            }
        }
    }

    #[test]
    fn autoscroll_crawls_at_the_edge_and_speeds_up_to_a_limit() {
        let line = px(20.);
        let at_edge = autoscroll_step(px(0.), line);
        assert!(at_edge > px(0.) && at_edge < line, "{at_edge:?}");
        assert!(autoscroll_step(px(40.), line) > at_edge);
        assert_eq!(autoscroll_step(px(10_000.), line), line * 1.5);
    }

    /// A 200-row text of 20px rows in a 160px view: 3840px of overflow.
    const LINE: f32 = 20.;
    const VIEW: f32 = 160.;
    const OVERFLOW: f32 = 3840.;

    #[test]
    fn a_scroll_that_no_caret_request_undoes_is_kept_at_either_end() {
        let (view, overflow) = (px(VIEW), px(OVERFLOW));
        // A wheel to the top, then layouts with nothing asked of the caret:
        // the top holds, however many frames pass.
        let mut scroll = px(0.);
        for _ in 0..3 {
            scroll = scroll_for_layout(scroll, overflow, view, None);
            assert_eq!(scroll, px(0.));
        }
        // And a wheel to the bottom from a caret at the start.
        assert_eq!(scroll_for_layout(overflow, overflow, view, None), overflow);
        // The offset is still kept to the text.
        assert_eq!(scroll_for_layout(px(-40.), overflow, view, None), px(0.));
        assert_eq!(scroll_for_layout(px(9000.), overflow, view, None), overflow);
    }

    #[test]
    fn a_caret_request_shows_the_caret_with_the_least_movement() {
        let (line, view, overflow) = (px(LINE), px(VIEW), px(OVERFLOW));
        // Typing at the end after a wheel to the top brings the view down to it.
        let end = Some((px(199. * LINE), line));
        assert_eq!(scroll_for_layout(px(0.), overflow, view, end), overflow);
        // A caret at the start after a wheel to the bottom brings the top back.
        let start = Some((px(0.), line));
        assert_eq!(scroll_for_layout(overflow, overflow, view, start), px(0.));
        // A caret already in view does not move the view.
        let inside = Some((px(900.), line));
        assert_eq!(
            scroll_for_layout(px(800.), overflow, view, inside),
            px(800.)
        );
        // One row below the view moves it by exactly one row.
        let below = Some((px(960.), line));
        assert_eq!(scroll_for_layout(px(800.), overflow, view, below), px(820.));
    }

    #[test]
    fn text_that_fits_the_view_never_scrolls() {
        let (line, view) = (px(LINE), px(VIEW));
        let no_overflow = px(0.);
        assert_eq!(scroll_for_layout(px(50.), no_overflow, view, None), px(0.));
        let caret = Some((px(10.), line));
        assert_eq!(scroll_for_layout(px(50.), no_overflow, view, caret), px(0.));
    }
}
