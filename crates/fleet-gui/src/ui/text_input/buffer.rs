//! The editing model behind `TextInput`: text, selection and IME marking, with
//! every operation a pure function of them. No GPUI, so it is unit tested.
//!
//! Offsets are UTF-8 byte offsets on grapheme boundaries (the platform input
//! handler speaks UTF-16; [`EditBuffer::to_utf16`] and
//! [`EditBuffer::from_utf16`] convert).

use std::ops::Range;

use unicode_segmentation::UnicodeSegmentation as _;

/// Text with a selection. See the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EditBuffer {
    text: String,
    selection: Range<usize>,
    reversed: bool,
    marked: Option<Range<usize>>,
}

impl EditBuffer {
    /// An empty buffer.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The text.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Whether there is no text.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    /// The selection (empty = a caret).
    #[must_use]
    pub fn selection(&self) -> Range<usize> {
        self.selection.clone()
    }

    /// Whether the selection was made right to left.
    #[must_use]
    pub const fn reversed(&self) -> bool {
        self.reversed
    }

    /// The IME composition range, if any.
    #[must_use]
    pub fn marked(&self) -> Option<Range<usize>> {
        self.marked.clone()
    }

    /// Whether nothing is selected.
    #[must_use]
    pub const fn is_caret(&self) -> bool {
        self.selection.start >= self.selection.end
    }

    /// The caret: the moving end of the selection.
    #[must_use]
    pub fn cursor(&self) -> usize {
        if self.reversed {
            self.selection.start
        } else {
            self.selection.end
        }
    }

    /// The selected text.
    #[must_use]
    pub fn selected_text(&self) -> &str {
        &self.text[self.selection.clone()]
    }

    /// Replaces everything and puts the caret at the end.
    pub fn set_text(&mut self, text: &str) {
        self.text.clear();
        self.text.push_str(text);
        let end = self.text.len();
        self.selection = end..end;
        self.reversed = false;
        self.marked = None;
    }

    /// Replaces `range` (default: the composition, else the selection) with
    /// `new_text` and puts the caret after it.
    pub fn replace(&mut self, range: Option<Range<usize>>, new_text: &str) {
        let range = self.clamp(
            range
                .or_else(|| self.marked.clone())
                .unwrap_or_else(|| self.selection.clone()),
        );
        self.text.replace_range(range.clone(), new_text);
        let caret = range.start + new_text.len();
        self.selection = caret..caret;
        self.reversed = false;
        self.marked = None;
    }

    /// IME: replaces like [`Self::replace`] but keeps the new text marked as an
    /// uncommitted composition, selecting `inner` (relative to the new text).
    pub fn replace_and_mark(
        &mut self,
        range: Option<Range<usize>>,
        new_text: &str,
        inner: Option<Range<usize>>,
    ) {
        let range = self.clamp(
            range
                .or_else(|| self.marked.clone())
                .unwrap_or_else(|| self.selection.clone()),
        );
        self.text.replace_range(range.clone(), new_text);
        let end = range.start + new_text.len();
        self.marked = (!new_text.is_empty()).then_some(range.start..end);
        self.selection = match inner {
            Some(r) => {
                let s = range.start + r.start.min(new_text.len());
                let e = range.start + r.end.min(new_text.len());
                s.min(e)..s.max(e)
            }
            None => end..end,
        };
        self.reversed = false;
    }

    /// Ends the composition, keeping its text.
    pub fn unmark(&mut self) {
        self.marked = None;
    }

    /// Inserts `text` at the caret, replacing the selection.
    pub fn insert(&mut self, text: &str) {
        self.replace(None, text);
    }

    fn clamp(&self, range: Range<usize>) -> Range<usize> {
        let end = range.end.min(self.text.len());
        let start = range.start.min(end);
        start..end
    }

    // -- deleting -------------------------------------------------------------

    /// Deletes the selection, or the grapheme before the caret.
    pub fn backspace(&mut self) {
        if self.is_caret() {
            let from = self.prev_boundary(self.cursor());
            self.selection = from..self.cursor();
            self.reversed = false;
        }
        self.replace(None, "");
    }

    /// Deletes the selection, or the grapheme after the caret.
    pub fn delete(&mut self) {
        if self.is_caret() {
            let to = self.next_boundary(self.cursor());
            self.selection = self.cursor()..to;
            self.reversed = false;
        }
        self.replace(None, "");
    }

    /// Deletes the selection, or back to the start of the previous word.
    pub fn delete_word_left(&mut self) {
        if self.is_caret() {
            self.selection = self.word_left(self.cursor())..self.cursor();
            self.reversed = false;
        }
        self.replace(None, "");
    }

    /// Deletes the selection, or forward to the end of the next word.
    pub fn delete_word_right(&mut self) {
        if self.is_caret() {
            self.selection = self.cursor()..self.word_right(self.cursor());
            self.reversed = false;
        }
        self.replace(None, "");
    }

    // -- moving ---------------------------------------------------------------

    /// Moves the caret to `offset`; with `extend` the selection grows to it.
    pub fn move_to(&mut self, offset: usize, extend: bool) {
        let offset = self.snap(offset);
        if !extend {
            self.selection = offset..offset;
            self.reversed = false;
            return;
        }
        let anchor = if self.reversed {
            self.selection.end
        } else {
            self.selection.start
        };
        self.reversed = offset < anchor;
        self.selection = offset.min(anchor)..offset.max(anchor);
    }

    /// One grapheme left; a plain move with a selection collapses to its start.
    pub fn left(&mut self, extend: bool) {
        if !extend && !self.is_caret() {
            self.move_to(self.selection.start, false);
        } else {
            self.move_to(self.prev_boundary(self.cursor()), extend);
        }
    }

    /// One grapheme right; a plain move with a selection collapses to its end.
    pub fn right(&mut self, extend: bool) {
        if !extend && !self.is_caret() {
            self.move_to(self.selection.end, false);
        } else {
            self.move_to(self.next_boundary(self.cursor()), extend);
        }
    }

    /// One word left.
    pub fn word_left_by(&mut self, extend: bool) {
        self.move_to(self.word_left(self.cursor()), extend);
    }

    /// One word right.
    pub fn word_right_by(&mut self, extend: bool) {
        self.move_to(self.word_right(self.cursor()), extend);
    }

    /// Start of the caret's (logical) line.
    pub fn home(&mut self, extend: bool) {
        self.move_to(self.line_start(self.cursor()), extend);
    }

    /// End of the caret's (logical) line.
    pub fn end(&mut self, extend: bool) {
        self.move_to(self.line_end(self.cursor()), extend);
    }

    /// Selects everything.
    pub fn select_all(&mut self) {
        self.selection = 0..self.text.len();
        self.reversed = false;
    }

    /// Selects the word around `offset`.
    pub fn select_word_at(&mut self, offset: usize) {
        let offset = self.snap(offset);
        let start = self
            .text
            .split_word_bound_indices()
            .take_while(|(i, _)| *i <= offset)
            .last()
            .map_or(0, |(i, _)| i);
        let end = self
            .text
            .split_word_bound_indices()
            .find(|(i, w)| i + w.len() > offset)
            .map_or(self.text.len(), |(i, w)| i + w.len());
        self.selection = start.min(end)..end.max(start);
        self.reversed = false;
    }

    /// Selects the logical line around `offset`.
    pub fn select_line_at(&mut self, offset: usize) {
        let offset = self.snap(offset);
        self.selection = self.line_start(offset)..self.line_end(offset);
        self.reversed = false;
    }

    // -- boundaries -----------------------------------------------------------

    /// The nearest grapheme boundary at or before `offset`.
    #[must_use]
    pub fn snap(&self, offset: usize) -> usize {
        let offset = offset.min(self.text.len());
        if self.text.is_char_boundary(offset) {
            // Not necessarily a grapheme boundary, but never a panic; moves
            // and edits re-align to graphemes.
            offset
        } else {
            self.prev_boundary(offset)
        }
    }

    /// The grapheme boundary before `offset`.
    #[must_use]
    pub fn prev_boundary(&self, offset: usize) -> usize {
        self.text
            .grapheme_indices(true)
            .rev()
            .find_map(|(i, _)| (i < offset).then_some(i))
            .unwrap_or(0)
    }

    /// The grapheme boundary after `offset`.
    #[must_use]
    pub fn next_boundary(&self, offset: usize) -> usize {
        self.text
            .grapheme_indices(true)
            .find_map(|(i, _)| (i > offset).then_some(i))
            .unwrap_or(self.text.len())
    }

    /// Start of the previous word (or the start of the text).
    #[must_use]
    pub fn word_left(&self, offset: usize) -> usize {
        self.text
            .split_word_bound_indices()
            .rev()
            .find(|(i, w)| *i < offset && w.chars().any(char::is_alphanumeric))
            .map_or(0, |(i, _)| i)
    }

    /// End of the next word (or the end of the text).
    #[must_use]
    pub fn word_right(&self, offset: usize) -> usize {
        self.text
            .split_word_bound_indices()
            .find(|(i, w)| i + w.len() > offset && w.chars().any(char::is_alphanumeric))
            .map_or(self.text.len(), |(i, w)| i + w.len())
    }

    /// Start of the logical line containing `offset`.
    #[must_use]
    pub fn line_start(&self, offset: usize) -> usize {
        self.text[..offset.min(self.text.len())]
            .rfind('\n')
            .map_or(0, |i| i + 1)
    }

    /// End of the logical line containing `offset` (before its newline).
    #[must_use]
    pub fn line_end(&self, offset: usize) -> usize {
        let offset = offset.min(self.text.len());
        self.text[offset..]
            .find('\n')
            .map_or(self.text.len(), |i| offset + i)
    }

    // -- UTF-16 (the platform input protocol) -----------------------------------

    /// UTF-8 offset to UTF-16 offset.
    #[must_use]
    pub fn to_utf16(&self, offset: usize) -> usize {
        self.text[..offset.min(self.text.len())]
            .chars()
            .map(char::len_utf16)
            .sum()
    }

    /// UTF-16 offset to UTF-8 offset.
    #[must_use]
    pub fn from_utf16(&self, offset: usize) -> usize {
        let (mut utf16, mut utf8) = (0, 0);
        for ch in self.text.chars() {
            if utf16 >= offset {
                break;
            }
            utf16 += ch.len_utf16();
            utf8 += ch.len_utf8();
        }
        utf8
    }

    /// UTF-8 range to UTF-16 range.
    #[must_use]
    pub fn range_to_utf16(&self, range: &Range<usize>) -> Range<usize> {
        self.to_utf16(range.start)..self.to_utf16(range.end)
    }

    /// UTF-16 range to UTF-8 range.
    #[must_use]
    pub fn range_from_utf16(&self, range: &Range<usize>) -> Range<usize> {
        self.from_utf16(range.start)..self.from_utf16(range.end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn buf(text: &str) -> EditBuffer {
        let mut b = EditBuffer::new();
        b.set_text(text);
        b
    }

    #[test]
    fn typing_inserts_at_the_caret_and_replaces_a_selection() {
        let mut b = buf("hello");
        b.move_to(0, false);
        b.insert(">> ");
        assert_eq!(b.text(), ">> hello");
        assert_eq!(b.cursor(), 3);
        b.move_to(3, false);
        b.move_to(8, true);
        b.insert("bye");
        assert_eq!(b.text(), ">> bye");
    }

    #[test]
    fn backspace_and_delete_remove_whole_graphemes() {
        // A flag is two scalar values, an e-acute with a combining mark is two.
        let mut b = buf("a🇺🇸e\u{301}");
        b.backspace();
        assert_eq!(b.text(), "a🇺🇸");
        b.backspace();
        assert_eq!(b.text(), "a");
        b.move_to(0, false);
        b.delete();
        assert_eq!(b.text(), "");
        b.delete();
        b.backspace();
        assert_eq!(b.text(), "");
    }

    #[test]
    fn selection_extends_in_both_directions_and_reports_reversal() {
        let mut b = buf("abcdef");
        b.move_to(3, false);
        b.left(true);
        b.left(true);
        assert_eq!(b.selection(), 1..3);
        assert!(b.reversed());
        assert_eq!(b.cursor(), 1);
        b.right(true);
        b.right(true);
        b.right(true);
        assert_eq!(b.selection(), 3..4);
        assert!(!b.reversed());
        assert_eq!(b.selected_text(), "d");
    }

    #[test]
    fn a_plain_arrow_collapses_the_selection_to_its_edge() {
        let mut b = buf("abcdef");
        b.move_to(1, false);
        b.move_to(4, true);
        b.left(false);
        assert_eq!(b.selection(), 1..1);
        b.move_to(4, true);
        b.right(false);
        assert_eq!(b.selection(), 4..4);
    }

    #[test]
    fn words_move_and_delete() {
        let mut b = buf("fn main() { run(); }");
        b.word_left_by(false);
        assert_eq!(b.cursor(), 12);
        b.word_left_by(true);
        assert_eq!(b.selected_text(), "main() { ");
        let mut b = buf("hello big world");
        b.delete_word_left();
        assert_eq!(b.text(), "hello big ");
        b.delete_word_left();
        assert_eq!(b.text(), "hello ");
        b.move_to(0, false);
        b.delete_word_right();
        assert_eq!(b.text(), " ");
    }

    #[test]
    fn home_and_end_use_the_logical_line() {
        let mut b = buf("one\ntwo\nthree");
        b.move_to(5, false);
        b.home(false);
        assert_eq!(b.cursor(), 4);
        b.end(false);
        assert_eq!(b.cursor(), 7);
        b.move_to(0, false);
        b.end(true);
        assert_eq!(b.selected_text(), "one");
    }

    #[test]
    fn double_and_triple_click_select_a_word_and_a_line() {
        let mut b = buf("alpha beta\ngamma");
        b.select_word_at(7);
        assert_eq!(b.selected_text(), "beta");
        b.select_line_at(12);
        assert_eq!(b.selected_text(), "gamma");
    }

    #[test]
    fn ime_composition_replaces_the_marked_text() {
        let mut b = buf("ab");
        b.move_to(1, false);
        b.replace_and_mark(None, "ni", Some(2..2));
        assert_eq!(b.text(), "anib");
        assert_eq!(b.marked(), Some(1..3));
        // The next update replaces the composition, not the caret position.
        b.replace_and_mark(None, "你", None);
        assert_eq!(b.text(), "a你b");
        assert_eq!(b.marked(), Some(1..4));
        b.replace(None, "你好");
        assert_eq!(b.text(), "a你好b");
        assert_eq!(b.marked(), None);
    }

    #[test]
    fn utf16_offsets_round_trip() {
        let b = buf("a😀b");
        assert_eq!(b.to_utf16(5), 3);
        assert_eq!(b.from_utf16(3), 5);
        assert_eq!(b.range_from_utf16(&(1..3)), 1..5);
        assert_eq!(b.range_to_utf16(&(1..5)), 1..3);
    }

    #[test]
    fn out_of_range_offsets_never_panic() {
        let mut b = buf("é");
        b.move_to(1, false); // inside the two-byte char
        b.insert("x");
        assert!(b.text().is_char_boundary(b.cursor()));
        b.replace(Some(0..99), "z");
        assert_eq!(b.text(), "z");
    }
}
