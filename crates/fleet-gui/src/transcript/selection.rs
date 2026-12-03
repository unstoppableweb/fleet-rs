//! Text selection over the transcript, like text on a page. No GPUI layout:
//! positions, ordering, word and line expansion, and the copied text.
//!
//! The transcript is virtualized, so a selection is anchored on model
//! positions, never on laid-out elements: a row's item, the index of a text
//! run within that row (runs are numbered in the order the row draws them),
//! and a byte offset into that run's text. Rows scrolled out of view stay
//! selected, and streamed text arriving below leaves the selection alone.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::ops::Range;
use std::rc::Rc;

use fleet_core::ItemId;
use unicode_segmentation::UnicodeSegmentation as _;

/// One selectable run of text: the `run`th run drawn in the row of `item`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RunKey {
    /// The row's item.
    pub item: ItemId,
    /// The run's index within the row, in drawing order.
    pub run: u32,
}

/// A place in the transcript's text: a byte offset into one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Spot {
    /// The run.
    pub key: RunKey,
    /// Byte offset into the run's text (clamped to its length where used).
    pub offset: usize,
}

/// How a triple click reads a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    /// Prose (a markdown paragraph, a heading, a cell, a label): a triple
    /// click selects the whole run.
    Prose,
    /// Lines (a code block, tool output, a system message): a triple click
    /// selects the line around the click.
    Lines,
}

/// What a copy writes before a run when text precedes it in the copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lead {
    /// A blank line: a new row, paragraph, heading or code block.
    Para,
    /// A line break: the next table row, plan entry or step row.
    Line,
    /// A tab: the next table cell.
    Tab,
    /// A space: a step row's detail after its label.
    Space,
    /// A fixed separator (`" · "` between summary chips).
    Sep(&'static str),
    /// A line break and `- `: the first run of a bulleted list item.
    Bullet,
    /// A line break and `N. `: the first run of a numbered list item.
    Number(u64),
}

/// A run as a copy reads it: what the row drew, keyed as it was drawn. Built
/// only while copying, never per frame.
#[derive(Debug, Clone)]
pub struct Collected {
    /// The run.
    pub key: RunKey,
    /// Displayed text, or an unpainted source anchor for glyphless user markdown.
    pub text: String,
    /// What goes before it when text precedes it.
    pub lead: Lead,
    /// Original user source, available only during a copy.
    pub(crate) source: Option<super::source::SourceRun>,
}

/// A spot with the model index of its row: what ordering compares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Placed {
    /// The row's index in the transcript model.
    pub ix: usize,
    /// The spot in that row.
    pub spot: Spot,
}

/// Run lengths by row item, in drawing order (see [`Ends::frozen`]).
pub type Frozen = Rc<HashMap<ItemId, Vec<usize>>>;

/// The selection's ends in transcript order: start <= end by (ix, run, offset).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ends {
    /// The first selected position.
    pub start: Placed,
    /// The position just after the selection.
    pub end: Placed,
    /// The rows Cmd+A held still (the last turn's, which can still grow), each
    /// with its runs' lengths then: text that streams into them afterwards, in any
    /// of their runs, is not selected.
    pub frozen: Option<Frozen>,
}

impl Ends {
    /// Selected byte range of run `key` in the row at model index `ix`, whose text is `len` bytes; None when the run is outside the selection. Runs strictly between the ends are wholly selected; the end runs are cut at their offsets (clamped to len). An empty run within the ends is `Some(0..0)` (a blank table cell still separates its neighbours in a copy); any other empty cut is None.
    pub fn range_in(&self, ix: usize, key: RunKey, len: usize) -> Option<Range<usize>> {
        let len = self
            .frozen
            .as_ref()
            .and_then(|rows| rows.get(&key.item))
            .zip(usize::try_from(key.run).ok())
            .and_then(|(lengths, run)| lengths.get(run))
            .map_or(len, |&then| then.min(len));
        let run_position = (ix, key.run);
        let start_position = (self.start.ix, self.start.spot.key.run);
        let end_position = (self.end.ix, self.end.spot.key.run);
        if run_position < start_position || run_position > end_position {
            return None;
        }

        let start = if run_position == start_position {
            self.start.spot.offset.min(len)
        } else {
            0
        };
        let end = if run_position == end_position {
            self.end.spot.offset.min(len)
        } else {
            len
        };
        // An empty run (a blank table cell) within the ends is selected as `0..0`,
        // so a copy keeps its separator.
        (start < end || len == 0).then_some(start..end)
    }

    /// Whether nothing is selected.
    pub fn is_empty(&self) -> bool {
        compare_placed(self.start, self.end) == Ordering::Equal
    }
}

/// The unit selected by a press.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    /// A caret position, expanded by individual text offsets.
    Char,
    /// A word, expanded by whole words.
    Word,
    /// A line or whole prose run, expanded by whole lines.
    Line,
}

/// A model-only selection anchored in transcript text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selection {
    anchor: Spot,
    anchor_extent: Option<Range<usize>>,
    head: Spot,
    head_extent: Option<Range<usize>>,
    unit: Unit,
    /// The rows Cmd+A held still, see [`Ends::frozen`].
    frozen: Option<Frozen>,
}

impl Selection {
    /// A press at `at` in a run showing `text` read as `flow`: clicks 1 = caret (empty), 2 = the word around it, 3+ = `Flow::Prose`: the whole run; `Flow::Lines`: the '\n'-delimited line around it (without the newline).
    pub fn press(at: Spot, text: &str, flow: Flow, clicks: usize) -> Self {
        let (unit, extent) = match clicks {
            0 | 1 => (Unit::Char, None),
            2 => (Unit::Word, Some(word_at(text, at.offset))),
            _ => (Unit::Line, Some(line_at(text, at.offset, flow))),
        };
        Self {
            anchor: at,
            anchor_extent: extent.clone(),
            head: at,
            head_extent: extent,
            unit,
            frozen: None,
        }
    }

    /// Moves the head to `at` (a drag, or shift-click), keeping the anchor. In Word/Line unit the selection grows by whole words/lines in the head's run (text/flow are that run's), and always keeps the whole anchor word/line selected whichever direction the head goes (like a browser double-click-drag).
    pub fn extend(&mut self, at: Spot, text: &str, flow: Flow) {
        self.head = at;
        self.frozen = None;
        self.head_extent = match self.unit {
            Unit::Char => None,
            Unit::Word => Some(word_at(text, at.offset)),
            Unit::Line => Some(line_at(text, at.offset, flow)),
        };
    }

    /// Everything between two concrete ends (Cmd+A); `last.offset` is the last run's length then.
    pub fn all(first: Spot, last: Spot) -> Self {
        Self {
            anchor: first,
            anchor_extent: None,
            head: last,
            head_extent: None,
            unit: Unit::Char,
            frozen: None,
        }
    }

    /// Holds `rows` (row item to its runs' lengths now, in drawing order) to those
    /// lengths, so text streamed into them later is not selected.
    #[must_use]
    pub fn with_rows(mut self, rows: HashMap<ItemId, Vec<usize>>) -> Self {
        self.frozen = Some(Rc::new(rows));
        self
    }

    /// The ordered ends, given each item's model index; None when either end's item is not loaded.
    pub fn ends(&self, index_of: impl Fn(ItemId) -> Option<usize>) -> Option<Ends> {
        let empty = 0..0;
        let anchor_extent = self.anchor_extent.as_ref().unwrap_or(&empty);
        let head_extent = self.head_extent.as_ref().unwrap_or(&empty);
        // Only the oldest items leave the model (it evicts them while following the
        // tail), so an end whose item is gone was the start: it becomes the first
        // loaded position. With both gone, nothing selected is loaded.
        let place = |spot: Spot, extent: &Range<usize>| {
            index_of(spot.key.item).map(|ix| (Placed { ix, spot }, extent.clone()))
        };
        let gone = |spot: Spot| {
            let key = RunKey { run: 0, ..spot.key };
            (
                Placed {
                    ix: 0,
                    spot: Spot { key, offset: 0 },
                },
                0..0,
            )
        };
        let ((anchor, anchor_extent), (head, head_extent)) = match (
            place(self.anchor, anchor_extent),
            place(self.head, head_extent),
        ) {
            (Some(anchor), Some(head)) => (anchor, head),
            (None, Some(head)) => (gone(self.anchor), head),
            (Some(anchor), None) => (anchor, gone(self.head)),
            (None, None) => return None,
        };
        let backwards = compare_placed(anchor, head) == Ordering::Greater;
        let ((mut start, start_extent), (mut end, end_extent)) = if backwards {
            ((head, head_extent), (anchor, anchor_extent))
        } else {
            ((anchor, anchor_extent), (head, head_extent))
        };
        // A word or line selection keeps whole units at both ends.
        if self.unit != Unit::Char {
            start.spot.offset = start_extent.start.min(start.spot.offset);
            end.spot.offset = end_extent.end.max(end.spot.offset);
        }
        Some(Ends {
            start,
            end,
            frozen: self.frozen.clone(),
        })
    }

    /// What a drag or Shift-click grows the selection by.
    pub fn unit(&self) -> Unit {
        self.unit
    }

    /// The anchor and the head (for tests and probes).
    pub fn anchor(&self) -> Spot {
        self.anchor
    }

    /// The anchor and the head (for tests and probes).
    pub fn head(&self) -> Spot {
        self.head
    }
}

/// The word around `offset` (unicode word bounds; offset snapped to a char boundary).
pub fn word_at(text: &str, offset: usize) -> Range<usize> {
    let offset = snap_before(text, offset);
    let start = text
        .split_word_bound_indices()
        .take_while(|(index, _)| *index <= offset)
        .last()
        .map_or(0, |(index, _)| index);
    let end = text
        .split_word_bound_indices()
        .find(|(index, word)| index + word.len() > offset)
        .map_or(text.len(), |(index, word)| index + word.len());
    start.min(end)..start.max(end)
}

/// The run (Prose) or the line (Lines) around `offset`.
pub fn line_at(text: &str, offset: usize, flow: Flow) -> Range<usize> {
    if flow == Flow::Prose {
        return 0..text.len();
    }
    let offset = snap_before(text, offset);
    let start = text[..offset].rfind('\n').map_or(0, |newline| newline + 1);
    let end = text[offset..]
        .find('\n')
        .map_or(text.len(), |newline| offset + newline);
    start..end
}

/// The copied text: user runs retain their original source; other runs copy displayed text. `rows` are in display order as (model index, the row's collected runs in drawing order). For each run with a non-empty selected range (via `ends.range_in`), write its lead if anything was written before (Para "\n\n", Line "\n", Tab "\t", Space " ", Sep(s) s, Bullet "\n- ", Number(n) "\n{n}. "), then the selected slice. Slices are cut on char boundaries (snap a cut inside a char outward so no partial char is written, never panic).
pub fn copy_text(ends: &Ends, rows: &[(usize, Vec<Collected>)]) -> String {
    let mut output = String::new();
    // Set by the first selected run, even an empty one: an empty first table cell
    // still owes the next cell its tab.
    let mut started = false;
    for (ix, runs) in rows {
        let mut runs = runs.iter().peekable();
        while let Some(run) = runs.next() {
            if run.source.is_some() {
                if let Some(text) = source_selection(ends, *ix, run, &mut runs) {
                    if started {
                        output.push_str("\n\n");
                    }
                    output.push_str(text);
                    started = true;
                }
                continue;
            }
            let Some(range) = ends.range_in(*ix, run.key, run.text.len()) else {
                continue;
            };
            let start = snap_before(&run.text, range.start);
            let end = snap_after(&run.text, range.end);
            let ends_here = (*ix, run.key.run) == (ends.end.ix, ends.end.spot.key.run);
            if !started && range.start == 0 && !ends_here {
                // A copy that starts at a list item's start and goes on past it
                // keeps its marker (a word double-clicked in it does not).
                match run.lead {
                    Lead::Bullet => output.push_str("- "),
                    Lead::Number(number) => {
                        let _ = write!(output, "{number}. ");
                    }
                    _ => {}
                }
            }
            if started {
                match run.lead {
                    Lead::Para => output.push_str("\n\n"),
                    Lead::Line => output.push('\n'),
                    Lead::Tab => output.push('\t'),
                    Lead::Space => output.push(' '),
                    Lead::Sep(separator) => output.push_str(separator),
                    Lead::Bullet => output.push_str("\n- "),
                    Lead::Number(number) => {
                        let _ = write!(output, "\n{number}. ");
                    }
                }
            }
            started = true;
            output.push_str(&run.text[start..end.max(start)]);
        }
    }
    output
}

/// Consumes the contiguous source-backed runs of a user bubble. Selection
/// offsets remain in displayed text; only the final copied slice uses source.
fn source_selection<'a>(
    ends: &Ends,
    ix: usize,
    run: &'a Collected,
    runs: &mut std::iter::Peekable<std::slice::Iter<'a, Collected>>,
) -> Option<&'a str> {
    let source = run.source.as_ref()?;
    let mut selected = None;
    let mut whole_start = false;
    let mut whole_end = false;
    let mut current = run;
    loop {
        if let Some(mapped) = &current.source
            && let Some(range) = ends.range_in(ix, current.key, current.text.len())
        {
            let start = mapped.visible.start + snap_before(&current.text, range.start);
            let end = mapped.visible.start + snap_after(&current.text, range.end);
            let selection = selected.get_or_insert_with(|| {
                whole_start = mapped.first && range.start == 0;
                start..end
            });
            selection.end = end;
            whole_end = mapped.last && range.end == current.text.len();
        }
        if runs.peek().is_some_and(|next| {
            next.source
                .as_ref()
                .is_some_and(|next| std::sync::Arc::ptr_eq(&source.source, &next.source))
        }) && let Some(next) = runs.next()
        {
            current = next;
        } else {
            break;
        }
    }
    selected.map(|visible| source.source.selected(visible, whole_start && whole_end))
}

fn snap_before(text: &str, offset: usize) -> usize {
    let offset = offset.min(text.len());
    if text.is_char_boundary(offset) {
        offset
    } else {
        text.char_indices()
            .take_while(|(index, _)| *index < offset)
            .last()
            .map_or(0, |(index, _)| index)
    }
}

fn snap_after(text: &str, offset: usize) -> usize {
    let offset = offset.min(text.len());
    if text.is_char_boundary(offset) {
        offset
    } else {
        text.char_indices()
            .find_map(|(index, _)| (index > offset).then_some(index))
            .unwrap_or(text.len())
    }
}

fn compare_placed(left: Placed, right: Placed) -> Ordering {
    (left.ix, left.spot.key.run, left.spot.offset).cmp(&(
        right.ix,
        right.spot.key.run,
        right.spot.offset,
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn key(item: ItemId, run: u32) -> RunKey {
        RunKey { item, run }
    }

    fn spot(item: ItemId, run: u32, offset: usize) -> Spot {
        Spot {
            key: key(item, run),
            offset,
        }
    }

    fn indexes(rows: &[(ItemId, usize)]) -> HashMap<ItemId, usize> {
        rows.iter().copied().collect()
    }

    #[test]
    fn ordering_across_rows_and_runs_handles_upward_drag() {
        let first = ItemId::new();
        let second = ItemId::new();
        let mut selection = Selection::press(spot(second, 1, 4), "last", Flow::Prose, 1);
        selection.extend(spot(first, 2, 3), "start", Flow::Prose);
        let by_index = indexes(&[(first, 0), (second, 1)]);
        let ends = selection.ends(|item| by_index.get(&item).copied()).unwrap();
        assert_eq!(
            ends.start,
            Placed {
                ix: 0,
                spot: spot(first, 2, 3)
            }
        );
        assert_eq!(
            ends.end,
            Placed {
                ix: 1,
                spot: spot(second, 1, 4)
            }
        );

        let mut within_row = Selection::press(spot(first, 3, 5), "end", Flow::Prose, 1);
        within_row.extend(spot(first, 0, 2), "begin", Flow::Prose);
        let ends = within_row.ends(|_| Some(7)).unwrap();
        assert_eq!(ends.start.spot, spot(first, 0, 2));
        assert_eq!(ends.end.spot, spot(first, 3, 5));
    }

    #[test]
    fn double_click_selects_unicode_word_or_punctuation_segment() {
        let item = ItemId::new();
        let text = "café, 世界!";
        let selection = Selection::press(spot(item, 0, 3), text, Flow::Prose, 2);
        let ends = selection.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.start.spot.offset, 0);
        assert_eq!(ends.end.spot.offset, "café".len());

        let punctuation = Selection::press(spot(item, 0, "café".len()), text, Flow::Prose, 2);
        let ends = punctuation.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.start.spot.offset, "café".len());
        assert_eq!(ends.end.spot.offset, "café,".len());
        assert_eq!(word_at(text, 8), "café, ".len().."café, 世".len());
    }

    #[test]
    fn triple_click_selects_run_or_line_including_final_line() {
        let item = ItemId::new();
        let prose = "whole run";
        let selection = Selection::press(spot(item, 0, 2), prose, Flow::Prose, 3);
        let ends = selection.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.start.spot.offset, 0);
        assert_eq!(ends.end.spot.offset, prose.len());

        let lines = "first\n最後";
        let selection = Selection::press(spot(item, 0, lines.len()), lines, Flow::Lines, 3);
        let ends = selection.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.start.spot.offset, "first\n".len());
        assert_eq!(ends.end.spot.offset, lines.len());
        assert_eq!(line_at(lines, 1, Flow::Lines), 0..5);
    }

    #[test]
    fn word_extension_keeps_anchor_word_when_dragging_backwards() {
        let item = ItemId::new();
        let text = "zero anchor later";
        let mut selection = Selection::press(spot(item, 0, 8), text, Flow::Prose, 2);
        selection.extend(spot(item, 0, 2), text, Flow::Prose);
        assert_eq!(selection.anchor(), spot(item, 0, 8));
        assert_eq!(selection.head(), spot(item, 0, 2));
        let ends = selection.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.start.spot.offset, 0);
        assert_eq!(ends.end.spot.offset, "zero anchor".len());
    }

    #[test]
    fn all_selects_from_first_spot_through_last_offset() {
        let first = ItemId::new();
        let last = ItemId::new();
        let selection = Selection::all(spot(first, 1, 2), spot(last, 3, 9));
        assert_eq!(selection.anchor(), spot(first, 1, 2));
        assert_eq!(selection.head(), spot(last, 3, 9));
        let by_index = indexes(&[(first, 0), (last, 4)]);
        let ends = selection.ends(|item| by_index.get(&item).copied()).unwrap();
        assert_eq!(ends.start.spot, spot(first, 1, 2));
        assert_eq!(ends.end.spot, spot(last, 3, 9));
    }

    #[test]
    fn range_in_handles_edges_middle_runs_clamping_and_empty() {
        let item = ItemId::new();
        let mut selection = Selection::press(spot(item, 0, 2), "abcdef", Flow::Prose, 1);
        selection.extend(spot(item, 0, 5), "abcdef", Flow::Prose);
        let ends = selection.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.range_in(0, key(item, 0), 6), Some(2..5));

        let spanning = Selection::all(spot(item, 0, 2), spot(item, 2, 1));
        let ends = spanning.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.range_in(0, key(item, 0), 4), Some(2..4));
        assert_eq!(ends.range_in(0, key(item, 1), 3), Some(0..3));
        assert_eq!(ends.range_in(0, key(item, 2), 7), Some(0..1));

        let reversed = Selection::press(spot(item, 0, 5), "abcdef", Flow::Prose, 1);
        let mut reversed = reversed;
        reversed.extend(spot(item, 0, 2), "abcdef", Flow::Prose);
        let ends = reversed.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.range_in(0, key(item, 0), 6), Some(2..5));

        let clamped = Selection::all(spot(item, 0, 2), spot(item, 0, usize::MAX));
        let ends = clamped.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.range_in(0, key(item, 0), 6), Some(2..6));

        let empty = Selection::press(spot(item, 0, 2), "abcdef", Flow::Prose, 1);
        let ends = empty.ends(|_| Some(0)).unwrap();
        assert_eq!(ends.range_in(0, key(item, 0), 6), None);
        assert!(ends.is_empty());
    }

    #[test]
    fn ends_is_none_when_no_endpoint_item_is_loaded() {
        let first = ItemId::new();
        let second = ItemId::new();
        let selection = Selection::all(spot(first, 0, 0), spot(second, 0, 5));
        assert!(selection.ends(|_| None).is_none());
    }

    fn collected(item: ItemId, run: u32, text: &str, lead: Lead) -> Collected {
        Collected {
            key: key(item, run),
            text: text.to_owned(),
            lead,
            source: None,
        }
    }

    #[test]
    fn copies_partial_runs_and_list_leads() {
        let first = ItemId::new();
        let middle = ItemId::new();
        let last = ItemId::new();
        let selection = Selection::all(spot(first, 0, 2), spot(last, 0, 3));
        let by_index = indexes(&[(first, 0), (middle, 1), (last, 2)]);
        let ends = selection.ends(|item| by_index.get(&item).copied()).unwrap();
        let rows = vec![
            (0, vec![collected(first, 0, "abcdef", Lead::Para)]),
            (1, vec![collected(middle, 0, "middle", Lead::Bullet)]),
            (2, vec![collected(last, 0, "uvwxyz", Lead::Number(12))]),
        ];
        assert_eq!(copy_text(&ends, &rows), "cdef\n- middle\n12. uvw");

        // From a list item's start the copy keeps its marker; from inside, not.
        let item = ItemId::new();
        let rows = vec![(
            0,
            vec![
                collected(item, 0, "one", Lead::Number(3)),
                collected(item, 1, "two", Lead::Number(4)),
            ],
        )];
        let from_start = Selection::all(spot(item, 0, 0), spot(item, 1, 3))
            .ends(|_| Some(0))
            .unwrap();
        assert_eq!(copy_text(&from_start, &rows), "3. one\n4. two");
        let from_inside = Selection::all(spot(item, 0, 1), spot(item, 1, 3))
            .ends(|_| Some(0))
            .unwrap();
        assert_eq!(copy_text(&from_inside, &rows), "ne\n4. two");
        // A word double-clicked at the item's start is only that word.
        let word = Selection::press(spot(item, 0, 0), "one", Flow::Prose, 2)
            .ends(|_| Some(0))
            .unwrap();
        assert_eq!(copy_text(&word, &rows), "one");
    }

    #[test]
    fn select_all_holds_the_rows_it_froze_to_the_lengths_they_had() {
        // The last row is a table row with two empty padded cells; streaming then
        // fills the first of them. Neither it nor more text in "b" is selected.
        let (first, last) = (ItemId::new(), ItemId::new());
        let by_index = indexes(&[(first, 0), (last, 1)]);
        let ends = Selection::all(spot(first, 0, 0), spot(last, 2, 0))
            .with_rows(HashMap::from([(first, vec![2]), (last, vec![1, 0, 0])]))
            .ends(|item| by_index.get(&item).copied())
            .unwrap();
        // An earlier row of the turn grows too (a running tool's output).
        let rows = vec![
            (0, vec![collected(first, 0, "head", Lead::Para)]),
            (
                1,
                vec![
                    collected(last, 0, "bc", Lead::Line),
                    collected(last, 1, "streamed", Lead::Tab),
                    collected(last, 2, "", Lead::Tab),
                ],
            ),
        ];
        assert_eq!(copy_text(&ends, &rows), "he\nb\t\t");
        // A drag or Shift-click after Cmd+A lets the row go.
        let mut extended = Selection::all(spot(first, 0, 0), spot(last, 2, 0))
            .with_rows(HashMap::from([(last, vec![1, 0, 0])]));
        extended.extend(spot(last, 1, 8), "streamed", Flow::Prose);
        let ends = extended.ends(|item| by_index.get(&item).copied()).unwrap();
        assert_eq!(ends.frozen, None);
    }

    #[test]
    fn copies_tables_as_tsv_and_code_verbatim() {
        let first = ItemId::new();
        let last = ItemId::new();
        let selection = Selection::all(spot(first, 0, 0), spot(last, 1, 1));
        let by_index = indexes(&[(first, 0), (last, 1)]);
        let ends = selection.ends(|item| by_index.get(&item).copied()).unwrap();
        let table = vec![
            (
                0,
                vec![
                    collected(first, 0, "a", Lead::Para),
                    collected(first, 1, "b", Lead::Tab),
                ],
            ),
            (
                1,
                vec![
                    collected(last, 0, "c", Lead::Line),
                    collected(last, 1, "d", Lead::Tab),
                ],
            ),
        ];
        assert_eq!(copy_text(&ends, &table), "a\tb\nc\td");

        let code_item = ItemId::new();
        let code = "one\ntwo\n";
        let code_selection = Selection::all(spot(code_item, 0, 0), spot(code_item, 0, code.len()));
        let code_ends = code_selection.ends(|_| Some(0)).unwrap();
        let code_rows = vec![(0, vec![collected(code_item, 0, code, Lead::Para)])];
        assert_eq!(copy_text(&code_ends, &code_rows), code);
    }

    #[test]
    fn empty_cells_keep_their_tabs_and_row_breaks() {
        // | x |  | z |   then a row whose first cell is empty: |  | y | w |
        let item = ItemId::new();
        let cells = [
            ("x", Lead::Para),
            ("", Lead::Tab),
            ("z", Lead::Tab),
            ("", Lead::Line),
            ("y", Lead::Tab),
            ("w", Lead::Tab),
        ];
        let runs = cells
            .iter()
            .zip(0..)
            .map(|(&(text, lead), run)| collected(item, run, text, lead))
            .collect();
        let ends = Selection::all(spot(item, 0, 0), spot(item, 5, 1))
            .ends(|_| Some(0))
            .unwrap();
        assert_eq!(copy_text(&ends, &[(0, runs)]), "x\t\tz\n\ty\tw");

        // A selection that starts on an empty cell still separates the next one.
        let runs = vec![
            collected(item, 0, "", Lead::Para),
            collected(item, 1, "b", Lead::Tab),
        ];
        let ends = Selection::all(spot(item, 0, 0), spot(item, 1, 1))
            .ends(|_| Some(0))
            .unwrap();
        assert_eq!(copy_text(&ends, &[(0, runs)]), "\tb");

        // A selection that ends on an empty last cell (Cmd+A's end) keeps its tab.
        let runs = vec![
            collected(item, 0, "c", Lead::Line),
            collected(item, 1, "", Lead::Tab),
        ];
        let ends = Selection::all(spot(item, 0, 0), spot(item, 1, 0))
            .ends(|_| Some(0))
            .unwrap();
        assert_eq!(copy_text(&ends, &[(0, runs)]), "c\t");
    }

    #[test]
    fn an_evicted_start_becomes_the_first_loaded_position() {
        let (evicted, kept) = (ItemId::new(), ItemId::new());
        let mut selection = Selection::press(spot(evicted, 2, 3), "evicted", Flow::Prose, 2);
        selection.extend(spot(kept, 1, 2), "kept text", Flow::Prose);
        let ends = selection
            .ends(|item| (item == kept).then_some(7))
            .expect("the kept end still bounds a selection");
        assert_eq!((ends.start.ix, ends.start.spot.key.run), (0, 0));
        assert_eq!(ends.start.spot.offset, 0);
        assert_eq!(ends.end.ix, 7);
        assert_eq!(ends.end.spot.offset, "kept".len());
        assert!(selection.ends(|_| None).is_none());
    }

    #[test]
    fn copies_space_and_separator_leads_and_empty_selection_writes_nothing() {
        let item = ItemId::new();
        let selection = Selection::all(spot(item, 0, 0), spot(item, 2, 1));
        let ends = selection.ends(|_| Some(0)).unwrap();
        let rows = vec![(
            0,
            vec![
                collected(item, 0, "A", Lead::Para),
                collected(item, 1, "B", Lead::Space),
                collected(item, 2, "C", Lead::Sep(" · ")),
            ],
        )];
        assert_eq!(copy_text(&ends, &rows), "A B · C");

        let empty = Selection::press(spot(item, 0, 0), "A", Flow::Prose, 1);
        let ends = empty.ends(|_| Some(0)).unwrap();
        assert_eq!(copy_text(&ends, &rows), "");
    }

    #[test]
    fn copy_snaps_multibyte_cuts_outward() {
        let item = ItemId::new();
        let text = "aéz";
        let ends = Ends {
            start: Placed {
                ix: 0,
                spot: spot(item, 0, 2),
            },
            end: Placed {
                ix: 0,
                spot: spot(item, 0, 3),
            },
            frozen: None,
        };
        let rows = vec![(0, vec![collected(item, 0, text, Lead::Para)])];
        assert_eq!(copy_text(&ends, &rows), "é");

        let ends = Ends {
            start: Placed {
                ix: 0,
                spot: spot(item, 0, 1),
            },
            end: Placed {
                ix: 0,
                spot: spot(item, 0, 2),
            },
            frozen: None,
        };
        assert_eq!(copy_text(&ends, &rows), "é");
    }
}
