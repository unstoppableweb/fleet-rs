//! Paint-time hit testing and selection painting for transcript text.

use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use gpui::{
    AnyElement, App, Bounds, Element, GlobalElementId, InspectorElementId, IntoElement, LayoutId,
    Pixels, Point, SharedString, StyledText, TextAlign, TextLayout, Window, fill, point, px, size,
};
use smallvec::SmallVec;

use crate::{
    theme::Theme,
    transcript::selection::{Flow, RunKey, Spot},
};

/// The runs painted in the last frame, for hit-testing; shared by a session view and its rows.
/// Cheap to clone (`Rc`).
#[derive(Clone, Default)]
pub struct Hits(Rc<HitState>);

#[derive(Default)]
struct HitState {
    runs: RefCell<Vec<PaintedRun>>,
    dragged: Cell<bool>,
}

struct PaintedRun {
    key: RunKey,
    flow: Flow,
    text: SharedString,
    layout: TextLayout,
    visible: Bounds<Pixels>,
    /// The inherited alignment GPUI painted the lines with.
    align: TextAlign,
}

impl Hits {
    /// Forgets the painted runs (geometry only). Called at the start of each transcript render.
    pub fn clear(&self) {
        self.0.runs.borrow_mut().clear();
    }

    /// The run under `at`, else the nearest painted run (vertical distance first, then
    /// horizontal), as a canonical spot. Returns `None` when nothing is painted.
    pub fn hit(&self, at: Point<Pixels>) -> Option<Hit> {
        let runs = self.0.runs.borrow();
        let index = choose_bounds(runs.iter().map(|run| &run.visible), at)?;
        let run = runs.get(index)?;
        let bounds = run.layout.bounds();
        let displayed = run.layout.text();
        let (offset, glyph) = if at.y < bounds.top() {
            (0, 0)
        } else if at.y >= bounds.bottom() {
            (run.text.len(), run.text.len())
        } else {
            let line = line_at(at.y, bounds.top(), run.layout.line_height());
            let shift = line_shift(&run.layout, run.align, bounds.size.width, line);
            let at = point(at.x - shift, at.y);
            match run.layout.index_for_position(at) {
                // On a glyph GPUI answers its start; a selection ends at the nearer
                // edge, so past the glyph's middle it takes the glyph in.
                Ok(index) => (nearer_edge(&run.layout, &displayed, index, at.x), index),
                Err(index) => (index, index),
            }
        };
        let truncation = truncation_point(&displayed, &run.text);

        Some(Hit {
            spot: Spot {
                key: run.key,
                offset: canonical_offset(offset, truncation, run.text.len()),
            },
            glyph: canonical_offset(glyph, truncation, run.text.len()),
            flow: run.flow,
            text: run.text.clone(),
        })
    }

    /// Whether the current or last press became a drag.
    pub fn dragged(&self) -> bool {
        self.0.dragged.get()
    }

    /// Sets whether the current or last press became a drag.
    pub fn set_dragged(&self, dragged: bool) {
        self.0.dragged.set(dragged);
    }

    /// Painted runs with their layout and visible bounds (headless checks find text on screen
    /// through it).
    #[cfg(feature = "headless")]
    pub fn runs(&self) -> Vec<(RunKey, TextLayout, Bounds<Pixels>)> {
        self.0
            .runs
            .borrow()
            .iter()
            .map(|run| (run.key, run.layout.clone(), run.visible))
            .collect()
    }

    fn register(&self, run: PaintedRun) {
        self.0.runs.borrow_mut().push(run);
    }
}

/// A hit: the spot in the run's canonical text, how it reads, and that text (for word/line
/// expansion).
pub struct Hit {
    /// The canonical text position: the nearer edge of the glyph under the point.
    pub spot: Spot,
    /// The start of the glyph under the point (a double or triple click reads the
    /// word or line around it, not around the edge `spot` snapped to).
    pub glyph: usize,
    /// How a triple click reads the run.
    pub flow: Flow,
    /// The canonical text for word and line expansion.
    pub text: SharedString,
}

/// What a run needs to be selectable, built by the view per run per frame.
#[derive(Clone)]
pub struct Selectable {
    /// The run key in the transcript model.
    pub key: RunKey,
    /// How a triple click reads the run.
    pub flow: Flow,
    /// Canonical text: exactly the string the element draws before any truncation.
    pub text: SharedString,
    /// The selected canonical byte range, if any.
    pub selected: Option<Range<usize>>,
    /// Shared hit registry for this transcript.
    pub hits: Hits,
}

enum Content {
    Plain(StyledText),
    Wrapped(AnyElement),
}

/// Text that registers itself for hit-testing when painted and paints its selected range.
pub struct SelectableText {
    content: Content,
    layout: TextLayout,
    selectable: Selectable,
}

impl SelectableText {
    /// Owns `text`, a `StyledText` whose string is `sel.text`.
    pub fn new(text: StyledText, selectable: Selectable) -> Self {
        let layout = text.layout().clone();
        Self {
            content: Content::Plain(text),
            layout,
            selectable,
        }
    }

    /// Wraps an element that draws `layout` itself, such as an `InteractiveText` with links.
    pub fn wrap(child: AnyElement, layout: TextLayout, selectable: Selectable) -> Self {
        Self {
            content: Content::Wrapped(child),
            layout,
            selectable,
        }
    }

    fn paint_selection(
        &self,
        bounds: Bounds<Pixels>,
        visible: Bounds<Pixels>,
        window: &mut Window,
        cx: &mut App,
    ) {
        if is_empty(visible) {
            return;
        }

        self.selectable.hits.register(PaintedRun {
            key: self.selectable.key,
            flow: self.selectable.flow,
            text: self.selectable.text.clone(),
            layout: self.layout.clone(),
            visible,
            align: window.text_style().text_align,
        });

        let Some(selection) = self.selectable.selected.as_ref() else {
            return;
        };
        if selection.is_empty() {
            return;
        }
        let displayed = self.layout.text();
        let Some(selection) = clamp_selection(selection.clone(), &self.selectable.text, &displayed)
        else {
            return;
        };
        let (Some(start), Some(end)) = (
            self.layout.position_for_index(selection.start),
            self.layout.position_for_index(selection.end),
        ) else {
            return;
        };
        let line_height = self.layout.line_height();
        let align = window.text_style().text_align;
        let aligned = |at: Point<Pixels>| {
            let line = line_at(at.y, bounds.top(), line_height);
            point(
                at.x + line_shift(&self.layout, align, bounds.size.width, line),
                at.y,
            )
        };
        let (start, end) = (aligned(start), aligned(end));

        let theme = *cx.global::<Theme>();
        for quad in selection_quads(start, end, line_height, bounds) {
            window.paint_quad(fill(quad, theme.bg_accent_subtle));
        }
    }
}

impl Element for SelectableText {
    type RequestLayoutState = ();
    type PrepaintState = ();

    fn id(&self) -> Option<gpui::ElementId> {
        None
    }

    fn source_location(&self) -> Option<&'static core::panic::Location<'static>> {
        None
    }

    fn request_layout(
        &mut self,
        _id: Option<&GlobalElementId>,
        inspector_id: Option<&InspectorElementId>,
        window: &mut Window,
        cx: &mut App,
    ) -> (LayoutId, Self::RequestLayoutState) {
        let layout_id = match &mut self.content {
            Content::Plain(text) => text.request_layout(None, inspector_id, window, cx).0,
            Content::Wrapped(child) => child.request_layout(window, cx),
        };
        (layout_id, ())
    }

    fn prepaint(
        &mut self,
        _id: Option<&GlobalElementId>,
        inspector_id: Option<&InspectorElementId>,
        bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        window: &mut Window,
        cx: &mut App,
    ) -> Self::PrepaintState {
        match &mut self.content {
            Content::Plain(text) => {
                text.prepaint(None, inspector_id, bounds, &mut (), window, cx);
            }
            Content::Wrapped(child) => {
                // The child's layout node is this element's (request_layout returned
                // it), so its bounds are already placed: an offset would apply twice.
                let _ = child.prepaint(window, cx);
            }
        }
    }

    fn paint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        _prepaint: &mut Self::PrepaintState,
        window: &mut Window,
        cx: &mut App,
    ) {
        match &mut self.content {
            Content::Plain(_) => {
                let visible = visible_bounds(bounds, window);
                let _ = self.layout.paint_background(window, cx);
                self.paint_selection(bounds, visible, window, cx);
                let _ = self.layout.paint_foreground(window, cx);
            }
            Content::Wrapped(child) => {
                child.paint(window, cx);
                let visible = visible_bounds(bounds, window);
                self.paint_selection(bounds, visible, window, cx);
            }
        }
    }
}

impl IntoElement for SelectableText {
    type Element = Self;

    fn into_element(self) -> Self::Element {
        self
    }
}

fn is_empty(bounds: Bounds<Pixels>) -> bool {
    bounds.size.width <= px(0.) || bounds.size.height <= px(0.)
}

fn visible_bounds(bounds: Bounds<Pixels>, window: &Window) -> Bounds<Pixels> {
    bounds.intersect(&window.content_mask().bounds)
}

/// Returns the index of the containing bounds, or the nearest bounds by vertical then
/// horizontal distance.
fn choose_bounds<'a>(
    bounds: impl Iterator<Item = &'a Bounds<Pixels>>,
    at: Point<Pixels>,
) -> Option<usize> {
    let mut nearest = None;
    for (index, bounds) in bounds.enumerate() {
        if bounds.contains(&at) {
            return Some(index);
        }

        let distance = (
            axis_distance(at.y, bounds.top(), bounds.bottom()),
            axis_distance(at.x, bounds.left(), bounds.right()),
        );
        if nearest.is_none_or(|(_, best)| distance < best) {
            nearest = Some((index, distance));
        }
    }
    nearest.map(|(index, _)| index)
}

fn axis_distance(at: Pixels, start: Pixels, end: Pixels) -> Pixels {
    if at < start {
        start - at
    } else if at >= end {
        at - end
    } else {
        px(0.)
    }
}

/// `index` (a glyph's start) or the end of that glyph, whichever is nearer `x`.
fn nearer_edge(layout: &TextLayout, text: &str, index: usize, x: Pixels) -> usize {
    let Some(next) = text
        .get(index..)
        .and_then(|rest| rest.chars().next())
        .map(|c| index + c.len_utf8())
    else {
        return index;
    };
    match (
        layout.position_for_index(index),
        layout.position_for_index(next),
    ) {
        // The same visual line: past the middle is nearer the end.
        (Some(start), Some(end)) if start.y == end.y && x > (start.x + end.x) / 2. => next,
        _ => index,
    }
}

/// The visual line at `y` of text whose first line starts at `top`.
fn line_at(y: Pixels, top: Pixels, line_height: Pixels) -> usize {
    if line_height <= px(0.) || y <= top {
        return 0;
    }
    // Truncation is the intent: the line whose band holds `y`.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a non-negative line count"
    )]
    let line = ((y - top) / line_height).floor() as usize;
    line
}

/// How far `align` moves visual line `line` right in a box `width` wide. GPUI
/// paints centred and right-aligned lines shifted (`aligned_origin_x`), while
/// `TextLayout`'s index and position conversions ignore alignment, so hits and
/// highlights add the shift themselves.
fn line_shift(layout: &TextLayout, align: TextAlign, width: Pixels, line: usize) -> Pixels {
    if align == TextAlign::Left {
        return px(0.);
    }
    let mut first = 0;
    for hard in layout.line_layouts() {
        let wraps = hard.wrap_boundaries();
        if line > first + wraps.len() {
            first += wraps.len() + 1;
            continue;
        }
        let unwrapped = &hard.unwrapped_layout;
        let x = |wrap: &gpui::WrapBoundary| {
            unwrapped
                .runs
                .get(wrap.run_ix)
                .and_then(|run| run.glyphs.get(wrap.glyph_ix))
                .map(|glyph| glyph.position.x)
        };
        let segment = line - first;
        let start = segment
            .checked_sub(1)
            .and_then(|prev| wraps.get(prev))
            .and_then(x)
            .unwrap_or(px(0.));
        let end = wraps.get(segment).and_then(x).unwrap_or(unwrapped.width);
        return aligned_shift(align, width, end - start);
    }
    px(0.)
}

/// The shift of a line `line_width` wide in a box `width` wide, as GPUI aligns it.
fn aligned_shift(align: TextAlign, width: Pixels, line_width: Pixels) -> Pixels {
    match align {
        TextAlign::Left => px(0.),
        TextAlign::Center => (width - line_width) / 2.,
        TextAlign::Right => width - line_width,
    }
}

fn truncation_point(displayed: &str, canonical: &str) -> usize {
    displayed
        .bytes()
        .zip(canonical.bytes())
        .position(|(shown, original)| shown != original)
        .unwrap_or(displayed.len().min(canonical.len()))
}

fn canonical_offset(layout_offset: usize, truncation: usize, canonical_len: usize) -> usize {
    if layout_offset >= truncation {
        canonical_len
    } else {
        layout_offset.min(canonical_len)
    }
}

fn clamp_selection(
    selected: Range<usize>,
    canonical: &str,
    displayed: &str,
) -> Option<Range<usize>> {
    let truncation = floor_char_boundary(canonical, truncation_point(displayed, canonical));
    let start = floor_char_boundary(canonical, selected.start.min(truncation));
    let end = floor_char_boundary(canonical, selected.end.min(truncation));
    (start < end).then_some(start..end)
}

fn floor_char_boundary(text: &str, mut offset: usize) -> usize {
    offset = offset.min(text.len());
    while !text.is_char_boundary(offset) {
        offset -= 1;
    }
    offset
}

fn selection_quads(
    start: Point<Pixels>,
    end: Point<Pixels>,
    line_height: Pixels,
    bounds: Bounds<Pixels>,
) -> SmallVec<[Bounds<Pixels>; 4]> {
    let mut quads = SmallVec::new();
    if start.y == end.y {
        let width = (end.x - start.x).max(px(0.));
        if width > px(0.) {
            quads.push(Bounds::new(start, size(width, line_height)));
        }
        return quads;
    }

    let first_width = (bounds.right() - start.x).max(px(0.));
    if first_width > px(0.) {
        quads.push(Bounds::new(start, size(first_width, line_height)));
    }

    let mut line_y = start.y + line_height;
    while line_y < end.y {
        quads.push(Bounds::new(
            point(bounds.left(), line_y),
            size(bounds.size.width, line_height),
        ));
        line_y += line_height;
    }

    let last_width = (end.x - bounds.left()).max(px(0.));
    if last_width > px(0.) {
        quads.push(Bounds::new(
            point(bounds.left(), end.y),
            size(last_width, line_height),
        ));
    }
    quads
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bounds(x: f32, y: f32, width: f32, height: f32) -> Bounds<Pixels> {
        Bounds::new(point(px(x), px(y)), size(px(width), px(height)))
    }

    #[test]
    fn hit_choice_prefers_containing_then_vertical_and_horizontal_distance() {
        let runs = [
            bounds(0., 0., 10., 10.),
            bounds(30., 0., 10., 10.),
            bounds(0., 30., 10., 10.),
        ];

        assert_eq!(choose_bounds(runs.iter(), point(px(35.), px(5.))), Some(1));
        assert_eq!(choose_bounds(runs.iter(), point(px(20.), px(5.))), Some(0));
        assert_eq!(choose_bounds(runs.iter(), point(px(35.), px(20.))), Some(1));
        assert_eq!(choose_bounds(runs.iter(), point(px(35.), px(25.))), Some(2));
        assert_eq!(choose_bounds([].iter(), point(px(0.), px(0.))), None);
    }

    #[test]
    fn truncation_offsets_map_to_canonical_end_and_selection_stops_at_a_character_boundary() {
        let canonical = "éclair au lait";
        let displayed = "éclair…";
        let truncation = truncation_point(displayed, canonical);
        assert_eq!(truncation, "éclair".len());
        assert_eq!(canonical_offset(4, truncation, canonical.len()), 4);
        assert_eq!(
            canonical_offset(truncation, truncation, canonical.len()),
            canonical.len()
        );
        assert_eq!(
            clamp_selection(0..canonical.len(), canonical, displayed),
            Some(0..truncation)
        );

        assert_eq!(
            clamp_selection(0..4, "éabc", "ê…"),
            None,
            "a truncation inside a multibyte character must clamp down to a valid boundary"
        );
    }

    #[test]
    fn selection_geometry_splits_at_visual_lines() {
        let run = bounds(10., 10., 90., 50.);
        let same_line = selection_quads(
            point(px(20.), px(10.)),
            point(px(40.), px(10.)),
            px(10.),
            run,
        );
        assert_eq!(same_line.as_slice(), &[bounds(20., 10., 20., 10.)]);

        let quads = selection_quads(
            point(px(20.), px(10.)),
            point(px(40.), px(30.)),
            px(10.),
            run,
        );

        assert_eq!(
            quads.as_slice(),
            &[
                bounds(20., 10., 80., 10.),
                bounds(10., 20., 90., 10.),
                bounds(10., 30., 30., 10.)
            ]
        );
    }

    #[test]
    fn aligned_lines_shift_as_gpui_paints_them() {
        let (width, line) = (px(100.), px(40.));
        assert_eq!(aligned_shift(TextAlign::Left, width, line), px(0.));
        assert_eq!(aligned_shift(TextAlign::Center, width, line), px(30.));
        assert_eq!(aligned_shift(TextAlign::Right, width, line), px(60.));
        assert_eq!(line_at(px(5.), px(10.), px(20.)), 0);
        assert_eq!(line_at(px(29.), px(10.), px(20.)), 0);
        assert_eq!(line_at(px(30.), px(10.), px(20.)), 1);
    }

    #[test]
    fn clearing_hits_keeps_the_drag_latch() {
        let hits = Hits::default();
        hits.set_dragged(true);
        hits.clear();
        assert!(hits.dragged());
    }
}
