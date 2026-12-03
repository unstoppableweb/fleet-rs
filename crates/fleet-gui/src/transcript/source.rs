//! Original text behind rendered user-message selections. Built only on copy.
//!
//! The renderer remains authoritative for runs. Offset events from its parser
//! map those runs back to the source; no source map is built during a frame.

use std::ops::Range;
use std::sync::Arc;

use pulldown_cmark::{Event, Parser, Tag, TagEnd};

use super::markdown::{OPTIONS, TABLE_ROWS, is_line_break_tag};
use super::selection::Collected;

#[derive(Debug)]
struct Segment {
    visible: Range<usize>,
    source: Range<usize>,
    verbatim: bool,
    inline_code: Option<CodeContext>,
}

/// The parser removes these block prefixes from continued inline code.
#[derive(Debug, Clone, Copy)]
enum Container {
    Quote,
    Indent(usize),
}

#[derive(Debug)]
struct CodeContext {
    in_table: bool,
    containers: Arc<[Container]>,
}

/// Shared by the collected runs of one user bubble, only for the copy operation.
#[derive(Debug)]
pub(crate) struct Source {
    text: String,
    visible: String,
    segments: Vec<Segment>,
    wrappers: Vec<(Range<usize>, Range<usize>)>,
    code: Vec<Range<usize>>,
    mapped: bool,
}

/// A rendered run's location in its user's original text.
#[derive(Debug, Clone)]
pub(crate) struct SourceRun {
    pub(crate) source: Arc<Source>,
    pub(crate) visible: Range<usize>,
    pub(crate) first: bool,
    pub(crate) last: bool,
}

impl Source {
    fn new(text: &str) -> Self {
        let mut source = Self {
            text: text.to_owned(),
            visible: String::new(),
            segments: Vec::new(),
            wrappers: Vec::new(),
            code: Vec::new(),
            mapped: true,
        };
        let mut stack = Vec::new();
        let mut containers = Vec::new();
        let mut images = Vec::new();
        let mut table_rows = 0;
        let mut in_table = false;
        let mut skipped_row = false;
        for (event, range) in Parser::new_ext(text, OPTIONS).into_offset_iter() {
            match &event {
                Event::Start(Tag::Table(_)) => {
                    table_rows = 0;
                    in_table = true;
                }
                Event::End(TagEnd::Table) => in_table = false,
                Event::Start(Tag::TableRow) => {
                    table_rows += 1;
                    skipped_row = table_rows > TABLE_ROWS;
                }
                _ => {}
            }
            if skipped_row {
                if matches!(event, Event::End(TagEnd::TableRow)) {
                    skipped_row = false;
                }
                continue;
            }
            match event {
                Event::Start(tag) => {
                    let container = match tag {
                        Tag::BlockQuote(_) => Some(Container::Quote),
                        Tag::Item => Some(Container::Indent(item_indent(text, range.start))),
                        Tag::FootnoteDefinition(_) => Some(Container::Indent(4)),
                        _ => None,
                    };
                    if let Some(container) = container {
                        containers.push(container);
                    }
                    stack.push((source.visible.len(), range.clone(), container.is_some()));
                    match tag {
                        Tag::Image { dest_url, .. } => {
                            source.push("image: ", range.clone());
                            images.push((source.visible.len(), dest_url));
                        }
                        Tag::FootnoteDefinition(label) => {
                            source.push(&format!("[{label}]"), range);
                        }
                        _ => {}
                    }
                }
                Event::End(tag) => {
                    if tag == TagEnd::Image
                        && let Some((start, url)) = images.pop()
                        && start == source.visible.len()
                    {
                        source.push(&url, range.clone());
                    }
                    if let Some((start, original, container)) = stack.pop() {
                        if container {
                            containers.pop();
                        }
                        let mut end = source.visible.len();
                        if matches!(tag, TagEnd::CodeBlock | TagEnd::HtmlBlock)
                            && source.visible.ends_with('\n')
                        {
                            end = end.saturating_sub(1);
                        }
                        if matches!(tag, TagEnd::CodeBlock | TagEnd::HtmlBlock) {
                            source.code.push(start..source.visible.len());
                        }
                        source.wrappers.push((start..end, original));
                    }
                }
                Event::Text(text) | Event::Html(text) => {
                    source.push(&text, range);
                }
                Event::Code(text) => source.push_code(
                    &text,
                    range,
                    CodeContext {
                        in_table,
                        containers: Arc::from(containers.clone()),
                    },
                ),
                Event::InlineHtml(text) => {
                    source.push(
                        if is_line_break_tag(&text) {
                            "\n"
                        } else {
                            &text
                        },
                        range,
                    );
                }
                Event::SoftBreak => source.push(" ", range),
                Event::HardBreak => source.push("\n", range),
                Event::FootnoteReference(label) => source.push(&format!("[{label}]"), range),
                Event::TaskListMarker(done) => {
                    source.push(if done { "[x] " } else { "[ ] " }, range);
                }
                _ => {}
            }
        }
        source
    }

    fn push(&mut self, text: &str, range: Range<usize>) {
        let start = self.visible.len();
        self.visible.push_str(text);
        self.segments.push(Segment {
            visible: start..self.visible.len(),
            verbatim: self.text.get(range.clone()) == Some(text),
            inline_code: None,
            source: range,
        });
    }

    fn push_code(&mut self, text: &str, range: Range<usize>, context: CodeContext) {
        let start = self.visible.len();
        self.push(text, range.clone());
        if let Some(segment) = self.segments.last_mut() {
            segment.inline_code = Some(context);
        }
        self.wrappers.push((start..self.visible.len(), range));
    }

    /// Associates the renderer's existing runs with source positions. The same
    /// whitespace normalization as table copying keeps byte offsets unchanged.
    pub(crate) fn attach(text: &str, runs: &mut [Collected]) {
        if runs.is_empty() {
            return;
        }
        // A glyphless bubble still needs a non-empty keyboard selection.
        // This anchor is collected only on copy/select-all, never painted.
        if runs.iter().all(|run| run.text.is_empty()) {
            text.clone_into(&mut runs[0].text);
        }
        let mut source = Self::new(text);
        let visible = source.visible.replace(['\t', '\n'], " ");
        let mut cursor = 0;
        let last = runs.len() - 1;
        let mut locations = Vec::with_capacity(runs.len());
        for run in runs.iter() {
            let needle = run.text.replace(['\t', '\n'], " ");
            let Some(at) = visible[cursor..].find(&needle) else {
                // A source-only anchor or a future generated label may have
                // no rendered offset. Copy the original bubble in that case.
                source.mapped = false;
                break;
            };
            let start = cursor + at;
            let end = start + needle.len();
            locations.push(start..end);
            // CodeBlock can show just a prefix. The following prose belongs
            // after the whole code block, even if it repeats hidden code text.
            // The run must fit inside it: an empty block cannot rewind prose.
            cursor = if needle.is_empty() {
                end
            } else {
                source
                    .code
                    .iter()
                    .find(|code| code.start == start && end <= code.end)
                    .map_or(end, |code| code.end)
            };
        }
        if !source.mapped {
            locations = vec![0..0; runs.len()];
        }
        let source = Arc::new(source);
        for (ix, (run, visible)) in runs.iter_mut().zip(locations).enumerate() {
            run.source = Some(SourceRun {
                source: Arc::clone(&source),
                visible,
                first: ix == 0,
                last: ix == last,
            });
        }
    }

    /// The source slice covered by a selection of rendered text. Whole bubbles
    /// retain every byte, including reference definitions and trailing spaces.
    pub(crate) fn selected(&self, visible: Range<usize>, whole: bool) -> &str {
        if whole || !self.mapped {
            return &self.text;
        }
        let first = self.segments.iter().find(|s| s.visible.end > visible.start);
        let last = self
            .segments
            .iter()
            .rev()
            .find(|s| s.visible.start < visible.end);
        let (Some(first), Some(last)) = (first, last) else {
            return "";
        };
        let mut start = first.source.start;
        if let Some(context) = &first.inline_code {
            start += code_offset(
                &self.text[first.source.clone()],
                &self.visible[first.visible.clone()],
                visible.start.saturating_sub(first.visible.start),
                context,
            )
            .unwrap_or(0);
        } else if first.verbatim {
            start += visible.start.saturating_sub(first.visible.start);
        }
        let mut end = last.source.end;
        if let Some(context) = &last.inline_code {
            end = last.source.start
                + code_offset(
                    &self.text[last.source.clone()],
                    &self.visible[last.visible.clone()],
                    visible.end.saturating_sub(last.visible.start),
                    context,
                )
                .unwrap_or(last.source.len());
        } else if last.verbatim {
            end -= last.visible.end.saturating_sub(visible.end);
        }
        // Include enclosing markdown only when all its visible text is selected.
        // A word selected inside emphasis remains just that word.
        for (rendered, original) in &self.wrappers {
            if !rendered.is_empty()
                && visible.start <= rendered.start
                && visible.end >= rendered.end
            {
                start = start.min(original.start);
                end = end.max(original.end);
            }
        }
        self.text.get(start..end).unwrap_or("")
    }
}

/// Maps an offset in a code span through the parser's delimiter stripping,
/// newline normalization and optional single-space trim. Work is linear in
/// the span length, without allocating, and happens only during copy.
fn code_offset(source: &str, shown: &str, offset: usize, context: &CodeContext) -> Option<usize> {
    let ticks = source.bytes().take_while(|&byte| byte == b'`').count();
    if ticks == 0 || source.len() < 2 * ticks {
        return None;
    }
    let inner = source.get(ticks..source.len() - ticks)?;
    let normalized: usize = code_units(inner, context)
        .map(|(_, _, ch)| ch.len_utf8())
        .sum();
    let trim = normalized == shown.len() + 2
        && matches!(inner.chars().next(), Some(' ' | '\r' | '\n'))
        && matches!(inner.chars().next_back(), Some(' ' | '\r' | '\n'));
    if normalized != shown.len() && !trim {
        return None;
    }
    let target = offset.min(shown.len()) + usize::from(trim);
    let mut at = 0;
    for (start, end, ch) in code_units(inner, context) {
        if target <= at {
            return Some(ticks + start);
        }
        at += ch.len_utf8();
        if target <= at {
            return Some(ticks + end);
        }
    }
    Some(ticks + inner.len())
}

/// Matches pulldown-cmark's code-span normalization: CR and LF each become
/// a space; table spans unescape pipes. Carries original byte ranges.
fn code_units(text: &str, context: &CodeContext) -> impl Iterator<Item = (usize, usize, char)> {
    let mut chars = text.char_indices().peekable();
    std::iter::from_fn(move || {
        let (start, ch) = chars.next()?;
        let mut end = start + ch.len_utf8();
        let shown = match ch {
            '\r' | '\n' => {
                let skipped = skip_containers(&text[end..], &context.containers);
                end += skipped;
                while chars.peek().is_some_and(|&(at, _)| at < end) {
                    let _ = chars.next();
                }
                ' '
            }
            '\\' if context.in_table && chars.peek().is_some_and(|&(_, next)| next == '|') => {
                let _ = chars.next();
                end += 1;
                '|'
            }
            ch => ch,
        };
        Some((start, end, shown))
    })
}

/// A column-aware prefix cursor. Tabs can be partially consumed by one
/// container, with their remaining columns available to the next container.
#[derive(Debug, Clone, Copy)]
struct Prefix<'a> {
    bytes: &'a [u8],
    at: usize,
    column: usize,
    pending: usize,
}

impl<'a> Prefix<'a> {
    fn new(text: &'a str, column: usize) -> Self {
        Self {
            bytes: text.as_bytes(),
            at: 0,
            column,
            pending: 0,
        }
    }

    fn spaces(&mut self, limit: usize) -> usize {
        let mut taken = self.pending.min(limit);
        self.pending -= taken;
        while taken < limit {
            match self.bytes.get(self.at) {
                Some(b' ') => {
                    self.at += 1;
                    self.column += 1;
                    taken += 1;
                }
                Some(b'\t') => {
                    let width = 4 - self.column % 4;
                    self.at += 1;
                    self.column += width;
                    let used = width.min(limit - taken);
                    taken += used;
                    self.pending = width - used;
                }
                _ => break,
            }
        }
        taken
    }

    fn eol(&self) -> bool {
        matches!(self.bytes.get(self.at), None | Some(b'\r' | b'\n'))
    }
}

fn skip_containers(text: &str, containers: &[Container]) -> usize {
    let mut prefix = Prefix::new(text, 0);
    for container in containers {
        let saved = prefix;
        let matched = match *container {
            Container::Quote => {
                prefix.spaces(3);
                if prefix.bytes.get(prefix.at) == Some(&b'>') {
                    prefix.at += 1;
                    prefix.column += 1;
                    prefix.spaces(1);
                    true
                } else {
                    false
                }
            }
            Container::Indent(indent) => prefix.spaces(indent) == indent || prefix.eol(),
        };
        if !matched {
            prefix = saved;
            break;
        }
    }
    prefix.at
}

/// The item range begins before its local indentation and marker. Derive the
/// continuation indentation once, while building the copy-time source map.
fn item_indent(text: &str, start: usize) -> usize {
    let line = text[..start].rfind(['\r', '\n']).map_or(0, |at| at + 1);
    let column = text[line..start].bytes().fold(0, |col, byte| {
        if byte == b'\t' {
            col + 4 - col % 4
        } else {
            col + 1
        }
    });
    let mut prefix = Prefix::new(&text[start..], column);
    let leading = prefix.spaces(3);
    let marker = prefix.at;
    while prefix.bytes.get(prefix.at).is_some_and(u8::is_ascii_digit) {
        prefix.at += 1;
    }
    // Parser Item events guarantee a bullet or ordered-list delimiter here.
    prefix.at += 1;
    let width = prefix.at - marker;
    prefix.column += width;
    let spaces = prefix.spaces(5);
    leading + width + if spaces > 4 || spaces == 0 { 1 } else { spaces }
}
