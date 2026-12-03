//! Markdown to a small render tree. Pure Rust: no GPUI.
//!
//! The transcript renders user and assistant text with the same constructs:
//! paragraphs, headings, emphasis, inline code, fenced code blocks, lists
//! (nested, ordered or not, with task markers), block quotes, rules, links,
//! GFM tables, footnotes and bare URLs. A link is clickable when its
//! destination may be opened ([`is_openable`]: `http`, `https` or `mailto`); its
//! destination is carried on the [`Inline`] ([`Link`]) for the view to open.
//! Any other link is plain text. An image shows its alt text (or address) as a
//! label that links to the address, and is never fetched. Raw HTML is shown as
//! text, never interpreted, except that an inline `<br>` is a line break.
//!
//! Inline text is one `String` plus ordered, non-overlapping [`Span`]s, which is
//! what GPUI's `StyledText` consumes, so a paragraph is one text element.
//!
//! A message that is still streaming is parsed incrementally by [`Document`]:
//! only the last top-level block is parsed again when text is appended.

use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;

use pulldown_cmark::{Alignment, CodeBlockKind, Event, HeadingLevel, Options, Parser, Tag, TagEnd};

use super::text::hash_of;

/// The extensions parsed: GFM strikethrough, task lists, tables and footnotes.
pub(super) const OPTIONS: Options = Options::ENABLE_STRIKETHROUGH
    .union(Options::ENABLE_TASKLISTS)
    .union(Options::ENABLE_TABLES)
    .union(Options::ENABLE_FOOTNOTES);

/// Body rows drawn in one markdown table, shared with source selection so
/// omitted rows cannot be mistaken for the prose that follows the table.
pub(crate) const TABLE_ROWS: usize = 100;

/// Inline style flags of one span.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpanStyle {
    /// Strong emphasis.
    pub bold: bool,
    /// Emphasis.
    pub italic: bool,
    /// Inline code.
    pub code: bool,
    /// Struck through.
    pub strike: bool,
    /// Inside a link.
    pub link: bool,
    /// A footnote reference.
    pub note: bool,
}

impl SpanStyle {
    /// No styling.
    pub const PLAIN: Self = Self {
        bold: false,
        italic: false,
        code: false,
        strike: false,
        link: false,
        note: false,
    };

    /// Whether any flag is set.
    #[must_use]
    pub const fn is_plain(self) -> bool {
        !(self.bold || self.italic || self.code || self.strike || self.link || self.note)
    }
}

/// A styled byte range of an [`Inline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Span {
    /// Byte range into [`Inline::text`].
    pub range: Range<usize>,
    /// Its style.
    pub style: SpanStyle,
    /// The destination of a link span (`style.link`), else `None`.
    pub target: Option<Arc<str>>,
}

/// A run of inline text. The text is shared (`Arc<str>`), so building a GPUI
/// text element from it each frame copies nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Inline {
    /// The text, with soft breaks as spaces and hard breaks as newlines.
    pub text: Arc<str>,
    /// Styled ranges in order, covering `text` without gaps or overlap.
    pub spans: Vec<Span>,
    /// The clickable links, in text order, shared for the view's listeners.
    pub links: Arc<[Link]>,
    /// A hash of `links`, computed once when the text is parsed: the view names
    /// the element with it, so a link whose destination changes is a new element.
    pub links_hash: u64,
}

/// A clickable link: the range of its text and where a click opens.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Link {
    /// Byte range into [`Inline::text`].
    pub range: Range<usize>,
    /// The destination as written; [`is_openable`] holds for it.
    pub target: Arc<str>,
}

impl Inline {
    /// No text.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            text: Arc::from(""),
            spans: Vec::new(),
            links: Arc::from(Vec::new()),
            links_hash: hash_links(&[]),
        }
    }
}

/// Whether a link to `url` may be opened: an `http`, `https` or `mailto`
/// address, with no control characters. The scheme's case does not matter.
#[must_use]
pub fn is_openable(url: &str) -> bool {
    ["https://", "http://", "mailto:"].iter().any(|scheme| {
        url.len() > scheme.len()
            && url
                .get(..scheme.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
    }) && !url.chars().any(char::is_control)
}

/// The destination a link to `url` opens, if it may be opened.
fn destination(url: &str) -> Option<Arc<str>> {
    is_openable(url).then(|| Arc::from(url))
}

/// An [`Inline`] while it is being built.
#[derive(Debug, Default)]
struct InlineBuf {
    text: String,
    spans: Vec<Span>,
    /// The text of every explicit link and image label, rejected ones too: a
    /// bare address inside one is not linked.
    explicit: Vec<Range<usize>>,
}

/// A hash of the links' ranges and destinations. Each distinct destination is
/// hashed once: a long address split by styles has a link per span, and those
/// links share one allocation.
fn hash_links(links: &[Link]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    let mut previous: Option<&Arc<str>> = None;
    for link in links {
        link.range.hash(&mut hasher);
        if !previous.is_some_and(|prev| Arc::ptr_eq(prev, &link.target)) {
            link.target.hash(&mut hasher);
        }
        previous = Some(&link.target);
    }
    hasher.finish()
}

impl InlineBuf {
    fn freeze(mut self) -> Inline {
        self.link_bare_urls();
        let links: Vec<Link> = self
            .spans
            .iter()
            .filter_map(|span| {
                Some(Link {
                    range: span.range.clone(),
                    target: span.target.clone()?,
                })
            })
            .collect();
        let links_hash = hash_links(&links);
        Inline {
            text: self.text.into(),
            spans: self.spans,
            links: links.into(),
            links_hash,
        }
    }

    const fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    fn push(&mut self, text: &str, style: SpanStyle, target: Option<Arc<str>>) {
        if text.is_empty() {
            return;
        }
        let start = self.text.len();
        self.text.push_str(text);
        let end = self.text.len();
        match self.spans.last_mut() {
            Some(last)
                if last.style == style && last.target == target && last.range.end == start =>
            {
                last.range.end = end;
            }
            _ => self.spans.push(Span {
                range: start..end,
                style,
                target,
            }),
        }
    }

    /// GFM's extended autolinks: a bare `http://` or `https://` address in
    /// plain text is styled as a link. Done on the whole run, because the
    /// parser splits text at characters such as `_`.
    fn link_bare_urls(&mut self) {
        if !self.text.contains("http") {
            return;
        }
        // Each address is stored once and shared by every span it covers. Explicit
        // links keep their own text: `[https://a.example](./x.md)` stays plain.
        let urls: Vec<(Range<usize>, Arc<str>)> = bare_urls(&self.text)
            .into_iter()
            .filter(|url| {
                !self
                    .explicit
                    .iter()
                    .any(|e| e.start < url.end && url.start < e.end)
            })
            .map(|url| {
                let target: Arc<str> = Arc::from(&self.text[url.clone()]);
                (url, target)
            })
            .collect();
        if urls.is_empty() {
            return;
        }
        let mut spans: Vec<Span> = Vec::with_capacity(self.spans.len() + 2 * urls.len());
        let mut push = |range: Range<usize>, style: SpanStyle, target: Option<Arc<str>>| match spans
            .last_mut()
        {
            Some(last)
                if last.style == style
                    && last.target == target
                    && last.range.end == range.start =>
            {
                last.range.end = range.end;
            }
            _ => spans.push(Span {
                range,
                style,
                target,
            }),
        };
        for span in &self.spans {
            if span.style.code || span.style.link {
                push(span.range.clone(), span.style, span.target.clone());
                continue;
            }
            let mut at = span.range.start;
            for (url, target) in urls
                .iter()
                .filter(|(u, _)| u.start < span.range.end && u.end > span.range.start)
            {
                let (start, end) = (url.start.max(span.range.start), url.end.min(span.range.end));
                if start > at {
                    push(at..start, span.style, None);
                }
                // The whole address, even where this span covers only part of it.
                push(
                    start..end,
                    SpanStyle {
                        link: true,
                        ..span.style
                    },
                    Some(Arc::clone(target)),
                );
                at = end;
            }
            if at < span.range.end {
                push(at..span.range.end, span.style, None);
            }
        }
        self.spans = spans;
    }
}

/// Byte ranges of the bare web addresses in `text`.
fn bare_urls(text: &str) -> Vec<Range<usize>> {
    let mut urls = Vec::new();
    let mut from = 0;
    while let Some(found) = text[from..].find("http") {
        let start = from + found;
        from = start + 4;
        let rest = &text[start..];
        let scheme = if rest.starts_with("https://") {
            8
        } else if rest.starts_with("http://") {
            7
        } else {
            continue;
        };
        if text[..start]
            .chars()
            .next_back()
            .is_some_and(char::is_alphanumeric)
        {
            continue;
        }
        let len = rest
            .find(|c: char| c.is_whitespace() || c == '<')
            .unwrap_or(rest.len());
        let mut end = start + len;
        while let Some(last) = text[start..end].chars().next_back() {
            let url = &text[start..end];
            let trim = match last {
                '.' | ',' | ':' | ';' | '!' | '?' | '\'' | '"' | '*' | '~' => true,
                ')' => url.matches('(').count() < url.matches(')').count(),
                ']' => url.matches('[').count() < url.matches(']').count(),
                _ => false,
            };
            if !trim {
                break;
            }
            end -= last.len_utf8();
        }
        if end > start + scheme && is_openable(&text[start..end]) {
            urls.push(start..end);
            from = end;
        }
    }
    urls
}

/// Column alignment, from the table's delimiter row.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Align {
    /// `---` or `:---`.
    #[default]
    Left,
    /// `:---:`.
    Center,
    /// `---:`.
    Right,
}

impl From<Alignment> for Align {
    fn from(alignment: Alignment) -> Self {
        match alignment {
            Alignment::None | Alignment::Left => Self::Left,
            Alignment::Center => Self::Center,
            Alignment::Right => Self::Right,
        }
    }
}

/// What the layout needs to know about one table column, estimated from its
/// content when the table is parsed (so once per block revision, not per
/// frame). Logical pixels of text, cell padding not included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnWidth {
    /// The width at which the widest cell fits on one line (capped).
    pub preferred: u16,
    /// The width of the longest word: the column does not shrink below it.
    pub min: u16,
}

/// Estimated advance of a proportional glyph at the table's 13px size.
const PROPORTIONAL_PX: f32 = 7.4;
/// Estimated advance of a monospace glyph at 13px (0.6 em).
const MONO_PX: f32 = 7.9;
/// Medium weight is a little wider than regular.
const MEDIUM_FACTOR: f32 = 1.07;
/// Estimated advance of a wide (CJK and similar) glyph.
const WIDE_PX: f32 = 13.0;
/// A column prefers at most this much, however long its cells are.
const MAX_PREFERRED_PX: f32 = 560.0;
/// A column never insists on more than this for one unbreakable word.
const MAX_MIN_PX: f32 = 180.0;
/// A column is never narrower than this.
const FLOOR_MIN_PX: f32 = 24.0;

/// A GFM table. Every row has exactly one cell per column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    /// Alignment per column.
    pub aligns: Vec<Align>,
    /// Width estimates per column.
    pub widths: Vec<ColumnWidth>,
    /// The header cells.
    pub header: Vec<Inline>,
    /// The body rows.
    pub rows: Vec<Vec<Inline>>,
}

impl Table {
    /// A table whose rows are padded with empty cells (or cut) to the header's
    /// width, with column widths estimated from the content.
    fn new(mut aligns: Vec<Align>, header: Vec<Inline>, mut rows: Vec<Vec<Inline>>) -> Self {
        let columns = header.len();
        aligns.resize(columns, Align::Left);
        for row in &mut rows {
            row.resize_with(columns, Inline::empty);
        }
        let widths = (0..columns)
            .map(|c| {
                let (mut line, mut word) = (0.0f32, 0.0f32);
                for (ix, cell) in std::iter::once(&header[c])
                    .chain(rows.iter().map(|r| &r[c]))
                    .enumerate()
                {
                    // The header row is set in the medium weight.
                    let (l, w) = measure(cell, ix == 0);
                    line = line.max(l);
                    word = word.max(w);
                }
                let min = word.clamp(FLOOR_MIN_PX, MAX_MIN_PX);
                let preferred = line.clamp(min, MAX_PREFERRED_PX.max(min));
                ColumnWidth {
                    preferred: px_u16(preferred),
                    min: px_u16(min),
                }
            })
            .collect();
        Self {
            aligns,
            widths,
            header,
            rows,
        }
    }

    /// The table as tab-separated text, the header first. A tab or newline
    /// inside a cell becomes a space.
    #[must_use]
    pub fn to_tsv(&self) -> String {
        let mut out = String::new();
        for row in std::iter::once(&self.header).chain(&self.rows) {
            for (ix, cell) in row.iter().enumerate() {
                if ix > 0 {
                    out.push('\t');
                }
                out.extend(
                    cell.text
                        .chars()
                        .map(|c| if matches!(c, '\t' | '\n') { ' ' } else { c }),
                );
            }
            out.push('\n');
        }
        out
    }
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a pixel estimate clamped to a few hundred"
)]
fn px_u16(px: f32) -> u16 {
    px.ceil().clamp(0.0, f32::from(u16::MAX)) as u16
}

/// `(widest line, longest word)` of a cell, in estimated pixels.
fn measure(cell: &Inline, medium: bool) -> (f32, f32) {
    let (mut widest, mut longest) = (0.0f32, 0.0f32);
    let (mut line, mut word) = (0.0f32, 0.0f32);
    for span in &cell.spans {
        for c in cell.text[span.range.clone()].chars() {
            if c == '\n' {
                widest = widest.max(line);
                longest = longest.max(word);
                (line, word) = (0.0, 0.0);
                continue;
            }
            let advance = if u32::from(c) >= 0x2E80 {
                WIDE_PX
            } else if span.style.code {
                MONO_PX
            } else if medium || span.style.bold {
                PROPORTIONAL_PX * MEDIUM_FACTOR
            } else {
                PROPORTIONAL_PX
            };
            line += advance;
            if c.is_whitespace() {
                longest = longest.max(word);
                word = 0.0;
            } else {
                word += advance;
            }
        }
    }
    (widest.max(line), longest.max(word))
}

/// A block of a document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Block {
    /// A paragraph.
    Paragraph(Inline),
    /// A heading, level 1 to 6.
    Heading {
        /// 1 to 6.
        level: u8,
        /// The heading text.
        text: Inline,
    },
    /// A fenced or indented code block, or a block of raw HTML shown as text.
    Code {
        /// The info string's first word, if any (`html` for raw HTML).
        lang: Option<String>,
        /// The code, without the trailing newline.
        text: Arc<str>,
    },
    /// A list.
    List {
        /// The first number of an ordered list.
        start: Option<u64>,
        /// One block sequence per item.
        items: Vec<Vec<Self>>,
    },
    /// A block quote.
    Quote(Vec<Self>),
    /// A horizontal rule.
    Rule,
    /// A GFM table. Shared, so a cached document hands it out without copying.
    Table(Arc<Table>),
    /// A footnote's definition.
    Footnote {
        /// The label the reference used.
        label: String,
        /// The note's content.
        blocks: Vec<Self>,
    },
}

#[derive(Debug)]
enum Frame {
    Root(Vec<Block>),
    Quote(Vec<Block>),
    Item(Vec<Block>),
    List {
        start: Option<u64>,
        items: Vec<Vec<Block>>,
    },
    Footnote {
        label: String,
        blocks: Vec<Block>,
    },
}

/// A table while its cells arrive.
#[derive(Debug, Default)]
struct TableBuf {
    aligns: Vec<Align>,
    header: Vec<Inline>,
    rows: Vec<Vec<Inline>>,
    /// The cells of the row (or header) in progress.
    row: Vec<Inline>,
    /// The cell in progress.
    cell: Option<InlineBuf>,
}

#[derive(Debug)]
enum Leaf {
    None,
    Paragraph(InlineBuf),
    Heading(u8, InlineBuf),
    Code { lang: Option<String>, text: String },
    Table(TableBuf),
}

/// Where a top-level block began.
#[derive(Debug, Clone, Copy)]
struct TailMark {
    /// Byte offset into the parsed source.
    offset: usize,
    /// Top-level blocks complete before it.
    root_blocks: usize,
}

/// A link or image being written: its destination if it may be opened (`None`
/// is plain text), and where its text began.
#[derive(Debug)]
struct Open {
    target: Option<Arc<str>>,
    from: usize,
}

struct Builder {
    stack: Vec<Frame>,
    leaf: Leaf,
    style: SpanStyle,
    bold: u32,
    italic: u32,
    strike: u32,
    /// The open links and images, innermost last.
    targets: Vec<Open>,
    /// The addresses of the open images, innermost last.
    images: Vec<String>,
    /// Where each top-level block began, in order.
    marks: Vec<TailMark>,
}

impl Builder {
    fn new() -> Self {
        Self {
            stack: vec![Frame::Root(Vec::new())],
            leaf: Leaf::None,
            style: SpanStyle::PLAIN,
            bold: 0,
            italic: 0,
            strike: 0,
            targets: Vec::new(),
            images: Vec::new(),
            marks: Vec::new(),
        }
    }

    fn restyle(&mut self) {
        self.style = SpanStyle {
            bold: self.bold > 0,
            italic: self.italic > 0,
            code: false,
            strike: self.strike > 0,
            link: self
                .targets
                .last()
                .is_some_and(|open| open.target.is_some()),
            note: false,
        };
    }

    /// The destination the text being written links to: the innermost link.
    fn target(&self) -> Option<Arc<str>> {
        self.targets.last().and_then(|open| open.target.clone())
    }

    /// Starts a link or image whose text begins at the end of the text so far.
    fn open(&mut self, target: Option<Arc<str>>) {
        let from = self.inline().text.len();
        self.targets.push(Open { target, from });
        self.restyle();
    }

    /// Ends the innermost link or image, recording its text as explicit.
    fn close(&mut self) {
        if let Some(open) = self.targets.pop() {
            let to = self.inline().text.len();
            self.inline().explicit.push(open.from..to);
        }
        self.restyle();
    }

    fn blocks(&mut self) -> &mut Vec<Block> {
        match self.stack.last_mut() {
            Some(
                Frame::Root(b)
                | Frame::Quote(b)
                | Frame::Item(b)
                | Frame::Footnote { blocks: b, .. },
            ) => b,
            // A list's direct children are items; stray blocks go to a fresh
            // item so malformed input never panics.
            Some(Frame::List { items, .. }) => {
                items.push(Vec::new());
                let last = items.len() - 1;
                &mut items[last]
            }
            None => unreachable!("the root frame is never popped"),
        }
    }

    /// Notes that a top-level block begins at byte `at` (a block opening
    /// inside a container does not count).
    fn mark_block(&mut self, at: usize) {
        if let [Frame::Root(blocks)] = self.stack.as_slice() {
            self.marks.push(TailMark {
                offset: at,
                root_blocks: blocks.len(),
            });
        }
    }

    fn flush_leaf(&mut self) {
        let block = match std::mem::replace(&mut self.leaf, Leaf::None) {
            Leaf::None => return,
            Leaf::Paragraph(inline) => {
                if inline.is_empty() {
                    return;
                }
                Block::Paragraph(inline.freeze())
            }
            Leaf::Heading(level, text) => Block::Heading {
                level,
                text: text.freeze(),
            },
            Leaf::Code { lang, mut text } => {
                if text.ends_with('\n') {
                    text.pop();
                }
                Block::Code {
                    lang,
                    text: text.into(),
                }
            }
            Leaf::Table(t) => Block::Table(Arc::new(Table::new(t.aligns, t.header, t.rows))),
        };
        self.blocks().push(block);
    }

    fn inline(&mut self) -> &mut InlineBuf {
        if matches!(self.leaf, Leaf::None) {
            // Tight list items have text without a paragraph around it.
            self.leaf = Leaf::Paragraph(InlineBuf::default());
        }
        match &mut self.leaf {
            Leaf::Paragraph(i) | Leaf::Heading(_, i) => i,
            Leaf::Table(t) => t.cell.get_or_insert_with(InlineBuf::default),
            Leaf::None | Leaf::Code { .. } => unreachable!("handled by the caller"),
        }
    }

    fn text(&mut self, text: &str) {
        if let Leaf::Code { text: code, .. } = &mut self.leaf {
            code.push_str(text);
            return;
        }
        let (style, target) = (self.style, self.target());
        self.inline().push(text, style, target);
    }

    fn pop_container(&mut self) {
        self.flush_leaf();
        if self.stack.len() <= 1 {
            return;
        }
        let Some(frame) = self.stack.pop() else {
            return;
        };
        match frame {
            Frame::Quote(b) => self.blocks().push(Block::Quote(b)),
            Frame::List { start, items } => self.blocks().push(Block::List { start, items }),
            Frame::Footnote { label, blocks } => {
                self.blocks().push(Block::Footnote { label, blocks });
            }
            Frame::Item(b) => {
                if let Some(Frame::List { items, .. }) = self.stack.last_mut() {
                    items.push(b);
                }
            }
            Frame::Root(_) => {}
        }
    }

    /// Feeds one event; `at` is the byte offset in the source where it begins.
    fn event(&mut self, event: Event<'_>, at: usize) {
        match event {
            Event::Start(tag) => self.start(tag, at),
            Event::End(tag) => self.end(tag),
            Event::Text(t) | Event::Html(t) => self.text(&t),
            Event::InlineHtml(t) => {
                // The one tag that is layout rather than markup.
                if is_line_break_tag(&t) {
                    self.text("\n");
                } else {
                    self.text(&t);
                }
            }
            Event::Code(t) => {
                let style = SpanStyle {
                    code: true,
                    ..self.style
                };
                let target = self.target();
                self.inline().push(&t, style, target);
            }
            Event::FootnoteReference(label) => {
                let style = SpanStyle {
                    note: true,
                    ..self.style
                };
                let target = self.target();
                self.inline().push(&format!("[{label}]"), style, target);
            }
            Event::SoftBreak => self.text(" "),
            Event::HardBreak => self.text("\n"),
            Event::Rule => {
                self.flush_leaf();
                self.mark_block(at);
                self.blocks().push(Block::Rule);
            }
            Event::TaskListMarker(done) => self.text(if done { "[x] " } else { "[ ] " }),
            _ => {}
        }
    }

    fn start(&mut self, tag: Tag<'_>, at: usize) {
        if matches!(
            tag,
            Tag::Paragraph
                | Tag::Heading { .. }
                | Tag::CodeBlock(_)
                | Tag::BlockQuote(_)
                | Tag::List(_)
                | Tag::Table(_)
                | Tag::HtmlBlock
                | Tag::FootnoteDefinition(_)
        ) {
            self.flush_leaf();
            self.mark_block(at);
        }
        match tag {
            Tag::Paragraph => {
                self.leaf = Leaf::Paragraph(InlineBuf::default());
            }
            Tag::Heading { level, .. } => {
                self.leaf = Leaf::Heading(heading_level(level), InlineBuf::default());
            }
            Tag::CodeBlock(kind) => {
                let lang = match kind {
                    CodeBlockKind::Fenced(info) => info
                        .split_whitespace()
                        .next()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                    CodeBlockKind::Indented => None,
                };
                self.leaf = Leaf::Code {
                    lang,
                    text: String::new(),
                };
            }
            Tag::HtmlBlock => {
                self.leaf = Leaf::Code {
                    lang: Some("html".to_owned()),
                    text: String::new(),
                };
            }
            Tag::Table(aligns) => {
                self.leaf = Leaf::Table(TableBuf {
                    aligns: aligns.into_iter().map(Align::from).collect(),
                    ..TableBuf::default()
                });
            }
            Tag::TableCell => {
                if let Leaf::Table(t) = &mut self.leaf {
                    t.cell = Some(InlineBuf::default());
                }
            }
            Tag::BlockQuote(_) => self.stack.push(Frame::Quote(Vec::new())),
            Tag::FootnoteDefinition(label) => self.stack.push(Frame::Footnote {
                label: label.into_string(),
                blocks: Vec::new(),
            }),
            Tag::List(start) => self.stack.push(Frame::List {
                start,
                items: Vec::new(),
            }),
            Tag::Item => {
                self.flush_leaf();
                self.stack.push(Frame::Item(Vec::new()));
            }
            Tag::Emphasis => {
                self.italic += 1;
                self.restyle();
            }
            Tag::Strong => {
                self.bold += 1;
                self.restyle();
            }
            Tag::Strikethrough => {
                self.strike += 1;
                self.restyle();
            }
            Tag::Link { dest_url, .. } => self.open(destination(&dest_url)),
            Tag::Image { dest_url, .. } => {
                // Never fetched: the alt text, as a label that links to the address.
                // Inside a link, the label goes where that link goes.
                self.text("image: ");
                let url = dest_url.into_string();
                // Any enclosing link decides, even a rejected one: its label stays plain.
                let target = self
                    .targets
                    .last()
                    .map_or_else(|| destination(&url), |open| open.target.clone());
                self.open(target);
                self.images.push(url);
            }
            _ => {}
        }
    }

    fn end(&mut self, tag: TagEnd) {
        match tag {
            TagEnd::Paragraph
            | TagEnd::Heading(_)
            | TagEnd::CodeBlock
            | TagEnd::HtmlBlock
            | TagEnd::Table => self.flush_leaf(),
            TagEnd::TableCell => {
                if let Leaf::Table(t) = &mut self.leaf {
                    let cell = t.cell.take().unwrap_or_default();
                    t.row.push(cell.freeze());
                }
            }
            TagEnd::TableHead => {
                if let Leaf::Table(t) = &mut self.leaf {
                    t.header = std::mem::take(&mut t.row);
                }
            }
            TagEnd::TableRow => {
                if let Leaf::Table(t) = &mut self.leaf {
                    let row = std::mem::take(&mut t.row);
                    t.rows.push(row);
                }
            }
            TagEnd::BlockQuote(_) | TagEnd::List(_) | TagEnd::Item | TagEnd::FootnoteDefinition => {
                self.pop_container();
            }
            TagEnd::Emphasis => {
                self.italic = self.italic.saturating_sub(1);
                self.restyle();
            }
            TagEnd::Strong => {
                self.bold = self.bold.saturating_sub(1);
                self.restyle();
            }
            TagEnd::Strikethrough => {
                self.strike = self.strike.saturating_sub(1);
                self.restyle();
            }
            TagEnd::Link => self.close(),
            TagEnd::Image => {
                if let Some(url) = self.images.pop() {
                    // No alt text: the address is the label (still linked).
                    let from = self.targets.last().map(|open| open.from);
                    if from == Some(self.inline().text.len()) {
                        self.text(&url);
                    }
                }
                self.close();
            }
            _ => {}
        }
    }

    fn finish(mut self) -> (Vec<Block>, Vec<TailMark>) {
        self.flush_leaf();
        while self.stack.len() > 1 {
            self.pop_container();
        }
        let blocks = match self.stack.pop() {
            Some(Frame::Root(b)) => b,
            _ => Vec::new(),
        };
        (blocks, self.marks)
    }
}

/// `<br>`, `<br/>` and `<br />`, in any case.
pub(super) fn is_line_break_tag(html: &str) -> bool {
    let inner = html
        .trim()
        .trim_start_matches('<')
        .trim_end_matches('>')
        .trim_end_matches('/')
        .trim();
    inner.eq_ignore_ascii_case("br") && html.trim().starts_with('<') && html.trim().ends_with('>')
}

const fn heading_level(level: HeadingLevel) -> u8 {
    match level {
        HeadingLevel::H1 => 1,
        HeadingLevel::H2 => 2,
        HeadingLevel::H3 => 3,
        HeadingLevel::H4 => 4,
        HeadingLevel::H5 => 5,
        HeadingLevel::H6 => 6,
    }
}

fn parse_marked(source: &str) -> (Vec<Block>, Vec<TailMark>) {
    let mut builder = Builder::new();
    for (event, range) in Parser::new_ext(source, OPTIONS).into_offset_iter() {
        builder.event(event, range.start);
    }
    builder.finish()
}

/// Parses `source` into blocks.
#[must_use]
pub fn parse(source: &str) -> Vec<Block> {
    parse_marked(source).0
}

/// The blocks of a [`Document`], cheap to clone: two reference counts.
#[derive(Debug, Clone, Default)]
pub struct Blocks {
    stable: Arc<Vec<Block>>,
    tail: Arc<Vec<Block>>,
}

impl Blocks {
    /// The blocks in order.
    pub fn iter(&self) -> impl Iterator<Item = &Block> {
        self.stable.iter().chain(self.tail.iter())
    }
}

/// A parsed message that is parsed again, incrementally, as its text grows.
///
/// Streaming appends to the end of the text, which can only change the last
/// top-level block (a paragraph grows, a table gains a row). So the blocks
/// before it are kept (`stable`, never parsed again while the text before them
/// is unchanged, checked by hash) and only the source from the last block's
/// first line on is parsed again. Anything else (the text was replaced) parses
/// from the start.
///
/// One thing this does not follow: a link reference definition (`[x]: url`)
/// that arrives after the paragraph using `[x]` does not reach back into the
/// blocks already kept. The next full parse (the final text) does.
#[derive(Debug, Default)]
pub struct Document {
    stable: Arc<Vec<Block>>,
    /// Bytes of the text `stable` covers, and their hash.
    stable_end: usize,
    stable_hash: u64,
    tail: Arc<Vec<Block>>,
    seen: Option<Seen>,
}

/// What the last [`Document::update`] was given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Seen {
    len: usize,
    hash: u64,
    streaming: bool,
}

impl Document {
    /// An empty document.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Brings the blocks up to date with `text`. `streaming` says the text is
    /// still arriving: a lone line that is the start of a table (`| a | b |`)
    /// then shows as a table with a header and no rows, instead of as a
    /// paragraph that becomes a table a chunk later.
    pub fn update(&mut self, text: &str, streaming: bool) {
        let seen = Seen {
            len: text.len(),
            hash: hash_of(text),
            streaming,
        };
        if self.seen == Some(seen) {
            return;
        }
        self.seen = Some(seen);
        let reusable = text.is_char_boundary(self.stable_end)
            && hash_of(&text[..self.stable_end]) == self.stable_hash;
        if !reusable {
            self.stable = Arc::default();
            self.stable_end = 0;
            self.stable_hash = hash_of("");
        }
        let source = &text[self.stable_end..];
        let (mut blocks, marks) = parse_marked(source);
        // Settle every block before the last one that follows a blank line.
        // Only then is it certain that text after it cannot merge into it (a
        // table takes a half-typed row that was a paragraph a chunk ago).
        let boundary = marks.iter().rev().find_map(|mark| {
            let at = line_start(source, mark.offset);
            (at > 0 && follows_blank_line(source, at)).then_some((at, mark.root_blocks))
        });
        if let Some((at, settled)) = boundary {
            let settled = settled.min(blocks.len());
            Arc::make_mut(&mut self.stable).extend(blocks.drain(..settled));
            self.stable_end += at;
            self.stable_hash = hash_of(&text[..self.stable_end]);
        }
        if streaming
            && matches!(blocks.last(), Some(Block::Paragraph(_)))
            && let Some(table) = pending_table(&text[self.stable_end..])
        {
            blocks.pop();
            blocks.push(Block::Table(Arc::new(table)));
        }
        self.tail = Arc::new(blocks);
    }

    /// The blocks parsed so far.
    #[must_use]
    pub fn blocks(&self) -> Blocks {
        Blocks {
            stable: Arc::clone(&self.stable),
            tail: Arc::clone(&self.tail),
        }
    }
}

/// The byte offset of the start of the line holding `at`.
fn line_start(source: &str, at: usize) -> usize {
    source[..at].rfind('\n').map_or(0, |ix| ix + 1)
}

/// Whether the line before the one starting at `at` is blank.
fn follows_blank_line(source: &str, at: usize) -> bool {
    let before = source[..at].strip_suffix('\n').unwrap_or(&source[..at]);
    let line = before.rfind('\n').map_or(0, |ix| ix + 1);
    before[line..].trim().is_empty()
}

/// The cells of a table line: split at unescaped pipes, the outer pipes
/// dropped. `None` unless the line starts with a pipe.
fn pipe_cells(line: &str) -> Option<Vec<&str>> {
    let line = line.trim().strip_prefix('|')?;
    let mut cells = Vec::new();
    let mut from = 0;
    let mut escaped = false;
    for (ix, c) in line.char_indices() {
        match c {
            '\\' => escaped = !escaped,
            '|' if !escaped => {
                cells.push(&line[from..ix]);
                from = ix + 1;
            }
            _ => escaped = false,
        }
    }
    if !line[from..].trim().is_empty() {
        cells.push(&line[from..]);
    }
    Some(cells)
}

/// A table that has only begun: its header line, with the delimiter row not
/// (fully) there yet. `source` is the last top-level block's text.
fn pending_table(source: &str) -> Option<Table> {
    let mut lines = source.trim_end().lines();
    let header = lines.next()?;
    let delimiter = lines.next();
    if lines.next().is_some() {
        return None;
    }
    if let Some(d) = delimiter
        && !d
            .trim()
            .chars()
            .all(|c| matches!(c, '|' | '-' | ':' | ' ' | '\t'))
    {
        return None;
    }
    let cells = pipe_cells(header)?;
    if cells.iter().all(|c| c.trim().is_empty()) {
        return None;
    }
    let synthetic = format!("{}\n|{}\n", header.trim(), "---|".repeat(cells.len()));
    match parse_marked(&synthetic).0.pop() {
        Some(Block::Table(table)) => Arc::try_unwrap(table).ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn para(blocks: &[Block], ix: usize) -> &Inline {
        match &blocks[ix] {
            Block::Paragraph(i) => i,
            other => panic!("expected a paragraph, got {other:?}"),
        }
    }

    fn table(blocks: &[Block], ix: usize) -> &Table {
        match &blocks[ix] {
            Block::Table(t) => t,
            other => panic!("expected a table, got {other:?}"),
        }
    }

    fn texts(cells: &[Inline]) -> Vec<&str> {
        cells.iter().map(|c| &*c.text).collect()
    }

    #[test]
    fn paragraphs_emphasis_and_inline_code() {
        let blocks = parse("Hello **bold** and *it* with `code`.\n\nSecond.");
        assert_eq!(blocks.len(), 2);
        let first = para(&blocks, 0);
        assert_eq!(&*first.text, "Hello bold and it with code.");
        let styled: Vec<_> = first
            .spans
            .iter()
            .map(|s| (&first.text[s.range.clone()], s.style))
            .collect();
        assert_eq!(styled[0], ("Hello ", SpanStyle::PLAIN));
        assert!(styled[1].1.bold && styled[1].0 == "bold");
        assert!(styled[3].1.italic && styled[3].0 == "it");
        assert!(styled[5].1.code && styled[5].0 == "code");
        assert_eq!(&*para(&blocks, 1).text, "Second.");
    }

    #[test]
    fn spans_cover_the_text_without_gaps() {
        for src in [
            "a **b *c* d** e `f` ~~g~~ [h](http://x)",
            "plain",
            "**only**",
            "x  \ny",
            "see https://a.example/x_y_z, and `https://b.example` or [c](https://c.example)",
            "![alt text](pic.png) after[^1]\n\n[^1]: note",
        ] {
            let blocks = parse(src);
            for b in &blocks {
                if let Block::Paragraph(i) = b {
                    let mut at = 0;
                    for s in &i.spans {
                        assert_eq!(s.range.start, at, "{src}");
                        at = s.range.end;
                    }
                    assert_eq!(at, i.text.len(), "{src}");
                }
            }
        }
    }

    #[test]
    fn fenced_code_keeps_language_and_text() {
        let blocks = parse("Before\n\n```rust\nfn main() {}\nlet x = 1;\n```\n\nAfter");
        assert_eq!(blocks.len(), 3);
        assert_eq!(
            blocks[1],
            Block::Code {
                lang: Some("rust".into()),
                text: "fn main() {}\nlet x = 1;".into()
            }
        );
    }

    #[test]
    fn lists_nest_and_number() {
        let blocks = parse("1. one\n2. two\n   - nested a\n   - nested b\n3. three");
        let Block::List { start, items } = &blocks[0] else {
            panic!("list expected: {blocks:?}");
        };
        assert_eq!(*start, Some(1));
        assert_eq!(items.len(), 3);
        assert_eq!(&*para(&items[0], 0).text, "one");
        let Block::List {
            start: None,
            items: inner,
        } = &items[1][1]
        else {
            panic!("nested list expected: {:?}", items[1]);
        };
        assert_eq!(inner.len(), 2);
    }

    #[test]
    fn loose_and_tight_items_both_become_paragraphs() {
        let tight = parse("- a\n- b");
        let loose = parse("- a\n\n- b");
        for blocks in [tight, loose] {
            let Block::List { items, .. } = &blocks[0] else {
                panic!()
            };
            assert_eq!(&*para(&items[0], 0).text, "a");
            assert_eq!(&*para(&items[1], 0).text, "b");
        }
    }

    #[test]
    fn headings_quotes_rules_and_links() {
        let blocks = parse("# Title\n\n> quoted *text*\n\n---\n\nSee [docs](https://x.y/z).");
        assert!(matches!(&blocks[0], Block::Heading { level: 1, text } if &*text.text == "Title"));
        assert!(matches!(&blocks[1], Block::Quote(inner) if inner.len() == 1));
        assert_eq!(blocks[2], Block::Rule);
        let p = para(&blocks, 3);
        assert_eq!(&*p.text, "See docs.");
        assert!(p.spans.iter().any(|s| s.style.link));
    }

    #[test]
    fn hostile_input_does_not_panic() {
        for src in [
            "",
            "```",
            "- ",
            "> > > >",
            "\u{0}\n\n\t\t",
            "<div>raw html</div>",
            "| a | b |\n|---|---|\n| 1 | 2 |",
            "**unclosed",
            "|\n|-|\n|",
            "| a |\n|:-:|\n| `x | y` |",
            "![](",
            "[^x]\n\n[^x]: [^x]",
        ] {
            let _ = parse(src);
            let mut doc = Document::new();
            doc.update(src, true);
            doc.update(src, false);
        }
    }

    // -- tables ------------------------------------------------------------------

    #[test]
    fn a_table_has_a_header_aligned_columns_and_rows() {
        let blocks = parse(
            "| Group | Steps | Plan |\n|:--|:-:|--:|\n| A | 1, 2 | do it |\n| B | 3 | later |",
        );
        assert_eq!(blocks.len(), 1);
        let t = table(&blocks, 0);
        assert_eq!(texts(&t.header), ["Group", "Steps", "Plan"]);
        assert_eq!(t.aligns, [Align::Left, Align::Center, Align::Right]);
        assert_eq!(t.rows.len(), 2);
        assert_eq!(texts(&t.rows[0]), ["A", "1, 2", "do it"]);
        assert_eq!(texts(&t.rows[1]), ["B", "3", "later"]);
    }

    #[test]
    fn an_undeclared_alignment_is_left() {
        let blocks = parse("| a | b |\n|---|---|\n| 1 | 2 |");
        assert_eq!(table(&blocks, 0).aligns, [Align::Left, Align::Left]);
    }

    #[test]
    fn short_rows_get_empty_cells_and_long_rows_are_cut() {
        let blocks = parse("| a | b | c |\n|---|---|---|\n| 1 |\n| 1 | 2 | 3 | 4 | 5 |");
        let t = table(&blocks, 0);
        assert_eq!(texts(&t.rows[0]), ["1", "", ""]);
        assert_eq!(texts(&t.rows[1]), ["1", "2", "3"]);
        assert!(t.rows.iter().all(|r| r.len() == t.header.len()));
        assert_eq!(t.widths.len(), 3);
    }

    #[test]
    fn an_escaped_pipe_stays_in_its_cell() {
        let blocks = parse("| expr | meaning |\n|---|---|\n| `a \\| b` | or, as \\| text |");
        let t = table(&blocks, 0);
        assert_eq!(t.rows[0].len(), 2);
        assert_eq!(&*t.rows[0][0].text, "a | b");
        assert!(t.rows[0][0].spans[0].style.code);
        assert_eq!(&*t.rows[0][1].text, "or, as | text");
    }

    #[test]
    fn cells_keep_inline_formatting() {
        let blocks = parse(
            "| a | b |\n|---|---|\n| `code`, **bold** *it* | ~~gone~~ [docs](https://x.y) https://z.example/p. |",
        );
        let t = table(&blocks, 0);
        let first = &t.rows[0][0];
        assert_eq!(&*first.text, "code, bold it");
        assert!(first.spans.iter().any(|s| s.style.code));
        assert!(first.spans.iter().any(|s| s.style.bold));
        assert!(first.spans.iter().any(|s| s.style.italic));
        let second = &t.rows[0][1];
        assert!(second.spans.iter().any(|s| s.style.strike));
        let links: Vec<_> = second
            .spans
            .iter()
            .filter(|s| s.style.link)
            .map(|s| &second.text[s.range.clone()])
            .collect();
        // The trailing full stop is not part of the address.
        assert_eq!(links, ["docs", "https://z.example/p"]);
    }

    #[test]
    fn a_table_ends_at_a_blank_line_and_the_text_around_it_survives() {
        let blocks = parse("Before\n\n| a | b |\n|---|---|\n| 1 | 2 |\n\nAfter");
        assert_eq!(blocks.len(), 3);
        assert_eq!(&*para(&blocks, 0).text, "Before");
        assert_eq!(table(&blocks, 1).rows.len(), 1);
        assert_eq!(&*para(&blocks, 2).text, "After");
    }

    #[test]
    fn a_table_inside_a_list_item_or_quote_is_kept() {
        let blocks = parse(
            "- item\n\n  | a | b |\n  |---|---|\n  | 1 | 2 |\n\n> | q | r |\n> |---|---|\n> | 3 | 4 |",
        );
        let Block::List { items, .. } = &blocks[0] else {
            panic!("list expected: {blocks:?}");
        };
        assert!(items[0].iter().any(|b| matches!(b, Block::Table(_))));
        let Block::Quote(inner) = &blocks[1] else {
            panic!("quote expected: {blocks:?}");
        };
        assert!(matches!(inner[0], Block::Table(_)));
    }

    #[test]
    fn a_line_break_tag_in_a_cell_is_a_newline() {
        let blocks = parse("| a |\n|---|\n| one<br>two<br/>three<BR />four |");
        let t = table(&blocks, 0);
        assert_eq!(&*t.rows[0][0].text, "one\ntwo\nthree\nfour");
    }

    #[test]
    fn column_widths_follow_the_content() {
        let blocks = parse(
            "| id | note |\n|---|---|\n| 1 | a long cell that wraps when the table is narrow |\n| 22 | `x` |",
        );
        let t = table(&blocks, 0);
        let (id, note) = (t.widths[0], t.widths[1]);
        assert!(id.preferred < note.preferred, "{id:?} {note:?}");
        // The longest word, not the longest line, is what a column cannot go below.
        assert!(note.min < note.preferred / 2, "{note:?}");
        assert!(id.min <= id.preferred && note.min <= note.preferred);
        assert!(id.min >= 24, "a column is never a sliver: {id:?}");
    }

    #[test]
    fn a_huge_cell_or_word_is_capped() {
        let long = "word ".repeat(400);
        let unbroken = "x".repeat(400);
        let blocks = parse(&format!("| a | b |\n|---|---|\n| {long} | {unbroken} |"));
        let t = table(&blocks, 0);
        assert_eq!(f32::from(t.widths[0].preferred), MAX_PREFERRED_PX);
        assert_eq!(f32::from(t.widths[1].min), MAX_MIN_PX);
        assert!(t.widths[1].preferred >= t.widths[1].min);
    }

    #[test]
    fn code_cells_are_measured_wider_than_prose() {
        let blocks = parse("| p | c |\n|---|---|\n| abcdefghij | `abcdefghij` |");
        let t = table(&blocks, 0);
        assert!(t.widths[1].preferred > t.widths[0].preferred);
    }

    #[test]
    fn a_table_copies_as_tab_separated_text() {
        let blocks = parse("| a | b |\n|---|---|\n| 1, 2 | `x`<br>y |\n| 3 |");
        assert_eq!(table(&blocks, 0).to_tsv(), "a\tb\n1, 2\tx y\n3\t\n");
    }

    #[test]
    fn a_pipe_line_without_a_delimiter_row_is_a_paragraph() {
        let blocks = parse("| not | a table |\n| still | not |");
        assert!(matches!(blocks[0], Block::Paragraph(_)));
    }

    // -- the GFM audit ------------------------------------------------------------

    #[test]
    fn footnotes_have_a_reference_and_a_definition() {
        let blocks = parse("Claim[^a] and more.\n\n[^a]: The source.");
        let p = para(&blocks, 0);
        assert_eq!(&*p.text, "Claim[a] and more.");
        assert!(p.spans.iter().any(|s| s.style.note));
        let Block::Footnote {
            label,
            blocks: inner,
        } = &blocks[1]
        else {
            panic!("footnote expected: {blocks:?}");
        };
        assert_eq!(label, "a");
        assert_eq!(&*para(inner, 0).text, "The source.");
    }

    #[test]
    fn raw_html_is_text_and_never_interpreted() {
        let blocks =
            parse("<div onclick=\"x()\">\n<b>raw</b>\n</div>\n\nInline <span>tag</span> text.");
        let Block::Code { lang, text } = &blocks[0] else {
            panic!("html shown as a code block: {blocks:?}");
        };
        assert_eq!(lang.as_deref(), Some("html"));
        assert!(text.contains("<div onclick=\"x()\">") && text.contains("<b>raw</b>"));
        assert_eq!(&*para(&blocks, 1).text, "Inline <span>tag</span> text.");
    }

    #[test]
    fn images_show_their_alt_text_or_address_as_a_label() {
        let with_alt = parse("![the diagram](https://x.example/d.png)");
        let p = para(&with_alt, 0);
        assert_eq!(&*p.text, "image: the diagram");
        assert!(
            p.spans
                .iter()
                .any(|s| s.style.link && &p.text[s.range.clone()] == "the diagram")
        );
        let bare = parse("![](https://x.example/d.png)");
        assert_eq!(&*para(&bare, 0).text, "image: https://x.example/d.png");
    }

    #[test]
    fn bare_urls_become_links_without_their_trailing_punctuation() {
        let blocks =
            parse("See https://a.example/x_y_z, (https://b.example/p) and http://c.example/q?a=1.");
        let p = para(&blocks, 0);
        let links: Vec<_> = p
            .spans
            .iter()
            .filter(|s| s.style.link)
            .map(|s| &p.text[s.range.clone()])
            .collect();
        assert_eq!(
            links,
            [
                "https://a.example/x_y_z",
                "https://b.example/p",
                "http://c.example/q?a=1"
            ]
        );
    }

    // -- links -------------------------------------------------------------------

    /// `(text, destination)` of each clickable link of `inline`, in order.
    fn links(inline: &Inline) -> Vec<(&str, &str)> {
        inline
            .links
            .iter()
            .map(|l| (&inline.text[l.range.clone()], &*l.target))
            .collect()
    }

    #[test]
    fn inline_reference_autolink_and_bare_links_carry_their_destination() {
        let blocks = parse(
            "[inline](https://a.example/x?y=1) and [ref][r] and <https://auto.example/> and https://bare.example/p.\n\n[r]: https://ref.example/r",
        );
        assert_eq!(
            links(para(&blocks, 0)),
            [
                ("inline", "https://a.example/x?y=1"),
                ("ref", "https://ref.example/r"),
                ("https://auto.example/", "https://auto.example/"),
                ("https://bare.example/p", "https://bare.example/p"),
            ]
        );
    }

    #[test]
    fn adjacent_links_to_different_addresses_stay_apart() {
        let blocks = parse("[a](https://one.example)[b](https://two.example)");
        assert_eq!(
            links(para(&blocks, 0)),
            [("a", "https://one.example"), ("b", "https://two.example")]
        );
    }

    #[test]
    fn mailto_and_images_link_and_other_destinations_are_plain_text() {
        let blocks = parse(
            "[mail](mailto:a@b.example) ![pic](HTTPS://img.example/i.png) [rel](./README.md) [bad](javascript:alert(1)) [local](file:///etc/hosts)",
        );
        let p = para(&blocks, 0);
        assert_eq!(&*p.text, "mail image: pic rel bad local");
        assert_eq!(
            links(p),
            [
                ("mail", "mailto:a@b.example"),
                ("pic", "HTTPS://img.example/i.png"),
            ]
        );
        // Plain text is not styled as a link, so it does not look clickable.
        assert!(p.spans.iter().all(|s| !s.style.link || s.target.is_some()));
    }

    #[test]
    fn code_spans_are_not_linked() {
        let blocks = parse("`https://a.example` and `[x](https://b.example)`");
        assert_eq!(links(para(&blocks, 0)), Vec::<(&str, &str)>::new());
    }

    #[test]
    fn a_bare_address_split_by_styles_shares_one_destination() {
        let blocks = parse("https://example.org/a*b*c**d**e*f*g");
        let p = para(&blocks, 0);
        assert!(p.links.len() > 2, "{p:?}");
        assert_eq!(&*p.links[0].target, "https://example.org/abcdefg");
        assert!(
            p.links
                .windows(2)
                .all(|w| Arc::ptr_eq(&w[0].target, &w[1].target))
        );
    }

    #[test]
    fn a_rejected_link_label_that_reads_as_an_address_stays_plain() {
        let blocks =
            parse("[https://example.com](./notes.md) and [https://x.example](javascript:void(0))");
        let p = para(&blocks, 0);
        assert_eq!(&*p.text, "https://example.com and https://x.example");
        assert!(p.links.is_empty(), "{:?}", links(p));
    }

    #[test]
    fn a_linked_image_takes_the_enclosing_link() {
        let blocks = parse(
            "[![CI](https://img.example/badge.svg)](https://ci.example/actions)\n\n[![logo](./logo.png)](https://site.example/)",
        );
        assert_eq!(
            links(para(&blocks, 0)),
            [("image: CI", "https://ci.example/actions")]
        );
        assert_eq!(
            links(para(&blocks, 1)),
            [("image: logo", "https://site.example/")]
        );
    }

    #[test]
    fn an_image_in_a_rejected_link_is_plain_text() {
        let blocks = parse("[![a](https://img.example/i.png)](./x.md)");
        let p = para(&blocks, 0);
        assert_eq!(&*p.text, "image: a");
        assert!(p.links.is_empty(), "{:?}", links(p));
    }

    #[test]
    fn the_links_hash_names_the_destinations() {
        let same = parse("See https://a.example/x and *more*.");
        let again = parse("See https://a.example/x and *more*.");
        let other = parse("See https://a.example/y and *more*.");
        assert_eq!(para(&same, 0).links_hash, para(&again, 0).links_hash);
        assert_ne!(para(&same, 0).links_hash, para(&other, 0).links_hash);
    }

    #[test]
    fn only_http_https_and_mailto_are_openable() {
        for url in [
            "https://a.example/x",
            "HTTP://a.example",
            "http://a",
            "mailto:a@b.example",
        ] {
            assert!(is_openable(url), "{url}");
        }
        for url in [
            "",
            "https://",
            "mailto:",
            "https:/one-slash",
            "javascript:alert(1)",
            "file:///etc/hosts",
            "data:text/html,x",
            "ftp://a.example",
            "./README.md",
            "/abs/path",
            "//protocol.relative.example",
            "https://a.example/\u{7}bell",
        ] {
            assert!(!is_openable(url), "{url}");
        }
    }

    #[test]
    fn urls_in_code_and_words_that_merely_contain_http_are_left_alone() {
        let blocks = parse("`https://a.example` and nothttps://b.example and http:// alone");
        let p = para(&blocks, 0);
        assert!(p.spans.iter().all(|s| !s.style.link), "{p:?}");
    }

    #[test]
    fn autolinks_and_hard_breaks_and_task_markers() {
        let blocks = parse("<https://auto.example>\nnext  \nline\n\n- [x] done\n- [ ] todo");
        let p = para(&blocks, 0);
        assert_eq!(&*p.text, "https://auto.example next\nline");
        assert!(p.spans.iter().any(|s| s.style.link));
        let Block::List { items, .. } = &blocks[1] else {
            panic!()
        };
        assert_eq!(&*para(&items[0], 0).text, "[x] done");
        assert_eq!(&*para(&items[1], 0).text, "[ ] todo");
    }

    #[test]
    fn nested_quotes_and_deep_lists_nest() {
        let blocks = parse("> a\n>\n> > b\n\n- 1\n  - 2\n    - 3");
        let Block::Quote(outer) = &blocks[0] else {
            panic!()
        };
        assert!(matches!(outer[1], Block::Quote(_)));
        let Block::List { items, .. } = &blocks[1] else {
            panic!()
        };
        let Block::List { items: l2, .. } = &items[0][1] else {
            panic!()
        };
        assert!(matches!(l2[0][1], Block::List { .. }));
    }

    #[test]
    fn heading_levels_one_to_six() {
        let blocks = parse("# 1\n## 2\n### 3\n#### 4\n##### 5\n###### 6");
        let levels: Vec<u8> = blocks
            .iter()
            .map(|b| match b {
                Block::Heading { level, .. } => *level,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(levels, [1, 2, 3, 4, 5, 6]);
    }

    // -- streaming ---------------------------------------------------------------

    /// What a document says about `text`, for comparing against a plain parse.
    fn all(doc: &Document) -> Vec<Block> {
        doc.blocks().iter().cloned().collect()
    }

    const STREAMED: &str = "# Title\n\nIntro with `code` and **bold**.\n\n- one\n- two\n  - nested\n\n| Group | Steps | Plan |\n|:--|--:|---|\n| A | 1 | do `x`, then y |\n| B | 2 | later |\n\n> quoted\n> lines\n\n```rust\nfn main() {}\n```\n\nSetext\n---\n\n1. a\n2. b\n\nLast paragraph, https://x.example/a_b.\n\n---\n\nEnd.";

    #[test]
    fn growing_text_gives_the_same_blocks_as_a_full_parse_at_every_prefix() {
        let mut doc = Document::new();
        for end in (0..=STREAMED.len()).filter(|&e| STREAMED.is_char_boundary(e)) {
            let text = &STREAMED[..end];
            doc.update(text, false);
            assert_eq!(all(&doc), parse(text), "prefix of {end} bytes: {text:?}");
        }
    }

    #[test]
    fn growing_text_in_odd_chunks_matches_a_full_parse() {
        // Three- and seven-byte chunks land mid-line, mid-pipe and mid-fence.
        for step in [3, 7, 31] {
            let mut doc = Document::new();
            let mut end = 0;
            while end < STREAMED.len() {
                end = (end + step).min(STREAMED.len());
                while !STREAMED.is_char_boundary(end) {
                    end += 1;
                }
                doc.update(&STREAMED[..end], false);
                assert_eq!(all(&doc), parse(&STREAMED[..end]), "step {step} at {end}");
            }
        }
    }

    #[test]
    fn replaced_text_parses_from_the_start() {
        let mut doc = Document::new();
        doc.update("First.\n\nSecond.\n\nThird.", false);
        doc.update("Entirely different.\n\nText now.", false);
        assert_eq!(all(&doc), parse("Entirely different.\n\nText now."));
        doc.update("", false);
        assert_eq!(all(&doc).len(), 0);
    }

    #[test]
    fn only_the_last_block_is_parsed_again() {
        let mut doc = Document::new();
        doc.update("One.\n\nTwo.\n\nThree", false);
        let before = doc.blocks();
        assert_eq!(before.stable.len(), 2);
        doc.update("One.\n\nTwo.\n\nThree is growing", false);
        let after = doc.blocks();
        // The settled blocks are the same allocation: not parsed, not copied.
        assert!(Arc::ptr_eq(&before.stable, &after.stable));
        assert_eq!(after.tail.len(), 1);
        // A new block settles the old last one.
        doc.update("One.\n\nTwo.\n\nThree is growing\n\nFour", false);
        assert_eq!(doc.blocks().stable.len(), 3);
    }

    #[test]
    fn unchanged_text_is_not_parsed_again() {
        let mut doc = Document::new();
        doc.update("A.\n\nB.", false);
        let before = doc.blocks();
        doc.update("A.\n\nB.", false);
        assert!(Arc::ptr_eq(&before.tail, &doc.blocks().tail));
    }

    #[test]
    fn a_table_streams_from_header_to_rows_without_a_paragraph_in_between() {
        let steps = [
            "Intro.\n\n| Group | Steps |",
            "Intro.\n\n| Group | Steps |\n",
            "Intro.\n\n| Group | Steps |\n|--",
            "Intro.\n\n| Group | Steps |\n|---|---|",
            "Intro.\n\n| Group | Steps |\n|---|---|\n| A | 1",
            "Intro.\n\n| Group | Steps |\n|---|---|\n| A | 1 |\n| B | 2 |",
        ];
        let mut shapes = Vec::new();
        let mut doc = Document::new();
        for text in steps {
            doc.update(text, true);
            let blocks = all(&doc);
            shapes.push(blocks.iter().map(shape).collect::<Vec<_>>());
        }
        // A paragraph, then a table from the first chunk with a header on.
        for shape in &shapes {
            assert_eq!(shape, &["p", "table"], "{shapes:?}");
        }
        doc.update(steps[0], true);
        let header_only = all(&doc);
        assert_eq!(texts(&table(&header_only, 1).header), ["Group", "Steps"]);
        assert_eq!(table(&header_only, 1).rows.len(), 0);
        // The half-typed row is a row, ragged cells filled.
        doc.update(steps[4], true);
        let half = all(&doc);
        assert_eq!(texts(&table(&half, 1).rows[0]), ["A", "1"]);
    }

    fn shape(block: &Block) -> &'static str {
        match block {
            Block::Paragraph(_) => "p",
            Block::Table(_) => "table",
            _ => "other",
        }
    }

    #[test]
    fn a_pipe_line_is_a_paragraph_once_the_text_is_final() {
        let mut doc = Document::new();
        doc.update("| just | a line", true);
        assert!(matches!(all(&doc)[0], Block::Table(_)));
        doc.update("| just | a line", false);
        assert!(matches!(all(&doc)[0], Block::Paragraph(_)));
    }

    #[test]
    fn a_streaming_paragraph_that_is_not_a_table_header_stays_a_paragraph() {
        let mut doc = Document::new();
        for text in [
            "Plain text | with a pipe",
            "|",
            "| ",
            "| a\nb\nc",
            "| a |\nnot a delimiter",
        ] {
            doc.update(text, true);
            assert!(
                all(&doc).iter().all(|b| !matches!(b, Block::Table(_))),
                "{text:?}"
            );
        }
    }

    #[test]
    fn multibyte_text_streams_across_block_boundaries() {
        let text = "Größe — 日本語\n\n| 列 | b |\n|---|---|\n| ü | 😀 |\n\nSchluss";
        let mut doc = Document::new();
        for end in (0..=text.len()).filter(|&e| text.is_char_boundary(e)) {
            doc.update(&text[..end], false);
            assert_eq!(all(&doc), parse(&text[..end]), "{end}");
        }
    }

    #[test]
    fn the_owners_table_parses_as_three_columns_and_seven_rows_of_inline_code() {
        use crate::transcript::sample::OWNER_TABLE;
        let blocks = parse(OWNER_TABLE);
        assert_eq!(blocks.len(), 3, "{blocks:?}");
        let t = table(&blocks, 1);
        assert_eq!(texts(&t.header), ["Group", "Steps", "Plan"]);
        assert_eq!(t.rows.len(), 7);
        assert!(t.rows.iter().all(|r| r.len() == 3));
        let with_code = t
            .rows
            .iter()
            .filter(|r| r[2].spans.iter().any(|s| s.style.code))
            .count();
        assert_eq!(with_code, 4, "rows A, B, C and G");
        assert_eq!(&*t.rows[0][1].text, "1, 2, 3");
    }

    #[test]
    fn the_audit_documents_have_the_structure_they_claim() {
        use crate::transcript::sample::{
            GFM_AUDIT_BLOCKS, GFM_AUDIT_LISTS, GFM_AUDIT_TABLES, GFM_AUDIT_TEXT, WIDE_TABLE,
        };
        let lists = parse(GFM_AUDIT_LISTS);
        let Block::List { items, .. } = &lists[0] else {
            panic!("{lists:?}")
        };
        // The nested bullets are inside the first item, the ordered list in them.
        assert!(matches!(items[0][1], Block::List { start: None, .. }));
        let Block::List { items: inner, .. } = &items[0][1] else {
            panic!()
        };
        assert!(matches!(inner[1][1], Block::List { start: Some(1), .. }));
        // A loose item keeps its second paragraph.
        let Block::List { items: loose, .. } = &lists[1] else {
            panic!("{lists:?}")
        };
        assert_eq!(loose.last().map(Vec::len), Some(2));

        let text = parse(GFM_AUDIT_TEXT);
        let levels = text
            .iter()
            .filter(|b| matches!(b, Block::Heading { .. }))
            .count();
        assert_eq!(levels, 6);
        assert!(text.iter().any(|b| matches!(b, Block::Footnote { .. })));

        let blocks = parse(GFM_AUDIT_BLOCKS);
        assert!(matches!(&blocks[0], Block::Quote(q) if matches!(q[1], Block::Quote(_))));
        assert_eq!(blocks[1], Block::Rule);
        assert!(matches!(&blocks[2], Block::Code { lang: Some(l), .. } if l == "rust"));
        assert!(matches!(&blocks[3], Block::Code { lang: Some(l), .. } if l == "html"));

        let tables = parse(GFM_AUDIT_TABLES);
        assert_eq!(
            tables
                .iter()
                .filter(|b| matches!(b, Block::Table(_)))
                .count(),
            2
        );
        let wide = parse(WIDE_TABLE);
        assert_eq!(table(&wide, 1).header.len(), 7);
    }

    #[test]
    fn a_streaming_table_differs_from_a_full_parse_only_in_its_last_block() {
        let mut doc = Document::new();
        for end in (0..=STREAMED.len()).filter(|&e| STREAMED.is_char_boundary(e)) {
            let text = &STREAMED[..end];
            doc.update(text, true);
            let (got, want) = (all(&doc), parse(text));
            assert_eq!(got.len(), want.len(), "{text:?}");
            let n = got.len().saturating_sub(1);
            assert_eq!(got[..n], want[..n], "{text:?}");
            // The last block is the same, or a header-only table where a plain
            // parse sees the paragraph that begins one.
            if got.last() != want.last() {
                assert!(
                    matches!(got.last(), Some(Block::Table(t)) if t.rows.is_empty()),
                    "{text:?}"
                );
                assert!(matches!(want.last(), Some(Block::Paragraph(_))), "{text:?}");
            }
        }
    }
}
