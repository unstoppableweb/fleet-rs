//! The slash-menu ranker: a prebuilt search index over one set of commands, and
//! the cap that keeps a typed search short.
//!
//! This is a port of Canopy's ranker (`commandSearch.ts`,
//! `commandSearchIdentity.ts`, `commandPresentation.ts`) and is checked
//! against the same
//! 42 + 10 hand-reviewed conformance vectors Canopy's TypeScript and Dart
//! rankers share (`tests/data/slash-search-vectors.json`).
//!
//! # Ranking in one paragraph
//!
//! A query is normalized (trimmed, lowercased, one leading `/` or `$` removed)
//! and split into tokens on whitespace and `: / _ - . , ( )`, dropping 22
//! stopwords. Every row has up to four *identities* (member name, qualified
//! `plugin:member`, plugin, display name). A row's best match is the best of its
//! identities and its description, in tiers: 1 exact identity, 2 identity
//! prefix, 3 substring or every query token a prefix of an identity token
//! (queries of two or more characters), 4 one-edit typo (tokens of four or more
//! characters), 5 every query token a whole word of the description, 6 an
//! ordered subsequence of a multi-token query inside one identity (shortest
//! span), the last resort. Within a tier: identity strength, more exact
//! tokens, shorter span; then rows that are not [`Candidate::demoted`]; then
//! catalog order. If any identity matched, a single description word is
//! dropped; if only descriptions matched, subsequence rescues are dropped.
//!
//! # Cost
//!
//! [`Index::new`] does all the string work once per set: it lowercases every
//! identity and the description into one arena and records tokens and words as
//! spans into it. [`Index::search`] then touches no heap per row: it allocates
//! the normalized query (and, past six tokens or 32 characters, spills a
//! small vector) and reuses the caller's output and a thread-local scratch
//! for the hits. Matching runs on `&str` slices and char iterators.
//!
//! # Deviations from Canopy
//!
//! * Lengths ("two or more characters", "four or more") count `char`s, where
//!   Canopy counts UTF-16 code units (they differ only outside the BMP).
//! * Description words split on `!is_alphanumeric()`; Canopy splits on
//!   `[^\p{L}\p{N}]`. They differ for a few combining marks only.
//! * A normalized query is cut at [`MAX_QUERY_CHARS`] characters: the
//!   composer never produces more than 200, and the cap keeps a pasted
//!   10,000-character query from costing more than a short one.
//! * An index holds at most [`MAX_ROWS`] rows (and 64 MiB of text); the daemon
//!   never sends more than 256.

use std::cell::RefCell;
use std::cmp::Reverse;
use std::hash::Hash;
use std::ops::Range;

use smallvec::SmallVec;

/// Rows shown for a typed query before `Show all N`.
pub const RESULT_LIMIT: usize = 8;
/// Rows shown per group before `Show all N`.
pub const GROUP_LIMIT: usize = 5;
/// Rows an [`Index`] holds; later rows are ignored.
pub const MAX_ROWS: usize = 4096;
/// Characters of a normalized query that are used.
pub const MAX_QUERY_CHARS: usize = 512;
/// Bytes of identity and description text an [`Index`] holds.
const MAX_ARENA: usize = 64 << 20;

/// Identity strengths, strongest first within a tier.
const MEMBER: u8 = 3;
const QUALIFIED: u8 = 2;
const PLUGIN: u8 = 1;
const LABEL: u8 = 0;

/// Words dropped from a query unless only stopwords remain.
const STOPWORDS: [&str; 22] = [
    "a", "an", "the", "my", "me", "our", "your", "to", "for", "of", "in", "on", "with", "and",
    "or", "this", "that", "it", "is", "be", "do", "please",
];

/// What the index needs to know about one row.
#[derive(Debug, Clone, Copy, Default)]
pub struct Candidate<'a> {
    /// The invocation name, without the trigger (`review`, `plugin:skill`).
    pub name: &'a str,
    /// The description ("" when none).
    pub description: &'a str,
    /// Explicit plugin namespace (wins over one inferred from `name`).
    pub namespace: Option<&'a str>,
    /// Explicit member name (wins over one inferred from `name`).
    pub member_name: Option<&'a str>,
    /// Display name, an additional identity (`/Investigator`).
    pub display_name: Option<&'a str>,
    /// Ranks after an otherwise equal row (a row that is not enabled yet).
    pub demoted: bool,
}

/// A range of bytes in the arena, or of entries in one of the index's lists.
#[derive(Debug, Clone, Copy)]
struct Span {
    start: u32,
    end: u32,
}

impl Span {
    fn of(range: Range<usize>) -> Self {
        Self {
            start: u32::try_from(range.start).unwrap_or(u32::MAX),
            end: u32::try_from(range.end).unwrap_or(u32::MAX),
        }
    }

    const fn range(self) -> Range<usize> {
        self.start as usize..self.end as usize
    }
}

#[derive(Debug)]
struct Ident {
    /// The lowercased text, in the arena.
    text: Span,
    strength: u8,
    /// Its tokens, as a range into `Index::tokens`.
    tokens: Span,
}

#[derive(Debug)]
struct RowData {
    /// Its identities, as a range into `Index::idents`.
    idents: Span,
    /// Its lowercased description words, as a range into `Index::words`.
    words: Span,
    demoted: bool,
}

/// The search index over one set of rows, built once and searched per
/// keystroke. See the module docs.
#[derive(Debug, Default)]
pub struct Index {
    arena: String,
    tokens: Vec<Span>,
    words: Vec<Span>,
    idents: Vec<Ident>,
    rows: Vec<RowData>,
}

/// Reusable working memory for [`Index::search_with`].
#[derive(Debug, Default)]
pub struct Scratch {
    hits: Vec<Hit>,
}

thread_local! {
    static SCRATCH: RefCell<Scratch> = const { RefCell::new(Scratch { hits: Vec::new() }) };
}

/// The strength of one row's best match; smaller sorts first.
#[derive(Debug, Clone, Copy)]
struct Match {
    tier: u8,
    strength: u8,
    exact: u32,
    span: i32,
}

impl Match {
    fn key(self) -> (u8, Reverse<u8>, Reverse<u32>, i32) {
        (
            self.tier,
            Reverse(self.strength),
            Reverse(self.exact),
            self.span,
        )
    }
}

#[derive(Debug)]
struct Hit {
    m: Match,
    demoted: bool,
    ix: u32,
}

/// A prepared query.
struct Query<'a> {
    full: &'a str,
    full_chars: usize,
    tokens: SmallVec<[Token<'a>; 6]>,
    /// `full` as chars, for the subsequence rescue (multi-token queries only).
    chars: SmallVec<[char; 32]>,
}

struct Token<'a> {
    text: &'a str,
    chars: usize,
}

impl<'a> Query<'a> {
    fn new(full: &'a str) -> Self {
        let mut all: SmallVec<[&str; 6]> = SmallVec::new();
        for_each_token(full, is_separator, |r| {
            if let Some(token) = full.get(r) {
                all.push(token);
            }
        });
        let meaningful = all.iter().filter(|t| !STOPWORDS.contains(*t)).count();
        let tokens: SmallVec<[Token<'a>; 6]> = all
            .iter()
            .filter(|t| meaningful == 0 || !STOPWORDS.contains(*t))
            .map(|t| Token {
                text: t,
                chars: t.chars().count(),
            })
            .collect();
        let chars = if tokens.len() > 1 {
            full.chars().collect()
        } else {
            SmallVec::new()
        };
        Self {
            full,
            full_chars: full.chars().count(),
            tokens,
            chars,
        }
    }
}

impl Index {
    /// Builds the index over `rows`; their order is the "catalog order".
    pub fn new<'a>(rows: impl IntoIterator<Item = Candidate<'a>>) -> Self {
        let mut index = Self::default();
        for candidate in rows.into_iter().take(MAX_ROWS) {
            if index.arena.len() > MAX_ARENA {
                break;
            }
            index.push(&candidate);
        }
        index
    }

    /// Rows indexed.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether no rows are indexed.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn push(&mut self, c: &Candidate<'_>) {
        let name = normalize(c.name);
        let display = c.display_name.map(normalize).unwrap_or_default();
        let plugin = first_non_empty([
            c.namespace.map(normalize).unwrap_or_default(),
            prefix_before_colon(&name).to_owned(),
            prefix_before_colon(&display).to_owned(),
        ]);
        let member = first_non_empty([
            c.member_name.map(normalize).unwrap_or_default(),
            name.split_once(':')
                .map_or_else(|| name.clone(), |(_, member)| member.to_owned()),
        ]);
        let qualified = if plugin.is_empty() || member.is_empty() {
            String::new()
        } else {
            format!("{plugin}:{member}")
        };
        let display_strength = if display.contains(':') {
            QUALIFIED
        } else {
            MEMBER
        };

        let first_ident = self.idents.len();
        let mut seen: SmallVec<[&str; 4]> = SmallVec::new();
        for (text, strength) in [
            (&member, MEMBER),
            (&qualified, QUALIFIED),
            (&plugin, PLUGIN),
            (&display, display_strength),
        ] {
            if text.is_empty() || seen.contains(&text.as_str()) {
                continue;
            }
            seen.push(text);
            self.push_ident(text, strength);
        }

        let description = c.description.to_lowercase();
        let first_word = self.words.len();
        let base = self.arena.len();
        self.arena.push_str(&description);
        let mut words = Vec::new();
        for_each_token(
            &description,
            |c| !c.is_alphanumeric(),
            |r| {
                words.push(Span::of(base + r.start..base + r.end));
            },
        );
        self.words.extend(words);

        self.rows.push(RowData {
            idents: Span::of(first_ident..self.idents.len()),
            words: Span::of(first_word..self.words.len()),
            demoted: c.demoted,
        });
    }

    fn push_ident(&mut self, text: &str, strength: u8) {
        let base = self.arena.len();
        self.arena.push_str(text);
        let first_token = self.tokens.len();
        let mut tokens = Vec::new();
        for_each_token(text, is_separator, |r| {
            tokens.push(Span::of(base + r.start..base + r.end));
        });
        self.tokens.extend(tokens);
        self.idents.push(Ident {
            text: Span::of(base..base + text.len()),
            strength,
            tokens: Span::of(first_token..self.tokens.len()),
        });
    }

    fn text(&self, span: Span) -> &str {
        self.arena.get(span.range()).unwrap_or_default()
    }

    /// Clears `out`, then appends the construction-order indices of the rows
    /// matching `query`, best first. An empty query (after normalization)
    /// yields every row in catalog order.
    pub fn search(&self, query: &str, out: &mut Vec<u32>) {
        SCRATCH.with_borrow_mut(|scratch| self.search_with(query, out, scratch));
    }

    /// [`Index::search`] with the caller's working memory.
    pub fn search_with(&self, query: &str, out: &mut Vec<u32>, scratch: &mut Scratch) {
        out.clear();
        let mut full = normalize(query);
        if let Some((cut, _)) = full.char_indices().nth(MAX_QUERY_CHARS) {
            full.truncate(cut);
            full.truncate(full.trim_end().len());
        }
        if full.is_empty() {
            out.extend(0..self.row_count());
            return;
        }
        let query = Query::new(&full);

        let hits = &mut scratch.hits;
        hits.clear();
        let (mut has_identity, mut has_description) = (false, false);
        for (ix, row) in self.rows.iter().enumerate() {
            if let Some(m) = self.match_row(row, &query) {
                has_identity |= m.tier <= 4;
                has_description |= m.tier == 5;
                hits.push(Hit {
                    m,
                    demoted: row.demoted,
                    ix: u32::try_from(ix).unwrap_or(u32::MAX),
                });
            }
        }
        // One word in a long description is too weak beside an identity
        // match; multi-term probes still admit complete description coverage.
        // Subsequence recovery never expands a successful primary-tier search.
        let multi = query.tokens.len() > 1;
        hits.retain(|h| {
            if has_identity {
                h.m.tier <= 4 || (h.m.tier == 5 && multi)
            } else if has_description {
                h.m.tier == 5
            } else {
                true
            }
        });
        // `ix` makes the order total, so an unstable sort is the stable one.
        hits.sort_unstable_by_key(|h| (h.m.key(), h.demoted, h.ix));
        out.extend(hits.iter().map(|h| h.ix));
    }

    fn row_count(&self) -> u32 {
        u32::try_from(self.rows.len()).unwrap_or(u32::MAX)
    }

    /// The strongest match of one row, or `None`.
    fn match_row(&self, row: &RowData, q: &Query<'_>) -> Option<Match> {
        let mut best: Option<Match> = None;
        let mut consider = |m: Match| {
            if best.is_none_or(|b| m.key() < b.key()) {
                best = Some(m);
            }
        };
        for ident in self.idents.get(row.idents.range()).unwrap_or_default() {
            if let Some(m) = self.match_ident(ident, q) {
                consider(m);
            }
        }
        if q.full_chars >= 2 && !q.tokens.is_empty() {
            let words = self.words.get(row.words.range()).unwrap_or_default();
            let has = |token: &str| words.iter().any(|w| self.text(*w) == token);
            if q.tokens.iter().all(|t| has(t.text)) {
                consider(Match {
                    tier: 5,
                    strength: LABEL,
                    exact: count(q.tokens.iter().filter(|t| has(t.text))),
                    span: 0,
                });
            }
        }
        best
    }

    fn match_ident(&self, ident: &Ident, q: &Query<'_>) -> Option<Match> {
        let text = self.text(ident.text);
        let tokens = self.tokens.get(ident.tokens.range()).unwrap_or_default();
        let is_word = |token: &str| tokens.iter().any(|w| self.text(*w) == token);
        // Built lazily: only a row that matches pays for the token count.
        let matched = |tier: u8, span: i32| Match {
            tier,
            strength: ident.strength,
            exact: count(q.tokens.iter().filter(|t| is_word(t.text))),
            span,
        };

        if text == q.full {
            return Some(matched(1, 0));
        }
        if text.starts_with(q.full) {
            return Some(matched(2, 0));
        }
        if q.full_chars < 2 {
            return None;
        }
        let prefixes = |token: &str| tokens.iter().any(|w| self.text(*w).starts_with(token));
        let has_tokens = !q.tokens.is_empty();
        if text.contains(q.full) || (has_tokens && q.tokens.iter().all(|t| prefixes(t.text))) {
            return Some(matched(3, 0));
        }
        if has_tokens {
            let mut used_edit = false;
            let typo = q.tokens.iter().all(|t| {
                if prefixes(t.text) {
                    return true;
                }
                if t.chars < 4 {
                    return false;
                }
                let edited = tokens
                    .iter()
                    .any(|w| is_one_edit_apart(t.text, self.text(*w)));
                used_edit |= edited;
                edited
            });
            if typo && used_edit {
                return Some(matched(
                    4,
                    signed(tokens.len()).saturating_sub(signed(q.tokens.len())),
                ));
            }
        }
        // Multi-token fallback only: preserve literal separators and full
        // coverage.
        if q.tokens.len() > 1 {
            let span = subsequence_span(text, &q.chars)?;
            return Some(matched(6, signed(span)));
        }
        None
    }

    /// The tier of row `ix`'s best match (test hook, Canopy's
    /// `matchSlashCommand`).
    #[cfg(test)]
    fn tier_of(&self, ix: usize, query: &str) -> Option<u8> {
        let full = normalize(query);
        if full.is_empty() {
            return None;
        }
        let query = Query::new(&full);
        self.match_row(self.rows.get(ix)?, &query).map(|m| m.tier)
    }

    /// The identities of row `ix` as `(text, strength)` (test hook, Canopy's
    /// `deriveSearchIdentities`).
    #[cfg(test)]
    fn identities_of(&self, ix: usize) -> Vec<(String, u8)> {
        let Some(row) = self.rows.get(ix) else {
            return Vec::new();
        };
        self.idents[row.idents.range()]
            .iter()
            .map(|i| (self.text(i.text).to_owned(), i.strength))
            .collect()
    }
}

fn count<T>(items: impl Iterator<Item = T>) -> u32 {
    u32::try_from(items.count()).unwrap_or(u32::MAX)
}

fn signed(n: usize) -> i32 {
    i32::try_from(n).unwrap_or(i32::MAX)
}

/// Trims, lowercases and strips at most one leading `/` or `$`.
fn normalize(value: &str) -> String {
    let lowered = value.trim().to_lowercase();
    lowered
        .strip_prefix(['/', '$'])
        .unwrap_or(&lowered)
        .trim()
        .to_owned()
}

fn prefix_before_colon(value: &str) -> &str {
    match value.find(':') {
        Some(ix) if ix > 0 => value.get(..ix).unwrap_or_default(),
        _ => "",
    }
}

fn first_non_empty<const N: usize>(candidates: [String; N]) -> String {
    candidates
        .into_iter()
        .find(|c| !c.is_empty())
        .unwrap_or_default()
}

/// Identity and query tokens split on whitespace and `: / _ - . , ( )`.
fn is_separator(c: char) -> bool {
    c.is_whitespace() || matches!(c, ':' | '/' | '_' | '-' | '.' | ',' | '(' | ')')
}

/// Calls `f` with the byte range of every non-empty run of non-separators.
fn for_each_token(text: &str, is_sep: impl Fn(char) -> bool, mut f: impl FnMut(Range<usize>)) {
    let mut start: Option<usize> = None;
    for (i, c) in text.char_indices() {
        if is_sep(c) {
            if let Some(s) = start.take() {
                f(s..i);
            }
        } else if start.is_none() {
            start = Some(i);
        }
    }
    if let Some(s) = start {
        f(s..text.len());
    }
}

/// True when `a` and `b` differ by exactly one insertion, deletion,
/// substitution or adjacent transposition (optimal string alignment).
fn is_one_edit_apart(a: &str, b: &str) -> bool {
    if a == b {
        return false;
    }
    let (len_a, len_b) = (a.chars().count(), b.chars().count());
    if len_a.abs_diff(len_b) > 1 {
        return false;
    }
    let start = a.chars().zip(b.chars()).take_while(|(x, y)| x == y).count();
    let tail = |s: &str, n: usize| s.chars().skip(n).collect::<SmallVec<[char; 24]>>();
    if len_a == len_b {
        if tail(a, start + 1) == tail(b, start + 1) {
            return true;
        }
        return a.chars().nth(start) == b.chars().nth(start + 1)
            && a.chars().nth(start + 1) == b.chars().nth(start)
            && tail(a, start + 2) == tail(b, start + 2);
    }
    let (longer, shorter) = if len_a > len_b { (a, b) } else { (b, a) };
    tail(longer, start + 1) == tail(shorter, start)
}

/// The length, in chars, of the shortest stretch of `text` that contains
/// `query` as an ordered subsequence.
fn subsequence_span(text: &str, query: &[char]) -> Option<usize> {
    let first = *query.first()?;
    let mut best: Option<usize> = None;
    let mut starts = text.chars();
    let mut at = 0;
    while let Some(c) = starts.next() {
        if c == first {
            let mut rest = starts.clone();
            let (mut matched, mut offset) = (1, at + 1);
            while matched < query.len() {
                let Some(next) = rest.next() else { break };
                if query.get(matched) == Some(&next) {
                    matched += 1;
                }
                offset += 1;
            }
            if matched < query.len() {
                // No later start has more text left to work with.
                break;
            }
            let span = offset - at;
            best = Some(best.map_or(span, |b| b.min(span)));
        }
        at += 1;
    }
    best
}

/// Caps on a ranked list shown for a typed query. A zero means "the default",
/// as an invalid limit does in Canopy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Most rows shown.
    pub total: usize,
    /// Most rows shown per group.
    pub per_group: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            total: RESULT_LIMIT,
            per_group: GROUP_LIMIT,
        }
    }
}

/// Walks `ranked` once, admitting at most `limits.total` rows and at most
/// `limits.per_group` per group (counted across repeated runs of a group);
/// later groups fill slots a full group skipped. Clears `out` and appends the
/// admitted rows in ranked order; returns how many were left out.
pub fn limit_results<G: Eq + Hash>(
    ranked: &[u32],
    group_of: impl Fn(u32) -> G,
    limits: Limits,
    out: &mut Vec<u32>,
) -> usize {
    out.clear();
    let total = if limits.total == 0 {
        RESULT_LIMIT
    } else {
        limits.total
    };
    let per_group = if limits.per_group == 0 {
        GROUP_LIMIT
    } else {
        limits.per_group
    };
    // A handful of groups: a linear scan beats hashing.
    let mut counts: SmallVec<[(G, usize); 4]> = SmallVec::new();
    for &row in ranked {
        if out.len() >= total {
            break;
        }
        let key = group_of(row);
        match counts.iter().position(|(g, _)| *g == key) {
            Some(i) => {
                if counts[i].1 >= per_group {
                    continue;
                }
                counts[i].1 += 1;
            }
            None => counts.push((key, 1)),
        }
        out.push(row);
    }
    ranked.len() - out.len()
}

/// A contiguous run of rows of one group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run<G> {
    /// The group.
    pub key: G,
    /// Which run of this group this is (0 for the first).
    pub occurrence: usize,
    /// The positions in the list the run covers.
    pub rows: Range<usize>,
}

/// Splits `rows` into contiguous same-group runs without reordering them, so
/// a ranked list can head each run instead of regrouping its rows.
pub fn group_runs<G: Eq + Clone>(rows: &[u32], group_of: impl Fn(u32) -> G) -> Vec<Run<G>> {
    let mut runs: Vec<Run<G>> = Vec::new();
    for (at, &row) in rows.iter().enumerate() {
        let key = group_of(row);
        if let Some(last) = runs.last_mut()
            && last.key == key
        {
            last.rows.end = at + 1;
            continue;
        }
        let occurrence = runs.iter().filter(|r| r.key == key).count();
        runs.push(Run {
            key,
            occurrence,
            rows: at..at + 1,
        });
    }
    runs
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    const VECTORS: &str = include_str!("../../../tests/data/slash-search-vectors.json");

    /// A row as the tests write it (Canopy's `row(id, fields)`).
    #[derive(Debug, Clone, Default)]
    struct R {
        id: &'static str,
        name: &'static str,
        description: &'static str,
        namespace: Option<&'static str>,
        member_name: Option<&'static str>,
        display_name: Option<&'static str>,
        demoted: bool,
    }

    fn r(id: &'static str) -> R {
        R {
            id,
            name: id,
            ..R::default()
        }
    }

    impl R {
        fn name(self, name: &'static str) -> Self {
            Self { name, ..self }
        }
        fn desc(self, description: &'static str) -> Self {
            Self {
                description,
                ..self
            }
        }
        fn ns(self, namespace: &'static str) -> Self {
            Self {
                namespace: Some(namespace),
                ..self
            }
        }
        fn member(self, member: &'static str) -> Self {
            Self {
                member_name: Some(member),
                ..self
            }
        }
        fn display(self, display: &'static str) -> Self {
            Self {
                display_name: Some(display),
                ..self
            }
        }
        fn available(self) -> Self {
            Self {
                demoted: true,
                ..self
            }
        }
        fn candidate(&self) -> Candidate<'_> {
            Candidate {
                name: self.name,
                description: self.description,
                namespace: self.namespace,
                member_name: self.member_name,
                display_name: self.display_name,
                demoted: self.demoted,
            }
        }
    }

    fn index(rows: &[R]) -> Index {
        Index::new(rows.iter().map(R::candidate))
    }

    fn ids(rows: &[R], query: &str) -> Vec<&'static str> {
        let mut out = Vec::new();
        index(rows).search(query, &mut out);
        out.iter().map(|&i| rows[i as usize].id).collect()
    }

    fn tier(row: R, query: &str) -> Option<u8> {
        index(&[row]).tier_of(0, query)
    }

    // ---- conformance vectors ---------------------------------------------

    fn vectors() -> serde_json::Value {
        serde_json::from_str(VECTORS).unwrap()
    }

    fn string_field<'a>(v: &'a serde_json::Value, key: &str) -> &'a str {
        v.get(key).and_then(|s| s.as_str()).unwrap_or_default()
    }

    fn optional_field<'a>(v: &'a serde_json::Value, key: &str) -> Option<&'a str> {
        v.get(key).and_then(|s| s.as_str())
    }

    #[test]
    fn the_shared_search_vectors_hold() {
        let vectors = vectors();
        assert_eq!(vectors["version"], 2);
        let cases = vectors["search"].as_array().unwrap();
        assert_eq!(cases.len(), 42);
        for case in cases {
            let rows = case["rows"].as_array().unwrap();
            let index = Index::new(rows.iter().map(|row| Candidate {
                name: string_field(row, "name"),
                description: string_field(row, "description"),
                namespace: optional_field(row, "namespace"),
                member_name: optional_field(row, "memberName"),
                display_name: optional_field(row, "displayName"),
                demoted: optional_field(row, "section") == Some("available"),
            }));
            let mut out = Vec::new();
            index.search(string_field(case, "query"), &mut out);
            let got: Vec<&str> = out
                .iter()
                .map(|&i| string_field(&rows[i as usize], "id"))
                .collect();
            let expected: Vec<&str> = case["expected"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(
                got,
                expected,
                "{}: {:?}",
                string_field(case, "case"),
                string_field(case, "query")
            );
        }
    }

    #[test]
    fn the_shared_limit_vectors_hold() {
        let vectors = vectors();
        let cases = vectors["limit"].as_array().unwrap();
        assert_eq!(cases.len(), 10);
        for case in cases {
            let rows = case["rows"].as_array().unwrap();
            let label = string_field(case, "case");
            let ranked: Vec<u32> = (0..u32::try_from(rows.len()).unwrap()).collect();
            let group = |ix: u32| string_field(&rows[ix as usize], "group");
            let mut visible = Vec::new();
            let hidden = if case.get("expanded").and_then(serde_json::Value::as_bool) == Some(true)
            {
                visible.extend_from_slice(&ranked);
                0
            } else {
                // An invalid limit (zero, a fraction) is "the default".
                let limit = |key: &str| {
                    case.get("limits")
                        .and_then(|l| l.get(key))
                        .and_then(serde_json::Value::as_u64)
                        .map_or(0, |n| usize::try_from(n).unwrap())
                };
                let limits = Limits {
                    total: limit("total"),
                    per_group: limit("perGroup"),
                };
                limit_results(&ranked, group, limits, &mut visible)
            };
            let ids: Vec<&str> = visible
                .iter()
                .map(|&i| string_field(&rows[i as usize], "id"))
                .collect();
            let expected = &case["expected"];
            let want: Vec<&str> = expected["visible"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(ids, want, "{label}");
            assert_eq!(
                hidden,
                usize::try_from(expected["hiddenCount"].as_u64().unwrap()).unwrap(),
                "{label}"
            );

            if let Some(runs) = case.get("runs") {
                let got: Vec<(String, usize, Vec<&str>)> = group_runs(&visible, group)
                    .into_iter()
                    .map(|run| {
                        let members = visible[run.rows.clone()]
                            .iter()
                            .map(|&i| string_field(&rows[i as usize], "id"))
                            .collect();
                        (run.key.to_owned(), run.occurrence, members)
                    })
                    .collect();
                let want: Vec<(String, usize, Vec<&str>)> = runs
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|run| {
                        (
                            string_field(run, "key").to_owned(),
                            usize::try_from(run["occurrence"].as_u64().unwrap()).unwrap(),
                            run["rows"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .map(|v| v.as_str().unwrap())
                                .collect(),
                        )
                    })
                    .collect();
                assert_eq!(got, want, "{label}: runs");
            }
        }
    }

    // ---- ported from commandSearch.test.ts -------------------------------

    #[test]
    fn normalization_trims_lowercases_and_strips_one_trigger() {
        assert_eq!(normalize("  /Review "), "review");
        assert_eq!(normalize("$ Review"), "review");
        assert_eq!(normalize("//review"), "/review");
        assert_eq!(normalize(""), "");
        assert_eq!(normalize("   "), "");
        assert_eq!(normalize("/"), "");
        assert_eq!(normalize("$"), "");
    }

    fn query_tokens(query: &str) -> Vec<String> {
        let full = normalize(query);
        Query::new(&full)
            .tokens
            .iter()
            .map(|t| t.text.to_owned())
            .collect()
    }

    #[test]
    fn stopwords_are_dropped_only_when_a_meaningful_token_remains() {
        assert_eq!(query_tokens("review my pr"), ["review", "pr"]);
        assert_eq!(query_tokens("do it"), ["do", "it"]);
        assert_eq!(query_tokens("the"), ["the"]);
        assert_eq!(query_tokens("the is a"), ["the", "is", "a"]);
        assert_eq!(query_tokens("ecom_debugger"), ["ecom", "debugger"]);
    }

    #[test]
    fn empty_and_trigger_only_queries_keep_catalog_order() {
        let rows = [r("b"), r("a")];
        for query in ["", "   ", "/", "$", " / "] {
            assert_eq!(ids(&rows, query), ["b", "a"], "{query:?}");
        }
    }

    #[test]
    fn separator_only_input_does_not_match_every_row() {
        assert_eq!(ids(&[r("review"), r("deploy")], "--"), Vec::<&str>::new());
        assert_eq!(ids(&[r("review")], "::"), Vec::<&str>::new());
    }

    fn identities(row: R) -> Vec<(String, u8)> {
        index(&[row]).identities_of(0)
    }

    fn pairs(list: &[(&str, u8)]) -> Vec<(String, u8)> {
        list.iter().map(|(t, s)| ((*t).to_owned(), *s)).collect()
    }

    #[test]
    fn identity_derivation_finds_member_qualified_plugin_and_display() {
        assert_eq!(
            identities(
                r("ecom-debugger")
                    .ns("ud-ecom-debugger")
                    .display("/Investigator")
            ),
            pairs(&[
                ("ecom-debugger", 3),
                ("ud-ecom-debugger:ecom-debugger", 2),
                ("ud-ecom-debugger", 1),
                ("investigator", 3),
            ])
        );
        assert_eq!(
            identities(r("docs:write")),
            pairs(&[("write", 3), ("docs:write", 2), ("docs", 1)])
        );
        assert_eq!(
            identities(r("write").display("/docs:write")),
            pairs(&[("write", 3), ("docs:write", 2), ("docs", 1)])
        );
    }

    #[test]
    fn explicit_metadata_beats_inferred_names() {
        assert_eq!(
            identities(
                r("other:review-deep-thing")
                    .ns("code-review")
                    .member("review/deep:thing")
            ),
            pairs(&[
                ("review/deep:thing", 3),
                ("code-review:review/deep:thing", 2),
                ("code-review", 1),
            ])
        );
    }

    #[test]
    fn a_flattened_plugin_member_is_found_by_its_plugin_name() {
        let rows = [
            r("unrelated").desc("Mentions docs-plugin in passing"),
            r("writing-docs").ns("docs-plugin"),
        ];
        assert_eq!(ids(&rows, "docs-plugin"), ["writing-docs", "unrelated"]);
        assert_eq!(ids(&rows, "/docs-plugin:writing"), ["writing-docs"]);
    }

    #[test]
    fn rows_without_optional_metadata_match() {
        assert_eq!(tier(r("deploy"), "deploy"), Some(1));
        assert_eq!(tier(r("deploy"), "missing"), None);
    }

    #[test]
    fn tiers() {
        let cases: [(&str, R, &str, Option<u8>); 9] = [
            ("exact identity", r("review"), "review", Some(1)),
            (
                "exact plugin identity",
                r("x").ns("posthog"),
                "posthog",
                Some(1),
            ),
            ("identity prefix", r("review-loop"), "review-l", Some(2)),
            ("identity substring", r("code-review"), "de-rev", Some(3)),
            ("token prefixes", r("make-pr-green"), "make green", Some(3)),
            ("typo", r("ecom-debugger"), "ecomm-debugger", Some(4)),
            (
                "identity plus description",
                r("review").desc("Reviews a pull request"),
                "review pull",
                None,
            ),
            (
                "description words",
                r("x").desc("Debug a domain/order problem"),
                "domain order",
                Some(5),
            ),
            (
                "single-token subsequences are excluded",
                r("review"),
                "rvw",
                None,
            ),
        ];
        for (label, row, query, expected) in cases {
            assert_eq!(tier(row, query), expected, "{label}");
        }
    }

    #[test]
    fn one_character_queries_admit_only_exact_and_prefix() {
        assert_eq!(tier(r("review"), "r"), Some(2));
        assert_eq!(tier(r("deploy").desc("r"), "r"), None);
        assert_eq!(tier(r("merge-rules"), "r"), None);
    }

    #[test]
    fn case_triggers_and_separators_match_the_same_way() {
        let rows = [r("ecom-debugger")];
        for query in ["ECOM-DEBUGGER", "$ecom debugger", "/ecom_debugger"] {
            assert_eq!(ids(&rows, query), ["ecom-debugger"], "{query:?}");
        }
    }

    #[test]
    fn description_word_boundaries_are_pinned() {
        let row = || r("x").desc("Debug a domain/order problem");
        assert_eq!(tier(row(), "domain/order"), Some(5));
        assert_eq!(tier(row(), "domain ord"), None);
        assert_eq!(tier(row(), "dom"), None);
        assert_eq!(tier(row(), "dbg"), None, "scattered letters never match");
    }

    #[test]
    fn tokens_of_unrelated_identities_do_not_combine() {
        assert_eq!(tier(r("alpha").ns("beta"), "alpha beta"), Some(3));
        assert_eq!(tier(r("alpha").display("beta"), "alpha beta"), None);
    }

    #[test]
    fn single_word_descriptions_are_a_fallback_only() {
        let rows = [
            r("described").desc("Deploy production"),
            r("categorized"),
            r("deploy-now"),
        ];
        assert_eq!(ids(&rows, "deploy"), ["deploy-now"]);
        assert_eq!(ids(&rows, "deploy pro"), Vec::<&str>::new());
        assert_eq!(ids(&rows[..1], "deploy"), ["described"]);
    }

    #[test]
    fn typo_distance() {
        for (what, word, query) in [
            ("insertion", "review", "revieww"),
            ("deletion", "review", "reviw"),
            ("substitution", "review", "reviev"),
            ("adjacent transposition", "review", "reveiw"),
        ] {
            assert!(is_one_edit_apart(query, word), "{what}");
        }
        assert!(!is_one_edit_apart("revwie", "review"));
        assert!(!is_one_edit_apart("review", "review"));
        // Characters, not bytes.
        assert!(is_one_edit_apart("café", "cafe"));
        assert!(is_one_edit_apart("日本語", "日本"));
        assert!(is_one_edit_apart("日本語", "日語本"));
        assert!(!is_one_edit_apart("日本語", "日"));
    }

    #[test]
    fn an_edit_needs_four_characters() {
        assert_eq!(tier(r("plan"), "plam"), Some(4));
        assert_eq!(tier(r("fix"), "fux"), None);
        assert_eq!(tier(r("review"), "revwie"), None);
    }

    #[test]
    fn single_token_subsequences_stay_outside_the_edit_limit() {
        let chars = |s: &str| s.chars().collect::<Vec<_>>();
        assert_eq!(tier(r("review"), "revw"), None);
        assert_eq!(subsequence_span("review", &chars("rvw")), Some(6));
        assert_eq!(subsequence_span("a-review", &chars("rw")), Some(6));
        assert_eq!(subsequence_span("review", &chars("xyz")), None);
        assert_eq!(subsequence_span("review", &[]), None);
        assert_eq!(subsequence_span("日本語ツール", &chars("本ル")), Some(5));
    }

    #[test]
    fn an_available_exact_match_outranks_an_enabled_description_match() {
        let rows = [
            r("enabled").desc("Runs the ecom-debugger flow"),
            r("ecom-debugger").ns("ud-ecom-debugger").available(),
        ];
        assert_eq!(ids(&rows, "ecom-debugger"), ["ecom-debugger", "enabled"]);
        assert_eq!(ids(&rows, "ecom debugger"), ["ecom-debugger", "enabled"]);
    }

    #[test]
    fn plugin_members_outrank_unrelated_skills_for_a_plugin_query() {
        let rows = [
            r("code-reviewer-notes"),
            r("review").ns("ud-code-review").available(),
            r("loop").ns("ud-code-review").available(),
        ];
        assert_eq!(ids(&rows, "ud-code-review"), ["review", "loop"]);
    }

    #[test]
    fn member_beats_qualified_beats_plugin_identity_strength() {
        let rows = [
            r("plugin").name("other").ns("deploy"),
            r("member").name("deploy"),
        ];
        assert_eq!(ids(&rows, "deploy"), ["member", "plugin"]);
    }

    #[test]
    fn more_exact_tokens_then_input_order() {
        let rows = [r("review-hog-authoring"), r("reviewer"), r("review")];
        assert_eq!(
            ids(&rows, "review"),
            ["review", "review-hog-authoring", "reviewer"]
        );
        assert_eq!(ids(&rows, "reveiw"), ["review", "review-hog-authoring"]);
    }

    #[test]
    fn remaining_ties_break_enabled_first_then_input_order() {
        let rows = [
            r("a").name("deploy").available(),
            r("b").name("deploy"),
            r("c").name("deploy"),
        ];
        assert_eq!(ids(&rows, "deploy"), ["b", "c", "a"]);
    }

    #[test]
    fn single_word_descriptions_lose_to_identities() {
        let rows = [
            r("described").desc("Plan the work"),
            r("pln-alias").name("p-l-a-n"),
            r("plan"),
        ];
        assert_eq!(ids(&rows, "plan"), ["plan"]);
        assert_eq!(ids(&rows[..1], "plan"), ["described"]);
    }

    #[test]
    fn search_is_repeatable_and_does_not_depend_on_prior_calls() {
        let rows = [r("b").ns("x"), r("a")];
        let index = index(&rows);
        let mut scratch = Scratch::default();
        let mut out = vec![99, 98, 97];
        for _ in 0..3 {
            index.search_with("a", &mut out, &mut scratch);
            assert_eq!(out, [1]);
            index.search_with("zzz", &mut out, &mut scratch);
            assert_eq!(out, Vec::<u32>::new());
        }
    }

    #[test]
    fn refined_contract_regressions() {
        // Full typo coverage precedes enablement.
        let rows = [
            r("long").name("review-hog-authoring"),
            r("short").name("review").available(),
        ];
        assert_eq!(ids(&rows, "reveiw"), ["short", "long"]);
        // The full query, separators included, is used for subsequences.
        assert_eq!(tier(r("review"), "r v w"), None);
        // An inferred identity replaced by explicit metadata is not revived.
        assert_eq!(
            tier(
                r("x").name("old:projected").ns("actual").member("source"),
                "old"
            ),
            None
        );
    }

    #[test]
    fn multi_term_descriptions_stay_beside_identities() {
        let rows = [
            r("review-pr"),
            r("specialist").desc("Review code with GitHub PR automation"),
            r("partial").desc("Reviews a pull request"),
        ];
        assert_eq!(ids(&rows, "review my pr"), ["review-pr", "specialist"]);
    }

    #[test]
    fn identity_subsequences_are_a_last_resort() {
        let fallback = || r("fallback").name("alpha-beta:alpha-beta");
        assert_eq!(tier(fallback(), "alpha-bbet"), Some(6));
        assert_eq!(ids(&[fallback()], "alpha-bbet"), ["fallback"]);
        assert_eq!(
            ids(&[fallback(), r("literal").name("alpha-bbet")], "alpha-bbet"),
            ["literal"]
        );
        assert_eq!(
            ids(
                &[fallback(), r("described").desc("alpha bbet")],
                "alpha-bbet"
            ),
            ["described"]
        );
    }

    // ---- presentation cap -------------------------------------------------

    #[test]
    fn the_cap_defaults_match_canopys() {
        assert_eq!((RESULT_LIMIT, GROUP_LIMIT), (8, 5));
        assert_eq!(
            Limits::default(),
            Limits {
                total: 8,
                per_group: 5
            }
        );
        let ranked: Vec<u32> = (0..6).collect();
        let mut out = Vec::new();
        // One group of six: five rows and `Show all 6`.
        let hidden = limit_results(&ranked, |_| "g", Limits::default(), &mut out);
        assert_eq!((out.len(), hidden), (5, 1));
    }

    // ---- unicode and size -------------------------------------------------

    #[test]
    fn multibyte_names_and_queries_are_safe() {
        let rows = [
            r("cjk")
                .name("日本語-ツール")
                .desc("日本語の説明 と emoji 😀"),
            r("emoji").name("fun-😀-tool"),
            r("accent").name("café-helper"),
            r("combining").name("cafe\u{301}-combining"),
            r("sigma").name("ΟΔΥΣΣΕΥΣ"),
        ];
        assert_eq!(ids(&rows, "日本"), ["cjk"]);
        assert_eq!(ids(&rows, "日本語-ツ"), ["cjk"]);
        assert_eq!(ids(&rows, "CAFÉ"), ["accent"]);
        assert_eq!(ids(&rows, "cafe\u{301}"), ["combining"]);
        assert_eq!(ids(&rows, "ΟΔΥΣΣΕΥΣ"), ["sigma"]);
        assert_eq!(
            ids(&rows, "説明"),
            Vec::<&str>::new(),
            "a word is a whole run"
        );
        assert_eq!(ids(&rows, "emoji"), ["cjk"]);
        // A lone trigger, a lone emoji, odd separators: no panic.
        for query in [
            "$", "/", "//", "$$", "😀", "\u{0}", "\u{200d}", "(", "-:-", "é", "e\u{301}",
        ] {
            let _ = ids(&rows, query);
        }
    }

    #[test]
    fn a_very_long_query_is_cheap_and_does_not_panic() {
        let rows: Vec<R> = (0..256)
            .map(|_| r("review").desc("Review the diff"))
            .collect();
        let index = index(&rows);
        let mut out = Vec::new();
        let mut scratch = Scratch::default();
        let word_soup = "review ".repeat(1500);
        let letters = "é".repeat(10_000);
        let separators = "-/".repeat(5_000);
        let started = Instant::now();
        for query in [&word_soup, &letters, &separators] {
            index.search_with(query, &mut out, &mut scratch);
        }
        assert!(
            started.elapsed().as_millis() < 100,
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn rows_beyond_the_cap_are_ignored() {
        let names: Vec<String> = (0..MAX_ROWS + 10).map(|i| format!("c{i}")).collect();
        let index = Index::new(names.iter().map(|n| Candidate {
            name: n,
            ..Candidate::default()
        }));
        assert_eq!(index.len(), MAX_ROWS);
        assert!(!index.is_empty());
        assert!(Index::new([]).is_empty());
    }

    // ---- performance ------------------------------------------------------

    #[test]
    #[allow(
        clippy::print_stderr,
        reason = "reports the measured time under --nocapture"
    )]
    fn a_full_catalog_searches_fast_enough_for_every_keystroke() {
        let names: Vec<String> = (0..256)
            .map(|i| format!("plugin-{}:skill-{}-name", i % 40, i))
            .collect();
        let descriptions: Vec<String> = (0..256)
            .map(|i| format!("Does thing number {i} with several descriptive words and details"))
            .collect();
        let candidates = || {
            names.iter().zip(&descriptions).map(|(n, d)| Candidate {
                name: n,
                description: d,
                ..Candidate::default()
            })
        };
        let build = Instant::now();
        let index = Index::new(candidates());
        let build = build.elapsed();

        // Typing a name letter by letter, then typos, descriptions, junk.
        let mut queries: Vec<String> = Vec::new();
        let typed = "plugin-7:skill-47-name";
        for end in 1..=typed.len() {
            queries.push(typed[..end].to_owned());
        }
        queries.extend(
            [
                "skil",
                "skill name",
                "ski1l",
                "descriptive words",
                "several details",
                "xyzzy",
                "p7",
                "number 12",
                "plugn-7",
            ]
            .map(str::to_owned),
        );
        while queries.len() < 200 {
            queries.push(format!("skill-{}", queries.len()));
        }
        queries.truncate(200);

        let mut out = Vec::new();
        let mut scratch = Scratch::default();
        for q in &queries {
            index.search_with(q, &mut out, &mut scratch);
        }
        // The best of five sweeps. Other tests share the runner's CPU, and a
        // preempted sweep only takes longer, so the fastest one is what the
        // search costs. The budget is unchanged: a real slowdown moves every sweep.
        let mut best = std::time::Duration::MAX;
        let mut matched = 0;
        for _ in 0..5 {
            matched = 0;
            let started = Instant::now();
            for q in &queries {
                index.search_with(q, &mut out, &mut scratch);
                matched += out.len();
            }
            best = best.min(started.elapsed());
        }
        eprintln!(
            "rank: built 256 rows in {build:?}; best of 5 sweeps of 200 searches {best:?} ({:?} each, {matched} hits)",
            best / 200
        );
        assert!(best.as_millis() < 100, "{best:?}");
    }
}
