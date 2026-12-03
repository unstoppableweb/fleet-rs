//! A small YAML subset: enough for plugin frontmatter, `plugin.yaml` and the
//! `agents/openai.yaml` files the Codex layout uses.
//!
//! The parser handles block mappings and sequences, plain / single- / double-
//! quoted scalars (multi-line included), literal and folded block scalars
//! with chomping indicators, and flow sequences/mappings. Anchors, aliases,
//! tags and multi-document streams are rejected. The emitter reproduces the
//! two output styles the reference generators use (`js-yaml` 3 `safeDump`
//! with 80-column folding, and `yaml` 2 with folding off), because the golden
//! tests compare generated files byte for byte.

use std::fmt::Write as _;

/// A parsed YAML value. Mappings keep insertion order.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Yaml {
    Null,
    Bool(bool),
    /// A numeric scalar, kept as written.
    Number(String),
    Str(String),
    Seq(Vec<Yaml>),
    Map(Vec<(String, Yaml)>),
}

impl Yaml {
    pub(crate) fn get(&self, key: &str) -> Option<&Yaml> {
        match self {
            Self::Map(entries) => entries.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    pub(crate) fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s),
            _ => None,
        }
    }

    pub(crate) fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub(crate) fn as_seq(&self) -> Option<&[Yaml]> {
        match self {
            Self::Seq(items) => Some(items),
            _ => None,
        }
    }
}

/// Why a document was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("line {line}: {reason}")]
pub(crate) struct YamlError {
    pub(crate) line: usize,
    pub(crate) reason: &'static str,
}

// ───────────────────────────── parser ─────────────────────────────

struct Parser<'a> {
    /// `(indent, content)`; `content` has the indent stripped, trailing `\r` removed.
    lines: Vec<(usize, &'a str)>,
    pos: usize,
}

type PResult<T> = Result<T, YamlError>;

pub(crate) fn parse(src: &str) -> PResult<Yaml> {
    let lines: Vec<(usize, &str)> = src
        .lines()
        .map(|l| {
            let trimmed = l.trim_start_matches(' ');
            (l.len() - trimmed.len(), trimmed)
        })
        .collect();
    let mut p = Parser { lines, pos: 0 };
    p.skip_blank();
    if p.pos >= p.lines.len() {
        return Ok(Yaml::Null);
    }
    let indent = p.lines[p.pos].0;
    let node = p.parse_node(indent)?;
    p.skip_blank();
    if p.pos < p.lines.len() {
        return Err(p.err("unexpected content after document"));
    }
    Ok(node)
}

impl<'a> Parser<'a> {
    fn err(&self, reason: &'static str) -> YamlError {
        YamlError {
            line: self.pos + 1,
            reason,
        }
    }

    fn is_blank(content: &str) -> bool {
        content.is_empty() || content.starts_with('#')
    }

    fn skip_blank(&mut self) {
        while self.pos < self.lines.len() && Self::is_blank(self.lines[self.pos].1) {
            self.pos += 1;
        }
    }

    fn peek(&mut self) -> Option<(usize, &'a str)> {
        self.skip_blank();
        self.lines.get(self.pos).copied()
    }

    fn parse_node(&mut self, indent: usize) -> PResult<Yaml> {
        let Some((_, content)) = self.peek() else {
            return Ok(Yaml::Null);
        };
        if content == "---" || content == "..." {
            return Err(self.err("multi-document streams are not supported"));
        }
        if is_seq_entry(content) {
            self.parse_seq(indent)
        } else if split_key(content).is_some() {
            self.parse_map(indent)
        } else {
            let (_, content) = self.lines[self.pos];
            self.pos += 1;
            self.parse_inline(content, indent.saturating_sub(1))
        }
    }

    fn parse_map(&mut self, indent: usize) -> PResult<Yaml> {
        let mut entries: Vec<(String, Yaml)> = Vec::new();
        while let Some((line_indent, content)) = self.peek() {
            if line_indent != indent {
                if line_indent > indent {
                    return Err(self.err("unexpected indentation"));
                }
                break;
            }
            if is_seq_entry(content) {
                break;
            }
            let Some((key, rest)) = split_key(content) else {
                return Err(self.err("expected `key: value`"));
            };
            self.pos += 1;
            let value = if rest.is_empty() || rest.starts_with('#') {
                match self.peek() {
                    Some((i, _)) if i > indent => self.parse_node(i)?,
                    Some((i, c)) if i == indent && is_seq_entry(c) => self.parse_seq(indent)?,
                    _ => Yaml::Null,
                }
            } else {
                self.parse_inline(rest, indent)?
            };
            entries.push((key, value));
        }
        Ok(Yaml::Map(entries))
    }

    fn parse_seq(&mut self, indent: usize) -> PResult<Yaml> {
        let mut items = Vec::new();
        while let Some((line_indent, content)) = self.peek() {
            if line_indent != indent || !is_seq_entry(content) {
                if line_indent > indent {
                    return Err(self.err("unexpected indentation"));
                }
                break;
            }
            let after = content[1..].trim_start_matches(' ');
            let offset = content.len() - after.len();
            if after.is_empty() || after.starts_with('#') {
                self.pos += 1;
                match self.peek() {
                    Some((i, _)) if i > indent => items.push(self.parse_node(i)?),
                    _ => items.push(Yaml::Null),
                }
            } else if is_seq_entry(after) || split_key(after).is_some() {
                // `- key: v` / `- - x`: re-read the remainder as a node indented past the dash.
                self.lines[self.pos] = (indent + offset, after);
                items.push(self.parse_node(indent + offset)?);
            } else {
                self.pos += 1;
                items.push(self.parse_inline(after, indent)?);
            }
        }
        Ok(Yaml::Seq(items))
    }

    /// Parses the text after `key:` / `- ` (already consumed from `self.pos`).
    /// `parent` is the indent of the owning key/dash; continuation lines must
    /// be indented deeper.
    fn parse_inline(&mut self, text: &'a str, parent: usize) -> PResult<Yaml> {
        let first = text.chars().next().unwrap_or(' ');
        match first {
            '|' | '>' => self.parse_block_scalar(text, parent),
            '"' | '\'' => self.parse_quoted(text),
            '[' | '{' => self.parse_flow_multiline(text),
            '&' | '*' | '!' => Err(self.err("anchors, aliases and tags are not supported")),
            _ => self.parse_plain(text, parent),
        }
    }

    fn parse_plain(&mut self, text: &str, parent: usize) -> PResult<Yaml> {
        let mut value = strip_comment(text).to_owned();
        // Continuation lines of a multi-line plain scalar.
        while let Some((i, c)) = self.lines.get(self.pos).copied() {
            if c.is_empty() {
                // A blank line inside a plain scalar folds to a newline only if more text follows.
                let mut look = self.pos;
                while self.lines.get(look).is_some_and(|(_, c)| c.is_empty()) {
                    look += 1;
                }
                match self.lines.get(look) {
                    Some((i2, c2)) if *i2 > parent && !c2.starts_with('#') => {
                        for _ in self.pos..look {
                            value.push('\n');
                        }
                        self.pos = look;
                        continue;
                    }
                    _ => break,
                }
            }
            if i <= parent || c.starts_with('#') {
                break;
            }
            if split_key(c).is_some() {
                return Err(self.err("mapping values are not allowed inside a plain scalar"));
            }
            if !value.ends_with('\n') {
                value.push(' ');
            }
            value.push_str(strip_comment(c));
            self.pos += 1;
        }
        Ok(resolve_plain(value.trim_end()))
    }

    fn parse_quoted(&mut self, text: &str) -> PResult<Yaml> {
        let mut buf = text.to_owned();
        let quote = text.as_bytes()[0];
        loop {
            if let Some(end) = closing_quote(&buf, quote) {
                let tail = buf[end + 1..].trim();
                if !tail.is_empty() && !tail.starts_with('#') {
                    return Err(self.err("unexpected text after quoted scalar"));
                }
                let inner = &buf[1..end];
                let folded = fold_quoted(inner);
                return Ok(Yaml::Str(if quote == b'"' {
                    unescape_double(&folded).ok_or_else(|| self.err("invalid escape sequence"))?
                } else {
                    folded.replace("''", "'")
                }));
            }
            let Some((_, next)) = self.lines.get(self.pos).copied() else {
                return Err(self.err("unterminated quoted scalar"));
            };
            self.pos += 1;
            buf.push('\n');
            buf.push_str(next);
        }
    }

    fn parse_flow_multiline(&mut self, text: &str) -> PResult<Yaml> {
        let mut buf = strip_flow_comment(text);
        while !flow_balanced(&buf) {
            let Some((_, next)) = self.lines.get(self.pos).copied() else {
                return Err(self.err("unterminated flow collection"));
            };
            self.pos += 1;
            buf.push(' ');
            buf.push_str(&strip_flow_comment(next));
        }
        let chars: Vec<char> = buf.chars().collect();
        let mut at = 0;
        let value = parse_flow(&chars, &mut at).map_err(|reason| self.err(reason))?;
        skip_ws(&chars, &mut at);
        if at != chars.len() {
            return Err(self.err("unexpected text after flow collection"));
        }
        Ok(value)
    }

    fn parse_block_scalar(&mut self, header: &str, parent: usize) -> PResult<Yaml> {
        let folded = header.starts_with('>');
        let mut chomp = Chomp::Clip;
        let mut explicit: Option<usize> = None;
        let mut rest = header[1..].trim_end();
        if let Some(i) = rest.find(" #") {
            rest = rest[..i].trim_end();
        }
        for c in rest.chars() {
            match c {
                '-' => chomp = Chomp::Strip,
                '+' => chomp = Chomp::Keep,
                '1'..='9' => explicit = Some(c as usize - '0' as usize),
                _ => return Err(self.err("invalid block scalar header")),
            }
        }
        // Collect lines: every following line that is blank or indented deeper than `parent`.
        let start = self.pos;
        let mut end = start;
        while let Some((i, c)) = self.lines.get(end).copied() {
            if c.is_empty() || i > parent {
                end += 1;
            } else {
                break;
            }
        }
        // Trailing blank lines belong to the scalar only under `keep`; they still must be consumed.
        let block_indent = explicit.map_or_else(
            || {
                self.lines[start..end]
                    .iter()
                    .find(|(_, c)| !c.is_empty())
                    .map_or(parent + 1, |(i, _)| *i)
            },
            |n| parent + n,
        );
        let mut raw: Vec<String> = Vec::new();
        for &(i, c) in &self.lines[start..end] {
            if c.is_empty() {
                raw.push(String::new());
            } else {
                let extra = i.saturating_sub(block_indent);
                raw.push(format!("{}{c}", " ".repeat(extra)));
            }
        }
        self.pos = end;
        // Split off trailing blank lines for chomping.
        let trailing = raw.iter().rev().take_while(|l| l.is_empty()).count();
        raw.truncate(raw.len() - trailing);
        let mut text = if folded {
            fold_block(&raw)
        } else {
            raw.join("\n")
        };
        match chomp {
            Chomp::Strip => {}
            Chomp::Clip => {
                if !raw.is_empty() {
                    text.push('\n');
                }
            }
            Chomp::Keep => {
                if !raw.is_empty() {
                    text.push('\n');
                }
                for _ in 0..trailing {
                    text.push('\n');
                }
            }
        }
        Ok(Yaml::Str(text))
    }
}

#[derive(Clone, Copy)]
enum Chomp {
    Strip,
    Clip,
    Keep,
}

fn fold_block(lines: &[String]) -> String {
    let mut out = String::new();
    let mut prev_text = false; // previous line was a normal (non-indented) text line
    let mut pending_blank = 0usize;
    for line in lines {
        if line.is_empty() {
            pending_blank += 1;
            continue;
        }
        let more_indented = line.starts_with(' ');
        if out.is_empty() {
            for _ in 0..pending_blank {
                out.push('\n');
            }
        } else if prev_text && !more_indented {
            if pending_blank == 0 {
                out.push(' ');
            } else {
                for _ in 0..pending_blank {
                    out.push('\n');
                }
            }
        } else {
            for _ in 0..=pending_blank {
                out.push('\n');
            }
        }
        pending_blank = 0;
        out.push_str(line);
        prev_text = !more_indented;
    }
    out
}

fn is_seq_entry(content: &str) -> bool {
    content == "-" || content.starts_with("- ")
}

/// Splits `key: rest`; the key may be quoted.
fn split_key(content: &str) -> Option<(String, &str)> {
    let first = *content.as_bytes().first()?;
    if first == b'"' || first == b'\'' {
        let end = closing_quote(content, first)?;
        let after = content[end + 1..].trim_start_matches(' ');
        let rest = after.strip_prefix(':')?;
        if !(rest.is_empty() || rest.starts_with(' ')) {
            return None;
        }
        let inner = &content[1..end];
        let key = if first == b'"' {
            unescape_double(inner)?
        } else {
            inner.replace("''", "'")
        };
        return Some((key, rest.trim_start_matches(' ')));
    }
    if matches!(
        first,
        b'[' | b'{' | b'|' | b'>' | b'&' | b'*' | b'!' | b'#' | b'?'
    ) {
        return None;
    }
    let bytes = content.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b':' && (i + 1 == bytes.len() || bytes[i + 1] == b' ') {
            let key = content[..i].trim_end();
            if key.is_empty() {
                return None;
            }
            return Some((key.to_owned(), content[i + 1..].trim_start_matches(' ')));
        }
        if bytes[i] == b' ' && bytes.get(i + 1) == Some(&b'#') {
            return None;
        }
        i += 1;
    }
    None
}

/// Index of the quote closing the one at `text[0]`.
fn closing_quote(text: &str, quote: u8) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut i = 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if quote == b'"' => i += 2,
            b if b == quote => {
                if quote == b'\'' && bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                } else {
                    return Some(i);
                }
            }
            _ => i += 1,
        }
    }
    None
}

/// Line folding inside quoted scalars: interior newlines become a space
/// (blank lines become newlines) and leading/trailing blanks of folded lines
/// are dropped.
fn fold_quoted(inner: &str) -> String {
    if !inner.contains('\n') {
        return inner.to_owned();
    }
    let lines: Vec<&str> = inner.split('\n').collect();
    let mut out = String::new();
    for (i, line) in lines.iter().enumerate() {
        let piece = match (i == 0, i + 1 == lines.len()) {
            (true, true) => *line,
            (true, false) => line.trim_end_matches([' ', '\t']),
            (false, true) => line.trim_start_matches([' ', '\t']),
            (false, false) => line.trim_matches([' ', '\t']),
        };
        if i > 0 {
            if piece.is_empty() && i + 1 != lines.len() {
                out.push('\n');
                continue;
            }
            if !out.ends_with('\n') {
                out.push(' ');
            }
        }
        out.push_str(piece);
    }
    out
}

fn unescape_double(s: &str) -> Option<String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next()? {
            '0' => out.push('\0'),
            'a' => out.push('\u{7}'),
            'b' => out.push('\u{8}'),
            't' | '\t' => out.push('\t'),
            'n' => out.push('\n'),
            'v' => out.push('\u{b}'),
            'f' => out.push('\u{c}'),
            'r' => out.push('\r'),
            'e' => out.push('\u{1b}'),
            ' ' => out.push(' '),
            '"' => out.push('"'),
            '/' => out.push('/'),
            '\\' => out.push('\\'),
            'N' => out.push('\u{85}'),
            '_' => out.push('\u{a0}'),
            'L' => out.push('\u{2028}'),
            'P' => out.push('\u{2029}'),
            'x' => out.push(hex_char(&mut chars, 2)?),
            'u' => out.push(hex_char(&mut chars, 4)?),
            'U' => out.push(hex_char(&mut chars, 8)?),
            '\n' => {
                // Escaped line break: skip leading blanks of the next line.
                let rest = chars.as_str().trim_start_matches([' ', '\t']);
                chars = rest.chars();
            }
            _ => return None,
        }
    }
    Some(out)
}

fn hex_char(chars: &mut std::str::Chars<'_>, digits: usize) -> Option<char> {
    let mut value = 0u32;
    for _ in 0..digits {
        value = value * 16 + chars.next()?.to_digit(16)?;
    }
    char::from_u32(value)
}

fn strip_comment(text: &str) -> &str {
    match text.find(" #") {
        Some(i) => text[..i].trim_end(),
        None => text.trim_end(),
    }
}

fn resolve_plain(text: &str) -> Yaml {
    match text {
        "" | "~" | "null" | "Null" | "NULL" => Yaml::Null,
        "true" | "True" | "TRUE" => Yaml::Bool(true),
        "false" | "False" | "FALSE" => Yaml::Bool(false),
        _ if is_number(text) => Yaml::Number(text.to_owned()),
        _ => Yaml::Str(text.to_owned()),
    }
}

fn is_number(text: &str) -> bool {
    let t = text.strip_prefix(['-', '+']).unwrap_or(text);
    if t.is_empty() {
        return false;
    }
    if let Some(hex) = t.strip_prefix("0x") {
        return !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit());
    }
    if let Some(oct) = t.strip_prefix("0o") {
        return !oct.is_empty() && oct.bytes().all(|b| (b'0'..=b'7').contains(&b));
    }
    if matches!(t, ".inf" | ".Inf" | ".INF" | ".nan" | ".NaN" | ".NAN") {
        return true;
    }
    let (mantissa, exponent) = match t.find(['e', 'E']) {
        Some(i) => (&t[..i], Some(&t[i + 1..])),
        None => (t, None),
    };
    if let Some(exp) = exponent {
        let exp = exp.strip_prefix(['-', '+']).unwrap_or(exp);
        if exp.is_empty() || !exp.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
    }
    let (int, frac) = match mantissa.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (mantissa, None),
    };
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    match frac {
        None => {
            !int.is_empty() && digits(int) && exponent.is_none()
                || (!int.is_empty() && digits(int) && exponent.is_some())
        }
        Some(f) => digits(int) && digits(f) && !(int.is_empty() && f.is_empty()),
    }
}

// ── flow collections ──

fn strip_flow_comment(text: &str) -> String {
    let mut out = String::new();
    let mut quote: Option<char> = None;
    let mut prev = ' ';
    for c in text.chars() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
            None => {
                if c == '"' || c == '\'' {
                    quote = Some(c);
                } else if c == '#' && prev == ' ' {
                    break;
                }
            }
        }
        out.push(c);
        prev = c;
    }
    out.trim_end().to_owned()
}

fn flow_balanced(text: &str) -> bool {
    let mut depth = 0i32;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for c in text.chars() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' && q == '"' {
                escaped = true;
            } else if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '"' | '\'' => quote = Some(c),
            '[' | '{' => depth += 1,
            ']' | '}' => depth -= 1,
            _ => {}
        }
    }
    depth <= 0 && quote.is_none()
}

fn skip_ws(chars: &[char], at: &mut usize) {
    while chars.get(*at).is_some_and(|c| c.is_whitespace()) {
        *at += 1;
    }
}

fn parse_flow(chars: &[char], at: &mut usize) -> Result<Yaml, &'static str> {
    skip_ws(chars, at);
    match chars.get(*at) {
        Some('[') => {
            *at += 1;
            let mut items = Vec::new();
            loop {
                skip_ws(chars, at);
                match chars.get(*at) {
                    Some(']') => {
                        *at += 1;
                        return Ok(Yaml::Seq(items));
                    }
                    None => return Err("unterminated flow sequence"),
                    _ => {}
                }
                items.push(parse_flow(chars, at)?);
                skip_ws(chars, at);
                if chars.get(*at) == Some(&',') {
                    *at += 1;
                }
            }
        }
        Some('{') => {
            *at += 1;
            let mut entries = Vec::new();
            loop {
                skip_ws(chars, at);
                match chars.get(*at) {
                    Some('}') => {
                        *at += 1;
                        return Ok(Yaml::Map(entries));
                    }
                    None => return Err("unterminated flow mapping"),
                    _ => {}
                }
                let key = match parse_flow_scalar(chars, at)? {
                    Yaml::Str(s) => s,
                    Yaml::Number(n) => n,
                    Yaml::Bool(b) => b.to_string(),
                    Yaml::Null => String::new(),
                    _ => return Err("flow mapping keys must be scalars"),
                };
                skip_ws(chars, at);
                let value = if chars.get(*at) == Some(&':') {
                    *at += 1;
                    parse_flow(chars, at)?
                } else {
                    Yaml::Null
                };
                entries.push((key, value));
                skip_ws(chars, at);
                if chars.get(*at) == Some(&',') {
                    *at += 1;
                }
            }
        }
        _ => parse_flow_scalar(chars, at),
    }
}

fn parse_flow_quoted(chars: &[char], at: &mut usize, q: char) -> Result<Yaml, &'static str> {
    let start = *at;
    *at += 1;
    while let Some(&c) = chars.get(*at) {
        if q == '"' && c == '\\' {
            *at += 2;
            continue;
        }
        if c == q {
            if q == '\'' && chars.get(*at + 1) == Some(&'\'') {
                *at += 2;
                continue;
            }
            break;
        }
        *at += 1;
    }
    if chars.get(*at) != Some(&q) {
        return Err("unterminated quoted scalar");
    }
    *at += 1;
    let raw: String = chars[start + 1..*at - 1].iter().collect();
    if q == '"' {
        unescape_double(&raw)
            .map(Yaml::Str)
            .ok_or("invalid escape sequence")
    } else {
        Ok(Yaml::Str(raw.replace("''", "'")))
    }
}

fn parse_flow_scalar(chars: &[char], at: &mut usize) -> Result<Yaml, &'static str> {
    skip_ws(chars, at);
    if let Some(&q @ ('"' | '\'')) = chars.get(*at) {
        return parse_flow_quoted(chars, at, q);
    }
    let start = *at;
    while let Some(&c) = chars.get(*at) {
        let key_colon = c == ':' && chars.get(*at + 1).is_none_or(|n| n.is_whitespace());
        if matches!(c, ',' | ']' | '}') || key_colon {
            break;
        }
        *at += 1;
    }
    let raw: String = chars[start..*at].iter().collect();
    Ok(resolve_plain(raw.trim()))
}

// ───────────────────────────── emitter ─────────────────────────────

/// Output flavour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EmitStyle {
    /// `js-yaml` 3 `safeDump`: single-quote when plain is unsafe, fold long
    /// strings at `line_width` (80 in gray-matter; `None` = never fold).
    JsYaml { line_width: Option<usize> },
    /// `yaml` 2 `stringify` with `lineWidth: 0`: double-quote when plain is
    /// unsafe, never fold.
    YamlLib,
}

/// Serializes a mapping (or scalar) as a document ending in a newline.
pub(crate) fn emit(doc: &Yaml, style: EmitStyle) -> String {
    let mut out = String::new();
    match doc {
        Yaml::Map(entries) if entries.is_empty() => out.push_str("{}\n"),
        Yaml::Map(entries) => emit_map(&mut out, entries, 0, style),
        Yaml::Seq(items) if items.is_empty() => out.push_str("[]\n"),
        Yaml::Seq(items) => emit_seq(&mut out, items, 0, style),
        other => {
            out.push_str(&scalar_inline(other, 1, style));
            out.push('\n');
        }
    }
    out
}

fn emit_map(out: &mut String, entries: &[(String, Yaml)], depth: usize, style: EmitStyle) {
    let pad = "  ".repeat(depth);
    for (key, value) in entries {
        out.push_str(&pad);
        out.push_str(&emit_key(key));
        out.push(':');
        match value {
            Yaml::Map(m) if m.is_empty() => out.push_str(" {}\n"),
            Yaml::Seq(s) if s.is_empty() => out.push_str(" []\n"),
            Yaml::Map(m) => {
                out.push('\n');
                emit_map(out, m, depth + 1, style);
            }
            Yaml::Seq(s) => {
                out.push('\n');
                emit_seq(out, s, depth + 1, style);
            }
            scalar => {
                out.push(' ');
                out.push_str(&scalar_inline(scalar, depth + 1, style));
                out.push('\n');
            }
        }
    }
}

fn emit_seq(out: &mut String, items: &[Yaml], depth: usize, style: EmitStyle) {
    let pad = "  ".repeat(depth);
    for item in items {
        out.push_str(&pad);
        out.push('-');
        match item {
            Yaml::Map(m) if !m.is_empty() => {
                // `- key: v` with following keys aligned under the first.
                let mut inner = String::new();
                emit_map(&mut inner, m, 0, style);
                let mut lines = inner.lines();
                if let Some(first) = lines.next() {
                    out.push(' ');
                    out.push_str(first);
                    out.push('\n');
                }
                for line in lines {
                    out.push_str(&pad);
                    out.push_str("  ");
                    out.push_str(line);
                    out.push('\n');
                }
            }
            Yaml::Seq(s) if !s.is_empty() => {
                out.push('\n');
                emit_seq(out, s, depth + 1, style);
            }
            Yaml::Map(_) => out.push_str(" {}\n"),
            Yaml::Seq(_) => out.push_str(" []\n"),
            scalar => {
                out.push(' ');
                out.push_str(&scalar_inline(scalar, depth + 1, style));
                out.push('\n');
            }
        }
    }
}

fn emit_key(key: &str) -> String {
    let simple = !key.is_empty()
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/'))
        && !key.starts_with('-');
    if simple && !looks_non_string(key) {
        key.to_owned()
    } else {
        format!("'{}'", key.replace('\'', "''"))
    }
}

/// A scalar rendered for a value position at nesting `depth` (1 = a value of
/// a top-level key). Block scalars end with their lines but no final newline.
fn scalar_inline(value: &Yaml, depth: usize, style: EmitStyle) -> String {
    match value {
        Yaml::Null => "null".to_owned(),
        Yaml::Bool(b) => b.to_string(),
        Yaml::Number(n) => n.clone(),
        Yaml::Str(s) => emit_string(s, depth, style),
        Yaml::Seq(_) | Yaml::Map(_) => unreachable_collection(),
    }
}

fn unreachable_collection() -> String {
    // Collections are routed by the callers; keep the function total.
    "null".to_owned()
}

fn emit_string(s: &str, depth: usize, style: EmitStyle) -> String {
    match style {
        EmitStyle::JsYaml { line_width } => emit_string_js(s, depth, line_width),
        EmitStyle::YamlLib => emit_string_yaml_lib(s, depth),
    }
}

// ── js-yaml 3.14 safeDump ──

fn js_printable(c: char) -> bool {
    let c = c as u32;
    (0x20..=0x7E).contains(&c)
        || ((0xA1..=0xD7FF).contains(&c) && c != 0x2028 && c != 0x2029)
        || ((0xE000..=0xFFFD).contains(&c) && c != 0xFEFF)
        || (0x1_0000..=0x10_FFFF).contains(&c)
}

fn js_plain_safe(c: char) -> bool {
    js_printable(c) && !matches!(c, ',' | '[' | ']' | '{' | '}' | ':' | '#')
}

fn js_plain_safe_first(c: char) -> bool {
    js_printable(c)
        && !c.is_whitespace()
        && !matches!(
            c,
            '-' | '?'
                | ':'
                | ','
                | '['
                | ']'
                | '{'
                | '}'
                | '#'
                | '&'
                | '*'
                | '!'
                | '|'
                | '>'
                | '\''
                | '"'
                | '%'
                | '@'
                | '`'
        )
}

/// Strings that a YAML 1.2 / js-yaml default schema would read as a non-string.
fn looks_non_string(s: &str) -> bool {
    if matches!(
        s,
        "~" | "null"
            | "Null"
            | "NULL"
            | "true"
            | "True"
            | "TRUE"
            | "false"
            | "False"
            | "FALSE"
            | "<<"
    ) {
        return true;
    }
    if is_number(s) || is_number(&s.replace('_', "")) {
        return true;
    }
    // 0b101 / timestamps
    let t = s.strip_prefix(['-', '+']).unwrap_or(s);
    if t.strip_prefix("0b")
        .is_some_and(|b| !b.is_empty() && b.bytes().all(|c| matches!(c, b'0' | b'1' | b'_')))
    {
        return true;
    }
    let b = s.as_bytes();
    b.len() >= 10
        && b[..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
}

const DEPRECATED_BOOLEANS: [&str; 16] = [
    "y", "Y", "yes", "Yes", "YES", "on", "On", "ON", "n", "N", "no", "No", "NO", "off", "Off",
    "OFF",
];

#[derive(PartialEq, Eq)]
enum JsStyle {
    Plain,
    Single,
    Literal,
    Folded,
    Double,
}

fn emit_string_js(s: &str, depth: usize, configured_width: Option<usize>) -> String {
    if s.is_empty() {
        return "''".to_owned();
    }
    if DEPRECATED_BOOLEANS.contains(&s) {
        return format!("'{s}'");
    }
    let indent = 2 * depth.max(1);
    let width = configured_width.map(|w| w.saturating_sub(indent).max(w.min(40)));
    match choose_js_style(s, width) {
        JsStyle::Plain => s.to_owned(),
        JsStyle::Single => format!("'{}'", s.replace('\'', "''")),
        JsStyle::Double => format!("\"{}\"", escape_js_double(s)),
        JsStyle::Literal => {
            format!(
                "|{}{}",
                block_header(s),
                drop_ending_newline(&indent_string(s, indent))
            )
        }
        JsStyle::Folded => format!(
            ">{}{}",
            block_header(s),
            drop_ending_newline(&indent_string(
                &fold_string(s, width.unwrap_or(usize::MAX)),
                indent
            ))
        ),
    }
}

fn choose_js_style(s: &str, width: Option<usize>) -> JsStyle {
    let first = s.chars().next().unwrap_or(' ');
    let last = s.chars().last().unwrap_or(' ');
    let mut plain = js_plain_safe_first(first) && !last.is_whitespace();
    let mut has_line_break = false;
    let mut has_foldable = false;
    let chars: Vec<char> = s.chars().collect();
    // JS `i - previousLineBreak - 1` is the length of the line ending at `i`;
    // tracking the line start instead keeps the arithmetic unsigned.
    let foldable =
        |start: usize, end: usize, w: usize| end - start > w && chars.get(start) != Some(&' ');
    let mut line_start = 0usize;
    for (i, &c) in chars.iter().enumerate() {
        if c == '\n' {
            has_line_break = true;
            if let Some(w) = width {
                has_foldable = has_foldable || foldable(line_start, i, w);
                line_start = i + 1;
            }
        } else if !js_printable(c) {
            return JsStyle::Double;
        }
        plain = plain && js_plain_safe(c);
    }
    if let Some(w) = width {
        has_foldable = has_foldable || foldable(line_start, chars.len(), w);
    }
    if !has_line_break && !has_foldable {
        return if plain && !looks_non_string(s) {
            JsStyle::Plain
        } else {
            JsStyle::Single
        };
    }
    if has_foldable {
        JsStyle::Folded
    } else {
        JsStyle::Literal
    }
}

fn block_header(s: &str) -> String {
    let indent_indicator = if s.starts_with([' ', '\n']) { "2" } else { "" };
    let clip = if s.ends_with('\n') {
        if s.ends_with("\n\n") || s == "\n" {
            "+"
        } else {
            ""
        }
    } else {
        "-"
    };
    format!("{indent_indicator}{clip}\n")
}

fn indent_string(s: &str, spaces: usize) -> String {
    let pad = " ".repeat(spaces);
    let mut out = String::with_capacity(s.len() + spaces);
    for (i, line) in s.split('\n').enumerate() {
        if i > 0 {
            out.push('\n');
        }
        if !line.is_empty() {
            out.push_str(&pad);
            out.push_str(line);
        }
    }
    out
}

fn drop_ending_newline(s: &str) -> String {
    s.strip_suffix('\n').unwrap_or(s).to_owned()
}

fn fold_string(s: &str, width: usize) -> String {
    let first_end = s.find('\n').unwrap_or(s.len());
    let mut result = fold_line(&s[..first_end], width);
    let mut prev_more_indented = s.starts_with(['\n', ' ']);
    let mut rest = &s[first_end..];
    while !rest.is_empty() {
        let nl = rest.bytes().take_while(|b| *b == b'\n').count();
        let prefix = &rest[..nl];
        let after = &rest[nl..];
        let line_end = after.find('\n').unwrap_or(after.len());
        let line = &after[..line_end];
        let more_indented = line.starts_with(' ');
        result.push_str(prefix);
        if !prev_more_indented && !more_indented && !line.is_empty() {
            result.push('\n');
        }
        result.push_str(&fold_line(line, width));
        prev_more_indented = more_indented;
        rest = &after[line_end..];
    }
    result
}

fn fold_line(line: &str, width: usize) -> String {
    if line.is_empty() || line.starts_with(' ') {
        return line.to_owned();
    }
    let chars: Vec<char> = line.chars().collect();
    let len = chars.len();
    let mut start = 0usize;
    let mut curr = 0usize;
    let mut result = String::new();
    let mut i = 0usize;
    while i + 1 < len {
        // breakRe = / [^ ]/g
        if chars[i] == ' ' && chars[i + 1] != ' ' {
            let next = i;
            if next - start > width {
                let end = if curr > start { curr } else { next };
                result.push('\n');
                result.extend(&chars[start..end]);
                start = end + 1;
            }
            curr = next;
            i += 2;
        } else {
            i += 1;
        }
    }
    result.push('\n');
    if len - start > width && curr > start {
        result.extend(&chars[start..curr]);
        result.push('\n');
        result.extend(&chars[curr + 1..]);
    } else {
        result.extend(&chars[start..]);
    }
    result[1..].to_owned()
}

fn escape_js_double(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        match c {
            '\0' => out.push_str("\\0"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{b}' => out.push_str("\\v"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '\u{1b}' => out.push_str("\\e"),
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{85}' => out.push_str("\\N"),
            '\u{a0}' => out.push_str("\\_"),
            '\u{2028}' => out.push_str("\\L"),
            '\u{2029}' => out.push_str("\\P"),
            c if js_printable(c) => out.push(c),
            c if (c as u32) <= 0xFF => {
                let _ = write!(out, "\\x{:02X}", c as u32);
            }
            c if (c as u32) <= 0xFFFF => {
                let _ = write!(out, "\\u{:04X}", c as u32);
            }
            c => {
                let _ = write!(out, "\\U{:08X}", c as u32);
            }
        }
    }
    out
}

// ── yaml 2.x stringify (lineWidth: 0) ──

fn yaml_lib_plain_ok(s: &str) -> bool {
    if s.is_empty() || s.contains('\n') {
        return false;
    }
    let first = s.chars().next().unwrap_or(' ');
    if matches!(
        first,
        '\t' | ' '
            | ','
            | '['
            | ']'
            | '{'
            | '}'
            | '#'
            | '&'
            | '*'
            | '!'
            | '|'
            | '>'
            | '\''
            | '"'
            | '%'
            | '@'
            | '`'
    ) {
        return false;
    }
    if s == "?"
        || s == "-"
        || s.starts_with("? ")
        || s.starts_with("- ")
        || s.starts_with("?\t")
        || s.starts_with("-\t")
    {
        return false;
    }
    let b = s.as_bytes();
    for i in 0..b.len() {
        if b[i] == b':' && b.get(i + 1).is_some_and(|n| matches!(n, b' ' | b'\t')) {
            return false;
        }
        if matches!(b[i], b' ' | b'\t') && b.get(i + 1) == Some(&b'#') {
            return false;
        }
    }
    if s.ends_with([' ', '\t', ':']) {
        return false;
    }
    !looks_non_string_core(s)
}

/// YAML 1.2 core-schema ambiguity (what `yaml` 2 quotes).
fn looks_non_string_core(s: &str) -> bool {
    matches!(
        s,
        "~" | "null" | "Null" | "NULL" | "true" | "True" | "TRUE" | "false" | "False" | "FALSE"
    ) || is_number(s)
}

fn emit_string_yaml_lib(s: &str, depth: usize) -> String {
    if s.contains('\n') {
        let indent = 2 * depth.max(1);
        return format!(
            "|{}{}",
            block_header(s),
            drop_ending_newline(&indent_string(s, indent))
        );
    }
    if yaml_lib_plain_ok(s) {
        return s.to_owned();
    }
    // Double-quoted unless the value has `"` and no `'` (then single-quoted).
    let (has_double, has_single) = (s.contains('"'), s.contains('\''));
    if has_double && !has_single && !s.chars().any(char::is_control) {
        return format!("'{s}'");
    }
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\0' => out.push_str("\\0"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\u{85}' => out.push_str("\\N"),
            '\u{a0}' => out.push_str("\\_"),
            '\u{2028}' => out.push_str("\\L"),
            '\u{2029}' => out.push_str("\\P"),
            c if c.is_control() => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Yaml {
        Yaml::Str(v.to_owned())
    }

    fn map(entries: Vec<(&str, Yaml)>) -> Yaml {
        Yaml::Map(
            entries
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect(),
        )
    }

    #[test]
    fn parses_scalars() {
        let doc = parse(
            "a: hello world\nb: 'it''s'\nc: \"x\\ty\"\nd: true\ne: 12\nf: ~\ng: 1.2.3\nh: yes\n",
        )
        .unwrap();
        assert_eq!(doc.get("a"), Some(&s("hello world")));
        assert_eq!(doc.get("b"), Some(&s("it's")));
        assert_eq!(doc.get("c"), Some(&s("x\ty")));
        assert_eq!(doc.get("d"), Some(&Yaml::Bool(true)));
        assert_eq!(doc.get("e"), Some(&Yaml::Number("12".into())));
        assert_eq!(doc.get("f"), Some(&Yaml::Null));
        assert_eq!(doc.get("g"), Some(&s("1.2.3")));
        // YAML 1.2: `yes` is a string.
        assert_eq!(doc.get("h"), Some(&s("yes")));
    }

    #[test]
    fn parses_comments_and_colons_in_values() {
        let doc =
            parse("# leading\na: x # trailing\nb: http://example.com:80/x\nc: 'a # b'\n").unwrap();
        assert_eq!(doc.get("a"), Some(&s("x")));
        assert_eq!(doc.get("b"), Some(&s("http://example.com:80/x")));
        assert_eq!(doc.get("c"), Some(&s("a # b")));
    }

    #[test]
    fn parses_block_scalars() {
        let doc = parse(
            "a: >-\n  one\n  two\n\n  three\nb: |\n  x\n   y\n  z\nc: |-\n  q\nd: >\n  f\n  g\n",
        )
        .unwrap();
        assert_eq!(doc.get("a"), Some(&s("one two\nthree")));
        assert_eq!(doc.get("b"), Some(&s("x\n y\nz\n")));
        assert_eq!(doc.get("c"), Some(&s("q")));
        assert_eq!(doc.get("d"), Some(&s("f g\n")));
    }

    #[test]
    fn block_scalar_keep_and_following_keys() {
        let doc = parse("a: |+\n  x\n\nb: 1\n").unwrap();
        assert_eq!(doc.get("a"), Some(&s("x\n\n")));
        assert_eq!(doc.get("b"), Some(&Yaml::Number("1".into())));
    }

    #[test]
    fn parses_sequences_and_nesting() {
        let doc = parse("skills:\n  - a\n  - b c\nkeywords:\n- x\n- y\nauthor:\n  name: Me\n  email: me@x.io\nitems:\n  - name: one\n    v: 1\n  - name: two\n").unwrap();
        assert_eq!(
            doc.get("skills").and_then(Yaml::as_seq).map(<[Yaml]>::len),
            Some(2)
        );
        assert_eq!(doc.get("keywords"), Some(&Yaml::Seq(vec![s("x"), s("y")])));
        assert_eq!(
            doc.get("author").and_then(|a| a.get("email")),
            Some(&s("me@x.io"))
        );
        let items = doc.get("items").and_then(Yaml::as_seq).unwrap();
        assert_eq!(items[0].get("v"), Some(&Yaml::Number("1".into())));
        assert_eq!(items[1].get("name"), Some(&s("two")));
    }

    #[test]
    fn parses_flow_collections() {
        let doc =
            parse("a: [x, 'y z', \"w\"]\nb: {k: v, n: [1, 2]}\nc: []\nd: [a,\n  b]\n").unwrap();
        assert_eq!(
            doc.get("a"),
            Some(&Yaml::Seq(vec![s("x"), s("y z"), s("w")]))
        );
        assert_eq!(doc.get("b").and_then(|b| b.get("k")), Some(&s("v")));
        assert_eq!(doc.get("c"), Some(&Yaml::Seq(vec![])));
        assert_eq!(doc.get("d"), Some(&Yaml::Seq(vec![s("a"), s("b")])));
    }

    #[test]
    fn parses_multiline_plain_and_quoted() {
        let doc = parse("a: first\n  second\n  third\nb: \"x\n  y\"\n").unwrap();
        assert_eq!(doc.get("a"), Some(&s("first second third")));
        assert_eq!(doc.get("b"), Some(&s("x y")));
    }

    #[test]
    fn rejects_unsupported() {
        assert!(parse("a: &x 1\n").is_err());
        assert!(parse("a: !!str 1\n").is_err());
        assert!(parse("a: 'unterminated\n").is_err());
        assert!(parse("a: [1, 2\n").is_err());
        assert!(parse("a: 1\n  b: 2\n").is_err());
    }

    #[test]
    fn empty_document_is_null() {
        assert_eq!(parse("").unwrap(), Yaml::Null);
        assert_eq!(parse("# only a comment\n").unwrap(), Yaml::Null);
    }

    const JS80: EmitStyle = EmitStyle::JsYaml {
        line_width: Some(80),
    };

    #[test]
    fn js_yaml_quoting() {
        let out = emit(
            &map(vec![
                ("a", s("plain text")),
                ("b", s("has: colon")),
                ("c", s("true")),
                ("d", s("it's")),
                ("e", s("$x only.")),
            ]),
            JS80,
        );
        assert_eq!(
            out,
            "a: plain text\nb: 'has: colon'\nc: 'true'\nd: it's\ne: $x only.\n"
        );
    }

    #[test]
    fn js_yaml_folds_long_strings_like_gray_matter() {
        let long = "$ud-perf:memory-audit only. Scan the frontend codebase for memory leaks, CPU thrashing patterns, and React anti-patterns that cause unbounded memory growth or excessive re-renders.";
        let out = emit(
            &map(vec![("name", s("memory-audit")), ("description", s(long))]),
            JS80,
        );
        assert_eq!(
            out,
            "name: memory-audit\ndescription: >-\n  $ud-perf:memory-audit only. Scan the frontend codebase for memory leaks, CPU\n  thrashing patterns, and React anti-patterns that cause unbounded memory growth\n  or excessive re-renders.\n"
        );
    }

    #[test]
    fn js_yaml_no_fold_mode() {
        let long = "word ".repeat(40);
        let out = emit(
            &map(vec![("a", s(long.trim()))]),
            EmitStyle::JsYaml { line_width: None },
        );
        assert_eq!(out, format!("a: {}\n", long.trim()));
    }

    #[test]
    fn js_yaml_multiline_is_literal() {
        let out = emit(&map(vec![("a", s("x\ny\n")), ("b", s("p\nq"))]), JS80);
        assert_eq!(out, "a: |\n  x\n  y\nb: |-\n  p\n  q\n");
    }

    #[test]
    fn yaml_lib_style() {
        let doc = map(vec![
            (
                "interface",
                map(vec![
                    ("display_name", s("Memory Audit")),
                    ("short_description", s("Scan: things # now")),
                ]),
            ),
            (
                "policy",
                map(vec![("allow_implicit_invocation", Yaml::Bool(false))]),
            ),
        ]);
        assert_eq!(
            emit(&doc, EmitStyle::YamlLib),
            "interface:\n  display_name: Memory Audit\n  short_description: \"Scan: things # now\"\npolicy:\n  allow_implicit_invocation: false\n"
        );
        let colon_inside = map(vec![
            ("a", s("$ud-perf:memory-audit only.")),
            ("b", s("")),
            ("c", s("123")),
        ]);
        assert_eq!(
            emit(&colon_inside, EmitStyle::YamlLib),
            "a: $ud-perf:memory-audit only.\nb: \"\"\nc: \"123\"\n"
        );
    }

    #[test]
    fn emit_roundtrips_through_parse() {
        let doc = map(vec![
            ("name", s("x")),
            ("desc", s("a: b, c [d] # e 'q' \"r\"")),
            ("seq", Yaml::Seq(vec![s("one"), s("two words")])),
            (
                "nested",
                map(vec![("k", Yaml::Bool(true)), ("n", Yaml::Null)]),
            ),
        ]);
        for style in [JS80, EmitStyle::YamlLib] {
            assert_eq!(parse(&emit(&doc, style)).unwrap(), doc, "{style:?}");
        }
    }
}
