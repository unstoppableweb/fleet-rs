//! Session-scoped credentials supplied to agent processes.

use std::borrow::Cow;
use std::fmt;
use std::str::FromStr;

use data_encoding::HEXLOWER;
use rand::RngExt as _;

use crate::SessionId;
use crate::event::{
    ApprovalRequest, ApprovalSubject, ContentBlock, Decision, Item, ItemBody, Notice, TurnOutcome,
};

/// Marks a daemon command that has no authority to invoke the Fleet CLI.
pub const BACKGROUND_JOB_ENV: &str = "FLEET_BACKGROUND_JOB";

/// Environment variable fleetd sets on agent processes.
pub const SESSION_CREDENTIAL_ENV: &str = "FLEET_SESSION_CREDENTIAL";

/// Session ID hint for seat-bound tools.
pub const SESSION_ID_ENV: &str = "FLEET_SESSION_ID";

/// The data roots of the daemons above an agent process, as an OS path list:
/// first the daemon that issued its session credential, then the daemons
/// that daemon itself was started under (a test daemon an agent started).
/// Set by fleetd on agent processes next to `SESSION_CREDENTIAL_ENV`. A
/// client never starts any of these daemons, and a daemon never trusts an
/// inherited credential whose chain names its own root.
pub const SESSION_HOME_ENV: &str = "FLEET_SESSION_HOME";

/// The value of `SESSION_HOME_ENV` when the chain cannot be written (a root
/// containing the path-list separator, or not valid UTF-8): an agent
/// process with it must start no daemon at all, and a daemon started with it
/// trusts no inherited credential.
pub const SESSION_HOME_UNKNOWN: &str = "?";

/// The chain of data roots in `SESSION_HOME_ENV` (empty when unset, or when it
/// is [`SESSION_HOME_UNKNOWN`]).
#[must_use]
pub fn session_homes_from_env() -> Vec<std::path::PathBuf> {
    std::env::var_os(SESSION_HOME_ENV)
        .filter(|value| !value.is_empty() && value != SESSION_HOME_UNKNOWN)
        .map(|value| {
            std::env::split_paths(&value)
                .filter(|p| !p.as_os_str().is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// Whether `SESSION_HOME_ENV` says this process runs under daemons whose
/// chain could not be written ([`SESSION_HOME_UNKNOWN`]).
#[must_use]
pub fn session_homes_unknown_from_env() -> bool {
    std::env::var_os(SESSION_HOME_ENV).is_some_and(|value| value == SESSION_HOME_UNKNOWN)
}

#[cfg(windows)]
fn windows_dir_id(path: &std::path::Path) -> std::io::Result<crate::win_fs::StableFileId> {
    let canon = std::fs::canonicalize(path)?;
    let file = crate::win_fs::open_dir_walk_no_follow(&canon)?;
    crate::win_fs::file_identity(&file)?.stable_id()
}

#[cfg(windows)]
fn same_windows_canonical_paths(ca: &std::path::Path, cb: &std::path::Path) -> bool {
    ca == cb
}

#[cfg(windows)]
fn same_windows_normalized_absolute_path(a: &std::path::Path, b: &std::path::Path) -> bool {
    matches!(
        (std::path::absolute(a), std::path::absolute(b)),
        (Ok(aa), Ok(ab)) if crate::win_fs::path_eq_ci(&aa, &ab)
    )
}

#[cfg(windows)]
fn same_windows_lookup_fallback_with(
    a: &std::path::Path,
    b: &std::path::Path,
    canon_fn: impl Fn(&std::path::Path) -> std::io::Result<std::path::PathBuf>,
) -> bool {
    match (canon_fn(a), canon_fn(b)) {
        (Ok(ca), Ok(cb)) => same_windows_canonical_paths(&ca, &cb),
        _ => same_windows_normalized_absolute_path(a, b),
    }
}

#[cfg(windows)]
fn same_windows_lookup_fallback(a: &std::path::Path, b: &std::path::Path) -> bool {
    same_windows_lookup_fallback_with(a, b, |p| std::fs::canonicalize(p))
}

#[cfg(windows)]
fn same_windows_existing_with(
    a: &std::path::Path,
    b: &std::path::Path,
    id_fn: impl Fn(&std::path::Path) -> std::io::Result<crate::win_fs::StableFileId>,
) -> bool {
    match (id_fn(a), id_fn(b)) {
        (Ok(fa), Ok(fb)) => fa == fb,
        _ => same_windows_lookup_fallback(a, b),
    }
}

/// Whether `a` and `b` are the same directory: the same device and inode
/// when both exist (so a macOS firmlink or a bind mount, two paths to one
/// directory, still match), the same absolute path when neither exists, and
/// never otherwise.
#[must_use]
pub fn same_dir(a: &std::path::Path, b: &std::path::Path) -> bool {
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        #[cfg(unix)]
        (Ok(a), Ok(b)) => {
            use std::os::unix::fs::MetadataExt as _;
            a.dev() == b.dev() && a.ino() == b.ino()
        }
        #[cfg(windows)]
        (Ok(_), Ok(_)) => same_windows_existing_with(a, b, windows_dir_id),
        #[cfg(not(any(unix, windows)))]
        (Ok(_), Ok(_)) => std::fs::canonicalize(a).ok() == std::fs::canonicalize(b).ok(),
        #[cfg(windows)]
        (Err(ea), Err(eb))
            if ea.kind() == std::io::ErrorKind::NotFound
                && eb.kind() == std::io::ErrorKind::NotFound =>
        {
            same_windows_normalized_absolute_path(a, b)
        }
        #[cfg(windows)]
        (Ok(_), Err(e)) | (Err(e), Ok(_)) if e.kind() != std::io::ErrorKind::NotFound => {
            same_windows_lookup_fallback(a, b)
        }
        #[cfg(windows)]
        (Err(_), Err(_)) => same_windows_lookup_fallback(a, b),
        #[cfg(not(windows))]
        (Err(_), Err(_)) => std::path::absolute(a).ok() == std::path::absolute(b).ok(),
        _ => false,
    }
}

/// Cancellable Windows directory-comparison step callback.
#[cfg(windows)]
pub type SameDirStep<'a, T> = &'a dyn Fn(&std::path::Path) -> T;
/// Cancellable Windows directory comparison; returns `None` once `stop()` is true.
#[cfg(windows)]
pub fn same_dir_checked_with(
    a: &std::path::Path,
    b: &std::path::Path,
    stop: &dyn Fn() -> bool,
    meta: Option<SameDirStep<'_, std::io::Result<()>>>,
    id_fn: Option<SameDirStep<'_, Option<Option<crate::win_fs::StableFileId>>>>,
    canon: Option<SameDirStep<'_, std::io::Result<std::path::PathBuf>>>,
) -> Option<bool> {
    use crate::win_fs::{
        canonicalize_checked as cc, file_identity_checked as fi,
        open_dir_walk_no_follow_checked as od, open_existing_follow_checked as oe, path_eq_ci,
        prepare_open_follow_path_checked as prep,
    };
    use std::io::ErrorKind::{Interrupted as Int, NotFound as NF};
    let chk = || if stop() { Err(Int.into()) } else { Ok(()) };
    let prep_one = |p: &std::path::Path| match prep(p, &chk) {
        Ok(norm) => Some(Ok(norm)),
        Err(e) if e.kind() == Int || stop() => None,
        Err(e) => Some(Err(e)),
    };
    let pa = (!stop()).then(|| prep_one(a))??;
    let pb = (!stop()).then(|| prep_one(b))??;
    let err_copy = |e: &std::io::Error| {
        e.raw_os_error().map_or_else(
            || std::io::Error::from(e.kind()),
            std::io::Error::from_raw_os_error,
        )
    };
    let mt = |r: &std::io::Result<std::path::PathBuf>| match r {
        Ok(p) => meta.map_or_else(|| oe(p, &chk).map(|_| ()), |f| f(p)),
        Err(e) => Err(err_copy(e)),
    };
    let cn = |r: &std::io::Result<std::path::PathBuf>| match r {
        Ok(p) => canon.map_or_else(|| cc(p, &chk), |f| f(p)),
        Err(e) => Err(err_copy(e)),
    };
    let id = |p: &std::path::Path| {
        if let Some(f) = id_fn {
            return f(p);
        }
        let out = cc(p, &chk)
            .ok()
            .and_then(|c| od(&c, &chk).ok())
            .and_then(|f| fi(&f, &chk).and_then(|i| i.stable_id()).ok());
        (!stop()).then_some(out)
    };
    let abs = || (!stop()).then(|| matches!((&pa, &pb), (Ok(x), Ok(y)) if path_eq_ci(x, y)));
    let fb = || match ((!stop()).then(|| cn(&pa))?, (!stop()).then(|| cn(&pb))?) {
        (Ok(x), Ok(y)) => Some(x == y),
        _ => abs(),
    };
    match ((!stop()).then(|| mt(&pa))?, (!stop()).then(|| mt(&pb))?) {
        (Ok(()), Ok(())) => match (&pa, &pb) {
            (Ok(ap), Ok(bp)) => match ((!stop()).then(|| id(ap))??, (!stop()).then(|| id(bp))??) {
                (Some(x), Some(y)) => Some(x == y),
                _ => fb(),
            },
            _ => fb(),
        },
        (Err(x), Err(y)) if x.kind() == NF && y.kind() == NF => abs(),
        (Ok(()), Err(e)) | (Err(e), Ok(())) if e.kind() == NF => Some(false),
        _ => fb(),
    }
}

/// Secret length in bytes.
pub const SESSION_SECRET_LEN: usize = 32;

const PREFIX: &str = "ses_";
/// Length of the session ID before the dot.
const ID_LEN: usize = PREFIX.len() + crate::ids::ENCODED_LEN;
/// Length of a complete credential in text.
const CREDENTIAL_LEN: usize = ID_LEN + 1 + SESSION_SECRET_LEN * 2;

/// Whether a credential can have this byte (either case, as the parser).
fn is_credential_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.')
}

/// Where to end a text that is cut at `max` bytes: on a char boundary and
/// before a possible credential that goes over the cut, because
/// [`display_text`] finds only complete ones. A `max` equal to the length
/// means that the text after it is already gone; a longer one cuts nothing.
#[must_use]
pub fn cut_end(text: &str, max: usize) -> usize {
    if max > text.len() {
        return text.len();
    }
    let end = text.floor_char_boundary(max);
    (end.saturating_sub(CREDENTIAL_LEN - 1)..end)
        .find(|&at| text.as_bytes()[at..].starts_with(PREFIX.as_bytes()))
        .unwrap_or(end)
}

/// Where to start a text whose first `from` bytes are cut away: on a char
/// boundary and after what can be the rest of a credential, but not after the
/// start of the next one. The caller may no longer have the bytes before.
#[must_use]
pub fn cut_start(text: &str, from: usize) -> usize {
    if from == 0 {
        return 0;
    }
    let start = text.ceil_char_boundary(from);
    let rest = &text.as_bytes()[start..];
    let part = rest.iter().take(CREDENTIAL_LEN - 1);
    let run = part.take_while(|b| is_credential_byte(**b)).count();
    let next = (0..run).find(|&at| rest[at..].starts_with(PREFIX.as_bytes()));
    start + next.unwrap_or(run)
}

/// The last `max` bytes of an output without the white space around them, and
/// whether the start is missing: cut away here, or `lost` before.
#[must_use]
pub fn cut_tail(text: &str, max: usize, lost: bool) -> (&str, bool) {
    let text = text.trim_end();
    let from = text.len().saturating_sub(max).max(usize::from(lost));
    (text[cut_start(text, from)..].trim_start(), from > 0)
}

/// Adds `piece` to `text`, or drops it if `text` has `max` bytes. Then white
/// space replaces a possible start of a credential: the length must stay.
pub fn push_capped(text: &mut String, piece: &str, max: usize) {
    let len = text.len();
    if len < max {
        text.push_str(piece);
    } else if !piece.is_empty() {
        text.truncate(cut_end(text, len));
        text.extend(std::iter::repeat_n(' ', len - text.len()));
    }
}

fn secrets(text: &str, mut visit: impl FnMut()) -> impl Iterator<Item = std::ops::Range<usize>> {
    text.match_indices(PREFIX).filter_map(move |(start, _)| {
        visit();
        let dot = start + ID_LEN;
        let range = dot + 1..dot + 1 + SESSION_SECRET_LEN * 2;
        let bytes = text.as_bytes();
        (bytes.get(dot) == Some(&b'.')
            && bytes.get(range.clone())?.iter().all(u8::is_ascii_hexdigit)
            && text.get(start..dot)?.parse::<SessionId>().is_ok())
        .then_some(range)
    })
}

pub fn display_text(text: &str) -> Cow<'_, str> {
    let mut clean = String::new();
    let mut copied = 0;
    for range in secrets(text, || {}) {
        clean.push_str(&text[copied..range.start]);
        clean.push_str("[redacted]");
        copied = range.end;
    }
    if copied == 0 {
        return text.into();
    }
    clean.push_str(&text[copied..]);
    clean.into()
}

pub fn redact<T: AsRef<str> + From<String>>(text: &mut T) {
    if let Cow::Owned(clean) = display_text(text.as_ref()) {
        *text = clean.into();
    }
}

/// The blocks of one message as a chat shows them.
#[must_use]
pub fn clean_blocks(blocks: &[ContentBlock]) -> Cow<'_, [ContentBlock]> {
    let mut result = Cow::Borrowed(blocks);
    let mut full = Cow::Borrowed("");
    for block in blocks {
        if let ContentBlock::Text { text } = block {
            full += text.as_str();
        }
    }
    let mut ranges = secrets(&full, || {}).peekable();
    if ranges.peek().is_none() {
        return result;
    }
    let mut start = 0;
    for block in result.to_mut() {
        let ContentBlock::Text { text } = block else {
            continue;
        };
        let end = start + text.len();
        let mut clean = String::new();
        while let Some(range) = ranges.peek().filter(|range| range.start < end) {
            if range.start >= start {
                clean.push_str(&full[start..range.start]);
                clean.push_str("[redacted]");
            }
            start = end.min(range.end);
            if range.end > end {
                break;
            }
            ranges.next();
        }
        clean.push_str(&full[start..end]);
        *text = clean;
        start = end;
    }
    result
}

/// Whether an object was hidden as a whole, because of the name of a field.
fn input(value: &mut serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::String(text) => redact(text),
        Value::Array(list) => return list.iter_mut().fold(false, |hid, v| hid | input(v)),
        Value::Object(map) if map.keys().any(|key| secrets(key, || {}).next().is_some()) => {
            *value = Value::String("[redacted]".into());
            return true;
        }
        Value::Object(map) => return map.values_mut().fold(false, |hid, v| hid | input(v)),
        _ => {}
    }
    false
}

pub fn notice(notice: &mut Notice) {
    redact(&mut notice.message);
    redact(&mut notice.code);
    if let Some(limit) = &mut notice.limit {
        redact(&mut limit.window);
    }
}

pub fn outcome(outcome: &mut TurnOutcome) {
    match outcome {
        TurnOutcome::Failed { message, .. } => redact(message),
        TurnOutcome::LimitReached { limit } => redact(limit),
        _ => {}
    }
}

pub fn item(item: &mut Item) {
    match &mut item.body {
        ItemBody::Message { content, .. } => {
            if let Cow::Owned(clean) = clean_blocks(content) {
                *content = clean;
            }
            for block in content {
                // Not an attachment: its address must open the kept copy.
                if let ContentBlock::Resource {
                    uri,
                    attachment: None,
                } = block
                {
                    redact(uri);
                }
            }
        }
        ItemBody::Reasoning { text } | ItemBody::FocusedResponse { text } => redact(text),
        ItemBody::ToolCall(call) => {
            redact(&mut call.name);
            redact(&mut call.title);
            input(&mut call.input);
            call.output.iter_mut().for_each(redact);
        }
        ItemBody::Plan {
            entries,
            markdown,
            explanation,
        } => {
            for entry in entries {
                redact(&mut entry.text);
            }
            markdown.iter_mut().chain(explanation).for_each(redact);
        }
        ItemBody::Notice(note) => notice(note),
        ItemBody::TurnEnd(end) => outcome(end),
        _ => {}
    }
}

pub fn decision(decision: &mut Decision) {
    match decision {
        Decision::Selected {
            option, message, ..
        } => {
            redact(option);
            message.iter_mut().for_each(redact);
        }
        Decision::Answered { text } => redact(text),
        Decision::Answers { answers } => {
            for answer in answers {
                redact(&mut answer.question);
                if let crate::question::Reply::Given {
                    chosen,
                    text,
                    notes,
                } = &mut answer.reply
                {
                    chosen.iter_mut().chain(text).chain(notes).for_each(redact);
                }
            }
        }
        Decision::Cancelled => {}
    }
}

pub fn displayable_approval(request: &mut ApprovalRequest) -> bool {
    for option in &mut request.options {
        if secrets(&option.id, || {}).next().is_some() {
            return false;
        }
        redact(&mut option.label);
    }
    match &mut request.subject {
        ApprovalSubject::Tool {
            name,
            title,
            input: args,
            ..
        } => {
            redact(name);
            redact(title);
            if input(args) {
                return false;
            }
        }
        ApprovalSubject::Plan { plan } => redact(plan),
        ApprovalSubject::Question { prompt } => redact(prompt),
        ApprovalSubject::Questions { questions, .. } => {
            for question in questions {
                if secrets(&question.id, || {}).next().is_some() {
                    return false;
                }
                redact(&mut question.header);
                redact(&mut question.prompt);
                question.placeholder.iter_mut().for_each(redact);
                if let crate::question::QuestionInput::Choice { options, .. } = &mut question.input
                {
                    for choice in options {
                        if secrets(&choice.label, || {}).next().is_some() {
                            return false;
                        }
                        choice.description.iter_mut().for_each(redact);
                        choice.preview.iter_mut().for_each(redact);
                    }
                }
            }
        }
    }
    true
}

/// A session identifier and its private, session-scoped secret.
#[derive(Clone)]
pub struct SessionCredential {
    session: SessionId,
    secret: [u8; SESSION_SECRET_LEN],
}

impl PartialEq for SessionCredential {
    fn eq(&self, other: &Self) -> bool {
        let secret_difference = self
            .secret
            .iter()
            .zip(other.secret.iter())
            .fold(0_u8, |difference, (left, right)| {
                difference | (*left ^ *right)
            });
        self.session == other.session && secret_difference == 0
    }
}

impl Eq for SessionCredential {}

impl Drop for SessionCredential {
    fn drop(&mut self) {
        self.secret.fill(0);
        std::hint::black_box(&mut self.secret);
    }
}

impl SessionCredential {
    /// Creates a credential from its session identifier and secret.
    #[must_use]
    pub const fn new(session: SessionId, secret: [u8; SESSION_SECRET_LEN]) -> Self {
        Self { session, secret }
    }

    /// Generates a fresh random secret for `session`.
    #[must_use]
    pub fn generate(session: SessionId) -> Self {
        let mut secret = [0; SESSION_SECRET_LEN];
        rand::rng().fill(&mut secret);
        Self { session, secret }
    }

    /// The session this credential identifies.
    #[must_use]
    pub const fn session(&self) -> &SessionId {
        &self.session
    }

    /// The secret bytes used to prove this credential.
    #[must_use]
    pub const fn secret(&self) -> &[u8; SESSION_SECRET_LEN] {
        &self.secret
    }

    /// Encodes `<session id>.<64 lowercase hex>` for the agent environment.
    #[must_use]
    pub fn to_env_value(&self) -> String {
        format!("{}.{}", self.session, HEXLOWER.encode(&self.secret))
    }

    /// Reads and parses [`SESSION_CREDENTIAL_ENV`].
    ///
    /// Returns `None` when unset, empty, or malformed.
    #[must_use]
    pub fn from_env() -> Option<Self> {
        std::env::var(SESSION_CREDENTIAL_ENV)
            .ok()
            .filter(|value| !value.is_empty())?
            .parse()
            .ok()
    }
}

impl FromStr for SessionCredential {
    type Err = ParseSessionCredentialError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (session, encoded_secret) = value
            .split_once('.')
            .ok_or(ParseSessionCredentialError::Malformed)?;
        let session = session
            .parse()
            .map_err(|_| ParseSessionCredentialError::InvalidSessionId)?;
        let encoded_secret: &[u8; SESSION_SECRET_LEN * 2] = encoded_secret
            .as_bytes()
            .try_into()
            .map_err(|_| ParseSessionCredentialError::Malformed)?;
        let mut lowercase = *encoded_secret;
        lowercase.make_ascii_lowercase();
        let mut secret = [0; SESSION_SECRET_LEN];
        HEXLOWER
            .decode_mut(&lowercase, &mut secret)
            .map_err(|_| ParseSessionCredentialError::Malformed)?;
        Ok(Self { session, secret })
    }
}

/// Errors parsing a session credential. Messages never include the secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ParseSessionCredentialError {
    /// The value did not have the expected `<session id>.<hex>` shape.
    #[error("malformed session credential")]
    Malformed,
    /// The session identifier was invalid.
    #[error("invalid session id in session credential")]
    InvalidSessionId,
}

impl fmt::Debug for SessionCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionCredential")
            .field("session", &self.session)
            .field("secret", &"<redacted>")
            .finish()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::SessionId;

    const SECRET: [u8; SESSION_SECRET_LEN] = [0xab; SESSION_SECRET_LEN];

    #[test]
    fn credential_text_is_linear_and_preserves_ordinary_ids() {
        let id = SessionId::new();
        let ordinary = format!("{id}. ").repeat(32_768);
        assert_eq!(ordinary.len(), 1 << 20);
        let mut visits = 0;
        assert_eq!(secrets(&ordinary, || visits += 1).count(), 0);
        assert_eq!(visits, 32_768);
        assert!(matches!(display_text(&ordinary), Cow::Borrowed(_)));
        let value = format!("{id}.{}", "aB".repeat(32));
        assert_eq!(
            display_text(&format!("λ{value}{value}0 {id}")),
            format!("λ{id}.[redacted]{id}.[redacted]0 {id}")
        );
    }

    #[test]
    fn a_credential_fits_the_cut_constants() {
        let value = SessionCredential::generate(SessionId::new()).to_env_value();
        assert_eq!(value.len(), CREDENTIAL_LEN);
        assert!(value.bytes().all(is_credential_byte));
        assert_eq!(value.rfind(PREFIX), Some(0));
    }

    #[test]
    fn no_cut_leaves_a_part_of_a_credential() {
        let [a, b] = [(); 2].map(|()| SessionCredential::generate(SessionId::new()).to_env_value());
        let (pad, glue) = ("é ".repeat(40), "b".repeat(100));
        for text in [
            format!("{pad}{a}{pad}"),
            format!("{glue}{a}{glue}"),
            format!("{pad}{a}{b}{pad}"),
        ] {
            for (limit, value) in (1..text.len()).flat_map(|n| [(n, &a), (n, &b)]) {
                let (end, start) = (cut_end(&text, limit), cut_start(&text, limit));
                assert!(limit - end <= CREDENTIAL_LEN && start - limit <= CREDENTIAL_LEN);
                if let Some(at) = text.find(value) {
                    let kept = [&text[..end], &text[start..]].map(|part| part.contains(value));
                    assert_eq!(kept, [limit >= at + CREDENTIAL_LEN, limit <= at], "{limit}");
                }
                for part in [&text[..end], &text[start..]] {
                    // Only a credential has a dot in these texts.
                    let left = display_text(part).replace(".[redacted]", "");
                    let run = |i: usize| left.contains(&value[i..i + 9]);
                    let secret_left = (ID_LEN + 1..=CREDENTIAL_LEN - 9).any(run);
                    assert!(!left.contains('.') && !secret_left, "{limit}");
                }
            }
        }
    }

    #[test]
    fn a_tail_and_a_stream_are_cut_only_where_text_is_missing() {
        let part = "ab".repeat(20) + &" ".repeat(200);
        assert_eq!(cut_tail(&part, 100, true), ("", true));
        let mut text = "x".repeat(100) + " ses_";
        push_capped(&mut text, "", 100);
        assert!(text.ends_with("x ses_"));
        push_capped(&mut text, "more", 100);
        assert_eq!(text, "x".repeat(100) + &" ".repeat(5));
    }

    #[test]
    fn a_cut_moves_only_near_a_possible_credential() {
        let plain = format!("{}{}", SessionId::new(), " word".repeat(40));
        assert_eq!([94, 95, 999].map(|max| cut_end(&plain, max)), [0, 95, 230]);
        assert_eq!([0, 29, 30].map(|from| cut_start(&plain, from)), [0, 30, 30]);
        let hex = "a1".repeat(5_000);
        assert_eq!(cut_end(&hex, 9_000), 9_000);
        assert_eq!(cut_start(&hex, 1_000), 1_094);
        // The mark stays when the whole text goes away.
        assert_eq!(crate::commands::one_line(&plain, 60), "…");
    }

    #[test]
    fn row_and_report_texts_hide_a_credential() {
        use crate::background::{BackgroundKind, BackgroundTask};
        use crate::commands::{CommandInfo, CommandKind, CommandReport, CommandSyntax};
        let id = SessionId::new();
        let text = format!("x:{}", SessionCredential::new(id, SECRET).to_env_value());
        let command = CommandInfo::new("go", CommandKind::Command).described(text.as_str());
        let report = CommandReport::new(CommandSyntax::Slash, [command]);
        let mut message: Item = serde_json::from_value(serde_json::json!({
            "id": crate::ItemId::new(),
            "body": {"type": "message", "role": "user", "content": [
                {"type": "resource", "uri": text},
            ]},
        }))
        .unwrap();
        item(&mut message);
        let ItemBody::Message { content, .. } = message.body else {
            panic!("expected a message");
        };
        let ContentBlock::Resource { uri, .. } = &content[0] else {
            panic!("expected a resource");
        };
        let task = BackgroundTask::new("1", BackgroundKind::Shell, &text);
        let hold = crate::model::ModelHold::new(&text, None, None);
        for (what, shown) in [
            ("background task", &task.description),
            ("command", &report.commands[0].description),
            ("model fault", &hold.reason),
            ("resource", uri),
        ] {
            assert_eq!(shown, &format!("x:{id}.[redacted]"), "{what}");
        }
    }

    #[test]
    fn an_approval_with_a_hidden_field_is_not_displayable() {
        let value = SessionCredential::new(SessionId::new(), SECRET).to_env_value();
        for (args, shown) in [
            (serde_json::json!({"cmd": value, "n": [1]}), true),
            (
                serde_json::json!({"cmd": "ls", "n": [{value: 1}, 2]}),
                false,
            ),
        ] {
            let mut request = serde_json::from_value(serde_json::json!({
                "id": crate::RequestId::new(), "turn": crate::TurnId::new(), "options": [],
                "subject": {"kind": "tool", "name": "t", "tool_kind": "other", "title": "", "input": args},
            }))
            .unwrap();
            assert_eq!(displayable_approval(&mut request), shown);
        }
    }

    #[test]
    fn credential_env_value_round_trips_and_accepts_uppercase_hex() {
        let credential = SessionCredential::new(SessionId::new(), SECRET);
        let value = credential.to_env_value();
        assert_eq!(value.parse::<SessionCredential>().unwrap(), credential);

        let (session, secret) = value.split_once('.').unwrap();
        let uppercase = format!("{session}.{}", secret.to_ascii_uppercase());
        assert_eq!(uppercase.parse::<SessionCredential>().unwrap(), credential);
    }

    #[test]
    fn malformed_credentials_are_rejected_without_echoing_the_secret() {
        let session = SessionId::new();
        let cases = vec![
            "missing-dot".to_owned(),
            "bad-session.0000000000000000000000000000000000000000000000000000000000000000"
                .to_owned(),
            format!("{session}.{}", "0".repeat(62)),
            format!("{session}.{}", "z".repeat(64)),
        ];

        for value in &cases {
            let error = value.parse::<SessionCredential>().unwrap_err();
            assert!(!error.to_string().contains(value));
            assert!(!error.to_string().contains(&"z".repeat(64)));
        }
    }

    #[test]
    fn debug_shows_session_and_redacts_secret() {
        let credential = SessionCredential::new(SessionId::new(), SECRET);
        let debug = format!("{credential:?}");
        assert!(debug.contains(&credential.session().to_string()));
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains(&data_encoding::HEXLOWER.encode(&SECRET)));
    }

    #[test]
    pub(crate) fn same_dir_matches_identical_and_missing_paths_and_rejects_distinct() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        assert!(same_dir(dir_a.path(), dir_a.path()));
        assert!(!same_dir(dir_a.path(), dir_b.path()));

        let missing_a = dir_a.path().join("absent");
        let missing_b = dir_b.path().join("absent");
        assert!(same_dir(&missing_a, &missing_a));
        assert!(!same_dir(&missing_a, &missing_b));
        assert!(!same_dir(dir_a.path(), &missing_a));

        #[cfg(windows)]
        {
            let raw = crate::file_uri::strip_verbatim(&dir_a.path().to_string_lossy());
            let alt = raw.to_ascii_uppercase().replace('\\', "/");
            assert!(same_dir(dir_a.path(), std::path::Path::new(&alt)));

            let junc = dir_b.path().join("redirect");
            crate::win_fs::tests::create_ntfs_junction(&junc, dir_a.path()).unwrap();
            if crate::win_fs::tests::junction_follow_blocked_by_redirection_trust(&junc) {
                assert!(!same_dir(dir_a.path(), &junc));
            } else {
                assert!(same_dir(dir_a.path(), &junc));
            }
            std::fs::remove_dir(&junc).unwrap();

            let miss_alt = crate::file_uri::strip_verbatim(&missing_a.to_string_lossy())
                .to_ascii_uppercase()
                .replace('\\', "/");
            assert!(same_dir(&missing_a, std::path::Path::new(&miss_alt)));

            let file_a = dir_a.path().join("entry.txt");
            let file_b = dir_b.path().join("entry.txt");
            std::fs::write(&file_a, b"a").unwrap();
            std::fs::write(&file_b, b"b").unwrap();
            let file_a_alt = crate::file_uri::strip_verbatim(&file_a.to_string_lossy())
                .to_ascii_uppercase()
                .replace('\\', "/");
            assert!(same_dir(&file_a, std::path::Path::new(&file_a_alt)));
            assert!(!same_dir(&file_a, &file_b));
        }
    }

    #[cfg(windows)]
    #[test]
    pub(crate) fn same_dir_windows_falls_back_on_identity_errors() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let raw = crate::file_uri::strip_verbatim(&dir_a.path().to_string_lossy());
        let alt = raw.to_ascii_uppercase().replace('\\', "/");
        let junc = dir_b.path().join("redirect");
        crate::win_fs::tests::create_ntfs_junction(&junc, dir_a.path()).unwrap();

        for kind in [
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::Unsupported,
        ] {
            let fail = |_: &std::path::Path| Err(std::io::Error::from(kind));
            assert!(same_windows_existing_with(
                dir_a.path(),
                std::path::Path::new(&alt),
                fail
            ));
            if crate::win_fs::tests::junction_follow_blocked_by_redirection_trust(&junc) {
                assert!(!same_windows_existing_with(dir_a.path(), &junc, fail));
            } else {
                assert!(same_windows_existing_with(dir_a.path(), &junc, fail));
            }
            assert!(!same_windows_existing_with(
                dir_a.path(),
                dir_b.path(),
                fail
            ));
        }

        assert!(same_windows_canonical_paths(
            std::path::Path::new(r"\\?\C:\Root\Foo"),
            std::path::Path::new(r"\\?\C:\Root\Foo")
        ));
        assert!(!same_windows_canonical_paths(
            std::path::Path::new(r"\\?\C:\Root\Foo"),
            std::path::Path::new(r"\\?\C:\Root\foo")
        ));
        let miss_a = dir_a.path().join("MissingCase");
        let miss_b = dir_a.path().join("missingcase");
        assert!(same_windows_normalized_absolute_path(&miss_a, &miss_b));

        std::fs::remove_dir(&junc).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn same_windows_lookup_fallback_matches_equal_absolute_paths() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let denied =
            |_: &std::path::Path| Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert!(same_windows_lookup_fallback_with(
            dir_a.path(),
            dir_a.path(),
            denied
        ));
        assert!(!same_windows_lookup_fallback_with(
            dir_a.path(),
            dir_b.path(),
            denied
        ));
        assert!(same_windows_lookup_fallback_with(
            std::path::Path::new(r"C:\Temp\Dir"),
            std::path::Path::new(r"c:\temp\dir"),
            denied
        ));
        assert!(same_windows_lookup_fallback_with(
            std::path::Path::new(r"\\?\C:\Temp\Dir\"),
            std::path::Path::new("c:/temp/dir/"),
            denied
        ));
    }

    #[cfg(windows)]
    #[test]
    fn same_dir_checked_stops_inside_production_walk() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        let root = tempfile::tempdir().unwrap();
        let p = root.path().join("a").join("b");
        std::fs::create_dir_all(&p).unwrap();
        let (cn, ek) = (AtomicUsize::new(0), std::io::ErrorKind::Interrupted);
        let ok = || cn.fetch_add(1, Relaxed) == 0;
        let ck = || ok().then_some(()).ok_or_else(|| ek.into());
        let cerr = crate::win_fs::canonicalize_checked(&p, &ck).unwrap_err();
        assert!(cerr.kind() == ek && cn.load(Relaxed) == 2);
        let run = |lim| {
            let (n, f) = (AtomicUsize::new(0), same_dir_checked_with);
            let s = || n.fetch_add(1, Relaxed) >= lim;
            (f(&p, &p, &s, None, None, None), n.load(Relaxed))
        };
        let ((ok, total), (mid, used)) = (run(usize::MAX), run(5));
        assert!(ok == Some(true) && total >= 34 && mid.is_none() && used <= 7);
    }

    #[cfg(windows)]
    #[test]
    fn same_dir_checked_normalizes_each_input_at_most_once() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let a = std::path::PathBuf::from(crate::win_fs::strip_verbatim(
            &dir_a.path().to_string_lossy(),
        ));
        let b = std::path::PathBuf::from(crate::win_fs::strip_verbatim(
            &dir_b.path().to_string_lossy(),
        ));
        let never = || false;

        crate::win_fs::reset_full_path_call_count();
        assert_eq!(
            same_dir_checked_with(&a, &b, &never, None, None, None),
            Some(false)
        );
        assert_eq!(crate::win_fs::full_path_call_count(), 2);

        let no_id = |_: &std::path::Path| Some(None);
        crate::win_fs::reset_full_path_call_count();
        assert_eq!(
            same_dir_checked_with(&a, &a, &never, None, Some(&no_id), None),
            Some(true)
        );
        assert_eq!(crate::win_fs::full_path_call_count(), 2);

        let miss_a = a.join("missing");
        let miss_b = b.join("missing");
        crate::win_fs::reset_full_path_call_count();
        assert_eq!(
            same_dir_checked_with(&miss_a, &miss_b, &never, None, None, None),
            Some(false)
        );
        assert_eq!(crate::win_fs::full_path_call_count(), 2);
        assert_eq!(
            same_dir_checked_with(&miss_a, &miss_a, &never, None, None, None),
            Some(true)
        );

        let bad = std::path::Path::new(" ");
        crate::win_fs::reset_full_path_call_count();
        crate::win_fs::reset_native_open_count();
        assert_eq!(
            same_dir_checked_with(bad, bad, &never, None, None, None),
            Some(false)
        );
        assert_eq!(crate::win_fs::full_path_call_count(), 2);
        assert_eq!(crate::win_fs::native_open_count(), 0);

        let verb_a = dir_a.path().canonicalize().unwrap();
        crate::win_fs::reset_full_path_call_count();
        assert_eq!(
            same_dir_checked_with(&verb_a, &verb_a, &never, None, None, None),
            Some(true)
        );
        assert_eq!(crate::win_fs::full_path_call_count(), 0);
    }
}
