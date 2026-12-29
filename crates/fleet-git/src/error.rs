//! The crate error type and credential redaction for error text.

use std::io;
use std::path::PathBuf;
use std::time::Duration;

use thiserror::Error;

use crate::parse::ParseError;

/// Longest stderr excerpt kept in a [`GitError::Failed`].
pub const STDERR_EXCERPT_MAX: usize = 4096;

/// Longest argv rendering kept in an error.
const ARGV_MAX: usize = 512;

/// Everything that can go wrong driving git.
#[derive(Debug, Error)]
pub enum GitError {
    /// The git binary could not be started.
    #[error("failed to spawn `{argv}`: {source}")]
    Spawn {
        /// Redacted argv.
        argv: String,
        /// OS error.
        #[source]
        source: io::Error,
    },
    /// Git ran and exited unsuccessfully (or was killed by a signal).
    #[error("`{argv}` failed (exit {}): {stderr}", code.map_or_else(|| "signal".to_owned(), |c| c.to_string()))]
    Failed {
        /// Redacted argv.
        argv: String,
        /// Exit code; `None` when terminated by a signal.
        code: Option<i32>,
        /// Last [`STDERR_EXCERPT_MAX`] bytes of stderr, credentials redacted.
        stderr: String,
    },
    /// Git exceeded its per-call timeout and was killed.
    #[error("`{argv}` timed out after {timeout:?}")]
    Timeout {
        /// Redacted argv.
        argv: String,
        /// The limit that expired.
        timeout: Duration,
    },
    /// Git wrote more to stdout than the effective per-call or runner cap.
    #[error("`{argv}` produced more than {limit} bytes of output")]
    OutputTooLarge {
        /// Redacted argv.
        argv: String,
        /// The cap in bytes.
        limit: usize,
    },
    /// Reading git's pipes or waiting on it failed.
    #[error("i/o error while running `{argv}`: {source}")]
    Pipe {
        /// Redacted argv.
        argv: String,
        /// OS error.
        #[source]
        source: io::Error,
    },
    /// Git's output did not have the expected shape.
    #[error("unparseable git output: {0}")]
    Parse(#[from] ParseError),
    /// A filesystem operation around git failed.
    #[error("{context}: {source}")]
    Io {
        /// What was being attempted.
        context: String,
        /// OS error.
        #[source]
        source: io::Error,
    },
    /// The target path already exists; fleet never adopts or overwrites it.
    #[error("path already exists: {}", .0.display())]
    PathExists(PathBuf),
    /// The path or branch belongs to a missing checkout that has to stay.
    #[error("{} is missing, but Git still uses it: {why}. Nothing was changed", .path.display())]
    MissingCheckout {
        mirror: PathBuf,
        path: PathBuf,
        why: &'static str,
    },
    #[error("{0}")]
    RemovalRefused(String),
    /// A caller-supplied argument was unusable (relative path, empty name...).
    #[error("invalid argument: {0}")]
    InvalidInput(String),
    /// `worktree add -b` found the branch already present.
    #[error("branch already exists: {0}")]
    BranchExists(String),
    /// The branch is already checked out in another worktree.
    #[error("branch is already checked out in another worktree: {0}")]
    BranchInUse(String),
    /// The base ref or branch does not resolve to a commit.
    #[error("unknown ref: {0}")]
    BadRef(String),
    /// A filesystem watcher could not be started.
    #[error("watcher error: {0}")]
    Watch(String),
}

impl GitError {
    /// Wraps an I/O error with context.
    pub(crate) fn io(context: impl Into<String>, source: io::Error) -> Self {
        Self::Io {
            context: context.into(),
            source,
        }
    }

    /// Exit code of a failed git process, when there was one.
    #[must_use]
    pub const fn exit_code(&self) -> Option<i32> {
        match self {
            Self::Failed { code, .. } => *code,
            _ => None,
        }
    }

    /// Whether this error is a timeout.
    #[must_use]
    pub const fn is_timeout(&self) -> bool {
        matches!(self, Self::Timeout { .. })
    }

    /// The (redacted, truncated) stderr of a failed process.
    #[must_use]
    pub fn stderr(&self) -> Option<&str> {
        match self {
            Self::Failed { stderr, .. } => Some(stderr),
            _ => None,
        }
    }
}

/// Hides what can hold a key in every `scheme://...` address in `text`: the
/// user info, the query and the fragment. An address ends at white space;
/// closing punctuation after it stays.
/// shortcut: a key in the path, after white space or in an address without
/// `://` stays; hide the whole address when a host that does this is in use.
#[must_use]
pub fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for word in text.split_inclusive(char::is_whitespace) {
        let from = word.find("://").map_or(word.len(), |at| at + 3);
        let address = &word[from..];
        let authority = authority(address);
        // `user:pa/ss@host`: no port, so a password that was not encoded.
        let password = !authority.contains('@')
            && !authority.starts_with('[')
            && authority
                .split_once(':')
                .is_some_and(|(_, port)| port.contains(|c: char| !c.is_ascii_digit()));
        let cut = match address.find(['?', '#']) {
            _ if password => from,
            Some(at) => from + at + 1,
            None => word.len(),
        };
        let (shown, hidden) = word.split_at(cut);
        hide_user_info(shown, &mut out);
        let key = hidden.trim_end_matches(closes);
        out.push_str(if key.is_empty() { "" } else { "***" });
        out.push_str(&hidden[key.len()..]);
    }
    out
}

fn closes(c: char) -> bool {
    c.is_whitespace() || "'\"`:,.;)/".contains(c)
}

/// The user info and the host, without closing marks. A password can hold a quote mark.
fn authority(address: &str) -> &str {
    let end = address.find(['/', '?', '#']).unwrap_or(address.len());
    address[..end].trim_end_matches(closes)
}

fn hide_user_info(text: &str, out: &mut String) {
    let mut rest = text;
    while let Some(pos) = rest.find("://") {
        let (head, tail) = rest.split_at(pos + 3);
        out.push_str(head);
        let (authority, after) = tail.split_at(authority(tail).len());
        match authority.rfind('@') {
            Some(at) => {
                out.push_str("***@");
                out.push_str(&authority[at + 1..]);
            }
            None => out.push_str(authority),
        }
        rest = after;
    }
    out.push_str(rest);
}

/// Renders argv for error text: lossy UTF-8, credentials redacted, capped.
pub(crate) fn render_argv<I, S>(args: I) -> String
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    let mut out = String::from("git");
    for arg in args {
        let arg = arg.as_ref().to_string_lossy();
        out.push(' ');
        let lower = arg.to_ascii_lowercase();
        if lower.contains("extraheader") || lower.contains("authorization") {
            out.push_str("<redacted>");
        } else {
            out.push_str(&redact(&arg));
        }
        if out.len() >= ARGV_MAX {
            truncate_to_boundary(&mut out, ARGV_MAX);
            out.push_str("...");
            break;
        }
    }
    out
}

/// Last [`STDERR_EXCERPT_MAX`] bytes of `stderr`, lossily decoded and redacted.
const TRUNC_MARK: &str = "[...]";

pub(crate) fn stderr_excerpt(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let text = redact(text.trim_end());
    if text.len() <= STDERR_EXCERPT_MAX {
        return text;
    }
    let mut start = text.len() - (STDERR_EXCERPT_MAX - TRUNC_MARK.len());
    while !text.is_char_boundary(start) {
        start += 1;
    }
    let mut out = String::with_capacity(STDERR_EXCERPT_MAX);
    out.push_str(TRUNC_MARK);
    out.push_str(&text[start..]);
    out
}

fn truncate_to_boundary(s: &mut String, max: usize) {
    let mut cut = max.min(s.len());
    while !s.is_char_boundary(cut) {
        cut -= 1;
    }
    s.truncate(cut);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_userinfo_in_urls() {
        assert_eq!(
            redact("fatal: unable to access 'https://user:s3cret@github.com/o/r.git/'"),
            "fatal: unable to access 'https://***@github.com/o/r.git/'"
        );
        assert_eq!(redact("ssh://git@host/x"), "ssh://***@host/x");
        assert_eq!(redact("https://tok@a.b"), "https://***@a.b");
        assert_eq!(redact("https://host/x@y"), "https://host/x@y");
        assert_eq!(redact("no urls here"), "no urls here");
        assert_eq!(
            redact("a https://u:p@h/1 and http://x:y@z/2"),
            "a https://***@h/1 and http://***@z/2"
        );
    }

    #[test]
    fn redacts_keys_in_every_part_that_can_hold_one() {
        for (text, want) in [
            ("'https://h/r?made-up-key/': why", "'https://h/r?***/': why"),
            ("https://h/r?made-up-key\nwhy", "https://h/r?***\nwhy"),
            ("https://h/r.git#made-up-key", "https://h/r.git#***"),
            ("https://u:p@h/r?a=made@up-key", "https://***@h/r?***"),
            ("'https://h/r?t=it's-made-up-key/'", "'https://h/r?***/'"),
            ("https://u:made/up-key@h/r", "https://***"),
            ("https://u:made?up-key@h/r", "https://***"),
            ("https://u:made-up-key%40h:1/r", "https://***"),
            ("https://u:it's-a-key@h/r", "https://***@h/r"),
            ("'https://it's\"a-key@h/r'", "'https://***@h/r'"),
            (
                "'https://a','https://u:p@h/r'",
                "'https://a','https://***@h/r'",
            ),
            (
                "https://a,http://u:p@h/r?k y",
                "https://a,http://***@h/r?*** y",
            ),
        ] {
            assert_eq!(redact(text), want);
        }
        for text in [
            "http://h:80, http://h:81: why",
            "see https://h/docs? (or https://h/x#).",
            "http://[::1]:80/r",
        ] {
            assert_eq!(redact(text), text);
        }
    }

    #[test]
    fn argv_hides_credentials_and_headers() {
        let s = render_argv([
            "clone",
            "https://u:p@h/r.git",
            "-c",
            "http.extraHeader=Authorization: Bearer abc",
        ]);
        assert!(!s.contains("abc"), "{s}");
        assert!(!s.contains(":p@"), "{s}");
        assert!(s.starts_with("git clone https://***@h/r.git"));
    }

    #[test]
    fn stderr_is_capped_and_char_safe() {
        let big = "é".repeat(5000);
        let e = stderr_excerpt(big.as_bytes());
        assert!(e.len() <= STDERR_EXCERPT_MAX);
        assert!(e.starts_with("[...]"));
        assert_eq!(stderr_excerpt(b"fatal: boom\n"), "fatal: boom");
    }

    #[test]
    fn argv_is_capped() {
        let long = "x".repeat(2000);
        assert!(render_argv([long.as_str()]).len() < ARGV_MAX + 8);
    }
}
