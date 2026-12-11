//! Windows-aware `file://` URI formatting and parsing shared across crates.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

/// Strips a Windows verbatim prefix (`\\?\` or `\\?\UNC\`).
#[must_use]
pub fn strip_verbatim(path: &str) -> String {
    if path
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case(r"\\?\UNC\"))
    {
        format!(r"\\{}", &path[8..])
    } else {
        path.strip_prefix(r"\\?\").unwrap_or(path).to_owned()
    }
}
/// Whether `path` starts with a Windows drive prefix (`C:\...` or `C:/...`).
#[must_use]
pub fn is_windows_drive_path(path: &str) -> bool {
    let b = path.as_bytes();
    b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && matches!(b[2], b'\\' | b'/')
}
/// Whether `path` (ordinary or verbatim) is a valid Windows UNC path.
#[must_use]
pub fn is_windows_unc_path(path: &str) -> bool {
    strip_verbatim(path)
        .strip_prefix(r"\\")
        .and_then(|r| parse_unc(r, true))
        .is_some()
}
/// Whether `path` is a valid host-native `file:` secret path for this OS.
#[must_use]
pub fn is_host_secret_file_path(path: &str) -> bool {
    is_secret_file_path_for(path, cfg!(windows))
}
fn is_secret_file_path_for(p: &str, win: bool) -> bool {
    if p.is_empty() || p.contains('\0') || bad_chars(p) {
        return false;
    }
    let home = p
        .strip_prefix("~/")
        .or_else(|| win.then(|| p.strip_prefix(r"~\")).flatten());
    if let Some(t) = home {
        let drv = t.len() >= 2 && t.as_bytes()[0].is_ascii_alphabetic() && t.as_bytes()[1] == b':';
        return !t.is_empty() && !t.starts_with(['/', '\\']) && !drv && !has_dotdot(t, true);
    }
    if win {
        let abs = p.strip_prefix(r"\\?\").unwrap_or(p);
        is_windows_drive_path(abs) && !has_dotdot(&abs[3..], true)
    } else {
        p.starts_with('/') && !has_dotdot(p, false)
    }
}
fn bad_chars(s: &str) -> bool {
    s.bytes().any(|b| b < 0x20 || b == 0x7f)
}
fn has_dotdot(s: &str, win: bool) -> bool {
    s.split(|c| c == '/' || (win && c == '\\'))
        .any(|seg| seg == "..")
}
fn parse_unc(rest: &str, bs: bool) -> Option<(&str, &str, &str)> {
    if bad_chars(rest) || (!bs && rest.contains('\\')) {
        return None;
    }
    let sep = |c: char| c == '/' || (bs && c == '\\');
    let (h, after) = rest.split_once(sep)?;
    let (s, t) = after
        .find(sep)
        .map_or((after, ""), |j| (&after[..j], &after[j..]));
    let bad = h.is_empty()
        || matches!(h, "." | ".." | "?")
        || h.contains(':')
        || h.chars().any(char::is_whitespace);
    (!bad && !s.is_empty() && !matches!(s, "." | "..") && !has_dotdot(t, true)).then_some((h, s, t))
}
fn format_uri(path: &str, encode: bool) -> Option<String> {
    if bad_chars(path) {
        return None;
    }
    let mut url = String::from("file://");
    let (rest, bs) = if path.starts_with('/') {
        (Cow::Borrowed(path), false)
    } else {
        let c = strip_verbatim(path);
        if is_windows_drive_path(&c) {
            if has_dotdot(&c[3..], true) {
                return None;
            }
            url.push('/');
            url.push_str(&c[..2]);
            (Cow::Owned(c[2..].to_owned()), true)
        } else {
            let (h, s, t) = c.strip_prefix(r"\\").and_then(|r| parse_unc(r, true))?;
            url.push_str(h);
            url.push('/');
            (Cow::Owned(format!("{s}{t}")), true)
        }
    };
    if !encode {
        if bs {
            url.push_str(&rest.replace('\\', "/"));
        } else {
            url.push_str(&rest);
        }
        return Some(url);
    }
    for &b in rest.as_bytes() {
        match b {
            b'\\' if bs => url.push('/'),
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                url.push(char::from(b));
            }
            other => {
                let _ = write!(url, "%{other:02X}");
            }
        }
    }
    Some(url)
}
/// Validates and formats an absolute path as a literal `file://` URI.
#[must_use]
pub fn try_path_to_literal_uri(path: &str) -> Option<String> {
    format_uri(path, false)
}
/// Formats an absolute path as a literal (non-percent-encoded) `file://` URI.
#[must_use]
pub fn path_to_literal_uri(path: &str) -> String {
    format_uri(path, false).unwrap_or_else(|| format!("file://{}", strip_verbatim(path)))
}
/// Formats an absolute path as a percent-encoded RFC 8089 `file://` URI.
#[must_use]
pub fn path_to_encoded_uri(path: &Path) -> Option<String> {
    format_uri(path.to_str()?, true)
}
const F_WIN: u8 = 1;
const F_UX: u8 = 2;
const F_PCT: u8 = 4;
const F_REL: u8 = 8;
const HOST_WIN: u8 = if cfg!(windows) { F_WIN } else { 0 };
fn parse_uri(uri: &str, flags: u8) -> Option<Cow<'_, str>> {
    let has = |f| (flags & f) != 0;
    let (sch, rest) = uri.split_once("://")?;
    if !sch.eq_ignore_ascii_case("file") || rest.is_empty() || bad_chars(rest) {
        return None;
    }
    if !has(F_PCT) && rest.contains('%') {
        return None;
    }
    let rest = if rest
        .get(..10)
        .is_some_and(|p| p.eq_ignore_ascii_case("localhost/"))
        && rest.len() > 10
    {
        &rest[9..]
    } else {
        rest
    };
    let win = has(F_WIN);
    if rest.starts_with('/') {
        if win
            && let Some(a) = rest.strip_prefix('/')
            && is_windows_drive_path(a)
        {
            return (!has_dotdot(&a[3..], true)).then(|| Cow::Owned(a.replace('/', r"\")));
        }
        return (!win || has(F_UX))
            .then(|| (!has_dotdot(rest, win)).then_some(Cow::Borrowed(rest)))?;
    }
    if win {
        let (h, s, t) = parse_unc(rest, false)?;
        return Some(Cow::Owned(format!(r"\\{h}\{s}{}", t.replace('/', r"\"))));
    }
    has(F_REL).then_some(Cow::Borrowed(rest))
}
#[must_use]
pub fn strip_literal_uri(uri: &str) -> Option<Cow<'_, str>> {
    parse_uri(uri, HOST_WIN | F_UX | F_PCT)
}
#[must_use]
pub fn parse_literal_reference(uri: &str) -> Option<Cow<'_, str>> {
    parse_uri(
        uri,
        HOST_WIN | F_UX | F_PCT | if cfg!(windows) { 0 } else { F_REL },
    )
}
#[must_use]
pub fn parse_local_file_uri(uri: &str) -> Option<Cow<'_, str>> {
    parse_uri(uri, HOST_WIN | F_PCT)
}
#[must_use]
pub fn parse_unencoded_local_file_url(url: &str) -> Option<PathBuf> {
    parse_uri(url, HOST_WIN).map(|p| PathBuf::from(p.as_ref()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_home_boundary_and_uri_contract() {
        let (up, wp) = (F_UX | F_PCT, F_WIN | F_UX | F_PCT);
        assert_eq!(path_to_literal_uri("/tmp/a b"), "file:///tmp/a b");
        assert_eq!(
            parse_uri("file:///tmp/a b", up).as_deref(),
            Some("/tmp/a b")
        );
        assert_eq!(
            parse_uri("FILE://LOCALHOST/tmp/a", 0).as_deref(),
            Some("/tmp/a")
        );
        assert_eq!(parse_uri("file:///C:/a", up).as_deref(), Some("/C:/a"));
        assert_eq!(parse_uri("file://s/sh/a", up), None);
        for r in r"C:\a\b.md=file:///C:/a/b.md=C:\a\b.md|\\?\C:\a\b.md=file:///C:/a/b.md=C:\a\b.md|\\s\sh\d\f=file://s/sh/d/f=\\s\sh\d\f|\\?\UNC\s\sh\d\f=file://s/sh/d/f=\\s\sh\d\f|\\s\sh=file://s/sh=\\s\sh".split('|') {
            let p: Vec<_> = r.split('=').collect();
            assert_eq!(try_path_to_literal_uri(p[0]).as_deref(), Some(p[1]));
            assert_eq!(parse_uri(p[1], wp).as_deref(), Some(p[2]));
        }
        for r in r"file:///C:/r=C:\r|FILE:///C:/r=C:\r|file://localhost/C:/r=C:\r|FILE://LOCALHOST/C:/a/b=C:\a\b|file://host/share/r=\\host\share\r".split('|') {
            let (u, e) = r.split_once('=').unwrap();
            assert_eq!(parse_uri(u, F_WIN).as_deref(), Some(e));
            assert_eq!(parse_uri(u, wp).as_deref(), Some(e));
        }
        for bad in "https://x/a|file://|file://s|file://s/|file://s//a|file://s/sh/../x|file:///C:/a/../x|file://C:/a|file://localhost/C:/a/../x".split('|') {
            assert_eq!(parse_uri(bad, wp), None, "{bad}");
        }
        for bad in "file:///C:/a%20b|file:///tmp/r|file://localhost/tmp/r|file://localhost/s|file:///tmp/a/../b".split('|') {
            assert_eq!(parse_uri(bad, F_WIN), None, "{bad}");
        }
        for bad in r"\\s|\\s\|\\\sh|\\s\sh\..\x|C:\a\..\x|\\.\pipe\x".split('|') {
            let (a, b) = (
                try_path_to_literal_uri(bad),
                path_to_encoded_uri(Path::new(bad)),
            );
            assert!(a.is_none() && b.is_none());
        }
        for r in r"/tmp/a b#c=file:///tmp/a%20b%23c|/tmp/a\b=file:///tmp/a%5Cb|C:\a b\c#d=file:///C:/a%20b/c%23d|\\?\UNC\s\a b\c d=file://s/a%20b/c%20d".split('|') {
            let (p, e) = r.split_once('=').unwrap();
            assert_eq!(path_to_encoded_uri(Path::new(p)).as_deref(), Some(e));
        }
        for r in r"/etc/k,1,0|~/sub/tok,1,1|~\sub\tok,0,1|C:\a\k,0,1|C:/a/k,0,1|\\?\C:\a\k,0,1|~/,0,0|~\,0,0|~/../x,0,0|~\..\x,0,0|~/C:\x,0,0|~//x,0,0|~\a\..\b,0,0|C:\a\..\b,0,0|/a/../b,0,0|C:rel,0,0|rel/k,0,0".split('|') {
            let p: Vec<_> = r.split(',').collect();
            let got = (is_secret_file_path_for(p[0], false), is_secret_file_path_for(p[0], true));
            assert_eq!(got, (p[1] == "1", p[2] == "1"), "{}", p[0]);
        }
    }
}
