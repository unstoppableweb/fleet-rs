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
    } else if let Some(rest) = path.strip_prefix(r"\\?\") {
        rest.to_owned()
    } else {
        path.to_owned()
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
    if p.is_empty() || p.contains('\0') {
        return false;
    }
    if win {
        p.starts_with("~/")
            || p.starts_with(r"~\")
            || is_windows_drive_path(p)
            || p.strip_prefix(r"\\?\").is_some_and(is_windows_drive_path)
    } else {
        p.starts_with('/') || p.starts_with("~/")
    }
}

fn bad_chars(s: &str) -> bool {
    s.bytes().any(|b| b < 0x20 || b == 0x7f)
}

fn has_dotdot(s: &str) -> bool {
    s.split(['/', '\\']).any(|seg| seg == "..")
}

fn parse_unc(rest: &str, allow_bs: bool) -> Option<(&str, &str, &str)> {
    if bad_chars(rest) || (!allow_bs && rest.contains('\\')) {
        return None;
    }
    let sep = |c: char| c == '/' || (allow_bs && c == '\\');
    let i = rest.find(sep)?;
    let (h, after) = (&rest[..i], &rest[i + 1..]);
    let (s, t) = after
        .find(sep)
        .map_or((after, ""), |j| (&after[..j], &after[j..]));
    let bad_h = h.is_empty()
        || matches!(h, "." | ".." | "?")
        || h.contains(':')
        || h.chars().any(|c| c.is_whitespace() || c.is_control());
    let bad_s = s.is_empty() || matches!(s, "." | "..") || s.chars().any(char::is_control);
    (!bad_h && !bad_s && !has_dotdot(t)).then_some((h, s, t))
}

/// Validates and formats an absolute path as a literal `file://` URI.
#[must_use]
pub fn try_path_to_literal_uri(path: &str) -> Option<String> {
    if bad_chars(path) {
        return None;
    }
    if path.starts_with('/') {
        return Some(format!("file://{path}"));
    }
    let c = strip_verbatim(path);
    if is_windows_drive_path(&c) {
        return (!has_dotdot(&c[3..])).then(|| format!("file:///{}", c.replace('\\', "/")));
    }
    let (h, s, t) = c.strip_prefix(r"\\").and_then(|r| parse_unc(r, true))?;
    Some(format!("file://{h}/{s}{}", t.replace('\\', "/")))
}

/// Formats an absolute path as a literal (non-percent-encoded) `file://` URI.
#[must_use]
pub fn path_to_literal_uri(path: &str) -> String {
    try_path_to_literal_uri(path).unwrap_or_else(|| format!("file://{}", strip_verbatim(path)))
}

/// Formats an absolute path as a percent-encoded RFC 8089 `file://` URI.
#[must_use]
pub fn path_to_encoded_uri(path: &Path) -> Option<String> {
    let text = path.to_str()?;
    if bad_chars(text) {
        return None;
    }
    let mut url = String::from("file://");
    if text.starts_with('/') {
        encode_bytes(&mut url, text.as_bytes(), false);
        return Some(url);
    }
    let c = strip_verbatim(text);
    if is_windows_drive_path(&c) {
        if has_dotdot(&c[3..]) {
            return None;
        }
        url.push('/');
        url.push_str(&c[..2]);
        encode_bytes(&mut url, &c.as_bytes()[2..], true);
        return Some(url);
    }
    let (h, s, t) = c.strip_prefix(r"\\").and_then(|r| parse_unc(r, true))?;
    url.push_str(h);
    url.push('/');
    encode_bytes(&mut url, s.as_bytes(), true);
    encode_bytes(&mut url, t.as_bytes(), true);
    Some(url)
}

fn encode_bytes(url: &mut String, bytes: &[u8], bs: bool) {
    for &b in bytes {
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
}

fn parse_file_rest(rest: &str, win: bool, allow_unix_on_win: bool) -> Option<Cow<'_, str>> {
    if rest.is_empty() || bad_chars(rest) {
        return None;
    }
    if rest.starts_with('/') {
        if win
            && let Some(a) = rest.strip_prefix('/')
            && is_windows_drive_path(a)
        {
            return (!has_dotdot(&a[3..])).then(|| Cow::Owned(a.replace('/', r"\")));
        }
        return (!win || allow_unix_on_win).then_some(Cow::Borrowed(rest));
    }
    let (h, s, t) = win.then(|| parse_unc(rest, false))??;
    Some(Cow::Owned(format!(r"\\{h}\{s}{}", t.replace('/', r"\"))))
}

/// Extracts the host-native path from a literal `file://` URI.
#[must_use]
pub fn strip_literal_uri(uri: &str) -> Option<Cow<'_, str>> {
    parse_file_rest(uri.strip_prefix("file://")?, cfg!(windows), true)
}

/// Parses an unencoded local `file://` URL into a host-native absolute [`PathBuf`].
#[must_use]
pub fn parse_unencoded_local_file_url(url: &str) -> Option<PathBuf> {
    parse_unencoded_local_file_url_for(url, cfg!(windows))
}

fn parse_unencoded_local_file_url_for(url: &str, win: bool) -> Option<PathBuf> {
    let (scheme, rest) = url.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("file") || rest.contains('%') {
        return None;
    }
    parse_file_rest(rest, win, false).map(|p| PathBuf::from(p.as_ref()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strip(u: &str, w: bool) -> Option<Cow<'_, str>> {
        parse_file_rest(u.strip_prefix("file://")?, w, true)
    }

    #[test]
    fn literal_encoded_and_host_aware_uris() {
        assert_eq!(path_to_literal_uri("/tmp/a b"), "file:///tmp/a b");
        assert_eq!(strip("file:///tmp/a b", false).as_deref(), Some("/tmp/a b"));
        assert_eq!(strip("file:///C:/a", false).as_deref(), Some("/C:/a"));
        assert_eq!(strip("file://s/sh/a", false), None);

        let rt = |n: &str, u: &str, b: &str| {
            assert_eq!(try_path_to_literal_uri(n).as_deref(), Some(u));
            assert_eq!(strip(u, true).as_deref(), Some(b));
        };
        rt(r"C:\a\b.md", "file:///C:/a/b.md", r"C:\a\b.md");
        rt(r"\\?\C:\a\b.md", "file:///C:/a/b.md", r"C:\a\b.md");
        rt(r"\\s\sh\d\f", "file://s/sh/d/f", r"\\s\sh\d\f");
        rt(r"\\?\UNC\s\sh\d\f", "file://s/sh/d/f", r"\\s\sh\d\f");
        rt(r"\\s\sh", "file://s/sh", r"\\s\sh");

        let bad_u = "https://x/a|file://|file://s|file://s/|file://s//a|file://s/sh/../x|file:///C:/a/../x|file://C:/a";
        for bad in bad_u.split('|') {
            assert_eq!(strip(bad, true), None, "{bad}");
        }
        for bad in r"\\s|\\s\|\\\sh|\\s\sh\..\x|C:\a\..\x|\\.\pipe\x".split('|') {
            assert!(try_path_to_literal_uri(bad).is_none());
            assert!(path_to_encoded_uri(Path::new(bad)).is_none());
        }
        for (p, e) in [
            ("/tmp/a b#c", "file:///tmp/a%20b%23c"),
            (r"/tmp/a\b", "file:///tmp/a%5Cb"),
            (r"C:\a b\c#d", "file:///C:/a%20b/c%23d"),
            (r"\\?\UNC\s\a b\c d", "file://s/a%20b/c%20d"),
        ] {
            assert_eq!(path_to_encoded_uri(Path::new(p)).as_deref(), Some(e));
        }
        for (u, w, e) in [
            ("file:///tmp/r", false, Some("/tmp/r")),
            ("file:///C:/r", false, Some("/C:/r")),
            ("file://s/sh/r", false, None),
            ("FILE:///C:/r", true, Some(r"C:\r")),
            ("file://s/sh/r", true, Some(r"\\s\sh\r")),
        ] {
            assert_eq!(
                parse_unencoded_local_file_url_for(u, w),
                e.map(PathBuf::from)
            );
        }
        for bad in "file:///tmp/a%20b|file://s|file://s/|file://s/sh/../x|file:///tmp/r|https://x/r"
            .split('|')
        {
            assert_eq!(parse_unencoded_local_file_url_for(bad, true), None);
        }
        for (p, u, w) in [
            ("/etc/k", true, false),
            ("~/k", true, true),
            (r"~\k", false, true),
            (r"C:\a\k", false, true),
            ("C:/a/k", false, true),
            (r"\\?\C:\a\k", false, true),
            ("C:rel", false, false),
            ("rel/k", false, false),
        ] {
            assert_eq!(
                (
                    is_secret_file_path_for(p, false),
                    is_secret_file_path_for(p, true)
                ),
                (u, w)
            );
        }
    }
}
