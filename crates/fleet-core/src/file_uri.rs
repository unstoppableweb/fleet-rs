//! Windows-aware `file://` URI formatting and parsing shared across crates.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

#[must_use]
pub fn strip_verbatim(path: &str) -> String {
    path.get(..8)
        .filter(|p| p.eq_ignore_ascii_case(r"\\?\UNC\"))
        .map_or_else(
            || path.strip_prefix(r"\\?\").unwrap_or(path).to_owned(),
            |_| format!(r"\\{}", &path[8..]),
        )
}
#[must_use]
pub fn is_windows_drive_path(path: &str) -> bool {
    let b = path.as_bytes();
    b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && matches!(b[2], b'\\' | b'/')
}
#[must_use]
pub fn is_windows_unc_path(path: &str) -> bool {
    strip_verbatim(path)
        .strip_prefix(r"\\")
        .and_then(|r| parse_unc(r, true))
        .is_some()
}
#[must_use]
pub fn is_host_secret_file_path(path: &str) -> bool {
    is_secret_file_path_for(path, cfg!(windows))
}
fn bad_ctl(s: &str) -> bool {
    s.bytes().any(|b| b < 0x20 || b == 0x7f)
}
fn is_secret_file_path_for(p: &str, win: bool) -> bool {
    if p.is_empty() || bad_ctl(p) {
        return false;
    }
    if let Some(t) = p
        .strip_prefix("~/")
        .or_else(|| win.then(|| p.strip_prefix(r"~\")).flatten())
    {
        let b = t.as_bytes();
        let drv = b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':';
        return !t.is_empty()
            && !t.starts_with(['/', '\\'])
            && !drv
            && !has_dotdot(t, true)
            && (!win || !has_reserved_win(t));
    }
    if !win {
        return p.starts_with('/');
    }
    let s = p.strip_prefix(r"\\?\").unwrap_or(p);
    is_windows_drive_path(s) && !has_reserved_win(&s[3..])
}
fn has_dotdot(s: &str, win: bool) -> bool {
    s.split(|c| c == '/' || (win && c == '\\'))
        .any(|seg| seg == "..")
}
fn has_reserved_win(tail: &str) -> bool {
    tail.split(['/', '\\'])
        .filter(|s| !s.is_empty() && !matches!(*s, "." | ".."))
        .any(|n| {
            let s = n.split('.').next().unwrap_or("").trim_end_matches(' ');
            if n.ends_with(['.', ' '])
                || ["con", "prn", "aux", "nul", "conin$", "conout$"]
                    .iter()
                    .any(|k| s.eq_ignore_ascii_case(k))
            {
                return true;
            }
            let mut chs = s.get(3..).unwrap_or("").chars();
            let (Some(ch), None) = (chs.next(), chs.next()) else {
                return false;
            };
            let (sup, b) = (
                matches!(ch, '\u{00B9}' | '\u{00B2}' | '\u{00B3}'),
                s.as_bytes(),
            );
            (b[..3].eq_ignore_ascii_case(b"com") && (matches!(ch, '1'..='9') || sup))
                || (b[..3].eq_ignore_ascii_case(b"lpt") && (ch.is_ascii_digit() || sup))
        })
}
fn parse_unc(rest: &str, bs: bool) -> Option<(&str, &str, &str)> {
    if bad_ctl(rest) || (!bs && rest.contains('\\')) {
        return None;
    }
    let sep = |c: char| c == '/' || (bs && c == '\\');
    let (h, a) = rest.split_once(sep)?;
    let (s, t) = a.find(sep).map_or((a, ""), |j| (&a[..j], &a[j..]));
    let h_ok = !h.is_empty()
        && !matches!(h, "." | ".." | "?")
        && !h.contains(':')
        && !h.chars().any(char::is_whitespace);
    (h_ok && !s.is_empty() && !matches!(s, "." | "..") && !has_dotdot(t, true)).then_some((h, s, t))
}
fn unc_win(rest: &str) -> Option<Cow<'_, str>> {
    let (h, s, t) = parse_unc(rest, false)?;
    (!has_reserved_win(t)).then(|| Cow::Owned(format!(r"\\{h}\{s}{}", t.replace('/', r"\"))))
}
fn format_uri(path: &str, encode: bool) -> Option<String> {
    if bad_ctl(path) {
        return None;
    }
    let mut url = String::from("file://");
    let (rest, bs) = if path.starts_with('/') {
        (Cow::Borrowed(path), false)
    } else {
        let c = strip_verbatim(path);
        if is_windows_drive_path(&c) {
            if has_dotdot(&c[3..], true) || has_reserved_win(&c[3..]) {
                return None;
            }
            let _ = write!(url, "/{}", &c[..2]);
            (Cow::Owned(c[2..].to_owned()), true)
        } else {
            let (h, s, t) = c.strip_prefix(r"\\").and_then(|r| parse_unc(r, true))?;
            if has_reserved_win(t) {
                return None;
            }
            let _ = write!(url, "{h}/");
            (Cow::Owned(format!("{s}{t}")), true)
        }
    };
    if !encode {
        url.push_str(&if bs {
            Cow::Owned(rest.replace('\\', "/"))
        } else {
            rest
        });
        return Some(url);
    }
    for &b in rest.as_bytes() {
        if bs && b == b'\\' {
            url.push('/');
        } else if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/') {
            url.push(char::from(b));
        } else {
            let _ = write!(url, "%{b:02X}");
        }
    }
    Some(url)
}
#[must_use]
pub fn try_path_to_literal_uri(path: &str) -> Option<String> {
    format_uri(path, false)
}
#[must_use]
pub fn path_to_literal_uri(path: &str) -> String {
    format_uri(path, false).unwrap_or_else(|| format!("file://{}", strip_verbatim(path)))
}
#[must_use]
pub fn path_to_encoded_uri(path: &Path) -> Option<String> {
    format_uri(path.to_str()?, true)
}
const HOST_WIN: u8 = if cfg!(windows) { 1 } else { 0 };
fn parse_uri(uri: &str, flags: u8) -> Option<Cow<'_, str>> {
    let (win, ux, pct, rel) = (
        (flags & 1) != 0,
        (flags & 2) != 0,
        (flags & 4) != 0,
        (flags & 8) != 0,
    );
    let (sch, rest) = uri.split_once("://")?;
    if !sch.eq_ignore_ascii_case("file")
        || rest.is_empty()
        || bad_ctl(rest)
        || (!pct && rest.contains('%'))
    {
        return None;
    }
    let local = rest.len() > 10
        && rest
            .get(..10)
            .is_some_and(|p| p.eq_ignore_ascii_case("localhost/"));
    let rest = if local { &rest[9..] } else { rest };
    if rest.starts_with('/') {
        if win && let Some(unc_rest) = rest.strip_prefix("//") {
            return (!local).then(|| unc_win(unc_rest)).flatten();
        }
        if win
            && let Some(a) = rest.strip_prefix('/')
            && is_windows_drive_path(a)
        {
            return (!has_dotdot(&a[3..], true) && !has_reserved_win(&a[3..]))
                .then(|| Cow::Owned(a.replace('/', r"\")));
        }
        return (!win || ux).then(|| (!has_dotdot(rest, win)).then_some(Cow::Borrowed(rest)))?;
    }
    if win {
        unc_win(rest)
    } else {
        rel.then_some(Cow::Borrowed(rest))
    }
}
#[must_use]
pub fn strip_literal_uri(uri: &str) -> Option<Cow<'_, str>> {
    parse_uri(uri, HOST_WIN | 6)
}
#[must_use]
pub fn parse_literal_reference(uri: &str) -> Option<Cow<'_, str>> {
    parse_uri(uri, HOST_WIN | 6 | if cfg!(windows) { 0 } else { 8 })
}
#[must_use]
pub fn parse_local_file_uri(uri: &str) -> Option<Cow<'_, str>> {
    parse_uri(uri, HOST_WIN | 4)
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
        let (up, wp, p) = (6u8, 7u8, parse_uri);
        for (u, f, e) in [
            ("file:///tmp/a b", up, Some("/tmp/a b")),
            ("FILE://LOCALHOST/tmp/a", 0, Some("/tmp/a")),
            ("file:///C:/a", up, Some("/C:/a")),
            ("file://s/sh/a", up, None),
            ("file:////s/sh/a", wp, Some(r"\\s\sh\a")),
        ] {
            assert_eq!(p(u, f).as_deref(), e, "{u}");
        }
        assert_eq!(path_to_literal_uri("/tmp/a b"), "file:///tmp/a b");
        for r in r"C:\a\b=file:///C:/a/b=C:\a\b|\\?\C:\a\b=file:///C:/a/b=C:\a\b|\\s\sh\d=file://s/sh/d=\\s\sh\d|\\?\UNC\s\sh\d=file://s/sh/d=\\s\sh\d|\\s\sh=file://s/sh=\\s\sh".split('|') {
            let v: Vec<_> = r.split('=').collect();
            assert_eq!((try_path_to_literal_uri(v[0]).as_deref(), p(v[1], wp).as_deref()), (Some(v[1]), Some(v[2])));
        }
        for r in r"file:///C:/r=C:\r|FILE:///C:/r=C:\r|file://localhost/C:/r=C:\r|FILE://LOCALHOST/C:/a/b=C:\a\b|file://h/s/r=\\h\s\r".split('|') {
            let (u, e) = r.split_once('=').unwrap();
            assert!(p(u, 1).as_deref() == Some(e) && p(u, wp).as_deref() == Some(e));
        }
        for b in "https://x/a|file://|file://s|file://s/|file://s//a|file://s/sh/../x|file:///C:/a/../x|file://C:/a|file://localhost/C:/a/../x|file://localhost//s/sh|file:////./pipe/x|file:////?/C:/a|file:////s/|file://///s/sh|file:///C:/CON|file:///C:/NUL.txt|file:///C:/aux |file://s/sh/CON".split('|') {
            assert_eq!(p(b, wp), None, "{b}");
        }
        for b in "file:///C:/a%20b|file:///tmp/r|file://localhost/tmp/r|file://localhost/s|file:///tmp/a/../b".split('|') {
            assert_eq!(p(b, 1), None, "{b}");
        }
        for b in
            r"\\s|\\s\|\\\sh|\\s\sh\..\x|C:\a\..\x|\\.\pipe\x|C:\CON|C:\NUL.txt|C:\aux ".split('|')
        {
            assert!(
                try_path_to_literal_uri(b).is_none() && path_to_encoded_uri(Path::new(b)).is_none()
            );
        }
        for r in r"/tmp/a b#c=file:///tmp/a%20b%23c|/tmp/a\b=file:///tmp/a%5Cb|C:\a b\c#d=file:///C:/a%20b/c%23d|\\?\UNC\s\a b\c d=file://s/a%20b/c%20d".split('|') {
            let (src, e) = r.split_once('=').unwrap();
            assert_eq!(path_to_encoded_uri(Path::new(src)).as_deref(), Some(e));
        }
        for r in r"/etc/k,1,0|~/sub/tok,1,1|~\sub\tok,0,1|C:\a\k,0,1|C:/a/k,0,1|\\?\C:\a\k,0,1|~/,0,0|~\,0,0|~/../x,0,0|~\..\x,0,0|~/C:\x,0,0|~//x,0,0|~\a\..\b,0,0|C:\a\..\b,0,1|/a/../b,1,0|C:rel,0,0|rel/k,0,0".split('|') {
            let v: Vec<_> = r.split(',').collect();
            let got = (is_secret_file_path_for(v[0], false), is_secret_file_path_for(v[0], true));
            assert_eq!(got, (v[1] == "1", v[2] == "1"), "{}", v[0]);
        }
    }
}
