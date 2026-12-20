//! Windows-aware `file://` URI formatting and parsing shared across crates.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

/// Removes a leading `\\?\` or `\\?\UNC\` verbatim prefix and writes `\\` for UNC paths.
#[must_use]
pub fn strip_verbatim(path: &str) -> String {
    path.get(..8)
        .filter(|prefix| prefix.eq_ignore_ascii_case(r"\\?\UNC\"))
        .map_or_else(
            || path.strip_prefix(r"\\?\").unwrap_or(path).to_owned(),
            |_| format!(r"\\{}", &path[8..]),
        )
}

/// Returns whether `path` begins with an ASCII drive root such as `C:\` or `C:/`.
#[must_use]
pub fn is_windows_drive_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/')
}

/// Classification of a `file:` reference path on a host platform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecretFilePathClass {
    /// Accepted for new writes and runtime reads on this host.
    HostNative,
    /// Accepted when loading stored entries and resolving local paths on this host.
    StoredLocal,
    /// Accepted when loading stored entries, refused for new writes and runtime reads.
    StoredUnusable,
    /// Refused across write, load, and runtime checks.
    Invalid,
}

/// Classifies `path` for `file:` references on the current host.
#[must_use]
pub fn classify_secret_file_path(path: &str) -> SecretFilePathClass {
    classify_secret_file_path_for(path, cfg!(windows))
}

fn classify_secret_file_path_for(path: &str, windows: bool) -> SecretFilePathClass {
    if !windows {
        return if !path.contains('\0') && (path.starts_with('/') || path.starts_with("~/")) {
            SecretFilePathClass::HostNative
        } else {
            SecretFilePathClass::Invalid
        };
    }
    if is_windows_host_secret_file_path(path) {
        return SecretFilePathClass::HostNative;
    }
    if !path.is_empty() && !has_control_byte(path) {
        if let Some(rest) = path.strip_prefix("//?/")
            && is_windows_drive_path(rest)
            && !has_dotdot(&rest[3..], true)
            && !has_reserved_windows_segment(&rest[3..])
        {
            return SecretFilePathClass::StoredLocal;
        }
        if path.starts_with('/')
            && !path.starts_with("//")
            && !path[1..].starts_with('\\')
            && !has_reserved_windows_segment(&path[1..])
        {
            return SecretFilePathClass::StoredLocal;
        }
    }
    if !path.contains('\0') && (path.starts_with('/') || path.starts_with("~/")) {
        return SecretFilePathClass::StoredUnusable;
    }
    SecretFilePathClass::Invalid
}

/// Returns whether `path` is a valid host-native `file:` reference path.
#[must_use]
pub fn is_host_secret_file_path(path: &str) -> bool {
    matches!(
        classify_secret_file_path(path),
        SecretFilePathClass::HostNative
    )
}

/// Returns whether `path` is resolvable as a local `file:` reference on this host.
#[must_use]
pub fn is_resolvable_secret_file_path(path: &str) -> bool {
    matches!(
        classify_secret_file_path(path),
        SecretFilePathClass::HostNative | SecretFilePathClass::StoredLocal
    )
}

/// Returns whether `path` is loadable from a stored `file:` reference on this host.
#[must_use]
pub fn is_loadable_secret_file_path(path: &str) -> bool {
    !matches!(
        classify_secret_file_path(path),
        SecretFilePathClass::Invalid
    )
}

fn has_control_byte(s: &str) -> bool {
    s.bytes().any(|b| b < 0x20 || b == 0x7f)
}

fn is_windows_host_secret_file_path(path: &str) -> bool {
    if path.is_empty() || has_control_byte(path) {
        return false;
    }
    if let Some(tail) = path.strip_prefix("~/").or_else(|| path.strip_prefix(r"~\")) {
        let bytes = tail.as_bytes();
        let has_drive = bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':';
        return !tail.is_empty()
            && !tail.starts_with(['/', '\\'])
            && !has_drive
            && !has_dotdot(tail, true)
            && !has_reserved_windows_segment(tail);
    }
    let clean = path.strip_prefix(r"\\?\").unwrap_or(path);
    is_windows_drive_path(clean) && !has_reserved_windows_segment(&clean[3..])
}

fn has_dotdot(path: &str, windows: bool) -> bool {
    path.split(|c| c == '/' || (windows && c == '\\'))
        .any(|seg| seg == "..")
}

/// Reports whether a path component is invalid on Windows.
#[must_use]
pub fn is_invalid_windows_component(seg: &str) -> bool {
    seg.is_empty()
        || matches!(seg, "." | "..")
        || seg.bytes().any(|b| b < 0x20 || b"<>:\"/\\|?*".contains(&b))
        || has_reserved_windows_segment(seg)
}

fn has_reserved_windows_segment(tail: &str) -> bool {
    tail.split(['/', '\\'])
        .filter(|seg| !seg.is_empty() && !matches!(*seg, "." | ".."))
        .any(|seg| {
            if seg.ends_with(['.', ' ']) || seg.contains(':') {
                return true;
            }
            let stem = seg.split('.').next().unwrap_or("").trim_end_matches(' ');
            if ["con", "prn", "aux", "nul", "conin$", "conout$"]
                .iter()
                .any(|name| stem.eq_ignore_ascii_case(name))
            {
                return true;
            }
            let mut chars = stem.get(3..).unwrap_or("").chars();
            let (Some(ch), None) = (chars.next(), chars.next()) else {
                return false;
            };
            let sup = matches!(ch, '\u{00B9}' | '\u{00B2}' | '\u{00B3}');
            let head = &stem.as_bytes()[..3];
            (head.eq_ignore_ascii_case(b"com") && (matches!(ch, '1'..='9') || sup))
                || (head.eq_ignore_ascii_case(b"lpt") && (ch.is_ascii_digit() || sup))
        })
}

fn parse_unc(rest: &str, allow_backslash: bool) -> Option<(&str, &str, &str)> {
    if has_control_byte(rest) || (!allow_backslash && rest.contains('\\')) {
        return None;
    }
    let sep = |c: char| c == '/' || (allow_backslash && c == '\\');
    let (host, after_host) = rest.split_once(sep)?;
    let (share, tail) = after_host.find(sep).map_or((after_host, ""), |idx| {
        (&after_host[..idx], &after_host[idx..])
    });
    let host_ok = !host.is_empty()
        && !matches!(host, "." | ".." | "?")
        && !host.eq_ignore_ascii_case("localhost")
        && !host.contains(':')
        && !host.contains(['%', '?', '#'])
        && !host.chars().any(char::is_whitespace);
    (host_ok && !share.is_empty() && !matches!(share, "." | "..") && !has_dotdot(tail, true))
        .then_some((host, share, tail))
}

fn escape_windows_literal(s: &str, out: &mut String) {
    for ch in s.chars() {
        match ch {
            '\\' => out.push('/'),
            '%' => out.push_str("%25"),
            '#' => out.push_str("%23"),
            _ => out.push(ch),
        }
    }
}

fn decode_windows_literal_uri_path(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            match bytes.get(i + 1..i + 3) {
                Some(b"23") => out.push('#'),
                Some(b"25") => out.push('%'),
                _ => return None,
            }
            i += 3;
        } else {
            let Some(ch) = s[i..].chars().next() else {
                break;
            };
            out.push(if ch == '/' { '\\' } else { ch });
            i += ch.len_utf8();
        }
    }
    Some(out)
}

fn unc_to_windows_path(rest: &str) -> Option<Cow<'_, str>> {
    if rest.contains(['?', '#']) {
        return None;
    }
    let (host, share, tail) = parse_unc(rest, false)?;
    if has_reserved_windows_segment(tail) {
        return None;
    }
    let share = decode_windows_literal_uri_path(share)?;
    let tail = decode_windows_literal_uri_path(tail)?;
    Some(Cow::Owned(format!(r"\\{host}\{share}{tail}")))
}

fn format_uri(path: &str, encode: bool) -> Option<String> {
    if has_control_byte(path) {
        return None;
    }
    let mut url = String::from("file://");
    let (rest, convert_bs) = if path.starts_with('/') {
        (Cow::Borrowed(path), false)
    } else {
        let clean = strip_verbatim(path);
        if is_windows_drive_path(&clean) {
            if has_dotdot(&clean[3..], true) || has_reserved_windows_segment(&clean[3..]) {
                return None;
            }
            let _ = write!(url, "/{}", &clean[..2]);
            (Cow::Owned(clean[2..].to_owned()), true)
        } else {
            let (host, share, tail) = clean.strip_prefix(r"\\").and_then(|r| parse_unc(r, true))?;
            if has_reserved_windows_segment(tail) {
                return None;
            }
            let _ = write!(url, "{host}/");
            (Cow::Owned(format!("{share}{tail}")), true)
        }
    };
    if !encode {
        if convert_bs {
            if rest.contains('?') {
                return None;
            }
            escape_windows_literal(&rest, &mut url);
        } else {
            url.push_str(&rest);
        }
        return Some(url);
    }
    for &byte in rest.as_bytes() {
        if convert_bs && byte == b'\\' {
            url.push('/');
        } else if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'/') {
            url.push(char::from(byte));
        } else {
            let _ = write!(url, "%{byte:02X}");
        }
    }
    Some(url)
}

/// Converts a POSIX, Windows drive, or UNC path into an unencoded `file://` URI.
#[must_use]
pub fn try_path_to_literal_uri(path: &str) -> Option<String> {
    format_uri(path, false)
}

/// Formats `path` as a literal `file://` URI, keeping unsupported non-POSIX paths unprefixed.
#[must_use]
pub fn path_to_literal_uri(path: &str) -> String {
    format_uri(path, false).unwrap_or_else(|| {
        if path.starts_with('/') {
            format!("file://{path}")
        } else {
            strip_verbatim(path)
        }
    })
}

/// Converts a UTF-8 POSIX, Windows drive, or UNC path into a percent-encoded `file://` URI.
#[must_use]
pub fn path_to_encoded_uri(path: &Path) -> Option<String> {
    format_uri(path.to_str()?, true)
}

const HOST_WIN: u8 = if cfg!(windows) { 1 } else { 0 };
const ALLOW_UNIX: u8 = 2;
const ALLOW_PERCENT: u8 = 4;
const ALLOW_REL: u8 = 8;

fn parse_uri(uri: &str, flags: u8) -> Option<Cow<'_, str>> {
    let win = (flags & 1) != 0;
    let allow_unix = (flags & ALLOW_UNIX) != 0;
    let allow_percent = (flags & ALLOW_PERCENT) != 0;
    let allow_rel = (flags & ALLOW_REL) != 0;
    let (scheme, rest) = uri.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("file")
        || rest.is_empty()
        || (win && has_control_byte(rest))
        || (!win && rest.contains('\0'))
        || (!allow_percent && rest.contains(['%', '?', '#']))
    {
        return None;
    }
    let localhost = rest.len() > 10
        && rest
            .get(..10)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("localhost/"));
    let rest = if localhost { &rest[9..] } else { rest };
    if rest.starts_with('/') {
        if win && let Some(unc_rest) = rest.strip_prefix("//") {
            return (!localhost)
                .then(|| unc_to_windows_path(unc_rest))
                .flatten();
        }
        if win
            && let Some(after_slash) = rest.strip_prefix('/')
            && is_windows_drive_path(after_slash)
        {
            if after_slash.contains(['\\', '?', '#'])
                || has_dotdot(&after_slash[3..], true)
                || has_reserved_windows_segment(&after_slash[3..])
            {
                return None;
            }
            return decode_windows_literal_uri_path(after_slash).map(Cow::Owned);
        }
        return (!win || allow_unix).then(|| {
            (!(win && (rest.contains('\\') || has_dotdot(rest, true))))
                .then_some(Cow::Borrowed(rest))
        })?;
    }
    if win {
        unc_to_windows_path(rest)
    } else {
        allow_rel.then_some(Cow::Borrowed(rest))
    }
}

/// Parses a literal `file://` URI for display or attachment extraction across host platforms.
#[must_use]
pub fn strip_literal_uri(uri: &str) -> Option<Cow<'_, str>> {
    parse_uri(uri, HOST_WIN | ALLOW_UNIX | ALLOW_PERCENT)
}

/// Parses a literal `file://` reference URI for adapter mention conversion.
#[must_use]
pub fn parse_literal_reference(uri: &str) -> Option<Cow<'_, str>> {
    let rel = if cfg!(windows) { 0 } else { ALLOW_REL };
    parse_uri(uri, HOST_WIN | ALLOW_UNIX | ALLOW_PERCENT | rel)
}

/// Parses a host-native `file://` URI, rejecting non-native root forms on Windows.
#[must_use]
pub fn parse_local_file_uri(uri: &str) -> Option<Cow<'_, str>> {
    parse_uri(uri, HOST_WIN | ALLOW_PERCENT)
}

/// Parses an unencoded host-native `file://` URL into a `PathBuf`, rejecting `%`.
#[must_use]
pub fn parse_unencoded_local_file_url(url: &str) -> Option<PathBuf> {
    parse_uri(url, HOST_WIN).map(|path| PathBuf::from(path.as_ref()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_encoded_and_host_uri_contracts() {
        use SecretFilePathClass::{HostNative, Invalid, StoredLocal, StoredUnusable};
        let ux_lit = ALLOW_UNIX | ALLOW_PERCENT;
        let win_lit = 1 | ALLOW_UNIX | ALLOW_PERCENT;

        for (uri, flags, want) in [
            ("file:///tmp/a b", ux_lit, Some("/tmp/a b")),
            ("file:///tmp/a\tb", ux_lit, Some("/tmp/a\tb")),
            ("file:///tmp/a?b#c", ux_lit, Some("/tmp/a?b#c")),
            ("file:///tmp/a?b", 0, None),
            ("file:///tmp/a#b", 0, None),
            ("file:///tmp/a\0b", ux_lit, None),
            ("FILE://LOCALHOST/tmp/a", 0, Some("/tmp/a")),
            ("file:///C:/a", ux_lit, Some("/C:/a")),
            ("file://s/sh/a", ux_lit, None),
            ("file:////s/sh/a", win_lit, Some(r"\\s\sh\a")),
            ("file:///tmp/a b", win_lit, Some("/tmp/a b")),
            ("file:///tmp/a\tb", win_lit, None),
        ] {
            assert_eq!(parse_uri(uri, flags).as_deref(), want, "{uri}");
        }

        assert_eq!(path_to_literal_uri("/tmp/a b"), "file:///tmp/a b");
        assert_eq!(path_to_literal_uri("/tmp/a\tb"), "file:///tmp/a\tb");
        for (src, uri, back) in [
            (r"C:\a\b", "file:///C:/a/b", r"C:\a\b"),
            (r"\\?\C:\a\b", "file:///C:/a/b", r"C:\a\b"),
            (r"\\s\sh\d", "file://s/sh/d", r"\\s\sh\d"),
            (r"\\?\UNC\s\sh\d", "file://s/sh/d", r"\\s\sh\d"),
            (r"\\s\sh", "file://s/sh", r"\\s\sh"),
        ] {
            assert_eq!(try_path_to_literal_uri(src).as_deref(), Some(uri), "{src}");
            assert_eq!(parse_uri(uri, win_lit).as_deref(), Some(back), "{uri}");
        }

        for (uri, want) in [
            ("file:///C:/r", r"C:\r"),
            ("FILE:///C:/r", r"C:\r"),
            ("file://localhost/C:/r", r"C:\r"),
            ("FILE://LOCALHOST/C:/a/b", r"C:\a\b"),
            ("file://h/s/r", r"\\h\s\r"),
        ] {
            assert_eq!(parse_uri(uri, 1).as_deref(), Some(want), "{uri}");
            assert_eq!(parse_uri(uri, win_lit).as_deref(), Some(want), "{uri}");
        }

        for bad in [
            "https://x/a",
            "file://",
            "file://s",
            "file://s/",
            "file://s//a",
            "file://s/sh/../x",
            "file:///C:/a/../x",
            "file://C:/a",
            "file://localhost/C:/a/../x",
            "file://localhost//s/sh",
            "file:////localhost/share/x",
            "file:////LOCALHOST/share/x",
            "file:////./pipe/x",
            "file:////?/C:/a",
            "file:////s/",
            "file://///s/sh",
            "file:///C:/CON",
            "file:///C:/NUL.txt",
            "file:///C:/aux ",
            "file:///C:/a:stream",
            "file://s/sh/CON",
            "file:///C:/a\nb",
            "file:///C:/a\0b",
            "file:///C:/a?x=1",
            "file:///C:/a#frag",
            "file://localhost/C:/a?q",
            "file://srv/share/a?q",
            "file://srv/share/a#frag",
            "file:////srv/share/a?q",
        ] {
            assert_eq!(parse_uri(bad, win_lit), None, "{bad}");
        }

        for bad in [
            "file:///C:/a%20b",
            "file:///tmp/r",
            "file://localhost/tmp/r",
            "file://localhost/share/x",
            "file://localhost/s",
            "file:////localhost/share/x",
            "file:///tmp/a/../b",
        ] {
            assert_eq!(parse_uri(bad, 1), None, "{bad}");
        }

        for bad in [
            r"\\s",
            r"\\s\",
            r"\\\sh",
            r"\\localhost\share\x",
            r"\\LOCALHOST\share\x",
            r"\\?\UNC\localhost\share\x",
            r"\\s\sh\..\x",
            r"C:\a\..\x",
            r"\\.\pipe\x",
            r"C:\CON",
            r"C:\NUL.txt",
            r"C:\aux ",
            r"C:\a:stream",
            "C:\\a\nb",
        ] {
            assert!(try_path_to_literal_uri(bad).is_none(), "{bad}");
            assert!(path_to_encoded_uri(Path::new(bad)).is_none(), "{bad}");
        }

        for (src, want) in [
            ("/tmp/a b#c", "file:///tmp/a%20b%23c"),
            (r"/tmp/a\b", "file:///tmp/a%5Cb"),
            (r"C:\a b\c#d", "file:///C:/a%20b/c%23d"),
            (r"\\?\UNC\s\a b\c d", "file://s/a%20b/c%20d"),
        ] {
            assert_eq!(
                path_to_encoded_uri(Path::new(src)).as_deref(),
                Some(want),
                "{src}"
            );
        }

        for (path, unix_class, win_class) in [
            ("/etc/k", HostNative, StoredLocal),
            ("//?/C:/a/k", HostNative, StoredLocal),
            ("//127.0.0.1/share/tok", HostNative, StoredUnusable),
            ("//?/UNC/127.0.0.1/share/tok", HostNative, StoredUnusable),
            ("//localhost/share/tok", HostNative, StoredUnusable),
            ("//./pipe/x", HostNative, StoredUnusable),
            (r"/\127.0.0.1\share\tok", HostNative, StoredUnusable),
            ("/CON", HostNative, StoredUnusable),
            ("~/sub/tok", HostNative, HostNative),
            (r"~\sub\tok", Invalid, HostNative),
            (r"C:\a\k", Invalid, HostNative),
            ("C:/a/k", Invalid, HostNative),
            (r"\\?\C:\a\k", Invalid, HostNative),
            ("~/", HostNative, StoredUnusable),
            (r"~\", Invalid, Invalid),
            ("~/../x", HostNative, StoredUnusable),
            ("~/../shared/token", HostNative, StoredUnusable),
            ("~/C:token", HostNative, StoredUnusable),
            (r"~\..\x", Invalid, Invalid),
            (r"~/C:\x", HostNative, StoredUnusable),
            ("~//x", HostNative, StoredUnusable),
            ("~///127.0.0.1/share/tok", HostNative, StoredUnusable),
            (r"~/\\127.0.0.1\share\tok", HostNative, StoredUnusable),
            (r"~\a\..\b", Invalid, Invalid),
            (r"C:\a\..\b", Invalid, HostNative),
            ("/a/../b", HostNative, StoredLocal),
            ("/a\tb", HostNative, StoredUnusable),
            ("/a\0b", Invalid, Invalid),
            ("~/a\0b", Invalid, Invalid),
            ("C:rel", Invalid, Invalid),
            ("rel/k", Invalid, Invalid),
            (r"C:\CON", Invalid, Invalid),
            (r"C:\a:stream", Invalid, Invalid),
            ("C:\\a\nb", Invalid, Invalid),
        ] {
            assert_eq!(
                (
                    classify_secret_file_path_for(path, false),
                    classify_secret_file_path_for(path, true),
                ),
                (unix_class, win_class),
                "{path}"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_host_localhost_unc_is_refused() {
        for raw in [
            r"\\localhost\share\x",
            r"\\LOCALHOST\share\x",
            r"\\?\UNC\localhost\share\x",
        ] {
            assert!(try_path_to_literal_uri(raw).is_none(), "{raw}");
            assert!(path_to_encoded_uri(Path::new(raw)).is_none(), "{raw}");
            assert_eq!(strip_literal_uri(&path_to_literal_uri(raw)), None, "{raw}");
        }
        assert_eq!(strip_literal_uri("file:////localhost/share/x"), None);
        assert_eq!(parse_local_file_uri("file://localhost/share/x"), None);
        assert_eq!(
            parse_local_file_uri("file://localhost/C:/r").as_deref(),
            Some(r"C:\r")
        );
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_host_file_uri_and_path_rules() {
        for ok in [
            "/etc/tok",
            "~/sub/tok",
            "~/../shared/token",
            "~/C:token",
            "~/",
            "/tmp/a\tb",
        ] {
            assert_eq!(
                classify_secret_file_path(ok),
                SecretFilePathClass::HostNative,
                "{ok}"
            );
            assert!(is_host_secret_file_path(ok), "{ok}");
            assert!(is_resolvable_secret_file_path(ok), "{ok}");
            assert!(is_loadable_secret_file_path(ok), "{ok}");
        }
        for bad in ["", "rel/tok", r"C:\a\k", r"~\sub\tok", "/a\0b", "~/a\0b"] {
            assert_eq!(
                classify_secret_file_path(bad),
                SecretFilePathClass::Invalid,
                "{bad}"
            );
            assert!(!is_host_secret_file_path(bad), "{bad}");
            assert!(!is_resolvable_secret_file_path(bad), "{bad}");
            assert!(!is_loadable_secret_file_path(bad), "{bad}");
        }

        assert_eq!(
            strip_literal_uri("file:///tmp/a\tb/shot.png").as_deref(),
            Some("/tmp/a\tb/shot.png")
        );
        assert_eq!(
            strip_literal_uri("file:///tmp/a?b#c").as_deref(),
            Some("/tmp/a?b#c")
        );
        assert_eq!(strip_literal_uri("file:///tmp/a\0b"), None);
        assert_eq!(
            strip_literal_uri("file://localhost/tmp/a").as_deref(),
            Some("/tmp/a")
        );
        assert_eq!(strip_literal_uri("file://s/sh/a"), None);
        assert_eq!(
            strip_literal_uri(&path_to_literal_uri(r"\\localhost\share\x")),
            None
        );
        assert!(try_path_to_literal_uri(r"\\localhost\share\x").is_none());
        assert_eq!(path_to_literal_uri("/tmp/a\tb"), "file:///tmp/a\tb");
        assert_eq!(
            parse_local_file_uri("file:///tmp/a").as_deref(),
            Some("/tmp/a")
        );
        assert_eq!(
            parse_local_file_uri("file://localhost/tmp/a").as_deref(),
            Some("/tmp/a")
        );
        assert_eq!(parse_local_file_uri("file://s/sh/a"), None);
        assert_eq!(
            parse_unencoded_local_file_url("file:///tmp/a"),
            Some(PathBuf::from("/tmp/a"))
        );
        assert_eq!(parse_unencoded_local_file_url("file:///tmp/a?b"), None);
        assert_eq!(parse_unencoded_local_file_url("file:///tmp/a#b"), None);
    }

    #[test]
    fn relative_path_literal_stays_a_path() {
        for raw in ["host/share/file.txt", "src/lib.rs"] {
            let uri = path_to_literal_uri(raw);
            assert!(uri == raw && parse_uri(&uri, 1 | ALLOW_UNIX | ALLOW_PERCENT).is_none());
        }
    }

    #[test]
    fn windows_literal_uri_round_trips_hash_and_percent() {
        let wl = 1 | ALLOW_UNIX | ALLOW_PERCENT;
        for (src, uri) in [
            (r"C:\a\c#1.txt", "file:///C:/a/c%231.txt"),
            (r"C:\a\100%23#1.txt", "file:///C:/a/100%2523%231.txt"),
            (r"\\s\sh\c#1%23.txt", "file://s/sh/c%231%2523.txt"),
        ] {
            assert_eq!(try_path_to_literal_uri(src).as_deref(), Some(uri));
            assert_eq!(parse_uri(uri, wl).as_deref(), Some(src));
        }
        assert_eq!(
            parse_uri("file:///C:/a%2520b", wl).as_deref(),
            Some(r"C:\a%20b")
        );
        assert_eq!(parse_uri("file:///C:/a%20b", wl), None);
        for bad in ["file://s%25/sh/a", "file://s%20/sh/a", "file:///C:/a?q"] {
            assert_eq!(parse_uri(bad, wl), None, "{bad}");
        }
        assert!(parse_uri("file:///C:/a%23b", 1).is_none());
        assert!(try_path_to_literal_uri(r"C:\a\b?c").is_none());
    }

    #[test]
    fn windows_drive_uri_refuses_backslashes() {
        let wl = 1 | ALLOW_UNIX | ALLOW_PERCENT;
        for b in [r"file:///C:\a", r"file:///C:/a\b", r"file://localhost/C:\a"] {
            assert!(parse_uri(b, wl).is_none() && parse_uri(b, 1).is_none());
        }
    }

    #[test]
    fn unix_literal_uri_allows_parent_segments() {
        let (p, u) = ("/a/../b/f", "file:///a/../b/f");
        assert_eq!(parse_uri(u, ALLOW_UNIX | ALLOW_PERCENT).as_deref(), Some(p));
        assert_eq!(parse_uri(u, 1 | ALLOW_UNIX | ALLOW_PERCENT), None);
        #[cfg(not(windows))]
        assert_eq!(strip_literal_uri(u).as_deref(), Some(p));
    }

    #[test]
    fn unc_formatter_refuses_percent_query_and_hash_in_host() {
        for raw in [r"\\s%20\sh\a", r"\\s?q\sh\a", r"\\s#f\sh\a"] {
            assert!(try_path_to_literal_uri(raw).is_none());
            assert!(path_to_encoded_uri(Path::new(raw)).is_none());
        }
    }

    #[test]
    fn windows_literal_uri_percent_escapes_are_unambiguous() {
        let ux_lit = ALLOW_UNIX | ALLOW_PERCENT;
        let win_lit = 1 | ALLOW_UNIX | ALLOW_PERCENT;
        for (src, uri) in [
            (r"C:\a b", "file:///C:/a b"),
            (r"C:\a%20", "file:///C:/a%2520"),
            (r"C:\100%", "file:///C:/100%25"),
            (r"C:\a#1", "file:///C:/a%231"),
            (r"\\s\sh\a%20#1", "file://s/sh/a%2520%231"),
        ] {
            assert_eq!(try_path_to_literal_uri(src).as_deref(), Some(uri), "{src}");
            let parsed = parse_uri(uri, win_lit).unwrap();
            assert_eq!(parsed.as_ref(), src, "{uri}");
            assert_eq!(
                try_path_to_literal_uri(parsed.as_ref()).as_deref(),
                Some(uri),
                "{uri}"
            );
        }
        for bad in [
            "file:///C:/a%20",
            "file:///C:/a%",
            "file:///C:/a%2",
            "file:///C:/a%ZZ",
            "file:///C:/a%2Fb",
            "file://s/sh/a%20",
            "file://s/sh/a%",
        ] {
            assert_eq!(parse_uri(bad, win_lit), None, "{bad}");
        }
        assert_eq!(
            parse_uri("file:///tmp/a%20b", ux_lit).as_deref(),
            Some("/tmp/a%20b")
        );
        assert_eq!(parse_uri("file:///tmp/a%20b", 0), None);
    }

    #[test]
    fn windows_unix_root_uri_refuses_backslashes() {
        let ux_lit = ALLOW_UNIX | ALLOW_PERCENT;
        let win_lit = 1 | ALLOW_UNIX | ALLOW_PERCENT;
        for bad in [r"file:///tmp\a", r"file://localhost/tmp\a"] {
            assert_eq!(parse_uri(bad, win_lit), None, "{bad}");
        }
        assert_eq!(
            parse_uri(r"file:///tmp\a", ux_lit).as_deref(),
            Some(r"/tmp\a")
        );
    }
}
