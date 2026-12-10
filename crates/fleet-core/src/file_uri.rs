//! Windows-aware `file://` URI formatting and parsing shared across crates.
//!
//! Unix paths keep their exact `file:///...` shape. Windows drive paths
//! (`C:\foo` or `\\?\C:\foo`) emit `file:///C:/foo` with forward slashes and
//! parse back to `C:/foo` (or a `PathBuf` with native separators).

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

/// Strips a Windows verbatim prefix (`\\?\` or `\\?\UNC\`) for display or URI
/// construction; leaves Unix and normal Windows paths untouched.
#[must_use]
pub fn strip_verbatim(path: &str) -> String {
    if let Some(rest) = path.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{rest}")
    } else if let Some(rest) = path.strip_prefix(r"\\?\") {
        rest.to_owned()
    } else {
        path.to_owned()
    }
}

/// Whether `path` starts with a Windows drive prefix (`C:\...` or `C:/...`).
#[must_use]
pub fn is_windows_drive_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/')
}

/// Formats an absolute path as a literal (non-percent-encoded) `file://` URI.
///
/// - Unix `/a/b` -> `file:///a/b`
/// - Windows `C:\a\b` or `\\?\C:\a\b` -> `file:///C:/a/b`
/// - Windows UNC `\\server\share\a` -> `file://server/share/a`
#[must_use]
pub fn path_to_literal_uri(path: &str) -> String {
    if path.starts_with('/') {
        return format!("file://{path}");
    }
    let clean = strip_verbatim(path);
    if is_windows_drive_path(&clean) {
        let slashed = clean.replace('\\', "/");
        return format!("file:///{slashed}");
    }
    if let Some(unc) = clean.strip_prefix(r"\\") {
        let slashed = unc.replace('\\', "/");
        return format!("file://{slashed}");
    }
    format!("file://{clean}")
}

/// Formats an absolute path as a percent-encoded RFC 8089 `file://` URI.
///
/// Keeps `/` and Windows drive colons (`C:`) unencoded; returns `None` if the
/// path is not valid UTF-8.
#[must_use]
pub fn path_to_encoded_uri(path: &Path) -> Option<String> {
    let text = path.to_str()?;
    let clean = strip_verbatim(text);
    let mut url = String::from("file://");
    if is_windows_drive_path(&clean) {
        url.push('/');
        // Preserve `<Drive>:` verbatim per RFC 8089.
        url.push_str(&clean[..2]);
        encode_path_bytes(&mut url, &clean.as_bytes()[2..], true);
        return Some(url);
    }
    if let Some(unc) = clean.strip_prefix(r"\\") {
        encode_path_bytes(&mut url, unc.as_bytes(), true);
        return Some(url);
    }
    encode_path_bytes(&mut url, clean.as_bytes(), false);
    Some(url)
}

fn encode_path_bytes(url: &mut String, bytes: &[u8], convert_backslash: bool) {
    for &b in bytes {
        match b {
            b'\\' if convert_backslash => url.push('/'),
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                url.push(char::from(b));
            }
            other => {
                let _ = write!(url, "%{other:02X}");
            }
        }
    }
}

/// Extracts the path portion of a literal `file://` URI without allocating.
///
/// - `file:///a/b` -> `Some("/a/b")`
/// - `file:///C:/a/b` -> `Some("C:/a/b")`
/// - `file://C:/a/b` -> `Some("C:/a/b")`
#[must_use]
pub fn strip_literal_uri(uri: &str) -> Option<&str> {
    let rest = uri.strip_prefix("file://")?;
    if let Some(after_slash) = rest.strip_prefix('/')
        && is_windows_drive_path(after_slash)
    {
        return Some(after_slash);
    }
    Some(rest)
}

/// Parses a local `file://` URL (case-insensitive scheme, hostless only, no
/// percent-encoding) into an absolute filesystem [`PathBuf`].
#[must_use]
pub fn parse_unencoded_local_file_url(url: &str) -> Option<PathBuf> {
    let (scheme, rest) = url.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("file") || rest.contains('%') {
        return None;
    }
    if let Some(after_slash) = rest.strip_prefix('/')
        && is_windows_drive_path(after_slash)
    {
        return Some(PathBuf::from(after_slash.replace('/', r"\")));
    }
    if rest.starts_with('/') {
        return Some(PathBuf::from(rest));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_uri_round_trips_unix_and_windows_paths() {
        assert_eq!(path_to_literal_uri("/tmp/a b.txt"), "file:///tmp/a b.txt");
        assert_eq!(
            strip_literal_uri("file:///tmp/a b.txt"),
            Some("/tmp/a b.txt")
        );

        assert_eq!(
            path_to_literal_uri(r"C:\Users\alice\note.md"),
            "file:///C:/Users/alice/note.md"
        );
        assert_eq!(
            path_to_literal_uri(r"\\?\C:\Users\alice\note.md"),
            "file:///C:/Users/alice/note.md"
        );
        assert_eq!(
            strip_literal_uri("file:///C:/Users/alice/note.md"),
            Some("C:/Users/alice/note.md")
        );
        assert_eq!(
            strip_literal_uri("file://C:/Users/alice/note.md"),
            Some("C:/Users/alice/note.md")
        );
        assert_eq!(
            path_to_literal_uri(r"\\server\share\dir\file.txt"),
            "file://server/share/dir/file.txt"
        );
    }

    #[test]
    fn encoded_uri_preserves_windows_drive_colon_and_encodes_spaces() {
        assert_eq!(
            path_to_encoded_uri(Path::new("/tmp/my plugin/a#b")).as_deref(),
            Some("file:///tmp/my%20plugin/a%23b")
        );
        assert_eq!(
            path_to_encoded_uri(Path::new(r"/tmp/a\b")).as_deref(),
            Some("file:///tmp/a%5Cb")
        );
        assert_eq!(
            path_to_encoded_uri(Path::new(r"C:\Users\alice\my plugin\a#b")).as_deref(),
            Some("file:///C:/Users/alice/my%20plugin/a%23b")
        );
        assert_eq!(
            path_to_encoded_uri(Path::new(r"\\?\C:\Users\alice\dir")).as_deref(),
            Some("file:///C:/Users/alice/dir")
        );
    }

    #[test]
    fn unencoded_local_file_url_parses_unix_and_windows_and_rejects_encoded() {
        assert_eq!(
            parse_unencoded_local_file_url("file:///tmp/repo"),
            Some(PathBuf::from("/tmp/repo"))
        );
        assert_eq!(
            parse_unencoded_local_file_url("FILE:///C:/work/repo"),
            Some(PathBuf::from(r"C:\work\repo"))
        );
        assert_eq!(parse_unencoded_local_file_url("file:///tmp/a%20b"), None);
        assert_eq!(parse_unencoded_local_file_url("file://host/share"), None);
        assert_eq!(
            parse_unencoded_local_file_url("https://example.org/repo"),
            None
        );
    }
}
