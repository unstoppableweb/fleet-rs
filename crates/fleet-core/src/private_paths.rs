//! Private paths hidden from text that reaches session events, notices and
//! replies: the fleet home is shown as `$FLEET_HOME`, the user's home as `~`.

use std::path::Path;
use std::sync::RwLock;

/// The fleet home as given and as resolved (both can appear in messages).
static FLEET_HOME: RwLock<Vec<String>> = RwLock::new(Vec::new());

/// Registers the fleet home whose paths [`hide`] replaces with `$FLEET_HOME`.
pub fn set_fleet_home(home: &Path) {
    let mut forms = vec![home.to_string_lossy().into_owned()];
    if let Ok(resolved) = std::fs::canonicalize(home) {
        let resolved_str = resolved.to_string_lossy().into_owned();
        let stripped = crate::file_uri::strip_verbatim(&resolved_str);
        if stripped != resolved_str {
            forms.push(stripped);
        }
        forms.push(resolved_str);
    }
    if let Ok(mut homes) = FLEET_HOME.write() {
        *homes = forms;
    }
}

/// `text` with the registered fleet home shown as `$FLEET_HOME` and the
/// user's home (`USERPROFILE`/`HOME` on Windows, `HOME` on Unix) as `~`.
#[must_use]
pub fn hide(text: &str) -> String {
    let homes = FLEET_HOME.read().map(|h| h.clone()).unwrap_or_default();
    let env = |key| std::env::var(key).ok().filter(|val| !val.is_empty());
    #[cfg(windows)]
    {
        let user_profile = env("USERPROFILE");
        let home = env("HOME");
        hide_with_windows_envs(text, &homes, user_profile.as_deref(), home.as_deref())
    }
    #[cfg(not(windows))]
    hide_with(text, &homes, env("HOME").as_deref())
}

#[cfg(any(windows, test))]
fn hide_with_windows_envs(
    text: &str,
    fleet_homes: &[String],
    user_profile: Option<&str>,
    home: Option<&str>,
) -> String {
    let out = hide_with(text, fleet_homes, user_profile);
    if let Some(home_dir) = home
        && user_profile.is_none_or(|up| !up.eq_ignore_ascii_case(home_dir))
    {
        return hide_with(&out, &[], Some(home_dir));
    }
    out
}

struct WinHome {
    drive: Option<u8>,
    parts: Vec<String>,
    native_repl: &'static str,
    uri_repl: &'static str,
    bounded: bool,
    raw_len: usize,
}

fn parse_win_home(
    raw: &str,
    native_repl: &'static str,
    uri_repl: &'static str,
    bounded: bool,
) -> Option<WinHome> {
    let owned = crate::file_uri::strip_verbatim(raw.trim_end_matches(['/', '\\']));
    let clean = owned.trim_end_matches(['/', '\\']);
    let (drive, tail, min_parts) = if let Some(unc) = clean.strip_prefix(r"\\") {
        (None, unc, 2)
    } else if crate::file_uri::is_windows_drive_path(clean) {
        (Some(clean.as_bytes()[0]), &clean[3..], 1)
    } else {
        return None;
    };
    let parts: Vec<String> = tail
        .split(['\\', '/'])
        .filter(|seg| !seg.is_empty())
        .map(str::to_owned)
        .collect();
    (parts.len() >= min_parts).then_some(WinHome {
        drive,
        parts,
        native_repl,
        uri_repl,
        bounded,
        raw_len: clean.len(),
    })
}

fn match_win_sep(text: &str) -> Option<usize> {
    if matches!(text.as_bytes().first(), Some(b'\\' | b'/')) {
        return Some(1);
    }
    let prefix = text.get(..3)?;
    (prefix.eq_ignore_ascii_case("%2f") || prefix.eq_ignore_ascii_case("%5c")).then_some(3)
}

fn match_seg_ci_pct(text: &str, seg: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut pos = 0;
    for &want in seg.as_bytes() {
        let (got, step) = if bytes.get(pos) == Some(&b'%') && pos + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[pos + 1..pos + 3]).ok()?;
            (u8::from_str_radix(hex, 16).ok()?, 3)
        } else {
            (*bytes.get(pos)?, 1)
        };
        if !got.eq_ignore_ascii_case(&want) {
            return None;
        }
        pos += step;
    }
    text.is_char_boundary(pos).then_some(pos)
}

fn is_path_boundary(after: &str) -> bool {
    after
        .chars()
        .next()
        .is_none_or(|c| matches!(c, '/' | '\\' | '"' | '\'' | '`') || c.is_whitespace())
        || match_win_sep(after).is_some()
}

fn match_win_home_at(text: &str, home: &WinHome) -> Option<(usize, &'static str)> {
    let (mut pos, repl, rest) = if let Some(drive) = home.drive {
        let prefix_len = usize::from(text.starts_with(r"\\?\")) * 4;
        let bytes = text.as_bytes();
        if !(bytes
            .get(prefix_len)
            .is_some_and(|ch| ch.eq_ignore_ascii_case(&drive))
            && bytes.get(prefix_len + 1) == Some(&b':'))
        {
            return None;
        }
        (prefix_len + 2, home.native_repl, &home.parts[..])
    } else {
        let prefixes = [
            (r"\\?\UNC\", home.native_repl),
            ("file://", home.uri_repl),
            (r"\\", home.native_repl),
            ("//", home.native_repl),
        ];
        let (prefix_len, repl) = prefixes.into_iter().find_map(|(prefix, out)| {
            text.get(..prefix.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
                .then_some((prefix.len(), out))
        })?;
        let host_len = match_seg_ci_pct(&text[prefix_len..], &home.parts[0])?;
        (prefix_len + host_len, repl, &home.parts[1..])
    };
    for part in rest {
        pos += match_win_sep(&text[pos..])?;
        pos += match_seg_ci_pct(&text[pos..], part)?;
    }
    (!home.bounded || is_path_boundary(&text[pos..])).then_some((pos, repl))
}

fn replace_win_homes(text: &str, homes: &[WinHome]) -> String {
    if homes.is_empty() {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut idx = 0;
    while idx < text.len() {
        if let Some((len, repl)) = homes
            .iter()
            .find_map(|home| match_win_home_at(&text[idx..], home))
        {
            out.push_str(repl);
            idx += len;
        } else {
            let ch = text[idx..].chars().next().unwrap_or_default();
            out.push(ch);
            idx += ch.len_utf8();
        }
    }
    out
}

/// [`hide`] with explicit homes.
#[must_use]
pub fn hide_with(text: &str, fleet_homes: &[String], user_home: Option<&str>) -> String {
    let encoded_unix = |path: &str| {
        crate::file_uri::path_to_encoded_uri(Path::new(path)).and_then(|uri| {
            uri.strip_prefix("file://")
                .filter(|&encoded| encoded != path)
                .map(str::to_owned)
        })
    };
    let mut unix_homes = Vec::new();
    let mut win_homes = Vec::new();
    for home in fleet_homes.iter().map(|h| h.trim_end_matches(['/', '\\'])) {
        if home.starts_with('/') && home.len() > 1 {
            unix_homes.push(home.to_owned());
            unix_homes.extend(encoded_unix(home));
        } else if let Some(win) = parse_win_home(home, "$FLEET_HOME", "file://$FLEET_HOME", false) {
            win_homes.push(win);
        }
    }
    // The longest first: a resolved home can contain the given one.
    unix_homes.sort_by_key(|h| std::cmp::Reverse(h.len()));
    let mut out = unix_homes
        .into_iter()
        .fold(text.to_owned(), |acc, h| acc.replace(&h, "$FLEET_HOME"));
    win_homes.sort_by_key(|h| std::cmp::Reverse((h.parts.len(), h.raw_len)));
    out = replace_win_homes(&out, &win_homes);
    if let Some(user) = user_home.map(|u| u.trim_end_matches(['/', '\\'])) {
        if user.starts_with('/') && user.len() > 1 {
            if let Some(encoded) = encoded_unix(user) {
                out = replace_bounded(&out, &encoded, "~");
            }
            out = replace_bounded(&out, user, "~");
        } else if let Some(win) = parse_win_home(user, "~", "file://~", true) {
            out = replace_win_homes(&out, &[win]);
        }
    }
    out
}

/// `text` with every `needle` followed by a path boundary (end of text, `/`,
/// `\`, encoded separator, whitespace or a quote) replaced by `with`; `/u/me`
/// in `/u/meter` or `/u/me+work` stays.
fn replace_bounded(text: &str, needle: &str, with: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find(needle) {
        let after = &rest[i + needle.len()..];
        out.push_str(&rest[..i]);
        out.push_str(if is_path_boundary(after) {
            with
        } else {
            needle
        });
        rest = after;
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn homes_are_hidden() {
        let fleet = vec!["/u/me/.fleet".to_owned(), "/private/u/me/.fleet".to_owned()];
        assert_eq!(
            hide_with(
                "reading /private/u/me/.fleet/acp/x and /u/me/.fleet/y in /u/me/repo",
                &fleet,
                Some("/u/me"),
            ),
            "reading $FLEET_HOME/acp/x and $FLEET_HOME/y in ~/repo"
        );
        assert_eq!(hide_with("/u/meter/x", &[], Some("/u/me")), "/u/meter/x");
        // A bare home (no trailing slash) is masked before the end, `/`,
        // whitespace or a quote; a longer name stays.
        assert_eq!(
            hide_with(
                "cwd /u/me and `/u/me` and \"/u/me\" and '/u/me'",
                &[],
                Some("/u/me")
            ),
            "cwd ~ and `~` and \"~\" and '~'"
        );
        assert_eq!(hide_with("in /u/me", &[], Some("/u/me")), "in ~");
        assert_eq!(
            hide_with("/u/me+work/bin/agy", &[], Some("/u/me")),
            "/u/me+work/bin/agy"
        );
    }

    #[test]
    fn windows_homes_are_hidden_across_casing_separators_and_encoding() {
        let fleet = [r"C:\U\A\.fleet".to_owned(), r"\\?\C:\U\A\.fleet".to_owned()];
        let unc_fleet = [r"\\s\sh\.fleet".to_owned()];
        let cases: &[(&[String], Option<&str>, &str, &str)] = &[
            (
                &fleet,
                Some(r"C:\U\A"),
                r"\\?\C:\U\A\.fleet\r c:\u\a\.fleet\d C:\U\A\p",
                r"$FLEET_HOME\r $FLEET_HOME\d ~\p",
            ),
            (
                &[],
                Some(r"C:\U\A"),
                r"C:\U\A2\p C:\U\A file:///C:/U/A/r",
                r"C:\U\A2\p ~ file:///~/r",
            ),
            (
                &unc_fleet,
                None,
                r"\\?\UNC\s\sh\.fleet\r \\S\sh\.fleet\d file://s/sh/.fleet/l",
                r"$FLEET_HOME\r $FLEET_HOME\d file://$FLEET_HOME/l",
            ),
            (
                &[],
                Some(r"\\?\UNC\s\sh\Al"),
                r"\\?\UNC\s\sh\Al\r \\s\sh\Al\a file://s/sh/Al/b file://s/sh/Al2/c",
                r"~\r ~\a file://~/b file://s/sh/Al2/c",
            ),
            (
                &[],
                Some(r"C:\U\A B"),
                "file:///C:/U/A%20B/r file:///C:/U/A%20B%2Fr file:///C:/U/A%20B%5Cr file:///C:/U/A%20B2/r",
                "file:///~/r file:///~%2Fr file:///~%5Cr file:///C:/U/A%20B2/r",
            ),
            (
                &[],
                Some(r"\\s\a b"),
                "file://s/a%20b/x file://s/a%20b%2Fx file://s/a%20b2/x",
                "file://~/x file://~%2Fx file://s/a%20b2/x",
            ),
            (
                &[],
                Some("/u/A B"),
                "file:///u/A%20B/a file:///u/A%20B%2fa file:///u/A%20B2/a",
                "file://~/a file://~%2fa file:///u/A%20B2/a",
            ),
            (
                &[],
                Some(r"C:\U\A B"),
                r"C:\U/A%20B\r file:///c:/U%5CA%20B/r C:/U%2FA%20B2/r",
                r"~\r file:///~/r C:/U%2FA%20B2/r",
            ),
            (&[], Some(r"C:\"), r"C:\work\file", r"C:\work\file"),
            (&[], Some(r"\\s"), r"\\s\sh\file", r"\\s\sh\file"),
        ];
        for &(fleet_homes, user_home, input, want) in cases {
            assert_eq!(hide_with(input, fleet_homes, user_home), want, "{input}");
        }
    }

    #[test]
    fn windows_env_fallback_hides_both_userprofile_and_distinct_home() {
        let fleet = [r"C:\Users\Alice\.fleet".to_owned()];
        assert_eq!(
            hide_with_windows_envs(
                r"C:\Users\Alice\.fleet\run C:\Users\Alice\repo D:\AltHome\work",
                &fleet,
                Some(r"C:\Users\Alice"),
                Some(r"D:\AltHome"),
            ),
            r"$FLEET_HOME\run ~\repo ~\work"
        );
        assert_eq!(
            hide_with_windows_envs(
                r"c:\users\alice\repo",
                &[],
                Some(r"C:\Users\Alice"),
                Some(r"c:\users\alice"),
            ),
            r"~\repo"
        );
        assert_eq!(
            hide_with_windows_envs(r"D:\AltHome\work", &[], None, Some(r"D:\AltHome")),
            r"~\work"
        );
    }
}
