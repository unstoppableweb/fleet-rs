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
    #[cfg(windows)]
    {
        let userprofile = std::env::var("USERPROFILE").ok().filter(|v| !v.is_empty());
        let home = std::env::var("HOME").ok().filter(|v| !v.is_empty());
        let mut out = hide_with(text, &homes, userprofile.as_deref());
        if let Some(home) = home.as_deref()
            && userprofile
                .as_deref()
                .is_none_or(|up| !up.eq_ignore_ascii_case(home))
        {
            out = hide_with(&out, &[], Some(home));
        }
        out
    }
    #[cfg(not(windows))]
    {
        let user = std::env::var("HOME").ok().filter(|v| !v.is_empty());
        hide_with(text, &homes, user.as_deref())
    }
}

fn is_redactable_home(path: &str) -> bool {
    if path.starts_with('/') {
        return path.len() > 1;
    }
    let clean = crate::file_uri::strip_verbatim(path);
    crate::file_uri::is_windows_drive_path(&clean) && clean.len() > 3
}

/// [`hide`] with explicit homes.
#[must_use]
pub fn hide_with(text: &str, fleet_homes: &[String], user_home: Option<&str>) -> String {
    let mut homes: Vec<&str> = fleet_homes
        .iter()
        .map(|h| h.trim_end_matches(['/', '\\']))
        .filter(|h| is_redactable_home(h))
        .collect();
    // The longest first: a resolved home can contain the given one.
    homes.sort_by_key(|h| std::cmp::Reverse(h.len()));
    let mut out = text.to_owned();
    for home in homes {
        if home.starts_with('/') {
            out = out.replace(home, "$FLEET_HOME");
        } else {
            out = replace_ascii_ci(&out, home, "$FLEET_HOME");
            let slashed = home.replace('\\', "/");
            if slashed != home {
                out = replace_ascii_ci(&out, &slashed, "$FLEET_HOME");
            }
        }
    }
    if let Some(user) = user_home
        .map(|u| u.trim_end_matches(['/', '\\']))
        .filter(|u| is_redactable_home(u))
    {
        if user.starts_with('/') {
            out = replace_bounded(&out, user, "~", false);
        } else {
            out = replace_bounded(&out, user, "~", true);
            let slashed = user.replace('\\', "/");
            if slashed != user {
                out = replace_bounded(&out, &slashed, "~", true);
            }
        }
    }
    out
}

fn find_match(haystack: &str, needle: &str, ascii_ci: bool) -> Option<usize> {
    if !ascii_ci {
        return haystack.find(needle);
    }
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.is_empty() || n.len() > h.len() {
        return None;
    }
    for i in 0..=h.len() - n.len() {
        if haystack.is_char_boundary(i)
            && haystack.is_char_boundary(i + n.len())
            && h[i..i + n.len()].eq_ignore_ascii_case(n)
        {
            return Some(i);
        }
    }
    None
}

fn replace_ascii_ci(text: &str, needle: &str, with: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = find_match(rest, needle, true) {
        out.push_str(&rest[..i]);
        out.push_str(with);
        rest = &rest[i + needle.len()..];
    }
    out.push_str(rest);
    out
}

/// `text` with every `needle` followed by the end of the text, `/` or `\`,
/// whitespace or a quote (`"` `'` `` ` ``) replaced by `with`; `/u/me` in
/// `/u/meter` or `/u/me+work` stays.
fn replace_bounded(text: &str, needle: &str, with: &str, ascii_ci: bool) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = find_match(rest, needle, ascii_ci) {
        let after = &rest[i + needle.len()..];
        let bounded = after
            .chars()
            .next()
            .is_none_or(|c| matches!(c, '/' | '\\' | '"' | '\'' | '`') || c.is_whitespace());
        out.push_str(&rest[..i]);
        out.push_str(if bounded {
            with
        } else {
            &rest[i..i + needle.len()]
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
    fn windows_homes_are_hidden_across_casing_and_separators() {
        let fleet = vec![
            r"C:\Users\Alice\.fleet".to_owned(),
            r"\\?\C:\Users\Alice\.fleet".to_owned(),
        ];
        assert_eq!(
            hide_with(
                r"reading \\?\C:\Users\Alice\.fleet\run and c:\users\alice\.fleet\db in C:\Users\Alice\repo",
                &fleet,
                Some(r"C:\Users\Alice"),
            ),
            r"reading $FLEET_HOME\run and $FLEET_HOME\db in ~\repo"
        );
        assert_eq!(
            hide_with(
                r"C:\Users\Alice2\repo and C:\Users\Alice",
                &[],
                Some(r"C:\Users\Alice"),
            ),
            r"C:\Users\Alice2\repo and ~"
        );
        assert_eq!(
            hide_with("file:///C:/Users/Alice/repo", &[], Some(r"C:\Users\Alice"),),
            "file:///~/repo"
        );
    }
}
