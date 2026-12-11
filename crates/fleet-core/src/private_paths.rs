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
    let env = |k| std::env::var(k).ok().filter(|v| !v.is_empty());
    #[cfg(windows)]
    {
        let (up, home) = (env("USERPROFILE"), env("HOME"));
        let out = hide_with(text, &homes, up.as_deref());
        match home.as_deref() {
            Some(h) if up.as_deref().is_none_or(|u| !u.eq_ignore_ascii_case(h)) => {
                hide_with(&out, &[], Some(h))
            }
            _ => out,
        }
    }
    #[cfg(not(windows))]
    hide_with(text, &homes, env("HOME").as_deref())
}

fn is_redactable_home(path: &str) -> bool {
    if path.starts_with('/') {
        return path.len() > 1;
    }
    let c = crate::file_uri::strip_verbatim(path);
    (crate::file_uri::is_windows_drive_path(&c) && c.len() > 3)
        || crate::file_uri::is_windows_unc_path(&c)
}

fn win_variants(
    homes: impl IntoIterator<Item = impl AsRef<str>>,
    native: &'static str,
    uri: &'static str,
) -> Vec<(String, &'static str)> {
    let mut out: Vec<(String, &'static str)> = Vec::new();
    let mut add = |n: String, w: &'static str| {
        if !n.is_empty() && !out.iter().any(|(x, _)| x.eq_ignore_ascii_case(&n)) {
            out.push((n, w));
        }
    };
    for home in homes {
        let t = home.as_ref().trim_end_matches(['/', '\\']);
        let c_own = crate::file_uri::strip_verbatim(t);
        let c = c_own.trim_end_matches(['/', '\\']);
        let enc = crate::file_uri::path_to_encoded_uri(Path::new(c));
        if let Some(u) = c.strip_prefix(r"\\") {
            let s = u.replace('\\', "/");
            for (n, w) in [
                (format!(r"\\?\UNC\{u}"), native),
                (format!("file://{s}"), uri),
                (c.to_owned(), native),
                (format!("//{s}"), native),
            ] {
                add(n, w);
            }
            if let Some(e) = enc {
                add(e, uri);
            }
        } else {
            for n in [t.to_owned(), c.to_owned(), c.replace('\\', "/")] {
                add(n, native);
            }
            if let Some(d) = enc.as_deref().and_then(|e| e.strip_prefix("file:///")) {
                add(d.to_owned(), native);
            }
        }
    }
    out.sort_by_key(|(h, _)| std::cmp::Reverse(h.len()));
    out
}

/// [`hide`] with explicit homes.
#[must_use]
pub fn hide_with(text: &str, fleet_homes: &[String], user_home: Option<&str>) -> String {
    let enc_ux = |p: &str| {
        crate::file_uri::path_to_encoded_uri(Path::new(p)).and_then(|e| {
            e.strip_prefix("file://")
                .filter(|&x| x != p)
                .map(str::to_owned)
        })
    };
    let (mut ux, mut raw_win) = (Vec::new(), Vec::new());
    for h in fleet_homes
        .iter()
        .map(|h| h.trim_end_matches(['/', '\\']))
        .filter(|h| is_redactable_home(h))
    {
        if h.starts_with('/') {
            ux.push(h.to_owned());
            ux.extend(enc_ux(h));
        } else {
            raw_win.push(h);
        }
    }
    ux.sort_by_key(|h| std::cmp::Reverse(h.len()));
    let mut out = ux
        .into_iter()
        .fold(text.to_owned(), |a, h| a.replace(&h, "$FLEET_HOME"));
    for (n, w) in win_variants(raw_win, "$FLEET_HOME", "file://$FLEET_HOME") {
        out = replace_str(&out, &n, w, false, true);
    }
    if let Some(u) = user_home
        .map(|u| u.trim_end_matches(['/', '\\']))
        .filter(|u| is_redactable_home(u))
    {
        if u.starts_with('/') {
            if let Some(ep) = enc_ux(u) {
                out = replace_str(&out, &ep, "~", true, false);
            }
            out = replace_str(&out, u, "~", true, false);
        } else {
            for (n, w) in win_variants([u], "~", "file://~") {
                out = replace_str(&out, &n, w, true, true);
            }
        }
    }
    out
}

fn find_match(haystack: &str, needle: &str, ascii_ci: bool) -> Option<usize> {
    if !ascii_ci {
        return haystack.find(needle);
    }
    let (h, n) = (haystack.as_bytes(), needle.as_bytes());
    if n.is_empty() || n.len() > h.len() {
        return None;
    }
    (0..=h.len() - n.len()).find(|&i| {
        haystack.is_char_boundary(i)
            && haystack.is_char_boundary(i + n.len())
            && h[i..i + n.len()].eq_ignore_ascii_case(n)
    })
}

fn replace_str(text: &str, needle: &str, with: &str, bounded: bool, ascii_ci: bool) -> String {
    let (mut out, mut rest) = (String::with_capacity(text.len()), text);
    while let Some(i) = find_match(rest, needle, ascii_ci) {
        let after = &rest[i + needle.len()..];
        let ok = !bounded
            || after
                .chars()
                .next()
                .is_none_or(|c| matches!(c, '/' | '\\' | '"' | '\'' | '`') || c.is_whitespace())
            || after
                .get(..3)
                .is_some_and(|p| p.eq_ignore_ascii_case("%2f") || p.eq_ignore_ascii_case("%5c"));
        out.push_str(&rest[..i]);
        out.push_str(if ok { with } else { &rest[i..i + needle.len()] });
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
        let fl = [
            r"C:\Users\Alice\.fleet".into(),
            r"\\?\C:\Users\Alice\.fleet".into(),
        ];
        let unc = [r"\\s\sh\.fleet".to_owned()];
        let (u, al, ms, ux) = (
            Some(r"C:\Users\Alice"),
            Some(r"C:\Users\Alice Smith"),
            Some(r"\\s\my share"),
            Some("/u/Alice Smith"),
        );
        let c = |i: &str, f: &[String], usr: Option<&str>, w: &str| {
            assert_eq!(hide_with(i, f, usr), w, "{i}");
        };
        c(
            r"\\?\C:\Users\Alice\.fleet\r c:\users\alice\.fleet\d C:\Users\Alice\p",
            &fl,
            u,
            r"$FLEET_HOME\r $FLEET_HOME\d ~\p",
        );
        c(
            r"C:\Users\Alice2\p C:\Users\Alice file:///C:/Users/Alice/repo",
            &[],
            u,
            r"C:\Users\Alice2\p ~ file:///~/repo",
        );
        c(
            r"\\?\UNC\s\sh\.fleet\r \\S\sh\.fleet\d file://s/sh/.fleet/l",
            &unc,
            None,
            r"$FLEET_HOME\r $FLEET_HOME\d file://$FLEET_HOME/l",
        );
        c(
            r"\\?\UNC\s\sh\Al\r \\s\sh\Al\a file://s/sh/Al/b file://s/sh/Al2/c",
            &[],
            Some(r"\\?\UNC\s\sh\Al"),
            r"~\r ~\a file://~/b file://s/sh/Al2/c",
        );
        c(
            "file:///C:/Users/Alice%20Smith/r file:///C:/Users/Alice%20Smith%2Fr file:///C:/Users/Alice%20Smith%5Cr file:///C:/Users/Alice%20Smith2/r",
            &[],
            al,
            "file:///~/r file:///~%2Fr file:///~%5Cr file:///C:/Users/Alice%20Smith2/r",
        );
        c(
            "file://s/my%20share/x file://s/my%20share%2Fx file://s/my%20share2/x",
            &[],
            ms,
            "file://~/x file://~%2Fx file://s/my%20share2/x",
        );
        c(
            "file:///u/Alice%20Smith/a file:///u/Alice%20Smith%2fa file:///u/Alice%20Smith2/a",
            &[],
            ux,
            "file://~/a file://~%2fa file:///u/Alice%20Smith2/a",
        );
    }
}
