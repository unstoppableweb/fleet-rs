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
        if let Some(h) = home.as_deref()
            && up.as_deref().is_none_or(|u| !u.eq_ignore_ascii_case(h))
        {
            return hide_with(&out, &[], Some(h));
        }
        out
    }
    #[cfg(not(windows))]
    hide_with(text, &homes, env("HOME").as_deref())
}

struct WinHome {
    drv: Option<u8>,
    parts: Vec<String>,
    native: &'static str,
    uri: &'static str,
    bounded: bool,
    len: usize,
}

fn parse_win_home(raw: &str, native: &'static str, uri: &'static str, b: bool) -> Option<WinHome> {
    let owned = crate::file_uri::strip_verbatim(raw.trim_end_matches(['/', '\\']));
    let c = owned.trim_end_matches(['/', '\\']);
    let (drv, tail, min) = if let Some(u) = c.strip_prefix(r"\\") {
        (None, u, 2)
    } else if crate::file_uri::is_windows_drive_path(c) {
        (Some(c.as_bytes()[0]), &c[3..], 1)
    } else {
        return None;
    };
    let parts: Vec<_> = tail
        .split(['\\', '/'])
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    (parts.len() >= min).then_some(WinHome {
        drv,
        parts,
        native,
        uri,
        bounded: b,
        len: c.len(),
    })
}

fn match_win_sep(s: &str) -> Option<usize> {
    if matches!(s.as_bytes().first(), Some(b'\\' | b'/')) {
        return Some(1);
    }
    let p = s.get(..3)?;
    (p.eq_ignore_ascii_case("%2f") || p.eq_ignore_ascii_case("%5c")).then_some(3)
}

fn match_seg_ci_pct(s: &str, seg: &str) -> Option<usize> {
    let (hb, mut pos) = (s.as_bytes(), 0);
    for &want in seg.as_bytes() {
        let (got, step) = if hb.get(pos) == Some(&b'%') && pos + 2 < hb.len() {
            (
                u8::from_str_radix(std::str::from_utf8(&hb[pos + 1..pos + 3]).ok()?, 16).ok()?,
                3,
            )
        } else {
            (*hb.get(pos)?, 1)
        };
        if !got.eq_ignore_ascii_case(&want) {
            return None;
        }
        pos += step;
    }
    s.is_char_boundary(pos).then_some(pos)
}

fn is_win_boundary(after: &str) -> bool {
    let ok_ch = |c: char| matches!(c, '/' | '\\' | '"' | '\'' | '`') || c.is_whitespace();
    after.chars().next().is_none_or(ok_ch) || match_win_sep(after).is_some()
}

fn match_win_home_at(s: &str, h: &WinHome) -> Option<(usize, &'static str)> {
    let (mut pos, repl, rest) = if let Some(drv) = h.drv {
        let p = usize::from(s.starts_with(r"\\?\")) * 4;
        let b = s.as_bytes();
        if !(b.get(p).is_some_and(|c| c.eq_ignore_ascii_case(&drv)) && b.get(p + 1) == Some(&b':'))
        {
            return None;
        }
        (p + 2, h.native, &h.parts[..])
    } else {
        let (p, repl) = [
            (r"\\?\UNC\", h.native),
            ("file://", h.uri),
            (r"\\", h.native),
            ("//", h.native),
        ]
        .into_iter()
        .find_map(|(k, r)| {
            s.get(..k.len())
                .is_some_and(|x| x.eq_ignore_ascii_case(k))
                .then_some((k.len(), r))
        })?;
        (
            p + match_seg_ci_pct(&s[p..], &h.parts[0])?,
            repl,
            &h.parts[1..],
        )
    };
    for part in rest {
        pos += match_win_sep(&s[pos..])?;
        pos += match_seg_ci_pct(&s[pos..], part)?;
    }
    (!h.bounded || is_win_boundary(&s[pos..])).then_some((pos, repl))
}

fn replace_win_homes(text: &str, homes: &[WinHome]) -> String {
    if homes.is_empty() {
        return text.to_owned();
    }
    let (mut out, mut i) = (String::with_capacity(text.len()), 0);
    while i < text.len() {
        if let Some((n, r)) = homes.iter().find_map(|h| match_win_home_at(&text[i..], h)) {
            out.push_str(r);
            i += n;
        } else {
            let ch = text[i..].chars().next().unwrap_or_default();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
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
    let (mut ux, mut wh) = (Vec::new(), Vec::new());
    for h in fleet_homes.iter().map(|h| h.trim_end_matches(['/', '\\'])) {
        if h.starts_with('/') && h.len() > 1 {
            ux.push(h.to_owned());
            ux.extend(enc_ux(h));
        } else if let Some(w) = parse_win_home(h, "$FLEET_HOME", "file://$FLEET_HOME", false) {
            wh.push(w);
        }
    }
    ux.sort_by_key(|h| std::cmp::Reverse(h.len()));
    let mut out = ux
        .into_iter()
        .fold(text.to_owned(), |a, h| a.replace(&h, "$FLEET_HOME"));
    wh.sort_by_key(|h| std::cmp::Reverse((h.parts.len(), h.len)));
    out = replace_win_homes(&out, &wh);
    if let Some(u) = user_home.map(|u| u.trim_end_matches(['/', '\\'])) {
        if u.starts_with('/') && u.len() > 1 {
            if let Some(ep) = enc_ux(u) {
                out = replace_str(&out, &ep, "~");
            }
            out = replace_str(&out, u, "~");
        } else if let Some(w) = parse_win_home(u, "~", "file://~", true) {
            out = replace_win_homes(&out, &[w]);
        }
    }
    out
}

fn replace_str(text: &str, needle: &str, with: &str) -> String {
    let (mut out, mut rest) = (String::with_capacity(text.len()), text);
    while let Some(i) = rest.find(needle) {
        let after = &rest[i + needle.len()..];
        out.push_str(&rest[..i]);
        out.push_str(if is_win_boundary(after) { with } else { needle });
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
        let fl = [r"C:\U\A\.fleet".into(), r"\\?\C:\U\A\.fleet".into()];
        let unc = [r"\\s\sh\.fleet".to_owned()];
        let (u, al, ms) = (Some(r"C:\U\A"), Some(r"C:\U\A B"), Some(r"\\s\a b"));
        let rows: &[(&[String], Option<&str>, &str)] = &[
            (
                &fl,
                u,
                r"\\?\C:\U\A\.fleet\r c:\u\a\.fleet\d C:\U\A\p|$FLEET_HOME\r $FLEET_HOME\d ~\p",
            ),
            (
                &[],
                u,
                r"C:\U\A2\p C:\U\A file:///C:/U/A/r|C:\U\A2\p ~ file:///~/r",
            ),
            (
                &unc,
                None,
                r"\\?\UNC\s\sh\.fleet\r \\S\sh\.fleet\d file://s/sh/.fleet/l|$FLEET_HOME\r $FLEET_HOME\d file://$FLEET_HOME/l",
            ),
            (
                &[],
                Some(r"\\?\UNC\s\sh\Al"),
                r"\\?\UNC\s\sh\Al\r \\s\sh\Al\a file://s/sh/Al/b file://s/sh/Al2/c|~\r ~\a file://~/b file://s/sh/Al2/c",
            ),
            (
                &[],
                al,
                "file:///C:/U/A%20B/r file:///C:/U/A%20B%2Fr file:///C:/U/A%20B%5Cr file:///C:/U/A%20B2/r|file:///~/r file:///~%2Fr file:///~%5Cr file:///C:/U/A%20B2/r",
            ),
            (
                &[],
                ms,
                "file://s/a%20b/x file://s/a%20b%2Fx file://s/a%20b2/x|file://~/x file://~%2Fx file://s/a%20b2/x",
            ),
            (
                &[],
                Some("/u/A B"),
                "file:///u/A%20B/a file:///u/A%20B%2fa file:///u/A%20B2/a|file://~/a file://~%2fa file:///u/A%20B2/a",
            ),
            (
                &[],
                al,
                r"C:\U/A%20B\r file:///c:/U%5CA%20B/r C:/U%2FA%20B2/r|~\r file:///~/r C:/U%2FA%20B2/r",
            ),
        ];
        for &(f, usr, pair) in rows {
            let (inp, want) = pair.split_once('|').unwrap();
            assert_eq!(hide_with(inp, f, usr), want, "{inp}");
        }
    }
}
