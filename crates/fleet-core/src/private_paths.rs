//! Private paths hidden from text that reaches session events, notices and
//! replies: the fleet home is shown as `$FLEET_HOME`, the user's home as `~`.

use std::path::Path;
use std::sync::RwLock;

/// The fleet home as given and as resolved (both can appear in messages).
static FLEET_HOME: RwLock<Vec<String>> = RwLock::new(Vec::new());

/// Registers the fleet home whose paths [`hide`] replaces with `$FLEET_HOME`.
#[cfg(not(windows))]
pub fn set_fleet_home(home: &Path) {
    let mut forms = vec![home.to_string_lossy().into_owned()];
    if let Ok(resolved) = std::fs::canonicalize(home) {
        forms.push(resolved.to_string_lossy().into_owned());
    }
    if let Ok(mut homes) = FLEET_HOME.write() {
        *homes = forms;
    }
}

/// Registers the fleet home whose paths [`hide`] replaces with `$FLEET_HOME`.
#[cfg(windows)]
pub fn set_fleet_home(home: &Path) {
    use crate::win_fs as w;

    let mut forms = vec![home.to_string_lossy().into_owned()];
    let abs = std::path::absolute(home).ok();
    forms.extend(abs.as_deref().map(|p| p.to_string_lossy().into_owned()));
    let probe = abs.as_deref().unwrap_or(home);
    if let Some(drive) = windows_local_drive_letter(probe)
        && let Some(final_path) = w::ensure_local_drive_letter(drive)
            .ok()
            .and_then(|()| w::open_dir_walk_no_follow(probe).ok())
            .filter(|h| w::ensure_handle_on_local_disk(h).is_ok())
            .and_then(|h| w::handle_final_path(&h).ok())
        && windows_local_drive_letter(&final_path).is_some()
    {
        let raw = final_path.to_string_lossy().into_owned();
        forms.extend([w::strip_verbatim(&raw), raw]);
    }
    if let Ok(mut homes) = FLEET_HOME.write() {
        *homes = forms;
    }
}

/// `text` with the registered fleet home shown as `$FLEET_HOME` and the
/// user's home (`HOME`) as `~`.
#[cfg(not(windows))]
#[must_use]
pub fn hide(text: &str) -> String {
    let homes = FLEET_HOME.read().map(|h| h.clone()).unwrap_or_default();
    let user = std::env::var("HOME").ok();
    hide_with(text, &homes, user.as_deref())
}

/// `text` with the registered fleet home shown as `$FLEET_HOME` and the
/// user's home (`USERPROFILE` / `HOME`) as `~`.
#[cfg(windows)]
#[must_use]
pub fn hide(text: &str) -> String {
    let homes = FLEET_HOME.read().map(|h| h.clone()).unwrap_or_default();
    let mut users = Vec::new();
    for var in ["USERPROFILE", "HOME"] {
        if let Ok(val) = std::env::var(var)
            && !val.is_empty()
            && !users.iter().any(|u: &String| u.eq_ignore_ascii_case(&val))
        {
            users.push(val);
        }
    }
    hide_with_users(text, &homes, &users)
}

/// [`hide`] with explicit homes.
#[cfg(not(windows))]
#[must_use]
pub fn hide_with(text: &str, fleet_homes: &[String], user_home: Option<&str>) -> String {
    let mut homes: Vec<&str> = fleet_homes
        .iter()
        .map(|h| h.trim_end_matches('/'))
        .filter(|h| h.starts_with('/') && h.len() > 1)
        .collect();
    // The longest first: a resolved home can contain the given one.
    homes.sort_by_key(|h| std::cmp::Reverse(h.len()));
    let mut out = text.to_owned();
    for home in homes {
        out = out.replace(home, "$FLEET_HOME");
        out = replace_encoded(out, home, "$FLEET_HOME", false);
    }
    if let Some(user) = user_home
        .map(|u| u.trim_end_matches('/'))
        .filter(|u| u.starts_with('/') && u.len() > 1)
    {
        out = replace_bounded(&out, user, "~");
        out = replace_encoded(out, user, "~", true);
    }
    out
}

#[cfg(not(windows))]
fn replace_encoded(text: String, home: &str, with: &str, bounded: bool) -> String {
    if !text.contains('%') {
        return text;
    }
    let Some(uri) = crate::file_uri::path_to_encoded_uri(Path::new(home)) else {
        return text;
    };
    let needle = &uri.as_bytes()["file://".len()..];
    if needle == home.as_bytes() {
        return text;
    }
    replace_matches(&text, needle.len(), with, bounded, |rest| {
        rest.match_indices('/').map(|(i, _)| i).find(|&i| {
            rest.as_bytes().get(i..i + needle.len()).is_some_and(|s| {
                needle.iter().zip(s).enumerate().all(|(j, (a, b))| {
                    let escaped = needle[j.saturating_sub(2)..j].contains(&b'%');
                    a == b || (escaped && a.eq_ignore_ascii_case(b))
                })
            })
        })
    })
}

/// [`hide`] with explicit homes.
#[cfg(windows)]
#[must_use]
pub fn hide_with(text: &str, fleet_homes: &[String], user_home: Option<&str>) -> String {
    let users: Vec<String> = user_home.into_iter().map(str::to_owned).collect();
    hide_with_users(text, fleet_homes, &users)
}

#[cfg(windows)]
fn hide_with_users(text: &str, fleet_homes: &[String], user_homes: &[String]) -> String {
    let mut out = text.to_owned();
    for (src, rep, bounded) in [(fleet_homes, "$FLEET_HOME", false), (user_homes, "~", true)] {
        let mut posix: Vec<&str> = src
            .iter()
            .map(|s| s.trim_end_matches('/'))
            .filter(|s| s.starts_with('/') && s.len() > 1)
            .collect();
        posix.sort_by_key(|s| std::cmp::Reverse(s.len()));
        for p in posix {
            out = if bounded {
                replace_bounded(&out, p, rep)
            } else {
                out.replace(p, rep)
            };
        }
        for v in collect_windows_variants(src) {
            out = replace_windows_bounded(&out, &v, rep, true);
        }
    }
    out
}

#[cfg(windows)]
fn windows_local_drive_letter(path: &Path) -> Option<u8> {
    let raw = path.to_str().filter(|s| !s.contains('\0'))?;
    let body = match raw.strip_prefix(r"\\?\") {
        Some(rest) if rest.contains('/') => return None,
        Some(rest) => rest,
        None => raw,
    };
    crate::file_uri::is_windows_drive_path(body).then(|| body.as_bytes()[0])
}

#[cfg(windows)]
fn collect_windows_variants(inputs: &[String]) -> Vec<String> {
    let mut variants = Vec::new();
    for raw in inputs {
        let trimmed = raw.trim_end_matches(['\\', '/']);
        if trimmed.is_empty() || trimmed.contains('\0') {
            continue;
        }
        let unc = trimmed
            .get(..8)
            .filter(|p| p.eq_ignore_ascii_case(r"\\?\unc\"))
            .map(|_| &trimmed[8..])
            .or_else(|| {
                trimmed
                    .strip_prefix(r"\\")
                    .or_else(|| trimmed.strip_prefix("//"))
                    .filter(|r| !r.starts_with("?\\") && !r.starts_with(".\\"))
            });
        let base_forms = if let Some(rest) = unc {
            let mut p = rest.split(['\\', '/']);
            if !matches!((p.next(), p.next()), (Some(s), Some(sh)) if !s.is_empty() && !sh.is_empty())
            {
                continue;
            }
            let norm = rest.replace('/', "\\");
            [format!(r"\\?\UNC\{norm}"), format!(r"\\{norm}")]
        } else {
            let rest = trimmed.strip_prefix(r"\\?\").unwrap_or(trimmed);
            if !crate::file_uri::is_windows_drive_path(rest) || rest.len() <= 3 {
                continue;
            }
            let norm = rest.replace('/', "\\");
            [format!(r"\\?\{norm}"), norm]
        };
        for form in base_forms {
            variants.extend([form.replace('\\', r"\\"), form]);
        }
    }
    variants.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    variants.dedup();
    variants
}

#[cfg(all(windows, test))]
thread_local! {
    static MAX_WINDOWS_SCAN_SCRATCH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static WINDOWS_ENCODE_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(windows)]
fn ascii_prefix_matches(text: &[u8], needle: &[u8]) -> bool {
    needle.iter().take(3).enumerate().all(|(i, &nb)| {
        !nb.is_ascii()
            || text.get(i).is_some_and(|&tb| match (tb.is_ascii(), nb) {
                (false, _) => nb.is_ascii_alphabetic(),
                (true, b'\\' | b'/') => matches!(tb, b'\\' | b'/'),
                (true, b) if b.is_ascii_alphabetic() => tb.eq_ignore_ascii_case(&b),
                (true, b) => tb == b,
            })
    })
}

#[cfg(windows)]
fn replace_windows_bounded(text: &str, needle: &str, with: &str, prefilter: bool) -> String {
    let (mut needle_w, mut enc) = (Vec::with_capacity(needle.len()), [0u16; 2]);
    for ch in needle.chars() {
        needle_w.extend_from_slice((if ch == '/' { '\\' } else { ch }).encode_utf16(&mut enc));
    }
    let n = needle_w.len();
    if n == 0 || text.is_empty() {
        return text.to_owned();
    }
    let mut scratch = Vec::with_capacity(n);
    let (mut out, mut last_byte, mut pos, mut prev) =
        (String::with_capacity(text.len()), 0, 0, None::<char>);
    while let Some(ch) = text[pos..].chars().next() {
        if prev
            .is_none_or(|c| !c.is_alphanumeric() && c != '_' && c != '-' && c != '\\' && c != '/')
            && (!prefilter || ascii_prefix_matches(&text.as_bytes()[pos..], needle.as_bytes()))
        {
            #[cfg(test)]
            WINDOWS_ENCODE_PROBES.with(|c| c.set(c.get() + 1));
            scratch.clear();
            let (mut end, mut probe) = (pos, text[pos..].char_indices());
            for (rel, pc) in &mut probe {
                let units = (if pc == '/' { '\\' } else { pc }).encode_utf16(&mut enc);
                if scratch.len() + units.len() > n {
                    break;
                }
                scratch.extend_from_slice(units);
                end = pos + rel + pc.len_utf8();
                if scratch.len() == n {
                    break;
                }
            }
            #[cfg(test)]
            MAX_WINDOWS_SCAN_SCRATCH.with(|m| m.set(m.get().max(scratch.capacity())));
            let trail_ok = probe
                .next()
                .is_none_or(|(_, c)| c.is_whitespace() || r#"\/:"'`)]}>,;"#.contains(c));
            if scratch.len() == n && trail_ok && crate::win_fs::eq_wide_ci(&scratch, &needle_w) {
                out.push_str(&text[last_byte..pos]);
                out.push_str(with);
                last_byte = end;
                prev = text[pos..end].chars().next_back();
                pos = end;
                continue;
            }
        }
        prev = Some(ch);
        pos += ch.len_utf8();
    }
    out.push_str(&text[last_byte..]);
    out
}

/// `text` with every `needle` followed by the end of the text, `/`,
/// whitespace or a quote (`"` `'` `` ` ``) replaced by `with`; `/u/me` in
/// `/u/meter` or `/u/me+work` stays.
fn replace_bounded(text: &str, needle: &str, with: &str) -> String {
    replace_matches(text, needle.len(), with, true, |rest| rest.find(needle))
}

fn replace_matches<F>(text: &str, len: usize, with: &str, require_boundary: bool, find: F) -> String
where
    F: Fn(&str) -> Option<usize>,
{
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = find(rest) {
        let (needle, after) = rest[i..].split_at(len);
        let bounded = after
            .chars()
            .next()
            .is_none_or(|c| c == '/' || c.is_whitespace() || matches!(c, '"' | '\'' | '`'));
        let bounded = !require_boundary || bounded;
        out.push_str(&rest[..i]);
        out.push_str(if bounded { with } else { needle });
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

    #[cfg(not(windows))]
    #[test]
    fn encoded_homes_are_hidden() {
        let user = "/Users/Jörg Müller";
        let space = "/Users/a b";
        let fleet = [format!("{user}/.fleet"), format!("{space}/.fleet")];
        let check = |text, home, want| assert_eq!(hide_with(text, &fleet, Some(home)), want);
        let text = "open /Users/Jörg Müller and file:///Users/J%c3%B6rg%20M%C3%bcller/.fleet/x";
        check(text, user, "open ~ and file://$FLEET_HOME/x");
        check("file:///Users/a%20b", space, "file://~");
        check("/Users/a%20b/.fleet/x", space, "$FLEET_HOME/x");
        let longer = "file:///Users/a%20bob file:///Users/a%20b%20work file:///users/a%20b";
        check(longer, space, longer);
        check("file:///Users/anna/x %20", "/Users/anna", "file://~/x %20");
        check("file:///Users/a%2Bb/x", "/Users/a+b", "file://~/x");
    }

    #[cfg(windows)]
    #[test]
    fn windows_homes_and_unc_paths_are_hidden() {
        let f = [r"C:\Users\Alice\.fleet".to_owned()];
        let u = Some(r"C:\Users\Alice");
        let chk = |s, exp| assert_eq!(hide_with(s, &f, u), exp);
        chk(
            r"spawn C:\Users\Alice\.fleet\bin\ri.exe and c:/users/alice/.fleet/acp in \\?\C:\Users\Alice\repo",
            r"spawn $FLEET_HOME\bin\ri.exe and $FLEET_HOME/acp in ~\repo",
        );
        chk(
            r#"{"bin":"C:\\Users\\Alice\\.fleet\\ri.exe","env":"RI_HOME=C:\Users\Alice\.fleet","tag":<C:\Users\Alice>}"#,
            r#"{"bin":"$FLEET_HOME\\ri.exe","env":"RI_HOME=$FLEET_HOME","tag":<~>}"#,
        );
        chk(
            r"C:\Users\Alice2\file and fooC:\Users\Alice\.fleet",
            r"C:\Users\Alice2\file and fooC:\Users\Alice\.fleet",
        );
        let unc = [
            r"\\filesrv\team\.fleet".to_owned(),
            r"\\bareonly".to_owned(),
            r"\\?\UNC\bareonly".to_owned(),
        ];
        let s = r"err \\filesrv\team\.fleet\a and \\?\UNC\FILESRV\TEAM\.fleet\b and \\bareonly\x";
        assert_eq!(
            hide_with(s, &unc, None),
            r"err $FLEET_HOME\a and $FLEET_HOME\b and \\bareonly\x"
        );
        let users = [r"C:\Users\Alice".to_owned(), r"D:\Home\Alice".to_owned()];
        let s2 = r"a C:\Users\Alice\x b D:\Home\Alice\y";
        assert_eq!(hide_with_users(s2, &[], &users), r"a ~\x b ~\y");
    }

    #[cfg(windows)]
    #[test]
    fn windows_relative_fleet_home_and_ordinal_case_are_hidden() {
        let rel = Path::new("fleet-home-rel-check");
        let abs = std::path::absolute(rel).expect("absolute relative home");
        let prev = FLEET_HOME.read().map(|h| h.clone()).unwrap_or_default();
        set_fleet_home(rel);
        let masked = hide(&format!("open {}\\acp\\ri.exe", abs.display()));
        if let Ok(mut homes) = FLEET_HOME.write() {
            *homes = prev;
        }
        assert_eq!(masked, r"open $FLEET_HOME\acp\ri.exe");
        let fleet = [
            "C:\\Users\\M\u{00fc}ller\\.fleet".to_owned(),
            "C:\\Users\\\u{023a}\\.fleet".to_owned(),
        ];
        assert_eq!(
            hide_with(
                "a C:\\Users\\M\u{00dc}LLER\\.fleet\\x b c:/users/M\u{00dc}LLER/.fleet/y \
                 c C:\\Users\\M\u{00fc}ller2\\z d C:\\Users\\M\u{00dc}LLERS\\w \
                 e \u{1f600} C:\\Users\\\u{2c65}\\.fleet\\k",
                &fleet,
                Some("C:\\Users\\M\u{00fc}ller"),
            ),
            "a $FLEET_HOME\\x b $FLEET_HOME/y \
             c C:\\Users\\M\u{00fc}ller2\\z d C:\\Users\\M\u{00dc}LLERS\\w \
             e \u{1f600} $FLEET_HOME\\k"
        );
        let needle = r"C:\Users\Alice\.fleet";
        let big = format!("{}{needle}", "a ".repeat(1024 * 1024));
        MAX_WINDOWS_SCAN_SCRATCH.with(|m| m.set(0));
        assert!(
            replace_windows_bounded(&big, needle, "$FLEET_HOME", true).ends_with(" $FLEET_HOME")
        );
        let max_cap = MAX_WINDOWS_SCAN_SCRATCH.with(std::cell::Cell::get);
        assert_eq!(max_cap, needle.encode_utf16().count());
        let nf = [needle.to_owned()];
        assert_eq!(
            hide_with(r"at C:\Users\Alice\.fleet", &nf, None),
            "at $FLEET_HOME"
        );
        // 2 MiB non-matching text skips UTF-16 encoding completely.
        let words = "word alpha beta gamma ".repeat(100_000);
        WINDOWS_ENCODE_PROBES.with(|c| c.set(0));
        assert_eq!(hide_with(&words, &nf, Some(r"C:\Users\Alice")), words);
        assert_eq!(WINDOWS_ENCODE_PROBES.with(std::cell::Cell::get), 0);
        // Prefiltered scan matches unprefiltered scan across path forms and boundaries.
        let scan = replace_windows_bounded;
        let cases = [
            r"C:\Users\Alice\.fleet",
            r"x c:/users/alice/.fleet/bin y",
            r#"{"p":"C:\\Users\\Alice\\.fleet\\a"} C:foo \\other"#,
            r"\\?\C:\Users\Alice\.fleet\x and \\filesrv\team\.fleet",
            r"\\?\UNC\FILESRV\TEAM\.fleet\end",
        ];
        let needles = [
            needle,
            r"\\?\C:\Users\Alice\.fleet",
            r"C:\\Users\\Alice\\.fleet",
            r"\\filesrv\team\.fleet",
            r"\\?\UNC\filesrv\team\.fleet",
        ];
        for n in needles {
            for s in cases {
                assert_eq!(scan(s, n, "$H", true), scan(s, n, "$H", false));
            }
        }
    }
}
