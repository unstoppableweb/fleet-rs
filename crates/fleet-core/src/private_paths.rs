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
    if let Some(sh) = local_short_path(probe) {
        forms.extend(expand_short_long_forms(&probe.to_string_lossy(), &sh));
    }
    if let Some(drive) = windows_local_drive_letter(probe)
        && let Some(final_path) = w::ensure_local_drive_letter(drive)
            .ok()
            .and_then(|()| w::open_dir_walk_no_follow(probe).ok())
            .filter(|h| w::ensure_handle_on_local_disk(h).is_ok())
            .and_then(|h| w::handle_final_path(&h).ok())
        && windows_local_drive_letter(&final_path).is_some()
    {
        let raw = final_path.to_string_lossy().into_owned();
        let plain = w::strip_verbatim(&raw);
        if let Some(sh) = local_short_path(Path::new(&plain)) {
            forms.extend(expand_short_long_forms(&plain, &sh));
        }
        forms.extend([plain, raw]);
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
            let extra = cached_short_user_home(&val);
            users.push(val);
            for s in extra {
                if !users.iter().any(|u: &String| u.eq_ignore_ascii_case(&s)) {
                    users.push(s);
                }
            }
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
fn local_short_path(path: &Path) -> Option<String> {
    local_short_path_with(path, crate::win_fs::short_path_name)
}

#[cfg(windows)]
fn local_short_path_with(
    path: &Path,
    lookup: impl FnOnce(&Path) -> Option<std::path::PathBuf>,
) -> Option<String> {
    use crate::win_fs as w;
    // A non-listable parent with a non-8.3 direct child degrades to long-form-only.
    let noop = || Ok(());
    w::ensure_local_drive_letter(windows_local_drive_letter(path)?).ok()?;
    let pinned = w::open_dir_walk_pinned_traverse_no_follow_checked(path, false, &noop).ok()?;
    w::ensure_handle_on_local_disk(pinned.dir()).ok()?;
    let final_path = w::handle_final_path(pinned.dir()).ok()?;
    let base_id = w::file_identity(pinned.dir()).ok()?.stable_id().ok()?;
    let short = lookup(&final_path)?;
    w::ensure_local_drive_letter(windows_local_drive_letter(&short)?).ok()?;
    let short_pin =
        w::open_dir_walk_pinned_traverse_no_follow_checked(&short, false, &noop).ok()?;
    w::ensure_handle_on_local_disk(short_pin.dir()).ok()?;
    let short_id = w::file_identity(short_pin.dir()).ok()?.stable_id().ok()?;
    (short_id == base_id).then(|| short.to_str().map(w::strip_verbatim))?
}

#[cfg(windows)]
fn expand_short_long_forms(long: &str, short: &str) -> Vec<String> {
    use std::os::windows::ffi::OsStrExt as _;
    let lc: Vec<_> = Path::new(long).components().collect();
    let sc: Vec<_> = Path::new(short).components().collect();
    if lc.len() != sc.len() {
        return vec![long.into(), short.into()];
    }
    let w = |s: &std::ffi::OsStr| s.encode_wide().collect::<Vec<u16>>();
    let eq = |a, b| crate::win_fs::eq_wide_ci(&w(a), &w(b));
    let diff: Vec<usize> = (0..lc.len())
        .filter(|&i| !eq(lc[i].as_os_str(), sc[i].as_os_str()))
        .collect();
    if !(1..=3).contains(&diff.len()) {
        return if eq(long.as_ref(), short.as_ref()) {
            vec![long.into()]
        } else {
            vec![long.into(), short.into()]
        };
    }
    (0..(1usize << diff.len()))
        .map(|m| {
            let mut cur = lc.clone();
            for (b, &i) in diff.iter().enumerate() {
                if (m >> b) & 1 != 0 {
                    cur[i] = sc[i];
                }
            }
            let pb: std::path::PathBuf = cur.into_iter().collect();
            pb.to_string_lossy().into_owned()
        })
        .collect()
}

#[cfg(windows)]
fn cached_short_user_home(raw: &str) -> Vec<String> {
    static CACHE: std::sync::Mutex<Vec<(String, Vec<String>)>> = std::sync::Mutex::new(Vec::new());
    if let Ok(g) = CACHE.lock()
        && let Some((_, hit)) = g.iter().find(|(k, _)| k == raw)
    {
        return hit.clone();
    }
    let out = local_short_path(Path::new(raw))
        .map(|sh| expand_short_long_forms(raw, &sh))
        .unwrap_or_default();
    if let Ok(mut g) = CACHE.lock()
        && !g.iter().any(|(k, _)| k == raw)
    {
        if g.len() >= 16 {
            g.clear();
        }
        g.push((raw.to_owned(), out.clone()));
    }
    out
}

#[cfg(windows)]
fn hide_with_users(text: &str, fleet_homes: &[String], user_homes: &[String]) -> String {
    let mut spans = Vec::new();
    for (src, rep, is_fleet) in [(fleet_homes, "$FLEET_HOME", true), (user_homes, "~", false)] {
        for p in src
            .iter()
            .map(|s| s.trim_end_matches('/'))
            .filter(|s| s.starts_with('/') && s.len() > 1)
        {
            let mut off = 0;
            while let Some(rel) = text[off..].find(p) {
                let st = off + rel;
                let en = st + p.len();
                let mut after = text[en..].chars();
                let ok = match after.next() {
                    None => true,
                    Some('.') => after
                        .next()
                        .is_none_or(|c| c.is_whitespace() || r#""'`)]}>"#.contains(c)),
                    Some(c) => c == '/' || c.is_whitespace() || matches!(c, '"' | '\'' | '`'),
                };
                if is_fleet || ok {
                    spans.push((st, en, rep, is_fleet));
                }
                off = st + text[st..].chars().next().map_or(1, char::len_utf8);
            }
        }
        for (v, mode) in collect_windows_variants(src) {
            scan_windows_spans(text, &v, mode, rep, is_fleet, true, &mut spans);
        }
    }
    apply_spans(text, spans)
}

#[cfg(windows)]
fn apply_spans(text: &str, mut spans: Vec<(usize, usize, &'static str, bool)>) -> String {
    if spans.is_empty() {
        return text.to_owned();
    }
    spans.sort_by_key(|&(s, e, _, fl)| (s, std::cmp::Reverse(e - s), !fl));
    spans.dedup_by(|next, cur| {
        if next.0 < cur.1 {
            cur.1 = cur.1.max(next.1);
            true
        } else {
            false
        }
    });
    let (mut out, mut cursor) = (String::with_capacity(text.len()), 0);
    for (start, end, rep, _) in spans {
        if start >= cursor {
            out.push_str(&text[cursor..start]);
            out.push_str(rep);
            cursor = end;
        }
    }
    out.push_str(&text[cursor..]);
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
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
enum SepMode {
    AnySingle,
    SlashOnly,
}

#[cfg(windows)]
fn collect_windows_variants(inputs: &[String]) -> Vec<(String, SepMode)> {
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
            let drive = norm.as_bytes()[0].to_ascii_lowercase() as char;
            variants.push((
                format!("/{drive}{}", norm[2..].replace('\\', "/")),
                SepMode::SlashOnly,
            ));
            [format!(r"\\?\{norm}"), norm]
        };
        for form in base_forms {
            variants.extend([
                (form.replace('\\', r"\\"), SepMode::AnySingle),
                (form, SepMode::AnySingle),
            ]);
        }
    }
    variants.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.cmp(b)));
    variants.dedup();
    variants
}

#[cfg(all(windows, test))]
thread_local! {
    static MAX_WINDOWS_SCAN_SCRATCH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static WINDOWS_ENCODE_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(windows)]
fn ascii_prefix_matches(text: &[u8], needle: &[u8], mode: SepMode) -> bool {
    needle.iter().take(3).enumerate().all(|(i, &nb)| {
        !nb.is_ascii()
            || text.get(i).is_some_and(|&tb| match (tb.is_ascii(), nb) {
                (false, _) => nb.is_ascii_alphabetic(),
                (true, b'\\' | b'/') if mode == SepMode::AnySingle => matches!(tb, b'\\' | b'/'),
                (true, b) if b.is_ascii_alphabetic() => tb.eq_ignore_ascii_case(&b),
                (true, b) => tb == b,
            })
    })
}

#[cfg(all(windows, test))]
fn replace_windows_bounded(
    text: &str,
    needle: &str,
    with: &'static str,
    prefilter: bool,
) -> String {
    let mut spans = Vec::new();
    scan_windows_spans(
        text,
        needle,
        SepMode::AnySingle,
        with,
        true,
        prefilter,
        &mut spans,
    );
    apply_spans(text, spans)
}

#[cfg(windows)]
fn scan_windows_spans(
    text: &str,
    needle: &str,
    mode: SepMode,
    rep: &'static str,
    is_fleet: bool,
    prefilter: bool,
    spans: &mut Vec<(usize, usize, &'static str, bool)>,
) {
    let norm = |c: char| {
        if mode == SepMode::AnySingle && c == '/' {
            '\\'
        } else {
            c
        }
    };
    let (mut needle_w, mut enc) = (Vec::with_capacity(needle.len()), [0u16; 2]);
    for ch in needle.chars() {
        needle_w.extend_from_slice(norm(ch).encode_utf16(&mut enc));
    }
    let n = needle_w.len();
    if n == 0 || text.is_empty() {
        return;
    }
    let mut scratch = Vec::with_capacity(n);
    let (mut pos, mut prev) = (0, None::<char>);
    while let Some(ch) = text[pos..].chars().next() {
        let left_ok = match prev {
            None => true,
            Some('/') => {
                pos >= 8
                    && text.as_bytes()[pos - 8..pos].eq_ignore_ascii_case(b"file:///")
                    && text[..pos - 8].chars().next_back().is_none_or(|c| {
                        !c.is_ascii_alphanumeric() && !matches!(c, '+' | '-' | '.' | '_')
                    })
            }
            Some(c) => !c.is_alphanumeric() && c != '_' && c != '-' && c != '\\',
        };
        if left_ok
            && (!prefilter
                || ascii_prefix_matches(&text.as_bytes()[pos..], needle.as_bytes(), mode))
        {
            #[cfg(test)]
            WINDOWS_ENCODE_PROBES.with(|c| c.set(c.get() + 1));
            scratch.clear();
            let (mut end, mut probe) = (pos, text[pos..].char_indices());
            for (rel, pc) in &mut probe {
                let units = norm(pc).encode_utf16(&mut enc);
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
            let trail_ok = match probe.next() {
                None => true,
                Some((_, '.')) => probe
                    .next()
                    .is_none_or(|(_, c)| c.is_whitespace() || r#""'`)]}>"#.contains(c)),
                Some((_, c)) => c.is_whitespace() || r#"\/:"'`)]}>,;"#.contains(c),
            };
            if scratch.len() == n && trail_ok && crate::win_fs::eq_wide_ci(&scratch, &needle_w) {
                spans.push((pos, end, rep, is_fleet));
            }
        }
        prev = Some(ch);
        pos += ch.len_utf8();
    }
}

/// `text` with every `needle` followed by the end of the text, `/`,
/// whitespace or a quote (`"` `'` `` ` ``) replaced by `with`; `/u/me` in
/// `/u/meter` or `/u/me+work` stays.
#[cfg(not(windows))]
fn replace_bounded(text: &str, needle: &str, with: &str) -> String {
    replace_matches(text, needle.len(), with, true, |rest| rest.find(needle))
}

#[cfg(not(windows))]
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
    struct FleetHomeGuard(std::sync::MutexGuard<'static, ()>, Vec<String>);
    #[cfg(windows)]
    impl Drop for FleetHomeGuard {
        fn drop(&mut self) {
            let _ = &self.0;
            let _ = FLEET_HOME
                .write()
                .map(|mut h| *h = std::mem::take(&mut self.1));
        }
    }
    #[cfg(windows)]
    fn lock_fleet_home() -> FleetHomeGuard {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let g = LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        FleetHomeGuard(g, FLEET_HOME.read().map(|h| h.clone()).unwrap_or_default())
    }

    #[cfg(windows)]
    #[test]
    fn windows_relative_fleet_home_and_ordinal_case_are_hidden() {
        let _fh = lock_fleet_home();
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

    #[cfg(windows)]
    #[test]
    fn windows_single_pass_forms_short_names_and_corpus_parity() {
        let (f0, u0, hw) = (r"C:\Users\alice\.fleet", r"C:\Users\alice", hide_with);
        let (fa, ua, uc) = ([f0.to_owned()], Some(u0), [r"\\srv\u".to_owned()]);
        let same = [u0.to_owned()];
        assert_eq!(hw("//srv/u/alice/x", &uc, Some("//srv/u/alice")), "~/x");
        assert_eq!(hw(r"C:\Users\alice\x", &same, ua), r"$FLEET_HOME\x");
        let keep_a = "/foo/C:/Users/alice file://localhost/C:/Users/alice /foo/c/Users/alice";
        let keep_b = r"C:\Users\alice.exe C:\Users\alice./foo C:\Users\alice.\bar C:\Users\alice..";
        for (inp, exp) in [
            (r"C:\Users\alice\.fleet\x", r"$FLEET_HOME\x"),
            ("file:///C:/Users/alice/a.js", "file:///~/a.js"),
            (r"FILE:///C:\Users\alice\b", r"FILE:///~\b"),
            ("in /c/Users/alice/repo", "in ~/repo"),
            (r"in C:\Users\alice. Next C:\Users\alice.", "in ~. Next ~."),
            (keep_a, keep_a),
            (keep_b, keep_b),
        ] {
            assert_eq!(hw(inp, &fa, ua), exp, "{inp}");
        }
        let s83 = Some(r"C:\Users\ALICE~1");
        assert_eq!(hw(r"in C:\Users\ALICE~1\x", &[], s83), r"in ~\x");
        let tmp = tempfile::tempdir().unwrap();
        let (dir, other) = (
            tmp.path().join("Fleet Long Home Dir"),
            tmp.path().join("Other Dir"),
        );
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&other).unwrap();
        let dl = dir.to_string_lossy();
        let verified = local_short_path(&dir);
        if let Some(sh) = crate::win_fs::short_path_name(&dir)
            && !sh.to_string_lossy().eq_ignore_ascii_case(&dl)
        {
            eprintln!("short_8_3_active=true");
            assert!(
                verified
                    .as_deref()
                    .is_some_and(|v| v.eq_ignore_ascii_case(&sh.to_string_lossy()))
            );
            let _fh = lock_fleet_home();
            set_fleet_home(&dir);
            let m = hide(&format!("in {}\\x", sh.display()));
            assert_eq!(m, r"in $FLEET_HOME\x");
        } else {
            assert!(
                std::env::var_os("GITHUB_ACTIONS").is_none_or(|v| v != "true"),
                "this disk makes no 8.3 short names; set TEMP to a folder on a disk that creates 8.3 short names"
            );
            let _ = std::io::Write::write_all(
                &mut std::io::stderr(),
                b"SKIPPED: 8.3 short-path check (this disk makes no 8.3 short names; set TEMP to a disk with 8.3 names enabled)\n",
            );
            assert!(verified.is_some());
        }
        assert_eq!(local_short_path_with(&dir, |_| Some(other.clone())), None);
        assert_eq!(local_short_path_with(&dir, |_| None), None);
        let fh = [f0, "//srv/team/.fleet", "/u/me/.fleet"].map(String::from);
        let uh = [u0, "//srv/u/alice", "/u/me"].map(String::from);
        for (inp, exp) in [
            (
                r"a C:\Users\alice\.fleet\k b C:\Users\alice\r c /u/me/.fleet/d -I/u/me/inc",
                r"a $FLEET_HOME\k b ~\r c $FLEET_HOME/d -I~/inc",
            ),
            (
                r"\\srv\team\.fleet\z \\?\C:\Users\alice\w c:/users/alice/.fleet/q /u/me",
                r"$FLEET_HOME\z ~\w $FLEET_HOME/q ~",
            ),
            (
                "-I//srv/u/alice/inc file://srv/u/alice/y //srv/team/.fleet?x //srv/u/alice",
                "-I~/inc file:~/y $FLEET_HOME?x ~",
            ),
        ] {
            assert_eq!(hide_with_users(inp, &fh, &uh), exp, "{inp}");
        }
        let (o1, o2) = (r"in C:/Users/alice/work/f", "in /a/b/c/f");
        assert_eq!(hw(o1, &same, Some("/Users/alice/work")), "in $FLEET_HOME/f");
        assert_eq!(hw(o2, &["/b/c".to_owned()], Some("/a/b")), "in ~/f");
        let ov = hw(
            "/users/alex/alex/alex/log",
            &["/users/alex".into()],
            Some("/alex/alex"),
        );
        assert!(!ov.contains("alex") && ov == "$FLEET_HOME/log", "{ov}");
        let fl = [f0.to_owned(), r"\\srv\team\.fleet".to_owned()];
        for (inp, exp) in [
            (
                r"in \c\Users\alice\repo and \\c\\Users\\alice\\repo",
                r"in \c\Users\alice\repo and \\c\\Users\\alice\\repo",
            ),
            (
                r"in \\srv\team\.fleet\a and //srv/team/.fleet/b",
                r"in $FLEET_HOME\a and $FLEET_HOME/b",
            ),
            (
                "(file:///C:/Users/alice/a) profile:///C:/Users/alice/a my-file:///C:/Users/alice/a",
                "(file:///~/a) profile:///C:/Users/alice/a my-file:///C:/Users/alice/a",
            ),
            (
                r"a C:\Users\alice.,archive b C:\Users\alice.;x c (C:\Users\alice.)",
                r"a C:\Users\alice.,archive b C:\Users\alice.;x c (~.)",
            ),
            (r"in C:\/Users\/alice\/a", r"in ~\/a"),
            ("in C://Users//alice//a", "in ~//a"),
            ("\u{00e9}file:///C:/Users/alice/a", "\u{00e9}file:///~/a"),
        ] {
            assert_eq!(hw(inp, &fl, ua), exp, "{inp}");
        }
        for (inp, exp) in [
            (
                "in /Users/alice. \"/Users/alice.\" (/Users/alice.)",
                "in ~. \"~.\" (~.)",
            ),
            (
                "/Users/alice.exe /Users/alice./x /Users/alice.. /Users/alice.,archive",
                "/Users/alice.exe /Users/alice./x /Users/alice.. /Users/alice.,archive",
            ),
        ] {
            assert_eq!(hw(inp, &[], Some("/Users/alice")), exp, "{inp}");
        }
        let exp = expand_short_long_forms;
        let mx = exp(
            r"C:\Users\Alice Long\Fleet Home",
            r"C:\Users\ALICEL~1\FLEETH~1",
        );
        assert_eq!(mx.len(), 4);
        for s in [
            r"in C:\Users\Alice Long\Fleet Home\x",
            r"in C:\Users\ALICEL~1\Fleet Home\x",
            r"in C:\Users\Alice Long\FLEETH~1\x",
            r"in C:\Users\ALICEL~1\FLEETH~1\x",
        ] {
            assert_eq!(hw(s, &mx, None), r"in $FLEET_HOME\x", "{s}");
        }
        let other_mix = r"a C:\Users\BOBLON~1\Fleet Home\x b C:\Users\ALICEL~1\Other Home\y";
        assert_eq!(hw(other_mix, &mx, None), other_mix);
        assert_eq!(exp(r"C:\a1\a2\a3\a4", r"C:\b1\b2\b3\b4").len(), 2);
    }
}
