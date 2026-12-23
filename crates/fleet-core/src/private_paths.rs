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
    if let Some(abs_path) = abs.as_deref() {
        forms.push(abs_path.to_string_lossy().into_owned());
    }
    let probe = abs.as_deref().unwrap_or(home);
    if let Some(drive) = windows_local_drive_letter(probe)
        && let Some(final_path) = w::ensure_local_drive_letter(drive)
            .ok()
            .and_then(|()| w::open_dir_walk_no_follow(probe).ok())
            .filter(|handle| w::ensure_handle_on_local_disk(handle).is_ok())
            .and_then(|handle| w::handle_final_path(&handle).ok())
        && windows_local_drive_letter(&final_path).is_some()
    {
        let raw = final_path.to_string_lossy().into_owned();
        forms.push(w::strip_verbatim(&raw));
        forms.push(raw);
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
    }
    if let Some(user) = user_home
        .map(|u| u.trim_end_matches('/'))
        .filter(|u| u.starts_with('/') && u.len() > 1)
    {
        out = replace_bounded(&out, user, "~");
    }
    out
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
    let mut posix_homes: Vec<&str> = fleet_homes
        .iter()
        .map(|h| h.trim_end_matches('/'))
        .filter(|h| h.starts_with('/') && h.len() > 1)
        .collect();
    posix_homes.sort_by_key(|h| std::cmp::Reverse(h.len()));
    for home in posix_homes {
        out = out.replace(home, "$FLEET_HOME");
    }
    for variant in collect_windows_variants(fleet_homes) {
        out = replace_windows_bounded(&out, &variant, "$FLEET_HOME");
    }

    let mut posix_users: Vec<&str> = user_homes
        .iter()
        .map(|u| u.trim_end_matches('/'))
        .filter(|u| u.starts_with('/') && u.len() > 1)
        .collect();
    posix_users.sort_by_key(|u| std::cmp::Reverse(u.len()));
    for user in posix_users {
        out = replace_bounded(&out, user, "~");
    }
    for variant in collect_windows_variants(user_homes) {
        out = replace_windows_bounded(&out, &variant, "~");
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
fn valid_unc_body(body: &str) -> bool {
    let mut parts = body.split(['\\', '/']);
    let Some(server) = parts.next() else {
        return false;
    };
    let Some(share) = parts.next() else {
        return false;
    };
    !server.is_empty() && !share.is_empty()
}

#[cfg(windows)]
fn collect_windows_variants(inputs: &[String]) -> Vec<String> {
    let mut variants = Vec::new();
    for raw in inputs {
        let trimmed = raw.trim_end_matches(['\\', '/']);
        if trimmed.is_empty() || trimmed.contains('\0') {
            continue;
        }
        let mut base_forms = Vec::new();
        if trimmed
            .get(..8)
            .is_some_and(|p| p.eq_ignore_ascii_case(r"\\?\unc\"))
        {
            let rest = &trimmed[8..];
            if !valid_unc_body(rest) {
                continue;
            }
            let norm = rest.replace('/', "\\");
            base_forms.push(format!(r"\\?\UNC\{norm}"));
            base_forms.push(format!(r"\\{norm}"));
        } else if let Some(rest) = trimmed.strip_prefix(r"\\?\") {
            if !crate::file_uri::is_windows_drive_path(rest) || rest.len() <= 3 {
                continue;
            }
            let norm = rest.replace('/', "\\");
            base_forms.push(format!(r"\\?\{norm}"));
            base_forms.push(norm);
        } else if let Some(rest) = trimmed
            .strip_prefix(r"\\")
            .or_else(|| trimmed.strip_prefix("//"))
        {
            if rest.starts_with("?\\") || rest.starts_with(".\\") || !valid_unc_body(rest) {
                continue;
            }
            let norm = rest.replace('/', "\\");
            base_forms.push(format!(r"\\?\UNC\{norm}"));
            base_forms.push(format!(r"\\{norm}"));
        } else if crate::file_uri::is_windows_drive_path(trimmed) && trimmed.len() > 3 {
            let norm = trimmed.replace('/', "\\");
            base_forms.push(format!(r"\\?\{norm}"));
            base_forms.push(norm);
        } else {
            continue;
        }
        for form in base_forms {
            let escaped = form.replace('\\', r"\\");
            variants.push(escaped);
            variants.push(form);
        }
    }
    variants.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    variants.dedup();
    variants
}

#[cfg(all(windows, test))]
thread_local! {
    static MAX_WINDOWS_SCAN_SCRATCH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(windows)]
fn replace_windows_bounded(text: &str, needle: &str, with: &str) -> String {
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
        {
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
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find(needle) {
        let after = &rest[i + needle.len()..];
        let bounded = after
            .chars()
            .next()
            .is_none_or(|c| c == '/' || c.is_whitespace() || matches!(c, '"' | '\'' | '`'));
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

    #[cfg(windows)]
    #[test]
    fn windows_homes_and_unc_paths_are_hidden() {
        let fleet = vec![r"C:\Users\Alice\.fleet".to_owned()];
        let user = Some(r"C:\Users\Alice");
        assert_eq!(
            hide_with(
                r"spawn C:\Users\Alice\.fleet\bin\ri.exe and c:/users/alice/.fleet/acp in \\?\C:\Users\Alice\repo",
                &fleet,
                user,
            ),
            r"spawn $FLEET_HOME\bin\ri.exe and $FLEET_HOME/acp in ~\repo"
        );
        // Doubled-backslash Debug/JSON forms and surrounding delimiters.
        assert_eq!(
            hide_with(
                r#"{"bin":"C:\\Users\\Alice\\.fleet\\ri.exe","env":"RI_HOME=C:\Users\Alice\.fleet","tag":<C:\Users\Alice>}"#,
                &fleet,
                user,
            ),
            r#"{"bin":"$FLEET_HOME\\ri.exe","env":"RI_HOME=$FLEET_HOME","tag":<~>}"#
        );
        // Prefix boundary: longer sibling names stay intact.
        assert_eq!(
            hide_with(
                r"C:\Users\Alice2\file and fooC:\Users\Alice\.fleet",
                &fleet,
                user,
            ),
            r"C:\Users\Alice2\file and fooC:\Users\Alice\.fleet"
        );
        // UNC and verbatim UNC need both non-empty server and share.
        let unc = vec![
            r"\\filesrv\team\.fleet".to_owned(),
            r"\\bareonly".to_owned(),
            r"\\?\UNC\bareonly".to_owned(),
        ];
        assert_eq!(
            hide_with(
                r"err \\filesrv\team\.fleet\a and \\?\UNC\FILESRV\TEAM\.fleet\b and \\bareonly\x",
                &unc,
                None,
            ),
            r"err $FLEET_HOME\a and $FLEET_HOME\b and \\bareonly\x"
        );
        // Multiple Windows user home spellings (USERPROFILE + distinct HOME).
        let users = vec![r"C:\Users\Alice".to_owned(), r"D:\Home\Alice".to_owned()];
        assert_eq!(
            hide_with_users(r"a C:\Users\Alice\x b D:\Home\Alice\y", &[], &users),
            r"a ~\x b ~\y"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_relative_fleet_home_and_ordinal_case_are_hidden() {
        let rel = Path::new("fleet-home-rel-check");
        let abs = std::path::absolute(rel).expect("absolute relative home");
        let prev = FLEET_HOME
            .read()
            .ok()
            .map(|h| h.clone())
            .unwrap_or_default();
        set_fleet_home(rel);
        let masked = hide(&format!("open {}\\acp\\ri.exe", abs.display()));
        if let Ok(mut homes) = FLEET_HOME.write() {
            *homes = prev;
        }
        assert_eq!(masked, r"open $FLEET_HOME\acp\ri.exe");

        // Non-ASCII ordinal case match, differing UTF-8 byte lengths, and longer-prefix boundary.
        let fleet = vec![
            "C:\\Users\\M\u{00fc}ller\\.fleet".to_owned(),
            "C:\\Users\\\u{023a}\\.fleet".to_owned(),
        ];
        let user = Some("C:\\Users\\M\u{00fc}ller");
        assert_eq!(
            hide_with(
                "a C:\\Users\\M\u{00dc}LLER\\.fleet\\x b c:/users/M\u{00dc}LLER/.fleet/y \
                 c C:\\Users\\M\u{00fc}ller2\\z d C:\\Users\\M\u{00dc}LLERS\\w \
                 e \u{1f600} C:\\Users\\\u{2c65}\\.fleet\\k",
                &fleet,
                user,
            ),
            "a $FLEET_HOME\\x b $FLEET_HOME/y \
             c C:\\Users\\M\u{00fc}ller2\\z d C:\\Users\\M\u{00dc}LLERS\\w \
             e \u{1f600} $FLEET_HOME\\k"
        );
        // Streaming scratch stays bounded by needle UTF-16 length across 2 MiB and at end of text.
        let needle = r"C:\Users\Alice\.fleet";
        let big = format!("{}{needle}", "a ".repeat(1024 * 1024));
        MAX_WINDOWS_SCAN_SCRATCH.with(|m| m.set(0));
        assert!(replace_windows_bounded(&big, needle, "$FLEET_HOME").ends_with(" $FLEET_HOME"));
        assert_eq!(
            MAX_WINDOWS_SCAN_SCRATCH.with(std::cell::Cell::get),
            needle.encode_utf16().count()
        );
        assert_eq!(
            hide_with(r"at C:\Users\Alice\.fleet", &[needle.to_owned()], None),
            "at $FLEET_HOME"
        );
    }
}
