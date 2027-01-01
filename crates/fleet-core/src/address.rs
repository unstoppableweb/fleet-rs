//! How the address of a repository is shown.

/// Hides what can hold a key in every `scheme://...` address in `text`: the
/// user info, the query and the fragment. An address ends at white space;
/// closing punctuation after it stays.
/// shortcut: only these parts are hidden; hide the whole address when a host needs it.
#[must_use]
pub fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for word in text.split_inclusive(char::is_whitespace) {
        let from = word.find("://").map_or(word.len(), |at| at + 3);
        let address = &word[from..];
        let authority = authority(address);
        // `user:pa/ss@host`: no port, so a password that was not encoded.
        let password = !authority.contains('@')
            && !authority.starts_with('[')
            && authority
                .split_once(':')
                .is_some_and(|(_, port)| port.contains(|c: char| !c.is_ascii_digit()));
        let cut = match address.find(['?', '#']) {
            _ if password => from,
            Some(at) => from + at + 1,
            None => word.len(),
        };
        let (shown, hidden) = word.split_at(cut);
        hide_user_info(shown, &mut out);
        let key = hidden.trim_end_matches(closes);
        out.push_str(if key.is_empty() { "" } else { "***" });
        out.push_str(&hidden[key.len()..]);
    }
    out
}

fn closes(c: char) -> bool {
    c.is_whitespace() || "'\"`:,.;)/".contains(c)
}

/// The user info and the host, without closing marks. A password can hold a quote mark.
fn authority(address: &str) -> &str {
    let end = address.find(['/', '?', '#']).unwrap_or(address.len());
    address[..end].trim_end_matches(closes)
}

fn hide_user_info(text: &str, out: &mut String) {
    let mut rest = text;
    while let Some(pos) = rest.find("://") {
        let (head, tail) = rest.split_at(pos + 3);
        out.push_str(head);
        let (authority, after) = tail.split_at(authority(tail).len());
        match authority.rfind('@') {
            // An SSH user name alone is public, and the address needs it.
            Some(at) if head.ends_with("ssh://") && !authority[..at].contains([':', '%']) => {
                out.push_str(authority);
            }
            Some(at) => {
                out.push_str("***@");
                out.push_str(&authority[at + 1..]);
            }
            None => out.push_str(authority),
        }
        rest = after;
    }
    out.push_str(rest);
}

/// One address for a list or a message, without its whole query and fragment.
/// An `@` after the host is a part of the path, or it ends a key with a raw `/`
/// or `?`. Nobody can tell, and a wrong host is worse than none: the scheme stays.
#[must_use]
pub fn shown(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    if scheme != "file" && !authority(rest).contains('@') && rest.contains('@') {
        return format!("{scheme}://***");
    }
    match url.find(['?', '#']) {
        Some(at) => format!("{}{}***", redact(&url[..at]), &url[at..=at]),
        None => redact(url),
    }
}

/// Refuses an address that comes back as [`shown`] gave it. Only an address
/// with `://`: a folder can have `***` in its name.
pub fn check_full(url: &str) -> Result<(), &'static str> {
    if url.contains("://") && url.contains("***") {
        return Err("a part of this address is hidden (`***`); give the full address again");
    }
    Ok(())
}

/// The refusal of a new address with a key. It never holds a part of the address.
pub const HOLDS_KEY: &str = "the address of a repository must not hold a password, a token, a \
    query or a fragment; sign in with Git or `gh auth login`, then give the plain address \
    (https://host/owner/repo)";

/// Refuses a new address that holds a key: what [`shown`] hides, but a plain
/// user name goes on. Not for a stored address, so what exists goes on; only Windows
/// checks it again, when a project is tried again.
pub fn check_no_key(url: &str) -> Result<(), &'static str> {
    check_no_key_with(url, false)
}

/// Refuses a stored address with a key; plain SSH names and `host:r@2` stay.
pub fn check_stored_no_key(url: &str) -> Result<(), &'static str> {
    check_no_key_with(url, true)
}

fn check_no_key_with(url: &str, stored: bool) -> Result<(), &'static str> {
    check_full(url)?;
    let url = url.trim();
    // `user@host:path`, the short form of SSH, also `[user@host:port]:path`.
    let mut parts = url.trim_start_matches('[').split([':', '/']);
    let front = parts.next().and_then(|front| front.rsplit_once('@'));
    let short = front.is_some_and(|(user, _)| is_key(user, !stored));
    let key = if let Some((scheme, rest)) = url.split_once("://") {
        let (user, rest) = match authority(rest).rsplit_once('@') {
            Some((user, _)) => (user, &rest[user.len() + 1..]),
            None => ("", rest),
        };
        let bare = format!("{scheme}://{rest}");
        let check_len = !stored || !scheme.eq_ignore_ascii_case("ssh");
        !scheme.eq_ignore_ascii_case("file") && (is_key(user, check_len) || shown(&bare) != bare)
    } else {
        // `user:key@host/r`, a URL without its scheme. One letter is a drive.
        // `https:/host/r?key` lacks a slash; `host:/r?x` is a path on an SSH host.
        url.split_once(':').is_some_and(|(host, path)| {
            let web = matches!(host.to_ascii_lowercase().as_str(), "http" | "https");
            let mut parts = path.trim_start_matches('/').split('/');
            let key = parts.next().is_some_and(|f| {
                f.split_once('@').is_some_and(|(h, _)| {
                    !stored || web || f.contains(':') || parts.next().is_some() || is_key(h, true)
                })
            });
            (web && path.contains(['?', '#']))
                || (host.len() > 1 && !host.contains(['@', '/', '\\']) && key)
        })
    };
    if key || short { Err(HOLDS_KEY) } else { Ok(()) }
}

/// Starts of tokens, from "About authentication to GitHub" and "Token overview" of GitLab.
/// shortcut: a fixed list; add a start when a host brings a new one.
const TOKEN_STARTS: &str = "ghp_ gho_ ghu_ ghs_ ghr_ github_pat_ glpat- gldt- glcbt-";

/// Whether the user part of an address is more than a name.
fn is_key(user: &str, check_len: bool) -> bool {
    (check_len && user.len() >= 40)
        || user.replace("%40", "").contains([':', '%'])
        || TOKEN_STARTS.split(' ').any(|start| user.starts_with(start))
}

#[cfg(test)]
mod tests {
    use super::{HOLDS_KEY, check_full, check_no_key, shown};

    #[test]
    fn a_shown_address_has_no_key_and_a_clean_one_is_unchanged() {
        for (url, want) in [
            ("https://made/up-key@h/r", "https://***"),
            ("https://other.example/x@h/r", "https://***"),
            ("https://made?up-key@h/r", "https://***"),
            ("https:///u:made-up-key@h/r", "https://***"),
            ("https://u:p@h/r?made-up-key", "https://***@h/r?***"),
            ("https://h/r?made-up-key/ up-key).", "https://h/r?***"),
            ("https://h/r#made-up-key/", "https://h/r#***"),
            ("ssh://u:made-up-key@h/r", "ssh://***@h/r"),
        ] {
            assert_eq!(shown(url), want);
            assert!(check_full(want).is_err());
        }
        for url in [
            "https://github.com/o/r.git",
            "ssh://git@github.com/o/r.git",
            "git@github.com:o/r.git",
            "file:///a@b/r",
        ] {
            assert_eq!(shown(url), url);
            assert!(check_full(url).is_ok());
        }
        assert!(check_full("/a/***/r").is_ok());
    }

    #[test]
    fn a_new_address_holds_no_key() {
        let refused = "https://u:made-up-key@h/r https://made-up-key:@h/r git://u:made-up-key@h/r \
            https://u%3Amade-up-key@h/r https://u:made/up-key@h/r https://made/up-key@h/r \
            https:///u:made-up-key@h/r https://ghp_made-up-key@h/r https://glpat-made-up-key@h/r \
            https://kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk@h/r https://h/r?made-up-key \
            https://h/r#made-up-key ssh://u:made-up-key@h/r user:made-up-key@h/r https:/u:p@h/r \
            ghp_made-up-key@h:o/r.git [ghp_made-up-key@h:22]:o/r ghp_made-up-key@h:o/r://x";
        for url in refused.split(' ') {
            assert_eq!(check_no_key(url), Err(HOLDS_KEY), "{url}");
        }
        for url in ["https:/h/r?made-up-key", " HTTP:/h/r#made-up-key"] {
            assert_eq!(check_no_key(url), Err(HOLDS_KEY), "{url}");
        }
        let accepted = "https://h/o/r.git https://name@h:8443/o/r.git https://x-token-auth@h/o/r \
            https://me%40work.test@h/o/r http://h/r git://h/r ssh://git@h:22/o/r git@h:o/r.git \
            git@h:~me/r@2 host:o/c# file:///a/b@c/r#1? /a/u:p@c/r?# C:\\a@b\\r.git \
            git@h:/o/r?x#y h:/o/r?x#y C:/o/r?x#y /o/https:/r?x#y https:/h/r \
            name@h:o/r [git@h:22]:o/r";
        for url in accepted.split(' ') {
            assert_eq!(check_no_key(url), Ok(()), "{url}");
        }
    }

    #[test]
    fn new_and_stored_address_key_table() {
        let (u40, h40) = ("a".repeat(40), "deadbeef".repeat(5));
        let ssh40 = format!("ssh://{u40}@ex.test/o/r.git");
        let scp40 = format!("{u40}@ex.test:o/r.git");
        let https40 = format!("https://{h40}@ex.test/o/r.git");
        let user40 = format!("user:{h40}@ex.test");
        let rows = [
            (ssh40.as_str(), false, true),
            (scp40.as_str(), false, true),
            ("ex.test:r@2", false, true),
            ("https://alice@ex.test/o/r.git", true, true),
            ("https://me%40work.test@ex.test/o/r", true, true),
            ("SSH://git@ex.test/o/r.git", true, true),
            ("file:///C:/dir/repo#1", true, true),
            (https40.as_str(), false, false),
            ("https://user:pwval@ex.test/o/r.git", false, false),
            ("ssh://user:pwval@ex.test/o/r.git", false, false),
            ("user:pwval@ex.test:o/r.git", false, false),
            ("user:pwval@ex.test/o/r.git", false, false),
            ("user:pwval@ex.test:r", false, false),
            ("https:/token@ex.test", false, false),
            ("HTTP:/token@ex.test", false, false),
            ("user:ghp_pwval@ex.test", false, false),
            (user40.as_str(), false, false),
            ("ghp_pwval@ex.test:o/r.git", false, false),
            ("[ghp_pwval@ex.test:22]:o/r", false, false),
            ("https:/ex.test/r?token=pwval", false, false),
            ("HTTP:/ex.test/r#pwval", false, false),
            ("https://ex.test/r?token=pwval", false, false),
            ("https://ex.test/r#fragval", false, false),
        ];
        let want = |ok| if ok { Ok(()) } else { Err(HOLDS_KEY) };
        for (url, new_ok, stored_ok) in rows {
            assert_eq!(check_no_key(url), want(new_ok), "{url}");
            let got = super::check_stored_no_key(url);
            assert_eq!(got, want(stored_ok), "{url}");
            if let Err(e) = got {
                assert!(!e.contains("ex.test") && !e.contains("pwval") && !e.contains("fragval"));
            }
        }
    }
}
