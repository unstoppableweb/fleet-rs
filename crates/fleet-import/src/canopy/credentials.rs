//! Spotting values that may be credentials.
//!
//! The importer never writes an environment value or a header value, so these
//! checks only matter for **command-line arguments**, where a token can sit
//! next to ordinary words (`--token abc`, `--api-key=abc`, or a bare key).
//! They err on the side of replacing too much: a replaced argument costs the
//! user one variable to set, a copied one leaks a credential into a file.

/// Words in a flag name that mean its value is a credential.
const SECRET_WORDS: &[&str] = &[
    "token",
    "secret",
    "password",
    "passwd",
    "apikey",
    "accesskey",
    "privatekey",
    "credential",
    "bearer",
    "authorization",
];

/// Words that mean a credential only as a whole segment of a name
/// (`--key`, `AUTH`, `session_cookie`): as substrings they would catch
/// `monkey`, `author` and `compat`.
const SECRET_SEGMENTS: &[&str] = &["key", "auth", "pat", "cookie", "session"];

/// Segments that make a name a *reference* to a credential, not the
/// credential (`--key-file`, `SESSION_ID`, `AUTH_URL`). Only consulted for
/// [`SECRET_SEGMENTS`]; the long words above are always secret.
const REFERENCE_SEGMENTS: &[&str] = &[
    "file", "path", "dir", "name", "id", "url", "host", "port", "type", "mode", "format",
];

/// Prefixes of well-known credential formats.
const TOKEN_PREFIXES: &[&str] = &[
    "sk-",
    "sk_",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "glpat-",
    "xoxb-",
    "xoxp-",
    "xoxa-",
    "xoxs-",
    "xapp-",
    "AKIA",
    "ASIA",
    "AIza",
    "ya29.",
    "npm_",
    "pat-",
    "pk_",
    "rk_",
];

/// Whether a flag or variable name (`--api-key`, `-token`, `SESSION_COOKIE`)
/// says its value is a credential.
#[must_use]
pub(super) fn is_secret_flag(flag: &str) -> bool {
    let name = flag.trim_start_matches('-');
    let squashed: String = name
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect();
    if squashed.is_empty() {
        return false;
    }
    if SECRET_WORDS.iter().any(|word| squashed.contains(word)) {
        return true;
    }
    let segments = segments(name);
    segments
        .iter()
        .any(|s| SECRET_SEGMENTS.contains(&s.as_str()))
        && !segments
            .iter()
            .any(|s| REFERENCE_SEGMENTS.contains(&s.as_str()))
}

/// The lower-case words of a name: split at anything that is not a letter or
/// digit and at a lower-to-upper case change (`sessionKey` -> `session`,
/// `key`).
fn segments(name: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut after_lower = false;
    for c in name.chars() {
        if !c.is_ascii_alphanumeric() {
            if !current.is_empty() {
                out.push(std::mem::take(&mut current));
            }
            after_lower = false;
            continue;
        }
        if c.is_ascii_uppercase() && after_lower && !current.is_empty() {
            out.push(std::mem::take(&mut current));
        }
        current.push(c.to_ascii_lowercase());
        after_lower = c.is_ascii_lowercase();
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

/// Whether a flag introduces an HTTP header (`-H`, `--header`, `--headers`),
/// whose value is `Name: value` and carries credentials by nature.
#[must_use]
pub(super) fn is_header_flag(flag: &str) -> bool {
    flag == "-H"
        || ["--header", "--headers"]
            .iter()
            .any(|f| flag.eq_ignore_ascii_case(f))
}

/// Whether a value is only a reference to an environment variable
/// (`${NAME}`, `$NAME`): nothing to hide, and the user's own setup.
#[must_use]
pub(super) fn is_env_reference(value: &str) -> bool {
    let value = value.trim();
    let name = value
        .strip_prefix("${")
        .and_then(|v| v.strip_suffix('}'))
        .or_else(|| value.strip_prefix('$'));
    name.is_some_and(|n| !n.is_empty() && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
}

/// Byte ranges of the words of a shell-like string: split at whitespace that
/// is not inside quotes.
#[must_use]
pub(super) fn shell_tokens(text: &str) -> Vec<std::ops::Range<usize>> {
    let mut tokens = Vec::new();
    let mut start = None;
    let mut quote = None;
    for (at, c) in text.char_indices() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '"' | '\'') => {
                quote = Some(c);
                start.get_or_insert(at);
            }
            (None, c) if c.is_whitespace() => {
                if let Some(from) = start.take() {
                    tokens.push(from..at);
                }
            }
            (None, _) => {
                start.get_or_insert(at);
            }
        }
    }
    if let Some(from) = start {
        tokens.push(from..text.len());
    }
    tokens
}

/// `token` with the userinfo, query string and fragment of the first URL in
/// it removed; `None` when there is no URL or nothing in it to remove. Text
/// before the URL (`--url=`) and a closing quote after it are kept.
#[must_use]
pub(super) fn redact_url(token: &str) -> Option<String> {
    let at = token.find("://")?;
    let scheme_start = token[..at]
        .char_indices()
        .rev()
        .find(|(_, c)| !(c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-')))
        .map_or(0, |(i, c)| i + c.len_utf8());
    if scheme_start == at {
        return None;
    }
    let (head, url) = token.split_at(scheme_start);
    let body = at + 3 - scheme_start;
    let trimmed = url.trim_end_matches(['"', '\'']);
    let tail = &url[trimmed.len()..];
    let (scheme, rest) = trimmed.split_at(body.min(trimmed.len()));
    let (location, query) = rest
        .find(['?', '#'])
        .map_or((rest, false), |i| (&rest[..i], true));
    let (authority, path) = location
        .split_once('/')
        .map_or((location, None), |(a, p)| (a, Some(p)));
    let (host, userinfo) = authority
        .rsplit_once('@')
        .map_or((authority, false), |(_, h)| (h, true));
    if !query && !userinfo {
        return None;
    }
    let path = path.map(|p| format!("/{p}")).unwrap_or_default();
    Some(format!("{head}{scheme}{host}{path}{tail}"))
}

/// Whether a bare value looks like a credential by its shape.
#[must_use]
pub(super) fn looks_like_credential(value: &str) -> bool {
    let value = value.trim();
    if value.len() < 8 || value.contains(char::is_whitespace) {
        return false;
    }
    if TOKEN_PREFIXES.iter().any(|p| value.starts_with(p)) {
        return true;
    }
    if has_url_password(value) || is_jwt(value) {
        return true;
    }
    // A long run of token characters with letters and digits and none of the
    // separators that paths, package names and URLs carry.
    value.len() >= 32
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '+' | '=' | '~'))
        && value.chars().any(|c| c.is_ascii_digit())
        && value.chars().any(|c| c.is_ascii_alphabetic())
}

/// `scheme://user:password@host`.
fn has_url_password(value: &str) -> bool {
    value.split_once("://").is_some_and(|(_, rest)| {
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        authority
            .rsplit_once('@')
            .is_some_and(|(userinfo, _)| userinfo.contains(':'))
    })
}

/// Three dot-separated base64url segments starting with a JSON header.
fn is_jwt(value: &str) -> bool {
    let mut parts = value.split('.');
    let (Some(head), Some(body), Some(sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    head.starts_with("eyJ")
        && [head, body, sig].iter().all(|p| {
            !p.is_empty()
                && p.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '='))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_flags_are_recognised_whatever_the_spelling() {
        for flag in [
            "--token",
            "--api-key",
            "--API_KEY",
            "-password",
            "--bearer-token",
            "--client-secret",
        ] {
            assert!(is_secret_flag(flag), "{flag}");
        }
        for flag in ["--port", "--verbose", "--keyfile", "--config", "-y", "--"] {
            assert!(!is_secret_flag(flag), "{flag}");
        }
    }

    #[test]
    fn credential_shapes_are_caught() {
        // Split, so that no tool takes these made-up values for real ones.
        for value in [
            concat!("sk-", "abcdefghijklmnop"),
            "ghp_0123456789abcdef",
            concat!("xoxb-", "1234-5678-abcd"),
            concat!("AKIA", "IOSFODNN7EXAMPLE"),
            "https://user:hunter2@host.test/x",
            concat!("eyJ", "hbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln"),
            "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
        ] {
            assert!(looks_like_credential(value), "{value}");
        }
    }

    #[test]
    fn ordinary_arguments_are_left_alone() {
        for value in [
            "-y",
            "--port=8080",
            "@modelcontextprotocol/server-filesystem",
            "/usr/local/bin/server",
            "https://example.test/mcp",
            "https://user@host.test/x",
            "some words here",
            "short",
            "filesystem-server-with-a-long-descriptive-name-and-no-digits",
        ] {
            assert!(!looks_like_credential(value), "{value}");
        }
    }

    #[test]
    fn short_secret_words_match_whole_segments_only() {
        for name in [
            "--key",
            "--ssh-key",
            "--sessionKey",
            "AUTH",
            "--auth",
            "--pat",
            "GITHUB_PAT",
            "--cookie",
            "SESSION_COOKIE",
            "--session",
        ] {
            assert!(is_secret_flag(name), "{name}");
        }
        for name in [
            "monkey",
            "--keyboard",
            "--keyfile",
            "--key-file",
            "--author",
            "--path",
            "SESSION_ID",
            "AUTH_URL",
            "--compat",
            "--patch",
        ] {
            assert!(!is_secret_flag(name), "{name}");
        }
    }

    #[test]
    fn header_flags_and_env_references() {
        for flag in ["-H", "--header", "--Headers"] {
            assert!(is_header_flag(flag), "{flag}");
        }
        assert!(!is_header_flag("-h"));
        assert!(!is_header_flag("--header-file"));
        for reference in ["${TOKEN}", "$TOKEN", " ${A_1} "] {
            assert!(is_env_reference(reference), "{reference}");
        }
        for value in ["abc", "${}", "$", "${A}b", "prefix${A}"] {
            assert!(!is_env_reference(value), "{value}");
        }
    }

    #[test]
    fn shell_words_respect_quotes() {
        let text = r#"A=1  B="x y" 'z' tail"#;
        let words: Vec<&str> = shell_tokens(text).into_iter().map(|r| &text[r]).collect();
        assert_eq!(words, ["A=1", r#"B="x y""#, "'z'", "tail"]);
        assert_eq!(shell_tokens("  ").len(), 0);
    }

    #[test]
    fn urls_lose_userinfo_query_and_fragment() {
        assert_eq!(
            redact_url("https://u:p@h.test/a/b?k=v#f").as_deref(),
            Some("https://h.test/a/b")
        );
        assert_eq!(
            redact_url("--url=postgres://u:p@h.test/db").as_deref(),
            Some("--url=postgres://h.test/db")
        );
        assert_eq!(
            redact_url("'https://h.test?token=x'").as_deref(),
            Some("'https://h.test'")
        );
        // A multi-byte character in front of the scheme is not cut in half.
        assert_eq!(
            redact_url("é=https://u:p@h.test/x").as_deref(),
            Some("é=https://h.test/x")
        );
        for untouched in [
            "https://h.test/a",
            "plain",
            "://x",
            "C:\\x",
            "me@h.test:o/r",
        ] {
            assert_eq!(redact_url(untouched), None, "{untouched}");
        }
    }
}
