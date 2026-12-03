//! Request-path handling: route-token extraction, traversal rejection, and the
//! per-route allow-list.

use fleet_core::endpoint::EndpointApi;

/// Prefix every gateway URL starts with.
pub(crate) const ROUTE_PREFIX: &str = "/r/";

/// Splits `/r/<token>[/rest]` into `(token, rest)`; `rest` is empty or starts
/// with `/`. Returns `None` for any other path.
pub(crate) fn split_route(path: &str) -> Option<(&str, &str)> {
    let tail = path.strip_prefix(ROUTE_PREFIX)?;
    let end = tail.find('/').unwrap_or(tail.len());
    let token = &tail[..end];
    (!token.is_empty()).then(|| (token, &tail[end..]))
}

/// Why a forwarded path was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PathError {
    /// `.`/`..` segment, empty segment, backslash, or control character.
    Traversal,
    /// Percent-escape of a separator, dot, control, `%`, or non-ASCII byte.
    Encoded,
}

fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Validates the part of the path after the route token. The path is
/// forwarded verbatim (no re-encoding), so it must already be unambiguous for
/// any upstream: no dot segments, no empty segments, and no percent-escapes
/// that could decode into `.`, `/`, `\`, `%`, control or non-ASCII bytes.
pub(crate) fn validate_rest(rest: &str) -> Result<(), PathError> {
    if rest.is_empty() {
        return Ok(());
    }
    let bytes = rest.as_bytes();
    if bytes[0] != b'/' {
        return Err(PathError::Traversal);
    }
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            // `;` starts a matrix parameter that some servers strip
            // (`/..;/x` is `/../x` to Tomcat-style normalizers).
            b'\\' | b';' | 0..=0x1f | 0x7f => return Err(PathError::Traversal),
            b'%' => {
                let decoded = bytes
                    .get(i + 1)
                    .copied()
                    .and_then(hex)
                    .zip(bytes.get(i + 2).copied().and_then(hex))
                    .map(|(h, l)| (h << 4) | l)
                    .ok_or(PathError::Encoded)?;
                if matches!(decoded, b'.' | b'/' | b'\\' | b'%' | b';' | b'?' | b'#')
                    || !(0x21..0x7f).contains(&decoded)
                {
                    return Err(PathError::Encoded);
                }
                i += 3;
            }
            _ => i += 1,
        }
    }
    // Segment checks on the raw form (escapes of '.'/'/' are already refused).
    // A single trailing slash is fine; an empty segment elsewhere is not.
    let body = &rest[1..];
    let body = body.strip_suffix('/').unwrap_or(body);
    if rest == "/" {
        return Ok(());
    }
    for segment in body.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(PathError::Traversal);
        }
    }
    Ok(())
}

/// Which upstream paths a route may reach. Paths are matched on the part after
/// the route token (what the harness sent), at segment boundaries: the entry
/// `/v1/models` allows `/v1/models` and `/v1/models/x` but not `/v1/modelsX`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathPolicy {
    allow_all: bool,
    prefixes: Vec<String>,
}

impl PathPolicy {
    /// The default allow-list for `api`.
    ///
    /// Anthropic harnesses append `/v1/...` to their base URL. `OpenAI`
    /// harnesses append `/responses` or `/chat/completions` to a base URL that
    /// usually already ends in `/v1`, so both spellings are listed.
    #[must_use]
    pub fn for_api(api: EndpointApi) -> Self {
        let entries: &[&str] = match api {
            EndpointApi::Anthropic => &["/v1/messages", "/v1/models", "/v1/complete"],
            EndpointApi::Gemini => &["/v1beta/models"],
            EndpointApi::Unknown => &[],
            EndpointApi::OpenAiResponses => &[
                "/v1/responses",
                "/responses",
                "/v1/models",
                "/models",
                "/v1/chat/completions",
                "/chat/completions",
            ],
            EndpointApi::OpenAiChat => &[
                "/v1/chat/completions",
                "/chat/completions",
                "/v1/completions",
                "/completions",
                "/v1/embeddings",
                "/embeddings",
                "/v1/models",
                "/models",
                "/v1/responses",
                "/responses",
            ],
        };
        Self::only(entries.iter().copied())
    }

    /// Exactly these path prefixes.
    #[must_use]
    pub fn only<I, S>(prefixes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut policy = Self {
            allow_all: false,
            prefixes: Vec::new(),
        };
        for p in prefixes {
            policy = policy.with_path(p.as_ref());
        }
        policy
    }

    /// Every path (still subject to traversal rejection).
    #[must_use]
    pub fn allow_all() -> Self {
        Self {
            allow_all: true,
            prefixes: Vec::new(),
        }
    }

    /// Adds an allowed prefix.
    #[must_use]
    pub fn with_path(mut self, prefix: &str) -> Self {
        let trimmed = prefix.trim_end_matches('/');
        let mut entry = String::with_capacity(trimmed.len() + 1);
        if !trimmed.starts_with('/') {
            entry.push('/');
        }
        entry.push_str(trimmed);
        if !self.prefixes.contains(&entry) {
            self.prefixes.push(entry);
        }
        self
    }

    /// Whether `rest` (path after the route token, without query) is allowed.
    #[must_use]
    pub fn allows(&self, rest: &str) -> bool {
        if self.allow_all {
            return true;
        }
        let rest = if rest.is_empty() { "/" } else { rest };
        self.prefixes.iter().any(|p| {
            rest.strip_prefix(p.as_str())
                .is_some_and(|tail| tail.is_empty() || tail.starts_with('/'))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_route_paths() {
        assert_eq!(split_route("/r/abc"), Some(("abc", "")));
        assert_eq!(split_route("/r/abc/v1/x"), Some(("abc", "/v1/x")));
        assert_eq!(split_route("/r/"), None);
        assert_eq!(split_route("/r//v1"), None);
        assert_eq!(split_route("/x/abc"), None);
        assert_eq!(split_route("/"), None);
    }

    #[test]
    fn accepts_ordinary_paths() {
        for ok in [
            "",
            "/",
            "/v1/messages",
            "/v1/messages/",
            "/v1/models/gemini-2.5:generateContent",
            "/v1/models/a%3Ab",
            "/v1/a..b/c",
        ] {
            assert_eq!(validate_rest(ok), Ok(()), "{ok}");
        }
    }

    #[test]
    fn rejects_traversal_in_all_spellings() {
        for bad in [
            "/..",
            "/v1/../admin",
            "/v1/./messages",
            "/v1//messages",
            "//v1",
            "/v1/%2e%2e/admin",
            "/v1/%2E./admin",
            "/v1/..%2fadmin",
            "/v1/%2fadmin",
            "/v1/%5cadmin",
            "/v1\\..\\admin",
            "/v1/%252e%252e/x",
            "/v1/%00",
            "/v1/%c0%ae",
            "/v1/%zz",
            "/v1/%2",
            "v1/messages",
            "/v1/a\nb",
            "/v1/messages/..;/organizations",
            "/v1/messages;x=1/foo",
            "/v1/messages/%3B/x",
            "/v1/messages/%3b/x",
            "/v1/..%3B/organizations",
            "/v1/a%3Fb",
            "/v1/a%23b",
        ] {
            assert!(validate_rest(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn policy_matches_on_segment_boundaries() {
        let p = PathPolicy::for_api(EndpointApi::Anthropic);
        assert!(p.allows("/v1/messages"));
        assert!(p.allows("/v1/messages/count_tokens"));
        assert!(p.allows("/v1/messages/"));
        assert!(p.allows("/v1/models/claude-x"));
        assert!(!p.allows("/v1/messagesX"));
        assert!(!p.allows("/v1/organizations"));
        assert!(!p.allows("/"));
        assert!(!p.allows(""));
        let o = PathPolicy::for_api(EndpointApi::OpenAiResponses);
        assert!(o.allows("/v1/responses") && o.allows("/responses"));
        assert!(PathPolicy::allow_all().allows("/anything"));
        let c = PathPolicy::only(["custom/"]).with_path("/v1/x");
        assert!(c.allows("/custom/a") && c.allows("/v1/x") && !c.allows("/v1"));
    }
}
