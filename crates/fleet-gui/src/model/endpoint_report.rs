//! What a `test_endpoint` answer says to the user: one headline, the facts
//! the daemon measured, and, for a failure, the next step. Pure Rust: no GPUI.
//!
//! The copy follows Canopy's account-proxy errors: the problem first, the
//! host named, one
//! recovery step, no protocol words. Where Canopy checks a management key and
//! a version gate, fleet reports what its own gateway saw: the status, the
//! round trip, the models the upstream listed and the proxy's version.

use fleet_protocol::{EndpointTest, TestFailure};

use crate::format;

/// Models named in the one-line summary before "and n more".
const MODELS_NAMED: usize = 3;
/// The proxy version below which account tracking is incomplete (§8).
const MIN_PROXY_VERSION: u32 = 8;

/// How loudly the outcome speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    /// The endpoint answered and is usable.
    Good,
    /// It answered, but something deserves a look.
    Warning,
    /// It did not work.
    Bad,
}

/// What to show for one test.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// How it went.
    pub tone: Tone,
    /// One sentence: what happened, with the host.
    pub headline: String,
    /// The measured facts, in reading order (label, value, mono value).
    pub facts: Vec<(&'static str, String, bool)>,
    /// What to do next, for anything but a clean success.
    pub advice: Option<String>,
}

/// The host (and port) of `base_url`, for the words around it.
#[must_use]
pub fn host_of(base_url: &str) -> String {
    base_url
        .split_once("://")
        .map_or(base_url, |(_, rest)| rest)
        .split('/')
        .next()
        .unwrap_or(base_url)
        .to_owned()
}

/// The reason for a failure, from the daemon's own classification or, from a
/// daemon that predates it, from the status it reported.
#[must_use]
pub(super) fn failure_of(test: &EndpointTest) -> Option<TestFailure> {
    if test.ok {
        return None;
    }
    if let Some(failure) = test.failure {
        return Some(failure);
    }
    Some(match (test.status, test.error.is_some()) {
        (Some(401 | 403), _) => TestFailure::Unauthorized,
        (Some(404), _) => TestFailure::NotFound,
        (Some(502), _) => TestFailure::Unreachable,
        (Some(504), _) => TestFailure::Timeout,
        (Some(s), _) if (400..500).contains(&s) => TestFailure::Rejected,
        (Some(s), _) if s >= 500 => TestFailure::ServerError,
        (None, true) => TestFailure::Credentials,
        _ => TestFailure::Other,
    })
}

/// The major version in `8.0.27`.
fn major(version: &str) -> Option<u32> {
    version
        .trim_start_matches('v')
        .split('.')
        .next()?
        .parse()
        .ok()
}

fn models_line(test: &EndpointTest) -> String {
    let named: Vec<&str> = test
        .models
        .iter()
        .take(MODELS_NAMED)
        .map(String::as_str)
        .collect();
    let total = usize::try_from(test.models_total).unwrap_or(usize::MAX);
    let rest = total.saturating_sub(named.len());
    let count = format::int(test.models_total);
    if rest == 0 {
        format!("{count}: {}", named.join(", "))
    } else {
        format!("{count}: {} and {rest} more", named.join(", "))
    }
}

/// Words for `test`, a test of the profile whose address is `base_url`.
#[must_use]
pub fn report(test: &EndpointTest, base_url: &str) -> Report {
    let host = host_of(base_url);
    let mut facts: Vec<(&'static str, String, bool)> = Vec::new();
    if let Some(status) = test.status {
        facts.push(("Status", status.to_string(), true));
    }
    if test.status.is_some() || test.elapsed_ms > 0 {
        facts.push(("Round trip", format!("{} ms", test.elapsed_ms), false));
    }
    facts.push(("Request", format!("GET {}", test.path), true));
    let Some(failure) = failure_of(test) else {
        // The endpoint answered with a 2xx.
        if test.models_total > 0 {
            facts.push(("Models", models_line(test), true));
        }
        let mut advice = None;
        let mut tone = Tone::Good;
        if let Some(version) = &test.proxy_version {
            facts.push(("Proxy version", version.clone(), true));
            if major(version).is_some_and(|m| m < MIN_PROXY_VERSION) {
                tone = Tone::Warning;
                advice = Some(format!(
                    "This proxy runs version {version}. Update it to version {MIN_PROXY_VERSION} or later, or fleet cannot always tell which account served a session."
                ));
            }
        }
        return Report {
            tone,
            headline: format!("{host} answered and the key works"),
            facts,
            advice,
        };
    };
    let status = test.status.map(|s| s.to_string());
    let (headline, advice) = match failure {
        TestFailure::Credentials => (
            "fleetd could not read the key".to_owned(),
            "Check that the variable is set in fleetd's own environment, or that the file exists and is only readable by you (mode 0600). Then test again.".to_owned(),
        ),
        TestFailure::Unreachable => (
            format!("Couldn't reach {host}"),
            "Check the address and that the proxy is running. A wrong host name, a refused connection and a TLS failure look the same from here, so check the scheme (http or https) too.".to_owned(),
        ),
        TestFailure::Timeout => (
            format!("{host} did not answer in time"),
            "Check that the proxy is running and not blocked by a firewall, then test again.".to_owned(),
        ),
        TestFailure::Unauthorized => (
            format!("{host} rejected the key"),
            "That key didn't work. Check that the credential points at the proxy's client key, and that the kind (bearer token or API key) is the one it expects.".to_owned(),
        ),
        TestFailure::NotFound => (
            format!("{host} has nothing at {}", test.path),
            "The server answered, but not like a model API. Use the proxy's own address, without a path; an OpenAI-style profile ends in /v1.".to_owned(),
        ),
        TestFailure::Rejected => (
            format!(
                "{host} refused the request{}",
                status.as_deref().map_or_else(String::new, |s| format!(" ({s})"))
            ),
            "The server answered with an error for a plain model list. Check that this is the API the profile says it is.".to_owned(),
        ),
        TestFailure::ServerError => (
            format!(
                "{host} had an error{}",
                status.as_deref().map_or_else(String::new, |s| format!(" ({s})"))
            ),
            "The proxy is up but failed. Check its log, then test again.".to_owned(),
        ),
        TestFailure::Other => (
            format!("{host} did not answer like a model API"),
            "Check the address and that it serves the API the profile says it does.".to_owned(),
        ),
    };
    // An unreadable key is the one failure whose own words say more than the
    // advice: they name the source (never the value).
    if failure == TestFailure::Credentials
        && let Some(error) = &test.error
    {
        facts.push(("Detail", error.clone(), false));
    }
    Report {
        tone: Tone::Bad,
        headline,
        facts,
        advice: Some(advice),
    }
}

/// The quiet line under a profile's name: what the last test found.
#[must_use]
pub fn summary(test: &EndpointTest) -> String {
    if test.ok {
        let models = if test.models_total > 0 {
            format!(" \u{b7} {} models", format::int(test.models_total))
        } else {
            String::new()
        };
        return format!("Reachable \u{b7} {} ms{models}", test.elapsed_ms);
    }
    match failure_of(test) {
        Some(TestFailure::Credentials) => "Key unreadable",
        Some(TestFailure::Unreachable) => "Unreachable",
        Some(TestFailure::Timeout) => "Timed out",
        Some(TestFailure::Unauthorized) => "Key rejected",
        Some(TestFailure::NotFound) => "Not found at the address",
        Some(TestFailure::Rejected) => "Request refused",
        Some(TestFailure::ServerError) => "Server error",
        Some(TestFailure::Other) | None => "No usable answer",
    }
    .to_owned()
}

#[cfg(test)]
mod tests {
    use fleet_core::EndpointId;
    use fleet_core::endpoint::EndpointVia;

    use super::*;

    fn test(ok: bool, status: Option<u16>) -> EndpointTest {
        EndpointTest {
            endpoint: EndpointId::new(),
            name: "cpa-claude".into(),
            via: EndpointVia::Gateway,
            path: "/v1/models".into(),
            ok,
            status,
            elapsed_ms: 42,
            attribution: Vec::new(),
            error: None,
            failure: None,
            models: Vec::new(),
            models_total: 0,
            proxy_version: None,
        }
    }

    const URL: &str = "http://127.0.0.1:8317";

    #[test]
    fn the_host_is_what_follows_the_scheme_up_to_the_path() {
        assert_eq!(host_of("http://127.0.0.1:8317"), "127.0.0.1:8317");
        assert_eq!(host_of("https://gw.example.com/v1"), "gw.example.com");
        assert_eq!(host_of("gw.example.com"), "gw.example.com");
    }

    #[test]
    fn a_success_lists_what_was_measured_and_says_nothing_to_fix() {
        let mut t = test(true, Some(200));
        t.models = vec![
            "claude-opus-4".into(),
            "claude-sonnet-4".into(),
            "gpt-5".into(),
        ];
        t.models_total = 31;
        t.proxy_version = Some("8.0.27".into());
        let r = report(&t, URL);
        assert_eq!(r.tone, Tone::Good);
        assert_eq!(r.headline, "127.0.0.1:8317 answered and the key works");
        assert_eq!(r.advice, None);
        let fact = |l: &str| r.facts.iter().find(|f| f.0 == l).map(|f| f.1.as_str());
        assert_eq!(fact("Status"), Some("200"));
        assert_eq!(fact("Round trip"), Some("42 ms"));
        assert_eq!(fact("Request"), Some("GET /v1/models"));
        assert_eq!(
            fact("Models"),
            Some("31: claude-opus-4, claude-sonnet-4, gpt-5 and 28 more")
        );
        assert_eq!(fact("Proxy version"), Some("8.0.27"));
        assert_eq!(summary(&t), "Reachable \u{b7} 42 ms \u{b7} 31 models");
    }

    #[test]
    fn an_answer_with_no_model_list_is_still_a_success_and_names_none() {
        let t = test(true, Some(200));
        let r = report(&t, URL);
        assert_eq!(r.tone, Tone::Good);
        assert!(r.facts.iter().all(|f| f.0 != "Models"));
        assert_eq!(summary(&t), "Reachable \u{b7} 42 ms");
    }

    #[test]
    fn an_old_proxy_is_a_warning_not_a_failure() {
        let mut t = test(true, Some(200));
        t.proxy_version = Some("7.4.0".into());
        let r = report(&t, URL);
        assert_eq!(r.tone, Tone::Warning);
        let advice = r.advice.expect("advice");
        assert!(
            advice.contains("7.4.0") && advice.contains("version 8"),
            "{advice}"
        );
        t.proxy_version = Some("not-a-version".into());
        assert_eq!(report(&t, URL).tone, Tone::Good);
    }

    #[test]
    fn each_failure_names_the_host_and_one_next_step() {
        let cases = [
            (
                TestFailure::Unreachable,
                "Couldn't reach 127.0.0.1:8317",
                "proxy is running",
            ),
            (TestFailure::Timeout, "did not answer in time", "firewall"),
            (TestFailure::Unauthorized, "rejected the key", "client key"),
            (
                TestFailure::NotFound,
                "nothing at /v1/models",
                "without a path",
            ),
            (TestFailure::ServerError, "had an error", "log"),
            (
                TestFailure::Rejected,
                "refused the request",
                "API the profile says",
            ),
            (
                TestFailure::Credentials,
                "could not read the key",
                "mode 0600",
            ),
            (
                TestFailure::Other,
                "did not answer like a model API",
                "serves",
            ),
        ];
        for (failure, headline, advice) in cases {
            let mut t = test(false, Some(500));
            t.failure = Some(failure);
            let r = report(&t, URL);
            assert_eq!(r.tone, Tone::Bad, "{failure:?}");
            assert!(r.headline.contains(headline), "{failure:?}: {}", r.headline);
            let a = r.advice.expect("advice");
            assert!(a.contains(advice), "{failure:?}: {a}");
            // Never a protocol or wire name.
            let all = format!("{} {a}", r.headline);
            assert!(
                !all.contains("TestFailure") && !all.contains("EndpointTest"),
                "{all}"
            );
        }
    }

    #[test]
    fn a_daemon_without_failure_codes_is_read_from_its_status() {
        let status = |s: u16| failure_of(&test(false, Some(s)));
        assert_eq!(status(401), Some(TestFailure::Unauthorized));
        assert_eq!(status(403), Some(TestFailure::Unauthorized));
        assert_eq!(status(404), Some(TestFailure::NotFound));
        assert_eq!(status(502), Some(TestFailure::Unreachable));
        assert_eq!(status(504), Some(TestFailure::Timeout));
        assert_eq!(status(429), Some(TestFailure::Rejected));
        assert_eq!(status(503), Some(TestFailure::ServerError));
        let mut no_answer = test(false, None);
        no_answer.error = Some("environment variable `CPA_KEY` is not set".into());
        assert_eq!(failure_of(&no_answer), Some(TestFailure::Credentials));
        assert_eq!(failure_of(&test(false, None)), Some(TestFailure::Other));
        assert_eq!(failure_of(&test(true, Some(200))), None);
        // The daemon's own classification wins over the status.
        let mut t = test(false, Some(502));
        t.failure = Some(TestFailure::Timeout);
        assert_eq!(failure_of(&t), Some(TestFailure::Timeout));
    }

    #[test]
    fn the_daemons_detail_is_kept_and_a_summary_says_why() {
        let mut t = test(false, None);
        t.failure = Some(TestFailure::Credentials);
        t.error = Some("environment variable `CPA_KEY` is not set".into());
        let r = report(&t, URL);
        assert!(
            r.facts
                .iter()
                .any(|f| f.0 == "Detail" && f.1.contains("CPA_KEY"))
        );
        assert_eq!(summary(&t), "Key unreadable");
        let mut t = test(false, Some(401));
        t.failure = Some(TestFailure::Unauthorized);
        assert_eq!(summary(&t), "Key rejected");
    }
}
