//! Shared on-disk fixture format and allowlist scrubber. Raw responses never
//! reach a writer: both complete envelopes are checked before either is saved.
#![allow(
    dead_code,
    reason = "recorder and offline replay use different parts of this test support"
)]

use std::collections::{BTreeMap, BTreeSet};

use fleet_core::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Fixture {
    pub(crate) recorded_at: String,
    pub(crate) repo: FixtureRepo,
    pub(crate) branches: Vec<String>,
    pub(crate) has_next: bool,
    pub(crate) response: HttpResponse,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct FixtureRepo {
    pub(crate) owner: String,
    pub(crate) name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct HttpResponse {
    pub(crate) status: u16,
    pub(crate) headers: BTreeMap<String, String>,
    pub(crate) body: Value,
}

pub(crate) const RECORD_COMMAND: &str = "```sh\nexport CARGO_TARGET_DIR=target/agents/wt-git-pr\nFLEET_LIVE_TESTS=1 FLEET_RECORD_FIXTURES=1 FLEET_RECORD_REPO=cli/cli cargo test -p fleet-github --features record --test record record_github_fixtures -- --ignored --exact --nocapture\n```";

/// Both live-call authorization and explicit recording intent are required.
pub(crate) fn recording_enabled(record: Option<&str>, live: Option<&str>) -> bool {
    record == Some("1") && live == Some("1")
}

pub(crate) struct Scrubber {
    original: BTreeSet<String>,
    identities: BTreeMap<String, String>,
    refs: BTreeMap<String, String>,
}

impl Scrubber {
    pub(crate) fn new(owner: &str, name: &str, bodies: &[&Value], branches: &[String]) -> Self {
        let mut original = BTreeSet::from([owner.to_ascii_lowercase(), name.to_ascii_lowercase()]);
        for body in bodies {
            collect_identities(body, &mut original);
        }
        let mut identities = BTreeMap::new();
        identities.insert(owner.to_ascii_lowercase(), "octo-org".into());
        let mut next = 0;
        for value in &original {
            if identities.contains_key(value) {
                continue;
            }
            let alias = loop {
                let candidate = match next {
                    0 => "octocat".to_owned(),
                    1 => "hubot".to_owned(),
                    n => [
                        format!("anon-{n}"),
                        format!("masked-{n}"),
                        format!("zz-{n}"),
                    ]
                    .into_iter()
                    .find(|candidate| {
                        !original
                            .iter()
                            .any(|original| candidate.to_ascii_lowercase().contains(original))
                    })
                    .expect("cannot choose safe synthetic identities"),
                };
                next += 1;
                if !original
                    .iter()
                    .any(|original| candidate.to_ascii_lowercase().contains(original))
                {
                    break candidate;
                }
                // Some very short identities collide with every synthetic prefix;
                // fail closed instead of recording any source identity.
                assert!(next < 10_000, "cannot choose safe synthetic identities");
            };
            identities.insert(value.clone(), alias);
        }
        let mut scrubber = Self {
            original,
            identities,
            refs: BTreeMap::new(),
        };
        for branch in branches {
            scrubber.reference(branch);
        }
        scrubber
    }

    pub(crate) fn reference(&mut self, value: &str) -> String {
        let next = self.refs.len();
        self.refs
            .entry(value.to_owned())
            .or_insert_with(|| format!("fixture-ref-{next:03}"))
            .clone()
    }

    fn login(&self, value: &Value) -> Value {
        if value.is_null() {
            return Value::Null;
        }
        let login = value
            .get("login")
            .and_then(Value::as_str)
            .expect("response login");
        let alias = self
            .identities
            .get(&login.to_ascii_lowercase())
            .expect("collected identity");
        json!({"login": alias})
    }

    pub(crate) fn rest(&mut self, body: &Value) -> Value {
        Value::Array(
            body.as_array()
                .expect("REST list")
                .iter()
                .map(|pr| {
                    let mut out =
                        keep(pr, &["number", "state", "draft", "merged_at", "updated_at"]);
                    if let Some(value) = pr.get("title") {
                        out.insert("title".into(), text(value));
                    }
                    if let Some(value) = pr.get("body") {
                        out.insert("body".into(), text(value));
                    }
                    if pr.get("html_url").is_some() {
                        out.insert(
                            "html_url".into(),
                            json!(format!(
                                "https://github.com/octo-org/fixture-repo/pull/{}",
                                pr["number"]
                            )),
                        );
                    }
                    if let Some(value) = pr.get("user") {
                        out.insert("user".into(), self.login(value));
                    }
                    if let Some(base) = pr.get("base") {
                        out.insert(
                            "base".into(),
                            json!({"ref": self.reference(base["ref"].as_str().expect("base ref"))}),
                        );
                    }
                    let head = &pr["head"];
                    let mut safe_head = Map::new();
                    safe_head.insert(
                        "ref".into(),
                        json!(self.reference(head["ref"].as_str().expect("head ref"))),
                    );
                    if let Some(user) = head.get("user") {
                        safe_head.insert("user".into(), self.login(user));
                    }
                    if let Some(repo) = head.get("repo") {
                        safe_head.insert(
                            "repo".into(),
                            if repo.is_null() {
                                Value::Null
                            } else {
                                json!({"owner": self.login(&repo["owner"])})
                            },
                        );
                    }
                    out.insert("head".into(), Value::Object(safe_head));
                    Value::Object(out)
                })
                .collect(),
        )
    }

    pub(crate) fn graphql(&mut self, body: &Value) -> Value {
        let data = body["data"].as_object().expect("GraphQL data");
        let mut out = Map::new();
        for (alias, repo) in data {
            if alias == "rateLimit" {
                out.insert(
                    alias.clone(),
                    Value::Object(keep(repo, &["cost", "limit", "remaining", "resetAt"])),
                );
                continue;
            }
            assert!(numeric_alias(alias, 'r'), "unexpected repository alias");
            if repo.is_null() {
                out.insert(alias.clone(), Value::Null);
                continue;
            }
            let mut branches = Map::new();
            for (branch, connection) in repo.as_object().expect("repository") {
                assert!(
                    numeric_alias(branch.strip_suffix("_latest").unwrap_or(branch), 'b'),
                    "unexpected branch alias"
                );
                let nodes = connection["nodes"].as_array().expect("nodes");
                let safe_nodes = nodes.iter().map(|node| self.node(node)).collect::<Vec<_>>();
                branches.insert(branch.clone(), json!({"nodes": safe_nodes}));
            }
            out.insert(alias.clone(), Value::Object(branches));
        }
        assert!(
            body.get("errors")
                .is_none_or(|v| v.is_null() || v.as_array().is_some_and(Vec::is_empty)),
            "do not record unsuccessful GraphQL responses"
        );
        json!({"data": out})
    }

    fn node(&mut self, node: &Value) -> Value {
        let mut out = keep(
            node,
            &["number", "state", "isDraft", "updatedAt", "isInMergeQueue"],
        );
        out.insert(
            "url".into(),
            json!(format!(
                "https://github.com/octo-org/fixture-repo/pull/{}",
                node["number"]
            )),
        );
        out.insert("title".into(), text(&node["title"]));
        out.insert("body".into(), text(&node["body"]));
        out.insert(
            "baseRefName".into(),
            json!(self.reference(node["baseRefName"].as_str().expect("base ref"))),
        );
        out.insert(
            "headRefOid".into(),
            json!("0000000000000000000000000000000000000000"),
        );
        for field in ["headRepositoryOwner", "author"] {
            out.insert(field.into(), self.login(&node[field]));
        }
        let queue = &node["mergeQueueEntry"];
        out.insert(
            "mergeQueueEntry".into(),
            if queue.is_null() {
                Value::Null
            } else {
                Value::Object(keep(
                    queue,
                    &["position", "state", "estimatedTimeToMerge", "enqueuedAt"],
                ))
            },
        );
        let commits = node["commits"]["nodes"].as_array().expect("commit nodes").iter().map(|node| {
            let commit = &node["commit"];
            if commit.is_null() { return json!({"commit": null}); }
            let rollup = &commit["statusCheckRollup"];
            json!({"commit": {"statusCheckRollup": if rollup.is_null() { Value::Null } else { Value::Object(keep(rollup, &["state"])) }}})
        }).collect::<Vec<_>>();
        out.insert("commits".into(), json!({"nodes": commits}));
        Value::Object(out)
    }

    pub(crate) fn assert_scrubbed(&self, fixtures: &[&Fixture]) {
        for fixture in fixtures {
            let json = serde_json::to_value(fixture).expect("fixture serialization");
            assert_no_source_strings(&json, &self.original);
        }
    }
}

fn keep(value: &Value, fields: &[&str]) -> Map<String, Value> {
    fields
        .iter()
        .filter_map(|name| value.get(*name).map(|v| ((*name).to_owned(), v.clone())))
        .collect()
}

fn text(value: &Value) -> Value {
    match value {
        Value::String(s) => Value::String("X".repeat(s.chars().count())),
        Value::Null => Value::Null,
        _ => panic!("invalid response text"),
    }
}

fn numeric_alias(value: &str, prefix: char) -> bool {
    value
        .strip_prefix(prefix)
        .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
}

fn collect_identities(value: &Value, identities: &mut BTreeSet<String>) {
    match value {
        Value::Object(object) => {
            if let Some(login) = object.get("login").and_then(Value::as_str) {
                identities.insert(login.to_ascii_lowercase());
            }
            if object.contains_key("owner")
                && object.contains_key("full_name")
                && let Some(name) = object.get("name").and_then(Value::as_str)
            {
                identities.insert(name.to_ascii_lowercase());
            }
            for value in object.values() {
                collect_identities(value, identities);
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_identities(value, identities);
            }
        }
        _ => {}
    }
}

fn assert_no_source_strings(value: &Value, originals: &BTreeSet<String>) {
    match value {
        Value::String(s) => {
            let lower = s.to_ascii_lowercase();
            assert!(
                !originals.iter().any(|original| lower.contains(original)),
                "source identity survived scrubbing"
            );
        }
        Value::Object(object) => {
            for value in object.values() {
                assert_no_source_strings(value, originals);
            }
        }
        Value::Array(values) => {
            for value in values {
                assert_no_source_strings(value, originals);
            }
        }
        _ => {}
    }
}

/// Second-resolution UTC, used for recording provenance and replay-only quota
/// windows. The recorded GitHub timestamps themselves are never rewritten.
pub(crate) fn utc(timestamp: Timestamp) -> String {
    let seconds = timestamp.0.div_euclid(1_000);
    let mut days = seconds.div_euclid(86_400);
    let leap = |year: i64| year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let mut year = 1970;
    while days >= if leap(year) { 366 } else { 365 } {
        days -= if leap(year) { 366 } else { 365 };
        year += 1;
    }
    let months = [
        31,
        if leap(year) { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let mut month = 0;
    while days >= months[month] {
        days -= months[month];
        month += 1;
    }
    let day_seconds = seconds.rem_euclid(86_400);
    format!(
        "{year:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        month + 1,
        days + 1,
        day_seconds / 3_600,
        day_seconds / 60 % 60,
        day_seconds % 60
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "synthetic scrubber regression inputs")]
mod tests {
    use super::*;

    #[test]
    fn scrubber_is_consistent_and_drops_unread_fields_before_serializing() {
        let mut rest: Value =
            serde_json::from_str(include_str!("../fixtures/rest_gate.json")).unwrap();
        let mut graphql: Value =
            serde_json::from_str(include_str!("../fixtures/graphql_sweep.json")).unwrap();
        // Source data stays in memory; test payloads are all synthetic.
        rest.as_array_mut().unwrap().truncate(1);
        rest[0]["head"]["ref"] = json!("sensitive-person/topic");
        rest[0]["head"]["user"] =
            json!({"login":"sensitive-person", "email":"secret@example.test"});
        rest[0]["head"]["repo"] = json!({"name":"private-project", "full_name":"source-org/private-project", "owner":{"login":"source-org"}});
        rest[0]["email"] = json!("secret@example.test");
        rest[0]["node_id"] = json!("private-node-id");
        rest[0]["title"] = json!("source-org title");
        rest[0]["body"] = json!("secret@example.test body");
        // Use a single complete connection from the synthetic sweep fixture.
        let repository = graphql["data"]["r0"].as_object_mut().unwrap();
        let connection = repository
            .values()
            .find(|v| v["nodes"].as_array().is_some_and(|v| !v.is_empty()))
            .unwrap()
            .clone();
        repository.clear();
        repository.insert("b0".into(), connection.clone());
        repository.insert("b0_latest".into(), connection);
        for alias in ["b0", "b0_latest"] {
            graphql["data"]["r0"][alias]["nodes"][0]["headRepositoryOwner"] =
                json!({"login":"source-org"});
            graphql["data"]["r0"][alias]["nodes"][0]["author"] =
                json!({"login":"sensitive-person", "email":"secret@example.test"});
        }
        graphql["errors"] = Value::Null;
        let branches = vec!["sensitive-person/topic".to_owned()];
        let mut scrubber = Scrubber::new(
            "source-org",
            "private-project",
            &[&rest, &graphql],
            &branches,
        );
        let rest_safe = scrubber.rest(&rest);
        let graphql_safe = scrubber.graphql(&graphql);
        let fixture = |body| Fixture {
            recorded_at: "2026-11-07T00:00:00Z".into(),
            repo: FixtureRepo {
                owner: "octo-org".into(),
                name: "fixture-repo".into(),
            },
            branches: vec!["fixture-ref-000".into()],
            has_next: false,
            response: HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body,
            },
        };
        let rest_fixture = fixture(rest_safe);
        let graphql_fixture = fixture(graphql_safe);
        scrubber.assert_scrubbed(&[&rest_fixture, &graphql_fixture]);
        let serialized = serde_json::to_string(&rest_fixture).unwrap();
        assert!(!serialized.contains("secret@example.test"));
        assert!(!serialized.contains("node_id"));
        assert_eq!(
            rest_fixture.response.body[0]["head"]["repo"]["owner"]["login"],
            graphql_fixture.response.body["data"]["r0"]["b0"]["nodes"][0]["headRepositoryOwner"]["login"]
        );
        assert_eq!(
            rest_fixture.response.body[0]["head"]["user"]["login"],
            graphql_fixture.response.body["data"]["r0"]["b0"]["nodes"][0]["author"]["login"]
        );
    }

    #[test]
    #[should_panic(expected = "source identity survived scrubbing")]
    fn residual_source_identity_fails_closed_before_writing() {
        let scrubber = Scrubber::new("source-org", "private-project", &[], &[]);
        let fixture = Fixture {
            recorded_at: "2026-11-07T00:00:00Z".into(),
            repo: FixtureRepo {
                owner: "octo-org".into(),
                name: "fixture-repo".into(),
            },
            branches: vec![],
            has_next: false,
            response: HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: json!({"unexpected":"SOURCE-ORG"}),
            },
        };
        scrubber.assert_scrubbed(&[&fixture]);
    }

    #[test]
    fn recording_requires_both_explicit_opt_ins() {
        for (record, live, allowed) in [
            (None, None, false),
            (Some("1"), None, false),
            (None, Some("1"), false),
            (Some("1"), Some("0"), false),
            (Some("0"), Some("1"), false),
            (Some("true"), Some("1"), false),
            (Some("1"), Some("true"), false),
            (Some("1"), Some("1"), true),
        ] {
            assert_eq!(recording_enabled(record, live), allowed);
        }
    }

    #[test]
    fn utc_format_preserves_calendar_boundaries() {
        assert_eq!(utc(Timestamp(0)), "1970-01-01T00:00:00Z");
        assert_eq!(utc(Timestamp(951_827_696_000)), "2000-02-29T12:34:56Z");
    }
}
