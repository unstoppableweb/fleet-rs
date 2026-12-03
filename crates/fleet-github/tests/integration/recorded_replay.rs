#![allow(
    clippy::expect_used,
    reason = "offline replay validates fixture invariants"
)]

#[allow(
    dead_code,
    reason = "shared stub server exposes helpers for other integration suites"
)]
use crate::common;
use crate::recording;

use fleet_core::{Timestamp, pull_request::PullRequestState};
use fleet_github::{Config, Github, Lane, Lookup, RepoId, StaticToken, SweepItem, Token};
use http::StatusCode;
use recording::{Fixture, utc};
use serde_json::Value;
use std::{path::PathBuf, sync::Arc};

fn fixture_pair() -> Option<(Fixture, Fixture)> {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/recorded");
    let rest = directory.join("rest_gate.json");
    let graphql = directory.join("graphql_sweep.json");
    if !rest.exists() || !graphql.exists() {
        eprintln!(
            "SKIP recorded replay: recorded REST/GraphQL files are absent. Run the explicitly authorized recorder command in tests/fixtures/recorded/README.md."
        );
        return None;
    }
    let read = |path| {
        serde_json::from_slice::<Fixture>(&std::fs::read(path).expect("read recorded fixture"))
            .expect("decode recorded fixture")
    };
    Some((read(rest), read(graphql)))
}

fn fresh_quota_window(fixture: &mut Fixture) {
    // Preserve the recording on disk. Only expired quota windows move forward,
    // so later offline replays still exercise ledger admission and snapshots.
    let recorded_reset = fixture
        .response
        .headers
        .get("x-ratelimit-reset")
        .expect("recorded reset header")
        .parse::<i64>()
        .expect("epoch seconds");
    let now = Timestamp::now().0 / 1_000;
    if recorded_reset <= now {
        let reset = now + 3_600;
        fixture
            .response
            .headers
            .insert("x-ratelimit-reset".into(), reset.to_string());
        if let Some(rate_limit) = fixture.response.body.pointer_mut("/data/rateLimit") {
            rate_limit["resetAt"] = Value::String(utc(Timestamp(reset * 1_000)));
        }
    }
}

fn reply(fixture: &Fixture) -> common::Reply {
    let mut reply = common::Reply::json(
        StatusCode::from_u16(fixture.response.status).expect("recorded HTTP status"),
        serde_json::to_string(&fixture.response.body).expect("recorded response JSON"),
    );
    for (name, value) in &fixture.response.headers {
        reply = reply.header(name, value);
    }
    if fixture.has_next {
        reply = reply.header(
            "link",
            "<https://api.github.com/repos/octo-org/fixture-repo/pulls?page=2>; rel=\"next\"",
        );
    }
    reply
}

fn state(raw: &Value, graphql: bool) -> PullRequestState {
    if graphql {
        match raw["state"].as_str().expect("recorded PR state") {
            "MERGED" => PullRequestState::Merged,
            "CLOSED" => PullRequestState::Closed,
            "OPEN" if raw["isDraft"] == true => PullRequestState::Draft,
            "OPEN" => PullRequestState::Open,
            _ => panic!("unknown recorded GraphQL PR state"),
        }
    } else if !raw["merged_at"].is_null() {
        PullRequestState::Merged
    } else if raw["state"] == "closed" {
        PullRequestState::Closed
    } else if raw["draft"] == true {
        PullRequestState::Draft
    } else {
        PullRequestState::Open
    }
}

#[tokio::test]
async fn recorded_responses_replay_or_report_missing_recordings() {
    let Some((rest, graphql)) = fixture_pair() else {
        return;
    };
    replay_fixture_pair(rest, graphql).await;
}

async fn replay_fixture_pair(mut rest: Fixture, mut graphql: Fixture) {
    fresh_quota_window(&mut rest);
    fresh_quota_window(&mut graphql);
    assert_eq!(rest.repo.owner, graphql.repo.owner);
    assert_eq!(rest.repo.name, graphql.repo.name);
    assert_eq!(rest.branches, graphql.branches);
    let server = common::StubServer::start().await;
    server.enqueue(reply(&rest));
    server.enqueue(reply(&graphql));
    let github = Github::new(
        Config {
            api_base: server.address().into(),
            graphql_url: format!("{}/graphql", server.address()),
            ..Config::default()
        },
        Arc::new(StaticToken(Some(Token::new("offline-fixture-token")))),
    );
    let repo = RepoId::new(&rest.repo.owner, &rest.repo.name);
    let gate = github
        .gate(&repo, 1, Lane::Interactive)
        .await
        .expect("parse recorded REST gate");
    let rows = rest.response.body.as_array().expect("recorded REST list");
    assert_eq!(gate.prs.len(), rows.len());
    assert_eq!(gate.has_next, rest.has_next);
    for (pr, raw) in gate.prs.iter().zip(rows) {
        assert_eq!(u64::from(pr.number), raw["number"]);
        assert_eq!(pr.state, state(raw, false));
        assert_eq!(pr.head_ref.as_str(), raw["head"]["ref"]);
        assert_eq!(utc(pr.updated_at), raw["updated_at"]);
    }
    let number = |fixture: &Fixture, header: &str| {
        fixture.response.headers[header]
            .parse::<u64>()
            .expect("recorded quota number")
    };
    let core = github.quota().core;
    assert_eq!(core.limit, Some(number(&rest, "x-ratelimit-limit")));
    assert_eq!(core.remaining, Some(number(&rest, "x-ratelimit-remaining")));
    assert_eq!(
        core.reset.expect("REST reset").0 / 1_000,
        i64::try_from(number(&rest, "x-ratelimit-reset")).expect("epoch seconds")
    );

    let items = graphql
        .branches
        .iter()
        .map(|branch| SweepItem {
            repo: repo.clone(),
            branch: branch.into(),
        })
        .collect::<Vec<_>>();
    let results = github.sweep(&items, Lane::Interactive).await;
    assert_eq!(results.len(), items.len());
    for (index, result) in results.iter().enumerate() {
        let repository = &graphql.response.body["data"]["r0"];
        let open = &repository[format!("b{index}")]["nodes"][0];
        let latest = &repository[format!("b{index}_latest")]["nodes"][0];
        let candidate = if open.is_null() { latest } else { open };
        let parsed = result.as_ref().expect("parse recorded GraphQL branch");
        if candidate.is_null() {
            assert_eq!(parsed, &Lookup::NoPr);
            continue;
        }
        if !candidate["headRepositoryOwner"]["login"]
            .as_str()
            .is_some_and(|owner| owner.eq_ignore_ascii_case(&repo.owner))
        {
            assert_eq!(parsed, &Lookup::ForeignOnly);
            continue;
        }
        let Lookup::Found(pr) = parsed else {
            panic!("expected recorded owned PR");
        };
        assert_eq!(u64::from(pr.number), candidate["number"]);
        assert_eq!(pr.state, state(candidate, true));
        assert_eq!(pr.title, candidate["title"]);
        assert_eq!(
            pr.body_preview,
            candidate["body"]
                .as_str()
                .expect("body")
                .chars()
                .take(240)
                .collect::<String>()
        );
        assert_eq!(utc(pr.updated_at), candidate["updatedAt"]);
        assert_eq!(pr.base_ref.as_str(), candidate["baseRefName"]);
        assert_eq!(pr.author.as_deref(), candidate["author"]["login"].as_str());
    }
    assert!(matches!(results.last(), Some(Ok(Lookup::NoPr))));
    let quota = github.quota().graphql;
    let rate_limit = &graphql.response.body["data"]["rateLimit"];
    assert_eq!(quota.limit, rate_limit["limit"].as_u64());
    assert_eq!(quota.remaining, rate_limit["remaining"].as_u64());
    assert_eq!(
        utc(quota.reset.expect("GraphQL reset")),
        rate_limit["resetAt"]
    );
    assert_eq!(server.requests().len(), 2);
}

#[cfg(feature = "record")]
#[tokio::test]
async fn response_tap_captures_raw_bodies_and_only_allowed_response_headers() {
    let server = common::StubServer::start().await;
    server.enqueue(
        common::Reply::json(StatusCode::OK, " [\n ] ")
            .header("etag", "\"fixture-etag\"")
            .header("x-ratelimit-resource", "core")
            .header("x-ratelimit-limit", "5000")
            .header("x-ratelimit-remaining", "4999")
            .header("set-cookie", "do-not-capture")
            .header("authorization", "do-not-capture"),
    );
    let github = Github::new(
        Config {
            api_base: server.address().into(),
            ..Config::default()
        },
        Arc::new(StaticToken(Some(Token::new("never-format-this-token")))),
    );
    github
        .gate(
            &RepoId::new("octo-org", "fixture-repo"),
            1,
            Lane::Interactive,
        )
        .await
        .expect("stub gate");
    let captures = github.take_recorded_responses();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].status, 200);
    assert_eq!(captures[0].body.as_ref(), b" [\n ] ");
    assert_eq!(captures[0].headers["etag"], "\"fixture-etag\"");
    assert_eq!(captures[0].headers["x-ratelimit-remaining"], "4999");
    assert!(!captures[0].headers.contains_key("authorization"));
    assert!(!captures[0].headers.contains_key("set-cookie"));
    assert!(!format!("{:?}", captures[0]).contains("fixture-etag"));
    assert!(github.take_recorded_responses().is_empty());
}

#[tokio::test]
async fn synthetic_envelopes_exercise_the_replay_path_without_writing_recordings() {
    use recording::{FixtureRepo, HttpResponse, Scrubber};
    use std::collections::BTreeMap;
    let rest: Value =
        serde_json::from_str(include_str!("../fixtures/rest_gate.json")).expect("synthetic REST");
    let original: Value = serde_json::from_str(include_str!("../fixtures/graphql_sweep.json"))
        .expect("synthetic GraphQL");
    let graphql = serde_json::json!({"data": {
        "r0": {"b0": original["data"]["r0"]["b0"], "b0_latest": original["data"]["r0"]["b0_latest"],
            "b1":{"nodes":[]},"b1_latest":{"nodes":[]}},
        "rateLimit":{"cost":1,"limit":5000,"remaining":4999,"resetAt":"1970-01-01T00:00:01Z"}
    }});
    let branches = vec![
        "feature/owned".to_owned(),
        "fixture-no-such-branch".to_owned(),
    ];
    let mut scrubber = Scrubber::new(
        "synthetic-owner",
        "synthetic-repo",
        &[&rest, &graphql],
        &branches,
    );
    let branches = branches
        .iter()
        .map(|branch| scrubber.reference(branch))
        .collect::<Vec<_>>();
    let envelope = |body, resource: &str| Fixture {
        recorded_at: "1970-01-01T00:00:00Z".into(),
        repo: FixtureRepo {
            owner: "octo-org".into(),
            name: "fixture-repo".into(),
        },
        branches: branches.clone(),
        has_next: false,
        response: HttpResponse {
            status: 200,
            body,
            headers: BTreeMap::from([
                ("x-ratelimit-limit".into(), "5000".into()),
                ("x-ratelimit-remaining".into(), "4999".into()),
                ("x-ratelimit-reset".into(), "1".into()),
                ("x-ratelimit-resource".into(), resource.into()),
            ]),
        },
    };
    let rest = envelope(scrubber.rest(&rest), "core");
    let graphql = envelope(scrubber.graphql(&graphql), "graphql");
    scrubber.assert_scrubbed(&[&rest, &graphql]);
    replay_fixture_pair(rest, graphql).await;
}
