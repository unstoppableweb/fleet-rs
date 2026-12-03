//! Explicitly opt-in live recording. Never run by normal tests or live smoke.
#![allow(
    clippy::expect_used,
    reason = "recording fails closed on invalid or unsafe fixture data"
)]

mod recording;

use std::{error::Error, path::PathBuf, sync::Arc};

use fleet_core::{Timestamp, pull_request::PullRequestState};
use fleet_github::{
    AuthState, Config, GhCli, Github, Lane, Lookup, Resource, SweepItem, parse_github_remote,
};
use recording::{Fixture, FixtureRepo, HttpResponse, Scrubber, utc};
use serde_json::Value;

#[tokio::test]
#[ignore = "live fixture recording; requires FLEET_LIVE_TESTS=1, FLEET_RECORD_FIXTURES=1, record feature, and gh authentication"]
async fn record_github_fixtures() -> Result<(), Box<dyn Error>> {
    let record = std::env::var("FLEET_RECORD_FIXTURES");
    let live = std::env::var("FLEET_LIVE_TESTS");
    if !recording::recording_enabled(record.as_deref().ok(), live.as_deref().ok()) {
        eprintln!(
            "SKIP: set both FLEET_LIVE_TESTS=1 and FLEET_RECORD_FIXTURES=1 to authorize live fixture recording"
        );
        return Ok(());
    }
    let source = std::env::var("FLEET_RECORD_REPO").unwrap_or_else(|_| "cli/cli".into());
    let repo = parse_github_remote(&format!("https://github.com/{source}"))
        .ok_or("FLEET_RECORD_REPO must be a public owner/repository")?;
    let github = Github::new(Config::default(), Arc::new(GhCli::new()));
    if github.auth().await != AuthState::Ready {
        return Err("GitHub authentication unavailable".into());
    }
    let gate = github.gate(&repo, 1, Lane::Interactive).await?;
    let owned = gate
        .prs
        .iter()
        .filter(|pr| {
            pr.head_owner
                .as_ref()
                .is_some_and(|owner| owner.eq_ignore_ascii_case(&repo.owner))
        })
        .collect::<Vec<_>>();
    let mut branches = Vec::<String>::new();
    // Prefer one of each available state before filling the six-branch budget.
    for state in [
        PullRequestState::Open,
        PullRequestState::Draft,
        PullRequestState::Closed,
        PullRequestState::Merged,
    ] {
        if let Some(pr) = owned.iter().find(|pr| pr.state == state)
            && !branches.iter().any(|branch| branch == pr.head_ref)
        {
            branches.push(pr.head_ref.to_string());
        }
    }
    for pr in owned {
        if branches.len() == 6 {
            break;
        }
        if !branches.iter().any(|branch| branch == pr.head_ref) {
            branches.push(pr.head_ref.to_string());
        }
    }
    branches.push(format!(
        "fleet-fixture-no-such-branch-{:016x}",
        rand::random::<u64>()
    ));
    let items = branches
        .iter()
        .map(|branch| SweepItem {
            repo: repo.clone(),
            branch: branch.into(),
        })
        .collect::<Vec<_>>();
    let results = github.sweep(&items, Lane::Interactive).await;
    if results.iter().any(Result::is_err) {
        return Err("GraphQL recording failed; no fixtures written".into());
    }
    if !matches!(results.last(), Some(Ok(Lookup::NoPr))) {
        return Err("generated no-PR branch unexpectedly exists; retry recording".into());
    }
    let mut captured = github.take_recorded_responses();
    let graphql = captured
        .iter()
        .rposition(|response| response.resource == Resource::Graphql && response.status == 200)
        .map(|index| captured.remove(index))
        .ok_or("no successful raw GraphQL response captured")?;
    let rest = captured
        .iter()
        .rposition(|response| response.resource == Resource::Core && response.status == 200)
        .map(|index| captured.remove(index))
        .ok_or("no successful raw REST response captured")?;
    let rest_body: Value = serde_json::from_slice(&rest.body)?;
    let graphql_body: Value = serde_json::from_slice(&graphql.body)?;
    let mut scrubber = Scrubber::new(
        &repo.owner,
        &repo.name,
        &[&rest_body, &graphql_body],
        &branches,
    );
    let safe_branches = branches
        .iter()
        .map(|branch| scrubber.reference(branch))
        .collect::<Vec<_>>();
    let recorded_at = utc(Timestamp::now());
    let fixture = |response: fleet_github::RecordedResponse, body, has_next| Fixture {
        recorded_at: recorded_at.clone(),
        repo: FixtureRepo {
            owner: "octo-org".into(),
            name: "fixture-repo".into(),
        },
        branches: safe_branches.clone(),
        has_next,
        response: HttpResponse {
            status: response.status,
            headers: response.headers,
            body,
        },
    };
    let rest = fixture(rest, scrubber.rest(&rest_body), gate.has_next);
    let graphql = fixture(graphql, scrubber.graphql(&graphql_body), false);
    scrubber.assert_scrubbed(&[&rest, &graphql]);
    // Both complete, scrubbed documents are validated before opening any file.
    let rest_bytes = serde_json::to_vec_pretty(&rest)?;
    let graphql_bytes = serde_json::to_vec_pretty(&graphql)?;
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/recorded");
    std::fs::create_dir_all(&directory)?;
    std::fs::write(directory.join("rest_gate.json"), rest_bytes)?;
    std::fs::write(directory.join("graphql_sweep.json"), graphql_bytes)?;
    std::fs::write(
        directory.join("README.md"),
        format!(
            "# Recorded GitHub responses\n\nRecorded on {} from a public repository using `GhCli` and the real `Github` broker.\n\n{}\n\nThe recorder captured raw REST gate and GraphQL response bodies in memory. Before writing, one deterministic identity map scrubbed both responses. Repository URLs, owners, logins, branch names, titles, bodies and head object IDs are synthetic. Emails, avatars, user URLs, node IDs and unread fields are dropped. States, timestamps, numbers, merge queue/check structures, rateLimit and selected response headers are retained. No request headers or credentials were captured. Original identity strings are checked before either JSON file is written. The source repository name is intentionally omitted.\n\nReplay tests never call GitHub; they move only expired quota reset times into a fresh window in memory. The recorded files remain unchanged. Synthetic fixtures in the parent directory remain separate edge-case coverage.\n",
            &recorded_at[..10],
            recording::RECORD_COMMAND
        ),
    )?;
    eprintln!(
        "Recorded scrubbed REST gate and GraphQL sweep fixtures ({} branches)",
        branches.len()
    );
    Ok(())
}
