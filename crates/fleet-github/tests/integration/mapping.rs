#![expect(
    clippy::expect_used,
    reason = "tests use fixed fixtures and a local HTTP server"
)]

use std::{collections::VecDeque, convert::Infallible, sync::Arc};

use bytes::Bytes;
use fleet_core::pull_request::{ChecksState, MergeQueuePhase, PullRequestState};
use fleet_github::{Config, GhCli, Github, GithubError, Lane, Lookup, RepoId, StaticToken, Token};
use http::{
    HeaderMap, HeaderValue, Method, Response, StatusCode, Uri,
    header::{ETAG, IF_NONE_MATCH, LINK},
};
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::Mutex, task::JoinHandle};

const GATE_FIXTURE: &str = include_str!("../fixtures/rest_gate.json");
const LOOKUP_FIXTURE: &str = include_str!("../fixtures/rest_lookup.json");
const SWEEP_FIXTURE: &str = include_str!("../fixtures/graphql_sweep.json");
const MALFORMED_SWEEP_FIXTURE: &str = include_str!("../fixtures/graphql_malformed.json");

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
    expected_state: Option<String>,
}

impl Reply {
    fn json(body: &str) -> Self {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        Self {
            status: StatusCode::OK,
            headers,
            body: body.as_bytes().to_vec(),
            expected_state: None,
        }
    }

    fn json_for_state(state: &str, body: &str) -> Self {
        let mut reply = Self::json(body);
        reply.expected_state = Some(state.to_owned());
        reply
    }

    fn with_etag(mut self, etag: &'static str) -> Self {
        self.headers.insert(ETAG, HeaderValue::from_static(etag));
        self
    }

    fn with_status(status: StatusCode) -> Self {
        Self {
            status,
            headers: HeaderMap::new(),
            body: Vec::new(),
            expected_state: None,
        }
    }

    fn with_state(mut self, state: &str) -> Self {
        self.expected_state = Some(state.to_owned());
        self
    }
}

struct RequestRecord {
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Vec<u8>,
}

struct LocalServer {
    base_url: String,
    requests: Arc<Mutex<Vec<RequestRecord>>>,
    task: JoinHandle<()>,
}

impl LocalServer {
    async fn start(replies: impl IntoIterator<Item = Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local fixture server");
        let address = listener.local_addr().expect("read local fixture address");
        let replies = Arc::new(Mutex::new(VecDeque::from_iter(replies)));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let task_replies = Arc::clone(&replies);
        let task_requests = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let replies = Arc::clone(&task_replies);
                let requests = Arc::clone(&task_requests);
                let _connection = tokio::spawn(async move {
                    let service =
                        service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                            let replies = Arc::clone(&replies);
                            let requests = Arc::clone(&requests);
                            async move {
                                let (parts, body) = request.into_parts();
                                let body = body
                                    .collect()
                                    .await
                                    .map(|collected| collected.to_bytes().to_vec())
                                    .unwrap_or_default();
                                let request_state =
                                    query_value(parts.uri.query(), "state").map(ToOwned::to_owned);
                                requests.lock().await.push(RequestRecord {
                                    method: parts.method,
                                    uri: parts.uri,
                                    headers: parts.headers,
                                    body,
                                });
                                let mut queued_replies = replies.lock().await;
                                let reply = queued_replies
                                    .iter()
                                    .position(|reply| {
                                        reply.expected_state.as_deref().is_none_or(|expected| {
                                            Some(expected) == request_state.as_deref()
                                        })
                                    })
                                    .and_then(|position| queued_replies.remove(position))
                                    .unwrap_or_else(|| {
                                        Reply::with_status(StatusCode::INTERNAL_SERVER_ERROR)
                                    });
                                let mut builder = Response::builder().status(reply.status);
                                if let Some(headers) = builder.headers_mut() {
                                    *headers = reply.headers;
                                }
                                let response = builder
                                    .body(Full::new(Bytes::from(reply.body)))
                                    .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())));
                                Ok::<_, Infallible>(response)
                            }
                        });
                    let _connection_result = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            base_url: format!("http://{address}"),
            requests,
            task,
        }
    }

    async fn requests(&self) -> Vec<RequestRecord> {
        std::mem::take(&mut *self.requests.lock().await)
    }
}

impl Drop for LocalServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn github(server: &LocalServer) -> Github {
    let config = Config {
        api_base: server.base_url.clone(),
        graphql_url: format!("{}/graphql", server.base_url),
        ..Config::default()
    };
    Github::new(
        config,
        Arc::new(StaticToken(Some(Token::new("synthetic-test-token")))),
    )
}

#[tokio::test]
async fn pr_view_pages_match_the_head_and_export_only_gh_fields() {
    struct AfterPage(Arc<Mutex<Vec<RequestRecord>>>);
    #[async_trait::async_trait]
    impl fleet_github::TokenSource for AfterPage {
        async fn token(&self) -> Result<Option<Token>, fleet_github::AuthError> {
            let initial = self.0.lock().await.is_empty();
            Ok(Some(Token::new(if initial { "first" } else { "second" })))
        }
    }

    let head = "a".repeat(40);
    let other = "b".repeat(40);
    let page = |oid: &str, commit: &str, more: bool| {
        let context = if more {
            json!({"__typename":"CheckRun", "id":"check", "name":"test", "status":"IN_PROGRESS",
                "startedAt":"2026-01-01T00:00:00Z", "completedAt":null, "conclusion":null,
                "detailsUrl":null,"checkSuite":{"workflowRun":{"workflow":{"name":"ci"}}}})
        } else {
            json!({"__typename":"StatusContext", "id":"status", "context":"deploy", "state":"SUCCESS",
                "createdAt":"2026-01-01T00:00:00Z", "targetUrl":null})
        };
        let data = json!({"data":{"viewer":{"login":"fixture-reader"},"repository":{"nameWithOwner":"Acme/Widgets","pullRequest":{
            "headRefOid":oid,"number":42,"mergeCommit":{"oid":other},"body":"omit",
            "commits":{"nodes":[{"commit":{"oid":commit,"statusCheckRollup":{"contexts":{
                "nodes":[context], "totalCount":2, "pageInfo":{"hasNextPage":more,"endCursor":"next"}
            }}}}]}
        }}}});
        Reply::json(&data.to_string())
    };
    let server = LocalServer::start([
        page(&head, &head, true),
        page(&head, &head, false),
        page(&head, &head, true),
        page(&other, &other, false),
        page(&head, &other, false),
        page(&head, &head, false),
        Reply::json(r#"{"errors":[{"message":"partial"}],"data":{"repository":null}}"#),
    ])
    .await;
    let client = github(&server);
    let repo = RepoId::new("acme", "widgets");
    let fields = ["mergeCommit".into(), "statusCheckRollup".into()];
    let current = || true;
    let read = || client.pr_view(&repo, 42, &fields, &current);
    let (login, view) = read().await.expect("two valid pages");
    assert_eq!(login, "fixture-reader");
    assert_eq!(
        Value::Object(view),
        json!({"headRefOid":head, "mergeCommit":{"oid":other},"statusCheckRollup":[
            {"__typename":"CheckRun","name":"test","status":"IN_PROGRESS","workflowName":"ci","conclusion":"",
                "startedAt":"2026-01-01T00:00:00Z","completedAt":"0001-01-01T00:00:00Z","detailsUrl":""},
            {"__typename":"StatusContext","context":"deploy","state":"SUCCESS","startedAt":"2026-01-01T00:00:00Z","targetUrl":""}
        ]})
    );
    let requests = server.requests().await;
    assert_eq!(requests.len(), 2);
    let body: Value = serde_json::from_slice(&requests[1].body).expect("query");
    assert_eq!(body["variables"]["after"], "next");
    for _ in 0..2 {
        assert_eq!(read().await, Err(GithubError::HeadChanged));
    }
    for _ in 0..2 {
        assert!(matches!(read().await, Err(GithubError::InvalidResponse(_))));
    }

    let server = LocalServer::start([page(&head, &head, true), page(&head, &head, false)]).await;
    let client = github(&server);
    let first_only = || {
        server
            .requests
            .try_lock()
            .is_ok_and(|items| items.is_empty())
    };
    assert_eq!(
        client.pr_view(&repo, 42, &fields, &first_only).await,
        Err(GithubError::NotAuthenticated)
    );
    assert_eq!(server.requests().await.len(), 1);

    let server = LocalServer::start([page(&head, &head, true), page(&head, &head, false)]).await;
    let client = Github::new(
        Config {
            graphql_url: format!("{}/graphql", server.base_url),
            token_cache: std::time::Duration::ZERO,
            ..Config::default()
        },
        Arc::new(AfterPage(Arc::clone(&server.requests))),
    );
    assert_eq!(
        client.pr_view(&repo, 42, &fields, &current).await,
        Err(GithubError::NotAuthenticated)
    );
    assert_eq!(server.requests().await.len(), 1);
}

fn query_value<'a>(query: Option<&'a str>, name: &str) -> Option<&'a str> {
    query?.split('&').find_map(|parameter| {
        let (key, value) = parameter.split_once('=')?;
        (key == name).then_some(value)
    })
}

fn same_repo_items(branches: &[&str]) -> Vec<fleet_github::SweepItem> {
    branches
        .iter()
        .map(|branch| fleet_github::SweepItem {
            repo: RepoId::new("synthetic-owner", "synthetic-repo"),
            branch: (*branch).into(),
        })
        .collect()
}

#[tokio::test]
async fn gate_maps_state_and_reuses_cached_body_and_link_on_304() {
    let mut headers = HeaderMap::new();
    headers.insert(ETAG, HeaderValue::from_static("\"synthetic-page-v1\""));
    headers.insert(
        LINK,
        HeaderValue::from_static(
            "<https://api.example.test/pulls?page=2>; rel=\"prev next\", <https://api.example.test/pulls?page=9>; rel=last",
        ),
    );
    let not_modified = Reply::with_status(StatusCode::NOT_MODIFIED);
    // A 304 may omit Link; the broker must supply the cached pagination header.
    let mut first_reply = Reply::json(GATE_FIXTURE);
    first_reply.headers = headers;
    let server = LocalServer::start([first_reply, not_modified]).await;
    let client = github(&server);
    let repo = RepoId {
        owner: "Synthetic-Owner".into(),
        name: "Synthetic-Repo".into(),
    };

    let first = client
        .gate(&repo, 1, Lane::Interactive)
        .await
        .expect("first gate page");
    assert!(!first.not_modified);
    assert!(first.has_next);
    assert_eq!(first.prs.len(), 2);
    assert_eq!(first.prs[0].state, PullRequestState::Draft);
    assert_eq!(first.prs[1].state, PullRequestState::Merged);

    let same_repo_different_case = RepoId {
        owner: "synthetic-owner".into(),
        name: "synthetic-repo".into(),
    };
    let second = client
        .gate(&same_repo_different_case, 1, Lane::Interactive)
        .await
        .expect("cached gate page");
    assert!(second.not_modified);
    assert!(second.has_next);
    assert_eq!(second.prs, first.prs);

    let requests = server.requests().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].method, Method::GET);
    let path_and_query = requests[0]
        .uri
        .path_and_query()
        .expect("request path and query")
        .as_str();
    assert!(path_and_query.contains("/repos/Synthetic-Owner/Synthetic-Repo/pulls"));
    assert!(path_and_query.contains("state=all&sort=updated&direction=desc&per_page=100&page=1"));
    assert!(requests[1].headers.contains_key(IF_NONE_MATCH));
}

#[tokio::test]
async fn lookup_owned_encodes_branch_and_maps_cold_rest_fields() {
    let server = LocalServer::start([Reply::json_for_state("open", LOOKUP_FIXTURE)]).await;
    let client = github(&server);
    let repo = RepoId::new("Synthetic-Owner", "Synthetic-Repo");
    let branch = "feature/owned?label=a&state=closed";

    let lookup = client
        .lookup_owned(&repo, branch, Lane::Interactive)
        .await
        .expect("owned branch lookup");
    let Some(pr) = lookup else {
        panic!("expected owned pull request");
    };
    assert_eq!(pr.number, 42);
    assert_eq!(pr.state, PullRequestState::Open);
    assert_eq!(pr.author.as_deref(), Some("synthetic-author"));
    assert_eq!(pr.base_ref.as_str(), "main");
    assert_eq!(pr.checks, None);
    assert_eq!(pr.merge_queue, None);
    assert_eq!(pr.body_preview, "First line 🌱 and more detail");

    let requests = server.requests().await;
    assert_eq!(requests.len(), 1);
    let request_target = requests[0]
        .uri
        .path_and_query()
        .expect("request path and query")
        .as_str();
    assert!(request_target.contains(
        "head=synthetic-owner%3Afeature%2Fowned%3Flabel%3Da%26state%3Dclosed&state=open&per_page=1"
    ));
    assert!(!request_target.contains("feature/owned?label=a&state=closed"));
}

#[tokio::test]
async fn lookup_owned_returns_none_for_empty_or_foreign_rest_results() {
    let mut foreign: Value =
        serde_json::from_str(LOOKUP_FIXTURE).expect("synthetic lookup fixture");
    foreign[0]["head"]["user"]["login"] = json!("synthetic-fork");
    foreign[0]["head"]["repo"]["owner"]["login"] = json!("synthetic-fork");
    let server = LocalServer::start([
        Reply::json_for_state("open", "[]"),
        Reply::json_for_state("all", "[]"),
        Reply::json_for_state("open", &foreign.to_string()),
    ])
    .await;
    let client = github(&server);
    let repo = RepoId::new("synthetic-owner", "synthetic-repo");

    assert_eq!(
        client
            .lookup_owned(&repo, "empty", Lane::Interactive)
            .await
            .expect("empty REST result"),
        None
    );
    assert_eq!(
        client
            .lookup_owned(&repo, "foreign", Lane::Interactive)
            .await
            .expect("foreign REST result"),
        None
    );
    let requests = server.requests().await;
    assert_eq!(requests.len(), 3);
    assert_eq!(query_value(requests[0].uri.query(), "state"), Some("open"));
    assert_eq!(query_value(requests[1].uri.query(), "state"), Some("all"));
    assert_eq!(query_value(requests[2].uri.query(), "state"), Some("open"));
}

#[tokio::test]
async fn lookup_owned_prefers_open_pr_without_fetching_newer_closed_or_merged_results() {
    let mut newer_closed: Value =
        serde_json::from_str(LOOKUP_FIXTURE).expect("synthetic lookup fixture");
    newer_closed[0]["number"] = json!(90);
    newer_closed[0]["state"] = json!("closed");
    newer_closed[0]["updated_at"] = json!("2026-11-05T08:09:10Z");

    let mut newer_merged: Value =
        serde_json::from_str(LOOKUP_FIXTURE).expect("synthetic lookup fixture");
    newer_merged[0]["number"] = json!(91);
    newer_merged[0]["state"] = json!("closed");
    newer_merged[0]["merged_at"] = json!("2026-11-06T08:09:10Z");
    newer_merged[0]["updated_at"] = json!("2026-11-06T08:09:10Z");
    let all_candidates = json!([newer_merged[0].clone(), newer_closed[0].clone()]);

    let server = LocalServer::start([
        Reply::json_for_state("open", LOOKUP_FIXTURE).with_etag("\"synthetic-open-v1\""),
        Reply::json_for_state("all", &all_candidates.to_string()),
    ])
    .await;
    let client = github(&server);
    let lookup = client
        .lookup_owned(
            &RepoId::new("synthetic-owner", "synthetic-repo"),
            "feature/owned",
            Lane::Interactive,
        )
        .await
        .expect("open-first owned lookup");
    let Some(pr) = lookup else {
        panic!("expected the older open pull request");
    };
    assert_eq!(pr.number, 42);
    assert_eq!(pr.state, PullRequestState::Open);

    let requests = server.requests().await;
    assert_eq!(requests.len(), 1, "open hit must not trigger state=all");
    assert_eq!(query_value(requests[0].uri.query(), "state"), Some("open"));
}

#[tokio::test]
async fn lookup_owned_falls_back_to_merged_all_result_with_independent_state_etags() {
    let mut merged: Value = serde_json::from_str(LOOKUP_FIXTURE).expect("synthetic lookup fixture");
    merged[0]["state"] = json!("closed");
    merged[0]["merged_at"] = json!("2026-11-06T08:09:10Z");
    merged[0]["updated_at"] = json!("2026-11-06T08:09:10Z");
    let merged_list = json!([merged[0].clone()]);

    let server = LocalServer::start([
        Reply::json_for_state("open", "[]").with_etag("\"synthetic-open-empty-v1\""),
        Reply::json_for_state("all", &merged_list.to_string()).with_etag("\"synthetic-all-v1\""),
        Reply::with_status(StatusCode::NOT_MODIFIED).with_state("open"),
        Reply::with_status(StatusCode::NOT_MODIFIED).with_state("all"),
    ])
    .await;
    let client = github(&server);
    let repo = RepoId::new("synthetic-owner", "synthetic-repo");

    for lookup in [
        client
            .lookup_owned(&repo, "feature/owned", Lane::Interactive)
            .await
            .expect("cold open-empty then all-merged lookup"),
        client
            .lookup_owned(&repo, "feature/owned", Lane::Interactive)
            .await
            .expect("cached open-empty then cached all-merged lookup"),
    ] {
        let Some(pr) = lookup else {
            panic!("expected merged pull request from state=all");
        };
        assert_eq!(pr.number, 42);
        assert_eq!(pr.state, PullRequestState::Merged);
    }

    let requests = server.requests().await;
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests
            .iter()
            .map(|request| query_value(request.uri.query(), "state"))
            .collect::<Vec<_>>(),
        [Some("open"), Some("all"), Some("open"), Some("all")]
    );
    assert!(!requests[0].headers.contains_key(IF_NONE_MATCH));
    assert!(!requests[1].headers.contains_key(IF_NONE_MATCH));
    assert_eq!(
        requests[2]
            .headers
            .get(IF_NONE_MATCH)
            .and_then(|value| value.to_str().ok()),
        Some("\"synthetic-open-empty-v1\"")
    );
    assert_eq!(
        requests[3]
            .headers
            .get(IF_NONE_MATCH)
            .and_then(|value| value.to_str().ok()),
        Some("\"synthetic-all-v1\"")
    );
}

#[tokio::test]
async fn rest_malformed_candidate_is_an_error_and_invalid_repo_cannot_inject_path() {
    let server = LocalServer::start([Reply::json("[{}]")]).await;
    let client = github(&server);
    let result = client
        .lookup_owned(
            &RepoId::new("synthetic-owner", "synthetic-repo"),
            "branch",
            Lane::Interactive,
        )
        .await;
    assert!(matches!(result, Err(GithubError::InvalidResponse(_))));

    let invalid_repo = RepoId {
        owner: "owner/other?state=open".into(),
        name: "repo".into(),
    };
    let result = client.gate(&invalid_repo, 1, Lane::Interactive).await;
    assert!(matches!(result, Err(GithubError::InvalidResponse(_))));
    assert_eq!(server.requests().await.len(), 1);
}

#[tokio::test]
async fn sweep_selects_owned_candidates_maps_queue_and_rejects_malformed_data() {
    let mut fixture: Value = serde_json::from_str(SWEEP_FIXTURE).expect("synthetic sweep fixture");
    let repository = fixture["data"]["r0"]
        .as_object_mut()
        .expect("repository object");

    let mut merged = repository["b4"]["nodes"][0].clone();
    merged["number"] = json!(75);
    merged["state"] = json!("MERGED");
    merged["isInMergeQueue"] = json!(true);
    repository.insert("b5".into(), json!({ "nodes": [] }));
    repository.insert("b5_latest".into(), json!({ "nodes": [merged] }));

    let mut queued = repository["b4"]["nodes"][0].clone();
    queued["number"] = json!(76);
    queued["mergeQueueEntry"] = json!({
        "position": 3,
        "state": "AWAITING_CHECKS",
        "estimatedTimeToMerge": 604_800,
        "enqueuedAt": "2026-11-03T08:00:00Z"
    });
    repository.insert("b6".into(), json!({ "nodes": [queued.clone()] }));
    repository.insert("b6_latest".into(), json!({ "nodes": [queued] }));

    let mut over_eta = repository["b4"]["nodes"][0].clone();
    over_eta["number"] = json!(77);
    over_eta["mergeQueueEntry"] = json!({
        "position": 4,
        "state": "LOCKED",
        "estimatedTimeToMerge": 604_801,
        "enqueuedAt": null
    });
    repository.insert("b7".into(), json!({ "nodes": [over_eta.clone()] }));
    repository.insert("b7_latest".into(), json!({ "nodes": [over_eta] }));

    let server = LocalServer::start([Reply::json(&fixture.to_string())]).await;
    let client = github(&server);
    let items = same_repo_items(&[
        "owned-open",
        "foreign-masks-owned",
        "latest-owned",
        "none",
        "queue-unknown",
        "merged",
        "queue-boundary-eta",
        "queue-over-eta",
    ]);
    let results = client.sweep(&items, Lane::Interactive).await;
    assert_eq!(results.len(), items.len());

    let Lookup::Found(open) = results[0].as_ref().expect("open candidate result") else {
        panic!("expected an owned open PR");
    };
    assert_eq!(open.number, 42);
    assert_eq!(open.state, PullRequestState::Open);
    assert_eq!(open.checks, Some(ChecksState::Passing));
    assert_eq!(open.body_preview, "Owned body 🌱");
    assert_eq!(
        results[1].as_ref().expect("foreign candidate result"),
        &Lookup::ForeignOnly
    );

    let Lookup::Found(closed) = results[2].as_ref().expect("latest candidate result") else {
        panic!("expected latest owned PR");
    };
    assert_eq!(closed.state, PullRequestState::Closed);
    assert_eq!(
        results[3].as_ref().expect("empty candidate result"),
        &Lookup::NoPr
    );

    let Lookup::Found(queue_unknown) = results[4].as_ref().expect("queue result") else {
        panic!("expected queued PR");
    };
    let queue_unknown = queue_unknown
        .merge_queue
        .expect("flag-only queue membership");
    assert_eq!(queue_unknown.phase, MergeQueuePhase::Unknown);
    assert_eq!(queue_unknown.position, None);
    assert_eq!(queue_unknown.eta_secs, None);

    let Lookup::Found(merged) = results[5].as_ref().expect("merged result") else {
        panic!("expected merged PR");
    };
    assert_eq!(merged.state, PullRequestState::Merged);
    assert_eq!(merged.merge_queue, None);

    let Lookup::Found(queue_boundary) = results[6].as_ref().expect("boundary queue result") else {
        panic!("expected queue candidate");
    };
    let queue_boundary = queue_boundary.merge_queue.expect("queue entry");
    assert_eq!(queue_boundary.phase, MergeQueuePhase::AwaitingChecks);
    assert_eq!(queue_boundary.position, Some(3));
    assert_eq!(queue_boundary.eta_secs, Some(604_800));
    assert!(queue_boundary.enqueued_at.is_some());

    let Lookup::Found(queue_over_eta) = results[7].as_ref().expect("out-of-range queue result")
    else {
        panic!("expected queue candidate");
    };
    assert_eq!(
        queue_over_eta.merge_queue.expect("queue entry").eta_secs,
        None
    );

    let malformed_server = LocalServer::start([Reply::json(MALFORMED_SWEEP_FIXTURE)]).await;
    let malformed_client = github(&malformed_server);
    let malformed = malformed_client
        .sweep(&same_repo_items(&["malformed"]), Lane::Interactive)
        .await;
    assert!(matches!(
        malformed.first(),
        Some(Err(GithubError::InvalidResponse(_)))
    ));
}

#[tokio::test]
async fn graphql_path_errors_fail_only_the_affected_branch_without_echoing_messages() {
    let mut fixture: Value = serde_json::from_str(SWEEP_FIXTURE).expect("synthetic sweep fixture");
    fixture["errors"] = json!([{
        "message": "synthetic-private-response-detail",
        "path": ["r0", "b1_latest", "nodes", 0, "title"]
    }]);
    let server = LocalServer::start([Reply::json(&fixture.to_string())]).await;
    let client = github(&server);
    let results = client
        .sweep(
            &same_repo_items(&["first", "second", "third", "fourth"]),
            Lane::Interactive,
        )
        .await;
    assert!(matches!(results[0].as_ref(), Ok(Lookup::Found(_))));
    let Err(GithubError::InvalidResponse(message)) = &results[1] else {
        panic!("expected only the aliased branch to fail");
    };
    assert!(!message.contains("synthetic-private-response-detail"));
    assert!(matches!(results[2].as_ref(), Ok(Lookup::Found(_))));
    assert!(matches!(results[3].as_ref(), Ok(Lookup::NoPr)));
}

#[tokio::test]
async fn graphql_repository_path_error_fails_only_that_repository() {
    let mut fixture: Value = serde_json::from_str(SWEEP_FIXTURE).expect("synthetic sweep fixture");
    fixture["errors"] = json!([{
        "message": "synthetic repository response detail",
        "path": ["r1"]
    }]);
    let server = LocalServer::start([Reply::json(&fixture.to_string())]).await;
    let client = github(&server);
    let items = [
        fleet_github::SweepItem {
            repo: RepoId::new("synthetic-owner", "synthetic-repo"),
            branch: "owned".into(),
        },
        fleet_github::SweepItem {
            repo: RepoId::new("another-owner", "another-repo"),
            branch: "unavailable".into(),
        },
    ];

    let results = client.sweep(&items, Lane::Interactive).await;
    assert!(matches!(results[0].as_ref(), Ok(Lookup::Found(_))));
    assert!(matches!(
        results[1].as_ref(),
        Err(GithubError::InvalidResponse(_))
    ));
}

#[tokio::test]
async fn inconsistent_repository_and_branch_error_path_does_not_fail_other_repo_branch() {
    let mut fixture: Value = serde_json::from_str(SWEEP_FIXTURE).expect("synthetic sweep fixture");
    fixture["errors"] = json!([{
        "message": "synthetic inconsistent alias path",
        "path": ["r0", "b1_latest", "nodes", 0, "title"]
    }]);
    let mut repository_one = fixture["data"]["r0"].clone();
    repository_one["b1"] = json!({ "nodes": [] });
    repository_one["b1_latest"] = json!({ "nodes": [] });
    fixture["data"]["r1"] = repository_one;
    let server = LocalServer::start([Reply::json(&fixture.to_string())]).await;
    let client = github(&server);
    let items = [
        fleet_github::SweepItem {
            repo: RepoId::new("synthetic-owner", "synthetic-repo"),
            branch: "first".into(),
        },
        fleet_github::SweepItem {
            repo: RepoId::new("another-owner", "another-repo"),
            branch: "second".into(),
        },
    ];

    let results = client.sweep(&items, Lane::Interactive).await;
    assert!(matches!(
        results[0].as_ref(),
        Err(GithubError::InvalidResponse(_))
    ));
    assert!(matches!(results[1].as_ref(), Ok(Lookup::NoPr)));
}

#[tokio::test]
async fn sweep_chunks_sixty_inputs_across_repositories_and_keeps_values_out_of_query_text() {
    let replies = (0..3).map(|_| Reply::json("{\"data\":{}}"));
    let server = LocalServer::start(replies).await;
    let client = github(&server);
    let injected_branch = "feature/secret) { viewer { login } }";
    let items: Vec<_> = (0..60)
        .map(|index| fleet_github::SweepItem {
            repo: RepoId::new(
                format!("synthetic-owner-{}", index % 3),
                format!("synthetic-repo-{}", index % 3),
            ),
            branch: if index == 0 {
                injected_branch.into()
            } else {
                format!("feature/branch-{index}").into()
            },
        })
        .collect();
    let results = client.sweep(&items, Lane::Interactive).await;
    assert_eq!(results.len(), 60);

    let requests = server.requests().await;
    assert_eq!(requests.len(), 3);
    for request in &requests {
        assert_eq!(request.method, Method::POST);
        assert_eq!(request.uri.path(), "/graphql");
        let body: Value = serde_json::from_slice(&request.body).expect("GraphQL request JSON");
        let query = body["query"].as_str().expect("GraphQL query string");
        let variables = body["variables"].as_object().expect("GraphQL variables");
        let branch_alias_count = query
            .lines()
            .filter(|line| line.contains(": pullRequests(") && !line.contains("_latest:"))
            .count();
        assert!((1..=25).contains(&branch_alias_count));
        assert!(query.contains("rateLimit { cost limit remaining resetAt }"));
        assert!(!query.contains(injected_branch));
        assert!(variables.keys().all(|name| {
            name.ends_with("_owner") || name.ends_with("_repo") || name.ends_with("_branch")
        }));
    }
    let first_body: Value = serde_json::from_slice(&requests[0].body).expect("first request JSON");
    assert_eq!(first_body["variables"]["b0_branch"], injected_branch);
    assert_eq!(
        first_body["query"]
            .as_str()
            .expect("first query")
            .matches("b0: pullRequests(")
            .count(),
        1
    );
}

#[tokio::test]
#[ignore = "live GitHub smoke; requires FLEET_LIVE_TESTS=1 and gh authentication"]
async fn live_public_repository_smoke_logs_graphql_rate_limit_cost() {
    if std::env::var("FLEET_LIVE_TESTS").as_deref() != Ok("1") {
        return;
    }
    let _subscriber_result = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_test_writer()
        .try_init();
    let client = Github::new(Config::default(), Arc::new(GhCli::new()));
    let results = client
        .sweep(
            &[fleet_github::SweepItem {
                repo: RepoId::new("rust-lang", "rust"),
                branch: "master".into(),
            }],
            Lane::Interactive,
        )
        .await;
    assert!(matches!(results.first(), Some(Ok(_))));
    let lookup = client
        .lookup_owned(
            &RepoId::new("rust-lang", "rust"),
            "master",
            Lane::Interactive,
        )
        .await;
    assert!(lookup.is_ok());
    let quota = client.quota();
    tracing::info!(core = ?quota.core, graphql = ?quota.graphql, "live GitHub rate-limit snapshot");
}
