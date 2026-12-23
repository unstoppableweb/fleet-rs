#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "integration tests use fixed fixtures and assert their setup"
)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use fleet_core::Timestamp;
use fleet_github::{
    AuthState, Config, Github, GithubError, Lane, Pace, RepoId, Resource, StaticToken, SweepItem,
    Token, TokenSource,
};
use http::StatusCode;
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::common::{Reply, StubServer};

const TEST_TOKEN: &str = "synthetic-test-credential";

fn client(server: &StubServer) -> Github {
    client_with_source(server, Arc::new(StaticToken(Some(Token::new(TEST_TOKEN)))))
}

fn client_with_source(server: &StubServer, source: Arc<dyn TokenSource>) -> Github {
    let config = Config {
        api_base: server.address().to_owned(),
        graphql_url: format!("{}/graphql", server.address()),
        ..Config::default()
    };
    Github::new(config, source)
}

fn repo() -> RepoId {
    RepoId::new("acme", "widgets")
}

async fn gate(
    client: &Github,
    page: u32,
    lane: Lane,
) -> Result<fleet_github::GatePage, GithubError> {
    client.gate(&repo(), page, lane).await
}

#[tokio::test]
async fn conditional_304_returns_cached_json_and_link_headers() {
    let server = StubServer::start().await;
    server.enqueue(
        Reply::json(StatusCode::OK, "[]")
            .header("etag", "\"test-v1\"")
            .header(
                "link",
                "<https://example.test/page=2>; rel=\"next\", <https://example.test/page=3>; rel=\"last\"",
            ),
    );
    server.enqueue(Reply::json(StatusCode::NOT_MODIFIED, ""));
    let github = client(&server);

    let first = gate(&github, 1, Lane::Interactive)
        .await
        .expect("first page");
    let second = gate(&github, 1, Lane::Interactive)
        .await
        .expect("conditional page");

    assert!(!first.not_modified);
    assert!(first.has_next);
    assert!(second.not_modified);
    assert!(second.has_next, "cached Link metadata must survive a 304");
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].method, http::Method::GET);
    assert!(requests[0].headers.get("if-none-match").is_none());
    assert_eq!(
        requests[1]
            .headers
            .get("if-none-match")
            .and_then(|value| value.to_str().ok()),
        Some("\"test-v1\"")
    );
    assert!(has_test_authorization(&requests[0]));
}

#[tokio::test]
async fn cacheless_304_retries_once_without_conditional_header() {
    let server = StubServer::start().await;
    server.enqueue(Reply::json(StatusCode::NOT_MODIFIED, ""));
    server.enqueue(Reply::json(StatusCode::OK, "[]"));
    let github = client(&server);

    let result = gate(&github, 1, Lane::Interactive)
        .await
        .expect("unconditional retry");

    assert!(!result.not_modified);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests
            .iter()
            .all(|request| request.headers.get("if-none-match").is_none())
    );
}

#[tokio::test]
async fn a_200_without_an_etag_evicts_the_old_representation() {
    let server = StubServer::start().await;
    server.enqueue(Reply::json(StatusCode::OK, "[]").header("etag", "\"test-v1\""));
    server.enqueue(Reply::json(StatusCode::OK, "[]"));
    server.enqueue(Reply::json(StatusCode::NOT_MODIFIED, ""));
    server.enqueue(Reply::json(StatusCode::OK, "[]"));
    let github = client(&server);

    for _ in 0..3 {
        gate(&github, 1, Lane::Interactive)
            .await
            .expect("page read or fallback");
    }

    let requests = server.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[1]
            .headers
            .get("if-none-match")
            .and_then(|value| value.to_str().ok()),
        Some("\"test-v1\"")
    );
    assert!(requests[2].headers.get("if-none-match").is_none());
    assert!(requests[3].headers.get("if-none-match").is_none());
}

#[derive(Clone)]
struct MutableToken(Arc<Mutex<Option<Token>>>);

#[async_trait::async_trait]
impl TokenSource for MutableToken {
    async fn token(&self) -> Result<Option<Token>, fleet_github::AuthError> {
        Ok(self.0.lock().clone())
    }
}

#[tokio::test]
async fn pr_view_does_not_retry_with_a_replacement_account() {
    struct Rotate(Mutex<Option<Token>>);
    #[async_trait::async_trait]
    impl TokenSource for Rotate {
        async fn token(&self) -> Result<Option<Token>, fleet_github::AuthError> {
            Ok(self.0.lock().replace(Token::new("synthetic-next")))
        }
    }
    let server = StubServer::start().await;
    server.enqueue(Reply::json(StatusCode::UNAUTHORIZED, "{}"));
    server.enqueue(Reply::json(StatusCode::TOO_MANY_REQUESTS, "{}").header("retry-after", "60"));
    let github = client_with_source(
        &server,
        Arc::new(Rotate(Mutex::new(Some(Token::new(TEST_TOKEN))))),
    );
    let result = github.pr_view(&repo(), 42, &["title".into()]).await;
    assert_eq!(server.requests().len(), 1);
    assert!(matches!(result, Err(GithubError::NotAuthenticated)));
}

#[tokio::test]
async fn token_generation_change_clears_etags_and_scopes_authorization() {
    let server = StubServer::start().await;
    let reset = (Timestamp::now().0.div_euclid(1000) + 90).to_string();
    server.enqueue(quota_reply(40, &reset).header("etag", "\"test-v1\""));
    server.enqueue(Reply::json(StatusCode::OK, "[]"));
    let token = Arc::new(Mutex::new(Some(Token::new("synthetic-old-token"))));
    let source = Arc::new(MutableToken(Arc::clone(&token)));
    let config = Config {
        api_base: server.address().to_owned(),
        graphql_url: format!("{}/graphql", server.address()),
        token_cache: Duration::ZERO,
        ..Config::default()
    };
    let github = Github::new(config, source);

    gate(&github, 1, Lane::Interactive)
        .await
        .expect("initial read");
    assert_eq!(github.quota().core.remaining, Some(40));
    *token.lock() = Some(Token::new("synthetic-new-token"));
    gate(&github, 1, Lane::Interactive)
        .await
        .expect("read with new token");

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(has_authorization(
        &requests[0],
        "Bearer synthetic-old-token"
    ));
    assert!(has_authorization(
        &requests[1],
        "Bearer synthetic-new-token"
    ));
    assert!(requests[1].headers.get("if-none-match").is_none());
    assert_eq!(github.quota().core.remaining, None);

    server.enqueue(Reply::json(StatusCode::UNAUTHORIZED, "{}"));
    server.enqueue(Reply::json(
        StatusCode::OK,
        json!({"data":{"repository":{
            "nameWithOwner":"acme/widgets", "pullRequest":{"number":42,"headRefOid":"a".repeat(40)}
        }}})
        .to_string(),
    ));
    assert_eq!(
        github.pr_view(&repo(), 42, &["number".into()]).await,
        Err(GithubError::NotAuthenticated)
    );
    assert_eq!(server.requests().len(), 4);
}

#[derive(Clone)]
struct CountingToken {
    calls: Arc<std::sync::atomic::AtomicUsize>,
    reject: bool,
}

#[async_trait::async_trait]
impl TokenSource for CountingToken {
    async fn token(&self) -> Result<Option<Token>, fleet_github::AuthError> {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.reject {
            Err(fleet_github::AuthError::Unavailable)
        } else {
            Ok(None)
        }
    }
}

#[tokio::test]
async fn missing_and_unavailable_auth_states_are_cached_as_no_token() {
    for reject in [false, true] {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = Arc::new(CountingToken {
            calls: Arc::clone(&calls),
            reject,
        });
        let github = Github::new(Config::default(), source);

        assert_eq!(github.auth().await, AuthState::NoToken);
        assert_eq!(github.auth().await, AuthState::NoToken);
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    }
}

#[derive(Clone)]
struct CancelFirstToken {
    calls: Arc<std::sync::atomic::AtomicUsize>,
    started: Arc<Notify>,
}

#[async_trait::async_trait]
impl TokenSource for CancelFirstToken {
    async fn token(&self) -> Result<Option<Token>, fleet_github::AuthError> {
        if self
            .calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            == 0
        {
            self.started.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(Some(Token::new("synthetic-after-cancel")))
    }
}

#[tokio::test]
async fn cancelling_auth_refresh_releases_waiters() {
    let source = Arc::new(CancelFirstToken {
        calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        started: Arc::new(Notify::new()),
    });
    let github = Github::new(Config::default(), source.clone());
    let refresh_client = github.clone();
    let refresh = tokio::spawn(async move { refresh_client.auth().await });
    source.started.notified().await;
    refresh.abort();
    let _ = refresh.await;

    let state = tokio::time::timeout(Duration::from_millis(100), github.auth())
        .await
        .expect("the cancelled refresh must not wedge auth");
    assert_eq!(state, AuthState::Ready);
    assert_eq!(source.calls.load(std::sync::atomic::Ordering::Relaxed), 2);
}

#[tokio::test]
async fn quota_ledger_ignores_older_windows_replaces_same_window_and_expires() {
    let server = StubServer::start().await;
    let reset = (Timestamp::now().0.div_euclid(1000) + 90).to_string();
    let old_reset = (reset.parse::<i64>().expect("reset epoch") - 20).to_string();
    server.enqueue(quota_reply(40, &reset));
    server.enqueue(quota_reply(0, &old_reset));
    server.enqueue(quota_reply(60, &reset));
    server.enqueue(quota_reply(5, &reset));
    let github = client(&server);

    gate(&github, 1, Lane::Interactive)
        .await
        .expect("initial quota");
    assert_eq!(github.quota().core.remaining, Some(40));
    gate(&github, 2, Lane::Interactive)
        .await
        .expect("stale quota");
    assert_eq!(github.quota().core.remaining, Some(40));
    gate(&github, 3, Lane::Interactive)
        .await
        .expect("same-window update");
    assert_eq!(github.quota().core.remaining, Some(60));
    gate(&github, 4, Lane::Interactive)
        .await
        .expect("low quota");

    let quota = github.quota().core;
    assert_eq!(quota.remaining, Some(5));
    let reset_at = quota.reset.expect("quota reset");
    assert_eq!(
        github.pace(Lane::Background, Resource::Core),
        Pace::Stopped { until: reset_at }
    );
    assert_eq!(github.pace(Lane::Interactive, Resource::Core), Pace::Slower);
    assert_eq!(
        github.pace_for(
            Resource::Core,
            Lane::Background,
            Timestamp(reset_at.0.saturating_add(1)),
        ),
        Pace::Normal
    );
}

#[tokio::test]
async fn a_304_does_not_replace_quota_headers() {
    let server = StubServer::start().await;
    let reset = (Timestamp::now().0.div_euclid(1000) + 90).to_string();
    server.enqueue(quota_reply(42, &reset).header("etag", "\"quota-v1\""));
    server.enqueue(quota_reply(1, &reset).with_status(StatusCode::NOT_MODIFIED));
    let github = client(&server);

    gate(&github, 1, Lane::Interactive)
        .await
        .expect("initial quota");
    gate(&github, 1, Lane::Interactive)
        .await
        .expect("cached response");
    assert_eq!(github.quota().core.remaining, Some(42));
}

fn quota_reply(remaining: u64, reset: &str) -> Reply {
    Reply::json(StatusCode::OK, "[]")
        .header("x-ratelimit-resource", "core")
        .header("x-ratelimit-limit", "100")
        .header("x-ratelimit-remaining", &remaining.to_string())
        .header("x-ratelimit-reset", reset)
}

trait ReplyStatus {
    fn with_status(self, status: StatusCode) -> Self;
}

impl ReplyStatus for Reply {
    fn with_status(mut self, status: StatusCode) -> Self {
        self.status = status;
        self
    }
}

#[tokio::test]
async fn retry_after_precedes_primary_headers_and_background_fails_fast() {
    let server = StubServer::start().await;
    server.enqueue(
        Reply::json(StatusCode::TOO_MANY_REQUESTS, r#"{"message":"secondary"}"#)
            .header("retry-after", "2")
            .header("x-ratelimit-resource", "core")
            .header("x-ratelimit-limit", "100")
            .header("x-ratelimit-remaining", "0")
            .header(
                "x-ratelimit-reset",
                &(Timestamp::now().0.div_euclid(1000) + 10).to_string(),
            ),
    );
    server.enqueue(Reply::json(StatusCode::OK, "[]"));
    let github = client(&server);
    let before = Timestamp::now();

    let first = gate(&github, 1, Lane::Background).await;
    assert!(matches!(
        first,
        Err(GithubError::RateLimited {
            retry_at,
            secondary: true,
        }) if retry_at.0 >= before.0.saturating_add(2_000)
            && retry_at.0 < before.0.saturating_add(3_000)
    ));
    let second = gate(&github, 2, Lane::Background).await;
    assert!(matches!(
        second,
        Err(GithubError::RateLimited {
            secondary: true,
            ..
        })
    ));
    assert_eq!(
        server.requests().len(),
        1,
        "paused background work is not sent"
    );
}

#[tokio::test]
async fn exhausted_bucket_is_primary_but_plain_forbidden_is_permission_denied() {
    let server = StubServer::start().await;
    server.enqueue(
        Reply::json(StatusCode::TOO_MANY_REQUESTS, r#"{"message":"limit"}"#)
            .header("x-ratelimit-resource", "core")
            .header("x-ratelimit-limit", "100")
            .header("x-ratelimit-remaining", "0")
            .header(
                "x-ratelimit-reset",
                &(Timestamp::now().0.div_euclid(1000) + 30).to_string(),
            ),
    );
    let github = client(&server);

    assert!(matches!(
        gate(&github, 1, Lane::Background).await,
        Err(GithubError::RateLimited {
            secondary: false,
            ..
        })
    ));
    // Interactive access to the other REST resource is held only by the core
    // pause; this second page shares core, so test permission classification
    // on a fresh handle with no bucket pause.
    let permission_server = StubServer::start().await;
    permission_server.enqueue(Reply::json(
        StatusCode::FORBIDDEN,
        r#"{"message":"resource is not accessible"}"#,
    ));
    let permission_client = client(&permission_server);
    assert!(matches!(
        gate(&permission_client, 1, Lane::Interactive).await,
        Err(GithubError::PermissionDenied)
    ));

    let no_reset_server = StubServer::start().await;
    no_reset_server.enqueue(
        Reply::json(StatusCode::FORBIDDEN, r#"{"message":"quota"}"#)
            .header("x-ratelimit-remaining", "0"),
    );
    let no_reset_client = client(&no_reset_server);
    assert!(matches!(
        gate(&no_reset_client, 1, Lane::Interactive).await,
        Err(GithubError::PermissionDenied)
    ));
}

#[tokio::test]
async fn nonzero_inflight_quota_snapshot_does_not_clear_primary_pause() {
    let server = StubServer::start().await;
    let reset = (Timestamp::now().0.div_euclid(1000) + 60).to_string();
    server.enqueue(
        Reply::json(
            StatusCode::FORBIDDEN,
            r#"{"message":"API rate limit exceeded"}"#,
        )
        .header("x-ratelimit-resource", "core")
        .header("x-ratelimit-limit", "100")
        .header("x-ratelimit-remaining", "0")
        .header("x-ratelimit-reset", &reset)
        .delayed(Duration::from_millis(250)),
    );
    server.enqueue(quota_reply(40, &reset).delayed(Duration::from_millis(400)));
    let github = client(&server);

    let first_client = github.clone();
    let first = tokio::spawn(async move { gate(&first_client, 1, Lane::Background).await });
    server.wait_for_requests(1).await;
    let second_client = github.clone();
    let second = tokio::spawn(async move { gate(&second_client, 2, Lane::Background).await });
    server.wait_for_requests(2).await;
    assert_eq!(server.max_active(), 2, "both REST requests must overlap");

    assert!(matches!(
        first.await.expect("primary-limit task"),
        Err(GithubError::RateLimited {
            secondary: false,
            ..
        })
    ));
    second
        .await
        .expect("quota update task")
        .expect("nonzero quota response");
    assert_eq!(github.quota().core.remaining, Some(40));
    assert!(matches!(
        gate(&github, 3, Lane::Background).await,
        Err(GithubError::RateLimited {
            secondary: false,
            ..
        })
    ));
    assert_eq!(
        server.requests().len(),
        2,
        "the explicit pause still blocks REST"
    );
}

#[tokio::test]
async fn forbidden_secondary_text_without_headers_uses_secondary_fallback() {
    let server = StubServer::start().await;
    server.enqueue(Reply::json(
        StatusCode::FORBIDDEN,
        r#"{"message":"You have exceeded a secondary rate limit"}"#,
    ));
    let github = client(&server);
    let before = Timestamp::now();

    assert!(matches!(
        gate(&github, 1, Lane::Background).await,
        Err(GithubError::RateLimited {
            retry_at,
            secondary: true,
        }) if retry_at.0 >= before.0.saturating_add(60_000)
    ));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn too_many_requests_without_headers_uses_sixty_second_fallback() {
    let server = StubServer::start().await;
    server.enqueue(Reply::json(
        StatusCode::TOO_MANY_REQUESTS,
        r#"{"message":"rate limited"}"#,
    ));
    let github = client(&server);
    let before = Timestamp::now();

    assert!(matches!(
        gate(&github, 1, Lane::Background).await,
        Err(GithubError::RateLimited {
            retry_at,
            secondary: true,
        }) if retry_at.0 >= before.0.saturating_add(60_000)
    ));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn graphql_secondary_text_wins_over_rate_limited_code() {
    let server = StubServer::start().await;
    server.enqueue(Reply::json(
        StatusCode::OK,
        json!({
            "errors": [{
                "type": "RATE_LIMITED",
                "message": "Secondary rate limit: RATE_LIMITED",
                "extensions": {"code": "RATE_LIMITED"}
            }]
        })
        .to_string(),
    ));
    let github = client(&server);
    let items = [SweepItem {
        repo: repo(),
        branch: "topic".into(),
    }];

    let result = github.sweep(&items, Lane::Background).await;
    assert!(matches!(
        result.as_slice(),
        [Err(GithubError::RateLimited {
            secondary: true,
            ..
        })]
    ));
}

#[tokio::test]
async fn graphql_rate_limited_type_uses_body_reset_and_records_graphql_quota() {
    let server = StubServer::start().await;
    server.enqueue(Reply::json(
        StatusCode::OK,
        json!({
            "data": {"rateLimit": {
                "cost": 7,
                "limit": 1000,
                "remaining": 5,
                "resetAt": "2030-01-15T00:00:00Z",
            }},
            "errors": [{"type": "RATE_LIMITED", "message": "API rate limit exceeded"}]
        })
        .to_string(),
    ));
    let github = client(&server);
    let items = [SweepItem {
        repo: repo(),
        branch: "topic".into(),
    }];

    let result = github.sweep(&items, Lane::Background).await;
    let reset = github
        .quota()
        .graphql
        .reset
        .expect("GraphQL resetAt is observed");
    assert!(matches!(
        result.as_slice(),
        [Err(GithubError::RateLimited {
            retry_at,
            secondary: false,
        })] if *retry_at == Timestamp(reset.0.saturating_add(1000))
    ));
    assert_eq!(github.quota().graphql.limit, Some(1000));
    assert_eq!(github.quota().graphql.remaining, Some(5));
    assert!(
        matches!(github.pr_view(&repo(), 42, &["title".into()]).await,
        Err(GithubError::RateLimited { retry_at, .. }) if retry_at >= reset)
    );
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn graphql_rate_limited_type_uses_reset_without_remaining_and_ignores_header_resource() {
    let server = StubServer::start().await;
    server.enqueue(
        Reply::json(
            StatusCode::OK,
            r#"{"data":{"rateLimit":{"resetAt":"2030-01-15T00:00:00Z"}},"errors":[{"type":"RATE_LIMITED"}]}"#,
        )
        .header("x-ratelimit-resource", "core"),
    );
    let github = client(&server);
    let items = [SweepItem {
        repo: repo(),
        branch: "topic".into(),
    }];

    let result = github.sweep(&items, Lane::Background).await;
    let graphql_pause = github
        .quota()
        .graphql
        .paused_until
        .expect("body resetAt pauses GraphQL");
    assert!(matches!(
        result.as_slice(),
        [Err(GithubError::RateLimited {
            retry_at,
            secondary: false,
        })] if *retry_at == graphql_pause
    ));
    assert_eq!(github.quota().core.paused_until, None);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn admission_gives_interactive_work_priority_and_caps_starts_at_eight_per_second() {
    let server = StubServer::start().await;
    server.enqueue(Reply::json(StatusCode::OK, "[]").delayed(Duration::from_millis(350)));
    server.enqueue(Reply::json(StatusCode::OK, "[]").delayed(Duration::from_millis(350)));
    server.enqueue(Reply::json(StatusCode::OK, "[]"));
    server.enqueue(Reply::json(StatusCode::OK, "[]"));
    let github = client(&server);

    let first_client = github.clone();
    let first = tokio::spawn(async move { gate(&first_client, 1, Lane::Interactive).await });
    server.wait_for_requests(1).await;
    let second_client = github.clone();
    let second = tokio::spawn(async move { gate(&second_client, 2, Lane::Interactive).await });
    server.wait_for_requests(2).await;
    let background_client = github.clone();
    let background =
        tokio::spawn(async move { gate(&background_client, 3, Lane::Background).await });
    tokio::time::sleep(Duration::from_millis(25)).await;
    let interactive_client = github.clone();
    let interactive =
        tokio::spawn(async move { gate(&interactive_client, 4, Lane::Interactive).await });

    first.await.expect("first task").expect("first response");
    second.await.expect("second task").expect("second response");
    interactive
        .await
        .expect("interactive task")
        .expect("interactive response");
    background
        .await
        .expect("background task")
        .expect("background response");
    let requests = server.requests();
    assert_eq!(requests.len(), 4);
    assert!(requests[2].uri.contains("page=4"));
    assert!(requests[3].uri.contains("page=3"));

    let rate_server = StubServer::start().await;
    let rate_client = client(&rate_server);
    for _ in 0..9 {
        rate_server.enqueue(Reply::json(StatusCode::OK, "[]"));
    }
    let mut tasks = JoinSet::new();
    for page in 1..=9 {
        let github = rate_client.clone();
        tasks.spawn(async move { gate(&github, page, Lane::Interactive).await });
    }
    while let Some(result) = tasks.join_next().await {
        result.expect("request task").expect("request response");
    }
    let requests = rate_server.requests();
    assert_eq!(requests.len(), 9);
    assert!(
        requests[8].at.saturating_duration_since(requests[0].at) >= Duration::from_millis(950),
        "the ninth start must wait for the rolling one-second window"
    );
}

#[tokio::test]
async fn admission_caps_rest_at_two_and_graphql_at_one_active_request() {
    let rest_server = StubServer::start().await;
    for _ in 0..4 {
        rest_server.enqueue(Reply::json(StatusCode::OK, "[]").delayed(Duration::from_millis(150)));
    }
    let rest_client = client(&rest_server);
    let mut tasks = JoinSet::new();
    for page in 1..=4 {
        let github = rest_client.clone();
        tasks.spawn(async move { gate(&github, page, Lane::Interactive).await });
    }
    rest_server.wait_for_requests(2).await;
    while let Some(result) = tasks.join_next().await {
        result.expect("REST task").expect("REST response");
    }
    assert_eq!(rest_server.max_active(), 2);

    let graphql_server = StubServer::start().await;
    for _ in 0..3 {
        graphql_server.enqueue(
            Reply::json(StatusCode::OK, r#"{"data":{}}"#).delayed(Duration::from_millis(150)),
        );
    }
    let graphql_client = client(&graphql_server);
    let mut tasks = JoinSet::new();
    for _ in 0..3 {
        let github = graphql_client.clone();
        let items = [SweepItem {
            repo: repo(),
            branch: "topic".into(),
        }];
        tasks.spawn(async move { github.sweep(&items, Lane::Interactive).await });
    }
    graphql_server.wait_for_requests(1).await;
    while let Some(result) = tasks.join_next().await {
        result.expect("GraphQL task");
    }
    assert_eq!(graphql_server.max_active(), 1);
}

#[tokio::test]
async fn server_errors_retry_four_total_attempts_then_return_server_error() {
    let server = StubServer::start().await;
    for _ in 0..4 {
        server.enqueue(Reply::json(StatusCode::SERVICE_UNAVAILABLE, "{}"));
    }
    let github = client(&server);

    assert!(matches!(
        gate(&github, 1, Lane::Interactive).await,
        Err(GithubError::Server(503))
    ));
    assert_eq!(server.requests().len(), 4);
}

#[tokio::test(flavor = "current_thread")]
async fn trace_level_request_paths_never_include_the_credential() {
    let output = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(TestWriter(Arc::clone(&output)))
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .expect("install the all-target TRACE subscriber");

    let server = StubServer::start().await;
    server.enqueue(Reply::json(StatusCode::OK, "[]"));
    server.enqueue(Reply::json(
        StatusCode::UNAUTHORIZED,
        r#"{"message":"bad credentials"}"#,
    ));
    server.enqueue(Reply::json(
        StatusCode::UNAUTHORIZED,
        r#"{"message":"bad credentials"}"#,
    ));
    server.close_when_empty();
    let github = client(&server);
    let debug_values = [
        format!("{github:?}"),
        format!(
            "{:?}",
            GithubError::RateLimited {
                retry_at: Timestamp(1),
                secondary: true,
            }
        ),
        format!("{:?}", GithubError::NotAuthenticated),
        format!("{:?}", GithubError::PermissionDenied),
        format!("{:?}", GithubError::NotFound),
        format!("{:?}", GithubError::Timeout),
        format!("{:?}", GithubError::Network("network failure".into())),
        format!("{:?}", GithubError::Server(503)),
        format!(
            "{:?}",
            GithubError::InvalidResponse("malformed JSON".into())
        ),
    ];
    assert!(debug_values.iter().all(|value| !value.contains(TEST_TOKEN)));

    gate(&github, 1, Lane::Interactive)
        .await
        .expect("successful response");
    assert!(matches!(
        gate(&github, 2, Lane::Interactive).await,
        Err(GithubError::NotAuthenticated)
    ));
    assert_eq!(github.auth().await, AuthState::Rejected);
    assert!(matches!(
        gate(&github, 3, Lane::Interactive).await,
        Err(GithubError::NotAuthenticated)
    ));

    let forbidden_server = StubServer::start().await;
    forbidden_server.enqueue(Reply::json(
        StatusCode::FORBIDDEN,
        r#"{"message":"forbidden"}"#,
    ));
    let forbidden_client = client(&forbidden_server);
    assert!(matches!(
        gate(&forbidden_client, 4, Lane::Interactive).await,
        Err(GithubError::PermissionDenied)
    ));

    let network_server = StubServer::start().await;
    network_server.close_when_empty();
    let network_client = client(&network_server);
    assert!(matches!(
        gate(&network_client, 1, Lane::Interactive).await,
        Err(GithubError::Network(_))
    ));

    let logs = String::from_utf8(output.lock().clone()).expect("trace output is UTF-8");
    assert!(logs.contains("github.request"), "captured traces: {logs}");
    assert!(logs.contains("caller="));
    assert!(logs.contains("resource=\"core\""));
    assert!(logs.contains("status=200"));
    assert!(logs.contains("status=401"));
    assert!(logs.contains("status=403"));
    assert!(
        logs.contains("result=\"network\""),
        "captured traces: {logs}"
    );
    assert!(!logs.contains(TEST_TOKEN));
}

fn has_test_authorization(request: &common::ObservedRequest) -> bool {
    has_authorization(request, &format!("Bearer {TEST_TOKEN}"))
}

fn has_authorization(request: &common::ObservedRequest, expected: &str) -> bool {
    request
        .headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == expected)
}

#[derive(Clone)]
struct TestWriter(Arc<Mutex<Vec<u8>>>);

impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for TestWriter {
    type Writer = Self;

    fn make_writer(&'writer self) -> Self::Writer {
        self.clone()
    }
}

impl std::io::Write for TestWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
