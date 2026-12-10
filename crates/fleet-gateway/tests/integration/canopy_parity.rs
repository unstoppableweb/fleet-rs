#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]
//! Canopy-parity behaviours of brokered routes: request replay before the
//! upstream answers, header/query allow-lists, `cache_control` stripping,
//! unavailable credentials, and the per-response observer.

use crate::common;

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use common::{bearer_spec, client, dead_addr, gateway, send};
use fleet_gateway::{Credential, CredentialSource, RetryPolicy, RouteSpec};
use http::{HeaderMap, Method, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use tokio::net::TcpListener;

const REAL: &str = "sk-real";
type ObservedResponse = (u16, String, String, Instant);

#[derive(Clone)]
struct Seen {
    target: String,
    headers: HeaderMap,
    body: Bytes,
}

/// An upstream that answers request `n` with `script[n]` (the last status
/// repeats) and `Retry-After: 0` on 429/5xx scripted answers.
struct Scripted {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
}

async fn scripted(script: Vec<u16>) -> Scripted {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
    let log = Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let log = Arc::clone(&log);
            let script = script.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: http::Request<hyper::body::Incoming>| {
                    let log = Arc::clone(&log);
                    let script = script.clone();
                    async move {
                        let (parts, body) = req.into_parts();
                        let body = body.collect().await.unwrap().to_bytes();
                        let n = {
                            let mut log = log.lock();
                            log.push(Seen {
                                target: parts.uri.to_string(),
                                headers: parts.headers.clone(),
                                body,
                            });
                            log.len()
                        };
                        let status = script.get(n - 1).or(script.last()).copied().unwrap_or(200);
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(status)
                                .header("x-cpa-trace-id", "20260101120000-abc123-req1")
                                .header("retry-after", "0")
                                .body(Full::new(Bytes::from_static(b"{}")))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    Scripted { addr, seen }
}

fn fast_retry() -> RetryPolicy {
    RetryPolicy {
        delays: vec![Duration::from_millis(5); 3],
        budget: Duration::from_secs(2),
        ..RetryPolicy::default()
    }
}

#[tokio::test]
async fn retryable_statuses_are_replayed_with_the_same_body_until_the_upstream_answers() {
    let up = scripted(vec![503, 529, 200]).await;
    let gw = gateway().await;
    let mut spec = bearer_spec(format!("http://{}", up.addr), REAL);
    spec.retry = Some(fast_retry());
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[],
        Bytes::from_static(br#"{"m":1}"#),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let seen = up.seen.lock().clone();
    assert_eq!(seen.len(), 3);
    assert!(
        seen.iter()
            .all(|s| s.body == Bytes::from_static(br#"{"m":1}"#))
    );
    assert_eq!(route.stats().totals.retries, 2);
    assert_eq!(
        route.stats().totals.status.success,
        1,
        "only the final answer is counted"
    );
}

#[tokio::test]
async fn retries_are_bounded_and_the_last_answer_is_relayed() {
    let up = scripted(vec![503]).await;
    let gw = gateway().await;
    let mut spec = bearer_spec(format!("http://{}", up.addr), REAL);
    spec.retry = Some(fast_retry());
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(up.seen.lock().len(), 4, "one attempt plus three retries");
}

#[tokio::test]
async fn client_errors_are_never_replayed_and_routes_without_a_policy_try_once() {
    let up = scripted(vec![429, 200]).await;
    let gw = gateway().await;
    let mut spec = bearer_spec(format!("http://{}", up.addr), REAL);
    spec.retry = Some(fast_retry());
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(up.seen.lock().len(), 1);

    let up2 = scripted(vec![503, 200]).await;
    let plain = gw
        .register(bearer_spec(format!("http://{}", up2.addr), REAL))
        .unwrap();
    let url = format!("{}/v1/messages", plain.base_url());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(up2.seen.lock().len(), 1);
}

#[tokio::test]
async fn refused_connections_are_retried_then_reported_as_bad_gateway() {
    let dead = dead_addr().await;
    let gw = gateway().await;
    let mut spec = bearer_spec(format!("http://{dead}"), REAL);
    let mut retry = fast_retry();
    // Windows TCP/IP loopback SYN retries take ~2 s per refused connect; give
    // all three retries enough budget while keeping delays at 5 ms.
    retry.budget = Duration::from_secs(15);
    spec.retry = Some(retry);
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_GATEWAY);
    assert_eq!(route.stats().totals.retries, 3);
}

#[tokio::test]
async fn broker_profile_allows_listed_headers_and_queries_only() {
    let up = scripted(vec![200]).await;
    let gw = gateway().await;
    let route = gw
        .register(bearer_spec(format!("http://{}", up.addr), REAL).broker_profile())
        .unwrap();
    let c = client();
    let base = route.base_url().to_owned();
    let r = send(
        &c,
        Method::POST,
        &format!("{base}/v1/messages?beta=true"),
        &[
            ("anthropic-beta", "b1"),
            ("anthropic-version", "2023-06-01"),
            ("x-stainless-lang", "js"),
            ("content-type", "application/json"),
            ("x-app", "cli"),
            ("x-claude-code-session-id", "harness"),
            ("session-id", "codex"),
            ("accept-encoding", "gzip"),
        ],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let s = up.seen.lock()[0].clone();
    assert_eq!(s.target, "/v1/messages?beta=true");
    for kept in [
        "anthropic-beta",
        "anthropic-version",
        "x-stainless-lang",
        "content-type",
    ] {
        assert!(s.headers.contains_key(kept), "{kept} should be forwarded");
    }
    for held in [
        "x-app",
        "x-claude-code-session-id",
        "session-id",
        "accept-encoding",
    ] {
        assert!(!s.headers.contains_key(held), "{held} should be held back");
    }
    assert_eq!(s.headers["authorization"], format!("Bearer {REAL}"));

    let r = send(
        &c,
        Method::POST,
        &format!("{base}/v1/messages?other=1"),
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);
    assert_eq!(up.seen.lock().len(), 1);
}

#[tokio::test]
async fn cache_control_is_stripped_recursively_from_json_bodies() {
    let up = scripted(vec![200]).await;
    let gw = gateway().await;
    let mut spec = bearer_spec(format!("http://{}", up.addr), REAL);
    spec.strip_cache_control = true;
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let body = br#"{"system":[{"type":"text","text":"x","cache_control":{"type":"ephemeral"}}],"messages":[{"content":[{"cache_control":{"type":"ephemeral"},"text":"y"}]}]}"#;
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[("content-type", "application/json")],
        Bytes::from_static(body),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let sent = String::from_utf8(up.seen.lock()[0].body.to_vec()).unwrap();
    assert!(!sent.contains("cache_control"), "{sent}");
    let v: serde_json::Value = serde_json::from_str(&sent).unwrap();
    assert_eq!(v["system"][0]["text"], "x");
    assert_eq!(v["messages"][0]["content"][0]["text"], "y");
}

struct Unreadable;

#[async_trait]
impl CredentialSource for Unreadable {
    async fn current(&self) -> Option<(Credential, u64)> {
        None
    }
    fn required(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn a_required_but_unreadable_credential_is_a_401_not_an_unauthenticated_request() {
    let up = scripted(vec![200]).await;
    let gw = gateway().await;
    let spec = RouteSpec::new(
        fleet_core::SessionId::new(),
        fleet_core::endpoint::EndpointApi::Anthropic,
        format!("http://{}", up.addr),
        Arc::new(Unreadable),
    );
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    assert_eq!(r.json()["error"]["code"], "credentials_unavailable");
    assert!(up.seen.lock().is_empty());
}

#[tokio::test]
async fn the_response_observer_sees_every_attempt_with_path_and_headers() {
    let up = scripted(vec![503, 200]).await;
    let gw = gateway().await;
    let log: Arc<Mutex<Vec<ObservedResponse>>> = Arc::default();
    let sink = Arc::clone(&log);
    let mut spec = bearer_spec(format!("http://{}", up.addr), REAL);
    spec.retry = Some(fast_retry());
    spec.on_response = Some(Arc::new(move |status, method, path, headers, _, timing| {
        assert_eq!(*method, Method::POST);
        let trace = headers
            .get("x-cpa-trace-id")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let sink = Arc::clone(&sink);
        let path = path.to_owned();
        Some(Box::pin(async move {
            // Force a suspension: the gateway must await the observation,
            // including on a retried attempt, before publishing its response.
            tokio::task::yield_now().await;
            sink.lock().push((status, path, trace, timing.sent_at));
        }))
    }));
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    send(
        &client(),
        Method::POST,
        &url,
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    let log = log.lock().clone();
    assert_eq!(log.len(), 2);
    assert_eq!(log[0].0, 503);
    assert_eq!(log[1].1, "/v1/messages");
    assert_eq!(log[1].2, "20260101120000-abc123-req1");
    assert_eq!(
        log[0].3, log[1].3,
        "every upstream retry must keep the request's first send time"
    );
}
