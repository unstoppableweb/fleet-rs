#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]
//! The gateway-wide request-buffer budget: requests that cannot reserve
//! memory to be replayed stream through instead, stalled bodies time out, and
//! reservations are always returned.

use crate::common;

use std::time::Duration;

use bytes::Bytes;
use common::{bearer_spec, client, eventually, send, spawn_upstream, test_config};
use fleet_gateway::{Gateway, GatewayConfig, RetryPolicy, RouteHandle};
use http::{Method, StatusCode};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const REAL: &str = "sk-real";

fn fast_retry() -> RetryPolicy {
    RetryPolicy {
        delays: vec![Duration::from_millis(2); 3],
        budget: Duration::from_secs(2),
        ..RetryPolicy::default()
    }
}

async fn gateway_with(budget: usize, body_timeout: Duration) -> Gateway {
    Gateway::bind_loopback(GatewayConfig {
        max_buffered_bytes: budget,
        max_request_bytes: 8192,
        request_body_timeout: body_timeout,
        ..test_config()
    })
    .await
    .unwrap()
}

/// A retrying route whose upstream always answers 503.
fn retrying_route(gw: &Gateway, upstream: String) -> RouteHandle {
    let mut spec = bearer_spec(upstream, REAL);
    spec.retry = Some(fast_retry());
    gw.register(spec).unwrap()
}

async fn post_503(route: &RouteHandle, body: Vec<u8>) -> common::Resp {
    send(
        &client(),
        Method::POST,
        &format!("{}/v1/messages", route.base_url()),
        &[("x-test-status", "503")],
        Bytes::from(body),
    )
    .await
}

/// Opens a connection, sends the head of a POST declaring `declared` body
/// bytes plus the first `sent` of them, and returns the stream.
async fn partial_post(
    gw: &Gateway,
    route: &RouteHandle,
    declared: usize,
    sent: usize,
) -> TcpStream {
    let addr = gw.local_addr();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /r/{t}/v1/messages HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {t}\r\n\
         x-test-status: 503\r\nContent-Type: application/json\r\nContent-Length: {declared}\r\n\r\n",
        t = route.token()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&vec![b'x'; sent]).await.unwrap();
    stream
}

async fn status_line(stream: &mut TcpStream) -> String {
    let mut buf = vec![0u8; 512];
    let n = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut buf))
        .await
        .expect("an answer in time")
        .unwrap();
    String::from_utf8_lossy(&buf[..n])
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test]
async fn requests_within_the_budget_are_buffered_and_replayed() {
    let up = spawn_upstream().await;
    let gw = gateway_with(10_000, Duration::from_secs(5)).await;
    let route = retrying_route(&gw, up.base());
    let r = post_503(&route, vec![b'a'; 500]).await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(up.seen().len(), 4, "1 attempt + 3 replays");
    let stats = gw.stats();
    assert_eq!(stats.unbuffered_requests, 0);
    assert_eq!(stats.buffered_bytes, 0, "the reservation is returned");
}

#[tokio::test]
async fn a_request_that_cannot_reserve_streams_through_without_retry() {
    let up = spawn_upstream().await;
    let gw = gateway_with(1_000, Duration::from_secs(5)).await;
    let route = retrying_route(&gw, up.base());
    let body = vec![b'b'; 4_096];
    let r = post_503(&route, body.clone()).await;
    // The request went out once, whole, and the upstream's answer is relayed.
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    let seen = up.seen();
    assert_eq!(seen.len(), 1, "no replay when the body is not held");
    assert_eq!(seen[0].body, Bytes::from(body));
    assert_eq!(route.stats().totals.retries, 0);
    let stats = gw.stats();
    assert_eq!(stats.unbuffered_requests, 1);
    assert_eq!(stats.buffered_bytes, 0);
}

#[tokio::test]
async fn concurrent_requests_share_the_budget_and_return_it() {
    let up = spawn_upstream().await;
    let gw = gateway_with(1_000, Duration::from_secs(10)).await;
    let route = retrying_route(&gw, up.base());

    // First request reserves 600 of 1000 bytes and stalls mid-body.
    let mut first = partial_post(&gw, &route, 600, 100).await;
    eventually(|| gw.stats().buffered_bytes == 600).await;

    // A second 600-byte request cannot reserve: it streams through, once.
    let r = post_503(&route, vec![b'c'; 600]).await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(gw.stats().unbuffered_requests, 1);
    assert_eq!(up.seen().len(), 1);

    // A request that fits the remainder is still buffered and replayed.
    let r = post_503(&route, vec![b'd'; 300]).await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(gw.stats().unbuffered_requests, 1);
    assert_eq!(up.seen().len(), 1 + 4);

    // Finishing the first request answers it and returns its bytes.
    first.write_all(&vec![b'x'; 500]).await.unwrap();
    assert!(status_line(&mut first).await.contains("503"));
    eventually(|| gw.stats().buffered_bytes == 0).await;
}

#[tokio::test]
async fn a_stalled_body_times_out_and_releases_its_reservation() {
    let up = spawn_upstream().await;
    let gw = gateway_with(10_000, Duration::from_millis(300)).await;
    let route = retrying_route(&gw, up.base());
    let mut stalled = partial_post(&gw, &route, 800, 10).await;
    eventually(|| gw.stats().buffered_bytes == 800).await;
    let line = status_line(&mut stalled).await;
    assert!(line.contains("408"), "{line}");
    eventually(|| gw.stats().buffered_bytes == 0).await;
    assert!(up.seen().is_empty(), "nothing reached the upstream");
}

#[tokio::test]
async fn a_route_that_must_rewrite_the_body_is_told_to_retry_when_the_budget_is_spent() {
    let up = spawn_upstream().await;
    let gw = gateway_with(1_000, Duration::from_secs(5)).await;
    let mut spec = bearer_spec(up.base(), REAL);
    spec.strip_cache_control = true;
    let route = gw.register(spec).unwrap();
    // Rewriting needs more than the declared size: 300 B x 4 > 1000.
    let r = send(
        &client(),
        Method::POST,
        &format!("{}/v1/messages", route.base_url()),
        &[("content-type", "application/json")],
        Bytes::from(vec![b' '; 300]),
    )
    .await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.json()["error"]["code"], "gateway_busy");
    assert_eq!(r.headers["retry-after"], "1");
    assert!(up.seen().is_empty(), "never forwarded unrewritten");
    // A small body still gets rewritten and sent.
    let r = send(
        &client(),
        Method::POST,
        &format!("{}/v1/messages", route.base_url()),
        &[("content-type", "application/json")],
        Bytes::from_static(br#"{"a":{"cache_control":1}}"#),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(up.seen()[0].body, Bytes::from_static(br#"{"a":{}}"#));
}

fn assert_intact(actual: &Bytes, expected: &Bytes) {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let hash = |bytes: &Bytes| {
        let mut h = DefaultHasher::new();
        bytes.hash(&mut h);
        h.finish()
    };
    assert_eq!(actual.len(), expected.len());
    assert_eq!(hash(actual), hash(expected));
    assert_eq!(actual, expected);
}

fn large_body() -> Bytes {
    Bytes::from((0u8..=250).cycle().take(131_072).collect::<Vec<_>>())
}

#[tokio::test]
async fn declared_over_limit_reaches_upstream_intact() {
    let up = spawn_upstream().await;
    let gw = gateway_with(32_768, Duration::from_secs(5)).await;
    let route = retrying_route(&gw, up.base());
    let body = large_body();
    let r = send(
        &client(),
        Method::POST,
        &format!("{}/v1/messages", route.base_url()),
        &[],
        body.clone(),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_intact(&up.seen()[0].body, &body);
    assert_eq!(gw.stats().unbuffered_requests, 1);
    assert_eq!(route.stats().totals.streamed_over_limit, 1);
    assert_eq!(gw.stats().totals.streamed_over_limit, 1);
    assert_eq!(gw.stats().buffered_bytes, 0);
    let r = post_503(&route, body.to_vec()).await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(up.seen().len(), 2, "over-limit bodies are never retried");
    assert_eq!(route.stats().totals.retries, 0);
}

async fn chunked_post(route: &RouteHandle, body: Bytes, status: &'static str) -> common::Resp {
    use futures::stream;
    use http_body_util::{BodyExt as _, StreamBody};
    use hyper::body::Frame;
    use hyper_util::{client::legacy::Client, rt::TokioExecutor};
    use std::convert::Infallible;
    let frames = (0..body.len())
        .step_by(1024)
        .map(|i| Ok::<_, Infallible>(Frame::data(body.slice(i..(i + 1024).min(body.len())))))
        .collect::<Vec<_>>();
    let mut req = common::request(
        Method::POST,
        &format!("{}/v1/messages", route.base_url()),
        &[("x-test-status", status)],
        Bytes::new(),
    )
    .map(|_| StreamBody::new(stream::iter(frames)));
    req.headers_mut().remove(http::header::CONTENT_LENGTH);
    let response = Client::builder(TokioExecutor::new())
        .build_http()
        .request(req)
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    common::Resp {
        status: parts.status,
        headers: parts.headers,
        body: body.collect().await.unwrap().to_bytes(),
    }
}

#[tokio::test]
async fn chunked_over_limit_reaches_upstream_intact() {
    let up = spawn_upstream().await;
    let gw = gateway_with(32_768, Duration::from_secs(5)).await;
    let route = retrying_route(&gw, up.base());
    let body = large_body();
    assert_eq!(
        chunked_post(&route, body.clone(), "200").await.status,
        StatusCode::OK
    );
    assert_intact(&up.seen()[0].body, &body);
    assert_eq!(gw.stats().unbuffered_requests, 1);
    assert_eq!(gw.stats().totals.streamed_over_limit, 1);
    assert_eq!(route.stats().totals.streamed_over_limit, 1);
    assert_eq!(gw.stats().buffered_bytes, 0);
    assert_eq!(
        chunked_post(&route, body.clone(), "503").await.status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(up.seen().len(), 2);
    assert_intact(&up.seen()[1].body, &body);
    assert_eq!(route.stats().totals.retries, 0);
    assert_eq!(
        chunked_post(&route, body.slice(..8192), "503").await.status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        up.seen().len(),
        6,
        "at the limit, still buffered and retried"
    );
}

#[tokio::test]
async fn over_limit_rewrite_routes_reject_instead_of_forwarding_cache_control() {
    let up = spawn_upstream().await;
    let gw = gateway_with(65_536, Duration::from_secs(5)).await;
    let mut spec = bearer_spec(up.base(), REAL);
    spec.strip_cache_control = true;
    let route = gw.register(spec).unwrap();
    let body = Bytes::from(format!(
        r#"{{"cache_control":{{"type":"ephemeral"}},"data":"{}"}}"#,
        "x".repeat(16_384)
    ));
    let r = send(
        &client(),
        Method::POST,
        &format!("{}/v1/messages", route.base_url()),
        &[],
        body.clone(),
    )
    .await;
    assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(r.json()["error"]["code"], "rewrite_request_too_large");
    assert_eq!(
        chunked_post(&route, body, "200").await.status,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert!(up.seen().is_empty());
}

#[tokio::test]
async fn declared_over_limit_does_not_reserve_the_body() {
    let up = spawn_upstream().await;
    let gw = gateway_with(262_144, Duration::from_secs(30)).await;
    let route = retrying_route(&gw, up.base());
    let mut stream = partial_post(&gw, &route, 131_072, 16_384).await;
    eventually(|| route.stats().totals.bytes_in >= 16_384).await;
    assert_eq!(gw.stats().buffered_bytes, 0, "decide before reading");
    assert_eq!(gw.stats().unbuffered_requests, 1);
    stream
        .write_all(&vec![b'x'; 131_072 - 16_384])
        .await
        .unwrap();
    assert!(status_line(&mut stream).await.contains("503"));
    assert_eq!(up.seen().len(), 1);
}

#[tokio::test]
async fn chunked_over_limit_stops_collecting_before_the_upload_finishes() {
    let up = spawn_upstream().await;
    let gw = gateway_with(32_768, Duration::from_secs(30)).await;
    let route = retrying_route(&gw, up.base());
    let addr = gw.local_addr();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /r/{t}/v1/messages HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {t}\r\nTransfer-Encoding: chunked\r\n\r\n",
        t = route.token()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(b"4000\r\n").await.unwrap();
    stream.write_all(&vec![b'x'; 16_384]).await.unwrap();
    stream.write_all(b"\r\n").await.unwrap();
    eventually(|| gw.stats().unbuffered_requests == 1).await;
    assert!(
        gw.stats().buffered_bytes <= 8192,
        "reserve only the prefix, never the upload"
    );
    // The incomplete large upload cannot consume the budget for other routes.
    assert_eq!(
        post_503(&route, vec![b'y'; 8192]).await.status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(route.stats().totals.retries, 3);
    stream.write_all(b"4\r\ntail\r\n0\r\n\r\n").await.unwrap();
    assert!(status_line(&mut stream).await.contains("200"));
    eventually(|| gw.stats().buffered_bytes == 0).await;
    let seen = up.seen();
    let large = seen.iter().find(|r| r.body.len() > 8192).unwrap();
    assert_intact(
        &large.body,
        &Bytes::from([vec![b'x'; 16_384], b"tail".to_vec()].concat()),
    );
}

#[tokio::test]
async fn an_impossible_chunked_rewrite_reservation_explains_which_setting_to_raise() {
    let up = spawn_upstream().await;
    let gw = gateway_with(1_000, Duration::from_secs(5)).await;
    let mut spec = bearer_spec(up.base(), REAL);
    spec.strip_cache_control = true;
    let route = gw.register(spec).unwrap();
    // Even a tiny unknown-length body reserves 4 * the configured replay limit.
    let r = chunked_post(&route, Bytes::from_static(b"{}"), "200").await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.json()["error"]["code"], "gateway_busy");
    let json = r.json();
    let message = json["error"]["message"].as_str().unwrap();
    assert!(message.contains("max_buffered_mib"), "{message}");
    assert!(message.contains("max_request_mib"), "{message}");
    assert!(
        !message.contains("retry shortly"),
        "waiting cannot grow the budget"
    );
    assert!(up.seen().is_empty());
    assert_eq!(gw.stats().buffered_bytes, 0);
}
