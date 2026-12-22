#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]
//! End-to-end gateway tests against in-process hyper upstreams.

use crate::common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{
    Resp, bearer_spec, client, dead_addr, eventually, gateway, post, send, send_raw,
    spawn_upstream, spawn_upstream_with, test_config,
};
use fleet_core::SessionId;
use fleet_core::endpoint::{EndpointApi, EndpointCompat};
use fleet_gateway::{
    Credential, Gateway, GatewayConfig, GatewayError, HeaderName, HeaderValue, NoCredential,
    PathPolicy, RouteSpec, StaticCredential, SwappableCredential,
};
use fleet_harness::endpoint::{
    ResolvedAuth, ResolvedEndpoint, Secret, claude_env, codex_config, opaque_session_id,
};
use http::{Method, StatusCode};
use http_body_util::BodyExt;
use parking_lot::Mutex;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpListener;

const REAL: &str = "sk-real-upstream-secret";

#[tokio::test]
async fn response_credential_is_removed_from_all_header_values() {
    let upstream = spawn_upstream().await;
    let gateway = gateway().await;
    let route = gateway
        .register(bearer_spec(upstream.base(), REAL))
        .unwrap();
    let response = post(&client(), &route, "/v1/messages/reflect-credential").await;
    assert_eq!(response.status, StatusCode::OK);
    assert!(response.headers.contains_key("x-cpa-trace-id"));
    assert!(
        response
            .headers
            .values()
            .all(|value| !value.to_str().unwrap().contains(REAL)),
        "an upstream response header carried the injected credential"
    );
}

#[tokio::test]
async fn response_credential_causes_a_bounded_error_body_to_be_dropped() {
    let upstream = spawn_upstream().await;
    let gateway = gateway().await;
    let route = gateway
        .register(bearer_spec(upstream.base(), REAL))
        .unwrap();
    let response = send_raw(
        &client(),
        Method::POST,
        &format!("{}/v1/messages/reflect-credential", route.base_url()),
        &[
            ("authorization", &format!("Bearer {}", route.token())),
            ("x-test-status", "429"),
        ],
    )
    .await;
    assert_eq!(response.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(response.body.is_empty());
}

async fn raw_credential_response(credential: &str, wire: String) -> (http::response::Parts, Bytes) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut line = Vec::new();
        while reader.read_until(b'\n', &mut line).await.unwrap() != 0 && line != b"\r\n" {
            line.clear();
        }
        reader.get_mut().write_all(wire.as_bytes()).await.unwrap();
    });
    let gateway = gateway().await;
    let route = gateway
        .register(bearer_spec(format!("http://{upstream}"), credential))
        .unwrap();
    let response = client()
        .request(common::request(
            Method::POST,
            &format!("{}/v1/messages", route.base_url()),
            &[],
            Bytes::new(),
        ))
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    server.await.unwrap();
    (parts, body)
}

fn raw_json_error(body: &str) -> String {
    format!(
        "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn response_credential_is_removed_from_case_insensitive_header_names() {
    let (response, _) = raw_credential_response(
        "Sk-MixedCase-Secret",
        "HTTP/1.1 200 OK\r\nX-SK-MIXEDCASE-SECRET: echo\r\nContent-Length: 0\r\n\r\n".into(),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    assert!(!response.headers.contains_key("x-sk-mixedcase-secret"));
}

#[tokio::test]
async fn response_credential_is_not_forwarded_in_upstream_reason_phrase() {
    let (response, _) = raw_credential_response(
        REAL,
        format!("HTTP/1.1 418 ref={REAL}\r\nContent-Length: 0\r\n\r\n"),
    )
    .await;
    assert_eq!(response.status, StatusCode::IM_A_TEAPOT);
    assert!(
        response
            .extensions
            .get::<hyper::ext::ReasonPhrase>()
            .is_none()
    );
}

#[tokio::test]
async fn response_credential_is_detected_in_decoded_json_strings() {
    for body in [
        r#"{"error":[{"message":"\u0073k-real-upstream-\u0073ecret"}]}"#,
        r#"{"error":{"sk-\u0072eal-upstream-secret":"value"}}"#,
        r#"{"message":"\u0073k-real-upstream-secret","message":"replacement"}"#,
    ] {
        let (response, body) = raw_credential_response(REAL, raw_json_error(body)).await;
        assert_eq!(response.status, StatusCode::TOO_MANY_REQUESTS);
        assert!(body.is_empty());
    }
}

#[tokio::test]
async fn response_credential_is_detected_across_chunks() {
    let first = r#"{"message":"sk-real-"#;
    let second = r#"upstream-secret"}"#;
    let (response, body) = raw_credential_response(
        REAL,
        format!(
            "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{first}\r\n{:x}\r\n{second}\r\n0\r\n\r\n",
            first.len(), second.len(),
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(body.is_empty());
}

#[tokio::test]
async fn response_credential_filter_drops_encoded_or_non_json_errors() {
    let json = r#"{"error":{"reset_seconds":60}}"#;
    let transfer_encoded = format!(
        "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: gzip, chunked\r\n\r\n{:x}\r\n{json}\r\n0\r\n\r\n",
        json.len(),
    );
    let content_encoded =
        raw_json_error(json).replacen("\r\n\r\n", "\r\nContent-Encoding: identity\r\n\r\n", 1);
    for response in [
        transfer_encoded,
        content_encoded,
        raw_json_error("not JSON"),
    ] {
        let (response, body) = raw_credential_response(REAL, response).await;
        assert_eq!(response.status, StatusCode::TOO_MANY_REQUESTS);
        assert!(body.is_empty());
    }
}

#[tokio::test]
async fn response_credential_filter_reserializes_safe_json_errors() {
    let json = r#" { "error": { "reset_seconds": 60, "message": "\u0073afe" } } "#;
    let chunked = format!(
        "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{json}\r\n0\r\n\r\n",
        json.len(),
    );
    for response in [raw_json_error(json), chunked] {
        let (response, body) = raw_credential_response(REAL, response).await;
        assert_eq!(response.status, StatusCode::TOO_MANY_REQUESTS);
        let received: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            received,
            serde_json::json!({"error": {"message": "safe", "reset_seconds": 60}})
        );
        assert_eq!(body, serde_json::to_vec(&received).unwrap());
    }
}

#[tokio::test]
async fn response_credential_is_not_forwarded_in_an_uninspected_error_body() {
    let upstream = spawn_upstream().await;
    let gateway = gateway().await;
    let route = gateway
        .register(bearer_spec(upstream.base(), REAL))
        .unwrap();
    let response = send(
        &client(),
        Method::POST,
        &format!("{}/v1/messages/echo", route.base_url()),
        &[("x-test-status", "400")],
        format!("{}{REAL}", "a".repeat(9 * 1024)),
    )
    .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert!(response.body.is_empty());
}

#[tokio::test]
async fn bearer_injection_affinity_static_and_stripping() {
    let up = common::spawn_upstream().await;
    let gw = gateway().await;
    let parent = SessionId::new();
    let mut spec = bearer_spec(up.base(), REAL);
    let session = spec.session;
    spec.parent = Some(parent);
    spec.static_headers = vec![(
        HeaderName::from_static("x-team"),
        HeaderValue::from_static("fleet"),
    )];
    spec = spec.strip_harness_session_headers();
    let route = gw.register(spec).unwrap();
    assert!(route.base_url().starts_with("http://127.0.0.1:"));
    assert!(route.base_url().ends_with(route.token()));
    assert_eq!(route.token().len(), 43, "32 random bytes, base64url");

    let c = client();
    let url = format!("{}/v1/messages?beta=true&x=1", route.base_url());
    let token_bearer = format!("Bearer {}", route.token());
    let resp = send(
        &c,
        Method::POST,
        &url,
        &[
            ("authorization", &token_bearer),
            ("x-api-key", route.token()),
            ("x-claude-code-session-id", "harness-session"),
            ("x-session-id", "spoofed"),
            ("x-team", "spoofed"),
            ("connection", "x-hop"),
            ("x-hop", "should-not-pass"),
            ("content-type", "application/json"),
        ],
        Bytes::from_static(br#"{"model":"m"}"#),
    )
    .await;
    assert_eq!(resp.status, StatusCode::OK);
    let json = resp.json();
    assert_eq!(json["authorization"], format!("Bearer {REAL}"));
    assert_eq!(json["x_api_key"], "");

    let seen = up.seen();
    assert_eq!(seen.len(), 1);
    let s = &seen[0];
    assert_eq!(s.method, Method::POST);
    assert_eq!(s.target, "/v1/messages?beta=true&x=1");
    assert_eq!(s.body, Bytes::from_static(br#"{"model":"m"}"#));
    // Affinity ids are hashed for every route, never the raw fleet ids.
    assert_eq!(
        s.header("x-session-id"),
        Some(opaque_session_id(session).as_str())
    );
    assert_eq!(
        s.header("x-parent-session-id"),
        Some(opaque_session_id(parent).as_str())
    );
    assert!(
        !s.header("x-session-id")
            .unwrap()
            .contains(&session.to_string())
    );
    assert_eq!(s.header("x-team"), Some("fleet"));
    assert_eq!(s.header("content-type"), Some("application/json"));
    assert!(s.headers.get("x-claude-code-session-id").is_none());
    assert!(s.headers.get("x-hop").is_none());
    assert_eq!(s.header("host"), Some(up.addr.to_string().as_str()));
    for (_, v) in &s.headers {
        assert!(
            !v.to_str().unwrap_or("").contains(route.token()),
            "route token leaked upstream"
        );
    }
}

#[tokio::test]
async fn upstream_path_prefix_is_preserved() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw
        .register(bearer_spec(format!("{}/api/anthropic/", up.base()), REAL))
        .unwrap();
    let r = post(&client(), &route, "/v1/messages/count_tokens").await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(
        up.seen()[0].target,
        "/api/anthropic/v1/messages/count_tokens"
    );
}

#[tokio::test]
async fn api_key_mode_uses_named_header() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let spec = RouteSpec::new(
        SessionId::new(),
        EndpointApi::Anthropic,
        up.base(),
        Arc::new(StaticCredential::new(
            Credential::x_api_key(Secret::new(REAL)),
            3,
        )),
    );
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let bearer = format!("Bearer {}", route.token());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[("authorization", &bearer)],
        Bytes::new(),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let json = r.json();
    assert_eq!(json["x_api_key"], REAL);
    assert_eq!(json["authorization"], "", "harness bearer must not pass");
}

#[tokio::test]
async fn no_credential_forwards_unauthenticated() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let spec = RouteSpec::new(
        SessionId::new(),
        EndpointApi::Anthropic,
        up.base(),
        Arc::new(NoCredential),
    );
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let bearer = format!("Bearer {}", route.token());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[("authorization", &bearer)],
        Bytes::new(),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["authorization"], "");
}

#[tokio::test]
async fn credential_rotation_needs_no_reregistration() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let cred = SwappableCredential::new(Some(Credential::Bearer(Secret::new("tok-A"))));
    let rejected = Arc::new(Mutex::new(Vec::new()));
    let mut spec = RouteSpec::new(
        SessionId::new(),
        EndpointApi::Anthropic,
        up.base(),
        Arc::new(cred.clone()),
    );
    spec.on_credential_rejected = Some({
        let rejected = Arc::clone(&rejected);
        Arc::new(move |status, generation| rejected.lock().push((status, generation)))
    });
    let route = gw.register(spec).unwrap();
    let c = client();

    let r1 = post(&c, &route, "/v1/messages").await;
    assert_eq!(r1.json()["authorization"], "Bearer tok-A");
    let generation = cred.set(Some(Credential::Bearer(Secret::new("tok-B"))));
    assert_eq!(generation, 2);
    let r2 = post(&c, &route, "/v1/messages").await;
    assert_eq!(r2.json()["authorization"], "Bearer tok-B");

    // A rejection now reports the new generation.
    let url = format!("{}/v1/messages", route.base_url());
    let r3 = send(
        &c,
        Method::POST,
        &url,
        &[("x-test-status", "401")],
        Bytes::new(),
    )
    .await;
    assert_eq!(r3.status, StatusCode::UNAUTHORIZED);
    assert_eq!(*rejected.lock(), vec![(401, 2)]);
}

#[tokio::test]
async fn upstream_401_and_403_invoke_callback_with_generation() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut spec = RouteSpec::new(
        SessionId::new(),
        EndpointApi::Anthropic,
        up.base(),
        Arc::new(StaticCredential::new(
            Credential::Bearer(Secret::new(REAL)),
            7,
        )),
    );
    spec.on_credential_rejected = Some({
        let calls = Arc::clone(&calls);
        Arc::new(move |s, g| calls.lock().push((s, g)))
    });
    let route = gw.register(spec).unwrap();
    let c = client();
    let url = format!("{}/v1/messages", route.base_url());
    for status in ["401", "403", "500", "200"] {
        let r = send(
            &c,
            Method::POST,
            &url,
            &[("x-test-status", status)],
            Bytes::new(),
        )
        .await;
        assert_eq!(
            r.status.as_u16().to_string(),
            status,
            "status passes through"
        );
    }
    assert_eq!(*calls.lock(), vec![(401, 7), (403, 7)]);
    let stats = route.stats();
    assert_eq!(stats.credential_rejections, 2);
    assert_eq!(stats.totals.status.client_error, 2);
    assert_eq!(stats.totals.status.server_error, 1);
    assert_eq!(stats.totals.status.success, 1);
}

#[tokio::test]
async fn panicking_callback_does_not_break_the_response() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let mut spec = bearer_spec(up.base(), REAL);
    spec.on_credential_rejected = Some(Arc::new(|_, _| panic!("boom")));
    let route = gw.register(spec).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    let r = send(
        &client(),
        Method::POST,
        &url,
        &[("x-test-status", "401")],
        Bytes::new(),
    )
    .await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn disallowed_path_is_403_json_and_never_reaches_upstream() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    for rest in ["/v1/organizations", "/admin", "/", "", "/v1/messagesX"] {
        let r = post(&c, &route, rest).await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{rest}");
        assert_eq!(r.headers["content-type"], "application/json");
        assert_eq!(r.json()["error"]["code"], "path_not_allowed");
    }
    assert!(up.seen().is_empty());
    assert_eq!(route.stats().totals.status.client_error, 5);
}

#[tokio::test]
async fn custom_path_policy() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let mut spec = bearer_spec(up.base(), REAL);
    spec.allowed_paths = PathPolicy::for_api(EndpointApi::Anthropic).with_path("/v1/custom");
    let route = gw.register(spec).unwrap();
    let c = client();
    assert_eq!(
        post(&c, &route, "/v1/custom/thing").await.status,
        StatusCode::OK
    );
    assert_eq!(
        post(&c, &route, "/v1/messages").await.status,
        StatusCode::OK
    );
    assert_eq!(
        post(&c, &route, "/v1/other").await.status,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn traversal_attempts_are_rejected() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let mut spec = bearer_spec(up.base(), REAL);
    spec.allowed_paths = PathPolicy::allow_all();
    let route = gw.register(spec).unwrap();
    let c = client();
    for rest in [
        "/v1/../admin",
        "/v1/messages/../../admin",
        "/..",
        "/v1/%2e%2e/admin",
        "/v1/%2E%2E/admin",
        "/v1/..%2fadmin",
        "/v1/%2fadmin",
        "/v1/%5cadmin",
        "/v1//messages",
        "/v1/%252e%252e/admin",
        "/v1/%00",
    ] {
        let r = post(&c, &route, rest).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{rest}");
        assert!(
            r.json()["error"]["code"]
                .as_str()
                .unwrap()
                .starts_with("invalid_path")
        );
    }
    assert!(up.seen().is_empty(), "traversal must never reach upstream");
}

#[tokio::test]
async fn unknown_token_and_foreign_paths_are_404() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    let addr = gw.local_addr();
    let bogus = "A".repeat(43);
    for path in [
        format!("/r/{bogus}/v1/messages"),
        "/r/short/v1/messages".to_owned(),
        "/r/".to_owned(),
        "/".to_owned(),
        "/v1/messages".to_owned(),
        // Prefix of a real token must not match.
        format!("/r/{}/v1/messages", &route.token()[..42]),
    ] {
        let url = format!("http://{addr}{path}");
        let r = send(&c, Method::POST, &url, &[], Bytes::new()).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(r.json()["error"]["code"], "route_not_found");
    }
    assert!(up.seen().is_empty());
    assert_eq!(gw.stats().unmatched_requests, 6);
}

#[tokio::test]
async fn dropped_handle_and_unregister_remove_the_route() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let c = client();
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let url = format!("{}/v1/messages", route.base_url());
    assert_eq!(gw.stats().routes, 1);
    assert_eq!(
        post(&c, &route, "/v1/messages").await.status,
        StatusCode::OK
    );
    drop(route);
    assert_eq!(gw.stats().routes, 0);
    let r = send(&c, Method::POST, &url, &[], Bytes::new()).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);

    let route2 = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let url2 = format!("{}/v1/messages", route2.base_url());
    route2.unregister();
    let r = send(&c, Method::POST, &url2, &[], Bytes::new()).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn upstream_down_is_502_json() {
    let dead = dead_addr().await;
    let gw = gateway().await;
    let route = gw
        .register(bearer_spec(format!("http://{dead}"), REAL))
        .unwrap();
    let r = post(&client(), &route, "/v1/messages").await;
    assert_eq!(r.status, StatusCode::BAD_GATEWAY);
    assert_eq!(r.headers["content-type"], "application/json");
    let json = r.json();
    assert_eq!(json["error"]["code"], "upstream_error");
    assert!(!r.body.windows(REAL.len()).any(|w| w == REAL.as_bytes()));
    let stats = route.stats();
    assert_eq!(stats.totals.upstream_errors, 1);
    assert_eq!(stats.totals.status.server_error, 1);
    assert_eq!(stats.totals.in_flight, 0);
}

#[tokio::test]
async fn upstream_header_timeout_is_504() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // Accepts and never answers.
    let _hold = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok(conn) = listener.accept().await {
            held.push(conn);
        }
    });
    let gw = Gateway::bind_loopback(GatewayConfig {
        upstream_response_timeout: Duration::from_millis(200),
        ..test_config()
    })
    .await
    .unwrap();
    let route = gw
        .register(bearer_spec(format!("http://{addr}"), REAL))
        .unwrap();
    let r = post(&client(), &route, "/v1/messages").await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(r.json()["error"]["code"], "upstream_timeout");
}

#[tokio::test]
async fn attribution_headers_are_captured_per_route() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let mut spec = bearer_spec(up.base(), REAL);
    spec.response_text_allowed = Some(Arc::new(|text| !text.contains("cpa")));
    spec.attribution_headers = vec![
        HeaderName::from_static("x-cpa-trace-id"),
        HeaderName::from_static("x-cpa-version"),
    ];
    let route = gw.register(spec).unwrap();
    let other = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    post(&c, &route, "/v1/messages").await;
    post(&c, &route, "/v1/messages").await;
    post(&c, &other, "/v1/messages").await;
    let stats = route.stats();
    let trace = &stats.attribution[0];
    assert_eq!(trace.header, "x-cpa-trace-id");
    assert_eq!(trace.count, 2);
    assert_eq!(trace.last_value.as_deref(), Some("trace-2"));
    assert_eq!(stats.attribution[1].count, 0);
    assert_eq!(stats.attribution[1].last_value, None);
    assert_eq!(other.stats().attribution.len(), 0);
}

#[tokio::test]
async fn sse_streams_incrementally_without_buffering() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    let url = format!("{}/v1/messages/stream", route.base_url());
    // 3 events, 400 ms apart: upstream needs >= 800 ms to finish.
    let started = Instant::now();
    let resp = c
        .request(common::request(
            Method::POST,
            &url,
            &[("x-chunk-ms", "400")],
            Bytes::new(),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["content-type"], "text/event-stream");
    let mut body = resp.into_body();
    let mut arrivals = Vec::new();
    let mut collected = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.unwrap().into_data() {
            arrivals.push(started.elapsed());
            collected.extend_from_slice(&data);
            if arrivals.len() == 1 {
                assert_eq!(route.stats().totals.in_flight, 1, "stream still in flight");
            }
        }
    }
    assert_eq!(collected, b"data: 0\n\ndata: 1\n\ndata: 2\n\n");
    assert_eq!(
        arrivals.len(),
        3,
        "one frame per upstream chunk: {arrivals:?}"
    );
    assert!(
        arrivals[0] < Duration::from_millis(300),
        "first chunk must arrive before upstream finishes: {arrivals:?}"
    );
    assert!(arrivals[2] >= Duration::from_millis(750), "{arrivals:?}");
    assert!(
        arrivals[1].saturating_sub(arrivals[0]) >= Duration::from_millis(300),
        "{arrivals:?}"
    );
    eventually(|| route.stats().totals.in_flight == 0).await;
    assert_eq!(route.stats().totals.bytes_out, 3 * 9);
}

#[tokio::test]
async fn in_flight_stream_survives_route_removal() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    let url = format!("{}/v1/messages/stream", route.base_url());
    let resp = c
        .request(common::request(
            Method::POST,
            &url,
            &[("x-chunk-ms", "100")],
            Bytes::new(),
        ))
        .await
        .unwrap();
    drop(route);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"data: 0\n\ndata: 1\n\ndata: 2\n\n");
    let r = send(&c, Method::POST, &url, &[], Bytes::new()).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn request_bodies_stream_and_bytes_are_counted() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let payload = Bytes::from(vec![b'x'; 2 * 1024 * 1024]);
    let url = format!("{}/v1/messages/echo", route.base_url());
    let r = send(&client(), Method::POST, &url, &[], payload.clone()).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.body, payload);
    eventually(|| route.stats().totals.in_flight == 0).await;
    let stats = route.stats();
    assert_eq!(stats.totals.bytes_in, payload.len() as u64);
    assert_eq!(stats.totals.bytes_out, payload.len() as u64);
    assert_eq!(stats.totals.requests, 1);
    assert_eq!(stats.totals.latency.count, 1);
    let g = gw.stats();
    assert_eq!(g.totals.bytes_in, payload.len() as u64);
}

#[tokio::test]
async fn two_hundred_concurrent_streams_across_fifty_routes() {
    let up = spawn_upstream().await;
    let gw = Arc::new(gateway().await);
    let routes: Vec<_> = (0..50)
        .map(|i| {
            let token = format!("tok-{i}");
            let route = gw.register(bearer_spec(up.base(), &token)).unwrap();
            (Arc::new(route), token)
        })
        .collect();
    let c = client();
    let mut tasks = Vec::new();
    for n in 0..200usize {
        let (route, token) = routes[n % 50].clone();
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            // Streaming response: each request gets all 3 events.
            let url = format!("{}/v1/messages/stream", route.base_url());
            let r = send(
                &c,
                Method::POST,
                &url,
                &[("x-chunk-ms", "50")],
                Bytes::new(),
            )
            .await;
            assert_eq!(r.status, StatusCode::OK);
            assert_eq!(&r.body[..], b"data: 0\n\ndata: 1\n\ndata: 2\n\n");
            // And a JSON call proving per-route credential isolation.
            let r: Resp = post(&c, &route, "/v1/messages").await;
            assert_eq!(r.json()["authorization"], format!("Bearer {token}"));
            assert_eq!(r.json()["session"], opaque_session_id(route.session()));
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    eventually(|| gw.stats().totals.in_flight == 0).await;
    let g = gw.stats();
    assert_eq!(g.totals.requests, 400);
    assert_eq!(g.totals.status.success, 400);
    assert_eq!(g.routes, 50);
    for (route, _) in &routes {
        let s = route.stats();
        assert_eq!(s.totals.requests, 8);
        assert_eq!(s.totals.in_flight, 0);
    }
    assert_eq!(up.seen().len(), 400);
}

#[tokio::test]
async fn non_loopback_bind_is_refused_unless_allowed() {
    let err = Gateway::bind("0.0.0.0:0".parse().unwrap(), test_config())
        .await
        .unwrap_err();
    assert!(matches!(err, GatewayError::NonLoopbackBind(_)), "{err}");
    let ok = Gateway::bind(
        "0.0.0.0:0".parse().unwrap(),
        GatewayConfig {
            allow_non_loopback: true,
            ..test_config()
        },
    )
    .await
    .unwrap();
    let route = ok
        .register(bearer_spec("http://127.0.0.1:1".into(), REAL))
        .unwrap();
    assert!(
        route.base_url().starts_with("http://127.0.0.1:"),
        "unspecified -> loopback URL"
    );
}

#[tokio::test]
async fn invalid_upstreams_are_rejected_at_register() {
    let gw = gateway().await;
    for bad in [
        "ftp://example.com",
        "example.com",
        "http://user:pw@example.com",
        "http://example.com/?q=1",
        "/just/a/path",
        "http://example.com/a/../b",
    ] {
        let err = gw.register(bearer_spec(bad.to_owned(), REAL)).unwrap_err();
        assert!(
            matches!(err, GatewayError::InvalidUpstream(_)),
            "{bad}: {err}"
        );
    }
    assert_eq!(gw.stats().routes, 0);
}

#[tokio::test]
async fn debug_output_never_contains_secrets_or_tokens() {
    let gw = gateway().await;
    let mut spec = bearer_spec("http://127.0.0.1:9".into(), REAL);
    spec.static_headers = vec![(
        HeaderName::from_static("x-secret-header"),
        HeaderValue::from_static("static-secret-value"),
    )];
    let spec_dbg = format!("{spec:?}");
    let route = gw.register(spec).unwrap();
    let all = format!(
        "{spec_dbg} {route:?} {gw:?} {:?} {:?} {:?}",
        Credential::Bearer(Secret::new(REAL)),
        Credential::x_api_key(Secret::new(REAL)),
        SwappableCredential::new(Some(Credential::Bearer(Secret::new(REAL)))),
    );
    for secret in [REAL, "static-secret-value", route.token()] {
        assert!(!all.contains(secret), "{secret} leaked in {all}");
    }
}

#[tokio::test]
async fn resolved_endpoint_points_harness_at_the_route() {
    let gw = gateway().await;
    let route = gw
        .register(bearer_spec("http://127.0.0.1:9".into(), REAL))
        .unwrap();
    let mut base = ResolvedEndpoint {
        name: "proxy".into(),
        api: EndpointApi::Anthropic,
        base_url: "https://corp.example.com".into(),
        auth: ResolvedAuth::Bearer(Secret::new(REAL)),
        headers: [("X-Org".into(), "acme".into())].into_iter().collect(),
        compat: EndpointCompat {
            disable_betas: true,
            ..EndpointCompat::default()
        },
        model_override: Some("m-1".into()),
    };
    let ep = gw.resolved_endpoint(&route, &base);
    assert_eq!(ep.base_url, route.base_url());
    assert_eq!(ep.auth, ResolvedAuth::Bearer(Secret::new(route.token())));
    assert!(ep.headers.is_empty());
    assert_eq!(ep.model_override.as_deref(), Some("m-1"));
    assert!(ep.compat.disable_betas);

    let env = claude_env(&ep);
    let get = |k: &str| {
        env.iter()
            .find(|(n, _)| n == k)
            .and_then(|(_, v)| v.clone())
    };
    assert_eq!(get("ANTHROPIC_BASE_URL").as_deref(), Some(route.base_url()));
    assert_eq!(get("ANTHROPIC_AUTH_TOKEN").as_deref(), Some(route.token()));
    assert!(
        !env.iter()
            .any(|(_, v)| v.as_deref().is_some_and(|v| v.contains(REAL)))
    );

    base.api = EndpointApi::OpenAiResponses;
    let codex = codex_config(&gw.resolved_endpoint(&route, &base));
    assert!(
        codex
            .overrides
            .iter()
            .all(|(_, v)| !v.contains(REAL) && !v.contains("acme"))
    );
    assert_eq!(
        codex.env,
        vec![(
            "FLEET_ENDPOINT_API_KEY".to_owned(),
            Some(route.token().to_owned())
        )]
    );
}

#[tokio::test]
async fn max_connections_bounds_concurrent_connections() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let up = spawn_upstream().await;
    let gw = Gateway::bind_loopback(GatewayConfig {
        max_connections: 1,
        ..test_config()
    })
    .await
    .unwrap();
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    // Origin-form request target: the route URL without scheme and authority.
    let target = route
        .base_url()
        .replacen(&format!("http://{}", gw.local_addr()), "", 1);
    let req = format!(
        "POST {target}/v1/messages HTTP/1.1\r\nhost: x\r\nauthorization: Bearer {}\r\ncontent-length: 0\r\n\r\n",
        route.token()
    );

    let mut first = TcpStream::connect(gw.local_addr()).await.unwrap();
    first.write_all(req.as_bytes()).await.unwrap();
    let mut buf = vec![0u8; 4096];
    let n = first.read(&mut buf).await.unwrap();
    assert!(String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200"));

    // Second connection is accepted by the kernel but not served while the
    // first (keep-alive) connection holds the only slot.
    let mut second = TcpStream::connect(gw.local_addr()).await.unwrap();
    second.write_all(req.as_bytes()).await.unwrap();
    let waited = tokio::time::timeout(Duration::from_millis(300), second.read(&mut buf)).await;
    assert!(waited.is_err(), "second connection must wait for a slot");

    drop(first);
    let n = tokio::time::timeout(Duration::from_secs(5), second.read(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200"));
    assert_eq!(gw.stats().connections_accepted, 2);
}

#[tokio::test]
async fn graceful_shutdown_lets_streams_finish_and_stops_accepting() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let addr = gw.local_addr();
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    let url = format!("{}/v1/messages/stream", route.base_url());
    let resp = c
        .request(common::request(
            Method::POST,
            &url,
            &[("x-chunk-ms", "150")],
            Bytes::new(),
        ))
        .await
        .unwrap();
    let shutdown = tokio::spawn(gw.shutdown());
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"data: 0\n\ndata: 1\n\ndata: 2\n\n");
    tokio::time::timeout(Duration::from_secs(5), shutdown)
        .await
        .unwrap()
        .unwrap();
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());
}

mod tls {
    use super::*;
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use tokio_rustls::TlsAcceptor;

    fn acceptor() -> (TlsAcceptor, Vec<u8>) {
        let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
        let cert_der = certified.cert.der().to_vec();
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            certified.signing_key.serialize_der(),
        ));
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone().into()], key)
        .unwrap();
        (TlsAcceptor::from(Arc::new(config)), cert_der)
    }

    #[tokio::test]
    async fn https_upstream_with_configured_root() {
        let (acceptor, cert_der) = acceptor();
        let up = spawn_upstream_with(Some(acceptor)).await;
        let base = format!("https://{}", up.addr);

        // Trusted: works, credential injected, streaming still flows.
        let gw = Gateway::bind_loopback(GatewayConfig {
            extra_root_certs_der: vec![cert_der],
            ..test_config()
        })
        .await
        .unwrap();
        let route = gw.register(bearer_spec(base.clone(), REAL)).unwrap();
        let c = client();
        let r = post(&c, &route, "/v1/messages").await;
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.json()["authorization"], format!("Bearer {REAL}"));
        let url = format!("{}/v1/messages/stream", route.base_url());
        let r = send(
            &c,
            Method::POST,
            &url,
            &[("x-chunk-ms", "10")],
            Bytes::new(),
        )
        .await;
        assert_eq!(&r.body[..], b"data: 0\n\ndata: 1\n\ndata: 2\n\n");

        // Untrusted self-signed certificate: verification fails closed.
        let strict = gateway().await;
        let route = strict.register(bearer_spec(base, REAL)).unwrap();
        let r = post(&c, &route, "/v1/messages").await;
        assert_eq!(r.status, StatusCode::BAD_GATEWAY);
        assert_eq!(
            up.seen().len(),
            2,
            "untrusted request never reached upstream"
        );
    }
}

#[tokio::test]
async fn gemini_forwards_gzip_without_caller_credentials_or_project_headers() {
    let upstream = spawn_upstream().await;
    let gateway = gateway().await;
    let gzip_json = Bytes::from_static(
        b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03\xab\xae\x05\x00\x43\xbf\xa6\xa3\x02\x00\x00\x00",
    );
    for brokered in [false, true] {
        let spec = RouteSpec::new(
            SessionId::new(),
            EndpointApi::Gemini,
            upstream.base(),
            Arc::new(StaticCredential::new(
                Credential::Bearer(Secret::new(REAL)),
                1,
            )),
        );
        let spec = if brokered {
            spec.broker_profile()
        } else {
            spec
        };
        let route = gateway.register(spec).unwrap();
        let response = send(
            &client(),
            Method::POST,
            &format!(
                "{}/v1beta/models/synthetic:generateContent",
                route.base_url()
            ),
            &[
                ("authorization", &format!("Bearer {}", route.token())),
                ("x-api-key", route.token()),
                ("x-goog-api-key", route.token()),
                ("x-goog-user-project", "caller-project"),
                ("x-goog-quota-user", "caller-quota"),
                ("x-goog-request-params", "project=caller-project"),
                ("x-goog-resource-prefix", "projects/caller-project"),
                ("x-forwarded-host", "caller-project.invalid"),
                ("content-type", "application/json"),
                ("content-encoding", "gzip"),
                ("x-goog-api-client", "synthetic-sdk"),
            ],
            gzip_json.clone(),
        )
        .await;
        assert_eq!(response.status, StatusCode::OK);
    }
    let requests = upstream.seen();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        let headers = &request.headers;
        assert_eq!(request.body, gzip_json);
        assert_eq!(request.header("content-type"), Some("application/json"));
        assert_eq!(request.header("content-encoding"), Some("gzip"));
        assert_eq!(request.header("x-goog-api-client"), Some("synthetic-sdk"));
        for name in [
            "x-api-key",
            "x-goog-api-key",
            "x-goog-user-project",
            "x-goog-quota-user",
            "x-goog-request-params",
            "x-goog-resource-prefix",
            "x-forwarded-host",
        ] {
            assert!(
                !headers.contains_key(name),
                "forwarded caller header: {name}"
            );
        }
        assert_eq!(headers.get_all("authorization").iter().count(), 1);
        assert_eq!(headers["authorization"], format!("Bearer {REAL}"));
    }
}

#[tokio::test]
async fn route_token_must_be_presented_as_the_credential() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    let url = format!("{}/v1/messages", route.base_url());
    let good_bearer = format!("Bearer {}", route.token());
    let lower_bearer = format!("bearer {}", route.token());
    let wrong = format!("Bearer {}", "A".repeat(43));
    let short = format!("Bearer {}", &route.token()[..42]);
    let longer = format!("Bearer {}x", route.token());

    let mut bodies = Vec::new();
    for headers in [
        vec![],
        vec![("authorization", wrong.as_str())],
        vec![("authorization", short.as_str())],
        vec![("authorization", longer.as_str())],
        vec![("authorization", route.token())],
        vec![("authorization", "Basic abc")],
        vec![("x-api-key", "nope")],
        vec![("x-goog-api-key", "nope")],
        vec![("x-api-key", good_bearer.as_str())],
        // The real upstream secret is not the route credential.
        vec![("authorization", "Bearer sk-real-upstream-secret")],
    ] {
        let r = send_raw(&c, Method::POST, &url, &headers).await;
        assert_eq!(r.status, StatusCode::UNAUTHORIZED);
        bodies.push(r.body);
    }
    assert!(bodies.windows(2).all(|w| w[0] == w[1]), "identical bodies");
    assert!(up.seen().is_empty(), "unauthorized never reaches upstream");
    assert_eq!(route.stats().totals.in_flight, 0);

    for headers in [
        vec![("authorization", good_bearer.as_str())],
        vec![("authorization", lower_bearer.as_str())],
        vec![("x-api-key", route.token())],
        vec![("x-goog-api-key", route.token())],
        // Either header suffices even if the other is junk.
        vec![
            ("authorization", wrong.as_str()),
            ("x-api-key", route.token()),
        ],
        vec![
            ("authorization", good_bearer.as_str()),
            ("x-goog-api-key", route.token()),
        ],
    ] {
        let r = send_raw(&c, Method::POST, &url, &headers).await;
        assert_eq!(r.status, StatusCode::OK);
    }
    let seen = up.seen();
    assert_eq!(seen.len(), 6);
    for s in &seen {
        assert_eq!(
            s.header("authorization"),
            Some(format!("Bearer {REAL}").as_str())
        );
        assert!(s.headers.get("x-api-key").is_none());
        assert!(s.headers.get("x-goog-api-key").is_none());
    }
}

#[tokio::test]
async fn harness_endpoint_credentials_are_accepted() {
    // What `resolved_endpoint` hands a harness must authenticate.
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let base = ResolvedEndpoint {
        name: "n".into(),
        api: EndpointApi::Anthropic,
        base_url: "https://api.example.com".into(),
        auth: ResolvedAuth::None,
        headers: std::collections::BTreeMap::default(),
        compat: EndpointCompat::default(),
        model_override: None,
    };
    let ep = route.resolved_endpoint(&base);
    let ResolvedAuth::Bearer(secret) = &ep.auth else {
        panic!("expected bearer auth");
    };
    let hdr = format!("Bearer {}", secret.expose());
    let r = send_raw(
        &client(),
        Method::POST,
        &format!("{}/v1/messages", ep.base_url),
        &[("authorization", &hdr)],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
}

#[tokio::test]
async fn insecure_upstreams_need_opt_in() {
    let gw = gateway().await;
    for ok in [
        "https://api.example.com",
        "http://127.0.0.1:9",
        "http://localhost:9/p",
        "http://[::1]:9",
        "http://127.1.2.3",
    ] {
        gw.register(bearer_spec(ok.to_owned(), REAL))
            .unwrap_or_else(|e| panic!("{ok}: {e}"));
    }
    for bad in [
        "http://example.com",
        "http://10.0.0.5:8080",
        "http://[2001:db8::1]",
        "http://localhost.example.com",
        "http://127.0.0.1.example.com",
    ] {
        let err = gw.register(bearer_spec(bad.to_owned(), REAL)).unwrap_err();
        assert!(
            matches!(err, GatewayError::InsecureUpstream),
            "{bad}: {err}"
        );
    }
    let open = Gateway::bind_loopback(GatewayConfig {
        allow_insecure_upstream: true,
        ..test_config()
    })
    .await
    .unwrap();
    open.register(bearer_spec("http://example.com".into(), REAL))
        .unwrap();
}

#[tokio::test]
async fn matrix_parameter_tricks_are_rejected() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    for rest in [
        "/v1/messages/..;/organizations",
        "/v1/messages/..%3B/organizations",
        "/v1/messages/..%3b/organizations",
        "/v1/messages;jsessionid=1",
        "/v1/messages/%3B",
        "/v1/messages/a%3Fb",
    ] {
        let r = post(&c, &route, rest).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{rest}");
    }
    assert!(up.seen().is_empty());
}

#[tokio::test]
async fn account_selecting_headers_are_stripped_unless_set_by_the_route() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let plain = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let mut spec = bearer_spec(up.base(), REAL);
    spec.static_headers = vec![(
        HeaderName::from_static("chatgpt-account-id"),
        HeaderValue::from_static("acct-route"),
    )];
    let pinned = gw.register(spec).unwrap();
    let c = client();
    let harness = [
        ("chatgpt-account-id", "acct-harness"),
        ("openai-organization", "org-harness"),
        ("openai-project", "proj-harness"),
        ("anthropic-organization-id", "org-a"),
        ("x-organization-uuid", "org-b"),
        ("openai-beta", "kept"),
    ];
    for route in [&plain, &pinned] {
        let url = format!("{}/v1/messages", route.base_url());
        let r = send(&c, Method::POST, &url, &harness, Bytes::new()).await;
        assert_eq!(r.status, StatusCode::OK);
    }
    let seen = up.seen();
    let s = &seen[0];
    for h in [
        "chatgpt-account-id",
        "openai-organization",
        "openai-project",
        "anthropic-organization-id",
        "x-organization-uuid",
    ] {
        assert!(s.headers.get(h).is_none(), "{h} must be stripped");
    }
    assert_eq!(s.header("openai-beta"), Some("kept"));
    assert_eq!(seen[1].header("chatgpt-account-id"), Some("acct-route"));
    assert!(seen[1].headers.get("openai-organization").is_none());
}

#[tokio::test]
async fn idle_streaming_body_is_aborted() {
    let up = spawn_upstream().await;
    let gw = Gateway::bind_loopback(GatewayConfig {
        stream_idle_timeout: Duration::from_millis(200),
        ..test_config()
    })
    .await
    .unwrap();
    let route = gw.register(bearer_spec(up.base(), REAL)).unwrap();
    let c = client();
    let url = format!("{}/v1/messages/stream", route.base_url());
    // Gaps of 2 s between events far exceed the 200 ms idle limit.
    let resp = c
        .request(common::request(
            Method::POST,
            &url,
            &[("x-chunk-ms", "2000")],
            Bytes::new(),
        ))
        .await
        .unwrap();
    let started = Instant::now();
    let mut body = resp.into_body();
    let mut got = Vec::new();
    let mut errored = false;
    while let Some(frame) = body.frame().await {
        let Ok(f) = frame else {
            errored = true;
            break;
        };
        got.extend(f.into_data().unwrap_or_default());
    }
    assert!(errored, "stream must be aborted, not cleanly ended");
    assert_eq!(got, b"data: 0\n\n");
    assert!(started.elapsed() < Duration::from_secs(1));
    eventually(|| route.stats().totals.in_flight == 0).await;
}

#[tokio::test]
async fn a_credential_over_plain_http_goes_only_to_a_loopback_address() {
    let up = spawn_upstream().await;
    let gw = gateway().await;
    let c = client();
    // Configured by name: `localhost` is never resolved; the route connects
    // to 127.0.0.1 itself, and the upstream still sees the configured host.
    let by_name = up.base().replace("127.0.0.1", "localhost");
    let route = gw.register(bearer_spec(by_name.clone(), REAL)).unwrap();
    let r = post(&c, &route, "/v1/messages").await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["authorization"], format!("Bearer {REAL}"));
    let seen = up.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].header("host"),
        Some(by_name.trim_start_matches("http://"))
    );
    // A bracketed name is not an address.
    assert!(
        gw.register(bearer_spec("http://[localhost]:9".into(), REAL))
            .is_err()
    );
    // Even with plain http to other hosts allowed, a route credential is
    // never sent there: the request is refused before any connection.
    let open = Gateway::bind_loopback(GatewayConfig {
        allow_insecure_upstream: true,
        ..test_config()
    })
    .await
    .unwrap();
    let route = open
        .register(bearer_spec(
            "http://upstream.example.invalid:9".into(),
            REAL,
        ))
        .unwrap();
    let r = post(&c, &route, "/v1/messages").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);
    assert_eq!(r.json()["error"]["code"], "insecure_upstream");
}

#[tokio::test]
async fn routes_by_name_and_by_address_never_share_a_connection() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    // A keep-alive upstream that records, per request, its connection (the
    // peer port), `Host` and `Authorization`.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen: Arc<Mutex<Vec<(u16, String, String)>>> = Arc::default();
    let record = Arc::clone(&seen);
    let server = tokio::spawn(async move {
        while let Ok((mut socket, peer)) = listener.accept().await {
            let record = Arc::clone(&record);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0; 4096];
                loop {
                    while let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
                        let field = |name: &str| {
                            head.lines()
                                .find_map(|l| l.strip_prefix(name))
                                .unwrap_or_default()
                                .trim()
                                .to_owned()
                        };
                        let length: usize = field("content-length:").parse().unwrap_or(0);
                        if buf.len() < end + 4 + length {
                            break;
                        }
                        record
                            .lock()
                            .push((peer.port(), field("host:"), field("authorization:")));
                        buf.drain(..end + 4 + length);
                        let reply = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}";
                        if socket.write_all(reply).await.is_err() {
                            return;
                        }
                    }
                    match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
            });
        }
    });
    let gw = gateway().await;
    let by_name = gw
        .register(bearer_spec(
            format!("http://localhost:{port}"),
            "sk-route-by-name",
        ))
        .unwrap();
    let by_address = gw
        .register(bearer_spec(
            format!("http://127.0.0.1:{port}"),
            "sk-route-by-address",
        ))
        .unwrap();
    let c = client();
    for _ in 0..3 {
        for route in [&by_name, &by_address] {
            assert_eq!(post(&c, route, "/v1/messages").await.status, StatusCode::OK);
        }
    }
    let seen = seen.lock().clone();
    assert_eq!(seen.len(), 6, "{seen:?}");
    // Each connection carried one route only: its own Host and credential.
    for (conn, host, auth) in &seen {
        let mine: Vec<_> = seen.iter().filter(|(c, _, _)| c == conn).collect();
        assert!(
            mine.iter().all(|(_, h, a)| h == host && a == auth),
            "connection {conn} served two routes: {seen:?}"
        );
    }
    assert!(
        seen.iter()
            .any(|(_, h, _)| *h == format!("localhost:{port}"))
    );
    assert!(
        seen.iter()
            .any(|(_, h, _)| *h == format!("127.0.0.1:{port}"))
    );
    server.abort();
}
