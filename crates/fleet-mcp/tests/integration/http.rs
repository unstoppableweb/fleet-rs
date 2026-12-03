//! The streamable HTTP endpoint: authentication, loopback-only binding,
//! DNS-rebinding defenses and a real `tools/call` against `fleetd`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use crate::common;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use common::{Env, temp_repo};
use fleet_mcp::{Error, bind_http, http_router};
use http_body_util::{BodyExt as _, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};

const TOKEN: &str = "test-token-0123456789abcdef";

/// A running server on an ephemeral loopback port.
struct Server {
    addr: SocketAddr,
    _env: Env,
    shutdown: tokio_util::sync::CancellationToken,
}

impl Server {
    async fn start() -> Self {
        let env = Env::new();
        let mut options = env.options();
        options.connect.client.kind = fleet_protocol::ClientKind::McpHttp;
        let server = bind_http("127.0.0.1:0".parse().unwrap(), TOKEN, options)
            .await
            .unwrap();
        let addr = server.local_addr().unwrap();
        let shutdown = server.shutdown_token();
        tokio::spawn(server.serve());
        Self {
            addr,
            _env: env,
            shutdown,
        }
    }

    fn url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

struct Reply {
    status: StatusCode,
    headers: hyper::HeaderMap,
    body: String,
}

/// Sends one request and reads the response until a JSON-RPC message with
/// `want_id` arrives (SSE) or the body ends (plain responses).
async fn send(
    url: &str,
    method: Method,
    headers: &[(&str, &str)],
    body: Option<Value>,
    want_id: Option<u64>,
) -> Reply {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder().method(method).uri(url);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let payload = body.map_or_else(Bytes::new, |b| Bytes::from(b.to_string()));
    let request = builder.body(Full::new(payload)).unwrap();
    let response = tokio::time::timeout(Duration::from_secs(60), client.request(request))
        .await
        .expect("request timed out")
        .expect("request failed");
    let status = response.status();
    let headers = response.headers().clone();
    let mut body = response.into_body();
    let mut text = String::new();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(60), body.frame())
            .await
            .expect("body timed out");
        let Some(frame) = frame else { break };
        if let Ok(data) = frame.unwrap().into_data() {
            text.push_str(&String::from_utf8_lossy(&data));
        }
        if let Some(id) = want_id
            && sse_messages(&text).iter().any(|m| m["id"] == id)
        {
            break;
        }
    }
    Reply {
        status,
        headers,
        body: text,
    }
}

/// JSON messages found in an SSE body (or the body itself when plain JSON).
fn sse_messages(body: &str) -> Vec<Value> {
    let mut found: Vec<Value> = body
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .filter_map(|d| serde_json::from_str(d.trim()).ok())
        .collect();
    if found.is_empty()
        && let Ok(v) = serde_json::from_str::<Value>(body)
    {
        found.push(v);
    }
    found
}

fn authed<'a>(extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut h = vec![
        (
            "authorization",
            Box::leak(format!("Bearer {TOKEN}").into_boxed_str()) as &str,
        ),
        ("content-type", "application/json"),
        ("accept", "application/json, text/event-stream"),
    ];
    h.extend_from_slice(extra);
    h
}

fn initialize() -> Value {
    json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "http-test", "version": "0"}}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_without_a_valid_bearer_token_are_rejected_before_mcp() {
    let server = Server::start().await;
    let url = server.url();

    let none = send(
        &url,
        Method::POST,
        &[("content-type", "application/json")],
        Some(initialize()),
        None,
    )
    .await;
    assert_eq!(none.status, StatusCode::UNAUTHORIZED);
    assert!(none.headers.contains_key("www-authenticate"));
    assert!(
        !none.body.contains("jsonrpc"),
        "no MCP processing: {}",
        none.body
    );

    for wrong in [
        "Bearer wrong-token-0123456789",
        "Bearer ",
        "Basic dGVzdDp0ZXN0",
        &format!("Bearer {TOKEN}x"),
        &format!("Bearer {}", &TOKEN[..TOKEN.len() - 1]),
    ] {
        let reply = send(
            &url,
            Method::POST,
            &[
                ("content-type", "application/json"),
                ("authorization", wrong),
            ],
            Some(initialize()),
            None,
        )
        .await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "{wrong}");
    }

    // Other paths and methods need the token too (nothing leaks a 404/405).
    let other = send(
        &format!("http://{}/anything", server.addr),
        Method::GET,
        &[],
        None,
        None,
    )
    .await;
    assert_eq!(other.status, StatusCode::UNAUTHORIZED);
    let get = send(&url, Method::GET, &[], None, None).await;
    assert_eq!(get.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_host_and_origin_headers_are_refused_even_with_the_token() {
    let server = Server::start().await;
    let url = server.url();

    let rebinding = send(
        &url,
        Method::POST,
        &authed(&[("host", "evil.example")]),
        Some(initialize()),
        None,
    )
    .await;
    assert_eq!(rebinding.status, StatusCode::FORBIDDEN);
    let lookalike = send(
        &url,
        Method::POST,
        &authed(&[("host", "localhost.evil.example")]),
        Some(initialize()),
        None,
    )
    .await;
    assert_eq!(lookalike.status, StatusCode::FORBIDDEN);

    let browser = send(
        &url,
        Method::POST,
        &authed(&[("origin", "https://evil.example")]),
        Some(initialize()),
        None,
    )
    .await;
    assert_eq!(browser.status, StatusCode::FORBIDDEN);

    // A local web tool (MCP inspector) is fine.
    let local = send(
        &url,
        Method::POST,
        &authed(&[("origin", "http://localhost:6274")]),
        Some(initialize()),
        Some(1),
    )
    .await;
    assert_eq!(local.status, StatusCode::OK, "{}", local.body);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binding_a_non_loopback_address_is_refused() {
    let env = Env::new();
    for addr in ["0.0.0.0:0", "192.0.2.1:0", "[::]:0"] {
        let err = bind_http(addr.parse().unwrap(), TOKEN, env.options())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotLoopback(_)), "{addr}: {err}");
    }
    let weak = bind_http("127.0.0.1:0".parse().unwrap(), "short", env.options())
        .await
        .unwrap_err();
    assert!(matches!(weak, Error::BadToken(_)), "{weak}");
    // The loopback bind itself works and reports a loopback address.
    let ok = bind_http("127.0.0.1:0".parse().unwrap(), TOKEN, env.options())
        .await
        .unwrap();
    assert!(ok.local_addr().unwrap().ip().is_loopback());
    assert!(format!("{ok:?}").contains("HttpServer"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tools_call_works_over_streamable_http() {
    let server = Server::start().await;
    let url = server.url();
    let repo = temp_repo();

    // initialize -> session id -> initialized -> tools/list -> tools/call
    let init = send(
        &url,
        Method::POST,
        &authed(&[]),
        Some(initialize()),
        Some(1),
    )
    .await;
    assert_eq!(init.status, StatusCode::OK, "{}", init.body);
    let session = init
        .headers
        .get("mcp-session-id")
        .expect("session id")
        .to_str()
        .unwrap()
        .to_owned();
    let with_session = |extra: &[(&'static str, &'static str)]| {
        let mut h = authed(extra);
        h.push((
            "mcp-session-id",
            Box::leak(session.clone().into_boxed_str()),
        ));
        h
    };
    let initialized = send(
        &url,
        Method::POST,
        &with_session(&[]),
        Some(json!({"jsonrpc": "2.0", "method": "notifications/initialized"})),
        None,
    )
    .await;
    assert!(initialized.status.is_success(), "{}", initialized.status);

    let list = send(
        &url,
        Method::POST,
        &with_session(&[]),
        Some(json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})),
        Some(2),
    )
    .await;
    let list = sse_messages(&list.body)
        .into_iter()
        .find(|m| m["id"] == 2)
        .unwrap();
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"fleet_session_send"), "{names:?}");
    assert!(names.contains(&"fleet_session_endpoint"), "{names:?}");
    assert!(names.contains(&"fleet_worktree_get_base"), "{names:?}");
    assert!(names.contains(&"fleet_worktree_set_base"), "{names:?}");
    assert_eq!(
        names.len(),
        crate::expected_tools::EXPECTED_TOOLS.len(),
        "{names:?}"
    );

    let call = |id: u64, name: &str, arguments: Value| {
        json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
               "params": {"name": name, "arguments": arguments}})
    };
    let status = send(
        &url,
        Method::POST,
        &with_session(&[]),
        Some(call(3, "fleet_status", json!({}))),
        Some(3),
    )
    .await;
    let status = sse_messages(&status.body)
        .into_iter()
        .find(|m| m["id"] == 3)
        .unwrap();
    assert_eq!(status["result"]["isError"], false, "{status}");
    let text = status["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: Value = serde_json::from_str(text).unwrap();
    assert!(parsed["pid"].as_u64().unwrap() > 0);

    let added = send(
        &url,
        Method::POST,
        &with_session(&[]),
        Some(call(4, "fleet_project_add", json!({"path": repo.path()}))),
        Some(4),
    )
    .await;
    let added = sse_messages(&added.body)
        .into_iter()
        .find(|m| m["id"] == 4)
        .unwrap();
    assert_eq!(added["result"]["isError"], false, "{added}");
    let project: Value =
        serde_json::from_str(added["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(project["id"].as_str().unwrap().starts_with("prj_"));

    // The HTTP endpoint serves whoever holds its bearer, so fleetd cannot
    // verify its caller: a person-only tool is refused, with the words that
    // send the agent to the person, after the reads and changes above worked.
    let import = send(
        &url,
        Method::POST,
        &with_session(&[]),
        Some(call(
            5,
            "fleet_import_apply",
            json!({"root": repo.path(), "items": ["skill:custom:app/notes"], "dry_run": true}),
        )),
        Some(5),
    )
    .await;
    let import = sse_messages(&import.body)
        .into_iter()
        .find(|m| m["id"] == 5)
        .unwrap();
    assert_eq!(import["result"]["isError"], true, "{import}");
    let refusal = import["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        refusal.contains("Unauthorized")
            && refusal.contains("only the person")
            && refusal.contains("Ask the person"),
        "{refusal}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_router_alone_enforces_the_token() {
    // `http_router` is what fleetd will mount; it must be safe on its own.
    let env = Env::new();
    let token = fleet_mcp::BearerToken::new(TOKEN).unwrap();
    let router = http_router(fleet_mcp::HttpOptions::new(env.options(), token).path("/m"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await });
    let denied = send(
        &format!("http://{addr}/m"),
        Method::POST,
        &[],
        Some(initialize()),
        None,
    )
    .await;
    assert_eq!(denied.status, StatusCode::UNAUTHORIZED);
}
