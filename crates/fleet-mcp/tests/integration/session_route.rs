//! The per-session HTTP MCP route: identity is the bearer token, resolved on
//! every request; unknown and revoked tokens get a bare 401.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]
#![allow(
    clippy::assert_is_empty,
    reason = "\"nothing is pending\" reads better than comparing with an empty array"
)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use fleet_harness::{ToolCallCtx, ToolDef, ToolHost, ToolHostResolver, ToolOutput};
use fleet_mcp::{Error, SESSION_ROUTE_PATH, bind_session_route};
use http_body_util::{BodyExt as _, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use serde_json::{Value, json};

/// A host that answers `whoami` with its own name, so a test can tell which
/// session a call was routed to.
struct Named(&'static str);

#[async_trait]
impl ToolHost for Named {
    fn tools(&self) -> Vec<ToolDef> {
        vec![ToolDef {
            name: "whoami".into(),
            description: "Names the session.".to_owned(),
            input_schema: json!({"type": "object", "properties": {"echo": {"type": "string"}}}),
        }]
    }

    async fn call(&self, _ctx: ToolCallCtx, name: &str, args: Value) -> ToolOutput {
        if name != "whoami" {
            return ToolOutput::error(format!("unknown tool {name}"));
        }
        ToolOutput::ok(format!(
            "{}:{}",
            self.0,
            args["echo"].as_str().unwrap_or("")
        ))
    }
}

/// A host that answers with the call id the route handed it.
struct EchoCallId;

#[async_trait]
impl ToolHost for EchoCallId {
    fn tools(&self) -> Vec<ToolDef> {
        vec![ToolDef {
            name: "call_id".into(),
            description: "Echoes the native call id.".to_owned(),
            input_schema: json!({"type": "object"}),
        }]
    }

    async fn call(&self, ctx: ToolCallCtx, _name: &str, _args: Value) -> ToolOutput {
        ToolOutput::ok(
            ctx.native_call_id
                .map_or_else(String::new, |id| id.to_string()),
        )
    }
}

#[derive(Default)]
struct Tokens(Mutex<HashMap<String, Arc<dyn ToolHost>>>);

impl ToolHostResolver for Tokens {
    fn resolve(&self, bearer: &str) -> Option<Arc<dyn ToolHost>> {
        self.0.lock().get(bearer).cloned()
    }
}

struct Route {
    addr: SocketAddr,
    tokens: Arc<Tokens>,
    shutdown: tokio_util::sync::CancellationToken,
}

impl Route {
    async fn start() -> Self {
        let tokens = Arc::new(Tokens::default());
        let server = bind_session_route("127.0.0.1:0".parse().unwrap(), tokens.clone())
            .await
            .unwrap();
        let addr = server.local_addr().unwrap();
        let shutdown = server.shutdown_token();
        tokio::spawn(server.serve());
        Self {
            addr,
            tokens,
            shutdown,
        }
    }

    fn url(&self) -> String {
        format!("http://{}{SESSION_ROUTE_PATH}", self.addr)
    }

    fn issue(&self, token: &str, name: &'static str) {
        self.tokens
            .0
            .lock()
            .insert(token.to_owned(), Arc::new(Named(name)));
    }

    fn issue_host(&self, token: &str, host: Arc<dyn ToolHost>) {
        self.tokens.0.lock().insert(token.to_owned(), host);
    }

    fn revoke(&self, token: &str) {
        self.tokens.0.lock().remove(token);
    }
}

impl Drop for Route {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

struct Reply {
    status: StatusCode,
    headers: hyper::HeaderMap,
    body: String,
}

async fn send(
    url: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
    want_id: Option<u64>,
) -> Reply {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder().method(Method::POST).uri(url);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let payload = body.map_or_else(Bytes::new, |b| Bytes::from(b.to_string()));
    let request = builder.body(Full::new(payload)).unwrap();
    let response = tokio::time::timeout(Duration::from_secs(30), client.request(request))
        .await
        .expect("request timed out")
        .expect("request failed");
    let status = response.status();
    let headers = response.headers().clone();
    let mut body = response.into_body();
    let mut text = String::new();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(30), body.frame())
            .await
            .expect("body timed out");
        let Some(frame) = frame else { break };
        if let Ok(data) = frame.unwrap().into_data() {
            text.push_str(&String::from_utf8_lossy(&data));
        }
        if let Some(id) = want_id
            && messages(&text).iter().any(|m| m["id"] == id)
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

fn messages(body: &str) -> Vec<Value> {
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

fn reply_to(reply: &Reply, id: u64) -> Value {
    messages(&reply.body)
        .into_iter()
        .find(|m| m["id"] == id)
        .unwrap_or_else(|| panic!("no reply {id} in {:?}", reply.body))
}

fn headers<'a>(token: &'a str, session: Option<&'a str>) -> Vec<(&'a str, &'a str)> {
    let mut h = vec![
        ("content-type", "application/json"),
        ("accept", "application/json, text/event-stream"),
    ];
    h.push(("authorization", token));
    if let Some(session) = session {
        h.push(("mcp-session-id", session));
    }
    h
}

fn initialize() -> Value {
    json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "route-test", "version": "0"}}})
}

/// Opens an MCP session with `token`; returns its `mcp-session-id`.
async fn open(route: &Route, token: &str) -> String {
    let bearer = format!("Bearer {token}");
    let init = send(
        &route.url(),
        &headers(&bearer, None),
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
    let initialized = send(
        &route.url(),
        &headers(&bearer, Some(&session)),
        Some(json!({"jsonrpc": "2.0", "method": "notifications/initialized"})),
        None,
    )
    .await;
    assert!(initialized.status.is_success(), "{}", initialized.status);
    session
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tools_list_and_call_are_served_from_the_tokens_host() {
    let route = Route::start().await;
    route.issue("token-of-session-a-0123456789", "a");
    route.issue("token-of-session-b-0123456789", "b");

    let mut seen = Vec::new();
    for (token, name) in [
        ("token-of-session-a-0123456789", "a"),
        ("token-of-session-b-0123456789", "b"),
    ] {
        let session = open(&route, token).await;
        let bearer = format!("Bearer {token}");
        let list = send(
            &route.url(),
            &headers(&bearer, Some(&session)),
            Some(json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})),
            Some(2),
        )
        .await;
        let list = reply_to(&list, 2);
        let tools = list["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 1, "{list}");
        assert_eq!(tools[0]["name"], "whoami");
        assert_eq!(tools[0]["inputSchema"]["type"], "object");

        let call = send(
            &route.url(),
            &headers(&bearer, Some(&session)),
            Some(json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": {"name": "whoami", "arguments": {"echo": "hi"}}})),
            Some(3),
        )
        .await;
        let call = reply_to(&call, 3);
        assert_eq!(call["result"]["isError"], false, "{call}");
        seen.push(
            call["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_owned(),
        );

        let unknown = send(
            &route.url(),
            &headers(&bearer, Some(&session)),
            Some(json!({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {"name": "nope", "arguments": {}}})),
            Some(4),
        )
        .await;
        let unknown = reply_to(&unknown, 4);
        assert_eq!(unknown["result"]["isError"], true, "{unknown}");
        let _ = name;
    }
    // Identity came from the token: each session reached its own host.
    assert_eq!(seen, ["a:hi", "b:hi"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_carry_the_mcp_request_id_as_the_native_call_id() {
    let route = Route::start().await;
    let token = "token-of-session-c-0123456789";
    route.issue_host(token, Arc::new(EchoCallId));
    let session = open(&route, token).await;
    let bearer = format!("Bearer {token}");
    for id in [41_u64, 77] {
        let call = send(
            &route.url(),
            &headers(&bearer, Some(&session)),
            Some(json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": {"name": "call_id", "arguments": {}}})),
            Some(id),
        )
        .await;
        let call = reply_to(&call, id);
        assert_eq!(call["result"]["isError"], false, "{call}");
        assert_eq!(call["result"]["content"][0]["text"], id.to_string());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_missing_and_revoked_tokens_get_a_bare_401() {
    let route = Route::start().await;
    route.issue("token-of-session-a-0123456789", "a");
    let url = route.url();

    for bearer in [
        "Bearer wrong-token-0123456789",
        "Bearer ",
        "Bearer token-of-session-a-012345678",
        "Basic dG9rZW4=",
    ] {
        let reply = send(&url, &headers(bearer, None), Some(initialize()), None).await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "{bearer}");
        assert!(reply.headers.contains_key("www-authenticate"));
        assert!(
            !reply.body.contains("jsonrpc"),
            "no MCP processing: {}",
            reply.body
        );
    }
    let none = send(
        &url,
        &[("content-type", "application/json")],
        Some(initialize()),
        None,
    )
    .await;
    assert_eq!(none.status, StatusCode::UNAUTHORIZED);

    // Revoking stops an established MCP session at once: identity is
    // re-resolved on every request, not only at `initialize`.
    let session = open(&route, "token-of-session-a-0123456789").await;
    let bearer = "Bearer token-of-session-a-0123456789";
    let call = json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {"name": "whoami", "arguments": {}}});
    let before = send(
        &url,
        &headers(bearer, Some(&session)),
        Some(call.clone()),
        Some(3),
    )
    .await;
    assert_eq!(before.status, StatusCode::OK);
    route.revoke("token-of-session-a-0123456789");
    let after = send(&url, &headers(bearer, Some(&session)), Some(call), None).await;
    assert_eq!(after.status, StatusCode::UNAUTHORIZED);
    let reinit = send(&url, &headers(bearer, None), Some(initialize()), None).await;
    assert_eq!(reinit.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_sessions_mcp_id_does_not_lend_its_identity_to_another_token() {
    let route = Route::start().await;
    route.issue("token-of-session-a-0123456789", "a");
    route.issue("token-of-session-b-0123456789", "b");
    let a_session = open(&route, "token-of-session-a-0123456789").await;
    // B presents A's MCP session id: the call is still B's.
    let bearer = "Bearer token-of-session-b-0123456789";
    let call = send(
        &route.url(),
        &headers(bearer, Some(&a_session)),
        Some(json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "whoami", "arguments": {"echo": "x"}}})),
        Some(3),
    )
    .await;
    let call = reply_to(&call, 3);
    assert_eq!(call["result"]["content"][0]["text"], "b:x", "{call}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_hosts_and_non_loopback_binds_are_refused() {
    let route = Route::start().await;
    route.issue("token-of-session-a-0123456789", "a");
    let bearer = "Bearer token-of-session-a-0123456789";
    for (name, value) in [("host", "evil.example"), ("origin", "https://evil.example")] {
        let mut h = headers(bearer, None);
        h.push((name, value));
        let reply = send(&route.url(), &h, Some(initialize()), None).await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN, "{name}");
    }
    let err = bind_session_route("0.0.0.0:0".parse().unwrap(), route.tokens.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NotLoopback(_)), "{err}");
}
