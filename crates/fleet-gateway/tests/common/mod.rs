//! In-process upstream server and a small HTTP client for gateway tests.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]
#![allow(dead_code, reason = "each test binary uses a subset of the helpers")]
#![allow(
    unreachable_pub,
    reason = "test support module; pub is the natural spelling"
)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use fleet_core::SessionId;
use fleet_core::endpoint::EndpointApi;
use fleet_gateway::{Credential, Gateway, GatewayConfig, RouteHandle, RouteSpec, StaticCredential};
use fleet_harness::endpoint::Secret;
use futures::stream;
use http::{HeaderMap, Method, Request, Response, StatusCode};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpSocket};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;

pub type TestBody = UnsyncBoxBody<Bytes, Infallible>;

/// A request as the upstream saw it.
#[derive(Debug, Clone)]
pub struct Seen {
    pub method: Method,
    pub target: String,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

pub struct TestUpstream {
    pub addr: SocketAddr,
    pub seen: Arc<Mutex<Vec<Seen>>>,
    task: JoinHandle<()>,
}

impl Drop for TestUpstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl TestUpstream {
    pub fn base(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().clone()
    }
}

fn sse_body(chunk_ms: u64) -> TestBody {
    let s = stream::unfold(0u32, move |i| async move {
        if i >= 3 {
            return None;
        }
        if i > 0 {
            tokio::time::sleep(Duration::from_millis(chunk_ms)).await;
        }
        let frame = Frame::data(Bytes::from(format!("data: {i}\n\n")));
        Some((Ok::<_, Infallible>(frame), i + 1))
    });
    StreamBody::new(s).boxed_unsync()
}

/// Behavior by path suffix:
/// `/stream` -> SSE (3 events, `x-chunk-ms` apart), `/echo` -> echoes the body,
/// anything else -> JSON describing the auth/session headers seen. The status
/// comes from the `x-test-status` request header; every response carries
/// `x-cpa-trace-id: trace-<n>`.
async fn handler(
    req: Request<Incoming>,
    seen: Arc<Mutex<Vec<Seen>>>,
    counter: Arc<AtomicU64>,
) -> Result<Response<TestBody>, Infallible> {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_owned();
    let body = body
        .collect()
        .await
        .map(http_body_util::Collected::to_bytes)
        .unwrap_or_default();
    seen.lock().push(Seen {
        method: parts.method.clone(),
        target: parts
            .uri
            .path_and_query()
            .map_or_else(String::new, ToString::to_string),
        headers: parts.headers.clone(),
        body: body.clone(),
    });
    let n = counter.fetch_add(1, Ordering::Relaxed) + 1;
    let hdr = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned()
    };
    let status = hdr("x-test-status")
        .parse::<u16>()
        .ok()
        .and_then(|s| StatusCode::from_u16(s).ok());
    let mut builder = Response::builder()
        .status(status.unwrap_or(StatusCode::OK))
        .header("x-cpa-trace-id", format!("trace-{n}"));
    if path.ends_with("/reflect-credential") {
        builder = builder.header("x-upstream-detail", "first value").header(
            "x-upstream-detail",
            format!("received {}", hdr("authorization")),
        );
    }
    let response = if path.ends_with("/stream") {
        let ms = hdr("x-chunk-ms").parse().unwrap_or(300);
        builder
            .header("content-type", "text/event-stream")
            .body(sse_body(ms))
    } else if path.ends_with("/echo") {
        builder.body(Full::new(body).boxed_unsync())
    } else {
        let json = serde_json::json!({
            "authorization": hdr("authorization"),
            "x_api_key": hdr("x-api-key"),
            "session": hdr("x-session-id"),
            "path": path,
        });
        builder
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(json.to_string())).boxed_unsync())
    };
    Ok(response.unwrap_or_else(|_| Response::new(Full::new(Bytes::new()).boxed_unsync())))
}

pub async fn spawn_upstream() -> TestUpstream {
    spawn_upstream_with(None).await
}

pub async fn spawn_upstream_with(tls: Option<TlsAcceptor>) -> TestUpstream {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let counter = Arc::new(AtomicU64::new(0));
    let task = tokio::spawn({
        let seen = Arc::clone(&seen);
        async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let seen = Arc::clone(&seen);
                let counter = Arc::clone(&counter);
                let tls = tls.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        handler(req, Arc::clone(&seen), Arc::clone(&counter))
                    });
                    match tls {
                        None => {
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        }
                        Some(acceptor) => {
                            if let Ok(stream) = acceptor.accept(stream).await {
                                let _ = http1::Builder::new()
                                    .serve_connection(TokioIo::new(stream), svc)
                                    .await;
                            }
                        }
                    }
                });
            }
        }
    });
    TestUpstream { addr, seen, task }
}

/// An address that refuses connections. The socket holds the port without a listener, so no
/// other server of the test program gets it.
pub fn dead_addr() -> (TcpSocket, SocketAddr) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();
    (socket, addr)
}

pub fn test_config() -> GatewayConfig {
    GatewayConfig {
        native_root_certs: false,
        shutdown_grace: Duration::from_secs(5),
        ..GatewayConfig::default()
    }
}

pub async fn gateway() -> Gateway {
    Gateway::bind_loopback(test_config()).await.unwrap()
}

pub fn bearer_spec(upstream_base: String, secret: &str) -> RouteSpec {
    RouteSpec::new(
        SessionId::new(),
        EndpointApi::Anthropic,
        upstream_base,
        Arc::new(StaticCredential::new(
            Credential::Bearer(Secret::new(secret)),
            1,
        )),
    )
}

pub type TestClient = Client<HttpConnector, Full<Bytes>>;

pub fn client() -> TestClient {
    Client::builder(TokioExecutor::new()).build_http()
}

pub struct Resp {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Resp {
    pub fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}

/// Builds a request exactly as given (no credential added).
pub fn request_raw(
    method: Method,
    url: &str,
    headers: &[(&str, &str)],
    body: Bytes,
) -> Request<Full<Bytes>> {
    let mut b = Request::builder().method(method).uri(url);
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    b.body(Full::new(body)).unwrap()
}

/// Like [`request_raw`], but behaves as a harness would: if the URL is
/// `.../r/<token>/...` and the caller set neither `authorization` nor
/// `x-api-key`, presents the route token as `Authorization: Bearer`.
pub fn request(
    method: Method,
    url: &str,
    headers: &[(&str, &str)],
    body: Bytes,
) -> Request<Full<Bytes>> {
    let has_auth = headers.iter().any(|(k, _)| {
        k.eq_ignore_ascii_case("authorization") || k.eq_ignore_ascii_case("x-api-key")
    });
    let token = url
        .split_once("/r/")
        .map(|(_, tail)| tail.split(['/', '?']).next().unwrap_or(""));
    let mut req = request_raw(method, url, headers, body);
    if let (false, Some(token)) = (has_auth, token) {
        req.headers_mut().insert(
            http::header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
    }
    req
}

pub async fn send(
    client: &TestClient,
    method: Method,
    url: &str,
    headers: &[(&str, &str)],
    body: impl Into<Bytes>,
) -> Resp {
    let resp = client
        .request(request(method, url, headers, body.into()))
        .await
        .unwrap();
    let (parts, body) = resp.into_parts();
    Resp {
        status: parts.status,
        headers: parts.headers,
        body: body.collect().await.unwrap().to_bytes(),
    }
}

pub async fn send_raw(
    client: &TestClient,
    method: Method,
    url: &str,
    headers: &[(&str, &str)],
) -> Resp {
    let resp = client
        .request(request_raw(method, url, headers, Bytes::from_static(b"{}")))
        .await
        .unwrap();
    let (parts, body) = resp.into_parts();
    Resp {
        status: parts.status,
        headers: parts.headers,
        body: body.collect().await.unwrap().to_bytes(),
    }
}

pub async fn post(client: &TestClient, route: &RouteHandle, rest: &str) -> Resp {
    let url = format!("{}{rest}", route.base_url());
    send(client, Method::POST, &url, &[], Bytes::from_static(b"{}")).await
}

pub async fn eventually(mut check: impl FnMut() -> bool) {
    for _ in 0..200 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached in 2s");
}
