#![expect(
    clippy::expect_used,
    reason = "stub server setup uses fixed test-only inputs"
)]

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::Instant;

pub(crate) struct StubServer {
    address: String,
    state: Arc<State>,
}

struct State {
    replies: Mutex<VecDeque<Reply>>,
    requests: Mutex<Vec<ObservedRequest>>,
    request_added: Notify,
    close_when_empty: std::sync::atomic::AtomicBool,
    active: std::sync::atomic::AtomicUsize,
    max_active: std::sync::atomic::AtomicUsize,
}

#[derive(Clone)]
pub(crate) struct Reply {
    pub(crate) status: StatusCode,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: String,
    pub(crate) delay: Duration,
    pub(crate) close: bool,
}

impl Reply {
    pub(crate) fn json(status: StatusCode, body: impl Into<String>) -> Self {
        Self {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body: body.into(),
            delay: Duration::ZERO,
            close: false,
        }
    }

    pub(crate) fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub(crate) fn delayed(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }
}

#[derive(Clone)]
pub(crate) struct ObservedRequest {
    pub(crate) method: http::Method,
    pub(crate) uri: String,
    pub(crate) headers: HeaderMap,
    pub(crate) at: Instant,
}

impl StubServer {
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let local_addr = listener.local_addr().expect("test listener address");
        let state = Arc::new(State {
            replies: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Vec::new()),
            request_added: Notify::new(),
            close_when_empty: std::sync::atomic::AtomicBool::new(false),
            active: std::sync::atomic::AtomicUsize::new(0),
            max_active: std::sync::atomic::AtomicUsize::new(0),
        });
        let task_state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&task_state);
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        let state = Arc::clone(&state);
                        async move {
                            let active = state
                                .active
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                                + 1;
                            state
                                .max_active
                                .fetch_max(active, std::sync::atomic::Ordering::Relaxed);
                            let observed = ObservedRequest {
                                method: request.method().clone(),
                                uri: request.uri().to_string(),
                                headers: request.headers().clone(),
                                at: Instant::now(),
                            };
                            let _ = request.into_body().collect().await;
                            state.requests.lock().push(observed);
                            state.request_added.notify_waiters();

                            let reply = state.replies.lock().pop_front().unwrap_or_else(|| {
                                if state
                                    .close_when_empty
                                    .load(std::sync::atomic::Ordering::Relaxed)
                                {
                                    Reply {
                                        status: StatusCode::INTERNAL_SERVER_ERROR,
                                        headers: Vec::new(),
                                        body: String::new(),
                                        delay: Duration::ZERO,
                                        close: true,
                                    }
                                } else {
                                    Reply::json(StatusCode::INTERNAL_SERVER_ERROR, "{}")
                                }
                            });
                            if !reply.delay.is_zero() {
                                tokio::time::sleep(reply.delay).await;
                            }
                            if reply.close {
                                state
                                    .active
                                    .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                                return Err(std::io::Error::other(
                                    "synthetic test connection close",
                                ));
                            }
                            let mut response = Response::builder()
                                .status(reply.status)
                                .body(Full::new(Bytes::from(reply.body)))
                                .expect("build test response");
                            for (name, value) in reply.headers {
                                if let (Ok(name), Ok(value)) = (
                                    HeaderName::from_bytes(name.as_bytes()),
                                    HeaderValue::from_str(&value),
                                ) {
                                    response.headers_mut().append(name, value);
                                }
                            }
                            state
                                .active
                                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                            Ok::<_, std::io::Error>(response)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            address: format!("http://{local_addr}"),
            state,
        }
    }

    pub(crate) fn address(&self) -> &str {
        &self.address
    }

    pub(crate) fn enqueue(&self, reply: Reply) {
        self.state.replies.lock().push_back(reply);
    }

    pub(crate) fn close_when_empty(&self) {
        self.state
            .close_when_empty
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn requests(&self) -> Vec<ObservedRequest> {
        self.state.requests.lock().clone()
    }

    pub(crate) fn max_active(&self) -> usize {
        self.state
            .max_active
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) async fn wait_for_requests(&self, expected: usize) {
        loop {
            let notified = self.state.request_added.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.requests.lock().len() >= expected {
                return;
            }
            notified.as_mut().await;
        }
    }
}
