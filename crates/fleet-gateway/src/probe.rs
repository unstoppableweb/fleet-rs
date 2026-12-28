//! One direct `GET` to an upstream, outside any route, that says precisely why
//! it failed: the daemon's account-proxy check (`set_account_proxy`,
//! `test_account_proxy`) uses it to tell a name-lookup failure from a refused
//! connection, a TLS failure and a timeout.
//!
//! Redirects are not followed, the body is capped, and the bearer is sent only
//! when one is given. Errors never carry the bearer or the answer's body.

use std::error::Error as _;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fleet_harness::endpoint::Secret;
use http::header::{
    ACCEPT, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST, TRANSFER_ENCODING, USER_AGENT,
};
use http::uri::{PathAndQuery, Scheme};
use http::{HeaderMap, HeaderValue, Method, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::config::GatewayConfig;

const MAX_HEAD_BYTES: usize = 8192 + 4096 * 100;

/// The probe's observation of the response status line.
#[derive(Default)]
struct StatusLine {
    state: Mutex<StatusState>,
    notify: tokio::sync::Notify,
}

impl StatusLine {
    fn update<R>(&self, change: impl FnOnce(&mut StatusState) -> R) -> R {
        let (result, outcome) = {
            let mut state = self.state.lock();
            let result = change(&mut state);
            (result, state.outcome())
        };
        if outcome.is_some() {
            self.notify.notify_one();
        }
        result
    }

    fn outcome(&self) -> Option<StatusOutcome> {
        self.state.lock().outcome()
    }

    fn outcome_on_head_error(&self) -> Option<StatusOutcome> {
        let state = self.state.lock();
        state.outcome().or_else(|| {
            (matches!(state.scan, Scan::Status) && parse_status(&state.line).is_err())
                .then_some(StatusOutcome::Malformed)
        })
    }
}

#[derive(Clone, Copy)]
enum StatusOutcome {
    Rejection(u16),
    Malformed,
}

#[derive(Default)]
struct StatusState {
    line: Vec<u8>,
    scan: Scan,
    interims: usize,
    candidate: Option<(StatusOutcome, usize)>,
    accepted_interims: usize,
    invalid_interim: bool,
}

impl StatusState {
    /// The scanner can run ahead of Hyper. Use the candidate only once
    /// every preceding interim head passes syntax and framing checks.
    fn outcome(&self) -> Option<StatusOutcome> {
        if self.invalid_interim {
            return Some(StatusOutcome::Malformed);
        }
        let (outcome, prior_interims) = self.candidate?;
        (matches!(outcome, StatusOutcome::Malformed) || self.accepted_interims == prior_interims)
            .then_some(outcome)
    }
}

#[derive(Default)]
enum Scan {
    #[default]
    Status,
    InterimHeaders,
    Done,
}

/// The connection's stream, skipping interim heads and noting the final
/// 401 or 403 status line before the rest of its head arrives.
struct Sniff<T> {
    inner: T,
    scanning: bool,
    seen: Arc<StatusLine>,
}

impl StatusState {
    fn scan(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if byte != b'\n' {
                match self.scan {
                    Scan::Status if self.line.len() == MAX_HEAD_BYTES - 1 => {
                        self.scan = Scan::Done;
                        self.candidate = Some((StatusOutcome::Malformed, self.interims));
                        return;
                    }
                    Scan::Status => self.line.push(byte),
                    Scan::InterimHeaders if self.line.len() < 2 => self.line.push(byte),
                    _ => {}
                }
                continue;
            }
            let empty = matches!(&self.line[..], b"" | b"\r");
            match self.scan {
                Scan::Status if !empty => {
                    self.line.push(byte);
                    match parse_status(&self.line) {
                        Ok(Some(100 | 102..=199)) => self.scan = Scan::InterimHeaders,
                        status => {
                            self.scan = Scan::Done;
                            self.line.clear();
                            let outcome = match status {
                                Ok(Some(status @ (401 | 403))) => {
                                    Some(StatusOutcome::Rejection(status))
                                }
                                Ok(None) | Err(_) => Some(StatusOutcome::Malformed),
                                Ok(Some(_)) => None,
                            };
                            self.candidate = outcome.map(|outcome| (outcome, self.interims));
                            return;
                        }
                    }
                }
                Scan::InterimHeaders if empty => {
                    self.interims += 1;
                    self.scan = Scan::Status;
                }
                _ => {}
            }
            self.line.clear();
        }
    }
}

/// Parse an HTTP/1 status line. A valid prefix has no status yet.
fn parse_status(line: &[u8]) -> Result<Option<u16>, httparse::Error> {
    let mut response = httparse::Response::new(&mut []);
    response.parse(line)?;
    if response.code.is_some_and(|code| code < 100)
        || line
            .get(b"HTTP/1.1 000".len())
            .is_some_and(|&byte| byte != b' ')
    {
        return Err(httparse::Error::Status);
    }
    Ok(response.reason.and(response.code))
}

impl<T: AsyncRead + Unpin> AsyncRead for Sniff<T> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let polled = std::pin::Pin::new(&mut this.inner).poll_read(cx, buf);
        if this.scanning && buf.filled().len() > before {
            this.scanning = this.seen.update(|state| {
                state.scan(&buf.filled()[before..]);
                !matches!(state.scan, Scan::Done)
            });
        }
        polled
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Sniff<T> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// How long the body of a 401 or 403 answer is read before the answer is
/// returned with what came.
const REJECTION_BODY_WAIT: Duration = Duration::from_secs(1);

/// What came back from [`probe_get`].
pub struct ProbeAnswer {
    /// HTTP status.
    pub status: u16,
    /// Response headers.
    pub headers: HeaderMap,
    /// The body, at most `max_body` bytes of it.
    pub body: Bytes,
    /// The body was longer than `max_body` and was cut.
    pub truncated: bool,
}

impl std::fmt::Debug for ProbeAnswer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProbeAnswer")
            .field("status", &self.status)
            .field("truncated", &self.truncated)
            .finish_non_exhaustive()
    }
}

/// Why [`probe_get`] got no answer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProbeError {
    /// The URL is not `http(s)://host[:port][/path]`.
    #[error("not an http(s) URL: {0}")]
    BadUrl(String),
    /// The host name did not resolve.
    #[error("the host name did not resolve")]
    Dns,
    /// Nothing accepted the connection (refused or reset before an answer).
    #[error("the connection was refused")]
    Refused,
    /// The TLS handshake or the certificate failed.
    #[error("TLS failed: {0}")]
    Tls(String),
    /// No complete answer head within the timeout.
    #[error("no answer in time")]
    Timeout,
    /// A bearer over plain http would go to an address that is not
    /// loopback; nothing was sent.
    #[error("a key over plain http goes only to a loopback address")]
    NotLoopback,
    /// Anything else (a malformed answer, an I/O error after connecting).
    #[error("{0}")]
    Other(String),
}

/// `GET url` with `Accept: application/json` and, when `bearer` is given,
/// `Authorization: Bearer <bearer>`. TLS uses the roots `config` names (the
/// same as the gateway's routes). `timeout` bounds the network exchange only
/// (resolving, connecting, the TLS handshake, the answer); building the TLS
/// config is not counted. At most `max_body` body bytes are read.
///
/// # Errors
///
/// [`ProbeError`], classified by the phase that failed: resolving, connecting,
/// the TLS handshake, or waiting.
pub async fn probe_get(
    config: &GatewayConfig,
    url: &str,
    bearer: Option<&Secret>,
    timeout: Duration,
    max_body: usize,
) -> Result<ProbeAnswer, ProbeError> {
    probe(config, url, bearer, None, timeout, max_body, system_lookup).await
}

/// [`probe_get`], but `POST url` with `json` as an `application/json` body
/// (the daemon's `CLIProxyAPI` management calls).
///
/// # Errors
///
/// As [`probe_get`].
pub async fn probe_post_json(
    config: &GatewayConfig,
    url: &str,
    bearer: Option<&Secret>,
    json: Bytes,
    timeout: Duration,
    max_body: usize,
) -> Result<ProbeAnswer, ProbeError> {
    probe(
        config,
        url,
        bearer,
        Some(json),
        timeout,
        max_body,
        system_lookup,
    )
    .await
}

/// Resolves a host name to addresses: the system resolver, or a test's own.
type Lookup = fn(String, u16) -> Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send>>;

fn system_lookup(
    host: String,
    port: u16,
) -> Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send>> {
    Box::pin(async move {
        Ok(tokio::net::lookup_host((host.as_str(), port))
            .await?
            .collect())
    })
}

async fn probe(
    config: &GatewayConfig,
    url: &str,
    bearer: Option<&Secret>,
    json: Option<Bytes>,
    timeout: Duration,
    max_body: usize,
    lookup: Lookup,
) -> Result<ProbeAnswer, ProbeError> {
    let target = Target::parse(url)?;
    // Built before the timeout and before any network I/O: a bad host name fails
    // first, and a slow root load is not read as an upstream that never answered.
    let tls = if target.https {
        let name = ServerName::try_from(target.host.clone())
            .map_err(|_| ProbeError::BadUrl("not a valid host name".to_owned()))?;
        let tls_config = crate::tls::client_config(config)
            .await
            .map_err(|e| ProbeError::Tls(e.to_string()))?;
        Some((TlsConnector::from(Arc::new(tls_config)), name))
    } else {
        None
    };
    // One deadline for the lookup, the connect, the TLS handshake and the
    // answer's head; a 401/403 head is final whatever it does after that.
    let deadline = tokio::time::Instant::now() + timeout;
    exchange(&target, tls, bearer, json, max_body, deadline, lookup).await
}

/// `fut` under `deadline`: past it is [`ProbeError::Timeout`].
async fn before<T>(
    deadline: tokio::time::Instant,
    fut: impl Future<Output = Result<T, ProbeError>>,
) -> Result<T, ProbeError> {
    tokio::time::timeout_at(deadline, fut)
        .await
        .map_err(|_| ProbeError::Timeout)?
}

/// A parsed probe URL.
struct Target {
    https: bool,
    /// Host without the `[]` of an IPv6 literal.
    host: String,
    port: u16,
    /// The `Host` header value (no userinfo).
    authority: String,
    path: PathAndQuery,
}

impl Target {
    fn parse(url: &str) -> Result<Self, ProbeError> {
        let bad = |reason: &str| ProbeError::BadUrl(reason.to_owned());
        // `InvalidUri`'s message names no part of the input, but keep the reasons fixed anyway.
        let uri: Uri = url.parse().map_err(|_| bad("cannot be parsed"))?;
        let https = match uri.scheme() {
            Some(s) if *s == Scheme::HTTPS => true,
            Some(s) if *s == Scheme::HTTP => false,
            _ => return Err(bad("the scheme must be http or https")),
        };
        let authority = uri.authority().ok_or_else(|| bad("no host"))?;
        if authority.as_str().contains('@') {
            return Err(bad("credentials in the URL are not allowed"));
        }
        let host = match authority.host().strip_prefix('[') {
            // A bracketed host is an IPv6 literal, never a name.
            Some(v6) => v6
                .strip_suffix(']')
                .filter(|v6| v6.parse::<std::net::Ipv6Addr>().is_ok())
                .ok_or_else(|| bad("a bracketed host must be an IPv6 address"))?,
            None => authority.host(),
        };
        if host.is_empty() {
            return Err(bad("no host"));
        }
        Ok(Self {
            https,
            host: host.to_owned(),
            port: crate::loopback::explicit_port(authority.as_str())
                .map_err(bad)?
                .unwrap_or(if https { 443 } else { 80 }),
            authority: authority.as_str().to_owned(),
            path: uri
                .path_and_query()
                .cloned()
                .unwrap_or_else(|| PathAndQuery::from_static("/")),
        })
    }
}

async fn exchange(
    target: &Target,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    bearer: Option<&Secret>,
    json: Option<Bytes>,
    max_body: usize,
    deadline: tokio::time::Instant,
    lookup: Lookup,
) -> Result<ProbeAnswer, ProbeError> {
    let addrs: Vec<SocketAddr> = match pinned_addrs(target) {
        Some(addrs) => addrs,
        None => {
            before(deadline, async {
                lookup(target.host.clone(), target.port)
                    .await
                    .map_err(|_| ProbeError::Dns)
            })
            .await?
        }
    };
    if addrs.is_empty() {
        return Err(ProbeError::Dns);
    }
    connect_and_send(target, addrs, tls, bearer, json, max_body, deadline).await
}

/// For plain http to a loopback host, the address itself
/// ([`loopback_address`](crate::loopback_address): `localhost` is
/// `127.0.0.1`, never looked up), as a gateway route connects; the `Host`
/// header keeps the configured host. `None`: resolve the name.
fn pinned_addrs(target: &Target) -> Option<Vec<SocketAddr>> {
    let ip = crate::loopback::plain_http_pin(target.https, &target.host)?;
    Some(vec![SocketAddr::new(ip, target.port)])
}

/// Connects to the first of `addrs` that answers and sends the request.
async fn connect_and_send(
    target: &Target,
    addrs: Vec<SocketAddr>,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    bearer: Option<&Secret>,
    json: Option<Bytes>,
    max_body: usize,
    deadline: tokio::time::Instant,
) -> Result<ProbeAnswer, ProbeError> {
    let addrs = crate::loopback::credential_addrs(addrs, tls.is_none() && bearer.is_some())?;
    // All addresses at once, first to connect wins: one that stalls (an
    // unreachable IPv6 ahead of a working IPv4) must not use up the timeout.
    let tcp = before(deadline, async {
        match futures::future::select_ok(
            addrs
                .into_iter()
                .map(|addr| Box::pin(TcpStream::connect(addr))),
        )
        .await
        {
            Ok((tcp, _)) => Ok(tcp),
            Err(e) => Err(if is_refused(e.kind()) {
                ProbeError::Refused
            } else {
                ProbeError::Other(format!("connect failed: {}", e.kind()))
            }),
        }
    })
    .await?;

    match tls {
        Some((connector, name)) => {
            let stream = before(deadline, async {
                connector
                    .connect(name, tcp)
                    .await
                    .map_err(|e| ProbeError::Tls(e.to_string()))
            })
            .await?;
            send(stream, target, bearer, json, max_body, deadline).await
        }
        None => send(tcp, target, bearer, json, max_body, deadline).await,
    }
}

fn is_refused(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
    )
}

fn refused_in_chain(error: &hyper::Error) -> bool {
    let mut cur = error.source();
    while let Some(source) = cur {
        if source
            .downcast_ref::<io::Error>()
            .is_some_and(|io| is_refused(io.kind()))
        {
            return true;
        }
        cur = source.source();
    }
    false
}

fn hyper_error(error: &hyper::Error) -> ProbeError {
    if refused_in_chain(error) {
        ProbeError::Refused
    } else {
        // hyper's Display never contains headers.
        ProbeError::Other(error.to_string())
    }
}

/// Sends the `GET` over `io` (plain or TLS) and reads the capped answer.
async fn send<T>(
    io: T,
    target: &Target,
    bearer: Option<&Secret>,
    json: Option<Bytes>,
    max_body: usize,
    deadline: tokio::time::Instant,
) -> Result<ProbeAnswer, ProbeError>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let invalid = |what: &str| ProbeError::Other(format!("invalid {what}"));
    let post = json.is_some();
    let mut request = http::Request::new(Full::new(json.unwrap_or_default()));
    *request.uri_mut() = Uri::from(target.path.clone());
    if post {
        *request.method_mut() = Method::POST;
    }
    let headers = request.headers_mut();
    if post {
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    }
    headers.insert(
        HOST,
        HeaderValue::from_str(&target.authority).map_err(|_| invalid("host"))?,
    );
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    headers.insert(USER_AGENT, HeaderValue::from_static("fleet"));
    if let Some(secret) = bearer {
        let mut value = HeaderValue::from_str(&format!("Bearer {}", secret.expose()))
            .map_err(|_| invalid("bearer token"))?;
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
    }

    let seen = Arc::new(StatusLine::default());
    let parsed = Arc::clone(&seen);
    hyper::ext::on_informational(&mut request, move |response| {
        let headers = response.headers();
        parsed.update(|state| {
            if headers.contains_key(CONTENT_LENGTH) || headers.contains_key(TRANSFER_ENCODING) {
                state.invalid_interim = true;
            } else {
                state.accepted_interims += 1;
            }
        });
    });
    let io = TokioIo::new(Sniff {
        inner: io,
        scanning: true,
        seen: Arc::clone(&seen),
    });
    let (sender, connection) = before(deadline, async {
        hyper::client::conn::http1::Builder::new()
            .max_buf_size(MAX_HEAD_BYTES)
            .handshake(io)
            .await
            .map_err(|e| hyper_error(&e))
    })
    .await?;
    let exchange = receive(sender, request, &seen, max_body, deadline);
    tokio::pin!(connection, exchange);
    tokio::select! {
        biased;
        _ = &mut connection => exchange.await,
        answer = &mut exchange => answer,
    }
}

async fn receive(
    mut sender: hyper::client::conn::http1::SendRequest<Full<Bytes>>,
    request: http::Request<Full<Bytes>>,
    seen: &StatusLine,
    max_body: usize,
    deadline: tokio::time::Instant,
) -> Result<ProbeAnswer, ProbeError> {
    let mut head = std::pin::pin!(sender.send_request(request));
    let malformed_head = || ProbeError::Other("invalid HTTP response head".into());
    let without_head = |error| match seen.outcome_on_head_error() {
        Some(StatusOutcome::Rejection(status)) => Ok(ProbeAnswer {
            status,
            headers: HeaderMap::new(),
            body: Bytes::new(),
            truncated: true,
        }),
        Some(StatusOutcome::Malformed) => Err(malformed_head()),
        None => Err(error),
    };
    let response = tokio::select! {
        biased;
        head = tokio::time::timeout_at(deadline, &mut head) => head,
        () = seen.notify.notified() => {
            if matches!(seen.outcome(), Some(StatusOutcome::Malformed)) {
                return Err(malformed_head());
            }
            tokio::time::timeout(REJECTION_BODY_WAIT, &mut head).await
        }
    };
    let response = match response {
        Ok(Ok(_)) if matches!(seen.outcome(), Some(StatusOutcome::Malformed)) => {
            return Err(malformed_head());
        }
        Ok(Ok(response)) => response,
        Ok(Err(error)) => return without_head(hyper_error(&error)),
        Err(_) => return without_head(ProbeError::Timeout),
    };
    let (parts, mut body) = response.into_parts();
    // A 401/403 is final at the head: its body (which may say why) gets a
    // short wait of its own, and neither a stalled body nor the outer
    // deadline turns the rejection into a timeout. Any other answer's body
    // stays under the outer deadline.
    let rejection = matches!(parts.status.as_u16(), 401 | 403);
    let body_deadline = if rejection {
        tokio::time::Instant::now() + REJECTION_BODY_WAIT
    } else {
        deadline
    };

    let mut buf = Vec::new();
    let mut truncated = false;
    // A read error after the head ends the body; the head is still an
    // answer, with the body marked cut (it did not all arrive).
    loop {
        let Ok(frame) = tokio::time::timeout_at(body_deadline, body.frame()).await else {
            if !rejection {
                return Err(ProbeError::Timeout);
            }
            truncated = true;
            break;
        };
        let frame = match frame {
            None => break,
            Some(Ok(frame)) => frame,
            Some(Err(_)) => {
                truncated = true;
                break;
            }
        };
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let room = max_body - buf.len();
        if data.len() > room {
            buf.extend_from_slice(&data[..room]);
            truncated = true;
            break;
        }
        buf.extend_from_slice(&data);
    }

    Ok(ProbeAnswer {
        status: parts.status.as_u16(),
        headers: parts.headers,
        body: Bytes::from(buf),
        truncated,
    })
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use super::*;

    const SECS: Duration = Duration::from_secs(5);
    const TOKEN: &str = "fake-bearer-value-123";

    #[test]
    fn a_bearer_over_plain_http_goes_only_to_a_loopback_address() {
        let remote: SocketAddr = "192.0.2.7:8317".parse().unwrap();
        let v4: SocketAddr = "127.0.0.1:8317".parse().unwrap();
        let v6: SocketAddr = "[::1]:8317".parse().unwrap();
        // A name that resolves to a non-loopback address only: refused.
        assert_eq!(
            crate::loopback::credential_addrs(vec![remote], true),
            Err(ProbeError::NotLoopback)
        );
        // A name that resolves to both: only the loopback ones are tried.
        assert_eq!(
            crate::loopback::credential_addrs(vec![remote, v4, v6], true),
            Ok(vec![v4, v6])
        );
        // TLS, or no bearer: every address.
        assert_eq!(
            crate::loopback::credential_addrs(vec![remote, v4], false),
            Ok(vec![remote, v4])
        );
    }

    #[tokio::test]
    async fn no_connection_is_made_to_a_non_loopback_address_with_a_bearer() {
        let target = Target::parse("http://cpa.example.invalid:8317").unwrap();
        let bearer = Secret::new(TOKEN);
        let started = std::time::Instant::now();
        // 192.0.2.0/24 never answers: a connect attempt would hang until the
        // timeout; the refusal comes first.
        let answer = tokio::time::timeout(
            SECS,
            connect_and_send(
                &target,
                vec!["192.0.2.7:8317".parse().unwrap()],
                None,
                Some(&bearer),
                None,
                1024,
                tokio::time::Instant::now() + SECS,
            ),
        )
        .await
        .expect("refused at once, not after a connect attempt");
        assert_eq!(answer.unwrap_err(), ProbeError::NotLoopback);
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    /// A server that answers one request with `head` and then never sends
    /// the body it promised.
    async fn stalled_after(head: &'static [u8]) -> (String, JoinHandle<()>) {
        stalled_after_parts(head, Duration::ZERO, b"").await
    }

    /// [`stalled_after`], but `head` comes in two parts, `gap` apart.
    async fn stalled_after_parts(
        first: &'static [u8],
        gap: Duration,
        second: &'static [u8],
    ) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/v8/management/credentials",
            listener.local_addr().unwrap()
        );
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            let _ = socket.read(&mut buf).await;
            socket.write_all(first).await.unwrap();
            tokio::time::sleep(gap).await;
            socket.write_all(second).await.unwrap();
            std::future::pending::<()>().await;
        });
        (url, server)
    }

    #[tokio::test]
    async fn a_malformed_interim_head_cannot_reject_the_key() {
        let answer = probe_single_read(concat!(
            "HTTP/1.1 100 Continue\r\n\r\n",
            "HTTP/1.1 103 Early Hints\r\nInvalid Header: invalid\r\n\r\n",
            "HTTP/1.1 403 Forbidden\r\n",
        ))
        .await;
        assert!(matches!(answer, Err(ProbeError::Other(_))), "{answer:?}");
    }

    #[tokio::test]
    async fn forbidden_interim_framing_cannot_qualify_a_rejection() {
        for reply in [
            concat!(
                "HTTP/1.1 103 Early Hints\r\nContent-Length: 0\r\n\r\n",
                "HTTP/1.1 403 Forbidden\r\n",
            ),
            concat!(
                "HTTP/1.1 103 Early Hints\r\nTransfer-Encoding: chunked\r\n\r\n",
                "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n",
            ),
        ] {
            let answer = probe_single_read(reply).await;
            assert!(matches!(answer, Err(ProbeError::Other(_))), "{answer:?}");
        }
    }

    #[tokio::test]
    async fn a_malformed_status_line_is_a_protocol_error() {
        let first = probe_single_read("HTTP/1.1 403 Invalid\0reason\r\n").await;
        let final_line = probe_single_read(concat!(
            "HTTP/1.1 103 Early Hints\r\n\r\n",
            "HTTP/1.1 403 Invalid\0reason\r\n",
        ))
        .await;
        assert!(
            matches!(first, Err(ProbeError::Other(_)))
                && matches!(final_line, Err(ProbeError::Other(_))),
            "first: {first:?}; final: {final_line:?}",
        );
    }

    #[tokio::test]
    async fn every_status_line_requires_a_space_after_the_code() {
        for reply in [
            "HTTP/1.1 403\r\nContent-Length: 0\r\n\r\n",
            concat!("HTTP/1.1 103\r\n\r\n", "HTTP/1.1 403 Forbidden\r\n"),
            concat!("HTTP/1.1 103 Early Hints\r\n\r\n", "HTTP/1.1 403\r\n"),
        ] {
            let answer = probe_single_read(reply).await;
            assert!(matches!(answer, Err(ProbeError::Other(_))), "{answer:?}");
        }
        let answer = probe_single_read(concat!(
            "HTTP/1.1 103 \r\n\r\n",
            "HTTP/1.1 403 \r\nContent-Length: 0\r\n\r\n",
        ))
        .await;
        assert_eq!(answer.unwrap().status, 403);
    }

    #[tokio::test]
    async fn the_deadline_distinguishes_malformed_and_incomplete_statuses() {
        for (reply, malformed) in [
            ("HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 403\r", true),
            ("HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 403 \r", false),
        ] {
            let answer = probe_with_capacity(
                reply,
                reply.find("403").unwrap(),
                Duration::from_millis(250),
            )
            .await;
            if malformed {
                assert!(matches!(answer, Err(ProbeError::Other(_))), "{answer:?}");
            } else {
                assert!(matches!(answer, Err(ProbeError::Timeout)), "{answer:?}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_complete_rejection_after_an_interim_survives_the_deadline() {
        let (io, mut upstream) = tokio::io::duplex(1024);
        let target = Target::parse("http://127.0.0.1/").unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let mut probe = std::pin::pin!(send(io, &target, None, None, 1024, deadline));
        assert!(futures::poll!(&mut probe).is_pending());
        assert!(futures::poll!(&mut probe).is_pending());
        tokio::time::sleep_until(deadline + Duration::from_millis(1)).await;

        let reply = b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 403 Forbidden\r\n";
        let mut write = std::pin::pin!(upstream.write_all(reply));
        assert!(matches!(
            futures::poll!(&mut write),
            std::task::Poll::Ready(Ok(()))
        ));
        let std::task::Poll::Ready(answer) = futures::poll!(&mut probe) else {
            panic!("probe did not decide at the deadline");
        };
        let answer = answer.expect("the probe read the status before deciding the timeout");
        assert_eq!(answer.status, 403);
        assert!(answer.truncated);
    }

    async fn probe_single_read(reply: &'static str) -> Result<ProbeAnswer, ProbeError> {
        probe_with_capacity(reply, 1024, SECS).await
    }

    #[tokio::test]
    async fn a_split_malformed_status_line_is_a_protocol_error() {
        let reply = concat!(
            "HTTP/1.1 103 Early Hints\r\n\r\n",
            "HTTP/1.1 403 Invalid\0reason\r\n",
        );
        let answer = probe_with_capacity(reply, reply.find('\0').unwrap(), SECS).await;
        assert!(matches!(answer, Err(ProbeError::Other(_))), "{answer:?}");
    }

    async fn probe_with_capacity(
        reply: &'static str,
        capacity: usize,
        timeout: Duration,
    ) -> Result<ProbeAnswer, ProbeError> {
        let (io, mut upstream) = tokio::io::duplex(capacity);
        let server = tokio::spawn(async move {
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(upstream.read_u8().await.unwrap());
            }
            upstream.write_all(reply.as_bytes()).await.unwrap();
            std::future::pending::<()>().await;
        });
        let target = Target::parse("http://127.0.0.1/").unwrap();
        let bearer = Secret::new(TOKEN);
        let answer = send(
            io,
            &target,
            Some(&bearer),
            None,
            1024,
            tokio::time::Instant::now() + timeout,
        )
        .await;
        server.abort();
        answer
    }

    #[tokio::test]
    async fn an_informational_head_never_hides_a_final_rejection_or_ends_the_probe() {
        let bearer = Secret::new(TOKEN);
        let (url, server) = stalled_after_parts(
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nX-Test: hint\r\n",
            Duration::ZERO,
            b"\r\nHTTP/1.1 403 Forbidden\r\nContent-Ty",
        )
        .await;
        let answer = probe(&url, Some(&bearer), SECS, 1024).await;
        server.abort();
        let answer = answer.expect("the final status line is a rejection");
        assert_eq!(answer.status, 403);
        assert!(answer.truncated && answer.body.is_empty());

        let (url, server) = stalled_after(b"HTTP/1.1 103 Early Hints\r\n\r\n").await;
        let answer = probe(&url, Some(&bearer), Duration::from_millis(200), 1024).await;
        server.abort();
        assert!(matches!(answer, Err(ProbeError::Timeout)), "{answer:?}");

        let (url, server) = stalled_after(
            concat!(
                "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: fake\r\n\r\n",
                "HTTP/1.1 403 Forbidden\r\n",
            )
            .as_bytes(),
        )
        .await;
        let answer = probe(&url, Some(&bearer), SECS, 1024).await;
        server.abort();
        assert_eq!(answer.unwrap().status, 101);
    }

    #[tokio::test]
    async fn a_rejection_is_final_when_the_rest_of_the_head_stalls() {
        let bearer = Secret::new(TOKEN);
        for outer in [SECS, Duration::from_millis(200)] {
            for line in [
                &b"HTTP/1.1 401 Unauthorized\r\n"[..],
                &b"HTTP/1.1 403 Forbidden\r\nContent-Ty"[..],
            ] {
                let (url, server) = stalled_after(line).await;
                let started = std::time::Instant::now();
                let answer = probe(&url, Some(&bearer), outer, 1024)
                    .await
                    .expect("the status line is final");
                assert!(matches!(answer.status, 401 | 403));
                assert!(answer.truncated && answer.body.is_empty());
                // The rest of the head got exactly its one-second budget.
                within_one_budget(started.elapsed(), ONE_SECOND);
                server.abort();
            }
        }
        // Any other status line with a stalled head is still a timeout.
        let (url, server) = stalled_after(b"HTTP/1.1 200 OK\r\n").await;
        let answer = probe(&url, Some(&bearer), Duration::from_millis(200), 1024).await;
        assert!(matches!(answer, Err(ProbeError::Timeout)), "{answer:?}");
        server.abort();
    }

    #[tokio::test]
    async fn a_rejection_is_final_at_the_head_whatever_the_body_or_the_deadline_does() {
        let bearer = Secret::new(TOKEN);
        // A stalled body, then an outer deadline shorter than the body wait.
        for outer in [SECS, Duration::from_millis(200)] {
            for head in [
                &b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 4096\r\n\r\n"[..],
                &b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4096\r\n\r\n{\"error\":"[..],
            ] {
                let (url, server) = stalled_after(head).await;
                let started = std::time::Instant::now();
                let answer = probe(&url, Some(&bearer), outer, 1024)
                    .await
                    .expect("the head is final");
                assert!(matches!(answer.status, 401 | 403));
                assert!(answer.truncated);
                // The body got exactly its one-second budget.
                within_one_budget(started.elapsed(), ONE_SECOND);
                server.abort();
            }
            // Each wait has its own budget: the rest of the head comes after
            // 600 ms (inside its second), then the body gets a full second.
            let gap = Duration::from_millis(600);
            let (url, server) = stalled_after_parts(
                b"HTTP/1.1 403 Forbidden\r\n",
                gap,
                b"Content-Length: 4096\r\n\r\n",
            )
            .await;
            let started = std::time::Instant::now();
            let answer = probe(&url, Some(&bearer), outer, 1024)
                .await
                .expect("the head is final");
            assert_eq!(answer.status, 403);
            within_one_budget(started.elapsed(), gap + ONE_SECOND);
            server.abort();
        }
        // Any other answer's stalled body is still a timeout.
        let (url, server) = stalled_after(b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n").await;
        let answer = probe(&url, Some(&bearer), Duration::from_millis(200), 1024).await;
        assert!(matches!(answer, Err(ProbeError::Timeout)), "{answer:?}");
        server.abort();
    }

    /// `elapsed` is at least `want` (the budget was used, not cut short) and
    /// less than `want` plus a margin for a loaded machine (not a second
    /// budget).
    /// The rejection waits the probe must give, written here on purpose
    /// and not read from `REJECTION_BODY_WAIT`: a change to the constant
    /// fails these tests.
    const ONE_SECOND: Duration = Duration::from_secs(1);

    fn within_one_budget(elapsed: Duration, want: Duration) {
        // Loopback I/O only: well under this even on a loaded runner, and
        // small enough that a wait of 1.5 s fails.
        let margin = Duration::from_millis(400);
        assert!(
            elapsed >= want && elapsed < want + margin,
            "waited {elapsed:?}, want {want:?} (+ up to {margin:?})"
        );
    }

    #[tokio::test]
    async fn a_body_that_breaks_off_is_marked_cut() {
        // The ban object, cut by a closed connection before its stated
        // length: the answer is marked truncated (so it is no ban).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/v8/management/credentials",
            listener.local_addr().unwrap()
        );
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            let _ = socket.read(&mut buf).await;
            socket
                .write_all(
                    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 200\r\n\r\n{\"error\":\"IP banned due to too many failed attempts. Try again in 5m0s\"}",
                )
                .await
                .unwrap();
            // Closed before the stated 200 bytes.
        });
        let answer = probe(&url, Some(&Secret::new(TOKEN)), SECS, 1024)
            .await
            .expect("the head is an answer");
        assert_eq!(answer.status, 403);
        assert!(answer.truncated, "a read error marks the body cut");
        server.await.unwrap();
    }

    #[test]
    fn only_an_http_status_line_states_a_status() {
        for (line, want) in [
            (&b"HTTP/1.1 401 Unauthorized\r\n"[..], Some(401)),
            (b"HTTP/1.0 403 Forbidden\n", Some(403)),
            (b"HTTP/1.1 403 \r\n", Some(403)),
            (b"HTTP/1.1 200 OK\r\n", Some(200)),
            (b"HTTP/1.1 099 Unknown\r\n", None),
            (b"HTTP/1.1 403 Forbidden\r", None),
            (b"foo 401 bar\r\n", None),
            (b"XHTTP/1.1 401 x\r\n", None),
            (b"HTTP/2 401 x\r\n", None),
            (b"HTTP/1.1 4010 x\r\n", None),
            (b"HTTP/1.1 401x\r\n", None),
            (b"HTTP/1.1 40\r\n", None),
            (b"HTTP/1.1  401 x\r\n", None),
            (b"http/1.1 401 x\r\n", None),
        ] {
            assert_eq!(
                parse_status(line).ok().flatten(),
                want,
                "{}",
                String::from_utf8_lossy(line)
            );
        }
    }

    static LOOKUPS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    /// A resolver that always fails and counts how often it was asked.
    fn failing_lookup(
        _host: String,
        _port: u16,
    ) -> Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send>> {
        LOOKUPS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Err(io::Error::other("no lookups in this test")) })
    }

    #[tokio::test]
    async fn the_check_dials_the_pinned_address_and_looks_https_up() {
        // The same inputs as the route connector's test in `loopback`.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0; 4096];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                    .await;
            }
        });
        let bearer = Secret::new(TOKEN);
        let lookups = || LOOKUPS.load(std::sync::atomic::Ordering::SeqCst);
        let before = lookups();
        // Plain http to `localhost`: the real dial reaches 127.0.0.1 with no
        // lookup at all.
        for url in [
            format!("http://localhost:{port}/v1/models"),
            format!("HTTP://LocalHost:{port}/v1/models"),
        ] {
            let answer = super::probe(
                &GatewayConfig::default(),
                &url,
                Some(&bearer),
                None,
                SECS,
                1024,
                failing_lookup,
            )
            .await
            .expect("dialled the pinned address");
            assert_eq!(answer.status, 200, "{url}");
        }
        assert_eq!(lookups(), before, "never a lookup for plain http");
        // https to `localhost`: the resolver is asked (TLS checks the name).
        let https = super::probe(
            &GatewayConfig::default(),
            &format!("https://localhost:{port}/v1/models"),
            Some(&bearer),
            None,
            SECS,
            1024,
            failing_lookup,
        )
        .await;
        assert!(matches!(https, Err(ProbeError::Dns)), "{https:?}");
        assert_eq!(lookups(), before + 1);
        server.abort();
    }

    #[tokio::test]
    async fn an_invalid_explicit_port_is_refused() {
        for url in [
            "http://localhost:65536/",
            "https://cpa.example.invalid:99999/",
            "http://localhost:65536[::1]/",
            "http://localhost[::1]/",
        ] {
            assert!(
                matches!(
                    probe(url, None, SECS, 1024).await,
                    Err(ProbeError::BadUrl(_))
                ),
                "{url}"
            );
        }
    }

    #[test]
    fn plain_http_to_a_loopback_host_connects_to_the_pinned_address() {
        let addrs = |url: &str| pinned_addrs(&Target::parse(url).unwrap());
        let at = |s: &str| Some(vec![s.parse::<SocketAddr>().unwrap()]);
        // As a route does: never a lookup, so never `::1` for `localhost`.
        assert_eq!(
            addrs("http://localhost:8317/v1/models"),
            at("127.0.0.1:8317")
        );
        assert_eq!(addrs("http://LOCALHOST"), at("127.0.0.1:80"));
        assert_eq!(addrs("http://[::1]:9"), at("[::1]:9"));
        assert_eq!(addrs("http://127.0.0.2:9"), at("127.0.0.2:9"));
        // TLS checks the name; other hosts resolve as before.
        assert_eq!(addrs("https://localhost:8443"), None);
        assert_eq!(addrs("http://cpa.example.invalid:9"), None);
        // The `Host` header keeps the configured host.
        assert_eq!(
            Target::parse("http://localhost:8317").unwrap().authority,
            "localhost:8317"
        );
    }

    #[tokio::test]
    async fn a_bracketed_host_must_be_an_ipv6_address() {
        let bearer = Secret::new(TOKEN);
        for url in ["http://[localhost]:8317", "http://[cpa.example.invalid]/"] {
            assert!(
                matches!(
                    probe(url, Some(&bearer), SECS, 1024).await,
                    Err(ProbeError::BadUrl(_))
                ),
                "{url}"
            );
        }
    }

    async fn probe(
        url: &str,
        bearer: Option<&Secret>,
        timeout: Duration,
        max: usize,
    ) -> Result<ProbeAnswer, ProbeError> {
        probe_get(&GatewayConfig::default(), url, bearer, timeout, max).await
    }

    /// Accepts one connection, reads the request head, writes `reply`, closes.
    /// The task returns the request head as text.
    async fn fake(reply: &'static str) -> (SocketAddr, JoinHandle<String>) {
        fake_with(reply, true).await
    }

    /// `whole_head: false` answers after the first read (a TLS hello has no blank line).
    async fn fake_with(reply: &'static str, whole_head: bool) -> (SocketAddr, JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut chunk = [0u8; 1024];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") && (whole_head || head.is_empty()) {
                let n = sock.read(&mut chunk).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                head.extend_from_slice(&chunk[..n]);
            }
            let _ = sock.write_all(reply.as_bytes()).await;
            let _ = sock.shutdown().await;
            String::from_utf8_lossy(&head).into_owned()
        });
        (addr, task)
    }

    const OK_JSON: &str = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
        x-cpa-version: 1.2.3\r\ncontent-length: 11\r\nconnection: close\r\n\r\n{\"ok\":true}";

    #[tokio::test]
    async fn answers_with_status_header_body_and_bearer() {
        let (addr, request) = fake(OK_JSON).await;
        let secret = Secret::new(TOKEN);
        let answer = probe(
            &format!("http://{addr}/v0/models?x=1"),
            Some(&secret),
            SECS,
            1024,
        )
        .await
        .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.headers["x-cpa-version"], "1.2.3");
        assert_eq!(&answer.body[..], b"{\"ok\":true}");
        assert!(!answer.truncated);
        let request = request.await.unwrap().to_lowercase();
        assert!(
            request.starts_with("get /v0/models?x=1 http/1.1\r\n"),
            "{request}"
        );
        assert!(request.contains(&format!("authorization: bearer {TOKEN}\r\n")));
        assert!(request.contains("accept: application/json\r\n"));
        assert!(request.contains("user-agent: fleet\r\n"));
        assert!(request.contains(&format!("host: {addr}\r\n")));
    }

    #[tokio::test]
    async fn no_authorization_header_without_a_bearer() {
        let (addr, request) = fake(OK_JSON).await;
        probe(&format!("http://{addr}"), None, SECS, 1024)
            .await
            .unwrap();
        let request = request.await.unwrap().to_lowercase();
        assert!(request.starts_with("get / http/1.1\r\n"), "{request}");
        assert!(!request.contains("authorization"), "{request}");
    }

    #[tokio::test]
    async fn unresolvable_host_is_dns() {
        let error = probe("http://fleet-probe-test.invalid/", None, SECS, 16).await;
        assert_eq!(error.unwrap_err(), ProbeError::Dns);
    }

    #[tokio::test]
    async fn closed_port_is_refused() {
        // Bound, but it does not listen: it refuses, and nobody else gets the port.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let port = socket.local_addr().unwrap().port();
        let error = probe(&format!("http://127.0.0.1:{port}/"), None, SECS, 16).await;
        assert_eq!(error.unwrap_err(), ProbeError::Refused);
    }

    #[tokio::test]
    async fn tls_against_plain_tcp_is_tls() {
        let (addr, _) = fake_with("HTTP/1.1 400 Bad Request\r\n\r\n", false).await;
        let error = probe(&format!("https://{addr}/"), None, SECS, 16).await;
        assert!(matches!(error, Err(ProbeError::Tls(_))), "{error:?}");
    }

    #[tokio::test]
    async fn silent_peer_is_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _hold = tokio::spawn(async move {
            let _conn = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let error = probe(
            &format!("http://{addr}/"),
            None,
            Duration::from_millis(200),
            16,
        )
        .await;
        assert_eq!(error.unwrap_err(), ProbeError::Timeout);
    }

    #[tokio::test]
    async fn bad_urls_are_rejected_without_echoing_credentials() {
        for url in [
            "ftp://x",
            "http://user:pw@host/",
            "/just/a/path",
            "http://",
            "nonsense",
        ] {
            let error = probe(url, None, SECS, 16).await.unwrap_err();
            let ProbeError::BadUrl(reason) = &error else {
                panic!("{url}: {error:?}")
            };
            assert!(
                !reason.contains("pw") && !reason.contains("user"),
                "{reason}"
            );
            assert!(!format!("{error:?}").contains("pw"));
        }
    }

    #[tokio::test]
    async fn redirect_is_returned_not_followed() {
        let (addr, _) = fake(
            "HTTP/1.1 302 Found\r\nlocation: http://127.0.0.1:1/elsewhere\r\n\
             content-length: 0\r\nconnection: close\r\n\r\n",
        )
        .await;
        let answer = probe(&format!("http://{addr}/"), None, SECS, 16)
            .await
            .unwrap();
        assert_eq!(answer.status, 302);
        assert_eq!(answer.headers["location"], "http://127.0.0.1:1/elsewhere");
    }

    #[tokio::test]
    async fn body_over_the_cap_is_cut_and_flagged() {
        let (addr, _) = fake(concat!(
            "HTTP/1.1 200 OK\r\ncontent-length: 40\r\nconnection: close\r\n\r\n",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        ))
        .await;
        let answer = probe(&format!("http://{addr}/"), None, SECS, 10)
            .await
            .unwrap();
        assert_eq!(&answer.body[..], b"aaaaaaaaaa");
        assert!(answer.truncated);
    }

    #[tokio::test]
    async fn errors_never_contain_the_bearer() {
        let secret = Secret::new(TOKEN);
        let mut headers = HeaderMap::new();
        headers.insert("x-echo", HeaderValue::from_static(TOKEN));
        let echoed = ProbeAnswer {
            status: 403,
            headers,
            body: Bytes::from_static(TOKEN.as_bytes()),
            truncated: false,
        };
        assert!(!format!("{echoed:?}").contains(TOKEN));
        // Bound, but it does not listen: it refuses, and nobody else gets the port.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let port = socket.local_addr().unwrap().port();
        let (tls_addr, _) = fake_with("HTTP/1.1 400 Bad Request\r\n\r\n", false).await;
        let (garbage_addr, _) = fake("not http at all\r\n\r\n").await;
        for url in [
            format!("http://127.0.0.1:{port}/"),
            format!("https://{tls_addr}/"),
            format!("http://{garbage_addr}/"),
            "http://fleet-probe-test.invalid/".to_owned(),
            "ftp://x".to_owned(),
        ] {
            let error = probe(&url, Some(&secret), SECS, 16).await.unwrap_err();
            let text = format!("{error} {error:?}");
            assert!(!text.contains(TOKEN), "{url}: {text}");
        }
    }
}
