use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;

use crate::address::{ParsedUrl, is_loopback_host};
use crate::{DEFAULT_CALLBACK_TIMEOUT, Secret, State};

const MAX_REQUEST_HEAD_BYTES: usize = 8 * 1024;
const REQUEST_HEAD_TIMEOUT: Duration = Duration::from_secs(2);
const CSP: &str = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'";

/// The hostname used in a loopback redirect URI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallbackHost {
    /// Use `127.0.0.1` in the redirect URI.
    Loopback127,
    /// Use `localhost` in the redirect URI while still binding IPv4 loopback.
    Localhost,
}

impl CallbackHost {
    fn name(self) -> &'static str {
        match self {
            Self::Loopback127 => "127.0.0.1",
            Self::Localhost => "localhost",
        }
    }
}

/// Configuration for a callback listener.
#[derive(Clone, Debug)]
pub struct CallbackBind {
    /// A fixed port, or an ephemeral port when `None`.
    pub port: Option<u16>,
    /// The hostname placed in the redirect URI.
    pub host: CallbackHost,
    /// Exact callback path, beginning with `/`.
    pub path: String,
}

impl Default for CallbackBind {
    fn default() -> Self {
        Self {
            port: None,
            host: CallbackHost::Loopback127,
            path: "/oauth/callback".to_owned(),
        }
    }
}

/// Errors returned while accepting a loopback authorization callback.
#[derive(Debug, thiserror::Error)]
pub enum CallbackError {
    /// The authorization server denied the request. The caller may use the
    /// responder to show a failure page after recording the result.
    #[error("authorization was denied ({error})")]
    Denied { error: String, responder: Responder },
    /// The callback state did not match. The caller may use the responder to
    /// show a failure page after rejecting the attempt.
    #[error("OAuth callback state did not match")]
    StateMismatch { responder: Responder },
    /// The callback deadline elapsed.
    #[error("OAuth callback expired")]
    Expired,
    /// The caller cancelled the callback attempt.
    #[error("OAuth callback was cancelled")]
    Cancelled,
    /// Callback I/O failed. The underlying request and its contents are not
    /// included in the error.
    #[error("OAuth callback I/O failed")]
    Io,
}

/// Parsed query values from either a loopback request or pasted callback URL.
pub struct CallbackParams {
    /// Authorization code, when the response grants authorization.
    pub code: Option<Secret>,
    /// Returned state value, kept available for caller-side validation.
    pub state: String,
    /// RFC 9207 issuer parameter, when returned.
    pub iss: Option<String>,
    /// OAuth error identifier, when authorization was denied.
    pub error: Option<String>,
    /// Optional OAuth error description from the provider.
    pub error_description: Option<String>,
}

impl std::fmt::Debug for CallbackParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackParams")
            .field("code", &self.code.as_ref().map(|_| "<redacted>"))
            .field("state", &"<redacted>")
            .field("iss", &self.iss)
            .field("error", &self.error)
            .field(
                "error_description",
                &self.error_description.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// A one-shot callback containing the authorization code and optional issuer.
pub struct Callback {
    /// Authorization code; treat it like a credential.
    pub code: Secret,
    /// RFC 9207 issuer value, if the provider returned one.
    pub iss: Option<String>,
    /// Responds to the browser after the caller has committed the result.
    pub responder: Responder,
}

impl std::fmt::Debug for Callback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Callback")
            .field("code", &"<redacted>")
            .field("iss", &self.iss)
            .field("responder", &self.responder)
            .finish()
    }
}

/// A handle that can cancel a pending callback accept.
#[derive(Clone)]
pub struct CallbackCancelHandle(watch::Sender<bool>);

impl CallbackCancelHandle {
    /// Cancels the callback attempt.
    pub fn cancel(&self) {
        self.0.send_replace(true);
    }
}

impl std::fmt::Debug for CallbackCancelHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CallbackCancelHandle")
    }
}

/// A running, one-shot IPv4 loopback callback listener.
pub struct CallbackServer {
    listener: TcpListener,
    redirect_uri: String,
    authority: String,
    path: String,
    cancel_tx: watch::Sender<bool>,
    cancel_rx: watch::Receiver<bool>,
}

impl std::fmt::Debug for CallbackServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackServer")
            .field("redirect_uri", &self.redirect_uri)
            .finish_non_exhaustive()
    }
}

impl CallbackServer {
    /// Binds `127.0.0.1` on the configured port or an ephemeral port.
    pub async fn bind(config: CallbackBind) -> Result<Self, CallbackError> {
        if !valid_path(&config.path) {
            return Err(CallbackError::Io);
        }
        let listener = TcpListener::bind(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::LOCALHOST,
            config.port.unwrap_or(0),
        )))
        .await
        .map_err(|_| CallbackError::Io)?;
        let port = listener.local_addr().map_err(|_| CallbackError::Io)?.port();
        let authority = format!("{}:{port}", config.host.name());
        let redirect_uri = format!("http://{authority}{}", config.path);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        Ok(Self {
            listener,
            redirect_uri,
            authority,
            path: config.path,
            cancel_tx,
            cancel_rx,
        })
    }

    /// Returns the redirect URI registered with the authorization server.
    pub fn redirect_uri(&self) -> &str {
        &self.redirect_uri
    }

    /// Returns a handle that can cancel [`Self::accept`].
    pub fn cancellation_handle(&self) -> CallbackCancelHandle {
        CallbackCancelHandle(self.cancel_tx.clone())
    }

    /// Accepts one matching callback before the supplied absolute deadline.
    pub async fn accept(
        self,
        expected_state: State,
        deadline: Instant,
    ) -> Result<Callback, CallbackError> {
        self.accept_with_issuer(expected_state, deadline, None)
            .await
    }

    /// Accepts a callback after validating its state and optional RFC 9207
    /// issuer. The tuple contains the expected issuer and whether it is required.
    /// Invalid requests receive a 400 page without consuming the attempt.
    pub async fn accept_with_issuer(
        self,
        expected_state: State,
        deadline: Instant,
        issuer: Option<(String, bool)>,
    ) -> Result<Callback, CallbackError> {
        let Self {
            listener,
            redirect_uri,
            authority,
            path,
            mut cancel_rx,
            cancel_tx,
        } = self;
        loop {
            if Instant::now() >= deadline {
                return Err(CallbackError::Expired);
            }
            let (mut stream, _) = tokio::select! {
                () = tokio::time::sleep_until(deadline) => return Err(CallbackError::Expired),
                changed = cancel_rx.changed() => {
                    if changed.is_err() || *cancel_rx.borrow() {
                        return Err(CallbackError::Cancelled);
                    }
                    continue;
                }
                accepted = listener.accept() => accepted.map_err(|_| CallbackError::Io)?,
            };
            let received = tokio::select! {
                changed = cancel_rx.changed() => {
                    if changed.is_err() || *cancel_rx.borrow() { return Err(CallbackError::Cancelled); }
                    continue;
                }
                result = tokio::time::timeout_at(
                    deadline,
                    tokio::time::timeout(REQUEST_HEAD_TIMEOUT, read_request(&mut stream)),
                ) => result,
            };
            let request = match received {
                Err(_) => return Err(CallbackError::Expired),
                Ok(Err(_) | Ok(Err(_))) => {
                    write_simple(&mut stream, 400, "Invalid callback").await;
                    continue;
                }
                Ok(Ok(Ok(request))) => request,
            };
            if !request_matches(&request, &path, &authority) {
                write_simple(&mut stream, 404, "Not found").await;
                continue;
            }

            if !request.target.starts_with('/') || request.target.starts_with("//") {
                write_simple(&mut stream, 404, "Not found").await;
                continue;
            }
            let callback_origin = ParsedUrl::parse(&redirect_uri)
                .map_err(|_| CallbackError::Io)?
                .origin();
            let callback_url = format!("{callback_origin}{}", request.target);
            let Ok(params) = parse_callback_url(&callback_url, &redirect_uri) else {
                write_simple(&mut stream, 400, "Invalid callback").await;
                continue;
            };
            if !expected_state.matches(&params.state)
                || issuer.as_ref().is_some_and(|(expected, required)| {
                    params
                        .iss
                        .as_ref()
                        .map_or(*required, |actual| actual != expected)
                })
            {
                write_simple(&mut stream, 400, "Invalid callback").await;
                continue;
            }
            if let Some(error) = params.error {
                let responder =
                    spawn_responder(listener, cancel_rx, cancel_tx, stream, path, authority);
                return Err(CallbackError::Denied {
                    error: safe_error_code(&error),
                    responder,
                });
            }
            let Some(code) = params.code else {
                write_simple(&mut stream, 400, "Invalid callback").await;
                continue;
            };
            let responder =
                spawn_responder(listener, cancel_rx, cancel_tx, stream, path, authority);
            return Ok(Callback {
                code,
                iss: params.iss,
                responder,
            });
        }
    }

    /// Accepts one callback with the standard ten-minute deadline.
    pub async fn accept_default(self, expected_state: State) -> Result<Callback, CallbackError> {
        self.accept(expected_state, Instant::now() + DEFAULT_CALLBACK_TIMEOUT)
            .await
    }
}

/// A response deferred until the caller commits or rejects the sign-in.
pub struct Responder {
    sender: Option<oneshot::Sender<PageDecision>>,
}

impl std::fmt::Debug for Responder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Responder")
    }
}

impl Responder {
    #[cfg(test)]
    pub(crate) fn inert() -> Self {
        Self { sender: None }
    }

    /// Shows the success page after the caller commits the token set.
    pub async fn respond_success(
        self,
        title: impl Into<String>,
        message: impl Into<String>,
    ) -> Result<(), CallbackError> {
        self.respond(true, title.into(), message.into()).await
    }

    /// Shows a failure page after the caller rejects the sign-in.
    pub async fn respond_failure(
        self,
        title: impl Into<String>,
        message: impl Into<String>,
    ) -> Result<(), CallbackError> {
        self.respond(false, title.into(), message.into()).await
    }

    async fn respond(
        mut self,
        success: bool,
        title: String,
        message: String,
    ) -> Result<(), CallbackError> {
        let Some(sender) = self.sender.take() else {
            return Err(CallbackError::Cancelled);
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        sender
            .send(PageDecision {
                success,
                title,
                message,
                ack: ack_tx,
            })
            .map_err(|_| CallbackError::Cancelled)?;
        ack_rx.await.map_err(|_| CallbackError::Cancelled)?;
        Ok(())
    }
}

struct PageDecision {
    success: bool,
    title: String,
    message: String,
    ack: oneshot::Sender<()>,
}

fn spawn_responder(
    listener: TcpListener,
    cancel_rx: watch::Receiver<bool>,
    cancel_tx: watch::Sender<bool>,
    stream: TcpStream,
    path: String,
    authority: String,
) -> Responder {
    let (sender, mut receiver) = oneshot::channel::<PageDecision>();
    tokio::spawn(async move {
        let _cancel_tx = cancel_tx;
        let mut cancel_rx = cancel_rx;
        let mut primary = Some(stream);
        let mut duplicate_count = 0_u8;
        loop {
            tokio::select! {
                decision = &mut receiver => {
                    if let (Ok(decision), Some(mut primary)) = (decision, primary.take()) {
                        let status = if decision.success { 200 } else { 400 };
                        let body = page(&decision.title, &decision.message);
                        write_response(&mut primary, status, &body).await;
                        let _ = decision.ack.send(());
                    }
                    return;
                }
                changed = cancel_rx.changed() => {
                    if changed.is_err() || *cancel_rx.borrow() {
                        return;
                    }
                }
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else { return; };
                    duplicate_count = duplicate_count.saturating_add(1);
                    if duplicate_count > 32 {
                        return;
                    }
                    let request = tokio::time::timeout(REQUEST_HEAD_TIMEOUT, read_request(&mut stream)).await;
                    if matches!(request, Ok(Ok(ref request)) if request_matches(request, &path, &authority)) {
                        write_simple(&mut stream, 409, "Authorization callback already used").await;
                    } else {
                        write_simple(&mut stream, 404, "Not found").await;
                    }
                }
            }
        }
    });
    Responder {
        sender: Some(sender),
    }
}

/// Parses a pasted callback URL and requires the configured loopback authority
/// and callback path. State comparison is left to the caller via [`State`].
pub fn parse_callback_url(
    raw: &str,
    expected_redirect: &str,
) -> Result<CallbackParams, CallbackError> {
    let raw = raw.trim();
    if raw.len() > MAX_REQUEST_HEAD_BYTES {
        return Err(CallbackError::Io);
    }
    let expected = ParsedUrl::parse(expected_redirect).map_err(|_| CallbackError::Io)?;
    if expected.scheme != "http"
        || !is_loopback_host(&expected.host)
        || !expected.path_and_query.contains('/')
        || expected.path_and_query.contains('?')
    {
        return Err(CallbackError::Io);
    }
    let input = ParsedUrl::parse(raw).map_err(|_| CallbackError::Io)?;
    if input.scheme != "http"
        || !is_loopback_host(&input.host)
        || !same_authority(&input, &expected)
        || input.path_and_query.split('?').next() != Some(expected.path_and_query.as_str())
    {
        return Err(CallbackError::Io);
    }
    let Some((_, query)) = input.path_and_query.split_once('?') else {
        return Ok(CallbackParams {
            code: None,
            state: String::new(),
            iss: None,
            error: None,
            error_description: None,
        });
    };
    let mut values = std::collections::HashMap::<String, String>::new();
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = decode_query_component(key).ok_or(CallbackError::Io)?;
        let value = decode_query_component(value).ok_or(CallbackError::Io)?;
        if matches!(
            key.as_str(),
            "code" | "state" | "iss" | "error" | "error_description"
        ) && values.insert(key, value).is_some()
        {
            return Err(CallbackError::Io);
        }
    }
    let error = values.remove("error");
    let code = values.remove("code").map(Secret::new);
    if error.is_none() && code.is_none() {
        return Err(CallbackError::Io);
    }
    Ok(CallbackParams {
        code,
        state: values.remove("state").unwrap_or_default(),
        iss: values.remove("iss"),
        error,
        error_description: values.remove("error_description"),
    })
}

#[derive(Debug)]
struct RequestHead {
    method: String,
    target: String,
    host: Option<String>,
}

async fn read_request(stream: &mut TcpStream) -> std::io::Result<RequestHead> {
    let mut bytes = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 1024];
    while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
        if bytes.len() >= MAX_REQUEST_HEAD_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "header too large",
            ));
        }
        let count = stream.read(&mut chunk).await?;
        if count == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "request ended",
            ));
        }
        bytes.extend_from_slice(&chunk[..count]);
    }
    let header_end = bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad request"))?;
    let text = std::str::from_utf8(&bytes[..header_end])
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad request"))?;
    let mut lines = text.split("\r\n");
    let mut request_line = lines
        .next()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad request"))?
        .split_whitespace();
    let method = request_line.next().unwrap_or_default().to_owned();
    let target = request_line.next().unwrap_or_default().to_owned();
    let version = request_line.next().unwrap_or_default();
    if !version.starts_with("HTTP/1.") || request_line.next().is_some() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "bad request",
        ));
    }
    let mut host = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "bad header",
            ));
        };
        if name.eq_ignore_ascii_case("host") && host.replace(value.trim().to_owned()).is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "duplicate host",
            ));
        }
    }
    Ok(RequestHead {
        method,
        target,
        host,
    })
}

fn request_matches(request: &RequestHead, path: &str, authority: &str) -> bool {
    if request.method != "GET"
        || !request
            .host
            .as_deref()
            .is_some_and(|host| host.eq_ignore_ascii_case(authority))
    {
        return false;
    }
    request.target.split('?').next() == Some(path)
        && request.target.starts_with('/')
        && !request.target.starts_with("//")
}

fn same_authority(left: &ParsedUrl, right: &ParsedUrl) -> bool {
    left.host.eq_ignore_ascii_case(&right.host) && left.port == right.port
}

fn valid_path(path: &str) -> bool {
    path.starts_with('/')
        && !path.starts_with("//")
        && !path.contains(['?', '#', ' '])
        && path.bytes().all(|byte| byte.is_ascii_graphic())
}

fn decode_query_component(value: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(value.len());
    let mut chars = value.bytes();
    while let Some(byte) = chars.next() {
        match byte {
            b'+' => bytes.push(b' '),
            b'%' => {
                let high = hex(chars.next()?)?;
                let low = hex(chars.next()?)?;
                bytes.push((high << 4) | low);
            }
            _ => bytes.push(byte),
        }
    }
    String::from_utf8(bytes).ok()
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn safe_error_code(error: &str) -> String {
    if error.len() <= 128
        && !error.is_empty()
        && error
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        error.to_owned()
    } else {
        "unknown_error".to_owned()
    }
}

fn page(title: &str, message: &str) -> String {
    let title = escape_html(title);
    let message = escape_html(message);
    format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width\"><title>{title}</title></head><body><main><h1>{title}</h1><p>{message}</p></main><script>history.replaceState(null, \"\", location.pathname);</script></body></html>"
    )
}

fn escape_html(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

async fn write_simple(stream: &mut TcpStream, status: u16, message: &str) {
    let body = page("Authorization", message);
    write_response(stream, status, &body).await;
}

async fn write_response(stream: &mut TcpStream, status: u16, body: &str) {
    let status_text = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        409 => "Conflict",
        _ => "Error",
    };
    let response = format!(
        "HTTP/1.1 {status} {status_text}\r\ncontent-type: text/html; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\ncache-control: no-store\r\nreferrer-policy: no-referrer\r\nx-content-type-options: nosniff\r\ncontent-security-policy: {CSP}\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    async fn request(
        port: u16,
        host: &str,
        target: &str,
        read_response: bool,
    ) -> (TcpStream, String) {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .expect("local callback listener accepts TCP");
        let wire = format!("GET {target} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
        stream
            .write_all(wire.as_bytes())
            .await
            .expect("request writes");
        if read_response {
            let mut response = String::new();
            let _ = stream.read_to_string(&mut response).await;
            (stream, response)
        } else {
            (stream, String::new())
        }
    }

    fn callback_query(state: &str) -> String {
        format!("/cb?code=code-secret&state={state}&iss=https%3A%2F%2Fissuer.test")
    }

    #[tokio::test]
    async fn wrong_path_host_and_port_return_404_with_security_headers() {
        let server = CallbackServer::bind(CallbackBind {
            port: None,
            host: CallbackHost::Loopback127,
            path: "/cb".to_owned(),
        })
        .await
        .expect("bind local callback listener");
        let cancel = server.cancellation_handle();
        let port = server.listener.local_addr().expect("bound listener").port();
        let expected = server.authority.clone();
        let accepting = tokio::spawn(server.accept_default(State::generate()));

        for (host, target) in [
            (expected.as_str(), "/wrong?code=x&state=y"),
            ("localhost:1", "/cb?code=x&state=y"),
            ("127.0.0.1:1", "/cb?code=x&state=y"),
        ] {
            let (_, response) = request(port, host, target, true).await;
            let lower = response.to_ascii_lowercase();
            assert!(lower.starts_with("http/1.1 404"), "{response}");
            assert!(lower.contains("cache-control: no-store"), "{response}");
            assert!(lower.contains("referrer-policy: no-referrer"), "{response}");
            assert!(
                lower.contains("x-content-type-options: nosniff"),
                "{response}"
            );
            assert!(lower.contains("content-security-policy:"), "{response}");
        }
        cancel.cancel();
        assert!(matches!(
            accepting.await.expect("accept task"),
            Err(CallbackError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn duplicate_matching_callback_gets_already_used_page() {
        let state = State::generate();
        let server = CallbackServer::bind(CallbackBind {
            port: None,
            host: CallbackHost::Loopback127,
            path: "/cb".to_owned(),
        })
        .await
        .expect("bind local callback listener");
        let port = server.listener.local_addr().expect("bound listener").port();
        let authority = server.authority.clone();
        let accepting = tokio::spawn(server.accept_default(state.clone()));
        let mut first = request(port, &authority, &callback_query(state.as_str()), false)
            .await
            .0;
        let callback = accepting
            .await
            .expect("accept task")
            .expect("valid callback");
        assert_eq!(callback.code.expose(), "code-secret");
        assert_eq!(callback.iss.as_deref(), Some("https://issuer.test"));

        let (_, duplicate) = request(port, &authority, &callback_query(state.as_str()), true).await;
        assert!(duplicate.to_ascii_lowercase().starts_with("http/1.1 409"));
        assert!(duplicate.contains("already used"));
        callback
            .responder
            .respond_success("Connected", "Fleet can use this server.")
            .await
            .expect("respond after commit");
        let mut response = String::new();
        let _ = first.read_to_string(&mut response).await;
        assert!(response.contains("history.replaceState"));
        assert!(
            response
                .to_ascii_lowercase()
                .contains("cache-control: no-store")
        );
    }

    #[tokio::test]
    async fn invalid_callbacks_return_400_without_consuming_the_attempt() {
        let state = State::generate();
        let server = CallbackServer::bind(CallbackBind {
            path: "/cb".into(),
            ..Default::default()
        })
        .await
        .unwrap();
        let port = server.listener.local_addr().unwrap().port();
        let authority = server.authority.clone();
        let accepting = tokio::spawn(server.accept_default(state.clone()));
        for target in [
            "/cb?error=access_denied&state=old-state",
            "/cb?code=old-code&state=old-state",
            "/cb?garbage",
            "/cb?code=x&state=%ZZ",
        ] {
            let (_, response) = tokio::time::timeout(
                Duration::from_secs(2),
                request(port, &authority, target, true),
            )
            .await
            .expect("invalid callback gets its own response");
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            assert!(
                !accepting.is_finished(),
                "invalid callback consumed the sign-in attempt"
            );
        }
        let mut stream = request(port, &authority, &callback_query(state.as_str()), false)
            .await
            .0;
        let callback = accepting
            .await
            .unwrap()
            .expect("a valid callback must still finish");
        callback
            .responder
            .respond_success("Connected", "Complete")
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"));
    }

    #[tokio::test]
    async fn wrong_or_missing_issuer_does_not_consume_the_callback_listener() {
        let state = State::generate();
        let server = CallbackServer::bind(CallbackBind {
            path: "/cb".into(),
            ..Default::default()
        })
        .await
        .unwrap();
        let port = server.listener.local_addr().unwrap().port();
        let authority = server.authority.clone();
        let accepting = tokio::spawn(server.accept_with_issuer(
            state.clone(),
            Instant::now() + DEFAULT_CALLBACK_TIMEOUT,
            Some(("https://issuer.test".into(), true)),
        ));
        for query in [
            "code=code-secret",
            "code=code-secret&iss=https%3A%2F%2Fwrong.test",
            "error=access_denied&iss=https%3A%2F%2Fwrong.test",
        ] {
            let target = format!("/cb?{query}&state={}", state.as_str());
            let (_, response) = tokio::time::timeout(
                Duration::from_secs(2),
                request(port, &authority, &target, true),
            )
            .await
            .expect("invalid issuer receives a response");
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            assert!(!accepting.is_finished());
        }
        let mut stream = request(port, &authority, &callback_query(state.as_str()), false)
            .await
            .0;
        let callback = accepting.await.unwrap().unwrap();
        callback
            .responder
            .respond_success("Connected", "Complete")
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"));
    }

    #[tokio::test]
    async fn cancelling_a_partial_callback_closes_the_connection_promptly() {
        let server = CallbackServer::bind(CallbackBind::default()).await.unwrap();
        let port = server.listener.local_addr().unwrap().port();
        let cancel = server.cancellation_handle();
        let accepting = tokio::spawn(server.accept_default(State::generate()));
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .unwrap();
        stream
            .write_all(b"GET /oauth/callback HTTP/1.1\r\n")
            .await
            .unwrap();
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), accepting)
            .await
            .expect("shutdown must interrupt a partial request")
            .unwrap();
        assert!(matches!(result, Err(CallbackError::Cancelled)));
    }

    #[tokio::test]
    async fn access_denied_maps_to_denied_after_state_check() {
        let state = State::generate();
        let server = CallbackServer::bind(CallbackBind {
            port: None,
            host: CallbackHost::Loopback127,
            path: "/cb".to_owned(),
        })
        .await
        .expect("bind local callback listener");
        let port = server.listener.local_addr().expect("bound listener").port();
        let authority = server.authority.clone();
        let accepting = tokio::spawn(server.accept_default(state.clone()));
        let _stream = request(
            port,
            &authority,
            &format!("/cb?error=access_denied&state={}", state.as_str()),
            false,
        )
        .await
        .0;
        let error = accepting
            .await
            .expect("accept task")
            .expect_err("denied callback");
        match error {
            CallbackError::Denied { error, responder } => {
                assert_eq!(error, "access_denied");
                responder
                    .respond_failure("Couldn't connect", "Sign-in was denied.")
                    .await
                    .expect("write failure page after handling denial");
            }
            other => panic!("unexpected callback error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn callback_expires_at_deadline() {
        let server = CallbackServer::bind(CallbackBind::default())
            .await
            .expect("bind local callback listener");
        let result = server
            .accept(
                State::generate(),
                Instant::now() + Duration::from_millis(10),
            )
            .await;
        assert!(matches!(result, Err(CallbackError::Expired)));
    }

    #[tokio::test]
    async fn localhost_redirect_accepts_only_its_host_header() {
        let state = State::generate();
        let server = CallbackServer::bind(CallbackBind {
            port: None,
            host: CallbackHost::Localhost,
            path: "/cb".to_owned(),
        })
        .await
        .expect("bind local callback listener");
        assert!(server.redirect_uri().starts_with("http://localhost:"));
        let port = server.listener.local_addr().expect("bound listener").port();
        let authority = server.authority.clone();
        let accepting = tokio::spawn(server.accept_default(state.clone()));
        let _stream = request(port, &authority, &callback_query(state.as_str()), false)
            .await
            .0;
        let callback = accepting
            .await
            .expect("accept task")
            .expect("localhost accepted");
        callback
            .responder
            .respond_success("Connected", "Done")
            .await
            .expect("response succeeds");

        let state = State::generate();
        let server = CallbackServer::bind(CallbackBind {
            port: None,
            host: CallbackHost::Localhost,
            path: "/cb".to_owned(),
        })
        .await
        .expect("bind local callback listener");
        let cancel = server.cancellation_handle();
        let port = server.listener.local_addr().expect("bound listener").port();
        let accepting = tokio::spawn(server.accept_default(state.clone()));
        let (_, response) = request(
            port,
            &format!("127.0.0.1:{port}"),
            &callback_query(state.as_str()),
            true,
        )
        .await;
        assert!(response.to_ascii_lowercase().starts_with("http/1.1 404"));
        cancel.cancel();
        assert!(matches!(
            accepting.await.expect("accept task"),
            Err(CallbackError::Cancelled)
        ));

        let state = State::generate();
        let server = CallbackServer::bind(CallbackBind {
            port: None,
            host: CallbackHost::Loopback127,
            path: "/cb".to_owned(),
        })
        .await
        .expect("bind local callback listener");
        let cancel = server.cancellation_handle();
        let port = server.listener.local_addr().expect("bound listener").port();
        let accepting = tokio::spawn(server.accept_default(state.clone()));
        let (_, response) = request(
            port,
            &format!("localhost:{port}"),
            &callback_query(state.as_str()),
            true,
        )
        .await;
        assert!(response.to_ascii_lowercase().starts_with("http/1.1 404"));
        cancel.cancel();
        assert!(matches!(
            accepting.await.expect("accept task"),
            Err(CallbackError::Cancelled)
        ));
    }

    #[test]
    fn paste_parser_checks_loopback_authority_path_and_decodes_fields() {
        let expected = "http://127.0.0.1:4312/cb";
        let params = parse_callback_url(
            "  http://127.0.0.1:4312/cb?code=secret%2Bvalue&state=abc&iss=https%3A%2F%2Fissuer.test&error_description=sign-in+denied  ",
            expected,
        )
        .expect("valid pasted callback URL");
        assert_eq!(
            params.code.as_ref().map(Secret::expose),
            Some("secret+value")
        );
        assert_eq!(params.state, "abc");
        assert_eq!(params.iss.as_deref(), Some("https://issuer.test"));
        assert_eq!(params.error_description.as_deref(), Some("sign-in denied"));
        assert!(parse_callback_url("http://localhost:4312/cb?code=x&state=y", expected).is_err());
        assert!(
            parse_callback_url("http://127.0.0.1:4312/other?code=x&state=y", expected).is_err()
        );
        assert!(parse_callback_url("http://127.0.0.1:4313/cb?code=x&state=y", expected).is_err());
    }
}
