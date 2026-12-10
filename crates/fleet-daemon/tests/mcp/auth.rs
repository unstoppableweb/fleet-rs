//! Lifecycle contracts for the daemon-owned MCP OAuth service.
#![expect(
    clippy::unwrap_used,
    reason = "integration fixtures should fail at the broken setup step"
)]

use crate::test_tempdir as tempfile;

use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use super::until_real;

use bytes::Bytes;
use fleet_core::mcp_servers::{
    CallbackHost, McpAuth, McpAuthState, McpCallback, McpServerConfig, McpServerName,
    McpServerSource, McpServerTransport, McpSignInResult, McpSignInStarted, SecretSlot,
    SignOutReason,
};
use fleet_daemon::bus::{BusConfig, EventBus};
use fleet_daemon::catalog_events::CatalogEvents;
use fleet_daemon::mcp_servers::McpServerService;
use fleet_daemon::mcp_servers::auth::McpAuthService;
use fleet_daemon::secrets::SecretError;
use fleet_daemon::secrets::SecretStore;
use fleet_daemon::secrets::vault::Vault;
use fleet_harness::endpoint::Secret;
use fleet_protocol::event::Epoch;
use fleet_store::{Store, StoreConfig};
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct TestVault {
    values: Mutex<HashMap<String, String>>,
    fail_token_deletes: AtomicBool,
    fail_token_puts: AtomicBool,
    remaining_failed_token_puts: AtomicUsize,
    token_put_gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    token_put_entered: AtomicBool,
    failed_put_attempts: AtomicUsize,
    failed_delete_attempts: AtomicUsize,
    unreadable_token: Mutex<Option<String>>,
}

impl fmt::Debug for TestVault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestVault").finish_non_exhaustive()
    }
}

impl TestVault {
    fn fail_token_deletes(&self, fail: bool) {
        self.fail_token_deletes.store(fail, Ordering::SeqCst);
    }

    fn block_next_token_put(&self) -> std::sync::mpsc::SyncSender<()> {
        let (release, wait) = std::sync::mpsc::sync_channel(1);
        self.token_put_entered.store(false, Ordering::SeqCst);
        *self.token_put_gate.lock() = Some(wait);
        release
    }

    fn contains(&self, id: &str) -> bool {
        self.values.lock().contains_key(id)
    }

    fn has_token_record_fields(&self, id: &str, fields: &[&str]) -> bool {
        let values = self.values.lock();
        let Some(serialized) = values.get(id) else {
            return false;
        };
        let Ok(value) = serde_json::from_str::<Value>(serialized) else {
            return false;
        };
        fields.iter().all(|field| value.get(field).is_some())
            && value.get("expires_at_ms").is_none()
            && value.get("issued_at_ms").is_none()
    }
}

impl Vault for TestVault {
    fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
        if id.starts_with("mcp-oauth/") {
            if let Some(wait) = self.token_put_gate.lock().take() {
                // Vault operations run on spawn_blocking, never a Tokio worker.
                self.token_put_entered.store(true, Ordering::SeqCst);
                wait.recv_timeout(Duration::from_secs(30)).map_err(|_| {
                    SecretError::Unavailable("test vault write gate timed out".into())
                })?;
            }
            if self.fail_token_puts.load(Ordering::SeqCst)
                || self
                    .remaining_failed_token_puts
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                        remaining.checked_sub(1)
                    })
                    .is_ok()
            {
                self.failed_put_attempts.fetch_add(1, Ordering::SeqCst);
                return Err(SecretError::Unavailable("test vault put failed".into()));
            }
        }
        self.values
            .lock()
            .insert(id.to_owned(), value.expose().to_owned());
        Ok(())
    }

    fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
        if self.unreadable_token.lock().as_deref() == Some(id) {
            return Err(SecretError::Unavailable("fixture unreadable token".into()));
        }
        Ok(self.values.lock().get(id).cloned().map(Secret::new))
    }

    fn delete(&self, id: &str) -> Result<(), SecretError> {
        if self.fail_token_deletes.load(Ordering::SeqCst) && id.starts_with("mcp-oauth/") {
            self.failed_delete_attempts.fetch_add(1, Ordering::SeqCst);
            return Err(SecretError::Unavailable("test vault delete failed".into()));
        }
        self.values.lock().remove(id);
        Ok(())
    }
}

#[derive(Default)]
struct ProviderStats {
    requests: AtomicUsize,
    registrations: AtomicUsize,
    code_exchanges: AtomicUsize,
    refreshes: AtomicUsize,
    token_connections_closed: AtomicUsize,
    revocations: AtomicUsize,
    access_generation: AtomicUsize,
    expires_in: AtomicU64,
    no_expiry: AtomicBool,
    block_first_probe: AtomicBool,
    probe_entered: tokio::sync::Notify,
    probe_release: tokio::sync::Notify,
    omit_refresh: AtomicBool,
    omit_all_refresh: AtomicBool,
    refuse_refresh: AtomicBool,
    transient_refresh: AtomicBool,
    block_refresh: AtomicBool,
    refresh_entered: tokio::sync::Notify,
    refresh_release: tokio::sync::Notify,
    access_padding: AtomicUsize,
    revoked_tokens: Mutex<Vec<String>>,
    invalid_client_exchange: AtomicBool,
    invalid_client_refresh: AtomicBool,
    refresh_grants: Mutex<Vec<String>>,
    invalid_refresh_tokens: AtomicUsize,
    revoke_status: AtomicU16,
    registration_status: AtomicU16,
    validation_failures: AtomicUsize,
    expected_redirect_uri: Mutex<Option<String>>,
    expected_challenge: Mutex<Option<String>>,
    /// Serve Slack's hosted-server discovery shape (see `handle_provider`).
    slack_shape: AtomicBool,
    /// A `scope` for the Slack-shaped challenge (Slack itself sends none).
    slack_challenge_scope: Mutex<Option<String>>,
    /// Serve the Slack-shaped PRM with no `scopes_supported`.
    slack_no_resource_scopes: AtomicBool,
    last_code_exchange: Mutex<Option<HashMap<String, String>>>,
}

struct ProviderStub {
    addr: SocketAddr,
    stats: Arc<ProviderStats>,
    task: JoinHandle<()>,
}

impl Drop for ProviderStub {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl ProviderStub {
    async fn start(expires_in: u64) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stats = Arc::new(ProviderStats::default());
        stats.expires_in.store(expires_in, Ordering::SeqCst);
        stats.revoke_status.store(200, Ordering::SeqCst);
        stats.registration_status.store(201, Ordering::SeqCst);
        let task = tokio::spawn({
            let stats = Arc::clone(&stats);
            async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let stats = Arc::clone(&stats);
                    tokio::spawn(async move { serve_provider(stream, addr, stats).await });
                }
            }
        });
        Self { addr, stats, task }
    }

    fn origin(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn resource_url(&self) -> String {
        format!("{}/mcp", self.origin())
    }

    fn requests(&self) -> usize {
        self.stats.requests.load(Ordering::SeqCst)
    }

    fn registrations(&self) -> usize {
        self.stats.registrations.load(Ordering::SeqCst)
    }

    fn refreshes(&self) -> usize {
        self.stats.refreshes.load(Ordering::SeqCst)
    }

    fn set_revoke_status(&self, status: u16) {
        self.stats.revoke_status.store(status, Ordering::SeqCst);
    }

    fn expect_redirect_uri(&self, redirect_uri: String) {
        *self.stats.expected_redirect_uri.lock() = Some(redirect_uri);
    }

    fn expect_authorization(&self, started: &McpSignInStarted) {
        let redirect_uri = query_value(&started.authorize_url, "redirect_uri");
        let expected_redirect_uri = {
            let mut expected = self.stats.expected_redirect_uri.lock();
            if expected.is_none() {
                expected.clone_from(&redirect_uri);
            }
            expected.clone()
        };
        let method = query_value(&started.authorize_url, "code_challenge_method");
        let challenge = query_value(&started.authorize_url, "code_challenge");
        if expected_redirect_uri.is_some_and(|expected| redirect_uri.as_ref() != Some(&expected))
            || method.as_deref() != Some("S256")
        {
            self.stats
                .validation_failures
                .fetch_add(1, Ordering::SeqCst);
        }
        *self.stats.expected_challenge.lock() = challenge;
    }

    fn validation_failures(&self) -> usize {
        self.stats.validation_failures.load(Ordering::SeqCst)
    }

    fn fail_registration(&self) {
        self.stats.registration_status.store(500, Ordering::SeqCst);
    }

    fn omit_expiry(&self) {
        self.stats.no_expiry.store(true, Ordering::SeqCst);
    }

    fn return_invalid_refresh_token_once(&self) {
        self.stats.invalid_refresh_tokens.store(1, Ordering::SeqCst);
    }
}

async fn serve_provider(stream: TcpStream, addr: SocketAddr, stats: Arc<ProviderStats>) {
    let token_request = Arc::new(AtomicBool::new(false));
    let service = service_fn({
        let stats = Arc::clone(&stats);
        let token_request = Arc::clone(&token_request);
        move |request: Request<Incoming>| {
            if request.uri().path() == "/token" {
                token_request.store(true, Ordering::SeqCst);
            }
            handle_provider(request, addr, Arc::clone(&stats))
        }
    });
    let _ = http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await;
    if token_request.load(Ordering::SeqCst) {
        stats
            .token_connections_closed
            .fetch_add(1, Ordering::SeqCst);
    }
}

async fn handle_provider(
    request: Request<Incoming>,
    addr: SocketAddr,
    stats: Arc<ProviderStats>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    stats.requests.fetch_add(1, Ordering::SeqCst);
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let body = request
        .into_body()
        .collect()
        .await
        .map_or_else(|_| Bytes::new(), http_body_util::Collected::to_bytes);
    let origin = format!("http://{addr}");
    if stats.slack_shape.load(Ordering::SeqCst)
        && let Some(response) = slack_discovery(&method, &path, &origin, &stats)
    {
        return Ok(response);
    }
    let response = match (method, path.as_str()) {
        (Method::POST, "/mcp") => {
            if stats.block_first_probe.swap(false, Ordering::SeqCst) {
                stats.probe_entered.notify_one();
                stats.probe_release.notified().await;
            }
            Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .header(
                header::WWW_AUTHENTICATE,
                format!(
                    "Bearer resource_metadata=\"{origin}/.well-known/oauth-protected-resource/mcp\""
                ),
            )
            .body(Full::new(Bytes::new()))
            .unwrap()
        }
        (Method::GET, "/.well-known/oauth-protected-resource/mcp") => json_response(
            200,
            &json!({
                "resource": format!("{origin}/mcp"),
                "authorization_servers": [origin],
                "scopes_supported": ["mcp.read"],
            }),
        ),
        (Method::GET, "/.well-known/oauth-authorization-server") => json_response(
            200,
            &json!({
                "issuer": origin,
                "authorization_endpoint": format!("{origin}/authorize"),
                "token_endpoint": format!("{origin}/token"),
                "registration_endpoint": format!("{origin}/register"),
                "revocation_endpoint": format!("{origin}/revoke"),
                "code_challenge_methods_supported": ["S256"],
                "authorization_response_iss_parameter_supported": true,
                "token_endpoint_auth_methods_supported": ["none", "client_secret_basic", "client_secret_post"],
                "scopes_supported": ["mcp.read"],
            }),
        ),
        (Method::POST, "/register") => {
            stats.registrations.fetch_add(1, Ordering::SeqCst);
            let status = stats.registration_status.load(Ordering::SeqCst);
            if status == 201 {
                let registered = serde_json::from_slice::<Value>(&body)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("redirect_uris")
                            .and_then(Value::as_array)
                            .and_then(|values| values.first())
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    });
                if stats
                    .expected_redirect_uri
                    .lock()
                    .as_deref()
                    .is_some_and(|expected| registered.as_deref() != Some(expected))
                {
                    stats.validation_failures.fetch_add(1, Ordering::SeqCst);
                }
                json_response(
                    201,
                    &json!({
                        "client_id": "fleet-test-public-client",
                        "token_endpoint_auth_method": "none",
                    }),
                )
            } else {
                Response::builder()
                    .status(status)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from_static(
                        br#"{"error":"private-provider-registration-detail"}"#,
                    )))
                    .unwrap()
            }
        }
        (Method::POST, "/token") => {
            let form = parse_form(&body);
            let refresh = form
                .get("grant_type")
                .is_some_and(|value| value == "refresh_token");
            if refresh {
                stats.refreshes.fetch_add(1, Ordering::SeqCst);
                if stats.block_refresh.swap(false, Ordering::SeqCst) {
                    stats.refresh_entered.notify_one();
                    stats.refresh_release.notified().await;
                }
                if stats.transient_refresh.load(Ordering::SeqCst) {
                    return Ok(json_response(
                        503,
                        &json!({"error":"temporarily_unavailable"}),
                    ));
                }
                if stats.invalid_client_refresh.load(Ordering::SeqCst) {
                    return Ok(json_response(400, &json!({"error": "invalid_client"})));
                }
                if stats.refuse_refresh.load(Ordering::SeqCst) {
                    return Ok(json_response(400, &json!({"error": "invalid_grant"})));
                }
                stats
                    .refresh_grants
                    .lock()
                    .push(form.get("refresh_token").cloned().unwrap_or_default());
                if stats
                    .invalid_refresh_tokens
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                        remaining.checked_sub(1)
                    })
                    .is_ok()
                {
                    return Ok(json_response(
                        200,
                        &json!({
                            "access_token": "private-invalid-access-token-☃",
                            "refresh_token": "private-refresh-token-invalid",
                            "token_type": "Bearer",
                        }),
                    ));
                }
            } else {
                stats.code_exchanges.fetch_add(1, Ordering::SeqCst);
                *stats.last_code_exchange.lock() = Some(form.clone());
                if stats.invalid_client_exchange.load(Ordering::SeqCst) {
                    return Ok(json_response(400, &json!({"error": "invalid_client"})));
                }
                let redirect_uri = form.get("redirect_uri");
                let expected_redirect_uri = stats.expected_redirect_uri.lock().clone();
                let verifier = form.get("code_verifier");
                let expected_challenge = stats.expected_challenge.lock().clone();
                let challenge = verifier.as_ref().map(|verifier| {
                    data_encoding::BASE64URL_NOPAD.encode(&Sha256::digest(verifier.as_bytes()))
                });
                if redirect_uri != expected_redirect_uri.as_ref() || challenge != expected_challenge
                {
                    stats.validation_failures.fetch_add(1, Ordering::SeqCst);
                }
            }
            let generation = stats.access_generation.fetch_add(1, Ordering::SeqCst) + 1;
            let mut token_response = json!({
                "access_token": format!("private-access-token-{generation}{}", "x".repeat(stats.access_padding.load(Ordering::SeqCst))),
                "refresh_token": format!("private-refresh-token-{generation}"),
                "token_type": "Bearer",
                "expires_in": stats.expires_in.load(Ordering::SeqCst),
                "scope": "mcp.read",
            });
            if stats.no_expiry.load(Ordering::SeqCst) {
                token_response.as_object_mut().unwrap().remove("expires_in");
            }
            if (refresh && stats.omit_refresh.load(Ordering::SeqCst))
                || stats.omit_all_refresh.load(Ordering::SeqCst)
            {
                token_response
                    .as_object_mut()
                    .unwrap()
                    .remove("refresh_token");
            }
            json_response(200, &token_response)
        }
        (Method::POST, "/revoke") => {
            stats.revocations.fetch_add(1, Ordering::SeqCst);
            stats
                .revoked_tokens
                .lock()
                .push(parse_form(&body).get("token").cloned().unwrap_or_default());
            Response::builder()
                .status(stats.revoke_status.load(Ordering::SeqCst))
                .body(Full::new(Bytes::new()))
                .unwrap()
        }
        _ => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::new()))
            .unwrap(),
    };
    Ok(response)
}

/// Slack's hosted MCP discovery, as fetched from `mcp.slack.com` on
/// 2026-11-15: the challenge names the root PRM, whose `resource` is the bare
/// origin while the server URL is `/mcp`; the authorization server has no
/// registration endpoint and accepts only `client_secret_post`.
fn slack_discovery(
    method: &Method,
    path: &str,
    origin: &str,
    stats: &ProviderStats,
) -> Option<Response<Full<Bytes>>> {
    Some(match (method, path) {
        (&Method::POST, "/mcp") => {
            let scope = stats
                .slack_challenge_scope
                .lock()
                .as_deref()
                .map(|scope| format!(", scope=\"{scope}\""))
                .unwrap_or_default();
            let challenge = format!(
                "Bearer resource_metadata=\"{origin}/.well-known/oauth-protected-resource\"{scope}"
            );
            Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .header(header::WWW_AUTHENTICATE, challenge)
                .body(Full::new(Bytes::new()))
                .unwrap()
        }
        (&Method::GET, "/.well-known/oauth-protected-resource") => {
            let scopes = if stats.slack_no_resource_scopes.load(Ordering::SeqCst) {
                json!([])
            } else {
                json!(["chat:write", "search:read.public"])
            };
            json_response(
                200,
                &json!({
                    "resource": origin,
                    "authorization_servers": [origin],
                    "bearer_methods_supported": ["header", "form"],
                    "scopes_supported": scopes,
                }),
            )
        }
        (&Method::GET, "/.well-known/oauth-authorization-server") => json_response(
            200,
            &json!({
                "issuer": origin,
                "authorization_endpoint": format!("{origin}/authorize"),
                "token_endpoint": format!("{origin}/token"),
                "response_types_supported": ["code"],
                "grant_types_supported": ["authorization_code", "refresh_token"],
                "token_endpoint_auth_methods_supported": ["client_secret_post"],
                "code_challenge_methods_supported": ["S256"],
                // Differs from the PRM list, so a request that used the AS
                // list as a fallback would show it.
                "scopes_supported": ["as:only", "admin:all"],
            }),
        ),
        _ => return None,
    })
}

fn json_response(status: u16, value: &Value) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(value).unwrap())))
        .unwrap()
}

struct Rig {
    temp: TempDir,
    db: Store,
    vault: Arc<TestVault>,
    service: Arc<McpServerService>,
    auth: Arc<McpAuthService>,
    selection_lock: Arc<tokio::sync::Mutex<()>>,
    shutdown: CancellationToken,
    bus: EventBus,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl Rig {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let db = Store::open(temp.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let vault = Arc::new(TestVault::default());
        let (service, auth, selection_lock, shutdown, bus) =
            services(db.clone(), Arc::clone(&vault), 1);
        auth.initialize().await.unwrap();
        Self {
            temp,
            db,
            vault,
            service,
            auth,
            selection_lock,
            shutdown,
            bus,
        }
    }

    async fn restart(&mut self) {
        // A restart must stop the old scheduler before restoring its grant.
        self.shutdown.cancel();
        let (service, auth, selection_lock, shutdown, bus) =
            services(self.db.clone(), Arc::clone(&self.vault), 2);
        auth.initialize().await.unwrap();
        self.service = service;
        self.auth = auth;
        self.selection_lock = selection_lock;
        self.shutdown = shutdown;
        self.bus = bus;
    }

    async fn put_oauth(&self, provider: &ProviderStub, name: &str, port: u16) {
        self.service
            .put(oauth_config(provider, name, port), None)
            .await
            .unwrap();
    }
}

fn services<V: Vault + 'static>(
    db: Store,
    vault: Arc<V>,
    epoch: u64,
) -> (
    Arc<McpServerService>,
    Arc<McpAuthService>,
    Arc<tokio::sync::Mutex<()>>,
    CancellationToken,
    EventBus,
) {
    let bus = EventBus::new(Epoch(epoch), BusConfig::default());
    let catalogs = CatalogEvents::new(bus.clone(), Duration::ZERO, Duration::ZERO);
    let vault: Arc<dyn Vault> = vault;
    let selection_lock = Arc::new(tokio::sync::Mutex::new(()));
    let service = Arc::new(McpServerService::new_with_selection(
        db,
        vault,
        catalogs,
        Arc::new(SecretStore::new()),
        Arc::clone(&selection_lock),
    ));
    let shutdown = CancellationToken::new();
    let auth = McpAuthService::new(Arc::downgrade(&service), shutdown.clone());
    (service, auth, selection_lock, shutdown, bus)
}

fn oauth_config(provider: &ProviderStub, name: &str, port: u16) -> McpServerConfig {
    McpServerConfig {
        name: McpServerName::new(name).unwrap(),
        description: None,
        transport: McpServerTransport::Http {
            url: provider.resource_url(),
            headers: Vec::new(),
        },
        auth: McpAuth::OAuth {
            scopes: vec!["mcp.read".into()],
            client_id: None,
            client_secret: SecretSlot::Unset,
            callback: Some(McpCallback {
                host: CallbackHost::Localhost,
                port,
                path: "/oauth/callback".into(),
            }),
        },
        source: McpServerSource::User,
    }
}

async fn start_oauth(
    auth: &Arc<McpAuthService>,
    provider: &ProviderStub,
    name: &str,
    port: u16,
) -> McpSignInStarted {
    let redirect_uri = format!("http://localhost:{port}/oauth/callback");
    provider.expect_redirect_uri(redirect_uri);
    let started = auth.start(McpServerName::new(name).unwrap()).await.unwrap();
    provider.expect_authorization(&started);
    started
}

async fn start_oauth_ephemeral(
    auth: &Arc<McpAuthService>,
    provider: &ProviderStub,
    name: &str,
) -> McpSignInStarted {
    *provider.stats.expected_redirect_uri.lock() = None;
    let started = auth.start(McpServerName::new(name).unwrap()).await.unwrap();
    provider.expect_authorization(&started);
    started
}

async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

fn query_value(url: &str, key: &str) -> Option<String> {
    let query = url.split_once('?')?.1;
    query.split('&').find_map(|part| {
        let (name, value) = part.split_once('=')?;
        (decode_component(name).as_deref() == Some(key)).then(|| decode_component(value))?
    })
}

fn decode_component(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let high = hex(bytes[index + 1])?;
                let low = hex(bytes[index + 2])?;
                decoded.push((high << 4) | low);
                index += 3;
            }
            b'%' => return None,
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).ok()
}

fn parse_form(bytes: &[u8]) -> HashMap<String, String> {
    std::str::from_utf8(bytes)
        .unwrap_or_default()
        .split('&')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            Some((decode_component(key)?, decode_component(value)?))
        })
        .collect()
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn encode_component(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn pasted_callback(started: &McpSignInStarted, issuer: &str) -> String {
    let state = query_value(&started.authorize_url, "state").unwrap();
    format!(
        "{}?code=authorization-code&state={}&iss={}",
        started.redirect_uri,
        encode_component(&state),
        encode_component(issuer),
    )
}

async fn send_loopback_callback(
    started: &McpSignInStarted,
    issuer: &str,
    host_header: &str,
) -> Option<Vec<u8>> {
    let authority_path = started.redirect_uri.strip_prefix("http://")?;
    let (authority, path) = authority_path.split_once('/')?;
    let port = authority.rsplit_once(':')?.1.parse::<u16>().ok()?;
    let target = format!(
        "/{path}?code=authorization-code&state={}&iss={}",
        encode_component(&query_value(&started.authorize_url, "state")?),
        encode_component(issuer),
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.ok()?;
    let request =
        format!("GET {target} HTTP/1.1\r\nHost: {host_header}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.ok()?;
    Some(response)
}

async fn sign_in_by_paste(
    auth: &Arc<McpAuthService>,
    started: &McpSignInStarted,
    issuer: &str,
) -> McpSignInResult {
    auth.finish(started.attempt, pasted_callback(started, issuer))
        .await
        .unwrap()
}

async fn wait_for_refresh_count(provider: &ProviderStub, expected: usize) {
    until_real(
        &format!("at least {expected} OAuth refresh requests"),
        async || provider.refreshes() >= expected,
    )
    .await;
}

async fn wait_for_auth_state(
    service: &McpServerService,
    name: &McpServerName,
    mut matches_state: impl FnMut(&McpAuthState) -> bool,
) {
    until_real(&format!("MCP auth state for {name}"), async || {
        let entry = service.get(name).await.unwrap();
        matches_state(&entry.auth_state)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pasted_callback_is_repeatable_and_restart_restores_without_network() {
    let provider = ProviderStub::start(3600).await;
    let mut rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "paste", port).await;

    let started = start_oauth(&rig.auth, &provider, "paste", port).await;
    assert_eq!(
        started.redirect_uri,
        format!("http://localhost:{port}/oauth/callback")
    );
    let result = sign_in_by_paste(&rig.auth, &started, &provider.origin()).await;
    assert!(matches!(result, McpSignInResult::SignedIn { .. }));
    assert_eq!(provider.validation_failures(), 0);
    assert!(rig.vault.has_token_record_fields(
        "mcp-oauth/paste",
        &["sign_in_id", "expires_at", "issued_at"]
    ));
    assert_eq!(rig.auth.wait(started.attempt).await.unwrap(), result);
    assert_eq!(
        rig.auth
            .finish(started.attempt, "not a callback URL".into())
            .await
            .unwrap(),
        result
    );

    for public in [
        serde_json::to_string(&result).unwrap(),
        format!("{result:?}"),
        serde_json::to_string(
            &rig.service
                .get(&McpServerName::new("paste").unwrap())
                .await
                .unwrap(),
        )
        .unwrap(),
    ] {
        assert!(!public.contains("private-access-token"));
        assert!(!public.contains("private-refresh-token"));
    }

    let requests_before_restart = provider.requests();
    rig.restart().await;
    assert_eq!(provider.requests(), requests_before_restart);
    assert!(matches!(
        rig.service
            .get(&McpServerName::new("paste").unwrap())
            .await
            .unwrap()
            .auth_state,
        McpAuthState::SignedIn { .. }
    ));

    let signed_out = rig
        .auth
        .sign_out(McpServerName::new("paste").unwrap())
        .await
        .unwrap();
    assert!(signed_out.revoked);
    assert_eq!(provider.stats.revocations.load(Ordering::SeqCst), 1);

    let started = start_oauth(&rig.auth, &provider, "paste", port).await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    provider.set_revoke_status(503);
    assert!(
        !rig.auth
            .sign_out(McpServerName::new("paste").unwrap())
            .await
            .unwrap()
            .revoked
    );
    assert_eq!(provider.registrations(), 1);
    assert_eq!(provider.validation_failures(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_localhost_listener_rebinds_after_cancel_and_registration_is_reused() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "fixed", port).await;

    let first = start_oauth(&rig.auth, &provider, "fixed", port).await;
    rig.auth.cancel(first.attempt).await.unwrap();
    assert_eq!(
        rig.auth.wait(first.attempt).await.unwrap(),
        McpSignInResult::Cancelled
    );
    assert_eq!(
        rig.auth.wait(first.attempt).await.unwrap(),
        McpSignInResult::Cancelled
    );

    let second = start_oauth(&rig.auth, &provider, "fixed", port).await;
    assert_eq!(second.redirect_uri, first.redirect_uri);
    assert_eq!(provider.registrations(), 1);
    let third = start_oauth(&rig.auth, &provider, "fixed", port).await;
    assert_eq!(
        rig.auth.wait(second.attempt).await.unwrap(),
        McpSignInResult::Replaced
    );
    rig.auth.cancel(third.attempt).await.unwrap();
}

/// Regression: an MCP config imported from Canopy for
/// Slack (pre-registered client id, fixed `localhost` callback port, no
/// scopes) failed discovery because Slack's PRM names its origin, not `/mcp`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn imported_slack_shape_signs_in_with_its_client_id_fixed_port_and_origin_resource() {
    let provider = ProviderStub::start(3600).await;
    provider.stats.slack_shape.store(true, Ordering::SeqCst);
    let mut rig = Rig::new().await;
    let port = free_port().await;
    let mut config = oauth_config(&provider, "slack", port);
    config.auth = McpAuth::OAuth {
        scopes: Vec::new(),
        client_id: Some("pre-registered-slack-client".into()),
        client_secret: SecretSlot::Unset,
        callback: Some(McpCallback {
            host: CallbackHost::Localhost,
            port,
            path: "/callback".into(),
        }),
    };
    config.source = McpServerSource::Import {
        tool: "canopy".into(),
        item: "mcp:slack".into(),
    };
    rig.service.put(config, None).await.unwrap();

    let redirect_uri = format!("http://localhost:{port}/callback");
    provider.expect_redirect_uri(redirect_uri.clone());
    let started = rig
        .auth
        .start(McpServerName::new("slack").unwrap())
        .await
        .unwrap();
    provider.expect_authorization(&started);
    assert_eq!(started.redirect_uri, redirect_uri);
    // Sent verbatim, as Slack publishes it: no `/` after the origin.
    let resource = provider.origin();
    let authorize = |key| query_value(&started.authorize_url, key);
    assert_eq!(
        authorize("client_id").as_deref(),
        Some("pre-registered-slack-client")
    );
    assert_eq!(authorize("redirect_uri"), Some(redirect_uri));
    assert_eq!(authorize("resource"), Some(resource.clone()));
    assert_eq!(
        authorize("scope").as_deref(),
        Some("chat:write search:read.public")
    );

    let result = sign_in_by_paste(&rig.auth, &started, &provider.origin()).await;
    assert!(
        matches!(result, McpSignInResult::SignedIn { .. }),
        "{result:?}"
    );
    assert_eq!(provider.registrations(), 0);
    assert_eq!(provider.validation_failures(), 0);
    let exchange = provider.stats.last_code_exchange.lock().clone().unwrap();
    assert_eq!(exchange.get("resource"), Some(&resource));
    assert_eq!(
        exchange.get("client_id").map(String::as_str),
        Some("pre-registered-slack-client")
    );
    assert!(!exchange.contains_key("client_secret"));

    // The stored discovery (origin resource) restores without network.
    let requests_before_restart = provider.requests();
    rig.restart().await;
    assert_eq!(provider.requests(), requests_before_restart);
    let name = McpServerName::new("slack").unwrap();
    assert!(
        rig.service
            .get(&name)
            .await
            .unwrap()
            .auth_state
            .is_signed_in()
    );

    // Scope order (MCP authorization spec): configured, else the challenge's
    // `scope`, else the PRM's `scopes_supported`, else no `scope` at all. The
    // authorization server's `scopes_supported` is never a fallback.
    let started_scope = async |rig: &Rig| {
        let started = rig.auth.start(name.clone()).await.unwrap();
        let scope = query_value(&started.authorize_url, "scope");
        rig.auth.cancel(started.attempt).await.unwrap();
        scope
    };
    *provider.stats.slack_challenge_scope.lock() = Some("files:read".into());
    assert_eq!(started_scope(&rig).await.as_deref(), Some("files:read"));
    *provider.stats.slack_challenge_scope.lock() = None;
    provider
        .stats
        .slack_no_resource_scopes
        .store(true, Ordering::SeqCst);
    assert_eq!(started_scope(&rig).await, None);
    *provider.stats.slack_challenge_scope.lock() = Some("files:read".into());
    let mut configured = rig.service.get(&name).await.unwrap();
    if let McpAuth::OAuth { scopes, .. } = &mut configured.config.auth {
        *scopes = vec!["chat:write".into()];
    }
    rig.service
        .put(configured.config, Some(configured.revision))
        .await
        .unwrap();
    assert_eq!(started_scope(&rig).await.as_deref(), Some("chat:write"));
}

/// A sign-in that fails before the browser names the discovery step, with
/// no URL, body or token in the message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discovery_errors_name_the_server_url_and_initialize_probe_steps() {
    let provider = ProviderStub::start(3600).await;
    provider.stats.slack_shape.store(true, Ordering::SeqCst);
    let rig = Rig::new().await;
    let closed = free_port().await;
    let cases = [
        (
            "public-http",
            "http://fleet-test.invalid/mcp".to_owned(),
            "discovery failed: server URL: OAuth URL was rejected by the address policy",
        ),
        (
            "closed-port",
            format!("http://127.0.0.1:{closed}/mcp"),
            "discovery failed: initialize probe: OAuth network request failed",
        ),
        (
            "bad-challenge-scope",
            provider.resource_url(),
            "discovery failed: initialize probe: advertised OAuth scopes are invalid",
        ),
    ];
    *provider.stats.slack_challenge_scope.lock() = Some("a  b".into());
    for (name, url, expected) in cases {
        let mut config = oauth_config(&provider, name, free_port().await);
        config.transport = McpServerTransport::Http {
            url,
            headers: Vec::new(),
        };
        rig.service.put(config, None).await.unwrap();
        let error = rig
            .auth
            .start(McpServerName::new(name).unwrap())
            .await
            .expect_err(name);
        assert_eq!(error.message, expected, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn target_change_finishes_the_old_attempt_and_remove_watermark_denies_stale_file() {
    let provider = ProviderStub::start(3600).await;
    let mut rig = Rig::new().await;
    let port = free_port().await;
    let original_config = oauth_config(&provider, "changed", port);
    rig.service
        .put(original_config.clone(), None)
        .await
        .unwrap();

    let started = start_oauth(&rig.auth, &provider, "changed", port).await;
    let mut changed_config = oauth_config(&provider, "changed", port);
    changed_config.transport = McpServerTransport::Http {
        url: format!("{}/new-target", provider.origin()),
        headers: Vec::new(),
    };
    let entry = rig
        .service
        .get(&McpServerName::new("changed").unwrap())
        .await
        .unwrap();
    rig.service
        .put(changed_config, Some(entry.revision))
        .await
        .unwrap();
    assert_eq!(
        rig.auth.wait(started.attempt).await.unwrap(),
        McpSignInResult::ServerChanged
    );
    assert!(!rig.vault.contains("mcp-oauth/changed"));
    if let Some(response) =
        send_loopback_callback(&started, &provider.origin(), &format!("localhost:{port}")).await
    {
        assert!(!String::from_utf8_lossy(&response).contains("Connected"));
    }

    let changed_entry = rig
        .service
        .get(&McpServerName::new("changed").unwrap())
        .await
        .unwrap();
    rig.service
        .put(original_config.clone(), Some(changed_entry.revision))
        .await
        .unwrap();
    let started = start_oauth(&rig.auth, &provider, "changed", port).await;
    let result = sign_in_by_paste(&rig.auth, &started, &provider.origin()).await;
    assert!(matches!(result, McpSignInResult::SignedIn { .. }));
    assert_eq!(provider.validation_failures(), 0);
    rig.vault.fail_token_deletes(true);
    assert!(
        rig.service
            .remove(McpServerName::new("changed").unwrap())
            .await
            .is_err()
    );
    assert!(rig.vault.contains("mcp-oauth/changed"));
    rig.service.put(original_config, None).await.unwrap();

    let requests_before_restart = provider.requests();
    rig.restart().await;
    assert_eq!(provider.requests(), requests_before_restart);
    assert_eq!(
        rig.service
            .get(&McpServerName::new("changed").unwrap())
            .await
            .unwrap()
            .auth_state,
        McpAuthState::SignedOut {
            reason: Some(SignOutReason::ServerChanged)
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_localhost_callback_rejects_wrong_host_and_shows_success_after_commit() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "loopback", port).await;

    let started = start_oauth(&rig.auth, &provider, "loopback", port).await;
    let rejected =
        send_loopback_callback(&started, &provider.origin(), &format!("127.0.0.1:{port}"))
            .await
            .unwrap();
    assert!(String::from_utf8_lossy(&rejected).starts_with("HTTP/1.1 404"));

    let accepted =
        send_loopback_callback(&started, &provider.origin(), &format!("localhost:{port}"))
            .await
            .unwrap();
    let page = String::from_utf8_lossy(&accepted);
    assert!(page.starts_with("HTTP/1.1 200"));
    assert!(page.contains("Connected"));
    assert!(matches!(
        rig.auth.wait(started.attempt).await.unwrap(),
        McpSignInResult::SignedIn { .. }
    ));
    assert_eq!(provider.validation_failures(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registration_failure_does_not_echo_provider_body() {
    let provider = ProviderStub::start(3600).await;
    provider.fail_registration();
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "registration-error", port).await;
    provider.expect_redirect_uri(format!("http://localhost:{port}/oauth/callback"));

    let error = rig
        .auth
        .start(McpServerName::new("registration-error").unwrap())
        .await
        .unwrap_err();
    assert!(!format!("{error:?}").contains("private-provider-registration-detail"));
    assert_eq!(
        rig.service
            .get(&McpServerName::new("registration-error").unwrap())
            .await
            .unwrap()
            .auth_state,
        McpAuthState::SignedOut { reason: None }
    );
}

// Keep the virtual clock fixed while the OS socket and store threads make progress.
struct FrozenClock(JoinHandle<()>);
impl FrozenClock {
    fn pause() -> Self {
        tokio::time::pause();
        Self(tokio::spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        }))
    }
}
impl Drop for FrozenClock {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn timer_tick(after: Duration) {
    tokio::time::advance(after).await;
    tokio::time::advance(Duration::from_millis(1)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn expired_attempt_completes_once_and_remains_repeatable() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "expires", port).await;

    let started = start_oauth(&rig.auth, &provider, "expires", port).await;
    let _clock = FrozenClock::pause();
    timer_tick(Duration::from_mins(10)).await;
    assert_eq!(
        rig.auth.wait(started.attempt).await.unwrap(),
        McpSignInResult::Expired
    );
    assert_eq!(
        rig.auth.wait(started.attempt).await.unwrap(),
        McpSignInResult::Expired
    );
}

#[tokio::test(flavor = "current_thread")]
async fn nonexpiring_tokens_retry_transient_refresh_with_backoff_and_minimum_spacing() {
    let provider = ProviderStub::start(3600).await;
    provider.omit_expiry();
    provider.return_invalid_refresh_token_once();
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "nonexpiring", port).await;
    let started = start_oauth(&rig.auth, &provider, "nonexpiring", port).await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    provider.stats.omit_refresh.store(true, Ordering::SeqCst);
    let _clock = FrozenClock::pause();
    timer_tick(Duration::from_hours(1)).await;
    assert_eq!(
        provider.refreshes(),
        0,
        "a token without expiry must wait for a rejection"
    );
    let name = McpServerName::new("nonexpiring").unwrap();
    let source = rig.auth.credential(
        &name,
        &provider.resource_url(),
        rig.auth.sign_in_id(&name).unwrap(),
    );
    let initial = source.current().await.unwrap();
    let rejected = rig.auth.rejection_handler(&name);
    rejected(401, initial.1);
    timer_tick(Duration::ZERO).await;
    wait_for_refresh_count(&provider, 1).await;
    wait_for_auth_state(&rig.service, &name, |state| {
        matches!(state, McpAuthState::RefreshFailing { .. })
    })
    .await;
    tokio::time::advance(Duration::from_secs(29)).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(provider.refreshes(), 1);
    timer_tick(Duration::from_secs(1)).await;
    wait_for_refresh_count(&provider, 2).await;
    wait_for_auth_state(&rig.service, &name, |state| {
        matches!(state, McpAuthState::SignedIn { .. })
    })
    .await;
    let refreshed = source.current().await.unwrap();
    assert_ne!(refreshed.1, initial.1);
    rejected(401, refreshed.1);
    rejected(403, refreshed.1);
    tokio::time::advance(Duration::from_secs(9)).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        provider.refreshes(),
        2,
        "refreshes must be at least ten seconds apart"
    );
    timer_tick(Duration::from_secs(1)).await;
    wait_for_refresh_count(&provider, 3).await;
    wait_for_auth_state(&rig.service, &name, |state| {
        matches!(state, McpAuthState::SignedIn { .. })
    })
    .await;
    assert_eq!(
        provider.refreshes(),
        3,
        "401/403 for one generation must share one refresh"
    );
    assert!(
        provider
            .stats
            .refresh_grants
            .lock()
            .iter()
            .all(|grant| grant == "private-refresh-token-1"),
        "an omitted refresh token must retain the prior grant"
    );
    assert_eq!(provider.validation_failures(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn finite_token_refreshes_at_eighty_percent_of_provider_lifetime() {
    let provider = ProviderStub::start(60).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "finite", port).await;
    let started = start_oauth(&rig.auth, &provider, "finite", port).await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("finite").unwrap();
    let source = rig.auth.credential(
        &name,
        &provider.resource_url(),
        rig.auth.sign_in_id(&name).unwrap(),
    );
    let initial = source.current().await.unwrap();
    let _clock = FrozenClock::pause();
    tokio::time::advance(Duration::from_secs(47)).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(provider.refreshes(), 0);
    timer_tick(Duration::from_secs(1)).await;
    wait_for_refresh_count(&provider, 1).await;
    until_real("refreshed MCP credential installed", async || {
        source
            .current()
            .await
            .is_some_and(|current| current.1 != initial.1)
    })
    .await;
    assert_ne!(source.current().await.unwrap().1, initial.1);
    tokio::time::advance(Duration::from_secs(47)).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(provider.refreshes(), 1);
    timer_tick(Duration::from_secs(1)).await;
    wait_for_refresh_count(&provider, 2).await;
    assert_eq!(provider.validation_failures(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_after_durable_commit_does_not_replace_success() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let name = McpServerName::new("commit-race").unwrap();
    rig.service
        .put(oauth_config(&provider, "commit-race", 0), None)
        .await
        .unwrap();

    let started = start_oauth_ephemeral(&rig.auth, &provider, "commit-race").await;
    let callback = pasted_callback(&started, &provider.origin());
    let selection_guard = rig.selection_lock.lock().await;
    let auth = Arc::clone(&rig.auth);
    let attempt = started.attempt;
    let finish = tokio::spawn(async move { auth.finish(attempt, callback).await.unwrap() });
    // The sign-in id is the attempt's id; the route is opened before it commits.
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    until_real("MCP credential available", async || {
        source.current().await.is_some()
    })
    .await;
    assert!(source.current().await.is_some());

    let replacement = start_oauth_ephemeral(&rig.auth, &provider, "commit-race").await;
    rig.auth.cancel(started.attempt).await.unwrap();
    drop(selection_guard);

    let result = finish.await.unwrap();
    assert!(matches!(result, McpSignInResult::SignedIn { .. }));
    assert_eq!(rig.auth.wait(started.attempt).await.unwrap(), result);
    rig.auth.cancel(replacement.attempt).await.unwrap();
    assert_eq!(
        rig.auth.wait(replacement.attempt).await.unwrap(),
        McpSignInResult::Cancelled
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_after_durable_sign_in_commit_preserves_success() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "shutdown-sign-in", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "shutdown-sign-in").await;
    let selection_guard = rig.selection_lock.lock().await;
    let finish = tokio::spawn({
        let auth = Arc::clone(&rig.auth);
        let callback = pasted_callback(&started, &provider.origin());
        async move { auth.finish(started.attempt, callback).await.unwrap() }
    });
    let name = McpServerName::new("shutdown-sign-in").unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    until_real("durably installed sign-in before shutdown", async || {
        source.current().await.is_some()
    })
    .await;
    assert!(rig.vault.contains("mcp-oauth/shutdown-sign-in"));
    rig.auth.shutdown().await;
    // Notification is deliberately blocked. Shutdown can leave success pending,
    // but must never settle this already committed attempt as Cancelled.
    if let Ok(result) =
        tokio::time::timeout(Duration::from_millis(50), rig.auth.wait(started.attempt)).await
    {
        assert!(
            matches!(result.unwrap(), McpSignInResult::SignedIn { .. }),
            "shutdown cancelled a durably committed sign-in"
        );
    }
    drop(selection_guard);
    let result = rig.auth.wait(started.attempt).await.unwrap();
    assert!(
        matches!(result, McpSignInResult::SignedIn { .. }),
        "shutdown replaced committed sign-in success: {result:?}"
    );
    assert_eq!(finish.await.unwrap(), result);
    assert!(source.current().await.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacement_during_discovery_releases_the_fixed_callback_port() {
    let provider = ProviderStub::start(3600).await;
    provider
        .stats
        .block_first_probe
        .store(true, Ordering::SeqCst);
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "slow-setup", port).await;
    provider.expect_redirect_uri(format!("http://localhost:{port}/oauth/callback"));
    let first_auth = Arc::clone(&rig.auth);
    let first = tokio::spawn(async move {
        first_auth
            .start(McpServerName::new("slow-setup").unwrap())
            .await
    });
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.stats.probe_entered.notified(),
    )
    .await
    .unwrap();
    let second = tokio::time::timeout(
        Duration::from_secs(5),
        rig.auth.start(McpServerName::new("slow-setup").unwrap()),
    )
    .await
    .unwrap()
    .unwrap();
    let old_error = first.await.unwrap().unwrap_err();
    assert!(old_error.message.contains("replaced"));
    assert_eq!(
        second.redirect_uri,
        format!("http://localhost:{port}/oauth/callback")
    );
    assert!(!rig.vault.contains("mcp-oauth/slow-setup"));
    provider.stats.probe_release.notify_waiters();
    rig.auth.cancel(second.attempt).await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn forbidden_without_refresh_token_keeps_the_grant() {
    let provider = ProviderStub::start(3600).await;
    provider
        .stats
        .omit_all_refresh
        .store(true, Ordering::SeqCst);
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "forbidden", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "forbidden").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("forbidden").unwrap();
    let source = rig.auth.credential(
        &name,
        &provider.resource_url(),
        rig.auth.sign_in_id(&name).unwrap(),
    );
    let generation = source.current().await.unwrap().1;
    let _clock = FrozenClock::pause();
    rig.auth.rejection_handler(&name)(403, generation);
    timer_tick(Duration::from_secs(11)).await;
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
    assert!(
        source.current().await.is_some(),
        "403 must not revoke a valid grant"
    );
    assert!(rig.vault.contains("mcp-oauth/forbidden"));
    assert!(
        rig.service
            .get(&name)
            .await
            .unwrap()
            .auth_state
            .is_signed_in()
    );
    assert_eq!(provider.refreshes(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn restart_past_access_expiry_keeps_refresh_grant_and_defers_network() {
    let provider = ProviderStub::start(60).await;
    let mut rig = Rig::new().await;
    rig.put_oauth(&provider, "downtime", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "downtime").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    // Model downtime using the persisted wall-clock timestamps, with no sleep.
    {
        let mut values = rig.vault.values.lock();
        let record = values.get_mut("mcp-oauth/downtime").unwrap();
        let mut json: Value = serde_json::from_str(record).unwrap();
        json["issued_at"] = json!(1_000);
        json["expires_at"] = json!(61_000);
        *record = json.to_string();
    }
    let _clock = FrozenClock::pause();
    let before = provider.requests();
    rig.restart().await;
    assert_eq!(provider.requests(), before, "boot must remain network-free");
    assert!(
        rig.vault.contains("mcp-oauth/downtime"),
        "boot discarded the refresh grant"
    );
    let name = McpServerName::new("downtime").unwrap();
    let source = rig.auth.credential(
        &name,
        &provider.resource_url(),
        rig.auth.sign_in_id(&name).unwrap(),
    );
    assert!(
        source.current().await.is_none(),
        "expired bearer must never be served"
    );
    timer_tick(Duration::from_secs(9)).await;
    assert_eq!(provider.refreshes(), 0);
    provider.return_invalid_refresh_token_once();
    timer_tick(Duration::from_secs(1)).await;
    wait_for_refresh_count(&provider, 1).await;
    wait_for_auth_state(&rig.service, &name, |s| {
        matches!(s, McpAuthState::RefreshFailing { .. })
    })
    .await;
    assert!(
        rig.vault.contains("mcp-oauth/downtime"),
        "a transient refusal must keep the restored refresh grant"
    );
    assert!(source.current().await.is_none());
    timer_tick(Duration::from_secs(30)).await;
    wait_for_refresh_count(&provider, 2).await;
    until_real("MCP credential available", async || {
        source.current().await.is_some()
    })
    .await;
    assert!(source.current().await.is_some());
    provider.stats.refuse_refresh.store(true, Ordering::SeqCst);
    let generation = source.current().await.unwrap().1;
    rig.auth.rejection_handler(&name)(401, generation);
    timer_tick(Duration::from_secs(10)).await;
    wait_for_auth_state(&rig.service, &name, |s| {
        matches!(
            s,
            McpAuthState::SignedOut {
                reason: Some(SignOutReason::RefreshRefused)
            }
        )
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn rotated_grant_survives_failed_vault_put_and_retries_persistence() {
    let provider = ProviderStub::start(60).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "storage", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "storage").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("storage").unwrap();
    let source = rig.auth.credential(
        &name,
        &provider.resource_url(),
        rig.auth.sign_in_id(&name).unwrap(),
    );
    let generation = source.current().await.unwrap().1;
    rig.vault.fail_token_puts.store(true, Ordering::SeqCst);
    let _clock = FrozenClock::pause();
    timer_tick(Duration::from_secs(48)).await;
    wait_for_refresh_count(&provider, 1).await;
    wait_for_auth_state(&rig.service, &name, |s| {
        matches!(s, McpAuthState::RefreshFailing { .. })
    })
    .await;
    assert_ne!(
        source.current().await.unwrap().1,
        generation,
        "rotated grant must be installed even if persistence fails"
    );
    rig.vault.fail_token_puts.store(false, Ordering::SeqCst);
    timer_tick(Duration::from_secs(30)).await;
    wait_for_auth_state(&rig.service, &name, |s| {
        matches!(s, McpAuthState::SignedIn { .. })
    })
    .await;
    assert_eq!(
        provider.refreshes(),
        1,
        "persistence retry must not rotate again"
    );
    let stored: Value =
        serde_json::from_str(rig.vault.values.lock().get("mcp-oauth/storage").unwrap()).unwrap();
    assert_eq!(stored["access"], "private-access-token-2");
    timer_tick(Duration::from_secs(18)).await;
    wait_for_refresh_count(&provider, 2).await;
}

#[tokio::test(flavor = "current_thread")]
async fn persistent_vault_failure_is_bounded_and_expiry_is_not_lost() {
    for no_expiry in [false, true] {
        let provider = ProviderStub::start(60).await;
        provider.stats.no_expiry.store(no_expiry, Ordering::SeqCst);
        let rig = Rig::new().await;
        rig.put_oauth(&provider, "storage-expiry", 0).await;
        let started = start_oauth_ephemeral(&rig.auth, &provider, "storage-expiry").await;
        assert!(matches!(
            sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
            McpSignInResult::SignedIn { .. }
        ));
        let name = McpServerName::new("storage-expiry").unwrap();
        let source = rig.auth.credential(
            &name,
            &provider.resource_url(),
            rig.auth.sign_in_id(&name).unwrap(),
        );
        rig.vault.fail_token_puts.store(true, Ordering::SeqCst);
        let _clock = FrozenClock::pause();
        if no_expiry {
            rig.auth.rejection_handler(&name)(401, source.current().await.unwrap().1);
            timer_tick(Duration::ZERO).await;
        } else {
            timer_tick(Duration::from_secs(48)).await;
        }
        wait_for_auth_state(&rig.service, &name, |s| {
            matches!(s, McpAuthState::RefreshFailing { .. })
        })
        .await;
        timer_tick(Duration::from_secs(30)).await;
        // Wait for the second write before advancing to expiry / the last retry.
        until_real("second failed vault write", async || {
            rig.vault.failed_put_attempts.load(Ordering::SeqCst) >= 2
        })
        .await;
        assert_eq!(rig.vault.failed_put_attempts.load(Ordering::SeqCst), 2);
        // Cancelling an already committed attempt is a no-op, but takes the
        // server mutex: this waits for the blocking write reply and retry
        // rescheduling before the virtual clock advances again.
        rig.auth.cancel(started.attempt).await.unwrap();
        timer_tick(Duration::from_secs(30)).await;
        wait_for_auth_state(&rig.service, &name, |s| {
            matches!(s, McpAuthState::SignedOut { .. })
        })
        .await;
        assert!(source.current().await.is_none());
        until_real("expired MCP grant removed from vault", async || {
            !rig.vault.contains("mcp-oauth/storage-expiry")
        })
        .await;
        assert!(!rig.vault.contains("mcp-oauth/storage-expiry"));
        assert_eq!(
            provider.refreshes(),
            1,
            "persistence failure must not spend another refresh grant"
        );
        assert_eq!(
            rig.vault.failed_put_attempts.load(Ordering::SeqCst),
            if no_expiry { 3 } else { 2 }
        );
        tokio::time::resume();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_refresh_refusal_stops_serving_even_when_vault_delete_fails() {
    let provider = ProviderStub::start(3600).await;
    let mut rig = Rig::new().await;
    rig.put_oauth(&provider, "refused-delete", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "refused-delete").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("refused-delete").unwrap();
    let source = rig.auth.credential(
        &name,
        &provider.resource_url(),
        rig.auth.sign_in_id(&name).unwrap(),
    );
    let generation = source.current().await.unwrap().1;
    rig.vault.fail_token_deletes(true);
    provider.stats.refuse_refresh.store(true, Ordering::SeqCst);
    let _clock = FrozenClock::pause();
    rig.auth.rejection_handler(&name)(401, generation);
    timer_tick(Duration::ZERO).await;
    wait_for_refresh_count(&provider, 1).await;
    until_real("failed vault delete attempted", async || {
        rig.vault.failed_delete_attempts.load(Ordering::SeqCst) > 0
    })
    .await;
    assert_eq!(
        rig.vault.failed_delete_attempts.load(Ordering::SeqCst),
        1,
        "the refusal must attempt the injected failing vault delete"
    );
    assert!(
        source.current().await.is_none(),
        "invalid_grant must stop serving the credential despite a failed vault delete"
    );
    assert_eq!(
        rig.service.get(&name).await.unwrap().auth_state,
        McpAuthState::SignedOut {
            reason: Some(SignOutReason::RefreshRefused)
        }
    );
    let specs = rig
        .service
        .specs_for(&[name.as_str().into()])
        .await
        .unwrap();
    assert_eq!(specs.specs, Vec::new());
    assert!(
        specs.auth_sign_in_ids.is_none(),
        "the removed grant must no longer contribute a sign-in identity"
    );
    assert!(
        rig.vault.contains("mcp-oauth/refused-delete"),
        "the failure fixture must leave the stored copy in place"
    );
    rig.restart().await;
    let restored = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    assert!(
        restored.current().await.is_none(),
        "rejected grant returned after restart when its vault delete failed"
    );
    assert_eq!(
        rig.service.get(&name).await.unwrap().auth_state,
        McpAuthState::SignedOut {
            reason: Some(SignOutReason::RefreshRefused)
        }
    );
}

// Both durable stores fail initially in the maintenance case; when the vault
// recovers, cleanup must not depend on recovery of the database writer.
#[tokio::test(flavor = "current_thread")]
async fn failed_denial_write_still_deletes_refused_grant_before_restart() {
    refused_grant_with_failed_denial_write(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn denial_maintenance_retries_vault_delete_while_denial_write_still_fails() {
    refused_grant_with_failed_denial_write(true).await;
}

async fn refused_grant_with_failed_denial_write(retry_delete: bool) {
    let provider = ProviderStub::start(3600).await;
    let mut rig = Rig::new().await;
    rig.put_oauth(&provider, "denial-write", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "denial-write").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("denial-write").unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let generation = source.current().await.unwrap().1;
    // Closing the writer fails all denial writes while leaving catalog reads
    // available. This exercises the real Store without a production test seam.
    rig.db.clone().close().await.unwrap();
    rig.vault.fail_token_deletes(retry_delete);
    provider.stats.refuse_refresh.store(true, Ordering::SeqCst);
    let _clock = FrozenClock::pause();
    rig.auth.rejection_handler(&name)(401, generation);
    timer_tick(Duration::ZERO).await;
    wait_for_refresh_count(&provider, 1).await;
    wait_for_auth_state(&rig.service, &name, |state| {
        matches!(
            state,
            McpAuthState::SignedOut {
                reason: Some(SignOutReason::RefreshRefused)
            }
        )
    })
    .await;
    if retry_delete {
        until_real("failed vault delete attempted", async || {
            rig.vault.failed_delete_attempts.load(Ordering::SeqCst) > 0
        })
        .await;
        assert_eq!(
            rig.vault.failed_delete_attempts.load(Ordering::SeqCst),
            1,
            "denial failure must not skip the initial vault delete"
        );
        rig.vault.fail_token_deletes(false);
        timer_tick(Duration::from_secs(30)).await;
    }
    until_real("refused MCP grant removed from vault", async || {
        !rig.vault.contains("mcp-oauth/denial-write")
    })
    .await;
    assert!(
        !rig.vault.contains("mcp-oauth/denial-write"),
        "a failing denial write must not prevent durable vault cleanup"
    );
    assert!(source.current().await.is_none());
    rig.db = Store::open(rig.temp.path().join("fleet.db"), StoreConfig::default()).unwrap();
    rig.restart().await;
    assert!(rig.auth.sign_in_id(&name).is_none());
    assert!(
        rig.auth
            .credential(&name, &provider.resource_url(), started.attempt)
            .current()
            .await
            .is_none(),
        "restart reinstalled a refused grant"
    );
    assert!(matches!(
        rig.service.get(&name).await.unwrap().auth_state,
        McpAuthState::SignedOut { .. }
    ));
    assert_eq!(
        rig.service
            .specs_for(&[name.as_str().into()])
            .await
            .unwrap()
            .specs,
        Vec::new()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalidation_cleans_up_grant_when_catalog_read_is_corrupt() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "corrupt-read", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "corrupt-read").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("corrupt-read").unwrap();
    let source = rig.auth.credential(
        &name,
        &provider.resource_url(),
        rig.auth.sign_in_id(&name).unwrap(),
    );
    assert!(source.current().await.is_some());
    let mut original = rig.service.get(&name).await.unwrap();
    let revision = original.revision;
    let mut corrupt = original.clone();
    // The store accepts the serialized record, but catalog reads validate it.
    // No production fault-injection hook or direct database mutation is needed.
    corrupt.config.transport = McpServerTransport::Http {
        url: "not an HTTP URL".into(),
        headers: Vec::new(),
    };
    rig.db
        .write(fleet_store::WriteCmd::PutMcpServer {
            entry: corrupt,
            expected_revision: Some(revision),
        })
        .await
        .unwrap();
    assert!(
        rig.service.get(&name).await.is_err(),
        "fixture must fail the same catalog read invalidation performs"
    );
    let invalidated = rig.auth.invalidate(&name).await;
    assert!(
        source.current().await.is_none(),
        "catalog read failure must not prevent credential cleanup"
    );
    invalidated.unwrap();
    assert!(!rig.vault.contains("mcp-oauth/corrupt-read"));
    // Repair only the fixture record, without invoking catalog invalidation a
    // second time; the old sign-in identity must already be gone.
    original.auth_state = McpAuthState::None;
    rig.db
        .write(fleet_store::WriteCmd::PutMcpServer {
            entry: original,
            expected_revision: Some(revision),
        })
        .await
        .unwrap();
    let specs = rig
        .service
        .specs_for(&[name.as_str().into()])
        .await
        .unwrap();
    assert!(specs.auth_sign_in_ids.is_none());
    assert_eq!(specs.specs, Vec::new());
    assert_eq!(
        rig.service.get(&name).await.unwrap().auth_state,
        McpAuthState::SignedOut { reason: None }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_client_at_exchange_evicts_fixed_callback_registration() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "exchange-client", port).await;
    let first = start_oauth(&rig.auth, &provider, "exchange-client", port).await;
    assert_eq!(provider.registrations(), 1);
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &first, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let retry = start_oauth(&rig.auth, &provider, "exchange-client", port).await;
    assert_eq!(
        provider.registrations(),
        1,
        "fixed redirect must reuse its cached registration"
    );
    provider
        .stats
        .invalid_client_exchange
        .store(true, Ordering::SeqCst);
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &retry, &provider.origin()).await,
        McpSignInResult::ExchangeFailed { .. }
    ));
    provider
        .stats
        .invalid_client_exchange
        .store(false, Ordering::SeqCst);
    let next = start_oauth(&rig.auth, &provider, "exchange-client", port).await;
    assert_eq!(next.redirect_uri, first.redirect_uri);
    assert_eq!(
        provider.registrations(),
        2,
        "invalid_client must evict the cached registration for the attempt's redirect"
    );
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &next, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    assert_eq!(provider.validation_failures(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_client_at_refresh_evicts_fixed_callback_registration() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "refresh-client", port).await;
    let first = start_oauth(&rig.auth, &provider, "refresh-client", port).await;
    assert_eq!(provider.registrations(), 1);
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &first, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("refresh-client").unwrap();
    let source = rig.auth.credential(
        &name,
        &provider.resource_url(),
        rig.auth.sign_in_id(&name).unwrap(),
    );
    provider
        .stats
        .invalid_client_refresh
        .store(true, Ordering::SeqCst);
    let _clock = FrozenClock::pause();
    rig.auth.rejection_handler(&name)(401, source.current().await.unwrap().1);
    timer_tick(Duration::ZERO).await;
    wait_for_refresh_count(&provider, 1).await;
    wait_for_auth_state(&rig.service, &name, |state| {
        matches!(
            state,
            McpAuthState::SignedOut {
                reason: Some(SignOutReason::RefreshRefused)
            }
        )
    })
    .await;
    assert!(source.current().await.is_none());
    provider
        .stats
        .invalid_client_refresh
        .store(false, Ordering::SeqCst);
    let next = start_oauth(&rig.auth, &provider, "refresh-client", port).await;
    assert_eq!(next.redirect_uri, first.redirect_uri);
    assert_eq!(
        provider.registrations(),
        2,
        "invalid_client must evict the cached registration for the configured fixed redirect"
    );
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &next, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    assert_eq!(provider.validation_failures(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_route_from_an_earlier_sign_in_never_serves_a_newer_one() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "identity", port).await;
    let name = McpServerName::new("identity").unwrap();

    let first = start_oauth(&rig.auth, &provider, "identity", port).await;
    let result = sign_in_by_paste(&rig.auth, &first, &provider.origin()).await;
    assert!(matches!(result, McpSignInResult::SignedIn { .. }));
    let old_route = rig
        .auth
        .credential(&name, &provider.resource_url(), first.attempt);
    assert!(old_route.current().await.is_some());

    // Sign in again without signing out (possibly another account).
    let second = start_oauth(&rig.auth, &provider, "identity", port).await;
    let result = sign_in_by_paste(&rig.auth, &second, &provider.origin()).await;
    assert!(matches!(result, McpSignInResult::SignedIn { .. }));
    assert!(
        old_route.current().await.is_none(),
        "a route opened under the earlier sign-in must answer fleet's 401"
    );
    let new_route = rig
        .auth
        .credential(&name, &provider.resource_url(), second.attempt);
    assert!(new_route.current().await.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_retry_callback_keeps_the_installed_grant() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "stale-retry", port).await;
    let name = McpServerName::new("stale-retry").unwrap();
    let first = start_oauth(&rig.auth, &provider, "stale-retry", port).await;
    let result = sign_in_by_paste(&rig.auth, &first, &provider.origin()).await;
    assert!(matches!(result, McpSignInResult::SignedIn { .. }));

    // A retry starts, then a non-target edit moves the revision (the grant is
    // not invalidated), so the retry's callback is stale.
    let retry = start_oauth(&rig.auth, &provider, "stale-retry", port).await;
    let mut edited = oauth_config(&provider, "stale-retry", port);
    edited.description = Some("edited".into());
    let current = rig.service.get(&name).await.unwrap().revision;
    rig.service.put(edited, Some(current)).await.unwrap();
    let result = sign_in_by_paste(&rig.auth, &retry, &provider.origin()).await;
    assert_eq!(result, McpSignInResult::ServerChanged);

    let state = rig.service.get(&name).await.unwrap().auth_state;
    assert!(
        matches!(state, McpAuthState::SignedIn { .. }),
        "the installed grant must stay signed in: {state:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn runtime_expiry_preserves_refresh_grant_through_outage() {
    let provider = ProviderStub::start(60).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "outage", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "outage").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("outage").unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let _clock = FrozenClock::pause();
    provider
        .stats
        .transient_refresh
        .store(true, Ordering::SeqCst);
    timer_tick(Duration::from_secs(48)).await;
    wait_for_auth_state(&rig.service, &name, |s| {
        matches!(s, McpAuthState::RefreshFailing { .. })
    })
    .await;
    let previous_failure = rig.service.get(&name).await.unwrap().auth_state;
    timer_tick(Duration::from_secs(30)).await;
    wait_for_refresh_count(&provider, 2).await;
    wait_for_auth_state(&rig.service, &name, |state| {
        matches!(state, McpAuthState::RefreshFailing { .. }) && state != &previous_failure
    })
    .await;
    assert!(
        source.current().await.is_none(),
        "expired access token must not be served"
    );
    assert!(
        rig.vault.contains("mcp-oauth/outage"),
        "transient outage must not delete the refresh grant at expiry"
    );
    provider
        .stats
        .transient_refresh
        .store(false, Ordering::SeqCst);
    timer_tick(Duration::from_secs(60)).await;
    wait_for_refresh_count(&provider, 3).await;
    wait_for_auth_state(&rig.service, &name, |s| {
        matches!(s, McpAuthState::SignedIn { .. })
    })
    .await;
    assert!(source.current().await.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pasted_garbage_stale_state_and_wrong_issuer_leave_attempt_open() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "bad-paste", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "bad-paste").await;
    let valid = pasted_callback(&started, &provider.origin());
    for callback in [
        "garbage".to_owned(),
        valid.replace("state=", "state=stale"),
        pasted_callback(&started, "http://wrong-issuer.invalid"),
    ] {
        assert!(
            rig.auth.finish(started.attempt, callback).await.is_err(),
            "a rejected paste must return a request error without completing the attempt"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), rig.auth.wait(started.attempt))
                .await
                .is_err()
        );
    }
    assert!(matches!(
        rig.auth.finish(started.attempt, valid).await.unwrap(),
        McpSignInResult::SignedIn { .. }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn description_edit_during_resign_in_setup_preserves_installed_grant() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "edit-setup", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "edit-setup").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("edit-setup").unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    provider
        .stats
        .block_first_probe
        .store(true, Ordering::SeqCst);
    let auth = Arc::clone(&rig.auth);
    let retry_name = name.clone();
    let retry = tokio::spawn(async move { auth.start(retry_name).await });
    tokio::time::timeout(
        Duration::from_secs(10),
        provider.stats.probe_entered.notified(),
    )
    .await
    .unwrap();
    let mut entry = rig.service.get(&name).await.unwrap();
    entry.config.description = Some("new description".into());
    rig.service
        .put(entry.config, Some(entry.revision))
        .await
        .unwrap();
    provider.stats.probe_release.notify_one();
    assert!(retry.await.unwrap().is_err());
    assert!(
        rig.service
            .get(&name)
            .await
            .unwrap()
            .auth_state
            .is_signed_in(),
        "revision change during setup hid the installed grant"
    );
    assert!(source.current().await.is_some());
}

#[tokio::test(flavor = "current_thread")]
async fn committed_auth_announces_and_retries_selection_propagation_failure() {
    use fleet_core::plugins::{PluginSelection, SelectionRecord};
    use fleet_daemon::bus::Delivery;
    use fleet_protocol::event::{Catalog, EventBody, SubscriptionFilter};
    use futures::FutureExt as _;
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..Default::default()
            },
            None,
        )
        .unwrap();
    rig.put_oauth(&provider, "propagation", 0).await;
    until_real("initial MCP catalog announcement flushed", async || {
        matches!(events.next().now_or_never(), Some(Some(Delivery::Event(event)))
            if matches!(&*event.body, EventBody::CatalogChanged(Catalog::McpServers)))
    })
    .await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "propagation").await;
    let session = fleet_core::SessionId::new();
    let selection = PluginSelection {
        mcp_servers: vec!["propagation".into()],
        ..Default::default()
    };
    rig.db
        .write(fleet_store::WriteCmd::PutPluginSelection {
            scope: fleet_store::SelectionScope::Session(session),
            record: SelectionRecord {
                selection: selection.clone(),
                generation: u64::MAX,
            },
        })
        .await
        .unwrap();
    let _clock = FrozenClock::pause();
    // Flush earlier catalog announcements so only this commit can satisfy the assertion.
    timer_tick(Duration::from_millis(5)).await;
    until_real("sign-in setup catalog announcement flushed", async || {
        matches!(events.next().now_or_never(), Some(Some(Delivery::Event(event)))
            if matches!(&*event.body, EventBody::CatalogChanged(Catalog::McpServers)))
    })
    .await;
    while events.next().now_or_never().flatten().is_some() {}

    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let mut announced = false;
    until_real("committed auth catalog announcement", async || {
        announced = matches!(events.next().now_or_never(), Some(Some(Delivery::Event(event)))
            if matches!(&*event.body, EventBody::CatalogChanged(Catalog::McpServers)));
        announced
    })
    .await;
    assert!(
        announced,
        "selection persistence failure suppressed committed auth catalog event"
    );
    rig.db
        .write(fleet_store::WriteCmd::PutPluginSelection {
            scope: fleet_store::SelectionScope::Session(session),
            record: SelectionRecord {
                selection,
                generation: 0,
            },
        })
        .await
        .unwrap();
    timer_tick(Duration::from_secs(30)).await;
    let mut propagated = false;
    until_real("failed session propagation retried", async || {
        let rows = rig.db.read(fleet_store::plugins::selections).await.unwrap();
        propagated = rows.iter().any(|(_, _, record)| record.generation == 1);
        propagated
    })
    .await;
    assert!(propagated, "failed session propagation was never retried");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_attempt_bursts_evict_oldest_results_per_server() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    let port = free_port().await;
    rig.put_oauth(&provider, "burst", port).await;
    let mut attempts = Vec::new();
    for _ in 0..12 {
        let started = start_oauth(&rig.auth, &provider, "burst", port).await;
        attempts.push(started.attempt);
    }
    assert!(
        rig.auth.wait(attempts[0]).await.is_err(),
        "old result retained beyond per-server capacity"
    );
    rig.auth.cancel(*attempts.last().unwrap()).await.unwrap();
    assert_eq!(
        rig.auth.wait(*attempts.last().unwrap()).await.unwrap(),
        McpSignInResult::Cancelled
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boot_isolates_unreadable_unknown_and_corrupt_items_without_deleting_files() {
    let provider = ProviderStub::start(3600).await;
    let mut rig = Rig::new().await;
    let mut ids = HashMap::new();
    for name in ["unreadable", "unknown", "watermark", "corrupt", "healthy"] {
        rig.put_oauth(&provider, name, 0).await;
        let started = start_oauth_ephemeral(&rig.auth, &provider, name).await;
        assert!(matches!(
            sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
            McpSignInResult::SignedIn { .. }
        ));
        ids.insert(name, started.attempt);
    }
    *rig.vault.unreadable_token.lock() = Some("mcp-oauth/unreadable".into());
    {
        let mut values = rig.vault.values.lock();
        let stored = values.get_mut("mcp-oauth/unknown").unwrap();
        let mut value: Value = serde_json::from_str(stored).unwrap();
        value["newer_daemon_field"] = json!(true);
        *stored = value.to_string();
    }
    rig.db
        .write(fleet_store::WriteCmd::PutKv {
            key: "mcp_oauth_invalidated_revision/watermark".into(),
            value: vec![1],
        })
        .await
        .unwrap();
    let mut corrupt = rig
        .service
        .get(&McpServerName::new("corrupt").unwrap())
        .await
        .unwrap();
    let revision = corrupt.revision;
    corrupt.config.transport = McpServerTransport::Http {
        url: "not a URL".into(),
        headers: Vec::new(),
    };
    rig.db
        .write(fleet_store::WriteCmd::PutMcpServer {
            entry: corrupt,
            expected_revision: Some(revision),
        })
        .await
        .unwrap();
    let requests = provider.requests();
    rig.restart().await;
    assert_eq!(
        provider.requests(),
        requests,
        "restore must be network-free"
    );
    for raw_name in ["unreadable", "unknown", "watermark"] {
        let name = McpServerName::new(raw_name).unwrap();
        assert!(
            !rig.service
                .get(&name)
                .await
                .unwrap()
                .auth_state
                .is_signed_in()
        );
        assert!(
            rig.auth
                .credential(&name, &provider.resource_url(), ids[raw_name])
                .current()
                .await
                .is_none()
        );
        assert!(
            rig.vault.contains(&format!("mcp-oauth/{raw_name}")),
            "unreadable record must be preserved"
        );
    }
    assert!(
        rig.service
            .get(&McpServerName::new("healthy").unwrap())
            .await
            .unwrap()
            .auth_state
            .is_signed_in()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn consecutive_unauthorized_refreshes_stop_until_a_new_sign_in() {
    let provider = ProviderStub::start(3600).await;
    provider.omit_expiry();
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "rejection-cap", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "rejection-cap").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("rejection-cap").unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let _clock = FrozenClock::pause();
    for expected in 1..=3 {
        let generation = source.current().await.unwrap().1;
        rig.auth.rejection_handler(&name)(401, generation);
        timer_tick(Duration::from_secs(10)).await;
        wait_for_refresh_count(&provider, expected).await;
        until_real("rotated MCP credential installed", async || {
            source.current().await.is_some_and(|(_, g)| g != generation)
        })
        .await;
    }
    rig.auth.rejection_handler(&name)(401, source.current().await.unwrap().1);
    wait_for_auth_state(&rig.service, &name, |s| {
        matches!(s, McpAuthState::SignedOut { .. })
    })
    .await;
    assert_eq!(
        provider.refreshes(),
        3,
        "upstream rejection streak must have a bounded refresh budget"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sign_out_racing_refresh_revokes_the_rotated_token() {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "revoke-race", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "revoke-race").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("revoke-race").unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    provider.stats.block_refresh.store(true, Ordering::SeqCst);
    rig.auth.rejection_handler(&name)(401, source.current().await.unwrap().1);
    tokio::time::timeout(
        Duration::from_secs(10),
        provider.stats.refresh_entered.notified(),
    )
    .await
    .unwrap();
    assert!(rig.auth.sign_out(name).await.unwrap().revoked);
    provider.stats.refresh_release.notify_one();
    until_real("rotated refresh token revoked", async || {
        provider
            .stats
            .revoked_tokens
            .lock()
            .iter()
            .any(|token| token == "private-refresh-token-2")
    })
    .await;
    assert!(
        provider
            .stats
            .revoked_tokens
            .lock()
            .iter()
            .any(|token| token == "private-refresh-token-2"),
        "rotated token was discarded without revocation"
    );
    assert!(source.current().await.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn kernel_shutdown_drains_sent_refresh_and_restart_restores_rotated_grant() {
    Box::pin(kernel_shutdown_with_held_refresh(true)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn kernel_shutdown_bounds_held_refresh_by_existing_request_timeout() {
    Box::pin(kernel_shutdown_with_held_refresh(false)).await;
}

async fn open_refresh_shutdown_kernel(paths: fleet_daemon::Paths) -> Arc<fleet_daemon::Kernel> {
    fleet_daemon::test_support::open(
        paths,
        fleet_daemon::DaemonConfig::default(),
        fleet_daemon::DriverRegistry::new(),
        fleet_proc::Supervisor::new(),
    )
    .await
    .unwrap()
}

async fn kernel_shutdown_with_held_refresh(reply: bool) {
    use fleet_daemon::ctx::RequestCtx;
    use fleet_daemon::secrets::vault::FileVault;
    use fleet_protocol::request::RequestBody;
    use fleet_protocol::response::ResponseBody;
    let provider = ProviderStub::start(60).await;
    let temp = tempfile::tempdir().unwrap();
    let paths = fleet_daemon::Paths::new(temp.path().join("fleet"));
    let kernel = open_refresh_shutdown_kernel(paths.clone()).await;
    let name = McpServerName::new("drain-refresh").unwrap();
    kernel
        .deps
        .mcp_servers
        .put(oauth_config(&provider, name.as_str(), 0), None)
        .await
        .unwrap();
    let ResponseBody::McpSignInStarted(started) = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::StartMcpSignIn { name: name.clone() },
        )
        .await
        .unwrap()
    else {
        panic!("expected sign-in start");
    };
    provider.expect_authorization(&started);
    let result = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::FinishMcpSignIn {
                attempt: started.attempt,
                callback_url: pasted_callback(&started, &provider.origin()),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        result,
        ResponseBody::McpSignInResult(McpSignInResult::SignedIn { .. })
    ));
    provider.stats.block_refresh.store(true, Ordering::SeqCst);
    let _clock = FrozenClock::pause();
    timer_tick(Duration::from_secs(48)).await;
    wait_for_refresh_count(&provider, 1).await;
    provider.stats.refresh_entered.notified().await;
    let shutdown = tokio::spawn({
        let kernel = Arc::clone(&kernel);
        async move { kernel.shutdown().await }
    });
    until_real(
        "kernel shutdown started with refresh in flight",
        async || kernel.is_shutting_down(),
    )
    .await;
    assert!(
        !shutdown.is_finished(),
        "shutdown must drain the sent exchange"
    );
    if reply {
        // The provider only sends its rotated replacement after shutdown starts.
        provider.stats.refresh_release.notify_one();
    } else {
        timer_tick(Duration::from_secs(14)).await;
        assert!(
            !shutdown.is_finished(),
            "refresh was cancelled before its request timeout"
        );
        timer_tick(Duration::from_secs(1)).await;
    }
    until_real(
        "kernel drained refresh before finishing shutdown",
        async || shutdown.is_finished(),
    )
    .await;
    shutdown.await.unwrap();
    let vault = fleet_daemon::secrets::sealed::SealedVault::new(
        FileVault::open(&paths.secrets).unwrap(),
        fleet_daemon::secrets::sealed::ephemeral_key_store(),
    );
    let stored: Value = serde_json::from_str(
        vault
            .get("mcp-oauth/drain-refresh")
            .unwrap()
            .unwrap()
            .expose(),
    )
    .unwrap();
    let expected = if reply { 2 } else { 1 };
    assert_eq!(
        stored["refresh"],
        format!("private-refresh-token-{expected}"),
        "shutdown lost the provider's rotated refresh token"
    );
    assert_eq!(stored["access"], format!("private-access-token-{expected}"));
    assert_eq!(provider.stats.revocations.load(Ordering::SeqCst), 0);
    assert_eq!(
        provider.refreshes(),
        1,
        "shutdown must not start another exchange"
    );
    if reply {
        let restored = open_refresh_shutdown_kernel(paths).await;
        assert!(
            restored
                .deps
                .mcp_servers
                .get(&name)
                .await
                .unwrap()
                .auth_state
                .is_signed_in(),
            "restart must restore the rotation persisted while shutting down"
        );
        assert_eq!(
            provider.refreshes(),
            1,
            "restoration must not contact the provider"
        );
        restored.shutdown().await;
    } else {
        provider.stats.refresh_release.notify_one();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_during_refresh_commit_persists_rotation_without_revoking() {
    use futures::FutureExt as _;
    let provider = ProviderStub::start(3600).await;
    let mut rig = Rig::new().await;
    rig.put_oauth(&provider, "shutdown-rotation", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "shutdown-rotation").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("shutdown-rotation").unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let generation = source.current().await.unwrap().1;
    let entry = rig.service.get(&name).await.unwrap();
    let service = Arc::clone(&rig.service);
    // put takes the per-server mutex before the selection mutex. Polling it
    // with selection held pins refresh commit behind the per-server mutex.
    let selection_guard = rig.selection_lock.lock().await;
    let mut edit = Box::pin(service.put(entry.config, Some(entry.revision)));
    assert!(edit.as_mut().now_or_never().is_none());
    tokio::task::yield_now().await;
    rig.auth.rejection_handler(&name)(401, generation);
    until_real("refresh response consumed before shutdown", async || {
        provider
            .stats
            .token_connections_closed
            .load(Ordering::SeqCst)
            >= 2
    })
    .await;
    // The single-thread runtime has consumed the refresh response and dropped
    // its HTTP client; its task now waits for the commit mutex, past the
    // cancellable network select. No sleeps or production hooks are needed.
    rig.shutdown.cancel();
    drop(selection_guard);
    edit.await.unwrap();
    until_real("shutdown refresh persisted or revoked", async || {
        let persisted = rig
            .vault
            .values
            .lock()
            .get("mcp-oauth/shutdown-rotation")
            .is_some_and(|value| value.contains("private-refresh-token-2"));
        persisted || provider.stats.revocations.load(Ordering::SeqCst) > 0
    })
    .await;
    assert_eq!(
        provider.stats.revocations.load(Ordering::SeqCst),
        0,
        "ordinary shutdown must not revoke the refreshed grant"
    );
    assert_eq!(
        source.current().await.unwrap().1,
        generation,
        "shutdown must persist without installing the new generation"
    );
    rig.restart().await;
    let restored = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let (fleet_gateway::Credential::Bearer(access), _) = restored.current().await.unwrap() else {
        panic!("restored OAuth credential must be a bearer");
    };
    assert_eq!(
        access.expose(),
        "private-access-token-2",
        "restart must restore the replacement grant"
    );
    // Prove the refresh token, as well as the access token, survived restart.
    rig.auth.rejection_handler(&name)(401, restored.current().await.unwrap().1);
    until_real("restored rotated token used for refresh", async || {
        provider.stats.refresh_grants.lock().len() == 2
    })
    .await;
    assert_eq!(
        provider.stats.refresh_grants.lock()[1],
        "private-refresh-token-2"
    );
    assert_eq!(provider.stats.revocations.load(Ordering::SeqCst), 0);
}

async fn rotation_awaiting_persistence(
    server: &str,
    persistent_failure: bool,
) -> (ProviderStub, Rig, McpSignInStarted) {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, server, 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, server).await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    if persistent_failure {
        rig.vault.fail_token_puts.store(true, Ordering::SeqCst);
    } else {
        rig.vault
            .remaining_failed_token_puts
            .store(1, Ordering::SeqCst);
    }
    let name = McpServerName::new(server).unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    rig.auth.rejection_handler(&name)(401, source.current().await.unwrap().1);
    timer_tick(Duration::ZERO).await;
    wait_for_auth_state(&rig.service, &name, |state| {
        matches!(state, McpAuthState::RefreshFailing { .. })
    })
    .await;
    // The refresh has returned its blocking vault reply and queued a delayed
    // retry. Cancellation of the completed attempt is a no-op server-lock barrier.
    rig.auth.cancel(started.attempt).await.unwrap();
    assert_eq!(rig.vault.failed_put_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(provider.refreshes(), 1);
    (provider, rig, started)
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_flushes_pending_rotation_and_restart_restores_grant() {
    let _clock = FrozenClock::pause();
    let server = "shutdown-pending-rotation";
    let (provider, mut rig, started) = rotation_awaiting_persistence(server, false).await;
    let name = McpServerName::new(server).unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let generation = source.current().await.unwrap().1;
    let stored: Value = serde_json::from_str(
        rig.vault
            .values
            .lock()
            .get("mcp-oauth/shutdown-pending-rotation")
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        stored["refresh"], "private-refresh-token-1",
        "fixture must leave the rotated grant pending"
    );
    // Do not advance the delayed retry timer: shutdown itself must save it.
    rig.auth.shutdown().await;
    let stored: Value = serde_json::from_str(
        rig.vault
            .values
            .lock()
            .get("mcp-oauth/shutdown-pending-rotation")
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        stored["refresh"], "private-refresh-token-2",
        "shutdown skipped the rotated grant awaiting persistence retry"
    );
    assert_eq!(source.current().await.unwrap().1, generation);
    assert_eq!(
        provider.refreshes(),
        1,
        "shutdown must persist without refreshing again"
    );
    rig.restart().await;
    let restored = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let (fleet_gateway::Credential::Bearer(access), _) = restored.current().await.unwrap() else {
        panic!("restored credential must be a bearer");
    };
    assert_eq!(access.expose(), "private-access-token-2");
    rig.auth.rejection_handler(&name)(401, restored.current().await.unwrap().1);
    timer_tick(Duration::ZERO).await;
    until_real("restored pending rotation used for refresh", async || {
        provider.stats.refresh_grants.lock().len() == 2
    })
    .await;
    assert_eq!(
        provider.stats.refresh_grants.lock()[1],
        "private-refresh-token-2"
    );
    rig.auth.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_pending_rotation_uses_remaining_attempts_and_logs_exhaustion() {
    let logs = super::logs();
    let _clock = FrozenClock::pause();
    for prior_failures in [1, 2] {
        let server = format!("shutdown-pending-exhausted-{prior_failures}");
        let (provider, rig, started) = rotation_awaiting_persistence(&server, true).await;
        if prior_failures == 2 {
            timer_tick(Duration::from_secs(30)).await;
            until_real(
                "second failed persistence write before shutdown",
                async || rig.vault.failed_put_attempts.load(Ordering::SeqCst) == 2,
            )
            .await;
            rig.auth.cancel(started.attempt).await.unwrap();
        }
        let drain = tokio::spawn({
            let auth = Arc::clone(&rig.auth);
            async move { auth.shutdown().await }
        });
        until_real("pending persistence flush completed", async || {
            drain.is_finished()
        })
        .await;
        drain.await.unwrap();
        assert_eq!(
            rig.vault.failed_put_attempts.load(Ordering::SeqCst),
            3,
            "shutdown must consume only the remaining persistence attempts"
        );
        // Repeated shutdown must not replenish an exhausted grant's budget.
        rig.auth.shutdown().await;
        assert_eq!(rig.vault.failed_put_attempts.load(Ordering::SeqCst), 3);
        let captured = String::from_utf8(logs.0.lock().clone()).unwrap();
        let line = captured
            .lines()
            .find(|line| {
                line.contains(&server)
                    && line
                        .contains("flushing pending MCP token persistence during shutdown failed")
            })
            .unwrap_or_else(|| panic!("exhausted pending persistence must log {server}"));
        assert!(line.contains("ERROR"), "{line}");
        assert!(
            !line.contains("private-refresh-token"),
            "failure log leaked a token"
        );
        assert!(
            !line.contains("private-access-token"),
            "failure log leaked a token"
        );
        assert_eq!(provider.refreshes(), 1);
    }
}

async fn held_shutdown_rotation(
    server: &str,
    failed_writes: usize,
) -> (
    ProviderStub,
    Rig,
    McpSignInStarted,
    std::sync::mpsc::SyncSender<()>,
) {
    let provider = ProviderStub::start(3600).await;
    let rig = Rig::new().await;
    rig.put_oauth(&provider, server, 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, server).await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    rig.vault
        .remaining_failed_token_puts
        .store(failed_writes, Ordering::SeqCst);
    let release = rig.vault.block_next_token_put();
    let name = McpServerName::new(server).unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    rig.auth.rejection_handler(&name)(401, source.current().await.unwrap().1);
    until_real(
        "rotated token write holding the server commit lock",
        async || rig.vault.token_put_entered.load(Ordering::SeqCst),
    )
    .await;
    rig.shutdown.cancel();
    (provider, rig, started, release)
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_refresh_retries_vault_write_and_restart_restores_rotation() {
    let server = "shutdown-write-retry";
    let (provider, mut rig, started, release) = held_shutdown_rotation(server, 1).await;
    let name = McpServerName::new(server).unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let old_generation = source.current().await.unwrap().1;
    release.send(()).unwrap();
    rig.auth.shutdown().await;
    let stored: Value = serde_json::from_str(
        rig.vault
            .values
            .lock()
            .get("mcp-oauth/shutdown-write-retry")
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        stored["refresh"], "private-refresh-token-2",
        "shutdown must retry the failed write of the rotated grant"
    );
    assert_eq!(rig.vault.failed_put_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(
        source.current().await.unwrap().1,
        old_generation,
        "shutdown persistence must not publish a gateway credential"
    );
    assert_eq!(provider.refreshes(), 1);
    assert_eq!(provider.stats.revocations.load(Ordering::SeqCst), 0);
    rig.restart().await;
    let restored = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let (fleet_gateway::Credential::Bearer(access), _) = restored.current().await.unwrap() else {
        panic!("restored credential must be a bearer");
    };
    assert_eq!(access.expose(), "private-access-token-2");
    rig.auth.rejection_handler(&name)(401, restored.current().await.unwrap().1);
    until_real("restored replacement refresh token used", async || {
        provider.stats.refresh_grants.lock().len() == 2
    })
    .await;
    assert_eq!(
        provider.stats.refresh_grants.lock()[1],
        "private-refresh-token-2"
    );
    rig.auth.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_refresh_exhausts_bounded_vault_retries_and_logs_server() {
    let logs = super::logs();
    let server = "shutdown-write-exhausted";
    let (provider, rig, _, release) = held_shutdown_rotation(server, 0).await;
    rig.vault.fail_token_puts.store(true, Ordering::SeqCst);
    release.send(()).unwrap();
    let drain = tokio::spawn({
        let auth = Arc::clone(&rig.auth);
        async move { auth.shutdown().await }
    });
    until_real(
        "exhausted shutdown persistence drain completed",
        async || drain.is_finished(),
    )
    .await;
    drain.await.unwrap();
    assert_eq!(
        rig.vault.failed_put_attempts.load(Ordering::SeqCst),
        3,
        "shutdown must exhaust only the existing three-write limit"
    );
    let captured = String::from_utf8(logs.0.lock().clone()).unwrap();
    let line = captured
        .lines()
        .find(|line| {
            line.contains(server)
                && line.contains("persisting a rotated MCP token set during shutdown failed")
        })
        .unwrap_or_else(|| panic!("exhausted shutdown persistence must log the server"));
    assert!(line.contains("ERROR"), "{line}");
    assert!(
        !line.contains("private-refresh-token"),
        "failure log leaked a token"
    );
    assert!(
        !line.contains("private-access-token"),
        "failure log leaked a token"
    );
    assert_eq!(provider.refreshes(), 1);
    assert_eq!(provider.stats.revocations.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_refresh_queued_sign_out_revokes_rotated_token() {
    use futures::FutureExt as _;
    let server = "shutdown-queued-sign-out";
    let (provider, rig, started, release) = held_shutdown_rotation(server, 0).await;
    let name = McpServerName::new(server).unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    // sign_out spawns its mutation before awaiting it; poll once and let it
    // queue on the server mutex, still held by the blocked rotation write.
    let mut sign_out = Box::pin(rig.auth.sign_out(name));
    assert!(sign_out.as_mut().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert!(rig.vault.contains("mcp-oauth/shutdown-queued-sign-out"));
    assert_eq!(provider.stats.revocations.load(Ordering::SeqCst), 0);
    release.send(()).unwrap();
    rig.auth.shutdown().await;
    assert!(sign_out.await.unwrap().revoked);
    assert_eq!(
        &*provider.stats.revoked_tokens.lock(),
        &["private-refresh-token-2"],
        "queued sign-out must revoke the shutdown-time replacement"
    );
    assert!(!rig.vault.contains("mcp-oauth/shutdown-queued-sign-out"));
    assert!(source.current().await.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn large_oauth_token_round_trips_through_private_file_vault_and_refresh() {
    use fleet_daemon::secrets::vault::FileVault;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt as _;
    let provider = ProviderStub::start(3600).await;
    provider.omit_expiry();
    provider
        .stats
        .access_padding
        .store(40 * 1024, Ordering::SeqCst);
    let temp = tempfile::tempdir().unwrap();
    let vault_dir = temp.path().join("vault");
    let vault = Arc::new(FileVault::open(&vault_dir).unwrap());
    let db = Store::open(temp.path().join("db"), StoreConfig::default()).unwrap();
    let (service, auth, _, shutdown, _) = services(db.clone(), Arc::clone(&vault), 1);
    auth.initialize().await.unwrap();
    service
        .put(oauth_config(&provider, "large-token", 0), None)
        .await
        .unwrap();
    let started = start_oauth_ephemeral(&auth, &provider, "large-token").await;
    assert!(
        matches!(
            sign_in_by_paste(&auth, &started, &provider.origin()).await,
            McpSignInResult::SignedIn { .. }
        ),
        "valid OAuth JWT exceeds static-secret storage cap"
    );
    let name = McpServerName::new("large-token").unwrap();
    let source = auth.credential(&name, &provider.resource_url(), started.attempt);
    let _clock = FrozenClock::pause();
    let generation = source.current().await.unwrap().1;
    auth.rejection_handler(&name)(401, generation);
    timer_tick(Duration::ZERO).await;
    wait_for_refresh_count(&provider, 1).await;
    until_real("rotated MCP credential installed", async || {
        source.current().await.is_some_and(|(_, g)| g != generation)
    })
    .await;
    assert_ne!(source.current().await.unwrap().1, generation);
    shutdown.cancel();
    let (service, restored, _, shutdown, _) = services(db, Arc::clone(&vault), 2);
    restored.initialize().await.unwrap();
    assert!(service.get(&name).await.unwrap().auth_state.is_signed_in());
    assert!(
        restored
            .credential(&name, &provider.resource_url(), started.attempt)
            .current()
            .await
            .is_some()
    );
    for entry in std::fs::read_dir(&vault_dir).unwrap() {
        let entry = entry.unwrap();
        #[cfg(unix)]
        assert_eq!(
            entry.metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
        #[cfg(windows)]
        {
            let file = fleet_core::win_fs::open_file_no_follow(&entry.path()).unwrap();
            fleet_core::win_fs::verify_private_handle(&file, false).unwrap();
        }
    }
    // Every entry is stored sealed, so the file vault caps each at its sealed
    // size; the 16 KiB plaintext cap is the sealed vault's.
    assert!(
        vault
            .put(
                "static-key",
                &Secret::new("x".repeat(fleet_daemon::secrets::sealed::sealed_len(16 * 1024) + 1))
            )
            .is_err()
    );
    assert!(
        vault
            .put(
                "mcp-oauth/oversized",
                &Secret::new("x".repeat(
                    fleet_daemon::secrets::sealed::sealed_len(
                        fleet_daemon::secrets::sealed::OAUTH_PLAINTEXT_LIMIT
                    ) + 1
                ))
            )
            .is_err()
    );
    shutdown.cancel();
}

#[tokio::test(flavor = "current_thread")]
async fn successful_current_upstream_response_resets_unauthorized_refresh_budget() {
    let provider = ProviderStub::start(3600).await;
    provider.omit_expiry();
    let rig = Rig::new().await;
    rig.put_oauth(&provider, "rejection-reset", 0).await;
    let started = start_oauth_ephemeral(&rig.auth, &provider, "rejection-reset").await;
    assert!(matches!(
        sign_in_by_paste(&rig.auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    let name = McpServerName::new("rejection-reset").unwrap();
    let source = rig
        .auth
        .credential(&name, &provider.resource_url(), started.attempt);
    let _clock = FrozenClock::pause();
    for expected in 1..=5 {
        let generation = source.current().await.unwrap().1;
        rig.auth.rejection_handler(&name)(401, generation);
        timer_tick(Duration::from_secs(10)).await;
        wait_for_refresh_count(&provider, expected).await;
        until_real("rotated MCP credential installed", async || {
            source.current().await.is_some_and(|(_, g)| g != generation)
        })
        .await;
        source.observe_response(200, source.current().await.unwrap().1);
    }
    assert!(
        source.current().await.is_some(),
        "successful upstream responses must reset the rejection streak"
    );
}

/// Every file in `dir` (temp files included) is free of `needle`.
fn vault_dir_lacks(dir: &std::path::Path, needle: &str) -> bool {
    std::fs::read_dir(dir).unwrap().all(|entry| {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        !bytes
            .windows(needle.len())
            .any(|window| window == needle.as_bytes())
    })
}

#[tokio::test(flavor = "current_thread")]
async fn plaintext_grants_are_sealed_at_upgrade_and_survive_restarts() {
    use fleet_daemon::secrets::sealed::{MemoryKeyStore, SealedVault};
    use fleet_daemon::secrets::vault::FileVault;
    let provider = ProviderStub::start(3600).await;
    let temp = tempfile::tempdir().unwrap();
    let vault_dir = temp.path().join("vault");
    let db = Store::open(temp.path().join("db"), StoreConfig::default()).unwrap();
    // The previous daemon stored grants as plaintext files.
    let plain = Arc::new(FileVault::open(&vault_dir).unwrap());
    let (service, auth, _, shutdown, _) = services(db.clone(), plain, 1);
    auth.initialize().await.unwrap();
    service
        .put(oauth_config(&provider, "legacy", 0), None)
        .await
        .unwrap();
    let started = start_oauth_ephemeral(&auth, &provider, "legacy").await;
    assert!(matches!(
        sign_in_by_paste(&auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    shutdown.cancel();
    auth.shutdown().await;
    assert!(!vault_dir_lacks(&vault_dir, "private-access-token-"));
    // The upgraded daemon seals it at its first start, without a sign-in.
    let keys = Arc::new(MemoryKeyStore::default());
    let name = McpServerName::new("legacy").unwrap();
    for epoch in [2, 3] {
        let sealed = Arc::new(SealedVault::new(
            FileVault::open(&vault_dir).unwrap(),
            keys.clone(),
        ));
        let (service, auth, _, shutdown, _) = services(db.clone(), sealed, epoch);
        auth.initialize().await.unwrap();
        assert!(service.get(&name).await.unwrap().auth_state.is_signed_in());
        assert!(
            auth.credential(&name, &provider.resource_url(), started.attempt)
                .current()
                .await
                .is_some()
        );
        assert!(vault_dir_lacks(&vault_dir, "private-access-token-"));
        assert!(vault_dir_lacks(&vault_dir, "private-refresh-token"));
        shutdown.cancel();
        auth.shutdown().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_unavailable_keychain_refuses_sign_in_and_says_why() {
    use fleet_daemon::secrets::sealed::{MemoryKeyStore, SealedVault};
    use fleet_daemon::secrets::vault::FileVault;
    let provider = ProviderStub::start(3600).await;
    let temp = tempfile::tempdir().unwrap();
    let vault_dir = temp.path().join("vault");
    let db = Store::open(temp.path().join("db"), StoreConfig::default()).unwrap();
    let keys = Arc::new(MemoryKeyStore::default());
    let sealed = || {
        Arc::new(
            SealedVault::new(FileVault::open(&vault_dir).unwrap(), keys.clone())
                .with_retry_after(Duration::ZERO),
        )
    };
    let (service, auth, _, shutdown, _) = services(db.clone(), sealed(), 1);
    auth.initialize().await.unwrap();
    for name in ["stored", "fresh"] {
        service
            .put(oauth_config(&provider, name, 0), None)
            .await
            .unwrap();
    }
    let started = start_oauth_ephemeral(&auth, &provider, "stored").await;
    assert!(matches!(
        sign_in_by_paste(&auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    shutdown.cancel();
    auth.shutdown().await;
    keys.set_unavailable(Some("keychain locked"));
    let (service, auth, _, shutdown, _) = services(db.clone(), sealed(), 2);
    auth.initialize().await.unwrap();
    let storage_unavailable = McpAuthState::SignedOut {
        reason: Some(SignOutReason::StorageUnavailable),
    };
    let stored = McpServerName::new("stored").unwrap();
    assert_eq!(
        service.get(&stored).await.unwrap().auth_state,
        storage_unavailable
    );
    // Refused before the browser step; no file is written in plaintext.
    let requests = provider.requests();
    let fresh = McpServerName::new("fresh").unwrap();
    let error = auth.start(fresh.clone()).await.unwrap_err();
    assert!(error.message.contains("OS keychain"), "{}", error.message);
    assert_eq!(
        provider.requests(),
        requests,
        "no discovery for a sign-in that cannot be stored"
    );
    assert_eq!(
        service.get(&fresh).await.unwrap().auth_state,
        storage_unavailable
    );
    assert!(vault_dir_lacks(&vault_dir, "private-access-token-"));
    // A refusal (Deny, a locked keychain) is never asked again in the
    // background: no prompt every maintenance pass. The grant is kept.
    let asked = keys.loads();
    keys.set_unavailable(None);
    let _clock = FrozenClock::pause();
    timer_tick(Duration::from_secs(31)).await;
    timer_tick(Duration::from_secs(31)).await;
    assert_eq!(keys.loads(), asked, "maintenance must not ask the keychain");
    assert_eq!(
        service.get(&stored).await.unwrap().auth_state,
        storage_unavailable
    );
    shutdown.cancel();
    auth.shutdown().await;
    // The next start asks again and restores it.
    let (service, auth, _, shutdown, _) = services(db, sealed(), 3);
    auth.initialize().await.unwrap();
    assert!(
        service
            .get(&stored)
            .await
            .unwrap()
            .auth_state
            .is_signed_in()
    );
    shutdown.cancel();
    auth.shutdown().await;
}

/// A keychain whose every request waits until the person answers a prompt.
#[derive(Debug, Default)]
struct PromptKeys {
    keys: fleet_daemon::secrets::sealed::MemoryKeyStore,
    answered: parking_lot::Mutex<bool>,
    answer: parking_lot::Condvar,
}

impl fleet_daemon::secrets::sealed::KeyStore for PromptKeys {
    fn load(&self) -> Result<Option<fleet_daemon::secrets::sealed::SlotKey>, SecretError> {
        let mut answered = self.answered.lock();
        self.answer.wait_while(&mut answered, |answered| !*answered);
        drop(answered);
        self.keys.load()
    }
    fn store(&self, key: &fleet_daemon::secrets::sealed::SlotKey) -> Result<(), SecretError> {
        self.keys.store(key)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_late_answer_to_the_boot_prompt_restores_grants_without_a_restart() {
    use fleet_daemon::secrets::sealed::SealedVault;
    use fleet_daemon::secrets::vault::FileVault;
    let provider = ProviderStub::start(3600).await;
    let temp = tempfile::tempdir().unwrap();
    let vault_dir = temp.path().join("vault");
    let db = Store::open(temp.path().join("db"), StoreConfig::default()).unwrap();
    let keys = Arc::new(PromptKeys::default());
    *keys.answered.lock() = true;
    let sealed = || {
        Arc::new(
            SealedVault::new(FileVault::open(&vault_dir).unwrap(), keys.clone())
                .with_load_timeout(Duration::from_millis(50)),
        )
    };
    let (service, auth, _, shutdown, _) = services(db.clone(), sealed(), 1);
    auth.initialize().await.unwrap();
    service
        .put(oauth_config(&provider, "late", 0), None)
        .await
        .unwrap();
    let started = start_oauth_ephemeral(&auth, &provider, "late").await;
    assert!(matches!(
        sign_in_by_paste(&auth, &started, &provider.origin()).await,
        McpSignInResult::SignedIn { .. }
    ));
    shutdown.cancel();
    auth.shutdown().await;
    // Boot meets a prompt nobody has answered yet: it does not wait for it.
    *keys.answered.lock() = false;
    let (service, auth, _, shutdown, _) = services(db, sealed(), 2);
    auth.initialize().await.unwrap();
    let name = McpServerName::new("late").unwrap();
    assert_eq!(
        service.get(&name).await.unwrap().auth_state,
        McpAuthState::SignedOut {
            reason: Some(SignOutReason::StorageUnavailable)
        }
    );
    // The person allows it; a maintenance pass collects the answer once it
    // has crossed from the keychain thread (each check runs another pass).
    *keys.answered.lock() = true;
    keys.answer.notify_all();
    let _clock = FrozenClock::pause();
    until_real("grant restored after a late answer", async || {
        timer_tick(Duration::from_secs(31)).await;
        service.get(&name).await.unwrap().auth_state.is_signed_in()
    })
    .await;
    assert_eq!(
        keys.keys.loads(),
        2,
        "the answered request was collected, not asked again"
    );
    shutdown.cancel();
    auth.shutdown().await;
}
