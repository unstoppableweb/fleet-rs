//! Shared GitHub read broker. Cloning [`Github`] only clones an `Arc`; it
//! creates no task and performs no I/O.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use fleet_core::Timestamp;
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, ETAG, USER_AGENT};
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper::body::{Frame, Incoming};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use rustls::{ClientConfig, RootCertStore};
use serde_json::Value;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep, sleep_until};

use crate::auth::{AuthState, Token, TokenSource};
use crate::error::GithubError;
use crate::etag::{CachedResponse, EtagCache};
use crate::quota::{Ledger, Pace, QuotaView, Resource, Snapshot, pace_for};
use crate::{Config, Lane};

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const REST_TIMEOUT: Duration = Duration::from_secs(15);
const GRAPHQL_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_TRANSIENT_RETRIES: usize = 3;
const MAX_SECONDARY_RETRIES: usize = 3;
// Port Canopy's primary-limit budget (`apps/desktop-app/src/main/lib/github-broker/index.ts:174,774-777`).
const MAX_PRIMARY_RETRIES: usize = 3;
const SECONDARY_BACKOFFS: [Duration; 3] = [
    Duration::from_secs(60),
    Duration::from_secs(120),
    Duration::from_secs(240),
];
const TRANSIENT_BACKOFFS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];
const START_WINDOW: Duration = Duration::from_secs(1);
const MAX_STARTS_PER_WINDOW: usize = 8;
// Bound suspended callers when many worktrees become due simultaneously.
const MAX_QUEUED_REQUESTS: usize = 4096;

type HttpsConnector = hyper_rustls::HttpsConnector<HttpConnector>;
type RequestBody = Full<Bytes>;
type UpstreamClient = Client<HttpsConnector, RequestBody>;
type PinnedRead<'a> = (&'a ReadToken, &'a (dyn Fn() -> bool + Sync));

/// Cheap cloneable handle to the shared GitHub broker.
#[derive(Clone)]
pub struct Github {
    inner: Arc<Inner>,
}

pub(crate) struct ReadToken {
    token: Token,
    generation: u64,
}

impl fmt::Debug for Github {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Github")
            .field(
                "generation",
                &self
                    .inner
                    .generation
                    .load(std::sync::atomic::Ordering::Relaxed),
            )
            .finish_non_exhaustive()
    }
}

/// Parsed response body plus headers. On 304, body and pagination headers come
/// from the credential-scoped cache.
#[derive(Debug, Clone)]
pub(crate) struct Response {
    pub(crate) body: Value,
    pub(crate) headers: HeaderMap,
    pub(crate) not_modified: bool,
}

/// Raw response capture for the opt-in fixture recorder. Never contains request
/// headers, request URLs, or credentials. Bodies remain in memory until scrubbed.
#[cfg(feature = "record")]
#[doc(hidden)]
pub struct RecordedResponse {
    pub resource: Resource,
    pub status: u16,
    pub headers: std::collections::BTreeMap<String, String>,
    pub body: Bytes,
}

#[cfg(feature = "record")]
impl fmt::Debug for RecordedResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecordedResponse")
            .field("resource", &self.resource)
            .field("status", &self.status)
            .field("body_bytes", &self.body.len())
            .finish_non_exhaustive()
    }
}

struct Inner {
    config: Config,
    token_source: Arc<dyn TokenSource>,
    client: Result<UpstreamClient, GithubError>,
    auth: Mutex<AuthCache>,
    auth_changed: Notify,
    generation: std::sync::atomic::AtomicU64,
    etags: Mutex<EtagCache>,
    quota: Mutex<Ledger>,
    admission: Arc<Admission>,
    spend: Mutex<SpendCounters>,
    #[cfg(feature = "record")]
    recorded: Mutex<VecDeque<RecordedResponse>>,
}

struct AuthCache {
    token: Option<Token>,
    state: AuthState,
    expires_at: Option<Instant>,
    refreshing: bool,
    epoch: u64,
}

struct AuthRefreshGuard {
    inner: Arc<Inner>,
    epoch: u64,
    armed: bool,
}

impl AuthRefreshGuard {
    fn new(inner: Arc<Inner>, epoch: u64) -> Self {
        Self {
            inner,
            epoch,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for AuthRefreshGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut auth = self.inner.auth.lock();
            if auth.epoch == self.epoch {
                auth.refreshing = false;
            }
            drop(auth);
            self.inner.auth_changed.notify_waiters();
        }
    }
}

impl Default for AuthCache {
    fn default() -> Self {
        Self {
            token: None,
            state: AuthState::NoToken,
            expires_at: None,
            refreshing: false,
            epoch: 0,
        }
    }
}

#[derive(Default)]
struct SpendCounters {
    window_start_ms: i64,
    requests: u64,
    by_caller_resource: HashMap<(&'static str, Resource), SpendBucket>,
    spent_by_resource: [u64; 2],
    latest_remaining: [Option<u64>; 2],
}

#[derive(Debug, Default)]
struct SpendBucket {
    requests: u64,
    points: u64,
    not_modified: u64,
}

impl Github {
    /// Creates an inert handle. The TLS client is configured synchronously;
    /// no request or credential lookup happens until a method is called.
    pub fn new(config: Config, token_source: Arc<dyn TokenSource>) -> Self {
        let client = build_client();
        Self {
            inner: Arc::new(Inner {
                etags: Mutex::new(EtagCache::new(config.etag_capacity)),
                config,
                token_source,
                client,
                auth: Mutex::new(AuthCache::default()),
                auth_changed: Notify::new(),
                generation: std::sync::atomic::AtomicU64::new(0),
                quota: Mutex::new(Ledger::default()),
                admission: Arc::new(Admission::default()),
                spend: Mutex::new(SpendCounters::default()),
                #[cfg(feature = "record")]
                recorded: Mutex::new(VecDeque::new()),
            }),
        }
    }

    /// Drain the bounded in-memory response tap. Only available with the
    /// explicitly enabled `record` feature; callers must scrub before writing.
    #[cfg(feature = "record")]
    #[doc(hidden)]
    pub fn take_recorded_responses(&self) -> Vec<RecordedResponse> {
        self.inner.recorded.lock().drain(..).collect()
    }

    #[cfg(feature = "record")]
    fn capture_response(&self, resource: Resource, raw: &RawResponse) {
        let headers = raw
            .headers
            .iter()
            .filter_map(|(name, value)| {
                let name = name.as_str();
                matches!(
                    name,
                    "etag"
                        | "x-ratelimit-limit"
                        | "x-ratelimit-remaining"
                        | "x-ratelimit-reset"
                        | "x-ratelimit-resource"
                        | "x-ratelimit-used"
                )
                .then(|| {
                    value
                        .to_str()
                        .ok()
                        .map(|value| (name.to_owned(), value.to_owned()))
                })
                .flatten()
            })
            .collect();
        let mut captured = self.inner.recorded.lock();
        // Retries must not accumulate unbounded response bodies during recording.
        if captured.len() == 16 {
            captured.pop_front();
        }
        captured.push_back(RecordedResponse {
            resource,
            status: raw.status.as_u16(),
            headers,
            body: raw.body.clone(),
        });
    }

    /// Broker configuration shared by REST and GraphQL callers.
    pub(crate) fn config(&self) -> &Config {
        &self.inner.config
    }

    /// Returns cached authentication state, resolving the source at most once
    /// per configured token-cache interval.
    pub async fn auth(&self) -> AuthState {
        self.resolve_auth().await
    }

    /// Returns the most recent unexpired GitHub quota headers.
    pub fn quota(&self) -> QuotaView {
        self.quota_view(Timestamp::now())
    }

    /// Current polling pace for a resource and lane.
    pub fn pace(&self, lane: Lane, resource: Resource) -> Pace {
        self.pace_at(resource, lane, Timestamp::now())
    }

    /// Pace for the given lane. Interactive work can spend the remaining quota
    /// down to zero; background work stops below ten percent.
    pub fn pace_for(&self, resource: Resource, lane: Lane, now: Timestamp) -> Pace {
        self.pace_at(resource, lane, now)
    }

    pub(crate) async fn read_token(&self) -> Result<ReadToken, GithubError> {
        if self.resolve_auth().await != AuthState::Ready {
            return Err(GithubError::NotAuthenticated);
        }
        let auth = self.inner.auth.lock();
        Ok(ReadToken {
            token: auth.token.clone().ok_or(GithubError::NotAuthenticated)?,
            generation: self.generation(),
        })
    }

    pub(crate) async fn read_page(
        &self,
        (read, current): PinnedRead<'_>,
        body: Value,
    ) -> Result<Response, GithubError> {
        let response = self
            .request_inner(
                (Method::POST, self.config().graphql_url.clone()),
                Some(body),
                None,
                Lane::Background,
                Resource::Graphql,
                Some((read, current)),
            )
            .await;
        if self.generation() != read.generation {
            return Err(GithubError::NotAuthenticated);
        }
        response
    }

    /// Sends one bounded GitHub request, with auth, cache, quota, pacing and
    /// retries shared by every clone of this handle.
    pub(crate) async fn request(
        &self,
        method: Method,
        url: String,
        body: Option<Value>,
        cache_key: Option<String>,
        lane: Lane,
        resource: Resource,
    ) -> Result<Response, GithubError> {
        self.request_inner((method, url), body, cache_key, lane, resource, None)
            .await
    }

    async fn request_inner(
        &self,
        (method, url): (Method, String),
        body: Option<Value>,
        cache_key: Option<String>,
        lane: Lane,
        resource: Resource,
        pinned: Option<PinnedRead<'_>>,
    ) -> Result<Response, GithubError> {
        if lane == Lane::Background {
            self.inner.admission.check_background(resource)?;
        }

        let request_body = body
            .map(|body| {
                serde_json::to_vec(&body).map(Bytes::from).map_err(|_| {
                    GithubError::InvalidResponse("request body encoding failed".into())
                })
            })
            .transpose()?
            .unwrap_or_default();
        if request_body.len() > MAX_RESPONSE_BYTES {
            return Err(GithubError::InvalidResponse(
                "request body exceeds 8 MiB limit".into(),
            ));
        }
        let caller = caller_target();
        let timeout = match resource {
            Resource::Core => REST_TIMEOUT,
            Resource::Graphql => GRAPHQL_TIMEOUT,
        };

        let mut transient_retry = 0;
        let mut secondary_retry = 0;
        let mut primary_retry = 0;
        let mut authentication_retry = false;
        let mut unconditional_after_304 = false;

        loop {
            let current;
            let read = if let Some((read, check)) = pinned {
                if self.resolve_auth().await != AuthState::Ready
                    || self.generation() != read.generation
                    || !check()
                {
                    return Err(GithubError::NotAuthenticated);
                }
                read
            } else {
                current = self.read_token().await?;
                &current
            };
            let generation = read.generation;

            if lane == Lane::Background {
                self.inner.admission.check_background(resource)?;
            }
            let admission = self.inner.admission.acquire(lane, resource).await?;
            if lane == Lane::Background
                && let Err(error) = self.inner.admission.check_background(resource)
            {
                drop(admission);
                return Err(error);
            }
            if generation != self.generation() {
                drop(admission);
                continue;
            }

            let etag_key = cache_key.as_ref().map(|key| format!("{generation}\0{key}"));
            let cached = if unconditional_after_304 {
                None
            } else {
                etag_key
                    .as_deref()
                    .and_then(|key| self.inner.etags.lock().get(key, Instant::now()))
            };
            if pinned.is_some_and(|(_, check)| !check()) {
                return Err(GithubError::NotAuthenticated);
            }
            let attempt = self
                .send_once(
                    &method,
                    &url,
                    &request_body,
                    cached.as_ref(),
                    &read.token,
                    timeout,
                )
                .await;

            let raw = match attempt {
                Ok(response) => response,
                Err(AttemptFailure::Timeout) => {
                    drop(admission);
                    Self::trace_attempt(caller, resource, None, None, "timeout");
                    if transient_retry < MAX_TRANSIENT_RETRIES {
                        sleep(jitter(TRANSIENT_BACKOFFS[transient_retry])).await;
                        transient_retry += 1;
                        continue;
                    }
                    return Err(GithubError::Timeout);
                }
                Err(AttemptFailure::Network) => {
                    drop(admission);
                    Self::trace_attempt(caller, resource, None, None, "network");
                    if transient_retry < MAX_TRANSIENT_RETRIES {
                        sleep(jitter(TRANSIENT_BACKOFFS[transient_retry])).await;
                        transient_retry += 1;
                        continue;
                    }
                    return Err(GithubError::Network("request failed".into()));
                }
                Err(AttemptFailure::TooLarge) => {
                    drop(admission);
                    Self::trace_attempt(caller, resource, None, None, "response_too_large");
                    return Err(GithubError::InvalidResponse(
                        "response body exceeds 8 MiB limit".into(),
                    ));
                }
                Err(AttemptFailure::InvalidResponse) => {
                    drop(admission);
                    Self::trace_attempt(caller, resource, None, None, "invalid_response");
                    return Err(GithubError::InvalidResponse(
                        "response body could not be read".into(),
                    ));
                }
            };

            if generation != self.generation() {
                continue;
            }
            #[cfg(feature = "record")]
            self.capture_response(resource, &raw);
            let status = raw.status;
            let header_remaining = header_u64(&raw.headers, "x-ratelimit-remaining");

            if status == StatusCode::NOT_MODIFIED {
                Self::trace_attempt(
                    caller,
                    resource,
                    Some(status.as_u16()),
                    header_remaining,
                    "response",
                );
                self.record_spend(caller, resource, None, None, true);
                if let Some(cached) = cached {
                    return Ok(Response {
                        body: cached.body,
                        headers: cached.headers,
                        not_modified: true,
                    });
                }
                if unconditional_after_304 {
                    return Err(GithubError::InvalidResponse(
                        "304 response had no cached representation".into(),
                    ));
                }
                unconditional_after_304 = true;
                continue;
            }

            self.if_current(generation, || {
                self.observe_quota(&raw.headers, resource, Timestamp::now());
            });
            if status.is_success()
                && let Some(key) = etag_key.as_deref()
            {
                self.inner.etags.lock().remove(key);
            }
            let parsed = match parse_json(&raw.body, status) {
                Ok(parsed) => parsed,
                Err(error) => {
                    Self::trace_attempt(
                        caller,
                        resource,
                        Some(status.as_u16()),
                        header_remaining,
                        "invalid_response",
                    );
                    self.record_spend(
                        caller,
                        resource,
                        header_remaining,
                        (resource == Resource::Core && status.is_success()).then_some(1),
                        false,
                    );
                    return Err(error);
                }
            };
            let graphql_quota = (resource == Resource::Graphql)
                .then(|| parse_graphql_quota(&parsed))
                .flatten();
            if let Some(quota) = graphql_quota {
                self.if_current(generation, || {
                    self.observe_graphql_quota(quota.snapshot, Timestamp::now());
                });
            }
            let remaining = if resource == Resource::Graphql {
                self.quota_view(Timestamp::now())
                    .graphql
                    .remaining
                    .or(header_remaining)
            } else {
                header_remaining
            };
            let cost = graphql_quota.and_then(|quota| quota.cost);
            Self::trace_attempt(
                caller,
                resource,
                Some(status.as_u16()),
                remaining,
                "response",
            );
            self.record_spend(
                caller,
                resource,
                remaining,
                cost.or_else(|| (resource == Resource::Core && status.is_success()).then_some(1)),
                false,
            );
            let mut message = response_message(&parsed);
            if message.is_empty() && !status.is_success() {
                message =
                    String::from_utf8_lossy(&raw.body[..raw.body.len().min(8192)]).into_owned();
            }
            let graphql_rate_limited =
                resource == Resource::Graphql && has_graphql_rate_limited(&parsed);
            let secondary_text = has_secondary_text(&message);

            if status.is_success() {
                if let Some(key) = etag_key
                    && !has_graphql_errors(&parsed)
                    && let Some(etag) = raw.headers.get(ETAG)
                {
                    self.inner.etags.lock().insert(
                        key,
                        etag.clone(),
                        parsed.clone(),
                        &raw.headers,
                        Instant::now(),
                    );
                }

                // Fleet fix to Canopy's base ordering (`rate-limit.ts:143-175`):
                // secondary-text matches first so abuse cooldowns stay global.
                let classification = if resource == Resource::Graphql && secondary_text {
                    Some(Self::classify_secondary(
                        &raw.headers,
                        resource,
                        secondary_retry,
                        Timestamp::now(),
                    ))
                } else if graphql_rate_limited {
                    Some(Self::classify_primary(
                        &raw.headers,
                        resource,
                        primary_retry,
                        Timestamp::now(),
                        graphql_reset(&parsed),
                        false,
                    ))
                } else {
                    None
                };
                if let Some(classification) = classification {
                    self.if_current(generation, || self.apply_rate_pause(classification));
                    let error = GithubError::RateLimited {
                        retry_at: classification.retry_at,
                        secondary: classification.secondary,
                    };
                    if lane == Lane::Background {
                        return Err(error);
                    }
                    if classification.secondary {
                        if secondary_retry >= MAX_SECONDARY_RETRIES {
                            return Err(error);
                        }
                        secondary_retry += 1;
                    } else {
                        if primary_retry >= MAX_PRIMARY_RETRIES {
                            return Err(error);
                        }
                        primary_retry += 1;
                    }
                    drop(admission);
                    sleep_until_timestamp(classification.retry_at).await;
                    continue;
                }

                return Ok(Response {
                    body: parsed,
                    headers: raw.headers,
                    not_modified: false,
                });
            }

            if status == StatusCode::UNAUTHORIZED {
                if !authentication_retry {
                    authentication_retry = true;
                    self.invalidate_authentication(generation);
                    if pinned.is_some() {
                        return Err(GithubError::NotAuthenticated);
                    }
                    continue;
                }
                self.reject_authentication(generation);
                return Err(GithubError::NotAuthenticated);
            }

            if matches!(
                status,
                StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
            ) {
                // 403/429 ordering follows Canopy `rate-limit.ts:164-180`: a
                // Retry-After is secondary; otherwise an empty bucket is primary.
                let classification = Self::classify_http_rate_limit(
                    status,
                    &raw.headers,
                    &message,
                    resource,
                    primary_retry,
                    secondary_retry,
                    Timestamp::now(),
                );
                if let Some(classification) = classification {
                    self.if_current(generation, || self.apply_rate_pause(classification));
                    let error = GithubError::RateLimited {
                        retry_at: classification.retry_at,
                        secondary: classification.secondary,
                    };
                    if lane == Lane::Background {
                        return Err(error);
                    }
                    if classification.secondary {
                        if secondary_retry >= MAX_SECONDARY_RETRIES {
                            return Err(error);
                        }
                        secondary_retry += 1;
                    } else {
                        if primary_retry >= MAX_PRIMARY_RETRIES {
                            return Err(error);
                        }
                        primary_retry += 1;
                    }
                    drop(admission);
                    sleep_until_timestamp(classification.retry_at).await;
                    continue;
                }
                return Err(GithubError::PermissionDenied);
            }

            if status == StatusCode::NOT_FOUND {
                return Err(GithubError::NotFound);
            }

            if status.is_server_error() {
                if transient_retry < MAX_TRANSIENT_RETRIES {
                    drop(admission);
                    sleep(jitter(TRANSIENT_BACKOFFS[transient_retry])).await;
                    transient_retry += 1;
                    continue;
                }
                return Err(GithubError::Server(status.as_u16()));
            }

            return Err(GithubError::InvalidResponse(
                "unexpected GitHub status".into(),
            ));
        }
    }

    fn if_current(&self, generation: u64, update: impl FnOnce()) {
        let _auth = self.inner.auth.lock();
        if self.generation() == generation {
            update();
        }
    }

    fn generation(&self) -> u64 {
        self.inner
            .generation
            .load(std::sync::atomic::Ordering::Acquire)
    }

    async fn resolve_auth(&self) -> AuthState {
        loop {
            let notified = self.inner.auth_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let refresh_epoch = {
                let mut auth = self.inner.auth.lock();
                let now = Instant::now();
                if auth.expires_at.is_some_and(|expires| expires > now) {
                    return auth.state;
                }
                if auth.refreshing {
                    None
                } else {
                    auth.refreshing = true;
                    Some(auth.epoch)
                }
            };
            let Some(refresh_epoch) = refresh_epoch else {
                notified.as_mut().await;
                continue;
            };

            let refresh = AuthRefreshGuard::new(Arc::clone(&self.inner), refresh_epoch);
            let resolved = self.inner.token_source.token().await;
            let (token, state) = match resolved {
                Ok(Some(token)) => (Some(token), AuthState::Ready),
                Ok(None) | Err(_) => (None, AuthState::NoToken),
            };
            let state_to_return = {
                let mut auth = self.inner.auth.lock();
                if auth.epoch == refresh_epoch {
                    let changed = auth.token != token;
                    if changed {
                        self.reset_generation();
                    }
                    auth.token = token;
                    auth.state = state;
                    auth.expires_at = Some(Instant::now() + self.inner.config.token_cache);
                    auth.refreshing = false;
                    Some(state)
                } else {
                    None
                }
            };
            refresh.disarm();
            self.inner.auth_changed.notify_waiters();
            if let Some(state) = state_to_return {
                return state;
            }
        }
    }

    fn invalidate_authentication(&self, generation: u64) {
        {
            let mut auth = self.inner.auth.lock();
            if self.generation() != generation {
                return;
            }
            auth.token = None;
            auth.state = AuthState::NoToken;
            auth.expires_at = None;
            auth.epoch = auth.epoch.saturating_add(1);
            auth.refreshing = false;
            self.reset_generation();
        }
        self.inner.auth_changed.notify_waiters();
    }

    fn reject_authentication(&self, generation: u64) {
        {
            let mut auth = self.inner.auth.lock();
            if self.generation() != generation {
                return;
            }
            auth.token = None;
            auth.state = AuthState::Rejected;
            auth.expires_at = Some(Instant::now() + self.inner.config.token_cache);
            auth.epoch = auth.epoch.saturating_add(1);
            auth.refreshing = false;
            self.reset_generation();
        }
        self.inner.auth_changed.notify_waiters();
    }

    fn reset_generation(&self) {
        self.inner
            .generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.inner.etags.lock().clear();
        self.inner.quota.lock().clear();
        self.inner.admission.clear_pauses();
    }

    fn observe_quota(&self, headers: &HeaderMap, request_resource: Resource, now: Timestamp) {
        let snapshot = self
            .inner
            .quota
            .lock()
            .observe(headers, request_resource, now);
        if let Some(snapshot) = snapshot {
            self.inner.admission.observe_quota(snapshot, now);
        }
    }

    fn observe_graphql_quota(&self, snapshot: Snapshot, now: Timestamp) {
        let snapshot = self.inner.quota.lock().observe_snapshot(snapshot, now);
        if let Some(snapshot) = snapshot {
            self.inner.admission.observe_quota(snapshot, now);
        }
    }

    fn quota_view(&self, now: Timestamp) -> QuotaView {
        let (core_pause, graphql_pause) = self.inner.admission.pause_view(now);
        self.inner.quota.lock().view(now, core_pause, graphql_pause)
    }

    fn pace_at(&self, resource: Resource, lane: Lane, now: Timestamp) -> Pace {
        let view = self.quota_view(now);
        let quota = match resource {
            Resource::Core => view.core,
            Resource::Graphql => view.graphql,
        };
        pace_for(quota, lane, now)
    }

    fn classify_http_rate_limit(
        status: StatusCode,
        headers: &HeaderMap,
        message: &str,
        resource: Resource,
        primary_retry: usize,
        secondary_retry: usize,
        now: Timestamp,
    ) -> Option<RateClassification> {
        if let Some(delay) = retry_after(headers, now) {
            return Some(RateClassification {
                retry_at: timestamp_after(now, delay.max(Duration::from_secs(1))),
                secondary: true,
                resource,
            });
        }
        let reset = header_timestamp(headers, "x-ratelimit-reset");
        if header_u64(headers, "x-ratelimit-remaining") == Some(0)
            && reset.is_some_and(|reset| reset > now)
        {
            return Some(Self::classify_primary(
                headers,
                resource,
                primary_retry,
                now,
                None,
                true,
            ));
        }
        if status == StatusCode::TOO_MANY_REQUESTS || has_secondary_text(message) {
            return Some(Self::classify_secondary(
                headers,
                resource,
                secondary_retry,
                now,
            ));
        }
        None
    }

    fn classify_secondary(
        headers: &HeaderMap,
        resource: Resource,
        retry_index: usize,
        now: Timestamp,
    ) -> RateClassification {
        let delay = retry_after(headers, now).map_or_else(
            || secondary_delay(retry_index),
            |delay| delay.max(Duration::from_secs(1)),
        );
        RateClassification {
            retry_at: timestamp_after(now, delay),
            secondary: true,
            resource,
        }
    }

    fn classify_primary(
        headers: &HeaderMap,
        resource: Resource,
        primary_retry: usize,
        now: Timestamp,
        body_reset: Option<Timestamp>,
        use_header_resource: bool,
    ) -> RateClassification {
        let reset = body_reset.or_else(|| header_timestamp(headers, "x-ratelimit-reset"));
        let retry_at = reset.filter(|reset| *reset > now).map_or_else(
            || timestamp_after(now, secondary_delay(primary_retry)),
            |reset| Timestamp(reset.0.saturating_add(1000)),
        );
        let resource = if use_header_resource {
            headers
                .get("x-ratelimit-resource")
                .and_then(|value| value.to_str().ok())
                .map_or(resource, Resource::from_header)
        } else {
            resource
        };
        RateClassification {
            retry_at,
            secondary: false,
            resource,
        }
    }

    fn apply_rate_pause(&self, classification: RateClassification) {
        if classification.secondary {
            self.inner.admission.pause_all(classification.retry_at);
        } else {
            self.inner
                .admission
                .pause_resource(classification.resource, classification.retry_at);
        }
    }

    fn record_spend(
        &self,
        caller: &'static str,
        resource: Resource,
        remaining: Option<u64>,
        points: Option<u64>,
        not_modified: bool,
    ) {
        let now = Timestamp::now();
        let window_start = now.0.div_euclid(3_600_000) * 3_600_000;
        let mut counters = self.inner.spend.lock();
        if counters.window_start_ms == 0 {
            counters.window_start_ms = window_start;
        } else if window_start > counters.window_start_ms {
            tracing::info!(
                window_start_ms = counters.window_start_ms,
                requests = counters.requests,
                by_caller_resource = ?counters.by_caller_resource,
                spent_core = counters.spent_by_resource[Resource::Core.index()],
                spent_graphql = counters.spent_by_resource[Resource::Graphql.index()],
                remaining_core = counters.latest_remaining[Resource::Core.index()],
                remaining_graphql = counters.latest_remaining[Resource::Graphql.index()],
                "github.hourly_spend"
            );
            counters.window_start_ms = window_start;
            counters.requests = 0;
            counters.by_caller_resource.clear();
            counters.spent_by_resource = [0, 0];
            counters.latest_remaining = [None, None];
        }
        counters.requests = counters.requests.saturating_add(1);
        let bucket = counters
            .by_caller_resource
            .entry((caller, resource))
            .or_default();
        bucket.requests = bucket.requests.saturating_add(1);
        if not_modified {
            bucket.not_modified = bucket.not_modified.saturating_add(1);
        }
        if let Some(points) = points {
            bucket.points = bucket.points.saturating_add(points);
            counters.spent_by_resource[resource.index()] =
                counters.spent_by_resource[resource.index()].saturating_add(points);
        }
        if let Some(remaining) = remaining {
            counters.latest_remaining[resource.index()] = Some(remaining);
        }
    }

    fn trace_attempt(
        caller: &'static str,
        resource: Resource,
        status: Option<u16>,
        remaining: Option<u64>,
        result: &'static str,
    ) {
        tracing::trace!(
            caller,
            resource = resource.header_name(),
            status,
            remaining,
            result,
            "github.request"
        );
    }

    async fn send_once(
        &self,
        method: &Method,
        url: &str,
        body: &Bytes,
        cached: Option<&CachedResponse>,
        token: &Token,
        timeout: Duration,
    ) -> Result<RawResponse, AttemptFailure> {
        let client = self
            .inner
            .client
            .as_ref()
            .map_err(|_| AttemptFailure::InvalidResponse)?;
        let uri = url
            .parse::<Uri>()
            .map_err(|_| AttemptFailure::InvalidResponse)?;
        if uri
            .scheme_str()
            .is_none_or(|scheme| scheme != "https" && scheme != "http")
            || uri.authority().is_none()
        {
            return Err(AttemptFailure::InvalidResponse);
        }
        let mut builder = Request::builder()
            .method(method.clone())
            .uri(uri)
            .header(ACCEPT, "application/vnd.github+json")
            .header(USER_AGENT, self.inner.config.user_agent.as_str())
            .header("x-github-api-version", "2022-11-28");
        if !body.is_empty() {
            builder = builder.header(CONTENT_TYPE, "application/json");
        }
        if let Some(cached) = cached {
            builder = builder.header(http::header::IF_NONE_MATCH, cached.etag.clone());
        }
        let mut authorization = HeaderValue::from_str(&format!("Bearer {}", token.expose_secret()))
            .map_err(|_| AttemptFailure::InvalidResponse)?;
        authorization.set_sensitive(true);
        let request = builder
            .header(AUTHORIZATION, authorization)
            .body(Full::new(body.clone()))
            .map_err(|_| AttemptFailure::InvalidResponse)?;

        let response = tokio::time::timeout(timeout, async {
            let response = client
                .request(request)
                .await
                .map_err(|_| AttemptFailure::Network)?;
            read_response(response).await
        })
        .await
        .map_err(|_| AttemptFailure::Timeout)??;
        Ok(response)
    }
}

struct RawResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

#[derive(Debug)]
enum AttemptFailure {
    Timeout,
    Network,
    TooLarge,
    InvalidResponse,
}

async fn read_response(response: http::Response<Incoming>) -> Result<RawResponse, AttemptFailure> {
    let (parts, mut body) = response.into_parts();
    let mut bytes = BytesMut::with_capacity(
        parts
            .headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|length| length.parse::<usize>().ok())
            .filter(|length| *length <= MAX_RESPONSE_BYTES)
            .unwrap_or(0)
            .min(MAX_RESPONSE_BYTES),
    );
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| AttemptFailure::Network)?;
        if let Some(data) = frame_data(&frame) {
            if bytes.len().saturating_add(data.len()) > MAX_RESPONSE_BYTES {
                return Err(AttemptFailure::TooLarge);
            }
            bytes.extend_from_slice(data);
        }
    }
    Ok(RawResponse {
        status: parts.status,
        headers: parts.headers,
        body: bytes.freeze(),
    })
}

fn frame_data(frame: &Frame<Bytes>) -> Option<&Bytes> {
    frame.data_ref()
}

async fn sleep_until_timestamp(until: Timestamp) {
    let now = Timestamp::now();
    let delay = Duration::from_millis(u64::try_from(until.0.saturating_sub(now.0)).unwrap_or(0));
    sleep(delay).await;
}

fn parse_json(body: &[u8], status: StatusCode) -> Result<Value, GithubError> {
    if body.is_empty() {
        return Ok(Value::Null);
    }
    match serde_json::from_slice(body) {
        Ok(value) => Ok(value),
        Err(_) if !status.is_success() => Ok(Value::Null),
        Err(_) => Err(GithubError::InvalidResponse(
            "response was not valid JSON".into(),
        )),
    }
}

fn response_message(value: &Value) -> String {
    let mut messages = Vec::new();
    if let Some(message) = value.get("message").and_then(Value::as_str) {
        messages.push(message);
    }
    if let Some(errors) = value.get("errors").and_then(Value::as_array) {
        for error in errors {
            if let Some(message) = error.get("message").and_then(Value::as_str) {
                messages.push(message);
            }
        }
    }
    messages.join(" ")
}

fn has_graphql_code(value: &Value, expected: &str) -> bool {
    value
        .get("errors")
        .and_then(Value::as_array)
        .is_some_and(|errors| {
            errors.iter().any(|error| {
                error
                    .get("extensions")
                    .and_then(|extensions| extensions.get("code"))
                    .and_then(Value::as_str)
                    .is_some_and(|code| code.eq_ignore_ascii_case(expected))
            })
        })
}

fn has_graphql_rate_limited(value: &Value) -> bool {
    has_graphql_code(value, "RATE_LIMITED")
        || value
            .get("errors")
            .and_then(Value::as_array)
            .is_some_and(|errors| {
                errors.iter().any(|error| {
                    error.get("type").and_then(Value::as_str) == Some("RATE_LIMITED")
                        || error
                            .get("message")
                            .and_then(Value::as_str)
                            .is_some_and(|message| {
                                message.to_ascii_uppercase().contains("RATE_LIMITED")
                            })
                })
            })
}

fn has_graphql_errors(value: &Value) -> bool {
    value
        .get("errors")
        .and_then(Value::as_array)
        .is_some_and(|errors| !errors.is_empty())
}

fn has_secondary_text(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    [
        "secondary rate limit",
        "abuse detection",
        "temporarily blocked",
        "please wait a few minutes",
        "submitted too quickly",
    ]
    .iter()
    .any(|pattern| message.contains(pattern))
}

#[derive(Debug, Clone, Copy)]
struct RateClassification {
    retry_at: Timestamp,
    secondary: bool,
    resource: Resource,
}

#[derive(Debug, Clone, Copy)]
struct GraphqlQuota {
    snapshot: Snapshot,
    cost: Option<u64>,
}

fn parse_graphql_quota(value: &Value) -> Option<GraphqlQuota> {
    let rate_limit = value.get("data")?.get("rateLimit")?;
    let remaining = rate_limit.get("remaining")?.as_u64()?;
    let reset = rate_limit
        .get("resetAt")?
        .as_str()
        .and_then(crate::timestamp::parse)?;
    Some(GraphqlQuota {
        snapshot: Snapshot {
            resource: Resource::Graphql,
            limit: rate_limit.get("limit").and_then(Value::as_u64),
            remaining: Some(remaining),
            reset,
        },
        cost: rate_limit.get("cost").and_then(Value::as_u64),
    })
}

fn graphql_reset(value: &Value) -> Option<Timestamp> {
    value
        .get("data")?
        .get("rateLimit")?
        .get("resetAt")?
        .as_str()
        .and_then(crate::timestamp::parse)
}

fn secondary_delay(index: usize) -> Duration {
    let base = SECONDARY_BACKOFFS[index.min(SECONDARY_BACKOFFS.len() - 1)];
    scale_duration(base, 100, 120)
}

fn jitter(base: Duration) -> Duration {
    scale_duration(base, 80, 120)
}

fn scale_duration(base: Duration, min_percent: u64, max_percent: u64) -> Duration {
    let range = max_percent - min_percent + 1;
    let ceiling = u64::MAX - u64::MAX % range;
    let sample = loop {
        let sample = rand::random::<u64>();
        if sample < ceiling {
            break min_percent + sample % range;
        }
    };
    let millis = base
        .as_millis()
        .saturating_mul(u128::from(sample))
        .div_euclid(100);
    Duration::from_millis(u64::try_from(millis).unwrap_or(u64::MAX))
}

fn retry_after(headers: &HeaderMap, now: Timestamp) -> Option<Duration> {
    let value = headers.get("retry-after")?.to_str().ok()?;
    if let Ok(seconds) = value.trim().parse::<u64>() {
        return Some(Duration::from_millis(seconds.saturating_mul(1000)));
    }
    let retry_at = parse_http_date(value)?;
    Some(Duration::from_millis(
        u64::try_from(retry_at.0.saturating_sub(now.0)).unwrap_or(0),
    ))
}

fn parse_http_date(value: &str) -> Option<Timestamp> {
    let (_, date) = value.split_once(", ")?;
    let mut fields = date.split_ascii_whitespace();
    let day = fields.next()?.parse::<i64>().ok()?;
    let month = match fields.next()? {
        "Jan" => 1_i64,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year = fields.next()?.parse::<i64>().ok()?;
    if !(1601..=9999).contains(&year) {
        return None;
    }
    let mut clock = fields.next()?.split(':');
    let hour = clock.next()?.parse::<i64>().ok()?;
    let minute = clock.next()?.parse::<i64>().ok()?;
    let second = clock.next()?.parse::<i64>().ok()?;
    if clock.next().is_some() || fields.next()? != "GMT" || fields.next().is_some() {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=days_in_month).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=60).contains(&second)
    {
        return None;
    }

    // Gregorian days from civil date, without platform-specific libc calls or
    // a date dependency.
    let adjusted_year = year - i64::from(month <= 2);
    let era = adjusted_year.div_euclid(400);
    let year_of_era = adjusted_year - era * 400;
    let shifted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * shifted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let unix_days = era * 146_097 + day_of_era - 719_468;
    let seconds = ((unix_days * 24 + hour) * 60 + minute) * 60 + second;
    Some(Timestamp(seconds.saturating_mul(1000)))
}

fn timestamp_after(now: Timestamp, duration: Duration) -> Timestamp {
    Timestamp(
        now.0
            .saturating_add(i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)),
    )
}

fn header_u64(headers: &HeaderMap, name: &'static str) -> Option<u64> {
    headers.get(name)?.to_str().ok()?.parse().ok()
}

fn header_timestamp(headers: &HeaderMap, name: &'static str) -> Option<Timestamp> {
    let seconds = header_u64(headers, name)?;
    let milliseconds = seconds.saturating_mul(1000).min(i64::MAX as u64);
    i64::try_from(milliseconds).ok().map(Timestamp)
}

fn caller_target() -> &'static str {
    tracing::Span::current()
        .metadata()
        .map_or("unknown", |metadata| metadata.target())
}

fn build_client() -> Result<UpstreamClient, GithubError> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|_| GithubError::InvalidResponse("TLS setup failed".into()))?
            .with_root_certificates(roots)
            .with_no_client_auth();

    let mut http = HttpConnector::new();
    http.enforce_http(false);
    http.set_nodelay(true);
    http.set_connect_timeout(Some(Duration::from_secs(10)));
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_tls_config(tls)
        .https_or_http()
        .enable_http1()
        .wrap_connector(http);
    Ok(Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(16)
        .build(connector))
}

#[derive(Default)]
struct Admission {
    state: Mutex<AdmissionState>,
    changed: Notify,
}

#[derive(Default)]
struct AdmissionState {
    queues: [VecDeque<Waiter>; 2],
    starts: VecDeque<Instant>,
    active_rest: usize,
    active_graphql: usize,
    next_id: u64,
    global_pause: Option<Timestamp>,
    // Explicit primary-limit pause set by the HTTP/GraphQL classifier.
    resource_pause: [Option<Timestamp>; 2],
    // Snapshot-derived pause, which a later nonzero quota snapshot may clear.
    quota_pause: [Option<Timestamp>; 2],
    background_pause: [Option<Timestamp>; 2],
}

struct Waiter {
    id: u64,
    resource: Resource,
    send: oneshot::Sender<Result<AdmissionPermit, GithubError>>,
}

struct QueueTicket {
    admission: Arc<Admission>,
    id: u64,
    queued: bool,
}

impl Drop for QueueTicket {
    fn drop(&mut self) {
        if self.queued {
            self.admission.cancel(self.id);
        }
    }
}

struct AdmissionPermit {
    admission: Arc<Admission>,
    resource: Resource,
    active: bool,
}

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        if self.active {
            self.admission.release(self.resource);
        }
    }
}

impl Admission {
    fn check_background(&self, resource: Resource) -> Result<(), GithubError> {
        let now = Timestamp::now();
        let state = self.state.lock();
        state
            .background_retry_at(resource, now)
            .map_or(Ok(()), |(retry_at, secondary)| {
                Err(GithubError::RateLimited {
                    retry_at,
                    secondary,
                })
            })
    }

    async fn acquire(
        self: &Arc<Self>,
        lane: Lane,
        resource: Resource,
    ) -> Result<AdmissionPermit, GithubError> {
        let (id, mut receiver) = {
            let mut state = self.state.lock();
            let now = Timestamp::now();
            if lane == Lane::Background
                && let Some((retry_at, secondary)) = state.background_retry_at(resource, now)
            {
                return Err(GithubError::RateLimited {
                    retry_at,
                    secondary,
                });
            }
            let queued = state.queues.iter().map(VecDeque::len).sum::<usize>();
            if queued >= MAX_QUEUED_REQUESTS {
                return Err(GithubError::Network("admission queue is full".into()));
            }
            state.next_id = state.next_id.wrapping_add(1);
            let id = state.next_id;
            let (send, receiver) = oneshot::channel();
            state.queues[lane_index(lane)].push_back(Waiter { id, resource, send });
            pump(self, &mut state);
            (id, receiver)
        };
        let mut ticket = QueueTicket {
            admission: Arc::clone(self),
            id,
            queued: true,
        };

        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let deadline = {
                let mut state = self.state.lock();
                pump(self, &mut state);
                next_wakeup(&state)
            };
            tokio::select! {
                result = &mut receiver => {
                    ticket.queued = false;
                    match result {
                        Ok(Ok(permit)) => return Ok(permit),
                        Ok(Err(error)) => return Err(error),
                        Err(_) => return Err(GithubError::Network("admission closed".into())),
                    }
                }
                () = &mut notified => {}
                () = wait_until(deadline), if deadline.is_some() => {}
            }
        }
    }

    fn cancel(self: &Arc<Self>, id: u64) {
        let mut state = self.state.lock();
        for queue in &mut state.queues {
            queue.retain(|waiter| waiter.id != id);
        }
        pump(self, &mut state);
        self.changed.notify_waiters();
    }

    fn release(self: &Arc<Self>, resource: Resource) {
        let mut state = self.state.lock();
        match resource {
            Resource::Core => state.active_rest = state.active_rest.saturating_sub(1),
            Resource::Graphql => state.active_graphql = state.active_graphql.saturating_sub(1),
        }
        pump(self, &mut state);
        self.changed.notify_waiters();
    }

    fn pause_all(self: &Arc<Self>, until: Timestamp) {
        let mut state = self.state.lock();
        state.global_pause =
            max_timestamp(future(state.global_pause, Timestamp::now()), Some(until));
        pump(self, &mut state);
        self.changed.notify_waiters();
    }

    fn pause_resource(self: &Arc<Self>, resource: Resource, until: Timestamp) {
        let mut state = self.state.lock();
        state.resource_pause[resource.index()] = max_timestamp(
            future(state.resource_pause[resource.index()], Timestamp::now()),
            Some(until),
        );
        pump(self, &mut state);
        self.changed.notify_waiters();
    }

    fn observe_quota(self: &Arc<Self>, snapshot: Snapshot, now: Timestamp) {
        let mut state = self.state.lock();
        let index = snapshot.resource.index();
        let is_empty = snapshot.remaining == Some(0);
        let background_stopped =
            snapshot
                .limit
                .zip(snapshot.remaining)
                .is_some_and(|(limit, remaining)| {
                    limit > 0 && u128::from(remaining) * 10 < u128::from(limit)
                });
        if is_empty {
            state.quota_pause[index] = max_timestamp(
                future(state.quota_pause[index], now),
                Some(Timestamp(snapshot.reset.0.saturating_add(1000))),
            );
        } else {
            state.quota_pause[index] = None;
        }
        state.background_pause[index] = background_stopped.then_some(snapshot.reset);
        pump(self, &mut state);
        self.changed.notify_waiters();
    }

    fn clear_pauses(self: &Arc<Self>) {
        let mut state = self.state.lock();
        state.global_pause = None;
        state.resource_pause = [None, None];
        state.quota_pause = [None, None];
        state.background_pause = [None, None];
        pump(self, &mut state);
        self.changed.notify_waiters();
    }

    fn pause_view(&self, now: Timestamp) -> (Option<Timestamp>, Option<Timestamp>) {
        let state = self.state.lock();
        (
            state.effective_pause(Resource::Core, now),
            state.effective_pause(Resource::Graphql, now),
        )
    }
}

impl AdmissionState {
    fn effective_pause(&self, resource: Resource, now: Timestamp) -> Option<Timestamp> {
        let resource_pause = future(self.resource_pause[resource.index()], now);
        let quota_pause = future(self.quota_pause[resource.index()], now);
        let global_pause = future(self.global_pause, now);
        max_timestamp(max_timestamp(resource_pause, quota_pause), global_pause)
    }

    fn background_retry_at(&self, resource: Resource, now: Timestamp) -> Option<(Timestamp, bool)> {
        if let Some(until) = future(self.global_pause, now) {
            return Some((until, true));
        }
        if let Some(until) = max_timestamp(
            future(self.resource_pause[resource.index()], now),
            future(self.quota_pause[resource.index()], now),
        ) {
            return Some((until, false));
        }
        future(self.background_pause[resource.index()], now).map(|until| (until, false))
    }

    fn eligible(&self, waiter: &Waiter, now: Timestamp) -> bool {
        if self.effective_pause(waiter.resource, now).is_some() {
            return false;
        }
        match waiter.resource {
            Resource::Core => self.active_rest < 2,
            Resource::Graphql => self.active_graphql < 1,
        }
    }
}

fn pump(admission: &Arc<Admission>, state: &mut AdmissionState) {
    let now = Instant::now();
    while state
        .starts
        .front()
        .is_some_and(|started| now.saturating_duration_since(*started) >= START_WINDOW)
    {
        state.starts.pop_front();
    }

    let wall_now = Timestamp::now();
    let mut index = 0;
    while index < state.queues[1].len() {
        let paused = state.queues[1]
            .get(index)
            .and_then(|waiter| state.background_retry_at(waiter.resource, wall_now));
        if let Some((retry_at, secondary)) = paused {
            if let Some(waiter) = state.queues[1].remove(index) {
                let _ = waiter.send.send(Err(GithubError::RateLimited {
                    retry_at,
                    secondary,
                }));
            }
        } else {
            index += 1;
        }
    }

    while state.starts.len() < MAX_STARTS_PER_WINDOW {
        let candidate = [0, 1].into_iter().find_map(|queue_index| {
            state.queues[queue_index]
                .iter()
                .position(|waiter| state.eligible(waiter, wall_now))
                .map(|position| (queue_index, position))
        });
        let Some((queue_index, position)) = candidate else {
            break;
        };
        let Some(waiter) = state.queues[queue_index].remove(position) else {
            continue;
        };
        match waiter.resource {
            Resource::Core => state.active_rest += 1,
            Resource::Graphql => state.active_graphql += 1,
        }
        state.starts.push_back(now);
        let permit = AdmissionPermit {
            admission: Arc::clone(admission),
            resource: waiter.resource,
            active: true,
        };
        if let Err(Ok(mut permit)) = waiter.send.send(Ok(permit)) {
            permit.active = false;
            match waiter.resource {
                Resource::Core => state.active_rest = state.active_rest.saturating_sub(1),
                Resource::Graphql => state.active_graphql = state.active_graphql.saturating_sub(1),
            }
            state.starts.pop_back();
        }
    }
}

fn next_wakeup(state: &AdmissionState) -> Option<Instant> {
    let wall_now = Timestamp::now();
    let quota_deadline = state
        .queues
        .iter()
        .flatten()
        .filter_map(|waiter| state.effective_pause(waiter.resource, wall_now))
        .map(|timestamp| instant_after(timestamp, wall_now));
    let rate_deadline = if state.starts.len() >= MAX_STARTS_PER_WINDOW {
        state.starts.front().map(|started| *started + START_WINDOW)
    } else {
        None
    };
    quota_deadline.chain(rate_deadline).min()
}

fn instant_after(timestamp: Timestamp, now: Timestamp) -> Instant {
    Instant::now()
        + Duration::from_millis(u64::try_from(timestamp.0.saturating_sub(now.0)).unwrap_or(0))
}

async fn wait_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(deadline).await;
    } else {
        std::future::pending::<()>().await;
    }
}

fn lane_index(lane: Lane) -> usize {
    match lane {
        Lane::Interactive => 0,
        Lane::Background => 1,
    }
}

fn max_timestamp(left: Option<Timestamp>, right: Option<Timestamp>) -> Option<Timestamp> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (left, right) => left.or(right),
    }
}

fn future(until: Option<Timestamp>, now: Timestamp) -> Option<Timestamp> {
    until.filter(|until| *until > now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::StaticToken;

    #[tokio::test]
    async fn view_rechecks_after_waiting_for_a_lane() -> Result<(), GithubError> {
        use std::sync::atomic::{AtomicBool, Ordering};

        let github = Github::new(
            Config {
                graphql_url: String::new(),
                ..Config::default()
            },
            Arc::new(StaticToken(Some(Token::new("fixture")))),
        );
        let admission = &github.inner.admission;
        let held = admission
            .acquire(Lane::Background, Resource::Graphql)
            .await?;
        let repo = crate::RepoId::new("acme", "widgets");
        let fields = ["title".into()];
        let active = AtomicBool::new(true);
        let check = || active.load(Ordering::Relaxed);
        let mut read = std::pin::pin!(github.pr_view(&repo, 42, &fields, &check));
        tokio::select! {
            biased;
            result = &mut read => panic!("read did not queue: {result:?}"),
            () = std::future::ready(()) => {}
        }
        assert_eq!(
            admission.state.lock().queues[lane_index(Lane::Background)].len(),
            1
        );
        active.store(false, Ordering::Relaxed);
        tokio::select! {
            biased;
            result = github.pr_view(&repo, 42, &fields, &check) => {
                assert_eq!(result, Err(GithubError::NotAuthenticated));
            }
            () = std::future::ready(()) => panic!("stale read entered the queue"),
        }
        drop(held);
        assert_eq!(read.await, Err(GithubError::NotAuthenticated));
        Ok(())
    }

    #[test]
    fn hourly_spend_tracks_not_modified_responses_and_graphql_cost() {
        let github = Github::new(Config::default(), Arc::new(StaticToken(None)));
        github.record_spend("rest.gate", Resource::Core, Some(80), Some(1), false);
        github.record_spend("rest.gate", Resource::Core, Some(80), None, true);
        github.record_spend("graphql.sweep", Resource::Graphql, Some(40), Some(7), false);

        let spend = github.inner.spend.lock();
        assert_eq!(spend.requests, 3);
        assert_eq!(spend.spent_by_resource, [1, 7]);
        let rest = spend
            .by_caller_resource
            .get(&("rest.gate", Resource::Core))
            .expect("REST spend bucket");
        assert_eq!(rest.requests, 2);
        assert_eq!(rest.not_modified, 1);
        assert_eq!(rest.points, 1);
        let graphql = spend
            .by_caller_resource
            .get(&("graphql.sweep", Resource::Graphql))
            .expect("GraphQL spend bucket");
        assert_eq!(graphql.requests, 1);
        assert_eq!(graphql.points, 7);
        assert_eq!(graphql.not_modified, 0);
    }

    #[test]
    fn retry_after_dates_bound_years_before_timestamp_arithmetic() {
        assert!(parse_http_date("Mon, 01 Jan 9999 00:00:00 GMT").is_some());
        assert_eq!(parse_http_date("Mon, 01 Jan 10000 00:00:00 GMT"), None);
        assert_eq!(parse_http_date("Mon, 01 Jan 1600 00:00:00 GMT"), None);
    }
}
