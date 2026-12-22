//! The request path: authorize the route token, validate the path, rewrite the
//! request, stream it upstream, and stream the response back.
//!
//! Neither direction buffers by default: request and response bodies are
//! wrapped in [`CountingBody`] and handed to hyper frame by frame, so SSE
//! events reach the harness as the upstream emits them and a slow side
//! back-pressures the other through the sockets' flow control. A request body
//! a route must replay or rewrite is held in
//! memory against the gateway-wide byte budget (`max_buffered_bytes`), and a
//! request that cannot reserve space streams through instead. Bodies crossing
//! the per-request replay limit chain the collected frames to the unread stream;
//! required cache-control rewrites keep an explicit 413 above that limit.
//! Error responses on credentialed routes use bounded inspection before forwarding.

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

use bytes::Bytes;
use fleet_core::endpoint::EndpointApi;
use futures::StreamExt as _;
use http::header::{
    AUTHORIZATION, CONNECTION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderMap,
    HeaderName, HeaderValue, ORIGIN, TRANSFER_ENCODING, WWW_AUTHENTICATE,
};
use http::uri::PathAndQuery;
use http::{Method, Request, Response, StatusCode, Uri, Version};
use http_body_util::{BodyExt as _, Full, StreamBody};
use hyper::body::{Body as _, Incoming};
use memchr::memmem::Finder;
use serde::de::{self, DeserializeSeed, Visitor};
use serde_json::{Map, Value, json};
use tokio::sync::OwnedSemaphorePermit;

use crate::body::{
    BoxError, CountingBody, Direction, InFlight, Meter, ProxyBody, ReplayPrefix, ReqBody,
};
use crate::credential::{Credential, CredentialLookup};
use crate::path::{PathError, split_route, validate_rest};
use crate::retry::{RETRYABLE_STATUSES, retry_after};
use crate::route::{RequestTiming, RouteInner};
use crate::state::Shared;

/// Headers that are per-connection, or that carry the harness's own
/// credential (replaced by the real one).
fn is_dropped_request_header(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "authorization"
            | "x-api-key"
            | "x-goog-api-key"
    ) || ACCOUNT_SELECTING_HEADERS.contains(&name)
}

/// Harness-sent headers that pick *which account/org/project* the upstream
/// bills or authorizes, independent of the bearer token. The injected
/// credential belongs to one account; a harness-supplied selector for another
/// would be honoured by the upstream, so these are removed. A route that wants
/// one sets it explicitly in `static_headers` (applied after stripping).
/// `chatgpt-account-id`, `openai-organization`, `openai-project`: `OpenAI`
/// account, org and project selectors. `anthropic-organization-id`,
/// `x-organization-uuid`: the org selectors Claude clients send alongside
/// OAuth tokens.
const ACCOUNT_SELECTING_HEADERS: [&str; 5] = [
    "chatgpt-account-id",
    "openai-organization",
    "openai-project",
    "anthropic-organization-id",
    "x-organization-uuid",
];

const GEMINI_CALLER_HEADERS: &[&str] = &[
    "accept",
    "accept-encoding",
    "content-encoding",
    "content-length",
    "content-type",
    "user-agent",
    "x-goog-api-client",
];

/// Constant-time equality (length is not secret: route tokens are fixed-size).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Whether the request presents `token` as `Authorization: Bearer <token>` or
/// `x-api-key` / `x-goog-api-key`. Every presented value is compared (no early exit on
/// the first match) so timing does not depend on which header matched.
fn presents_token(headers: &HeaderMap, token: &str) -> bool {
    let mut ok = false;
    for value in headers.get_all(http::header::AUTHORIZATION) {
        let raw = value.as_bytes();
        let matched = raw.split_at_checked(7).is_some_and(|(scheme, rest)| {
            scheme.eq_ignore_ascii_case(b"bearer ") && ct_eq(rest, token.as_bytes())
        });
        ok |= matched;
    }
    for name in ["x-api-key", "x-goog-api-key"] {
        for value in headers.get_all(name) {
            ok |= ct_eq(value.as_bytes(), token.as_bytes());
        }
    }
    ok
}

fn is_hop_by_hop_response_header(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn strip_credential_headers(headers: &mut HeaderMap, secret: &Finder<'_>) {
    let names: Vec<_> = headers
        .keys()
        .filter(|name| {
            name.as_str()
                .as_bytes()
                .windows(secret.needle().len())
                .any(|window| window.eq_ignore_ascii_case(secret.needle()))
                || headers
                    .get_all(*name)
                    .iter()
                    .any(|value| secret.find(value.as_bytes()).is_some())
        })
        .cloned()
        .collect();
    for name in names {
        headers.remove(name);
    }
}

fn identity_encoded(headers: &HeaderMap) -> bool {
    !headers.contains_key(CONTENT_ENCODING)
        && headers.get_all(TRANSFER_ENCODING).iter().all(|value| {
            value.to_str().is_ok_and(|value| {
                value
                    .split(',')
                    .all(|coding| coding.trim().eq_ignore_ascii_case("chunked"))
            })
        })
}

#[derive(Clone, Copy)]
struct CredentialFreeJson<'a>(&'a dyn Fn(&str) -> bool);

impl CredentialFreeJson<'_> {
    fn check<E: de::Error>(self, decoded: &str) -> Result<(), E> {
        if !(self.0)(decoded) {
            return Err(E::custom("credential in upstream JSON"));
        }
        Ok(())
    }
}

impl<'de> DeserializeSeed<'de> for CredentialFreeJson<'_> {
    type Value = Value;

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for CredentialFreeJson<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("JSON without the upstream credential")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> {
        self.check(value)?;
        Ok(value.into())
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = seq.next_element_seed(self)? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut values = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            self.check(&key)?;
            values.insert(key, map.next_value_seed(self)?);
        }
        Ok(Value::Object(values))
    }
}

fn checked_error_json(bytes: &[u8], allowed: &dyn Fn(&str) -> bool) -> Option<Vec<u8>> {
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let value = CredentialFreeJson(allowed)
        .deserialize(&mut deserializer)
        .ok()?;
    deserializer.end().ok()?;
    serde_json::to_vec(&value).ok()
}

fn remove_body_metadata(headers: &mut HeaderMap) {
    for name in [
        "content-length",
        "content-encoding",
        "content-range",
        "content-md5",
        "content-digest",
        "repr-digest",
        "digest",
        "etag",
    ] {
        headers.remove(name);
    }
}

/// Header names listed in `Connection: a, b` (they are hop-by-hop too).
fn connection_nominated(headers: &HeaderMap) -> Vec<HeaderName> {
    headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|t| HeaderName::from_bytes(t.trim().as_bytes()).ok())
        .collect()
}

fn local_response(status: StatusCode, code: &str, message: &str) -> Response<ProxyBody> {
    let body = json!({
        "error": { "type": "fleet_gateway_error", "code": code, "message": message }
    });
    let mut response = Response::new(ProxyBody::local(
        serde_json::to_vec(&body).unwrap_or_default(),
    ));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn mcp_auth_body(message: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "error": "fleet_auth_required",
        "message": message,
    }))
    .unwrap_or_default()
}

fn mcp_auth_response(status: StatusCode, message: &str) -> Response<ProxyBody> {
    let body = mcp_auth_body(message);
    let length = body.len();
    let mut response = Response::new(ProxyBody::local(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
        .headers_mut()
        .insert(CONTENT_LENGTH, HeaderValue::from(length));
    response
}

fn mcp_auth_reject(meter: &Meter, status: StatusCode, message: &str) -> Response<ProxyBody> {
    meter.status(status.as_u16());
    mcp_auth_response(status, message)
}

fn valid_mcp_host(headers: &HeaderMap, shared: &Shared) -> bool {
    let mut hosts = headers.get_all(HOST).iter();
    let Some(host) = hosts.next() else {
        return false;
    };
    hosts.next().is_none()
        && (host
            .as_bytes()
            .eq_ignore_ascii_case(shared.gateway_authority.as_bytes())
            || host
                .as_bytes()
                .eq_ignore_ascii_case(shared.gateway_localhost_authority.as_bytes()))
}

/// Answers locally and counts the response.
fn reject(meter: &Meter, status: StatusCode, code: &str, message: &str) -> Response<ProxyBody> {
    meter.status(status.as_u16());
    local_response(status, code, message)
}

/// Rewriting is required for upstreams that do not support cache fields.
fn reject_oversized_rewrite(
    meter: &Meter,
    route: &RouteInner,
    limit: usize,
) -> Response<ProxyBody> {
    tracing::warn!(session = %route.session, limit, reason = "rewrite_over_limit", "gateway.request.rejected");
    reject(
        meter,
        StatusCode::PAYLOAD_TOO_LARGE,
        "rewrite_request_too_large",
        concat!(
            "the request exceeds the gateway's cache-control rewrite limit; increase ",
            "[gateway] max_request_mib and allow at least 4 times that limit in ",
            "max_buffered_mib for unknown-length rewrites",
        ),
    )
}

/// A request that matched no live route. Deliberately identical for "no such
/// route" and "malformed URL" so tokens cannot be probed.
fn unmatched(shared: &Shared) -> Response<ProxyBody> {
    shared.stats.begin();
    shared.stats.status(404);
    shared.stats.end();
    shared.unmatched.fetch_add(1, Relaxed);
    local_response(StatusCode::NOT_FOUND, "route_not_found", "no such route")
}

/// A valid `Content-Length`, if the request declares one.
fn declared_length(headers: &HeaderMap) -> Option<usize> {
    headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse().ok())
}

/// Buffer budget reserved per declared byte when the route rewrites the body
/// (the original, the parsed JSON tree and the re-serialized copy coexist).
const REWRITE_FACTOR: usize = 4;

/// The request body of an exchange.
enum Payload {
    /// Held in memory: can be sent again.
    Buffered(Bytes),
    /// Streamed through: sent once.
    Stream(Option<ReqBody>),
}

impl Payload {
    fn take(&mut self) -> Option<ReqBody> {
        match self {
            Self::Buffered(bytes) => Some(
                Full::new(bytes.clone())
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            ),
            Self::Stream(slot) => slot.take(),
        }
    }

    fn replayable(&self) -> bool {
        matches!(self, Self::Buffered(_))
    }
}

/// Why no upstream response was obtained.
enum AttemptError {
    Invalid,
    Failed(hyper_util::client::legacy::Error),
    Timeout,
}

/// Removes every `cache_control` key from a JSON body; anything that is not
/// JSON is passed on unchanged (the upstream will reject it).
fn strip_cache_control(body: Bytes, headers: &HeaderMap) -> Bytes {
    fn strip(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Array(items) => items.iter_mut().for_each(strip),
            serde_json::Value::Object(map) => {
                map.remove("cache_control");
                map.values_mut().for_each(strip);
            }
            _ => {}
        }
    }
    let is_json = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_none_or(|t| t.contains("json"));
    if !is_json {
        return body;
    }
    match serde_json::from_slice::<serde_json::Value>(&body) {
        Ok(mut value) => {
            strip(&mut value);
            serde_json::to_vec(&value).map_or(body, Bytes::from)
        }
        Err(_) => body,
    }
}

fn bearer(secret: &str) -> Option<HeaderValue> {
    let mut value = HeaderValue::try_from(format!("Bearer {secret}")).ok()?;
    value.set_sensitive(true);
    Some(value)
}

/// Builds the upstream header set from the harness's.
fn forward_headers(
    route: &RouteInner,
    incoming: &HeaderMap,
    credential: Option<&Credential>,
) -> Option<HeaderMap> {
    let nominated = connection_nominated(incoming);
    let mut out = HeaderMap::with_capacity(incoming.len() + route.fixed_headers.len() + 2);
    for (name, value) in incoming {
        if is_dropped_request_header(name.as_str())
            || nominated.contains(name)
            || route.strip.contains(name)
            || (route.api == EndpointApi::Gemini && !GEMINI_CALLER_HEADERS.contains(&name.as_str()))
        {
            continue;
        }
        if let Some(allowed) = &route.forward_only
            && name != CONTENT_TYPE
            && name != CONTENT_LENGTH
            && !allowed.contains(name)
        {
            continue;
        }
        out.append(name.clone(), value.clone());
    }
    out.insert(HOST, route.upstream.host_header.clone());
    for (name, value) in &route.fixed_headers {
        out.insert(name.clone(), value.clone());
    }
    match credential {
        None => {}
        Some(Credential::Bearer(secret)) => {
            out.insert(http::header::AUTHORIZATION, bearer(secret.expose())?);
        }
        Some(Credential::ApiKey { header, value }) => {
            let mut v = HeaderValue::try_from(value.expose()).ok()?;
            v.set_sensitive(true);
            out.insert(header.clone(), v);
        }
    }
    Some(out)
}

fn upstream_uri(route: &RouteInner, rest: &str, query: Option<&str>) -> Option<Uri> {
    let up = &route.upstream;
    let rest = if rest.is_empty() { "/" } else { rest };
    let mut pq =
        String::with_capacity(up.base_path.len() + rest.len() + query.map_or(0, |q| q.len() + 1));
    if route.mcp_profile {
        if up.base_path.is_empty() {
            pq.push('/');
        } else {
            pq.push_str(&up.base_path);
        }
    } else {
        pq.push_str(&up.base_path);
        pq.push_str(rest);
    }
    if let Some(q) = query {
        pq.push('?');
        pq.push_str(q);
    }
    let mut parts = http::uri::Parts::default();
    parts.scheme = Some(up.scheme.clone());
    parts.authority = Some(up.authority.clone());
    parts.path_and_query = Some(PathAndQuery::try_from(pq).ok()?);
    Uri::from_parts(parts).ok()
}

/// Serves one request. Never fails: every error becomes an HTTP response.
pub(crate) async fn handle(shared: Arc<Shared>, req: Request<Incoming>) -> Response<ProxyBody> {
    let (parts, body) = req.into_parts();
    let Some((token, rest)) = split_route(parts.uri.path()) else {
        return unmatched(&shared);
    };
    let Some(route) = shared.routes.get(token).map(|r| Arc::clone(r.value())) else {
        return unmatched(&shared);
    };
    let gemini_generation = parts.method == Method::POST && route.api.is_gemini_generation(rest);
    let generation_started = gemini_generation.then(Instant::now);

    let meter = Meter {
        route: Arc::clone(&route.stats),
        global: Arc::clone(&shared.stats),
    };
    // Released when the response body finishes (or on any early return).
    let guard = InFlight::begin(meter.clone());

    if route.mcp_profile {
        if parts.headers.contains_key(ORIGIN) {
            return reject(
                &meter,
                StatusCode::FORBIDDEN,
                "origin_not_allowed",
                "browser-originated requests are not accepted by MCP routes",
            );
        }
        if !valid_mcp_host(&parts.headers, &shared) {
            return reject(
                &meter,
                StatusCode::MISDIRECTED_REQUEST,
                "misdirected_request",
                "request Host does not match the gateway loopback authority",
            );
        }
    }
    // Same body for every credential failure: no oracle for what was wrong.
    if !presents_token(&parts.headers, token) {
        return reject(
            &meter,
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid route credential",
        );
    }
    if route.mcp_profile && !matches!(rest, "" | "/") {
        return reject(
            &meter,
            StatusCode::NOT_FOUND,
            "route_path_not_found",
            "no such MCP endpoint path",
        );
    }
    if parts.method == Method::CONNECT {
        return reject(
            &meter,
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
            "CONNECT is not supported",
        );
    }
    if let Err(error) = validate_rest(rest) {
        let code = match error {
            PathError::Traversal => "invalid_path",
            PathError::Encoded => "invalid_path_encoding",
        };
        return reject(
            &meter,
            StatusCode::BAD_REQUEST,
            code,
            "request path rejected",
        );
    }
    if !route.policy.allows(rest) {
        return reject(
            &meter,
            StatusCode::FORBIDDEN,
            "path_not_allowed",
            "this path is not reachable through the gateway",
        );
    }
    if let (Some(query), Some(allowed)) = (parts.uri.query(), &route.allowed_queries)
        && !query.is_empty()
        && !allowed.iter().any(|q| q == query)
    {
        return reject(
            &meter,
            StatusCode::FORBIDDEN,
            "query_not_allowed",
            "this query string is not accepted by the gateway route",
        );
    }
    let Some(uri) = upstream_uri(&route, rest, parts.uri.query()) else {
        return reject(
            &meter,
            StatusCode::BAD_REQUEST,
            "invalid_path",
            "request URL rejected",
        );
    };

    let (resolved, prepared) = match route.credential.current_header() {
        CredentialLookup::Async => (route.credential.current().await, None),
        CredentialLookup::Ready(header) => (None, header),
    };
    if resolved.is_none() && prepared.is_none() && route.credential.required() {
        tracing::warn!(session = %route.session, "gateway.credential.unavailable");
        if route.mcp_profile {
            return mcp_auth_reject(
                &meter,
                StatusCode::UNAUTHORIZED,
                &route.mcp_auth_required_message,
            );
        }
        return reject(
            &meter,
            StatusCode::UNAUTHORIZED,
            "credentials_unavailable",
            "the route's upstream credential is unavailable",
        );
    }
    let (credential, generation) = match &resolved {
        Some((c, g)) => (Some(c), *g),
        None => (
            None,
            prepared
                .as_ref()
                .map_or(0, |(_, _, generation)| *generation),
        ),
    };
    // A credential over plain http goes only to a loopback address
    // (`allow_insecure_upstream` admits other plain-http hosts, never with one).
    if !route.upstream.credential_safe
        && (credential.is_some() || prepared.is_some() || route.static_headers)
    {
        tracing::warn!(session = %route.session, "gateway.insecure_upstream.refused");
        return reject(
            &meter,
            StatusCode::FORBIDDEN,
            "insecure_upstream",
            "the gateway sends a credential over plain http only to a loopback address",
        );
    }
    let Some(mut headers) = forward_headers(&route, &parts.headers, credential) else {
        tracing::error!(session = %route.session, "gateway.credential.invalid");
        return reject(
            &meter,
            StatusCode::INTERNAL_SERVER_ERROR,
            "credential_invalid",
            "the route's credential cannot be sent as an HTTP header",
        );
    };

    if let Some((name, value, _)) = &prepared {
        headers.insert(name.clone(), value.clone());
    }
    let secret = match credential {
        Some(Credential::Bearer(value) | Credential::ApiKey { value, .. }) => {
            Some(value.expose().as_bytes())
        }
        None => prepared.as_ref().map(|(name, value, _)| {
            let bytes = value.as_bytes();
            if name == AUTHORIZATION
                && let Some((scheme, token)) = bytes.split_at_checked(7)
                && scheme.eq_ignore_ascii_case(b"Bearer ")
            {
                return token;
            }
            bytes
        }),
    }
    .filter(|secret| !secret.is_empty())
    .map(Finder::new);

    let mut counted = CountingBody::new(body, meter.clone(), Direction::In, None);
    // Holds this request's share of the buffer budget until the exchange ends
    // (declared before `payload` so the bytes are dropped first).
    let mut _reservation: Option<OwnedSemaphorePermit> = None;
    let mut payload = if route.retry.is_some() || route.strip_cache_control {
        // The request must be replayable (or rewritten): hold it, bounded.
        let limit = shared.config.max_request_bytes;
        let declared = declared_length(&parts.headers);
        if declared.is_some_and(|len| len > limit) && route.strip_cache_control {
            return reject_oversized_rewrite(&meter, &route, limit);
        }
        let over_limit = declared.is_some_and(|len| len > limit);
        let wanted = declared.unwrap_or_else(|| if counted.is_end_stream() { 0 } else { limit });
        let reserve = if route.strip_cache_control {
            wanted.saturating_mul(REWRITE_FACTOR)
        } else {
            wanted
        };
        let permit = (!over_limit)
            .then_some(reserve)
            .and_then(|n| u32::try_from(n).ok())
            .and_then(|n| {
                Arc::clone(&shared.buffer_budget)
                    .try_acquire_many_owned(n)
                    .ok()
            });
        if let Some(permit) = permit {
            _reservation = Some(permit);
            let mut prefix = ReplayPrefix::new(&mut counted, limit);
            let read =
                tokio::time::timeout(shared.config.request_body_timeout, (&mut prefix).collect())
                    .await;
            match read {
                Ok(Ok(collected)) if prefix.exceeded => {
                    if route.strip_cache_control {
                        return reject_oversized_rewrite(&meter, &route, limit);
                    }
                    meter.streamed_over_limit();
                    shared.unbuffered.fetch_add(1, Relaxed);
                    tracing::debug!(session = %route.session, limit, reason = "streamed_over_limit", "gateway.request.unbuffered");
                    // Collected is itself a Body: moving its Bytes frames into
                    // the stream avoids flattening/copying the held prefix.
                    let frames = collected
                        .map_err(|never| match never {})
                        .into_stream()
                        .chain(counted.map_err(BoxError::from).into_stream());
                    Payload::Stream(Some(StreamBody::new(frames).boxed_unsync()))
                }
                Ok(Ok(collected)) => {
                    drop(counted);
                    let mut bytes = collected.to_bytes();
                    if route.strip_cache_control {
                        bytes = strip_cache_control(bytes, &headers);
                    }
                    // The held body is what gets sent (it may have been
                    // rewritten): its length, not the harness's, is the truth.
                    headers.insert(CONTENT_LENGTH, HeaderValue::from(bytes.len()));
                    Payload::Buffered(bytes)
                }
                Ok(Err(_)) => {
                    return reject(
                        &meter,
                        StatusCode::BAD_REQUEST,
                        "invalid_request",
                        "the request body could not be read",
                    );
                }
                Err(_elapsed) => {
                    return reject(
                        &meter,
                        StatusCode::REQUEST_TIMEOUT,
                        "request_timeout",
                        "the request body was not received in time",
                    );
                }
            }
        } else if route.strip_cache_control {
            // Forwarding the body unrewritten would break the route's
            // contract. Distinguish an impossible reservation from contention:
            // waiting cannot grow the configured budget.
            shared.unbuffered.fetch_add(1, Relaxed);
            let capacity = shared.config.max_buffered_bytes.min(u32::MAX as usize);
            let message = if reserve > capacity {
                tracing::warn!(session = %route.session, reserve, capacity, reason = "rewrite_budget_too_small", "gateway.request.rejected");
                concat!(
                    "the gateway's cache-control rewrite reservation exceeds its buffer budget; ",
                    "increase [gateway] max_buffered_mib or lower max_request_mib ",
                    "(unknown-length rewrites reserve ",
                    "4 times max_request_mib)",
                )
            } else {
                "the gateway's request buffer is full; retry shortly"
            };
            let mut response = reject(
                &meter,
                StatusCode::SERVICE_UNAVAILABLE,
                "gateway_busy",
                message,
            );
            response
                .headers_mut()
                .insert(http::header::RETRY_AFTER, HeaderValue::from_static("1"));
            return response;
        } else {
            // Over the request limit or out of budget: stream once, no
            // replay (the body is not held), but the request still goes out.
            shared.unbuffered.fetch_add(1, Relaxed);
            let reason = if over_limit {
                meter.streamed_over_limit();
                "streamed_over_limit"
            } else {
                "buffer_budget"
            };
            tracing::debug!(session = %route.session, wanted, reason, "gateway.request.unbuffered");
            Payload::Stream(Some(counted.map_err(BoxError::from).boxed_unsync()))
        }
    } else {
        Payload::Stream(Some(counted.map_err(BoxError::from).boxed_unsync()))
    };

    let started = Instant::now();
    let timing = RequestTiming {
        admitted_at: generation_started.unwrap_or(started),
        sent_at: started,
    };
    let mut attempt = 0usize;
    let sent = loop {
        attempt += 1;
        let Some(req_body) = payload.take() else {
            break Err(AttemptError::Invalid);
        };
        let Ok(mut upstream_req) = Request::builder()
            .method(parts.method.clone())
            .uri(uri.clone())
            .version(Version::HTTP_11)
            .body(req_body)
        else {
            break Err(AttemptError::Invalid);
        };
        *upstream_req.headers_mut() = headers.clone();
        let result = tokio::time::timeout(
            shared.config.upstream_response_timeout,
            shared.client.request(upstream_req),
        )
        .await;
        let retry = route.retry.as_ref().filter(|_| payload.replayable());
        match result {
            Ok(Ok(mut resp)) => {
                let inspectable = identity_encoded(resp.headers());
                for name in connection_nominated(resp.headers()) {
                    resp.headers_mut().remove(name);
                }
                if let Some(secret) = &secret {
                    strip_credential_headers(resp.headers_mut(), secret);
                }
                if let Some(allowed) = &route.response_text_allowed {
                    let remove: Vec<_> = resp
                        .headers()
                        .iter()
                        .filter(|(name, value)| {
                            !allowed(name.as_str())
                                || !value.to_str().is_ok_and(|text| allowed(text))
                        })
                        .map(|(name, _)| name.clone())
                        .collect();
                    for name in remove {
                        resp.headers_mut().remove(name);
                    }
                }
                if let Some(observer) = &route.on_response
                    && !(gemini_generation && resp.status() == StatusCode::TOO_MANY_REQUESTS)
                    && let Some(delivery) = observer(
                        resp.status().as_u16(),
                        &parts.method,
                        rest,
                        resp.headers(),
                        None,
                        timing,
                    )
                {
                    delivery.await;
                }
                if let Some(policy) = retry
                    && RETRYABLE_STATUSES.contains(&resp.status().as_u16())
                    && let Some(base) = policy.delay(attempt)
                {
                    let delay = base.max(retry_after(
                        resp.headers().get(http::header::RETRY_AFTER),
                        policy.max_retry_after,
                    ));
                    if started.elapsed() + delay < policy.budget {
                        tracing::debug!(session = %route.session, status = resp.status().as_u16(), attempt, "gateway.upstream.retry");
                        meter.retry();
                        drop(resp);
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                }
                break Ok((resp, inspectable));
            }
            Ok(Err(error)) => {
                // Only failures that prove the request never reached the
                // upstream are replayed; a dropped connection mid-flight may
                // already be running (and billed) there.
                if let Some(policy) = retry
                    && error.is_connect()
                    && let Some(delay) = policy.delay(attempt)
                    && started.elapsed() + delay < policy.budget
                {
                    meter.retry();
                    tokio::time::sleep(delay).await;
                    continue;
                }
                break Err(AttemptError::Failed(error));
            }
            Err(_elapsed) => break Err(AttemptError::Timeout),
        }
    };
    let (upstream_resp, inspectable) = match sent {
        Ok(resp) => resp,
        Err(AttemptError::Invalid) => {
            return reject(
                &meter,
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "request could not be forwarded",
            );
        }
        Err(AttemptError::Failed(error)) => {
            meter.upstream_error();
            tracing::warn!(
                session = %route.session,
                connect = error.is_connect(),
                error = %error,
                attempts = attempt,
                "gateway.upstream.failed"
            );
            let message = if error.is_connect() {
                "could not connect to the upstream"
            } else {
                "the upstream request failed"
            };
            return reject(&meter, StatusCode::BAD_GATEWAY, "upstream_error", message);
        }
        Err(AttemptError::Timeout) => {
            meter.upstream_error();
            tracing::warn!(session = %route.session, "gateway.upstream.timeout");
            return reject(
                &meter,
                StatusCode::GATEWAY_TIMEOUT,
                "upstream_timeout",
                "the upstream did not answer in time",
            );
        }
    };
    meter.latency(started.elapsed());

    let (mut resp_parts, resp_body) = upstream_resp.into_parts();
    resp_parts.extensions.clear();
    let hop: Vec<HeaderName> = resp_parts
        .headers
        .keys()
        .filter(|n| is_hop_by_hop_response_header(n.as_str()))
        .cloned()
        .collect();
    for name in hop {
        resp_parts.headers.remove(name);
    }
    if route.mcp_profile {
        resp_parts.headers.remove(WWW_AUTHENTICATE);
    }

    for slot in &route.attribution {
        if let Some(value) = resp_parts.headers.get(&slot.name) {
            slot.record(value);
        }
    }
    let status = resp_parts.status.as_u16();
    meter.status(status);
    if catch_unwind(AssertUnwindSafe(|| {
        route.credential.observe_response(status, generation);
    }))
    .is_err()
    {
        tracing::error!(session = %route.session, "gateway.credential.observer_panicked");
    }
    if matches!(status, 401 | 403) {
        route.credential_rejections.fetch_add(1, Relaxed);
        tracing::warn!(session = %route.session, status, generation, "gateway.credential.rejected");
        if let Some(callback) = &route.on_rejected {
            // A panicking callback must not kill the connection task.
            if catch_unwind(AssertUnwindSafe(|| callback(status, generation))).is_err() {
                tracing::error!(session = %route.session, "gateway.credential.callback_panicked");
            }
        }
    }

    if route.mcp_profile && matches!(status, 401 | 403) {
        let body = mcp_auth_body(&route.mcp_auth_required_message);
        remove_body_metadata(&mut resp_parts.headers);
        resp_parts
            .headers
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        resp_parts
            .headers
            .insert(CONTENT_LENGTH, HeaderValue::from(body.len()));
        return Response::from_parts(resp_parts, ProxyBody::local(body));
    }

    let mut body = ProxyBody::upstream(
        CountingBody::new(resp_body, meter, Direction::Out, Some(guard)),
        shared.config.stream_idle_timeout,
        secret.is_some() || route.response_text_allowed.is_some(),
    );
    let gemini_observer = route
        .on_response
        .as_ref()
        .filter(|_| gemini_generation && status == 429);
    let check_error = !resp_parts.status.is_success()
        && (secret.is_some() || route.response_text_allowed.is_some());
    if gemini_observer.is_some() || check_error {
        let (replay, mut error_body) = if inspectable {
            body.inspect().await
        } else {
            (body, None)
        };
        body = replay;
        if check_error {
            let allowed = |text: &str| {
                secret
                    .as_ref()
                    .is_none_or(|s| s.find(text.as_bytes()).is_none())
                    && route
                        .response_text_allowed
                        .as_ref()
                        .is_none_or(|filter| filter(text))
            };
            error_body = error_body.and_then(|bytes| checked_error_json(&bytes, &allowed));
        }
        if let Some(observer) = gemini_observer
            && let Some(delivery) = observer(
                status,
                &parts.method,
                rest,
                &resp_parts.headers,
                error_body.as_deref(),
                timing,
            )
        {
            delivery.await;
        }
        if check_error {
            remove_body_metadata(&mut resp_parts.headers);
            body = ProxyBody::local(error_body.unwrap_or_default());
        }
    }
    Response::from_parts(resp_parts, body)
}
