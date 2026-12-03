use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http::header::{ACCEPT, CONTENT_LENGTH, HOST};
use http::{HeaderMap, HeaderValue, Method, Request, Uri};
use http_body_util::{BodyExt as _, Full};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use rustls::RootCertStore;
use rustls::pki_types::ServerName;

use crate::address::{AddressPolicy, CheckedAddress};
use crate::error::OAuthError;

/// Maximum time spent resolving and making one request.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum response body size accepted from one request.
pub const MAX_RESPONSE_BODY_BYTES: usize = 256 * 1024;

/// A bounded HTTP response returned by [`request`].
pub struct HttpResponse {
    /// Numeric HTTP status code.
    pub status: u16,
    /// Response headers.
    pub headers: HeaderMap,
    /// Response body, capped at [`MAX_RESPONSE_BODY_BYTES`].
    pub body: Bytes,
}

impl std::fmt::Debug for HttpResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpResponse")
            .field("status", &self.status)
            .field("headers", &"<redacted>")
            .field("body", &"<redacted>")
            .finish()
    }
}

/// Performs one pinned request. `hyper` does not follow redirects; the URI
/// sent to the connector contains the checked IP while Host and TLS server
/// name retain the original hostname.
///
/// # Errors
/// Returns a value-free [`OAuthError`] for invalid address policy, DNS,
/// timeout, transport, or response-size failures.
pub async fn request(
    method: Method,
    url: &str,
    body: Bytes,
    mut headers: HeaderMap,
    policy: &AddressPolicy,
) -> Result<HttpResponse, OAuthError> {
    tokio::time::timeout(REQUEST_TIMEOUT, async {
        let checked = policy.resolve_and_check(url).await?;
        send_checked(method, body, &mut headers, checked).await
    })
    .await
    .map_err(|_| OAuthError::Timeout)?
}

async fn send_checked(
    method: Method,
    body: Bytes,
    headers: &mut HeaderMap,
    checked: CheckedAddress,
) -> Result<HttpResponse, OAuthError> {
    let tls_config = tls_config()?.clone();
    let server_name = checked.parsed.host.clone();
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    http.set_connect_timeout(Some(REQUEST_TIMEOUT));
    let connector = HttpsConnectorBuilder::new()
        .with_tls_config(tls_config)
        .https_or_http()
        .with_server_name_resolver(move |_uri: &Uri| ServerName::try_from(server_name.clone()))
        .enable_http1()
        .wrap_connector(http);
    let client = Client::builder(TokioExecutor::new()).build(connector);

    let uri = pinned_uri(
        &checked.parsed.scheme,
        checked.addr,
        &checked.parsed.path_and_query,
    )?;
    let host = HeaderValue::from_str(&checked.parsed.authority)
        .map_err(|_| OAuthError::InvalidMetadata)?;
    headers.insert(HOST, host);
    headers
        .entry(ACCEPT)
        .or_insert(HeaderValue::from_static("application/json"));

    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .body(Full::new(body))
        .map_err(|_| OAuthError::InvalidMetadata)?;
    *request.headers_mut() = std::mem::take(headers);

    let response = client
        .request(request)
        .await
        .map_err(|_| OAuthError::Network)?;
    let (parts, mut incoming) = response.into_parts();
    if parts
        .headers
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok())
        .is_some_and(|length| length > MAX_RESPONSE_BODY_BYTES)
    {
        return Err(OAuthError::ResponseTooLarge);
    }

    let mut response_body = Vec::new();
    while let Some(frame) = incoming.frame().await {
        let frame = frame.map_err(|_| OAuthError::Network)?;
        if let Ok(data) = frame.into_data() {
            let remaining = MAX_RESPONSE_BODY_BYTES.saturating_sub(response_body.len());
            if data.len() > remaining {
                return Err(OAuthError::ResponseTooLarge);
            }
            response_body.extend_from_slice(&data);
        }
    }

    Ok(HttpResponse {
        status: parts.status.as_u16(),
        headers: parts.headers,
        body: Bytes::from(response_body),
    })
}

/// Returns the process-wide TLS client configuration and trusted roots.
///
/// # Errors
/// Returns [`OAuthError::Network`] if the TLS configuration cannot be built.
pub fn tls_config() -> Result<&'static rustls::ClientConfig, OAuthError> {
    static CONFIG: OnceLock<Result<rustls::ClientConfig, ()>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let mut roots = RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(|_| ())
            .map(|builder| builder.with_root_certificates(roots).with_no_client_auth())
        })
        .as_ref()
        .map_err(|()| OAuthError::Network)
}

fn pinned_uri(scheme: &str, addr: SocketAddr, path_and_query: &str) -> Result<Uri, OAuthError> {
    let authority = match addr.ip() {
        std::net::IpAddr::V4(ip) => format!("{ip}:{}", addr.port()),
        std::net::IpAddr::V6(ip) => format!("[{ip}]:{}", addr.port()),
    };
    Uri::builder()
        .scheme(scheme)
        .authority(authority)
        .path_and_query(path_and_query)
        .build()
        .map_err(|_| OAuthError::InvalidMetadata)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use http::{HeaderMap, HeaderValue};

    #[test]
    fn tls_configuration_and_roots_are_reused_per_process() {
        let first = super::tls_config().unwrap();
        let second = super::tls_config().unwrap();
        assert!(std::ptr::eq(first, second));
    }

    #[test]
    fn response_debug_does_not_expose_headers_or_body() {
        let mut headers = HeaderMap::new();
        headers.insert("x-private", HeaderValue::from_static("header-secret"));
        let response = super::HttpResponse {
            status: 401,
            headers,
            body: Bytes::from_static(b"response-secret"),
        };

        let debug = format!("{response:?}");
        assert!(!debug.contains("header-secret"));
        assert!(!debug.contains("response-secret"));
    }
}
