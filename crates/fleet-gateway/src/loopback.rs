//! The one rule for a credential over plain http: it goes only to a loopback
//! address, never on the strength of a name. Every caller that can send a
//! credential over plain http (route upstreams, the probe, the daemon's
//! management-key URL) uses these two functions.

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};

use http::Uri;
use http::uri::Scheme;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::connect::dns::GaiResolver;

use crate::probe::ProbeError;

/// The upstream client's connector: for plain http to a loopback host it
/// connects to the address from [`loopback_address`] (`localhost` is
/// `127.0.0.1`, never looked up), exactly as the probe does
/// ([`plain_http_pin`]); https keeps the normal lookup and the TLS name
/// check. Only the connect destination changes: the request URI (the
/// connection pool's key) and `Host` stay as configured, so
/// `localhost:<port>` and `127.0.0.1:<port>` are separate pools.
#[derive(Clone)]
pub(crate) struct PinnedHttp<R = GaiResolver>(HttpConnector<R>);

impl<R> PinnedHttp<R> {
    pub(crate) fn new(inner: HttpConnector<R>) -> Self {
        Self(inner)
    }
}

/// The address a request connects to instead of a name lookup: for plain
/// http to a loopback host, [`loopback_address`]; `None` for https (normal
/// lookup, TLS checks the name) or any other host. The one rule the route
/// client and the probe share.
pub(crate) fn plain_http_pin(https: bool, host: &str) -> Option<IpAddr> {
    if https { None } else { loopback_address(host) }
}

/// A connector error.
type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl<R> tower_service::Service<Uri> for PinnedHttp<R>
where
    HttpConnector<R>: tower_service::Service<Uri> + Clone + Send + 'static,
    <HttpConnector<R> as tower_service::Service<Uri>>::Error: Into<BoxError>,
    <HttpConnector<R> as tower_service::Service<Uri>>::Future: Send + 'static,
    <HttpConnector<R> as tower_service::Service<Uri>>::Response: Send + 'static,
{
    type Response = <HttpConnector<R> as tower_service::Service<Uri>>::Response;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        // Fail closed: a pin that cannot be applied never falls back to the
        // name.
        let target = match pinned_destination(&uri) {
            Ok(None) => uri,
            Ok(Some(addr)) => match Uri::builder()
                .scheme(Scheme::HTTP)
                .authority(addr.to_string())
                .path_and_query("/")
                .build()
            {
                Ok(pinned) => pinned,
                Err(_) => {
                    return Box::pin(std::future::ready(Err(
                        "the pinned loopback address could not be used".into(),
                    )));
                }
            },
            Err(why) => return Box::pin(std::future::ready(Err(why.into()))),
        };
        let connecting = self.0.call(target);
        Box::pin(async move { connecting.await.map_err(Into::into) })
    }
}

/// Where a route request to `uri` connects instead of a name lookup
/// ([`plain_http_pin`]); `Ok(None)`: the connector resolves the host.
///
/// # Errors
///
/// The authority states a port that is not a valid port number.
pub(crate) fn pinned_destination(uri: &Uri) -> Result<Option<SocketAddr>, &'static str> {
    let Some(authority) = uri.authority() else {
        return Ok(None);
    };
    let port = explicit_port(authority.as_str())?;
    let Some(ip) = plain_http_pin(uri.scheme() != Some(&Scheme::HTTP), authority.host()) else {
        return Ok(None);
    };
    Ok(Some(SocketAddr::new(ip, port.unwrap_or(80))))
}

/// The port an authority (`host[:port]`, `[v6][:port]`) states: `Ok(None)`
/// when it states none.
///
/// # Errors
///
/// It states one that is not a number from 0 to 65535 (`:65536`, `:x`), or
/// a bracket is out of place (only `[v6]` at the start, then nothing or
/// `:port`): it is refused, never treated as absent.
pub fn explicit_port(authority: &str) -> Result<Option<u16>, &'static str> {
    const MALFORMED: &str = "the URL's host is malformed";
    // A bracket only opens the authority (`[v6]`) and closes it, once.
    let (bracketed, after_host) = match authority.strip_prefix('[') {
        Some(rest) => {
            let (inside, after) = rest.split_once(']').ok_or(MALFORMED)?;
            if inside.contains('[') {
                return Err(MALFORMED);
            }
            (true, after)
        }
        None => (false, authority),
    };
    if after_host.contains(['[', ']']) {
        return Err(MALFORMED);
    }
    let port = if bracketed {
        if after_host.is_empty() {
            return Ok(None);
        }
        after_host.strip_prefix(':').ok_or(MALFORMED)?
    } else {
        match after_host.rsplit_once(':') {
            None => return Ok(None),
            Some((_, port)) => port,
        }
    };
    port.parse::<u16>()
        .map(Some)
        .map_err(|_| "the URL states an invalid port")
}

/// The loopback address a URL host stands for, or `None` when it is not one.
/// `host` is as it appears in a URL authority (an IPv6 literal in brackets).
/// The name `localhost` stands for `127.0.0.1` and is never resolved; any
/// other name is not an address. A bracketed host must be an IPv6 literal.
#[must_use]
pub fn loopback_address(host: &str) -> Option<IpAddr> {
    let ip = match host.strip_prefix('[') {
        Some(v6) => IpAddr::V6(v6.strip_suffix(']')?.parse().ok()?),
        None if host.eq_ignore_ascii_case("localhost") => IpAddr::V4(Ipv4Addr::LOCALHOST),
        None => host.parse().ok()?,
    };
    ip.is_loopback().then_some(ip)
}

/// The resolved addresses a request may connect to: with a credential over
/// plain http (`plain_credential`), only loopback ones, whatever name
/// resolved to them; none left is [`ProbeError::NotLoopback`], and nothing is
/// sent.
pub(crate) fn credential_addrs(
    mut addrs: Vec<SocketAddr>,
    plain_credential: bool,
) -> Result<Vec<SocketAddr>, ProbeError> {
    if plain_credential {
        addrs.retain(|addr| addr.ip().is_loopback());
        if addrs.is_empty() {
            return Err(ProbeError::NotLoopback);
        }
    }
    Ok(addrs)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A resolver that always fails and counts how often it was asked.
    #[derive(Clone)]
    struct FailingResolver(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    impl tower_service::Service<hyper_util::client::legacy::connect::dns::Name> for FailingResolver {
        type Response = std::vec::IntoIter<SocketAddr>;
        type Error = std::io::Error;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _name: hyper_util::client::legacy::connect::dns::Name) -> Self::Future {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::future::ready(Err(std::io::Error::other("no lookups in this test")))
        }
    }

    #[tokio::test]
    async fn the_route_connector_dials_the_pinned_address_and_looks_https_up() {
        use tower_service::Service as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let lookups = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut http = HttpConnector::new_with_resolver(FailingResolver(lookups.clone()));
        http.enforce_http(false);
        let mut connector = PinnedHttp::new(http);
        // Plain http to `localhost`: the real dial reaches 127.0.0.1 with no
        // lookup (the same inputs as the probe's test).
        let accepted = tokio::spawn(async move { listener.accept().await.map(|_| ()) });
        let uri: Uri = format!("http://localhost:{port}/v1/messages")
            .parse()
            .unwrap();
        connector
            .call(uri)
            .await
            .expect("dialled the pinned address");
        accepted.await.unwrap().unwrap();
        assert_eq!(lookups.load(std::sync::atomic::Ordering::SeqCst), 0);
        // https to `localhost`: the resolver is asked (TLS checks the name).
        let uri: Uri = format!("https://localhost:{port}/v1/messages")
            .parse()
            .unwrap();
        assert!(connector.call(uri).await.is_err());
        assert_eq!(lookups.load(std::sync::atomic::Ordering::SeqCst), 1);
        // A malformed authority fails closed: no lookup, no dial (never
        // port 80).
        for (bad, why) in [
            (
                "http://localhost:65536[::1]/v1/messages",
                "the URL's host is malformed",
            ),
            (
                "http://localhost[::1]/v1/messages",
                "the URL's host is malformed",
            ),
            (
                "http://localhost:65536/v1/messages",
                "the URL states an invalid port",
            ),
        ] {
            let uri: Uri = bad.parse().unwrap();
            let error = connector.call(uri).await.expect_err(bad);
            assert_eq!(error.to_string(), why, "{bad}: the validation error itself");
        }
        assert_eq!(lookups.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn an_explicit_port_must_be_a_port() {
        assert_eq!(explicit_port("localhost"), Ok(None));
        assert_eq!(explicit_port("localhost:8317"), Ok(Some(8317)));
        assert_eq!(explicit_port("[::1]:9"), Ok(Some(9)));
        assert_eq!(explicit_port("[::1]"), Ok(None));
        for bad in [
            "localhost:65536",
            "localhost:",
            "localhost:x",
            "[::1]:99999",
            // A bracket out of place: never port 80.
            "localhost:65536[::1]",
            "localhost[::1]",
            "[::1]x",
            "[::1]:9]",
            "[::1",
            "[[::1]:9",
            "a]b:9",
        ] {
            assert!(explicit_port(bad).is_err(), "{bad}");
        }
        // The connector refuses it too (never a lookup, never port 80).
        let uri: Uri = "http://localhost:65536/".parse().unwrap();
        assert!(pinned_destination(&uri).is_err());
    }

    #[test]
    fn only_loopback_addresses_and_the_name_localhost() {
        let v4 = |s: &str| s.parse::<IpAddr>().ok();
        assert_eq!(loopback_address("localhost"), v4("127.0.0.1"));
        assert_eq!(loopback_address("LocalHost"), v4("127.0.0.1"));
        assert_eq!(loopback_address("127.0.0.2"), v4("127.0.0.2"));
        assert_eq!(loopback_address("[::1]"), v4("::1"));
        for host in [
            "[localhost]",
            "localhost.example",
            "localhost.",
            "127.0.0.1.example",
            "10.0.0.5",
            "[2001:db8::1]",
            "[::ffff:127.0.0.1]",
            "0.0.0.0",
        ] {
            assert_eq!(loopback_address(host), None, "{host}");
        }
    }
}
