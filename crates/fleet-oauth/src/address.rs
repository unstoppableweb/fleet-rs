use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use http::Uri;

use crate::OAuthError;

/// A loopback URL origin explicitly configured by the user.
#[derive(Clone, PartialEq, Eq)]
pub struct LoopbackOrigin {
    scheme: String,
    host: String,
    port: u16,
}

impl std::fmt::Debug for LoopbackOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoopbackOrigin")
            .field("scheme", &self.scheme)
            .field("host", &self.host)
            .field("port", &self.port)
            .finish()
    }
}

impl LoopbackOrigin {
    /// Parses a user-configured HTTP or HTTPS loopback origin.
    pub fn parse(origin: &str) -> Result<Self, OAuthError> {
        let parsed = ParsedUrl::parse(origin)?;
        if parsed.path_and_query != "/"
            || !is_loopback_host(&parsed.host)
            || !matches!(parsed.scheme.as_str(), "http" | "https")
        {
            return Err(OAuthError::AddressPolicy);
        }
        Ok(Self {
            scheme: parsed.scheme,
            host: parsed.host.to_ascii_lowercase(),
            port: parsed.port,
        })
    }

    /// Returns the canonical origin string.
    pub fn as_str(&self) -> String {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        let default_port = if self.scheme == "https" { 443 } else { 80 };
        if self.port == default_port {
            format!("{}://{host}", self.scheme)
        } else {
            format!("{}://{host}:{}", self.scheme, self.port)
        }
    }

    fn matches(&self, url: &ParsedUrl) -> bool {
        self.scheme == url.scheme
            && self.host.eq_ignore_ascii_case(&url.host)
            && self.port == url.port
    }
}

/// The allowed destination policy for discovered OAuth URLs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AddressPolicy {
    /// Require HTTPS and a public IP address.
    Public,
    /// Permit HTTP or HTTPS only on this configured loopback origin.
    AllowLoopbackOrigin(LoopbackOrigin),
}

impl AddressPolicy {
    /// Selects the loopback exception only when the configured resource URL is
    /// itself a literal loopback address or `localhost`.
    pub fn for_resource(resource_url: &str) -> Result<Self, OAuthError> {
        let parsed = ParsedUrl::parse(resource_url)?;
        if matches!(parsed.scheme.as_str(), "http" | "https") && is_loopback_host(&parsed.host) {
            Ok(Self::AllowLoopbackOrigin(LoopbackOrigin {
                scheme: parsed.scheme,
                host: parsed.host.to_ascii_lowercase(),
                port: parsed.port,
            }))
        } else {
            Ok(Self::Public)
        }
    }

    pub(crate) async fn resolve_and_check(&self, url: &str) -> Result<CheckedAddress, OAuthError> {
        let parsed = ParsedUrl::parse(url)?;
        // The loopback exception adds one origin; every other URL (a local
        // server's public authorization server) still follows the public rules.
        let policy = match self {
            Self::AllowLoopbackOrigin(origin) if !origin.matches(&parsed) => &Self::Public,
            other => other,
        };
        if matches!(policy, Self::Public) && parsed.scheme != "https" {
            return Err(OAuthError::AddressPolicy);
        }

        let mut addrs = tokio::net::lookup_host((parsed.host.as_str(), parsed.port))
            .await
            .map_err(|_| OAuthError::Dns)?
            .collect::<Vec<_>>();
        if addrs.is_empty() {
            return Err(OAuthError::Dns);
        }

        let allowed = |addr: &SocketAddr| match policy {
            Self::Public => is_public_ip(addr.ip()),
            Self::AllowLoopbackOrigin(_) => is_loopback_ip(addr.ip()),
        };
        if addrs.iter().any(|addr| !allowed(addr)) {
            return Err(OAuthError::AddressPolicy);
        }

        if matches!(policy, Self::AllowLoopbackOrigin(origin) if origin.host == "localhost") {
            addrs.sort_by_key(|addr| u8::from(addr.is_ipv6()));
        }

        let addr = addrs.into_iter().next().ok_or(OAuthError::Dns)?;
        Ok(CheckedAddress { parsed, addr })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ParsedUrl {
    pub(crate) scheme: String,
    pub(crate) host: String,
    pub(crate) authority: String,
    pub(crate) port: u16,
    pub(crate) path_and_query: String,
}

impl ParsedUrl {
    pub(crate) fn parse(input: &str) -> Result<Self, OAuthError> {
        if input.contains('#') {
            return Err(OAuthError::InvalidMetadata);
        }
        let uri: Uri = input.parse().map_err(|_| OAuthError::InvalidMetadata)?;
        let scheme = uri
            .scheme_str()
            .map(str::to_ascii_lowercase)
            .ok_or(OAuthError::InvalidMetadata)?;
        if !matches!(scheme.as_str(), "http" | "https") {
            return Err(OAuthError::InvalidMetadata);
        }
        let authority = uri
            .authority()
            .ok_or(OAuthError::InvalidMetadata)?
            .as_str()
            .to_owned();
        if authority.contains('@') {
            return Err(OAuthError::InvalidMetadata);
        }
        let host = uri
            .host()
            .ok_or(OAuthError::InvalidMetadata)?
            .trim_matches(['[', ']'])
            .to_owned();
        if host.is_empty() {
            return Err(OAuthError::InvalidMetadata);
        }
        let raw_port = if authority.starts_with('[') {
            authority
                .split_once(']')
                .ok_or(OAuthError::InvalidMetadata)?
                .1
                .strip_prefix(':')
        } else {
            authority.rsplit_once(':').map(|(_, port)| port)
        };
        let port = if let Some(raw_port) = raw_port {
            raw_port
                .parse::<u16>()
                .map_err(|_| OAuthError::InvalidMetadata)?
        } else if scheme == "https" {
            443
        } else {
            80
        };
        let path_and_query = uri
            .path_and_query()
            .map_or_else(|| "/".to_owned(), |v| v.as_str().to_owned());
        if path_and_query.starts_with("//") {
            return Err(OAuthError::InvalidMetadata);
        }
        Ok(Self {
            scheme,
            host,
            authority,
            port,
            path_and_query,
        })
    }

    pub(crate) fn origin(&self) -> String {
        format!("{}://{}", self.scheme, self.authority)
    }

    pub(crate) fn canonical(&self) -> String {
        format!(
            "{}://{}{}",
            self.scheme, self.authority, self.path_and_query
        )
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CheckedAddress {
    pub(crate) parsed: ParsedUrl,
    pub(crate) addr: SocketAddr,
}

pub(crate) fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host.parse::<IpAddr>().is_ok_and(is_loopback_ip)
}

pub(crate) fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

pub(crate) fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public_v4(v4);
            }
            let segments = v6.segments();
            // Globally routable IPv6 unicast currently lives in 2000::/3.
            if segments[0] & 0xe000 != 0x2000 {
                return false;
            }
            // IETF special-purpose assignments, documentation, and 6to4 are
            // deliberately rejected even where a sub-allocation is routable.
            !((segments[0] == 0x2001 && (segments[1] <= 0x01ff || segments[1] == 0x0db8))
                || segments[0] == 0x2002
                || segments[0] == 0x3fff)
        }
    }
}

const BLOCKED_IPV4: &[(u32, u8)] = &[
    (0x0000_0000, 8),  // this network
    (0x0a00_0000, 8),  // private
    (0x6440_0000, 10), // carrier-grade NAT
    (0x7f00_0000, 8),  // loopback
    (0xa9fe_0000, 16), // link-local
    (0xac10_0000, 12), // private
    (0xc000_0000, 24), // IETF protocol assignments
    (0xc000_0200, 24), // TEST-NET-1
    (0xc058_6300, 24), // 6to4 relay anycast
    (0xc0a8_0000, 16), // private
    (0xc612_0000, 15), // benchmarking
    (0xc633_6400, 24), // TEST-NET-2
    (0xcb00_7100, 24), // TEST-NET-3
    (0xe000_0000, 4),  // multicast
    (0xf000_0000, 4),  // reserved and limited broadcast
];

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let value = u32::from(ip);
    !BLOCKED_IPV4
        .iter()
        .any(|(network, prefix)| value & mask(*prefix) == *network)
}

const fn mask(prefix: u8) -> u32 {
    u32::MAX << (32 - prefix)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_address_policy_rejects_reserved_and_private_ranges() {
        let cases = [
            ("1.1.1.1", true),
            ("8.8.8.8", true),
            ("0.1.2.3", false),
            ("10.0.0.1", false),
            ("100.64.0.1", false),
            ("127.0.0.1", false),
            ("169.254.1.1", false),
            ("172.16.0.1", false),
            ("192.0.0.8", false),
            ("192.0.2.1", false),
            ("192.168.1.1", false),
            ("198.18.0.1", false),
            ("198.51.100.2", false),
            ("203.0.113.5", false),
            ("224.0.0.1", false),
            ("255.255.255.255", false),
        ];
        for (input, expected) in cases {
            let ip = input.parse::<IpAddr>().expect("valid IP literal");
            assert_eq!(is_public_ip(ip), expected, "address: {input}");
        }

        let cases = [
            ("2606:4700:4700::1111", true),
            ("2001:4860:4860::8888", true),
            ("::", false),
            ("::1", false),
            ("::ffff:127.0.0.1", false),
            ("fc00::1", false),
            ("fe80::1", false),
            ("ff02::1", false),
            ("2001:db8::1", false),
            ("2001::1", false),
            ("2002::1", false),
            ("3fff::1", false),
        ];
        for (input, expected) in cases {
            let ip = input.parse::<IpAddr>().expect("valid IP literal");
            assert_eq!(is_public_ip(ip), expected, "address: {input}");
        }
    }

    #[test]
    fn loopback_exception_is_bound_to_exact_origin() {
        let policy =
            AddressPolicy::for_resource("http://localhost:4312/mcp").expect("valid resource URL");
        let AddressPolicy::AllowLoopbackOrigin(origin) = policy else {
            panic!("loopback resource should allow only its origin")
        };
        assert!(origin.matches(&ParsedUrl::parse("http://localhost:4312/token").unwrap()));
        assert!(!origin.matches(&ParsedUrl::parse("http://127.0.0.1:4312/token").unwrap()));
        assert!(!origin.matches(&ParsedUrl::parse("http://localhost:4313/token").unwrap()));
    }

    #[tokio::test]
    async fn loopback_exception_adds_one_origin_and_keeps_the_public_rules() {
        let policy = AddressPolicy::for_resource("http://127.0.0.1:4312/mcp").unwrap();
        // Another loopback origin, or plain http elsewhere, is still refused.
        assert!(matches!(
            policy
                .resolve_and_check("http://127.0.0.1:4313/token")
                .await,
            Err(OAuthError::AddressPolicy)
        ));
        assert!(matches!(
            policy.resolve_and_check("http://192.0.2.1/token").await,
            Err(OAuthError::AddressPolicy)
        ));
        // https to a reserved address follows the public rules (refused).
        assert!(matches!(
            policy.resolve_and_check("https://192.0.2.1/token").await,
            Err(OAuthError::AddressPolicy)
        ));
        // The exact origin itself is allowed.
        assert!(
            policy
                .resolve_and_check("http://127.0.0.1:4312/token")
                .await
                .is_ok()
        );
    }

    #[test]
    fn malformed_explicit_ports_are_rejected() {
        assert!(ParsedUrl::parse("https://example.test:99999/token").is_err());
        assert!(ParsedUrl::parse("https://example.test:abc/token").is_err());
    }

    #[tokio::test]
    async fn public_policy_rejects_discovered_loopback_url() {
        let error = AddressPolicy::Public
            .resolve_and_check("https://127.0.0.1/token")
            .await
            .expect_err("loopback must be refused under Public");
        assert!(matches!(error, OAuthError::AddressPolicy));
    }
}
