//! Address validation for token-provided relay URLs (wire spec §1.1).
//!
//! IP classification mirrors `crates/fleet-oauth/src/address.rs`; the relay
//! uses its own WebSocket schemes and caller-selected loopback policy.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use tokio_tungstenite::tungstenite::http::Uri;

use super::{CONNECT_PATH, RelayError};

/// A parsed relay endpoint whose resolved addresses passed the destination policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CheckedAddress {
    /// The original host without IPv6 brackets, used for TLS name validation.
    pub(super) host: String,
    /// Canonical WebSocket URL with the relay path and no query or fragment.
    pub(super) url: String,
    /// One checked address to which the TCP connection must be pinned.
    pub(super) addr: SocketAddr,
    /// Whether the connection uses TLS (`wss`).
    pub(super) tls: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedAddress {
    scheme: String,
    host: String,
    authority: String,
    port: u16,
}

/// Resolves and checks every address returned for a relay URL.
///
/// Public destinations must use `wss` and resolve only to public addresses.
/// When `allow_loopback` is set (a loopback Canopy origin), a `localhost` or
/// literal loopback host is also accepted with either WebSocket scheme, and all
/// its resolved addresses must be loopback; any other host keeps the public rule.
pub(super) async fn resolve_and_check(
    url: &str,
    allow_loopback: bool,
) -> Result<CheckedAddress, RelayError> {
    let parsed = ParsedAddress::parse(url)?;
    let loopback = allow_loopback && is_loopback_host(&parsed.host);
    if !loopback && parsed.scheme != "wss" {
        return Err(RelayError::AddressPolicy);
    }

    let mut addresses = tokio::net::lookup_host((parsed.host.as_str(), parsed.port))
        .await
        .map_err(|_| RelayError::Network)?
        .collect::<Vec<_>>();
    if addresses.is_empty() {
        return Err(RelayError::Network);
    }
    if !all_addresses_allowed(&parsed, allow_loopback, &addresses) {
        return Err(RelayError::AddressPolicy);
    }

    if parsed.host.eq_ignore_ascii_case("localhost") {
        addresses.sort_by_key(SocketAddr::is_ipv6);
    }
    let addr = addresses.first().copied().ok_or(RelayError::Network)?;
    let tls = parsed.scheme == "wss";
    let checked_url = format!("{}://{}{}", parsed.scheme, parsed.authority, CONNECT_PATH);

    Ok(CheckedAddress {
        host: parsed.host,
        url: checked_url,
        addr,
        tls,
    })
}

impl ParsedAddress {
    fn parse(input: &str) -> Result<Self, RelayError> {
        // URI excludes fragments; discard them before parsing. The token URL's
        // path and query are replaced in full by CONNECT_PATH below.
        let without_fragment = input.split_once('#').map_or(input, |(before, _)| before);
        let uri: Uri = without_fragment
            .parse()
            .map_err(|_| RelayError::AddressPolicy)?;
        let scheme = uri
            .scheme_str()
            .map(str::to_ascii_lowercase)
            .ok_or(RelayError::AddressPolicy)?;
        if !matches!(scheme.as_str(), "ws" | "wss") {
            return Err(RelayError::AddressPolicy);
        }

        let authority = uri
            .authority()
            .ok_or(RelayError::AddressPolicy)?
            .as_str()
            .to_owned();
        // Check the raw authority so even an empty user name is refused.
        if authority.contains('@') {
            return Err(RelayError::AddressPolicy);
        }
        let host = uri
            .host()
            .filter(|host| !host.is_empty())
            .ok_or(RelayError::AddressPolicy)?
            .trim_matches(['[', ']'])
            .to_owned();
        let explicit_port = explicit_port(&authority)?;
        let port = match explicit_port {
            Some(port) => parse_port(port)?,
            None if scheme == "wss" => 443,
            None => 80,
        };

        Ok(Self {
            scheme,
            host,
            authority,
            port,
        })
    }
}

fn explicit_port(authority: &str) -> Result<Option<&str>, RelayError> {
    if authority.starts_with('[') {
        let (_, suffix) = authority.split_once(']').ok_or(RelayError::AddressPolicy)?;
        return match suffix {
            "" => Ok(None),
            suffix => suffix
                .strip_prefix(':')
                .map(Some)
                .ok_or(RelayError::AddressPolicy),
        };
    }

    match authority.split_once(':') {
        Some((host, port)) if !host.is_empty() && !host.contains(':') => Ok(Some(port)),
        Some(_) => Err(RelayError::AddressPolicy),
        None => Ok(None),
    }
}

fn parse_port(port: &str) -> Result<u16, RelayError> {
    if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(RelayError::AddressPolicy);
    }
    let port = port.parse::<u16>().map_err(|_| RelayError::AddressPolicy)?;
    if port == 0 {
        return Err(RelayError::AddressPolicy);
    }
    Ok(port)
}

fn all_addresses_allowed(
    parsed: &ParsedAddress,
    allow_loopback: bool,
    addresses: &[SocketAddr],
) -> bool {
    let loopback = allow_loopback && is_loopback_host(&parsed.host);
    !addresses.is_empty()
        && addresses.iter().all(|address| {
            if loopback {
                is_loopback_ip(address.ip())
            } else {
                parsed.scheme == "wss" && is_public_ip(address.ip())
            }
        })
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host.parse::<IpAddr>().is_ok_and(is_loopback_ip)
}

fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ipv4) => ipv4.is_loopback(),
        IpAddr::V6(ipv6) => {
            ipv6.is_loopback() || ipv6.to_ipv4_mapped().is_some_and(|ipv4| ipv4.is_loopback())
        }
    }
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ipv4) => is_public_v4(ipv4),
        IpAddr::V6(ipv6) => {
            if let Some(ipv4) = ipv6.to_ipv4_mapped() {
                return is_public_v4(ipv4);
            }
            let segments = ipv6.segments();
            // Globally routable IPv6 unicast currently lives in 2000::/3.
            if segments[0] & 0xe000 != 0x2000 {
                return false;
            }
            // Reject special-purpose assignments, documentation, and 6to4.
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

    fn parsed(input: &str) -> ParsedAddress {
        ParsedAddress::parse(input).unwrap()
    }

    fn socket(input: &str) -> SocketAddr {
        input.parse().unwrap()
    }

    #[test]
    fn replaces_path_and_drops_query_and_fragment() {
        let parsed =
            ParsedAddress::parse("WSS://Relay.Example:8443/token?secret=value#part").unwrap();
        assert_eq!(parsed.scheme, "wss");
        assert_eq!(parsed.host, "Relay.Example");
        assert_eq!(parsed.authority, "Relay.Example:8443");
        assert_eq!(parsed.port, 8443);
        assert_eq!(
            format!("{}://{}{}", parsed.scheme, parsed.authority, CONNECT_PATH),
            "wss://Relay.Example:8443/v2/connect"
        );
    }

    #[test]
    fn rejects_userinfo_and_invalid_ports() {
        for input in [
            "wss://user:password@relay.example",
            "wss://@relay.example",
            "wss://relay.example:",
            "wss://relay.example:abc",
            "wss://relay.example:65536",
            "wss://relay.example:0",
        ] {
            assert_eq!(
                ParsedAddress::parse(input),
                Err(RelayError::AddressPolicy),
                "{input}"
            );
        }
    }

    #[test]
    fn address_policy_accepts_only_public_ips_for_wss() {
        let public = parsed("wss://relay.example");
        let cases = [
            ("1.1.1.1:443", true),
            ("0.0.0.0:443", false),
            ("10.0.0.1:443", false),
            ("100.64.0.1:443", false),
            ("127.0.0.1:443", false),
            ("169.254.0.1:443", false),
            ("172.16.0.1:443", false),
            ("192.168.0.1:443", false),
            ("198.18.0.1:443", false),
            ("198.51.100.1:443", false),
            ("203.0.113.1:443", false),
            ("192.0.2.1:443", false),
            ("224.0.0.1:443", false),
            ("240.0.0.1:443", false),
            ("[2001:4860:4860::8888]:443", true),
            ("[2001:db8::1]:443", false),
            ("[2001::1]:443", false),
            ("[2002::1]:443", false),
            ("[3fff::1]:443", false),
            ("[fc00::1]:443", false),
            ("[fe80::1]:443", false),
            ("[::1]:443", false),
            ("[::]:443", false),
            ("[ff02::1]:443", false),
            ("[::ffff:1.1.1.1]:443", true),
            ("[::ffff:100.64.0.1]:443", false),
            ("[::ffff:192.0.2.1]:443", false),
            ("[::ffff:10.0.0.1]:443", false),
        ];
        for (address, expected) in cases {
            assert_eq!(
                all_addresses_allowed(&public, false, &[socket(address)]),
                expected,
                "address: {address}"
            );
        }
        assert!(!all_addresses_allowed(
            &public,
            false,
            &[socket("1.1.1.1:443"), socket("127.0.0.1:443")]
        ));
        assert!(!all_addresses_allowed(
            &parsed("ws://relay.example"),
            false,
            &[socket("1.1.1.1:80")]
        ));
    }

    #[test]
    fn loopback_requires_a_loopback_host_and_all_loopback_results() {
        for host in ["localhost", "LOCALHOST", "127.0.0.1", "[::1]"] {
            let parsed = ParsedAddress::parse(&format!("ws://{host}:4313")).unwrap();
            assert!(all_addresses_allowed(
                &parsed,
                true,
                &[socket("127.0.0.1:4313"), socket("[::1]:4313")]
            ));
        }

        let hostname = parsed("wss://localhost");
        assert!(all_addresses_allowed(
            &hostname,
            true,
            &[socket("[::ffff:127.0.0.1]:443")]
        ));
        assert!(!all_addresses_allowed(
            &hostname,
            true,
            &[socket("127.0.0.1:443"), socket("1.1.1.1:443")]
        ));
        assert!(!all_addresses_allowed(
            &parsed("ws://localhost.example"),
            true,
            &[socket("127.0.0.1:80")]
        ));
        assert!(!all_addresses_allowed(
            &parsed("wss://10.0.0.1"),
            true,
            &[socket("10.0.0.1:443")]
        ));
        // The loopback allowance is additive: a public `wss` relay still passes.
        assert!(all_addresses_allowed(
            &parsed("wss://relay.example"),
            true,
            &[socket("1.1.1.1:443")]
        ));
    }

    #[tokio::test]
    async fn resolves_literal_ipv6_loopback_and_returns_the_pinned_endpoint() {
        let checked = resolve_and_check("ws://[::1]:4313/token?ignored=yes#fragment", true)
            .await
            .unwrap();

        assert_eq!(checked.host, "::1");
        assert_eq!(checked.url, "ws://[::1]:4313/v2/connect");
        assert_eq!(checked.addr, "[::1]:4313".parse().unwrap());
        assert!(!checked.tls);
        let secure = resolve_and_check("wss://127.0.0.1:4433/prefix", true)
            .await
            .unwrap();
        assert_eq!(secure.addr, "127.0.0.1:4433".parse().unwrap());
        assert!(secure.tls);
        assert_eq!(secure.url, "wss://127.0.0.1:4433/v2/connect");
    }
}
