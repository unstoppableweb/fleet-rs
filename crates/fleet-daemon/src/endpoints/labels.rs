//! Read-time labels for the local GUI. Socket writers only read cached maps;
//! secret resolution and inventory I/O run in a single background refresh.
#![cfg_attr(
    all(not(unix), not(test)),
    expect(
        dead_code,
        reason = "account labels are only invoked by the Unix socket writer"
    )
)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::endpoint::SecretRef;
use fleet_harness::endpoint::Secret;
use parking_lot::Mutex;
use serde::Deserialize;
use sha2::{Digest as _, Sha256};

use super::rejected_keys::{Stop, redact_key};
use super::{AccountProxyConfig, EndpointService};

#[derive(Default)]
pub(super) struct Labels {
    sources: HashMap<String, Arc<Source>>,
}

struct Source {
    /// The proxy's base URL (the shared record's key).
    base: String,
    url: String,
    key: SecretRef,
    /// The connection's client key (see `resolve_management_key`).
    client: Option<SecretRef>,
    cache: Mutex<Cache>,
}

#[derive(Default)]
struct Cache {
    at: Option<Instant>,
    labels: Arc<HashMap<String, String>>,
    refreshing: bool,
    /// Bounded fingerprints, never credential values or log fields. After
    /// 64 different failed keys, suppress further warnings for this source.
    warned: HashSet<[u8; 32]>,
    resolve_warned: bool,
}

impl Labels {
    pub(super) fn new(config: &[AccountProxyConfig]) -> Self {
        Self {
            sources: config
                .iter()
                .filter_map(|c| {
                    let key = c.management_key.as_ref()?;
                    let base = match super::check_management_url(&c.url) {
                        Ok(base) => base,
                        Err(error) => {
                            tracing::warn!(connection = %c.name, "account labels off: {error}");
                            return None;
                        }
                    };
                    Some((
                        c.name.to_string(),
                        Arc::new(Source {
                            url: format!("{base}/v8/management/credentials"),
                            base,
                            key: key.clone(),
                            client: c.client_key.clone(),
                            cache: Mutex::new(Cache::default()),
                        }),
                    ))
                })
                .collect(),
        }
    }

    fn get(
        &self,
        svc: &Arc<EndpointService>,
        connection: &str,
    ) -> Option<Arc<HashMap<String, String>>> {
        let source = self.sources.get(connection)?;
        let (labels, refresh) = {
            let mut cache = source.cache.lock();
            let refresh = !cache.refreshing
                && cache
                    .at
                    .is_none_or(|at| at.elapsed() >= Duration::from_secs(300));
            if refresh {
                cache.refreshing = true;
            }
            (Arc::clone(&cache.labels), refresh)
        };
        if refresh {
            let address = svc.addresses.get(connection).cloned();
            let source = Arc::clone(source);
            let svc = Arc::clone(svc);
            tokio::spawn(async move { source.refresh(&svc, address.as_deref()).await });
        }
        Some(labels)
    }
}

impl Source {
    async fn refresh(
        &self,
        svc: &EndpointService,
        address: Option<&super::account_proxy::Address>,
    ) {
        let Some(key) = svc
            .resolve_management_key(&self.key, self.client.as_ref())
            .await
        else {
            let mut cache = self.cache.lock();
            cache.refreshing = false;
            cache.at = Some(Instant::now());
            let warn = !cache.resolve_warned;
            cache.resolve_warned = true;
            drop(cache);
            if warn {
                tracing::warn!("account label key unavailable; keeping cached labels or IDs");
            }
            return;
        };
        let answer = svc
            .admitted(&self.base, &key, &self.key, self.client.as_ref(), || {
                fleet_gateway::probe_get(
                    &svc.gateway_config,
                    &self.url,
                    Some(&key),
                    Duration::from_secs(3),
                    4 * 1024 * 1024,
                )
            })
            .await;
        if matches!(answer, Err(Stop::KeyChanged)) {
            self.cache.lock().refreshing = false;
            return;
        }
        let not_admitted = matches!(answer, Err(Stop::NotAdmitted));
        // Parse and hash outside the cache lock: readers only contend with
        // the constant-time map swap, never the bounded response body.
        let labels = answer
            .ok()
            .and_then(|answer| parse(&answer.body, &key))
            .map(|mut labels| {
                if let Some(address) = address {
                    labels.retain(|index, text| !address.echoed(index) && !address.echoed(text));
                }
                labels
            })
            .map(Arc::new);
        let fingerprint: [u8; 32] = Sha256::digest(key.expose().as_bytes()).into();
        let key_matches = svc
            .check_management_key(&self.key, self.client.as_ref(), &key)
            .await
            .is_ok();
        let mut cache = self.cache.lock();
        cache.refreshing = false;
        if !key_matches {
            return;
        }
        cache.at = Some(Instant::now());
        if not_admitted {
            return;
        }
        if let Some(labels) = labels {
            let old = std::mem::replace(&mut cache.labels, labels);
            drop(cache);
            drop(old);
        } else {
            let warn = cache.warned.len() < 64 && cache.warned.insert(fingerprint);
            drop(cache);
            if warn {
                // No key, reference, URL, error, body or account data in logs.
                tracing::warn!("account label refresh failed; keeping cached labels or IDs");
            }
        }
    }
}

// Deserialize only display fields: inventory tokens are discarded.
#[derive(Deserialize)]
struct Inventory {
    files: Vec<InventoryEntry>,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum InventoryEntry {
    Account(Entry),
    Other(serde::de::IgnoredAny),
}
#[derive(Deserialize)]
struct Entry {
    auth_index: String,
    email: Option<String>,
    label: Option<String>,
    account: Option<String>,
    name: Option<String>,
}

fn parse(body: &[u8], key: &Secret) -> Option<HashMap<String, String>> {
    let inventory = serde_json::from_slice::<Inventory>(body).ok()?;
    Some(
        inventory
            .files
            .into_iter()
            .take(4096)
            .filter_map(|e| {
                let InventoryEntry::Account(e) = e else { return None };
                // An answer that echoes the management key keeps none of it.
                if e.auth_index.is_empty()
                    || redact_key(&e.auth_index, key) != e.auth_index
                    || e.auth_index.len() > 128
                    || !e.auth_index.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return None;
                }
                let label = [e.email, e.label, e.account, e.name]
                    .into_iter()
                    .flatten()
                    .map(|s| {
                        s.chars()
                            .filter(|c| !matches!(*c, '\u{061c}' | '\u{2060}' | '\u{feff}' | '\u{2028}' | '\u{2029}' | '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
                            .collect::<String>()
                    })
                    .find(|s| !s.trim().is_empty() && s.len() <= 320 && !s.chars().any(char::is_control))?;
                Some((e.auth_index.to_ascii_lowercase(), redact_key(label.trim(), key).to_owned()))
            })
            .collect(),
    )
}

impl EndpointService {
    #[cfg(test)]
    pub(crate) fn expire_account_labels(&self, connection: &str) {
        if let Some(source) = self.labels.sources.get(connection) {
            source.cache.lock().at = None;
        }
    }

    #[cfg(test)]
    pub(crate) fn account_labels_refreshing(&self, connection: &str) -> bool {
        self.labels
            .sources
            .get(connection)
            .is_some_and(|s| s.cache.lock().refreshing)
    }

    /// Reads only the cached inventory; a cold/stale cache schedules one
    /// background refresh. Neither a socket writer nor a renderer waits on I/O.
    pub(crate) fn label_account(
        self: &Arc<Self>,
        change: &mut fleet_core::event::AccountTransition,
    ) {
        if let Some(labels) = self.labels.get(self, &change.connection) {
            change.from_label = labels.get(&change.from).cloned();
            change.to_label = labels.get(&change.to).cloned();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn k() -> Secret {
        Secret::new("management-key-under-test")
    }

    #[test]
    fn an_echoed_management_key_never_reaches_the_cached_labels() {
        let body = br#"{"files":[
            {"auth_index":"aa11","email":"management-key-under-test"},
            {"auth_index":"bb22","label":"key=management-key-under-test;"},
            {"auth_index":"cc33","email":"user@example.invalid"}]}"#;
        let labels = parse(body, &k()).unwrap();
        let shown = format!("{labels:?}");
        assert!(!shown.contains("management-key-under-test"), "{shown}");
        assert_eq!(labels["aa11"], "<redacted>");
        assert_eq!(labels["cc33"], "user@example.invalid");
    }

    /// Gate re-check item 2: the configured key is
    /// redacted at any length, in an id and in a label.
    #[test]
    fn a_short_configured_key_never_reaches_the_cached_labels() {
        let key = Secret::new("deadbeef");
        let body = br#"{"files":[
            {"auth_index":"aadeadbeef","email":"user@example.invalid"},
            {"auth_index":"bb22","label":"plan deadbeef"}]}"#;
        let labels = parse(body, &key).unwrap();
        assert!(!format!("{labels:?}").contains("deadbeef"));
        assert_eq!(labels.len(), 1);
        assert_eq!(labels["bb22"], "<redacted>");
    }

    #[test]
    fn inventory_parse_failure_is_distinct_from_an_empty_inventory() {
        assert!(parse(b"not-json", &k()).is_none());
        assert!(parse(br#"{"files":{}}"#, &k()).is_none());
        assert_eq!(parse(br#"{"files":[]}"#, &k()), Some(HashMap::new()));
        let labels = parse(br#"{"files":[{"auth_index":"AA11","email":"\u202euser\u200b@example.invalid\u2069"}]}"#, &k()).unwrap();
        assert_eq!(
            labels.get("aa11").map(String::as_str),
            Some("user@example.invalid")
        );
    }

    fn proxy(name: &str, url: &str) -> AccountProxyConfig {
        AccountProxyConfig {
            name: name.into(),
            url: url.to_owned(),
            client_key: None,
            management_key: Some(SecretRef("env:FLEET_TEST_UNUSED".into())),
            keep_chat_on_one_account: true,
            claude: false,
            codex: false,
        }
    }

    #[test]
    fn the_management_key_goes_only_to_https_or_a_loopback_proxy() {
        let labels = Labels::new(&[
            proxy("plain-remote", "http://cpa.example.invalid:8317"),
            proxy("plain-remote-ip", "http://192.0.2.7:8317"),
            proxy("tls-remote", "https://cpa.example.invalid"),
            proxy("loopback-v4", "http://127.0.0.2:8317"),
            proxy("loopback-v6", "http://[::1]:8317"),
            proxy("loopback-name", "http://localhost:8317/"),
        ]);
        let mut kept: Vec<(&str, &str)> = labels
            .sources
            .iter()
            .map(|(name, source)| (name.as_str(), source.url.as_str()))
            .collect();
        kept.sort_unstable();
        assert_eq!(
            kept,
            [
                // The configured URL (and so the `Host` header) is kept; the
                // probe connects to the pinned address (`loopback_address`).
                (
                    "loopback-name",
                    "http://localhost:8317/v8/management/credentials"
                ),
                (
                    "loopback-v4",
                    "http://127.0.0.2:8317/v8/management/credentials"
                ),
                ("loopback-v6", "http://[::1]:8317/v8/management/credentials"),
                (
                    "tls-remote",
                    "https://cpa.example.invalid/v8/management/credentials"
                ),
            ]
        );
    }

    #[test]
    fn only_a_loopback_address_or_the_name_localhost_passes_over_http() {
        use super::super::check_management_url as check;
        assert_eq!(check("http://localhost"), Ok("http://localhost".to_owned()));
        assert_eq!(
            check("http://LocalHost:9/base/"),
            Ok("http://LocalHost:9/base".to_owned())
        );
        // The scheme is case-insensitive (RFC 3986).
        assert_eq!(
            check("HTTPS://cpa.example.invalid"),
            Ok("HTTPS://cpa.example.invalid".to_owned())
        );
        assert_eq!(
            check("Http://localhost:9"),
            Ok("Http://localhost:9".to_owned())
        );
        assert!(check("HTTP://cpa.example.invalid").is_err());
        assert_eq!(
            check("https://localhost:8443"),
            Ok("https://localhost:8443".to_owned()),
            "TLS checks the name"
        );
        for url in [
            "http://[localhost]:8317",
            "http://[localhost]",
            "http://[127.0.0.1]:8317",
            "http://localhost.example",
            "http://localhost.example:8317",
            "http://127.0.0.1.example",
            "http://localhost.",
            "http://[::ffff:127.0.0.1]:8317",
            "http://0.0.0.0:8317",
        ] {
            assert!(check(url).is_err(), "{url}");
        }
    }
}
