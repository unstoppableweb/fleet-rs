//! Demo mode's endpoint profiles: the daemon's role for the Settings page's
//! account proxy section. Two config profiles shaped like an `[[account_proxy]]`
//! connection (`cpa-claude`, `cpa-codex`, the harness defaults) and one stored
//! gateway profile, tests whose outcome follows the address (so every failure
//! can be shown), and synthetic route statistics for the sessions that use
//! them, plus the `[[account_proxy]]` connection itself (the Settings card), whose
//! check outcome follows the address too. Nothing here touches the network.

use std::collections::BTreeMap;

use compact_str::CompactString;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
};
use fleet_core::model::HarnessKind;
use fleet_core::{EndpointId, SessionId, Timestamp};
use fleet_protocol::{
    AccountProxy, AccountProxyResult, EndpointInfo, EndpointSource, EndpointTest, ProxyCheck,
    ProxyFailure, ProxyModel, RouteAccount, RouteAttribution, SessionRoute, TestFailure,
};
use uuid::Uuid;

/// The Claude profile of the demo account proxy.
#[must_use]
pub const fn cpa_claude_id() -> EndpointId {
    EndpointId::from_uuid(Uuid::from_u128(0x00c0_a001))
}

/// The Codex profile of the demo account proxy.
#[must_use]
pub const fn cpa_codex_id() -> EndpointId {
    EndpointId::from_uuid(Uuid::from_u128(0x00c0_a002))
}

/// The profile demo session number `n` of harness `kind` was routed through:
/// about one Claude and one Codex session in twelve.
#[must_use]
pub const fn endpoint_for(kind: HarnessKind, n: usize) -> Option<EndpointId> {
    match (kind, (n / 4) % 3) {
        (HarnessKind::Claude, 0) => Some(cpa_claude_id()),
        (HarnessKind::Codex, 0) => Some(cpa_codex_id()),
        _ => None,
    }
}

fn profile(
    id: EndpointId,
    name: &str,
    api: EndpointApi,
    url: &str,
    auth: EndpointAuth,
) -> EndpointProfile {
    EndpointProfile {
        id,
        name: name.into(),
        api,
        base_url: url.to_owned(),
        auth,
        headers: BTreeMap::new(),
        model_map: BTreeMap::new(),
        compat: EndpointCompat::default(),
        via: EndpointVia::Gateway,
    }
}

/// The profiles the demo daemon starts with.
fn initial() -> Vec<EndpointInfo> {
    let mut corp = profile(
        EndpointId::from_uuid(Uuid::from_u128(0x00c0_a003)),
        "corp-gateway",
        EndpointApi::Anthropic,
        "https://llm.example.com",
        EndpointAuth::ApiKey {
            secret: SecretRef("keychain:fleet/corp".into()),
        },
    );
    corp.model_map
        .insert("claude-opus-4".into(), "claude-opus-4-1".into());
    corp.headers
        .insert("x-team".into(), "<redacted>".to_owned());
    let mut list = derived(
        "http://127.0.0.1:8317",
        Some(&SecretRef("env:CPA_CLIENT_KEY".into())),
        EndpointSource::Config,
    )
    .to_vec();
    list.push(EndpointInfo {
        profile: corp,
        source: EndpointSource::Store,
        shadowed: false,
        default_for: Vec::new(),
        default_for_agents: Vec::new(),
        connection: None,
    });
    list
}

/// The two profiles a connection to the proxy at `url` derives, as the
/// daemon lists them: Claude at the address, Codex at `/v1`, each the default
/// of its harness and named for the connection `cpa`.
fn derived(url: &str, key: Option<&SecretRef>, source: EndpointSource) -> [EndpointInfo; 2] {
    let auth = || {
        key.map_or(EndpointAuth::None, |key| EndpointAuth::Bearer {
            secret: key.clone(),
        })
    };
    let info = |id, name, api, url: &str, kind| EndpointInfo {
        profile: profile(id, name, api, url, auth()),
        source,
        shadowed: false,
        default_for: vec![kind],
        default_for_agents: Vec::new(),
        connection: Some("cpa".into()),
    };
    [
        info(
            cpa_claude_id(),
            "cpa-claude",
            EndpointApi::Anthropic,
            url,
            HarnessKind::Claude,
        ),
        info(
            cpa_codex_id(),
            "cpa-codex",
            EndpointApi::OpenAiResponses,
            &format!("{url}/v1"),
            HarnessKind::Codex,
        ),
    ]
}

/// When the demo proxy checks "ran": fixed, so screenshots repeat
/// (2026-01-01 12:00 UTC).
const CHECKED_AT: Timestamp = Timestamp(1_767_268_800_000);

/// The models the demo proxy serves.
const PROXY_MODELS: [(&str, &str); 8] = [
    ("claude-opus-4-1", "anthropic"),
    ("claude-sonnet-4-5", "anthropic"),
    ("claude-haiku-4-5", "anthropic"),
    ("gpt-5", "openai"),
    ("gpt-5-codex", "openai"),
    ("gpt-5-mini", "openai"),
    ("gemini-2.5-pro", "google"),
    ("gemini-2.5-flash", "google"),
];

/// What checking the demo account proxy at `url` (with the key `key` names)
/// finds. The outcome follows the address so every failure can be shown: no
/// scheme and a space in it (or nothing) is a bad address; otherwise the
/// first label of the host picks it (`dns.`, `refused.`, `tls.`, `timeout.`,
/// `notproxy.`, `unauthorized.`, `blocked.`, `servererror.`); a key reference
/// containing `MISSING` cannot be read; anything else works. For example
/// `https://dns.proxy.test`.
#[must_use]
pub fn demo_proxy_check(url: &str, key: Option<&SecretRef>) -> ProxyCheck {
    let url = url.trim();
    let host = crate::model::host_of(url).to_lowercase();
    let label = host.split([':', '.']).next().unwrap_or_default().to_owned();
    let (failure, status) = if !url.contains("://") && (url.is_empty() || url.contains(' ')) {
        (Some(ProxyFailure::BadUrl), None)
    } else {
        match label.as_str() {
            "dns" => (Some(ProxyFailure::Dns), None),
            "refused" => (Some(ProxyFailure::Refused), None),
            "tls" => (Some(ProxyFailure::Tls), None),
            "timeout" => (Some(ProxyFailure::Timeout), None),
            "notproxy" => (Some(ProxyFailure::NotProxy), Some(200)),
            "unauthorized" => (Some(ProxyFailure::Unauthorized), Some(401)),
            "blocked" => (Some(ProxyFailure::Blocked), Some(403)),
            "servererror" => (Some(ProxyFailure::ServerError), Some(502)),
            _ if key.is_some_and(|k| k.0.contains("MISSING")) => {
                (Some(ProxyFailure::Credentials), None)
            }
            _ => (None, Some(200)),
        }
    };
    let ok = failure.is_none();
    ProxyCheck {
        ok,
        failure,
        status,
        version: ok.then(|| "8.0.27".to_owned()),
        models: if ok {
            PROXY_MODELS
                .iter()
                .map(|(id, owner)| ProxyModel {
                    id: (*id).into(),
                    owned_by: Some((*owner).into()),
                })
                .collect()
        } else {
            Vec::new()
        },
        checked_at: CHECKED_AT,
        elapsed_ms: if ok { 41 } else { 7 },
        message: None,
    }
}

/// The connection the demo daemon starts with: declared in `config.toml`.
fn initial_proxy() -> AccountProxy {
    let key = SecretRef("env:CPA_CLIENT_KEY".into());
    AccountProxy {
        name: "cpa".into(),
        url: "http://127.0.0.1:8317".to_owned(),
        source: EndpointSource::Config,
        routes: vec![HarnessKind::Claude, HarnessKind::Codex],
        check: Some(demo_proxy_check("http://127.0.0.1:8317", Some(&key))),
        key: Some(key),
    }
}

/// The demo daemon's endpoint registry.
#[derive(Debug)]
pub struct DemoEndpoints {
    profiles: Vec<EndpointInfo>,
    proxy: Option<AccountProxy>,
}

impl Default for DemoEndpoints {
    fn default() -> Self {
        Self::new()
    }
}

impl DemoEndpoints {
    /// The registry a demo daemon starts with.
    #[must_use]
    pub fn new() -> Self {
        Self {
            profiles: initial(),
            proxy: Some(initial_proxy()),
        }
    }

    /// A registry with no account proxy connection (and so none of the
    /// profiles derived from one): the empty state of the card.
    #[must_use]
    pub fn without_proxy() -> Self {
        let mut profiles = initial();
        profiles.retain(|p| p.connection.is_none());
        Self {
            profiles,
            proxy: None,
        }
    }

    /// The account proxy connection, when there is one.
    #[must_use]
    pub fn proxy(&self) -> Option<AccountProxy> {
        self.proxy.clone()
    }

    /// Checks the proxy at `url` and saves it when the check is ok, as the
    /// daemon does: a failed check saves nothing and answers with the previous
    /// connection. A connection declared in `config.toml` is refused the same
    /// way (a failed check with the reason, the connection unchanged).
    pub fn set_proxy(&mut self, url: &str, key: Option<SecretRef>) -> AccountProxyResult {
        if self
            .proxy
            .as_ref()
            .is_some_and(|p| p.source == EndpointSource::Config)
        {
            let mut check = demo_proxy_check(url, key.as_ref());
            check.ok = false;
            check.failure = Some(ProxyFailure::Other);
            check.models.clear();
            check.version = None;
            check.message =
                Some("the connection is declared in config.toml; change it there".to_owned());
            return AccountProxyResult {
                check,
                proxy: self.proxy.clone(),
            };
        }
        let check = demo_proxy_check(url, key.as_ref());
        if check.ok {
            let url = url.trim().trim_end_matches('/');
            let url = if url.contains("://") {
                url.to_owned()
            } else {
                format!("https://{url}")
            };
            self.set_derived(derived(&url, key.as_ref(), EndpointSource::Store));
            self.proxy = Some(AccountProxy {
                name: "cpa".into(),
                url,
                key,
                source: EndpointSource::Store,
                routes: vec![HarnessKind::Claude, HarnessKind::Codex],
                check: Some(check.clone()),
            });
        }
        AccountProxyResult {
            check,
            proxy: self.proxy.clone(),
        }
    }

    /// Checks the saved proxy again and keeps the answer.
    ///
    /// # Errors
    ///
    /// The daemon's reason when no connection is saved.
    pub fn test_proxy(&mut self) -> Result<AccountProxyResult, String> {
        let proxy = self
            .proxy
            .as_mut()
            .ok_or_else(|| "no account proxy is connected".to_owned())?;
        let check = demo_proxy_check(&proxy.url, proxy.key.as_ref());
        proxy.check = Some(check.clone());
        Ok(AccountProxyResult {
            check,
            proxy: Some(proxy.clone()),
        })
    }

    /// Forgets the saved proxy.
    ///
    /// # Errors
    ///
    /// The daemon's reason for a connection `config.toml` declares, or none.
    pub fn remove_proxy(&mut self) -> Result<(), String> {
        match &self.proxy {
            None => Err("no account proxy is connected".to_owned()),
            Some(p) if p.source == EndpointSource::Config => {
                Err("the connection is declared in config.toml; remove it there".to_owned())
            }
            Some(_) => {
                self.proxy = None;
                self.set_derived([]);
                Ok(())
            }
        }
    }

    /// Replaces the profiles derived from the connection (first in the list).
    fn set_derived<const N: usize>(&mut self, derived: [EndpointInfo; N]) {
        self.profiles.retain(|p| p.connection.is_none());
        self.profiles.splice(0..0, derived);
    }

    /// Every profile.
    #[must_use]
    pub fn list(&self) -> Vec<EndpointInfo> {
        self.profiles.clone()
    }

    /// Creates or updates a stored profile, with the daemon's refusals for a
    /// config profile and a name already taken.
    ///
    /// # Errors
    ///
    /// The daemon's reason, in its words.
    pub fn save(&mut self, profile: EndpointProfile) -> Result<EndpointInfo, String> {
        if self
            .profiles
            .iter()
            .any(|p| p.profile.id == profile.id && p.source == EndpointSource::Config)
        {
            return Err(format!(
                "endpoint `{}` is declared in config.toml and cannot be changed through the API",
                profile.name
            ));
        }
        if self
            .profiles
            .iter()
            .any(|p| p.profile.name == profile.name && p.profile.id != profile.id)
        {
            return Err(format!(
                "an endpoint named `{}` already exists",
                profile.name
            ));
        }
        let info = EndpointInfo {
            profile,
            source: EndpointSource::Store,
            shadowed: false,
            default_for: Vec::new(),
            default_for_agents: Vec::new(),
            connection: None,
        };
        match self
            .profiles
            .iter_mut()
            .find(|p| p.profile.id == info.profile.id)
        {
            Some(existing) => *existing = info.clone(),
            None => self.profiles.push(info.clone()),
        }
        Ok(info)
    }

    /// Deletes a stored profile.
    ///
    /// # Errors
    ///
    /// The daemon's reason for a config profile or an unknown one.
    pub fn remove(&mut self, id: EndpointId) -> Result<(), String> {
        match self.profiles.iter().position(|p| p.profile.id == id) {
            None => Err(format!("endpoint {id} not found")),
            Some(ix) if self.profiles[ix].source == EndpointSource::Config => {
                Err("this endpoint is declared in config.toml; remove it there".to_owned())
            }
            Some(ix) => {
                self.profiles.remove(ix);
                Ok(())
            }
        }
    }

    /// What testing `id` finds. The outcome follows the profile so each
    /// answer can be shown: an address on port 1 is unreachable, one with
    /// `/missing` in it answers 404, a name starting `badkey` is rejected, one
    /// starting `old` runs an old proxy; anything else works.
    ///
    /// # Errors
    ///
    /// The daemon's reason for an unknown profile.
    pub fn test(&self, id: EndpointId) -> Result<EndpointTest, String> {
        let info = self
            .profiles
            .iter()
            .find(|p| p.profile.id == id)
            .ok_or_else(|| format!("endpoint profile {id} not found"))?;
        let p = &info.profile;
        let path = if p.base_url.trim_end_matches('/').ends_with("/v1") {
            "/models"
        } else {
            "/v1/models"
        };
        let mut test = EndpointTest {
            endpoint: id,
            name: p.name.clone(),
            via: p.via,
            path: path.to_owned(),
            ok: false,
            status: None,
            elapsed_ms: 38 + u64::try_from(p.name.len()).unwrap_or(0) * 3,
            attribution: Vec::new(),
            error: None,
            failure: None,
            models: Vec::new(),
            models_total: 0,
            proxy_version: None,
        };
        let fail = |test: &mut EndpointTest, status: Option<u16>, failure| {
            test.status = status;
            test.failure = Some(failure);
        };
        if p.base_url.contains(":1/") || p.base_url.ends_with(":1") {
            fail(&mut test, Some(502), TestFailure::Unreachable);
            test.elapsed_ms = 4;
        } else if p.base_url.contains("/missing") {
            fail(&mut test, Some(404), TestFailure::NotFound);
        } else if p.name.starts_with("badkey") {
            fail(&mut test, Some(401), TestFailure::Unauthorized);
        } else {
            test.ok = true;
            test.status = Some(200);
            test.models = [
                "claude-opus-4-1",
                "claude-sonnet-4-5",
                "claude-haiku-4-5",
                "gpt-5",
                "gpt-5-codex",
            ]
            .map(str::to_owned)
            .to_vec();
            test.models_total = 12;
            test.proxy_version = Some(
                if p.name.starts_with("old") {
                    "7.4.0"
                } else {
                    "8.0.27"
                }
                .to_owned(),
            );
            test.attribution = vec![RouteAttribution {
                header: "x-cpa-trace-id".to_owned(),
                last_value: Some("20260101120000-a1-req9".to_owned()),
                count: 1,
            }];
        }
        Ok(test)
    }
}

/// Synthetic route statistics for `session`, which uses `endpoint` (named
/// `name`): a few dozen requests, one rejected key on some, and two proxy
/// accounts. Deterministic in the session id, so a screenshot repeats.
#[must_use]
pub fn demo_route(session: SessionId, endpoint: EndpointId, name: &CompactString) -> SessionRoute {
    let seed = u64::from(session.as_bytes()[15]);
    let requests = 12 + seed % 40;
    let rejected = u64::from(seed % 17 == 0);
    let first = requests * 2 / 3;
    SessionRoute {
        session,
        endpoint,
        name: name.clone(),
        requests,
        in_flight: 0,
        success: requests - rejected - u64::from(seed % 11 == 0),
        client_errors: rejected,
        server_errors: u64::from(seed % 11 == 0),
        upstream_errors: 0,
        credential_rejections: rejected,
        observation_drops: 0,
        bytes_in: requests * 4_000,
        bytes_out: requests * 12_000,
        attribution: Vec::new(),
        connection: Some("cpa".into()),
        cpa_version: Some("8.0.27".to_owned()),
        accounts: vec![
            RouteAccount {
                auth_index: "a1b2c3".to_owned(),
                responses: first,
                current: seed % 2 == 0,
            },
            RouteAccount {
                auth_index: "d4e5f6".to_owned(),
                responses: requests - first,
                current: seed % 2 == 1,
            },
        ],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(name: &str, url: &str) -> EndpointProfile {
        profile(
            EndpointId::new(),
            name,
            EndpointApi::Anthropic,
            url,
            EndpointAuth::None,
        )
    }

    #[test]
    fn saving_follows_the_daemons_rules_for_config_profiles_and_names() {
        let mut demo = DemoEndpoints::new();
        let added = demo
            .save(stored("mine", "http://127.0.0.1:9000"))
            .expect("new name");
        assert_eq!(added.source, EndpointSource::Store);
        assert_eq!(demo.list().len(), 4);
        // An update by id replaces.
        let mut edited = added.profile.clone();
        edited.base_url = "http://127.0.0.1:9001".into();
        demo.save(edited).expect("update");
        assert_eq!(demo.list().len(), 4);
        // A name another profile has is refused, a config profile is read-only.
        assert!(
            demo.save(stored("mine", "http://127.0.0.1:1"))
                .is_err_and(|e| e.contains("already exists"))
        );
        let mut config = demo.list()[0].profile.clone();
        config.base_url = "http://127.0.0.1:1".into();
        assert!(
            demo.save(config)
                .is_err_and(|e| e.contains("declared in config.toml"))
        );
    }

    #[test]
    fn removal_is_for_stored_profiles_only() {
        let mut demo = DemoEndpoints::new();
        assert!(
            demo.remove(cpa_claude_id())
                .is_err_and(|e| e.contains("config.toml"))
        );
        let stored_id = demo.list()[2].profile.id;
        demo.remove(stored_id).expect("stored");
        assert_eq!(demo.list().len(), 2);
        assert!(demo.remove(stored_id).is_err());
    }

    #[test]
    fn a_test_follows_the_address_so_every_outcome_can_be_shown() {
        let mut demo = DemoEndpoints::new();
        let ok = demo.test(cpa_claude_id()).expect("known");
        assert!(ok.ok && ok.models_total == 12 && ok.proxy_version.as_deref() == Some("8.0.27"));
        let mut add = |name: &str, url: &str| {
            let p = stored(name, url);
            let id = p.id;
            demo.save(p).expect("saved");
            id
        };
        let down = add("down", "http://127.0.0.1:1");
        let missing = add("nothing", "http://127.0.0.1:9/missing");
        let badkey = add("badkey-1", "http://127.0.0.1:9");
        let old = add("old-proxy", "http://127.0.0.1:9");
        let failure = |id| demo.test(id).expect("known").failure;
        assert_eq!(failure(down), Some(TestFailure::Unreachable));
        assert_eq!(failure(missing), Some(TestFailure::NotFound));
        assert_eq!(failure(badkey), Some(TestFailure::Unauthorized));
        assert_eq!(
            demo.test(old).expect("known").proxy_version.as_deref(),
            Some("7.4.0")
        );
        assert!(demo.test(EndpointId::new()).is_err());
    }

    #[test]
    fn some_demo_sessions_use_the_proxy_and_their_routes_repeat() {
        let used = (0..48)
            .filter(|n| endpoint_for(HarnessKind::Claude, *n).is_some())
            .count();
        assert_eq!(used, 16, "a third of the Claude sessions");
        assert_eq!(endpoint_for(HarnessKind::Acp, 0), None);
        let id = SessionId::new();
        let a = demo_route(id, cpa_claude_id(), &"cpa-claude".into());
        assert_eq!(a, demo_route(id, cpa_claude_id(), &"cpa-claude".into()));
        assert_eq!(a.success + a.client_errors + a.server_errors, a.requests);
        assert_eq!(
            a.accounts.iter().map(|x| x.responses).sum::<u64>(),
            a.requests
        );
    }

    #[test]
    fn the_demo_connection_starts_in_config_and_is_read_only() {
        let mut demo = DemoEndpoints::new();
        let p = demo.proxy().expect("connected");
        assert_eq!(p.source, EndpointSource::Config);
        assert_eq!(p.url, "http://127.0.0.1:8317");
        assert_eq!(p.routes, vec![HarnessKind::Claude, HarnessKind::Codex]);
        let check = p.check.expect("checked");
        assert!(check.ok && check.models.len() == 8 && check.version.as_deref() == Some("8.0.27"));
        let refused = demo.set_proxy("http://other:1", None);
        assert!(!refused.check.ok);
        assert!(
            refused
                .check
                .message
                .is_some_and(|m| m.contains("config.toml"))
        );
        assert_eq!(refused.proxy, demo.proxy(), "unchanged");
        assert!(
            demo.remove_proxy()
                .is_err_and(|e| e.contains("config.toml"))
        );
        assert!(demo.test_proxy().expect("connected").check.ok);
    }

    #[test]
    fn a_proxy_check_follows_the_address_so_every_failure_can_be_shown() {
        let fails = |url: &str| demo_proxy_check(url, None).failure;
        assert_eq!(fails(""), Some(ProxyFailure::BadUrl));
        assert_eq!(fails("not a url"), Some(ProxyFailure::BadUrl));
        assert_eq!(fails("https://dns.proxy.test"), Some(ProxyFailure::Dns));
        assert_eq!(
            fails("http://refused.proxy.test:8317/x"),
            Some(ProxyFailure::Refused)
        );
        assert_eq!(fails("tls.proxy.test"), Some(ProxyFailure::Tls));
        assert_eq!(
            fails("https://timeout.proxy.test"),
            Some(ProxyFailure::Timeout)
        );
        assert_eq!(fails("https://notproxy.test"), Some(ProxyFailure::NotProxy));
        assert_eq!(
            fails("https://unauthorized.test"),
            Some(ProxyFailure::Unauthorized)
        );
        assert_eq!(fails("https://blocked.test"), Some(ProxyFailure::Blocked));
        assert_eq!(
            fails("https://servererror.test"),
            Some(ProxyFailure::ServerError)
        );
        assert_eq!(
            demo_proxy_check("https://servererror.test", None).status,
            Some(502)
        );
        let missing = SecretRef("env:MISSING_KEY".into());
        assert_eq!(
            demo_proxy_check("https://proxy.test", Some(&missing)).failure,
            Some(ProxyFailure::Credentials)
        );
        assert!(demo_proxy_check("https://proxy.test", None).ok);
    }

    #[test]
    fn connecting_saves_only_a_working_proxy_and_disconnecting_forgets_it() {
        let mut demo = DemoEndpoints::without_proxy();
        assert!(demo.proxy().is_none());
        assert!(
            demo.list().iter().all(|e| e.connection.is_none()),
            "nothing derived from a connection"
        );
        let failed = demo.set_proxy("https://dns.proxy.test", None);
        assert!(!failed.check.ok && failed.proxy.is_none() && demo.proxy().is_none());
        let key = SecretRef("env:CPA_CLIENT_KEY".into());
        assert!(demo.list().iter().all(|e| e.connection.is_none()));
        let saved = demo.set_proxy("proxy.test/", Some(key.clone()));
        let p = saved.proxy.expect("saved");
        // The connection derives its two profiles, ahead of the others.
        let listed = demo.list();
        let derived: Vec<_> = listed.iter().filter(|e| e.connection.is_some()).collect();
        assert_eq!(derived.len(), 2);
        assert_eq!(
            (
                derived[0].profile.name.as_str(),
                derived[0].profile.base_url.as_str(),
                derived[0].default_for.as_slice(),
            ),
            (
                "cpa-claude",
                "https://proxy.test",
                [HarnessKind::Claude].as_slice()
            )
        );
        assert_eq!(
            (
                derived[1].profile.name.as_str(),
                derived[1].profile.base_url.as_str(),
                derived[1].profile.api,
            ),
            (
                "cpa-codex",
                "https://proxy.test/v1",
                EndpointApi::OpenAiResponses
            )
        );
        assert_eq!(
            derived[0].profile.auth,
            EndpointAuth::Bearer {
                secret: key.clone()
            }
        );
        assert_eq!(
            (p.url.as_str(), p.source),
            ("https://proxy.test", EndpointSource::Store)
        );
        assert_eq!(p.key, Some(key.clone()));
        // A later failed save answers with the connection that stays.
        let again = demo.set_proxy("https://refused.proxy.test", None);
        assert!(!again.check.ok);
        assert_eq!(again.proxy, demo.proxy());
        assert_eq!(demo.list(), listed, "a failed save changes no profile");
        // Saving again replaces the derived profiles, not adds to them.
        demo.set_proxy("https://other.proxy.test", None);
        let replaced = demo.list();
        assert_eq!(
            replaced.iter().filter(|e| e.connection.is_some()).count(),
            2
        );
        assert_eq!(replaced[0].profile.base_url, "https://other.proxy.test");
        assert_eq!(replaced[0].profile.auth, EndpointAuth::None);
        demo.set_proxy("https://proxy.test", Some(key.clone()));
        assert_eq!(
            demo.proxy().map(|p| p.url),
            Some("https://proxy.test".to_owned())
        );
        demo.remove_proxy().expect("stored");
        assert!(demo.proxy().is_none());
        assert!(
            demo.list().iter().all(|e| e.connection.is_none()),
            "disconnecting drops the derived profiles"
        );
        assert!(demo.test_proxy().is_err() && demo.remove_proxy().is_err());
    }
}
