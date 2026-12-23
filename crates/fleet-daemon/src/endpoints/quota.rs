//! Account quota, read through a `CLIProxyAPI` connection's management API.
//!
//! One interface for every harness ([`QuotaHarness`], [`AccountQuota`]): a
//! usage-limit stop that names no reset takes the earliest reset of a used-up
//! window that meters the session's model, instead of the guessed retry
//! ladder (a known reset beats a guessed one; see ARCHITECTURE "usage
//! limits"), and the windows become the session's usage banners
//! ([`EndpointService::quota_notices`]). Each source is off unless
//! configured: `[antigravity]` (with `quota_account`), `[claude]` and
//! `[codex]` `quota_account_proxy`.
//!
//! The read is the one T3 Code makes (`apps/server/src/usage/cliproxyApi.ts`):
//! `GET /v8/management/credentials` for the provider's credentials, then one
//! `POST /v8/management/requests/api-call` per account with
//! `Authorization: Bearer $TOKEN$`, which the proxy fills with the account's
//! own credential: fleet never sees it. `agy` asks Google's
//! `retrieveUserQuotaSummary`, Claude `api/oauth/usage`, Codex `wham/usage`.
//! Fleet sends no `User-Agent` or `Originator` of another client.
//!
//! Which account. `agy`: the person names the proxy credential
//! (`quota_account`, its `auth_index`) that is the Google account `agy`
//! signs in with; ACP reports no account id, so fleet cannot check the match
//! on native sessions. Routed sessions use the account tracker (from
//! `X-CPA-TRACE-ID`) when the route is on the quota's connection. The named
//! `agy` account is the only one read, so a routed `agy` session gets no
//! quota unless that account served it. A session routed elsewhere or with
//! no known serving account gets no quota.
//!
//! Secrets: the management key goes only to an `https://` or loopback proxy
//! (checked where every source is built), is resolved through `SecretStore`
//! for each refresh and only written into the `Authorization` header (marked
//! sensitive). No key, reference, URL, body, project, workspace, account
//! index or account data is logged, kept in text, or put in an event or a
//! `Debug`. Readers only see the cached windows; a stale or cold cache
//! schedules one background refresh, so no session actor waits on secrets or
//! network I/O.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::endpoint::SecretRef;
use fleet_core::event::{LimitNotice, Notice, Severity, USAGE_THRESHOLDS};
use fleet_core::model::{HarnessKind, HarnessRef};
use fleet_harness::endpoint::Secret;
use parking_lot::Mutex;
use serde::Deserialize;

use super::rejected_keys::{Stop, redact_key};
use super::{AccountProxyConfig, EndpointService};

/// Google's quota summary of an Antigravity account (T3 Code
/// `usage/cliproxyApi.ts`, `ANTIGRAVITY_SUMMARY_URL`).
const ANTIGRAVITY_SUMMARY_URL: &str =
    "https://daily-cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary";
/// Claude's subscription usage (T3 Code `cliproxyApi.ts`, the `claude` hub
/// provider); OAuth tokens need the `anthropic-beta` below.
const CLAUDE_USAGE_URL: &str = "https://api.anthropic.com/api/oauth/usage";
/// Codex's subscription usage (T3 Code `cliproxyApi.ts`, `CODEX_BASE/usage`).
const CODEX_USAGE_URL: &str = "https://chatgpt.com/backend-api/wham/usage";
/// How old a cached quota may be before a read refreshes it.
const MAX_AGE: Duration = Duration::from_secs(60);
/// Network time for each management call.
const TIMEOUT: Duration = Duration::from_secs(5);
/// Largest management answer read.
const MAX_BODY: usize = 1024 * 1024;
/// Most windows kept from one answer.
pub(crate) const MAX_WINDOWS: usize = 64;
/// Longest window name or label kept from a provider, in bytes.
const MAX_LABEL: usize = 128;
/// Most accounts of one provider read in one refresh (one call each, in
/// turn). shortcut: a pool past this has no quota for its later accounts;
/// read them in parallel if pools grow.
const MAX_ACCOUNTS: usize = 8;
/// A reset further ahead is ignored, as for every other reset source.
const MAX_RESET_AHEAD_SECONDS: i64 = 8 * 24 * 60 * 60;

/// The harnesses that can read their account quota.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QuotaHarness {
    /// The `antigravity` ACP preset (`agy`).
    Antigravity,
    /// Claude Code.
    Claude,
    /// Codex.
    Codex,
}

impl QuotaHarness {
    /// The family of quota windows that meters `model`, a model id of this
    /// harness. `agy` (T3 Code `antigravitySummaryWindows`): Gemini Argon and
    /// Carbon have buckets of their own (`gemini-argon-*`,
    /// `gemini-carbon-*`), other Gemini models share `gemini-*`, and Claude
    /// and GPT models share `3p-*`. `None` for a model it cannot place, and
    /// for Claude and Codex, whose windows meter the whole account.
    #[must_use]
    pub fn model_family(self, model: &str) -> Option<&'static str> {
        if self != Self::Antigravity {
            return None;
        }
        let model = model.to_ascii_lowercase();
        if model.starts_with("claude") || model.starts_with("gpt") {
            Some("3p")
        } else if !model.starts_with("gemini") {
            None
        } else if model.contains("argon") {
            Some("gemini-argon")
        } else if model.contains("carbon") {
            Some("gemini-carbon")
        } else {
            Some("gemini")
        }
    }

    /// The quota harness a session runs, if it has one.
    #[must_use]
    pub fn of(harness: &HarnessRef) -> Option<Self> {
        match harness.kind {
            HarnessKind::Claude => Some(Self::Claude),
            HarnessKind::Codex => Some(Self::Codex),
            // The `antigravity` preset id (`fleet_harness_acp::ANTIGRAVITY_ID`).
            HarnessKind::Acp if harness.agent.as_deref() == Some("antigravity") => {
                Some(Self::Antigravity)
            }
            HarnessKind::Acp | HarnessKind::Fake => None,
        }
    }

    /// The `CLIProxyAPI` credential `provider`, and the config section.
    const fn provider(self) -> &'static str {
        match self {
            Self::Antigravity => "antigravity",
            Self::Claude => "claude",
            Self::Codex => "codex",
        }
    }
}

/// An account's usage windows, as its quota source reports them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountQuota {
    /// The windows, at most [`MAX_WINDOWS`].
    pub windows: Vec<QuotaWindow>,
}

/// One usage window of an account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaWindow {
    /// The window's name: the source's id (`gemini-5h`, `3p-weekly`), or the
    /// harness's own where it means the same span (`five_hour`, `seven_day`),
    /// so its banner is the one the harness's own notices move. At most
    /// [`MAX_LABEL`] bytes.
    pub name: CompactString,
    /// What a person calls it (`Gemini Models 5h`, `Weekly`); at most
    /// [`MAX_LABEL`] bytes.
    pub label: CompactString,
    /// The model family the window meters (see [`QuotaHarness::model_family`]);
    /// `None` when it meters every model of the account.
    pub scope: Option<CompactString>,
    /// Used so far, in whole percent (0..=100), rounded: for display only.
    pub used_percent: u8,
    /// The source reported no quota left (not a rounded 100 percent).
    pub exhausted: bool,
    /// When it resets, in Unix seconds.
    pub resets_at: Option<i64>,
}

impl QuotaWindow {
    /// The percent a usage notice shows: 100 ("reached") only when the
    /// source said none is left, never from rounding (99.6 shows as 99).
    #[must_use]
    pub fn notice_percent(&self) -> u8 {
        if self.exhausted {
            100
        } else {
            self.used_percent.min(99)
        }
    }
}

impl AccountQuota {
    /// The earliest future reset (at most eight days ahead) of a used-up
    /// window that meters `family` (a window of the whole account always
    /// does; with no family, only those). The earliest, because a stop names
    /// no window: a retry that comes too early fails again and is
    /// rescheduled, one that comes too late wastes the person's time.
    #[must_use]
    pub fn exhausted_reset(&self, now: i64, family: Option<&str>) -> Option<i64> {
        self.windows
            .iter()
            .filter(|w| w.exhausted)
            .filter(|w| w.scope.is_none() || w.scope.as_deref() == family)
            .filter_map(|w| w.resets_at)
            // The bound every reset source has (ARCHITECTURE "usage limits").
            .filter(|at| *at > now && *at <= now.saturating_add(MAX_RESET_AHEAD_SECONDS))
            .min()
    }
}

/// The configured quota sources.
#[derive(Default)]
pub(super) struct Quotas {
    sources: HashMap<QuotaHarness, Arc<Source>>,
}

struct Source {
    /// The `[[account_proxy]]` connection's name.
    connection: CompactString,
    /// The proxy's base URL from `check_management_url` (no trailing `/`;
    /// the probe connects to the pinned loopback address over plain http).
    base: String,
    key: SecretRef,
    /// The connection's client key, which must not have the management
    /// key's value.
    client: Option<SecretRef>,
    /// `agy`: the proxy credential (`auth_index`, lowercase) of the account
    /// `agy` signs in with. Claude and Codex: `None`, every enabled one.
    account: Option<String>,
    cache: Mutex<Cache>,
}

#[derive(Default)]
struct Cache {
    /// When the last refresh ended, good or not: the next one waits
    /// [`MAX_AGE`] from it.
    at: Option<Instant>,
    /// The newest good reading of each account.
    accounts: Option<Arc<[Account]>>,
    refreshing: bool,
    warned: bool,
}

/// What one quota read found.
enum Read {
    /// The credentials listed, and the readings that succeeded.
    Quota(Vec<String>, Vec<Account>),
    /// A fetch or decode failure.
    Failed,
    /// The proxy rejected the management key (401, or a 403 that is not the
    /// ban answer); true the first time for that key and URL.
    Rejected(bool),
    /// The proxy bans this address for a while; true the first time for
    /// that window.
    Banned(bool),
    /// The proxy URL denied admission (a rejected key or a ban;
    /// [`RejectedKeys`](super::rejected_keys::RejectedKeys), shared by every
    /// source and the account labels).
    Skipped,
    Aborted,
}

impl Cache {
    /// Takes the outcome of one read at `now`: a reading merges into the
    /// cache (see [`merge`]: an account no longer listed goes, a listed one
    /// whose read failed keeps its last reading, nothing listed retires it);
    /// a failed or rejected read keeps it. The warning to log, once per
    /// failure kind (and once per rejected key and URL).
    fn store(&mut self, read: Read, now: Instant) -> Option<&'static str> {
        self.refreshing = false;
        if !matches!(read, Read::Aborted) {
            self.at = Some(now);
        }
        let failed = || "account quota read failed; keeping the cached quota";
        match read {
            Read::Quota(listed, fresh) => {
                // Listed, but every account's read failed.
                let none_read = !listed.is_empty() && fresh.is_empty();
                let merged = merge(self.accounts.as_deref(), &listed, fresh);
                self.accounts = (!merged.is_empty()).then(|| merged.into());
                if none_read {
                    return (!std::mem::replace(&mut self.warned, true)).then(failed);
                }
                None
            }
            Read::Failed => (!std::mem::replace(&mut self.warned, true)).then(failed),
            Read::Rejected(first) => first.then_some(
                "the account proxy rejected the management key; account quota reads \
                 with it stop until the key or the proxy URL changes, or fleetd restarts",
            ),
            Read::Banned(first) => first.then_some(
                "the account proxy bans this address for now; no management key is \
                 sent to it until the ban ends",
            ),
            Read::Skipped | Read::Aborted => None,
        }
    }
}

/// One account's quota. Not `Debug`: the index stays out of every log.
struct Account {
    /// The proxy's `auth_index`, lower case (as the tracker keeps it).
    index: String,
    /// When its reading was asked for: the windows are at least this new.
    read_at: Instant,
    quota: Arc<AccountQuota>,
}

/// The newest reading of each listed account: `fresh` where it has one (a
/// reading is never replaced by an older one), else the cached one. An
/// account the proxy no longer lists is dropped.
fn merge(cached: Option<&[Account]>, listed: &[String], fresh: Vec<Account>) -> Vec<Account> {
    let mut fresh: HashMap<String, Account> =
        fresh.into_iter().map(|a| (a.index.clone(), a)).collect();
    listed
        .iter()
        .filter_map(|index| {
            let old = cached.and_then(|c| c.iter().find(|a| a.index == *index));
            match (fresh.remove(index), old) {
                (Some(new), Some(old)) if old.read_at > new.read_at => Some(old.clone()),
                (Some(new), _) => Some(new),
                (None, old) => old.cloned(),
            }
        })
        .collect()
}

impl Clone for Account {
    fn clone(&self) -> Self {
        Self {
            index: self.index.clone(),
            read_at: self.read_at,
            quota: Arc::clone(&self.quota),
        }
    }
}

/// What a read needs of one credential in the proxy's inventory.
struct Credential {
    index: String,
    /// `agy`: the Google project the summary is for.
    project: Option<String>,
    /// Codex: the `ChatGPT` workspace (`Chatgpt-Account-Id`).
    chatgpt_account: Option<String>,
}

/// Which account a quota is of: a hash of its index, to tell accounts apart.
/// Its `Debug` shows neither.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct QuotaAccount(u64);

impl QuotaAccount {
    fn of(index: &str) -> Self {
        use std::hash::{Hash as _, Hasher as _};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        index.hash(&mut hasher);
        Self(hasher.finish())
    }
}

impl std::fmt::Debug for QuotaAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("QuotaAccount(..)")
    }
}

/// A session's quota as one reading saw it.
#[derive(Debug, Clone)]
pub struct SessionQuota {
    /// The account it is of.
    pub account: QuotaAccount,
    /// When the reading was asked for.
    pub read_at: Instant,
    /// The later of `read_at` and when the account became the session's: a
    /// banner set after it is newer news than this quota; one set before
    /// it is older, or about another account.
    pub as_of: Instant,
    /// The windows.
    pub quota: Arc<AccountQuota>,
    route: Option<(u64, Instant)>,
}

/// The account that can publish a quota batch and, for a routed session,
/// its route registration and when the account became current.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuotaBinding {
    pub(crate) account: QuotaAccount,
    route: Option<(u64, Instant)>,
}

/// A session's quota as usage notices (see [`EndpointService::quota_notices`]).
#[derive(Debug, Clone)]
pub struct QuotaNotices {
    pub(crate) binding: QuotaBinding,
    /// See [`SessionQuota::as_of`].
    pub as_of: Instant,
    /// One per window that has not reset since the reading.
    pub notices: Vec<Notice>,
}

impl Quotas {
    /// `configured`: each harness's `quota_account_proxy`, the
    /// `[[account_proxy]]` connection it names; `antigravity_account`: the
    /// `agy` credential on it (`[antigravity] quota_account`, an
    /// `auth_index`). Every source is checked here, the one place they are
    /// built: no source sends the key to a proxy that is neither `https://`
    /// nor loopback.
    pub(super) fn new(
        proxies: &[AccountProxyConfig],
        configured: [(QuotaHarness, Option<&str>); 3],
        antigravity_account: Option<&str>,
    ) -> Result<Self, String> {
        let mut sources = HashMap::new();
        for (harness, name) in configured {
            let Some(name) = name else { continue };
            let what = format!("[{}] quota_account_proxy `{name}`", harness.provider());
            let conn = proxies
                .iter()
                .find(|c| c.name == name)
                .ok_or_else(|| format!("{what} names no [[account_proxy]]"))?;
            let key = conn
                .management_key
                .clone()
                .ok_or_else(|| format!("{what} has no management_key"))?;
            let base =
                super::check_management_url(&conn.url).map_err(|e| format!("{what}: {e}"))?;
            let account = if harness == QuotaHarness::Antigravity {
                let account = antigravity_account
                    .map(str::trim)
                    .filter(|a| {
                        !a.is_empty() && a.len() <= 128 && a.bytes().all(|b| b.is_ascii_hexdigit())
                    })
                    .ok_or_else(|| {
                        format!(
                            "{what} needs [antigravity] quota_account: the auth_index of the \
                             proxy credential that is the Google account agy signs in with"
                        )
                    })?;
                Some(account.to_ascii_lowercase())
            } else {
                None
            };
            sources.insert(
                harness,
                Arc::new(Source {
                    connection: conn.name.clone(),
                    base,
                    key,
                    client: conn.client_key.clone(),
                    account,
                    cache: Mutex::new(Cache::default()),
                }),
            );
        }
        Ok(Self { sources })
    }
}

impl EndpointService {
    /// The cached quota of the account that serves `session` on `harness`
    /// (the one that answered its latest successful turn request), if it has
    /// a source and the account is known (see the module docs). A stale or
    /// cold cache schedules one background refresh; this never waits.
    #[must_use]
    pub fn account_quota(
        self: &Arc<Self>,
        session: SessionId,
        harness: &HarnessRef,
    ) -> Option<SessionQuota> {
        self.quota_of(session, harness, |svc, connection| {
            let (index, since) = svc.table.tracker.serving(session, connection)?;
            Some((index, Some(since)))
        })
    }

    /// The account that serves `session` on `harness` for its quota (see
    /// [`Self::account_quota`]), whether or not it has a reading: the named
    /// native `agy` account, or the tracked one while `session`'s route is on the
    /// source's connection. `None` when it is not known or has no source.
    /// Never reads or waits.
    #[must_use]
    pub fn quota_account(&self, session: SessionId, harness: &HarnessRef) -> Option<QuotaAccount> {
        self.with_quota_binding(session, harness, |binding| {
            binding.map(|value| value.account)
        })
    }

    /// Run a synchronous publisher while the route and serving account are
    /// stable. The publisher must not call back into routing or the tracker.
    pub(crate) fn with_quota_binding<T>(
        &self,
        session: SessionId,
        harness: &HarnessRef,
        apply: impl FnOnce(Option<QuotaBinding>) -> T,
    ) -> T {
        let Some(source) =
            QuotaHarness::of(harness).and_then(|kind| self.quotas.sources.get(&kind))
        else {
            return apply(None);
        };
        let routes = self.table.routes.lock();
        let Some(route) = routes.get(&session) else {
            return apply(source.account.as_deref().map(|index| QuotaBinding {
                account: QuotaAccount::of(index),
                route: None,
            }));
        };
        if self
            .connection_of(route.endpoint)
            .is_none_or(|connection| connection.name != source.connection)
        {
            return apply(None);
        }
        self.table
            .tracker
            .with_serving(session, &source.connection, |serving| {
                apply(
                    serving
                        .filter(|&(_, _, seq)| seq == route.seq)
                        .map(|(index, since, seq)| QuotaBinding {
                            account: QuotaAccount::of(index),
                            route: Some((seq, since)),
                        }),
                )
            })
    }

    /// The quota of the named account for native `agy`, or of the account
    /// `pick` names while `session`'s route is on the source's connection.
    fn quota_of(
        self: &Arc<Self>,
        session: SessionId,
        harness: &HarnessRef,
        pick: impl FnOnce(&Self, &str) -> Option<(String, Option<Instant>)>,
    ) -> Option<SessionQuota> {
        let harness = QuotaHarness::of(harness)?;
        let source = self.quotas.sources.get(&harness)?;
        let accounts = self.cached(harness, source)?;
        let route = self
            .table
            .routes
            .lock()
            .get(&session)
            .map(|route| (route.endpoint, route.seq));
        let (account, since) = if let (None, Some(index)) = (route, &source.account) {
            (accounts.iter().find(|a| &a.index == index)?, None)
        } else {
            let (endpoint, _) = route?;
            if self.connection_of(endpoint)?.name != source.connection {
                return None;
            }
            let (index, since) = pick(self, &source.connection)?;
            (accounts.iter().find(|a| a.index == index)?, since)
        };
        Some(SessionQuota {
            account: QuotaAccount::of(&account.index),
            read_at: account.read_at,
            as_of: since.map_or(account.read_at, |since| since.max(account.read_at)),
            quota: Arc::clone(&account.quota),
            route: route.zip(since).map(|((_, seq), since)| (seq, since)),
        })
    }

    /// The source's cached accounts; schedules a refresh when stale.
    fn cached(
        self: &Arc<Self>,
        harness: QuotaHarness,
        source: &Arc<Source>,
    ) -> Option<Arc<[Account]>> {
        let (cached, refresh) = {
            let mut cache = source.cache.lock();
            let refresh = !cache.refreshing && cache.at.is_none_or(|at| at.elapsed() >= MAX_AGE);
            let cached = cache.accounts.clone();
            if refresh {
                cache.refreshing = true;
            }
            (cached, refresh)
        };
        if refresh {
            let source = Arc::clone(source);
            let svc = Arc::clone(self);
            tokio::spawn(async move {
                let read = svc.read_quota(&source, harness).await;
                let warning = source.cache.lock().store(read, Instant::now());
                if let Some(warning) = warning {
                    // No key, reference, URL, error, body or account data.
                    tracing::warn!(?harness, "{warning}");
                }
            });
        }
        cached
    }

    /// Test-only: makes `harness`'s cached quota stale, so the next read
    /// refreshes it.
    #[cfg(feature = "test-support")]
    pub fn expire_account_quota(&self, harness: QuotaHarness) {
        if let Some(source) = self.quotas.sources.get(&harness) {
            source.cache.lock().at = None;
        }
    }

    /// Test-only: whether a refresh of `harness`'s quota is running.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn account_quota_refreshing(&self, harness: QuotaHarness) -> bool {
        self.quotas
            .sources
            .get(&harness)
            .is_some_and(|source| source.cache.lock().refreshing)
    }

    /// A reset for a usage-limit stop of `session` on `model` (the
    /// session's model; `None` when the harness's default runs) that named
    /// none: the earliest used-up window that meters that model in the
    /// quota of the account that served the stopped turn (see
    /// [`AccountQuota::exhausted_reset`]). Routed sessions use the account of
    /// the latest turn request sent since `turn_started`, whatever its
    /// answer; none when the turn sent none (`None`, not another account's
    /// reset).
    #[must_use]
    pub fn quota_reset(
        self: &Arc<Self>,
        session: SessionId,
        harness: &HarnessRef,
        model: Option<&str>,
        turn_started: Option<Instant>,
    ) -> Option<i64> {
        let family = model.and_then(|m| QuotaHarness::of(harness)?.model_family(m));
        self.quota_of(session, harness, |svc, connection| {
            let index = svc
                .table
                .tracker
                .turn_account(session, connection, turn_started?)?;
            Some((index, None))
        })?
        .quota
        .exhausted_reset(self.now_secs(), family)
    }

    /// The account quota of `session` as `rate_limited` usage notices, one
    /// per window that has not reset since the reading, for the session's
    /// `UsageWatch` to mark like a harness's own. A window at a threshold is
    /// a warning, a used-up one is reached (never a stop: only a turn's own
    /// error stops it), a lower one a `Debug` notice that can take a banner
    /// down. "Used up" is the source's, before rounding: 99.6 percent shows
    /// as 99. The actor drops a notice for a window whose banner changed
    /// after `as_of`, and clears a banner the quota raised whose window has
    /// no notice here. `None` when the session's account or its reading is
    /// not known. Cached; never waits.
    #[must_use]
    pub fn quota_notices(
        self: &Arc<Self>,
        session: SessionId,
        harness: &HarnessRef,
    ) -> Option<QuotaNotices> {
        let SessionQuota {
            account,
            as_of,
            quota,
            route,
            ..
        } = self.account_quota(session, harness)?;
        let now = self.now_secs();
        let notices = quota
            .windows
            .iter()
            // A window past its reset says nothing until the next reading.
            .filter(|w| w.resets_at.is_none_or(|at| at > now))
            .map(|w| {
                let percent = w.notice_percent();
                let warning = percent >= USAGE_THRESHOLDS[0];
                Notice {
                    severity: if warning {
                        Severity::Warning
                    } else {
                        Severity::Debug
                    },
                    code: "rate_limited".into(),
                    message: quota_message(&w.label, percent, w.resets_at, now),
                    limit: Some(LimitNotice {
                        window: w.name.clone(),
                        percent: Some(percent),
                        resets_at: w.resets_at,
                        change: None,
                        kind: None,
                    }),
                    compaction: None,
                }
            })
            .collect();
        Some(QuotaNotices {
            binding: QuotaBinding { account, route },
            as_of,
            notices,
        })
    }

    fn now_secs(&self) -> i64 {
        self.clock.now().as_millis().div_euclid(1000)
    }

    async fn read_quota(&self, source: &Source, harness: QuotaHarness) -> Read {
        let Some(key) = self
            .resolve_management_key(&source.key, source.client.as_ref())
            .await
        else {
            return Read::Failed;
        };
        let read = match self.read_with(source, harness, &key).await {
            Ok((listed, fresh)) => Read::Quota(listed, fresh),
            Err(Stop::NotAdmitted) => Read::Skipped,
            Err(Stop::KeyChanged) => return Read::Aborted,
            Err(Stop::Failed) => Read::Failed,
            Err(Stop::Rejected(first)) => Read::Rejected(first),
            Err(Stop::Banned(first)) => Read::Banned(first),
        };
        if self
            .check_management_key(&source.key, source.client.as_ref(), &key)
            .await
            .is_err()
        {
            Read::Aborted
        } else {
            read
        }
    }

    /// The credentials the proxy lists (at most [`MAX_ACCOUNTS`]), and the
    /// readings that succeeded (one with no window is a reading that found
    /// nothing), each stamped when it was asked for. Each request takes the
    /// proxy URL's admission right before it is sent (shared with the other
    /// sources and the account labels), so a key rejected or a ban seen in
    /// between stops the refresh at its next request. When every listed
    /// account's read failed, the listing still drops the accounts no longer
    /// listed.
    async fn read_with(
        &self,
        source: &Source,
        harness: QuotaHarness,
        key: &Secret,
    ) -> Result<(Vec<String>, Vec<Account>), Stop> {
        let url = format!("{}/v8/management/credentials", source.base);
        let answer = self
            .admitted(
                &source.base,
                key,
                &source.key,
                source.client.as_ref(),
                || {
                    fleet_gateway::probe_get(
                        &self.gateway_config,
                        &url,
                        Some(key),
                        TIMEOUT,
                        MAX_BODY,
                    )
                },
            )
            .await?;
        let mut listed = Vec::new();
        let mut accounts = Vec::new();
        let address = self.addresses.get(&source.connection);
        for credential in credentials(&answer.body, harness, source.account.as_deref())
            .ok_or(Stop::Failed)?
            .into_iter()
            .filter(|entry| address.is_none_or(|url| !url.echoed(&entry.index)))
            .take(MAX_ACCOUNTS)
        {
            let read_at = Instant::now();
            match self.read_account(source, key, harness, &credential).await {
                Ok(quota) => accounts.push(Account {
                    index: credential.index.clone(),
                    read_at,
                    quota: Arc::new(quota),
                }),
                // This account keeps its last reading (see `merge`).
                Err(Stop::Failed) => {}
                Err(stop) => return Err(stop),
            }
            listed.push(credential.index);
        }
        // No listed credential: a read that found nothing (it retires the
        // cache). Every listed read failed: the listing still drops accounts
        // no longer listed (see `Cache::store`).
        Ok((listed, accounts))
    }

    /// One account's windows through the proxy's `api-call`.
    async fn read_account(
        &self,
        source: &Source,
        key: &Secret,
        harness: QuotaHarness,
        credential: &Credential,
    ) -> Result<AccountQuota, Stop> {
        let mut request = match harness {
            QuotaHarness::Antigravity => serde_json::json!({
                "method": "POST",
                "url": ANTIGRAVITY_SUMMARY_URL,
                "header": {
                    "Authorization": "Bearer $TOKEN$",
                    "Content-Type": "application/json",
                },
                "data": serde_json::json!({ "project": credential.project.as_deref().ok_or(Stop::Failed)? }).to_string(),
            }),
            QuotaHarness::Claude => serde_json::json!({
                "method": "GET",
                "url": CLAUDE_USAGE_URL,
                "header": {
                    "Authorization": "Bearer $TOKEN$",
                    "anthropic-beta": "oauth-2025-04-20",
                },
            }),
            QuotaHarness::Codex => {
                let mut header = serde_json::json!({
                    "Authorization": "Bearer $TOKEN$",
                    "OpenAI-Beta": "codex-1",
                });
                if let Some(id) = &credential.chatgpt_account {
                    header["Chatgpt-Account-Id"] = id.as_str().into();
                }
                serde_json::json!({ "method": "GET", "url": CODEX_USAGE_URL, "header": header })
            }
        };
        request["auth_index"] = credential.index.as_str().into();
        let request = serde_json::to_vec(&request).map_err(|_| Stop::Failed)?;
        // The keys are checked again before the second request: a client
        // key changed to the management key's value (or made unreadable)
        // during the first one stops the read.
        self.check_management_key(&source.key, source.client.as_ref(), key)
            .await?;
        let url = format!("{}/v8/management/requests/api-call", source.base);
        let answer = self
            .admitted(
                &source.base,
                key,
                &source.key,
                source.client.as_ref(),
                || {
                    fleet_gateway::probe_post_json(
                        &self.gateway_config,
                        &url,
                        Some(key),
                        request.into(),
                        TIMEOUT,
                        MAX_BODY,
                    )
                },
            )
            .await?;
        let call: ApiCall = serde_json::from_slice(&answer.body).map_err(|_| Stop::Failed)?;
        if !(200..300).contains(&call.status_code) {
            return Err(Stop::Failed);
        }
        let mut quota = match harness {
            QuotaHarness::Antigravity => summary_windows(&call.body, key),
            QuotaHarness::Claude => claude_windows(&call.body),
            QuotaHarness::Codex => codex_windows(&call.body),
        }
        .ok_or(Stop::Failed)?;
        if let Some(address) = self.addresses.get(&source.connection) {
            quota.windows.retain(|window| {
                !address.echoed(&window.name)
                    && !address.echoed(&window.label)
                    && !address.echoed(window.scope.as_deref().unwrap_or_default())
            });
        }
        Ok(quota)
    }
}

/// The banner text of a quota window.
fn quota_message(label: &str, percent: u8, resets_at: Option<i64>, now: i64) -> String {
    let used = format!("{label} quota: {percent}% used");
    let Some(at) = resets_at else {
        return used;
    };
    let secs = at - now;
    let (n, unit) = if secs >= 2 * 86_400 {
        (secs / 86_400, "day")
    } else if secs >= 2 * 3_600 {
        (secs / 3_600, "hour")
    } else {
        ((secs / 60).max(1), "minute")
    };
    let plural = if n == 1 { "" } else { "s" };
    format!("{used}. Resets in {n} {unit}{plural}")
}

/// A provider's text for a notice: control characters dropped, at most
/// [`MAX_LABEL`] bytes, a cut one ending in `…`.
fn capped(text: &str) -> CompactString {
    capped_chars(text.chars())
}

/// [`capped`] of a text given as characters: reads at most [`MAX_LABEL`]
/// bytes of it and one character more, however long it is.
fn capped_chars(text: impl Iterator<Item = char>) -> CompactString {
    let mut out = CompactString::default();
    for c in text.filter(|c| !c.is_control()) {
        if out.len() + c.len_utf8() > MAX_LABEL {
            while out.len() + '…'.len_utf8() > MAX_LABEL {
                out.pop();
            }
            out.push('…');
            break;
        }
        out.push(c);
    }
    out
}

/// What a redacted provider text shows.
const REDACTED: &str = "<redacted>";

/// The window id of a bucket whose id is redacted: stable for the same raw
/// id in this daemon, distinct for another, and no clue to the id outside the
/// process (a short hash keyed per process).
fn redacted_id(raw: &str) -> CompactString {
    use std::hash::BuildHasher as _;
    static KEYS: std::sync::OnceLock<std::hash::RandomState> = std::sync::OnceLock::new();
    let hash = KEYS.get_or_init(std::hash::RandomState::new).hash_one(raw);
    compact_str::format_compact!("redacted-{:08x}", hash >> 32)
}

/// Most bytes of a provider's text [`secret_looking`] reads.
const MAX_SECRET_SCAN: usize = 1024;

/// Whether a provider's text looks like a secret, on top of the management
/// key's echo ([`redact_key`]): a token with a key-shaped prefix, or a run of
/// 24 or more letters and digits with both (a random token). Reads at most
/// [`MAX_SECRET_SCAN`] bytes.
fn secret_looking(text: &str) -> bool {
    /// Prefixes of common API keys and tokens (lower case).
    const PREFIXES: [&str; 12] = [
        "sk-", "sk_", "pk_", "rk_", "ya29.", "aiza", "ghp_", "gho_", "ghs_", "glpat-", "xox",
        "bearer",
    ];
    let text = bounded(text);
    text.split_whitespace().any(|token| {
        let lower = token.to_ascii_lowercase();
        PREFIXES.iter().any(|p| lower.starts_with(p))
    }) || text.split(|c: char| !c.is_ascii_alphanumeric()).any(|run| {
        run.len() >= 24
            && run.bytes().any(|b| b.is_ascii_digit())
            && run.bytes().any(|b| b.is_ascii_alphabetic())
    })
}

/// At most [`MAX_SECRET_SCAN`] bytes of a provider's text: all that a check
/// reads, and more than a capped id or label shows.
fn bounded(text: &str) -> &str {
    &text[..text.floor_char_boundary(MAX_SECRET_SCAN)]
}

/// `{status_code, body}` of a `requests/api-call` answer.
#[derive(Deserialize)]
struct ApiCall {
    status_code: u16,
    body: String,
}

/// Only the fields fleet reads; tokens in the inventory are never kept.
#[derive(Deserialize)]
struct Inventory {
    files: Vec<serde_json::Value>,
}

/// The enabled credentials of `harness`'s provider in a `credentials`
/// answer, in its order; with `only`, just that `auth_index`. `agy` needs a
/// project. `None` when the answer does not decode.
fn credentials(body: &[u8], harness: QuotaHarness, only: Option<&str>) -> Option<Vec<Credential>> {
    let inventory = serde_json::from_slice::<Inventory>(body).ok()?;
    let found = inventory
        .files
        .iter()
        .take(4096)
        .filter_map(|f| {
            let text = |pointer: &str| {
                f.pointer(pointer)
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|t| !t.is_empty() && t.len() <= 256)
            };
            let index = text("/auth_index")?;
            let project = text("/project_id");
            let chatgpt_account = text("/id_token/chatgpt_account_id");
            (text("/provider") == Some(harness.provider())
                && f.get("disabled").and_then(serde_json::Value::as_bool) != Some(true)
                && index.len() <= 128
                && index.bytes().all(|b| b.is_ascii_hexdigit())
                && only.is_none_or(|only| index.eq_ignore_ascii_case(only))
                && (harness != QuotaHarness::Antigravity || project.is_some()))
            .then(|| Credential {
                index: index.to_ascii_lowercase(),
                project: project.map(str::to_owned),
                chatgpt_account: chatgpt_account.map(str::to_owned),
            })
        })
        .collect();
    Some(found)
}

/// Whole percent used, rounded, from a used share in percent.
fn rounded_percent(percent: f64) -> Option<u8> {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "clamped to 0..=100 first"
    )]
    percent
        .is_finite()
        .then(|| percent.round().clamp(0.0, 100.0) as u8)
}

/// An RFC 3339 time in Unix seconds.
fn unix(time: Option<&str>) -> Option<i64> {
    time.filter(|t| t.len() <= 64)?
        .parse::<jiff::Timestamp>()
        .ok()
        .map(jiff::Timestamp::as_second)
}

/// `five_hour` / `seven_day` in fleet's vocabulary (the Claude harness's names,
/// which the Codex harness also uses for the same spans).
fn span(minutes: Option<i64>) -> Option<(&'static str, &'static str)> {
    match minutes? {
        300 => Some(("five_hour", "5-hour")),
        10_080 => Some(("seven_day", "Weekly")),
        _ => None,
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Summary {
    #[serde(default)]
    groups: Vec<Group>,
    #[serde(default)]
    buckets: Vec<Bucket>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Group {
    #[serde(default)]
    display_name: Option<CompactString>,
    #[serde(default)]
    buckets: Vec<Bucket>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Bucket {
    #[serde(rename = "bucketId")]
    id: CompactString,
    window: Option<CompactString>,
    remaining_fraction: Option<f64>,
    reset_time: Option<String>,
    #[serde(default)]
    disabled: bool,
}

/// The model family a summary bucket with `id` meters (see
/// [`QuotaHarness::model_family`]): only a known prefix of the raw id is
/// kept. An unknown bucket is its own family, by its `shown` (sanitized)
/// name, so it meters no model.
fn bucket_family(id: &str, shown: &str) -> CompactString {
    ["gemini-argon-", "gemini-carbon-", "gemini-", "3p-"]
        .into_iter()
        .find(|prefix| id.starts_with(prefix))
        .map_or_else(
            || shown.into(),
            |prefix| prefix.trim_end_matches('-').into(),
        )
}

/// The windows of a `retrieveUserQuotaSummary` answer: one per enabled
/// bucket with a remaining fraction (T3 Code `antigravitySummaryWindows`).
/// The parse is bounded by the body ([`MAX_BODY`]); the work after it by
/// [`MAX_WINDOWS`] buckets and [`MAX_LABEL`] bytes of each text, read in
/// place (a group's name is borrowed; only a bounded part is copied, for the
/// key check). An id, group or window name that holds the management `key`
/// ([`redact_key`], shared with the account labels) or looks like another
/// secret ([`secret_looking`]) becomes `<redacted>`, so no such text is
/// cached or reaches a notice. The bucket stays: its limit, reset and model
/// scope do not depend on its text.
fn summary_windows(body: &str, key: &Secret) -> Option<AccountQuota> {
    if body.len() > MAX_BODY {
        return None;
    }
    let summary: Summary = serde_json::from_str(body).ok()?;
    let windows: Vec<QuotaWindow> = summary
        .groups
        .iter()
        .flat_map(|g| g.buckets.iter().map(|b| (g.display_name.as_deref(), b)))
        .chain(summary.buckets.iter().map(|b| (None, b)))
        .filter_map(|(group, b)| {
            let remaining = b
                .remaining_fraction
                .filter(|f| f.is_finite() && !b.disabled)?;
            Some((group, b, remaining))
        })
        .take(MAX_WINDOWS)
        .filter_map(|(group, b, remaining)| {
            let clean = |text: &str| -> CompactString {
                let text = redact_key(text, key);
                if secret_looking(text) {
                    REDACTED.into()
                } else {
                    text.into()
                }
            };
            let name = clean(&capped(&clean(&b.id)));
            // A redacted id still gets its own window: two never share a banner.
            let name = if name == REDACTED {
                redacted_id(&b.id)
            } else {
                name
            };
            let label = match (group, b.window.as_deref()) {
                (Some(group), Some(window)) => {
                    let (group, window) = (clean(group), clean(window));
                    clean(&capped_chars(
                        group.chars().chain([' ']).chain(window.chars()),
                    ))
                }
                _ => name.clone(),
            };
            Some(QuotaWindow {
                scope: Some(bucket_family(&b.id, &name)),
                used_percent: rounded_percent((1.0 - remaining) * 100.0)?,
                // Exactly none left, before any rounding: 0.4 percent left is
                // not used up.
                exhausted: remaining <= 0.0,
                resets_at: unix(b.reset_time.as_deref()),
                name,
                label,
            })
        })
        .collect();
    Some(AccountQuota { windows })
}

#[derive(Deserialize)]
struct ClaudeUsage {
    five_hour: Option<ClaudeWindow>,
    seven_day: Option<ClaudeWindow>,
}

#[derive(Deserialize)]
struct ClaudeWindow {
    /// Already in percent (T3 Code `claudeUsageLimits.ts`: "`get_usage`
    /// percentages are already 0-100").
    utilization: Option<f64>,
    resets_at: Option<String>,
}

/// A window of a whole Claude or Codex account from its used share in
/// percent: used up only at 100 or more, before rounding.
fn account_window(
    name: &str,
    label: &str,
    used: f64,
    resets_at: Option<i64>,
) -> Option<QuotaWindow> {
    Some(QuotaWindow {
        name: name.into(),
        label: label.into(),
        scope: None,
        used_percent: rounded_percent(used)?,
        exhausted: used >= 100.0,
        resets_at,
    })
}

/// The windows of Claude's `api/oauth/usage` answer. shortcut: the
/// per-model weekly `limits` are left out; read them when a session shows
/// a model-scoped stop with no reset.
fn claude_windows(body: &str) -> Option<AccountQuota> {
    let usage: ClaudeUsage = serde_json::from_str(body).ok()?;
    let windows: Vec<QuotaWindow> = [(usage.five_hour, 300), (usage.seven_day, 10_080)]
        .into_iter()
        .filter_map(|(w, minutes)| {
            let w = w?;
            let (name, label) = span(Some(minutes))?;
            account_window(name, label, w.utilization?, unix(w.resets_at.as_deref()))
        })
        .collect();
    Some(AccountQuota { windows })
}

#[derive(Deserialize)]
struct CodexUsage {
    rate_limit: Option<CodexLimits>,
}

#[derive(Deserialize)]
struct CodexLimits {
    primary_window: Option<CodexWindow>,
    secondary_window: Option<CodexWindow>,
}

#[derive(Deserialize)]
struct CodexWindow {
    used_percent: f64,
    /// Unix seconds.
    reset_at: Option<i64>,
    limit_window_seconds: Option<i64>,
}

/// The windows of Codex's `wham/usage` answer. A window of a span fleet has
/// no name for keeps its slot's name (`primary`, `secondary`).
fn codex_windows(body: &str) -> Option<AccountQuota> {
    let Some(limits) = serde_json::from_str::<CodexUsage>(body).ok()?.rate_limit else {
        return Some(AccountQuota::default());
    };
    let windows: Vec<QuotaWindow> = [
        (limits.primary_window, "primary"),
        (limits.secondary_window, "secondary"),
    ]
    .into_iter()
    .filter_map(|(w, slot)| {
        let w = w?;
        let (name, label) = span(w.limit_window_seconds.map(|s| s / 60)).unwrap_or((slot, "Usage"));
        account_window(name, label, w.used_percent, w.reset_at)
    })
    .collect();
    Some(AccountQuota { windows })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_tempdir as tempfile;

    /// T3 Code `antigravityUsageLimits.test.ts` `summary` (dates moved), plus
    /// a nearly used-up Gemini bucket and a disabled one.
    const SUMMARY: &str = r#"{"groups":[
        {"displayName":"Gemini Models","buckets":[
            {"bucketId":"gemini-weekly","window":"weekly","remainingFraction":0.96,"resetTime":"2027-01-20T19:41:43Z"},
            {"bucketId":"gemini-5h","window":"5h","remainingFraction":0.004,"resetTime":"2027-01-15T16:06:01Z"}]},
        {"displayName":"Claude and GPT models","buckets":[
            {"bucketId":"3p-weekly","window":"weekly","remainingFraction":0,"resetTime":"2027-01-17T15:28:22Z"},
            {"bucketId":"3p-5h","window":"5h","remainingFraction":0.44,"resetTime":"2027-01-15T16:06:30Z"},
            {"bucketId":"3p-off","remainingFraction":0,"resetTime":"2027-01-15T09:00:00Z","disabled":true}]}]}"#;

    #[test]
    fn only_a_used_up_window_of_the_models_family_gives_a_reset() {
        let quota = summary_windows(SUMMARY, &unrelated()).expect("windows");
        let rows: Vec<(&str, &str, Option<&str>, u8, bool)> = quota
            .windows
            .iter()
            .map(|w| {
                (
                    w.name.as_str(),
                    w.label.as_str(),
                    w.scope.as_deref(),
                    w.used_percent,
                    w.exhausted,
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                (
                    "gemini-weekly",
                    "Gemini Models weekly",
                    Some("gemini"),
                    4,
                    false
                ),
                // Rounds to 100 percent, but some quota is left.
                ("gemini-5h", "Gemini Models 5h", Some("gemini"), 100, false),
                (
                    "3p-weekly",
                    "Claude and GPT models weekly",
                    Some("3p"),
                    100,
                    true
                ),
                ("3p-5h", "Claude and GPT models 5h", Some("3p"), 56, false),
            ]
        );
        let now = 1_800_000_000; // 2027-01-15T08:00:00Z
        let weekly = "2027-01-17T15:28:22Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_second();
        assert_eq!(quota.exhausted_reset(now, Some("3p")), Some(weekly));
        // Another family's used-up bucket says nothing about this model.
        assert_eq!(quota.exhausted_reset(now, Some("gemini")), None);
        // An unknown model: no family, so no bucket.
        assert_eq!(quota.exhausted_reset(now, None), None);
        assert_eq!(quota.exhausted_reset(weekly, Some("3p")), None, "past");
        assert_eq!(
            quota.exhausted_reset(weekly - 9 * 86_400, Some("3p")),
            None,
            "too far ahead"
        );
        assert_eq!(
            summary_windows(r#"{"groups":[]}"#, &unrelated()),
            Some(AccountQuota::default())
        );
        assert_eq!(summary_windows("not json", &unrelated()), None);
    }

    #[test]
    fn model_families() {
        let family = |m: &str| QuotaHarness::Antigravity.model_family(m);
        assert_eq!(family("gemini-3.8-flash"), Some("gemini"));
        assert_eq!(family("gemini-4-neon-high"), Some("gemini"));
        assert_eq!(family("gemini-4-argon-low"), Some("gemini-argon"));
        assert_eq!(family("Gemini-4-Carbon"), Some("gemini-carbon"));
        assert_eq!(family("claude-sonnet-4-6"), Some("3p"));
        assert_eq!(family("gpt-oss-120b"), Some("3p"));
        assert_eq!(family("something-else"), None);
        assert_eq!(QuotaHarness::Claude.model_family("claude-opus-5"), None);
        assert_eq!(bucket_family("gemini-argon-weekly", "x"), "gemini-argon");
        assert_eq!(bucket_family("other-5h", "other-5h"), "other-5h");
    }

    #[test]
    fn only_enabled_credentials_of_the_provider() {
        let body = br#"{"files":[
            {"auth_index":"aa11","provider":"claude","project_id":"p0"},
            {"auth_index":"bb22","provider":"antigravity","project_id":"p1","disabled":true},
            {"auth_index":"not hex","provider":"antigravity","project_id":"p2"},
            {"auth_index":"cc33","provider":"antigravity"},
            {"auth_index":"DD44","provider":"antigravity","project_id":"p4","access_token":"t"},
            {"auth_index":"ee55","provider":"antigravity","project_id":"p5"},
            {"auth_index":"ff66","provider":"codex","id_token":{"chatgpt_account_id":"ws-1"}}]}"#;
        let found = |h, only| {
            credentials(body, h, only)
                .expect("it decodes")
                .into_iter()
                .map(|c| (c.index, c.project, c.chatgpt_account))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            found(QuotaHarness::Antigravity, Some("dd44")),
            [("dd44".to_owned(), Some("p4".to_owned()), None)]
        );
        assert_eq!(
            found(QuotaHarness::Antigravity, Some("bb22")),
            [],
            "disabled"
        );
        assert_eq!(
            found(QuotaHarness::Antigravity, Some("aa11")),
            [],
            "not agy"
        );
        assert_eq!(
            found(QuotaHarness::Claude, None),
            [("aa11".to_owned(), Some("p0".to_owned()), None)]
        );
        assert_eq!(
            found(QuotaHarness::Codex, None),
            [("ff66".to_owned(), None, Some("ws-1".to_owned()))]
        );
        assert_eq!(
            found(QuotaHarness::Antigravity, Some("9999")),
            [],
            "an absent configured account is not replaced by another credential"
        );
        assert!(
            credentials(b"not json", QuotaHarness::Claude, None).is_none(),
            "a failure, not an empty listing"
        );
    }

    #[test]
    fn claude_and_codex_usage_windows() {
        // T3 Code's `ClaudeUsage` and `CodexUsage` shapes, values made up.
        let claude = claude_windows(
            r#"{"five_hour":{"utilization":99.6,"resets_at":"2027-01-15T10:00:00Z"},
                "seven_day":{"utilization":null,"resets_at":null},"extra_usage":null}"#,
        )
        .expect("windows");
        assert_eq!(claude.windows[0].notice_percent(), 99, "not reached");
        assert_eq!(
            claude.windows,
            [QuotaWindow {
                name: "five_hour".into(),
                label: "5-hour".into(),
                scope: None,
                used_percent: 100,
                // 99.6 rounds to 100, but some quota is left.
                exhausted: false,
                resets_at: Some(1_800_007_200),
            }]
        );
        let codex = codex_windows(
            r#"{"plan_type":"plus","rate_limit":{
                "primary_window":{"used_percent":100,"reset_at":1800003600,"limit_window_seconds":18000},
                "secondary_window":{"used_percent":12.5,"reset_at":null,"limit_window_seconds":86400}}}"#,
        )
        .expect("windows");
        let got: Vec<(&str, u8, bool, Option<i64>)> = codex
            .windows
            .iter()
            .map(|w| (w.name.as_str(), w.used_percent, w.exhausted, w.resets_at))
            .collect();
        assert_eq!(
            got,
            [
                ("five_hour", 100, true, Some(1_800_003_600)),
                ("secondary", 13, false, None)
            ]
        );
        assert_eq!(codex.windows[0].notice_percent(), 100);
        assert_eq!(
            codex.exhausted_reset(1_800_000_000, None),
            Some(1_800_003_600)
        );
        assert_eq!(
            codex_windows(r#"{"rate_limit":null}"#),
            Some(AccountQuota::default())
        );
        assert_eq!(codex_windows("not json"), None);
        assert_eq!(claude_windows("not json"), None);
    }

    #[test]
    fn provider_text_is_capped() {
        assert_eq!(capped("Gemini\u{7}\nModels"), "GeminiModels");
        let long = "é".repeat(200);
        let cut = capped(&long);
        assert!(cut.len() <= MAX_LABEL, "{}", cut.len());
        assert!(cut.ends_with('…'));
        let body = format!(
            r#"{{"groups":[{{"displayName":"{}","buckets":[{{"bucketId":"{}","window":"5h","remainingFraction":0.5}}]}}]}}"#,
            "G".repeat(500),
            "b".repeat(500)
        );
        let w = &summary_windows(&body, &unrelated())
            .expect("windows")
            .windows[0];
        assert!(w.label.len() <= MAX_LABEL && w.name.len() <= MAX_LABEL);
    }

    #[test]
    fn a_reading_is_never_replaced_by_an_older_one() {
        let t0 = Instant::now();
        let at = |ms| t0 + Duration::from_millis(ms);
        let reading = |index: &str, read_at, used| Account {
            index: index.to_owned(),
            read_at,
            quota: Arc::new(AccountQuota {
                windows: vec![QuotaWindow {
                    name: "five_hour".into(),
                    label: "5-hour".into(),
                    scope: None,
                    used_percent: used,
                    exhausted: false,
                    resets_at: None,
                }],
            }),
        };
        let cached = [
            reading("aa", at(500), 10),
            reading("bb", at(100), 20),
            reading("cc", at(100), 30),
            reading("dd", at(100), 40),
        ];
        let merged = merge(
            Some(&cached),
            &["aa", "bb", "cc"].map(str::to_owned),
            vec![reading("aa", at(400), 11), reading("bb", at(200), 21)],
        );
        let got: Vec<(&str, u8)> = merged
            .iter()
            .map(|a| (a.index.as_str(), a.quota.windows[0].used_percent))
            .collect();
        // `aa`: the cached reading is newer; `bb`: the fresh one; `cc`: its
        // read failed, the cached one stays; `dd`: no longer listed.
        assert_eq!(got, [("aa", 10), ("bb", 21), ("cc", 30)]);
    }

    #[test]
    fn a_rejected_key_warns_once_and_keeps_the_cache() {
        let now = Instant::now();
        let mut cache = Cache::default();
        let warning = cache.store(Read::Rejected(true), now);
        assert!(warning.is_some_and(|w| w.contains("rejected the management key")));
        // One warning per rejected key and URL, not one per read.
        assert_eq!(cache.store(Read::Rejected(false), now), None);
        assert_eq!(cache.store(Read::Skipped, now), None);
        // A failure warns once.
        assert!(cache.store(Read::Failed, now).is_some());
        assert_eq!(cache.store(Read::Failed, now), None);
    }

    #[test]
    fn a_listing_with_every_read_failed_drops_unlisted_accounts() {
        let now = Instant::now();
        let reading = |index: &str| Account {
            index: index.to_owned(),
            read_at: now,
            quota: Arc::new(AccountQuota::default()),
        };
        let mut cache = Cache {
            accounts: Some(vec![reading("aa"), reading("bb")].into()),
            ..Cache::default()
        };
        // `bb` is no longer listed, and `aa`'s read failed.
        let warning = cache.store(Read::Quota(vec!["aa".to_owned()], Vec::new()), now);
        assert!(warning.is_some(), "a failed read still warns");
        let kept: Vec<&str> = cache
            .accounts
            .iter()
            .flat_map(|a| a.iter().map(|a| a.index.as_str()))
            .collect();
        assert_eq!(kept, ["aa"]);
    }

    /// A management key that no test answer echoes.
    fn unrelated() -> Secret {
        Secret::new("unrelated-management-key")
    }

    /// Gate item 4, re-check item 4: the management key's echo in an id or a
    /// label (`redact_key`, shared with the labels) and other secret-looking
    /// text (a key-shaped token, a long random token) are redacted; the
    /// bucket stays. None of it is cached.
    #[test]
    fn secret_looking_provider_text_is_redacted() {
        const KEY: &str = "cpa-quota-management-key-synthetic-77";
        let key = Secret::new(KEY);
        let bucket = |id: &str, group: &str| {
            serde_json::json!({"displayName": group, "buckets": [
                {"bucketId": id, "window": "5h", "remainingFraction": 0.5}]})
        };
        let body = serde_json::json!({"groups": [
            bucket("gemini-5h", "Gemini Models"),
            bucket(KEY, "Gemini Models"),
            bucket("3p-5h", &format!("Plan {KEY}")),
            bucket("gemini-weekly", "sk-ant-api03-synthetic"),
            bucket("3p-weekly", "Q7xR2mN9pL4kT8vB3cZ6wY1aF5hJ0dE"),
        ]})
        .to_string();
        let quota = summary_windows(&body, &key).expect("windows");
        let kept: Vec<(&str, &str)> = quota
            .windows
            .iter()
            .map(|w| {
                let name = if w.name.starts_with("redacted-") {
                    "redacted-*"
                } else {
                    w.name.as_str()
                };
                (name, w.label.as_str())
            })
            .collect();
        assert_eq!(
            kept,
            [
                ("gemini-5h", "Gemini Models 5h"),
                ("redacted-*", "Gemini Models 5h"),
                ("3p-5h", "<redacted> 5h"),
                ("gemini-weekly", "<redacted> 5h"),
                ("3p-weekly", "<redacted> 5h"),
            ]
        );
        let shown = format!("{quota:?}");
        assert!(!shown.contains(KEY) && !shown.contains("sk-ant") && !shown.contains("Q7xR"));
        // Ordinary ids and labels are not secrets.
        for text in [
            "gemini-2-5-flash-lite-preview-06-17",
            "Claude and GPT models weekly",
        ] {
            assert!(!secret_looking(text), "{text}");
        }
    }

    /// Gate re-check item 2: the configured key is redacted at any length,
    /// in an id and in a label; narrow check item 2: also when an escaped
    /// control character splits it (the final text holds it whole).
    #[test]
    fn a_short_configured_key_is_redacted_in_ids_and_labels() {
        let key = Secret::new("k8synth8");
        let body = r#"{"groups":[{"displayName":"Plan k8synth8","buckets":[
            {"bucketId":"gemini-k8synth8","window":"5h","remainingFraction":0.5}]},
            {"displayName":"Plan k8syn\u0001th8","buckets":[
            {"bucketId":"gemini-k8syn\u0007th8","window":"5h","remainingFraction":0.5}]}]}"#;
        let quota = summary_windows(body, &key).expect("windows");
        let shown = format!("{quota:?}");
        assert!(!shown.contains("k8synth8"), "{shown}");
        let [plain, split] = quota.windows.as_slice() else {
            panic!("{shown}")
        };
        assert!(plain.name.starts_with("redacted-"), "{shown}");
        assert_eq!(plain.label, "<redacted> 5h");
        assert_eq!(plain.scope.as_deref(), Some("gemini"));
        assert!(split.name.starts_with("redacted-"), "{shown}");
        assert_eq!(split.label, "<redacted>");
        assert_eq!(split.scope.as_deref(), Some("gemini"));
    }

    #[test]
    fn quota_display_fields_are_checked_before_clipping() {
        let key = Secret::new("synthetic-display-".repeat(80));
        let body = serde_json::json!({"groups": [{
            "displayName": key.expose(),
            "buckets": [{"bucketId": key.expose(), "window": "5h", "remainingFraction": 0.5}]
        }]})
        .to_string();
        let quota = summary_windows(&body, &key).unwrap();
        let [window] = quota.windows.as_slice() else {
            panic!("expected one window");
        };
        assert!(window.name.starts_with("redacted-"), "expected a safe id");
        assert!(window.label == "<redacted> 5h", "expected a safe label");
    }

    /// Narrow check item 3: two redacted buckets in one reading (80 and 100
    /// percent) keep distinct window ids, stable across readings, that show
    /// nothing of the raw ids; so they never share a banner.
    #[test]
    fn redacted_buckets_keep_distinct_stable_windows() {
        let body = r#"{"buckets":[
            {"bucketId":"sk-synthetic-one","remainingFraction":0.2},
            {"bucketId":"sk-synthetic-two","remainingFraction":0}]}"#;
        let read = || summary_windows(body, &unrelated()).expect("windows");
        let (first, second) = (read(), read());
        let [low, used_up] = first.windows.as_slice() else {
            panic!("{first:?}")
        };
        assert_eq!((low.used_percent, used_up.used_percent), (80, 100));
        assert!(used_up.exhausted);
        assert!(low.name.starts_with("redacted-") && used_up.name.starts_with("redacted-"));
        assert_ne!(low.name, used_up.name);
        let names = |q: &AccountQuota| q.windows.iter().map(|w| w.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(&first), names(&second));
        assert!(!format!("{first:?}").contains("synthetic"));
    }

    /// Gate re-check item 4: a display text that starts like a token
    /// ("Bearer ...") is redacted, but its exhausted bucket stays with its
    /// limit, reset and model scope.
    #[test]
    fn a_token_like_display_text_keeps_its_bucket() {
        let body = r#"{"groups":[{"displayName":"Bearer Plan","buckets":[
            {"bucketId":"gemini-5h","window":"5h","remainingFraction":0,
             "resetTime":"2027-01-15T09:00:00Z"}]}]}"#;
        let quota = summary_windows(body, &unrelated()).expect("windows");
        let [w] = quota.windows.as_slice() else {
            panic!("{quota:?}")
        };
        assert!(w.exhausted);
        assert_eq!(w.used_percent, 100);
        assert_eq!(w.resets_at, Some(1_800_003_600));
        assert_eq!(w.scope.as_deref(), Some("gemini"));
        assert_eq!(w.label, "<redacted> 5h");
    }

    #[test]
    fn an_echoed_management_key_never_reaches_the_cached_quota() {
        let key = Secret::new("management-key-under-test");
        let body = r#"{"buckets":[
            {"bucketId":"management-key-under-test","remainingFraction":0,"resetTime":"2027-01-15T09:00:00Z"},
            {"bucketId":"gemini-5h:management-key-under-test","remainingFraction":0.5}]}"#;
        let quota = summary_windows(body, &key).expect("windows");
        let shown = format!("{quota:?}");
        assert!(!shown.contains("management-key-under-test"), "{shown}");
        assert!(
            quota
                .windows
                .iter()
                .all(|w| w.name.starts_with("redacted-"))
        );
    }

    /// A raw-TCP proxy that answers every request with 401 and counts them.
    async fn rejecting_proxy() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0; 4096];
                let _ = socket.read(&mut buf).await;
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // Slow enough that a concurrent reader asks while it is in flight.
                tokio::time::sleep(Duration::from_millis(200)).await;
                let body = r#"{"error":"invalid management key"}"#;
                let reply = format!(
                    "HTTP/1.1 401 Unauthorized\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(reply.as_bytes()).await;
            }
        });
        (url, count)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_one_reader_saw_rejected_is_never_sent_by_the_other() {
        use std::sync::atomic::Ordering;

        // Quota first, labels first, then both readers at the same moment;
        // for the `agy` and the Claude quota source.
        for (harness, mode) in [QuotaHarness::Antigravity, QuotaHarness::Claude]
            .into_iter()
            .flat_map(|h| ["quota first", "labels first", "both at once"].map(|m| (h, m)))
        {
            let (url, requests) = rejecting_proxy().await;
            let home = tempfile::TempDir::new().unwrap();
            let key = home.path().join("management.key");
            std::fs::write(&key, "shared-management-key\n").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            let kernel = crate::Kernel::open_with(
                crate::Paths::new(home.path()),
                crate::DaemonConfig::default(),
                crate::DriverRegistry::new(),
                fleet_proc::Supervisor::new(),
                super::super::RoutingConfig {
                    account_proxies: vec![AccountProxyConfig {
                        name: "cpa".into(),
                        url,
                        client_key: None,
                        management_key: Some(SecretRef(format!("file:{}", key.display()).into())),
                        keep_chat_on_one_account: true,
                        claude: false,
                        codex: false,
                    }],
                    antigravity_quota_proxy: (harness == QuotaHarness::Antigravity)
                        .then(|| "cpa".into()),
                    antigravity_quota_account: Some("abcd1234".into()),
                    claude_quota_proxy: (harness == QuotaHarness::Claude).then(|| "cpa".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let svc = Arc::clone(&kernel.deps.endpoints);
            let harness_ref = match harness {
                QuotaHarness::Antigravity => HarnessRef {
                    kind: HarnessKind::Acp,
                    agent: Some("antigravity".into()),
                },
                _ => HarnessRef::new(HarnessKind::Claude),
            };
            let quota_read = || async {
                let _ = svc.account_quota(SessionId::new(), &harness_ref);
                let source = Arc::clone(&svc.quotas.sources[&harness]);
                while source.cache.lock().refreshing {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            let label_read = || async {
                let mut change = fleet_core::event::AccountTransition {
                    at: fleet_core::Timestamp(1),
                    first_at: None,
                    count: 1,
                    connection: "cpa".into(),
                    from: "00112233".into(),
                    to: "aabbccdd".into(),
                    from_label: None,
                    to_label: None,
                };
                svc.label_account(&mut change);
                while svc.account_labels_refreshing("cpa") {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            let wait = Duration::from_secs(10);
            match mode {
                "quota first" => {
                    tokio::time::timeout(wait, quota_read()).await.unwrap();
                    tokio::time::timeout(wait, label_read()).await.unwrap();
                }
                "labels first" => {
                    tokio::time::timeout(wait, label_read()).await.unwrap();
                    tokio::time::timeout(wait, quota_read()).await.unwrap();
                }
                _ => {
                    for _ in 0..2 {
                        tokio::time::timeout(wait, async {
                            tokio::join!(quota_read(), label_read())
                        })
                        .await
                        .unwrap();
                    }
                }
            }
            // One request with the key ever reached the proxy: the second
            // reader was not admitted while it was in flight, and never after
            // the rejection.
            assert_eq!(
                requests.load(Ordering::SeqCst),
                1,
                "{harness:?}, {mode}: the key was sent more than once"
            );
        }
    }

    #[tokio::test]
    async fn one_reference_for_the_client_and_the_management_key_is_refused() {
        let home = tempfile::TempDir::new().unwrap();
        let shared = SecretRef("env:FLEET_TEST_SHARED_PROXY_KEY".into());
        let opened = crate::Kernel::open_with(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            super::super::RoutingConfig {
                account_proxies: vec![AccountProxyConfig {
                    name: "cpa".into(),
                    url: "http://127.0.0.1:8317".into(),
                    client_key: Some(shared.clone()),
                    management_key: Some(shared),
                    keep_chat_on_one_account: true,
                    claude: true,
                    codex: true,
                }],
                ..Default::default()
            },
        )
        .await;
        let Err(error) = opened else {
            panic!("a shared key reference must be refused");
        };
        let error = error.to_string();
        assert!(error.contains("must be different keys"), "{error}");
    }

    #[test]
    fn quota_messages() {
        assert_eq!(
            quota_message("Weekly", 91, None, 0),
            "Weekly quota: 91% used"
        );
        assert_eq!(
            quota_message("Weekly", 91, Some(3 * 86_400 + 5), 0),
            "Weekly quota: 91% used. Resets in 3 days"
        );
        assert_eq!(
            quota_message("Weekly", 91, Some(30), 0),
            "Weekly quota: 91% used. Resets in 1 minute"
        );
    }

    fn proxy(url: &str) -> AccountProxyConfig {
        AccountProxyConfig {
            name: "cpa".into(),
            url: url.to_owned(),
            client_key: None,
            management_key: Some(SecretRef("env:FLEET_TEST_UNUSED".into())),
            keep_chat_on_one_account: true,
            // A quota-only connection: it provides no routing profile.
            claude: false,
            codex: false,
        }
    }

    /// The base URL of the one source of `harness` on a proxy at `url`.
    fn make(
        harness: QuotaHarness,
        url: &str,
        account: Option<&str>,
    ) -> Result<Option<String>, String> {
        let on = |h| (h == harness).then_some("cpa");
        Quotas::new(
            &[proxy(url)],
            [
                (QuotaHarness::Antigravity, on(QuotaHarness::Antigravity)),
                (QuotaHarness::Claude, on(QuotaHarness::Claude)),
                (QuotaHarness::Codex, on(QuotaHarness::Codex)),
            ],
            account,
        )
        .map(|q| q.sources.get(&harness).map(|s| s.base.clone()))
    }

    #[test]
    fn every_source_sends_the_key_only_to_https_or_a_loopback_proxy() {
        for harness in [
            QuotaHarness::Antigravity,
            QuotaHarness::Claude,
            QuotaHarness::Codex,
        ] {
            for (url, base) in [
                (
                    "https://cpa.example.invalid/",
                    "https://cpa.example.invalid",
                ),
                ("http://127.0.0.1:8317", "http://127.0.0.1:8317"),
                ("http://[::1]:8317", "http://[::1]:8317"),
                // Kept as configured (the `Host`); the probe pins the address.
                ("http://localhost:8317", "http://localhost:8317"),
            ] {
                assert_eq!(
                    make(harness, url, Some("aa11")),
                    Ok(Some(base.to_owned())),
                    "{harness:?} {url}"
                );
            }
            for url in [
                "http://cpa.example.invalid:8317",
                "http://192.0.2.7:8317",
                "http://localhost.example:8317",
            ] {
                let refused = make(harness, url, Some("aa11")).expect_err(url);
                assert!(
                    refused.starts_with(&format!("[{}] quota_account_proxy", harness.provider())),
                    "{refused}"
                );
            }
        }
        assert!(
            make(
                QuotaHarness::Antigravity,
                "https://cpa.example.invalid",
                None
            )
            .is_err(),
            "agy needs its account"
        );
        assert!(
            make(
                QuotaHarness::Antigravity,
                "https://cpa.example.invalid",
                Some("not hex")
            )
            .is_err()
        );
        assert_eq!(
            make(QuotaHarness::Claude, "https://cpa.example.invalid", None),
            Ok(Some("https://cpa.example.invalid".to_owned())),
            "Claude and Codex read the serving account"
        );
        assert_eq!(
            Quotas::new(
                &[proxy("http://cpa.example.invalid")],
                [
                    (QuotaHarness::Antigravity, None),
                    (QuotaHarness::Claude, None),
                    (QuotaHarness::Codex, None)
                ],
                None
            )
            .map(|q| q.sources.len()),
            Ok(0),
            "off: nothing checked or read"
        );
    }

    /// A kernel whose `cpa` connection at `url` has these key references,
    /// and the `agy` quota of account `abcd1234` on it.
    async fn quota_kernel(
        home: &std::path::Path,
        url: String,
        client: SecretRef,
        management: SecretRef,
    ) -> Arc<crate::Kernel> {
        crate::Kernel::open_with(
            crate::Paths::new(home),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            super::super::RoutingConfig {
                account_proxies: vec![AccountProxyConfig {
                    name: "cpa".into(),
                    url,
                    client_key: Some(client),
                    management_key: Some(management),
                    keep_chat_on_one_account: true,
                    claude: false,
                    codex: false,
                }],
                antigravity_quota_proxy: Some("cpa".into()),
                antigravity_quota_account: Some("abcd1234".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_busy_management_reader_waits_and_sends_after_the_in_flight_request() {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let home = tempfile::TempDir::new().unwrap();
        let client = key_ref(home.path(), "client.key", "synthetic-client");
        let key = Secret::new("synthetic-management");
        let management = key_ref(home.path(), "management.key", key.expose());
        let kernel = quota_kernel(
            home.path(),
            base.clone(),
            client.clone(),
            management.clone(),
        )
        .await;
        let svc = &kernel.deps.endpoints;
        let (first_seen, seen) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let proxy = tokio::spawn(async move {
            let mut hold = Some((first_seen, released));
            for expected in ["GET /labels HTTP/1.1\r\n", "GET /quota HTTP/1.1\r\n"] {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                assert_eq!(line, expected);
                if let Some((first_seen, released)) = hold.take() {
                    first_seen.send(()).unwrap();
                    released.await.unwrap();
                }
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
            }
        });
        let labels = format!("{base}/labels");
        let quota = format!("{base}/quota");
        let wait = Duration::from_secs(10);
        let first_done = std::cell::Cell::new(false);
        let mut first = std::pin::pin!(async {
            let answer = svc
                .admitted(&base, &key, &management, Some(&client), || {
                    fleet_gateway::probe_get(&svc.gateway_config, &labels, Some(&key), wait, 16)
                })
                .await;
            first_done.set(true);
            answer
        });
        let mut second =
            std::pin::pin!(svc.admitted(&base, &key, &management, Some(&client), || {
                assert!(first_done.get(), "the requests overlapped");
                fleet_gateway::probe_get(&svc.gateway_config, &quota, Some(&key), wait, 16)
            }));
        tokio::time::timeout(wait, async {
            tokio::select! {
                result = &mut first => panic!("first request finished before release: {result:?}"),
                result = seen => result.unwrap(),
            }
            assert!(
                futures::poll!(&mut second).is_pending(),
                "busy refresh was dropped"
            );
            release.send(()).unwrap();
            let (first, second) = tokio::join!(first, second);
            assert_eq!(first.unwrap().status, 200);
            assert_eq!(second.unwrap().status, 200);
            proxy.await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_key_rotated_during_admission_keeps_the_cached_accounts() {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let home = tempfile::TempDir::new().unwrap();
        let client = key_ref(home.path(), "client.key", "synthetic-client");
        let key = Secret::new("synthetic-management-before");
        let management = key_ref(home.path(), "management.key", key.expose());
        let kernel = quota_kernel(
            home.path(),
            base.clone(),
            client.clone(),
            management.clone(),
        )
        .await;
        let svc = &kernel.deps.endpoints;
        let previous = ["abcd1234", "00112233"];
        let source = Source {
            connection: "cpa".into(),
            base: base.clone(),
            key: management.clone(),
            client: Some(client.clone()),
            account: None,
            cache: Mutex::new(Cache {
                accounts: Some(
                    previous
                        .map(|index| Account {
                            index: index.into(),
                            read_at: Instant::now(),
                            quota: Arc::new(AccountQuota::default()),
                        })
                        .into(),
                ),
                ..Cache::default()
            }),
        };
        let (seen, inventory_started) = oneshot::channel();
        let (send_inventory, respond) = oneshot::channel();
        let proxy = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert_eq!(line, "GET /v8/management/credentials HTTP/1.1\r\n");
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            seen.send(()).unwrap();
            respond.await.unwrap();
            let body = r#"{"files":[{"auth_index":"abcd1234","provider":"claude"}]}"#;
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            listener
        });

        let mut read = std::pin::pin!(svc.read_quota(&source, QuotaHarness::Claude));
        let (release, released) = oneshot::channel();
        let mut holder =
            std::pin::pin!(
                svc.admitted(&base, &key, &management, Some(&client), || async {
                    released.await.unwrap();
                    Err(fleet_gateway::ProbeError::Timeout)
                })
            );
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                _ = &mut read => panic!("refresh ended before the inventory reply"),
                result = inventory_started => result.unwrap(),
            }
            assert!(futures::poll!(&mut holder).is_pending());
            let waiting = &svc.rejected_keys.waiting;
            waiting.notified().await;
            send_inventory.send(()).unwrap();
            let rotate = async {
                waiting.notified().await;
                key_ref(home.path(), "management.key", "synthetic-management-after");
                release.send(()).unwrap();
            };
            let (read, _, ()) = tokio::join!(read, holder, rotate);
            {
                let mut cache = source.cache.lock();
                cache.store(read, Instant::now());
                let accounts = cache
                    .accounts
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(|account| account.index.as_str())
                    .collect::<Vec<_>>();
                assert_eq!(accounts, previous);
            }
            let listener = proxy.await.unwrap();
            assert!(futures::poll!(std::pin::pin!(listener.accept())).is_pending());
        })
        .await
        .unwrap();
    }

    /// A 0600 key file `name` under `dir` holding `value`.
    fn key_ref(dir: &std::path::Path, name: &str, value: &str) -> SecretRef {
        let path = dir.join(name);
        std::fs::write(&path, format!("{value}\n")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        SecretRef(format!("file:{}", path.display()).into())
    }

    /// One quota read of `svc`, to its end.
    async fn read_quota_once(svc: &Arc<EndpointService>) {
        tokio::time::timeout(Duration::from_secs(10), async {
            let agy = HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some("antigravity".into()),
            };
            let _ = svc.account_quota(SessionId::new(), &agy);
            let source = Arc::clone(&svc.quotas.sources[&QuotaHarness::Antigravity]);
            while source.cache.lock().refreshing {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    const ROTATION_INVENTORY: &str = r#"{"files":[{"auth_index":"abcd1234","provider":"antigravity","project_id":"test-project","label":"Inventory"}]}"#;
    const PREVIOUS_INVENTORY: &str = r#"{"files":[{"auth_index":"abcd1234","label":"Previous"}]}"#;
    const ROTATION_QUOTA: &str = r#"{"status_code":200,"body":"{\"buckets\":[{\"bucketId\":\"gemini-5h\",\"remainingFraction\":0.5}]}"}"#;

    struct RefreshProxy {
        listener: tokio::net::TcpListener,
        home: tempfile::TempDir,
    }

    impl RefreshProxy {
        async fn new() -> (Self, Arc<crate::Kernel>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let home = tempfile::TempDir::new().unwrap();
            let client = key_ref(home.path(), "client.key", "synthetic-client");
            let key = key_ref(home.path(), "management.key", "synthetic-refresh-before");
            let kernel = quota_kernel(home.path(), url, client, key).await;
            (Self { listener, home }, kernel)
        }

        async fn reply(&self, method: &str, body: &str, rotate: bool) {
            use tokio::io::{
                AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader,
            };

            let (socket, _) = self.listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert_eq!(line.split_whitespace().next(), Some(method));
            let mut length = 0;
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            socket.read_exact(&mut vec![0; length]).await.unwrap();
            if rotate {
                key_ref(
                    self.home.path(),
                    "management.key",
                    "synthetic-refresh-after",
                );
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    }

    fn read_label(svc: &Arc<EndpointService>) -> Option<String> {
        let mut change = fleet_core::event::AccountTransition {
            at: fleet_core::Timestamp(1),
            first_at: None,
            count: 1,
            connection: "cpa".into(),
            from: "abcd1234".into(),
            to: "00112233".into(),
            from_label: None,
            to_label: None,
        };
        svc.label_account(&mut change);
        change.from_label
    }

    async fn wait_for_labels(svc: &EndpointService) {
        while svc.account_labels_refreshing("cpa") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn rotation_discards_the_entire_quota_or_label_read() {
        for rotate_at_inventory in [true, false] {
            let (proxy, kernel) = RefreshProxy::new().await;
            let svc = &kernel.deps.endpoints;
            let source = &svc.quotas.sources[&QuotaHarness::Antigravity];
            let previous: Arc<[Account]> = vec![Account {
                index: "00112233".into(),
                read_at: Instant::now(),
                quota: Arc::new(AccountQuota::default()),
            }]
            .into();
            source.cache.lock().accounts = Some(Arc::clone(&previous));
            tokio::time::timeout(Duration::from_secs(10), async {
                let read = async {
                    if rotate_at_inventory {
                        let key = svc
                            .resolve_management_key(&source.key, source.client.as_ref())
                            .await
                            .unwrap();
                        let read = svc.read_with(source, QuotaHarness::Antigravity, &key).await;
                        assert!(
                            matches!(read, Err(Stop::KeyChanged)),
                            "the key check must stop the entire read"
                        );
                    } else {
                        read_quota_once(svc).await;
                    }
                };
                tokio::join!(read, async {
                    proxy
                        .reply("GET", ROTATION_INVENTORY, rotate_at_inventory)
                        .await;
                    if !rotate_at_inventory {
                        proxy.reply("POST", ROTATION_QUOTA, true).await;
                    }
                });
            })
            .await
            .unwrap();
            assert!(futures::poll!(std::pin::pin!(proxy.listener.accept())).is_pending());
            assert!(
                source
                    .cache
                    .lock()
                    .accounts
                    .as_ref()
                    .is_some_and(|accounts| Arc::ptr_eq(accounts, &previous))
            );
        }

        let (proxy, kernel) = RefreshProxy::new().await;
        let svc = &kernel.deps.endpoints;
        assert_eq!(read_label(svc), None);
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                wait_for_labels(svc),
                proxy.reply("GET", ROTATION_INVENTORY, true)
            );
        })
        .await
        .unwrap();
        assert_eq!(read_label(svc), None);
    }

    #[tokio::test]
    async fn an_aborted_refresh_can_retry_without_waiting_for_cache_expiry() {
        let (proxy, kernel) = RefreshProxy::new().await;
        let svc = &kernel.deps.endpoints;
        let source = &svc.quotas.sources[&QuotaHarness::Antigravity];
        let stale_at = Some(Instant::now().checked_sub(MAX_AGE).unwrap());
        source.cache.lock().at = stale_at;

        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                read_quota_once(svc),
                proxy.reply("GET", ROTATION_INVENTORY, true)
            );
            assert_eq!(source.cache.lock().at, stale_at);
            assert!(!source.cache.lock().refreshing);
            tokio::join!(read_quota_once(svc), async {
                proxy.reply("GET", ROTATION_INVENTORY, false).await;
                proxy.reply("POST", ROTATION_QUOTA, false).await;
            });
            assert!(source.cache.lock().accounts.is_some());
        })
        .await
        .unwrap();

        let (proxy, kernel) = RefreshProxy::new().await;
        let svc = &kernel.deps.endpoints;
        tokio::time::timeout(Duration::from_secs(10), async {
            assert_eq!(read_label(svc), None);
            tokio::join!(
                wait_for_labels(svc),
                proxy.reply("GET", PREVIOUS_INVENTORY, false)
            );
            svc.expire_account_labels("cpa");
            assert_eq!(read_label(svc).as_deref(), Some("Previous"));
            tokio::join!(
                wait_for_labels(svc),
                proxy.reply("GET", ROTATION_INVENTORY, true)
            );
            assert!(!svc.account_labels_refreshing("cpa"));
            assert_eq!(read_label(svc).as_deref(), Some("Previous"));
            assert!(svc.account_labels_refreshing("cpa"));
            tokio::join!(
                wait_for_labels(svc),
                proxy.reply("GET", ROTATION_INVENTORY, false)
            );
            assert_eq!(read_label(svc).as_deref(), Some("Inventory"));
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unreadable_client_key_sends_no_management_key() {
        use std::sync::atomic::Ordering;
        let (url, requests) = rejecting_proxy().await;
        let home = tempfile::TempDir::new().unwrap();
        let management = key_ref(home.path(), "management.key", "management-key-value-1");
        // The client key file does not exist: the values cannot be compared.
        let missing =
            SecretRef(format!("file:{}", home.path().join("no-such-client.key").display()).into());
        let kernel = quota_kernel(home.path(), url, missing, management).await;
        read_quota_once(&kernel.deps.endpoints).await;
        assert_eq!(
            requests.load(Ordering::SeqCst),
            0,
            "a management key was sent"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_keys_are_checked_again_before_the_quota_post() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let home = tempfile::TempDir::new().unwrap();
        let client = key_ref(home.path(), "client.key", "client-key-value-1");
        let management = key_ref(home.path(), "management.key", "management-key-value-1");
        let client_path = home.path().join("client.key");
        // The proxy answers the credentials GET; while it does, the client
        // key file is changed to the management key's value.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (gets, posts) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (seen_gets, seen_posts) = (Arc::clone(&gets), Arc::clone(&posts));
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                if buf[..n].starts_with(b"POST") {
                    seen_posts.fetch_add(1, Ordering::SeqCst);
                    let _ = socket
                        .write_all(b"HTTP/1.1 500 Internal\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    continue;
                }
                seen_gets.fetch_add(1, Ordering::SeqCst);
                std::fs::write(&client_path, "management-key-value-1\n").unwrap();
                let body = r#"{"files":[{"auth_index":"abcd1234","provider":"antigravity","project_id":"p-1"}]}"#;
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(reply.as_bytes()).await;
            }
        });
        let kernel = quota_kernel(home.path(), url, client, management).await;
        read_quota_once(&kernel.deps.endpoints).await;
        assert_eq!(gets.load(Ordering::SeqCst), 1, "the GET was sent");
        assert_eq!(
            posts.load(Ordering::SeqCst),
            0,
            "the POST was sent with a shared value"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_references_to_one_value_send_no_management_key() {
        use std::sync::atomic::Ordering;

        let (url, requests) = rejecting_proxy().await;
        let home = tempfile::TempDir::new().unwrap();
        let file = |name: &str| {
            let path = home.path().join(name);
            std::fs::write(&path, "one-value-for-both-proxy-keys\n").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            SecretRef(format!("file:{}", path.display()).into())
        };
        let (client, management) = (file("client.key"), file("management.key"));
        assert_ne!(client, management, "two different references");
        let kernel = crate::Kernel::open_with(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            super::super::RoutingConfig {
                account_proxies: vec![AccountProxyConfig {
                    name: "cpa".into(),
                    url,
                    client_key: Some(client),
                    management_key: Some(management),
                    keep_chat_on_one_account: true,
                    claude: false,
                    codex: false,
                }],
                antigravity_quota_proxy: Some("cpa".into()),
                antigravity_quota_account: Some("abcd1234".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let svc = Arc::clone(&kernel.deps.endpoints);
        let wait = Duration::from_secs(10);
        // A quota read and a label read: neither resolves a management key.
        tokio::time::timeout(wait, async {
            let agy = HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some("antigravity".into()),
            };
            let _ = svc.account_quota(SessionId::new(), &agy);
            let source = Arc::clone(&svc.quotas.sources[&QuotaHarness::Antigravity]);
            while source.cache.lock().refreshing {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(wait, async {
            let mut change = fleet_core::event::AccountTransition {
                at: fleet_core::Timestamp(1),
                first_at: None,
                count: 1,
                connection: "cpa".into(),
                from: "00112233".into(),
                to: "aabbccdd".into(),
                from_label: None,
                to_label: None,
            };
            svc.label_account(&mut change);
            while svc.account_labels_refreshing("cpa") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            requests.load(Ordering::SeqCst),
            0,
            "a management key was sent"
        );
    }
}
