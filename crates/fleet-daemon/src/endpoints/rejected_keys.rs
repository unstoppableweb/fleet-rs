//! One admission per account-proxy URL for management-key requests, shared
//! by every reader that sends the management key (the account labels and
//! the account quota).
//!
//! A reader waits for that URL's slot before each request and reports the
//! answer on its [`Admission`] before releasing the slot. There is no admission:
//! - for a **rejected key** (a 401, or a 403 that is not the ban answer):
//!   it is never sent to that URL again automatically; only a changed key, a
//!   changed URL or a daemon restart retries (`CLIProxyAPI` counts each wrong
//!   key and bans the address on the fifth). Only a SHA-256 fingerprint of
//!   the key is kept, never the key;
//! - during a **ban window**: `CLIProxyAPI` v8.0.67 answers every management
//!   call from a banned address with 403 and the JSON object
//!   `{"error":"IP banned due to too many failed attempts. Try again in
//!   <duration>"}`, before it looks at the key
//!   (`internal/api/handlers/management/handler.go`,
//!   `AuthenticateManagementKey`, `Middleware`). When the window ends, the
//!   first reader to ask gets the single retry; the others wait for its
//!   answer.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::endpoint::SecretRef;
use fleet_harness::endpoint::Secret;
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A key's fingerprint: SHA-256 of its bytes.
pub(crate) type KeyFingerprint = [u8; 32];

/// The text of `CLIProxyAPI`'s ban answer, before the duration.
const BAN_TEXT: &str = "IP banned due to too many failed attempts. Try again in ";
/// The ban length `CLIProxyAPI` uses: the longest window a ban answer can
/// state.
const BAN_WINDOW: Duration = Duration::from_mins(30);

/// What a proxy's answer says about the management key it was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyAnswer {
    /// Nothing about the key (a 2xx, a 5xx, a failure to connect, ...).
    Other,
    /// The proxy refused this key: 401, or any 403 that is not exactly the
    /// ban answer (also one whose body did not arrive).
    Rejected,
    /// The proxy bans this address for the stated time, whatever the key.
    Banned(Duration),
}

/// Classifies one answer by its status and the body read with it
/// (`truncated`: the probe cut the body or it did not all arrive). A ban is
/// accepted only from the complete JSON object `CLIProxyAPI` sends, with a
/// valid duration above zero and at most [`BAN_WINDOW`].
pub(crate) fn key_answer(status: u16, body: &[u8], truncated: bool) -> KeyAnswer {
    match status {
        403 if !truncated => ban_window(body).map_or(KeyAnswer::Rejected, KeyAnswer::Banned),
        401 | 403 => KeyAnswer::Rejected,
        _ => KeyAnswer::Other,
    }
}

/// `CLIProxyAPI`'s ban answer: exactly one field, `error` (another field or
/// a second `error` is a parse error).
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BanAnswer {
    error: String,
}

/// The window of a `CLIProxyAPI` ban answer: `{"error":"<BAN_TEXT><d>"}`,
/// one field, a Go duration that is the whole rest of the text.
fn ban_window(body: &[u8]) -> Option<Duration> {
    // A JSON object only: serde also reads a struct from an array
    // (`["…"]`), which is not the ban answer.
    if body.trim_ascii_start().first() != Some(&b'{') {
        return None;
    }
    let answer: BanAnswer = serde_json::from_slice(body).ok()?;
    let window = go_duration(answer.error.strip_prefix(BAN_TEXT)?)?;
    (!window.is_zero() && window <= BAN_WINDOW).then_some(window)
}

/// A whole Go duration as `CLIProxyAPI` writes it (`29m59s`, `1m0s`, `45s`,
/// `1h0m0s`); `None` when `text` is anything else.
fn go_duration(text: &str) -> Option<Duration> {
    let mut total = 0u64;
    let mut rest = text;
    while !rest.is_empty() {
        let digits = rest.find(|c: char| !c.is_ascii_digit())?;
        if digits == 0 {
            return None;
        }
        let amount: u64 = rest[..digits].parse().ok()?;
        let scale = match rest[digits..].chars().next()? {
            'h' => 3600,
            'm' => 60,
            's' => 1,
            _ => return None,
        };
        total = total.checked_add(amount.checked_mul(scale)?)?;
        rest = &rest[digits + 1..];
    }
    (!text.is_empty()).then(|| Duration::from_secs(total))
}

struct UrlState {
    rejected: HashSet<KeyFingerprint>,
    banned_until: Option<Instant>,
    slot: Arc<Semaphore>,
}

impl Default for UrlState {
    fn default() -> Self {
        Self {
            rejected: HashSet::new(),
            banned_until: None,
            slot: Arc::new(Semaphore::new(1)),
        }
    }
}

/// The shared admissions, by proxy URL.
#[derive(Default)]
pub(crate) struct RejectedKeys {
    urls: Mutex<HashMap<String, UrlState>>,
    #[cfg(test)]
    pub(crate) waiting: tokio::sync::Notify,
}

/// The right to send one request with a management key to one proxy URL.
/// Report the answer with [`finish`](Self::finish); dropping it without an
/// answer frees the URL and records nothing.
pub(crate) struct Admission<'a> {
    keys: &'a RejectedKeys,
    url: String,
    fingerprint: KeyFingerprint,
    _slot: OwnedSemaphorePermit,
}

impl RejectedKeys {
    /// The fingerprint `key` is recorded under.
    pub(crate) fn fingerprint(key: &Secret) -> KeyFingerprint {
        Sha256::digest(key.expose().as_bytes()).into()
    }

    fn slot(&self, url: &str) -> Arc<Semaphore> {
        Arc::clone(&self.urls.lock().entry(url.to_owned()).or_default().slot)
    }

    #[cfg(test)]
    fn admit(&self, url: &str, key: &Secret, now: Instant) -> Option<Admission<'_>> {
        let slot = self.slot(url).try_acquire_owned().ok()?;
        self.admit_with_slot(url, key, now, slot)
    }

    async fn wait(&self, url: &str, key: &Secret) -> Option<(Admission<'_>, bool)> {
        let slot = self.slot(url);
        let (permit, waited) = if let Ok(permit) = Arc::clone(&slot).try_acquire_owned() {
            (permit, false)
        } else {
            #[cfg(test)]
            self.waiting.notify_one();
            (slot.acquire_owned().await.ok()?, true)
        };
        let admission = self.admit_with_slot(url, key, Instant::now(), permit)?;
        Some((admission, waited))
    }

    fn admit_with_slot(
        &self,
        url: &str,
        key: &Secret,
        now: Instant,
        slot: OwnedSemaphorePermit,
    ) -> Option<Admission<'_>> {
        let fingerprint = Self::fingerprint(key);
        let urls = self.urls.lock();
        let state = urls.get(url)?;
        if state.rejected.contains(&fingerprint)
            || state.banned_until.is_some_and(|until| now < until)
        {
            return None;
        }
        Some(Admission {
            keys: self,
            url: url.to_owned(),
            fingerprint,
            _slot: slot,
        })
    }
}

impl Admission<'_> {
    /// Records the proxy's answer and frees the URL; true the first time for
    /// that key (a rejection) or that window (a ban).
    pub(crate) fn finish(self, answer: KeyAnswer, now: Instant) -> bool {
        let mut urls = self.keys.urls.lock();
        let state = urls.entry(self.url.clone()).or_default();
        match answer {
            KeyAnswer::Other => {
                state.banned_until = None;
                false
            }
            KeyAnswer::Rejected => state.rejected.insert(self.fingerprint),
            KeyAnswer::Banned(window) => {
                let fresh = state.banned_until.is_none_or(|old| old <= now);
                state.banned_until = Some(now + window);
                fresh
            }
        }
    }
}

/// Why a management request was not answered with a usable 200.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stop {
    /// Not sent: no admission (rejected key or a ban).
    NotAdmitted,
    /// Not sent: the key no longer matches.
    KeyChanged,
    /// Sent, but the answer was no usable 200 and said nothing about the key.
    Failed,
    /// The key was rejected; true the first time.
    Rejected(bool),
    /// The address is banned; true the first time for that window.
    Banned(bool),
}

impl super::EndpointService {
    /// The management key `reference` points at, read now and never kept
    /// in the secret store's cache; `None` when it cannot be read, when the
    /// connection's `client` key cannot be read (fail closed: the two cannot
    /// be compared), or when both have the same value (two references to
    /// one value are one key for both `CLIProxyAPI` paths, which keep
    /// separate failure counts and bans).
    pub(crate) async fn resolve_management_key(
        &self,
        reference: &SecretRef,
        client: Option<&SecretRef>,
    ) -> Option<Secret> {
        let key = self.secrets.resolve_uncached(reference).await.ok()?;
        if let Some(client) = client {
            // No key, reference or connection data in logs.
            let Ok(client) = self.secrets.resolve_uncached(client).await else {
                tracing::warn!(
                    "the client key cannot be read; no management request is sent until it can"
                );
                return None;
            };
            if RejectedKeys::fingerprint(&client) == RejectedKeys::fingerprint(&key) {
                tracing::warn!(
                    "the management key has the same value as the client key; no management \
                     request is sent until they differ"
                );
                return None;
            }
        }
        Some(key)
    }

    pub(super) async fn check_management_key(
        &self,
        reference: &SecretRef,
        client: Option<&SecretRef>,
        expected: &Secret,
    ) -> Result<(), Stop> {
        (self
            .resolve_management_key(reference, client)
            .await
            .as_ref()
            == Some(expected))
        .then_some(())
        .ok_or(Stop::KeyChanged)
    }

    /// Waits for the URL's admission, then sends one request with `key`.
    /// After contention, checks the key references again before sending.
    /// Records what the answer says about the key and returns a complete 200.
    pub(crate) async fn admitted<F, Fut>(
        &self,
        base: &str,
        key: &Secret,
        reference: &SecretRef,
        client: Option<&SecretRef>,
        send: F,
    ) -> Result<fleet_gateway::ProbeAnswer, Stop>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<fleet_gateway::ProbeAnswer, fleet_gateway::ProbeError>>,
    {
        let (admission, waited) = self
            .rejected_keys
            .wait(base, key)
            .await
            .ok_or(Stop::NotAdmitted)?;
        if waited {
            self.check_management_key(reference, client, key).await?;
        }
        let answer = send().await;
        let about = answer.as_ref().map_or(KeyAnswer::Other, |a| {
            key_answer(a.status, &a.body, a.truncated)
        });
        let first = admission.finish(about, Instant::now());
        match (about, answer) {
            (KeyAnswer::Rejected, _) => Err(Stop::Rejected(first)),
            (KeyAnswer::Banned(_), _) => Err(Stop::Banned(first)),
            (KeyAnswer::Other, Ok(answer)) if answer.status == 200 && !answer.truncated => {
                Ok(answer)
            }
            (KeyAnswer::Other, _) => Err(Stop::Failed),
        }
    }
}

/// `value`, or `<redacted>` when it holds the configured `key` anywhere, at
/// any length: a proxy that echoes the management key in an answer must not
/// get it cached, shown or logged. A short key may redact ordinary text;
/// that costs a label, never the key. (Guessing at unknown key-like text is
/// the quota reader's `secret_looking`, with its own floor.)
pub(crate) fn redact_key<'text>(value: &'text str, key: &Secret) -> &'text str {
    let key = key.expose();
    let echoed = !key.is_empty() && value.contains(key);
    if echoed { "<redacted>" } else { value }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use super::*;

    const URL: &str = "http://127.0.0.1:8317";
    const BAN: &[u8] =
        br#"{"error":"IP banned due to too many failed attempts. Try again in 29m59s"}"#;

    #[test]
    fn a_rejected_key_is_never_sent_again_and_only_its_fingerprint_is_kept() {
        let keys = RejectedKeys::default();
        let now = Instant::now();
        let key = Secret::new("rejected-management-key");
        let admission = keys.admit(URL, &key, now).expect("first send");
        assert!(admission.finish(KeyAnswer::Rejected, now));
        // No time limit: the same key at the same URL is never admitted.
        assert!(
            keys.admit(URL, &key, now + Duration::from_hours(24))
                .is_none()
        );
        // A changed key, or another URL, is.
        assert!(
            keys.admit(URL, &Secret::new("new-management-key"), now)
                .is_some()
        );
        assert!(
            keys.admit("https://cpa.example.invalid", &key, now)
                .is_some()
        );
        // The record holds the URL and a 32-byte fingerprint, never the key.
        let want: KeyFingerprint = Sha256::digest(b"rejected-management-key").into();
        assert_eq!(keys.urls.lock()[URL].rejected, HashSet::from([want]));
    }

    #[test]
    fn a_ban_pauses_every_key_until_its_window_ends_then_one_read_retries() {
        let keys = RejectedKeys::default();
        let now = Instant::now();
        let valid = Secret::new("valid-key-used-during-a-ban");
        let answer = key_answer(403, BAN, false);
        assert_eq!(answer, KeyAnswer::Banned(Duration::from_secs(29 * 60 + 59)));
        assert!(keys.admit(URL, &valid, now).unwrap().finish(answer, now));
        let during = now + Duration::from_mins(29);
        assert!(keys.admit(URL, &valid, during).is_none());
        assert!(keys.admit(URL, &Secret::new("other-key"), during).is_none());
        // The window ends: the valid key is tried again, not refused.
        let after = now + Duration::from_mins(30);
        let retry = keys.admit(URL, &valid, after).expect("the single retry");
        assert!(
            keys.admit(URL, &valid, after).is_none(),
            "one retry at a time"
        );
        assert!(!retry.finish(KeyAnswer::Other, after));
        assert!(keys.admit(URL, &valid, after).is_some(), "the ban is over");
        assert!(
            keys.urls.lock()[URL].rejected.is_empty(),
            "a ban rejects no key"
        );
    }

    #[test]
    fn only_the_complete_ban_object_with_a_valid_duration_is_a_ban() {
        assert_eq!(
            key_answer(401, b"{\"error\":\"invalid management key\"}", false),
            KeyAnswer::Rejected
        );
        assert_eq!(
            key_answer(403, b"{\"error\":\"remote management disabled\"}", false),
            KeyAnswer::Rejected
        );
        assert_eq!(
            key_answer(403, b"", false),
            KeyAnswer::Rejected,
            "a body that did not arrive"
        );
        for (body, why) in [
            (&b"IP banned due to too many failed attempts. Try again in 29m59s"[..], "not JSON"),
            (br#"{"error":"IP banned due to too many failed attempts. Try again in soon"}"#, "no duration"),
            (br#"{"error":"IP banned due to too many failed attempts. Try again in 29m59s!"}"#, "trailing text"),
            (br#"{"error":"IP banned due to too many failed attempts. Try again in 0s"}"#, "zero"),
            (br#"{"error":"IP banned due to too many failed attempts. Try again in 1h0m1s"}"#, "past 30 min"),
            (br#"{"error":"note: IP banned due to too many failed attempts. Try again in 5m0s"}"#, "phrase inside"),
            (br#"{"error":"IP banned due to too many failed attempts. Try again in 5m0s","x":1}"#, "extra field"),
            (br#"{"message":"IP banned due to too many failed attempts. Try again in 5m0s"}"#, "other field"),
            (br#"{"error":"IP banned due to too many failed attempts. Try again in 5m0s","error":"x"}"#, "error twice"),
            (br#"{"error":"x","error":"IP banned due to too many failed attempts. Try again in 5m0s"}"#, "error twice, ban last"),
            (br#"["IP banned due to too many failed attempts. Try again in 5m0s"]"#, "a one-element array"),
            (br#" ["IP banned due to too many failed attempts. Try again in 5m0s"]"#, "an array after a space"),
        ] {
            assert_eq!(key_answer(403, body, false), KeyAnswer::Rejected, "{why}");
        }
        // The complete ban object, but the probe cut the body or it did not
        // all arrive: not a ban.
        assert_eq!(key_answer(403, BAN, true), KeyAnswer::Rejected, "truncated");
        assert_eq!(
            key_answer(
                403,
                br#"{"error":"IP banned due to too many failed attempts. Try again in 30m0s"}"#,
                false
            ),
            KeyAnswer::Banned(BAN_WINDOW)
        );
        assert_eq!(key_answer(200, b"", false), KeyAnswer::Other);
        assert_eq!(key_answer(500, b"", false), KeyAnswer::Other);
    }

    /// `n` threads ask for an admission at the same moment; how many got one.
    fn admitted_at_once(keys: &Arc<RejectedKeys>, n: usize, now: Instant) -> usize {
        let barrier = Arc::new(Barrier::new(n));
        let handles: Vec<_> = (0..n)
            .map(|_| {
                let keys = Arc::clone(keys);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    let admission = keys.admit(URL, &Secret::new("shared-key"), now);
                    let got = admission.is_some();
                    // Hold it until every thread has asked.
                    std::thread::sleep(Duration::from_millis(50));
                    drop(admission);
                    got
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| usize::from(h.join().unwrap()))
            .sum()
    }

    #[test]
    fn concurrent_readers_get_one_admission_per_url() {
        let keys = Arc::new(RejectedKeys::default());
        assert_eq!(admitted_at_once(&keys, 8, Instant::now()), 1);
    }

    #[test]
    fn after_a_ban_only_one_concurrent_reader_sends_the_retry() {
        let keys = Arc::new(RejectedKeys::default());
        let now = Instant::now();
        let ban = keys.admit(URL, &Secret::new("shared-key"), now).unwrap();
        ban.finish(KeyAnswer::Banned(Duration::from_secs(60)), now);
        assert_eq!(
            admitted_at_once(&keys, 8, now + Duration::from_secs(30)),
            0,
            "during"
        );
        assert_eq!(
            admitted_at_once(&keys, 8, now + Duration::from_secs(61)),
            1,
            "after"
        );
    }
}
