//! The agent limits in force (ARCHITECTURE section 9, "Limits"): delegation
//! depth and concurrency, prompt sizes, agent messaging, notice batching and
//! the session caps ([`LimitKey`]).
//!
//! Each limit's value is, first match wins: the value a client stored
//! (`set_limits`, kept as one JSON object in the `kv` table under
//! [`KV_KEY`]), else `config.toml`'s `[daemon.limits]` key, else the default.
//! fleetd never writes `config.toml`; forgetting the stored value is how a
//! client goes back to it.
//!
//! Every reader takes the values in force from [`LimitsService::current`] (a
//! read lock held for a copy) at the moment it decides, so a change of a
//! [`LimitApplies::Live`] limit reaches the next admission, message or check.
//! Nothing admitted is undone: a lower tree concurrency or live-session cap
//! only holds back what starts next, and the kernel resizes the live-session
//! pool and pumps the tree queues after every change, so a higher one admits
//! waiting work at once. `max_starting` sizes a semaphore when the daemon
//! starts, so it applies at the next start; until then `get_limits` reports
//! what runs beside what was chosen.
//!
//! Only each value's own bounds are checked: no combination of limits is
//! refused (owner decision). A combination that costs something (a tree
//! concurrency above a quarter of the live-session budget) is named in the
//! answer's `notes`, for clients to show.

use std::collections::BTreeMap;
use std::sync::Arc;

use fleet_core::limits::{LimitApplies, LimitKey, LimitValue};
use fleet_protocol::{Catalog, LimitChange, LimitInfo, LimitOrigin, LimitsInfo};
use fleet_store::{Store, WriteCmd, kv};
use parking_lot::Mutex;
use tokio::sync::watch;

use crate::catalog_events::CatalogEvents;
use crate::config::AgentLimits;
use crate::ctx::Caller;
use crate::error::{ServiceError, ServiceResult};

/// The `kv` key of the stored values: a JSON object, limit name to number.
pub const KV_KEY: &str = "limits";

/// `key`'s value in `limits`, in the limit's unit.
#[must_use]
pub fn read(limits: &AgentLimits, key: LimitKey) -> u64 {
    let millis = |d: std::time::Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    match key {
        LimitKey::MaxDelegationDepth => u64::from(limits.max_delegation_depth),
        LimitKey::MaxTreeConcurrency => u64::from(limits.max_tree_concurrency),
        LimitKey::MaxTreeDelegations => u64::from(limits.max_tree_delegations),
        LimitKey::MaxTreeQueue => u64::from(limits.max_tree_queue),
        LimitKey::MaxPromptBytes => u64::from(limits.max_prompt_bytes),
        LimitKey::MaxQueuedBytes => limits.max_queued_bytes,
        LimitKey::SendMessageBurst => u64::from(limits.send_message_burst),
        LimitKey::SendMessageInterval => millis(limits.send_message_interval),
        LimitKey::MaxQueuedMessages => u64::from(limits.max_queued_messages),
        LimitKey::NoticeQuiet => millis(limits.notice_quiet),
        LimitKey::NoticeCap => millis(limits.notice_cap),
        LimitKey::MaxLiveSessions => u64::from(limits.max_live_sessions),
        LimitKey::MaxStarting => u64::from(limits.max_starting),
        LimitKey::IdleParkAfter => limits.idle_park_after.as_secs(),
    }
}

/// Writes `value` into `limits`. Every bound fits its field, so nothing is
/// cut (the conversions saturate only in theory).
pub fn write(limits: &mut AgentLimits, value: LimitValue) {
    use std::time::Duration;
    let n = value.get();
    let n32 = u32::try_from(n).unwrap_or(u32::MAX);
    match value.key() {
        LimitKey::MaxDelegationDepth => {
            limits.max_delegation_depth = u16::try_from(n).unwrap_or(u16::MAX);
        }
        LimitKey::MaxTreeConcurrency => limits.max_tree_concurrency = n32,
        LimitKey::MaxTreeDelegations => limits.max_tree_delegations = n32,
        LimitKey::MaxTreeQueue => limits.max_tree_queue = n32,
        LimitKey::MaxPromptBytes => limits.max_prompt_bytes = n32,
        LimitKey::MaxQueuedBytes => limits.max_queued_bytes = n,
        LimitKey::SendMessageBurst => limits.send_message_burst = n32,
        LimitKey::SendMessageInterval => limits.send_message_interval = Duration::from_millis(n),
        LimitKey::MaxQueuedMessages => limits.max_queued_messages = n32,
        LimitKey::NoticeQuiet => limits.notice_quiet = Duration::from_millis(n),
        LimitKey::NoticeCap => limits.notice_cap = Duration::from_millis(n),
        LimitKey::MaxLiveSessions => limits.max_live_sessions = n32,
        LimitKey::MaxStarting => limits.max_starting = n32,
        LimitKey::IdleParkAfter => limits.idle_park_after = Duration::from_secs(n),
    }
}

/// A value brought back into its limit's bounds ([`clamp_to_bounds`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Clamped {
    /// The limit.
    pub key: LimitKey,
    /// The value as given.
    pub from: u64,
    /// The bound used instead.
    pub to: u64,
}

impl std::fmt::Display for Clamped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let side = if self.from > self.to {
            "above"
        } else {
            "below"
        };
        write!(
            f,
            "{} {} is {side} its bounds; using {}",
            self.key,
            self.key.display(self.from),
            self.key.display(self.to)
        )
    }
}

/// Brings every limit of `limits` that is outside its bounds to the nearest
/// bound, and says which. A single-value bound, like the one `set_limits`
/// checks; combinations are never touched.
pub fn clamp_to_bounds(limits: &mut AgentLimits) -> Vec<Clamped> {
    let mut clamped = Vec::new();
    for key in LimitKey::ALL {
        let spec = key.spec();
        let from = read(limits, key);
        let to = from.clamp(spec.min, spec.max);
        if to != from
            && let Ok(value) = key.check(to)
        {
            write(limits, value);
            clamped.push(Clamped { key, from, to });
        }
    }
    clamped
}

/// The note `get_limits` and `set_limits` carry when the tree concurrency
/// chosen is above a quarter of the live-session budget chosen. Not a
/// refusal: the person may want it.
fn notes_for(chosen: &AgentLimits) -> Vec<String> {
    let concurrency = u64::from(chosen.max_tree_concurrency);
    let live = u64::from(chosen.max_live_sessions);
    if concurrency.saturating_mul(4) > live {
        vec![format!(
            "max_tree_concurrency ({concurrency}) is more than a quarter of max_live_sessions \
             ({live}): a few busy trees can use every live session; other trees' delegations \
             then wait queued until one frees, and people's new sessions wait for an idle one \
             to park"
        )]
    } else {
        Vec::new()
    }
}

/// The changes of a `set_limits` request, each checked against its limit's
/// bounds: what the service takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitChanges(Vec<(LimitKey, Option<LimitValue>)>);

impl LimitChanges {
    /// Parses the request's changes: every name must be a limit's, named
    /// once, and every value within its bounds.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` naming the first change that is not, or when there
    /// is none.
    pub fn parse(changes: &[LimitChange]) -> ServiceResult<Self> {
        if changes.is_empty() {
            return Err(ServiceError::invalid("no limit to change"));
        }
        let mut out: Vec<(LimitKey, Option<LimitValue>)> = Vec::with_capacity(changes.len());
        for change in changes {
            let key: LimitKey = change
                .key
                .parse()
                .map_err(|e| ServiceError::invalid(format!("{e}")))?;
            if out.iter().any(|(k, _)| *k == key) {
                return Err(ServiceError::invalid(format!("{key} is named twice")));
            }
            let value = change
                .value
                .map(|v| key.check(v))
                .transpose()
                .map_err(|e| ServiceError::invalid(e.to_string()))?;
            out.push((key, value));
        }
        Ok(Self(out))
    }
}

/// What was stored: the values this build knows, and any it does not (kept
/// as they are, so a downgrade and a later upgrade lose nothing).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Stored {
    known: BTreeMap<LimitKey, LimitValue>,
    other: BTreeMap<String, serde_json::Value>,
}

impl Stored {
    /// Reads the row; a value outside its limit's bounds (bounds a later
    /// build narrowed) is logged and dropped, so the configuration applies.
    fn decode(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        let raw: BTreeMap<String, serde_json::Value> = serde_json::from_slice(bytes)?;
        let mut stored = Self::default();
        for (name, value) in raw {
            let Ok(key) = name.parse::<LimitKey>() else {
                stored.other.insert(name, value);
                continue;
            };
            match value.as_u64().map(|n| key.check(n)) {
                Some(Ok(v)) => {
                    stored.known.insert(key, v);
                }
                Some(Err(error)) => {
                    tracing::warn!(%error, "ignoring a stored limit out of its bounds");
                }
                None => tracing::warn!(limit = %key, %value, "ignoring an unreadable stored limit"),
            }
        }
        Ok(stored)
    }

    fn encode(&self) -> Result<Vec<u8>, serde_json::Error> {
        let mut raw = self.other.clone();
        for (key, value) in &self.known {
            raw.insert(key.as_str().to_owned(), value.get().into());
        }
        serde_json::to_vec(&raw)
    }

    fn is_empty(&self) -> bool {
        self.known.is_empty() && self.other.is_empty()
    }

    /// `config` with every stored value written over it.
    fn over(&self, config: &AgentLimits) -> AgentLimits {
        let mut limits = *config;
        for value in self.known.values() {
            write(&mut limits, *value);
        }
        limits
    }
}

/// The stored values, `config.toml`'s, and what is in force.
#[derive(Debug)]
pub struct LimitsService {
    store: Store,
    /// `[daemon.limits]` (defaults where the file says nothing).
    config: AgentLimits,
    /// What was in force when the daemon started: the limits that apply at
    /// the next start keep these values until then.
    boot: AgentLimits,
    /// The stored values, as last written.
    stored: Mutex<Stored>,
    /// What every reader gets ([`LimitsService::current`]).
    current: watch::Sender<AgentLimits>,
    /// One change at a time, so the row and `stored` agree when two clients
    /// set at once (the later write is the one kept in both).
    writing: tokio::sync::Mutex<()>,
    /// Where a change is announced.
    catalogs: CatalogEvents,
}

impl LimitsService {
    /// Reads the stored values (one `kv` lookup). A row that cannot be read
    /// or parsed is logged and ignored: `config.toml` applies until a client
    /// stores new values.
    pub async fn open(store: Store, config: AgentLimits, catalogs: CatalogEvents) -> Self {
        let stored = match store.read(|conn| kv::get(conn, KV_KEY)).await {
            Ok(Some(bytes)) => Stored::decode(&bytes).unwrap_or_else(|error| {
                tracing::warn!(%error, key = KV_KEY, "ignoring unreadable stored limits");
                Stored::default()
            }),
            Ok(None) => Stored::default(),
            Err(error) => {
                tracing::warn!(%error, key = KV_KEY, "could not read the stored limits");
                Stored::default()
            }
        };
        let boot = stored.over(&config);
        Self {
            store,
            config,
            boot,
            stored: Mutex::new(stored),
            current: watch::Sender::new(boot),
            writing: tokio::sync::Mutex::new(()),
            catalogs,
        }
    }

    /// The limits in force now. Read it where a decision is made, not once
    /// up front: a live change applies to the next decision.
    #[must_use]
    pub fn current(&self) -> AgentLimits {
        *self.current.borrow()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<AgentLimits> {
        self.current.subscribe()
    }

    /// What `get_limits` answers.
    #[must_use]
    pub fn info(&self) -> LimitsInfo {
        let stored = self.stored.lock().clone();
        self.info_of(&stored)
    }

    fn info_of(&self, stored: &Stored) -> LimitsInfo {
        let chosen = stored.over(&self.config);
        let limits = LimitKey::ALL
            .into_iter()
            .map(|key| {
                let spec = key.spec();
                let value = read(&chosen, key);
                let config = Some(read(&self.config, key)).filter(|v| *v != spec.default);
                let origin = if stored.known.contains_key(&key) {
                    LimitOrigin::Stored
                } else if config.is_some() {
                    LimitOrigin::Config
                } else {
                    LimitOrigin::Default
                };
                let running = (spec.applies == LimitApplies::Restart)
                    .then(|| read(&self.boot, key))
                    .filter(|running| *running != value);
                LimitInfo {
                    key: key.as_str().into(),
                    value,
                    origin,
                    config,
                    default: spec.default,
                    min: spec.min,
                    max: spec.max,
                    unit: spec.unit,
                    applies: spec.applies,
                    running,
                }
            })
            .collect();
        LimitsInfo {
            limits,
            notes: notes_for(&chosen),
        }
    }

    /// The limits in force for `stored`: every live limit as chosen, the
    /// others as they were when the daemon started.
    fn in_force(&self, stored: &Stored) -> AgentLimits {
        let mut limits = stored.over(&self.config);
        // `max_starting` sizes the starting pool at start:
        // `LimitApplies::Restart`.
        limits.max_starting = self.boot.max_starting;
        limits
    }

    /// Applies `changes` (a value stores it; `None` forgets the stored one,
    /// so `config.toml` applies again, else the default) and answers what is
    /// now in force, with whether anything changed. The row is written
    /// before the values take effect, so an answered change survives a
    /// restart. Nothing running is stopped.
    ///
    /// Runs on a task of its own, so a caller that goes away mid-change (a
    /// client disconnecting) cannot leave the row written and the values in
    /// force not: once begun, a change completes.
    ///
    /// # Errors
    ///
    /// The store could not write the row; nothing changed. `Unauthorized`
    /// when `caller` is not the person and a change would loosen a limit
    /// ([`LimitKey::loosens`]): an agent may tighten its limits, never widen
    /// them. All or nothing, like the bounds check.
    pub async fn set(
        self: &Arc<Self>,
        changes: LimitChanges,
        caller: &Caller,
    ) -> ServiceResult<(LimitsInfo, bool)> {
        let this = Arc::clone(self);
        let caller = caller.clone();
        tokio::spawn(async move { this.apply(changes, &caller).await })
            .await
            .map_err(|e| ServiceError::internal(format!("limits change task: {e}")))?
    }

    async fn apply(
        &self,
        changes: LimitChanges,
        caller: &Caller,
    ) -> ServiceResult<(LimitsInfo, bool)> {
        let _writing = self.writing.lock().await;
        let before = self.stored.lock().clone();
        let mut next = before.clone();
        let mut keys = Vec::with_capacity(changes.0.len());
        for (key, value) in changes.0 {
            keys.push(key);
            match value {
                Some(value) => next.known.insert(key, value),
                None => next.known.remove(&key),
            };
        }
        // Checked under the write lock, so a change the person makes
        // meanwhile cannot turn a lowering into a raise. It compares what each
        // limit is set to (stored over `config.toml`), not what is in force:
        // a limit that applies at the next start (`max_starting`) is in force
        // at its boot value on both sides, and a raise of it would pass.
        // Forgetting a stored value counts too: what then applies is
        // `config.toml`'s, or the default.
        if !caller.is_person() {
            let (now, after) = (before.over(&self.config), next.over(&self.config));
            let loosened: Vec<String> = keys
                .iter()
                .filter_map(|&key| {
                    let (from, to) = (read(&now, key), read(&after, key));
                    key.loosens(from, to)
                        .then(|| format!("{key} ({from} to {to})"))
                })
                .collect();
            if !loosened.is_empty() {
                tracing::warn!(
                    target: "fleet::audit",
                    method = "set_limits",
                    caller = caller.kind(),
                    session = ?caller.session(),
                    loosened = %loosened.join(", "),
                    "refused: loosening a limit is person-only"
                );
                return Err(ServiceError::new(
                    fleet_protocol::error::ErrorCode::Unauthorized,
                    format!(
                        "`set_limits` would loosen {}, and only the person can loosen a \
                         limit; an agent may only tighten them. Ask the person to change it \
                         themselves (`fleet daemon limits set` in their own terminal); do not \
                         try to work around this.",
                        loosened.join(", ")
                    ),
                ));
            }
        }
        if next == before {
            return Ok((self.info_of(&next), false));
        }
        let cmd = if next.is_empty() {
            WriteCmd::DeleteKv(KV_KEY.to_owned())
        } else {
            WriteCmd::PutKv {
                key: KV_KEY.to_owned(),
                value: next
                    .encode()
                    .map_err(|e| ServiceError::internal(format!("encode limits: {e}")))?,
            }
        };
        self.store.write(cmd).await?;
        let limits = self.in_force(&next);
        self.current.send_if_modified(|current| {
            if *current == limits {
                return false;
            }
            *current = limits;
            true
        });
        let info = self.info_of(&next);
        *self.stored.lock() = next;
        tracing::info!(
            stored = before.known.len(),
            "agent limits changed; live ones apply to the next admission"
        );
        self.catalogs.announce(Catalog::Limits);
        Ok((info, true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_limit_reads_back_what_is_written_and_the_defaults_agree() {
        let defaults = AgentLimits::default();
        for key in LimitKey::ALL {
            let spec = key.spec();
            assert_eq!(read(&defaults, key), spec.default, "{key}: default");
            for n in [spec.min, spec.max] {
                let mut limits = AgentLimits::default();
                write(&mut limits, key.check(n).unwrap());
                assert_eq!(read(&limits, key), n, "{key}: {n}");
            }
        }
    }

    #[test]
    fn a_concurrency_above_a_quarter_of_the_live_budget_is_noted_not_refused() {
        let defaults = AgentLimits::default();
        assert_eq!(notes_for(&defaults), Vec::<String>::new(), "64 of 256");
        let wide = AgentLimits {
            max_tree_concurrency: 65,
            ..defaults
        };
        let notes = notes_for(&wide);
        assert_eq!(notes.len(), 1);
        assert!(
            notes[0].contains("a few busy trees can use every live session"),
            "{notes:?}"
        );
    }

    #[test]
    fn clamping_names_each_value_it_moved() {
        let mut limits = AgentLimits {
            idle_park_after: std::time::Duration::from_secs(1),
            max_queued_bytes: u64::MAX,
            ..AgentLimits::default()
        };
        let moved = clamp_to_bounds(&mut limits);
        assert_eq!(
            moved.iter().map(ToString::to_string).collect::<Vec<_>>(),
            [
                "max_queued_bytes 18446744073709551615 bytes is above its bounds; using 1 GiB",
                "idle_park_after 1 s is below its bounds; using 10 s",
            ]
        );
        assert_eq!(limits.idle_park_after, std::time::Duration::from_secs(10));
        assert!(clamp_to_bounds(&mut limits).is_empty(), "now within bounds");
    }

    #[test]
    fn the_stored_row_keeps_what_this_build_does_not_know() {
        let row = br#"{"max_tree_concurrency":100,"max_gpus":3,"max_delegation_depth":99,"notice_quiet":"x"}"#;
        let stored = Stored::decode(row).unwrap();
        assert_eq!(
            stored
                .known
                .values()
                .map(|v| (v.key(), v.get()))
                .collect::<Vec<_>>(),
            [(LimitKey::MaxTreeConcurrency, 100)],
            "out of bounds and unreadable values are dropped"
        );
        let back: serde_json::Value = serde_json::from_slice(&stored.encode().unwrap()).unwrap();
        assert_eq!(
            back,
            serde_json::json!({"max_tree_concurrency": 100, "max_gpus": 3})
        );
    }
}
