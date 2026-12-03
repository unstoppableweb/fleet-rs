//! Bounded, generation-scoped delivery of the D5 turn hash. No outbox or event-bus reader.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use fleet_canopy::CanopyError;
use fleet_core::{
    TurnId,
    canopy::{CanopyAccountState, CanopyChangeKind, CanopyIdentity},
};
use fleet_oauth::Secret;
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{CanopyService, Inner, StoredAccount, is_key_rejection};
use crate::sessions::TurnSignalTap;

const CAPACITY: usize = 1_024;
const BURST: f64 = 120.0;
const PER_SECOND: f64 = 2.0;

pub(super) struct Signals {
    state: Mutex<Gate>,
    changes: watch::Sender<Option<Arc<Generation>>>,
    sent: AtomicU64,
    failed: AtomicU64,
    rate_limited: AtomicU64,
    dropped: AtomicU64,
}

struct Gate {
    tap: Option<TurnSignalTap>,
    active: Option<Arc<Generation>>,
}

struct Generation {
    account_epoch: u64,
    key: Secret,
    cancel: CancellationToken,
    receiver: tokio::sync::Mutex<mpsc::Receiver<TurnId>>,
}

/// Process-local delivery counters; no turn ids or keys.
#[derive(Debug, Clone, Copy, Default)]
pub struct SignalCounters {
    /// Accepted by Canopy.
    pub sent: u64,
    /// Discarded by bounded queues or invalidated eligibility.
    pub dropped: u64,
    /// Terminal delivery failures.
    pub failed: u64,
    /// Limited by the local bucket or Canopy's HTTP 429.
    pub rate_limited: u64,
}

impl Signals {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(Gate {
                tap: None,
                active: None,
            }),
            changes: watch::channel(None).0,
            sent: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        }
    }

    pub(super) fn attach(&self, tap: TurnSignalTap) {
        let mut state = self.state.lock();
        if let Some(old) = state.tap.replace(tap) {
            old.install(None);
        }
        self.disable(&mut state);
    }

    fn disable(&self, state: &mut Gate) {
        if let Some(active) = state.active.take() {
            active.cancel.cancel();
        }
        if let Some(tap) = &state.tap {
            tap.install(None);
        }
        self.changes.send_replace(None);
    }

    pub(super) fn sync(&self, inner: &Inner, shutdown: bool) {
        let eligible = !shutdown
            && !inner.signal_blocked
            && matches!(&inner.account,
            CanopyAccountState::SignedIn(account) if !account.expired
                && account.telemetry.turn_signal != Some(false)
                && !account.telemetry.turn_signal_prohibited());
        let mut state = self.state.lock();
        let Some(key) = inner.key.as_ref().filter(|_| eligible) else {
            self.disable(&mut state);
            return;
        };
        if state
            .active
            .as_ref()
            .is_some_and(|active| active.account_epoch == inner.generation && active.key == *key)
        {
            return;
        }
        self.disable(&mut state);
        if let Some(tap) = &state.tap {
            let (sender, receiver) = mpsc::channel(CAPACITY);
            let active = Arc::new(Generation {
                account_epoch: inner.generation,
                key: key.clone(),
                cancel: CancellationToken::new(),
                receiver: tokio::sync::Mutex::new(receiver),
            });
            tap.install(Some(sender));
            self.changes.send_replace(Some(Arc::clone(&active)));
            state.active = Some(active);
        }
    }

    pub(super) fn counters(&self) -> SignalCounters {
        let state = self.state.lock();
        SignalCounters {
            sent: self.sent.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
            dropped: self
                .dropped
                .load(Ordering::Relaxed)
                .saturating_add(state.tap.as_ref().map_or(0, TurnSignalTap::dropped)),
        }
    }

    fn current(&self, generation: &Arc<Generation>) -> bool {
        !generation.cancel.is_cancelled()
            && self
                .state
                .lock()
                .active
                .as_ref()
                .is_some_and(|active| Arc::ptr_eq(active, generation))
    }

    pub(super) fn start(owner: &Arc<CanopyService>) {
        let mut changes = owner.signals.changes.subscribe();
        let weak = Arc::downgrade(owner);
        let shutdown = owner.shutdown.clone();
        owner.tasks.spawn(async move {
            let mut bucket = Bucket {
                tokens: BURST,
                at: Instant::now(),
            };
            loop {
                let active = changes.borrow_and_update().clone();
                if let Some(active) = active {
                    deliver_generation(&weak, &shutdown, &active, &mut bucket).await;
                }
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return,
                    result = changes.changed() => if result.is_err() { return; },
                }
            }
        });
    }
}

struct Bucket {
    tokens: f64,
    at: Instant,
}
impl Bucket {
    fn take(&mut self) -> bool {
        let now = Instant::now();
        self.tokens =
            (self.tokens + now.duration_since(self.at).as_secs_f64() * PER_SECOND).min(BURST);
        self.at = now;
        if self.tokens < 1.0 {
            return false;
        }
        self.tokens -= 1.0;
        true
    }
}

async fn deliver_generation(
    owner: &Weak<CanopyService>,
    shutdown: &CancellationToken,
    active: &Arc<Generation>,
    bucket: &mut Bucket,
) {
    let mut receiver = active.receiver.lock().await;
    let mut retries = BTreeMap::new();
    let mut sequence = 0_u64;
    loop {
        let due = retries.first_key_value().map(|((at, _), _)| *at);
        let next = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            () = active.cancel.cancelled() => break,
            () = async { if let Some(at) = due { tokio::time::sleep_until(at).await; }
                else { std::future::pending::<()>().await; } } => {
                retries.pop_first().map(|(_, turn)| (turn, true))
            }
            turn = receiver.recv() => turn.map(|turn| (turn, false)),
        };
        let Some((turn, retried)) = next else {
            break;
        };
        let Some(owner) = owner.upgrade() else {
            return;
        };
        if !owner.signals.current(active) {
            break;
        }
        if !bucket.take() {
            owner.signals.rate_limited.fetch_add(1, Ordering::Relaxed);
            owner.signals.dropped.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        let turn_key = data_encoding::HEXLOWER.encode(&Sha256::digest(turn.to_string().as_bytes()));
        // Recheck immediately before the POST; a disabling transition cancels it too.
        if !owner.signals.current(active) {
            break;
        }
        let result = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            () = active.cancel.cancelled() => break,
            result = tokio::time::timeout(Duration::from_secs(10), owner.client.post_turn_signal(&active.key, &turn_key)) => result,
        };
        if !owner.signals.current(active) {
            break;
        }
        match result {
            Ok(Ok(())) => {
                owner.signals.sent.fetch_add(1, Ordering::Relaxed);
            }
            Ok(Err(error)) if is_key_rejection(&error) => {
                if owner
                    .observe_rejection(active.account_epoch, &active.key)
                    .is_some()
                {
                    owner.signals.failed.fetch_add(1, Ordering::Relaxed);
                    let expiry_owner = Arc::clone(&owner);
                    let epoch = active.account_epoch;
                    let key = active.key.clone();
                    owner.tasks.spawn(async move {
                        expiry_owner.expire_rejected_key(epoch, &key).await;
                    });
                }
                break;
            }
            result => {
                let retryable = matches!(
                    result,
                    Err(_)
                        | Ok(Err(CanopyError::Network { .. }
                            | CanopyError::Http {
                                status: 500..=599,
                                ..
                            }))
                );
                if matches!(result, Ok(Err(CanopyError::Http { status: 429, .. }))) {
                    owner.signals.rate_limited.fetch_add(1, Ordering::Relaxed);
                }
                if retryable && !retried && retries.len() < CAPACITY {
                    sequence = sequence.wrapping_add(1);
                    let jitter = Duration::from_millis(rand::random::<u64>() % 5_001);
                    retries.insert(
                        (Instant::now() + Duration::from_secs(30) + jitter, sequence),
                        turn,
                    );
                } else {
                    owner.signals.failed.fetch_add(1, Ordering::Relaxed);
                    if retryable && !retried {
                        owner.signals.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
    }
    if let Some(owner) = owner.upgrade() {
        owner.signals.dropped.fetch_add(
            u64::try_from(receiver.len() + retries.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

impl CanopyService {
    /// Connects the one shared, nonblocking session tap to the signed-in policy.
    pub fn attach_turn_signal_tap(&self, tap: TurnSignalTap) {
        let inner = self.inner.lock();
        self.signals.attach(tap);
        self.sync_streams(&inner, self.shutdown.is_cancelled());
    }

    /// D5 delivery counters, since this daemon started.
    pub fn signal_counters(&self) -> SignalCounters {
        self.signals.counters()
    }

    pub(super) fn observe_rejection(&self, epoch: u64, key: &Secret) -> Option<u64> {
        let mut inner = self.inner.lock();
        if inner.generation != epoch
            || inner.key.as_ref() != Some(key)
            || self.shutdown.is_cancelled()
        {
            return None;
        }
        inner.signal_blocked = true;
        inner.signal_revision = inner.signal_revision.wrapping_add(1);
        inner.ingest_blocked = true;
        self.sync_streams(&inner, false);
        Some(inner.signal_revision)
    }

    pub(super) async fn expire_rejected_key(&self, epoch: u64, key: &Secret) {
        let _commit = self.commit.lock().await;
        let updated = {
            let mut inner = self.inner.lock();
            if inner.generation != epoch
                || inner.key.as_ref() != Some(key)
                || self.shutdown.is_cancelled()
            {
                return;
            }
            inner.signal_blocked = true;
            inner.ingest_blocked = true;
            let Some(mut account) = inner.committed.clone() else {
                return;
            };
            if account.expired {
                return;
            }
            account.expired = true;
            let identity = CanopyIdentity::from(&account);
            inner.committed = Some(account.clone());
            if matches!(inner.account, CanopyAccountState::SignedIn(_)) {
                inner.account = CanopyAccountState::SignedIn(Box::new(account.clone()));
            }
            inner.record_change(CanopyChangeKind::SignedOut, None, Some(identity));
            self.sync_streams(&inner, false);
            account
        };
        self.catalogs.announce(fleet_protocol::Catalog::Canopy);
        let value = serde_json::to_vec(&StoredAccount {
            origin: self.origin.as_str().into(),
            signed_in: updated,
        });
        let saved = match value {
            Ok(value) => self
                .store
                .write(fleet_store::WriteCmd::PutKv {
                    key: self.account_id(),
                    value,
                })
                .await
                .is_ok(),
            Err(_) => false,
        };
        if !saved {
            tracing::warn!("Canopy expiry could not be saved; telemetry streams remain disabled");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn bucket_limits_the_burst_and_refills_at_two_per_second() {
        let mut bucket = Bucket {
            tokens: BURST,
            at: Instant::now(),
        };
        for _ in 0..120 {
            assert!(bucket.take());
        }
        assert!(!bucket.take());
        tokio::time::advance(Duration::from_millis(499)).await;
        assert!(!bucket.take());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(bucket.take());
        assert!(!bucket.take());
        tokio::time::advance(Duration::from_secs(120)).await;
        for _ in 0..120 {
            assert!(bucket.take());
        }
        assert!(!bucket.take());
    }
}
