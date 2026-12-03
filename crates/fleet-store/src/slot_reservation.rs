//! Broker-owned authority for reserved generation starts.

use std::fmt;
use std::sync::{Arc, Weak};

use fleet_core::model::Delegation;
use fleet_core::{ReservationId, SessionId};
use parking_lot::{Mutex, MutexGuard};

use crate::broker_delivery::GenerationId;
use crate::store::DatabaseLock;
use crate::{Result, StoreError};

#[derive(Debug, Clone, Default)]
pub(crate) struct ReservationAuthority(Arc<()>);

/// The exclusive grant issuer returned with a broker's store writer.
/// A different store writer cannot use proofs issued by this capability.
///
/// ```compile_fail
/// use fleet_store::slot_reservation::ReservationIssuer;
/// let constructor = ReservationIssuer::new;
/// ```
#[derive(Debug)]
pub struct ReservationIssuer {
    authority: ReservationAuthority,
    _issuer_lock: Arc<DatabaseLock>,
}

impl ReservationIssuer {
    pub(crate) fn new(authority: ReservationAuthority, issuer_lock: Arc<DatabaseLock>) -> Self {
        Self {
            authority,
            _issuer_lock: issuer_lock,
        }
    }

    /// Issues a fresh slot grant for the child's admitted generation and tree.
    pub fn grant(&self, record: &Delegation) -> SlotReservation {
        SlotReservation(Arc::new(Grant {
            authority: self.authority.clone(),
            generation: GenerationId::from(record),
            root: record.root,
            id: ReservationId::new(),
            live: Mutex::new(true),
        }))
    }
}

struct Grant {
    authority: ReservationAuthority,
    generation: GenerationId,
    root: SessionId,
    id: ReservationId,
    live: Mutex<bool>,
}

/// The broker's sole owner of a live grant. Dropping it revokes all proofs.
pub struct SlotReservation(Arc<Grant>);

impl fmt::Debug for SlotReservation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SlotReservation")
            .finish_non_exhaustive()
    }
}

impl SlotReservation {
    /// The durable identity of this grant.
    pub fn id(&self) -> ReservationId {
        self.0.id
    }

    /// Gives a store writer proof without keeping the grant live.
    pub fn proof(&self) -> SlotReservationProof {
        SlotReservationProof(Arc::downgrade(&self.0))
    }
}

impl Drop for SlotReservation {
    fn drop(&mut self) {
        *self.0.live.lock() = false;
    }
}

/// A proof that authorizes a reserved start only for its generation, tree and writer.
#[derive(Clone, Debug)]
pub struct SlotReservationProof(Weak<Grant>);

impl SlotReservationProof {
    /// Returns the current ID for this child, without authorizing a write.
    pub fn live_id_for(&self, child: SessionId) -> Option<ReservationId> {
        let grant = self.0.upgrade()?;
        (grant.generation.child == child && *grant.live.lock()).then_some(grant.id)
    }

    pub(crate) fn validate(
        &self,
        record: &Delegation,
        authority: Option<&ReservationAuthority>,
    ) -> Result<ValidatedReservation> {
        let grant = self.0.upgrade().filter(|grant| {
            grant.generation == GenerationId::from(record)
                && grant.root == record.root
                && authority.is_some_and(|key| Arc::ptr_eq(&key.0, &grant.authority.0))
                && *grant.live.lock()
        });
        grant.map(ValidatedReservation).ok_or_else(|| {
            StoreError::Refused(
                "no live slot reservation for this generation, tree and writer".into(),
            )
        })
    }
}

pub(crate) struct ValidatedReservation(Arc<Grant>);

impl ValidatedReservation {
    pub(crate) fn id(&self) -> ReservationId {
        self.0.id
    }

    /// The writer holds these guards only during SQLite COMMIT. Revocation
    /// either wins before this check, or waits until the commit ends.
    pub(crate) fn lock_for_commit(
        reservations: &mut Vec<Self>,
    ) -> Result<Vec<MutexGuard<'_, bool>>> {
        reservations.sort_unstable_by_key(|grant| Arc::as_ptr(&grant.0));
        reservations.dedup_by(|first, second| Arc::ptr_eq(&first.0, &second.0));
        reservations
            .iter()
            .map(|grant| {
                let live = grant.0.live.lock();
                if *live {
                    Ok(live)
                } else {
                    Err(StoreError::Refused(
                        "slot reservation was released before commit".into(),
                    ))
                }
            })
            .collect()
    }
}
