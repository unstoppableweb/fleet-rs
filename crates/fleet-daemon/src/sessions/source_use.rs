use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use fleet_core::{SessionId, TurnId};
use fleet_store::forks::CommitFence;
use fleet_store::{HistoryMarkerOwner, HistoryWriteFailure};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::error::ServiceError;

use super::checkpoint::Restore;

const RETRY_WINDOW: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy)]
enum Priority {
    Draining,
    Ready { until: Instant, announced: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct UnresolvedWrite {
    pub(super) failure: HistoryWriteFailure,
    pub(super) owner: Option<HistoryMarkerOwner>,
}

#[derive(Debug, Clone, Copy)]
enum Use {
    Validation,
    History,
    Dispatch,
    GuardedDispatch,
    Compaction,
    Repair,
    ThreadCompaction,
}

impl Use {
    fn dispatch(guarded: bool) -> Self {
        if guarded {
            Self::GuardedDispatch
        } else {
            Self::Dispatch
        }
    }
}

#[derive(Debug, Default)]
struct Uses {
    validation: usize,
    history: usize,
    dispatch: usize,
    guarded: usize,
    compacting: usize,
    repairing: usize,
    repair_ready: bool,
    repair_commit: Option<Weak<CommitFence>>,
    unresolved: HashMap<Option<TurnId>, UnresolvedWrite>,
    pending_closures: HashSet<TurnId>,
    pending_exit: Option<Arc<HashSet<TurnId>>>,
    dispatch_restores: HashSet<TurnId>,
    dispatch_blocks: HashMap<TurnId, &'static str>,
    unconfirmed: usize,
    priority: Option<Priority>,
    forks: Vec<Weak<CommitFence>>,
}

impl Uses {
    fn abort_forks(&mut self) {
        self.forks.retain(|fork| {
            if let Some(fork) = fork.upgrade() {
                fork.abort();
                true
            } else {
                false
            }
        });
    }

    fn fork_count(&self) -> usize {
        self.validation + self.history
    }

    fn expire_priority(&mut self) {
        if matches!(self.priority, Some(Priority::Ready { until, .. }) if Instant::now() >= until) {
            self.priority = None;
        }
    }

    fn idle(&self) -> bool {
        self.fork_count() == 0
            && self.dispatch == 0
            && self.guarded == 0
            && self.compacting == 0
            && self.repairing == 0
            && self.priority.is_none()
            && self.unresolved.is_empty()
            && self.pending_closures.is_empty()
            && self.pending_exit.is_none()
            && self.dispatch_restores.is_empty()
            && self.dispatch_blocks.is_empty()
            && self.unconfirmed == 0
    }
}

#[derive(Debug, Default, Clone)]
pub(super) struct SourceUses(Arc<Mutex<HashMap<SessionId, Uses>>>, Arc<Notify>);

impl SourceUses {
    #[cfg(feature = "test-support")]
    pub(super) fn compacting(&self, id: SessionId) -> bool {
        self.0
            .lock()
            .get(&id)
            .is_some_and(|uses| uses.compacting != 0)
    }

    pub(super) fn settled(&self, id: SessionId) -> Result<(), ServiceError> {
        if let Some(uses) = self.0.lock().get(&id) {
            Self::check_settled(id, uses)?;
        }
        Ok(())
    }

    pub(super) fn check_priority(&self, id: SessionId) -> Result<(), ServiceError> {
        let mut sessions = self.0.lock();
        if let Some(uses) = sessions.get_mut(&id) {
            uses.expire_priority();
            if let Some(priority) = uses.priority {
                return Err(priority_conflict(id, priority));
            }
            if uses.idle() {
                sessions.remove(&id);
            }
        }
        Ok(())
    }

    fn check_settled(id: SessionId, uses: &Uses) -> Result<(), ServiceError> {
        if uses.compacting != 0 {
            return Err(ServiceError::conflict(format!(
                "session {id} is compacting; fork it once the compaction ends"
            )));
        }
        if uses.dispatch + uses.guarded + uses.repairing != 0
            || !uses.unresolved.is_empty()
            || !uses.pending_closures.is_empty()
            || uses.pending_exit.is_some()
            || !uses.dispatch_restores.is_empty()
            || !uses.dispatch_blocks.is_empty()
        {
            return Err(ServiceError::conflict(format!(
                "a turn is running or session {id} has unsettled history; fork it once its history is settled"
            )));
        }
        Ok(())
    }

    pub(super) fn fork(&self, id: SessionId) -> Result<SourceHold, ServiceError> {
        let mut sessions = self.0.lock();
        let uses = sessions.entry(id).or_default();
        uses.expire_priority();
        if let Some(priority) = uses.priority {
            return Err(priority_conflict(id, priority));
        }
        Self::check_settled(id, uses)?;
        uses.validation += 1;
        Ok(self.hold(id, Use::Validation))
    }

    pub(super) fn capture(
        &self,
        validation: &SourceHold,
        fence: &Arc<CommitFence>,
    ) -> Result<SourceHold, ServiceError> {
        let id = validation.id;
        let mut sessions = self.0.lock();
        let uses = sessions
            .get_mut(&id)
            .ok_or_else(|| ServiceError::internal("missing fork validation hold"))?;
        Self::check_settled(id, uses)?;
        uses.history += 1;
        uses.forks.retain(|fork| fork.strong_count() != 0);
        uses.forks.push(Arc::downgrade(fence));
        Ok(self.hold(id, Use::History))
    }

    pub(super) async fn invalidate(&self, id: SessionId) -> SourceHold {
        self.reserve_close(id, false).await
    }

    pub(super) async fn reserve_close(&self, id: SessionId, defer_forks: bool) -> SourceHold {
        loop {
            let changed = self.1.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut sessions = self.0.lock();
                let uses = sessions.entry(id).or_default();
                if !uses.repair_ready {
                    uses.dispatch += 1;
                    if !defer_forks {
                        uses.abort_forks();
                    }
                    return self.hold(id, Use::Dispatch);
                }
            }
            changed.await;
        }
    }

    pub(super) fn compact(&self, id: SessionId) -> Result<SourceHold, ServiceError> {
        self.acquire(id, Use::Compaction, false)
    }

    pub(super) async fn repair(&self, id: SessionId) -> Result<SourceHold, ServiceError> {
        let hold = {
            let mut sessions = self.0.lock();
            let uses = sessions.entry(id).or_default();
            if uses.repairing != 0 {
                return Err(ServiceError::conflict("dispatch repair is in progress"));
            }
            uses.repairing = 1;
            self.hold(id, Use::Repair)
        };
        loop {
            let changed = self.1.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut sessions = self.0.lock();
                let uses = sessions.entry(id).or_default();
                if uses.fork_count() + uses.dispatch + uses.guarded + uses.compacting == 0 {
                    uses.repair_ready = true;
                    return Ok(hold);
                }
            }
            changed.await;
        }
    }

    pub(super) fn repair_pending(&self, id: SessionId) -> HashSet<TurnId> {
        self.0.lock().get(&id).map_or_else(HashSet::new, |uses| {
            uses.dispatch_restores
                .iter()
                .copied()
                .chain(uses.unresolved.keys().copied().flatten())
                .chain(uses.pending_closures.iter().copied())
                .chain(
                    uses.pending_exit
                        .iter()
                        .flat_map(|turns| turns.iter().copied()),
                )
                .collect()
        })
    }

    pub(super) fn repair_turn_pending(&self, id: SessionId, turn: TurnId) -> bool {
        self.0.lock().get(&id).is_some_and(|uses| {
            uses.dispatch_restores.contains(&turn)
                || uses.unresolved.contains_key(&Some(turn))
                || uses.pending_closures.contains(&turn)
                || uses
                    .pending_exit
                    .as_ref()
                    .is_some_and(|turns| turns.contains(&turn))
        })
    }

    pub(super) fn keep_closure(&self, id: SessionId, turn: TurnId) -> bool {
        self.0
            .lock()
            .entry(id)
            .or_default()
            .pending_closures
            .insert(turn)
    }

    pub(super) fn keep_exit(&self, id: SessionId, turns: Arc<HashSet<TurnId>>) {
        self.0.lock().entry(id).or_default().pending_exit = Some(turns);
    }

    pub(super) fn clear_exit(&self, id: SessionId) {
        let mut sessions = self.0.lock();
        if let Some(uses) = sessions.get_mut(&id) {
            uses.pending_exit = None;
            if uses.idle() {
                sessions.remove(&id);
            }
        }
    }

    pub(super) fn clear_closure(&self, id: SessionId, turn: TurnId) {
        let mut sessions = self.0.lock();
        if let Some(uses) = sessions.get_mut(&id) {
            uses.pending_closures.remove(&turn);
            if uses.idle() {
                sessions.remove(&id);
            }
        }
    }

    pub(super) fn admit_thread_compaction(
        &self,
        id: SessionId,
    ) -> Result<SourceHold, ServiceError> {
        self.acquire(id, Use::ThreadCompaction, false)
    }

    pub(super) fn enqueue_thread_compaction(
        &self,
        id: SessionId,
        enqueue: impl FnOnce() -> Result<(), fleet_harness::HarnessError>,
    ) -> Result<(), fleet_harness::HarnessError> {
        let mut sessions = self.0.lock();
        if let Some(uses) = sessions.get_mut(&id) {
            uses.expire_priority();
            if uses.priority.is_some()
                || uses.fork_count() != 0
                || Self::check_settled(id, uses).is_err()
            {
                return Err(fleet_harness::HarnessError::Busy);
            }
        }
        enqueue()
    }

    pub(super) fn check_model(&self, id: SessionId) -> Result<SourceHold, ServiceError> {
        self.acquire(id, Use::GuardedDispatch, false)
    }

    pub(super) fn dispatch(
        &self,
        id: SessionId,
        guarded: bool,
        person: bool,
    ) -> Result<SourceHold, ServiceError> {
        self.acquire(id, Use::dispatch(guarded), person)
    }

    pub(super) fn claim_person_retry(
        &self,
        id: SessionId,
        guarded: bool,
    ) -> Result<Option<SourceHold>, ServiceError> {
        let mut sessions = self.0.lock();
        let Some(uses) = sessions.get_mut(&id) else {
            return Ok(None);
        };
        if uses.repairing != 0 {
            return Err(ServiceError::conflict("dispatch repair is in progress").not_sent());
        }
        if uses.pending_exit.is_some() {
            return Err(super::checkpoint::blocked(
                "checkpoint exit proof is pending: the daemon retries it every second and logs the session",
            ));
        }
        uses.expire_priority();
        match uses.priority {
            Some(Priority::Ready { .. }) => {
                let kind = Use::dispatch(guarded);
                uses.priority = None;
                *uses.count_mut(kind) += 1;
                Ok(Some(self.hold(id, kind)))
            }
            Some(priority) => Err(priority_conflict(id, priority)),
            None => Ok(None),
        }
    }

    fn acquire(&self, id: SessionId, kind: Use, person: bool) -> Result<SourceHold, ServiceError> {
        let mut sessions = self.0.lock();
        let uses = sessions.entry(id).or_default();
        if uses.repairing != 0 {
            return Err(ServiceError::conflict("dispatch repair is in progress").not_sent());
        }
        if uses.pending_exit.is_some() {
            return Err(super::checkpoint::blocked(
                "checkpoint exit proof is pending: the daemon retries it every second and logs the session",
            ));
        }
        uses.expire_priority();
        if let Some(priority) = uses.priority
            && !(person && matches!(priority, Priority::Ready { .. }))
        {
            return Err(priority_conflict(id, priority));
        }
        if uses.history != 0 || (person || !matches!(kind, Use::Dispatch)) && uses.validation != 0 {
            if person {
                uses.priority = Some(Priority::Draining);
                return Err(priority_conflict(id, Priority::Draining));
            }
            return Err(ServiceError::conflict(format!(
                "a fork of session {id} is starting; retry once the fork is open"
            ))
            .not_sent());
        }
        if matches!(kind, Use::ThreadCompaction) {
            Self::check_settled(id, uses)?;
        }
        uses.priority = None;
        *uses.count_mut(kind) += 1;
        Ok(self.hold(id, kind))
    }

    pub(super) fn unresolved(
        &self,
        id: SessionId,
        turn: Option<TurnId>,
        failure: HistoryWriteFailure,
        owner: Option<HistoryMarkerOwner>,
    ) -> UnresolvedWrite {
        *self
            .0
            .lock()
            .entry(id)
            .or_default()
            .unresolved
            .entry(turn)
            .and_modify(|prior| {
                prior.failure = prior.failure.min(failure);
                prior.owner = prior.owner.or(owner);
            })
            .or_insert(UnresolvedWrite { failure, owner })
    }

    pub(super) fn unresolved_writes(
        &self,
        id: SessionId,
    ) -> Vec<(Option<TurnId>, UnresolvedWrite)> {
        self.0
            .lock()
            .get(&id)
            .into_iter()
            .flat_map(|uses| &uses.unresolved)
            .map(|(&turn, &write)| (turn, write))
            .collect()
    }

    pub(super) fn has_unresolved_write(&self, id: SessionId, turn: TurnId) -> bool {
        self.0
            .lock()
            .get(&id)
            .is_some_and(|uses| uses.unresolved.contains_key(&Some(turn)))
    }

    pub(super) fn exit_pending(&self, id: SessionId) -> bool {
        self.0
            .lock()
            .get(&id)
            .is_some_and(|uses| uses.pending_exit.is_some())
    }

    pub(super) fn history_uncertain(&self, id: SessionId) -> bool {
        self.0.lock().get(&id).is_some_and(|uses| {
            !uses.unresolved.is_empty()
                || !uses.dispatch_restores.is_empty()
                || !uses.pending_closures.is_empty()
                || uses.pending_exit.is_some()
        })
    }

    pub(super) fn clear_unresolved(
        &self,
        id: SessionId,
        turn: Option<TurnId>,
        failure: HistoryWriteFailure,
    ) {
        self.clear_unresolved_write(
            id,
            turn,
            UnresolvedWrite {
                failure,
                owner: None,
            },
        );
    }

    pub(super) fn clear_unresolved_write(
        &self,
        id: SessionId,
        turn: Option<TurnId>,
        write: UnresolvedWrite,
    ) {
        let mut sessions = self.0.lock();
        if let Some(uses) = sessions.get_mut(&id)
            && uses.unresolved.get(&turn) == Some(&write)
        {
            uses.unresolved.remove(&turn);
            if uses.idle() {
                sessions.remove(&id);
            }
        }
    }

    pub(super) fn set_dispatch_restore(&self, id: SessionId, restore: Restore) {
        self.0
            .lock()
            .entry(id)
            .or_default()
            .dispatch_restores
            .insert(restore.turn);
    }

    pub(super) fn dispatch_restores(&self, id: SessionId) -> Vec<Restore> {
        self.0
            .lock()
            .get(&id)
            .into_iter()
            .flat_map(|uses| &uses.dispatch_restores)
            .map(|&turn| Restore { turn })
            .collect()
    }

    pub(super) fn has_dispatch_restore(&self, id: SessionId, turn: TurnId) -> bool {
        self.0
            .lock()
            .get(&id)
            .is_some_and(|uses| uses.dispatch_restores.contains(&turn))
    }

    pub(super) fn clear_dispatch_restore(&self, id: SessionId, restore: Restore) {
        let mut sessions = self.0.lock();
        if let Some(uses) = sessions.get_mut(&id) {
            uses.dispatch_restores.remove(&restore.turn);
            if uses.idle() {
                sessions.remove(&id);
            }
        }
    }

    pub(super) fn dispatch_blocks(&self, id: SessionId) -> Vec<(TurnId, &'static str)> {
        self.0
            .lock()
            .get(&id)
            .into_iter()
            .flat_map(|uses| &uses.dispatch_blocks)
            .map(|(&turn, &reason)| (turn, reason))
            .collect()
    }

    pub(super) fn set_dispatch_block(&self, id: SessionId, turn: TurnId, reason: &'static str) {
        self.0
            .lock()
            .entry(id)
            .or_default()
            .dispatch_blocks
            .insert(turn, reason);
    }

    pub(super) fn clear_dispatch_block(&self, id: SessionId, turn: TurnId) {
        let mut sessions = self.0.lock();
        if let Some(uses) = sessions.get_mut(&id) {
            uses.dispatch_blocks.remove(&turn);
            if uses.idle() {
                sessions.remove(&id);
            }
        }
    }

    pub(super) fn fork_unconfirmed(&self, id: SessionId) -> bool {
        self.0
            .lock()
            .get(&id)
            .is_some_and(|uses| uses.unconfirmed > 0)
    }

    pub(super) fn set_fork_unconfirmed(&self, id: SessionId, pending: bool) {
        let mut sessions = self.0.lock();
        let uses = sessions.entry(id).or_default();
        if pending {
            uses.unconfirmed += 1;
        } else {
            uses.unconfirmed -= 1;
        }
        if uses.idle() {
            sessions.remove(&id);
        }
    }

    pub(super) fn take_ready_notice(&self, id: SessionId) -> bool {
        let mut sessions = self.0.lock();
        let Some(uses) = sessions.get_mut(&id) else {
            return false;
        };
        uses.expire_priority();
        if let Some(Priority::Ready { announced, .. }) = &mut uses.priority {
            !std::mem::replace(announced, true)
        } else {
            false
        }
    }

    fn hold(&self, id: SessionId, kind: Use) -> SourceHold {
        SourceHold {
            uses: self.clone(),
            id,
            kind,
        }
    }
}

impl Uses {
    fn count_mut(&mut self, kind: Use) -> &mut usize {
        match kind {
            Use::Validation => &mut self.validation,
            Use::History => &mut self.history,
            Use::Dispatch => &mut self.dispatch,
            Use::GuardedDispatch => &mut self.guarded,
            Use::Repair => &mut self.repairing,
            Use::Compaction | Use::ThreadCompaction => &mut self.compacting,
        }
    }
}

fn priority_conflict(id: SessionId, priority: Priority) -> ServiceError {
    let delay = match priority {
        Priority::Draining => 1_000,
        Priority::Ready { until, .. } => {
            u64::try_from(until.saturating_duration_since(Instant::now()).as_millis())
                .unwrap_or(5_000)
                .max(1)
        }
    };
    let mut error =
        ServiceError::conflict(format!("session {id} is reserved for person")).not_sent();
    error.retry_after_ms = Some(delay);
    error.holder = Some(fleet_protocol::error::RetryHolder::Person);
    error
}

#[derive(Debug)]
pub(super) struct SourceHold {
    uses: SourceUses,
    id: SessionId,
    kind: Use,
}

impl SourceHold {
    pub(super) fn abort_forks(&self) {
        if let Some(uses) = self.uses.0.lock().get_mut(&self.id) {
            uses.abort_forks();
        }
    }

    pub(super) fn arm_repair_commit(&self, fence: &Arc<CommitFence>) -> bool {
        let mut sessions = self.uses.0.lock();
        let Some(uses) = sessions.get_mut(&self.id) else {
            return false;
        };
        if !uses.repair_ready {
            return false;
        }
        uses.repair_commit = Some(Arc::downgrade(fence));
        true
    }

    pub(super) fn retain(&self) -> Self {
        let mut sessions = self.uses.0.lock();
        let uses = sessions.entry(self.id).or_default();
        *uses.count_mut(self.kind) += 1;
        self.uses.hold(self.id, self.kind)
    }
}

impl Drop for SourceHold {
    fn drop(&mut self) {
        let mut sessions = self.uses.0.lock();
        let Some(uses) = sessions.get_mut(&self.id) else {
            return;
        };
        *uses.count_mut(self.kind) -= 1;
        if matches!(self.kind, Use::Repair) && uses.repairing == 0 {
            uses.repair_ready = false;
            if let Some(fence) = uses.repair_commit.take().and_then(|fence| fence.upgrade()) {
                fence.abort();
            }
        }
        uses.expire_priority();
        if uses.fork_count() == 0 && matches!(uses.priority, Some(Priority::Draining)) {
            uses.priority = Some(Priority::Ready {
                until: Instant::now() + RETRY_WINDOW,
                announced: false,
            });
        }
        if uses.idle() {
            sessions.remove(&self.id);
        }
        drop(sessions);
        self.uses.1.notify_waiters();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test setup and assertions")]
mod tests {
    use super::*;

    #[tokio::test]
    async fn repair_drains_admitted_dispatch_and_invalidation_then_excludes_both() {
        let gate = SourceUses::default();
        let source = SessionId::new();
        let dispatch = gate.dispatch(source, false, false).unwrap();
        let invalidation = gate.invalidate(source).await;
        let repair = gate.repair(source);
        tokio::pin!(repair);
        assert!(futures::poll!(&mut repair).is_pending());
        assert!(gate.dispatch(source, false, false).is_err());
        drop(dispatch);
        assert!(futures::poll!(&mut repair).is_pending());
        drop(invalidation);
        let repair = repair.await.unwrap();
        let next = gate.invalidate(source);
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        assert!(gate.repair(source).await.is_err());
        drop(repair);
        next.await;
    }

    #[tokio::test(start_paused = true)]
    async fn codex_compaction_respects_history_writers_and_person_priority() {
        let gate = SourceUses::default();
        let source = SessionId::new();
        let write = gate.dispatch(source, false, false).unwrap();
        assert!(gate.admit_thread_compaction(source).is_err());
        assert!(gate.enqueue_thread_compaction(source, || Ok(())).is_err());
        drop(write);

        let validation = gate.fork(source).unwrap();
        let fence = Arc::new(CommitFence::new(Instant::now() + Duration::from_secs(120)));
        let history = gate.capture(&validation, &fence).unwrap();
        let priority = gate.dispatch(source, false, true).unwrap_err();
        assert!(priority.holder.is_some());
        drop((validation, history));
        assert_eq!(
            gate.admit_thread_compaction(source).unwrap_err().holder,
            priority.holder
        );
        assert!(gate.enqueue_thread_compaction(source, || Ok(())).is_err());
        let person = gate.claim_person_retry(source, false).unwrap().unwrap();
        assert!(gate.enqueue_thread_compaction(source, || Ok(())).is_err());
        drop(person);
        assert!(gate.enqueue_thread_compaction(source, || Ok(())).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn codex_compaction_and_fork_require_dispatch_checkpoint_settlement() {
        let gate = SourceUses::default();
        let source = SessionId::new();
        let assert_blocked = || {
            assert!(gate.fork(source).is_err());
            assert!(gate.admit_thread_compaction(source).is_err());
            assert!(matches!(
                gate.enqueue_thread_compaction(source, || panic!("checkpoint blocks enqueue")),
                Err(fleet_harness::HarnessError::Busy)
            ));
        };

        let restore = Restore {
            turn: fleet_core::TurnId::new(),
        };
        let validation = gate.fork(source).unwrap();
        let fence = Arc::new(CommitFence::new(Instant::now() + Duration::from_secs(120)));
        gate.set_dispatch_restore(source, restore);
        assert!(gate.capture(&validation, &fence).is_err());
        drop(validation);
        assert_blocked();
        gate.clear_dispatch_restore(source, restore);

        drop(gate.admit_thread_compaction(source).unwrap());
        gate.set_dispatch_block(source, restore.turn, "native turn closure not confirmed");
        gate.clear_dispatch_block(source, TurnId::new());
        assert_blocked();
        gate.clear_dispatch_block(source, restore.turn);
        assert!(gate.enqueue_thread_compaction(source, || Ok(())).is_ok());
        assert!(gate.fork(source).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn fork_priority_waits_for_every_holder_and_expires() {
        let gate = SourceUses::default();
        let source = SessionId::new();
        let validation = gate.fork(source).unwrap();
        let other_validation = gate.fork(source).unwrap();
        let fence = Arc::new(CommitFence::new(Instant::now() + Duration::from_secs(120)));
        let history = gate.capture(&validation, &fence).unwrap();
        let person = gate.dispatch(source, true, true).unwrap_err();
        assert_eq!(person.retry_after_ms, Some(1_000));
        assert_eq!(gate.fork(source).unwrap_err().holder, person.holder);
        drop((validation, history));
        assert_eq!(
            gate.dispatch(source, false, true)
                .unwrap_err()
                .retry_after_ms,
            Some(1_000)
        );
        drop(other_validation);
        assert_eq!(
            gate.compact(source).unwrap_err().retry_after_ms,
            Some(5_000)
        );
        assert_eq!(
            gate.dispatch(source, false, false).unwrap_err().holder,
            person.holder
        );
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(gate.fork(source).is_ok());
    }
}
