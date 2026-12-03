//! Per-project/worktree, leading-window telemetry batches.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use fleet_core::{ProjectId, WorktreeId};
use tokio::time::Instant;

use crate::sessions::EndedTurn;

const WINDOW: Duration = Duration::from_secs(60);
const MAX_TURNS: usize = 100;

/// Groups turns by their project/worktree pair. Each retained batch has at most
/// 100 turns and is due 60 seconds after its first turn. The number of open
/// batches follows the distinct pairs that produced turns in the last window;
/// no batch is discarded based on an arbitrary pair-count cap.
#[derive(Default)]
pub(super) struct Batcher {
    batches: HashMap<BatchKey, Batch>,
    deadlines: BTreeSet<(Instant, BatchKey)>,
}

impl Batcher {
    /// Adds a supported turn, returning a batch when the per-pair cap or its
    /// leading 60-second deadline closes that batch.
    pub(super) fn push(&mut self, turn: EndedTurn, now: Instant) -> Option<Vec<EndedTurn>> {
        turn.provider?;
        let key = BatchKey {
            project: turn.project,
            worktree: turn.worktree,
        };

        let expired = if self
            .batches
            .get(&key)
            .is_some_and(|batch| batch.deadline <= now)
        {
            self.remove(key).map(|batch| batch.turns)
        } else {
            None
        };

        let at_capacity = {
            let Self { batches, deadlines } = self;
            let batch = match batches.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let deadline = now.checked_add(WINDOW).unwrap_or(now);
                    deadlines.insert((deadline, key));
                    entry.insert(Batch {
                        deadline,
                        turns: Vec::with_capacity(MAX_TURNS),
                    })
                }
            };
            batch.turns.push(turn);
            batch.turns.len() == MAX_TURNS
        };

        if at_capacity {
            return self.remove(key).map(|batch| batch.turns);
        }

        expired
    }

    /// Removes every batch whose original 60-second window has elapsed.
    #[cfg(test)]
    pub(super) fn take_due(&mut self, now: Instant) -> Vec<Vec<EndedTurn>> {
        self.take_due_up_to(now, usize::MAX)
    }

    /// Leaves due batches in place while the outbox preparation queue is full.
    pub(super) fn take_due_up_to(&mut self, now: Instant, limit: usize) -> Vec<Vec<EndedTurn>> {
        let mut due = Vec::new();
        while due.len() < limit {
            let Some((deadline, key)) = self.deadlines.first().copied() else {
                break;
            };
            if deadline > now {
                break;
            }
            self.deadlines.pop_first();
            if let Some(batch) = self.batches.remove(&key) {
                due.push(batch.turns);
            }
        }
        due
    }

    /// Returns the earliest open batch deadline, if any.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(deadline, _)| *deadline)
    }

    /// Closes all open batches, for orderly shutdown draining.
    pub(super) fn drain(&mut self) -> Vec<Vec<EndedTurn>> {
        let mut batches = Vec::with_capacity(self.batches.len());
        while let Some((_, key)) = self.deadlines.pop_first() {
            if let Some(batch) = self.batches.remove(&key) {
                batches.push(batch.turns);
            }
        }
        batches
    }

    fn remove(&mut self, key: BatchKey) -> Option<Batch> {
        let batch = self.batches.remove(&key)?;
        self.deadlines.remove(&(batch.deadline, key));
        Some(batch)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct BatchKey {
    project: Option<ProjectId>,
    worktree: Option<WorktreeId>,
}

struct Batch {
    deadline: Instant,
    turns: Vec<EndedTurn>,
}
