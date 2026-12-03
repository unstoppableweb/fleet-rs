//! Debounced `git worktree prune`.
//!
//! Removing a checkout leaves a stale admin directory in the mirror that only
//! `git worktree prune` deletes, and prune costs O(worktrees in the mirror)
//! (about 9 s at 1,000). Running it once per removal would make removing N
//! worktrees O(N^2), so removals only *request* a prune: the first request
//! per mirror arms a short timer, every request inside the window rides the
//! same prune, and requests that arrive while it runs trigger exactly one
//! more.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::ProjectId;
use fleet_git::{Priority, worktree};
use parking_lot::Mutex;

use crate::kernel::Deps;

/// How long a prune waits to absorb further removals.
const WINDOW: Duration = Duration::from_millis(400);

#[derive(Debug)]
struct Slot {
    mirror: PathBuf,
    /// A prune is owed.
    dirty: bool,
}

/// Per-mirror prune scheduling. A slot's presence means its timer task runs.
#[derive(Debug)]
pub(super) struct Pruner {
    deps: Deps,
    slots: Arc<Mutex<HashMap<ProjectId, Slot>>>,
}

impl Pruner {
    pub(super) fn new(deps: Deps) -> Self {
        Self {
            deps,
            slots: Arc::default(),
        }
    }

    /// Records that `mirror` has stale admin directories.
    pub(super) fn request(&self, project: ProjectId, mirror: PathBuf) {
        let arm = {
            let mut slots = self.slots.lock();
            if let Some(slot) = slots.get_mut(&project) {
                slot.dirty = true;
                false
            } else {
                slots.insert(
                    project,
                    Slot {
                        mirror,
                        dirty: true,
                    },
                );
                true
            }
        };
        if arm {
            tokio::spawn(timer(self.deps.clone(), Arc::clone(&self.slots), project));
        }
    }

    /// Runs an owed prune now (before a `worktree add`, whose path/branch
    /// checks would otherwise trip over a stale registration).
    pub(super) async fn flush(&self, project: ProjectId) {
        let mirror = {
            let mut slots = self.slots.lock();
            slots
                .get_mut(&project)
                .and_then(|slot| std::mem::take(&mut slot.dirty).then(|| slot.mirror.clone()))
        };
        if let Some(mirror) = mirror {
            run(&self.deps, &mirror, Priority::Interactive).await;
        }
    }
}

async fn run(deps: &Deps, mirror: &std::path::Path, priority: Priority) {
    if let Err(e) = worktree::prune(&deps.git, mirror, priority).await {
        tracing::warn!(mirror = %mirror.display(), error = %e, "git worktree prune failed");
    }
}

async fn timer(deps: Deps, slots: Arc<Mutex<HashMap<ProjectId, Slot>>>, project: ProjectId) {
    loop {
        // On shutdown still do the owed prune once, then stop.
        tokio::select! {
            () = tokio::time::sleep(WINDOW) => {}
            () = deps.shutdown.cancelled() => {}
        }
        let mirror = {
            let mut slots = slots.lock();
            match slots.get_mut(&project) {
                Some(slot) if slot.dirty => {
                    slot.dirty = false;
                    Some(slot.mirror.clone())
                }
                _ => {
                    slots.remove(&project);
                    None
                }
            }
        };
        let Some(mirror) = mirror else { return };
        run(&deps, &mirror, Priority::Background).await;
        if deps.shutdown.is_cancelled() {
            slots.lock().remove(&project);
            return;
        }
    }
}
