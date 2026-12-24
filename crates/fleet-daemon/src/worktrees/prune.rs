//! Debounced cleanup of pinned registrations from interrupted creates.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::ProjectId;
use fleet_git::worktree::Registration;
use parking_lot::Mutex;

use crate::kernel::Deps;

/// How long a prune waits to absorb further removals.
const WINDOW: Duration = Duration::from_millis(400);

#[derive(Debug)]
struct Slot {
    mirror: PathBuf,
    pending: Vec<Registration>,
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

    pub(super) fn request(&self, project: ProjectId, mirror: PathBuf, admin: Registration) {
        let arm = {
            let mut slots = self.slots.lock();
            if let Some(slot) = slots.get_mut(&project) {
                slot.pending.push(admin);
                false
            } else {
                slots.insert(
                    project,
                    Slot {
                        mirror,
                        pending: vec![admin],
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
                .map(|slot| (slot.mirror.clone(), std::mem::take(&mut slot.pending)))
        };
        if let Some(mirror) = mirror {
            run(&self.deps, mirror).await;
        }
    }
}

async fn run(deps: &Deps, (mirror, pending): (PathBuf, Vec<Registration>)) {
    let guard = deps.git.lock_repo(&mirror).await;
    for admin in pending {
        if !admin.clear_missing(&guard).await {
            tracing::warn!(mirror = %mirror.display(), "kept interrupted worktree registration");
        }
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
                Some(slot) if !slot.pending.is_empty() => {
                    Some((slot.mirror.clone(), std::mem::take(&mut slot.pending)))
                }
                _ => {
                    slots.remove(&project);
                    None
                }
            }
        };
        let Some(mirror) = mirror else { return };
        run(&deps, mirror).await;
        if deps.shutdown.is_cancelled() {
            slots.lock().remove(&project);
            return;
        }
    }
}
