//! Outstanding ACP prompts outlive a turn and its routing registration.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use fleet_core::SessionId;
use fleet_core::model::NativeRef;
use fleet_harness::HarnessEvent;
use parking_lot::Mutex;
use tokio::time::{Instant, error::Elapsed, timeout_at};

const REATTACH_KEY: &str = "acp_compaction_unsettled";

static PROCESSES: LazyLock<Mutex<HashMap<SessionId, Arc<ProcessPrompts>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PromptKey {
    pub(crate) route: u64,
    pub(crate) turn: u64,
    pub(crate) sequence: u64,
}

pub(crate) struct ProcessPrompts {
    id: SessionId,
    reattachable: bool,
    changed: tokio::sync::Notify,
    prompts: Mutex<Option<HashMap<Arc<str>, HashSet<PromptKey>>>>,
}

impl ProcessPrompts {
    pub(crate) fn new(reattachable: bool) -> Arc<Self> {
        let process = Arc::new(Self {
            id: SessionId::new(),
            reattachable,
            changed: tokio::sync::Notify::new(),
            prompts: Mutex::new(Some(HashMap::new())),
        });
        if reattachable {
            PROCESSES.lock().insert(process.id, Arc::clone(&process));
        }
        process
    }

    pub(crate) fn reattachable(&self) -> bool {
        self.reattachable
    }

    pub(crate) fn sent(&self, session: &Arc<str>, key: PromptKey) {
        if let Some(prompts) = self.prompts.lock().as_mut() {
            prompts.entry(Arc::clone(session)).or_default().insert(key);
        }
    }

    pub(crate) fn settled(&self, session: &str, key: PromptKey) {
        let mut prompts = self.prompts.lock();
        if let Some(prompts) = prompts.as_mut()
            && let Some(keys) = prompts.get_mut(session)
        {
            keys.remove(&key);
            if keys.is_empty() {
                prompts.remove(session);
                self.changed.notify_waiters();
            }
        }
    }

    pub(crate) fn exited(&self) {
        self.prompts.lock().take();
        self.changed.notify_waiters();
        PROCESSES.lock().remove(&self.id);
    }

    pub(crate) fn pending(&self, session: &str) -> bool {
        self.prompts
            .lock()
            .as_ref()
            .is_some_and(|prompts| prompts.contains_key(session))
    }

    pub(crate) fn pending_turn(&self, session: &str, route: u64, turn: u64) -> bool {
        self.prompts
            .lock()
            .as_ref()
            .and_then(|prompts| prompts.get(session))
            .is_some_and(|keys| {
                keys.iter()
                    .any(|key| key.route == route && key.turn == turn)
            })
    }

    pub(crate) fn exit_event(&self, close_confirmed: bool, error: Option<String>) -> HarnessEvent {
        if close_confirmed || self.prompts.lock().is_none() {
            HarnessEvent::Exited { error }
        } else {
            HarnessEvent::UnconfirmedExit { error }
        }
    }
}

/// Evidence from a prompt response. Consuming or discarding the queued reply
/// settles only this prompt, even if its actor already detached.
pub(crate) struct PromptSettlement {
    pub(crate) process: Arc<ProcessPrompts>,
    pub(crate) session: Arc<str>,
    pub(crate) key: PromptKey,
}

impl Drop for PromptSettlement {
    fn drop(&mut self) {
        self.process.settled(&self.session, self.key);
    }
}

pub(crate) struct PromptGuard {
    pub(crate) current: Arc<ProcessPrompts>,
    previous: Vec<Arc<ProcessPrompts>>,
}

impl PromptGuard {
    pub(crate) fn new(current: &Arc<ProcessPrompts>, resume: Option<&NativeRef>) -> Self {
        let ids: Vec<SessionId> = resume
            .and_then(|native| serde_json::from_value(native.extra[REATTACH_KEY].clone()).ok())
            .unwrap_or_default();
        let processes = PROCESSES.lock();
        Self {
            current: Arc::clone(current),
            previous: ids
                .into_iter()
                .filter(|id| *id != current.id)
                .filter_map(|id| processes.get(&id).cloned())
                .collect(),
        }
    }

    fn pending_previous(&self, session: &str) -> bool {
        self.previous.iter().any(|process| process.pending(session))
    }

    pub(crate) fn pending(&self, session: &str) -> bool {
        self.current.pending(session) || self.pending_previous(session)
    }

    pub(crate) async fn wait_idle(&self, session: &str, deadline: Instant) -> Result<(), Elapsed> {
        for process in self.previous.iter().chain(std::iter::once(&self.current)) {
            loop {
                let changed = process.changed.notified();
                if !process.pending(session) {
                    break;
                }
                timeout_at(deadline, changed).await?;
            }
        }
        Ok(())
    }

    pub(crate) fn sole_prompt(&self, session: &str, route: u64, turn: u64) -> Option<PromptKey> {
        self.with_prompt(session, route, turn, false, |prompt, _| prompt)
    }

    pub(crate) fn with_prompt<T>(
        &self,
        session: &str,
        route: u64,
        turn: u64,
        same_turn: bool,
        commit: impl FnOnce(Option<PromptKey>, Option<&HashSet<PromptKey>>) -> T,
    ) -> T {
        if self.pending_previous(session) {
            return commit(None, None);
        }
        let prompts = self.current.prompts.lock();
        let outstanding = prompts.as_ref().and_then(|prompts| prompts.get(session));
        let sole = outstanding.and_then(|prompts| {
            let first = *prompts.iter().next()?;
            if !prompts
                .iter()
                .all(|key| key.route == route && key.turn == turn)
            {
                None
            } else if same_turn {
                Some(PromptKey {
                    route,
                    turn,
                    sequence: turn,
                })
            } else {
                (prompts.len() == 1).then_some(first)
            }
        });
        commit(sole, outstanding)
    }

    pub(crate) fn snapshot(&self, session: &str, native: &mut NativeRef) {
        let ids: Vec<_> = std::iter::once(&self.current)
            .chain(&self.previous)
            .filter(|process| process.pending(session))
            .map(|process| process.id)
            .collect();
        if !ids.is_empty()
            && let Some(extra) = native.extra.as_object_mut()
        {
            extra.insert(REATTACH_KEY.to_owned(), serde_json::json!(ids));
        }
    }
}
