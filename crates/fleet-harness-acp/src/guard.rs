//! Outstanding ACP prompts outlive a turn and its routing registration.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use fleet_core::SessionId;
use fleet_core::model::NativeRef;
use fleet_harness::HarnessEvent;
use parking_lot::Mutex;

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
    exit: tokio::sync::Notify,
    reattachable: AtomicBool,
    prompts: Mutex<Option<HashMap<Arc<str>, HashSet<PromptKey>>>>,
}

impl ProcessPrompts {
    pub(crate) fn new(reattachable: bool) -> Arc<Self> {
        let process = Arc::new(Self {
            id: SessionId::new(),
            exit: tokio::sync::Notify::new(),
            reattachable: AtomicBool::new(false),
            prompts: Mutex::new(Some(HashMap::new())),
        });
        if reattachable {
            process.enable_reattach();
        }
        process
    }

    pub(crate) fn reattachable(&self) -> bool {
        self.reattachable.load(Ordering::Acquire)
    }

    pub(crate) fn enable_reattach(self: &Arc<Self>) {
        if !self.reattachable.swap(true, Ordering::AcqRel) {
            PROCESSES.lock().insert(self.id, Arc::clone(self));
        }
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
            }
        }
    }

    pub(crate) fn exited(&self) {
        self.prompts.lock().take();
        self.exit.notify_waiters();
        PROCESSES.lock().remove(&self.id);
    }

    pub(crate) async fn wait_for_exit(&self) {
        let exited = self.exit.notified();
        if self.prompts.lock().is_some() {
            exited.await;
        }
    }

    pub(crate) fn close_route(&self, session: &str, route: u64) {
        if let Some(prompts) = self.prompts.lock().as_mut()
            && let Some(keys) = prompts.get_mut(session)
        {
            keys.retain(|key| key.route != route);
            if keys.is_empty() {
                prompts.remove(session);
            }
        }
    }

    pub(crate) fn pending(&self, session: &str) -> bool {
        self.prompts
            .lock()
            .as_ref()
            .is_some_and(|prompts| prompts.contains_key(session))
    }

    pub(crate) fn pending_turn(
        &self,
        session: &str,
        route: u64,
        turn: u64,
        original: bool,
    ) -> bool {
        self.prompts
            .lock()
            .as_ref()
            .and_then(|prompts| prompts.get(session))
            .is_some_and(|keys| {
                keys.iter().any(|key| {
                    key.route == route && key.turn == turn && (!original || key.sequence == turn)
                })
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
    pub(crate) fn has_snapshot(resume: Option<&NativeRef>) -> bool {
        resume.is_some_and(|native| native.extra[REATTACH_KEY].is_array())
    }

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

    pub(crate) fn pending_steer(&self, session: &str, include_current: bool) -> bool {
        std::iter::once(&self.current)
            .filter(|_| include_current)
            .chain(&self.previous)
            .any(|process| Self::has_steer(process, session))
    }

    fn has_steer(process: &ProcessPrompts, session: &str) -> bool {
        process
            .prompts
            .lock()
            .as_ref()
            .and_then(|prompts| prompts.get(session))
            .is_some_and(|keys| keys.iter().any(|key| key.sequence != key.turn))
    }

    pub(crate) fn sole_prompt(&self, session: &str, route: u64, turn: u64) -> Option<PromptKey> {
        self.with_sole_prompt(session, route, turn, |prompt| prompt)
    }

    pub(crate) fn with_sole_prompt<T>(
        &self,
        session: &str,
        route: u64,
        turn: u64,
        commit: impl FnOnce(Option<PromptKey>) -> T,
    ) -> T {
        if self.pending_previous(session) {
            return commit(None);
        }
        let prompts = self.current.prompts.lock();
        let sole = prompts
            .as_ref()
            .and_then(|prompts| prompts.get(session))
            .filter(|prompts| prompts.len() == 1)
            .and_then(|prompts| {
                prompts.iter().copied().find(|prompt| {
                    prompt.route == route && prompt.turn == turn && prompt.sequence == turn
                })
            });
        commit(sole)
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
