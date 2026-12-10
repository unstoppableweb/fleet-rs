//! The scheduled sends still to come (`pending` and `sending`), for the
//! Scheduled page and the session page's chips. Loaded with
//! `list_scheduled_sends` whenever the view is listed again, and kept current
//! by `scheduled_send_upserted` events: a record that reaches a final state
//! leaves.

use std::collections::HashMap;

use fleet_core::scheduled::ScheduledSend;
use fleet_core::{ScheduledSendId, SessionId};

/// The open scheduled sends.
#[derive(Debug, Default)]
pub struct ScheduledModel {
    by_id: HashMap<ScheduledSendId, ScheduledSend>,
    /// The ids of each session's, soonest due first.
    by_session: HashMap<SessionId, Vec<ScheduledSendId>>,
    /// Whether the daemon serves scheduled sends (an older one does not).
    supported: bool,
    /// Bumped on every change, so a page re-sorts only when something moved.
    version: u64,
    /// Loads asked for and loads answered (or failed). The bridge reads the
    /// list one at a time with one trailing re-read, so answers come in
    /// order, and answer `n` is from a read that started no earlier than
    /// request `n`.
    requested: u64,
    answered: u64,
    /// The events seen while a load was out, latest revision per send, with
    /// `requested` when each was seen. A listing several pages long can
    /// predate them, so each is applied again over every answer until one
    /// arrives from a read that started after it was seen.
    since_load: HashMap<ScheduledSendId, (ScheduledSend, u64)>,
}

impl ScheduledModel {
    /// A load was asked for: events from now on are kept for its answer.
    pub fn begin_load(&mut self) {
        self.requested += 1;
    }

    /// The answer to a load: `None` from a daemon without the feature. The
    /// events its read may predate are applied over it.
    pub fn loaded(&mut self, sends: Option<Vec<ScheduledSend>>) {
        self.by_id.clear();
        self.by_session.clear();
        self.supported = sends.is_some();
        for send in sends.into_iter().flatten() {
            self.merge_open(send);
        }
        self.answer();
        let seen: Vec<_> = self
            .since_load
            .values()
            .map(|(send, _)| send.clone())
            .collect();
        for send in seen {
            self.apply_one(send);
        }
        self.version += 1;
    }

    /// A load failed: what is shown stays, events apply as they come.
    pub fn load_failed(&mut self) {
        self.answer();
    }

    /// Counts an answer and forgets the events seen before its read started:
    /// it reflects them, and so does every later read.
    fn answer(&mut self) {
        self.answered = (self.answered + 1).min(self.requested);
        let answered = self.answered;
        self.since_load
            .retain(|_, (_, seen_at)| *seen_at >= answered);
    }

    /// A `scheduled_send_upserted` event. Whether anything shown changed.
    pub fn apply(&mut self, send: ScheduledSend) -> bool {
        if self.answered < self.requested
            && self
                .since_load
                .get(&send.id)
                .is_none_or(|(old, _)| old.revision <= send.revision)
        {
            self.since_load
                .insert(send.id, (send.clone(), self.requested));
        }
        self.apply_one(send)
    }

    fn apply_one(&mut self, send: ScheduledSend) -> bool {
        let changed = self.merge_open(send);
        self.version += u64::from(changed);
        changed
    }

    fn merge_open(&mut self, send: ScheduledSend) -> bool {
        if let Some(old) = self.by_id.get(&send.id)
            && old.revision > send.revision
        {
            return false;
        }
        self.remove(send.id);
        if !send.state.is_terminal() {
            self.insert(send);
        }
        true
    }

    fn insert(&mut self, send: ScheduledSend) {
        let ids = self.by_session.entry(send.session).or_default();
        ids.push(send.id);
        let id = send.id;
        self.by_id.insert(id, send);
        let by_id = &self.by_id;
        ids.sort_by_key(|id| by_id.get(id).map(|s| (s.due_at, s.id)));
    }

    fn remove(&mut self, id: ScheduledSendId) {
        let Some(old) = self.by_id.remove(&id) else {
            return;
        };
        if let Some(ids) = self.by_session.get_mut(&old.session) {
            ids.retain(|other| *other != id);
            if ids.is_empty() {
                self.by_session.remove(&old.session);
            }
        }
    }

    /// Whether the daemon serves scheduled sends.
    #[must_use]
    pub const fn supported(&self) -> bool {
        self.supported
    }

    /// How many are open.
    #[must_use]
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    /// Whether none is open.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    /// The version the set is at (see the field).
    #[must_use]
    pub const fn version(&self) -> u64 {
        self.version
    }

    /// One open send.
    #[must_use]
    pub fn get(&self, id: ScheduledSendId) -> Option<&ScheduledSend> {
        self.by_id.get(&id)
    }

    /// A session's open sends, soonest due first.
    pub fn of_session(&self, session: SessionId) -> impl Iterator<Item = &ScheduledSend> {
        self.by_session
            .get(&session)
            .into_iter()
            .flatten()
            .filter_map(|id| self.by_id.get(id))
    }

    /// Every open send's id, soonest due first.
    #[must_use]
    pub fn sorted(&self) -> Vec<ScheduledSendId> {
        let mut ids: Vec<_> = self.by_id.values().map(|s| (s.due_at, s.id)).collect();
        ids.sort_unstable();
        ids.into_iter().map(|(_, id)| id).collect()
    }
}
