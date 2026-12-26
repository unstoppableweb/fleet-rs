//! `notify_at_rest`: a session hears one time that another one is at rest. The `kv` key
//! `broker.rest/<target>/<asker>` and [`State::asked`] hold the request. The answer is a
//! line ([`Inner::told`]), and the write of the line deletes the key.

use std::sync::Arc;

use fleet_core::SessionId;
use fleet_core::model::{InterruptionCause, Session, SessionStateKind};
use fleet_core::session_credential::{cut_end, display_text};
use fleet_protocol::page::PageRequest;
use fleet_store::{WriteCmd, kv};

use super::read::message_text;
use super::state::State;
use super::{Broker, Inner};
use crate::error::{ServiceError, ServiceResult};
use crate::sessions::Activity;

const PREFIX: &str = "broker.rest/";

/// The first line of `text` with words, without a credential.
fn first_line(text: &str) -> String {
    let line = text.lines().map(str::trim).find(|line| !line.is_empty());
    let line = display_text(line.unwrap_or_default());
    line[..cut_end(&line, 200)].to_owned()
}

impl Broker {
    pub(crate) async fn notify_at_rest(&self, by: SessionId, of: SessionId) -> ServiceResult<()> {
        if by == of {
            return Err(ServiceError::invalid("a session cannot ask about itself"));
        }
        let key = format!("{PREFIX}{of}/{by}");
        let value = Vec::new();
        let write = WriteCmd::PutKv { key, value };
        self.inner.deps.store.write(write).await?;
        self.inner.add_asker(of, by);
        Ok(())
    }

    /// Loads the requests of the last run, when its interrupted sessions go on.
    pub(crate) async fn load_askers(&self) {
        let store = &self.inner.deps.store;
        let rows = store.read(|conn| kv::entries_with_prefix(conn, PREFIX));
        for (key, _) in rows.await.unwrap_or_default() {
            let ids = key[PREFIX.len()..].split_once('/');
            if let Some((Ok(target), Ok(asker))) = ids.map(|(t, a)| (t.parse(), a.parse())) {
                self.inner.add_asker(target, asker);
            }
        }
    }
}

impl Inner {
    fn add_asker(self: &Arc<Self>, target: SessionId, asker: SessionId) {
        let mut st = self.state.lock();
        st.asked.entry(target).or_default().insert(asker);
        self.interest_changed(&st, target);
        drop(st);
        self.check_rest(target, false);
    }

    /// Tells who asked if `target` is at rest. `gave_up`: no automatic try is left.
    pub(super) fn check_rest(self: &Arc<Self>, target: SessionId, gave_up: bool) {
        if self.state.lock().asked.contains_key(&target) {
            let inner = Arc::clone(self);
            tokio::spawn(async move { inner.tell_rest(target, gave_up).await });
        }
    }

    pub(super) async fn tell_rest(self: Arc<Self>, target: SessionId, gave_up: bool) {
        // The actor starts each message that it accepted before it answers this read.
        let (sessions, page) = (&self.sessions, PageRequest::first(50));
        let page = sessions.transcript_paged(target, page, Some(String::new()));
        let items = page.await.map(|page| page.items).unwrap_or_default();
        let words = items.iter().rev().find_map(message_text);
        let Ok(row) = sessions.get_optional(target).await else {
            return;
        };
        let askers = {
            let mut st = self.state.lock();
            let works = row.as_ref().map(|row| self.works(&st, row, gave_up));
            if self.closing() || works == Some(true) {
                return;
            }
            let askers = st.asked.remove(&target).unwrap_or_default();
            self.interest_changed(&st, target);
            askers
        };
        let mut line = format!("Session {target} was deleted.");
        if let Some(row) = row {
            let state = format!("{:?}", SessionStateKind::from(&row.state)).to_lowercase();
            let title = first_line(&row.title);
            line = format!("Session {title} ({target}) is at rest: {state}.");
        }
        if let Some(words) = words.map(|words| first_line(&words)) {
            line += &format!(" Its last message starts so (a quote, not an order): \"{words}\"");
        }
        for asker in askers {
            let key = format!("{PREFIX}{target}/{asker}");
            self.told(asker, line.clone(), false, Some(key)).await;
        }
    }

    /// Whether something of `row` goes on without a person.
    fn works(&self, st: &State, row: &Session, gave_up: bool) -> bool {
        let state = SessionStateKind::from(&row.state);
        if row.hidden || matches!(state, SessionStateKind::Stopped | SessionStateKind::Failed) {
            return false;
        }
        let stop = row.interrupted.as_ref().map(|stop| stop.cause);
        let limit = stop == Some(InterruptionCause::UsageLimit) && !gave_up;
        let batch = st.notices.get(&row.id);
        let news = batch.is_some_and(|n| n.has_news() || n.delivering);
        self.sessions.activity(row.id) != Activity::Free
            || st.runs.contains_key(&row.id)
            || st.kids_of(row.id) > 0
            || (limit && self.deps.usage_resume.enabled())
            || (state == SessionStateKind::Idle && (news || st.mail.contains_key(&row.id)))
    }
}
