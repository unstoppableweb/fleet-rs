//! `--notify`: an agent hears one time that another session came to rest. The requests are in
//! the memory only, so a restart of Fleet loses them.

use std::ops::Bound::{self, Excluded, Unbounded};
use std::sync::Arc;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::model::{InterruptionCause, Session, SessionStateKind as Kind};
use fleet_core::session_credential::display_text;

use super::state::Away;
use super::{Broker, Inner};

/// Whether `row` stopped at a usage limit.
fn limited(row: &Session) -> bool {
    let stop = row.interrupted.as_ref();
    stop.is_some_and(|stop| stop.cause == InterruptionCause::UsageLimit)
}

impl Broker {
    /// Opens a request. One timer serves all of them, and it ends with the last one.
    pub(crate) fn notify_at_rest(&self, target: SessionId, asker: SessionId) {
        let inner = Arc::clone(&self.inner);
        let looking = {
            let mut st = inner.state.lock();
            st.asked.insert((target, asker));
            std::mem::replace(&mut st.looking, true)
        };
        inner.repin(asker);
        if !looking {
            tokio::spawn(async move {
                while inner.look_for_rest().await {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            });
        }
    }
}

impl Inner {
    /// Looks one time at each open request. Whether one stays open.
    pub(super) async fn look_for_rest(self: &Arc<Self>) -> bool {
        let mut after: Bound<(SessionId, SessionId)> = Unbounded;
        while !self.closing() {
            let next = {
                let st = self.state.lock();
                st.asked.range((after, Unbounded)).next().copied()
            };
            let Some((target, asker)) = next else { break };
            after = Excluded((target, asker));
            if !self.works(target).await {
                self.tell_rest(target, asker).await;
            }
        }
        let mut st = self.state.lock();
        st.looking = !self.closing() && !st.asked.is_empty();
        st.looking
    }

    /// Whether something of `id` goes on without a person. It asks the memory only.
    pub(super) async fn works(&self, id: SessionId) -> bool {
        let row = self.sessions.live_row(id);
        let live = row.is_some();
        let waits = {
            let st = self.state.lock();
            // At a usage limit the news stays. Also, not each line may start a turn.
            let wakes = row.filter(|row| !limited(row));
            let wakes = wakes.map(|row| st.line_may_wake(&row));
            let news = st.notices.get(&id).is_some_and(|batch| {
                batch.delivering || wakes.is_some_and(|lost| batch.wakes(lost))
            });
            let mail = live && st.mail.contains_key(&id) && !st.mail_refused.contains(&id);
            (news || mail || st.runs.contains_key(&id) || st.kids_of(id) > 0)
                && st.away.get(&id) != Some(&Away::Stopped)
        };
        waits || !self.sessions.at_rest(id).await
    }

    /// Reads the row one time, for the words of the line.
    async fn tell_rest(self: &Arc<Self>, target: SessionId, asker: SessionId) {
        let Ok(row) = self.sessions.get_optional(target).await else {
            return;
        };
        let mut line = format!("Session {target} was deleted.");
        if let Some(row) = row {
            let state = Kind::from(&row.state);
            if let Kind::Starting | Kind::Running | Kind::AwaitingApproval = state {
                return;
            }
            let title = display_text(row.title.lines().next().unwrap_or_default());
            let limit = match (limited(&row), self.sessions.tries_again(target)) {
                (false, _) => ".",
                (true, false) => ", at a usage limit.",
                (true, true) => ", at a usage limit. Fleet tries again by itself.",
            };
            line = format!("Session {title} ({target}) came to rest: {state:?}{limit}");
        }
        let open = self.state.lock().asked.remove(&(target, asker));
        if open && !self.closing() {
            self.told(asker, line, false);
        }
        self.repin(asker);
    }
}
