//! Whether a session and its delegates are at rest (`fleet session wait`).

use fleet_core::SessionId;
use fleet_core::model::{InterruptionCause, Session, SessionState};

use super::Broker;
use crate::sessions::Activity;

impl Broker {
    /// `SessionDetail::rest`. When the clock did not move, no turn started or ended from before
    /// the question until after the look, and only a turn starts a delegate.
    pub(crate) async fn rest(&self, id: SessionId) -> &'static str {
        let sessions = &self.inner.sessions;
        let Ok(Some(stored)) = sessions.get_optional(id).await else {
            return "restart";
        };
        let clock = || sessions.live_row(id).map(|row| row.last_active_at);
        let before = clock();
        let answered = sessions.ask_actor(id).await;
        let word = self.look(&stored);
        match word {
            "person" | "usage_limit" | "at_rest" if !answered => "message",
            "person" | "usage_limit" | "at_rest" if clock() != before => "turn",
            _ => word,
        }
    }

    /// The first word that holds at this moment.
    fn look(&self, stored: &Session) -> &'static str {
        let (id, sessions) = (stored.id, &self.inner.sessions);
        let live = sessions.live_row(id);
        let row = live.as_ref().unwrap_or(stored);
        let stop = row.interrupted.as_ref().map(|stop| stop.cause);
        let limit = stop == Some(InterruptionCause::UsageLimit);
        let restart = self.inner.closing() || sessions.restart_refusal(id).is_some();
        let st = self.inner.state.lock();
        let report = st.notices.get(&id).is_some_and(|batch| {
            // A usage limit keeps the reports.
            batch.delivering || (live.is_some() && !limit && batch.wakes(st.line_may_wake(row)))
        });
        let mail = st.mail.contains_key(&id) && !st.mail_refused.contains(&id);
        let approval = matches!(row.state, SessionState::AwaitingApproval { .. });
        let asks = row.open_questions > 0 || row.pending_plan.is_some();
        let words = [
            (restart, "restart"),
            (approval, "person"),
            (sessions.activity(id) == Activity::Busy, "turn"),
            (!row.background.is_empty(), "background"),
            (sessions.takes_input(id), "message"),
            (st.kids_of(id) > 0, "delegate"),
            (report || (mail && live.is_some()), "report"),
            (st.runs.contains_key(&id), "message"),
            (asks, "person"),
            (limit, "usage_limit"),
        ];
        let word = words.into_iter().find(|(holds, _)| *holds);
        word.map_or("at_rest", |(_, word)| word)
    }
}
