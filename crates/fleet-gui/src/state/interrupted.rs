//! `AppState`'s side of the Interrupted Sessions page: opening it, ticking
//! rows, resuming and dismissing, and the Settings choice of what the daemon
//! does with interrupted sessions at its next start. The page is
//! `views/interrupted.rs`; the set is [`Interrupted`](crate::model::Interrupted).

use fleet_core::SessionId;
use fleet_core::model::{InterruptionCause, OnRestart};
use gpui::Context;

use super::AppState;
use crate::bridge::Command;
use crate::model::InterruptedFilter;

impl AppState {
    /// Whether the sidebar shows the Interrupted Sessions row: the daemon
    /// leaves interrupted sessions for the person (manual mode), or a usage
    /// limit interrupted at least one member.
    #[must_use]
    pub fn shows_interrupted(&self) -> bool {
        let interrupted = self.model.interrupted();
        (self.settings.on_restart.is_manual() && !interrupted.is_empty())
            || interrupted.has_usage_limited()
    }

    /// Whether the Interrupted Sessions page is showing in the detail pane.
    #[must_use]
    pub fn interrupted_page_open(&self) -> bool {
        self.interrupted_page == Some(self.model.selection_epoch())
    }

    /// Shows the Interrupted Sessions page over the detail pane, until the
    /// user selects anything in the tree.
    pub fn open_interrupted_page(&mut self, cx: &mut Context<'_, Self>) {
        self.interrupted_page = Some(self.model.selection_epoch());
        self.scheduled_page = None;
        self.plugins_page = None;
        self.settings_page = None;
        self.action_error = None;
        self.interrupted_queued = None;
        cx.notify();
    }

    /// Chooses which interruption causes the page shows and clears the old
    /// selection so hidden rows cannot be acted on.
    pub(crate) fn set_interrupted_filter(
        &mut self,
        filter: InterruptedFilter,
        cx: &mut Context<'_, Self>,
    ) {
        if self.interrupted_filter == filter {
            return;
        }
        self.interrupted_filter = filter;
        self.model.interrupted_mut().set_filter(filter);
        self.model.interrupted_mut().clear_picks();
        self.action_error = None;
        self.interrupted_queued = None;
        cx.notify();
    }

    /// Ticks or unticks a row of the page.
    pub fn toggle_interrupted(&mut self, id: SessionId, cx: &mut Context<'_, Self>) {
        self.model
            .interrupted_mut()
            .toggle_for(id, self.interrupted_filter);
        cx.notify();
    }

    /// Resumes every session in the current filter (`all`), or the ticked
    /// visible rows. With nothing ticked, the selection action sends nothing:
    /// an empty selection never means "all".
    pub fn resume_interrupted(&mut self, all: bool, cx: &mut Context<'_, Self>) {
        let filter = self.interrupted_filter;
        // Only a daemon with the feature honours `cause`; an older one has no
        // usage-limit records, so explicit ids without a cause are exact there.
        let by_cause = matches!(
            &self.conn,
            crate::bridge::ConnState::Connected(summary) if summary.usage_limited
        );
        let requests: Vec<(Option<Vec<SessionId>>, Option<InterruptionCause>)> = if !all {
            let Some(picked) = self.model.interrupted().picked_for(filter) else {
                return;
            };
            self.picked_tree_by_cause(picked, filter, by_cause)
        } else if filter == InterruptedFilter::All {
            vec![(None, None)]
        } else if by_cause {
            // `all` + cause selects rows by their own record, so the daemon
            // leaves out delegates of another cause under a matching root.
            let causes: &[InterruptionCause] = match filter {
                InterruptedFilter::UsageLimit => &[InterruptionCause::UsageLimit],
                _ => &[InterruptionCause::Shutdown, InterruptionCause::Crash],
            };
            let interrupted = self.model.interrupted();
            causes
                .iter()
                .filter(|&&cause| interrupted.has_cause(cause))
                .map(|&cause| (None, Some(cause)))
                .collect()
        } else {
            let sessions: Vec<_> = self.model.interrupted().rows_for(filter).collect();
            if sessions.is_empty() {
                return;
            }
            vec![(Some(sessions), None)]
        };
        self.action_error = None;
        self.interrupted_queued = None;
        for (sessions, cause) in requests {
            self.send_command(Command::ResumeInterrupted { sessions, cause }, cx);
        }
        cx.notify();
    }

    /// Clears the interrupted record of the ticked rows.
    pub fn dismiss_interrupted(&mut self, cx: &mut Context<'_, Self>) {
        let filter = self.interrupted_filter;
        let Some(picked) = self.model.interrupted().picked_for(filter) else {
            return;
        };
        let by_cause = matches!(
            &self.conn,
            crate::bridge::ConnState::Connected(summary) if summary.usage_limited
        );
        let requests = self.picked_by_cause(picked, filter, by_cause);
        self.action_error = None;
        self.interrupted_queued = None;
        for (sessions, cause) in requests {
            self.send_command(Command::DismissInterrupted { sessions, cause }, cx);
        }
        cx.notify();
    }

    /// Requests for exactly the ticked rows, grouped by each row's own cause
    /// when a cause filter is active and the daemon honours `cause`.
    fn picked_by_cause(
        &self,
        picked: Vec<SessionId>,
        filter: InterruptedFilter,
        by_cause: bool,
    ) -> Vec<(Option<Vec<SessionId>>, Option<InterruptionCause>)> {
        if filter == InterruptedFilter::All || !by_cause {
            return vec![(Some(picked), None)];
        }
        let interrupted = self.model.interrupted();
        let mut groups: Vec<(InterruptionCause, Vec<SessionId>)> = Vec::new();
        for id in picked {
            let Some(cause) = interrupted.cause_of(id) else {
                continue;
            };
            match groups
                .iter_mut()
                .find(|(group_cause, _)| *group_cause == cause)
            {
                Some((_, ids)) => ids.push(id),
                None => groups.push((cause, vec![id])),
            }
        }
        groups
            .into_iter()
            .map(|(cause, ids)| (Some(ids), Some(cause)))
            .collect()
    }

    /// Requests for picked rows when resuming: a picked root brings back its
    /// matching interrupted delegates with it.
    fn picked_tree_by_cause(
        &self,
        picked: Vec<SessionId>,
        filter: InterruptedFilter,
        by_cause: bool,
    ) -> Vec<(Option<Vec<SessionId>>, Option<InterruptionCause>)> {
        if filter == InterruptedFilter::All || !by_cause {
            return vec![(Some(picked), None)];
        }
        let interrupted = self.model.interrupted();
        let mut groups: Vec<(InterruptionCause, Vec<SessionId>)> = Vec::new();
        for id in picked {
            let Some(cause) = interrupted.cause_of(id) else {
                continue;
            };
            for (member, cause) in
                std::iter::once((id, cause)).chain(interrupted.delegates_for(id, filter))
            {
                match groups
                    .iter_mut()
                    .find(|(group_cause, _)| *group_cause == cause)
                {
                    Some((_, ids)) => ids.push(member),
                    None => groups.push((cause, vec![member])),
                }
            }
        }
        groups
            .into_iter()
            .map(|(cause, ids)| (Some(ids), Some(cause)))
            .collect()
    }

    /// Chooses what the daemon does with interrupted sessions at its next
    /// start. Ignored while a change is out or when it is already in force.
    pub fn choose_on_restart(&mut self, choice: OnRestart, cx: &mut Context<'_, Self>) {
        if self.settings.on_restart.begin(choice) {
            self.send_command(Command::SetOnRestart(choice), cx);
            cx.notify();
        }
    }

    /// Settings: whether a turn that fails on a usage limit gets a resume.
    pub fn choose_usage_resume(&mut self, enabled: bool, cx: &mut Context<'_, Self>) {
        if self.settings.usage_resume.begin(enabled) {
            self.send_command(Command::SetUsageResume(enabled), cx);
            cx.notify();
        }
    }
}
