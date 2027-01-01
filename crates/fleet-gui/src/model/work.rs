//! One definition of visible background work for session glyphs and the drawer.

use std::fmt::Write as _;

use super::{Model, SessionRow, StateKind};

/// The agent's own tasks and its direct delegates that still have work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackgroundWork {
    /// Tasks reported by this agent, excluding delegates.
    pub tasks: usize,
    /// Starting, running, blocked or holding their own background tasks.
    pub delegates: usize,
    /// Delegates awaiting approval (included in `delegates`).
    pub needs: usize,
}

impl BackgroundWork {
    /// How much work the drawer holds, including blocked delegates.
    #[must_use]
    pub const fn total(self) -> usize {
        self.tasks + self.delegates
    }

    /// Work that can continue without the person.
    #[must_use]
    pub const fn running(self) -> usize {
        self.total() - self.needs
    }
}

impl Model {
    /// The work shown by a session's drawer and waiting glyph. O(1): direct
    /// delegates are tallied on row changes, separately from subtree loads.
    #[must_use]
    pub fn background_work(&self, row: &SessionRow) -> BackgroundWork {
        let direct = self.session_children.get(&row.id);
        BackgroundWork {
            tasks: row.background.len(),
            delegates: direct.map_or(0, |kids| kids.work.busy as usize),
            needs: direct.map_or(0, |kids| kids.work.needs as usize),
        }
    }

    /// Idle between turns, with tasks or delegates still outstanding.
    #[must_use]
    pub fn is_waiting(&self, row: &SessionRow) -> bool {
        row.kind() == StateKind::Idle && self.background_work(row).total() > 0
    }

    /// The direct delegates included in [`Self::background_work`]. Listing
    /// drawer rows visits children; reading a row's summary never does.
    pub fn working_delegates(&self, row: &SessionRow) -> impl Iterator<Item = &SessionRow> {
        self.children(row.id).filter(|child| child.is_busy())
    }

    /// The state in words, keeping own background tasks distinct from delegates.
    #[must_use]
    pub fn state_text(&self, row: &SessionRow) -> String {
        let work = self.background_work(row);
        let mut text = row.kind().label().to_owned();
        if row.needs_plan_answer() {
            text.push_str(" · plan to review");
        } else if work.total() == 0 && row.is_idle_after_failure() {
            text.push_str(" · last turn stopped early");
        }
        if row.silent {
            text.push_str(" · no sign of work for hours");
        }
        if work.tasks > 0 {
            text.push_str(" · ");
            text.push_str(&crate::format::background_tasks(work.tasks));
        }
        if work.delegates > 0 {
            let noun = if work.delegates == 1 {
                "delegate"
            } else {
                "delegates"
            };
            let prefix = if work.tasks == 0 { "waiting on " } else { "" };
            let _ = write!(text, " · {prefix}{} {noun}", work.delegates);
            if work.needs > 0 {
                let _ = write!(
                    text,
                    " · {} {} input",
                    work.needs,
                    if work.needs == 1 { "needs" } else { "need" }
                );
            }
        }
        text
    }
}
