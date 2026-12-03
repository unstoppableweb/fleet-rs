//! What an adapter knows about a compaction it asked its harness for
//!.
//!
//! A compaction rewrites the conversation in the harness. While the adapter
//! tracks the compaction's turn, the daemon keeps forks out (its own hold).
//! But an adapter can end that turn itself, before the harness confirms it
//! (a start request that timed out or could not be read, a start deadline,
//! the interrupt watchdog). The harness may then still compact. Every
//! adapter that compacts keeps one [`CompactionState`] and moves it only
//! with [`CompactionState::step`], so every end path follows one rule:
//!
//! | State | Meaning | [`HarnessSession::compaction_unresolved`] |
//! |---|---|---|
//! | [`None`](CompactionState::None) | no compaction, or the last one is confirmed over | `false` |
//! | [`Running`](CompactionState::Running) | a compaction runs as the turn the adapter tracks | `true` |
//! | [`MayStillRun`](CompactionState::MayStillRun) | the adapter ended the compaction's turn; the harness may still run it | `true` |
//!
//! [`HarnessSession::compaction_unresolved`]: crate::HarnessSession::compaction_unresolved

/// Codex reports a known loss of transcript evidence on this lease.
pub const CODEX_TRANSCRIPT_GAP: &str = "codex_transcript_gap";

/// The native Claude compact command, with its instructions on one line.
#[must_use]
pub fn claude_command(instructions: Option<&str>) -> String {
    let mut line = String::from("/compact");
    let cleaned: String = instructions
        .unwrap_or_default()
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    if !cleaned.trim().is_empty() {
        line.push(' ');
        line.push_str(cleaned.trim());
    }
    line
}

/// A sticky advisory gap can arrive before the original writer closes.
pub type ThreadCompactionGap = std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// The original thread writer closed after the delivered history tail.
#[derive(Debug, Clone)]
pub struct ThreadCompactionRelease {
    /// Durable candidates received by the detached close observer.
    pub items: std::sync::Arc<[fleet_core::event::Item]>,
    /// At least one notification was not durably represented.
    pub transcript_gap: bool,
    /// Inputs the harness proved it took while the detached observer ran:
    /// fleet's echo id and the user item that echoes it (as
    /// [`crate::HarnessEvent::InputSettled`] reports them on a live session),
    /// so the daemon can still name a turn by a late proof.
    pub settled: std::sync::Arc<[(fleet_core::ItemId, Option<fleet_core::ItemId>)]>,
}

/// See the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompactionState {
    /// No compaction, or the last one is confirmed over.
    #[default]
    None,
    /// A compaction runs as the turn the adapter tracks: its end is
    /// confirmed by the harness.
    Running,
    /// The adapter ended the compaction's turn itself; the harness may still
    /// run the compaction.
    MayStillRun,
}

/// What happened to the compaction, as an adapter sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionStep {
    /// The compaction was committed to the harness (its turn is reserved).
    Sent,
    /// The harness confirmed the compaction's turn over: its own completion
    /// (completed, failed or interrupted), or a report that it compacted.
    Confirmed,
    /// The harness refused the compaction before anything ran.
    Refused,
    /// The adapter ended the compaction's turn itself, and the harness may
    /// still run it: a start request that timed out or could not be read, a
    /// start deadline, the interrupt watchdog (with or without a turn id).
    Abandoned,
    /// The late compaction started again as a turn the adapter tracks.
    Adopted,
    /// The harness showed that no turn of the conversation runs any more
    /// (Codex: any `turn/completed`; Claude: `idle`, or the next turn's
    /// `init`). This does not end a compaction that runs as the tracked turn.
    HarnessIdle,
    /// The session's process or connection is gone. A shared process that
    /// may still hold the conversation is retired or quarantined by its
    /// pool, which keeps every later open of it out until it is released.
    Closed,
}

impl CompactionState {
    /// The state after `step`.
    #[must_use]
    pub const fn step(self, step: CompactionStep) -> Self {
        use CompactionStep as S;
        match (self, step) {
            (_, S::Sent) | (Self::MayStillRun, S::Adopted) => Self::Running,
            (_, S::Abandoned) => Self::MayStillRun,
            (Self::Running | Self::MayStillRun, S::Confirmed)
            | (Self::Running, S::Refused)
            | (Self::MayStillRun, S::HarnessIdle)
            | (_, S::Closed) => Self::None,
            (state, S::Confirmed | S::Refused | S::Adopted | S::HarnessIdle) => state,
        }
    }

    /// The harness may be compacting: the daemon forks no copy of the
    /// conversation.
    #[must_use]
    pub const fn unresolved(self) -> bool {
        !matches!(self, Self::None)
    }

    /// A compaction may still run without a turn the adapter tracks: an
    /// adapter whose harness would bind it to the next turn (Codex) starts
    /// no turn or compaction.
    #[must_use]
    pub const fn may_still_run(self) -> bool {
        matches!(self, Self::MayStillRun)
    }
}

#[cfg(test)]
mod tests {
    use super::{CompactionState as St, CompactionStep as Step};

    /// Every state against every step: an independent
    /// table, not the match restated.
    #[test]
    fn every_step_from_every_state() {
        let steps = [
            Step::Sent,
            Step::Confirmed,
            Step::Refused,
            Step::Abandoned,
            Step::Adopted,
            Step::HarnessIdle,
            Step::Closed,
        ];
        //            Sent          Confirmed  Refused       Abandoned        Adopted          HarnessIdle      Closed
        let table = [
            (
                St::None,
                [
                    St::Running,
                    St::None,
                    St::None,
                    St::MayStillRun,
                    St::None,
                    St::None,
                    St::None,
                ],
            ),
            (
                St::Running,
                [
                    St::Running,
                    St::None,
                    St::None,
                    St::MayStillRun,
                    St::Running,
                    St::Running,
                    St::None,
                ],
            ),
            (
                St::MayStillRun,
                [
                    St::Running,
                    St::None,
                    St::MayStillRun,
                    St::MayStillRun,
                    St::Running,
                    St::None,
                    St::None,
                ],
            ),
        ];
        for (from, expected) in table {
            for (step, want) in steps.iter().zip(expected) {
                assert_eq!(from.step(*step), want, "{from:?} + {step:?}");
            }
        }
        assert!(!St::None.unresolved());
        assert!(St::Running.unresolved() && St::MayStillRun.unresolved());
        assert!(St::MayStillRun.may_still_run() && !St::Running.may_still_run());
    }
}

/// Receipt and independent observation of a thread-level compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadCompaction {
    /// The provider acknowledged submission.
    pub submitted: bool,
    /// The thread reported a compaction item in the observation window.
    pub observed: bool,
}
/// Runs enqueue synchronously inside the caller's admission check.
pub type ThreadCompactionAdmission = Box<
    dyn FnOnce(
            Box<dyn FnOnce() -> Result<(), crate::HarnessError> + '_>,
        ) -> Result<(), crate::HarnessError>
        + Send,
>;
