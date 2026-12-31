//! State shared between a session handle, the protocol engine and the tasks
//! it spawns.
//!
//! Every field is behind a short-lived lock that is never held across an
//! `.await`. The handle uses it for the checks that must be synchronous and
//! cancel-safe (which approvals are pending and what each offered, is the
//! session parkable) so `respond` and `parkable` never wait on the engine's
//! event loop. The turn state and the approval table are *written* by the
//! engine's actor; the handle only validates and marks.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};

use compact_str::CompactString;
use fleet_core::event::{ApprovalOption, Decision};
use fleet_core::model::{NativeRef, PermissionMode};
use fleet_core::question::{self, Question};
use fleet_core::{RequestId, SessionId, TurnId};
use fleet_harness::{CompactionState, CompactionStep, HarnessError};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Most refused tool calls remembered until their result arrives.
pub(crate) const MAX_DENIED: usize = 1024;
/// Most approvals pending at once; further requests are refused outright.
pub(crate) const MAX_PENDING_APPROVALS: usize = 256;

/// The running turn, if any. Written by the engine's actor only.
#[derive(Debug, Default)]
pub(crate) struct TurnState {
    /// Turn being executed (ours, or a spontaneous one the CLI started).
    pub(crate) current: Option<TurnId>,
    /// An interrupt was requested for `current`.
    pub(crate) interrupting: bool,
}

/// One option offered for an approval, with what it grants.
#[derive(Debug, Clone)]
pub(crate) struct OfferedOption {
    /// What the daemon sees.
    pub(crate) option: ApprovalOption,
    /// `updatedPermissions` forwarded to the CLI when this allowing option is
    /// chosen. Built from the CLI's own suggestions and limited to exactly
    /// what the option's label says.
    pub(crate) updates: Vec<Value>,
}

/// A `can_use_tool` waiting for a decision.
#[derive(Debug)]
pub(crate) struct PendingApproval {
    /// The CLI's request id (the answer is written under it).
    pub(crate) cli_id: String,
    /// What was offered. A decision is resolved against this list, never
    /// against what the client claims.
    pub(crate) options: Vec<OfferedOption>,
    /// A decision (or a revocation) was accepted and is on its way to the
    /// actor; further answers are refused.
    pub(crate) decided: bool,
    /// The tool call this permission is for.
    pub(crate) tool_use_id: Option<CompactString>,
    /// The tool's input, echoed back on allow.
    pub(crate) input: Value,
    /// The questions of an `AskUserQuestion` call (answered with
    /// `Decision::Answers`, by allowing it with the answers added).
    pub(crate) ask: Option<Vec<Question>>,
}

impl PendingApproval {
    /// Resolves `decision` against the offered options.
    ///
    /// The effect inside a `Selected` decision is advisory and untrusted: the
    /// returned decision carries the *offered* option's effect.
    pub(crate) fn resolve(&self, decision: Decision) -> Result<Decision, HarnessError> {
        if let Some(questions) = &self.ask {
            return match decision {
                Decision::Answers { answers } => Ok(Decision::Answers {
                    answers: question::vet(questions, answers)
                        .map_err(|e| HarnessError::Protocol(e.to_string()))?,
                }),
                Decision::Cancelled => Ok(Decision::Cancelled),
                Decision::Selected { .. } | Decision::Answered { .. } => Err(
                    HarnessError::Protocol("these questions are answered with answers".to_owned()),
                ),
            };
        }
        match decision {
            Decision::Selected {
                option, message, ..
            } => {
                let offered = self
                    .options
                    .iter()
                    .find(|o| o.option.id == option)
                    .ok_or_else(|| {
                        HarnessError::Protocol(format!("option `{option}` was not offered"))
                    })?;
                Ok(Decision::Selected {
                    option,
                    effect: offered.option.effect,
                    message,
                })
            }
            Decision::Answered { .. } | Decision::Answers { .. } => Err(HarnessError::Protocol(
                "this approval is answered by choosing an option".to_owned(),
            )),
            Decision::Cancelled => Ok(Decision::Cancelled),
        }
    }
}

/// See the module docs.
#[derive(Debug)]
pub(crate) struct Shared {
    /// Fleet session, for logs.
    pub(crate) session: SessionId,
    /// Current resume handle.
    pub(crate) native: Mutex<NativeRef>,
    /// Running-turn bookkeeping.
    pub(crate) turn: Mutex<TurnState>,
    pub(crate) history_closed_turn: Mutex<Option<TurnId>>,
    pub(crate) history_fork_point: Mutex<Option<(TurnId, String)>>,
    pub(crate) history_process_exited: AtomicBool,
    /// Pending approvals by daemon-minted id.
    pub(crate) approvals: Mutex<HashMap<RequestId, PendingApproval>>,
    /// CLI request id to the task answering an `mcp_message`; cancelling
    /// stops it silently.
    pub(crate) inflight: Mutex<HashMap<String, CancellationToken>>,
    /// `tool_use_id`s whose permission request was refused.
    pub(crate) denied: Mutex<HashSet<String>>,
    /// Last mode the CLI reported (or launched with).
    pub(crate) mode: Mutex<PermissionMode>,
    /// Launched with `--allow-dangerously-skip-permissions`.
    pub(crate) allow_full_access: bool,
    /// The session is closing or gone.
    pub(crate) closed: AtomicBool,
    /// Background work (shell jobs, subagents) is running.
    pub(crate) background: AtomicBool,
    /// The CLI's `system/init` listed `ask_user_question_unanswered_v1`:
    /// an `AskUserQuestion` answer may say how a question went unanswered.
    pub(crate) ask_unanswered: AtomicBool,
    pub(crate) supports_composed: Mutex<Option<bool>>,
    /// The full name behind each name `--model` accepts, from this process's
    /// `initialize` answer.
    pub(crate) resolved: Mutex<HashMap<String, String>>,
    /// `HarnessEvent::Exited` was (or is being) sent.
    exited: AtomicBool,
    /// What the adapter knows of the last `/compact` it sent (review re-check,
    /// see [`fleet_harness::compaction`]); the engine moves it on every end
    /// path.
    pub(crate) compaction: Mutex<CompactionState>,
    /// The adapter ended a turn itself (the watchdog, the compaction's
    /// defensive end), so this process still owes that turn's native tail,
    /// and nothing in the stream says which turn a later frame belongs to.
    /// Never cleared: a compaction or a fork needs a fresh process
    /// ([`fleet_harness::HarnessSession::needs_fresh_process`]).
    pub(crate) tail_pending: AtomicBool,
    /// CLI lines the engine has handled, and its signal for each (tests
    /// wait for it).
    #[cfg(test)]
    pub(crate) lines_handled: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub(crate) line_handled: tokio::sync::Notify,
    #[cfg(test)]
    pub(crate) late_start: std::sync::OnceLock<tokio::sync::Barrier>,
    /// The stdin writer hit an I/O error.
    pub(crate) writer_failed: Notify,
}

impl Shared {
    pub(crate) fn new(
        session: SessionId,
        native: NativeRef,
        mode: PermissionMode,
        allow_full_access: bool,
    ) -> Self {
        Self {
            session,
            native: Mutex::new(native),
            turn: Mutex::new(TurnState::default()),
            history_closed_turn: Mutex::default(),
            history_fork_point: Mutex::default(),
            history_process_exited: AtomicBool::new(false),
            approvals: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            denied: Mutex::new(HashSet::new()),
            mode: Mutex::new(mode),
            allow_full_access,
            closed: AtomicBool::new(false),
            background: AtomicBool::new(false),
            ask_unanswered: AtomicBool::new(false),
            supports_composed: Mutex::new(None),
            resolved: Mutex::default(),
            exited: AtomicBool::new(false),
            compaction: Mutex::new(CompactionState::None),
            tail_pending: AtomicBool::new(false),
            #[cfg(test)]
            lines_handled: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            line_handled: tokio::sync::Notify::new(),
            #[cfg(test)]
            late_start: std::sync::OnceLock::new(),
            writer_failed: Notify::new(),
        }
    }

    /// Moves the compaction state by `step` (see [`Shared::compaction`]).
    pub(crate) fn compaction_step(&self, step: CompactionStep) {
        let mut state = self.compaction.lock();
        *state = state.step(step);
    }

    /// Marks every pending approval as no longer answerable, so a late
    /// "allow" is refused from this point on. The actor resolves them.
    pub(crate) fn revoke_approvals(&self) {
        for pending in self.approvals.lock().values_mut() {
            pending.decided = true;
        }
    }

    /// Claims the right to send `Exited`; true exactly once.
    pub(crate) fn claim_exit(&self) -> bool {
        !self.exited.swap(true, Ordering::AcqRel)
    }

    /// Whether the session can be parked now without losing work.
    pub(crate) fn parkable(&self) -> bool {
        !self.background.load(Ordering::Acquire)
            && self.turn.lock().current.is_none()
            && self.approvals.lock().is_empty()
    }
}
