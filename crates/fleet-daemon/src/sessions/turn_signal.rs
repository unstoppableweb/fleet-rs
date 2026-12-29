//! Best-effort, bounded handoff for session turn telemetry.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use compact_str::CompactString;
use fleet_core::event::{TurnOutcome, Usage};
use fleet_core::model::{HarnessKind, HarnessRef};
use fleet_core::{ProjectId, Timestamp, TurnId, WorktreeId};
use parking_lot::RwLock;
use tokio::sync::mpsc::{self, error::TrySendError};

/// The supported provider for a Canopy telemetry ingest record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestProvider {
    /// Native Claude Code or the pinned Claude ACP wrapper.
    Claude,
    /// Native Codex or the pinned Codex ACP wrapper.
    Codex,
}

/// ACP wrapper id recognized as Claude for telemetry ingest.
pub const INGEST_CLAUDE_ACP_ID: &str = "claude-acp";
/// ACP wrapper id recognized as Codex for telemetry ingest.
pub const INGEST_CODEX_ACP_ID: &str = "codex-acp";

impl IngestProvider {
    /// Resolves a session harness to one of the providers accepted by ingest.
    ///
    /// ACP agents are accepted only when they are the pinned Claude or Codex
    /// wrappers. Other ACP agents and the fake harness have no ingest provider.
    #[must_use]
    pub fn for_harness(harness: &HarnessRef) -> Option<Self> {
        match harness.kind {
            HarnessKind::Claude => Some(Self::Claude),
            HarnessKind::Codex => Some(Self::Codex),
            HarnessKind::Acp => match harness.agent.as_deref() {
                Some(INGEST_CLAUDE_ACP_ID) => Some(Self::Claude),
                Some(INGEST_CODEX_ACP_ID) => Some(Self::Codex),
                _ => None,
            },
            HarnessKind::Fake => None,
        }
    }
}

/// Privacy-safe status of a completed turn for telemetry ingest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestStatus {
    /// The turn completed normally.
    Success,
    /// The harness or provider failed the turn.
    Failure,
    /// The turn was interrupted.
    Interrupted,
    /// Fleet stopped the turn at a configured limit.
    Cancelled,
}

impl From<&TurnOutcome> for IngestStatus {
    fn from(outcome: &TurnOutcome) -> Self {
        match outcome {
            TurnOutcome::Completed => Self::Success,
            TurnOutcome::Failed { .. } => Self::Failure,
            TurnOutcome::Interrupted => Self::Interrupted,
            TurnOutcome::LimitReached { .. } => Self::Cancelled,
        }
    }
}

/// Text-free metadata captured when a human-started turn ends.
#[derive(Debug, Clone, PartialEq)]
pub struct EndedTurn {
    /// Fleet turn id.
    pub turn: TurnId,
    /// Project the session belongs to, if any.
    pub project: Option<ProjectId>,
    /// Worktree the session runs in, if any.
    pub worktree: Option<WorktreeId>,
    /// Recognized provider, or `None` for an unsupported harness.
    pub provider: Option<IngestProvider>,
    /// Requested model id clipped to 256 Unicode scalar values.
    pub model: Option<CompactString>,
    /// When the active turn started.
    pub started_at: Timestamp,
    /// When the active turn ended.
    pub ended_at: Timestamp,
    /// Privacy-safe turn status.
    pub status: IngestStatus,
    /// Usage reported for this turn, if available.
    pub usage: Option<Usage>,
    /// Delegation notes handled while the turn was active. Can be incomplete.
    pub delegations: u32,
}

const MAX_MODEL_CHARS: usize = 256;

/// Clips a model id by characters, not bytes.
pub(crate) fn clip_model(model: &str) -> CompactString {
    model.chars().take(MAX_MODEL_CHARS).collect()
}

/// Shared, best-effort tap for published human turn signals.
pub type TurnSignalTap = Tap<TurnId>;

/// Shared, best-effort tap for completed human turns.
pub type IngestTap = Tap<EndedTurn>;

/// A shared, bounded best-effort handoff to one background consumer.
///
/// The tap has no sender while its consumer is ineligible. `record_with`
/// builds a value only when a sender is installed and always uses nonblocking
/// `try_send`; full channels drop and count the value.
#[derive(Debug)]
pub struct Tap<T> {
    shared: Arc<Shared<T>>,
}

#[derive(Debug)]
struct Shared<T> {
    sender: RwLock<Option<mpsc::Sender<T>>>,
    dropped: AtomicU64,
}

impl<T> Default for Shared<T> {
    fn default() -> Self {
        Self {
            sender: RwLock::new(None),
            dropped: AtomicU64::new(0),
        }
    }
}

impl<T> Clone for Tap<T> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Default for Tap<T> {
    fn default() -> Self {
        Self {
            shared: Arc::new(Shared::default()),
        }
    }
}

impl<T> Tap<T> {
    /// Installs or clears the receiver used for future records.
    pub fn install(&self, sender: Option<mpsc::Sender<T>>) {
        *self.shared.sender.write() = sender;
    }

    /// Records one value if a sender is installed.
    pub fn record(&self, value: T) {
        self.record_with(|| value);
    }

    /// Builds and records a value only when a sender is installed.
    ///
    /// This is a single nonblocking `try_send`. A full channel increments the
    /// shared dropped count; a closed channel is ignored. The sender read lock
    /// remains held through the build and send so clearing the sender takes
    /// effect only after any in-flight record has completed.
    pub fn record_with(&self, build: impl FnOnce() -> T) {
        let sender = self.shared.sender.read();
        let Some(sender) = sender.as_ref() else {
            return;
        };

        if let Err(TrySendError::Full(_)) = sender.try_send(build()) {
            self.shared.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Whether a sender is currently installed.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.shared.sender.read().is_some()
    }

    /// Number of records dropped because the installed channel was full.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::{IngestProvider, IngestStatus, Tap, clip_model};
    use compact_str::CompactString;
    use fleet_core::event::TurnOutcome;
    use fleet_core::model::{HarnessKind, HarnessRef};
    use tokio::sync::mpsc;

    struct NoCloneOrDefault;

    #[test]
    fn tap_clone_and_default_do_not_require_payload_traits() {
        fn assert_clone_default<T: Clone + Default>() {}

        assert_clone_default::<Tap<NoCloneOrDefault>>();
        let tap = Tap::<NoCloneOrDefault>::default();
        let _clone = tap.clone();
    }

    #[test]
    fn record_with_builds_only_when_enabled() {
        let tap = Tap::<usize>::default();
        let mut built = false;
        tap.record_with(|| {
            built = true;
            7
        });
        assert!(!built);

        let (tx, mut rx) = mpsc::channel(1);
        tap.install(Some(tx));
        tap.record_with(|| {
            built = true;
            11
        });
        assert!(built);
        assert_eq!(rx.try_recv(), Ok(11));
    }

    #[test]
    fn full_channel_drops_and_counts_without_waiting() {
        let tap = Tap::<usize>::default();
        let (tx, mut rx) = mpsc::channel(1);
        tap.install(Some(tx));
        tap.record(3);
        tap.record(4);

        assert_eq!(rx.try_recv(), Ok(3));
        assert_eq!(tap.dropped(), 1);
    }

    #[test]
    fn provider_selection_accepts_only_supported_harnesses() {
        let acp = |agent: Option<&str>| HarnessRef {
            kind: HarnessKind::Acp,
            agent: agent.map(CompactString::from),
        };

        assert_eq!(
            IngestProvider::for_harness(&HarnessRef::new(HarnessKind::Claude)),
            Some(IngestProvider::Claude)
        );
        assert_eq!(
            IngestProvider::for_harness(&HarnessRef::new(HarnessKind::Codex)),
            Some(IngestProvider::Codex)
        );
        assert_eq!(
            IngestProvider::for_harness(&acp(Some("claude-acp"))),
            Some(IngestProvider::Claude)
        );
        assert_eq!(
            IngestProvider::for_harness(&acp(Some("codex-acp"))),
            Some(IngestProvider::Codex)
        );
        for unsupported in [
            HarnessRef::new(HarnessKind::Fake),
            acp(None),
            acp(Some("Claude-acp")),
            acp(Some("other")),
        ] {
            assert_eq!(IngestProvider::for_harness(&unsupported), None);
        }
    }

    #[test]
    fn status_mapping_discards_failure_text() {
        let cases = [
            (TurnOutcome::Completed, IngestStatus::Success),
            (
                TurnOutcome::Failed {
                    message: "private error text".to_owned(),
                    retryable: true,
                },
                IngestStatus::Failure,
            ),
            (TurnOutcome::Interrupted, IngestStatus::Interrupted),
            (
                TurnOutcome::LimitReached {
                    limit: "tokens".into(),
                },
                IngestStatus::Cancelled,
            ),
        ];
        for (outcome, expected) in cases {
            assert_eq!(IngestStatus::from(&outcome), expected);
        }
    }

    #[test]
    fn model_clip_uses_characters_and_caps_at_256() {
        let model = "m".repeat(255) + "🙂tail";
        let clipped = clip_model(&model);
        assert_eq!(clipped.chars().count(), 256);
        assert!(clipped.ends_with('🙂'));
    }
}
