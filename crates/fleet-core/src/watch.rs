//! Watches: a watcher session subscribes to session trees, and fleetd sends
//! it short, coalesced notices when a tree needs action.
//!
//! These are the durable shapes only; the daemon's watch service samples the
//! trees, writes [`WatchEvent`]s and delivers them in [`WatchBatch`]es.

use serde::{Deserialize, Serialize};

use crate::ids::{ProjectId, RequestId, SessionId, TurnId, WatchBatchId, WatchId, WorktreeGroupId};
use crate::model::PermissionMode;
use crate::scheduled::CreatorProcess;
use crate::time::Timestamp;

/// Most roots in one [`WatchScope::Trees`].
pub const MAX_SCOPE_ROOTS: usize = 256;
/// Most trees one watch covers, whatever its scope.
pub const MAX_TREES_PER_WATCH: u32 = 512;
/// Most active watches per watcher.
pub const MAX_ACTIVE_PER_WATCHER: u32 = 64;
/// Most ended watches kept per watcher.
pub const MAX_ENDED_PER_WATCHER: u32 = 256;
/// Most (watch, root) memberships per watcher. The retained `state` rows of
/// its ended watches count too (README D5).
pub const MAX_MEMBERSHIPS_PER_WATCHER: u32 = 1_024;
/// Most active watches in the daemon.
pub const MAX_ACTIVE_WATCHES: u32 = 4_096;
/// Most (watch, root) memberships in the daemon, with the retained `state`
/// rows of ended watches.
pub const MAX_MEMBERSHIPS: u32 = 16_384;
/// Most retained `overflow` rows per watch: with the `ended` row, the two
/// mandatory rows of README D5. Past it, the count waits on the watch until
/// a later tick or prune finds room, or goes on the `ended` line.
pub const MAX_OVERFLOW_ROWS_PER_WATCH: u32 = 1;
/// Most dedupe keys of limited events per watch. Keys are kept for the
/// watch's whole life (never trimmed, so no key is ever logged twice); at
/// the limit, new limited events count in the overflow row. `state` keys
/// are bounded by the tree caps and do not count.
pub const MAX_KEYS_PER_WATCH: u32 = 65_536;
/// How long delivered and cancelled rows are kept: 7 days, in milliseconds.
pub const RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Row limits on the event log (README D5). Mandatory rows (`state`,
/// `overflow`, `ended`) count toward none of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchRowLimits {
    /// Held rows per watch: undelivered, or in a failed batch not yet announced.
    pub held_per_watch: u32,
    /// Undelivered rows per watch.
    pub undelivered_per_watch: u32,
    /// Retained rows in the daemon.
    pub total: u32,
    /// Retained rows of one watcher's watches.
    pub per_watcher: u32,
    /// Retained rows of all watches that sessions created.
    pub session_created: u32,
    /// Dedupe keys per watch ([`MAX_KEYS_PER_WATCH`]). Keys are never
    /// deleted while the watch lives, so a watch at this limit logs no new
    /// limited event (it counts in the overflow row) and still skips every
    /// key it logged before.
    pub keys_per_watch: u32,
}

impl Default for WatchRowLimits {
    fn default() -> Self {
        Self {
            held_per_watch: 5_000,
            undelivered_per_watch: 1_000,
            total: 2_000_000,
            per_watcher: 200_000,
            session_created: 1_000_000,
            keys_per_watch: MAX_KEYS_PER_WATCH,
        }
    }
}

/// What a watch covers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WatchScope {
    /// These session trees, by root (each `root == id`).
    Trees {
        /// 1 to [`MAX_SCOPE_ROOTS`] distinct roots.
        roots: Vec<SessionId>,
    },
    /// Every tree whose root's worktree is in this project.
    Project {
        /// The project.
        project: ProjectId,
    },
    /// Every tree whose root's worktree is in this worktree group.
    Group {
        /// The group's stable id (not its label).
        group: WorktreeGroupId,
    },
}

/// Kind of a [`WatchEvent`]. The first five are what a watch can subscribe to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchEventKind {
    /// A tree stayed settled for the settle window.
    Settled,
    /// An approval, question or plan is pending in a tree.
    Approval,
    /// A session stopped.
    Stopped,
    /// A session failed.
    Failed,
    /// A running session made no progress for the stall window.
    Stalled,
    /// The state of a tree when the watch was created.
    State,
    /// Events that were not logged because a row limit was reached.
    Overflow,
    /// The watch ended.
    Ended,
}

impl WatchEventKind {
    /// The kinds a watch can subscribe to, and its default set.
    pub const SUBSCRIBABLE: [Self; 5] = [
        Self::Settled,
        Self::Approval,
        Self::Stopped,
        Self::Failed,
        Self::Stalled,
    ];

    /// The wire name, also the stored `kind` column.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Settled => "settled",
            Self::Approval => "approval",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
            Self::Stalled => "stalled",
            Self::State => "state",
            Self::Overflow => "overflow",
            Self::Ended => "ended",
        }
    }

    /// Whether a row of this kind is kept outside every row limit.
    #[must_use]
    pub const fn is_mandatory(self) -> bool {
        matches!(self, Self::State | Self::Overflow | Self::Ended)
    }
}

/// What a watch reports and how fast (README D1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WatchOptions {
    /// Subscribed kinds: a non-empty subset of [`WatchEventKind::SUBSCRIBABLE`].
    pub events: Vec<WatchEventKind>,
    /// A tree must stay settled this long before SETTLED fires.
    pub settle_secs: u32,
    /// NO PROGRESS threshold.
    pub stall_secs: u32,
    /// Delivery window.
    pub coalesce_secs: u32,
    /// Steer a batch into a running watcher turn instead of waiting.
    pub steer: bool,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            events: WatchEventKind::SUBSCRIBABLE.to_vec(),
            settle_secs: 60,
            stall_secs: 1_800,
            coalesce_secs: 60,
            steer: false,
        }
    }
}

/// Why a [`WatchOptions`] or [`WatchScope`] was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WatchOptionsError {
    /// `events` was empty, repeated a kind, or named a kind that is not subscribable.
    #[error("events must be a non-empty set of settled, approval, stopped, failed, stalled")]
    Events,
    /// A number was outside its range.
    #[error("{field} must be between {min} and {max}")]
    Range {
        /// The option.
        field: &'static str,
        /// Lowest allowed.
        min: u32,
        /// Highest allowed.
        max: u32,
    },
    /// A `trees` scope had no root, too many, or a repeated one.
    #[error("trees must name 1 to 256 distinct roots")]
    Roots,
}

impl WatchOptions {
    /// Checks every range of README D1.
    ///
    /// # Errors
    ///
    /// The first option out of range.
    pub fn validate(&self) -> Result<(), WatchOptionsError> {
        let mut seen = Vec::with_capacity(self.events.len());
        for &kind in &self.events {
            if !WatchEventKind::SUBSCRIBABLE.contains(&kind) || seen.contains(&kind) {
                return Err(WatchOptionsError::Events);
            }
            seen.push(kind);
        }
        if seen.is_empty() {
            return Err(WatchOptionsError::Events);
        }
        for (field, value, min, max) in [
            ("settle_secs", self.settle_secs, 0, 3_600),
            ("stall_secs", self.stall_secs, 300, 86_400),
            ("coalesce_secs", self.coalesce_secs, 0, 600),
        ] {
            if !(min..=max).contains(&value) {
                return Err(WatchOptionsError::Range { field, min, max });
            }
        }
        Ok(())
    }
}

impl WatchScope {
    /// Checks a `trees` scope's root count and that no root repeats. Whether
    /// each is a true root is the daemon's check.
    ///
    /// # Errors
    ///
    /// [`WatchOptionsError::Roots`].
    pub fn validate(&self) -> Result<(), WatchOptionsError> {
        if let Self::Trees { roots } = self {
            let mut sorted = roots.clone();
            sorted.sort_unstable();
            sorted.dedup();
            if roots.is_empty() || roots.len() > MAX_SCOPE_ROOTS || sorted.len() != roots.len() {
                return Err(WatchOptionsError::Roots);
            }
        }
        Ok(())
    }
}

/// Who created a watch: what its sends are held to (README D7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WatchCreator {
    /// The person (CLI, app, stdio MCP).
    Person,
    /// An attributed agent session, which must be the watcher.
    Session {
        /// The session the caller was attributed to.
        session: SessionId,
        /// The sessions its harness process served at create.
        tree: Vec<SessionId>,
        /// The authority that passed the create check: the ceiling of every
        /// later send.
        floor: PermissionMode,
        /// Its harness process, while that process lives.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        process: Option<CreatorProcess>,
    },
}

/// Why a watch ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchEndReason {
    /// Removed by a caller.
    Removed,
    /// The watcher session was deleted.
    WatcherDeleted,
    /// The watcher session failed (a failed session cannot resume).
    WatcherFailed,
    /// Every root of a `trees` scope was deleted.
    TreesDeleted,
    /// The scope's project was removed.
    ProjectRemoved,
    /// The scope's group was removed.
    GroupRemoved,
    /// A membership change closed a watch cycle.
    Cycle,
    /// The creator lost the authority to send to the watcher.
    GuardRefused,
}

/// Where a watch is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WatchState {
    /// Observing and delivering.
    Active,
    /// Ended; kept for its log until pruned.
    Ended {
        /// Why.
        reason: WatchEndReason,
        /// When.
        at: Timestamp,
    },
}

/// A watcher's subscription to session trees.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watch {
    /// Identity.
    pub id: WatchId,
    /// The root session that receives the notices.
    pub watcher: SessionId,
    /// What it covers.
    pub scope: WatchScope,
    /// What it reports and how fast.
    pub options: WatchOptions,
    /// Who created it.
    pub creator: WatchCreator,
    /// Active or ended.
    #[serde(flatten)]
    pub state: WatchState,
    /// The watch's one monotonic generation counter (README D2): the highest
    /// `busy_gen`, `term_gen` or `stall_gen` handed out so far.
    #[serde(default)]
    pub generation: u64,
    /// When it was created.
    pub created_at: Timestamp,
    /// Bumped on every change by a caller.
    pub revision: u64,
}

impl Watch {
    /// Whether it still observes and delivers.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self.state, WatchState::Active)
    }
}

/// One logged event (README D1). `seq` is never reused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchEvent {
    /// Log position, assigned by the store (0 before it is written).
    pub seq: u64,
    /// The watch.
    pub watch: WatchId,
    /// When it was detected.
    pub at: Timestamp,
    /// What happened.
    pub kind: WatchEventKind,
    /// The tree, when it is about one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<SessionId>,
    /// The session, when it is about one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionId>,
    /// The dedupe key, unique per watch (`settled:<root>:<gen>`, ...).
    pub key: String,
    /// The notice line, with no harness or session free text.
    pub line: String,
    /// The batch that claimed it, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch: Option<WatchBatchId>,
    /// That batch's state, when read with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_state: Option<WatchBatchState>,
}

/// Where a notice is in its life (README D4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchBatchState {
    /// Waiting to be sent; its events are claimed.
    Pending,
    /// Being sent. A daemon that stops now marks it `failed` at start and
    /// never resends it.
    Sending,
    /// Accepted by the watcher's harness.
    Delivered,
    /// Not delivered; its events stay in the log, named once by a later notice.
    Failed,
    /// Dropped before it was sent.
    Cancelled,
}

impl WatchBatchState {
    /// The wire name, also the stored `state` column.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Sending => "sending",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether a batch may move from `self` to `next`.
    #[must_use]
    pub const fn can_move_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::Pending,
                Self::Sending | Self::Failed | Self::Cancelled
            ) | (
                Self::Sending,
                Self::Pending | Self::Delivered | Self::Failed
            )
        )
    }
}

/// Why a batch failed or waits: a closed set, never harness or session text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchBatchError {
    /// The watcher was busy (proven not sent).
    WatcherBusy,
    /// The watcher is stopped.
    WatcherStopped,
    /// The watcher failed.
    WatcherFailed,
    /// The watcher was deleted.
    WatcherDeleted,
    /// The creator's guard refused the send.
    GuardRefused,
    /// fleetd stopped while it was sending.
    DaemonStopped,
    /// Any other send error.
    SendError,
}

/// One notice to a watcher: the events of one watch (README D4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchBatch {
    /// Identity.
    pub id: WatchBatchId,
    /// The watch whose events it holds.
    pub watch: WatchId,
    /// The watch's watcher.
    pub watcher: SessionId,
    /// Sends tried so far.
    pub attempt: u32,
    /// Where it is.
    pub state: WatchBatchState,
    /// Whether it is the watch's final batch (D6): never cancelled while its
    /// watcher can still take it.
    #[serde(default)]
    pub last: bool,
    /// For a failed batch: the latest notice that names its seq range ("may
    /// not have arrived"). A later notice replaces it while it is unannounced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub announced_by: Option<WatchBatchId>,
    /// The turn the send started or steered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnId>,
    /// Why it failed or waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<WatchBatchError>,
    /// For a failed batch: when a notice naming its range was delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub announced_at: Option<Timestamp>,
    /// When it was created.
    pub created_at: Timestamp,
    /// When it last changed.
    pub updated_at: Timestamp,
}

/// A sampled session state, as the watch engine compares it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedState {
    /// Its slot is opening; no row state yet.
    Opening,
    /// `Starting`.
    Starting,
    /// `Idle`.
    Idle,
    /// `Running`.
    Running,
    /// `AwaitingApproval`.
    AwaitingApproval,
    /// `Parked`.
    Parked,
    /// `Stopped`.
    Stopped,
    /// `Failed`.
    Failed,
}

/// One session in a tree's stored observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchSession {
    /// The session.
    pub session: SessionId,
    /// Its sampled state.
    pub state: ObservedState,
    /// Its live background flag.
    #[serde(default)]
    pub background: bool,
    /// Pending approval and question request ids.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub approvals: Vec<RequestId>,
    /// The pending plan's request id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<RequestId>,
    /// Last progress stamp seen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_active: Option<Timestamp>,
    /// The turn it was running when sampled, so a new turn bumps
    /// `stall_gen` even when the progress stamp is the same (README D3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnId>,
    /// Bumped on each change into `stopped` or `failed`.
    #[serde(default)]
    pub term_gen: u64,
    /// Bumped when progress or the turn changes.
    #[serde(default)]
    pub stall_gen: u64,
}

/// The stored observation of one watched root (README D1-D3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchTree {
    /// The tree's root.
    pub root: SessionId,
    /// Bumped whenever a blocker fact changes.
    pub busy_gen: u64,
    /// Since when every sample was settled at this `busy_gen`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_since: Option<Timestamp>,
    /// The `busy_gen` whose SETTLED (or `STATE settled`) was logged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_fired_gen: Option<u64>,
    /// Broker delegations queued in the tree.
    #[serde(default)]
    pub queued: u32,
    /// Broker delegations active in the tree.
    #[serde(default)]
    pub active: u32,
    /// Its sessions.
    #[serde(default)]
    pub sessions: Vec<WatchSession>,
    /// When it was sampled.
    pub observed_at: Timestamp,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_round_trips_and_options_validate() {
        let watch = Watch {
            id: WatchId::new(),
            watcher: SessionId::new(),
            scope: WatchScope::Trees {
                roots: vec![SessionId::new()],
            },
            options: WatchOptions::default(),
            creator: WatchCreator::Session {
                session: SessionId::new(),
                tree: vec![SessionId::new()],
                floor: PermissionMode::Ask,
                process: None,
            },
            state: WatchState::Ended {
                reason: WatchEndReason::Cycle,
                at: Timestamp(5),
            },
            generation: 7,
            created_at: Timestamp(1),
            revision: 2,
        };
        let json = serde_json::to_string(&watch).unwrap();
        assert_eq!(serde_json::from_str::<Watch>(&json).unwrap(), watch);
        assert!(json.contains(r#""state":"ended""#), "{json}");

        assert_eq!(WatchOptions::default().validate(), Ok(()));
        let bad = |f: fn(&mut WatchOptions)| {
            let mut o = WatchOptions::default();
            f(&mut o);
            o.validate().unwrap_err()
        };
        assert_eq!(bad(|o| o.events.clear()), WatchOptionsError::Events);
        assert_eq!(
            bad(|o| o.events.push(WatchEventKind::State)),
            WatchOptionsError::Events
        );
        assert_eq!(
            bad(|o| o.events.push(WatchEventKind::Settled)),
            WatchOptionsError::Events
        );
        assert!(matches!(
            bad(|o| o.settle_secs = 3_601),
            WatchOptionsError::Range {
                field: "settle_secs",
                ..
            }
        ));
        assert!(matches!(
            bad(|o| o.stall_secs = 299),
            WatchOptionsError::Range {
                field: "stall_secs",
                ..
            }
        ));
        assert!(matches!(
            bad(|o| o.coalesce_secs = 601),
            WatchOptionsError::Range {
                field: "coalesce_secs",
                ..
            }
        ));
        let root = SessionId::new();
        for roots in [
            vec![],
            vec![root, root],
            (0..257).map(|_| SessionId::new()).collect(),
        ] {
            assert_eq!(
                WatchScope::Trees { roots }.validate(),
                Err(WatchOptionsError::Roots)
            );
        }
        assert!(WatchBatchState::Sending.can_move_to(WatchBatchState::Pending));
        assert!(!WatchBatchState::Delivered.can_move_to(WatchBatchState::Pending));
    }
}
