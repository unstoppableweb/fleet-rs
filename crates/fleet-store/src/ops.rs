//! Write commands: the public [`WriteCmd`] enum, and the pre-encoded form the
//! writer thread executes.
//!
//! Commands are serialized on the *caller's* thread ([`WriteCmd::prepare`]) so
//! the single writer only runs SQL; encoding errors surface at submit time and
//! never occupy a slot in a batch.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Instant;

use fleet_core::acp_lifecycle::NativeBinding;
use fleet_core::endpoint::EndpointProfile;
use fleet_core::event::Item;
use fleet_core::mcp_servers::{McpServerEntry, McpServerName};
use fleet_core::model::{Delegation, LastTurn, NativeRef, Project, Session, Worktree};
use fleet_core::plugins::{PluginEntry, SelectionRecord};
use fleet_core::scheduled::ScheduledSend;
use fleet_core::{
    EndpointId, ItemId, OperationId, ProjectId, RequestId, SessionId, Timestamp, TurnId,
    WorktreeId, WorktreeLabel,
};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use crate::acp_lifecycle::{
    self, NativeKey, NewReservation, OperationChange, OperationFailure, OperationKind,
};
use crate::broker_delivery::DeliveryTransaction;
use crate::error::{Result, StoreError};
use crate::forks::CommitFence;
use crate::types::{Operation, SelectionScope, SessionStateTag, TurnRecord, worktree_state_tag};

/// The scope of a failed write. A later failure can only widen it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(i64)]
pub enum HistoryWriteFailure {
    /// One or more transcript items may be missing.
    Transcript = 1,
    /// Only the matching end record may be missing.
    EndRecord = 2,
    /// The turn's checkpoint write failed, not a transcript write.
    Checkpoint = 3,
}

/// OS process identity used for history exit proof, never for signalling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryProcess {
    /// PID of the harness process (the connection process for ACP).
    pub pid: u32,
    /// The same OS start time recorded by the orphan registry.
    pub start_time: u64,
}

/// Provenance of an actor's turnless history marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryMarkerOwner {
    /// A marker written before a reopen has obtained its process.
    Opening(OperationId),
    /// A marker written by an actor with a known process.
    Process(HistoryProcess),
    /// An actor with both the opening nonce and its observed process.
    Opened {
        /// The nonce used before the process was known.
        open: OperationId,
        /// The process observed at open.
        process: HistoryProcess,
    },
}

impl HistoryMarkerOwner {
    fn columns(owner: Option<Self>) -> (Option<IdBytes>, Option<u32>, Option<[u8; 8]>) {
        match owner {
            Some(Self::Opening(open)) => (Some(*open.as_bytes()), None, None),
            Some(Self::Process(process)) => (
                None,
                Some(process.pid),
                Some(process.start_time.to_le_bytes()),
            ),
            Some(Self::Opened { open, process }) => (
                Some(*open.as_bytes()),
                Some(process.pid),
                Some(process.start_time.to_le_bytes()),
            ),
            None => (None, None, None),
        }
    }
}

/// A typed write submitted to the store's single writer.
#[derive(Debug, Clone)]
#[allow(
    clippy::large_enum_variant,
    reason = "`UpsertSession` is the most frequent write; boxing it would add an allocation to \
              every session write to save the 8 bytes `Session::handoff` added. `allow`, not \
              `expect`: the size gap crosses the lint's limit only in some feature sets"
)]
pub enum WriteCmd {
    /// Insert or update a project by id.
    UpsertProject(Project),
    /// Sets the persisted rank of several projects without replacing their rows.
    SetProjectRanks {
        /// Project ids and their new ranks, usually produced by `plan_move`.
        ranks: Vec<(ProjectId, i64)>,
    },
    /// Refuse the batch if the project has any extension approval.
    RequireNoProjectApprovals(ProjectId),
    /// Delete a project; fails with a constraint error while worktrees reference it.
    DeleteProject(ProjectId),
    /// Insert or update a worktree by id. On conflict, stored rank and group
    /// membership are kept so a stale full-row write cannot undo either.
    UpsertWorktree(Worktree),
    /// Sets the persisted rank of several worktrees without replacing their rows.
    SetWorktreeRanks {
        /// Worktree ids and their new ranks, usually produced by `plan_move`.
        ranks: Vec<(WorktreeId, i64)>,
    },
    /// One step of a group's lifecycle, atomically: upsert groups, change
    /// membership, rank worktrees, then delete groups.
    ApplyWorktreeGroups {
        /// Groups to insert or replace whole (`label_key` = `label.key()`, `sort_key` = `order_key()`).
        upsert: Vec<fleet_core::WorktreeGroup>,
        /// Membership changes: the worktree's new group, or None to take it out.
        /// Sets the `group_id` column and `$.group` (`json_set` / `json_remove`). A no-op for an unknown worktree.
        members: Vec<(fleet_core::WorktreeId, Option<fleet_core::WorktreeGroupId>)>,
        /// Worktree rank changes (`sort_key` and `$.rank`), as `SetWorktreeRanks` does.
        worktree_ranks: Vec<(fleet_core::WorktreeId, i64)>,
        /// Groups to delete.
        delete: Vec<fleet_core::WorktreeGroupId>,
    },
    /// Delete a worktree.
    DeleteWorktree(WorktreeId),
    /// Records where an attached worktree keeps its git state (see
    /// [`worktrees::git_attachments`](crate::worktrees::git_attachments)). A
    /// no-op for an unknown worktree; later `UpsertWorktree`s keep it.
    SetWorktreeGit {
        /// The worktree.
        id: WorktreeId,
        /// Canonical git common dir of the user's repository.
        common: PathBuf,
        /// Admin dir name under `<common>/worktrees/`, or `.` for the main
        /// checkout.
        admin: String,
    },
    /// Sets (`Some`) or clears (`None`) a worktree's label, in the row's JSON
    /// and its `label` column, leaving every other field as stored (so it
    /// cannot undo a concurrent state change the way re-writing a whole row
    /// could). A no-op for an unknown worktree.
    SetWorktreeLabel {
        /// The worktree.
        id: WorktreeId,
        /// The label, already validated by the caller.
        label: Option<WorktreeLabel>,
    },
    /// Sets (`true`) or clears (`false`) a worktree's pin (`$.pinned` of its
    /// JSON, removed when cleared), leaving every other field as stored, like
    /// [`WriteCmd::SetWorktreeLabel`]. A no-op for an unknown worktree.
    SetWorktreePinned {
        /// The worktree.
        id: WorktreeId,
        /// Pinned or not.
        pinned: bool,
    },
    /// Sets the branch a worktree's row records (`$.branch` of its JSON; the
    /// branch has no column), leaving every other field as stored, like
    /// [`WriteCmd::SetWorktreeLabel`]. For a row following the branch its
    /// checkout is on. A no-op for an unknown worktree.
    SetWorktreeBranch {
        /// The worktree.
        id: WorktreeId,
        /// Short branch name (`fleet/otter-k3vq`).
        branch: String,
    },
    /// Sets or clears only the comparison base in the worktree's JSON.
    SetWorktreeBase {
        /// Worktree to change.
        id: WorktreeId,
        /// Validated branch/ref; `None` restores default comparison.
        base_branch: Option<String>,
    },
    /// Insert or update a session by id.
    UpsertSession(Session),
    /// Confirm a saved ACP reference only if its qualified identity is free
    /// of other saved claims. Existing operation records are untouched.
    RepairAcpBinding(SessionId),
    /// Reserve an ACP dispatch before it has a native ID.
    ReserveAcpNew(NewReservation),
    /// Claim an existing-row open's returned key without publishing the row.
    StageAcpReopen(SessionId, OperationId, NativeKey),
    /// Release only the failed open's exact reservation.
    ReleaseAcpNew(SessionId, OperationId),
    /// Move the exact abandoned reservation into unknown-outcome evidence.
    AbandonAcpNew(SessionId, OperationId),
    /// Assert the exact row before publishing failed-open recovery in a batch.
    RequireAcpReopenGeneration(SessionId, [u8; 16]),
    /// Save a checked outgoing ACP binding alongside the handoff item.
    ArchiveAcpBinding(SessionId, ItemId),
    /// Drop ACP binding proofs whose history entry was evicted.
    PruneAcpArchives(SessionId),
    /// Replace the exact old row with a checked, restored archived binding.
    CommitAcpReturn {
        row: Session,
        row_generation: [u8; 16],
        left_at: ItemId,
        binding: NativeBinding,
    },
    /// Publish a new binding for a new or exactly matched existing row.
    CommitAcpOpen {
        /// Reservation consumed by publication.
        attempt: OperationId,
        /// Claimed identity returned by the agent.
        key: NativeKey,
        /// New row in that native store.
        row: Session,
    },
    /// Publish a delegated ACP New using its exact broker admission.
    CommitAcpLaunch {
        /// Reservation consumed by publication.
        attempt: OperationId,
        /// Checked identity returned by the agent.
        key: NativeKey,
        /// New row in that native store.
        row: Session,
        /// Main's writer-owned launch grant.
        admission: Box<crate::broker_delivery::LaunchAdmission>,
    },
    /// Compare and update an ACP operation independently of session row writes.
    ChangeAcpOperation {
        /// The native session identity.
        key: NativeKey,
        /// The conditional change to make.
        change: OperationChange,
    },
    /// Publish the final row and settle its matching pending close or detach.
    FinishAcpClose {
        /// Native identity being closed.
        key: NativeKey,
        /// Matching pending close or detach.
        attempt: OperationId,
        /// Final row for the same saved session and identity.
        row: Session,
        /// Confirmed success or observed failure.
        /// A native success must enter commit before the intent's reply deadline.
        outcome: std::result::Result<(), OperationFailure>,
    },
    /// Add the current process's monotonic cutoff to a native close success.
    AcpCloseCommitBefore {
        /// The live close-success write.
        close: Box<Self>,
        /// Latest entry to the store commit.
        deadline: Instant,
    },
    /// Publish an unused target identity and settle the matching source fork.
    CommitAcpFork {
        /// Native identity of the source.
        source: NativeKey,
        /// Matching pending source fork.
        attempt: OperationId,
        /// New target row in the same namespace.
        target: Session,
    },
    /// Commit a model-choice transition without overwriting other row fields.
    UpdateModelChoice {
        /// Version read before the transition; `None` is a legacy row.
        expected: Option<fleet_core::RequestId>,
        /// The new journal, wanted pair and hold.
        session: Box<Session>,
    },
    /// Persists or clears the active restart continuation, atomically batched
    /// with its session row. Removed automatically with the session.
    SetRestartTurn {
        /// The session.
        session: SessionId,
        /// The accepted continuation, or `None` when it ended.
        turn: Option<TurnId>,
    },
    /// Binds a newly written interruption to its exact promoted checkpoint.
    BindDispatchInterruption(SessionId, Option<TurnId>),
    /// Claims a restart continuation only if no earlier turn still owns the request.
    ClaimRestartTurn(SessionId, TurnId),
    /// Releases only a definitely refused restart continuation's claim.
    ReleaseRestartTurn(SessionId, TurnId),
    /// Delete the current session by id with its turns, items and delegation record.
    ///
    /// A deleted row's autonomy floor reads as `plan` from then on, so this
    /// lowers authority: the daemon's caller holds a cold lowering
    /// (`Credentials::cold_lowering` in `fleet-daemon`) from before this
    /// write until after it, as for any cold mode lowering.
    /// A caller which has observed an incarnation uses the broker's exact deletion
    /// command instead. No daemon path deletes a session today.
    DeleteSession(SessionId),
    /// Checkpoints a native history operation. Reports whether this created
    /// the checkpoint. An unresolved checkpoint keeps its original identity.
    BeginHistory(SessionId, Option<TurnId>),
    /// Creates a turnless marker without changing an earlier marker's owner.
    BeginTurnlessHistory(SessionId, HistoryMarkerOwner),
    /// Binds only the turnless marker made by this reopen to its process.
    BindTurnlessHistory(SessionId, OperationId, HistoryProcess),
    /// Preserves a fork fence after a history write could not be confirmed.
    MarkHistoryWriteFailed(SessionId, Option<TurnId>, HistoryWriteFailure),
    /// Preserves a turnless write failure with its process provenance.
    MarkTurnlessHistoryWriteFailed(SessionId, HistoryWriteFailure, HistoryMarkerOwner),
    /// Records that retrying the original end completed Fleet's transcript.
    ConfirmHistoryTranscript(SessionId, TurnId),
    /// Settles a matching local end without clearing any write failure.
    EndHistoryTurn(SessionId, TurnId),
    /// Restores the checkpoint after a definite pre-dispatch refusal.
    RestoreHistoryTurn(SessionId, TurnId),
    /// Records native acceptance after a matching start event.
    ConfirmHistoryStart(SessionId, TurnId),
    /// Records that the process for a matching dispatch has exited.
    ConfirmHistoryExit(SessionId, TurnId),
    /// Records exit only for a matching process or unbound opening nonce.
    ConfirmTurnlessHistoryExit {
        /// Session whose marker is being certified.
        session: SessionId,
        /// The actor's observed process, opening nonce, or both.
        owner: Option<HistoryMarkerOwner>,
        /// Reject a missing match when this actor recorded a marker failure.
        required: bool,
    },
    /// The restart sweep proved that all previous processes are gone.
    ConfirmRestartHistoryExit(crate::dispatch_repair::CheckpointStamp, RequestId),
    /// Inserts an admitted dispatch's checkpoint, even if its first write failed.
    PromoteDispatch(SessionId, TurnId, RequestId, bool),
    /// Checks exact checkpoint revisions inside the writer transaction before any write.
    GuardHistory(Vec<crate::dispatch_repair::CheckpointStamp>, Box<Self>),
    /// Records native closure for exactly this pending turn, independently of exit.
    ConfirmHistoryClosure(SessionId, TurnId),
    /// Marks a non-live checkpoint with completed but unconfirmed teardown as repairable.
    MarkDispatchBlocked(SessionId, TurnId),
    /// Reassess old eligibility before accepting requests after startup.
    ResetDispatchAssessment(bool),
    /// Records or supersedes teardown-only attribution with the terminal state write.
    SetDispatchFailure(SessionId, Option<TurnId>),
    /// Retires the confirmed revision and audits the local principal; the flag permits parking.
    RepairDispatch(crate::dispatch_repair::Revision, RequestId, u32, bool),
    /// Clears only this repair fence, after native history agreement was proved.
    ClearDispatchRepairFence(crate::dispatch_repair::Revision),
    /// Records a matching dispatch whose acceptance could not be confirmed.
    RecordUnconfirmedDispatch(SessionId, TurnId),
    /// With exit proof, clears a reconciled end-write fence or keeps a turnless fence.
    FinishDispatchRecovery(SessionId, TurnId, Option<LastTurn>),
    /// Clears a turnless native history checkpoint after settlement.
    SettleHistory(SessionId),
    /// Settles this turn and any stale turnless marker at its confirmed native end.
    SettleCleanHistory(SessionId, TurnId),
    /// Records an unpublished child before asking its harness to open it.
    ReserveFork {
        /// The private fork session.
        child: SessionId,
        /// The source session.
        source: SessionId,
        /// The route prepared for the fork, or `None` for native sign-in.
        endpoint: Option<EndpointId>,
    },
    /// Reserves a fork only while the source still owns its prepared conversation.
    ReserveCheckedFork {
        child: SessionId,
        source: SessionId,
        endpoint: Option<EndpointId>,
        harness: fleet_core::model::HarnessRef,
        native_id: String,
    },
    /// Journals the private actor life before opening the native fork.
    StageForkLife(SessionId, uuid::Uuid),
    /// Records a known native child for cleanup.
    RecordForkNative(SessionId, NativeRef),
    /// Records reap proof for the dedicated process of the matching native child.
    ConfirmForkReap(SessionId, String),
    /// Records a staged copy in the same transaction as its transcript.
    RecordForkCommit(SessionId),
    /// Ties the unopened child reservation to the exact source intent before dispatch.
    ReserveAcpForkOpen {
        child: SessionId,
        source: NativeKey,
        attempt: OperationId,
    },
    /// Claims the returned key before the provisional child can attach or replay.
    CheckAcpForkTarget {
        child: SessionId,
        source: NativeKey,
        attempt: OperationId,
        target: NativeKey,
    },
    /// Checks the source fork intent and binds it to the private copy receipt.
    RecordAcpForkCommit {
        child: SessionId,
        source: NativeKey,
        attempt: OperationId,
        target: NativeKey,
    },
    /// Checks ownership of a late reply for cleanup only, without committing a copy.
    ClaimLateAcpFork {
        child: SessionId,
        source: NativeKey,
        attempt: OperationId,
        target: NativeKey,
    },
    /// Registers a staged fork, publishes its inputs and removes its reservation.
    PublishFork {
        session: Session,
        life_operation: Option<uuid::Uuid>,
    },
    /// Publishes a private ACP copy and settles only its original source intent.
    PublishAcpFork {
        session: Session,
        life_operation: Option<uuid::Uuid>,
        source: NativeKey,
        attempt: OperationId,
    },
    /// Removes the reservation when an unpublished child is cleaned up.
    FinishFork(SessionId),
    /// Finishes an unpublished fork after proof for its matching child id.
    FinishDiscardedFork(SessionId, String),
    /// Journals the exact Close dispatch of a checked, unpublished ACP child.
    ChangeAcpForkDiscard {
        child: SessionId,
        attempt: OperationId,
        target: NativeKey,
        change: crate::forks::AcpDiscardChange,
    },
    /// Requires a settled source row at the expected turn within a fork batch.
    CheckForkSource {
        /// The source session.
        session: SessionId,
        /// The durable native turn in the snapshot used for native open.
        through: TurnId,
        /// The native source identity used to open the child.
        native_id: String,
    },
    /// Copies ended turns through the specified boundary, their items and
    /// input records, and turnless items from `from` to `to`. A reserved
    /// fork's input records stay private until registration.
    /// Copied positions follow any destination preamble. The copy omits the
    /// source creation entry and all label history. Existing ids in the
    /// destination keep their rows.
    CopyTranscript(TranscriptCopy),
    /// Records that the session has published events up to `seq` (never
    /// lowers the stored value), so a later actor numbers its events above
    /// it whatever the wall clock says. A no-op for an unknown session.
    SetSessionEventSeq {
        /// The session.
        session: SessionId,
        /// Highest event sequence number published so far.
        seq: u64,
    },
    /// Insert or update a turn.
    UpsertTurn(TurnRecord),
    ConfirmPersonStart(SessionId, TurnId),
    RefusePersonStart(SessionId, TurnId),
    /// Insert an accepted turn before its first event. No-op if already recorded.
    RecordAcceptedTurn(SessionId, TurnId),
    /// Insert or update a transcript item; an update keeps the item's `seq`.
    ///
    /// `seq` is strictly increasing per session in commit order and never
    /// duplicated, but may have gaps when a write is rolled back. A new item
    /// gets `item.order` as its `seq` when that is above every `seq` the
    /// session has (the session actor numbers first appearances itself so
    /// the number it published matches the stored one); otherwise, and when
    /// `order` is `None`, the next free number. `order` is not stored in the
    /// item body.
    UpsertItem {
        /// Owning session.
        session: SessionId,
        /// The full item entity.
        item: Item,
    },
    /// [`WriteCmd::UpsertItem`] for the user item that started its turn: in
    /// the same transaction, the turn's record names this item as its user
    /// message (`turns.user_item`), unless an earlier write named one (first
    /// wins). A failed write names nothing. The turn's record must exist (it
    /// is written when the turn starts); an item without a turn names nothing.
    UpsertTurnPrompt {
        /// Owning session.
        session: SessionId,
        /// The user item that started its turn.
        item: Item,
    },
    /// Names `turn` by `item` as its user message after the item is stored:
    /// the proof that it is the turn's prompt came after its write (a harness
    /// that names its user item itself). The same rule as
    /// [`WriteCmd::UpsertTurnPrompt`] (first wins, a turn whose start was
    /// recorded), and only if the item is stored for that session and turn:
    /// it is never invented.
    NameTurn {
        /// Owning session.
        session: SessionId,
        /// The turn.
        turn: TurnId,
        /// Its prompt item.
        item: ItemId,
    },
    /// Removes the session row's open-question count (zero), leaving every
    /// other field as stored: an actor that stops without its terminal row
    /// write must not leave questions counted.
    ClearOpenQuestions(SessionId),
    /// Backfill an item without replacing an existing transcript entry.
    InsertItem {
        /// Owning session.
        session: SessionId,
        /// Item to add.
        item: Item,
    },
    /// Records an input a harness accepted (`turn_inputs`): fleet's own
    /// record of what it sent, placed after item `after_seq`.
    RecordInput {
        /// Owning session.
        session: SessionId,
        /// The session's event seq when the input was sent.
        after_seq: u64,
        /// Its send order among records at `after_seq` (the caller's: proofs
        /// can arrive out of send order). A taken `n` keeps the first row.
        n: u64,
        /// What was sent, with each block's origin.
        input: fleet_core::handoff::SentInput,
    },
    /// Insert or update a delegation by child id.
    UpsertDelegation(Delegation),
    /// Apply one durable broker delivery operation.
    BrokerDelivery(Box<crate::broker_delivery::Write>),
    /// Insert or update an operation by id.
    UpsertOperation(Operation),
    /// Insert or update an endpoint profile by id.
    UpsertEndpointProfile(EndpointProfile),
    /// Delete an endpoint profile.
    DeleteEndpointProfile(fleet_core::EndpointId),
    /// Insert or update a catalog plugin by name.
    UpsertPlugin(PluginEntry),
    SaveExtensionState(SessionId, String, crate::plugins::ExtensionState),
    DeletePluginAndLists(String),
    /// Delete a catalog plugin.
    DeletePlugin(String),
    /// Insert an MCP server, or replace it only when its current revision matches.
    ///
    /// `expected_revision: None` is insert-only; `Some` performs a
    /// compare-and-swap update. A zero row count means the precondition failed.
    PutMcpServer {
        /// Catalog entry; config is JSON, timestamps and revision are columns,
        /// and status is derived when read.
        entry: McpServerEntry,
        /// Required revision for replacement, or `None` to require absence.
        expected_revision: Option<u64>,
    },
    /// Delete an MCP server by its validated catalog name.
    DeleteMcpServer(McpServerName),
    /// Insert or replace a scheduled send by id. Its session must exist.
    PutScheduledSend(Box<ScheduledSend>),
    /// Delete the scheduled sends in a final state (sent, failed, cancelled)
    /// that last changed before `before`.
    PruneScheduledSends {
        /// Records that changed at or after this are kept.
        before: Timestamp,
    },
    DiscardPendingCopies,
    /// Set the plugin selection of a session or project.
    PutPluginSelection {
        /// Whose selection.
        scope: SelectionScope,
        /// The selection.
        record: SelectionRecord,
    },
    InsertPluginSelection {
        scope: SelectionScope,
        record: SelectionRecord,
    },
    UpdatePluginSelection {
        scope: SelectionScope,
        record: SelectionRecord,
        required: bool,
    },
    /// Delete the plugin selection of a session or project.
    DeletePluginSelection(SelectionScope),
    AgentJob(SessionId, String, serde_json::Value),
    /// Set a key-value entry.
    PutKv {
        /// Key.
        key: String,
        /// Value bytes.
        value: Vec<u8>,
    },
    /// Remove a key-value entry.
    DeleteKv(String),
    /// Refuse the batch unless a metadata entry still has the expected value.
    RequireKvValue(String, Vec<u8>),
    /// Replace an existing metadata value only if it still matches.
    ReplaceKvValue {
        /// Metadata key.
        key: String,
        /// Expected value.
        expected: Vec<u8>,
        /// Replacement value.
        value: Vec<u8>,
    },
    /// Queue one Canopy telemetry-ingest request body, then trim that origin
    /// to its newest [`MAX_ROWS_PER_ORIGIN`](crate::canopy_outbox::MAX_ROWS_PER_ORIGIN) rows.
    PutCanopyOutbox(Box<crate::canopy_outbox::CanopyOutboxRow>),
    /// Record a failed delivery of one outbox row.
    RetryCanopyOutbox {
        /// The row.
        id: [u8; 16],
        /// Consecutive server errors so far.
        rejections: u32,
        /// Not retried before this time.
        not_before: Timestamp,
    },
    /// Delete one outbox row (accepted, refused for good, or abandoned).
    DeleteCanopyOutbox {
        /// The row.
        id: [u8; 16],
    },
    /// Delete an origin's outbox rows, except those of `keep_account`.
    ClearCanopyOutbox {
        /// The origin key.
        origin: String,
        /// The one account whose rows stay; `None` deletes them all.
        keep_account: Option<String>,
    },
    /// Create an active watch, after the admission limits (refused with
    /// [`StoreError::Exhausted`]). At a limit it first reclaims that
    /// watcher's oldest ended watch that retention lets go (README D5).
    ///
    /// Contract for the caller: `watch.created_at` comes from the daemon
    /// clock, because admission uses it as the current time.
    CreateWatch {
        /// The watch; its state must be active.
        watch: Box<fleet_core::watch::Watch>,
        /// Its (watch, root) memberships now: the roots of a `trees` scope,
        /// the current trees of a project or group scope.
        members: u32,
    },
    /// End an active watch (a no-op with zero rows when it is not active):
    /// log its `ended` event, and move its unclaimed events, the `ended`
    /// event and the events of its pending batches into one new pending
    /// final batch; those pending batches become cancelled. Failed and
    /// sending batches keep their events.
    EndWatch {
        /// The watch.
        watch: fleet_core::WatchId,
        /// Why it ends.
        reason: fleet_core::watch::WatchEndReason,
        /// When.
        at: Timestamp,
        /// Id of the final batch.
        final_batch: fleet_core::WatchBatchId,
        /// The `ended` event's line.
        line: String,
    },
    /// One detection tick, atomically: its new events (skipping keys the
    /// watch ever logged, also after prune, and counting events past a row
    /// limit in the overflow row), its tree observations, and the watch's
    /// generation. Writes nothing and is refused with [`StoreError::Refused`]
    /// when the watch is not active, the generation is lower than the
    /// stored one, or an event is `overflow` or `ended` (store-only kinds);
    /// and with [`StoreError::Exhausted`] when it grows the watch past 512
    /// trees or its watcher or the daemon past a membership cap.
    ///
    /// Contract for the engine: `members` becomes the count of the watch's
    /// tree rows, so it keeps one tree row for each member tree.
    ApplyWatchTick(Box<crate::watches::WatchTick>),
    /// Create a `sending` batch and claim into it the watch's unclaimed
    /// events up to `through_seq`, atomically. `announces` are failed
    /// batches whose ranges its notice names; they count as announced once
    /// this batch is delivered.
    ClaimWatchBatch {
        /// The new batch.
        batch: fleet_core::WatchBatchId,
        /// The watch.
        watch: fleet_core::WatchId,
        /// Highest seq claimed.
        through_seq: u64,
        /// Failed batches it names.
        announces: Vec<fleet_core::WatchBatchId>,
        /// When.
        at: Timestamp,
    },
    /// Move a batch from `from` to `to`. An illegal move is refused with
    /// [`StoreError::Refused`]; a batch not in `from` is left as it is
    /// (zero rows). A move to `sending` counts an attempt; a move to
    /// `delivered` marks the failed batches it names as announced. A move
    /// back to `pending` of a batch whose watch has ended moves its events
    /// into the watch's pending final batch and cancels it (README D4).
    MoveWatchBatch {
        /// The batch.
        batch: fleet_core::WatchBatchId,
        /// Its expected state.
        from: fleet_core::watch::WatchBatchState,
        /// Its new state.
        to: fleet_core::watch::WatchBatchState,
        /// The turn the send started or steered.
        turn: Option<TurnId>,
        /// Why it failed or waits (`None` clears it).
        error: Option<fleet_core::watch::WatchBatchError>,
        /// On a move to `sending`: failed batches of the same watch that this
        /// notice names (as for [`WriteCmd::ClaimWatchBatch`]).
        announces: Vec<fleet_core::WatchBatchId>,
        /// When.
        at: Timestamp,
    },
    /// Record that a watcher session was deleted or failed: its watches'
    /// rows are pruned 7 days later, whatever they hold (README D5).
    MarkWatcherGone {
        /// The watcher.
        watcher: SessionId,
        /// When.
        at: Timestamp,
    },
    /// At start: every `sending` batch becomes `failed` (`daemon_stopped`);
    /// its events stay claimed and are never sent again.
    FailSendingWatchBatches {
        /// When.
        at: Timestamp,
    },
    /// Delete what watch retention (README D5) allows at `now`: events of
    /// batches delivered or cancelled 7 days ago, of failed batches
    /// announced 7 days ago, those batches, and ended watches with no rows
    /// left to keep (or whose watcher was lost 7 days ago).
    /// Unclaimed, pending, sending and unannounced rows are never deleted.
    PruneWatches {
        /// The current time.
        now: Timestamp,
    },
    /// Several commands applied atomically: all or none, with one ack.
    Batch(Vec<WriteCmd>),
    BatchOneRowEach(Vec<WriteCmd>),
}

/// Result of a successfully applied command.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteOutcome {
    /// Rows inserted, updated or deleted (summed over a `Batch`).
    pub rows: u64,
}

type IdBytes = [u8; 16];

/// A transcript copy prepared by [`crate::Store::prepare_transcript_copy`].
#[derive(Debug, Clone)]
pub struct TranscriptCopy {
    from: IdBytes,
    to: IdBytes,
    through: Option<IdBytes>,
    boundary: Option<i64>,
    label_ids: String,
}

#[derive(Debug)]
pub(crate) struct PreparedWorktreeGroup {
    id: String,
    project: IdBytes,
    label_key: String,
    sort_key: i64,
    created_at: i64,
    data: String,
}

#[derive(Debug)]
pub(crate) enum ForkOwnershipStep {
    Check,
    Copy,
    Late,
}

/// A command with every payload already encoded.
#[derive(Debug)]
pub(crate) enum Op {
    Guarded(Box<GuardedOp>),
    UpsertProject {
        id: IdBytes,
        slug: String,
        name: String,
        local_repo: Option<String>,
        data: String,
        created_at: i64,
    },
    SetProjectRanks(Vec<(IdBytes, i64)>),
    RequireNoProjectApprovals(IdBytes),
    DeleteProject(IdBytes),
    UpsertWorktree {
        id: IdBytes,
        project: IdBytes,
        slug: String,
        state: &'static str,
        origin: &'static str,
        label: Option<String>,
        data: String,
        created_at: i64,
    },
    ApplyWorktreeGroups {
        upsert: Vec<PreparedWorktreeGroup>,
        members: Vec<(IdBytes, Option<String>)>,
        worktree_ranks: Vec<(IdBytes, i64)>,
        delete: Vec<String>,
    },
    SetWorktreeRanks(Vec<(IdBytes, i64)>),
    DeleteWorktree(IdBytes),
    SetWorktreeGit {
        id: IdBytes,
        common: String,
        admin: String,
    },
    SetWorktreeLabel {
        id: IdBytes,
        label: Option<String>,
    },
    SetWorktreePinned {
        id: IdBytes,
        pinned: bool,
    },
    SetWorktreeBranch {
        id: IdBytes,
        branch: String,
    },
    SetWorktreeBase {
        id: IdBytes,
        base_branch: Option<String>,
    },
    UpsertSession {
        id: IdBytes,
        parent: Option<IdBytes>,
        root: IdBytes,
        project: Option<IdBytes>,
        worktree: Option<IdBytes>,
        harness: &'static str,
        state: &'static str,
        data: String,
        created_at: i64,
        last_active_at: i64,
        tab_order: i64,
        hidden: bool,
        interrupted_at: Option<i64>,
    },
    UpdateModelChoice {
        id: IdBytes,
        expected: Option<String>,
        journal: String,
        model: Option<String>,
        effort: Option<String>,
        hold: String,
    },
    SetRestartTurn {
        session: IdBytes,
        turn: Option<IdBytes>,
    },
    BindDispatchInterruption(IdBytes, Option<IdBytes>),
    ClaimRestartTurn(IdBytes, IdBytes),
    ReleaseRestartTurn(IdBytes, IdBytes),
    DeleteSession(IdBytes),
    RepairAcpBinding(SessionId),
    ReserveAcpNew(NewReservation),
    StageAcpReopen(SessionId, OperationId, NativeKey),
    ReleaseAcpNew(SessionId, OperationId),
    AbandonAcpNew(SessionId, OperationId),
    RequireAcpReopenGeneration(SessionId, [u8; 16]),
    ArchiveAcpBinding(SessionId, ItemId),
    PruneAcpArchives(SessionId),
    CommitAcpReturn {
        session: SessionId,
        row: Box<Self>,
        row_generation: [u8; 16],
        left_at: ItemId,
        binding: NativeBinding,
    },
    CommitAcpOpen {
        attempt: OperationId,
        key: NativeKey,
        session: SessionId,
        endpoint: Option<fleet_core::EndpointId>,
        row: Box<Self>,
        created: Option<Box<Self>>,
    },
    BeginHistory(IdBytes, Option<IdBytes>, Option<HistoryMarkerOwner>),
    BindTurnlessHistory(IdBytes, IdBytes, HistoryProcess),
    MarkHistoryWriteFailed(
        IdBytes,
        Option<IdBytes>,
        HistoryWriteFailure,
        Option<HistoryMarkerOwner>,
    ),
    ConfirmHistoryTranscript(IdBytes, IdBytes),
    EndHistoryTurn(IdBytes, IdBytes),
    RestoreHistoryTurn(IdBytes, IdBytes),
    ConfirmHistoryStart(IdBytes, IdBytes),
    ConfirmHistoryExit(IdBytes, IdBytes),
    ConfirmTurnlessHistoryExit(IdBytes, Option<HistoryMarkerOwner>, bool),
    ConfirmRestartHistoryExit(crate::dispatch_repair::CheckpointStamp, RequestId),
    PromoteDispatch(IdBytes, IdBytes, IdBytes, bool),
    GuardHistory(Vec<crate::dispatch_repair::CheckpointStamp>, Box<Op>),
    ConfirmHistoryClosure(IdBytes, IdBytes),
    MarkDispatchBlocked(IdBytes, IdBytes),
    ResetDispatchAssessment(bool),
    SetDispatchFailure(IdBytes, Option<IdBytes>),
    RepairDispatch(crate::dispatch_repair::Revision, RequestId, u32, bool),
    ClearDispatchRepairFence(crate::dispatch_repair::Revision),
    RecordUnconfirmedDispatch(IdBytes, IdBytes),
    FinishDispatchRecovery(IdBytes, IdBytes, Option<(TurnId, String)>),
    SettleHistory(IdBytes),
    SettleCleanHistory(IdBytes, IdBytes),
    ReserveFork(IdBytes, IdBytes, Option<String>, Option<(String, String)>),
    StageForkLife(IdBytes, uuid::Uuid),
    RecordForkNative(IdBytes, String),
    ConfirmForkReap(IdBytes, String),
    RecordForkCommit(IdBytes),
    ReserveAcpForkOpen {
        child: SessionId,
        source: NativeKey,
        attempt: OperationId,
    },
    RecordAcpForkOwnership {
        child: SessionId,
        source: NativeKey,
        attempt: OperationId,
        target: NativeKey,
        step: ForkOwnershipStep,
    },
    PublishFork(IdBytes, Option<uuid::Uuid>, Box<Op>),
    PublishAcpFork {
        child: SessionId,
        source: NativeKey,
        attempt: OperationId,
        target: NativeKey,
        publish: Box<Op>,
    },
    FinishFork(IdBytes),
    FinishDiscardedFork(IdBytes, String),
    ChangeAcpForkDiscard {
        child: SessionId,
        attempt: OperationId,
        target: NativeKey,
        change: crate::forks::AcpDiscardChange,
    },
    ChangeAcpOperation {
        key: NativeKey,
        change: OperationChange,
    },
    FinishAcpClose {
        key: NativeKey,
        attempt: OperationId,
        session: SessionId,
        row: Box<Self>,
        outcome: std::result::Result<(), OperationFailure>,
    },
    AcpCloseCommitBefore {
        close: Box<Self>,
        deadline: Instant,
    },
    CommitAcpFork {
        source: NativeKey,
        attempt: OperationId,
        target_key: NativeKey,
        target_session: SessionId,
        row: Box<Self>,
    },
    CheckForkSource {
        session: IdBytes,
        through: IdBytes,
        native_id: String,
    },
    CopyTranscript(TranscriptCopy),
    SetSessionEventSeq {
        session: IdBytes,
        seq: i64,
    },
    UpsertTurn {
        session: IdBytes,
        turn: IdBytes,
        started_at: i64,
        ended_at: Option<i64>,
        outcome: Option<String>,
        token_usage: Option<String>,
        native_end: Option<String>,
    },
    RecordAcceptedTurn(IdBytes, IdBytes, i64),
    PersonStart(IdBytes, IdBytes, bool),
    RecordInput {
        session: IdBytes,
        after_seq: i64,
        n: i64,
        turn: IdBytes,
        echo: IdBytes,
        data: Vec<u8>,
    },
    NameTurn {
        session: IdBytes,
        turn: IdBytes,
        item: IdBytes,
    },
    ClearOpenQuestions(IdBytes),
    UpsertItem {
        session: IdBytes,
        item: IdBytes,
        insert_only: bool,
        /// Name the item's turn by this item (see `WriteCmd::UpsertTurnPrompt`).
        names_turn: bool,
        turn: Option<IdBytes>,
        /// Requested `seq` for a new item (`None` = next free).
        seq: Option<i64>,
        /// Digest of the blob holding the tool output, if any.
        blob: Option<String>,
        data: Vec<u8>,
        updated_at: i64,
    },
    UpsertDelegation {
        child: IdBytes,
        parent: IdBytes,
        root: IdBytes,
        status: String,
        generation: u32,
        terminal: bool,
        notified: bool,
        data: String,
        updated_at: i64,
    },
    BrokerDelivery(Box<crate::broker_delivery::Prepared>),
    UpsertOperation {
        id: IdBytes,
        kind: String,
        key: Option<String>,
        state: &'static str,
        data: String,
        created_at: i64,
        updated_at: i64,
    },
    UpsertEndpointProfile {
        id: IdBytes,
        name: String,
        data: String,
    },
    DeleteEndpointProfile(IdBytes),
    UpsertPlugin {
        name: String,
        data: String,
        added_at: i64,
    },
    DeletePlugin(String, bool),
    SaveExtensionState(SessionId, String, crate::plugins::ExtensionState, [u8; 32]),
    PutMcpServer {
        name: String,
        data: String,
        revision: i64,
        created_at: i64,
        updated_at: i64,
        expected_revision: Option<i64>,
    },
    DeleteMcpServer(String),
    PutScheduledSend {
        id: IdBytes,
        session: IdBytes,
        state: &'static str,
        due_at: i64,
        updated_at: i64,
        data: String,
    },
    PruneScheduledSends(i64),
    DiscardPendingCopies,
    PutPluginSelection {
        scope: &'static str,
        id: IdBytes,
        data: String,
        updated_at: i64,
    },
    InsertPluginSelection {
        scope: SelectionScope,
        data: String,
        updated_at: i64,
    },
    UpdatePluginSelection {
        scope: SelectionScope,
        data: String,
        updated_at: i64,
        required: bool,
        affected: Option<std::sync::Arc<parking_lot::Mutex<Vec<SessionId>>>>,
    },
    DeletePluginSelection {
        scope: &'static str,
        id: IdBytes,
    },
    AgentJob(SessionId, String, String, bool),
    PutKv {
        key: String,
        value: Vec<u8>,
    },
    DeleteKv(String),
    RequireKvValue(String, Vec<u8>),
    ReplaceKvValue {
        key: String,
        expected: Vec<u8>,
        value: Vec<u8>,
    },
    PutCanopyOutbox(Box<crate::canopy_outbox::CanopyOutboxRow>),
    RetryCanopyOutbox {
        id: IdBytes,
        rejections: u32,
        not_before: i64,
    },
    DeleteCanopyOutbox(IdBytes),
    ClearCanopyOutbox {
        origin: String,
        keep_account: Option<String>,
    },
    Watch(crate::watches::WatchOp),
    Batch(Vec<Op>),
    BatchOneRowEach(Vec<Op>),
}

/// Names `turn` by `item` as its user message, unless it already has one
/// (first wins) or its start was never recorded; runs inside the item's own
/// write (see `WriteCmd::UpsertTurnPrompt`).
fn name_turn(
    conn: &Connection,
    session: &IdBytes,
    turn: Option<&IdBytes>,
    item: &IdBytes,
) -> Result<()> {
    if let Some(turn) = turn {
        conn.prepare_cached(
            "UPDATE turns SET user_item = ?3 \
             WHERE session_id = ?1 AND turn_id = ?2 AND user_item IS NULL \
             AND start_recorded = 1",
        )?
        .execute(params![session, turn, item])?;
    }
    Ok(())
}

fn harness_tag(kind: fleet_core::model::HarnessKind) -> &'static str {
    use fleet_core::model::HarnessKind;
    match kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "acp",
        HarnessKind::Fake => "fake",
    }
}

pub(crate) fn delegation_status_tag(status: fleet_core::model::DelegationStatus) -> &'static str {
    use fleet_core::model::DelegationStatus;
    match status {
        DelegationStatus::Queued => "queued",
        DelegationStatus::Running => "running",
        DelegationStatus::Completed => "completed",
        DelegationStatus::Failed => "failed",
        DelegationStatus::Stopped => "stopped",
    }
}

fn sqlite_revision(revision: u64) -> Result<i64> {
    i64::try_from(revision)
        .map_err(|_| StoreError::Serde("MCP server revision exceeds SQLite's integer range".into()))
}

impl WriteCmd {
    /// Writes a new session and its initial transcript items together.
    #[must_use]
    pub fn create_session(row: Session) -> Self {
        let items = Self::session_creation_items(&row);
        Self::Batch(vec![Self::UpsertSession(row), items])
    }

    fn session_creation_items(row: &Session) -> Self {
        let session = row.id;
        let created = Self::UpsertItem {
            session,
            item: Item::session_created(session, row.created_at),
        };
        match Item::session_labels_on_create(row) {
            Some(item) => Self::Batch(vec![created, Self::UpsertItem { session, item }]),
            None => created,
        }
    }

    /// Encodes the command for the writer. Nested batches are flattened.
    pub(crate) fn prepare(self, now: Timestamp) -> Result<Op> {
        let check_each = matches!(self, Self::BatchOneRowEach(_));
        Ok(match self {
            Self::UpsertProject(p) => Op::UpsertProject {
                id: *p.id.as_bytes(),
                slug: p.slug.to_string(),
                name: p.name.to_string(),
                local_repo: p
                    .local_repo
                    .as_ref()
                    .map(|r| r.to_string_lossy().into_owned()),
                data: serde_json::to_string(&p)?,
                created_at: p.created_at.as_millis(),
            },
            Self::SetProjectRanks { ranks } => Op::SetProjectRanks(
                ranks
                    .into_iter()
                    .map(|(id, rank)| (*id.as_bytes(), rank))
                    .collect(),
            ),
            Self::RequireNoProjectApprovals(id) => Op::RequireNoProjectApprovals(*id.as_bytes()),
            Self::DeleteProject(id) => Op::DeleteProject(*id.as_bytes()),
            Self::UpsertWorktree(w) => Op::UpsertWorktree {
                id: *w.id.as_bytes(),
                project: *w.project_id.as_bytes(),
                slug: w.slug.to_string(),
                state: worktree_state_tag(&w.state),
                origin: if w.origin.is_attached() {
                    "attached"
                } else {
                    "owned"
                },
                label: w.label.as_ref().map(|l| l.as_str().to_owned()),
                data: serde_json::to_string(&w)?,
                created_at: w.created_at.as_millis(),
            },
            Self::SetWorktreeRanks { ranks } => Op::SetWorktreeRanks(
                ranks
                    .into_iter()
                    .map(|(id, rank)| (*id.as_bytes(), rank))
                    .collect(),
            ),
            Self::ApplyWorktreeGroups {
                upsert,
                members,
                worktree_ranks,
                delete,
            } => Op::ApplyWorktreeGroups {
                upsert: upsert
                    .into_iter()
                    .map(|group| {
                        Ok(PreparedWorktreeGroup {
                            id: group.id.to_string(),
                            project: *group.project_id.as_bytes(),
                            label_key: group.label.key(),
                            sort_key: group.order_key(),
                            created_at: group.created_at.as_millis(),
                            data: serde_json::to_string(&group)?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
                members: members
                    .into_iter()
                    .map(|(worktree, group)| (*worktree.as_bytes(), group.map(|id| id.to_string())))
                    .collect(),
                worktree_ranks: worktree_ranks
                    .into_iter()
                    .map(|(worktree, rank)| (*worktree.as_bytes(), rank))
                    .collect(),
                delete: delete.into_iter().map(|id| id.to_string()).collect(),
            },
            Self::DeleteWorktree(id) => Op::DeleteWorktree(*id.as_bytes()),
            Self::SetWorktreeLabel { id, label } => Op::SetWorktreeLabel {
                id: *id.as_bytes(),
                label: label.map(|l| l.as_str().to_owned()),
            },
            Self::SetWorktreePinned { id, pinned } => Op::SetWorktreePinned {
                id: *id.as_bytes(),
                pinned,
            },
            Self::SetWorktreeBranch { id, branch } => Op::SetWorktreeBranch {
                id: *id.as_bytes(),
                branch,
            },
            Self::SetWorktreeBase { id, base_branch } => Op::SetWorktreeBase {
                id: *id.as_bytes(),
                base_branch,
            },
            Self::SetWorktreeGit { id, common, admin } => Op::SetWorktreeGit {
                id: *id.as_bytes(),
                common: common.to_string_lossy().into_owned(),
                admin,
            },
            Self::UpsertSession(mut s) => Op::UpsertSession {
                id: *s.id.as_bytes(),
                parent: s.parent.map(|p| *p.as_bytes()),
                root: *s.root.as_bytes(),
                project: s.project_id.map(|p| *p.as_bytes()),
                worktree: s.worktree_id.map(|w| *w.as_bytes()),
                harness: harness_tag(s.harness.kind),
                state: SessionStateTag::from(&s.state).as_str(),
                data: {
                    // Background work is the live agent's, not the session's:
                    // a row read after a restart must not claim it.
                    s.background.clear();
                    serde_json::to_string(&s)?
                },
                created_at: s.created_at.as_millis(),
                last_active_at: s.last_active_at.as_millis(),
                tab_order: s.tab_order,
                hidden: s.hidden,
                interrupted_at: s
                    .interrupted
                    .as_ref()
                    .map(|interruption| interruption.at.as_millis()),
            },
            Self::UpdateModelChoice { expected, session } => Op::UpdateModelChoice {
                id: *session.id.as_bytes(),
                expected: expected.map(|version| version.to_string()),
                journal: serde_json::to_string(&session.model_choice)?,
                model: session.model.map(Into::into),
                effort: session.reasoning_effort.map(Into::into),
                hold: serde_json::to_string(&session.model_hold)?,
            },
            Self::SetRestartTurn { session, turn } => Op::SetRestartTurn {
                session: *session.as_bytes(),
                turn: turn.map(|id| *id.as_bytes()),
            },
            Self::BindDispatchInterruption(session, turn) => {
                Op::BindDispatchInterruption(*session.as_bytes(), turn.map(|id| *id.as_bytes()))
            }
            Self::ClaimRestartTurn(session, turn) => {
                Op::ClaimRestartTurn(*session.as_bytes(), *turn.as_bytes())
            }
            Self::ReleaseRestartTurn(session, turn) => {
                Op::ReleaseRestartTurn(*session.as_bytes(), *turn.as_bytes())
            }
            Self::DeleteSession(id) => Op::DeleteSession(*id.as_bytes()),
            Self::RepairAcpBinding(id) => Op::RepairAcpBinding(id),
            Self::ReserveAcpNew(reservation) => Op::ReserveAcpNew(reservation),
            Self::StageAcpReopen(session, attempt, key) => {
                Op::StageAcpReopen(session, attempt, key)
            }
            Self::ReleaseAcpNew(session, attempt) => Op::ReleaseAcpNew(session, attempt),
            Self::AbandonAcpNew(session, attempt) => Op::AbandonAcpNew(session, attempt),
            Self::RequireAcpReopenGeneration(session, generation) => {
                Op::RequireAcpReopenGeneration(session, generation)
            }
            Self::ArchiveAcpBinding(session, left_at) => Op::ArchiveAcpBinding(session, left_at),
            Self::PruneAcpArchives(session) => Op::PruneAcpArchives(session),
            Self::CommitAcpReturn {
                row,
                row_generation,
                left_at,
                binding,
            } => {
                acp_lifecycle::validate_publication(&row, &binding.key)?;
                acp_lifecycle::require_route(&binding.key, row.endpoint)?;
                if row.endpoint != binding.endpoint {
                    return Err(StoreError::Refused(
                        "ACP return does not match the archived endpoint".into(),
                    ));
                }
                Op::CommitAcpReturn {
                    session: row.id,
                    row: Box::new(Self::UpsertSession(row).prepare(now)?),
                    row_generation,
                    left_at,
                    binding,
                }
            }
            Self::CommitAcpOpen { attempt, key, row } => {
                acp_lifecycle::validate_publication(&row, &key)?;
                acp_lifecycle::require_route(&key, row.endpoint)?;
                let created = Self::session_creation_items(&row).prepare(now)?;
                Op::CommitAcpOpen {
                    attempt,
                    key,
                    session: row.id,
                    endpoint: row.endpoint,
                    row: Box::new(Self::UpsertSession(row).prepare(now)?),
                    created: Some(Box::new(created)),
                }
            }
            Self::CommitAcpLaunch {
                attempt,
                key,
                row,
                admission,
            } => {
                acp_lifecycle::validate_publication(&row, &key)?;
                acp_lifecycle::require_route(&key, row.endpoint)?;
                Op::CommitAcpOpen {
                    attempt,
                    key,
                    session: row.id,
                    endpoint: row.endpoint,
                    row: Box::new(
                        Self::BrokerDelivery(Box::new(
                            crate::broker_delivery::Write::MaterializeLaunch {
                                admission,
                                session: Box::new(row),
                            },
                        ))
                        .prepare(now)?,
                    ),
                    created: None,
                }
            }
            Self::BeginHistory(id, turn) => {
                Op::BeginHistory(*id.as_bytes(), turn.map(|turn| *turn.as_bytes()), None)
            }
            Self::BeginTurnlessHistory(id, owner) => {
                Op::BeginHistory(*id.as_bytes(), None, Some(owner))
            }
            Self::BindTurnlessHistory(id, open, process) => {
                Op::BindTurnlessHistory(*id.as_bytes(), *open.as_bytes(), process)
            }
            Self::ConfirmHistoryTranscript(id, turn) => {
                Op::ConfirmHistoryTranscript(*id.as_bytes(), *turn.as_bytes())
            }
            Self::MarkHistoryWriteFailed(id, turn, failure) => Op::MarkHistoryWriteFailed(
                *id.as_bytes(),
                turn.map(|turn| *turn.as_bytes()),
                failure,
                None,
            ),
            Self::MarkTurnlessHistoryWriteFailed(id, failure, owner) => {
                Op::MarkHistoryWriteFailed(*id.as_bytes(), None, failure, Some(owner))
            }
            Self::EndHistoryTurn(id, turn) => Op::EndHistoryTurn(*id.as_bytes(), *turn.as_bytes()),
            Self::RestoreHistoryTurn(id, turn) => {
                Op::RestoreHistoryTurn(*id.as_bytes(), *turn.as_bytes())
            }
            Self::ConfirmHistoryStart(id, turn) => {
                Op::ConfirmHistoryStart(*id.as_bytes(), *turn.as_bytes())
            }
            Self::ConfirmHistoryExit(id, turn) => {
                Op::ConfirmHistoryExit(*id.as_bytes(), *turn.as_bytes())
            }
            Self::ConfirmTurnlessHistoryExit {
                session,
                owner,
                required,
            } => Op::ConfirmTurnlessHistoryExit(*session.as_bytes(), owner, required),
            Self::ConfirmRestartHistoryExit(stamp, generation) => {
                Op::ConfirmRestartHistoryExit(stamp, generation)
            }
            Self::PromoteDispatch(id, turn, promotion, fallback) => Op::PromoteDispatch(
                *id.as_bytes(),
                *turn.as_bytes(),
                *promotion.as_bytes(),
                fallback,
            ),
            Self::GuardHistory(stamps, cmd) => {
                Op::GuardHistory(stamps, Box::new(cmd.prepare(now)?))
            }
            Self::ConfirmHistoryClosure(id, turn) => {
                Op::ConfirmHistoryClosure(*id.as_bytes(), *turn.as_bytes())
            }
            Self::MarkDispatchBlocked(id, turn) => {
                Op::MarkDispatchBlocked(*id.as_bytes(), *turn.as_bytes())
            }
            Self::ResetDispatchAssessment(retrying) => Op::ResetDispatchAssessment(retrying),
            Self::SetDispatchFailure(id, turn) => {
                Op::SetDispatchFailure(*id.as_bytes(), turn.map(|turn| *turn.as_bytes()))
            }
            Self::RepairDispatch(revision, attempt, uid, may_park) => {
                Op::RepairDispatch(revision, attempt, uid, may_park)
            }
            Self::ClearDispatchRepairFence(revision) => Op::ClearDispatchRepairFence(revision),
            Self::RecordUnconfirmedDispatch(id, turn) => {
                Op::RecordUnconfirmedDispatch(*id.as_bytes(), *turn.as_bytes())
            }
            Self::FinishDispatchRecovery(id, turn, last) => Op::FinishDispatchRecovery(
                *id.as_bytes(),
                *turn.as_bytes(),
                last.map(|last| {
                    Ok::<_, serde_json::Error>((last.turn, serde_json::to_string(&last)?))
                })
                .transpose()?,
            ),
            Self::SettleHistory(id) => Op::SettleHistory(*id.as_bytes()),
            Self::SettleCleanHistory(id, turn) => {
                Op::SettleCleanHistory(*id.as_bytes(), *turn.as_bytes())
            }
            Self::ReserveFork {
                child,
                source,
                endpoint,
            } => Op::ReserveFork(
                *child.as_bytes(),
                *source.as_bytes(),
                endpoint.map(|endpoint| endpoint.to_string()),
                None,
            ),
            Self::ReserveCheckedFork {
                child,
                source,
                endpoint,
                harness,
                native_id,
            } => Op::ReserveFork(
                *child.as_bytes(),
                *source.as_bytes(),
                endpoint.map(|endpoint| endpoint.to_string()),
                Some((serde_json::to_string(&harness)?, native_id)),
            ),
            Self::RecordForkNative(child, native) => {
                Op::RecordForkNative(*child.as_bytes(), serde_json::to_string(&native)?)
            }
            Self::ConfirmForkReap(child, native) => Op::ConfirmForkReap(*child.as_bytes(), native),
            Self::RecordForkCommit(child) => Op::RecordForkCommit(*child.as_bytes()),
            Self::ReserveAcpForkOpen {
                child,
                source,
                attempt,
            } => Op::ReserveAcpForkOpen {
                child,
                source,
                attempt,
            },
            Self::CheckAcpForkTarget {
                child,
                source,
                attempt,
                target,
            } => Op::RecordAcpForkOwnership {
                child,
                source,
                attempt,
                target,
                step: ForkOwnershipStep::Check,
            },
            Self::RecordAcpForkCommit {
                child,
                source,
                attempt,
                target,
            } => Op::RecordAcpForkOwnership {
                child,
                source,
                attempt,
                target,
                step: ForkOwnershipStep::Copy,
            },
            Self::ClaimLateAcpFork {
                child,
                source,
                attempt,
                target,
            } => Op::RecordAcpForkOwnership {
                child,
                source,
                attempt,
                target,
                step: ForkOwnershipStep::Late,
            },
            Self::StageForkLife(child, operation) => {
                Op::StageForkLife(*child.as_bytes(), operation)
            }
            Self::PublishFork {
                session,
                life_operation,
            } => Op::PublishFork(
                *session.id.as_bytes(),
                life_operation,
                Box::new(Self::UpsertSession(session).prepare(now)?),
            ),
            Self::PublishAcpFork {
                session,
                life_operation,
                source,
                attempt,
            } => {
                let target = NativeKey {
                    namespace: source.namespace.clone(),
                    native_id: session.native.id.clone().ok_or_else(|| {
                        StoreError::Refused("ACP fork target has no native ID".into())
                    })?,
                };
                acp_lifecycle::validate_publication(&session, &target)?;
                acp_lifecycle::require_route(&target, session.endpoint)?;
                Op::PublishAcpFork {
                    child: session.id,
                    source,
                    attempt,
                    target,
                    publish: Box::new(
                        Self::PublishFork {
                            session,
                            life_operation,
                        }
                        .prepare(now)?,
                    ),
                }
            }
            Self::FinishFork(child) => Op::FinishFork(*child.as_bytes()),
            Self::FinishDiscardedFork(child, native) => {
                Op::FinishDiscardedFork(*child.as_bytes(), native)
            }
            Self::ChangeAcpForkDiscard {
                child,
                attempt,
                target,
                change,
            } => Op::ChangeAcpForkDiscard {
                child,
                attempt,
                target,
                change,
            },
            Self::ChangeAcpOperation { key, change } => Op::ChangeAcpOperation { key, change },
            Self::FinishAcpClose {
                key,
                attempt,
                row,
                outcome,
            } => {
                acp_lifecycle::validate_publication(&row, &key)?;
                Op::FinishAcpClose {
                    key,
                    attempt,
                    session: row.id,
                    row: Box::new(Self::UpsertSession(row).prepare(now)?),
                    outcome,
                }
            }
            Self::AcpCloseCommitBefore { close, deadline } => {
                let close = close.prepare(now)?;
                if !close.may_publish_close_success() {
                    return Err(StoreError::Refused(
                        "ACP live deadline requires a close success".into(),
                    ));
                }
                Op::AcpCloseCommitBefore {
                    close: Box::new(close),
                    deadline,
                }
            }
            Self::CommitAcpFork {
                source,
                attempt,
                target,
            } => {
                let target_key = NativeKey {
                    namespace: source.namespace.clone(),
                    native_id: target.native.id.clone().ok_or_else(|| {
                        StoreError::Refused("ACP fork target has no native ID".into())
                    })?,
                };
                acp_lifecycle::validate_publication(&target, &target_key)?;
                acp_lifecycle::require_route(&target_key, target.endpoint)?;
                Op::CommitAcpFork {
                    target_key,
                    source,
                    attempt,
                    target_session: target.id,
                    row: Box::new(Self::UpsertSession(target).prepare(now)?),
                }
            }
            Self::CheckForkSource {
                session,
                through,
                native_id,
            } => Op::CheckForkSource {
                session: *session.as_bytes(),
                through: *through.as_bytes(),
                native_id,
            },
            Self::CopyTranscript(copy) => Op::CopyTranscript(copy),
            Self::SetSessionEventSeq { session, seq } => Op::SetSessionEventSeq {
                session: *session.as_bytes(),
                seq: i64::try_from(seq).unwrap_or(i64::MAX),
            },
            Self::UpsertTurn(t) => Op::UpsertTurn {
                session: *t.session.as_bytes(),
                turn: *t.turn.as_bytes(),
                started_at: t.started_at.as_millis(),
                ended_at: t.ended_at.map(Timestamp::as_millis),
                outcome: t.outcome.as_ref().map(serde_json::to_string).transpose()?,
                token_usage: t
                    .token_usage
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()?,
                native_end: t
                    .native_end
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()?,
            },
            Self::ConfirmPersonStart(session, turn) => {
                Op::PersonStart(*session.as_bytes(), *turn.as_bytes(), true)
            }
            Self::RefusePersonStart(session, turn) => {
                Op::PersonStart(*session.as_bytes(), *turn.as_bytes(), false)
            }
            Self::RecordAcceptedTurn(session, turn) => {
                Op::RecordAcceptedTurn(*session.as_bytes(), *turn.as_bytes(), now.as_millis())
            }
            Self::NameTurn {
                session,
                turn,
                item,
            } => Op::NameTurn {
                session: *session.as_bytes(),
                turn: *turn.as_bytes(),
                item: *item.as_bytes(),
            },
            Self::ClearOpenQuestions(session) => Op::ClearOpenQuestions(*session.as_bytes()),
            command @ (Self::UpsertItem { .. }
            | Self::UpsertTurnPrompt { .. }
            | Self::InsertItem { .. }) => {
                let (session, mut item, insert_only, names_turn) = match command {
                    Self::UpsertItem { session, item } => (session, item, false, false),
                    Self::UpsertTurnPrompt { session, item } => (session, item, false, true),
                    Self::InsertItem { session, item } => (session, item, true, false),
                    _ => unreachable!(),
                };
                // The requested position travels beside the body, not in it:
                // reads re-attach the stored `seq`.
                let seq = item
                    .order
                    .take()
                    .map(|o| i64::try_from(o).unwrap_or(i64::MAX));
                // The creation time lives in its own column (set on the first
                // insert only); the body never carries one.
                item.created_at = None;
                // The source lives in the send record (`turn_inputs`); reads
                // re-attach it.
                item.source = None;
                // The hosted message ID lives in `kv`, never in `items.data`.
                item.hosted_message_id = None;
                let blob = crate::items::blob_digest(&item).map(str::to_owned);
                // Tagged named-field MessagePack, zstd above 1 KiB: ~2-3x
                // faster to encode/decode and markedly smaller than JSON for
                // the highest-volume table. Debuggability is traded away
                // deliberately; entity tables stay JSON.
                let data = crate::codec::encode_item(&item)?;
                Op::UpsertItem {
                    session: *session.as_bytes(),
                    item: *item.id.as_bytes(),
                    insert_only,
                    names_turn,
                    turn: item.turn.map(|t| *t.as_bytes()),
                    seq,
                    blob,
                    data,
                    updated_at: now.as_millis(),
                }
            }
            Self::RecordInput {
                session,
                after_seq,
                n,
                input,
            } => Op::RecordInput {
                session: *session.as_bytes(),
                after_seq: i64::try_from(after_seq).unwrap_or(i64::MAX),
                n: i64::try_from(n).unwrap_or(i64::MAX),
                turn: *input.turn.as_bytes(),
                echo: *input.echo.as_bytes(),
                data: crate::codec::encode(&input)?,
            },
            Self::UpsertDelegation(d) => Op::UpsertDelegation {
                child: *d.child.as_bytes(),
                parent: *d.parent.as_bytes(),
                root: *d.root.as_bytes(),
                status: delegation_status_tag(d.status).to_owned(),
                generation: d.generation,
                terminal: d.status.is_terminal(),
                notified: d.notified,
                data: serde_json::to_string(&d)?,
                updated_at: d.updated_at.as_millis(),
            },
            Self::BrokerDelivery(command) => Op::BrokerDelivery(Box::new(command.prepare(now)?)),
            Self::UpsertOperation(o) => Op::UpsertOperation {
                id: *o.id.as_bytes(),
                kind: o.kind.clone(),
                key: o.idempotency_key.clone(),
                state: o.state.as_str(),
                data: serde_json::to_string(&o)?,
                created_at: o.created_at.as_millis(),
                updated_at: o.updated_at.as_millis(),
            },
            Self::UpsertEndpointProfile(e) => Op::UpsertEndpointProfile {
                id: *e.id.as_bytes(),
                name: e.name.to_string(),
                data: serde_json::to_string(&e)?,
            },
            Self::DeleteEndpointProfile(id) => Op::DeleteEndpointProfile(*id.as_bytes()),
            Self::UpsertPlugin(p) => Op::UpsertPlugin {
                name: p.name.to_string(),
                data: serde_json::to_string(&p)?,
                added_at: p.added_at.as_millis(),
            },
            Self::DeletePlugin(name) => Op::DeletePlugin(name, false),
            Self::DeletePluginAndLists(name) => Op::DeletePlugin(name, true),
            Self::SaveExtensionState(session, plugin, state) => {
                use sha2::{Digest, Sha256};
                if state.data.len() > crate::plugins::MAX_EXTENSION_STATE {
                    return Err(StoreError::Exhausted(
                        "extension state exceeds 1 MiB".into(),
                    ));
                }
                let digest = Sha256::digest(&state.data).into();
                Op::SaveExtensionState(session, plugin, state, digest)
            }
            Self::PutMcpServer {
                entry,
                expected_revision,
            } => Op::PutMcpServer {
                name: entry.config.name.as_str().to_owned(),
                data: serde_json::to_string(&entry.config)?,
                revision: sqlite_revision(entry.revision)?,
                created_at: entry.created_at.as_millis(),
                updated_at: entry.updated_at.as_millis(),
                expected_revision: expected_revision.map(sqlite_revision).transpose()?,
            },
            Self::DeleteMcpServer(name) => Op::DeleteMcpServer(name.as_str().to_owned()),
            Self::PutScheduledSend(send) => Op::PutScheduledSend {
                id: *send.id.as_bytes(),
                session: *send.session.as_bytes(),
                state: send.state.as_str(),
                due_at: send.due_at.as_millis(),
                updated_at: send.updated_at.as_millis(),
                data: serde_json::to_string(&send)?,
            },
            Self::PruneScheduledSends { before } => Op::PruneScheduledSends(before.as_millis()),
            Self::DiscardPendingCopies => Op::DiscardPendingCopies,
            Self::PutPluginSelection { scope, record } => Op::PutPluginSelection {
                scope: scope.tag(),
                id: scope.id_bytes(),
                data: serde_json::to_string(&record)?,
                updated_at: now.as_millis(),
            },
            Self::InsertPluginSelection { scope, record } => Op::InsertPluginSelection {
                scope,
                data: serde_json::to_string(&record)?,
                updated_at: now.as_millis(),
            },
            Self::UpdatePluginSelection {
                scope,
                record,
                required,
            } => Op::UpdatePluginSelection {
                scope,
                data: serde_json::to_string(&record)?,
                updated_at: now.as_millis(),
                required,
                affected: None,
            },
            Self::DeletePluginSelection(scope) => Op::DeletePluginSelection {
                scope: scope.tag(),
                id: scope.id_bytes(),
            },
            Self::AgentJob(id, job, mut data) => {
                let insert = data["state"] == "intent";
                if insert {
                    data["boot"] = serde_json::json!(*crate::kv::BOOT);
                }
                Op::AgentJob(id, job, serde_json::to_string(&data)?, insert)
            }
            Self::PutKv { key, value } => Op::PutKv { key, value },
            Self::DeleteKv(key) => Op::DeleteKv(key),
            Self::RequireKvValue(key, value) => Op::RequireKvValue(key, value),
            Self::ReplaceKvValue {
                key,
                expected,
                value,
            } => Op::ReplaceKvValue {
                key,
                expected,
                value,
            },
            Self::PutCanopyOutbox(row) => Op::PutCanopyOutbox(row),
            Self::RetryCanopyOutbox {
                id,
                rejections,
                not_before,
            } => Op::RetryCanopyOutbox {
                id,
                rejections,
                not_before: not_before.as_millis(),
            },
            Self::DeleteCanopyOutbox { id } => Op::DeleteCanopyOutbox(id),
            Self::ClearCanopyOutbox {
                origin,
                keep_account,
            } => Op::ClearCanopyOutbox {
                origin,
                keep_account,
            },
            Self::CreateWatch { watch, members } => {
                Op::Watch(crate::watches::prepare_create(&watch, members)?)
            }
            Self::EndWatch {
                watch,
                reason,
                at,
                final_batch,
                line,
            } => Op::Watch(crate::watches::prepare_end(
                watch,
                reason,
                at,
                final_batch,
                line,
            )?),
            Self::ApplyWatchTick(tick) => Op::Watch(crate::watches::prepare_tick(*tick)?),
            Self::ClaimWatchBatch {
                batch,
                watch,
                through_seq,
                announces,
                at,
            } => Op::Watch(crate::watches::prepare_claim(
                batch,
                watch,
                through_seq,
                &announces,
                at,
            )),
            Self::MoveWatchBatch {
                batch,
                from,
                to,
                turn,
                error,
                announces,
                at,
            } => Op::Watch(crate::watches::prepare_move(
                batch, from, to, turn, error, &announces, at,
            )?),
            Self::MarkWatcherGone { watcher, at } => {
                Op::Watch(crate::watches::prepare_watcher_gone(watcher, at))
            }
            Self::FailSendingWatchBatches { at } => {
                Op::Watch(crate::watches::prepare_fail_sending(at))
            }
            Self::PruneWatches { now } => Op::Watch(crate::watches::prepare_prune(now)),
            Self::Batch(cmds) | Self::BatchOneRowEach(cmds) => {
                let mut ops = Vec::with_capacity(cmds.len());
                for cmd in cmds {
                    match cmd.prepare(now)? {
                        Op::Batch(inner) => ops.extend(inner),
                        op => ops.push(op),
                    }
                }
                if check_each {
                    Op::BatchOneRowEach(ops)
                } else {
                    Op::Batch(ops)
                }
            }
        })
    }
}

/// Per-session transcript sequence counters, owned by the writer thread.
///
/// Computing `MAX(seq) + 1` in SQL makes SQLite re-prepare the statement on
/// every execution (measured: 2-3x slower), so the writer — the only
/// process that inserts items — tracks the highest transcript position per
/// session itself. Turn boundaries use the same sequence as items.
///
/// The counter advances before the transaction commits and is not rewound on
/// rollback, so stored `seq` values are strictly increasing per session and
/// unique but may have gaps.
#[derive(Debug, Default)]
pub(crate) struct ItemSeqs {
    last: HashMap<IdBytes, i64>,
}

/// Sessions tracked before the cache is dropped and re-seeded lazily (one
/// index seek per session), bounding memory regardless of session churn.
const MAX_TRACKED_SESSIONS: usize = 65_536;

impl ItemSeqs {
    /// Highest stored item or turn position (0 if none), seeded on first use.
    fn last(&mut self, conn: &Connection, session: &IdBytes) -> Result<i64> {
        if let Some(&last) = self.last.get(session) {
            return Ok(last);
        }
        if self.last.len() >= MAX_TRACKED_SESSIONS {
            self.last.clear();
        }
        let last: i64 = conn
            .prepare_cached(
                "SELECT MAX(\
                    COALESCE((SELECT MAX(seq) FROM items WHERE session_id = ?1), 0), \
                    COALESCE((SELECT MAX(transcript_seq) FROM turns WHERE session_id = ?1), 0)\
                )",
            )?
            .query_row(params![session], |row| row.get(0))?;
        self.last.insert(*session, last);
        Ok(last)
    }

    fn forget(&mut self, session: &IdBytes) {
        self.last.remove(session);
    }
}

pub(crate) fn prepare_transcript_copy(
    conn: &Connection,
    from: SessionId,
    to: SessionId,
    through: Option<TurnId>,
    fence: Option<&CommitFence>,
) -> Result<WriteCmd> {
    check_transcript_copy_abort(fence)?;
    let from = *from.as_bytes();
    let through = through.map(|turn| *turn.as_bytes());
    let snapshot = conn.unchecked_transaction()?;
    let boundary = through
        .as_ref()
        .map(|through| transcript_copy_boundary(&snapshot, &from, through))
        .transpose()?;
    let label_ids = transcript_copy_label_ids(&snapshot, &from, boundary, fence)?;
    check_transcript_copy_abort(fence)?;
    snapshot.commit()?;
    Ok(WriteCmd::CopyTranscript(TranscriptCopy {
        from,
        to: *to.as_bytes(),
        through,
        boundary,
        label_ids: serde_json::to_string(&label_ids)?,
    }))
}

fn transcript_copy_boundary(conn: &Connection, from: &IdBytes, through: &IdBytes) -> Result<i64> {
    let (boundary, legacy_end): (Option<i64>, bool) = conn
        .prepare_cached(
            "SELECT (SELECT transcript_seq FROM turns \
             WHERE session_id = ?1 AND turn_id = ?2 AND ended_at IS NOT NULL), \
             EXISTS(SELECT 1 FROM turns WHERE session_id = ?1 \
             AND transcript_seq IS NULL AND ended_at IS NOT NULL)",
        )?
        .query_row(params![from, through], |row| Ok((row.get(0)?, row.get(1)?)))?;
    if legacy_end {
        return Err(StoreError::Refused(
            "the source has a legacy turn with no recorded item sequence".into(),
        ));
    }
    boundary.ok_or_else(|| {
        StoreError::Refused("the source has no recorded item-sequence boundary".into())
    })
}

fn transcript_copy_label_ids(
    conn: &Connection,
    from: &IdBytes,
    boundary: Option<i64>,
    fence: Option<&CommitFence>,
) -> Result<Vec<String>> {
    // Yield each source row so the abort check also runs between rows with
    // no candidate payload. The outer CASE keeps payload reads in scope.
    // Plain MessagePack includes the variant name. Compressed rows and
    // plain matches need decoding to confirm the kind.
    let mut stmt = conn.prepare_cached(
        "SELECT i.item_id, CASE WHEN i.item_id != ?1 AND (i.turn_id IS NULL \
             OR (?2 IS NULL AND NOT EXISTS (SELECT 1 FROM turns t \
                 WHERE t.session_id = ?1 AND t.turn_id = i.turn_id AND t.ended_at IS NULL)) \
             OR (?2 IS NOT NULL AND EXISTS (SELECT 1 FROM turns t \
                 WHERE t.session_id = ?1 AND t.turn_id = i.turn_id \
                 AND t.ended_at IS NOT NULL AND t.transcript_seq <= ?2))) \
         THEN CASE WHEN substr(i.data, 1, 1) = ?3 OR instr(i.data, ?4) > 0 THEN i.data END END \
         FROM items i WHERE i.session_id = ?1",
    )?;
    let mut rows = stmt.query(params![
        from,
        boundary,
        &[crate::codec::TAG_ZSTD][..],
        &b"session_labels"[..]
    ])?;
    let mut ids = Vec::new();
    loop {
        check_transcript_copy_abort(fence)?;
        let Some(row) = rows.next()? else { break };
        let Some(data) = row
            .get_ref(1)?
            .as_blob_or_null()
            .map_err(|error| StoreError::Corrupt(error.to_string()))?
        else {
            continue;
        };
        check_transcript_copy_abort(fence)?;
        // Label items are small. Keep oversized compressed items opaque.
        if data.first() == Some(&crate::codec::TAG_ZSTD)
            && crate::codec::decoded_len(data)? > crate::codec::MAX_DECODED
        {
            continue;
        }
        if matches!(
            crate::codec::decode_item(data)?.body,
            fleet_core::event::ItemBody::SessionLabels { .. }
        ) {
            ids.push(row.get::<_, Uuid>(0)?.simple().to_string());
        }
    }
    Ok(ids)
}

fn check_transcript_copy_abort(fence: Option<&CommitFence>) -> Result<()> {
    if fence.is_some_and(CommitFence::aborted) {
        return Err(StoreError::Refused("fork copy was cancelled".into()));
    }
    Ok(())
}

pub(crate) fn delete_session_rows(
    conn: &Connection,
    seqs: &mut ItemSeqs,
    id: &IdBytes,
) -> Result<u64> {
    let session = SessionId::from_uuid(Uuid::from_bytes(*id));
    let pattern = format!("agent-job:{session}:*");
    if let Some(message) = crate::kv::job_warnings(conn, &pattern)?.pop() {
        return Err(StoreError::Constraint(message));
    }
    conn.execute("DELETE FROM kv WHERE key GLOB ?1", [pattern])?;
    conn.prepare_cached("DELETE FROM kv WHERE key = ?1")?
        .execute([crate::items::account_state_key(session)])?;
    crate::kv::delete_hosted_session(conn, session)?;
    seqs.forget(id);
    let mut rows = 0;
    for sql in [
        "DELETE FROM items WHERE session_id = ?1",
        "DELETE FROM turns WHERE session_id = ?1",
        "DELETE FROM turn_inputs WHERE session_id = ?1",
        "DELETE FROM session_fork_inputs WHERE session_id = ?1",
        "DELETE FROM delegations WHERE child_id = ?1",
        "DELETE FROM plugin_selections WHERE scope = 'session' AND scope_id = ?1",
        "DELETE FROM sessions WHERE id = ?1",
    ] {
        rows += conn.prepare_cached(sql)?.execute([id])?;
    }
    Ok(rows as u64)
}

pub(crate) struct GuardedOp {
    pub(crate) op: Op,
    pub(crate) check: Box<dyn Fn() -> bool + Send + Sync>,
}

impl std::fmt::Debug for GuardedOp {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("GuardedOp").finish_non_exhaustive()
    }
}

impl Op {
    /// Executes the command on `conn` (inside the writer's transaction) and
    /// returns the number of rows touched.
    pub(crate) fn apply(
        &self,
        conn: &Connection,
        seqs: &mut ItemSeqs,
        close_deadline: &mut acp_lifecycle::CommitDeadline,
        delivery: &mut DeliveryTransaction<'_>,
    ) -> Result<u64> {
        let rows = match self {
            Self::UpsertProject { id, slug, name, local_repo, data, created_at } => conn
                .prepare_cached(
                    "INSERT INTO projects (id, slug, name, local_repo, data, created_at, sort_key) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, \
                             COALESCE(json_extract(?5, '$.rank'), ?6)) \
                     ON CONFLICT(id) DO UPDATE SET slug = excluded.slug, name = excluded.name, \
                     local_repo = excluded.local_repo, \
                     data = CASE \
                         WHEN json_extract(excluded.data, '$.rank') IS NOT NULL \
                             THEN excluded.data \
                         WHEN json_extract(projects.data, '$.rank') IS NOT NULL \
                             THEN json_set(excluded.data, '$.rank', \
                                           json_extract(projects.data, '$.rank')) \
                         ELSE excluded.data \
                     END, \
                     sort_key = COALESCE(json_extract(excluded.data, '$.rank'), \
                                         json_extract(projects.data, '$.rank'), \
                                         excluded.created_at), \
                     created_at = excluded.created_at",
                )?
                .execute(params![id, slug, name, local_repo, data, created_at])?,
            Self::SetProjectRanks(ranks) => {
                let mut stmt = conn.prepare_cached(
                    "UPDATE projects SET sort_key = ?2, data = json_set(data, '$.rank', ?2) \
                     WHERE id = ?1",
                )?;
                let mut rows = 0;
                for (id, rank) in ranks {
                    rows += stmt.execute(params![id, rank])?;
                }
                rows
            }
            Self::RequireNoProjectApprovals(id) => {
                if conn.prepare_cached(
                    "SELECT 1 FROM plugin_selections WHERE scope = 'project' AND scope_id = ?1 \
                     AND json_array_length(data, '$.selection.extensions') > 0",
                )?.exists(params![id])? {
                    return Err(StoreError::GuardRefused);
                }
                0
            }
            Self::DeleteProject(id) => {
                let mut rows = conn
                    .prepare_cached(
                        "DELETE FROM plugin_selections WHERE scope = 'project' AND scope_id = ?1",
                    )?
                    .execute(params![id])?;
                rows += conn
                    .prepare_cached("DELETE FROM projects WHERE id = ?1")?
                    .execute(params![id])?;
                rows
            }
            Self::UpsertWorktree { id, project, slug, state, origin, label, data, created_at } => conn
                .prepare_cached(
                    "INSERT INTO worktrees (id, project_id, slug, state, origin, label, data, created_at, sort_key, group_id) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, \
                             COALESCE(json_extract(?7, '$.rank'), ?8), \
                             json_extract(?7, '$.group')) \
                     ON CONFLICT(id) DO UPDATE SET project_id = excluded.project_id, \
                     slug = excluded.slug, state = excluded.state, origin = excluded.origin, \
                     label = excluded.label, \
                     data = json_patch(CASE \
                         WHEN json_extract(worktrees.data, '$.group') IS NOT NULL THEN \
                             json_set( \
                                 CASE \
                                     WHEN json_extract(excluded.data, '$.rank') IS NOT NULL \
                                         THEN excluded.data \
                                     WHEN json_extract(worktrees.data, '$.rank') IS NOT NULL \
                                         THEN json_set(excluded.data, '$.rank', \
                                                       json_extract(worktrees.data, '$.rank')) \
                                     ELSE excluded.data \
                                 END, '$.group', json_extract(worktrees.data, '$.group')) \
                         ELSE json_remove( \
                             CASE \
                                 WHEN json_extract(excluded.data, '$.rank') IS NOT NULL \
                                     THEN excluded.data \
                                 WHEN json_extract(worktrees.data, '$.rank') IS NOT NULL \
                                     THEN json_set(excluded.data, '$.rank', \
                                                   json_extract(worktrees.data, '$.rank')) \
                                 ELSE excluded.data \
                             END, '$.group') \
                     END, json_object('pinned', CASE \
                         WHEN json_extract(worktrees.data, '$.pinned') = 1 THEN json('true') \
                         ELSE json('null') END)), \
                     sort_key = COALESCE(json_extract(excluded.data, '$.rank'), \
                                         json_extract(worktrees.data, '$.rank'), \
                                         excluded.created_at), \
                     created_at = excluded.created_at",
                )?
                .execute(params![id, project, slug, state, origin, label, data, created_at])?,
            Self::ApplyWorktreeGroups {
                upsert,
                members,
                worktree_ranks,
                delete,
            } => {
                let mut rows = 0;
                let mut group_upsert = conn.prepare_cached(
                    "INSERT INTO worktree_groups \
                     (id, project_id, label_key, sort_key, created_at, data) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                     ON CONFLICT(id) DO UPDATE SET project_id = excluded.project_id, \
                     label_key = excluded.label_key, sort_key = excluded.sort_key, \
                     created_at = excluded.created_at, data = excluded.data",
                )?;
                for group in upsert {
                    rows += group_upsert.execute(params![
                        group.id,
                        group.project.as_slice(),
                        group.label_key,
                        group.sort_key,
                        group.created_at,
                        group.data,
                    ])?;
                }

                let mut member_update = conn.prepare_cached(
                    "UPDATE worktrees SET group_id = ?2, \
                     data = CASE WHEN ?2 IS NULL THEN json_remove(data, '$.group') \
                                 ELSE json_set(data, '$.group', ?2) END \
                     WHERE id = ?1",
                )?;
                for (id, group) in members {
                    rows += member_update.execute(params![id.as_slice(), group])?;
                }

                let mut rank_update = conn.prepare_cached(
                    "UPDATE worktrees SET sort_key = ?2, data = json_set(data, '$.rank', ?2) \
                     WHERE id = ?1",
                )?;
                for (id, rank) in worktree_ranks {
                    rows += rank_update.execute(params![id.as_slice(), rank])?;
                }

                let mut group_delete = conn
                    .prepare_cached("DELETE FROM worktree_groups WHERE id = ?1")?;
                for id in delete {
                    rows += group_delete.execute([id])?;
                }
                rows
            }
            Self::SetWorktreeRanks(ranks) => {
                let mut stmt = conn.prepare_cached(
                    "UPDATE worktrees SET sort_key = ?2, data = json_set(data, '$.rank', ?2) \
                     WHERE id = ?1",
                )?;
                let mut rows = 0;
                for (id, rank) in ranks {
                    rows += stmt.execute(params![id, rank])?;
                }
                rows
            }
            Self::SetWorktreeLabel { id, label } => conn
                .prepare_cached(
                    "UPDATE worktrees SET label = ?2, \
                     data = CASE WHEN ?2 IS NULL THEN json_remove(data, '$.label') \
                                 ELSE json_set(data, '$.label', ?2) END \
                     WHERE id = ?1",
                )?
                .execute(params![id, label])?,
            Self::SetWorktreePinned { id, pinned } => conn
                .prepare_cached(
                    "UPDATE worktrees SET data = CASE WHEN ?2 THEN json_set(data, '$.pinned', json('true')) \
                     ELSE json_remove(data, '$.pinned') END WHERE id = ?1",
                )?
                .execute(params![id, pinned])?,
            Self::SetWorktreeBranch { id, branch } => conn
                .prepare_cached(
                    "UPDATE worktrees SET data = json_set(data, '$.branch', ?2) WHERE id = ?1",
                )?
                .execute(params![id, branch])?,
            Self::SetWorktreeBase { id, base_branch } => conn
                .prepare_cached(
                    "UPDATE worktrees SET data = CASE \
                     WHEN ?2 IS NULL THEN json_remove(data, '$.base_branch') \
                     ELSE json_set(data, '$.base_branch', ?2) END WHERE id = ?1",
                )?
                .execute(params![id, base_branch])?,
            Self::DeleteWorktree(id) => conn
                .prepare_cached("DELETE FROM worktrees WHERE id = ?1")?
                .execute(params![id])?,
            Self::SetWorktreeGit { id, common, admin } => conn
                .prepare_cached(
                    "UPDATE worktrees SET git_common = ?2, git_admin = ?3 WHERE id = ?1",
                )?
                .execute(params![id, common, admin])?,
            Self::UpsertSession {
                id,
                parent,
                root,
                project,
                worktree,
                harness,
                state,
                data,
                created_at,
                last_active_at,
                tab_order,
                hidden,
                interrupted_at,
            } => conn
                .prepare_cached(
                    "INSERT INTO sessions (id, parent_id, root_id, project_id, worktree_id, harness, \
                     state, data, created_at, last_active_at, tab_order, hidden, interrupted_at, \
                     acp_generation, acp_binding_endpoint, reopen_generation) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, json_remove(?8, '$.model_choice'), ?9, ?10, ?11, ?12, ?13, \
                             CASE WHEN ?6 = 'acp' AND json_extract(?8, '$.native.id') <> '' THEN randomblob(16) END, \
                             CASE WHEN ?6 = 'acp' THEN json_extract(?8, '$.endpoint') END, randomblob(16)) \
                     ON CONFLICT(id) DO UPDATE SET parent_id = excluded.parent_id, \
                     root_id = excluded.root_id, project_id = excluded.project_id, \
                     worktree_id = excluded.worktree_id, harness = excluded.harness, \
                     state = excluded.state, data = CASE \
                       WHEN json_extract(sessions.data, '$.model_choice') IS NULL THEN excluded.data \
                       WHEN json_extract(sessions.data, '$.model_choice.attempt') IS NULL \
                        AND json_extract(sessions.data, '$.model_choice.version') IS json_extract(?8, '$.model_choice.version') \
                       THEN json_set(excluded.data, '$.model_choice', json_extract(sessions.data, '$.model_choice')) \
                       ELSE json_set(excluded.data, \
                         '$.model_choice', json_extract(sessions.data, '$.model_choice'), \
                         '$.model_hold', json_extract(sessions.data, '$.model_hold'), \
                         '$.model', json_extract(sessions.data, '$.model'), \
                         '$.reasoning_effort', json_extract(sessions.data, '$.reasoning_effort')) END, \
                     (acp_generation, acp_binding_store, acp_binding_endpoint) = ( \
                         SELECT CASE \
                             WHEN excluded.acp_native_id IS NULL THEN \
                                 CASE WHEN sessions.acp_native_id IS NULL THEN sessions.acp_generation ELSE randomblob(16) END \
                             WHEN same_ref AND (keep_binding OR sessions.acp_namespace IS NULL) \
                                 THEN coalesce(sessions.acp_generation, excluded.acp_generation) \
                             ELSE excluded.acp_generation END, \
                         CASE WHEN excluded.acp_native_id IS NULL OR first_binding THEN NULL \
                              WHEN keep_binding THEN coalesce(saved_store, 'unresolved') \
                              ELSE 'unresolved' END, \
                         CASE WHEN first_binding THEN excluded.acp_binding_endpoint \
                              WHEN keep_binding THEN sessions.acp_binding_endpoint END \
                         FROM (SELECT *, same_ref AND ( \
                             json_type(excluded.data, '$.native.extra.acp_namespace') IS NULL \
                             OR excluded.acp_namespace IS NOT NULL \
                             OR (excluded.acp_declared_store = 'routed' AND (saved_store = 'routed' \
                                 OR (saved_store = 'primary' AND sessions.acp_declared_store = 'routed'))) \
                         ) AS keep_binding FROM (SELECT \
                             sessions.acp_native_id = excluded.acp_native_id \
                                 AND sessions.acp_agent IS excluded.acp_agent AS same_ref, \
                             sessions.acp_native_id IS NULL AND sessions.acp_generation IS NULL AS first_binding, \
                             json_extract(sessions.acp_namespace, '$[1]') AS saved_store)) \
                     ), \
                     created_at = excluded.created_at, last_active_at = excluded.last_active_at, \
                     tab_order = excluded.tab_order, hidden = excluded.hidden, \
                     interrupted_at = excluded.interrupted_at",
                )?
                .execute(params![
                    id,
                    parent,
                    root,
                    project,
                    worktree,
                    harness,
                    state,
                    data,
                    created_at,
                    last_active_at,
                    tab_order,
                    hidden,
                    interrupted_at
                ])?,
            Self::RepairAcpBinding(id) => acp_lifecycle::repair_binding(conn, *id)?,
            Self::ReserveAcpNew(reservation) => acp_lifecycle::reserve_new(conn, reservation)?,
            Self::StageAcpReopen(session, attempt, key) => acp_lifecycle::stage_reopen(conn, *session, *attempt, key)?,
            Self::ReleaseAcpNew(session, attempt) => acp_lifecycle::release_new(conn, *session, *attempt)?,
            Self::AbandonAcpNew(session, attempt) => acp_lifecycle::abandon_new(conn, *session, *attempt)?,
            Self::RequireAcpReopenGeneration(session, generation) => {
                acp_lifecycle::require_row_generation(conn, *session, Some(*generation))?;
                0
            }
            Self::ArchiveAcpBinding(session, left_at) => acp_lifecycle::archive_binding(conn, *session, *left_at)?,
            Self::PruneAcpArchives(session) => acp_lifecycle::prune_archived_bindings(conn, *session)?,
            Self::CommitAcpReturn { session, row, row_generation, left_at, binding } => {
                acp_lifecycle::take_archived_binding(conn, *session, *row_generation, *left_at, binding)?;
                let rows = row.apply(conn, seqs, close_deadline, delivery)?;
                acp_lifecycle::pin_reopen_binding(conn, &binding.key, *session, &binding.generation, binding.endpoint)?;
                return Ok(rows);
            }
            Self::CommitAcpOpen { attempt, key, session, endpoint, row, created } => {
                let existing = acp_lifecycle::take_new_reservation(conn, *session, *attempt, key, *endpoint)?;
                acp_lifecycle::require_free_key(conn, key)?;
                let rows = row.apply(conn, seqs, close_deadline, delivery)?;
                if existing {
                    acp_lifecycle::pin_reopen_binding(conn, key, *session, attempt.as_bytes(), *endpoint)?;
                } else {
                    acp_lifecycle::pin_new_binding(conn, key, *session)?;
                    if let Some(created) = created {
                        created.apply(conn, seqs, close_deadline, delivery)?;
                    }
                }
                return Ok(rows);
            }
            Self::ChangeAcpOperation { key, change } => acp_lifecycle::apply(conn, key, change, close_deadline)?,
            Self::FinishAcpClose { key, attempt, session, row, outcome } => {
                let current = acp_lifecycle::require_pending(conn, key, *attempt)?;
                if current.operation.session != *session || !matches!(current.operation.kind, OperationKind::Close | OperationKind::Detach) {
                    return Err(StoreError::Refused("ACP close does not match the session and intent".into()));
                }
                acp_lifecycle::require_current_owner(conn, key, &current)?;
                let rows = row.apply(conn, seqs, close_deadline, delivery)?;
                acp_lifecycle::require_current_owner(conn, key, &current)?;
                acp_lifecycle::track_close_deadline(&current.operation, outcome.is_ok(), close_deadline)?;
                return Ok(rows + acp_lifecycle::settle(conn, key, *attempt, outcome.as_ref().err())? as u64);
            }
            Self::AcpCloseCommitBefore { close, deadline } => {
                if Instant::now() >= *deadline {
                    return Err(acp_lifecycle::close_deadline_expired());
                }
                let rows = close.apply(conn, seqs, close_deadline, delivery)?;
                close_deadline.live = Some(close_deadline.live.map_or(*deadline, |current| current.min(*deadline)));
                return Ok(rows);
            }
            Self::CommitAcpFork { source, attempt, target_key, target_session, row } => {
                let current = acp_lifecycle::require_pending(conn, source, *attempt)?;
                if current.operation.kind != OperationKind::Fork {
                    return Err(StoreError::Refused("ACP fork does not match the source intent".into()));
                }
                acp_lifecycle::require_current_owner(conn, source, &current)?;
                acp_lifecycle::require_free_target(conn, target_key, *target_session)?;
                let rows = row.apply(conn, seqs, close_deadline, delivery)?;
                acp_lifecycle::pin_new_binding(conn, target_key, *target_session)?;
                return Ok(rows + acp_lifecycle::settle(conn, source, *attempt, None)? as u64);
            }
            Self::UpdateModelChoice { id, expected, journal, model, effort, hold } => {
                let rows = conn.prepare_cached(
                    "UPDATE sessions SET data = json_set(data, '$.model_choice', json(?2), \
                       '$.model', ?3, '$.reasoning_effort', ?4, '$.model_hold', json(?5)) \
                     WHERE id = ?1 AND json_extract(data, '$.model_choice.version') IS ?6",
                )?.execute(params![id, journal, model.as_deref(), effort.as_deref(), hold, expected])?;
                if rows == 0 {
                    return Err(StoreError::Refused("the model choice changed".into()));
                }
                rows
            }
            Self::DeleteSession(id) => {
                crate::broker_delivery::claim_current_session_deletion(conn, SessionId::from_uuid(Uuid::from_bytes(*id)))?;
                return delete_session_rows(conn, seqs, id);
            }
            Self::BeginHistory(id, turn, owner) => {
                let (open, pid, start) = HistoryMarkerOwner::columns(*owner);
                conn.prepare_cached(
                    "INSERT INTO session_history_pending \
                     (session_id, turn_id, native_harness, native_id, marker_open, process_pid, process_start_time) \
                     SELECT id, ?2, json_extract(data, '$.harness'), json_extract(data, '$.native.id'), ?3, ?4, ?5 \
                     FROM sessions WHERE id = ?1 \
                     ON CONFLICT DO NOTHING"
                )?.execute(params![id, turn, open, pid, start])?
            }
            Self::BindTurnlessHistory(id, open, process) => conn.prepare_cached(
                "UPDATE session_history_pending SET process_pid = ?3, process_start_time = ?4 \
                 WHERE session_id = ?1 AND turn_id IS NULL AND marker_open = ?2 \
                 AND (process_pid IS NULL OR (process_pid = ?3 AND process_start_time = ?4))"
            )?.execute(params![id, open, process.pid, process.start_time.to_le_bytes()])?,
            Self::MarkHistoryWriteFailed(id, turn, failure, owner) => {
                let (open, pid, start) = HistoryMarkerOwner::columns(*owner);
                conn.prepare_cached(
                    "INSERT INTO session_history_pending \
                     (session_id, turn_id, write_failed, native_harness, native_id, marker_open, process_pid, process_start_time) \
                     SELECT id, ?2, ?3, json_extract(data, '$.harness'), json_extract(data, '$.native.id'), ?4, ?5, ?6 \
                     FROM sessions WHERE id = ?1 AND (?2 IS NULL OR NOT EXISTS ( \
                        SELECT 1 FROM session_dispatch_repairs WHERE session_id = ?1 AND turn_id = ?2)) \
                     ON CONFLICT DO UPDATE SET write_failed = CASE WHEN write_failed = 0 THEN excluded.write_failed \
                     ELSE min(write_failed, excluded.write_failed) END, transcript_complete = 0, \
                     process_exited = CASE WHEN excluded.turn_id IS NULL THEN 0 ELSE process_exited END, \
                     (marker_open, process_pid, process_start_time) = ( \
                         SELECT marker_open, process_pid, process_start_time \
                         WHERE (excluded.marker_open IS NULL AND excluded.process_pid IS NULL) \
                            OR marker_open = excluded.marker_open \
                            OR (process_pid = excluded.process_pid AND process_start_time = excluded.process_start_time)) \
                     WHERE excluded.turn_id IS NOT NULL OR session_history_pending.process_exited = 0 \
                        OR session_history_pending.write_failed = 0"
                )?.execute(params![id, turn, *failure as i64, open, pid, start])?
            }
            Self::ConfirmHistoryTranscript(id, turn) => conn.prepare_cached(
                "UPDATE session_history_pending SET transcript_complete = 1 \
                 WHERE session_id = ?1 AND turn_id = ?2 AND write_failed IN (?3, ?4) \
                 AND EXISTS(SELECT 1 FROM turns WHERE session_id = ?1 AND turn_id = ?2 AND ended_at IS NOT NULL)"
            )?.execute(params![id, turn, HistoryWriteFailure::EndRecord as i64, HistoryWriteFailure::Checkpoint as i64])?,
            Self::EndHistoryTurn(id, turn) => {
                let failed = conn.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM session_history_pending \
                     WHERE session_id = ?1 AND turn_id = ?2 AND write_failed != 0)"
                )?.query_row(params![id, turn], |row| row.get::<_, bool>(0))?;
                if failed {
                    return Err(StoreError::GuardRefused);
                }
                conn.prepare_cached(
                    "DELETE FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2"
                )?.execute(params![id, turn])?
            }
            Self::RestoreHistoryTurn(id, turn) => conn.prepare_cached(
                "DELETE FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2 AND write_failed IN (0, ?3)"
            )?.execute(params![id, turn, HistoryWriteFailure::Checkpoint as i64])?,
            Self::ConfirmHistoryStart(id, turn) => conn.prepare_cached(
                "UPDATE session_history_pending SET native_started = 1 WHERE session_id = ?1 AND turn_id = ?2"
            )?.execute(params![id, turn])?,
            Self::ConfirmHistoryExit(id, turn) => conn.prepare_cached(
                "UPDATE session_history_pending SET process_exited = 1 WHERE session_id = ?1 AND turn_id = ?2"
            )?.execute(params![id, turn])?,
            Self::ConfirmTurnlessHistoryExit(id, owner, required) => {
                let (open, pid, start) = HistoryMarkerOwner::columns(*owner);
                let rows = conn.prepare_cached(
                    "UPDATE session_history_pending SET process_exited = 1 \
                     WHERE session_id = ?1 AND turn_id IS NULL \
                     AND ((process_pid = ?2 AND process_start_time = ?3) \
                          OR (process_pid IS NULL AND process_start_time IS NULL AND marker_open = ?4))"
                )?.execute(params![id, pid, start, open])?;
                if *required && rows == 0 {
                    return Err(StoreError::Refused("no matching turnless checkpoint for exit proof".into()));
                }
                rows
            }
            Self::ConfirmRestartHistoryExit(stamp, generation) => stamp.restart_proof(conn, *generation)?,
            Self::PromoteDispatch(id, turn, promotion, fallback) => {
                let failure = if *fallback { HistoryWriteFailure::Checkpoint as i64 } else { 0 };
                let rows = conn.prepare_cached(
                    "INSERT INTO session_history_pending (session_id, turn_id, promotion, write_failed, native_harness, native_id)
                     SELECT id, ?2, ?3, ?4, json_extract(data, '$.harness'), json_extract(data, '$.native.id')
                     FROM sessions WHERE id = ?1 AND NOT EXISTS (
                        SELECT 1 FROM session_dispatch_repairs WHERE session_id = ?1 AND turn_id = ?2)
                     ON CONFLICT DO UPDATE SET write_failed = CASE WHEN write_failed = 0 THEN excluded.write_failed ELSE write_failed END
                     WHERE session_history_pending.promotion = excluded.promotion
                       AND session_history_pending.process_exited = 0 AND session_history_pending.native_closed = 0"
                )?.execute(params![id, turn, promotion, failure])?;
                if rows == 0 {
                    return Err(StoreError::GuardRefused);
                }
                rows
            }
            Self::GuardHistory(stamps, op) => {
                for stamp in stamps {
                    stamp.check(conn)?;
                }
                return op.apply(conn, seqs, close_deadline, delivery);
            }
            Self::ConfirmHistoryClosure(id, turn) => conn.prepare_cached(
                "UPDATE session_history_pending SET native_closed = 1
                 WHERE session_id = ?1 AND turn_id = ?2 AND native_closed = 0"
            )?.execute(params![id, turn])?,
            Self::MarkDispatchBlocked(id, turn) => conn.prepare_cached(
                "UPDATE session_history_pending SET repair_disposition = 1
                 WHERE session_id = ?1 AND turn_id = ?2 AND repair_disposition <> 1
                 AND native_closed = 0 AND process_exited = 0 AND NOT EXISTS (SELECT 1 FROM turns
                 WHERE session_id = ?1 AND turn_id = ?2 AND ended_at IS NOT NULL
                 AND json_type(native_end, '$.Native') = 'object') AND EXISTS (SELECT 1 FROM sessions
                 WHERE id = ?1 AND state IN ('parked', 'stopped', 'failed'))"
            )?.execute(params![id, turn])?,
            Self::ResetDispatchAssessment(retrying) => conn.prepare_cached(
                "UPDATE session_history_pending SET repair_disposition = ?1
                 WHERE turn_id IS NOT NULL AND repair_disposition <> ?1"
            )?.execute([if *retrying { 2 } else { 0 }])?,
            Self::SetDispatchFailure(id, Some(turn)) => conn.prepare_cached(
                "INSERT INTO session_dispatch_failure (session_id, turn_id, transition)
                 SELECT id, ?2, randomblob(16) FROM sessions WHERE id = ?1 AND state = 'failed'
                 ON CONFLICT(session_id) DO UPDATE SET turn_id = excluded.turn_id, transition = excluded.transition"
            )?.execute(params![id, turn])?,
            Self::SetDispatchFailure(id, None) => conn.prepare_cached(
                "DELETE FROM session_dispatch_failure WHERE session_id = ?1"
            )?.execute([id])?,
            Self::RepairDispatch(revision, attempt, uid, may_park) => crate::dispatch_repair::apply(conn, *revision, *attempt, *uid, *may_park)?,
            Self::ClearDispatchRepairFence(revision) => conn.prepare_cached(
                "DELETE FROM session_dispatch_repair_fences WHERE session_id = ?1 AND turn_id = ?2 AND generation = ?3
                 AND NOT EXISTS (SELECT 1 FROM session_history_pending WHERE session_id = ?1 AND turn_id IS NOT NULL)
                 AND EXISTS (SELECT 1 FROM sessions WHERE id = ?1 AND state IN ('parked', 'stopped', 'failed'))"
            )?.execute(params![revision.session.as_bytes(), revision.turn.as_bytes(), revision.generation.as_bytes()])?,
            Self::RecordUnconfirmedDispatch(id, turn) => conn.prepare_cached(
                "INSERT INTO session_dispatch_unconfirmed (session_id, turn_id, native_harness, native_id) \
                 SELECT session_id, turn_id, native_harness, native_id FROM session_history_pending \
                 WHERE session_id = ?1 AND turn_id = ?2 AND native_started = 0 \
                 AND NOT EXISTS (SELECT 1 FROM turns WHERE session_id = ?1 AND turn_id = ?2 \
                      AND ended_at IS NOT NULL AND json_type(native_end, '$.Native') = 'object') \
                 ON CONFLICT DO NOTHING"
            )?.execute(params![id, turn])?,
            Self::FinishDispatchRecovery(id, turn, last) => {
                let rows = conn.prepare_cached(
                    "DELETE FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2 \
                     AND process_exited = 1 AND write_failed IN (?3, ?4) \
                     AND EXISTS(SELECT 1 FROM turns WHERE session_id = ?1 AND turn_id = ?2 \
                     AND ended_at IS NOT NULL AND json_type(native_end, '$.Native') = 'object')"
                )?.execute(params![id, turn, HistoryWriteFailure::EndRecord as i64, HistoryWriteFailure::Checkpoint as i64])?;
                if rows == 0 {
                    let failed: Option<i64> = conn.prepare_cached(
                        "SELECT write_failed FROM session_history_pending \
                         WHERE session_id = ?1 AND turn_id = ?2 AND process_exited = 1"
                    )?.query_row(params![id, turn], |row| row.get(0)).optional()?;
                    match failed {
                        None => return Err(StoreError::GuardRefused),
                        Some(0) => {
                            conn.prepare_cached(
                                "INSERT INTO session_history_pending (session_id) VALUES (?1) ON CONFLICT DO NOTHING"
                            )?.execute(params![id])?;
                            conn.prepare_cached(
                                "DELETE FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2"
                            )?.execute(params![id, turn])?;
                        }
                        Some(_) => {}
                    }
                }
                conn.prepare_cached(
                    "DELETE FROM session_dispatch_unconfirmed WHERE session_id = ?1 AND turn_id = ?2 \
                     AND EXISTS(SELECT 1 FROM turns WHERE session_id = ?1 AND turn_id = ?2 \
                     AND ended_at IS NOT NULL AND outcome IS NOT NULL)"
                )?.execute(params![id, turn])?;
                if let Some((candidate, last)) = last {
                    let session = SessionId::from_uuid(Uuid::from_bytes(*id));
                    let current = crate::sessions::get(conn, session)?.and_then(|row| row.last_turn);
                    let may_publish = match current {
                        None => true,
                        Some(current) if current.turn == *candidate => true,
                        Some(current) => crate::turns::follows(conn, session, *candidate, current.turn)?,
                    };
                    if may_publish {
                        conn.prepare_cached(
                            "UPDATE sessions SET data = json_set(data, '$.last_turn', json(?2)) WHERE id = ?1"
                        )?.execute(params![id, last])?;
                    }
                }
                1
            }
            Self::SettleHistory(id) => conn.prepare_cached(
                "DELETE FROM session_history_pending WHERE session_id = ?1 AND turn_id IS NULL AND write_failed = 0"
            )?.execute(params![id])?,
            Self::SettleCleanHistory(id, turn) => {
                if crate::dispatch_repair::retired(conn, id, turn)? {
                    return Ok(0);
                }
                let ended = conn.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM turns WHERE session_id = ?1 AND turn_id = ?2 \
                     AND ended_at IS NOT NULL AND json_type(native_end, '$.Native') = 'object')"
                )?.query_row(params![id, turn], |row| row.get::<_, bool>(0))?;
                if !ended {
                    return Err(StoreError::GuardRefused);
                }
                let rows = conn.prepare_cached(
                    "DELETE FROM session_history_pending WHERE session_id = ?1 \
                     AND ((turn_id IS NULL AND write_failed = 0) OR (turn_id = ?2 AND write_failed IN (0, ?3)))"
                )?.execute(params![id, turn, HistoryWriteFailure::Checkpoint as i64])?;
                rows + conn.prepare_cached(
                    "DELETE FROM session_dispatch_unconfirmed WHERE session_id = ?1 AND turn_id = ?2"
                )?.execute(params![id, turn])?
            }
            Self::ReserveFork(child, source, endpoint, owner) => {
                let (harness, native) = owner.as_ref().map_or((None, None), |(harness, native)| (Some(harness), Some(native)));
                let rows = conn.prepare_cached(
                    "INSERT INTO session_forks (child, source, source_data) \
                     SELECT ?1, id, json_set(data, '$.endpoint', ?3) FROM sessions WHERE id = ?2 \
                     AND (?4 IS NULL OR (json_extract(data, '$.harness.kind') = json_extract(?4, '$.kind') \
                        AND json_extract(data, '$.harness.agent') IS json_extract(?4, '$.agent') \
                        AND json_extract(data, '$.native.id') = ?5))"
                )?.execute(params![child, source, endpoint, harness, native])?;
                if rows != 1 {
                    return Err(StoreError::Refused("the source conversation changed; retry the fork".into()));
                }
                rows
            }
            Self::StageForkLife(child, operation) => {
                let rows = conn.prepare_cached(
                    "INSERT INTO broker_delivery_owner_operations
                         (operation_id, session_id, fork_reservation_id, kind, outcome)
                     SELECT ?2, child, child, 'provisional_fork_life', 'pending'
                     FROM session_forks WHERE child = ?1 AND committed = 0
                         AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = ?1)
                     ON CONFLICT(fork_reservation_id) DO NOTHING",
                )?.execute(params![child, operation])?;
                if rows != 1 {
                    return Err(StoreError::Refused("fork_reservation_stale".into()));
                }
                rows
            }
            Self::RecordForkNative(child, native) => conn.prepare_cached(
                "UPDATE session_forks SET native = ?2, reap_confirmed = CASE \
                 WHEN json_extract(native, '$.id') IS json_extract(?2, '$.id') THEN reap_confirmed ELSE 0 END \
                 WHERE child = ?1 AND (acp_fork_source IS NULL
                     OR json_extract(native, '$.id') = json_extract(?2, '$.id'))"
            )?.execute(params![child, native])?,
            Self::ConfirmForkReap(child, native) => {
                let rows = conn.prepare_cached(
                    "UPDATE session_forks SET reap_confirmed = 1 WHERE child = ?1 \
                     AND json_extract(native, '$.id') = ?2 \
                     AND json_extract(source_data, '$.native.id') IS NOT ?2"
                )?.execute(params![child, native])?;
                if rows != 1 {
                    return Err(StoreError::GuardRefused);
                }
                rows
            }
            Self::FinishFork(child) => conn.prepare_cached(
                "DELETE FROM session_forks WHERE child = ?1"
            )?.execute(params![child])?,
            Self::FinishDiscardedFork(child, native) => {
                let receipt = conn.prepare_cached(
                    "DELETE FROM session_forks WHERE child = ?1 \
                     AND json_extract(native, '$.id') = ?2 \
                     AND json_extract(source_data, '$.native.id') IS NOT ?2 \
                     AND acp_fork_source IS NOT NULL AND acp_fork_attempt IS NOT NULL \
                     AND acp_discard_failure IS NULL \
                     AND NOT EXISTS(SELECT 1 FROM sessions WHERE id = ?1) \
                     RETURNING source, acp_fork_attempt, acp_fork_source"
                )?.query_row(params![child, native], |row| {
                    Ok((row.get::<_, IdBytes>(0)?, row.get::<_, Option<IdBytes>>(1)?, row.get::<_, Option<String>>(2)?))
                }).optional()?.ok_or(StoreError::GuardRefused)?;
                let (source, attempt, binding) = receipt;
                if let (Some(attempt), Some(binding)) = (attempt, binding) {
                    conn.prepare_cached(
                        "DELETE FROM acp_session_operations WHERE session_id = ?1 AND attempt_id = ?2 \
                         AND kind = 'fork' \
                         AND namespace = json_array(json_extract(?3, '$[0]'), json_extract(?3, '$[1]')) \
                         AND native_id = json_extract(?3, '$[2]')"
                    )?.execute(params![source, attempt, binding])?;
                }
                1
            }
            Self::ChangeAcpForkDiscard { child, attempt, target, change } => {
                let terminal = crate::forks::change_acp_discard(conn, *child, *attempt, target, *change)?;
                if terminal {
                    return Ok(1 + delete_session_rows(conn, seqs, child.as_bytes())?);
                }
                1
            }
            Self::RecordForkCommit(child) => {
                let rows = conn.prepare_cached(
                    "UPDATE session_forks SET committed = 1 WHERE child = ?1 AND committed = 0"
                )?.execute(params![child])?;
                if rows != 1 {
                    return Err(StoreError::Refused("the fork reservation is no longer available".into()));
                }
                rows
            }
            Self::ReserveAcpForkOpen { child, source, attempt } => {
                let current = acp_lifecycle::require_pending(conn, source, *attempt)?;
                if current.operation.kind != OperationKind::Fork {
                    return Err(StoreError::Refused("ACP fork does not match the source intent".into()));
                }
                let rows = conn.prepare_cached(
                    "UPDATE session_forks SET acp_fork_attempt = ?3
                     WHERE child = ?1 AND source = ?2 AND committed = 0 AND acp_fork_attempt IS NULL"
                )?.execute(params![child.as_bytes(), current.operation.session.as_bytes(), attempt.as_bytes()])?;
                if rows != 1 {
                    return Err(StoreError::Refused("the ACP fork reservation is no longer available".into()));
                }
                rows
            }
            Self::RecordAcpForkOwnership { child, source, attempt, target, step } => {
                use acp_lifecycle::OperationState;
                let late = matches!(step, ForkOwnershipStep::Late);
                let copy = matches!(step, ForkOwnershipStep::Copy);
                let current = acp_lifecycle::operation_record(conn, source)?
                    .filter(|current| current.operation.attempt == *attempt
                        && current.operation.kind == OperationKind::Fork
                        && (current.operation.state == OperationState::Pending
                            || late && matches!(current.operation.state, OperationState::Failed { settled: false, .. })))
                    .ok_or_else(|| StoreError::Refused("ACP fork does not match the source intent".into()))?;
                if source == target || source.namespace != target.namespace {
                    return Err(StoreError::Refused("ACP fork does not match the source intent".into()));
                }
                acp_lifecycle::require_current_owner(conn, source, &current)?;
                acp_lifecycle::require_free_target(conn, target, *child)?;
                let rows = conn.prepare_cached(
                    "UPDATE session_forks SET committed = ?8, acp_fork_source = json_array(?4, ?5, ?6), acp_late_cleanup = ?9
                     WHERE child = ?1 AND source = ?2 AND committed = 0
                         AND acp_fork_attempt = ?3 AND acp_late_cleanup = 0
                         AND acp_discard_dispatch IS NULL AND acp_discard_failure IS NULL
                         AND json_extract(native, '$.id') = ?7
                         AND (acp_fork_source IS CASE WHEN ?8 THEN json_array(?4, ?5, ?6) ELSE NULL END
                              OR (?9 AND acp_fork_source = json_array(?4, ?5, ?6)))"
                )?.execute(params![child.as_bytes(), current.operation.session.as_bytes(), attempt.as_bytes(),
                    source.namespace.agent, source.namespace.store.tag(), source.native_id, target.native_id, copy, late])?;
                if rows != 1 {
                    return Err(StoreError::Refused("the ACP fork reservation is no longer available".into()));
                }
                rows
            }
            Self::PublishAcpFork { child, source, attempt, target, publish } => {
                let matches = conn.prepare_cached(
                    "SELECT EXISTS (SELECT 1 FROM session_forks WHERE child = ?1 AND committed = 1
                         AND acp_fork_attempt = ?2 AND acp_fork_source = json_array(?3, ?4, ?5)
                         AND acp_discard_dispatch IS NULL AND acp_discard_failure IS NULL
                         AND json_extract(native, '$.id') = ?6)"
                )?.query_row(params![child.as_bytes(), attempt.as_bytes(), source.namespace.agent,
                    source.namespace.store.tag(), source.native_id, target.native_id], |row| row.get::<_, bool>(0))?;
                if !matches {
                    return Err(StoreError::Refused("the ACP fork copy does not match its receipt".into()));
                }
                let current = acp_lifecycle::require_pending(conn, source, *attempt)?;
                if current.operation.kind != OperationKind::Fork {
                    return Err(StoreError::Refused("ACP fork does not match the source intent".into()));
                }
                acp_lifecycle::require_free_target(conn, target, *child)?;
                let rows = publish.apply(conn, seqs, close_deadline, delivery)?;
                acp_lifecycle::pin_new_binding(conn, target, *child)?;
                return Ok(rows + acp_lifecycle::settle(conn, source, *attempt, None)? as u64);
            }
            Self::PublishFork(child, life_operation, upsert) => {
                let available = conn.prepare_cached(
                    "SELECT EXISTS (SELECT 1 FROM session_forks WHERE child = ?1 AND committed = 1
                         AND acp_discard_dispatch IS NULL AND acp_discard_failure IS NULL)
                         AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = ?1)
                         AND (SELECT operation_id FROM broker_delivery_owner_operations
                              WHERE fork_reservation_id = ?1 AND outcome = 'pending') IS ?2",
                )?.query_row(params![child, life_operation], |row| row.get::<_, bool>(0))?;
                if !available {
                    return Err(StoreError::Refused("fork_reservation_stale".into()));
                }
                let incarnation = life_operation.map(|operation| {
                    conn.prepare_cached(
                        "UPDATE broker_delivery_owner_operations SET outcome = 'publishing'
                         WHERE fork_reservation_id = ?1 AND operation_id = ?2 AND outcome = 'pending'
                         RETURNING sequence",
                    )?.query_row(params![child, operation], |row| row.get::<_, i64>(0))
                }).transpose()?;
                upsert.apply(conn, seqs, close_deadline, delivery)?;
                if let Some(incarnation) = incarnation {
                    conn.prepare_cached(
                        "INSERT INTO broker_delivery_turn_owners
                            (session_id, session_incarnation, revision, life_id)
                         VALUES (?1, ?2, ?3, ?3)",
                    )?.execute(params![child, incarnation, crate::forks::FIRST_ACTOR_LIFE])?;
                }
                let rows = conn.prepare_cached(
                    "INSERT INTO turn_inputs (session_id, after_seq, n, turn_id, echo_id, data) \
                     SELECT session_id, after_seq, n, turn_id, echo_id, data FROM session_fork_inputs \
                     WHERE session_id = ?1",
                )?.execute(params![child])?;
                let finished = conn.prepare_cached(
                    "DELETE FROM session_forks WHERE child = ?1 AND committed = 1",
                )?.execute(params![child])?;
                rows + finished
            }
            Self::CheckForkSource { session, through, native_id } => {
                let settled = conn.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1 \
                     AND state IN ('idle', 'parked', 'stopped') \
                     AND NOT EXISTS(SELECT 1 FROM session_history_pending WHERE session_id = ?1) \
                     AND NOT EXISTS(SELECT 1 FROM session_dispatch_repair_fences WHERE session_id = ?1) \
                     AND (SELECT turn_id FROM turns WHERE session_id = ?1 AND ended_at IS NOT NULL \
                          AND json_type(native_end, '$.Native') = 'object' \
                          ORDER BY transcript_seq DESC, turn_id DESC LIMIT 1) = ?2 \
                     AND json_extract(data, '$.native.id') = ?3)",
                )?.query_row(params![session, through, native_id], |row| row.get::<_, bool>(0))?;
                if !settled {
                    return Err(StoreError::Refused("the source history changed; retry the fork".into()));
                }
                0
            }
            Self::CopyTranscript(TranscriptCopy { from, to, through, boundary, label_ids }) => {
                // The next new item of `to` numbers above the copied ones.
                let offset = seqs.last(conn, to)?;
                seqs.forget(to);
                let mut rows = conn
                    .prepare_cached(
                        "INSERT OR IGNORE INTO turns (session_id, turn_id, started_at, ended_at, outcome, token_usage_inherited, native_end, transcript_seq, user_item, start_recorded) \
                         SELECT ?2, turn_id, started_at, ended_at, outcome, 1, native_end, transcript_seq + ?3, user_item, start_recorded FROM turns \
                         WHERE session_id = ?1 AND ended_at IS NOT NULL AND (?4 IS NULL OR transcript_seq <= ?4)",
                    )?
                    .execute(params![from, to, offset, boundary])?;
                rows += conn
                    .prepare_cached(
                        "INSERT OR IGNORE INTO items (session_id, item_id, seq, turn_id, data, updated_at, blob, created_at) \
                         SELECT ?2, item_id, seq + ?3, turn_id, data, updated_at, blob, created_at FROM items \
                         WHERE session_id = ?1 AND item_id != ?1 \
                         AND item_id NOT IN (SELECT unhex(value) FROM json_each(?5)) AND (turn_id IS NULL \
                         OR (?4 IS NULL AND turn_id NOT IN \
                             (SELECT turn_id FROM turns WHERE session_id = ?1 AND ended_at IS NULL)) \
                         OR (?4 IS NOT NULL AND turn_id IN \
                             (SELECT turn_id FROM turns WHERE session_id = ?1 AND ended_at IS NOT NULL AND transcript_seq <= ?4)))",
                    )?
                    .execute(params![from, to, offset, boundary, label_ids])?;
                let reserved = conn.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM session_forks WHERE child = ?1)",
                )?.query_row(params![to], |row| row.get::<_, bool>(0))?;
                if reserved && let Some(through) = through {
                    rows += conn.prepare_cached(
                        "UPDATE turns SET native_end = json_set(native_end, '$.Native.conversation', \
                         json_object('harness', json_extract(source_data, '$.harness'), \
                                     'id', json_extract(native, '$.id'))) \
                         FROM session_forks WHERE child = ?1 AND session_id = ?1 AND turn_id = ?2 \
                         AND json_type(native_end, '$.Native.conversation') = 'object' \
                         AND json_extract(native, '$.id') IS NOT NULL",
                    )?.execute(params![to, through])?;
                }
                let inputs = if reserved { "session_fork_inputs" } else { "turn_inputs" };
                rows += conn
                    .prepare_cached(&format!(
                        "INSERT OR IGNORE INTO {inputs} (session_id, after_seq, n, turn_id, echo_id, data) \
                         SELECT ?2, after_seq + ?3, n, turn_id, echo_id, data FROM turn_inputs \
                         WHERE session_id = ?1 AND turn_id IN \
                         (SELECT turn_id FROM turns WHERE session_id = ?1 AND ended_at IS NOT NULL AND (?4 IS NULL OR transcript_seq <= ?4))",
                    ))?
                    .execute(params![from, to, offset, boundary])?;
                rows
            }
            Self::SetRestartTurn { session, turn } => match turn {
                Some(turn) => conn.prepare_cached(
                    "INSERT INTO session_restart_turns (session_id, turn_id) VALUES (?1, ?2) \
                     ON CONFLICT(session_id) DO UPDATE SET turn_id = excluded.turn_id"
                )?.execute(params![session, turn])?,
                None => conn.prepare_cached("DELETE FROM session_restart_turns WHERE session_id = ?1")?
                    .execute(params![session])?,
            },
            Self::ClaimRestartTurn(session, turn) => conn.prepare_cached(
                "INSERT INTO session_restart_turns (session_id, turn_id) VALUES (?1, ?2)
                 ON CONFLICT(session_id) DO NOTHING"
            )?.execute(params![session, turn])?,
            Self::BindDispatchInterruption(session, turn) => {
                let cleared = conn.prepare_cached("DELETE FROM session_dispatch_interruption WHERE session_id = ?1")?
                    .execute([session])?;
                cleared + conn.prepare_cached(
                    "INSERT INTO session_dispatch_interruption (session_id, turn_id)
                     SELECT p.session_id, p.turn_id FROM session_history_pending p
                     JOIN sessions s ON s.id = p.session_id
                     WHERE p.session_id = ?1 AND p.turn_id = ?2
                       AND json_extract(s.data, '$.interrupted.mid_turn') = 1",
                )?.execute(params![session, turn])?
            }
            Self::ReleaseRestartTurn(session, turn) => conn.prepare_cached(
                "DELETE FROM session_restart_turns WHERE session_id = ?1 AND turn_id = ?2"
            )?.execute(params![session, turn])?,
            Self::SetSessionEventSeq { session, seq } => conn
                .prepare_cached("UPDATE sessions SET event_seq = max(event_seq, ?2) WHERE id = ?1")?
                .execute(params![session, seq])?,
            Self::UpsertTurn { session, turn, started_at, ended_at, outcome, token_usage, native_end } => {
                let last = seqs.last(conn, session)?;
                let position = conn.prepare_cached(
                    "INSERT INTO turns (session_id, turn_id, started_at, ended_at, outcome, token_usage, native_end, transcript_seq, start_recorded) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?4 IS NULL) \
                     ON CONFLICT(session_id, turn_id) DO UPDATE SET started_at = excluded.started_at, \
                     ended_at = excluded.ended_at, outcome = excluded.outcome, token_usage = excluded.token_usage, \
                     native_end = excluded.native_end, acceptance_only = 0, \
                     start_recorded = max(turns.start_recorded, excluded.start_recorded) RETURNING transcript_seq",
                )?
                .query_row(params![session, turn, started_at, ended_at, outcome, token_usage, native_end, last + 1],
                    |row| row.get::<_, Option<i64>>(0))?;
                if position.is_some_and(|position| position > last) {
                    seqs.last.insert(*session, last + 1);
                }
                1
            }
            Self::PersonStart(session, turn, confirmed) => {
                let changed = conn
                    .prepare_cached(if *confirmed {
                        "UPDATE broker_delivery_owner_operations SET person_verdict = 'sent'
                         WHERE session_id = ?1 AND person_turn = ?2 AND person_key IS NOT NULL"
                    } else {
                        "UPDATE broker_delivery_owner_operations SET person_key = NULL, person_request = NULL,
                         person_turn = NULL, person_verdict = NULL, person_ended_at = NULL
                         WHERE session_id = ?1 AND person_turn = ?2 AND person_key IS NOT NULL"
                    })?
                    .execute(params![session, turn])?;
                if !*confirmed && changed != 0 {
                    crate::kv::delete_hosted_message(
                        conn,
                        SessionId::from_uuid(Uuid::from_bytes(*session)),
                        TurnId::from_uuid(Uuid::from_bytes(*turn)),
                    )?;
                }
                changed
            }
            Self::RecordAcceptedTurn(session, turn, accepted_at) => {
                if crate::dispatch_repair::retired(conn, session, turn)? {
                    return Err(StoreError::GuardRefused);
                }
                let source_exists = conn.prepare_cached("SELECT 1 FROM sessions WHERE id = ?1")?
                    .exists([session])?;
                if !source_exists {
                    return Err(StoreError::GuardRefused);
                }
                let next = seqs.last(conn, session)? + 1;
                let rows = conn.prepare_cached(
                    "INSERT INTO turns (session_id, turn_id, started_at, transcript_seq, acceptance_only)
                     VALUES (?1, ?2, ?3, ?4, 1) ON CONFLICT(session_id, turn_id) DO NOTHING",
                )?.execute(params![session, turn, accepted_at, next])?;
                if rows != 0 {
                    seqs.last.insert(*session, next);
                }
                rows
            }
            // One record per echo: a repeated write keeps the first.
            Self::RecordInput { session, after_seq, n, turn, echo, data } => conn
                .prepare_cached(
                    "INSERT OR IGNORE INTO turn_inputs (session_id, after_seq, n, turn_id, echo_id, data) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )?
                .execute(params![session, after_seq, n, turn, echo, data])?,
            // A late proof: names the turn only with an item stored for it.
            Self::NameTurn { session, turn, item } => conn
                .prepare_cached(
                    "UPDATE turns SET user_item = ?3 \
                     WHERE session_id = ?1 AND turn_id = ?2 AND user_item IS NULL \
                     AND start_recorded = 1 \
                     AND EXISTS (SELECT 1 FROM items \
                         WHERE session_id = ?1 AND item_id = ?3 AND turn_id = ?2)",
                )?
                .execute(params![session, turn, item])?,
            Self::ClearOpenQuestions(session) => conn
                .prepare_cached(
                    "UPDATE sessions SET data = json_remove(data, '$.open_questions') WHERE id = ?1",
                )?
                .execute(params![session])?,
            Self::UpsertItem { session, item, insert_only, names_turn, turn, seq: requested, blob, data, updated_at } => {
                // Update first: streaming rewrites an item ~10x for every time
                // it is inserted, and a plain `UPDATE` by primary key is one
                // b-tree descent with no statement journal, where an upsert
                // probes, conflicts, then updates (and copies each touched
                // page into the statement's rollback journal). An update keeps
                // the row's `seq` (transcript order = first appearance).
                let updated = if *insert_only { 0 } else { conn
                    .prepare_cached(
                        "UPDATE items SET turn_id = ?3, data = ?4, updated_at = ?5, blob = ?6 \
                         WHERE session_id = ?1 AND item_id = ?2",
                    )?
                    .execute(params![session, item, turn, data, updated_at, blob])? };
                if updated == 0 {
                    let last = seqs.last(conn, session)?;
                    // A requested number is honoured only if it is above every
                    // number in use (`items_session_seq` is unique and
                    // transcript order is `seq` order); anything else falls
                    // back to the next. The counter advances exactly once per
                    // new item.
                    let next = requested.filter(|&r| r > last).unwrap_or(last + 1);
                    // The first insert's write time is the item's creation
                    // time; the update above never changes it.
                    let inserted = conn.prepare_cached(
                        "INSERT INTO items (session_id, item_id, seq, turn_id, data, updated_at, blob, created_at) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?6) \
                         ON CONFLICT(session_id, item_id) DO NOTHING",
                    )?.execute(params![session, item, next, turn, data, updated_at, blob])?;
                    if inserted == 0 {
                        if *names_turn {
                            name_turn(conn, session, turn.as_ref(), item)?;
                        }
                        return Ok(0);
                    }
                    seqs.last.insert(*session, next);
                }
                if *names_turn {
                    name_turn(conn, session, turn.as_ref(), item)?;
                }
                1
            }
            Self::BrokerDelivery(command) => return command.apply(conn, seqs, close_deadline, delivery),
            Self::UpsertDelegation { child, parent, root, status, generation, terminal, notified, data, updated_at } => {
                let id = crate::broker_delivery::GenerationId {
                    parent: SessionId::from_uuid(Uuid::from_bytes(*parent)),
                    child: SessionId::from_uuid(Uuid::from_bytes(*child)),
                    generation: *generation,
                };
                crate::broker_delivery::require_ordinary_delegation_write(conn, id, *terminal)?;
                conn.prepare_cached(crate::delegations::UPSERT_SQL)?
                    .execute(params![child, parent, root, status, notified, data, updated_at])?
            }
            Self::UpsertOperation { id, kind, key, state, data, created_at, updated_at } => conn
                .prepare_cached(
                    "INSERT INTO operations (id, kind, idempotency_key, state, data, created_at, updated_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) \
                     ON CONFLICT(id) DO UPDATE SET kind = excluded.kind, \
                     idempotency_key = excluded.idempotency_key, state = excluded.state, \
                     data = excluded.data, created_at = excluded.created_at, \
                     updated_at = excluded.updated_at",
                )?
                .execute(params![id, kind, key, state, data, created_at, updated_at])?,
            Self::UpsertEndpointProfile { id, name, data } => conn
                .prepare_cached(
                    "INSERT INTO endpoint_profiles (id, name, data) VALUES (?1, ?2, ?3) \
                     ON CONFLICT(id) DO UPDATE SET name = excluded.name, data = excluded.data",
                )?
                .execute(params![id, name, data])?,
            Self::DeleteEndpointProfile(id) => conn
                .prepare_cached("DELETE FROM endpoint_profiles WHERE id = ?1")?
                .execute(params![id])?,
            Self::UpsertPlugin { name, data, added_at } => conn
                .prepare_cached(
                    "INSERT INTO plugins (name, data, added_at) VALUES (?1, ?2, ?3) \
                     ON CONFLICT(name) DO UPDATE SET data = excluded.data, \
                     added_at = excluded.added_at",
                )?
                .execute(params![name, data, added_at])?,
            Self::DeletePlugin(name, delete_lists) => {
                if !delete_lists {
                    crate::plugins::check_plugin_removal(conn, name)?;
                }
                conn.prepare_cached("DELETE FROM plugins WHERE name = ?1")?.execute(params![name])?
            }
            Self::SaveExtensionState(session, plugin, state, digest) => {
                let sql = if state.revision == 0 {
                    "INSERT INTO extension_state(session, plugin, revision, data, digest, mark)
                     SELECT ?1,?2,1,?4,?5,randomblob(16) WHERE ?6 IS NULL
                     ON CONFLICT(session,plugin) DO NOTHING"
                } else {
                    crate::plugins::extension_state(conn, *session, plugin)?
                        .ok_or(StoreError::GuardRefused)?;
                    "UPDATE extension_state SET revision=revision+1,data=?4,digest=?5
                     WHERE session=?1 AND plugin=?2 AND revision=?3 AND version=1 AND mark=?6"
                };
                let rows = conn.prepare_cached(sql)?.execute(params![
                    session.as_bytes(), plugin, state.revision, state.data, digest, state.id
                ])?;
                if rows != 1 {
                    return Err(StoreError::GuardRefused);
                }
                1
            }
            Self::PutMcpServer {
                name,
                data,
                revision,
                created_at,
                updated_at,
                expected_revision,
            } => match expected_revision {
                None => conn
                    .prepare_cached(
                        "INSERT INTO mcp_servers (name, data, revision, created_at, updated_at) \
                         VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(name) DO NOTHING",
                    )?
                    .execute(params![name, data, revision, created_at, updated_at])?,
                Some(expected_revision) => conn
                    .prepare_cached(
                        "UPDATE mcp_servers SET data = ?2, revision = ?3, updated_at = ?4 \
                         WHERE name = ?1 AND revision = ?5",
                    )?
                    .execute(params![name, data, revision, updated_at, expected_revision])?,
            },
            Self::DeleteMcpServer(name) => conn
                .prepare_cached("DELETE FROM mcp_servers WHERE name = ?1")?
                .execute(params![name])?,
            Self::PutScheduledSend { id, session, state, due_at, updated_at, data } => conn
                .prepare_cached(
                    "INSERT INTO scheduled_sends (id, session_id, state, due_at, updated_at, data) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                     ON CONFLICT(id) DO UPDATE SET state = excluded.state, \
                     due_at = excluded.due_at, updated_at = excluded.updated_at, \
                     data = excluded.data",
                )?
                .execute(params![id, session, state, due_at, updated_at, data])?,
            // Terminal history stays while its session still has any
            // interruption: startup reconciliation reads sends created since
            // the stop to avoid reviving a retry whose cancellation failed.
            Self::PruneScheduledSends(before) => conn
                .prepare_cached(include_str!("queries/prune_scheduled_sends.sql"))?
                .execute(params![before])?,
            Self::DiscardPendingCopies => conn.execute(
                "UPDATE plugin_selections SET data=json_set(data,
                    '$.generation', coalesce(data->>'generation',0)+1,
                    '$.selection.extensions', json((
                        SELECT json_group_array(json(item.value) ORDER BY item.key)
                        FROM json_each(plugin_selections.data,'$.selection.extensions') item
                        WHERE item.value->>'pending_from' IS NULL)))
                 WHERE scope='session' AND instr(data,'pending_from') AND EXISTS (
                    SELECT 1 FROM json_each(CASE WHEN json_valid(data) AND selection_decodes(data) THEN data END,
                        '$.selection.extensions') item
                    WHERE item.value->>'pending_from' IS NOT NULL)", [])?,
            Self::PutPluginSelection { scope, id, data, updated_at } => conn
                .prepare_cached(
                    "INSERT INTO plugin_selections (scope, scope_id, data, updated_at) \
                     VALUES (?1, ?2, ?3, ?4) \
                     ON CONFLICT(scope, scope_id) DO UPDATE SET data = excluded.data, \
                     updated_at = excluded.updated_at",
                )?
                .execute(params![scope, id, data, updated_at])?,
            Self::InsertPluginSelection { scope, data, updated_at } => {
                let rows = conn.prepare_cached(
                    "INSERT INTO plugin_selections (scope, scope_id, data, updated_at) \
                     SELECT ?1, ?2, ?3, ?4 WHERE \
                     (?1 = 'project' AND EXISTS (SELECT 1 FROM projects WHERE id = ?2)) OR \
                     (?1 = 'session' AND EXISTS (SELECT 1 FROM sessions WHERE id = ?2))",
                )?.execute(params![scope.tag(), scope.id_bytes(), data, updated_at])?;
                if rows == 0 {
                    return Err(StoreError::Constraint("plugin selection owner no longer exists".into()));
                }
                rows
            }
            Self::UpdatePluginSelection { scope, data, updated_at, required, affected } => {
                if let SelectionScope::Project(project) = scope {
                    crate::plugins::selection(conn, *scope)?;
                    let sessions = crate::plugins::revoke_pending(conn, *project, data)?;
                    if let Some(affected) = affected {
                        *affected.lock() = sessions;
                    }
                }
                let rows = conn.prepare_cached(
                    "UPDATE plugin_selections SET data = ?3, updated_at = ?4 \
                     WHERE scope = ?1 AND scope_id = ?2",
                )?.execute(params![scope.tag(), scope.id_bytes(), data, updated_at])?;
                if rows == 0 {
                    if crate::plugins::selection(conn, *scope)?.is_some() {
                        return Err(StoreError::Constraint("plugin selection update failed".into()));
                    }
                    if *required {
                        return Err(StoreError::SelectionMissing);
                    }
                }
                rows
            }
            Self::DeletePluginSelection { scope, id } => conn
                .prepare_cached("DELETE FROM plugin_selections WHERE scope = ?1 AND scope_id = ?2")?
                .execute(params![scope, id])?,
            Self::AgentJob(id, job, data, insert) => {
                let key = format!("agent-job:{id}:{job}");
                let rows = if *insert {
                    let count = conn.prepare_cached(
                        "INSERT INTO kv(key,value) SELECT ?1, CAST(?2 AS BLOB) FROM sessions WHERE id=?3"
                    )?.execute(params![key, data, id.as_bytes()])?;
                    if count == 0 {
                        return Err(StoreError::NotFound(format!("session {id}")));
                    }
                    count
                } else {
                    conn.prepare_cached(
                        "UPDATE kv SET value=CAST(json_patch(CAST(value AS TEXT),?2) AS BLOB)
                         WHERE key=?1 AND json_extract(CAST(value AS TEXT),'$.state')!='finished'"
                    )?.execute(params![key, data])?
                };
                conn.prepare_cached(
                    "DELETE FROM kv WHERE rowid IN (
                       SELECT rowid FROM kv WHERE key GLOB ?1 AND
                       CASE WHEN length(value)<>8 AND json_valid(CAST(value AS TEXT))
                       THEN json_extract(CAST(value AS TEXT),'$.state')='finished'
                         AND (json_extract(CAST(value AS TEXT),'$.cause') IS NOT 'shutdown'
                           OR json_extract(CAST(value AS TEXT),'$.told')) END
                       ORDER BY rowid LIMIT (SELECT max(count(*)-100,0) FROM kv WHERE key GLOB ?1))"
                )?.execute([format!("agent-job:{id}:*")])?;
                rows
            }
            Self::PutKv { key, value } => conn
                .prepare_cached(
                    "INSERT INTO kv (key, value) VALUES (?1, ?2) \
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                )?
                .execute(params![key, value])?,
            Self::DeleteKv(key) => conn
                .prepare_cached("DELETE FROM kv WHERE key = ?1")?
                .execute(params![key])?,
            Self::RequireKvValue(key, value) => {
                if crate::kv::get(conn, key)?.as_deref() != Some(value.as_slice()) {
                    return Err(StoreError::GuardRefused);
                }
                0
            }
            Self::ReplaceKvValue {
                key,
                expected,
                value,
            } => conn
                .prepare_cached("UPDATE kv SET value = ?3 WHERE key = ?1 AND value = ?2")?
                .execute(params![key, expected, value])?,
            Self::PutCanopyOutbox(row) => {
                let inserted = conn
                    .prepare_cached(
                        "INSERT INTO canopy_outbox \
                         (id, origin, account, turns, rejections, not_before, created_at, body) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    )?
                    .execute(params![
                        row.id,
                        row.origin,
                        row.account,
                        row.turns,
                        row.rejections,
                        row.not_before.as_millis(),
                        row.created_at.as_millis(),
                        row.body
                    ])?;
                // Bounded while offline for long: the oldest rows go first.
                conn.prepare_cached(
                    "DELETE FROM canopy_outbox WHERE origin = ?1 AND id IN \
                     (SELECT id FROM canopy_outbox WHERE origin = ?1 \
                      ORDER BY id DESC LIMIT -1 OFFSET ?2)",
                )?
                .execute(params![
                    row.origin,
                    crate::canopy_outbox::MAX_ROWS_PER_ORIGIN
                ])?;
                inserted
            }
            Self::RetryCanopyOutbox {
                id,
                rejections,
                not_before,
            } => conn
                .prepare_cached(
                    "UPDATE canopy_outbox SET rejections = ?2, not_before = ?3 WHERE id = ?1",
                )?
                .execute(params![id, rejections, not_before])?,
            Self::DeleteCanopyOutbox(id) => conn
                .prepare_cached("DELETE FROM canopy_outbox WHERE id = ?1")?
                .execute(params![id])?,
            Self::ClearCanopyOutbox {
                origin,
                keep_account,
            } => conn
                .prepare_cached(
                    "DELETE FROM canopy_outbox \
                     WHERE origin = ?1 AND (?2 IS NULL OR account != ?2)",
                )?
                .execute(params![origin, keep_account])?,
            Self::Watch(op) => return op.apply(conn),
            Self::Guarded(guarded) => {
                if !(guarded.check)() {
                    return Err(StoreError::GuardRefused);
                }
                return guarded.op.apply(conn, seqs, close_deadline, delivery);
            }
            Self::Batch(ops) | Self::BatchOneRowEach(ops) => {
                let require_one = matches!(self, Self::BatchOneRowEach(_));
                let mut total = 0;
                for op in ops {
                    let count = op.apply(conn, seqs, close_deadline, delivery)?;
                    if require_one && count != 1 {
                        return Err(StoreError::Constraint("expected one row per batch command".into()));
                    }
                    total += count;
                }
                return Ok(total);
            }
        };
        Ok(rows as u64)
    }
}

impl Op {
    pub(crate) fn needs_commit_check(&self) -> bool {
        match self {
            Self::BrokerDelivery(command) => command.needs_own_transaction(),
            Self::Guarded(guarded) => guarded.op.needs_commit_check(),
            Self::GuardHistory(_, op) => op.needs_commit_check(),
            Self::Batch(ops) | Self::BatchOneRowEach(ops) => {
                ops.iter().any(Self::needs_commit_check)
            }
            _ => self.may_publish_close_success(),
        }
    }

    fn may_publish_close_success(&self) -> bool {
        match self {
            Self::FinishAcpClose { outcome, .. }
            | Self::ChangeAcpOperation {
                change: OperationChange::FinishOrphanClose { outcome, .. },
                ..
            } => outcome.is_ok(),
            Self::AcpCloseCommitBefore { .. } => true,
            Self::Guarded(guarded) => guarded.op.may_publish_close_success(),
            Self::Batch(ops) | Self::BatchOneRowEach(ops) => {
                ops.iter().any(Self::may_publish_close_success)
            }
            _ => false,
        }
    }

    /// Whether the command issues more than one statement and therefore needs
    /// a savepoint to be atomic on its own.
    pub(crate) fn is_multi_statement(&self) -> bool {
        if let Self::AcpCloseCommitBefore { close, .. } = self {
            return close.is_multi_statement();
        }
        if let Self::Guarded(guarded) = self {
            return guarded.op.is_multi_statement();
        }
        matches!(
            self,
            Self::DeleteSession(_)
                | Self::AgentJob(..)
                // The prompt's write and its turn's naming land together or
                // not at all (`WriteCmd::UpsertTurnPrompt`).
                | Self::UpsertItem {
                    names_turn: true,
                    ..
                }
                | Self::RepairAcpBinding(_)
                | Self::CommitAcpOpen { .. }
                | Self::CommitAcpReturn { .. }
                | Self::FinishDispatchRecovery(..)
                | Self::RepairDispatch(..)
                | Self::GuardHistory(..)
                | Self::FinishAcpClose { .. }
                | Self::FinishDiscardedFork(..)
                | Self::ChangeAcpForkDiscard { .. }
                | Self::CommitAcpFork { .. }
                | Self::RecordAcpForkOwnership {
                    step: ForkOwnershipStep::Late,
                    ..
                }
                | Self::PublishAcpFork { .. }
                | Self::PublishFork(..)
                | Self::CopyTranscript(_)
                | Self::DeleteProject(_)
                | Self::UpdatePluginSelection { scope: SelectionScope::Project(_), .. }
                | Self::SetProjectRanks(_)
                | Self::SetWorktreeRanks(_)
                | Self::ApplyWorktreeGroups { .. }
                | Self::Watch(_)
                | Self::PersonStart(_, _, false)
                | Self::BrokerDelivery(_)
                | Self::Batch(_)
                | Self::BatchOneRowEach(_)
        )
    }
}
