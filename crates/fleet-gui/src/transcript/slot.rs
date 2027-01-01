//! The state of the one session the GUI has open: its transcript model, the
//! pending approvals and notices the model does not keep, which rows are
//! displayed (ended turns collapse, see [`super::turns`]), and the list
//! operations the view still has to apply, in display rows.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use compact_str::CompactString;
use fleet_client::{SubscriptionItem, TranscriptChange, TranscriptModel};
use fleet_core::commands::SessionCommands;
use fleet_core::event::{
    ApprovalRequest, EventKind, Item, ItemBody, LimitChange, LimitNotice, Notice, Severity,
    ToolStatus, TurnOutcome, usage_tier,
};
use fleet_core::model::SessionState;
use fleet_core::{AccountPlan, ItemId, RequestId, SessionId};
use fleet_protocol::{EventBody, EventEnvelope};

use super::turns::{Collapse, Turns};
use crate::model::typeahead::CommandSet;

/// Most notices kept for display.
const MAX_NOTICES: usize = 4;
/// Recent GUI-only compaction markers retained across snapshot refreshes.
const MAX_COMPACTIONS: usize = 64;
/// Most approval requests a slot keeps (the daemon tracks at most as many).
const MAX_APPROVALS: usize = 256;
/// Pending list operations beyond which the view resyncs from scratch.
const MAX_PENDING_OPS: usize = 4096;
/// Entries `revs` and `children` may hold beyond twice the loaded items
/// before evicted ones are forgotten (see [`SessionSlot::prune_evicted`]).
const PRUNE_SLACK: usize = 256;
/// How many trailing items are searched for a tool call awaiting approval.
const APPROVAL_SCAN: usize = 64;

/// What the bridge delivers about the open session.
#[derive(Debug)]
pub enum TranscriptUpdate {
    /// The snapshot from `open_session` (also after a reopen).
    Opened(Box<TranscriptModel>),
    /// Deliveries from the session's subscription, in order.
    Items(Vec<SubscriptionItem>),
    /// An older page, oldest first, and the cursor for the one before it.
    Older {
        /// The cursor this page was requested with; a page for any other
        /// cursor than the one in flight is stale and ignored.
        before: String,
        /// The page.
        items: Vec<Item>,
        /// Cursor for the next older page.
        next: Option<String>,
    },
    /// Loading an older page failed.
    OlderFailed {
        /// The cursor that was requested.
        before: String,
        /// Why.
        error: String,
    },
    /// The approval requests the session was blocked on when `open_session`
    /// answered. The subscription only carries requests made after that, so
    /// without these a session opened (or reopened after a reconnect or a tab
    /// switch) while blocked has nothing to answer. Follows `Opened` at once.
    Approvals(Vec<ApprovalRequest>),
    /// The session's skills and commands (the snapshot `open_session`
    /// carried, or one fetched later); a revision older than the one held is
    /// dropped.
    Commands(Box<SessionCommands>),
    /// The account plan the session's agent reported when `open_session`
    /// answered (`agy`'s tier), shown with its usage banners. Follows
    /// `Opened` at once.
    Plan(Option<Box<AccountPlan>>),
    /// Opening failed.
    Failed(String),
    /// The subscription ended (the connection dropped).
    Closed,
}

/// How far along opening is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Phase {
    /// `open_session` is in flight.
    Loading,
    /// The model is loaded and live.
    Ready,
    /// The stream ended or the model was reset; a reopen is due.
    Stale,
    /// Opening failed.
    Failed(String),
}

/// One edit of the virtualized list, in the order it must be applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListOp {
    /// `old` rows were replaced by `new` fresh rows.
    Splice {
        /// Replaced range.
        old: Range<usize>,
        /// Rows inserted in its place.
        new: usize,
    },
    /// These rows changed height: measure them again, keeping the scroll
    /// position.
    Remeasure(Range<usize>),
    /// This many older rows were inserted in front: keep the scroll anchor.
    Prepend(usize),
    /// Everything was replaced by this many rows.
    Reset(usize),
}

/// Appends `op` to `ops`, merging it into the last op when they are adjacent
/// (a burst of appends is one splice; repeated updates of a row are one
/// remeasure).
pub fn coalesce(ops: &mut Vec<ListOp>, op: ListOp) {
    match (ops.last_mut(), &op) {
        (
            Some(ListOp::Splice { old, new }),
            ListOp::Splice {
                old: next_old,
                new: 1,
            },
        ) if old.start == old.end
            && next_old.start == next_old.end
            && next_old.start == old.start + *new =>
        {
            *new += 1;
        }
        (Some(ListOp::Remeasure(r)), ListOp::Remeasure(next))
            if next.start >= r.start && next.end <= r.end => {}
        (Some(ListOp::Remeasure(r)), ListOp::Remeasure(next)) if next.start == r.end => {
            r.end = next.end;
        }
        // A row appended in this same batch is measured fresh anyway.
        (Some(ListOp::Splice { old, new }), ListOp::Remeasure(next))
            if old.start == old.end && next.start >= old.start && next.end <= old.start + *new => {}
        (Some(ListOp::Reset(len)), ListOp::Splice { old, new: 1 })
            if old.start == *len && old.start == old.end =>
        {
            *len += 1;
        }
        _ => ops.push(op),
    }
}

/// Applies `ops` to a row count, as the list state would.
#[cfg(test)]
fn count_after(mut count: usize, ops: &[ListOp]) -> usize {
    for op in ops {
        count = match op {
            ListOp::Splice { old, new } => count - old.len() + new,
            ListOp::Remeasure(_) => count,
            ListOp::Prepend(n) => count + n,
            ListOp::Reset(n) => *n,
        };
    }
    count
}

/// Rebuilds `children` from the loaded items (a parent that is not loaded
/// keeps the count of its loaded children).
fn recount_children(children: &mut HashMap<ItemId, u32>, model: &TranscriptModel) {
    children.clear();
    for item in model.iter() {
        if let Some(parent) = item.parent {
            *children.entry(parent).or_default() += 1;
        }
    }
}

/// What stopped a turn at `limit`, and what the person can do now. A limit that the app does not
/// know keeps its name.
pub(crate) fn limit_words(limit: &str) -> [String; 2] {
    let go_on = "Send a message to go on.";
    let (what, next) = match limit {
        "max_turns" | "max_turn_requests" => ("turn", go_on),
        "max_tokens" => ("token", go_on),
        // Claude counts the budget over more than one turn.
        "max_budget_usd" => ("budget", "A new message can stop again at once."),
        name => (name, go_on),
    };
    [format!("Stopped: the {what} limit is reached"), next.into()]
}

/// The notice of a turn that ended before its work was done; `None` when it was done or somebody
/// stopped it.
fn end_notice(outcome: &TurnOutcome) -> Option<Notice> {
    let (severity, message) = match outcome {
        TurnOutcome::Failed { message, .. } => (Severity::Error, message.clone()),
        TurnOutcome::LimitReached { limit } => (Severity::Warning, limit_words(limit).join(". ")),
        TurnOutcome::Completed | TurnOutcome::Interrupted => return None,
    };
    Some(Notice {
        severity,
        code: "turn_failed".into(),
        message,
        limit: None,
        compaction: None,
    })
}

static SERIAL: AtomicU64 = AtomicU64::new(1);

/// A usage banner the user dismissed: the tier it was at, and its window's reset
/// time. It keeps the banner hidden until the window reaches a higher tier, or
/// resets (see [`UsageDismissal::reopens`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageDismissal {
    tier: u8,
    resets_at: Option<i64>,
}

impl UsageDismissal {
    fn of(limit: &LimitNotice) -> Self {
        Self {
            tier: usage_tier(limit.percent),
            resets_at: limit.resets_at,
        }
    }

    /// Whether a warning for the same window should show again: it is at a
    /// higher tier, or the window has reset since (its reset time moved). A
    /// notice without a reset time says nothing about the window's reset.
    fn reopens(self, limit: &LimitNotice) -> bool {
        let reset = matches!(
            (limit.resets_at, self.resets_at),
            (Some(new), Some(old)) if new != old
        );
        reset || usage_tier(limit.percent) > self.tier
    }
}

/// The open session. See the module docs.
#[derive(Debug)]
pub struct SessionSlot {
    id: SessionId,
    serial: u64,
    phase: Phase,
    model: Option<TranscriptModel>,
    approvals: Vec<ApprovalRequest>,
    notices: VecDeque<Notice>,
    compactions: VecDeque<EventEnvelope>,
    /// The usage banners the user dismissed, by window. The app state keeps them
    /// when the slot closes.
    usage_dismissed: HashMap<CompactString, UsageDismissal>,
    /// The ended turn whose notice the user dismissed. The app state keeps it
    /// when the slot closes.
    pub closed_end: Option<fleet_core::TurnId>,
    /// The account plan, for the usage banners.
    plan: Option<Box<AccountPlan>>,
    /// The session's skills and commands for the composer's typeahead, with
    /// the search index built (once per revision).
    commands: Option<Arc<CommandSet>>,
    ops: Vec<ListOp>,
    /// The displayed rows: the model with ended turns collapsed.
    turns: Turns,
    /// Scratch: the model changes of one delivery.
    changes: Vec<TranscriptChange>,
    /// Direct sub-items of each tool call (nested subagent blocks).
    children: HashMap<ItemId, u32>,
    /// Upserts seen per item since the open: part of a row's cache key. Only
    /// items still loaded are kept (see [`SessionSlot::prune_evicted`]).
    revs: HashMap<ItemId, u32>,
    /// Whether the view follows the tail (see [`SessionSlot::set_following`]).
    following: bool,
    /// What an item without an entry in `revs` counts as. Raised past every
    /// pruned revision, so an item that is evicted and loaded again never
    /// repeats a cache key it had before.
    rev_floor: u32,
    /// The approval being answered (sent, no confirmation yet).
    answering: Option<RequestId>,
    /// The cursor of the older page in flight.
    loading_older: Option<String>,
    older_error: Option<String>,
    generation: u64,
    account_revision: u64,
}

impl SessionSlot {
    /// A slot waiting for `open_session` of `id`.
    #[must_use]
    pub fn new(id: SessionId) -> Self {
        Self {
            id,
            serial: SERIAL.fetch_add(1, Ordering::Relaxed),
            phase: Phase::Loading,
            model: None,
            approvals: Vec::new(),
            notices: VecDeque::new(),
            compactions: VecDeque::new(),
            usage_dismissed: HashMap::new(),
            closed_end: None,
            plan: None,
            commands: None,
            ops: Vec::new(),
            turns: Turns::default(),
            changes: Vec::new(),
            children: HashMap::new(),
            revs: HashMap::new(),
            following: true,
            rev_floor: 0,
            answering: None,
            loading_older: None,
            older_error: None,
            generation: 0,
            account_revision: 0,
        }
    }

    /// A slot over an already-loaded model (tests, the headless harness).
    #[must_use]
    pub fn with_model(model: TranscriptModel) -> Self {
        let mut slot = Self::new(model.session_id());
        slot.apply(TranscriptUpdate::Opened(Box::new(model)));
        slot
    }

    /// The session.
    #[must_use]
    pub const fn id(&self) -> SessionId {
        self.id
    }

    /// Unique per slot: a view that sees a new serial starts over.
    #[must_use]
    pub const fn serial(&self) -> u64 {
        self.serial
    }

    /// Whether a delivery for `session` issued to slot `serial` belongs here.
    /// A reply for an earlier slot of the same session (a retry, a reconnect,
    /// the user arrowing away and back) is stale and must be dropped.
    #[must_use]
    pub fn is_for(&self, session: SessionId, serial: u64) -> bool {
        self.id == session && self.serial == serial
    }

    /// How far along opening is.
    #[must_use]
    pub const fn phase(&self) -> &Phase {
        &self.phase
    }

    /// The loaded transcript, once opened.
    #[must_use]
    pub const fn model(&self) -> Option<&TranscriptModel> {
        self.model.as_ref()
    }

    /// Mutable model access (window control).
    pub const fn model_mut(&mut self) -> Option<&mut TranscriptModel> {
        self.model.as_mut()
    }

    /// Displayed rows (the list's length): loaded rows minus those hidden
    /// in collapsed turns.
    #[must_use]
    pub fn len(&self) -> usize {
        self.turns.len()
    }

    /// Whether no rows are displayed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.turns.is_empty()
    }

    /// Model index of display row `row`.
    #[must_use]
    pub fn model_index(&self, row: usize) -> Option<usize> {
        self.turns.model_index(row)
    }

    /// The item at display row `row`.
    #[must_use]
    pub fn display_item(&self, row: usize) -> Option<&Item> {
        self.model.as_ref()?.get(self.turns.model_index(row)?)
    }

    /// The model range represented by a merged status row.
    #[must_use]
    pub fn lifecycle_run(&self, ix: usize) -> Option<Range<usize>> {
        self.turns.lifecycle_run(ix)
    }

    /// Display row of model index `ix`, if it is displayed. O(log n).
    #[must_use]
    pub fn display_row(&self, ix: usize) -> Option<usize> {
        self.turns.display_row(ix)
    }

    /// Display rows of the section heads (the loaded top-level user
    /// messages), ascending.
    #[must_use]
    pub fn heads(&self) -> &[usize] {
        self.turns.heads()
    }

    /// The summary of the ended turn headed by user message `head`: what it
    /// hides and whether the user expanded it. `None` when the turn is live
    /// or hides nothing (no summary row).
    #[must_use]
    pub fn collapse(&self, head: ItemId) -> Option<(&Collapse, bool)> {
        self.turns.collapse(head)
    }

    /// Whether the history shows the focus view: the session row's `focus`,
    /// as [`set_focus`](Self::set_focus) last gave it.
    #[must_use]
    pub const fn focus(&self) -> bool {
        self.turns.focus_mode()
    }

    /// Shows the focus view or the whole history: one rebuild over the
    /// loaded rows (the list ops follow in [`take_ops`](Self::take_ops)).
    pub fn set_focus(&mut self, on: bool) {
        if self.turns.set_focus(on) {
            self.bound_window();
            if let Some(model) = self.model.as_ref() {
                self.turns.flush(model, &mut self.ops);
            }
            self.generation += 1;
        }
    }

    /// Whether the view follows the tail. While it does not, the whole
    /// history keeps what the reader scrolled back to (live appends do not
    /// evict it); the focus view keeps its window bound either way.
    pub fn set_following(&mut self, following: bool) {
        self.following = following;
        self.bound_window();
    }

    /// Applies the eviction policy: live appends evict past the window while
    /// the view follows the tail, and always in the focus view, whose
    /// history stays within the window (an oversized one, loaded in the whole
    /// history, is trimmed when Focus Mode turns on). Evicted rows go
    /// through the same list ops as any eviction, which keep the reader's
    /// scroll anchor.
    fn bound_window(&mut self) {
        let focus = self.focus();
        let Some(model) = self.model.as_mut() else {
            return;
        };
        model.set_auto_evict(self.following || focus);
        if !focus || model.len() <= model.window() {
            return;
        }
        let window = model.window();
        let dropped = model.evict_oldest(window);
        if dropped > 0 {
            self.turns
                .changes(model, &[TranscriptChange::Evicted(dropped)], &mut self.ops);
            self.prune_evicted();
            if let Some(model) = self.model.as_ref() {
                self.turns.flush(model, &mut self.ops);
            }
            self.generation += 1;
        }
    }

    /// Expands or collapses the ended turn headed by `head` (the list ops
    /// follow in [`take_ops`](Self::take_ops)).
    pub fn toggle_section(&mut self, head: ItemId) {
        let Some(model) = self.model.as_ref() else {
            return;
        };
        if self.turns.toggle(head) {
            self.turns.flush(model, &mut self.ops);
            self.generation += 1;
        }
    }

    /// Bumped by every change; the view compares it to know a frame is due.
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Changes that can alter cached account labels or merged tooltip details.
    #[must_use]
    pub const fn account_revision(&self) -> u64 {
        self.account_revision
    }

    /// Upserts of `id` seen since the open (a cache-key component).
    #[must_use]
    pub fn rev(&self, id: ItemId) -> u32 {
        self.revs.get(&id).copied().unwrap_or(self.rev_floor)
    }

    /// Direct sub-items of tool call `id`.
    #[must_use]
    pub fn child_count(&self, id: ItemId) -> u32 {
        self.children.get(&id).copied().unwrap_or(0)
    }

    /// Approvals waiting for a decision, oldest first.
    #[must_use]
    pub fn approvals(&self) -> &[ApprovalRequest] {
        &self.approvals
    }

    /// The session's skills and commands, once the daemon has sent them.
    #[must_use]
    pub const fn commands(&self) -> Option<&Arc<CommandSet>> {
        self.commands.as_ref()
    }

    /// Takes a newer set (an older or equal revision is stale and dropped).
    fn set_commands(&mut self, set: SessionCommands) {
        if set.session != self.id || self.commands.as_ref().is_some_and(|c| c.rev() >= set.rev) {
            return;
        }
        self.commands = Some(CommandSet::new(set));
    }

    /// Recent notices, oldest first.
    #[must_use]
    pub const fn notices(&self) -> &VecDeque<Notice> {
        &self.notices
    }

    /// The account plan the session's agent reported, if any.
    #[must_use]
    pub fn plan(&self) -> Option<&AccountPlan> {
        self.plan.as_deref()
    }

    /// Removes the notice at `ix`. A dismissed usage banner stays hidden until
    /// its window reaches a higher tier, or resets; the notice of an ended turn
    /// stays hidden for that turn.
    pub fn dismiss_notice(&mut self, ix: usize) {
        let gone = self.notices.remove(ix);
        if gone.as_ref().is_some_and(|n| n.code == "turn_failed") {
            let row = self.model.as_ref().map(TranscriptModel::session);
            self.closed_end = row.and_then(|row| Some(row.last_turn.as_ref()?.turn));
        }
        if let Some(limit) = gone.and_then(|n| n.limit) {
            let dismissal = UsageDismissal::of(&limit);
            self.usage_dismissed.insert(limit.window, dismissal);
        }
        self.generation += 1;
    }

    /// The usage banners dismissed in this slot, for the app state to keep
    /// when the session closes.
    pub fn take_usage_dismissed(&mut self) -> HashMap<CompactString, UsageDismissal> {
        std::mem::take(&mut self.usage_dismissed)
    }

    /// Restores the usage banners dismissed earlier in this session.
    pub fn restore_usage_dismissed(&mut self, dismissed: HashMap<CompactString, UsageDismissal>) {
        self.usage_dismissed = dismissed;
    }

    /// Why loading older history failed, if it did.
    #[must_use]
    pub fn older_error(&self) -> Option<&str> {
        self.older_error.as_deref()
    }

    /// Whether an older page is on its way.
    #[must_use]
    pub const fn loading_older(&self) -> bool {
        self.loading_older.is_some()
    }

    /// Whether one more older page fits in the model's window, with a page of
    /// room left for live items. The focus view loads pages only on a click
    /// and keeps following the tail, so live appends evict past the window: a
    /// page loaded without that room would go again with the next appends and
    /// bring its cursor back, so the next click would load it again.
    #[must_use]
    pub fn older_fits(&self) -> bool {
        let page = usize::try_from(crate::bridge::OLDER_PAGE).unwrap_or(usize::MAX);
        self.model
            .as_ref()
            .is_some_and(|m| m.len().saturating_add(page.saturating_mul(2)) <= m.window())
    }

    /// If older history exists and none is loading, marks one as loading and
    /// returns the cursor to fetch it with. Only a reply for exactly this
    /// cursor is accepted.
    pub fn begin_older(&mut self) -> Option<String> {
        if self.loading_older.is_some() || self.phase != Phase::Ready {
            return None;
        }
        if self.focus() && !self.older_fits() {
            // No page is asked for at the cap: an old failure is moot.
            self.older_error = None;
            return None;
        }
        let before = self.model.as_ref()?.before()?.to_owned();
        self.loading_older = Some(before.clone());
        self.older_error = None;
        Some(before)
    }

    /// The approval whose answer is on its way, if any.
    #[must_use]
    pub const fn answering(&self) -> Option<RequestId> {
        self.answering
    }

    /// Marks `request` as being answered, so the card cannot be answered
    /// twice. Returns `false` (and the caller must not send) when it is not
    /// waiting or another answer is already in flight. The card stays until
    /// the daemon confirms with `ApprovalResolved`; if sending fails,
    /// [`answer_failed`](Self::answer_failed) restores it.
    pub fn begin_answer(&mut self, request: RequestId) -> bool {
        self.approvals.iter().any(|a| a.id == request) && self.mark_answering(request)
    }

    pub(crate) fn mark_answering(&mut self, request: RequestId) -> bool {
        if self.answering.is_some() {
            return false;
        }
        self.answering = Some(request);
        self.generation += 1;
        true
    }

    /// Answering `request` failed: the card is answerable again.
    pub fn answer_failed(&mut self, request: RequestId) {
        if self.answering == Some(request) {
            self.answering = None;
            self.generation += 1;
        }
    }

    /// The open timed out: if the session is still loading, fail it so the
    /// user gets an error and a retry instead of a skeleton forever. Returns
    /// whether it did.
    pub fn time_out(&mut self) -> bool {
        if self.phase != Phase::Loading {
            return false;
        }
        self.phase = Phase::Failed("fleetd did not answer in time.".to_owned());
        self.generation += 1;
        true
    }

    /// A new connection replaced the one this slot was opened on: it is due
    /// to open again, also while it loads or after it failed.
    pub fn connection_replaced(&mut self) {
        self.phase = Phase::Stale;
        self.generation += 1;
    }

    /// Takes the list operations the view has not applied yet.
    pub fn take_ops(&mut self) -> Vec<ListOp> {
        std::mem::take(&mut self.ops)
    }

    /// The newest tool call waiting on an approval, for sessions reopened
    /// while blocked (the snapshot does not carry the request itself).
    #[must_use]
    pub fn awaiting_tool(&self) -> Option<&Item> {
        let model = self.model.as_ref()?;
        let from = model.len().saturating_sub(APPROVAL_SCAN);
        (from..model.len()).rev().filter_map(|ix| model.get(ix)).find(|item| {
            matches!(&item.body, ItemBody::ToolCall(t) if t.status == ToolStatus::AwaitingApproval)
        })
    }

    /// Applies what the bridge delivered.
    pub fn apply(&mut self, update: TranscriptUpdate) {
        self.generation += 1;
        match update {
            TranscriptUpdate::Opened(model) => self.opened(*model),
            TranscriptUpdate::Items(items) => {
                for item in &items {
                    self.item(item);
                }
            }
            TranscriptUpdate::Older {
                before,
                items,
                next,
            } => {
                if self.loading_older.as_deref() == Some(before.as_str()) {
                    self.older(&before, items, next);
                }
            }
            TranscriptUpdate::OlderFailed { before, error } => {
                if self.loading_older.as_deref() == Some(before.as_str()) {
                    self.loading_older = None;
                    self.older_error = Some(error);
                }
            }
            TranscriptUpdate::Approvals(pending) => self.adopt_approvals(pending),
            TranscriptUpdate::Commands(set) => self.set_commands(*set),
            TranscriptUpdate::Plan(plan) => self.plan = plan,
            // The late failure of an open that a new connection replaced.
            TranscriptUpdate::Failed(_) if self.phase == Phase::Stale => {}
            TranscriptUpdate::Failed(error) => self.phase = Phase::Failed(error),
            TranscriptUpdate::Closed => {
                if self.phase == Phase::Ready {
                    self.phase = Phase::Stale;
                }
            }
        }
        if let Some(model) = self.model.as_ref() {
            self.turns.flush(model, &mut self.ops);
        }
        if self.ops.len() > MAX_PENDING_OPS {
            self.ops.clear();
            self.ops.push(ListOp::Reset(self.len()));
        }
    }

    fn opened(&mut self, model: TranscriptModel) {
        self.account_revision += 1;
        self.revs.clear();
        self.clear_approvals();
        self.loading_older = None;
        self.older_error = None;
        recount_children(&mut self.children, &model);
        // For a person who was not there when the last turn ended. A failed session has its own
        // banner with the reason.
        let row = model.session();
        if !matches!(row.state, SessionState::Failed { .. })
            && let Some(last) = &row.last_turn
            && self.closed_end != Some(last.turn)
        {
            self.notices.extend(end_notice(&last.outcome));
        }
        self.ops.clear();
        self.ops.push(ListOp::Reset(self.turns.open(&model)));
        self.model = Some(model);
        self.phase = Phase::Ready;
        self.bound_window();
        self.restore_compactions();
    }

    /// Takes the requests the snapshot listed as pending (a request the
    /// subscription already announced is not added twice).
    fn adopt_approvals(&mut self, pending: Vec<ApprovalRequest>) {
        for request in pending {
            if self.approvals.len() < MAX_APPROVALS
                && self.approvals.iter().all(|a| a.id != request.id)
            {
                self.approvals.push(request);
            }
        }
    }

    fn older(&mut self, before: &str, items: Vec<Item>, next: Option<String>) {
        self.account_revision += 1;
        self.loading_older = None;
        let focus = self.focus();
        let Some(model) = self.model.as_mut() else {
            return;
        };
        // Live appends may have evicted pages while this one was on its way:
        // it then no longer joins the oldest loaded item, and would leave a
        // gap. In the focus view (which follows the tail, so appends evict)
        // it must also still fit the window. Either way it is dropped; the
        // next click asks for the page before the oldest loaded item.
        let fits = !focus || model.len().saturating_add(items.len()) <= model.window();
        if model.before() != Some(before) || !fits {
            return;
        }
        self.forget_evicted();
        let Some(model) = self.model.as_mut() else {
            return;
        };
        for item in &items {
            if let Some(parent) = item.parent
                && model.item(item.id).is_none()
            {
                *self.children.entry(parent).or_default() += 1;
            }
        }
        if model.prepend_page(items, next) > 0 {
            self.turns.prepended();
        }
        self.restore_compactions();
    }

    fn restore_compactions(&mut self) {
        let missing: Vec<_> = self
            .compactions
            .iter()
            .filter(|envelope| {
                matches!(&envelope.body,
                EventBody::Session { event, .. }
                    if matches!(&event.kind, EventKind::ItemUpserted { item }
                        if self.model.as_ref().is_some_and(|m| m.item(item.id).is_none())))
            })
            .cloned()
            .collect();
        for envelope in missing {
            self.item(&SubscriptionItem::Event(envelope));
        }
    }

    fn item(&mut self, delivery: &SubscriptionItem) {
        let projected = super::compaction::project(delivery, self.id);
        if let Some(SubscriptionItem::Event(marker)) = &projected {
            if !self
                .compactions
                .iter()
                .any(|saved| saved.cursor == marker.cursor)
            {
                if self.compactions.len() == MAX_COMPACTIONS {
                    self.compactions.pop_front();
                }
                self.compactions.push_back(marker.clone());
            }
            if self.phase != Phase::Ready {
                return;
            }
        }
        let delivery = projected.as_ref().unwrap_or(delivery);
        if let SubscriptionItem::Event(envelope) = delivery {
            match &envelope.body {
                EventBody::Session { event, .. } if event.session == self.id => {
                    self.session_event(&event.kind);
                }
                EventBody::SessionCommands(set) => self.set_commands(set.clone()),
                _ => {}
            }
        }
        let Self {
            model,
            ops,
            phase,
            turns,
            changes,
            ..
        } = self;
        let Some(model) = model.as_mut() else {
            return;
        };
        changes.clear();
        model.apply(delivery, |change| changes.push(change));
        turns.changes(model, changes, ops);
        if changes.contains(&TranscriptChange::Reset) {
            *phase = Phase::Stale;
        }
        if changes
            .iter()
            .any(|c| matches!(c, TranscriptChange::Evicted(_)))
        {
            self.prune_evicted();
        }
    }

    /// Forgets the bookkeeping of items the model evicted: `revs` and
    /// `children` would otherwise grow with every item that ever streamed
    /// through a long session.
    ///
    /// At the window cap each live append evicts one item, and this walks the
    /// loaded window: it runs only once the maps hold about twice what is
    /// loaded, so it costs O(1) per eviction over time and the maps stay
    /// bounded. Until then an evicted item's entries stay: an evicted item's
    /// revision only ever grows (no cache key repeats), and the child count
    /// of a loaded call is exact, since its sub-items come after it and are
    /// evicted after it.
    fn prune_evicted(&mut self) {
        let Some(model) = self.model.as_ref() else {
            return;
        };
        let bound = model.len().saturating_mul(2).saturating_add(PRUNE_SLACK);
        if self.revs.len() <= bound && self.children.len() <= bound {
            return;
        }
        self.forget_evicted();
    }

    /// The full prune behind [`Self::prune_evicted`]: O(loaded items). An
    /// older page runs it first, so a call it reloads counts only its loaded
    /// sub-items and a reloaded item never repeats a cache key.
    fn forget_evicted(&mut self) {
        let Self {
            model,
            revs,
            rev_floor,
            children,
            ..
        } = self;
        let Some(model) = model.as_ref() else {
            return;
        };
        revs.retain(|id, rev| {
            let loaded = model.item(*id).is_some();
            if !loaded {
                *rev_floor = (*rev_floor).max(rev.saturating_add(1));
            }
            loaded
        });
        recount_children(children, model);
    }

    /// Bookkeeping the model does not do: revisions, children, approvals,
    /// notices.
    fn session_event(&mut self, kind: &EventKind) {
        match kind {
            EventKind::ItemUpserted { item } => {
                if matches!(item.body, ItemBody::AccountTransition(_)) {
                    self.account_revision += 1;
                }
                let known = self
                    .model
                    .as_ref()
                    .is_some_and(|m| m.item(item.id).is_some());
                if !known && let Some(parent) = item.parent {
                    *self.children.entry(parent).or_default() += 1;
                }
                // TODO(gate3 #11): `Item::order` (first-appearance seq) is now
                // on the wire, but `TranscriptModel` still appends an upsert of
                // an item older than its window as a new entry. Once the model
                // places or ignores it by `order`, the slot only has to
                // follow its `TranscriptChange`s (nothing to do here).
                let floor = self.rev_floor;
                *self.revs.entry(item.id).or_insert(floor) += 1;
                self.turns.touch(item.id);
            }
            EventKind::ApprovalRequested { request } => {
                if self.approvals.iter().all(|a| a.id != request.id) {
                    self.approvals.push(request.clone());
                }
            }
            EventKind::ApprovalResolved { request, .. } => self.resolve(*request),
            // A usage banner is about the account, not the turn: it stays up
            // until it is dismissed or its window resets.
            EventKind::TurnStarted { .. } => self.notices.retain(|n| n.limit.is_some()),
            EventKind::TurnEnded { outcome, .. } => {
                self.clear_blocking();
                if let Some(notice) = end_notice(outcome) {
                    // The snapshot can have this end already.
                    self.notices.retain(|n| n.code != notice.code);
                    self.notice(notice);
                }
            }
            EventKind::State { state } => {
                if !matches!(state, SessionState::AwaitingApproval { .. }) {
                    self.clear_blocking();
                }
            }
            EventKind::Notice { notice } => self.notice(notice.clone()),
            EventKind::ItemDelta { .. }
            | EventKind::Usage { .. }
            | EventKind::ChildLinked { .. } => {}
        }
    }

    /// Drops the approval `request`: the daemon confirmed it was answered
    /// (here or elsewhere) or withdrawn.
    pub fn resolve(&mut self, request: RequestId) {
        self.approvals.retain(|a| a.id != request);
        if self.answering == Some(request) {
            self.answering = None;
        }
        self.generation += 1;
    }

    fn clear_approvals(&mut self) {
        self.approvals.clear();
        self.answering = None;
    }

    /// Drops what the turn was waiting on. Async questions stay: they are
    /// answered with a later message, so they outlive the turn that asked
    /// (the daemon withdraws them when the session ends).
    fn clear_blocking(&mut self) {
        self.approvals.retain(|a| !crate::views::approval_blocks(a));
        if self
            .answering
            .is_some_and(|id| self.approvals.iter().all(|a| a.id != id))
        {
            self.answering = None;
        }
    }

    /// Takes a notice into the banners. A usage notice has one banner per
    /// window: it replaces the banner that is up. A banner opens at a crossing,
    /// or at a hold the user has not dismissed at this tier (a session opened
    /// after its crossing still shows the warning). A dismissed banner stays
    /// hidden until its window reaches a higher tier or resets; a reset takes
    /// its banner down and forgets the dismissal.
    fn notice(&mut self, notice: Notice) {
        let Some(limit) = notice.limit.as_ref() else {
            self.push_notice(notice);
            return;
        };
        let (change, window) = (limit.change, limit.window.clone());
        let up = self
            .notices
            .iter()
            .position(|n| n.limit.as_ref().is_some_and(|l| l.window == window));
        match (change, up) {
            (Some(LimitChange::Reset), Some(ix)) => {
                self.notices.remove(ix);
                self.usage_dismissed.remove(&window);
            }
            (Some(LimitChange::Reset), None) => {
                self.usage_dismissed.remove(&window);
            }
            (_, Some(ix)) if notice.severity != Severity::Debug => self.notices[ix] = notice,
            (None | Some(LimitChange::Crossed), None) => {
                self.usage_dismissed.remove(&window);
                self.push_notice(notice);
            }
            (Some(LimitChange::Held), None)
                if self
                    .usage_dismissed
                    .get(&window)
                    .is_none_or(|d| d.reopens(limit)) =>
            {
                // Shown again: the old dismissal no longer describes the window.
                self.usage_dismissed.remove(&window);
                self.push_notice(notice);
            }
            _ => {}
        }
    }

    fn push_notice(&mut self, notice: Notice) {
        if notice.severity == Severity::Debug {
            return;
        }
        if self.notices.len() == MAX_NOTICES {
            self.notices.pop_front();
        }
        self.notices.push_back(notice);
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::event::{
        ApprovalOption, ApprovalSubject, ContentBlock, DecisionEffect, LimitNotice, Provenance,
        Role,
    };
    use fleet_core::model::LastTurn;
    use fleet_core::{Timestamp, TurnId};

    use super::*;
    use crate::transcript::sample;

    fn msg(text: &str) -> Item {
        sample::assistant(text)
    }

    fn slot_with(n: usize) -> SessionSlot {
        let items: Vec<Item> = (0..n).map(|i| msg(&format!("m{i}"))).collect();
        SessionSlot::with_model(sample::model(items, None))
    }

    fn deliver(slot: &mut SessionSlot, seq: u64, item: Item) {
        let id = slot.id();
        slot.apply(TranscriptUpdate::Items(vec![sample::upsert(id, seq, item)]));
    }

    #[test]
    fn opening_resets_the_list_to_the_snapshot() {
        let mut slot = slot_with(5);
        assert_eq!(slot.phase(), &Phase::Ready);
        assert_eq!(slot.take_ops(), [ListOp::Reset(5)]);
        assert_eq!(slot.take_ops(), Vec::<ListOp>::new());
    }

    #[test]
    fn a_burst_of_appends_is_one_splice_and_the_count_matches_the_model() {
        let mut slot = slot_with(3);
        slot.take_ops();
        for seq in 1..=50 {
            deliver(&mut slot, seq, msg("new"));
        }
        let ops = slot.take_ops();
        assert_eq!(ops, [ListOp::Splice { old: 3..3, new: 50 }]);
        assert_eq!(count_after(3, &ops), slot.len());
    }

    #[test]
    fn updates_of_one_row_coalesce_and_an_unknown_row_is_new() {
        let mut slot = slot_with(0);
        slot.take_ops();
        let item = msg("a");
        deliver(&mut slot, 1, item.clone());
        slot.take_ops();
        for seq in 2..10 {
            deliver(&mut slot, seq, item.clone());
        }
        assert_eq!(slot.take_ops(), [ListOp::Remeasure(0..1)]);
        assert_eq!(slot.rev(item.id), 9);
    }

    #[test]
    fn a_row_appended_and_updated_in_one_batch_is_only_a_splice() {
        let mut slot = slot_with(1);
        slot.take_ops();
        let item = msg("a");
        deliver(&mut slot, 1, item.clone());
        deliver(&mut slot, 2, item);
        assert_eq!(slot.take_ops(), [ListOp::Splice { old: 1..1, new: 1 }]);
    }

    #[test]
    fn deltas_remeasure_their_row() {
        let mut slot = slot_with(2);
        slot.take_ops();
        let id = slot.model().unwrap().get(1).unwrap().id;
        let session = slot.id();
        slot.apply(TranscriptUpdate::Items(vec![sample::delta(
            session, id, "hi",
        )]));
        assert_eq!(slot.take_ops(), [ListOp::Remeasure(1..2)]);
        assert_eq!(slot.model().unwrap().live(id).unwrap().text, "hi");
    }

    #[test]
    fn older_pages_prepend_and_clear_the_loading_flag() {
        let items: Vec<Item> = (0..3).map(|i| msg(&format!("m{i}"))).collect();
        let mut slot = SessionSlot::with_model(sample::model(items, Some("cursor-1".into())));
        slot.take_ops();
        assert_eq!(slot.begin_older().as_deref(), Some("cursor-1"));
        assert!(slot.begin_older().is_none(), "one request at a time");
        let older: Vec<Item> = (0..4).map(|i| msg(&format!("old{i}"))).collect();
        slot.apply(TranscriptUpdate::Older {
            before: "cursor-1".into(),
            items: older,
            next: None,
        });
        assert_eq!(slot.take_ops(), [ListOp::Prepend(4)]);
        assert_eq!(slot.len(), 7);
        assert!(slot.begin_older().is_none(), "start of history reached");
    }

    #[test]
    fn nested_items_count_toward_their_parent() {
        let parent = sample::tool(
            fleet_core::event::ToolKind::Fleet,
            "Task",
            "delegate",
            ToolStatus::Running,
            None,
        );
        let mut child = msg("inner");
        child.parent = Some(parent.id);
        let mut slot = SessionSlot::with_model(sample::model(vec![parent.clone()], None));
        assert_eq!(slot.child_count(parent.id), 0);
        deliver(&mut slot, 1, child.clone());
        deliver(&mut slot, 2, child);
        assert_eq!(
            slot.child_count(parent.id),
            1,
            "an update is not a new child"
        );
    }

    fn approval(slot: &SessionSlot) -> ApprovalRequest {
        let _ = slot;
        ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: None,
            subject: ApprovalSubject::Question {
                prompt: "ok?".into(),
            },
            options: vec![ApprovalOption {
                id: "allow".into(),
                label: "Allow".into(),
                effect: DecisionEffect::AllowOnce,
            }],
        }
    }

    fn event(slot: &SessionSlot, seq: u64, kind: EventKind) -> SubscriptionItem {
        sample::event(slot.id(), seq, kind)
    }

    #[test]
    fn approvals_are_tracked_until_resolved_or_the_turn_ends() {
        let mut slot = slot_with(1);
        let req = approval(&slot);
        let ev = event(
            &slot,
            1,
            EventKind::ApprovalRequested {
                request: req.clone(),
            },
        );
        slot.apply(TranscriptUpdate::Items(vec![ev.clone(), ev]));
        assert_eq!(
            slot.approvals().len(),
            1,
            "a replayed request is not doubled"
        );
        let ev = event(
            &slot,
            2,
            EventKind::ApprovalResolved {
                request: req.id,
                decision: fleet_core::event::Decision::Cancelled,
            },
        );
        slot.apply(TranscriptUpdate::Items(vec![ev]));
        assert_eq!(slot.approvals().len(), 0);

        let ev = event(&slot, 3, EventKind::ApprovalRequested { request: req });
        slot.apply(TranscriptUpdate::Items(vec![ev]));
        let ev = event(
            &slot,
            4,
            EventKind::TurnEnded {
                turn: TurnId::new(),
                outcome: TurnOutcome::Failed {
                    message: "boom".into(),
                    retryable: false,
                },
                usage: None,
            },
        );
        slot.apply(TranscriptUpdate::Items(vec![ev]));
        assert_eq!(slot.approvals().len(), 0);
        assert_eq!(slot.notices().len(), 1);
        assert_eq!(slot.notices()[0].message, "boom");
    }

    #[test]
    fn debug_notices_are_hidden_and_the_list_is_bounded() {
        let mut slot = slot_with(0);
        let notice = |severity, n: usize| Notice {
            severity,
            code: "c".into(),
            message: format!("n{n}"),
            limit: None,
            compaction: None,
        };
        let mut evs = vec![event(
            &slot,
            1,
            EventKind::Notice {
                notice: notice(Severity::Debug, 0),
            },
        )];
        for n in 1..=10 {
            evs.push(event(
                &slot,
                1 + n as u64,
                EventKind::Notice {
                    notice: notice(Severity::Warning, n),
                },
            ));
        }
        slot.apply(TranscriptUpdate::Items(evs));
        assert_eq!(slot.notices().len(), MAX_NOTICES);
        assert_eq!(slot.notices().back().unwrap().message, "n10");
    }

    /// A usage notice for `window`, as the daemon marks it.
    fn usage(window: &str, percent: u8, change: LimitChange) -> EventKind {
        EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "rate_limited".into(),
                message: format!("Approaching your {window} limit ({percent}% used)"),
                limit: Some(LimitNotice {
                    window: window.into(),
                    percent: Some(percent),
                    resets_at: None,
                    change: Some(change),
                    kind: None,
                }),
                compaction: None,
            },
        }
    }

    fn apply_one(slot: &mut SessionSlot, seq: u64, kind: EventKind) {
        let ev = event(slot, seq, kind);
        slot.apply(TranscriptUpdate::Items(vec![ev]));
    }

    #[test]
    fn a_usage_banner_is_replaced_in_place_and_reopens_only_at_a_crossing() {
        let mut slot = slot_with(0);
        apply_one(&mut slot, 1, usage("weekly", 81, LimitChange::Crossed));
        assert_eq!(slot.notices().len(), 1);
        apply_one(&mut slot, 2, usage("weekly", 85, LimitChange::Held));
        assert_eq!(slot.notices().len(), 1, "one banner, updated in place");
        assert!(slot.notices()[0].message.contains("85% used"));
        slot.dismiss_notice(0);
        apply_one(&mut slot, 3, usage("weekly", 88, LimitChange::Held));
        assert!(
            slot.notices().is_empty(),
            "dismissed at 85: hidden until the next threshold"
        );
        apply_one(&mut slot, 4, usage("weekly", 90, LimitChange::Crossed));
        assert_eq!(slot.notices().len(), 1);
        assert!(slot.notices()[0].message.contains("90% used"));
    }

    #[test]
    fn repeated_crossings_and_updates_keep_a_single_banner() {
        let mut slot = slot_with(0);
        for (seq, percent) in [81, 82, 83, 84, 85].into_iter().enumerate() {
            let change = if percent == 81 {
                LimitChange::Crossed
            } else {
                LimitChange::Held
            };
            apply_one(&mut slot, seq as u64 + 1, usage("weekly", percent, change));
        }
        assert_eq!(slot.notices().len(), 1);
        assert!(slot.notices()[0].message.contains("85% used"));
    }

    #[test]
    fn each_window_has_its_own_banner_and_a_reset_takes_only_its_own() {
        let mut slot = slot_with(0);
        apply_one(&mut slot, 1, usage("weekly", 81, LimitChange::Crossed));
        apply_one(&mut slot, 2, usage("five_hour", 80, LimitChange::Crossed));
        assert_eq!(slot.notices().len(), 2);
        let reset = EventKind::Notice {
            notice: Notice {
                severity: Severity::Info,
                code: "rate_limited".into(),
                message: "usage limit reset (five_hour)".into(),
                limit: Some(LimitNotice {
                    window: "five_hour".into(),
                    percent: None,
                    resets_at: None,
                    change: Some(LimitChange::Reset),
                    kind: None,
                }),
                compaction: None,
            },
        };
        apply_one(&mut slot, 3, reset);
        assert_eq!(slot.notices().len(), 1);
        assert!(slot.notices()[0].message.contains("weekly"));
    }

    #[test]
    fn a_usage_banner_survives_a_turn_start_and_other_notices_do_not() {
        let mut slot = slot_with(0);
        apply_one(&mut slot, 1, usage("weekly", 81, LimitChange::Crossed));
        apply_one(
            &mut slot,
            2,
            EventKind::Notice {
                notice: Notice {
                    severity: Severity::Error,
                    code: "boom".into(),
                    message: "not a usage notice".into(),
                    limit: None,
                    compaction: None,
                },
            },
        );
        assert_eq!(slot.notices().len(), 2);
        apply_one(
            &mut slot,
            3,
            EventKind::TurnStarted {
                turn: TurnId::new(),
                provenance: Provenance::Human,
            },
        );
        assert_eq!(slot.notices().len(), 1);
        assert!(slot.notices()[0].limit.is_some());
    }

    #[test]
    fn an_allowed_usage_event_shows_nothing() {
        let mut slot = slot_with(0);
        let allowed = EventKind::Notice {
            notice: Notice {
                severity: Severity::Debug,
                code: "rate_limited".into(),
                message: String::new(),
                limit: Some(LimitNotice {
                    window: "weekly".into(),
                    percent: None,
                    resets_at: None,
                    change: None,
                    kind: None,
                }),
                compaction: None,
            },
        };
        apply_one(&mut slot, 1, allowed);
        assert!(slot.notices().is_empty());
    }

    #[test]
    fn a_held_warning_opens_in_a_session_opened_after_its_crossing() {
        // The crossing happened while another session was open: this view
        // never saw it, and the user never dismissed it.
        let mut slot = slot_with(0);
        apply_one(&mut slot, 1, usage("weekly", 85, LimitChange::Held));
        assert_eq!(slot.notices().len(), 1);
        assert!(slot.notices()[0].message.contains("85% used"));
    }

    #[test]
    fn a_dismissed_banner_stays_hidden_when_its_session_is_opened_again() {
        let mut slot = slot_with(0);
        apply_one(&mut slot, 1, usage("weekly", 81, LimitChange::Crossed));
        slot.dismiss_notice(0);
        let dismissed = slot.take_usage_dismissed();
        // The session is closed and opened again: a new slot, the same record.
        let mut reopened = slot_with(0);
        reopened.restore_usage_dismissed(dismissed);
        apply_one(&mut reopened, 2, usage("weekly", 85, LimitChange::Held));
        assert!(reopened.notices().is_empty(), "dismissed: hidden until 90");
        apply_one(&mut reopened, 3, usage("weekly", 90, LimitChange::Crossed));
        assert_eq!(reopened.notices().len(), 1);
    }

    /// A weekly-window notice, with its reset time when the event carries one.
    fn weekly(percent: u8, change: LimitChange, resets_at: Option<i64>) -> EventKind {
        EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "rate_limited".into(),
                message: format!("Approaching your weekly usage limit ({percent}% used)"),
                limit: Some(LimitNotice {
                    window: "weekly".into(),
                    percent: Some(percent),
                    resets_at,
                    change: Some(change),
                    kind: None,
                }),
                compaction: None,
            },
        }
    }

    /// Dismisses the banner at 81 in one slot and reopens the session in a fresh
    /// one, which gets the same dismissal back.
    fn reopened_after_dismissing_at_81(resets_at: Option<i64>) -> SessionSlot {
        let mut slot = slot_with(0);
        apply_one(&mut slot, 1, weekly(81, LimitChange::Crossed, resets_at));
        slot.dismiss_notice(0);
        let dismissed = slot.take_usage_dismissed();
        let mut reopened = slot_with(0);
        reopened.restore_usage_dismissed(dismissed);
        reopened
    }

    #[test]
    fn a_dismissal_does_not_hide_a_higher_tier_reached_while_closed() {
        // The session was closed while the window crossed 90, so this view never
        // saw the crossing: the 93 mark is held at a tier the user did not dismiss.
        let mut reopened = reopened_after_dismissing_at_81(None);
        apply_one(&mut reopened, 2, weekly(93, LimitChange::Held, None));
        assert_eq!(reopened.notices().len(), 1, "the 90 tier shows");
        assert!(reopened.notices()[0].message.contains("93% used"));
    }

    #[test]
    fn a_dismissal_does_not_hide_a_window_that_reset_while_closed() {
        // The window reset while the session was closed; the new one is at 85.
        let mut reopened = reopened_after_dismissing_at_81(Some(1_000));
        apply_one(&mut reopened, 2, weekly(85, LimitChange::Held, Some(2_000)));
        assert_eq!(
            reopened.notices().len(),
            1,
            "the new window's warning shows"
        );
    }

    #[test]
    fn a_crossing_forgets_the_dismissal() {
        let mut slot = slot_with(0);
        apply_one(&mut slot, 1, usage("weekly", 81, LimitChange::Crossed));
        slot.dismiss_notice(0);
        apply_one(&mut slot, 2, usage("weekly", 90, LimitChange::Crossed));
        assert!(slot.take_usage_dismissed().is_empty());
    }

    #[test]
    fn a_reset_empties_the_list_and_marks_the_slot_stale() {
        let mut slot = slot_with(4);
        slot.take_ops();
        slot.apply(TranscriptUpdate::Items(vec![
            SubscriptionItem::SnapshotRequired(fleet_protocol::SnapshotReason::Lagged),
        ]));
        assert_eq!(slot.take_ops(), [ListOp::Reset(0)]);
        assert_eq!(slot.phase(), &Phase::Stale);
        assert_eq!(slot.len(), 0);
    }

    #[test]
    fn the_awaiting_tool_is_found_when_the_request_itself_is_unknown() {
        let t = sample::tool(
            fleet_core::event::ToolKind::Execute,
            "Bash",
            "rm -rf build",
            ToolStatus::AwaitingApproval,
            None,
        );
        let slot = SessionSlot::with_model(sample::model(vec![msg("a"), t.clone()], None));
        assert_eq!(slot.awaiting_tool().map(|i| i.id), Some(t.id));
        let _ = (
            Role::User,
            ContentBlock::Text {
                text: String::new(),
            },
            Timestamp(0),
        );
    }

    fn older_items(n: usize) -> Vec<Item> {
        (0..n).map(|i| msg(&format!("old{i}"))).collect()
    }

    #[test]
    fn an_older_page_for_another_cursor_is_ignored() {
        let items: Vec<Item> = (0..3).map(|i| msg(&format!("m{i}"))).collect();
        let mut slot = SessionSlot::with_model(sample::model(items, Some("cursor-1".into())));
        slot.take_ops();
        // Nothing requested: a stray page (e.g. from before a reconnect) is dropped.
        slot.apply(TranscriptUpdate::Older {
            before: "cursor-1".into(),
            items: older_items(4),
            next: None,
        });
        assert_eq!(slot.len(), 3);
        assert_eq!(slot.take_ops(), Vec::<ListOp>::new());

        assert_eq!(slot.begin_older().as_deref(), Some("cursor-1"));
        // A reply for a different cursor does not satisfy the request.
        slot.apply(TranscriptUpdate::Older {
            before: "cursor-0".into(),
            items: older_items(4),
            next: None,
        });
        slot.apply(TranscriptUpdate::OlderFailed {
            before: "cursor-0".into(),
            error: "late".into(),
        });
        assert_eq!(slot.len(), 3);
        assert!(slot.loading_older(), "still waiting for its own page");
        assert_eq!(slot.older_error(), None);

        slot.apply(TranscriptUpdate::Older {
            before: "cursor-1".into(),
            items: older_items(4),
            next: None,
        });
        assert_eq!(slot.len(), 7);
        assert!(!slot.loading_older());
    }

    #[test]
    fn a_failed_older_page_reports_once_and_can_be_retried() {
        let mut slot = SessionSlot::with_model(sample::model(vec![msg("a")], Some("c".into())));
        assert!(slot.begin_older().is_some());
        slot.apply(TranscriptUpdate::OlderFailed {
            before: "c".into(),
            error: "boom".into(),
        });
        assert_eq!(slot.older_error(), Some("boom"));
        assert!(slot.begin_older().is_some(), "retry clears the error");
        assert_eq!(slot.older_error(), None);
    }

    #[test]
    fn a_reopened_model_forgets_the_page_in_flight() {
        let mut slot = SessionSlot::with_model(sample::model(vec![msg("a")], Some("c".into())));
        slot.begin_older();
        slot.apply(TranscriptUpdate::Opened(Box::new(sample::model(
            vec![msg("a")],
            Some("c".into()),
        ))));
        slot.apply(TranscriptUpdate::Older {
            before: "c".into(),
            items: older_items(2),
            next: None,
        });
        assert_eq!(slot.len(), 1, "the reply to the old request is stale");
    }

    #[test]
    fn deliveries_are_matched_by_session_and_slot_serial() {
        let a = SessionSlot::new(SessionId::new());
        let again = SessionSlot::new(a.id());
        assert!(a.is_for(a.id(), a.serial()));
        assert!(
            !a.is_for(a.id(), again.serial()),
            "same session, other slot"
        );
        assert!(!a.is_for(SessionId::new(), a.serial()));
    }

    #[test]
    fn a_loading_slot_times_out_into_a_retryable_failure() {
        let mut slot = SessionSlot::new(SessionId::new());
        assert!(slot.time_out());
        assert!(matches!(slot.phase(), Phase::Failed(_)));
        assert!(!slot.time_out(), "already failed");
        slot.apply(TranscriptUpdate::Closed);
        assert!(matches!(slot.phase(), Phase::Failed(_)), "no retry");

        let mut ready = slot_with(1);
        assert!(!ready.time_out());
        assert_eq!(ready.phase(), &Phase::Ready);
    }

    fn pending_approval(slot: &mut SessionSlot) -> ApprovalRequest {
        let req = approval(slot);
        let ev = event(
            slot,
            1,
            EventKind::ApprovalRequested {
                request: req.clone(),
            },
        );
        slot.apply(TranscriptUpdate::Items(vec![ev]));
        req
    }

    #[test]
    fn the_approval_card_stays_until_the_daemon_confirms() {
        let mut slot = slot_with(1);
        let req = pending_approval(&mut slot);
        assert!(slot.begin_answer(req.id));
        assert_eq!(slot.answering(), Some(req.id));
        assert_eq!(slot.approvals().len(), 1, "not removed optimistically");
        assert!(!slot.begin_answer(req.id), "no double submit");

        let ev = event(
            &slot,
            2,
            EventKind::ApprovalResolved {
                request: req.id,
                decision: fleet_core::event::Decision::Cancelled,
            },
        );
        slot.apply(TranscriptUpdate::Items(vec![ev]));
        assert_eq!(slot.approvals().len(), 0);
        assert_eq!(slot.answering(), None);
    }

    #[test]
    fn commands_arrive_with_the_snapshot_and_as_events_and_only_newer_revisions_win() {
        use fleet_core::commands::CommandSyntax;
        use fleet_protocol::{Cursor, Epoch, EventEnvelope, SubscriptionId};

        let mut slot = slot_with(1);
        let id = slot.id();
        assert!(
            slot.commands().is_none(),
            "nothing until the daemon sends it"
        );

        // The snapshot from `open_session`.
        slot.apply(TranscriptUpdate::Commands(Box::new(sample::commands(
            id,
            CommandSyntax::Slash,
            true,
        ))));
        let first = slot.commands().expect("the snapshot's set").clone();
        assert_eq!(first.rev(), 1);
        assert_eq!(first.syntax(), CommandSyntax::Slash);

        // An equal or older revision is stale (a reply that lost a race).
        let mut stale = sample::commands(id, CommandSyntax::Dollar, true);
        stale.rev = 1;
        slot.apply(TranscriptUpdate::Commands(Box::new(stale)));
        assert_eq!(slot.commands().unwrap().syntax(), CommandSyntax::Slash);

        // A newer one pushed on the subscription replaces it.
        let envelope = |set| {
            SubscriptionItem::Event(EventEnvelope {
                sub: SubscriptionId(1),
                cursor: Cursor {
                    epoch: Epoch(1),
                    seq: 1,
                },
                body: EventBody::SessionCommands(set),
            })
        };
        let mut newer = sample::commands(id, CommandSyntax::Dollar, true);
        newer.rev = 5;
        slot.apply(TranscriptUpdate::Items(vec![envelope(newer)]));
        let now = slot.commands().unwrap();
        assert_eq!((now.rev(), now.syntax()), (5, CommandSyntax::Dollar));

        // Another session's set, even a newer one, is not ours.
        let mut foreign = sample::commands(SessionId::new(), CommandSyntax::Slash, true);
        foreign.rev = 99;
        slot.apply(TranscriptUpdate::Items(vec![envelope(foreign)]));
        assert_eq!(slot.commands().unwrap().rev(), 5);
    }

    /// Opens `slot` the way the bridge does: the snapshot, then the requests
    /// it listed as pending.
    fn reopen(slot: &mut SessionSlot, pending: Vec<ApprovalRequest>) {
        slot.apply(TranscriptUpdate::Opened(Box::new(sample::model_for(
            slot.id(),
            vec![msg("history")],
            None,
        ))));
        if !pending.is_empty() {
            slot.apply(TranscriptUpdate::Approvals(pending));
        }
    }

    #[test]
    fn a_session_opened_while_blocked_offers_the_request_the_snapshot_listed() {
        // The Codex `pwd` approval of an `ask` session, requested before this
        // view opened (a tab switch, a reconnect): the subscription only
        // carries what happens after the snapshot, so the request comes with
        // the snapshot or nowhere.
        let mut slot = slot_with(1);
        let request = sample::codex_command_approval(None);
        reopen(&mut slot, vec![request.clone()]);
        assert_eq!(slot.approvals(), std::slice::from_ref(&request));
        let ids: Vec<&str> = slot.approvals()[0]
            .options
            .iter()
            .map(|o| o.id.as_str())
            .collect();
        assert_eq!(ids, ["allow", "allow_session", "deny"]);

        // It can be answered, and the daemon's word ends it.
        assert!(slot.begin_answer(request.id));
        assert_eq!(slot.answering(), Some(request.id));
        let resolved = event(
            &slot,
            2,
            EventKind::ApprovalResolved {
                request: request.id,
                decision: fleet_core::event::Decision::Cancelled,
            },
        );
        slot.apply(TranscriptUpdate::Items(vec![resolved]));
        assert_eq!(slot.approvals(), []);
        assert_eq!(slot.answering(), None);
    }

    #[test]
    fn a_pending_request_survives_the_view_reconnecting() {
        let mut slot = slot_with(1);
        let request = sample::codex_command_approval(None);
        reopen(&mut slot, vec![request.clone()]);
        // The connection drops and the view reopens: the daemon lists it again.
        slot.apply(TranscriptUpdate::Closed);
        reopen(&mut slot, vec![request.clone()]);
        assert_eq!(slot.approvals(), std::slice::from_ref(&request));
        // The request that arrives on the subscription as well (the snapshot
        // and the stream overlap) is not doubled.
        let again = event(
            &slot,
            3,
            EventKind::ApprovalRequested {
                request: request.clone(),
            },
        );
        slot.apply(TranscriptUpdate::Items(vec![again]));
        assert_eq!(slot.approvals().len(), 1);
        // Reopened after it was answered somewhere else: nothing to offer.
        reopen(&mut slot, Vec::new());
        assert_eq!(slot.approvals(), []);
    }

    #[test]
    fn a_listed_request_ends_with_the_state_that_says_it_was_answered() {
        let mut slot = slot_with(1);
        reopen(&mut slot, vec![sample::codex_command_approval(None)]);
        let turn = TurnId::new();
        // Replayed history: the turn went on (answered by another client).
        let running = event(
            &slot,
            5,
            EventKind::State {
                state: SessionState::Running { turn },
            },
        );
        slot.apply(TranscriptUpdate::Items(vec![running]));
        assert_eq!(slot.approvals(), []);
    }

    #[test]
    fn a_failed_answer_restores_the_card() {
        let mut slot = slot_with(1);
        let req = pending_approval(&mut slot);
        assert!(!slot.begin_answer(RequestId::new()), "unknown request");
        assert!(slot.begin_answer(req.id));
        slot.answer_failed(RequestId::new()); // someone else's failure: ignored
        assert_eq!(slot.answering(), Some(req.id));
        slot.answer_failed(req.id);
        assert_eq!(slot.answering(), None);
        assert_eq!(slot.approvals().len(), 1, "still there, answerable again");
        assert!(slot.begin_answer(req.id));
    }

    #[test]
    fn eviction_prunes_revisions_and_children_of_evicted_items() {
        let parent = sample::tool(
            fleet_core::event::ToolKind::Fleet,
            "Task",
            "delegate",
            ToolStatus::Running,
            None,
        );
        let mut child = msg("inner");
        child.parent = Some(parent.id);
        let mut older = vec![parent.clone(), child];
        older.extend(older_items(4));
        let oldest = older[3].id;
        let reloaded = older.clone();

        let newest: Vec<Item> = (0..4).map(|i| msg(&format!("m{i}"))).collect();
        let model = sample::model(newest, Some("c".into())).with_window(8);
        let mut slot = SessionSlot::with_model(model);
        assert!(slot.begin_older().is_some());
        slot.apply(TranscriptUpdate::Older {
            before: "c".into(),
            items: older,
            next: None,
        });
        assert_eq!(slot.len(), 10);
        assert_eq!(slot.child_count(parent.id), 1);

        // An upsert of an old item bumps its revision.
        let old = slot.model().unwrap().get(3).unwrap().clone();
        deliver(&mut slot, 1, old);
        assert_eq!(slot.rev(oldest), 1);
        let newest_loaded = slot.model().unwrap().get(9).unwrap().clone();
        let loaded_new = newest_loaded.id;
        deliver(&mut slot, 2, newest_loaded);
        assert_eq!(slot.rev(loaded_new), 1);
        slot.take_ops();

        // A live append pushes the window over: the older page is evicted.
        deliver(&mut slot, 3, msg("live"));
        assert_eq!(slot.len(), 5);
        assert_eq!(slot.rev(loaded_new), 1, "loaded items keep theirs");

        // Loading the page again forgets what was evicted first: a reloaded
        // item cannot repeat an old cache key, and the call counts its
        // reloaded sub-item once.
        assert_eq!(slot.begin_older().as_deref(), Some("c"));
        slot.apply(TranscriptUpdate::Older {
            before: "c".into(),
            items: reloaded,
            next: None,
        });
        assert_eq!(slot.revs.len(), 2, "only loaded items keep a revision");
        assert!(
            slot.rev(oldest) > 1,
            "a reloaded item cannot repeat an old cache key"
        );
        assert_eq!(slot.child_count(parent.id), 1);

        // At the cap every live append evicts: the maps stay bounded.
        for seq in 4..2_000 {
            deliver(&mut slot, seq, msg("live"));
        }
        let bound = 2 * slot.model().unwrap().len() + PRUNE_SLACK;
        assert!(slot.revs.len() <= bound && slot.children.len() <= bound);
    }

    // -- collapsed turns ---------------------------------------------------------

    fn in_turn(mut item: Item, turn: TurnId) -> Item {
        item.turn = Some(turn);
        item
    }

    fn read() -> Item {
        sample::tool(
            fleet_core::event::ToolKind::Read,
            "Read",
            "src/lib.rs",
            ToolStatus::Completed,
            Some("ok"),
        )
    }

    /// A slot over `items` with the session in `state`.
    fn slot_in(state: SessionState, items: Vec<Item>) -> SessionSlot {
        let id = SessionId::new();
        let mut session = sample::session(id);
        session.state = state;
        let model = TranscriptModel::new(session, items, None, 0).with_window(usize::MAX);
        let mut slot = SessionSlot::with_model(model);
        slot.take_ops();
        slot
    }

    /// A view that opens after the last turn ended says how, one time, until the user closes it or
    /// the next turn starts.
    #[test]
    fn a_later_view_says_how_the_last_turn_stopped() {
        use SessionState::{Failed, Idle, Parked};
        let turn = TurnId::new();
        let open = |outcome: &TurnOutcome, state, closed_end| {
            let mut row = sample::session(SessionId::new());
            row.state = state;
            row.last_turn = Some(LastTurn::new(turn, Timestamp(1), outcome));
            let mut slot = SessionSlot::new(row.id);
            slot.closed_end = closed_end;
            let model = TranscriptModel::new(row, Vec::new(), None, 0);
            slot.apply(TranscriptUpdate::Opened(Box::new(model)));
            slot
        };
        let limit = |name: &str| TurnOutcome::LimitReached { limit: name.into() };
        for (name, word) in [
            ("max_turns", "turn"),
            ("max_turn_requests", "turn"),
            ("max_tokens", "token"),
            ("max_budget_usd", "budget"),
            ("max_naps", "max_naps"),
        ] {
            let slot = open(&limit(name), Parked, None);
            assert_eq!(slot.notices()[0].severity, Severity::Warning);
            let text = &slot.notices()[0].message;
            assert!(text.starts_with(&format!("Stopped: the {word} limit is reached. ")));
            let advice = ["to go on.", "stop again at once."][usize::from(word == "budget")];
            assert!(text.ends_with(advice), "{text}");
        }
        let (message, retryable) = ("boom".to_owned(), true);
        let failed = TurnOutcome::Failed { message, retryable };
        for outcome in [failed.clone(), limit("max_turns")] {
            let mut slot = open(&outcome, Idle, Some(TurnId::new()));
            assert_eq!(slot.notices().len(), 1);
            let (usage, again) = (None, open(&outcome, Idle, None));
            let end = EventKind::TurnEnded {
                turn,
                outcome: outcome.clone(),
                usage,
            };
            let mut live = open(&TurnOutcome::Completed, Idle, None);
            for slot in [&mut slot, &mut live] {
                apply_one(slot, 1, end.clone());
                assert_eq!(slot.notices(), again.notices(), "one, also without a load");
            }
            slot.dismiss_notice(0);
            slot = open(&outcome, Idle, slot.closed_end);
            assert_eq!(slot.notices().len(), 0, "closed");
            let (turn, provenance) = (TurnId::new(), Provenance::Human);
            slot = again;
            apply_one(&mut slot, 1, EventKind::TurnStarted { turn, provenance });
            assert_eq!(slot.notices().len(), 0, "the next turn");
        }
        let (reason, stopped) = ("boom".to_owned(), TurnOutcome::Interrupted);
        assert_eq!(open(&failed, Failed { reason }, None).notices().len(), 0);
        assert_eq!(open(&stopped, Idle, None).notices().len(), 0);
    }

    /// The session row changes state, as `SessionUpserted` delivers it.
    fn set_state(slot: &mut SessionSlot, state: SessionState) {
        use fleet_protocol::{Cursor, Epoch, EventEnvelope, SubscriptionId};
        let mut session = slot.model().unwrap().session().clone();
        session.state = state;
        slot.apply(TranscriptUpdate::Items(vec![SubscriptionItem::Event(
            EventEnvelope {
                sub: SubscriptionId(1),
                cursor: Cursor {
                    epoch: Epoch(1),
                    seq: 1,
                },
                body: EventBody::SessionUpserted(session),
            },
        )]));
    }

    fn shown(slot: &SessionSlot) -> Vec<ItemId> {
        (0..slot.len())
            .map(|row| slot.display_item(row).unwrap().id)
            .collect()
    }

    #[test]
    fn a_live_turn_stays_open_with_its_steering_and_collapses_when_it_ends() {
        let (old, turn) = (TurnId::new(), TurnId::new());
        let (u0, a0) = (in_turn(sample::user("u0"), old), msg("a0"));
        let (u1, u2) = (
            in_turn(sample::user("u1"), turn),
            in_turn(sample::user("steer"), turn),
        );
        let a1 = in_turn(msg("a1"), turn);
        let items = vec![
            u0.clone(),
            read(),
            read(),
            a0.clone(),
            u1.clone(),
            in_turn(read(), turn),
            in_turn(read(), turn),
            u2.clone(),
            in_turn(read(), turn),
            in_turn(read(), turn),
            a1.clone(),
        ];
        let mut slot = slot_in(SessionState::Running { turn }, items);
        assert_eq!(slot.len(), 9, "only the ended turn collapses");
        assert!(slot.collapse(u0.id).is_some());
        assert!(slot.collapse(u1.id).is_none() && slot.collapse(u2.id).is_none());
        assert_eq!(slot.heads(), [0, 2, 5]);

        // Appending to the live turn is one splice at the end.
        deliver(&mut slot, 1, in_turn(read(), turn));
        deliver(&mut slot, 2, in_turn(msg("more"), turn));
        assert_eq!(slot.take_ops(), [ListOp::Splice { old: 9..9, new: 2 }]);
        assert_eq!(slot.len(), 11);

        set_state(&mut slot, SessionState::Idle);
        let ops = slot.take_ops();
        assert_eq!(count_after(11, &ops), slot.len());
        assert_eq!(
            ops,
            [
                ListOp::Splice { old: 3..5, new: 0 },
                ListOp::Splice { old: 4..6, new: 0 },
                ListOp::Splice { old: 5..6, new: 0 },
                ListOp::Remeasure(2..4),
            ],
            "both steered sections collapse; every row still shown keeps its \
             place (one splice per hidden run), and both heads gain a row"
        );
        // One call between `a1` and `more`: both are final.
        assert_eq!(slot.len(), 6);
        assert!(slot.collapse(u1.id).is_some() && slot.collapse(u2.id).is_some());
        assert_eq!(slot.heads(), [0, 2, 3]);
        assert_eq!(slot.display_item(1).map(|i| i.id), Some(a0.id));
        assert_eq!(slot.display_item(4).map(|i| i.id), Some(a1.id));
        assert_eq!(slot.model_index(5), Some(12));
        assert_eq!(slot.display_row(12), Some(5));
        assert_eq!(slot.display_row(1), None, "hidden");
    }

    #[test]
    fn starting_keeps_only_the_last_turn_open() {
        let items = vec![
            sample::user("u0"),
            read(),
            msg("a0"),
            sample::user("u1"),
            read(),
            msg("a1"),
        ];
        let slot = slot_in(SessionState::Starting, items);
        assert_eq!(slot.len(), 5);
    }

    #[test]
    fn a_turn_starting_before_its_message_arrives_leaves_the_last_turn_folded() {
        let (old, turn) = (TurnId::new(), TurnId::new());
        let u0 = in_turn(sample::user("u0"), old);
        let items = vec![
            u0.clone(),
            in_turn(read(), old),
            in_turn(read(), old),
            in_turn(msg("a0"), old),
        ];
        let mut slot = slot_in(SessionState::Idle, items);
        assert_eq!(slot.len(), 2);
        for state in [SessionState::Starting, SessionState::Running { turn }] {
            set_state(&mut slot, state);
            assert_eq!(slot.len(), 2, "the ended turn stays folded");
            assert!(slot.take_ops().is_empty(), "nothing moves");
        }
        // The new turn's message opens a live section at the end.
        deliver(&mut slot, 1, in_turn(sample::user("u1"), turn));
        assert_eq!(slot.len(), 3);
        assert!(slot.collapse(u0.id).is_some());
    }

    #[test]
    fn interrupted_and_failed_turns_collapse_and_keep_their_failures() {
        let turn = TurnId::new();
        let u = in_turn(sample::user("go"), turn);
        let bad = in_turn(
            sample::tool(
                fleet_core::event::ToolKind::Execute,
                "Bash",
                "cargo test",
                ToolStatus::Failed,
                Some("1 failed"),
            ),
            turn,
        );
        let note = sample::system("Interrupted");
        let items = vec![u.clone(), in_turn(read(), turn), bad.clone(), note.clone()];
        let mut slot = slot_in(SessionState::Running { turn }, items);
        assert_eq!(slot.len(), 4);
        for outcome in [
            TurnOutcome::Interrupted,
            TurnOutcome::Failed {
                message: "boom".into(),
                retryable: false,
            },
        ] {
            let ended = event(
                &slot,
                9,
                EventKind::TurnEnded {
                    turn,
                    outcome,
                    usage: None,
                },
            );
            slot.apply(TranscriptUpdate::Items(vec![ended]));
        }
        set_state(&mut slot, SessionState::Idle);
        assert_eq!(shown(&slot), [u.id, bad.id, note.id]);
        let (c, expanded) = slot.collapse(u.id).unwrap();
        assert!(!expanded);
        assert_eq!(
            c.counts(),
            [
                (crate::transcript::Family::Bash, 1),
                (crate::transcript::Family::Read, 1)
            ]
        );
        assert_eq!(
            slot.notices().len(),
            1,
            "the failure is a notice, never hidden"
        );
    }

    #[test]
    fn toggling_a_turn_splices_its_steps_and_survives_later_turns() {
        let u = sample::user("go");
        let items = vec![u.clone(), read(), read(), msg("done")];
        let mut slot = slot_in(SessionState::Idle, items);
        assert_eq!(slot.len(), 2);

        slot.toggle_section(u.id);
        assert_eq!(
            slot.take_ops(),
            [
                ListOp::Splice { old: 1..1, new: 2 },
                ListOp::Remeasure(0..1)
            ]
        );
        assert_eq!(slot.len(), 4);
        assert!(slot.collapse(u.id).unwrap().1, "expanded");

        // A new turn runs and ends: the expanded one stays open.
        let turn = TurnId::new();
        set_state(&mut slot, SessionState::Running { turn });
        for (seq, item) in [
            in_turn(sample::user("next"), turn),
            in_turn(read(), turn),
            in_turn(read(), turn),
            in_turn(msg("ok"), turn),
        ]
        .into_iter()
        .enumerate()
        {
            deliver(&mut slot, seq as u64 + 1, item);
        }
        set_state(&mut slot, SessionState::Idle);
        let ops = slot.take_ops();
        assert_eq!(count_after(4, &ops), slot.len());
        assert_eq!(slot.len(), 6);
        assert!(slot.collapse(u.id).unwrap().1);

        slot.toggle_section(u.id);
        assert_eq!(
            slot.take_ops(),
            [
                ListOp::Splice { old: 1..3, new: 0 },
                ListOp::Remeasure(0..1)
            ]
        );
        slot.toggle_section(msg("not a head").id);
        assert_eq!(slot.take_ops(), Vec::<ListOp>::new());
    }

    #[test]
    fn loading_a_turns_head_keeps_the_rows_being_read() {
        let (a, u) = (msg("done"), sample::user("go"));
        let (r1, r2) = (read(), read());
        let mut slot = SessionSlot::with_model(sample::model(
            vec![r1.clone(), r2.clone(), a.clone()],
            Some("c".into()),
        ));
        slot.take_ops();
        assert_eq!(slot.len(), 3, "no head loaded: nothing collapses");
        assert_eq!(slot.heads(), [0usize; 0]);
        assert!(slot.begin_older().is_some());
        slot.apply(TranscriptUpdate::Older {
            before: "c".into(),
            items: vec![u.clone()],
            next: None,
        });
        assert_eq!(
            slot.take_ops(),
            [ListOp::Prepend(1)],
            "the head arrives above; the rows the reader is at stay"
        );
        assert_eq!(shown(&slot), [u.id, r1.id, r2.id, a.id]);
        assert_eq!(slot.heads(), [0]);
        let (c, expanded) = slot.collapse(u.id).unwrap();
        assert!(expanded, "it opens expanded, with its summary row");
        assert_eq!(c.counts(), [(crate::transcript::Family::Read, 2)]);
        // Collapsing it by hand folds the steps.
        slot.toggle_section(u.id);
        assert_eq!(shown(&slot), [u.id, a.id]);
    }

    #[test]
    fn a_late_subagent_failure_keeps_its_folded_call_in_view() {
        let (old, turn) = (TurnId::new(), TurnId::new());
        let u0 = in_turn(sample::user("u0"), old);
        let task = in_turn(
            sample::tool(
                fleet_core::event::ToolKind::Fleet,
                "Task",
                "background",
                ToolStatus::Running,
                None,
            ),
            old,
        );
        let items = vec![
            u0.clone(),
            task.clone(),
            in_turn(read(), old),
            in_turn(msg("a0"), old),
            in_turn(sample::user("u1"), turn),
        ];
        let mut slot = slot_in(SessionState::Running { turn }, items);
        assert!(!shown(&slot).contains(&task.id), "folded");
        // The background subagent fails while the next turn runs.
        let bad = sample::nested(
            in_turn(
                sample::tool(
                    fleet_core::event::ToolKind::Execute,
                    "Bash",
                    "make",
                    ToolStatus::Failed,
                    Some("error"),
                ),
                turn,
            ),
            &task,
        );
        deliver(&mut slot, 1, bad.clone());
        let ops = slot.take_ops();
        let shown = shown(&slot);
        assert!(
            shown.contains(&task.id) && shown.contains(&bad.id),
            "the failure and its call show: {ops:?}"
        );
    }

    #[test]
    fn a_running_subagent_call_that_fails_later_brings_its_folded_call_back() {
        let (old, turn) = (TurnId::new(), TurnId::new());
        let task = in_turn(
            sample::tool(
                fleet_core::event::ToolKind::Fleet,
                "Task",
                "background",
                ToolStatus::Running,
                None,
            ),
            old,
        );
        let items = vec![
            in_turn(sample::user("u0"), old),
            task.clone(),
            in_turn(read(), old),
            in_turn(msg("a0"), old),
            in_turn(sample::user("u1"), turn),
        ];
        let mut slot = slot_in(SessionState::Running { turn }, items);
        let id = ItemId::new();
        let call = |status| {
            let mut item = sample::nested(
                in_turn(
                    sample::tool(
                        fleet_core::event::ToolKind::Execute,
                        "Bash",
                        "make",
                        status,
                        None,
                    ),
                    turn,
                ),
                &task,
            );
            item.id = id;
            item
        };
        deliver(&mut slot, 1, call(ToolStatus::Running));
        assert!(!shown(&slot).contains(&task.id), "still folded");
        // The same call is updated in place.
        deliver(&mut slot, 2, call(ToolStatus::AwaitingApproval));
        assert!(shown(&slot).contains(&task.id), "a decision is pending");
        deliver(&mut slot, 3, call(ToolStatus::Completed));
        assert!(!shown(&slot).contains(&task.id), "answered: folds again");
        deliver(&mut slot, 4, call(ToolStatus::Failed));
        let ops = slot.take_ops();
        assert!(shown(&slot).contains(&task.id), "failed: {ops:?}");
        assert!(shown(&slot).contains(&id));
    }

    #[test]
    fn a_turn_without_its_own_head_runs_open_in_the_last_section() {
        // A steer the harness tags with the turn it was sent in, run as a turn
        // of its own: the running turn has no head.
        let (t1, t2) = (TurnId::new(), TurnId::new());
        let u0 = in_turn(sample::user("u0"), t1);
        let steer = in_turn(sample::user("steer"), t1);
        let items = vec![
            u0.clone(),
            in_turn(read(), t1),
            in_turn(msg("a0"), t1),
            steer.clone(),
            in_turn(read(), t1),
            in_turn(read(), t1),
            in_turn(msg("a1"), t1),
        ];
        let mut slot = slot_in(SessionState::Idle, items);
        assert_eq!(slot.len(), 4, "both sections folded");
        set_state(&mut slot, SessionState::Running { turn: t2 });
        assert_eq!(slot.len(), 4, "no item of the new turn yet: still folded");
        slot.take_ops();
        // Its first item opens the last section; the first stays folded.
        deliver(&mut slot, 1, in_turn(read(), t2));
        assert_eq!(slot.len(), 7);
        assert!(slot.collapse(steer.id).is_none(), "running: no summary row");
        assert!(slot.collapse(u0.id).is_some());
        slot.take_ops();
        // Later items take the append path: one splice at the end.
        deliver(&mut slot, 2, in_turn(read(), t2));
        assert_eq!(slot.take_ops(), [ListOp::Splice { old: 7..7, new: 1 }]);
    }

    #[test]
    fn a_late_update_of_an_old_call_does_not_reopen_folded_turns() {
        let (old, turn) = (TurnId::new(), TurnId::new());
        let u0 = in_turn(sample::user("u0"), old);
        let r = in_turn(read(), old);
        let items = vec![
            u0.clone(),
            r.clone(),
            in_turn(read(), old),
            in_turn(msg("a0"), old),
            in_turn(sample::user("u1"), turn),
        ];
        let mut slot = slot_in(SessionState::Running { turn }, items);
        assert_eq!(slot.len(), 3);
        // An update of the old call, stamped with the running turn, keeps
        // its old place.
        let mut late = r;
        late.turn = Some(turn);
        deliver(&mut slot, 1, late);
        assert_eq!(slot.len(), 3, "u0 stays folded");
        assert!(slot.collapse(u0.id).is_some());
    }

    #[test]
    fn coalesce_keeps_counts_consistent_over_mixed_sequences() {
        let mut ops = Vec::new();
        let mut count = 0usize;
        let mut model_count = 0usize;
        for step in 0..200usize {
            match step % 7 {
                0..=3 => {
                    coalesce(
                        &mut ops,
                        ListOp::Splice {
                            old: model_count..model_count,
                            new: 1,
                        },
                    );
                    model_count += 1;
                }
                4 | 5 if model_count > 0 => {
                    let ix = step % model_count;
                    coalesce(&mut ops, ListOp::Remeasure(ix..ix + 1));
                }
                _ => {}
            }
        }
        count = count_after(count, &ops);
        assert_eq!(count, model_count);
    }
}
