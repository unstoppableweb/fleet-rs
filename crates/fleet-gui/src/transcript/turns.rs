//! Ended turns, collapsed. Pure Rust.
//!
//! The transcript is one section per loaded top-level user message (its
//! head) and the rows after it until the next one; rows before the first
//! loaded head are a headless preamble that never collapses. Once a section's
//! turn has ended it shows only its head, one summary row (drawn as part of
//! the head's list row) and its final agent messages; everything else is
//! hidden until the user expands the section.
//!
//! Hidden rows are not in the list at all: [`Turns`] keeps the display
//! projection (the ordered model rows that are shown) and turns model changes
//! into list operations in display space. Appending to a live section and
//! updating a shown row are O(log n); anything else rebuilds the projection in
//! O(n) (reusing each ended section's cached [`Collapse`]) and diffs it against
//! the previous one into a single splice.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;

use fleet_client::{TranscriptChange, TranscriptModel};
use fleet_core::event::{Item, ItemBody, Role, ToolKind, ToolStatus};
use fleet_core::model::SessionState;
use fleet_core::scheduled::ScheduledClient;
use fleet_core::source::MessageSource;
use fleet_core::{ItemId, TurnId};

use super::slot::{ListOp, coalesce};

/// Most parent links followed to find an item's top-level ancestor.
const MAX_DEPTH: u8 = 8;

/// A tool family on a collapsed section's summary row, in display order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Family {
    /// Shell commands.
    Bash,
    /// File reads.
    Read,
    /// File edits and patches.
    Edit,
    /// File and tool listing.
    Glob,
    /// Content search.
    Grep,
    /// Web search and fetch.
    Web,
    /// Subagents and delegates.
    Agent,
    /// Todo lists.
    Todo,
    /// Skills.
    Skill,
    /// MCP tools.
    Mcp,
    /// Anything else.
    Tool,
}

impl Family {
    /// Every family, in display order.
    pub const ALL: [Self; 11] = [
        Self::Bash,
        Self::Read,
        Self::Edit,
        Self::Glob,
        Self::Grep,
        Self::Web,
        Self::Agent,
        Self::Todo,
        Self::Skill,
        Self::Mcp,
        Self::Tool,
    ];

    /// The family of a tool call: by the provider's name (Claude's tools,
    /// Codex's `shell`/`apply_patch`/`web_search`/`collab_*`, fleet's
    /// delegation tools), then by its kind (ACP names a call by its kind).
    #[must_use]
    pub fn of(name: &str, kind: ToolKind) -> Self {
        match name {
            "Bash" | "PowerShell" | "BashOutput" | "KillShell" | "KillBash" | "shell"
            | "shell_stdin" | "exec_command" | "local_shell" => Self::Bash,
            "Read" | "NotebookRead" => Self::Read,
            "Edit" | "MultiEdit" | "Write" | "NotebookEdit" | "apply_patch" | "file_change" => {
                Self::Edit
            }
            "Glob" | "ToolSearch" | "LS" => Self::Glob,
            "Grep" => Self::Grep,
            "WebFetch" | "WebSearch" | "web_search" => Self::Web,
            "Task" | "Agent" | "SendMessage" | "TaskOutput" => Self::Agent,
            "TodoWrite" | "TaskCreate" | "TaskUpdate" | "TaskList" | "TaskGet" => Self::Todo,
            "Skill" => Self::Skill,
            n if n.contains("fleet_delegate") || n.starts_with("collab_") => Self::Agent,
            _ if kind == ToolKind::Fleet => Self::Agent,
            n if n.starts_with("mcp__") => Self::Mcp,
            _ => match kind {
                ToolKind::Execute => Self::Bash,
                ToolKind::Read => Self::Read,
                ToolKind::Edit => Self::Edit,
                ToolKind::Search => Self::Grep,
                ToolKind::Fetch => Self::Web,
                ToolKind::Fleet => Self::Agent,
                ToolKind::Other => Self::Tool,
            },
        }
    }

    /// The word the summary row shows.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Bash => "Bash",
            Self::Read => "Read",
            Self::Edit => "Edit",
            Self::Glob => "Glob",
            Self::Grep => "Grep",
            Self::Web => "Web",
            Self::Agent => "Agent",
            Self::Todo => "Todo",
            Self::Skill => "Skill",
            Self::Mcp => "MCP",
            Self::Tool => "Tool",
        }
    }
}

/// What an ended section hides, computed once per change of the section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Collapse {
    /// Top-level tool calls per family, in display order, none zero.
    counts: Vec<(Family, u32)>,
    /// Offsets from the head of the hidden rows that are their own root
    /// (nested rows follow their root), ascending.
    hidden: Vec<u32>,
}

impl Collapse {
    /// Top-level tool calls per family, in display order, none zero.
    #[must_use]
    pub fn counts(&self) -> &[(Family, u32)] {
        &self.counts
    }

    /// Hidden rows (not counting nested ones).
    #[must_use]
    pub const fn hidden(&self) -> usize {
        self.hidden.len()
    }
}

/// What the session is doing, as far as liveness goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Active {
    /// No turn: every section has ended.
    #[default]
    Idle,
    /// A turn is starting: the last section is live.
    Starting,
    /// This turn runs: the last section and the sections from its first item
    /// on are live.
    Turn(TurnId),
}

impl Active {
    const fn of(state: &SessionState) -> Self {
        match state {
            SessionState::Starting => Self::Starting,
            SessionState::Running { turn } | SessionState::AwaitingApproval { turn } => {
                Self::Turn(*turn)
            }
            SessionState::Idle
            | SessionState::Parked
            | SessionState::Stopped
            | SessionState::Failed { .. } => Self::Idle,
        }
    }
}

/// Whether `item` heads a section.
fn is_head(item: &Item) -> bool {
    item.parent.is_none()
        && matches!(
            &item.body,
            ItemBody::Message {
                role: Role::User,
                ..
            }
        )
}

/// Whether `item` shows in Focus Mode: the person's own messages from the
/// desktop app (typed in the composer, or scheduled there by the person), the
/// notice that one of them was lost, the notice that keeps what the person answered
/// there (each has its sender; no other notice has one) and the agent's focused
/// responses. O(1). A scheduled send counts only when the daemon recorded that the
/// person scheduled it from the app.
#[must_use]
pub fn in_focus(item: &Item) -> bool {
    match &item.body {
        ItemBody::FocusedResponse { .. } => true,
        ItemBody::Message {
            role: Role::User, ..
        }
        | ItemBody::Notice(_) => item.source.as_ref().is_some_and(|s| {
            matches!(
                s.source,
                MessageSource::Gui
                    | MessageSource::Scheduled {
                        by_person: true,
                        client: Some(ScheduledClient::Gui),
                    }
            )
        }),
        _ => false,
    }
}

/// Model index of the top-most loaded ancestor of row `ix` (`ix` itself when
/// it is top-level or its parent is not loaded).
fn root_of(model: &TranscriptModel, ix: usize) -> usize {
    let mut root = ix;
    let mut parent = model.get(ix).and_then(|i| i.parent);
    for _ in 0..MAX_DEPTH {
        let Some(found) = parent.and_then(|p| model.index_of(p)) else {
            break;
        };
        root = found;
        parent = model.get(found).and_then(|i| i.parent);
    }
    root
}

/// A section's own rows, for the collapse rule.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Part {
    /// A top-level assistant message.
    Message,
    /// A top-level tool call; `keep` when it failed or waits on an approval.
    Tool { keep: bool },
    /// Never hidden (a system message, how a turn ended, an error notice, a
    /// proposed plan, a call waiting on an approval).
    Keep,
    /// Hidden (thinking, a to-do plan, an orphaned nested row).
    Other,
}

/// What the ended section `range` (head first) hides, or `None` when
/// nothing would be: the head, the final messages, failed top-level calls,
/// system messages, turn-end and notice rows, a proposed plan (the turn's
/// answer, which the plan card points at) and anything waiting on an approval
/// (with its ancestors) stay; everything else hides behind the summary row.
///
/// The final messages are the longest suffix of the section's top-level
/// assistant messages in which consecutive messages are separated by at most
/// one top-level tool call (hidden, like every ordinary call).
///
/// `kept` is the sorted model indices of the rows a nested failure or pending
/// approval keeps in view (see [`kept_roots`]); it may reach past `range`.
#[must_use]
pub fn collapse(model: &TranscriptModel, range: Range<usize>, kept: &[usize]) -> Option<Collapse> {
    let head = range.start;
    let offset = |ix: usize| u32::try_from(ix - head).unwrap_or(u32::MAX);
    let mut counts = [0u32; Family::ALL.len()];
    let mut parts: Vec<(u32, Part)> = Vec::new();
    let from = kept.partition_point(|&r| r < range.start);
    let to = kept.partition_point(|&r| r < range.end);
    let protected: Vec<u32> = kept[from..to].iter().map(|&r| offset(r)).collect();
    for ix in head + 1..range.end {
        let Some(item) = model.get(ix) else {
            break;
        };
        let awaiting =
            matches!(&item.body, ItemBody::ToolCall(t) if t.status == ToolStatus::AwaitingApproval);
        if root_of(model, ix) != ix {
            continue;
        }
        let top = item.parent.is_none();
        let part = match &item.body {
            ItemBody::ToolCall(call) if top => {
                counts[Family::of(&call.name, call.kind) as usize] += 1;
                Part::Tool {
                    keep: awaiting || call.status == ToolStatus::Failed,
                }
            }
            // A turn that did not complete, and an error the harness raised:
            // the reason a section ended must not hide behind its summary.
            ItemBody::Message {
                role: Role::System, ..
            }
            | ItemBody::TurnEnd(_)
            | ItemBody::Notice(_)
            | ItemBody::SessionCreated { .. }
            | ItemBody::SessionState { .. }
            | ItemBody::AccountTransition(_)
            | ItemBody::HarnessTransition(_)
            // What the agent sent the person: it never folds away.
            | ItemBody::FocusedResponse { .. }
            | ItemBody::Plan {
                markdown: Some(_), ..
            } => Part::Keep,
            ItemBody::Message {
                role: Role::Assistant,
                ..
            } if top => Part::Message,
            _ if awaiting => Part::Keep,
            _ => Part::Other,
        };
        parts.push((offset(ix), part));
    }
    // Walk back from the last message while at most one call separates two.
    let mut first_final = parts.len();
    let mut calls = 0u32;
    let mut seen = false;
    for (i, (_, part)) in parts.iter().enumerate().rev() {
        match part {
            Part::Message => {
                if seen && calls > 1 {
                    break;
                }
                seen = true;
                calls = 0;
                first_final = i;
            }
            Part::Tool { .. } => calls += 1,
            Part::Keep | Part::Other => {}
        }
    }
    let hidden: Vec<u32> = parts
        .iter()
        .enumerate()
        .filter(|&(i, &(off, part))| match part {
            Part::Message => i < first_final,
            Part::Tool { keep } => !keep,
            Part::Keep => false,
            Part::Other => true,
        } && protected.binary_search(&off).is_err())
        .map(|(_, &(off, _))| off)
        .collect();
    if hidden.is_empty() {
        return None;
    }
    let counts = Family::ALL
        .iter()
        .zip(counts)
        .filter(|&(_, n)| n > 0)
        .map(|(&f, n)| (f, n))
        .collect();
    Some(Collapse { counts, hidden })
}

/// Whether `item` must stay in view wherever it is nested: a failed call or
/// one waiting on the user's decision.
fn must_show(item: &Item) -> bool {
    matches!(
        &item.body,
        ItemBody::ToolCall(t)
            if matches!(t.status, ToolStatus::Failed | ToolStatus::AwaitingApproval)
    )
}

/// Sorted model indices of the top-level rows that hold a nested failure or
/// pending approval: an error or a decision deep in a subagent keeps the call
/// that holds it (and so itself) in view, even when it arrives in a later
/// section than that call. O(n), and only nested rows walk their parents.
#[must_use]
pub fn kept_roots(model: &TranscriptModel) -> Vec<usize> {
    let mut kept: Vec<usize> = model
        .iter()
        .enumerate()
        .filter(|(_, item)| item.parent.is_some() && must_show(item))
        .map(|(ix, _)| root_of(model, ix))
        .collect();
    kept.sort_unstable();
    kept.dedup();
    kept
}

/// The splices that turn the shown rows `old` into `new` (both in model
/// order), one per run of removed or inserted rows, so rows shown before and
/// after keep their place (and a reader's scroll anchor on one stays put),
/// and the display ranges of the inserted rows. Each splice is in the
/// coordinates of the list as the earlier splices left it. O(n).
fn diff_runs(
    old: &[ItemId],
    new: &[ItemId],
    model: &TranscriptModel,
) -> (Vec<ListOp>, Vec<Range<usize>>) {
    let pos = |id: &ItemId| model.index_of(*id);
    let (mut ops, mut fresh) = (Vec::new(), Vec::new());
    let (mut i, mut j) = (0, 0);
    while i < old.len() || j < new.len() {
        if i < old.len() && j < new.len() && old[i] == new[j] {
            i += 1;
            j += 1;
            continue;
        }
        // Old rows gone from the model, or placed before the next new row.
        let next_new = new.get(j).and_then(pos);
        let removed = old[i..]
            .iter()
            .take_while(|id| match (pos(id), next_new) {
                (Some(a), Some(b)) => a < b,
                _ => true,
            })
            .count();
        if removed > 0 {
            ops.push(ListOp::Splice {
                old: j..j + removed,
                new: 0,
            });
            i += removed;
            continue;
        }
        // New rows placed before the next old row.
        let next_old = old.get(i).and_then(pos);
        let added = new[j..]
            .iter()
            .take_while(|id| match (pos(id), next_old) {
                (Some(b), Some(a)) => b < a,
                (_, None) => true,
                (None, Some(_)) => false,
            })
            .count();
        if added == 0 {
            // Not in model order (cannot happen): replace the rest wholesale.
            ops.push(ListOp::Splice {
                old: j..j + (old.len() - i),
                new: new.len() - j,
            });
            fresh.push(j..new.len());
            break;
        }
        ops.push(ListOp::Splice {
            old: j..j,
            new: added,
        });
        fresh.push(j..j + added);
        j += added;
    }
    (ops, fresh)
}

/// The display projection of a transcript. See the module docs.
#[derive(Debug, Default)]
pub struct Turns {
    /// Display row → model index, ascending.
    rows: Vec<usize>,
    /// First model row → end of each consecutive state run. Built on changes,
    /// never by scanning transcript history in a render.
    lifecycle: BTreeMap<usize, usize>,
    /// Display row → item (what a rebuild diffs: model indices shift).
    ids: Vec<ItemId>,
    /// The previous `ids`, kept for the diff (reused buffer).
    prev: Vec<ItemId>,
    /// Model indices of the section heads, ascending.
    head_ix: Vec<usize>,
    /// Display rows of the section heads, ascending.
    heads: Vec<usize>,
    /// Sections from this one on are live.
    live_from: usize,
    active: Active,
    /// Per ended section's head: what it hides (`None`: nothing).
    cache: HashMap<ItemId, Option<Collapse>>,
    /// Heads of the sections the user expanded.
    expanded: HashSet<ItemId>,
    /// Model length the projection was built for: an append lands here.
    known: usize,
    /// The projection no longer matches the model: rebuild at the next flush.
    dirty: bool,
    /// A preamble row whose section, once its head is loaded, opens expanded
    /// (see [`Turns::prepended`]).
    keep_open: Option<ItemId>,
    /// Items upserted since the last flush: their sections are recomputed.
    touched: Vec<ItemId>,
    /// Shown items that changed since the last flush: remeasured.
    updated: Vec<ItemId>,
    /// Heads whose summary row may have changed: remeasured.
    changed: Vec<ItemId>,
    /// Scratch: whether each model row is shown.
    shown: Vec<bool>,
    /// Focus Mode as the projection shows it: only [`in_focus`] rows, with
    /// no summary rows.
    focus: bool,
    /// Focus Mode as the session row has it ([`Turns::set_focus`]); applied
    /// at the next rebuild.
    want_focus: bool,
}

impl Turns {
    /// Model range of the merged lifecycle row at `ix`.
    #[must_use]
    pub fn lifecycle_run(&self, ix: usize) -> Option<Range<usize>> {
        self.lifecycle.get(&ix).map(|&end| ix..end)
    }

    /// Displayed rows.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether nothing is displayed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Model index of display row `row`.
    #[must_use]
    pub fn model_index(&self, row: usize) -> Option<usize> {
        self.rows.get(row).copied()
    }

    /// Display row of model index `ix`, if it is shown. O(log n).
    #[must_use]
    pub fn display_row(&self, ix: usize) -> Option<usize> {
        self.rows.binary_search(&ix).ok()
    }

    /// Display rows of the section heads, ascending.
    #[must_use]
    pub fn heads(&self) -> &[usize] {
        &self.heads
    }

    /// Whether the session is in Focus Mode (the projection follows at the
    /// next flush).
    #[must_use]
    pub const fn focus_mode(&self) -> bool {
        self.want_focus
    }

    /// Turns Focus Mode on or off; the ops follow at the next
    /// [`flush`](Self::flush), one rebuild over the loaded rows. Returns
    /// whether it changed.
    pub fn set_focus(&mut self, on: bool) -> bool {
        if on == self.want_focus {
            return false;
        }
        self.want_focus = on;
        self.dirty = true;
        true
    }

    /// What the ended section headed by `head` hides and whether the user
    /// expanded it; `None` when it is live or hides nothing (no summary row).
    #[must_use]
    pub fn collapse(&self, head: ItemId) -> Option<(&Collapse, bool)> {
        if self.focus {
            return None;
        }
        let collapse = self.cache.get(&head)?.as_ref()?;
        Some((collapse, self.expanded.contains(&head)))
    }

    /// Expands or collapses the section headed by `head`; the ops follow at
    /// the next [`flush`](Self::flush). Returns whether it has a summary row.
    pub fn toggle(&mut self, head: ItemId) -> bool {
        if self.collapse(head).is_none() {
            return false;
        }
        if !self.expanded.remove(&head) {
            self.expanded.insert(head);
        }
        self.changed.push(head);
        self.dirty = true;
        true
    }

    /// Item `id` was upserted (its section's collapse is recomputed).
    pub fn touch(&mut self, id: ItemId) {
        self.touched.push(id);
    }

    /// Forgets everything (the model was emptied).
    pub fn clear(&mut self) {
        let expanded = std::mem::take(&mut self.expanded);
        // The projection stays in the view it shows: what streams in after a
        // reset is filtered the same way.
        *self = Self {
            expanded,
            focus: self.want_focus,
            want_focus: self.want_focus,
            ..Self::default()
        };
    }

    /// Rebuilds from scratch for a freshly opened `model`; returns the
    /// displayed row count (the caller resets the list to it). Expanded
    /// sections stay expanded.
    pub fn open(&mut self, model: &TranscriptModel) -> usize {
        self.clear();
        self.rebuild(model);
        self.touched.clear();
        self.changed.clear();
        self.len()
    }

    /// An older page was prepended: the projection is rebuilt at the next
    /// flush. Rows shown as the headless preamble stay shown: when the page
    /// brings their section's head, that section opens expanded, so the rows
    /// the reader is looking at (they are at the top, which is what asked for
    /// the page) do not fold away under them.
    pub fn prepended(&mut self) {
        let preamble = self
            .rows
            .first()
            .is_some_and(|&ix| self.head_ix.first().is_none_or(|&h| ix < h));
        if preamble {
            self.keep_open = self.ids.first().copied();
        }
        self.dirty = true;
    }

    /// Takes the model changes of one delivery, after the model applied it.
    /// Appends to a live section and updates of shown rows become ops at
    /// once; anything else marks the projection for the next flush.
    pub fn changes(
        &mut self,
        model: &TranscriptModel,
        changes: &[TranscriptChange],
        ops: &mut Vec<ListOp>,
    ) {
        // An eviction shifts every index the other changes name: the whole
        // history rebuilds. The focus view drops its evicted rows from the
        // front and shifts the rest, O(focus rows), since at the window cap
        // every live append evicts. The changes before an eviction name
        // indices from before it.
        let evicted: usize = changes
            .iter()
            .filter_map(|c| match c {
                TranscriptChange::Evicted(n) => Some(*n),
                _ => None,
            })
            .sum();
        let shift = evicted > 0 && self.focus && !self.dirty;
        if shift {
            self.evict_front(evicted, ops);
        } else if evicted > 0 {
            self.dirty = true;
        }
        let mut ahead = if shift { evicted } else { 0 };
        for &change in changes {
            match change {
                TranscriptChange::NewEntry(ix) => {
                    if let Some(ix) = ix.checked_sub(ahead)
                        && !self.dirty
                        && !self.append(model, ix, ops)
                    {
                        self.dirty = true;
                    }
                }
                TranscriptChange::EntryUpdated(ix) => {
                    if let Some(ix) = ix.checked_sub(ahead) {
                        self.updated(model, ix, ops);
                    }
                }
                TranscriptChange::SessionUpdated => {
                    if Active::of(&model.session().state) != self.active {
                        self.dirty = true;
                    }
                }
                TranscriptChange::Evicted(n) => {
                    if shift {
                        ahead = ahead.saturating_sub(n);
                    } else {
                        self.dirty = true;
                    }
                }
                TranscriptChange::Reset => {
                    self.clear();
                    ops.clear();
                    ops.push(ListOp::Reset(0));
                }
            }
        }
    }

    /// The focus view's eviction of the `n` oldest model rows: their focus
    /// rows leave the front of the list, and every index after them shifts.
    fn evict_front(&mut self, n: usize, ops: &mut Vec<ListOp>) {
        let gone = self.rows.partition_point(|&ix| ix < n);
        if gone > 0 {
            coalesce(
                ops,
                ListOp::Splice {
                    old: 0..gone,
                    new: 0,
                },
            );
        }
        self.rows.drain(..gone);
        self.ids.drain(..gone);
        for ix in &mut self.rows {
            *ix -= n;
        }
        let heads_gone = self.heads.partition_point(|&row| row < gone);
        self.heads.drain(..heads_gone);
        for row in &mut self.heads {
            *row -= gone;
        }
        let head_ix_gone = self.head_ix.partition_point(|&ix| ix < n);
        self.head_ix.drain(..head_ix_gone);
        for ix in &mut self.head_ix {
            *ix -= n;
        }
        self.known = self.known.saturating_sub(n);
    }

    /// The fast path for an item appended at `ix`: shown at the end when it
    /// lands in a live section or the preamble. Returns `false` when the
    /// projection has to be rebuilt instead.
    fn append(&mut self, model: &TranscriptModel, ix: usize, ops: &mut Vec<ListOp>) -> bool {
        let Some(item) = model.get(ix) else {
            return false;
        };
        if ix != self.known || ix + 1 != model.len() {
            return false;
        }
        if self.focus {
            // Sections do not matter here: a focus row joins the end, and a
            // hidden one (another sender's message included) costs O(1).
            self.known += 1;
            let head = is_head(item);
            if head {
                self.head_ix.push(ix);
            }
            if in_focus(item) {
                let row = self.rows.len();
                if head {
                    self.heads.push(row);
                }
                self.rows.push(ix);
                self.ids.push(item.id);
                coalesce(
                    ops,
                    ListOp::Splice {
                        old: row..row,
                        new: 1,
                    },
                );
            }
            return true;
        }
        if is_head(item) {
            return false;
        }
        let last = self.head_ix.len();
        if last > 0 && self.live_from >= last {
            // The last section has ended: what it hides may change.
            return false;
        }
        let root = root_of(model, ix);
        let hidden_root = root != ix && self.display_row(root).is_none();
        if hidden_root && must_show(item) {
            // It brings its folded parent back into view.
            return false;
        }
        self.known += 1;
        if hidden_root {
            return true;
        }
        if matches!(
            item.body,
            ItemBody::SessionState { .. } | ItemBody::AccountTransition(_)
        ) {
            if let Some((&start, end)) = self.lifecycle.last_key_value()
                && *end == ix
                && model.get(start).is_some_and(|first| {
                    std::mem::discriminant(&first.body) == std::mem::discriminant(&item.body)
                })
            {
                self.lifecycle.insert(start, ix + 1);
                if let Some(row) = self.display_row(start) {
                    coalesce(ops, ListOp::Remeasure(row..row + 1));
                }
                return true;
            }
            self.lifecycle.insert(ix, ix + 1);
        }
        let row = self.rows.len();
        self.rows.push(ix);
        self.ids.push(item.id);
        coalesce(
            ops,
            ListOp::Splice {
                old: row..row,
                new: 1,
            },
        );
        true
    }

    /// Row `ix` changed: remeasured at once when its section is live (or the
    /// preamble); in an ended section its collapse may change, so the
    /// projection is rebuilt and the row remeasured after.
    fn updated(&mut self, model: &TranscriptModel, ix: usize, ops: &mut Vec<ListOp>) {
        let Some(item) = model.get(ix) else {
            return;
        };
        if self.focus {
            let row = self.display_row(ix);
            if self.dirty || ix >= self.known || row.is_some() != in_focus(item) {
                self.dirty = true;
                self.updated.push(item.id);
            } else if let Some(row) = row {
                coalesce(ops, ListOp::Remeasure(row..row + 1));
            }
            return;
        }
        let live_at = |ix: usize| {
            self.section_of(ix)
                .is_none_or(|section| section >= self.live_from)
        };
        // A nested row is judged by the call that holds it: a subagent call
        // that turns Failed or waits on an approval keeps a folded parent in
        // an ended section in view (and lets it fold again once answered).
        let root = if item.parent.is_some() {
            root_of(model, ix)
        } else {
            ix
        };
        let display_ix = if matches!(item.body, ItemBody::AccountTransition(_)) {
            self.lifecycle
                .range(..=ix)
                .next_back()
                .filter(|(_, end)| ix < **end)
                .map_or(ix, |(&start, _)| start)
        } else {
            ix
        };
        if self.dirty || !live_at(ix) || !live_at(root) || ix >= self.known {
            self.dirty = true;
            self.updated
                .push(model.get(display_ix).map_or(item.id, |i| i.id));
        } else if let Some(row) = self.display_row(display_ix) {
            coalesce(ops, ListOp::Remeasure(row..row + 1));
        }
    }

    /// The section (index into the heads) holding model row `ix`; `None` in
    /// the preamble.
    fn section_of(&self, ix: usize) -> Option<usize> {
        self.head_ix.partition_point(|&h| h <= ix).checked_sub(1)
    }

    /// Rebuilds the projection if anything changed and emits the ops that
    /// turn the old one into the new: the rows evicted from the front, one
    /// splice for the span that differs, and remeasures for shown rows that
    /// changed and for heads whose summary row did.
    pub fn flush(&mut self, model: &TranscriptModel, ops: &mut Vec<ListOp>) {
        if !self.dirty {
            self.touched.clear();
            self.updated.clear();
            self.changed.clear();
            return;
        }
        std::mem::swap(&mut self.prev, &mut self.ids);
        self.rebuild(model);
        let Self {
            prev,
            ids,
            rows,
            updated,
            changed,
            ..
        } = self;
        // Evicted rows are a prefix of what was shown.
        let evicted = prev
            .iter()
            .take_while(|id| model.index_of(**id).is_none())
            .count();
        if evicted > 0 {
            coalesce(
                ops,
                ListOp::Splice {
                    old: 0..evicted,
                    new: 0,
                },
            );
        }
        let old = &prev[evicted..];
        let (diff, fresh) = diff_runs(old, ids, model);
        if let [ListOp::Splice { old: at, new }] = diff.as_slice()
            && at.is_empty()
            && at.start == 0
            && !old.is_empty()
        {
            coalesce(ops, ListOp::Prepend(*new));
        } else {
            for op in diff {
                coalesce(ops, op);
            }
        }
        let mut remeasure: Vec<usize> = updated
            .iter()
            .chain(changed.iter())
            .filter_map(|id| rows.binary_search(&model.index_of(*id)?).ok())
            // `fresh` is sorted and disjoint: O(log n) per row, not O(runs).
            .filter(|&row| {
                let at = fresh.partition_point(|r| r.end <= row);
                !fresh.get(at).is_some_and(|r| r.contains(&row))
            })
            .collect();
        remeasure.sort_unstable();
        remeasure.dedup();
        for row in remeasure {
            coalesce(ops, ListOp::Remeasure(row..row + 1));
        }
        prev.clear();
        updated.clear();
        changed.clear();
    }

    /// Recomputes heads, liveness, the ended sections' collapses (reusing
    /// cached ones whose section did not change) and the shown rows. O(n).
    fn rebuild(&mut self, model: &TranscriptModel) {
        self.dirty = false;
        self.active = Active::of(&model.session().state);
        if self.want_focus != self.focus {
            self.focus = self.want_focus;
            // Every row both views show changes height (summary rows, the
            // "Focused Response" header): remeasure them. The collapses were
            // not kept up while focused: compute them again.
            // `prev` holds the rows shown until now (see `flush`).
            self.updated.extend_from_slice(&self.prev);
            self.cache.clear();
        }
        self.head_ix.clear();
        self.head_ix.extend(
            model
                .iter()
                .enumerate()
                .filter(|(_, item)| is_head(item))
                .map(|(ix, _)| ix),
        );
        if let Some(head) = self
            .keep_open
            .take()
            .and_then(|id| model.index_of(id))
            .and_then(|ix| self.section_of(ix))
            .and_then(|section| model.get(self.head_ix[section]))
        {
            self.expanded.insert(head.id);
        }
        let sections = self.head_ix.len();
        // The last section's head names the turn it belongs to. A turn that
        // starts before its user message arrives must not reopen the previous,
        // ended section; an untagged head (a harness that stamps no turn) is
        // taken to be the running one.
        let last_turn = self
            .head_ix
            .last()
            .and_then(|&ix| model.get(ix))
            .and_then(|item| item.turn);
        let last_live = |running: Option<TurnId>| match last_turn {
            Some(t) if Some(t) != running => sections,
            _ => sections.saturating_sub(1),
        };
        self.live_from = match self.active {
            Active::Idle => sections,
            Active::Starting => last_live(None),
            // Heads, not any item: a late update of an older call can carry
            // the running turn's id from its old place. A turn with no head of
            // its own (a steer the harness still tags with the turn it was sent
            // in, a turn the agent starts by itself) runs in the last section
            // once an item of it lands there.
            Active::Turn(turn) => self
                .head_ix
                .iter()
                .position(|&ix| model.get(ix).is_some_and(|item| item.turn == Some(turn)))
                .unwrap_or_else(|| {
                    let from = self.head_ix.last().map_or(0, |&h| h + 1);
                    let streaming = (from..model.len())
                        .filter_map(|ix| model.get(ix))
                        .any(|item| item.turn == Some(turn));
                    if streaming {
                        sections.saturating_sub(1)
                    } else {
                        last_live(Some(turn))
                    }
                }),
        };
        if self.focus {
            self.touched.clear();
        } else {
            self.collapses(model);
        }
        self.project(model);
        self.known = model.len();
    }

    /// Fills the cache for the ended sections and drops the rest, noting the
    /// heads whose summary row appeared, changed or vanished.
    fn collapses(&mut self, model: &TranscriptModel) {
        let mut old = std::mem::take(&mut self.cache);
        // Sections an upsert touched are recomputed; their old collapse is
        // kept aside to tell whether the summary changed.
        let mut stale: Vec<(ItemId, Option<Collapse>)> = Vec::new();
        // A nested row also touches the section of the call that holds it.
        let touched = std::mem::take(&mut self.touched);
        for ix in touched
            .iter()
            .filter_map(|id| model.index_of(*id))
            .flat_map(|ix| [ix, root_of(model, ix)])
        {
            let Some(head) = self
                .head_ix
                .partition_point(|&h| h <= ix)
                .checked_sub(1)
                .and_then(|s| model.get(self.head_ix[s]))
            else {
                continue;
            };
            if let Some(prev) = old.remove(&head.id) {
                stale.push((head.id, prev));
            }
        }
        self.touched = touched;
        self.touched.clear();
        let kept = kept_roots(model);
        let mut stale_of = |id: ItemId| {
            stale
                .iter()
                .position(|(h, _)| *h == id)
                .map(|at| stale.swap_remove(at).1)
        };
        for (section, &ix) in self.head_ix.iter().enumerate() {
            let Some(id) = model.get(ix).map(|item| item.id) else {
                continue;
            };
            if section >= self.live_from {
                let prev = old.remove(&id).or_else(|| stale_of(id));
                if matches!(prev, Some(Some(_))) {
                    self.changed.push(id);
                }
                continue;
            }
            let collapse = if let Some(kept) = old.remove(&id) {
                kept
            } else {
                let end = self
                    .head_ix
                    .get(section + 1)
                    .copied()
                    .unwrap_or(model.len());
                let fresh = collapse(model, ix..end, &kept);
                if stale_of(id).flatten() != fresh {
                    self.changed.push(id);
                }
                fresh
            };
            self.cache.insert(id, collapse);
        }
    }

    /// Recomputes the shown rows from the heads and the cached collapses.
    fn project(&mut self, model: &TranscriptModel) {
        let Self {
            rows,
            ids,
            head_ix,
            heads,
            cache,
            expanded,
            shown,
            lifecycle,
            focus,
            ..
        } = self;
        rows.clear();
        lifecycle.clear();
        ids.clear();
        heads.clear();
        if *focus {
            let mut next = 0;
            for (ix, item) in model.iter().enumerate() {
                let head = head_ix.get(next) == Some(&ix);
                next += usize::from(head);
                if in_focus(item) {
                    if head {
                        heads.push(rows.len());
                    }
                    rows.push(ix);
                    ids.push(item.id);
                }
            }
            return;
        }
        shown.clear();
        shown.resize(model.len(), false);
        let mut next = 0;
        let (mut head, mut hidden): (usize, &[u32]) = (0, &[]);
        for (ix, item) in model.iter().enumerate() {
            if matches!(
                item.body,
                ItemBody::SessionState { .. } | ItemBody::AccountTransition(_)
            ) {
                if let Some((&start, &end)) = lifecycle.last_key_value()
                    && end == ix
                    && model.get(start).is_some_and(|first| {
                        std::mem::discriminant(&first.body) == std::mem::discriminant(&item.body)
                    })
                {
                    lifecycle.insert(start, ix + 1);
                    continue;
                }
                lifecycle.insert(ix, ix + 1);
            }
            let show = if head_ix.get(next) == Some(&ix) {
                next += 1;
                head = ix;
                hidden = match cache.get(&item.id) {
                    Some(Some(c)) if !expanded.contains(&item.id) => &c.hidden,
                    _ => &[],
                };
                heads.push(rows.len());
                true
            } else {
                let root = if item.parent.is_some() {
                    root_of(model, ix)
                } else {
                    ix
                };
                if root == ix {
                    let offset = u32::try_from(ix - head).unwrap_or(u32::MAX);
                    hidden.binary_search(&offset).is_err()
                } else {
                    shown.get(root).copied().unwrap_or(true)
                }
            };
            shown[ix] = show;
            if show {
                rows.push(ix);
                ids.push(item.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::event::ToolStatus;

    use super::*;
    use crate::transcript::sample;

    fn tool(name: &str, kind: ToolKind) -> Item {
        sample::tool(kind, name, "x", ToolStatus::Completed, Some("ok"))
    }

    fn failed(name: &str) -> Item {
        sample::tool(ToolKind::Execute, name, "x", ToolStatus::Failed, None)
    }

    /// What the projection shows, as the items' ids.
    fn shown(items: &[Item]) -> (Vec<ItemId>, Turns) {
        let model = sample::model(items.to_vec(), None);
        let mut turns = Turns::default();
        turns.open(&model);
        let ids = (0..turns.len())
            .map(|row| model.get(turns.model_index(row).unwrap()).unwrap().id)
            .collect();
        (ids, turns)
    }

    fn ids(items: &[&Item]) -> Vec<ItemId> {
        items.iter().map(|i| i.id).collect()
    }

    #[test]
    fn families_follow_names_first_then_kinds_in_a_fixed_order() {
        let cases = [
            ("Bash", ToolKind::Execute, Family::Bash),
            ("shell", ToolKind::Execute, Family::Bash),
            ("BashOutput", ToolKind::Other, Family::Bash),
            ("execute", ToolKind::Execute, Family::Bash),
            ("Read", ToolKind::Read, Family::Read),
            ("LS", ToolKind::Read, Family::Glob),
            ("Glob", ToolKind::Search, Family::Glob),
            ("Grep", ToolKind::Search, Family::Grep),
            ("search", ToolKind::Search, Family::Grep),
            ("apply_patch", ToolKind::Edit, Family::Edit),
            ("Write", ToolKind::Edit, Family::Edit),
            ("web_search", ToolKind::Search, Family::Web),
            ("WebFetch", ToolKind::Fetch, Family::Web),
            ("Task", ToolKind::Other, Family::Agent),
            ("collab_spawn_agent", ToolKind::Other, Family::Agent),
            ("mcp__fleet__fleet_delegate", ToolKind::Fleet, Family::Agent),
            ("fleet_delegate_output", ToolKind::Other, Family::Agent),
            ("mcp__fleet__fleet_sessions", ToolKind::Fleet, Family::Agent),
            ("TodoWrite", ToolKind::Other, Family::Todo),
            ("TaskUpdate", ToolKind::Other, Family::Todo),
            ("Skill", ToolKind::Other, Family::Skill),
            ("mcp__github__get_issue", ToolKind::Other, Family::Mcp),
            ("view_image", ToolKind::Other, Family::Tool),
        ];
        for (name, kind, family) in cases {
            assert_eq!(Family::of(name, kind), family, "{name}");
        }
        assert_eq!(Family::Mcp.label(), "MCP");

        let items = [
            sample::user("go"),
            tool("mcp__github__get_issue", ToolKind::Other),
            tool("apply_patch", ToolKind::Edit),
            tool("shell", ToolKind::Execute),
            tool("Read", ToolKind::Read),
            tool("shell", ToolKind::Execute),
            sample::assistant("done"),
        ];
        let model = sample::model(items.to_vec(), None);
        let c = collapse(&model, 0..items.len(), &kept_roots(&model)).unwrap();
        assert_eq!(
            c.counts(),
            [
                (Family::Bash, 2),
                (Family::Read, 1),
                (Family::Edit, 1),
                (Family::Mcp, 1)
            ]
        );
    }

    /// A proposed plan is the turn's answer (the plan card's "Show plan"
    /// scrolls to it): it stays in view in an ended turn; a to-do list folds.
    #[test]
    fn a_proposed_plan_stays_in_view_in_a_collapsed_turn() {
        use fleet_core::event::PlanStatus;
        let (u, proposal, reply) = (
            sample::user("plan it"),
            sample::proposed_plan("# Plan\n\n1. Do it"),
            sample::assistant("Here is the plan."),
        );
        let todo = sample::plan(&[("step", PlanStatus::Pending)]);
        let items = [
            u.clone(),
            sample::reasoning("hm"),
            todo,
            tool("Read", ToolKind::Read),
            tool("Bash", ToolKind::Execute),
            proposal.clone(),
            reply.clone(),
        ];
        let (rows, turns) = shown(&items);
        assert_eq!(rows, ids(&[&u, &proposal, &reply]));
        let (c, _) = turns.collapse(u.id).unwrap();
        assert_eq!(c.hidden(), 4, "thinking, the to-do list and the two calls");
    }

    /// How a turn ended is why the section stopped: it stays in view when
    /// the rest of an ended turn folds behind its summary row.
    #[test]
    fn a_turn_end_and_an_error_notice_stay_in_view_in_a_collapsed_turn() {
        use fleet_core::event::{Severity, TurnOutcome};
        let (u, notice, end) = (
            sample::user("go"),
            sample::notice(Severity::Error, "error", "401"),
            sample::turn_end(TurnOutcome::Failed {
                message: "401".into(),
                retryable: false,
            }),
        );
        let items = [
            u.clone(),
            sample::reasoning("hm"),
            tool("Read", ToolKind::Read),
            tool("Bash", ToolKind::Execute),
            notice.clone(),
            end.clone(),
        ];
        let (rows, turns) = shown(&items);
        assert_eq!(rows, ids(&[&u, &notice, &end]));
        let (c, _) = turns.collapse(u.id).unwrap();
        assert_eq!(c.hidden(), 3, "thinking and the two calls");

        // Interrupted, with nothing else to hide: nothing collapses at all.
        let items = [u.clone(), sample::turn_end(TurnOutcome::Interrupted)];
        let (rows, turns) = shown(&items);
        assert_eq!(rows.len(), 2);
        assert!(turns.collapse(u.id).is_none());
    }

    #[test]
    fn the_final_messages_keep_one_call_between_them_hidden_and_counted() {
        let (u, a1, t1, a2, a3) = (
            sample::user("go"),
            sample::assistant("a1"),
            tool("Read", ToolKind::Read),
            sample::assistant("a2"),
            sample::assistant("a3"),
        );
        let items = [u.clone(), a1.clone(), t1, a2.clone(), a3.clone()];
        let (shown, turns) = shown(&items);
        assert_eq!(shown, ids(&[&u, &a1, &a2, &a3]), "the lone call is hidden");
        let (c, expanded) = turns.collapse(u.id).unwrap();
        assert!(!expanded);
        assert_eq!(c.counts(), [(Family::Read, 1)]);
        assert_eq!(c.hidden(), 1);
    }

    #[test]
    fn two_calls_in_a_row_end_the_final_messages() {
        let (u, a1, a2) = (
            sample::user("go"),
            sample::assistant("a1"),
            sample::assistant("a2"),
        );
        let items = [
            u.clone(),
            sample::reasoning("hm"),
            a1,
            tool("Read", ToolKind::Read),
            tool("Bash", ToolKind::Execute),
            a2.clone(),
            tool("Edit", ToolKind::Edit),
        ];
        let (shown, turns) = shown(&items);
        assert_eq!(shown, ids(&[&u, &a2]));
        let (c, _) = turns.collapse(u.id).unwrap();
        assert_eq!(
            c.counts(),
            [(Family::Bash, 1), (Family::Read, 1), (Family::Edit, 1)]
        );
        assert_eq!(c.hidden(), 5, "thinking, a1 and the three calls");
    }

    #[test]
    fn a_turn_of_only_messages_has_no_summary_and_only_calls_has_no_final() {
        let u = sample::user("hi");
        let items = [u.clone(), sample::assistant("a"), sample::assistant("b")];
        let (rows, turns) = shown(&items);
        assert_eq!(rows.len(), 3);
        assert!(turns.collapse(u.id).is_none());

        let items = [
            u.clone(),
            tool("Read", ToolKind::Read),
            tool("Read", ToolKind::Read),
        ];
        let (rows, turns) = shown(&items);
        assert_eq!(rows, ids(&[&u]));
        assert_eq!(
            turns.collapse(u.id).unwrap().0.counts(),
            [(Family::Read, 2)]
        );
    }

    #[test]
    fn failed_calls_system_messages_and_nested_approvals_stay() {
        let u = sample::user("go");
        let bad = failed("Bash");
        let note = sample::system("notice");
        let task = tool("Task", ToolKind::Other);
        let inner = sample::nested(tool("Read", ToolKind::Read), &task);
        let waiting = sample::nested(
            sample::tool(
                ToolKind::Execute,
                "Bash",
                "rm",
                ToolStatus::AwaitingApproval,
                None,
            ),
            &inner,
        );
        let other = tool("Task", ToolKind::Other);
        let nested_bad = sample::nested(failed("Bash"), &other);
        let ok_task = tool("Task", ToolKind::Other);
        let nested_ok = sample::nested(tool("Bash", ToolKind::Execute), &ok_task);
        let done = sample::assistant("done");
        let items = [
            u.clone(),
            bad.clone(),
            note.clone(),
            task.clone(),
            inner.clone(),
            waiting.clone(),
            other.clone(),
            nested_bad.clone(),
            ok_task,
            nested_ok,
            tool("Read", ToolKind::Read),
            tool("Read", ToolKind::Read),
            done.clone(),
        ];
        let (shown, turns) = shown(&items);
        assert_eq!(
            shown,
            ids(&[
                &u,
                &bad,
                &note,
                &task,
                &inner,
                &waiting,
                &other,
                &nested_bad,
                &done
            ]),
            "a nested failure and an approval keep their chain; a quiet subagent hides"
        );
        let (c, _) = turns.collapse(u.id).unwrap();
        assert_eq!(
            c.counts(),
            [(Family::Bash, 1), (Family::Read, 2), (Family::Agent, 3)],
            "failed calls count, nested ones do not"
        );
    }

    #[test]
    fn a_section_without_its_head_never_collapses() {
        let items = [
            tool("Read", ToolKind::Read),
            tool("Read", ToolKind::Read),
            sample::assistant("a"),
        ];
        let (shown, turns) = shown(&items);
        assert_eq!(shown.len(), 3);
        assert_eq!(turns.heads(), [0usize; 0]);
    }

    /// The sender decides, whoever it is: a stored one shows nothing more.
    #[test]
    fn focus_mode_shows_only_what_the_person_sent_in_the_app() {
        for via in "gui cli mcp remote agent parent delegate fleet scheduled".split(' ') {
            let mut message = sample::user("x");
            message.source = serde_json::from_value(serde_json::json!({ "via": via })).unwrap();
            assert_eq!(in_focus(&message), via == "gui", "{via}");
            let mut loss = sample::notice(fleet_core::event::Severity::Warning, "x", "x");
            assert!(!in_focus(&loss));
            loss.source = message.source;
            assert_eq!(in_focus(&loss), via == "gui", "the loss: {via}");
        }
    }
}
