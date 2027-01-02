//! Transcript rows: stateless renderers from an item to an element tree.
//!
//! A row is a function of the item, its live (streamed) text and a little view
//! state (which disclosures the user flipped). Nothing here owns an entity.
//! Expensive derived data (parsed markdown, tool previews) comes from bounded
//! caches keyed by what the content is, and is computed only for rows the list
//! actually renders, which are the visible ones plus its overdraw.

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;

use fleet_core::attachment::AttachmentKind;
use fleet_core::event::{
    ContentBlock, Item, ItemBody, Notice as EventNotice, PlanStatus, Role, Severity, ToolCall,
    ToolKind, ToolStatus, TurnOutcome,
};
use fleet_core::handoff::{HarnessTransition, TransitionOutcome, split_held};
use fleet_core::scheduled::ScheduledClient;
use fleet_core::source::{MessageSource, SentSource, clean_label};
use fleet_core::{ItemId, SessionId};
use gpui::{
    AnyElement, App, AppContext as _, ClickEvent, ElementId, FontStyle, HighlightStyle,
    InteractiveElement as _, InteractiveText, IntoElement, ListState, MouseButton, MouseDownEvent,
    MouseUpEvent, ParentElement as _, Pixels, Render, SharedString,
    StatefulInteractiveElement as _, StrikethroughStyle, Styled as _, StyledText, UnderlineStyle,
    Window, div, prelude::FluentBuilder as _, px,
};

use crate::theme::{Hairline as _, TextStyle, Theme, typography};
use crate::transcript::cache::Lru;
use crate::transcript::markdown::{Align, Block, Document, Inline, Link, TABLE_ROWS, Table};
use crate::transcript::selection::{Collected, Ends, Flow, Lead, RunKey};
use crate::transcript::text::{
    clamp_lines, hash_of, input_preview, message_text, plan_progress, reasoning_preview,
    relative_to, tool_words,
};
use crate::transcript::{Collapse, Family, SessionSlot, limit_words};
use crate::ui::{
    AttachmentPill, Bubble, CodeBlock, ColumnAlign, ColumnSpec, GlyphSize, GlyphState,
    HistoryPoint, Hits, Icon, IconName, IconSize, InlineNote, LifecycleRow, NoteTone, ProseTable,
    Selectable, SelectableText, StateChange, StatusGlyph, StepRow, Tooltip, TooltipCard,
    first_line, space,
};
use crate::{model::HarnessCatalog, opener};

/// Width of the transcript column.
pub(super) const COLUMN: f32 = 800.0;
/// Indent of a nested (subagent) row, per level.
const NEST: f32 = 18.0;
/// Most nesting levels followed up the parent chain.
const MAX_NEST: u8 = 4;
/// Cached markdown documents.
const MARKDOWN_CACHE: usize = 256;
/// Cached tool previews.
const PREVIEW_CACHE: usize = 256;
/// Cached tool summaries.
const SUMMARY_CACHE: usize = 512;
/// A title this short fits a row whole, so the open row need not repeat it.
const WHOLE_TITLE_BYTES: usize = 100;
/// Lines of a code block or tool output shown before "N more lines".
const CODE_LINES: usize = 40;
/// Bytes of a code block or tool output shown at most.
const CODE_BYTES: usize = 16 * 1024;
/// Lines of a user message shown before "Show more".
const USER_LINES: usize = 24;
/// Detail of a reasoning row whose provider sent no text.
const REASONING_NOT_SHARED: &str = "not shared by the model";

type Handler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// Hovered links are forgotten past this many runs (a bound on the map; the next
/// move over a run restores its answer).
const MAX_HOVERED_RUNS: usize = 256;

thread_local! {
    /// The hovered link of each run that has one, by run key. GPUI keeps a run's
    /// last hovered index after the pointer leaves it and calls the listener only
    /// when that index changes, so each run keeps its own answer.
    static HOVERED_LINKS: std::cell::RefCell<std::collections::HashMap<u64, usize>> =
        std::cell::RefCell::default();
    /// Bumped when a press that began on a link is released outside its text. GPUI
    /// then keeps that press pending, so the text is rebuilt (its id names this
    /// count), which clears it.
    static RELEASED_OUTSIDE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Whether the last press was the primary button: only that one opens a link.
    static PRIMARY_DOWN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The run whose text the last press began in, until that press is released.
    static PRESSED_IN: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

// The text layout of each clickable run drawn, by element key. A headless
// check finds where a link is on screen through it; the app never reads it.
#[cfg(feature = "headless")]
thread_local! {
    pub(crate) static LINK_TEXTS: std::cell::RefCell<std::collections::HashMap<u64, gpui::TextLayout>> =
        std::cell::RefCell::default();
}

/// User text is immutable per revision. Its folded and expanded forms must be
/// parsed independently: a definition below the fold can resolve earlier links.
/// Streaming assistant/plan documents retain their incremental item identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum MarkdownKey {
    Item(ItemId),
    User {
        id: ItemId,
        revision: u32,
        expanded: bool,
        len: usize,
    },
}

/// Bounded per-view caches. See the module docs.
#[derive(Debug)]
pub struct Caches {
    markdown: Lru<MarkdownKey, Document>,
    user_previews: Lru<(ItemId, u32, usize), (usize, usize)>,
    previews: Lru<(ItemId, u32, usize), Arc<ToolText>>,
    summaries: Lru<(ItemId, u32), ToolSummaryRow>,
    lifecycle: Lru<ItemId, LifecycleText>,
    compactions: Lru<(ItemId, u32), CompactionText>,
    accounts: Lru<ItemId, AccountText>,
    handoffs: Lru<(ItemId, u32, u64), HandoffText>,
    /// "Sent from" headers, per item revision and the sender's title (hash).
    senders: Lru<(ItemId, u32, u64), Option<(IconName, SharedString)>>,
}

impl Caches {
    /// Empty caches.
    #[must_use]
    pub fn new() -> Self {
        Self {
            markdown: Lru::new(MARKDOWN_CACHE),
            user_previews: Lru::new(PREVIEW_CACHE),
            previews: Lru::new(PREVIEW_CACHE),
            summaries: Lru::new(SUMMARY_CACHE),
            lifecycle: Lru::new(SUMMARY_CACHE),
            compactions: Lru::new(SUMMARY_CACHE),
            accounts: Lru::new(SUMMARY_CACHE),
            handoffs: Lru::new(SUMMARY_CACHE),
            senders: Lru::new(SUMMARY_CACHE),
        }
    }

    /// Forgets everything (the open session changed).
    pub fn clear(&mut self) {
        self.markdown.clear();
        self.user_previews.clear();
        self.previews.clear();
        self.summaries.clear();
        self.lifecycle.clear();
        self.compactions.clear();
        self.accounts.clear();
        self.handoffs.clear();
        self.senders.clear();
    }

    /// Entries held `(markdown, previews)`.
    #[must_use]
    pub fn len(&self) -> (usize, usize) {
        (self.markdown.len(), self.previews.len())
    }
}

impl Default for Caches {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
struct LifecycleText {
    last: ItemId,
    label: SharedString,
    time: SharedString,
    changes: Arc<[StateChange]>,
}

#[derive(Debug)]
struct AccountText {
    last: ItemId,
    revision: u64,
    label: SharedString,
    time: SharedString,
    changes: Arc<[HistoryPoint]>,
}

#[derive(Debug)]
struct CompactionText {
    time: SharedString,
    detail: SharedString,
}

#[derive(Debug)]
struct HandoffText {
    label: SharedString,
    model: Option<SharedString>,
    time: SharedString,
    detail: SharedString,
}

impl HandoffText {
    fn new(change: &HarnessTransition, catalog: &HarnessCatalog) -> Self {
        let from = catalog.label(&change.from);
        let to = catalog.label(&change.to);
        let from_model = change.from_model.as_deref().unwrap_or("unknown model");
        let to_model = change.to_model.as_deref().unwrap_or("default model");
        let (label, model) = match change.outcome {
            TransitionOutcome::Applied => (
                format!("Handed off from {from} to {to}"),
                Some(format!("· {to_model}").into()),
            ),
            TransitionOutcome::Failed { code } => {
                (format!("Handoff to {to} failed · {}", code.message()), None)
            }
        };
        let mut detail = format!("From {from} ({from_model}) to {to} ({to_model}).");
        // A failed handoff sent nothing: no counts to show.
        if change.outcome == TransitionOutcome::Applied {
            let tenths_kb = change.context_bytes.saturating_add(50) / 100;
            let _ = write!(
                detail,
                "\nSent {} items ({}.{} KB). ",
                change.items_sent,
                tenths_kb / 10,
                tenths_kb % 10,
            );
            if let Some(omitted) = change.items_omitted {
                let _ = write!(detail, "{omitted} earlier items were not sent.");
            } else {
                detail.push_str("Earlier items were not sent.");
            }
        } else if change.rebuilt {
            // The way back: the old harness could not resume.
            let code = match change.outcome {
                TransitionOutcome::Failed { code } => code.message(),
                TransitionOutcome::Applied => "",
            };
            let _ = write!(
                detail,
                "\nThe handoff failed ({code}). {from} could not resume its conversation, so on the next message it opens fresh and gets the history again."
            );
        } else {
            detail.push_str("\nNothing was sent; the session stayed on its harness.");
        }
        if let Some(id) = &change.from_native {
            let _ = write!(detail, "\nOld conversation ID: {id}");
        }
        // A failed handoff resumed nothing, whatever the attempt was.
        if change.resumed && change.outcome == TransitionOutcome::Applied {
            let _ = write!(detail, "\nResumed the earlier {to} conversation");
        }
        if !change.impacted.is_empty() {
            // Kind, short id and start time per task: never its text, which
            // can hold a command line with credentials.
            detail.push_str("\nStopped background work:");
            // The shared safe label (control characters shown as `?`).
            for task in &change.impacted {
                let _ = write!(detail, "\n{}", task.label());
            }
        }
        Self {
            label: label.into(),
            model,
            time: format!("· {}", crate::local_time::format(change.at, false)).into(),
            detail: detail.into(),
        }
    }
}

/// What a collapsed tool row shows, computed once per revision of its item.
#[derive(Debug, Clone)]
struct ToolSummaryRow {
    /// What the row calls the tool (an MCP name read as words).
    label: SharedString,
    /// The provider's name, when the label is not it; the open row shows it.
    raw_name: Option<SharedString>,
    /// The one-line detail; empty until there is something to add.
    detail: SharedString,
    /// "+N lines" hint, when the command had more lines than shown.
    more: Option<SharedString>,
    /// The detail is the whole title, unchanged (the open row skips the
    /// duplicate input block).
    whole: bool,
}

/// What a tool row shows when open.
#[derive(Debug)]
struct ToolText {
    input: String,
    output: String,
    /// "12 more lines" and similar.
    output_note: Option<String>,
}

/// Everything a row needs besides its item.
pub struct RowEnv<'a> {
    /// The theme in effect.
    pub theme: Theme,
    /// Width of a hairline.
    pub hairline: Pixels,
    /// The open session.
    pub slot: &'a SessionSlot,
    /// The list: no-op wheel events stop here, after nested scroll containers.
    pub list: &'a ListState,
    /// The open session's working directory (its worktree): a tool row's
    /// detail shows paths under it relative to it.
    pub root: Option<&'a Path>,
    /// Current harness names and their catalog revision.
    pub harnesses: (&'a HarnessCatalog, u64),
    /// The fleet the GUI knows: names the session a message came from.
    pub fleet: &'a crate::model::Model,
    /// Disclosures the user flipped away from their default.
    pub toggled: &'a HashSet<ItemId>,
    /// Long user messages the user expanded.
    pub expanded: &'a HashSet<ItemId>,
    /// Derived-data caches.
    pub caches: &'a mut Caches,
    /// Builds the click handler that flips a row's disclosure
    /// `(item, row index, whether sub-items are affected)`.
    pub toggle: &'a dyn Fn(ItemId, usize, bool) -> Handler,
    /// Builds the click handler that expands or collapses a long message.
    pub expand: &'a dyn Fn(ItemId, usize) -> Handler,
    /// Builds the click handler that expands or collapses the ended turn
    /// headed by a user message.
    pub section: &'a dyn Fn(ItemId) -> Handler,
    /// The text runs painted in the last frame, for hit-testing (shared with
    /// the session view).
    pub hits: &'a Hits,
    /// This frame's selection in model order, if any.
    pub selection: Option<&'a Ends>,
    /// Set only while copying: receives the runs each row draws, in drawing
    /// order.
    pub collect: Option<&'a RefCell<Vec<Collected>>>,
}

/// The selection state shared by every text leaf in one rendered row.
struct RowSelection<'a> {
    item: ItemId,
    model_ix: usize,
    next_run: Cell<u32>,
    /// Runs being drawn are table cells.
    in_table: Cell<bool>,
    hits: &'a Hits,
    selection: Option<&'a Ends>,
    collect: Option<&'a RefCell<Vec<Collected>>>,
}

impl RowSelection<'_> {
    /// Assigns the next run in drawing order and records it only while copying.
    fn run(&self, text: SharedString, flow: Flow, lead: Lead) -> Selectable {
        let key = RunKey {
            item: self.item,
            run: self.next_run.get(),
        };
        self.next_run.set(key.run.wrapping_add(1));
        let selected = self
            .selection
            .and_then(|ends| ends.range_in(self.model_ix, key, text.len()));
        if let Some(collect) = self.collect {
            // A cell's line break (`<br>`) or tab would split its row or column in
            // the copied TSV: a space, as `Table::to_tsv` writes. One byte for one,
            // so the selected offsets still cut the same text.
            let text = if self.in_table.get() {
                text.replace(['\t', '\n'], " ")
            } else {
                text.to_string()
            };
            collect.borrow_mut().push(Collected {
                key,
                text,
                lead,
                source: None,
            });
        }
        Selectable {
            key,
            flow,
            text,
            selected,
            hits: self.hits.clone(),
        }
    }

    /// A `StepRow`'s text is cut at the first line before it is drawn.
    fn step_text(&self, text: impl Into<SharedString>, lead: Lead) -> Selectable {
        self.run(first_line(text.into()), Flow::Lines, lead)
    }
}

/// Whether a row's disclosure is open before the user touches it.
#[must_use]
pub(super) const fn default_open(item: &Item, children: u32) -> bool {
    match &item.body {
        ItemBody::Plan { .. } => true,
        ItemBody::ToolCall(_) => children > 0,
        ItemBody::Message { .. }
        | ItemBody::FocusedResponse { .. }
        | ItemBody::Reasoning { .. }
        | ItemBody::TurnEnd(_)
        | ItemBody::Notice(_)
        | ItemBody::SessionCreated { .. }
        | ItemBody::SessionLabels { .. }
        | ItemBody::SessionState { .. }
        | ItemBody::AccountTransition(_)
        | ItemBody::HarnessTransition(_) => false,
    }
}

impl RowEnv<'_> {
    const fn ink(&self) -> Ink<'_> {
        Ink {
            theme: &self.theme,
            hairline: self.hairline,
        }
    }

    fn open(&self, item: &Item) -> bool {
        default_open(item, self.slot.child_count(item.id)) ^ self.toggled.contains(&item.id)
    }

    /// `(nesting depth, visible)`: a row is hidden while an ancestor is closed.
    fn nesting(&self, item: &Item) -> (u8, bool) {
        let Some(model) = self.slot.model() else {
            return (0, true);
        };
        let (mut depth, mut visible) = (0u8, true);
        let mut cursor = item.parent;
        while let Some(parent) = cursor
            && depth < MAX_NEST
        {
            depth += 1;
            let Some(parent) = model.item(parent) else {
                break;
            };
            visible &= self.open(parent);
            cursor = parent.parent;
        }
        (depth, visible)
    }
}

/// Renders display row `ix` (the list's index; ended turns hide rows, see
/// [`SessionSlot::display_item`]).
pub fn render_row(ix: usize, env: &mut RowEnv<'_>) -> AnyElement {
    let Some(item) = env.slot.display_item(ix) else {
        return div().h(px(0.)).into_any_element();
    };
    let Some(model_ix) = env.slot.model_index(ix) else {
        return div().h(px(0.)).into_any_element();
    };
    let (depth, visible) = env.nesting(item);
    if !visible
        || env
            .slot
            .model()
            .is_some_and(|m| folds_into_previous(m, model_ix))
    {
        return div().h(px(0.)).into_any_element();
    }
    let row_selection = RowSelection {
        item: item.id,
        model_ix,
        next_run: Cell::new(0),
        in_table: Cell::new(false),
        hits: env.hits,
        selection: env.selection,
        collect: env.collect,
    };
    let (body, gap) = match &item.body {
        ItemBody::Message { role, content } => {
            message(ix, item, *role, content, &row_selection, env)
        }
        // An assistant message; the whole history marks it, the focus view
        // shows nothing else of the agent.
        ItemBody::FocusedResponse { text } => {
            let header = (!env.slot.focus())
                .then(|| row_header(None, "Focused Response".into(), &row_selection, env));
            let body = assistant_message(item.id, text, false, &row_selection, env);
            (with_header(header, body), Spacing::Message)
        }
        ItemBody::Reasoning { text } => (
            reasoning(ix, item, text, &row_selection, env),
            Spacing::Step,
        ),
        ItemBody::ToolCall(call) => (
            tool_call(ix, item, call, &row_selection, env),
            Spacing::Step,
        ),
        ItemBody::Plan {
            markdown: Some(markdown),
            ..
        } => (
            proposed_plan(ix, item, markdown, &row_selection, env),
            Spacing::Step,
        ),
        ItemBody::Plan { entries, .. } => {
            (plan(ix, item, entries, &row_selection, env), Spacing::Step)
        }
        ItemBody::SessionCreated { at } => {
            let cached = env
                .caches
                .lifecycle
                .get_or_insert_with(&item.id, || LifecycleText {
                    last: item.id,
                    label: "Session created".into(),
                    time: format!("· {}", crate::local_time::format(*at, false)).into(),
                    changes: Arc::from([]),
                });
            let text = row_selection.run(cached.label.clone(), Flow::Lines, Lead::Line);
            let time = row_selection.run(cached.time.clone(), Flow::Lines, Lead::Space);
            (
                LifecycleRow::new(
                    ("created", hash_of(item.id.as_bytes())),
                    text,
                    time,
                    Some(*at),
                    Arc::from([]),
                )
                .into_any_element(),
                Spacing::Step,
            )
        }
        ItemBody::HarnessTransition(change) => {
            let (catalog, catalog_rev) = env.harnesses;
            let key = (item.id, env.slot.rev(item.id), catalog_rev);
            let cached = env
                .caches
                .handoffs
                .get_or_insert_with(&key, || HandoffText::new(change, catalog));
            let text = row_selection.run(cached.label.clone(), Flow::Lines, Lead::Line);
            let model = cached
                .model
                .clone()
                .map(|model| row_selection.run(model, Flow::Lines, Lead::Space));
            let time = row_selection.run(cached.time.clone(), Flow::Lines, Lead::Space);
            (
                LifecycleRow::point(
                    ("handoff", hash_of(item.id.as_bytes())),
                    text,
                    time,
                    Some(change.at),
                    IconName::ArrowRightLeft,
                    cached.detail.clone(),
                )
                .with_model(model)
                .failed(matches!(change.outcome, TransitionOutcome::Failed { .. }))
                .into_any_element(),
                Spacing::Step,
            )
        }
        ItemBody::AccountTransition(_) => {
            let range = env
                .slot
                .lifecycle_run(model_ix)
                .unwrap_or(model_ix..model_ix + 1);
            let model = env.slot.model();
            let last = model.and_then(|m| m.get(range.end - 1)).unwrap_or(item);
            let make = || {
                let changes: Arc<[HistoryPoint]> = range
                    .clone()
                    .filter_map(|ix| model.and_then(|m| m.get(ix)))
                    .filter_map(|item| match &item.body {
                        ItemBody::AccountTransition(c) => Some(HistoryPoint {
                            at: c.at,
                            detail: if let Some(first) = c.first_at {
                                format!(
                                    "{}\nFirst move: {}\nLast move: {}",
                                    c.describe(),
                                    crate::local_time::format(first, true),
                                    crate::local_time::format(c.at, true)
                                )
                                .into()
                            } else {
                                c.describe().into()
                            },
                        }),
                        _ => None,
                    })
                    .collect();
                let (label, time) = match &last.body {
                    ItemBody::AccountTransition(c) => (
                        format!("Switched to {}", c.destination()).into(),
                        format!("· {}", crate::local_time::format(c.at, false)).into(),
                    ),
                    _ => ("".into(), "".into()),
                };
                AccountText {
                    last: last.id,
                    revision: env.slot.account_revision(),
                    label,
                    time,
                    changes,
                }
            };
            let cached = env.caches.accounts.get_or_insert_with_mut(&item.id, &make);
            if cached.last != last.id || cached.revision != env.slot.account_revision() {
                *cached = make();
            }
            let text = row_selection.run(cached.label.clone(), Flow::Lines, Lead::Line);
            let time = row_selection.run(cached.time.clone(), Flow::Lines, Lead::Space);
            (
                LifecycleRow::points(
                    ("account", hash_of(item.id.as_bytes())),
                    text,
                    time,
                    IconName::RefreshCw,
                    Arc::clone(&cached.changes),
                )
                .into_any_element(),
                Spacing::Step,
            )
        }
        ItemBody::SessionState { .. } => {
            let range = env
                .slot
                .lifecycle_run(model_ix)
                .unwrap_or(model_ix..model_ix + 1);
            let model = env.slot.model();
            let last = model.and_then(|m| m.get(range.end - 1)).unwrap_or(item);
            let make = || {
                let changes: Arc<[StateChange]> = range
                    .clone()
                    .filter_map(|ix| model.and_then(|m| m.get(ix)))
                    .filter_map(|item| match &item.body {
                        ItemBody::SessionState {
                            at,
                            previous,
                            state,
                        } => Some(StateChange {
                            at: *at,
                            previous: previous.clone(),
                            state: state.clone(),
                        }),
                        _ => None,
                    })
                    .collect();
                let text = changes.last().map_or_else(String::new, |c| {
                    format!("Session is now {}", c.state.label())
                });
                LifecycleText {
                    last: last.id,
                    label: text.into(),
                    time: changes.last().map_or_else(
                        || "".into(),
                        |c| format!("· {}", crate::local_time::format(c.at, false)).into(),
                    ),
                    changes,
                }
            };
            let cached = env.caches.lifecycle.get_or_insert_with_mut(&item.id, &make);
            if cached.last != last.id {
                *cached = make();
            }
            let text = row_selection.run(cached.label.clone(), Flow::Lines, Lead::Line);
            let time = row_selection.run(cached.time.clone(), Flow::Lines, Lead::Space);
            (
                LifecycleRow::new(
                    ("state", hash_of(item.id.as_bytes())),
                    text,
                    time,
                    None,
                    Arc::clone(&cached.changes),
                )
                .into_any_element(),
                Spacing::Step,
            )
        }
        ItemBody::TurnEnd(outcome) => (turn_end(outcome, &row_selection), Spacing::Message),
        ItemBody::Notice(notice) if crate::transcript::compaction::is_repeat(notice) => {
            return div().h(px(0.)).into_any_element();
        }
        ItemBody::Notice(notice) if crate::transcript::compaction::is_notice(notice) => {
            let at = crate::transcript::compaction::recorded_at(item.id);
            let key = (item.id, env.slot.rev(item.id));
            let cached = env
                .caches
                .compactions
                .get_or_insert_with(&key, || CompactionText {
                    time: at.map_or_else(
                        || "".into(),
                        |at| format!("· {}", crate::local_time::format(at, false)).into(),
                    ),
                    detail: notice.message.clone().into(),
                });
            let text = row_selection.run("Context compaction".into(), Flow::Lines, Lead::Line);
            let time = row_selection.run(cached.time.clone(), Flow::Lines, Lead::Space);
            (
                LifecycleRow::point(
                    ("compaction", hash_of(item.id.as_bytes())),
                    text,
                    time,
                    at,
                    IconName::RefreshCw,
                    cached.detail.clone(),
                )
                .into_any_element(),
                Spacing::Step,
            )
        }
        // The whole history has the tool row of the question or the plan.
        ItemBody::Notice(notice) if notice.code == fleet_core::approval::PERSON_ANSWER => {
            if !env.slot.focus() {
                return div().h(px(0.)).into_any_element();
            }
            let (asked, said) = notice.message.split_once('\n').unwrap_or_default();
            let asked = asked.to_owned().into();
            let header = row_header(Some(IconName::CircleHelp), asked, &row_selection, env);
            let bubble = user_message(ix, item.id, (said, 0), &[], &row_selection, env);
            (with_header(Some(header), bubble), Spacing::Message)
        }
        ItemBody::Notice(notice) => (notice_row(notice, &row_selection), Spacing::Message),
        ItemBody::SessionLabels { .. } => return div().h(px(0.)).into_any_element(),
    };
    shell(body, depth, gap, env)
}

/// Vertical room around a row.
#[derive(Clone, Copy)]
enum Spacing {
    /// Messages: room to breathe.
    Message,
    /// Steps: tight.
    Step,
}

/// The centred column, the nesting indent and the row's vertical room.
fn shell(body: AnyElement, depth: u8, gap: Spacing, env: &RowEnv<'_>) -> AnyElement {
    let t = &env.theme;
    let list = env.list.clone();
    let pad = match gap {
        Spacing::Message => 6.0,
        Spacing::Step => 1.0,
    };
    div()
        .w_full()
        .flex()
        .justify_center()
        .px(px(space::GROUP))
        .on_scroll(move |event, _, cx| {
            if !super::session::scroll_would_move(&list, event) {
                cx.stop_propagation();
            }
        })
        .child(
            div()
                .w_full()
                .max_w(px(COLUMN))
                .py(px(pad))
                .when(depth > 0, |d| {
                    d.ml(px(NEST * f32::from(depth) - 6.))
                        .pl(px(6.))
                        .hairline_l(env.hairline)
                        .border_color(t.line_base)
                })
                .child(body),
        )
        .into_any_element()
}

// -- messages -------------------------------------------------------------------

fn message(
    ix: usize,
    item: &Item,
    role: Role,
    content: &[ContentBlock],
    row_selection: &RowSelection<'_>,
    env: &mut RowEnv<'_>,
) -> (AnyElement, Spacing) {
    let live = env
        .slot
        .model()
        .and_then(|m| m.live(item.id))
        .map_or("", |l| l.text.as_str());
    let text = message_text(content, live);
    let t = env.theme;
    let element = match role {
        Role::User => {
            let (held, content) = split_held(content);
            let text = message_text(content, live);
            // The focus view shows no notices and no other senders.
            let (held, cut) = if env.slot.focus() {
                ("", 0)
            } else if env.expanded.contains(&item.id) {
                (held.trim_end(), 0)
            } else {
                clamp_lines(held.trim_end(), USER_LINES, CODE_BYTES)
            };
            let held = (!held.is_empty())
                .then(|| note_row(NoteTone::Info, held.to_owned(), row_selection));
            let header = item
                .source
                .as_ref()
                .filter(|_| !env.slot.focus())
                .and_then(|_| {
                    let key = (item.id, env.slot.rev(item.id), sender_key(item, env.fleet));
                    env.caches
                        .senders
                        .get_or_insert_with(&key, || sender_line(item, env.fleet))
                        .clone()
                })
                .map(|(icon, words)| row_header(Some(icon), words, row_selection, env));
            let bubble = user_message(ix, item.id, (&text, cut), content, row_selection, env);
            let bubble = with_header(held, with_header(header, bubble));
            match env.slot.collapse(item.id) {
                Some((collapse, expanded)) => div()
                    .w_full()
                    .flex()
                    .flex_col()
                    .gap(px(space::INLINE))
                    .child(bubble)
                    .child(turn_summary(
                        ix,
                        item.id,
                        collapse,
                        expanded,
                        row_selection,
                        env,
                    ))
                    .into_any_element(),
                None => bubble,
            }
        }
        Role::Assistant => assistant_message(item.id, &text, !live.is_empty(), row_selection, env),
        Role::System => div()
            .flex()
            .flex_row()
            .items_start()
            .gap(px(space::INLINE))
            .px(px(space::ITEM))
            .type_xs()
            .text_color(t.fg_secondary)
            .child(
                div()
                    .flex_none()
                    .h(px(18.))
                    .flex()
                    .items_center()
                    .child(Icon::new(IconName::Info).color(t.fg_tertiary)),
            )
            .child(div().min_w_0().child({
                let selectable = row_selection.run(
                    SharedString::from(text.into_owned()),
                    Flow::Lines,
                    Lead::Para,
                );
                SelectableText::new(StyledText::new(selectable.text.clone()), selectable)
            }))
            .into_any_element(),
    };
    (element, Spacing::Message)
}

/// The session a message names as its sender, if any.
const fn sender(source: &MessageSource) -> Option<SessionId> {
    match *source {
        MessageSource::Cli { session } | MessageSource::Mcp { session } => session,
        MessageSource::Agent { from } | MessageSource::Parent { from } => from,
        MessageSource::Delegate { child } => child,
        _ => None,
    }
}

/// The raw title of the session that sent user message `item`, if known.
fn sender_title<'a>(item: &Item, fleet: &'a crate::model::Model) -> Option<&'a str> {
    let id = sender(&item.source.as_ref()?.source)?;
    title_of(fleet, id)
}

/// What a cached "Sent from" line of user message `item` depends on besides
/// the item's revision: a hash of its sender's title (0 without one).
pub(crate) fn sender_key(item: &Item, fleet: &crate::model::Model) -> u64 {
    sender_title(item, fleet).map_or(0, hash_of)
}

/// The "Sent from" line of user message `item`: its icon and words, `None`
/// for the desktop app's own messages (see [`sent_from`]). The transcript row
/// and the pinned copy of the message show the same line.
pub(crate) fn sender_line(
    item: &Item,
    fleet: &crate::model::Model,
) -> Option<(IconName, SharedString)> {
    let (icon, words) = sent_from(item.source.as_ref()?, sender_title(item, fleet))?;
    Some((icon, words.into()))
}

/// The raw title of session `id`, if the GUI knows it, it is not closed and
/// it has one. A closed sender reads "another session", like a missing one.
fn title_of(fleet: &crate::model::Model, id: SessionId) -> Option<&str> {
    fleet
        .session(id)
        .filter(|row| !row.hidden)
        .map(|row| row.title.as_str())
        .filter(|title| !title.trim().is_empty())
}

/// The "Sent from" header of a user message from `source`, whose sending
/// session is called `title` (`None`: not known): its icon and words. `None`
/// for the desktop app's own messages and for a source this build does not
/// know. The title and the label are display text only, cleaned here: an
/// agent sets its own title, and line breaks or bidi controls in it must not
/// change the sender a person reads. Cleaning also cuts a title to the
/// label's 40 characters, which is about what the one-line header shows.
///
/// Each verified kind has its own fixed words and icon, and the title (an
/// agent's own text) always comes last, so no title can make one kind read
/// like another, or like the person's own "Sent from the CLI", "Sent from
/// MCP" or "Sent from <label>". An unknown title reads as "another session".
fn sent_from(source: &SentSource, title: Option<&str>) -> Option<(IconName, String)> {
    let title = title.and_then(clean_label);
    let named = |known: &str, unknown: &str| match title.as_deref() {
        Some(title) => format!("{known} {title}"),
        None => unknown.to_owned(),
    };
    Some(match source.source {
        MessageSource::Gui | MessageSource::Unknown => return None,
        MessageSource::Agent { .. } => (
            IconName::Bot,
            named("Sent from session", "Sent from another session"),
        ),
        MessageSource::Cli { session: Some(_) } => (
            IconName::Terminal,
            named(
                "Sent via the CLI from session",
                "Sent via the CLI from another session",
            ),
        ),
        MessageSource::Mcp { session: Some(_) } => (
            IconName::Puzzle,
            named(
                "Sent via MCP from session",
                "Sent via MCP from another session",
            ),
        ),
        MessageSource::Parent { .. } => (
            IconName::Network,
            named("Sent from parent session", "Sent from a parent session"),
        ),
        MessageSource::Delegate { .. } => (
            IconName::Network,
            named("Report from delegate", "Report from a delegate"),
        ),
        MessageSource::Cli { session: None } => {
            match source.label.as_deref().and_then(clean_label) {
                Some(label) => (IconName::SquareKanban, format!("Sent from {label}")),
                None => (IconName::Terminal, "Sent from the CLI".to_owned()),
            }
        }
        MessageSource::Mcp { session: None } => (IconName::Puzzle, "Sent from MCP".to_owned()),
        MessageSource::Remote => (IconName::Globe, "Sent from Remote Control".to_owned()),
        // Fleet verifies the person (`by_person`); the interface is what the
        // person's program reports, so it is named only for their own sends
        // and is display only.
        MessageSource::Scheduled {
            by_person: true,
            client: Some(client),
        } => (
            IconName::Clock,
            match client {
                ScheduledClient::Gui => "Sent from the app, scheduled",
                ScheduledClient::Cli => "Sent from the CLI, scheduled",
                ScheduledClient::Mcp => "Sent from MCP, scheduled",
                ScheduledClient::Other => "Sent from a scheduled send",
            }
            .to_owned(),
        ),
        MessageSource::Scheduled { .. } => {
            (IconName::Clock, "Sent from a scheduled send".to_owned())
        }
        MessageSource::Fleet => (IconName::RefreshCw, "Sent by fleet".to_owned()),
    })
}

/// A small muted line above a message ("Sent from …", "Focused Response"),
/// in the lifecycle rows' ink.
fn row_header(
    icon: Option<IconName>,
    words: SharedString,
    row_selection: &RowSelection<'_>,
    env: &RowEnv<'_>,
) -> AnyElement {
    let ink = env.theme.fg_tertiary;
    let words = row_selection.run(words, Flow::Lines, Lead::Line);
    div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(space::INLINE))
        .px(px(space::ITEM))
        .type_xs()
        .text_color(ink)
        .children(icon.map(|icon| Icon::new(icon).size(IconSize::Sm).color(ink)))
        .child(div().min_w_0().truncate().child(SelectableText::new(
            StyledText::new(words.text.clone()),
            words,
        )))
        .into_any_element()
}

/// `body` under `header`, if there is one.
fn with_header(header: Option<AnyElement>, body: AnyElement) -> AnyElement {
    match header {
        Some(header) => div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(header)
            .child(body)
            .into_any_element(),
        None => body,
    }
}

/// The icon of a tool family on a turn's summary row.
const fn family_icon(family: Family) -> IconName {
    match family {
        Family::Bash => IconName::Terminal,
        Family::Read => IconName::FileText,
        Family::Edit => IconName::FilePen,
        Family::Glob => IconName::Folder,
        Family::Grep => IconName::Search,
        Family::Web => IconName::Globe,
        Family::Agent => IconName::Bot,
        Family::Todo => IconName::ListChecks,
        Family::Skill => IconName::Puzzle,
        Family::Mcp => IconName::Network,
        Family::Tool => IconName::Wrench,
    }
}

/// The row under an ended turn's user message: a disclosure chevron and the
/// turn's tool calls per family (`Read 4 · Bash 3`), flat on the transcript.
/// A click shows or hides the steps it stands for.
fn turn_summary(
    ix: usize,
    head: ItemId,
    collapse: &Collapse,
    expanded: bool,
    row_selection: &RowSelection<'_>,
    env: &RowEnv<'_>,
) -> AnyElement {
    let t = env.theme;
    let chip = |icon: IconName, label: &'static str, n: usize, lead: Lead| {
        let label = row_selection.run(label.into(), Flow::Lines, lead);
        let count = row_selection.run(n.to_string().into(), Flow::Lines, Lead::Space);
        div()
            .flex_none()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::TIGHT))
            .child(Icon::new(icon).size(IconSize::Sm).color(t.fg_tertiary))
            .child(div().medium().child(SelectableText::new(
                StyledText::new(label.text.clone()),
                label,
            )))
            .child(div().text_color(t.fg_tertiary).child(SelectableText::new(
                StyledText::new(count.text.clone()),
                count,
            )))
    };
    let counts = collapse.counts();
    let chips = counts.iter().enumerate().flat_map(|(i, &(family, n))| {
        let dot = (i > 0).then(|| {
            div()
                .flex_none()
                .text_color(t.fg_quaternary)
                .child("\u{b7}")
                .into_any_element()
        });
        let n = usize::try_from(n).unwrap_or(usize::MAX);
        dot.into_iter().chain([chip(
            family_icon(family),
            family.label(),
            n,
            if i == 0 {
                Lead::Line
            } else {
                Lead::Sep(" · ")
            },
        )
        .into_any_element()])
    });
    // Only thinking or a plan is hidden: there is no call to count.
    let steps = counts
        .is_empty()
        .then(|| chip(IconName::Ellipsis, "Steps", collapse.hidden(), Lead::Line));
    StepRow::new(("turn", ix), "")
        .open(expanded)
        .body(
            div()
                .flex()
                .flex_row()
                .items_center()
                .gap(px(6.))
                .children(chips)
                .children(steps),
        )
        .on_click((env.section)(head))
        .into_any_element()
}

/// The files a user message carries, as pills under its text: an image
/// shows its thumbnail (the daemon's copy, decoded off the UI thread and
/// cached by GPUI), and a click opens the file with the system's default app.
fn attachment_pills(content: &[ContentBlock]) -> Option<AnyElement> {
    let mut pills = content
        .iter()
        .filter_map(ContentBlock::as_attachment)
        .enumerate()
        .map(|(n, (path, meta))| {
            let path = std::path::PathBuf::from(path.as_ref());
            let mut pill =
                AttachmentPill::new(("attached", n), meta.name.to_string(), meta.kind, meta.size);
            if meta.kind == AttachmentKind::Image {
                pill = pill.thumbnail(path.clone());
            }
            pill.on_open(move |_, _, cx| cx.open_with_system(&path))
        })
        .peekable();
    pills.peek()?;
    Some(
        div()
            .w_full()
            .flex()
            .flex_row()
            .flex_wrap()
            .gap(px(space::TIGHT))
            .children(pills)
            .into_any_element(),
    )
}

/// What "Show more" says: `cut` of the `hidden` lines belong to the note above.
fn more_words(cut: usize, hidden: usize) -> String {
    match (cut, hidden - cut) {
        (0, own) => format!("Show {own} more lines"),
        (_, 0) => format!("Show {cut} more lines above"),
        (_, own) => format!("Show {cut} more lines above and {own} here"),
    }
    .replace("Show 1 more lines", "Show 1 more line")
}

/// `cut`: folded lines of the note above, which "Show more" opens as well.
fn user_message(
    ix: usize,
    id: ItemId,
    (text, cut): (&str, usize),
    content: &[ContentBlock],
    row_selection: &RowSelection<'_>,
    env: &mut RowEnv<'_>,
) -> AnyElement {
    let t = env.theme;
    let expanded = env.expanded.contains(&id);
    let (shown, hidden) = if expanded {
        (text, 0)
    } else {
        let key = (id, env.slot.rev(id), text.len());
        let &(end, hidden) = env.caches.user_previews.get_or_insert_with(&key, || {
            let (shown, hidden) = clamp_lines(text, USER_LINES, CODE_BYTES);
            (shown.len(), hidden)
        });
        (&text[..end], hidden + cut)
    };
    let more = (expanded || hidden > 0).then(|| {
        div()
            .id(("more", ix))
            .mt(px(space::TIGHT))
            .type_xs()
            .text_color(t.fg_secondary)
            .cursor_pointer()
            .hover(move |s| s.text_color(t.fg_primary))
            .child(if expanded {
                "Show less".to_owned()
            } else {
                more_words(cut, hidden)
            })
            .on_click((env.expand)(id, ix))
    });
    let attached = attachment_pills(content);
    let body = (!shown.is_empty() || attached.is_none()).then(|| {
        let first_run = row_selection.collect.map_or(0, |runs| runs.borrow().len());
        let first_key = row_selection.next_run.get();
        let key = MarkdownKey::User {
            id,
            revision: env.slot.rev(id),
            expanded,
            len: text.len(),
        };
        let body = message_markdown(key, shown, false, row_selection, env);
        // Rules and reference-only messages have no glyphs. Reserve an
        // unpainted run so Cmd+A can still copy the user's original source.
        if !shown.is_empty() && row_selection.next_run.get() == first_key {
            let _ = row_selection.run(SharedString::default(), Flow::Prose, Lead::Para);
        }
        if let Some(collect) = row_selection.collect {
            crate::transcript::source::Source::attach(
                shown,
                &mut collect.borrow_mut()[first_run..],
            );
        }
        body
    });
    Bubble::new()
        .children(body)
        .children(more)
        .children(attached.map(|pills| {
            div()
                .when(!shown.is_empty(), |d| d.mt(px(space::INLINE)))
                .child(pills)
        }))
        .into_any_element()
}

/// An assistant message. `streaming` is whether text is still arriving: the
/// document then parses only its last block again, and shows a lone table
/// header as a table (see [`Document::update`]).
fn assistant_message(
    id: ItemId,
    text: &str,
    streaming: bool,
    row_selection: &RowSelection<'_>,
    env: &mut RowEnv<'_>,
) -> AnyElement {
    div()
        .px(px(space::ITEM))
        .type_s()
        .text_color(env.theme.fg_primary)
        .child(message_markdown(
            MarkdownKey::Item(id),
            text,
            streaming,
            row_selection,
            env,
        ))
        .into_any_element()
}

/// The shared cached renderer; the caller supplies the message's chrome and ink.
fn message_markdown(
    key: MarkdownKey,
    text: &str,
    streaming: bool,
    row_selection: &RowSelection<'_>,
    env: &mut RowEnv<'_>,
) -> AnyElement {
    let id = match key {
        MarkdownKey::Item(id) | MarkdownKey::User { id, .. } => id,
    };
    let blocks = {
        let doc = env.caches.markdown.get_or_insert_with_mut(&key, || {
            let mut doc = Document::new();
            if matches!(key, MarkdownKey::User { .. }) {
                doc.update(text, false);
            }
            doc
        });
        if matches!(key, MarkdownKey::Item(_)) {
            doc.update(text, streaming);
        }
        doc.blocks()
    };
    blocks_view(
        blocks.iter(),
        env.ink(),
        hash_of(&id),
        false,
        Lead::Para,
        Lead::Para,
        Some(row_selection),
    )
}

// -- markdown ---------------------------------------------------------------------

/// What drawing markdown needs from its host: the theme and a hairline.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ink<'t> {
    /// The theme in effect.
    pub(crate) theme: &'t Theme,
    /// Width of a hairline.
    pub(crate) hairline: Pixels,
}

/// `blocks` drawn without transcript selection (plan card or pinned preview). `key`
/// identifies the document (table scroll positions hang off it).
pub(crate) fn markdown_view<'a>(
    blocks: impl IntoIterator<Item = &'a Block>,
    ink: Ink<'_>,
    key: u64,
) -> AnyElement {
    blocks_view(blocks, ink, key, false, Lead::Para, Lead::Para, None)
}

/// A column of blocks. `key` identifies the message (and the path to these
/// blocks within it), so a table's scroll position has a stable, unique id.
/// `in_item` indents a list that sits in a list item.
fn blocks_view<'a>(
    blocks: impl IntoIterator<Item = &'a Block>,
    ink: Ink<'_>,
    key: u64,
    in_item: bool,
    first_lead: Lead,
    later_lead: Lead,
    selection: Option<&RowSelection<'_>>,
) -> AnyElement {
    div()
        .w_full()
        .flex()
        .flex_col()
        .gap(px(space::INLINE))
        .children(blocks.into_iter().enumerate().map(|(ix, b)| {
            let lead = if ix == 0 { first_lead } else { later_lead };
            let view = block_view(b, ink, child_key(key, ix), lead, selection);
            if in_item && matches!(b, Block::List { .. }) {
                div().pl(px(space::ITEM)).child(view).into_any_element()
            } else {
                view
            }
        }))
        .into_any_element()
}

/// The key of the `ix`th child of the node keyed `key`.
const fn child_key(key: u64, ix: usize) -> u64 {
    key.rotate_left(9) ^ (ix as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

fn block_view(
    block: &Block,
    ink: Ink<'_>,
    key: u64,
    lead: Lead,
    selection: Option<&RowSelection<'_>>,
) -> AnyElement {
    let t = ink.theme;
    match block {
        Block::Paragraph(inline) => inline_view(inline, t, key, selection, lead),
        Block::Heading { level, text } => div()
            .medium()
            // Hierarchy by size, then ink: the two deepest levels recede.
            .when(*level >= 5, |d| d.text_color(t.fg_secondary))
            .when(*level <= 2, TextStyle::type_m)
            .pt(px(space::TIGHT))
            .child(inline_view(text, t, key, selection, lead))
            .into_any_element(),
        Block::Code { lang, text } => {
            let (shown, hidden) = clamp_lines(text, CODE_LINES, CODE_BYTES);
            let code_text = if hidden == 0 {
                SharedString::from(Arc::clone(text))
            } else {
                SharedString::from(shown.to_owned())
            };
            let mut code = CodeBlock::new(code_text.clone());
            if let Some(row) = selection {
                code = code.selectable(row.run(code_text, Flow::Lines, lead));
            }
            if let Some(lang) = lang {
                code = code.lang(lang.clone());
            }
            if hidden > 0 {
                code = code.note(format!("{hidden} more lines"));
            }
            code.into_any_element()
        }
        Block::List { start, items } => div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .children(items.iter().enumerate().map(|(ix, item)| {
                let item_lead = match start {
                    Some(n) => Lead::Number(n + ix as u64),
                    None => Lead::Bullet,
                };
                let marker: AnyElement = match item_lead {
                    Lead::Number(number) => div()
                        .flex_none()
                        .w(px(20.))
                        .text_color(t.fg_tertiary)
                        .child(format!("{number}."))
                        .into_any_element(),
                    Lead::Bullet => div()
                        .flex_none()
                        .w(px(20.))
                        .h(px(20.))
                        .flex()
                        .items_center()
                        .justify_center()
                        .child(div().size(px(4.)).rounded_full().bg(t.fg_tertiary))
                        .into_any_element(),
                    _ => div().into_any_element(),
                };
                div()
                    .w_full()
                    .flex()
                    .flex_row()
                    .items_start()
                    .child(marker)
                    .child(div().min_w_0().flex_1().child(blocks_view(
                        item,
                        ink,
                        child_key(key, ix),
                        true,
                        item_lead,
                        Lead::Line,
                        selection,
                    )))
            }))
            .into_any_element(),
        Block::Quote(inner) => div()
            .pl(px(space::ITEM))
            .hairline_l(px(2.))
            .border_color(t.line_selected)
            .text_color(t.fg_secondary)
            .child(blocks_view(
                inner,
                ink,
                key,
                false,
                lead,
                Lead::Line,
                selection,
            ))
            .into_any_element(),
        Block::Table(table) => table_view(table, ink, key, lead, selection),
        Block::Footnote { label, blocks } => {
            div()
                .w_full()
                .flex()
                .flex_row()
                .items_start()
                .gap(px(space::INLINE))
                .type_xs()
                .text_color(t.fg_secondary)
                .child(div().flex_none().text_color(t.fg_info).child(
                    if let Some(row) = selection {
                        let selectable =
                            row.run(format!("[{label}]").into(), Flow::Prose, Lead::Para);
                        SelectableText::new(StyledText::new(selectable.text.clone()), selectable)
                            .into_any_element()
                    } else {
                        SharedString::from(format!("[{label}]")).into_any_element()
                    },
                ))
                .child(div().min_w_0().flex_1().child(blocks_view(
                    blocks,
                    ink,
                    key,
                    false,
                    Lead::Space,
                    Lead::Line,
                    selection,
                )))
                .into_any_element()
        }
        Block::Rule => div()
            .w_full()
            .h(ink.hairline)
            .my(px(space::INLINE))
            .bg(t.line_base)
            .into_any_element(),
    }
}

/// A GFM table: the header and at most [`TABLE_ROWS`] rows in a [`ProseTable`].
fn table_view(
    table: &Table,
    ink: Ink<'_>,
    key: u64,
    lead: Lead,
    selection: Option<&RowSelection<'_>>,
) -> AnyElement {
    let t = ink.theme;
    let columns = table
        .aligns
        .iter()
        .zip(&table.widths)
        .map(|(align, width)| ColumnSpec {
            align: match align {
                Align::Left => ColumnAlign::Start,
                Align::Center => ColumnAlign::Center,
                Align::Right => ColumnAlign::End,
            },
            preferred: f32::from(width.preferred),
            min: f32::from(width.min),
        })
        .collect();
    // A cell's key is its row's (the header is row 0) and its column.
    let cells = |row: &[Inline], row_key: u64, first_lead: Lead| -> Vec<AnyElement> {
        row.iter()
            .enumerate()
            .map(|(c, cell)| {
                inline_view(
                    cell,
                    t,
                    child_key(row_key, c),
                    selection,
                    if c == 0 { first_lead } else { Lead::Tab },
                )
            })
            .collect()
    };
    let hidden = table.rows.len().saturating_sub(TABLE_ROWS);
    if let Some(row) = selection {
        row.in_table.set(true);
    }
    let header = cells(&table.header, child_key(key, 0), lead);
    let body = table
        .rows
        .iter()
        .take(TABLE_ROWS)
        .enumerate()
        .map(|(r, row)| cells(row, child_key(key, r + 1), Lead::Line))
        .collect();
    if let Some(row) = selection {
        row.in_table.set(false);
    }
    let mut view = ProseTable::new(ElementId::NamedInteger("md-table".into(), key), columns)
        .header(header)
        .rows(body);
    if hidden > 0 {
        view = view.note(format!("{hidden} more rows"));
    }
    view.into_any_element()
}

/// An inline run as text. Its links are clickable: a click opens the link's
/// address in the browser (see [`opener`]), and a hover shows the address. A run
/// without links is plain styled text. `key` identifies the run in the tree.
fn inline_view(
    inline: &Inline,
    t: &Theme,
    key: u64,
    selection: Option<&RowSelection<'_>>,
    lead: Lead,
) -> AnyElement {
    let mut highlights = Vec::new();
    let mut mono = Vec::new();
    for span in &inline.spans {
        let s = span.style;
        if s.is_plain() {
            continue;
        }
        let mut h = HighlightStyle::default();
        if s.bold {
            h.font_weight = Some(typography::MEDIUM);
        }
        if s.italic {
            h.font_style = Some(FontStyle::Italic);
        }
        if s.code {
            h.color = Some(t.fg_primary);
            h.background_color = Some(t.bg_muted);
            mono.push((span.range.clone(), SharedString::from(typography::MONO)));
        }
        if s.strike {
            h.strikethrough = Some(StrikethroughStyle {
                thickness: px(1.),
                color: None,
            });
        }
        if s.note {
            h.color = Some(t.fg_info);
        }
        if s.link {
            h.color = Some(t.fg_info);
            h.underline = Some(UnderlineStyle {
                thickness: px(1.),
                color: Some(t.fg_info),
                wavy: false,
            });
        }
        highlights.push((span.range.clone(), h));
    }
    let canonical = SharedString::from(Arc::clone(&inline.text));
    let styled = StyledText::new(canonical.clone())
        .with_highlights(highlights)
        .with_font_family_overrides(mono);
    if inline.links.is_empty() {
        return match selection {
            Some(row) => {
                let selectable = row.run(canonical, Flow::Prose, lead);
                SelectableText::new(styled, selectable).into_any_element()
            }
            None => styled.into_any_element(),
        };
    }
    #[cfg(feature = "headless")]
    LINK_TEXTS.with_borrow_mut(|runs| {
        runs.insert(key, styled.layout().clone());
    });
    // GPUI fires a click only when the press and the release both land in one
    // range, so a drag that leaves a link does not open it.
    let ranges = inline.links.iter().map(|link| link.range.clone()).collect();
    let hits = selection.map(|row| row.hits.clone());
    let (clicks, hovers, tips) = (
        Arc::clone(&inline.links),
        Arc::clone(&inline.links),
        Arc::clone(&inline.links),
    );
    // The id names the links' destinations: when streaming changes one, the text is
    // a new element, and the tooltip built for the old one goes with it. A tooltip
    // stays on its element while the pointer rests on it, so it would show the old
    // address otherwise.
    let id = key ^ inline.links_hash ^ RELEASED_OUTSIDE.get();
    let layout = styled.layout().clone();
    let text = InteractiveText::new(ElementId::NamedInteger("md-link".into(), id), styled)
        .on_click(ranges, move |ix, _, cx| {
            if PRIMARY_DOWN.get()
                && hits.as_ref().is_none_or(|hits| !hits.dragged())
                && let Some(link) = clicks.get(ix)
            {
                opener::open_url(&link.target, cx);
            }
        })
        .on_hover(move |at, _, _, _| {
            let link = at.and_then(|ix| hovers.iter().position(|link| link.range.contains(&ix)));
            HOVERED_LINKS.with_borrow_mut(|hovered| match link {
                Some(link) => {
                    if !hovered.contains_key(&key) && hovered.len() >= MAX_HOVERED_RUNS {
                        hovered.clear();
                    }
                    hovered.insert(key, link);
                }
                None => {
                    hovered.remove(&key);
                }
            });
        })
        .tooltip(move |ix, _, cx| {
            tips.iter()
                .any(|link| link.range.contains(&ix))
                .then(|| cx.new(|_| LinkTip::new(key, Arc::clone(&tips))).into())
        });
    // GPUI keeps a press pending when it is released outside the text, and clears
    // it only on a release inside. This text rebuilds (its id names RELEASED_OUTSIDE)
    // after a press of its own is released outside, for every button. GPUI calls
    // `on_mouse_up_out` for any release outside the element, so the press must be
    // this text's own: a release elsewhere rebuilds nothing.
    let released_outside = move |_: &MouseUpEvent, window: &mut Window, _: &mut App| {
        if PRESSED_IN.get() == Some(key) {
            PRESSED_IN.set(None);
            RELEASED_OUTSIDE.set(RELEASED_OUTSIDE.get().wrapping_add(1));
            window.refresh();
        }
    };
    let text = div()
        .id(ElementId::NamedInteger("md-link-frame".into(), key))
        .on_any_mouse_down(move |event: &MouseDownEvent, _, _| {
            PRIMARY_DOWN.set(event.button == MouseButton::Left);
            PRESSED_IN.set(Some(key));
        })
        .on_mouse_up_out(MouseButton::Left, released_outside)
        .on_mouse_up_out(MouseButton::Right, released_outside)
        .on_mouse_up_out(MouseButton::Middle, released_outside)
        .on_mouse_up_out(
            MouseButton::Navigate(gpui::NavigationDirection::Back),
            released_outside,
        )
        .on_mouse_up_out(
            MouseButton::Navigate(gpui::NavigationDirection::Forward),
            released_outside,
        )
        .child(text)
        .into_any_element();
    match selection {
        Some(row) => {
            let selectable = row.run(canonical, Flow::Prose, lead);
            SelectableText::wrap(text, layout, selectable).into_any_element()
        }
        None => text,
    }
}

/// The address tooltip of a link. GPUI builds a tooltip once and keeps it while
/// the pointer stays on the same text, so this view reads the hovered link each
/// time it draws: a move to another link shows that link's address, and a move
/// onto plain text shows nothing.
struct LinkTip {
    key: u64,
    links: Arc<[Link]>,
}

impl LinkTip {
    const fn new(key: u64, links: Arc<[Link]>) -> Self {
        Self { key, links }
    }
}

impl Render for LinkTip {
    fn render(
        &mut self,
        _: &mut Window,
        #[cfg_attr(
            not(feature = "headless"),
            expect(unused_variables, reason = "only a headless check reads what is shown")
        )]
        cx: &mut gpui::Context<'_, Self>,
    ) -> impl IntoElement {
        let tip = HOVERED_LINKS
            .with_borrow(|hovered| hovered.get(&self.key).copied())
            .and_then(|link| self.links.get(link))
            .map(|link| Tooltip::plain(link.target.to_string()));
        #[cfg(feature = "headless")]
        cx.set_global(crate::ui::ShownTooltip(tip.clone()));
        match tip {
            Some(tip) => TooltipCard::new(tip).into_any_element(),
            None => div().into_any_element(),
        }
    }
}

// -- steps ------------------------------------------------------------------------

/// The body of an open step: indented under the row's words.
fn step_body(children: impl IntoIterator<Item = AnyElement>) -> AnyElement {
    div()
        .w_full()
        .flex()
        .flex_col()
        .gap(px(space::INLINE))
        .pl(px(22.))
        .pt(px(space::TIGHT))
        .pb(px(space::INLINE))
        .children(children)
        .into_any_element()
}

fn step(row: StepRow, body: Option<AnyElement>) -> AnyElement {
    div()
        .w_full()
        .flex()
        .flex_col()
        .child(row)
        .children(body)
        .into_any_element()
}

/// What a collapsed "Thinking" row says after its label.
#[derive(Debug, PartialEq, Eq)]
enum ThinkingDetail {
    /// The first line of the text; the row opens to all of it.
    Preview(String),
    /// No text yet on the newest item, which may still stream: nothing.
    Pending,
    /// No text, and something came after it: the provider kept its
    /// reasoning to itself (Opus without a thinking display, Codex without a
    /// summary, items stored before fleet asked for either).
    NotShared,
}

/// The detail of a reasoning row with stored-plus-streamed text `full`;
/// `newest` is whether it is the transcript's last item.
fn thinking_detail(full: &str, newest: bool) -> ThinkingDetail {
    let preview = reasoning_preview(full);
    match (preview.is_empty(), newest) {
        (false, _) => ThinkingDetail::Preview(preview),
        (true, true) => ThinkingDetail::Pending,
        (true, false) => ThinkingDetail::NotShared,
    }
}

/// Whether `item` is reasoning with no visible text, stored or streamed.
fn is_textless_reasoning(item: &Item, model: &fleet_client::TranscriptModel) -> bool {
    matches!(&item.body, ItemBody::Reasoning { text } if text.trim().is_empty())
        && model.live(item.id).is_none_or(|l| l.text.trim().is_empty())
}

/// Whether the row at `ix` is textless reasoning right after another one: a
/// run of them reads as one "not shared" row, so the rest are not drawn.
fn folds_into_previous(model: &fleet_client::TranscriptModel, ix: usize) -> bool {
    let (Some(item), Some(prev)) = (model.get(ix), ix.checked_sub(1).and_then(|p| model.get(p)))
    else {
        return false;
    };
    prev.parent == item.parent
        && is_textless_reasoning(item, model)
        && is_textless_reasoning(prev, model)
}

fn reasoning(
    ix: usize,
    item: &Item,
    text: &str,
    row_selection: &RowSelection<'_>,
    env: &RowEnv<'_>,
) -> AnyElement {
    let t = env.theme;
    let live = env
        .slot
        .model()
        .and_then(|m| m.live(item.id))
        .map_or("", |l| l.text.as_str());
    let full: SharedString = if live.is_empty() {
        text.to_owned().into()
    } else {
        format!("{text}{live}").into()
    };
    let newest = env.slot.model().is_some_and(|m| m.len() == ix + 1);
    let preview = match thinking_detail(&full, newest) {
        ThinkingDetail::Preview(preview) => preview,
        // Nothing to open: no chevron, no click.
        ThinkingDetail::Pending => {
            return step(
                StepRow::new(("step", ix), "Thinking")
                    .label_selectable(row_selection.step_text("Thinking", Lead::Line))
                    .icon(IconName::Brain),
                None,
            );
        }
        ThinkingDetail::NotShared => {
            return step(
                StepRow::new(("step", ix), "Thinking")
                    .label_selectable(row_selection.step_text("Thinking", Lead::Line))
                    .icon(IconName::Brain)
                    .detail(REASONING_NOT_SHARED)
                    .detail_selectable(row_selection.step_text(REASONING_NOT_SHARED, Lead::Space)),
                None,
            );
        }
    };
    let open = env.open(item);
    let preview_text = SharedString::from(preview);
    let row = StepRow::new(("step", ix), "Thinking")
        .label_selectable(row_selection.step_text("Thinking", Lead::Line))
        .icon(IconName::Brain)
        .detail(preview_text.clone())
        .detail_selectable(row_selection.step_text(preview_text, Lead::Space))
        .open(open)
        .on_click((env.toggle)(item.id, ix, false));
    let body = open.then(|| {
        let selectable = row_selection.run(full.clone(), Flow::Lines, Lead::Line);
        step_body([div()
            .type_xs()
            .text_color(t.fg_secondary)
            .child(SelectableText::new(
                StyledText::new(selectable.text.clone()),
                selectable,
            ))
            .into_any_element()])
    });
    step(row, body)
}

/// A plan the agent proposed (Codex plan mode): a "Proposed plan" row with
/// its title, open by default to the plan as markdown (it is the turn's
/// answer; the plan card above the composer asks whether to implement it).
fn proposed_plan(
    ix: usize,
    item: &Item,
    markdown: &str,
    row_selection: &RowSelection<'_>,
    env: &mut RowEnv<'_>,
) -> AnyElement {
    let open = env.open(item);
    let mut row = StepRow::new(("step", ix), "Proposed plan")
        .label_selectable(row_selection.step_text("Proposed plan", Lead::Line))
        .icon(IconName::ListChecks)
        .open(open)
        .on_click((env.toggle)(item.id, ix, false));
    if let Some(title) = fleet_core::plan::title(markdown) {
        let title = SharedString::from(title.to_owned());
        row = row
            .detail(title.clone())
            .detail_selectable(row_selection.step_text(title, Lead::Space));
    }
    let body = open.then(|| {
        let blocks = {
            let doc = env
                .caches
                .markdown
                .get_or_insert_with_mut(&MarkdownKey::Item(item.id), Document::new);
            doc.update(markdown, false);
            doc.blocks()
        };
        step_body([div()
            .type_s()
            .text_color(env.theme.fg_primary)
            .child(blocks_view(
                blocks.iter(),
                env.ink(),
                hash_of(&item.id),
                false,
                Lead::Para,
                Lead::Para,
                Some(row_selection),
            ))
            .into_any_element()])
    });
    step(row, body)
}

fn plan(
    ix: usize,
    item: &Item,
    entries: &[fleet_core::event::PlanEntry],
    row_selection: &RowSelection<'_>,
    env: &RowEnv<'_>,
) -> AnyElement {
    let t = env.theme;
    let open = env.open(item);
    let (done, total) = plan_progress(entries);
    let detail = format!("{done} of {total} done");
    let row = StepRow::new(("step", ix), "Plan")
        .label_selectable(row_selection.step_text("Plan", Lead::Line))
        .icon(IconName::ListChecks)
        .detail(detail.clone())
        .detail_selectable(row_selection.step_text(detail, Lead::Space))
        .open(open)
        .on_click((env.toggle)(item.id, ix, false));
    let body = open.then(|| {
        step_body(entries.iter().map(|entry| {
            let state = match entry.status {
                PlanStatus::Pending => GlyphState::Queued,
                PlanStatus::InProgress => GlyphState::Running,
                PlanStatus::Completed => GlyphState::Done,
            };
            let text = SharedString::from(entry.text.clone());
            let selectable = row_selection.run(text.clone(), Flow::Lines, Lead::Line);
            div()
                .w_full()
                .flex()
                .flex_row()
                .items_start()
                .gap(px(space::INLINE))
                .type_xs()
                .child(
                    div()
                        .flex_none()
                        .h(px(18.))
                        .flex()
                        .items_center()
                        .child(StatusGlyph::new(state)),
                )
                .child(
                    div()
                        .min_w_0()
                        .text_color(if entry.status == PlanStatus::Completed {
                            t.fg_tertiary
                        } else {
                            t.fg_primary
                        })
                        .child(SelectableText::new(
                            StyledText::new(selectable.text.clone()),
                            selectable,
                        )),
                )
                .into_any_element()
        }))
    });
    step(row, body)
}

const fn tool_icon(kind: ToolKind) -> IconName {
    match kind {
        ToolKind::Read => IconName::FileText,
        ToolKind::Edit => IconName::FilePen,
        ToolKind::Execute => IconName::Terminal,
        ToolKind::Search => IconName::Search,
        ToolKind::Fetch => IconName::Globe,
        ToolKind::Fleet => IconName::Network,
        ToolKind::Other => IconName::Wrench,
    }
}

/// The glyph a tool call shows beside its words, if it needs one. A call that
/// completed shows nothing: the quiet default is "done".
const fn tool_glyph(status: ToolStatus) -> Option<GlyphState> {
    match status {
        ToolStatus::Completed => None,
        ToolStatus::Pending => Some(GlyphState::Queued),
        ToolStatus::AwaitingApproval => Some(GlyphState::NeedsYou),
        ToolStatus::Running => Some(GlyphState::Running),
        ToolStatus::Failed => Some(GlyphState::Failed),
        ToolStatus::Denied => Some(GlyphState::Cancelled),
    }
}

fn tool_call(
    ix: usize,
    item: &Item,
    call: &ToolCall,
    row_selection: &RowSelection<'_>,
    env: &mut RowEnv<'_>,
) -> AnyElement {
    let open = env.open(item);
    let children = env.slot.child_count(item.id);
    let summary = tool_summary_row(item, call, env);
    let mut row = StepRow::new(("step", ix), summary.label.clone())
        .label_selectable(row_selection.step_text(summary.label, Lead::Line))
        .icon(tool_icon(call.kind))
        .detail(summary.detail.clone())
        .detail_selectable(row_selection.step_text(summary.detail, Lead::Space))
        .open(open)
        .on_click((env.toggle)(item.id, ix, children > 0));
    if matches!(
        call.kind,
        ToolKind::Execute | ToolKind::Read | ToolKind::Edit | ToolKind::Search
    ) {
        row = row.mono_detail();
    }
    if let Some(more) = summary.more {
        row = row.trailing(
            div()
                .type_2xs()
                .text_color(env.theme.fg_quaternary)
                .child(more),
        );
    }
    if children > 0 {
        row = row.trailing(
            div()
                .type_2xs()
                .text_color(env.theme.fg_quaternary)
                .child(format!("{children} steps")),
        );
    }
    if let Some(state) = tool_glyph(call.status) {
        row = row.trailing(StatusGlyph::new(state).size(GlyphSize::Row));
    }
    let body = open
        .then(|| tool_body(item, call, row_selection, env))
        .flatten();
    step(row, body)
}

/// The collapsed row's summary of `call`, from the cache.
fn tool_summary_row(item: &Item, call: &ToolCall, env: &mut RowEnv<'_>) -> ToolSummaryRow {
    let key = (item.id, env.slot.rev(item.id));
    env.caches
        .summaries
        .get_or_insert_with(&key, || {
            let words = tool_words(
                &call.name,
                &call.title,
                &call.input,
                call.kind == ToolKind::Execute,
            );
            let mut summary = words.detail;
            // A shell command keeps its exact text; other tools' paths read
            // relative to the worktree (the open row still shows the title).
            if let Some(root) = env.root.filter(|_| call.kind != ToolKind::Execute) {
                summary.text = relative_to(&summary.text, root);
            }
            ToolSummaryRow {
                label: words.label.into(),
                raw_name: words.raw_name.map(Into::into),
                whole: !summary.text.is_empty()
                    && summary.text == call.title
                    && call.title.len() <= WHOLE_TITLE_BYTES,
                more: (summary.more_lines > 0).then(|| {
                    let n = summary.more_lines;
                    format!("+{n} {}", if n == 1 { "line" } else { "lines" }).into()
                }),
                detail: summary.text.into(),
            }
        })
        .clone()
}

fn tool_body(
    item: &Item,
    call: &ToolCall,
    row_selection: &RowSelection<'_>,
    env: &mut RowEnv<'_>,
) -> Option<AnyElement> {
    let live = env
        .slot
        .model()
        .and_then(|m| m.live(item.id))
        .map_or("", |l| l.tool_output.as_str());
    let key = (item.id, env.slot.rev(item.id), live.len());
    let summary = tool_summary_row(item, call, env);
    let whole_title = summary.whole;
    let text = Arc::clone(env.caches.previews.get_or_insert_with(&key, || {
        let input = input_preview(&call.input, CODE_BYTES);
        let full_output = match (&call.output, live.is_empty()) {
            (Some(out), true) => out.clone(),
            (Some(out), false) => format!("{out}{live}"),
            (None, _) => live.to_owned(),
        };
        let (shown, hidden) = clamp_lines(&full_output, CODE_LINES, CODE_BYTES);
        Arc::new(ToolText {
            // The row already says what a lone command or path says, whole.
            input: if whole_title && input == call.title {
                String::new()
            } else {
                input
            },
            output: shown.to_owned(),
            output_note: (hidden > 0).then(|| format!("{hidden} more lines")),
        })
    }));
    let mut parts: Vec<AnyElement> = Vec::new();
    // The row reads an MCP name as words; the exact name stays one click away.
    let named = summary.raw_name.is_some();
    if let Some(raw) = summary.raw_name {
        let selectable = row_selection.run(raw.clone(), Flow::Lines, Lead::Line);
        parts.push(
            div()
                .type_2xs()
                .mono()
                .text_color(env.theme.fg_quaternary)
                .child(SelectableText::new(
                    StyledText::new(selectable.text.clone()),
                    selectable,
                ))
                .into_any_element(),
        );
    }
    if !text.input.is_empty() {
        let input = SharedString::from(text.input.clone());
        let selectable = row_selection.run(input.clone(), Flow::Lines, Lead::Line);
        parts.push(
            CodeBlock::new(input)
                .selectable(selectable)
                .into_any_element(),
        );
    }
    if !text.output.is_empty() {
        let output = SharedString::from(text.output.clone());
        let selectable = row_selection.run(output.clone(), Flow::Lines, Lead::Line);
        let mut out = CodeBlock::new(output).quiet().selectable(selectable);
        let mut note = text.output_note.clone();
        if let Some(blob) = &call.output_blob {
            let truncated = format!("Output truncated. Full output: {blob}");
            note = Some(note.map_or(truncated.clone(), |n| format!("{n}. {truncated}")));
        }
        if let Some(note) = note {
            out = out.note(note);
        }
        parts.push(out.into_any_element());
    }
    if parts.len() == usize::from(named) && env.slot.child_count(item.id) == 0 {
        let hint = match call.status {
            ToolStatus::Pending | ToolStatus::Running => "Waiting for output.",
            ToolStatus::AwaitingApproval => "Waiting for your approval.",
            ToolStatus::Denied => "Denied.",
            ToolStatus::Completed | ToolStatus::Failed => "No output.",
        };
        let selectable = row_selection.run(hint.into(), Flow::Lines, Lead::Line);
        parts.push(
            div()
                .type_xs()
                .text_color(env.theme.fg_tertiary)
                .child(SelectableText::new(
                    StyledText::new(selectable.text.clone()),
                    selectable,
                ))
                .into_any_element(),
        );
    }
    (!parts.is_empty()).then(|| step_body(parts))
}

/// The row a turn that did not complete leaves in the transcript: an
/// [`InlineNote`] (something failed *here*), so it reads at the place the turn
/// stopped and stays there when a later turn clears the banner.
fn turn_end(outcome: &TurnOutcome, row_selection: &RowSelection<'_>) -> AnyElement {
    let (tone, text) = match outcome {
        TurnOutcome::Failed { message, retryable } => (
            NoteTone::Destructive,
            if *retryable {
                format!("Turn failed (retryable): {message}")
            } else {
                format!("Turn failed: {message}")
            },
        ),
        TurnOutcome::Interrupted => (NoteTone::Info, "Turn interrupted".to_owned()),
        // Without the advice of the banner: an old row does not say what to do now.
        TurnOutcome::LimitReached { limit } => (NoteTone::Warning, limit_words(limit)[0].clone()),
        TurnOutcome::Completed => (NoteTone::Info, "Turn completed".to_owned()),
    };
    note_row(tone, text, row_selection)
}

/// An error or warning notice the session raised, kept in the transcript.
fn notice_row(notice: &EventNotice, row_selection: &RowSelection<'_>) -> AnyElement {
    let tone = match notice.severity {
        Severity::Error => NoteTone::Destructive,
        Severity::Warning => NoteTone::Warning,
        Severity::Debug | Severity::Info => NoteTone::Info,
    };
    note_row(tone, notice.message.clone(), row_selection)
}

fn note_row(tone: NoteTone, text: String, row_selection: &RowSelection<'_>) -> AnyElement {
    let selectable = row_selection.run(text.clone().into(), Flow::Lines, Lead::Para);
    div()
        .w_full()
        .px(px(space::ITEM))
        .child(InlineNote::new(tone, text).mono().selectable(selectable))
        .into_any_element()
}

/// A severity's notice intent.
#[must_use]
pub(super) const fn notice_intent(severity: Severity) -> crate::ui::NoticeIntent {
    match severity {
        Severity::Debug | Severity::Info => crate::ui::NoticeIntent::Neutral,
        Severity::Warning => crate::ui::NoticeIntent::Attention,
        Severity::Error => crate::ui::NoticeIntent::Destructive,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect_row(item: Item, opened: bool) -> (usize, Vec<Collected>) {
        use crate::theme::ThemeMode;
        use crate::transcript::sample;
        let id = item.id;
        let slot = SessionSlot::with_model(sample::model(vec![item], None));
        let mut toggled = HashSet::new();
        if opened {
            toggled.insert(id);
        }
        let expanded = HashSet::new();
        let mut caches = Caches::new();
        let list = ListState::new(0, gpui::ListAlignment::Top, px(0.));
        let hits = Hits::default();
        let theme = Theme::resolve(ThemeMode::Dark, gpui::WindowAppearance::Dark);
        let collected = RefCell::new(Vec::new());
        let toggle = |_: ItemId, _: usize, _: bool| -> Handler { Box::new(|_, _, _| {}) };
        let expand = |_: ItemId, _: usize| -> Handler { Box::new(|_, _, _| {}) };
        let section = |_: ItemId| -> Handler { Box::new(|_, _, _| {}) };
        let mut env = RowEnv {
            theme,
            hairline: px(1.),
            slot: &slot,
            list: &list,
            root: None,
            harnesses: (&HarnessCatalog::default(), 0),
            fleet: &crate::model::Model::default(),
            toggled: &toggled,
            expanded: &expanded,
            caches: &mut caches,
            toggle: &toggle,
            expand: &expand,
            section: &section,
            hits: &hits,
            selection: None,
            collect: Some(&collected),
        };
        let _row = render_row(0, &mut env);
        let model_ix = slot
            .model_index(0)
            .expect("the sample row has a model index");
        (model_ix, collected.into_inner())
    }

    fn copy_all(model_ix: usize, runs: &[Collected]) -> String {
        use crate::transcript::selection::{Placed, Spot, copy_text};

        let first = runs.first().expect("the test row has visible text");
        let last = runs.last().expect("the test row has visible text");
        let ends = Ends {
            start: Placed {
                ix: model_ix,
                spot: Spot {
                    key: first.key,
                    offset: 0,
                },
            },
            end: Placed {
                ix: model_ix,
                spot: Spot {
                    key: last.key,
                    offset: last.text.len(),
                },
            },
            frozen: None,
        };
        copy_text(&ends, &[(model_ix, runs.to_vec())])
    }

    #[test]
    fn what_fleet_put_in_front_of_a_message_is_not_in_its_bubble() {
        let report = "[delegate update]\ndelegate a finished: completed\n\n";
        let mail = "[message from agent session ses_1]\nrebase now\n\n";
        let typed = "[delegate update]\nmy own words";
        let typed_mail = "[message from agent session ses_2]\nmy own words";
        let long = format!("{mail}{}", "line\n".repeat(40));
        let cases: [(&[&str], usize); 11] = [
            (&[long.as_str(), "what now?"], 1),
            (&[report, "what now?"], 1),
            (&[mail, "what now?"], 1),
            (&[report, mail, "what now?"], 2),
            (&[report], 0),
            (&["what now?"], 0),
            (&[typed], 0),
            (&[report, typed], 1),
            (&[typed_mail], 0),
            (&[report, typed_mail], 1),
            (&["a plain first block", "what now?"], 0),
        ];
        // Each case again with a file: a file is no text of the person.
        for ((blocks, held), file) in cases.into_iter().flat_map(|c| [(c, false), (c, true)]) {
            let mut item = crate::transcript::sample::user_blocks(blocks);
            if let (true, ItemBody::Message { content, .. }) = (file, &mut item.body) {
                let meta = fleet_core::attachment::Attachment {
                    name: "a.txt".into(),
                    kind: AttachmentKind::File,
                    mime: "text/plain".into(),
                    size: 1,
                };
                content.push(ContentBlock::attached("/files/a.txt", meta));
            }
            let (ix, runs) = collect_row(item, false);
            let (note, bubble) = runs.split_at(held.min(1));
            for run in note {
                let text = blocks[..held].concat();
                let shown: Vec<_> = text.trim_end().lines().take(USER_LINES).collect();
                assert_eq!(run.text, shown.join("\n"));
                assert!(run.source.is_none(), "a note, not the bubble: {blocks:?}");
            }
            assert!(bubble.iter().all(|run| run.source.is_some()), "{blocks:?}");
            let own = blocks[held..].join("\n\n");
            assert_eq!(copy_all(ix, bubble).trim_end(), own.trim_end());
        }
    }

    #[test]
    fn show_more_says_where_the_hidden_lines_are() {
        assert_eq!(more_words(0, 16), "Show 16 more lines");
        assert_eq!(more_words(0, 1), "Show 1 more line");
        assert_eq!(more_words(1, 1), "Show 1 more line above");
        assert_eq!(more_words(1, 17), "Show 1 more line above and 16 here");
        assert_eq!(more_words(80, 80), "Show 80 more lines above");
        assert_eq!(more_words(80, 96), "Show 80 more lines above and 16 here");
    }

    #[test]
    fn a_thinking_row_with_text_previews_its_first_line() {
        assert_eq!(
            thinking_detail("\nI'm counting multiples.\nThen 79.", false),
            ThinkingDetail::Preview("I'm counting multiples.".into())
        );
        // While streaming (stored "" plus live text) it is the same.
        assert_eq!(
            thinking_detail("I'm counting", true),
            ThinkingDetail::Preview("I'm counting".into())
        );
        assert_eq!(
            thinking_detail("**Calculating the overlap**", false),
            ThinkingDetail::Preview("Calculating the overlap".into())
        );
    }

    #[test]
    fn a_thinking_row_without_text_says_so_once_something_follows() {
        assert_eq!(thinking_detail("", true), ThinkingDetail::Pending);
        assert_eq!(thinking_detail(" \n\n", true), ThinkingDetail::Pending);
        assert_eq!(thinking_detail("", false), ThinkingDetail::NotShared);
    }

    #[test]
    fn a_run_of_textless_thinking_rows_draws_its_first_only() {
        use crate::transcript::sample;
        let model = sample::model(sample::thinking(), None);
        let folded: Vec<usize> = (0..model.len())
            .filter(|&ix| folds_into_previous(&model, ix))
            .collect();
        // [5] follows the summary at [4]; [8] follows [7]; [11] follows a
        // user message.
        assert_eq!(folded, [8]);
        let first = model.get(0).unwrap();
        assert!(!is_textless_reasoning(first, &model), "a user message");
        assert!(is_textless_reasoning(model.get(11).unwrap(), &model));
    }

    #[test]
    fn assistant_markdown_copy_uses_paragraph_list_code_and_table_leads() {
        use crate::transcript::sample;

        let item = sample::assistant(
            "First paragraph.\n\n- bullet one\n- bullet two\n\n7. numbered one\n8. numbered two\n\n# Heading\n\n```text\ncode one\ncode two\n```\n\n| head a | head b |\n| ------ | ------ |\n| cell a | cell b |",
        );
        let (model_ix, runs) = collect_row(item, false);

        assert_eq!(
            copy_all(model_ix, &runs),
            "First paragraph.\n- bullet one\n- bullet two\n7. numbered one\n8. numbered two\n\nHeading\n\ncode one\ncode two\n\nhead a\thead b\ncell a\tcell b"
        );
    }

    #[test]
    fn a_table_copies_line_breaks_in_cells_as_spaces_and_keeps_an_empty_last_cell() {
        use crate::transcript::sample;

        let item = sample::assistant("| a | b |\n| - | - |\n| one<br>two |  |");
        let (model_ix, runs) = collect_row(item, false);

        assert_eq!(copy_all(model_ix, &runs), "a\tb\none two\t");
    }

    #[test]
    fn open_tool_copy_uses_label_detail_and_output_lines() {
        use crate::transcript::sample;

        let item = sample::tool(
            ToolKind::Execute,
            "Bash",
            "echo hello",
            ToolStatus::Completed,
            Some("hello\n"),
        );
        let (model_ix, runs) = collect_row(item, true);

        assert_eq!(copy_all(model_ix, &runs), "Bash echo hello\nhello\n");
    }
}
