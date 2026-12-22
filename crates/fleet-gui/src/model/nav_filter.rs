//! The sidebar's search and filter, and the sticky parent rows.
//!
//! The filter is one more step of [`Model::flatten`]: while a query or a
//! filter is on, the tree is walked with every container open, then only the
//! rows that match and their ancestors are kept (the ancestors are open,
//! siblings that do not match are dropped). It runs when the query or a
//! filter changes and, while filtering, once per applied event batch; never
//! per frame.
//!
//! The sticky stack is computed at paint from the scroll offset and a parent
//! index per row, so it costs O(depth) per frame and keeps no state.

use std::ops::Range;

use compact_str::CompactString;
use fleet_core::model::HarnessRef;
use fleet_core::{ProjectId, WorktreeGroupId};
use smallvec::SmallVec;

use super::{IdMap, IdSet, Model, NodeKey, Row, SessionRow, StateKind};

/// A row with no parent in [`row_parents`].
pub const NO_PARENT: u32 = u32::MAX;

/// The states the Status filter offers, in menu order. `Starting` counts as
/// `Running`. `AwaitingApproval` keys the broader Needs you choice.
pub const STATUS_FILTERS: [StateKind; 6] = [
    StateKind::Running,
    StateKind::Idle,
    StateKind::Parked,
    StateKind::AwaitingApproval,
    StateKind::Failed,
    StateKind::Stopped,
];

fn lifecycle_status(row: &SessionRow) -> Option<StateKind> {
    match row.kind() {
        StateKind::Starting => Some(StateKind::Running),
        StateKind::AwaitingApproval => None,
        kind => Some(kind),
    }
}

/// What the sidebar is narrowed to. Every list is "any of"; an empty list
/// does not filter.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NavFilter {
    /// The search text as typed.
    pub query: String,
    /// Projects.
    pub projects: Vec<ProjectId>,
    /// Session states (see [`STATUS_FILTERS`]).
    pub states: Vec<StateKind>,
    /// Harnesses.
    pub harnesses: Vec<HarnessRef>,
    /// Model ids.
    pub models: Vec<CompactString>,
    /// Whether the session's worktree has a pull request.
    pub pull_request: Vec<bool>,
    /// Worktree groups; `None` is "in no group".
    pub groups: Vec<Option<WorktreeGroupId>>,
}

/// The filter's values as sets, built once per filter pass or menu render,
/// so a large multi-select costs O(1) per check.
#[derive(Debug, Default)]
pub struct NavSets<'a> {
    /// Projects.
    pub projects: IdSet<ProjectId>,
    /// Session states.
    pub states: IdSet<StateKind>,
    /// Harnesses.
    pub harnesses: IdSet<&'a HarnessRef>,
    /// Model ids.
    pub models: IdSet<&'a str>,
    /// With or without a pull request.
    pub pull_request: IdSet<bool>,
    /// Worktree groups (`None`: in no group).
    pub groups: IdSet<Option<WorktreeGroupId>>,
}

impl NavFilter {
    pub(super) fn includes_needs_you(&self) -> bool {
        self.states.contains(&StateKind::AwaitingApproval)
    }

    /// The values as sets (see [`NavSets`]).
    #[must_use]
    pub fn sets(&self) -> NavSets<'_> {
        NavSets {
            projects: self.projects.iter().copied().collect(),
            states: self.states.iter().copied().collect(),
            harnesses: self.harnesses.iter().collect(),
            models: self.models.iter().map(CompactString::as_str).collect(),
            pull_request: self.pull_request.iter().copied().collect(),
            groups: self.groups.iter().copied().collect(),
        }
    }

    /// How many filters (not the query) are on.
    #[must_use]
    pub fn active_count(&self) -> usize {
        [
            self.projects.is_empty(),
            self.states.is_empty(),
            self.harnesses.is_empty(),
            self.models.is_empty(),
            self.pull_request.is_empty(),
            self.groups.is_empty(),
        ]
        .iter()
        .filter(|empty| !**empty)
        .count()
    }

    /// Whether the query or any filter narrows the sidebar.
    #[must_use]
    pub fn is_active(&self) -> bool {
        !self.query.trim().is_empty() || self.active_count() > 0
    }

    /// Adds `value` to `list`, or removes it when it is there.
    pub fn toggle<T: PartialEq>(list: &mut Vec<T>, value: T) {
        if let Some(at) = list.iter().position(|v| *v == value) {
            list.remove(at);
        } else {
            list.push(value);
        }
    }

    /// Turns every filter off; the query stays.
    pub fn clear_filters(&mut self) {
        *self = Self {
            query: std::mem::take(&mut self.query),
            ..Self::default()
        };
    }
}

/// The filter's derived state, rebuilt by [`Model::flatten`].
#[derive(Debug, Default)]
pub(super) struct NavState {
    pub(super) closed_other_attention: std::collections::BTreeSet<fleet_core::SessionId>,
    pub(super) filter: NavFilter,
    /// Set during a filtered flatten: every container counts as open.
    pub(super) walk_all: bool,
    /// Kept rows that have kept rows under them.
    has_kids: IdSet<NodeKey>,
    /// Kept containers the person closed while filtering.
    pub(super) closed: IdSet<NodeKey>,
    /// Matched byte ranges of a row's label.
    hits: IdMap<NodeKey, Vec<Range<usize>>>,
    /// Sessions that match, and sessions listed, at the last flatten.
    counts: (usize, usize),
    /// The parent row of each row ([`NO_PARENT`] at the top).
    parents: Vec<u32>,
    /// Bumped by every change of the query or the filters.
    pub(super) epoch: u64,
    /// Whether the last flatten was filtered.
    pub(super) last_filtered: bool,
    /// A selection kept, with no row, after the filter cleared.
    pub(super) hold: Option<NodeKey>,
    /// The pinned copy that was selected when filtering began.
    pub(super) pinned_from: Option<super::PinnedKey>,
}

impl NavState {
    pub(super) fn track_closed_other(&mut self, row: &SessionRow) {
        if row.hidden && row.project.is_none() && row.needs_you() {
            self.closed_other_attention.insert(row.id);
        } else {
            self.closed_other_attention.remove(&row.id);
        }
    }
}

/// The query as matched: lowercase, without whitespace.
fn fold_query(query: &str) -> SmallVec<[char; 16]> {
    query
        .chars()
        .filter(|c| !c.is_whitespace())
        .map(fold)
        .collect()
}

fn fold(c: char) -> char {
    c.to_lowercase().next().unwrap_or(c)
}

/// The byte ranges of `text` that match `query` as an ordered subsequence,
/// ignoring case and whitespace in the query. Of all matches the one with
/// the shortest span wins. `None` when it does not match or the query is
/// empty.
#[must_use]
pub fn fuzzy_ranges(text: &str, query: &str) -> Option<Vec<Range<usize>>> {
    let q = fold_query(query);
    let t: SmallVec<[(usize, char, usize); 64]> = text
        .char_indices()
        .map(|(at, c)| (at, fold(c), c.len_utf8()))
        .collect();
    let first = q.first()?;
    let mut best: Option<(usize, usize)> = None;
    let mut from = 0;
    // Each pass finds the next end of a match going forward, then the
    // latest start for that end going back: the shortest window ending
    // there. The next pass starts after that start.
    while let Some(skip) = t[from..].iter().position(|&(_, c, _)| c == *first) {
        let mut k = 0;
        let mut end = None;
        for (i, &(_, c, _)) in t.iter().enumerate().skip(from + skip) {
            if c == q[k] {
                k += 1;
                if k == q.len() {
                    end = Some(i);
                    break;
                }
            }
        }
        let Some(end) = end else { break };
        let mut k = q.len();
        let mut start = end;
        for (i, &(_, c, _)) in t[..=end].iter().enumerate().rev() {
            if c == q[k - 1] {
                k -= 1;
                if k == 0 {
                    start = i;
                    break;
                }
            }
        }
        if best.is_none_or(|(s, e)| end - start < e - s) {
            best = Some((start, end));
        }
        from = start + 1;
    }
    let (start, end) = best?;
    // The matched characters of the best window, merged into ranges.
    let mut picked: SmallVec<[(usize, usize); 16]> = SmallVec::new();
    let mut k = q.len();
    for &(at, c, len) in t[start..=end].iter().rev() {
        if k > 0 && c == q[k - 1] {
            k -= 1;
            picked.push((at, len));
        }
    }
    let mut ranges: Vec<Range<usize>> = Vec::with_capacity(picked.len());
    for &(at, len) in picked.iter().rev() {
        match ranges.last_mut() {
            Some(r) if r.end == at => r.end = at + len,
            _ => ranges.push(at..at + len),
        }
    }
    Some(ranges)
}

/// Which rows to keep: every row `is_match` accepts and all of its
/// ancestors (rows are a pre-order list with depths). O(rows).
#[must_use]
pub fn keep_matches(rows: &[Row], mut is_match: impl FnMut(usize) -> bool) -> Vec<bool> {
    let mut keep = vec![false; rows.len()];
    let mut stack: SmallVec<[usize; 16]> = SmallVec::new();
    for (i, row) in rows.iter().enumerate() {
        while stack.last().is_some_and(|&a| rows[a].depth >= row.depth) {
            stack.pop();
        }
        if is_match(i) {
            keep[i] = true;
            // A kept ancestor already has its own ancestors kept.
            for &a in stack.iter().rev() {
                if keep[a] {
                    break;
                }
                keep[a] = true;
            }
        }
        stack.push(i);
    }
    keep
}

/// The parent row of each row into `out` ([`NO_PARENT`] for a top-level row
/// or a gap in the depths). O(rows).
pub fn row_parents(rows: &[Row], out: &mut Vec<u32>) {
    out.clear();
    let mut last: SmallVec<[u32; 16]> = SmallVec::new();
    for (i, row) in rows.iter().enumerate() {
        let depth = usize::from(row.depth);
        last.truncate(depth);
        out.push(match depth {
            0 => NO_PARENT,
            d => last.get(d - 1).copied().unwrap_or(NO_PARENT),
        });
        last.resize(depth, NO_PARENT);
        last.push(u32::try_from(i).unwrap_or(NO_PARENT));
    }
}

/// One pinned row of the sticky stack.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Pinned {
    /// The row.
    pub ix: usize,
    /// Its top, from the top of the list's viewport (can be above 0 while
    /// the next sibling pushes it up).
    pub top: f32,
}

/// The ancestors that stay pinned at the top of a list scrolled by `scroll`
/// pixels: for each slot from the top (at most `cap`), the ancestor at that
/// level of the row under the slot, when its own row has scrolled under the
/// slot. The row after an ancestor's subtree pushes it up. O(cap * depth).
#[must_use]
pub fn sticky_stack(
    rows: &[Row],
    parents: &[u32],
    scroll: f32,
    row_height: f32,
    cap: usize,
) -> SmallVec<[Pinned; 4]> {
    let mut out: SmallVec<[Pinned; 4]> = SmallVec::new();
    if scroll <= 0.0 || row_height <= 0.0 {
        return out;
    }
    let mut chain: SmallVec<[usize; 16]> = SmallVec::new();
    let mut level_top = 0.0_f32;
    for level in 0..cap {
        let slot = scroll + level_top;
        let probe = index_at(slot, row_height);
        if probe >= rows.len() {
            break;
        }
        chain.clear();
        let mut at = probe;
        loop {
            chain.push(at);
            let Some(parent) = parents
                .get(at)
                .filter(|&&p| p != NO_PARENT)
                .and_then(|&p| usize::try_from(p).ok())
            else {
                break;
            };
            at = parent;
        }
        chain.reverse();
        let Some(&c) = chain.get(level) else { break };
        let opens = rows.get(c + 1).is_some_and(|r| r.depth > rows[c].depth);
        if top_of(c, row_height) >= slot || !opens {
            break;
        }
        // Only the row right under the probe can reach this slot.
        let mut top = level_top;
        if rows
            .get(probe + 1)
            .is_some_and(|r| r.depth <= rows[c].depth)
        {
            top = top.min(top_of(probe + 1, row_height) - scroll - row_height);
        }
        if let Some(above) = out.last() {
            top = top.min(above.top + row_height);
        }
        out.push(Pinned { ix: c, top });
        level_top += row_height;
    }
    out
}

/// How many rows may pin over a list `height` pixels tall: one row always
/// stays free to navigate, and never more than `max`.
#[must_use]
pub fn sticky_cap(height: f32, row_height: f32, max: usize) -> usize {
    if row_height <= 0.0 {
        return 0;
    }
    index_at(height.max(0.0), row_height)
        .saturating_sub(1)
        .min(max)
}

fn index_at(y: f32, row_height: f32) -> usize {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "y is positive and sidebar row counts are small"
    )]
    {
        (y / row_height).floor() as usize
    }
}

fn top_of(ix: usize, row_height: f32) -> f32 {
    #[expect(
        clippy::cast_precision_loss,
        reason = "sidebar row indices are far below f32's exact-integer limit"
    )]
    {
        ix as f32 * row_height
    }
}

/// The values each filter offers, with how many listed sessions have each.
#[derive(Debug, Clone, Default)]
pub struct NavOptions {
    /// Projects, in sidebar order.
    pub projects: Vec<(ProjectId, CompactString, usize)>,
    /// [`STATUS_FILTERS`].
    pub states: Vec<(StateKind, usize)>,
    /// Needs you outside projects, shown separately from the project sum.
    pub other_attention: usize,
    /// Harnesses that run a session.
    pub harnesses: Vec<(HarnessRef, usize)>,
    /// Model ids in use, sorted.
    pub models: Vec<(CompactString, usize)>,
    /// With a pull request, then without.
    pub pull_request: [(bool, usize); 2],
    /// Groups in sidebar order, then `None` (in no group).
    pub groups: Vec<(Option<WorktreeGroupId>, usize)>,
}

/// Adds one to the entry for `value`, adding the entry when `grow`.
fn tally<T: PartialEq>(list: &mut Vec<(T, usize)>, value: T, grow: bool) {
    match list.iter_mut().find(|(v, _)| *v == value) {
        Some((_, n)) => *n += 1,
        None if grow => list.push((value, 1)),
        None => {}
    }
}

impl Model {
    /// The filter menu's values and counts. O(sessions): call it when the
    /// menu opens or changes, not per frame.
    #[must_use]
    pub fn nav_options(&self) -> NavOptions {
        let mut o = NavOptions {
            projects: self
                .project_order
                .iter()
                .filter_map(|&(_, p)| self.projects.get(&p).map(|x| (p, x.name.clone(), 0)))
                .collect(),
            states: STATUS_FILTERS.iter().map(|&k| (k, 0)).collect(),
            pull_request: [(true, 0), (false, 0)],
            other_attention: self.nav.closed_other_attention.len(),
            ..NavOptions::default()
        };
        for &(_, p) in &self.project_order {
            o.groups
                .extend(self.project_groups(p).map(|g| (Some(g.id), 0)));
        }
        o.groups.push((None, 0));
        // One pass over the sessions, counted by id; the lists keep sidebar
        // order. Harnesses and models are few, so a short list scan is fine.
        let mut by_project: IdMap<ProjectId, usize> = IdMap::default();
        let mut by_group: IdMap<Option<WorktreeGroupId>, usize> = IdMap::default();
        for s in self.sessions.values().filter(|s| !s.hidden) {
            if let Some(p) = s.project {
                *by_project.entry(p).or_default() += 1;
            }
            if let Some(kind) = lifecycle_status(s) {
                tally(&mut o.states, kind, false);
            }
            if s.project.is_none() && s.needs_you() {
                o.other_attention += 1;
            }
            tally(&mut o.harnesses, s.harness.clone(), true);
            if let Some(m) = &s.model {
                tally(&mut o.models, m.clone(), true);
            }
            let worktree = s.worktree.and_then(|w| self.worktrees.get(&w));
            let pr = usize::from(worktree.is_none_or(|w| w.pr_mark.is_none()));
            o.pull_request[pr].1 += 1;
            *by_group
                .entry(s.worktree.and_then(|w| self.group_of(w)))
                .or_default() += 1;
        }
        let mut attention = 0;
        for (p, _, n) in &mut o.projects {
            *n = by_project.get(p).copied().unwrap_or(0);
            attention += self.project_counts(*p).attention as usize;
        }
        for (kind, count) in &mut o.states {
            if *kind == StateKind::AwaitingApproval {
                *count = attention;
            }
        }
        for (g, n) in &mut o.groups {
            *n = by_group.get(g).copied().unwrap_or(0);
        }
        o.models.sort();
        o
    }

    /// What the sidebar is narrowed to.
    #[must_use]
    pub const fn nav_filter(&self) -> &NavFilter {
        &self.nav.filter
    }

    /// Whether a query or a filter narrows the rows.
    #[must_use]
    pub fn filtering(&self) -> bool {
        self.nav.filter.is_active()
    }

    /// Changes the query or the filters and rebuilds the rows once. The
    /// results the person closed start open again.
    pub fn update_nav_filter(&mut self, f: impl FnOnce(&mut NavFilter)) {
        let before = self.nav.filter.clone();
        f(&mut self.nav.filter);
        if self.nav.filter == before {
            return;
        }
        self.nav.closed.clear();
        self.nav.epoch += 1;
        self.bump_structure();
        self.flush();
    }

    /// Bumped by every change of the query or the filters.
    #[must_use]
    pub const fn nav_epoch(&self) -> u64 {
        self.nav.epoch
    }

    /// The matched byte ranges of a row's label, while a query is on.
    #[must_use]
    pub fn nav_hits(&self, key: NodeKey) -> Option<&[Range<usize>]> {
        self.nav.hits.get(&key).map(Vec::as_slice)
    }

    /// Sessions that match and sessions listed, while filtering.
    #[must_use]
    pub fn nav_counts(&self) -> Option<(usize, usize)> {
        self.filtering().then_some(self.nav.counts)
    }

    /// While filtering: whether a kept row has kept rows under it (its
    /// chevron).
    #[must_use]
    pub fn nav_has_kids(&self, key: NodeKey) -> bool {
        self.nav.has_kids.contains(&key)
    }

    /// The parent row of each row ([`NO_PARENT`] at the top).
    #[must_use]
    pub fn row_parents(&self) -> &[u32] {
        &self.nav.parents
    }

    /// `is_expanded` while filtering: open unless the person closed it.
    pub(super) fn nav_expanded(&self, key: NodeKey) -> bool {
        self.nav.walk_all || (self.nav.has_kids.contains(&key) && !self.nav.closed.contains(&key))
    }

    /// `set_expanded` while filtering: only the results' own state changes.
    pub(super) fn nav_set_expanded(&mut self, key: NodeKey, expanded: bool) {
        if expanded {
            self.nav.closed.remove(&key);
        } else {
            self.nav.closed.insert(key);
        }
    }

    /// Whether session `s` passes every filter (not the query).
    fn passes(&self, s: &SessionRow, f: &NavSets<'_>) -> bool {
        let worktree = s.worktree.and_then(|w| self.worktrees.get(&w));
        (f.projects.is_empty() || s.project.is_some_and(|p| f.projects.contains(&p)))
            && (f.states.is_empty()
                || lifecycle_status(s).is_some_and(|kind| f.states.contains(&kind))
                || (s.needs_you() && f.states.contains(&StateKind::AwaitingApproval)))
            && (f.harnesses.is_empty() || f.harnesses.contains(&s.harness))
            && (f.models.is_empty()
                || s.model
                    .as_ref()
                    .is_some_and(|m| f.models.contains(m.as_str())))
            && (f.pull_request.is_empty()
                || f.pull_request
                    .contains(&worktree.is_some_and(|w| w.pr_mark.is_some())))
            && (f.groups.is_empty()
                || f.groups
                    .contains(&s.worktree.and_then(|w| self.group_of(w))))
    }

    /// The label a container row is searched by.
    fn nav_label(&self, key: NodeKey) -> Option<&str> {
        match key {
            NodeKey::Project(p) => self.projects.get(&p).map(|p| p.name.as_str()),
            NodeKey::Worktree(w) => self.worktrees.get(&w).map(super::WorktreeNode::title),
            NodeKey::Group(g) => self.group(g).map(|g| g.label.as_str()),
            NodeKey::Directory(d) => self.directory_label(d).map(|l| -> &str { l }),
            _ => None,
        }
    }

    /// Keeps the rows of a full walk that match, and their ancestors, and
    /// records what the sidebar draws from them. Returns the rows and the
    /// selection's index.
    pub(super) fn filter_rows(&mut self, rows: &[Row]) -> (Vec<Row>, Option<usize>) {
        let query = self.nav.filter.query.trim().to_owned();
        // A container is found by its name only while no filter is on: a
        // filter is about sessions.
        let names = self.nav.filter.active_count() == 0 && !query.is_empty();
        let sets = self.nav.filter.sets();
        let mut hits = std::mem::take(&mut self.nav.hits);
        hits.clear();
        let (mut matched, mut listed) = (0, 0);
        let is_match: Vec<bool> = rows
            .iter()
            .map(|row| {
                let found = match row.key {
                    NodeKey::Session(id) => {
                        listed += 1;
                        let Some(s) = self.sessions.get(&id).filter(|s| self.passes(s, &sets))
                        else {
                            return false;
                        };
                        if query.is_empty() {
                            true
                        } else if let Some(r) = fuzzy_ranges(&s.title, &query) {
                            hits.insert(row.key, r);
                            true
                        } else {
                            false
                        }
                    }
                    key if names => match self.nav_label(key).and_then(|l| fuzzy_ranges(l, &query))
                    {
                        Some(r) => {
                            hits.insert(key, r);
                            true
                        }
                        None => false,
                    },
                    _ => false,
                };
                matched += usize::from(found && matches!(row.key, NodeKey::Session(_)));
                found
            })
            .collect();
        drop(sets);
        self.nav.hits = hits;
        self.nav.counts = (matched, listed);
        let keep = keep_matches(rows, |i| is_match[i]);
        let kept: Vec<Row> = rows
            .iter()
            .zip(&keep)
            .filter_map(|(row, &k)| k.then_some(*row))
            .collect();
        self.nav.has_kids.clear();
        for pair in kept.windows(2) {
            if pair[1].depth > pair[0].depth {
                self.nav.has_kids.insert(pair[0].key);
            }
        }
        // Drop what is under a result the person closed.
        let mut out = Vec::with_capacity(kept.len());
        let mut below: Option<u8> = None;
        for row in kept {
            if below.is_some_and(|d| row.depth > d) {
                continue;
            }
            below = self.nav.closed.contains(&row.key).then_some(row.depth);
            out.push(row);
        }
        let found = self
            .selection
            .and_then(|key| out.iter().position(|r| r.key == key));
        (out, found)
    }

    /// An applied event while filtering: what it changed (a title, a state,
    /// a pull request, a session in a branch the results hide) can change
    /// the results, so the rows are rebuilt at the next flush (once per
    /// batch).
    pub(super) fn nav_touched(&mut self) {
        if self.filtering() {
            self.rows_dirty = true;
        }
    }

    /// Drops what the last filtered flatten derived (no filter now).
    pub(super) fn clear_nav_results(&mut self) {
        self.nav.hits.clear();
        self.nav.has_kids.clear();
        self.nav.counts = (0, 0);
    }

    /// Rebuilds the parent index after the rows changed.
    pub(super) fn index_parents(&mut self) {
        let mut parents = std::mem::take(&mut self.nav.parents);
        row_parents(&self.rows, &mut parents);
        self.nav.parents = parents;
    }
}
