//! The "Import from Canopy" flow's state: which data root the user picked, the
//! plan read from it, what they ticked, and how far the import has got. Pure
//! Rust: no GPUI, so the whole state machine is unit-tested.
//!
//! ```text
//!            begin_detect                  detected(Ok)
//!   Idle ───────────────▶ Detecting ───────────────────▶ Installs
//!                             │ detected(Err)               │ begin_scan
//!                             ▼                             ▼
//!                         Failed(Detect) ◀── scanned(Err) ─ Scanning
//!                                                           │ scanned(Ok)
//!                                       back                ▼
//!                  Installs ◀────────────────────────────  Choose
//!                                                           │ begin_apply
//!                                                           ▼
//!                                       Results ◀──────── Importing
//!                                          │ retry_failed ───▲
//! ```
//!
//! A lookup in a folder the user named that fails does not replace the list of
//! what was found: the flow stays at `Installs` with the reason inline
//! ([`ImportFlow::lookup_error`]) and forgets the bad folder.
//!
//! Closing the dialog ([`ImportFlow::dismiss`]) leaves a running import and
//! its results alone; only Done ([`ImportFlow::close`]) clears them, so what
//! failed, and what still needs setup, is there when the dialog is reopened.
//!
//! Every request carries a *generation*; an answer for an older one (the user
//! went back, scanned something else, pressed Retry twice) is dropped, so a
//! slow scan can never overwrite a newer screen.
//!
//! Selection is explicit and survives a rescan: `choices` remembers what the
//! user did to an id, and everything else follows the plan's pre-select hint.
//! A row that cannot be imported (already in fleet, in conflict, unavailable)
//! is never selected, whatever was chosen before.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use fleet_core::import::{
    ImportCounts, ImportFact, ImportInstall, ImportItem, ImportItemId, ImportItemKind,
    ImportItemResult, ImportNote, ImportOptions, ImportOutcome, ImportPlan, ImportReport,
    ImportSourceKind, ImportWorktrees, NoteLevel,
};

/// A part of the checklist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Section {
    /// Code projects.
    Projects,
    /// Marketplaces and the plugins selected from them.
    Plugins,
    /// Standalone skills.
    Skills,
    /// MCP server configurations.
    McpServers,
    /// Kinds newer than this build; shown, never selectable.
    Other,
}

impl Section {
    /// Every section, in display order.
    pub const ALL: [Self; 5] = [
        Self::Projects,
        Self::Plugins,
        Self::Skills,
        Self::McpServers,
        Self::Other,
    ];

    /// The section an item of `kind` is listed in.
    #[must_use]
    pub const fn of(kind: ImportItemKind) -> Self {
        match kind {
            ImportItemKind::Project => Self::Projects,
            ImportItemKind::Marketplace | ImportItemKind::Plugin => Self::Plugins,
            ImportItemKind::Skill => Self::Skills,
            ImportItemKind::McpServer | ImportItemKind::McpMigration => Self::McpServers,
            ImportItemKind::Other => Self::Other,
        }
    }

    /// The heading.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Projects => "Projects",
            Self::Plugins => "Plugins",
            Self::Skills => "Skills",
            Self::McpServers => "MCP servers",
            Self::Other => "Other",
        }
    }

    const fn ix(self) -> usize {
        self as usize
    }
}

/// How many of a section's items there are and how many are ticked.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SectionStats {
    /// All items in the section.
    pub total: u32,
    /// Items that can be imported (so can be ticked).
    pub selectable: u32,
    /// Items ticked.
    pub selected: u32,
}

impl SectionStats {
    /// Whether every selectable item is ticked (and there is one).
    #[must_use]
    pub const fn all_selected(self) -> bool {
        self.selectable > 0 && self.selected == self.selectable
    }
}

/// One line of the flattened checklist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlatRow {
    /// A section heading with its select all / none.
    Section(Section),
    /// A sub-heading (`ImportItem::group`); `first` is the plan index of the
    /// first item in the group, whose `group` is the label.
    Group {
        /// Plan index of the group's first item.
        first: usize,
    },
    /// An item, by plan index.
    Item(usize),
}

/// What failed, and so what Retry does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// Looking for installs again.
    Detect,
    /// Scanning the chosen install again.
    Scan,
}

/// A failed detect or scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowError {
    /// What to tell the user.
    pub message: String,
    /// What Retry runs.
    pub retry: Retry,
}

/// Where the flow is.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Phase {
    /// Not open.
    #[default]
    Idle,
    /// Looking for Canopy data on the machine.
    Detecting,
    /// The detected installs (possibly none) to pick from.
    Installs,
    /// Reading the chosen install.
    Scanning,
    /// The checklist.
    Choose,
    /// Applying the selection, one step at a time.
    Importing,
    /// What happened to each item.
    Results,
    /// Detecting or scanning failed.
    Failed(FlowError),
}

/// What the bridge answers, tagged with the generation it was asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportUpdate {
    /// The installs found, or why the lookup failed.
    Detected(Result<Vec<ImportInstall>, String>),
    /// The plan read from the chosen install, or why it could not be.
    Scanned(Result<ImportPlan, String>),
    /// One apply step settled.
    Step(Vec<ImportItemResult>),
    /// The whole apply is done.
    Applied(ImportReport),
}

/// What the bridge needs to apply a selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportApply {
    /// The tool.
    pub source: ImportSourceKind,
    /// The data root that was scanned.
    pub root: PathBuf,
    /// The items to import, in plan order.
    pub items: Vec<ImportItem>,
    /// Switches.
    pub options: ImportOptions,
}

/// The results in words: `9 imported, 1 already in fleet, 2 failed`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Summary {
    /// Newly imported.
    pub imported: usize,
    /// Already in fleet.
    pub already: usize,
    /// Not attempted.
    pub skipped: usize,
    /// Failed (or an outcome this build does not know).
    pub failed: usize,
}

impl Summary {
    /// Whether there is anything to say.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.imported + self.already + self.skipped + self.failed == 0
    }

    /// The sentence, leaving out what is zero.
    #[must_use]
    pub fn text(self) -> String {
        let parts: Vec<String> = [
            (self.imported, "imported"),
            (self.already, "already in fleet"),
            (self.skipped, "skipped"),
            (self.failed, "failed"),
        ]
        .into_iter()
        .filter(|(n, _)| *n > 0)
        .map(|(n, what)| format!("{n} {what}"))
        .collect();
        if parts.is_empty() {
            "Nothing was imported".to_owned()
        } else {
            parts.join(", ")
        }
    }
}

/// An apply in flight.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Run {
    /// The items in the order they are applied: every item that is not a skill
    /// one by one in plan order, then the skills together.
    order: Vec<ImportItem>,
    /// Items settled so far.
    done: usize,
    /// The first item of `order` that has no result yet (only moves forward:
    /// a result is never taken back during a run).
    cursor: usize,
    /// How many of `order` are skills, which are reported as one step.
    skills: usize,
}

/// The whole flow.
#[derive(Debug, Default)]
pub struct ImportFlow {
    phase: Phase,
    generation: u64,
    extra_roots: Vec<PathBuf>,
    /// The extra roots of the last lookup that worked: what a failed lookup
    /// in a new folder goes back to.
    good_roots: Vec<PathBuf>,
    /// Why the last lookup in a folder the user named failed.
    lookup_error: Option<String>,
    installs: Vec<ImportInstall>,
    install: Option<ImportInstall>,
    plan: Option<ImportPlan>,
    /// What the user did to an id (true: ticked, false: unticked).
    choices: HashMap<ImportItemId, bool>,
    selected: HashSet<ImportItemId>,
    stats: [SectionStats; 5],
    collapsed: [bool; 5],
    rows: Vec<FlatRow>,
    attach_worktrees: bool,
    last_options: ImportOptions,
    run: Option<Run>,
    results: Vec<ImportItemResult>,
    /// Where each item's result is in `results`.
    result_ix: HashMap<ImportItemId, usize>,
    stamp: u64,
}

/// Facts the checklist leaves out: counts and formats that do not help decide.
const QUIET_FACTS: [&str; 3] = ["Format", "Files", "Description"];

impl ImportFlow {
    /// A flow that is not open.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    // -- reading ----------------------------------------------------------------

    /// Where the flow is.
    #[must_use]
    pub const fn phase(&self) -> &Phase {
        &self.phase
    }

    /// Whether the flow is open.
    #[must_use]
    pub const fn is_open(&self) -> bool {
        !matches!(self.phase, Phase::Idle)
    }

    /// Whether an apply is running (reopening the dialog then shows it).
    #[must_use]
    pub const fn is_importing(&self) -> bool {
        matches!(self.phase, Phase::Importing)
    }

    /// The detected installs.
    #[must_use]
    pub fn installs(&self) -> &[ImportInstall] {
        &self.installs
    }

    /// The install being scanned, chosen from, or imported.
    #[must_use]
    pub const fn install(&self) -> Option<&ImportInstall> {
        self.install.as_ref()
    }

    /// The extra data directories the user asked to look in.
    #[must_use]
    pub fn extra_roots(&self) -> &[PathBuf] {
        &self.extra_roots
    }

    /// Why the last lookup in a folder the user named failed. Shown with the
    /// list of installs, which it did not replace.
    #[must_use]
    pub fn lookup_error(&self) -> Option<&str> {
        self.lookup_error.as_deref()
    }

    /// Whether the import has run and its results are waiting to be read
    /// (until Done).
    #[must_use]
    pub const fn has_results(&self) -> bool {
        matches!(self.phase, Phase::Results)
    }

    /// The scan's problems as a whole.
    #[must_use]
    pub fn plan_notes(&self) -> &[ImportNote] {
        self.plan.as_ref().map_or(&[], |p| p.notes.as_slice())
    }

    /// Items the plan left out because it was full.
    #[must_use]
    pub fn truncated(&self) -> u32 {
        self.plan.as_ref().map_or(0, |p| p.truncated)
    }

    /// The flattened checklist.
    #[must_use]
    pub fn rows(&self) -> &[FlatRow] {
        &self.rows
    }

    /// A plan item by index.
    #[must_use]
    pub fn item(&self, ix: usize) -> Option<&ImportItem> {
        self.plan.as_ref().and_then(|p| p.items.get(ix))
    }

    /// Number of items in the plan.
    #[must_use]
    pub fn item_count(&self) -> usize {
        self.plan.as_ref().map_or(0, |p| p.items.len())
    }

    /// Counts for a section.
    #[must_use]
    pub const fn stats(&self, section: Section) -> SectionStats {
        self.stats[section.ix()]
    }

    /// Whether a section's items are hidden.
    #[must_use]
    pub const fn is_collapsed(&self, section: Section) -> bool {
        self.collapsed[section.ix()]
    }

    /// Whether `item` is ticked.
    #[must_use]
    pub fn is_selected(&self, item: &ImportItem) -> bool {
        self.selected.contains(&item.id)
    }

    /// Items ticked.
    #[must_use]
    pub fn selected_count(&self) -> usize {
        self.selected.len()
    }

    /// Whether the user chose to attach existing worktrees.
    #[must_use]
    pub const fn attach_worktrees(&self) -> bool {
        self.attach_worktrees
    }

    /// Existing worktrees of the ticked projects. The option to attach them is
    /// offered only when this is above zero.
    #[must_use]
    pub fn attachable_worktrees(&self) -> u32 {
        self.plan.as_ref().map_or(0, |plan| {
            plan.items
                .iter()
                .filter(|i| i.kind == ImportItemKind::Project && self.selected.contains(&i.id))
                .map(|i| i.worktrees)
                .sum()
        })
    }

    /// Bumps whenever the list's rows change shape (a new plan, a section
    /// opened or closed, the results settling): the view re-measures then.
    #[must_use]
    pub const fn stamp(&self) -> u64 {
        self.stamp
    }

    /// Rows the list shows in the current phase.
    #[must_use]
    pub fn list_len(&self) -> usize {
        match self.phase {
            Phase::Choose => self.rows.len(),
            Phase::Results => self.results.len(),
            _ => 0,
        }
    }

    /// Whether `item` can be ticked.
    #[must_use]
    pub const fn selectable(item: &ImportItem) -> bool {
        item.state.is_importable() && !matches!(item.kind, ImportItemKind::Other)
    }

    /// The facts a row shows, in the daemon's order.
    pub fn row_facts(item: &ImportItem) -> impl Iterator<Item = &ImportFact> {
        item.facts
            .iter()
            .filter(|f| !QUIET_FACTS.contains(&f.label.as_str()))
    }

    /// An item's own description, shown as prose under its name.
    #[must_use]
    pub fn description(item: &ImportItem) -> Option<&str> {
        item.fact("Description")
    }

    /// Why a row cannot be ticked, unless the state marker and the fleet name
    /// already say it.
    #[must_use]
    pub fn reason_to_show(item: &ImportItem) -> Option<&str> {
        if item.state.is_importable() {
            return None;
        }
        let reason = item.reason.as_deref()?;
        match item.fleet_ref.as_deref() {
            Some(fleet_ref) if reason.contains(fleet_ref) => None,
            _ => Some(reason),
        }
    }

    /// Warnings first, then information, as a row lists them.
    pub fn notes_in_order(item: &ImportItem) -> impl Iterator<Item = &ImportNote> {
        let is_warning = |n: &&ImportNote| n.level == NoteLevel::Warning;
        item.notes
            .iter()
            .filter(is_warning)
            .chain(item.notes.iter().filter(move |n| !is_warning(n)))
    }

    // -- detect and scan --------------------------------------------------------

    /// Starts looking for installs (also in `extra_roots`, which are
    /// remembered for the next lookup). Returns the generation to ask with.
    pub fn begin_detect(&mut self, extra_roots: Vec<PathBuf>) -> u64 {
        self.generation += 1;
        self.extra_roots = extra_roots;
        self.lookup_error = None;
        self.phase = Phase::Detecting;
        self.generation
    }

    /// Starts the flow from nothing. An import already running, or finished
    /// and not yet dismissed with Done, is left alone: closing the dialog does
    /// not stop or discard it, and opening it again shows it. Returns the
    /// generation to detect with, or `None` when it kept that.
    pub fn open(&mut self) -> Option<u64> {
        if self.is_importing() || self.has_results() {
            return None;
        }
        *self = Self {
            generation: self.generation,
            ..Self::default()
        };
        Some(self.begin_detect(Vec::new()))
    }

    /// Leaves the dialog without finishing (Escape, Cancel, Close): a running
    /// import and unread results stay for when it opens again; any other
    /// phase is dropped.
    pub fn dismiss(&mut self) {
        if !self.has_results() {
            self.close();
        }
    }

    /// Closes the flow for good (Done). A running import is not stopped by
    /// closing, so this is for every other phase.
    pub fn close(&mut self) {
        if !self.is_importing() {
            self.generation += 1;
            *self = Self {
                generation: self.generation,
                ..Self::default()
            };
        }
    }

    /// Takes the answer of a lookup. Returns whether it was for the lookup in
    /// flight.
    pub fn detected(
        &mut self,
        generation: u64,
        result: Result<Vec<ImportInstall>, String>,
    ) -> bool {
        if generation != self.generation || self.phase != Phase::Detecting {
            return false;
        }
        match result {
            Ok(installs) => {
                self.installs = installs;
                self.good_roots.clone_from(&self.extra_roots);
                self.phase = Phase::Installs;
            }
            Err(message) if !self.extra_roots.is_empty() => {
                // The folder the user named is the problem, and Retry would
                // only repeat it: back to what was found, with the reason
                // next to the field they can fix.
                self.extra_roots.clone_from(&self.good_roots);
                self.lookup_error = Some(message);
                self.phase = Phase::Installs;
            }
            Err(message) => {
                self.phase = Phase::Failed(FlowError {
                    message,
                    retry: Retry::Detect,
                });
            }
        }
        true
    }

    /// Starts reading `install`. Choices made for another root are forgotten;
    /// scanning the same root again keeps them. Returns the generation to ask
    /// with.
    pub fn begin_scan(&mut self, install: ImportInstall) -> u64 {
        self.generation += 1;
        self.lookup_error = None;
        let same = self
            .install
            .as_ref()
            .is_some_and(|i| i.source == install.source && i.root == install.root);
        if !same {
            self.choices.clear();
            self.selected.clear();
            self.plan = None;
            self.rows.clear();
            self.collapsed = [false; 5];
            self.stats = [SectionStats::default(); 5];
        }
        self.install = Some(install);
        self.phase = Phase::Scanning;
        self.generation
    }

    /// Takes the answer of a scan. Returns whether it was for the scan in
    /// flight.
    pub fn scanned(&mut self, generation: u64, result: Result<ImportPlan, String>) -> bool {
        if generation != self.generation || self.phase != Phase::Scanning {
            return false;
        }
        match result {
            Ok(plan) => {
                self.install = Some(plan.install.clone());
                self.plan = Some(plan);
                self.reselect();
                self.rebuild_rows();
                self.phase = Phase::Choose;
            }
            Err(message) => {
                self.phase = Phase::Failed(FlowError {
                    message,
                    retry: Retry::Scan,
                });
            }
        }
        true
    }

    /// Goes back to the list of installs (from the checklist, a scan that is
    /// running or one that failed). A late answer to the abandoned request is
    /// dropped.
    pub fn back(&mut self) {
        if matches!(
            self.phase,
            Phase::Choose | Phase::Scanning | Phase::Failed(_)
        ) {
            self.generation += 1;
            self.phase = Phase::Installs;
        }
    }

    // -- choosing ---------------------------------------------------------------

    /// Ticks or unticks one item. A row that cannot be imported is left alone.
    pub fn toggle(&mut self, id: &ImportItemId) {
        let Some(item) = self
            .plan
            .as_ref()
            .and_then(|p| p.items.iter().find(|i| &i.id == id))
        else {
            return;
        };
        if !Self::selectable(item) {
            return;
        }
        let on = !self.selected.contains(id);
        self.choices.insert(id.clone(), on);
        if on {
            self.selected.insert(id.clone());
        } else {
            self.selected.remove(id);
        }
        self.recount();
    }

    /// Ticks (`true`) or unticks every item of a section that can be ticked.
    /// Rows that cannot be imported are never touched.
    pub fn set_section(&mut self, section: Section, on: bool) {
        let Some(plan) = &self.plan else { return };
        for item in &plan.items {
            if Section::of(item.kind) != section || !Self::selectable(item) {
                continue;
            }
            self.choices.insert(item.id.clone(), on);
            if on {
                self.selected.insert(item.id.clone());
            } else {
                self.selected.remove(&item.id);
            }
        }
        self.recount();
    }

    /// Select all when something selectable is unticked, else none.
    pub fn toggle_section(&mut self, section: Section) {
        let on = !self.stats(section).all_selected();
        self.set_section(section, on);
    }

    /// Shows or hides a section's items. The selection is untouched.
    pub fn toggle_collapsed(&mut self, section: Section) {
        self.collapsed[section.ix()] ^= true;
        self.rebuild_rows();
    }

    /// Whether to attach the existing worktrees of imported projects.
    pub const fn set_attach_worktrees(&mut self, on: bool) {
        self.attach_worktrees = on;
    }

    /// Selection = the user's explicit choice, else the plan's hint; never a
    /// row that cannot be imported.
    fn reselect(&mut self) {
        self.selected.clear();
        if let Some(plan) = &self.plan {
            for item in plan.items.iter().filter(|i| Self::selectable(i)) {
                let on = self.choices.get(&item.id).copied().unwrap_or(item.selected);
                if on {
                    self.selected.insert(item.id.clone());
                }
            }
        }
        self.recount();
    }

    fn recount(&mut self) {
        let mut stats = [SectionStats::default(); 5];
        if let Some(plan) = &self.plan {
            for item in &plan.items {
                let s = &mut stats[Section::of(item.kind).ix()];
                s.total += 1;
                if Self::selectable(item) {
                    s.selectable += 1;
                    if self.selected.contains(&item.id) {
                        s.selected += 1;
                    }
                }
            }
        }
        self.stats = stats;
    }

    /// Sections in order; inside one, items without a group first, then each
    /// group in the order it first appears. Closed sections show their heading
    /// only.
    fn rebuild_rows(&mut self) {
        self.rows.clear();
        self.stamp += 1;
        let Some(plan) = &self.plan else { return };
        for section in Section::ALL {
            let mut ixs: Vec<usize> = plan
                .items
                .iter()
                .enumerate()
                .filter(|(_, i)| Section::of(i.kind) == section)
                .map(|(ix, _)| ix)
                .collect();
            if ixs.is_empty() {
                continue;
            }
            self.rows.push(FlatRow::Section(section));
            if self.collapsed[section.ix()] {
                continue;
            }
            // Stable: marketplaces before plugins, names as the daemon sorted.
            ixs.sort_by_key(|&ix| plan.items[ix].kind);
            let mut groups: Vec<(&str, Vec<usize>)> = Vec::new();
            let mut seen: HashMap<&str, usize> = HashMap::new();
            for ix in ixs {
                match plan.items[ix].group.as_deref() {
                    None => self.rows.push(FlatRow::Item(ix)),
                    Some(label) => {
                        let slot = *seen.entry(label).or_insert_with(|| {
                            groups.push((label, Vec::new()));
                            groups.len() - 1
                        });
                        groups[slot].1.push(ix);
                    }
                }
            }
            for (_, members) in groups {
                self.rows.push(FlatRow::Group { first: members[0] });
                self.rows.extend(members.into_iter().map(FlatRow::Item));
            }
        }
    }

    // -- applying ---------------------------------------------------------------

    /// Starts importing the ticked items. Returns what to send, or `None`
    /// when nothing is ticked or the flow is not at the checklist.
    pub fn begin_apply(&mut self) -> Option<ImportApply> {
        if self.phase != Phase::Choose {
            return None;
        }
        let plan = self.plan.as_ref()?;
        let items: Vec<ImportItem> = plan
            .items
            .iter()
            .filter(|i| self.selected.contains(&i.id))
            .cloned()
            .collect();
        let options = ImportOptions {
            attach_worktrees: self.attach_worktrees && self.attachable_worktrees() > 0,
            dry_run: false,
        };
        self.start_run(items, options)
    }

    /// Imports again only what failed. Applying is idempotent, so what was
    /// imported already is not asked for again.
    pub fn retry_failed(&mut self) -> Option<ImportApply> {
        if self.phase != Phase::Results {
            return None;
        }
        let plan = self.plan.as_ref()?;
        let failed: HashSet<&ImportItemId> = self
            .results
            .iter()
            .filter(|r| is_failure(r.outcome))
            .map(|r| &r.id)
            .collect();
        let items: Vec<ImportItem> = plan
            .items
            .iter()
            .filter(|i| failed.contains(&i.id))
            .cloned()
            .collect();
        let options = self.last_options;
        self.start_run(items, options)
    }

    fn start_run(&mut self, items: Vec<ImportItem>, options: ImportOptions) -> Option<ImportApply> {
        if items.is_empty() {
            return None;
        }
        let install = self.install.as_ref()?;
        let request = ImportApply {
            source: install.source,
            root: install.root.clone(),
            items: items.clone(),
            options,
        };
        // The client walks every non-skill item on its own, then the skills
        // together; the progress line follows the same order.
        let (skills, mut order): (Vec<ImportItem>, Vec<ImportItem>) = items
            .into_iter()
            .partition(|i| i.kind == ImportItemKind::Skill);
        order.extend(skills);
        let retried: HashSet<&ImportItemId> = order.iter().map(|i| &i.id).collect();
        self.results.retain(|r| !retried.contains(&r.id));
        self.reindex();
        self.generation += 1;
        self.last_options = options;
        let skills = order
            .iter()
            .filter(|i| i.kind == ImportItemKind::Skill)
            .count();
        let mut run = Run {
            order,
            done: 0,
            cursor: 0,
            skills,
        };
        // Results kept from before (a retry) can already cover a first item.
        advance(&mut run, &self.result_ix);
        self.run = Some(run);
        self.phase = Phase::Importing;
        Some(request)
    }

    /// The generation of the apply in flight (and of the one just started).
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Takes a step or the end of an apply. Returns whether it was for the
    /// apply in flight.
    pub fn apply_update(&mut self, generation: u64, update: ImportUpdate) -> bool {
        match update {
            ImportUpdate::Detected(result) => self.detected(generation, result),
            ImportUpdate::Scanned(result) => self.scanned(generation, result),
            ImportUpdate::Step(results) => self.step(generation, results),
            ImportUpdate::Applied(report) => self.applied(generation, report),
        }
    }

    /// Takes the results of one apply step.
    pub fn step(&mut self, generation: u64, results: Vec<ImportItemResult>) -> bool {
        if generation != self.generation || self.phase != Phase::Importing {
            return false;
        }
        if let Some(run) = &mut self.run {
            run.done = (run.done + results.len()).min(run.order.len());
        }
        for result in results {
            self.merge(result);
        }
        if let Some(run) = &mut self.run {
            advance(run, &self.result_ix);
        }
        true
    }

    /// Takes the report that ends an apply: every requested item has a result
    /// now, whatever the steps said.
    pub fn applied(&mut self, generation: u64, report: ImportReport) -> bool {
        if generation != self.generation || self.phase != Phase::Importing {
            return false;
        }
        for result in report.results {
            self.merge(result);
        }
        self.run = None;
        self.sort_results();
        self.phase = Phase::Results;
        self.stamp += 1;
        true
    }

    fn merge(&mut self, result: ImportItemResult) {
        if let Some(&ix) = self.result_ix.get(&result.id) {
            self.results[ix] = result;
        } else {
            self.result_ix.insert(result.id.clone(), self.results.len());
            self.results.push(result);
        }
    }

    /// Rebuilds `result_ix` after `results` was reordered or thinned.
    fn reindex(&mut self) {
        self.result_ix.clear();
        self.result_ix.extend(
            self.results
                .iter()
                .enumerate()
                .map(|(ix, r)| (r.id.clone(), ix)),
        );
    }

    /// Failures first, then what needs the user to do something, then the
    /// rest, each in plan order: what asks for attention is not below the fold.
    fn sort_results(&mut self) {
        let Some(plan) = &self.plan else { return };
        let order: HashMap<&ImportItemId, usize> = plan
            .items
            .iter()
            .enumerate()
            .map(|(ix, i)| (&i.id, ix))
            .collect();
        let needs_setup =
            |r: &ImportItemResult| r.notes.iter().any(|n| n.level == NoteLevel::Warning);
        self.results.sort_by_key(|r| {
            let rank = if is_failure(r.outcome) {
                0
            } else {
                u8::from(!(r.outcome.is_ok() && needs_setup(r))) + 1
            };
            (rank, order.get(&r.id).copied().unwrap_or(usize::MAX))
        });
        self.reindex();
    }

    // -- progress and results ---------------------------------------------------

    /// `(settled, total)` of the apply in flight.
    #[must_use]
    pub fn progress(&self) -> (usize, usize) {
        self.run
            .as_ref()
            .map_or((0, 0), |r| (r.done, r.order.len()))
    }

    /// The step being worked on: one item's name, or the skills together.
    #[must_use]
    pub fn current_step(&self) -> Option<String> {
        let run = self.run.as_ref()?;
        let item = run.order.get(run.cursor)?;
        if item.kind == ImportItemKind::Skill {
            let n = run.skills;
            return Some(format!("{n} {}", if n == 1 { "skill" } else { "skills" }));
        }
        Some(item.name.clone())
    }

    /// The most recent `n` results of the apply in flight, oldest first.
    #[must_use]
    pub fn recent_results(&self, n: usize) -> &[ImportItemResult] {
        let from = self.results.len().saturating_sub(n);
        &self.results[from..]
    }

    /// Every result so far.
    #[must_use]
    pub fn results(&self) -> &[ImportItemResult] {
        &self.results
    }

    /// The results counted.
    #[must_use]
    pub fn summary(&self) -> Summary {
        let mut s = Summary::default();
        for r in &self.results {
            match r.outcome {
                ImportOutcome::Imported | ImportOutcome::WouldImport => s.imported += 1,
                ImportOutcome::AlreadyImported => s.already += 1,
                ImportOutcome::Skipped => s.skipped += 1,
                ImportOutcome::Failed | ImportOutcome::Unknown => s.failed += 1,
            }
        }
        s
    }

    /// Items that failed (what Try again would run).
    #[must_use]
    pub fn failed_count(&self) -> usize {
        self.summary().failed
    }

    /// Items that are in fleet but need the user to do something (set a
    /// variable, sign in): imported, with a warning note.
    #[must_use]
    pub fn needs_setup(&self) -> usize {
        self.results
            .iter()
            .filter(|r| r.outcome.is_ok() && r.notes.iter().any(|n| n.level == NoteLevel::Warning))
            .count()
    }

    /// How many imported items landed in the plugin catalog (plugins,
    /// marketplaces, and the skills and MCP servers wrapped in local plugins):
    /// what the Plugins page is where the user switches them on.
    #[must_use]
    pub fn in_catalog(&self) -> usize {
        self.results
            .iter()
            .filter(|r| {
                r.outcome == ImportOutcome::Imported
                    && matches!(
                        r.kind,
                        ImportItemKind::Plugin
                            | ImportItemKind::Marketplace
                            | ImportItemKind::Skill
                            | ImportItemKind::McpServer
                    )
            })
            .count()
    }
}

/// Moves a run's cursor past the items that have a result.
fn advance(run: &mut Run, settled: &HashMap<ImportItemId, usize>) {
    while run
        .order
        .get(run.cursor)
        .is_some_and(|item| settled.contains_key(&item.id))
    {
        run.cursor += 1;
    }
}

/// Whether an outcome is one Try again repeats.
const fn is_failure(outcome: ImportOutcome) -> bool {
    matches!(outcome, ImportOutcome::Failed | ImportOutcome::Unknown)
}

/// What happened to a project's worktrees, in words: `2 worktrees attached,
/// 1 already tracked`. `None` when there is nothing to say.
#[must_use]
pub fn worktrees_text(w: &ImportWorktrees) -> Option<String> {
    let mut parts = Vec::new();
    if w.attached > 0 {
        let noun = if w.attached == 1 {
            "worktree"
        } else {
            "worktrees"
        };
        parts.push(format!("{} {noun} attached", w.attached));
    }
    if w.already > 0 {
        parts.push(format!("{} already tracked", w.already));
    }
    if w.failed > 0 {
        parts.push(format!("{} could not be attached", w.failed));
    }
    (!parts.is_empty()).then(|| parts.join(", "))
}

/// `5 projects, 3 skills, 6 MCP servers`; what an install holds, leaving out
/// what is zero.
#[must_use]
pub fn counts_text(counts: &ImportCounts) -> String {
    let parts: Vec<String> = [
        (counts.projects, "project", "projects"),
        (counts.marketplaces, "marketplace", "marketplaces"),
        (counts.plugins, "plugin", "plugins"),
        (counts.skills, "skill", "skills"),
        (counts.mcp_servers, "MCP server", "MCP servers"),
    ]
    .into_iter()
    .filter(|(n, ..)| *n > 0)
    .map(|(n, one, many)| format!("{n} {}", if n == 1 { one } else { many }))
    .collect();
    if parts.is_empty() {
        "Nothing to import".to_owned()
    } else {
        parts.join(", ")
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::import::ImportState;

    use super::*;

    fn item(id: &str, kind: ImportItemKind) -> ImportItem {
        ImportItem {
            id: id.into(),
            kind,
            name: id.to_owned(),
            group: None,
            state: ImportState::New,
            reason: None,
            fleet_ref: None,
            selected: false,
            facts: Vec::new(),
            notes: Vec::new(),
            worktrees: 0,
        }
    }

    fn with(mut i: ImportItem, f: impl FnOnce(&mut ImportItem)) -> ImportItem {
        f(&mut i);
        i
    }

    fn install() -> ImportInstall {
        ImportInstall {
            source: ImportSourceKind::Canopy,
            root: PathBuf::from("/home/me/.canopy"),
            label: "Canopy".to_owned(),
            counts: ImportCounts::default(),
            notes: Vec::new(),
        }
    }

    fn plan(items: Vec<ImportItem>) -> ImportPlan {
        ImportPlan {
            source: ImportSourceKind::Canopy,
            install: install(),
            items,
            notes: Vec::new(),
            truncated: 0,
        }
    }

    /// A flow at the checklist over `items`.
    fn at_choose(items: Vec<ImportItem>) -> ImportFlow {
        let mut flow = ImportFlow::new();
        let g = flow.begin_detect(Vec::new());
        flow.detected(g, Ok(vec![install()]));
        let g = flow.begin_scan(install());
        assert!(flow.scanned(g, Ok(plan(items))));
        flow
    }

    fn mixed() -> Vec<ImportItem> {
        vec![
            with(item("project:a", ImportItemKind::Project), |i| {
                i.selected = true;
                i.worktrees = 2;
            }),
            with(item("project:b", ImportItemKind::Project), |i| {
                i.state = ImportState::AlreadyImported;
                i.selected = true;
            }),
            with(item("project:c", ImportItemKind::Project), |i| {
                i.state = ImportState::Unavailable;
            }),
            item("marketplace:m", ImportItemKind::Marketplace),
            with(item("plugin:m/p", ImportItemKind::Plugin), |i| {
                i.selected = true;
                i.group = Some("m".to_owned());
            }),
            with(item("skill:s/one", ImportItemKind::Skill), |i| {
                i.selected = true;
                i.group = Some("s".to_owned());
            }),
            with(item("skill:s/two", ImportItemKind::Skill), |i| {
                i.group = Some("s".to_owned());
            }),
            with(item("mcp:x", ImportItemKind::McpServer), |i| {
                i.state = ImportState::Conflict;
            }),
        ]
    }

    fn id(s: &str) -> ImportItemId {
        s.into()
    }

    #[test]
    fn the_plans_hint_preselects_only_what_can_be_imported() {
        let flow = at_choose(mixed());
        // a, plugin, skill one: b is selected by hint but already in fleet.
        assert_eq!(flow.selected_count(), 3);
        let b = flow.item(1).unwrap();
        assert!(!flow.is_selected(b), "an imported project is never ticked");
        assert_eq!(
            flow.stats(Section::Projects),
            SectionStats {
                total: 3,
                selectable: 1,
                selected: 1
            }
        );
        assert_eq!(flow.stats(Section::Skills).selected, 1);
        assert_eq!(flow.stats(Section::McpServers).selectable, 0);
    }

    #[test]
    fn a_row_that_cannot_be_imported_cannot_be_ticked() {
        let mut flow = at_choose(mixed());
        for blocked in ["project:b", "project:c", "mcp:x"] {
            flow.toggle(&id(blocked));
        }
        assert_eq!(flow.selected_count(), 3);
        flow.toggle(&id("project:a"));
        assert_eq!(flow.selected_count(), 2);
        flow.toggle(&id("project:a"));
        assert_eq!(flow.selected_count(), 3);
        // Unknown ids are ignored.
        flow.toggle(&id("nope"));
        assert_eq!(flow.selected_count(), 3);
    }

    #[test]
    fn select_all_in_a_section_touches_only_selectable_rows() {
        let mut flow = at_choose(mixed());
        flow.set_section(Section::Projects, true);
        assert_eq!(flow.stats(Section::Projects).selected, 1);
        flow.set_section(Section::Skills, true);
        assert_eq!(flow.stats(Section::Skills).selected, 2);
        assert!(flow.stats(Section::Skills).all_selected());
        // A section with nothing selectable stays empty and reads as not all.
        flow.set_section(Section::McpServers, true);
        assert_eq!(flow.stats(Section::McpServers).selected, 0);
        assert!(!flow.stats(Section::McpServers).all_selected());
        flow.set_section(Section::Skills, false);
        assert_eq!(flow.stats(Section::Skills).selected, 0);
        // The toggle picks all, then none.
        flow.toggle_section(Section::Skills);
        assert!(flow.stats(Section::Skills).all_selected());
        flow.toggle_section(Section::Skills);
        assert_eq!(flow.stats(Section::Skills).selected, 0);
    }

    #[test]
    fn rows_group_by_section_then_by_group_with_ungrouped_first() {
        let flow = at_choose(mixed());
        let shape: Vec<String> = flow
            .rows()
            .iter()
            .map(|r| match *r {
                FlatRow::Section(s) => format!("# {}", s.label()),
                FlatRow::Group { first } => {
                    format!("> {}", flow.item(first).unwrap().group.as_deref().unwrap())
                }
                FlatRow::Item(ix) => flow.item(ix).unwrap().id.to_string(),
            })
            .collect();
        assert_eq!(
            shape,
            [
                "# Projects",
                "project:a",
                "project:b",
                "project:c",
                "# Plugins",
                "marketplace:m",
                "> m",
                "plugin:m/p",
                "# Skills",
                "> s",
                "skill:s/one",
                "skill:s/two",
                "# MCP servers",
                "mcp:x",
            ]
        );
    }

    #[test]
    fn a_closed_section_keeps_its_heading_and_its_selection() {
        let mut flow = at_choose(mixed());
        let before = flow.rows().len();
        let stamp = flow.stamp();
        flow.toggle_collapsed(Section::Skills);
        assert!(flow.is_collapsed(Section::Skills));
        assert_eq!(flow.rows().len(), before - 3, "group and two items hide");
        assert!(flow.stamp() > stamp, "the list must re-measure");
        assert_eq!(flow.stats(Section::Skills).selected, 1);
        assert_eq!(flow.selected_count(), 3);
        flow.toggle_collapsed(Section::Skills);
        assert_eq!(flow.rows().len(), before);
    }

    #[test]
    fn the_attach_option_shows_only_while_a_ticked_project_has_worktrees() {
        let mut flow = at_choose(mixed());
        assert_eq!(flow.attachable_worktrees(), 2);
        flow.toggle(&id("project:a"));
        assert_eq!(flow.attachable_worktrees(), 0, "unticked: nothing to offer");
        flow.toggle(&id("project:a"));
        flow.set_attach_worktrees(true);
        let request = flow.begin_apply().unwrap();
        assert!(request.options.attach_worktrees);

        // Ticked, but the option is off or there is nothing to attach: not sent.
        let mut flow = at_choose(mixed());
        let request = flow.begin_apply().unwrap();
        assert!(!request.options.attach_worktrees);
        let mut flow = at_choose(mixed());
        flow.set_attach_worktrees(true);
        flow.toggle(&id("project:a"));
        let request = flow.begin_apply().unwrap();
        assert!(
            !request.options.attach_worktrees,
            "a stale option must not apply to projects that are not ticked"
        );
    }

    #[test]
    fn a_rescan_keeps_the_users_choices_for_known_ids() {
        let mut flow = at_choose(mixed());
        flow.toggle(&id("project:a")); // hint said on; user turned it off
        flow.toggle(&id("skill:s/two")); // hint said off; user turned it on
        assert_eq!(flow.selected_count(), 3);

        let g = flow.begin_scan(install());
        let mut items = mixed();
        items.push(with(item("skill:s/new", ImportItemKind::Skill), |i| {
            i.selected = true;
        }));
        // Something got imported elsewhere meanwhile.
        items[4].state = ImportState::AlreadyImported;
        assert!(flow.scanned(g, Ok(plan(items))));
        let selected = |s: &str| {
            let ix = (0..flow.item_count())
                .find(|&ix| flow.item(ix).unwrap().id == id(s))
                .unwrap();
            flow.is_selected(flow.item(ix).unwrap())
        };
        assert!(!selected("project:a"), "the user's unticking survives");
        assert!(selected("skill:s/two"), "the user's ticking survives");
        assert!(selected("skill:s/new"), "a new id follows the hint");
        assert!(!selected("plugin:m/p"), "no longer importable: not ticked");
    }

    #[test]
    fn scanning_another_install_forgets_the_choices() {
        let mut flow = at_choose(mixed());
        flow.toggle(&id("project:a"));
        let mut other = install();
        other.root = PathBuf::from("/home/me/.canopy-dev");
        let g = flow.begin_scan(other.clone());
        let mut p = plan(mixed());
        p.install = other;
        flow.scanned(g, Ok(p));
        assert!(
            flow.is_selected(flow.item(0).unwrap()),
            "a different root starts from the hints"
        );
    }

    #[test]
    fn phases_move_detect_scan_choose_and_back() {
        let mut flow = ImportFlow::new();
        assert_eq!(*flow.phase(), Phase::Idle);
        let g = flow.open().unwrap();
        assert_eq!(*flow.phase(), Phase::Detecting);
        assert!(flow.detected(g, Ok(vec![install()])));
        assert_eq!(*flow.phase(), Phase::Installs);
        assert_eq!(flow.installs().len(), 1);
        let g = flow.begin_scan(install());
        assert_eq!(*flow.phase(), Phase::Scanning);
        assert!(flow.scanned(g, Ok(plan(mixed()))));
        assert_eq!(*flow.phase(), Phase::Choose);
        flow.back();
        assert_eq!(*flow.phase(), Phase::Installs);
        flow.close();
        assert_eq!(*flow.phase(), Phase::Idle);
        assert!(!flow.is_open());
    }

    #[test]
    fn an_answer_for_an_abandoned_request_is_dropped() {
        let mut flow = ImportFlow::new();
        let g = flow.open().unwrap();
        flow.detected(g, Ok(vec![install()]));
        let slow = flow.begin_scan(install());
        flow.back(); // gave up waiting
        assert!(!flow.scanned(slow, Ok(plan(mixed()))));
        assert_eq!(*flow.phase(), Phase::Installs);
        // Pressing Retry twice: only the newer answer counts.
        let first = flow.begin_detect(Vec::new());
        let second = flow.begin_detect(Vec::new());
        assert!(!flow.detected(first, Ok(Vec::new())));
        assert!(flow.detected(second, Ok(Vec::new())));
        assert_eq!(*flow.phase(), Phase::Installs);
        assert!(flow.installs().is_empty(), "the empty state");
    }

    #[test]
    fn errors_carry_what_retry_runs() {
        let mut flow = ImportFlow::new();
        let g = flow.open().unwrap();
        flow.detected(g, Err("no daemon".to_owned()));
        assert_eq!(
            *flow.phase(),
            Phase::Failed(FlowError {
                message: "no daemon".to_owned(),
                retry: Retry::Detect
            })
        );
        let g = flow.begin_detect(vec![PathBuf::from("/x")]);
        assert_eq!(flow.extra_roots(), [PathBuf::from("/x")]);
        flow.detected(g, Ok(vec![install()]));
        let g = flow.begin_scan(install());
        flow.scanned(g, Err("unreadable".to_owned()));
        assert!(matches!(
            flow.phase(),
            Phase::Failed(FlowError {
                retry: Retry::Scan,
                ..
            })
        ));
        flow.back();
        assert_eq!(*flow.phase(), Phase::Installs, "back leaves the error");
    }

    #[test]
    fn apply_follows_the_clients_step_order_and_counts_progress() {
        let mut flow = at_choose(mixed());
        flow.set_section(Section::Skills, true);
        let request = flow.begin_apply().unwrap();
        let ids: Vec<&str> = request.items.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(
            ids,
            ["project:a", "plugin:m/p", "skill:s/one", "skill:s/two"],
            "plan order on the wire"
        );
        assert_eq!(request.source, ImportSourceKind::Canopy);
        assert_eq!(*flow.phase(), Phase::Importing);
        assert_eq!(flow.progress(), (0, 4));
        assert_eq!(flow.current_step().as_deref(), Some("project:a"));
        let g = flow.generation();

        let result = |i: &ImportItem, o| ImportItemResult::new(i, o);
        let items = request.items.clone();
        assert!(flow.step(g, vec![result(&items[0], ImportOutcome::Imported)]));
        assert_eq!(flow.progress(), (1, 4));
        assert_eq!(flow.current_step().as_deref(), Some("plugin:m/p"));
        assert!(flow.step(g, vec![result(&items[1], ImportOutcome::Failed)]));
        assert_eq!(flow.current_step().as_deref(), Some("2 skills"));
        // A step of an older request is ignored.
        assert!(!flow.step(g - 1, vec![result(&items[2], ImportOutcome::Imported)]));
        assert_eq!(flow.progress(), (2, 4));
        assert_eq!(flow.recent_results(5).len(), 2);

        let report = ImportReport {
            source: ImportSourceKind::Canopy,
            dry_run: false,
            results: items
                .iter()
                .map(|i| {
                    let o = if i.id == id("plugin:m/p") {
                        ImportOutcome::Failed
                    } else {
                        ImportOutcome::Imported
                    };
                    result(i, o)
                })
                .collect(),
        };
        assert!(flow.applied(g, report));
        assert_eq!(*flow.phase(), Phase::Results);
        assert_eq!(
            flow.results().len(),
            4,
            "the report does not duplicate steps"
        );
        assert_eq!(flow.summary().text(), "3 imported, 1 failed");
    }

    #[test]
    fn nothing_ticked_means_nothing_to_apply() {
        let mut flow = at_choose(mixed());
        for s in Section::ALL {
            flow.set_section(s, false);
        }
        assert_eq!(flow.selected_count(), 0);
        assert!(flow.begin_apply().is_none());
        assert_eq!(*flow.phase(), Phase::Choose, "no phase change");
    }

    fn finished(flow: &mut ImportFlow, outcomes: &[(&str, ImportOutcome)]) {
        let request = flow.begin_apply().unwrap();
        let g = flow.generation();
        let results = request
            .items
            .iter()
            .map(|i| {
                let outcome = outcomes
                    .iter()
                    .find(|(id, _)| *id == i.id.as_str())
                    .map_or(ImportOutcome::Imported, |(_, o)| *o);
                ImportItemResult::new(i, outcome)
            })
            .collect();
        flow.applied(
            g,
            ImportReport {
                source: ImportSourceKind::Canopy,
                dry_run: false,
                results,
            },
        );
    }

    #[test]
    fn try_again_runs_only_the_failed_items_and_merges_the_outcome() {
        let mut flow = at_choose(mixed());
        finished(
            &mut flow,
            &[
                ("plugin:m/p", ImportOutcome::Failed),
                ("skill:s/one", ImportOutcome::AlreadyImported),
            ],
        );
        assert_eq!(
            flow.summary().text(),
            "1 imported, 1 already in fleet, 1 failed"
        );
        assert_eq!(flow.failed_count(), 1);

        let request = flow.retry_failed().unwrap();
        assert_eq!(request.items.len(), 1);
        assert_eq!(request.items[0].id, id("plugin:m/p"));
        assert_eq!(*flow.phase(), Phase::Importing);
        assert_eq!(flow.progress(), (0, 1));
        assert_eq!(flow.results().len(), 2, "the failed row is waiting again");

        let g = flow.generation();
        let done = ImportItemResult::new(&request.items[0], ImportOutcome::Imported);
        flow.applied(
            g,
            ImportReport {
                source: ImportSourceKind::Canopy,
                dry_run: false,
                results: vec![done],
            },
        );
        assert_eq!(*flow.phase(), Phase::Results);
        assert_eq!(flow.summary().text(), "2 imported, 1 already in fleet");
        let order: Vec<&str> = flow.results().iter().map(|r| r.id.as_str()).collect();
        assert_eq!(
            order,
            ["project:a", "plugin:m/p", "skill:s/one"],
            "results sit in plan order again"
        );
        assert!(flow.retry_failed().is_none(), "nothing failed any more");
    }

    #[test]
    fn results_put_failures_then_items_needing_setup_first() {
        let mut flow = at_choose(mixed());
        let request = flow.begin_apply().unwrap();
        let g = flow.generation();
        // Plan order is project:a, plugin:m/p, skill:s/one.
        let plain = ImportItemResult::new(&request.items[0], ImportOutcome::Imported);
        let mut setup = ImportItemResult::new(&request.items[1], ImportOutcome::Imported);
        setup.notes.push(ImportNote::warning("Sign in"));
        let failed = ImportItemResult::new(&request.items[2], ImportOutcome::Failed);
        flow.applied(
            g,
            ImportReport {
                source: ImportSourceKind::Canopy,
                dry_run: false,
                results: vec![plain, setup, failed],
            },
        );
        let order: Vec<&str> = flow.results().iter().map(|r| r.id.as_str()).collect();
        assert_eq!(order, ["skill:s/one", "plugin:m/p", "project:a"]);
    }

    #[test]
    fn unknown_outcomes_count_as_failed_and_are_retried() {
        let mut flow = at_choose(mixed());
        finished(&mut flow, &[("project:a", ImportOutcome::Unknown)]);
        assert_eq!(flow.summary().failed, 1);
        assert!(flow.retry_failed().is_some());
    }

    #[test]
    fn setup_needed_counts_imported_items_with_a_warning() {
        let mut flow = at_choose(mixed());
        let request = flow.begin_apply().unwrap();
        let g = flow.generation();
        let mut warned = ImportItemResult::new(&request.items[0], ImportOutcome::Imported);
        warned
            .notes
            .push(ImportNote::warning("Set X in the environment"));
        let mut failed = ImportItemResult::new(&request.items[1], ImportOutcome::Failed);
        failed.notes.push(ImportNote::warning("irrelevant"));
        let plain = ImportItemResult::new(&request.items[2], ImportOutcome::Imported);
        flow.applied(
            g,
            ImportReport {
                source: ImportSourceKind::Canopy,
                dry_run: false,
                results: vec![warned, failed, plain],
            },
        );
        assert_eq!(flow.needs_setup(), 1);
    }

    #[test]
    fn reopening_during_an_import_keeps_it_and_closing_does_not_stop_it() {
        let mut flow = at_choose(mixed());
        flow.begin_apply().unwrap();
        flow.close();
        assert!(flow.is_importing());
        assert!(flow.open().is_none(), "the running import is shown again");
        assert_eq!(*flow.phase(), Phase::Importing);
    }

    #[test]
    fn closing_the_dialog_after_the_results_keeps_them_until_done() {
        let mut flow = at_choose(mixed());
        finished(&mut flow, &[("plugin:m/p", ImportOutcome::Failed)]);
        let before = flow.results().to_vec();
        assert_eq!(flow.failed_count(), 1);
        // Escape, Cancel, a click away, and opening the dialog again: the
        // failures are still there to read.
        flow.dismiss();
        assert_eq!(*flow.phase(), Phase::Results);
        assert!(flow.open().is_none(), "the results are shown again");
        assert_eq!(flow.results(), before.as_slice());
        assert_eq!(flow.failed_count(), 1);
        // Done clears them, and the next opening starts clean.
        flow.close();
        assert!(flow.open().is_some());
        assert_eq!(*flow.phase(), Phase::Detecting);
        assert!(flow.results().is_empty() && flow.rows().is_empty());
    }

    #[test]
    fn dismissing_any_other_phase_starts_over_and_a_running_import_survives() {
        let mut flow = at_choose(mixed());
        flow.dismiss();
        assert!(!flow.is_open());
        let mut flow = at_choose(mixed());
        flow.begin_apply().unwrap();
        flow.dismiss();
        assert!(flow.is_importing());
    }

    #[test]
    fn a_failed_lookup_in_a_named_folder_keeps_the_list_and_forgets_the_folder() {
        let mut flow = ImportFlow::new();
        let g = flow.open().unwrap();
        flow.detected(g, Ok(vec![install()]));
        // A folder that works is remembered.
        let g = flow.begin_detect(vec![PathBuf::from("/good")]);
        flow.detected(g, Ok(vec![install()]));
        // One that does not: the list stays, the reason is inline, and Retry
        // would not repeat it.
        let g = flow.begin_detect(vec![PathBuf::from("relative/dir")]);
        assert_eq!(*flow.phase(), Phase::Detecting);
        assert!(flow.detected(g, Err("root must be absolute".to_owned())));
        assert_eq!(*flow.phase(), Phase::Installs);
        assert_eq!(flow.installs().len(), 1, "what was found is still there");
        assert_eq!(flow.lookup_error(), Some("root must be absolute"));
        assert_eq!(flow.extra_roots(), [PathBuf::from("/good")]);
        // Looking again clears the reason.
        flow.begin_detect(vec![PathBuf::from("/other")]);
        assert_eq!(flow.lookup_error(), None);
    }

    #[test]
    fn the_current_step_follows_the_results_through_steps_retries_and_sorting() {
        let mut flow = at_choose(mixed());
        flow.set_section(Section::Skills, true);
        let request = flow.begin_apply().unwrap();
        let items = request.items.clone();
        let g = flow.generation();
        let result = |i: &ImportItem, o| ImportItemResult::new(i, o);
        // Out of order: the later item settles first; the step is the first
        // one still waiting.
        assert!(flow.step(g, vec![result(&items[1], ImportOutcome::Imported)]));
        assert_eq!(flow.current_step().as_deref(), Some("project:a"));
        assert!(flow.step(g, vec![result(&items[0], ImportOutcome::Failed)]));
        assert_eq!(flow.current_step().as_deref(), Some("2 skills"));
        // The report settles the rest; sorting moves the failure first.
        let rest = vec![
            result(&items[2], ImportOutcome::Imported),
            result(&items[3], ImportOutcome::Imported),
        ];
        assert!(flow.applied(
            g,
            ImportReport {
                source: ImportSourceKind::Canopy,
                dry_run: false,
                results: rest,
            }
        ));
        assert_eq!(flow.results()[0].id.as_str(), "project:a");
        // Retrying the failure replaces its result in place (the index was
        // rebuilt by the sort) and the step is that item again.
        let retry = flow.retry_failed().unwrap();
        assert_eq!(retry.items.len(), 1);
        assert_eq!(flow.current_step().as_deref(), Some("project:a"));
        let g = flow.generation();
        assert!(flow.step(g, vec![result(&retry.items[0], ImportOutcome::Imported)]));
        assert_eq!(flow.current_step(), None);
        assert_eq!(flow.results().len(), 4, "merged, not duplicated");
        assert_eq!(flow.failed_count(), 0);
    }

    #[test]
    fn row_helpers_hide_noise_and_order_notes() {
        let mut skill = item("skill:a/b", ImportItemKind::Skill);
        skill.facts = vec![
            ImportFact::new("Source", "Team skills"),
            ImportFact::new("Format", "SKILL.md"),
            ImportFact::new("Files", "3"),
            ImportFact::new("Description", "Does a thing"),
        ];
        let shown: Vec<&str> = ImportFlow::row_facts(&skill)
            .map(|f| f.label.as_str())
            .collect();
        assert_eq!(shown, ["Source"]);
        assert_eq!(ImportFlow::description(&skill), Some("Does a thing"));

        skill.notes = vec![ImportNote::info("quiet"), ImportNote::warning("loud")];
        let order: Vec<&str> = ImportFlow::notes_in_order(&skill)
            .map(|n| n.text.as_str())
            .collect();
        assert_eq!(order, ["loud", "quiet"]);

        let mut done = item("project:a", ImportItemKind::Project);
        done.state = ImportState::AlreadyImported;
        done.reason = Some("Already a fleet project (core)".to_owned());
        done.fleet_ref = Some("core".to_owned());
        assert_eq!(ImportFlow::reason_to_show(&done), None, "the ref says it");
        done.fleet_ref = None;
        assert!(ImportFlow::reason_to_show(&done).is_some());
        done.state = ImportState::New;
        assert_eq!(ImportFlow::reason_to_show(&done), None);
    }

    #[test]
    fn counts_and_summaries_read_as_sentences() {
        let counts = ImportCounts {
            projects: 5,
            skills: 1,
            mcp_servers: 6,
            ..ImportCounts::default()
        };
        assert_eq!(counts_text(&counts), "5 projects, 1 skill, 6 MCP servers");
        assert_eq!(counts_text(&ImportCounts::default()), "Nothing to import");
        assert_eq!(Summary::default().text(), "Nothing was imported");
        assert!(Summary::default().is_empty());
    }

    #[test]
    fn worktrees_read_as_a_sentence() {
        let w = |attached, already, failed| ImportWorktrees {
            found: attached + already + failed,
            attached,
            already,
            failed,
        };
        assert_eq!(
            worktrees_text(&w(2, 1, 0)).unwrap(),
            "2 worktrees attached, 1 already tracked"
        );
        assert_eq!(worktrees_text(&w(1, 0, 0)).unwrap(), "1 worktree attached");
        assert_eq!(
            worktrees_text(&w(0, 0, 2)).unwrap(),
            "2 could not be attached"
        );
        assert!(worktrees_text(&w(0, 0, 0)).is_none());
    }

    #[test]
    fn unknown_kinds_are_listed_but_never_ticked() {
        let mut other = item("future:1", ImportItemKind::Other);
        other.selected = true;
        let mut flow = at_choose(vec![other]);
        assert_eq!(flow.selected_count(), 0);
        flow.set_section(Section::Other, true);
        assert_eq!(flow.selected_count(), 0);
        assert_eq!(flow.stats(Section::Other).total, 1);
    }
}
