//! The "Import from Canopy" dialog: find Canopy's data, choose what to bring
//! over, watch it happen, see what each item became.
//!
//! One dialog for every phase of the flow ([`ImportFlow`] holds the state and
//! decides what a phase allows; this file only draws it and forwards clicks):
//!
//! * **Detecting / installs**: a progress line, then one row per Canopy data
//!   folder found, or an empty state; either way a path field to look
//!   somewhere else.
//! * **Choose**: the scan's problems, then the plan in a measured `list`
//!   (sections, groups, items of varying height; hundreds of rows cost only
//!   the visible ones), the optional "attach worktrees" tick and the import
//!   button with the number ticked.
//! * **Importing**: "Importing 3 of 12", a bar, the step being worked on and
//!   the rows that have settled. Closing the dialog does not stop it.
//! * **Results**: the summary, a notice when imported items need setup, one row
//!   per item, Try again for what failed.
//! * **Failed**: a notice with Retry.

use fleet_core::import::{
    ImportItem, ImportItemKind, ImportItemResult, ImportOutcome, ImportState, NoteLevel,
};
use gpui::{
    AnyElement, AppContext as _, ClickEvent, Context, DismissEvent, Entity, EventEmitter,
    FocusHandle, Focusable, InteractiveElement as _, IntoElement, ListState, ParentElement as _,
    Pixels, Render, SharedString, Styled as _, Subscription, Window, div, list, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::model::{
    FlatRow, FolderError, ImportFlow, ImportPhase, ImportRetry, ImportSection, counts_text,
    folder_root, worktrees_text,
};
use crate::picker::pick_folder;
use crate::state::AppState;
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Badge, BadgeTone, Button, ButtonSize, ButtonVariant, CheckMark, Checkbox, Dialog, EmptyState,
    Field, GlyphState, Icon, IconName, IconSize, InlineNote, ListHeader, ListRow, NoteTone, Notice,
    NoticeIntent, ProgressBar, StatusGlyph, TextInput, TextInputEvent, space, trailing,
};

/// Width of the dialog.
const WIDTH: f32 = 680.0;
/// Room above and below the list in a window (title, notes, footer, margins).
const CHROME: f32 = 400.0;
/// The list's height range.
const LIST_MIN: f32 = 200.0;
const LIST_MAX: f32 = 480.0;
/// Room kept while a short answer is awaited, so the dialog does not jump.
const RESERVED: f32 = 132.0;
/// Rows of settled items shown under the bar while importing.
const RECENT: usize = 5;
/// Scan notes shown before the rest collapse into a count.
const NOTES_SHOWN: usize = 4;
/// Width of a fact's label, so the values of one row start in one column.
const FACT_LABEL_WIDTH: f32 = 80.0;
/// Longest the overdraw of the list is, in px.
const OVERDRAW: f32 = 600.0;

/// The dialog.
pub(super) struct ImportDialog {
    state: Entity<AppState>,
    path: Entity<TextInput>,
    list: ListState,
    /// Why the folder typed in the field cannot be looked in (checked here,
    /// before the daemon is asked).
    path_error: Option<String>,
    /// The `(stamp, rows)` the list was last measured for.
    listed: (u64, usize),
    focus: FocusHandle,
    _subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for ImportDialog {}

impl Focusable for ImportDialog {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

/// The glyph of an outcome: one mapping, here.
impl From<ImportOutcome> for GlyphState {
    fn from(outcome: ImportOutcome) -> Self {
        match outcome {
            ImportOutcome::Imported => Self::Done,
            ImportOutcome::AlreadyImported => Self::Idle,
            ImportOutcome::WouldImport => Self::Queued,
            ImportOutcome::Skipped => Self::Cancelled,
            ImportOutcome::Failed | ImportOutcome::Unknown => Self::Failed,
        }
    }
}

/// What an outcome is called.
const fn outcome_label(outcome: ImportOutcome) -> &'static str {
    match outcome {
        ImportOutcome::Imported => "Imported",
        ImportOutcome::AlreadyImported => "Already in fleet",
        ImportOutcome::WouldImport => "Would import",
        ImportOutcome::Skipped => "Skipped",
        ImportOutcome::Failed | ImportOutcome::Unknown => "Failed",
    }
}

/// Plugins, skills and servers are named by identifiers; a project by its
/// name.
const fn name_is_identifier(kind: ImportItemKind) -> bool {
    !matches!(kind, ImportItemKind::Project)
}

fn note_tone(level: NoteLevel) -> NoteTone {
    match level {
        NoteLevel::Warning => NoteTone::Warning,
        NoteLevel::Info | NoteLevel::Unknown => NoteTone::Info,
    }
}

impl ImportDialog {
    /// Opens the flow (looking for Canopy data) and builds the dialog over it.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        state.update(cx, AppState::begin_import);
        let path = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_placeholder("/path/to/canopy-data", cx);
            input
        });
        let subs = vec![
            cx.observe(&state, |_, _, cx| cx.notify()),
            cx.subscribe(&path, |this, _, event: &TextInputEvent, cx| match event {
                TextInputEvent::Submit => this.look_here(cx),
                TextInputEvent::Cancel => this.dismiss(cx),
                TextInputEvent::Changed => {
                    this.path_error = None;
                    cx.notify();
                }
            }),
        ];
        Self {
            state,
            path,
            list: ListState::new(0, gpui::ListAlignment::Top, px(OVERDRAW)),
            path_error: None,
            listed: (u64::MAX, 0),
            focus: cx.focus_handle(),
            _subs: subs,
        }
    }

    /// Closes the dialog (Escape, Cancel, Close). An import in flight keeps
    /// running, and results not yet read stay: both show again when the
    /// dialog is reopened.
    fn dismiss(&mut self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |s, cx| {
            s.import.dismiss();
            cx.notify();
        });
        cx.emit(DismissEvent);
    }

    /// Done: the results are read; the next opening starts over.
    fn finish(&mut self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |s, cx| {
            s.import.close();
            cx.notify();
        });
        cx.emit(DismissEvent);
    }

    /// Types `text` into the "Look in another folder" field (the headless
    /// harness).
    #[cfg(feature = "headless")]
    pub(super) fn type_path(&mut self, text: &str, cx: &mut Context<'_, Self>) {
        self.path.update(cx, |input, cx| input.set_text(text, cx));
    }

    /// Presses Look here (the headless harness).
    #[cfg(feature = "headless")]
    pub(super) fn press_look_here(&mut self, cx: &mut Context<'_, Self>) {
        self.look_here(cx);
    }

    /// The reason shown under the field for a folder refused before it was
    /// sent (the headless harness checks).
    #[cfg(feature = "headless")]
    pub(super) fn shown_path_error(&self) -> Option<&str> {
        self.path_error.as_deref()
    }

    /// Opens the folder picker; the chosen folder fills the field and is
    /// looked at.
    fn browse(window: &mut Window, cx: &mut Context<'_, Self>) {
        let picked = pick_folder("Choose Canopy folder", cx);
        cx.spawn_in(window, async move |this, cx| {
            let Some(path) = picked.await else { return };
            this.update(cx, |this, cx| {
                let text = path.display().to_string();
                this.path.update(cx, |input, cx| input.set_text(&text, cx));
                this.look_here(cx);
            })
            .ok();
        })
        .detach();
    }

    /// Leaves for the Plugins page, where what landed in the catalog is
    /// switched on.
    fn manage_plugins(&mut self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |s, cx| {
            s.import.dismiss();
            s.open_plugins_page(None, cx);
        });
        cx.emit(DismissEvent);
    }

    fn look_here(&mut self, cx: &mut Context<'_, Self>) {
        let home = std::env::home_dir();
        match folder_root(self.path.read(cx).text(), home.as_deref()) {
            Ok(root) => {
                self.path_error = None;
                self.state
                    .update(cx, |s, cx| s.import_detect(vec![root], cx));
            }
            Err(FolderError::Empty) => {}
            Err(error) => {
                self.path_error = Some(error.to_string());
                cx.notify();
            }
        }
    }

    fn act(
        &self,
        cx: &mut Context<'_, Self>,
        f: impl FnOnce(&mut AppState, &mut Context<'_, AppState>),
    ) {
        self.state.update(cx, f);
    }

    // -- phases -----------------------------------------------------------------

    /// A progress line in a box that keeps its room.
    fn working(
        text: impl Into<SharedString>,
        detail: Option<SharedString>,
        t: &Theme,
    ) -> AnyElement {
        div()
            .min_h(px(RESERVED))
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(InlineNote::new(NoteTone::Working, text))
            .children(detail.map(|d| {
                div()
                    .pl(px(18.))
                    .mono()
                    .type_xs()
                    .text_color(t.fg_tertiary)
                    .child(d)
            }))
            .into_any_element()
    }

    fn installs(&self, window: &Window, t: &Theme, cx: &Context<'_, Self>) -> AnyElement {
        let installs = self.state.read(cx).import.installs();
        let mut column = div().w_full().flex().flex_col().gap(px(space::ITEM));
        if installs.is_empty() {
            column = column.child(
                div().h(px(168.)).child(
                    EmptyState::new(IconName::Folder, "No Canopy data found on this computer")
                        .description(
                            "fleet looked in the places Canopy keeps its data. If yours is \
                             somewhere else, enter the folder below.",
                        ),
                ),
            );
        } else {
            let rows = installs.iter().enumerate().map(|(ix, install)| {
                let notes = install
                    .notes
                    .iter()
                    .map(|n| InlineNote::new(note_tone(n.level), n.text.clone()));
                ListRow::new(("install", ix))
                    .grows(true)
                    .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                        this.act(cx, |s, cx| {
                            if let Some(install) = s.import.installs().get(ix).cloned() {
                                s.import_scan(install, cx);
                            }
                        });
                    }))
                    .child(
                        div()
                            .min_w_0()
                            .flex_1()
                            .flex()
                            .flex_col()
                            .gap(px(2.))
                            .child(
                                div()
                                    .medium()
                                    .child(SharedString::from(install.label.clone())),
                            )
                            .child(
                                div()
                                    .truncate()
                                    .mono()
                                    .type_2xs()
                                    .text_color(t.fg_tertiary)
                                    .child(SharedString::from(install.root.display().to_string())),
                            )
                            .child(
                                div()
                                    .text_color(t.fg_secondary)
                                    .child(SharedString::from(counts_text(&install.counts))),
                            )
                            .children(notes),
                    )
                    .child(
                        div().flex_none().h(px(18.)).flex().items_center().child(
                            Icon::new(IconName::ChevronRight)
                                .size(IconSize::Xs)
                                .color(t.fg_quaternary),
                        ),
                    )
            });
            column = column.child(div().mx(px(-6.)).flex().flex_col().children(rows));
        }
        let focused = self.path.focus_handle(cx).is_focused(window);
        let empty = self.path.read(cx).is_empty();
        // Why the last folder did not work: ours (not a full path) or the
        // daemon's. The list above is what was found before; it stays.
        let problem = self
            .path_error
            .clone()
            .or_else(|| self.state.read(cx).import.lookup_error().map(str::to_owned));
        column
            .children(problem.map(|text| InlineNote::new(NoteTone::Destructive, text)))
            .child(
                div()
                    .w_full()
                    .flex()
                    .flex_row()
                    .items_end()
                    .gap(px(space::INLINE))
                    .child(
                        div().min_w_0().flex_1().child(
                            Field::new(self.path.clone())
                                .label("Look in another folder")
                                .mono()
                                .focused(focused),
                        ),
                    )
                    .child(
                        Button::new("browse-import", "Browse\u{2026}")
                            .icon(IconName::Folder)
                            .size(ButtonSize::Compact)
                            .on_click(cx.listener(|_, _, window, cx| Self::browse(window, cx))),
                    )
                    .child(
                        Button::new("look-here", "Look here")
                            .size(ButtonSize::Compact)
                            .disabled(empty)
                            .on_click(cx.listener(|this, _, _, cx| this.look_here(cx))),
                    ),
            )
            .into_any_element()
    }

    fn failed(title: &'static str, message: &str) -> AnyElement {
        div()
            .min_h(px(RESERVED))
            .child(
                Notice::new(NoticeIntent::Destructive, title)
                    .body(SharedString::from(message.to_owned())),
            )
            .into_any_element()
    }

    /// The scan's problems, a few lines, and the count of the rest.
    fn plan_notes(flow: &ImportFlow) -> Option<AnyElement> {
        let notes = flow.plan_notes();
        if notes.is_empty() {
            return None;
        }
        let rest = notes.len().saturating_sub(NOTES_SHOWN);
        Some(
            div()
                .w_full()
                .flex()
                .flex_col()
                .gap(px(space::TIGHT))
                .children(
                    notes
                        .iter()
                        .take(NOTES_SHOWN)
                        .map(|n| InlineNote::new(note_tone(n.level), n.text.clone())),
                )
                .children((rest > 0).then(|| {
                    InlineNote::new(NoteTone::Info, format!("{rest} more notes from the scan"))
                }))
                .into_any_element(),
        )
    }

    fn install_line(flow: &ImportFlow, t: &Theme) -> Option<AnyElement> {
        let install = flow.install()?;
        Some(
            div()
                .flex()
                .flex_row()
                .items_baseline()
                .gap(px(space::INLINE))
                .child(
                    div()
                        .medium()
                        .child(SharedString::from(install.label.clone())),
                )
                .child(
                    div()
                        .min_w_0()
                        .truncate()
                        .mono()
                        .type_2xs()
                        .text_color(t.fg_tertiary)
                        .child(SharedString::from(install.root.display().to_string())),
                )
                .into_any_element(),
        )
    }

    // -- rows -------------------------------------------------------------------

    /// One row of the list in the current phase.
    fn row(&mut self, ix: usize, _: &mut Window, cx: &mut Context<'_, Self>) -> AnyElement {
        let t = *cx.global::<Theme>();
        let flow = &self.state.read(cx).import;
        match flow.phase() {
            ImportPhase::Choose => match flow.rows().get(ix).copied() {
                Some(FlatRow::Section(section)) => Self::section_row(section, flow, ix, cx),
                Some(FlatRow::Group { first }) => {
                    let label = flow
                        .item(first)
                        .and_then(|i| i.group.clone())
                        .unwrap_or_default();
                    ListHeader::new(("group", ix), label)
                        .depth(1)
                        .into_any_element()
                }
                Some(FlatRow::Item(item)) => flow.item(item).map_or_else(
                    || div().into_any_element(),
                    |i| Self::item_row(i, item, flow.is_selected(i), &t, cx),
                ),
                None => div().into_any_element(),
            },
            ImportPhase::Results => flow.results().get(ix).map_or_else(
                || div().into_any_element(),
                |r| Self::result_row(r, ix, &t, cx),
            ),
            _ => div().into_any_element(),
        }
    }

    fn section_row(
        section: ImportSection,
        flow: &ImportFlow,
        ix: usize,
        cx: &Context<'_, Self>,
    ) -> AnyElement {
        let stats = flow.stats(section);
        let open = !flow.is_collapsed(section);
        let mut header = ListHeader::new(("section", ix), section.label())
            .count(stats.total)
            .open(open)
            .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                this.act(cx, |s, cx| {
                    s.import.toggle_collapsed(section);
                    cx.notify();
                });
            }));
        if stats.selectable > 0 {
            header = header.trailing(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::INLINE))
                    .child(trailing(
                        format!("{} of {} selected", stats.selected, stats.selectable),
                        cx,
                    ))
                    .child(
                        Button::new(
                            ("section-all", ix),
                            if stats.all_selected() {
                                "Select none"
                            } else {
                                "Select all"
                            },
                        )
                        .variant(ButtonVariant::GhostQuiet)
                        .size(ButtonSize::Compact)
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.act(cx, |s, cx| {
                                s.import.toggle_section(section);
                                cx.notify();
                            });
                        })),
                    ),
            );
        }
        header.into_any_element()
    }

    /// An item: box, name, state marker, then what it is and what to know.
    fn item_row(
        item: &ImportItem,
        plan_ix: usize,
        ticked: bool,
        t: &Theme,
        cx: &Context<'_, Self>,
    ) -> AnyElement {
        let selectable = ImportFlow::selectable(item);
        let imported = item.state == ImportState::AlreadyImported;
        let name_ink = if selectable {
            t.fg_primary
        } else {
            t.fg_secondary
        };
        let mut name = div()
            .min_w_0()
            .truncate()
            .text_color(name_ink)
            .child(SharedString::from(item.name.clone()));
        name = if name_is_identifier(item.kind) {
            name.mono()
        } else {
            name.medium()
        };
        let marker = match item.state {
            ImportState::New => None,
            ImportState::AlreadyImported => Some(Badge::new("In fleet").muted(true)),
            ImportState::Conflict => Some(Badge::new("Conflict").tone(BadgeTone::Warning)),
            ImportState::Unavailable | ImportState::Unknown => {
                Some(Badge::new("Unavailable").muted(true))
            }
        };
        let kind_hint = matches!(
            item.kind,
            ImportItemKind::Marketplace | ImportItemKind::Plugin | ImportItemKind::McpMigration
        )
        .then(|| trailing(item.kind.label(), cx));
        let fleet_ref = item
            .fleet_ref
            .as_ref()
            .filter(|_| imported)
            .map(|r| trailing(SharedString::from(r.clone()), cx).mono());

        let mut body = div()
            .min_w_0()
            .flex_1()
            .flex()
            .flex_col()
            .gap(px(2.))
            .child(
                div()
                    .h(px(18.))
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::INLINE))
                    .child(name)
                    .children(marker)
                    .child(div().flex_1())
                    .children(kind_hint)
                    .children(fleet_ref),
            );
        for fact in ImportFlow::row_facts(item) {
            body = body.child(
                div()
                    .flex()
                    .flex_row()
                    .gap(px(space::INLINE))
                    .type_2xs()
                    .child(
                        div()
                            .flex_none()
                            .w(px(FACT_LABEL_WIDTH))
                            .text_color(t.fg_quaternary)
                            .child(SharedString::from(fact.label.to_string())),
                    )
                    .child(
                        div()
                            .min_w_0()
                            .truncate()
                            .mono()
                            .text_color(t.fg_tertiary)
                            .child(SharedString::from(fact.value.clone())),
                    ),
            );
        }
        if let Some(description) = ImportFlow::description(item) {
            body = body.child(
                div()
                    .truncate()
                    .text_color(t.fg_tertiary)
                    .child(SharedString::from(description.to_owned())),
            );
        }
        if let Some(reason) = ImportFlow::reason_to_show(item) {
            body = body.child(
                div()
                    .text_color(t.fg_tertiary)
                    .child(SharedString::from(reason.to_owned())),
            );
        }
        for note in ImportFlow::notes_in_order(item) {
            body = body.child(InlineNote::new(note_tone(note.level), note.text.clone()));
        }

        let id = item.id.clone();
        let mut row = ListRow::new(("item", plan_ix))
            .grows(true)
            .inert(!selectable);
        if selectable {
            row = row.on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                let id = id.clone();
                this.act(cx, move |s, cx| {
                    s.import.toggle(&id);
                    cx.notify();
                });
            }));
        }
        row.child(div().flex_none().w(px(16.)))
            .child(
                div()
                    .flex_none()
                    .h(px(18.))
                    .flex()
                    .items_center()
                    .child(CheckMark::new(ticked || imported).dimmed(!selectable)),
            )
            .child(body)
            .into_any_element()
    }

    /// A settled item: outcome, name, what the daemon said.
    fn result_row(
        r: &ImportItemResult,
        ix: usize,
        t: &Theme,
        cx: &Context<'_, Self>,
    ) -> AnyElement {
        let needs_setup =
            r.outcome.is_ok() && r.notes.iter().any(|n| n.level == NoteLevel::Warning);
        let mut name = div()
            .min_w_0()
            .truncate()
            .child(SharedString::from(r.name.clone()));
        name = if name_is_identifier(r.kind) {
            name.mono()
        } else {
            name.medium()
        };
        let mut body = div()
            .min_w_0()
            .flex_1()
            .flex()
            .flex_col()
            .gap(px(2.))
            .child(
                div()
                    .h(px(18.))
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::INLINE))
                    .child(name)
                    .child(trailing(r.kind.label(), cx))
                    .child(div().flex_1())
                    .children(
                        needs_setup.then(|| Badge::new("Needs setup").tone(BadgeTone::Warning)),
                    )
                    .child(
                        div()
                            .flex_none()
                            .text_color(t.fg_tertiary)
                            .child(outcome_label(r.outcome)),
                    ),
            );
        if let Some(message) = &r.message {
            let tone = if r.outcome.is_ok() {
                NoteTone::Info
            } else {
                NoteTone::Destructive
            };
            body = body.child(InlineNote::new(tone, message.clone()).mono());
        }
        for note in &r.notes {
            body = body.child(InlineNote::new(note_tone(note.level), note.text.clone()));
        }
        if let Some(text) = r.worktrees.as_ref().and_then(worktrees_text) {
            body = body.child(
                div()
                    .text_color(t.fg_tertiary)
                    .child(SharedString::from(text)),
            );
        }
        ListRow::new(("result", ix))
            .grows(true)
            .inert(true)
            .child(
                div()
                    .flex_none()
                    .h(px(18.))
                    .flex()
                    .items_center()
                    .child(StatusGlyph::new(r.outcome)),
            )
            .child(body)
            .into_any_element()
    }

    fn importing(flow: &ImportFlow, t: &Theme, cx: &Context<'_, Self>) -> AnyElement {
        let (done, total) = flow.progress();
        let current = flow.current_step();
        let recent = flow
            .recent_results(RECENT)
            .iter()
            .enumerate()
            .map(|(ix, r)| Self::result_row(r, ix, t, cx));
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::ITEM))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(px(space::INLINE))
                    .child(
                        div()
                            .type_s()
                            .tabular()
                            .child(format!("Importing {} of {total}", (done + 1).min(total))),
                    )
                    .child(ProgressBar::new(done, total))
                    .children(
                        current.map(|name| {
                            InlineNote::new(NoteTone::Working, format!("Adding {name}"))
                        }),
                    ),
            )
            .child(div().mx(px(-6.)).flex().flex_col().children(recent))
            .into_any_element()
    }
}

impl Render for ImportDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        // Re-measure the list when its rows changed shape.
        let (stamp, len) = {
            let flow = &self.state.read(cx).import;
            (flow.stamp(), flow.list_len())
        };
        if (stamp, len) != self.listed {
            self.list.reset(len);
            self.listed = (stamp, len);
        }
        let list_height: Pixels =
            (window.viewport_size().height - px(CHROME)).clamp(px(LIST_MIN), px(LIST_MAX));
        let list_element = || {
            list(self.list.clone(), cx.processor(Self::row))
                .w_full()
                .h(list_height)
        };

        let flow = &self.state.read(cx).import;
        let mut dialog = Dialog::new("Import from Canopy").width(WIDTH);
        let note = InlineNote::new(NoteTone::Info, fleet_core::plugins::ADD_NOTICE);
        let cancel = |label: &'static str| {
            Button::new("import-cancel", label)
                .size(ButtonSize::Compact)
                .on_click(cx.listener(|this, _, _, cx| this.dismiss(cx)))
        };
        match flow.phase() {
            ImportPhase::Idle | ImportPhase::Detecting => {
                dialog = dialog
                    .subtitle("Nothing in Canopy is changed. fleet copies what you select.")
                    .body(Self::working("Looking for Canopy data", None, &t))
                    .action(cancel("Cancel"));
            }
            ImportPhase::Installs => {
                dialog = dialog
                    .subtitle("Nothing in Canopy is changed. fleet copies what you select.")
                    .body(self.installs(window, &t, cx))
                    .action(cancel("Cancel"));
            }
            ImportPhase::Scanning => {
                let detail = flow
                    .install()
                    .map(|i| SharedString::from(i.root.display().to_string()));
                let what = flow.install().map_or_else(
                    || "Reading Canopy data".to_owned(),
                    |i| format!("Reading {}", i.label),
                );
                dialog = dialog
                    .subtitle("Nothing in Canopy is changed. fleet copies what you select.")
                    .body(Self::working(what, detail, &t))
                    .action(
                        Button::new("import-back", "Back")
                            .size(ButtonSize::Compact)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.act(cx, |s, cx| {
                                    s.import.back();
                                    cx.notify();
                                });
                            })),
                    );
            }
            ImportPhase::Failed(error) => {
                let (title, back) = match error.retry {
                    ImportRetry::Detect => ("Could not look for Canopy data", false),
                    ImportRetry::Scan => ("Could not read Canopy data", true),
                };
                dialog = dialog
                    .subtitle("Nothing in Canopy is changed. fleet copies what you select.")
                    .body(Self::failed(title, &error.message))
                    .action(cancel("Cancel"));
                if back {
                    dialog = dialog.action(
                        Button::new("import-back", "Back")
                            .size(ButtonSize::Compact)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.act(cx, |s, cx| {
                                    s.import.back();
                                    cx.notify();
                                });
                            })),
                    );
                }
                dialog = dialog.action(
                    Button::new("import-retry", "Retry")
                        .variant(ButtonVariant::Primary)
                        .size(ButtonSize::Compact)
                        .on_click(
                            cx.listener(|this, _, _, cx| this.act(cx, AppState::import_retry)),
                        ),
                );
            }
            ImportPhase::Choose => {
                dialog = dialog
                    .subtitle("Nothing in Canopy is changed. fleet copies what you select.")
                    .body(Self::install_line(flow, &t).unwrap_or_else(|| div().into_any_element()));
                if let Some(notes) = Self::plan_notes(flow) {
                    dialog = dialog.body(notes);
                }
                dialog = if flow.item_count() == 0 {
                    dialog.body(div().h(px(LIST_MIN)).child(
                        EmptyState::new(IconName::Folder, "Nothing to import").description(
                            "This Canopy data folder has no projects, plugins, skills or MCP \
                                 servers fleet can read.",
                        ),
                    ))
                } else {
                    dialog.body(list_element())
                };
                dialog = dialog.body(note);
                let worktrees = flow.attachable_worktrees();
                if worktrees > 0 {
                    let noun = if worktrees == 1 {
                        "worktree"
                    } else {
                        "worktrees"
                    };
                    dialog = dialog.body(
                        Checkbox::new(
                            "attach-worktrees",
                            "Also attach existing worktrees",
                            flow.attach_worktrees(),
                        )
                        .description(format!(
                            "Canopy knows of {worktrees} {noun} in the selected projects. fleet \
                             tracks them where they are and never deletes them."
                        ))
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.act(cx, |s, cx| {
                                let on = !s.import.attach_worktrees();
                                s.import.set_attach_worktrees(on);
                                cx.notify();
                            });
                        })),
                    );
                }
                let n = flow.selected_count();
                let label = format!("Import {n} {}", if n == 1 { "item" } else { "items" });
                dialog = dialog
                    .action(cancel("Cancel"))
                    .action(
                        Button::new("import-back", "Back")
                            .size(ButtonSize::Compact)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.act(cx, |s, cx| {
                                    s.import.back();
                                    cx.notify();
                                });
                            })),
                    )
                    .action(
                        Button::new("import-apply", label)
                            .variant(ButtonVariant::Primary)
                            .size(ButtonSize::Compact)
                            .disabled(n == 0)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.act(cx, AppState::import_apply);
                            })),
                    );
            }
            ImportPhase::Importing => {
                dialog = dialog
                    .subtitle("You can close this window; the import keeps running.")
                    .body(Self::importing(flow, &t, cx))
                    .action(cancel("Close"));
            }
            ImportPhase::Results => {
                let summary = flow.summary();
                let failed = summary.failed;
                let setup = flow.needs_setup();
                if failed > 0 {
                    dialog = dialog.subtitle(
                        "Try again repeats only what failed. Items already in fleet are left alone.",
                    );
                }
                dialog = dialog.body(div().type_s().child(SharedString::from(summary.text())));
                if setup > 0 {
                    let title = format!(
                        "{setup} {} setup",
                        if setup == 1 {
                            "item needs"
                        } else {
                            "items need"
                        }
                    );
                    dialog =
                        dialog.body(Notice::new(NoticeIntent::Attention, title).body(
                            "They are in fleet, but each note says what you still have to do.",
                        ));
                }
                dialog = dialog.body(list_element());
                if failed > 0 {
                    dialog = dialog.body(note);
                    dialog = dialog.action(
                        Button::new("import-again", "Try again")
                            .size(ButtonSize::Compact)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.act(cx, AppState::import_retry_failed);
                            })),
                    );
                }
                if flow.in_catalog() > 0 {
                    dialog = dialog.action(
                        Button::new("import-manage-plugins", "Manage plugins")
                            .icon(IconName::Puzzle)
                            .size(ButtonSize::Compact)
                            .on_click(cx.listener(|this, _, _, cx| this.manage_plugins(cx))),
                    );
                }
                dialog = dialog.action(
                    Button::new("import-done", "Done")
                        .variant(ButtonVariant::Primary)
                        .size(ButtonSize::Compact)
                        .on_click(cx.listener(|this, _, _, cx| this.finish(cx))),
                );
            }
        }
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.dismiss(cx)))
            .child(dialog)
    }
}
