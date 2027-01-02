//! Detail panel: the page of the selected project or worktree, or the session
//! view of the selected session. The tab bar sits above all three.

use std::fmt::Write as _;

use fleet_core::limits::{LimitKey, format_value};
use fleet_core::model::{
    CreatedVia, CreationKind, HarnessKind, HarnessRef, LineDelta, PermissionMode, PrepareStep,
    Project, ProjectSource, ProjectState, WorktreeCandidate, WorktreeCreation, WorktreeState,
    WorktreeStatus,
};
use fleet_core::pull_request::{ChecksState, MergeQueuePhase, PrGlyph, PullRequest};
use fleet_core::{Change, ProjectId, SessionId, WorktreeId, WorktreeLabel};
use gpui::{
    AnyElement, App, AppContext as _, ClickEvent, Context, Entity, InteractiveElement as _,
    IntoElement, ParentElement as _, Render, StatefulInteractiveElement as _, Styled as _,
    Subscription, Window, div, px,
};

use crate::bridge::Action;
use crate::model::{Found, Model, NodeKey, ScanPhase, SettingsSection, attachable};
use crate::state::{AppState, OverlayRequest};
use crate::theme::{TextStyle as _, Theme};
use crate::ui::{
    Badge, BadgeTone, Button, ButtonSize, ButtonVariant, CheckMark, EmptyState, Fact, FactsSection,
    Field, GlyphState, HarnessMark, Icon, IconName, IconSize, Notice, NoticeIntent, PageHeader,
    StatusGlyph, TextInput, TextInputEvent, space,
};
use crate::views::idle_agents::IdlePage;
use crate::views::interrupted::InterruptedPage;
use crate::views::scheduled::ScheduledPage;
use crate::views::settings_proxy::AccountProxyCard;
use crate::views::{SessionView, tab_bar};
use crate::{clock, format};

/// The detail view.
#[derive(Debug)]
pub struct Detail {
    pub(super) state: Entity<AppState>,
    session: Entity<SessionView>,
    /// The inline label field of the worktree page, while one is being edited.
    label: Option<LabelEdit>,
    /// The field of the limit being edited on Settings > Limits.
    limit: Option<LimitEdit>,
    /// The account proxy card of Settings > Endpoints, while it shows.
    proxy: Option<Entity<AccountProxyCard>>,
    /// The Idle Agents page's cached breakdown and list scroll.
    pub(super) idle: IdlePage,
    /// The Interrupted Sessions page's sorted rows and measured list.
    pub(super) interrupted: InterruptedPage,
    /// The Scheduled page's sorted rows and measured list.
    pub(super) scheduled: ScheduledPage,
    _observe: Subscription,
}

/// The field of one limit on Settings > Limits and what it listens to.
#[derive(Debug)]
struct LimitEdit {
    key: LimitKey,
    input: Entity<TextInput>,
    _events: Subscription,
}

/// The label field of one worktree's page and what it listens to.
#[derive(Debug)]
struct LabelEdit {
    worktree: WorktreeId,
    input: Entity<TextInput>,
    _events: Subscription,
}

impl Detail {
    /// Creates the detail panel over `state`.
    pub fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let session = cx.new(|cx| SessionView::new(state.clone(), cx));
        let observe = cx.observe(&state, |this, state, cx| {
            // The selection may have moved (a click, a key, a tab): open the
            // transcript it points at and drop the old one.
            if state.update(cx, AppState::sync_session) {
                cx.notify();
            }
            // A scan result belongs to the page it was asked on.
            state.update(cx, |s, _| s.sync_scan());
            cx.notify();
            let _ = this;
        });
        Self {
            state,
            session,
            label: None,
            limit: None,
            proxy: None,
            idle: IdlePage::default(),
            interrupted: InterruptedPage::default(),
            scheduled: ScheduledPage::default(),
            _observe: observe,
        }
    }

    /// The open limit field (the headless harness types into it).
    #[must_use]
    pub fn limit_input(&self) -> Option<&Entity<TextInput>> {
        self.limit.as_ref().map(|edit| &edit.input)
    }

    fn limit_text(&self, cx: &App) -> String {
        self.limit
            .as_ref()
            .map(|edit| edit.input.read(cx).text().to_owned())
            .unwrap_or_default()
    }

    /// Saves the limit field: the state checks the text, sends a change that
    /// passes, and keeps the field open with the reason otherwise.
    fn commit_limit(&mut self, cx: &mut Context<'_, Self>) {
        let text = self.limit_text(cx);
        self.state.update(cx, |s, cx| s.submit_limit(&text, cx));
    }

    fn cancel_limit(&mut self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, AppState::cancel_limit_edit);
    }

    fn limit_changed(&mut self, cx: &mut Context<'_, Self>) {
        let text = self.limit_text(cx);
        self.state
            .update(cx, |s, cx| s.limit_draft_changed(&text, cx));
    }

    /// Keeps the limit field in step with the state: made when a limit's
    /// pencil was pressed while Settings > Limits shows, dropped when that
    /// stopped being so (saved, cancelled, or the page or section changed).
    fn sync_limit_field(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        let app = self.state.read(cx);
        let showing = app.settings_page_open() && app.settings.section == SettingsSection::Limits;
        let wanted = app.settings.limits.editing().filter(|_| showing);
        let Some(key) = wanted else {
            self.limit = None;
            return;
        };
        if self.limit.as_ref().is_some_and(|edit| edit.key == key) {
            return;
        }
        let start = app
            .settings
            .limits
            .entry(key)
            .map(crate::model::limits::shown_value)
            .unwrap_or_default();
        let input = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_text(&start, cx);
            input.select_all_text(cx);
            input
        });
        let events = cx.subscribe(&input, |this, _, event: &TextInputEvent, cx| match event {
            TextInputEvent::Submit => this.commit_limit(cx),
            TextInputEvent::Cancel => this.cancel_limit(cx),
            TextInputEvent::Changed => this.limit_changed(cx),
        });
        window.focus(&gpui::Focusable::focus_handle(input.read(cx), cx), cx);
        self.limit = Some(LimitEdit {
            key,
            input,
            _events: events,
        });
    }

    /// Keeps the account proxy card in step with the page: made while
    /// Settings > Endpoints shows and the daemon has the connection, dropped
    /// when that stops being so.
    fn sync_proxy_card(&mut self, cx: &mut Context<'_, Self>) {
        let app = self.state.read(cx);
        let showing = app.settings_page_open()
            && app.settings.section == SettingsSection::Endpoints
            && app.settings.endpoints.proxy().supported();
        if !showing {
            self.proxy = None;
        } else if self.proxy.is_none() {
            let state = self.state.clone();
            let card = cx.new(|cx| AccountProxyCard::new(state, cx));
            #[cfg(feature = "headless")]
            super::settings_proxy::headless::register(&card, cx);
            self.proxy = Some(card);
        }
    }

    /// The limit field as the row shows it: the box, its bounds and default
    /// (or why the text would be refused), **Save** and **Cancel**.
    fn limit_editor(&self, window: &Window, cx: &mut Context<'_, Self>) -> Option<AnyElement> {
        let edit = self.limit.as_ref()?;
        let focused = gpui::Focusable::focus_handle(edit.input.read(cx), cx).is_focused(window);
        let model = &self.state.read(cx).settings.limits;
        let hint = model.entry(edit.key).map(|e| {
            format!(
                "{}, default {}",
                crate::model::limits::bounds(e),
                format_value(e.unit, e.default)
            )
        });
        let error = model.draft_error().map(str::to_owned);
        let busy = model.is_saving();
        let save = Button::new("save-limit", "Save")
            .size(ButtonSize::Compact)
            .variant(ButtonVariant::Primary)
            .disabled(busy || error.is_some())
            .on_click(cx.listener(|this, _, _, cx| this.commit_limit(cx)));
        let cancel = Button::new("cancel-limit", "Cancel")
            .size(ButtonSize::Compact)
            .variant(ButtonVariant::Ghost)
            .on_click(cx.listener(|this, _, _, cx| this.cancel_limit(cx)));
        let mut field = Field::new(edit.input.clone())
            .focused(focused)
            .error(error)
            .trailing(
                div()
                    .flex()
                    .flex_row()
                    .gap(px(space::TIGHT))
                    .child(save)
                    .child(cancel),
            );
        if let Some(hint) = hint {
            field = field.description(hint);
        }
        Some(div().w(px(300.)).child(field).into_any_element())
    }

    /// The open label field (the headless harness types into it).
    #[must_use]
    pub fn label_input(&self) -> Option<&Entity<TextInput>> {
        self.label.as_ref().map(|edit| &edit.input)
    }

    /// Saves the label field: the text is checked here (a refusal keeps the
    /// field open with the reason), and an unchanged one sends nothing. The
    /// new title shows once the daemon has accepted it and says so; until
    /// then, and if it refuses, the page keeps the old one.
    fn commit_label(&mut self, worktree: WorktreeId, cx: &mut Context<'_, Self>) {
        let text = self
            .label
            .as_ref()
            .map(|edit| edit.input.read(cx).text().to_owned())
            .unwrap_or_default();
        let parsed = WorktreeLabel::parse(&text);
        self.state.update(cx, |s, cx| {
            match parsed {
                Err(why) => s.fail_on_page(format!("The label was not saved: {why}.")),
                Ok(next) => {
                    let current = s
                        .model
                        .worktree(worktree)
                        .and_then(|n| n.worktree.label.clone());
                    s.labelling = None;
                    if next != current {
                        let label =
                            next.map_or(Change::Reset, |l| Change::Set(l.as_str().to_owned()));
                        s.act(Action::SetWorktreeLabel { worktree, label }, cx);
                    }
                }
            }
            cx.notify();
        });
    }

    fn cancel_label(&mut self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |s, cx| {
            s.labelling = None;
            cx.notify();
        });
    }

    /// Keeps the label field in step with what the state asks for: made when
    /// the pencil was pressed on the selected worktree, dropped when that
    /// stopped being so (saved, cancelled, or the selection moved).
    fn sync_label_field(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        let app = self.state.read(cx);
        let selected = match app.model.selection() {
            Some(NodeKey::Worktree(id)) => Some(id),
            _ => None,
        };
        let wanted = app.labelling.filter(|id| Some(*id) == selected);
        let current = wanted
            .and_then(|id| app.model.worktree(id))
            .and_then(|n| n.worktree.label.as_ref().map(|l| l.as_str().to_owned()))
            .unwrap_or_default();
        if app.labelling.is_some() && wanted.is_none() {
            self.state.update(cx, |s, _| s.labelling = None);
        }
        let Some(id) = wanted else {
            self.label = None;
            return;
        };
        if self.label.as_ref().is_some_and(|edit| edit.worktree == id) {
            return;
        }
        let input = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_placeholder("Label (optional)", cx);
            input.set_text(&current, cx);
            input.select_all_text(cx);
            input
        });
        let events = cx.subscribe(
            &input,
            move |this, _, event: &TextInputEvent, cx| match event {
                TextInputEvent::Submit => this.commit_label(id, cx),
                TextInputEvent::Cancel => this.cancel_label(cx),
                TextInputEvent::Changed => {}
            },
        );
        window.focus(&gpui::Focusable::focus_handle(input.read(cx), cx), cx);
        self.label = Some(LabelEdit {
            worktree: id,
            input,
            _events: events,
        });
    }

    /// The session view.
    #[must_use]
    pub const fn session_view(&self) -> &Entity<SessionView> {
        &self.session
    }

    /// Focuses the open session's composer.
    pub fn focus_composer(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.session
            .update(cx, |v, cx| v.focus_composer(window, cx));
    }

    /// A tab was clicked: select its session (the sidebar follows).
    pub fn select_tab(&mut self, id: SessionId, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |state, cx| {
            state.select_session(id);
            cx.notify();
        });
    }
}

/// The header, facts and notices of one selected node.
type Page = Vec<AnyElement>;

/// `"awaiting approval"` -> `"Awaiting approval"`: headers are sentence case.
pub(super) fn sentence(label: &str) -> String {
    let mut chars = label.chars();
    chars
        .next()
        .map(|c| c.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

/// Ahead and behind the upstream. Without one (no tracking branch, a
/// detached head, a rebase in progress) there is nothing to be in sync with.
fn divergence_text(s: &WorktreeStatus) -> String {
    if s.upstream.is_none() || s.missing {
        return "-".to_owned();
    }
    match (s.ahead, s.behind) {
        (0, 0) => "In sync".to_owned(),
        (a, 0) => format!("{a} ahead"),
        (0, b) => format!("{b} behind"),
        (a, b) => format!("{a} ahead, {b} behind"),
    }
}

/// The non-zero counts of the working tree, or `"Clean"`. A missing checkout
/// has no current counts.
fn changes_text(s: &WorktreeStatus) -> String {
    if s.missing {
        return "-".to_owned();
    }
    let parts: Vec<String> = [
        (s.staged, "staged"),
        (s.unstaged, "unstaged"),
        (s.untracked, "untracked"),
        (s.conflicted, "conflicted"),
    ]
    .into_iter()
    .filter(|&(n, _)| n > 0)
    .map(|(n, what)| format!("{n} {what}"))
    .collect();
    if parts.is_empty() {
        "Clean".to_owned()
    } else {
        parts.join(", ")
    }
}

#[derive(Debug, PartialEq, Eq)]
struct DiffParts {
    added: Option<String>,
    removed: Option<String>,
    files: Option<String>,
}

/// Formats only non-zero parts of one diff delta.
fn diff_delta_parts(delta: LineDelta) -> Option<DiffParts> {
    let parts = DiffParts {
        added: (delta.added > 0).then(|| format!("+{}", format::int(u64::from(delta.added)))),
        removed: (delta.removed > 0)
            .then(|| format!("\u{2212}{}", format::int(u64::from(delta.removed)))),
        files: (delta.files > 0).then(|| {
            format!(
                "{}{} {}",
                if delta.added > 0 || delta.removed > 0 {
                    "· "
                } else {
                    ""
                },
                format::int(u64::from(delta.files)),
                if delta.files == 1 { "file" } else { "files" }
            )
        }),
    };
    (parts.added.is_some() || parts.removed.is_some() || parts.files.is_some()).then_some(parts)
}

/// Renders a split delta in the standard Fact value style, with semantic ink
/// for added and removed lines.
fn diff_value(parts: DiffParts, theme: &Theme) -> AnyElement {
    let mut row = div()
        .flex()
        .flex_row()
        .items_center()
        .justify_end()
        .gap(px(space::TIGHT));
    if let Some(added) = parts.added {
        row = row.child(
            div()
                .flex_none()
                .type_xs()
                .tabular()
                .text_color(theme.fg_success)
                .child(added),
        );
    }
    if let Some(removed) = parts.removed {
        row = row.child(
            div()
                .flex_none()
                .type_xs()
                .tabular()
                .text_color(theme.fg_destructive)
                .child(removed),
        );
    }
    if let Some(files) = parts.files {
        row = row.child(
            div()
                .flex_none()
                .type_xs()
                .tabular()
                .text_color(theme.fg_secondary)
                .child(files),
        );
    }
    row.into_any_element()
}

/// A fact for one delta: its split value, or `None` when nothing changed.
fn diff_fact(label: &'static str, delta: LineDelta, theme: &Theme) -> Fact {
    match diff_delta_parts(delta) {
        Some(parts) => Fact::element(label, diff_value(parts, theme)),
        None => Fact::new(label, "None"),
    }
}

pub(super) fn harness_text(harness: &HarnessRef) -> String {
    let kind = match harness.kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "acp",
        HarnessKind::Fake => "fake",
    };
    match &harness.agent {
        Some(agent) => format!("{kind} ({agent})"),
        None => kind.to_owned(),
    }
}

const fn permission_text(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::Ask => "Ask",
        PermissionMode::AcceptEdits => "Accept edits",
        PermissionMode::Plan => "Plan (read-only)",
        PermissionMode::FullAccess => "Full access",
    }
}

fn worktree_state_text(state: &WorktreeState) -> &'static str {
    match state {
        WorktreeState::Creating { .. } => "Creating",
        WorktreeState::Ready => "Ready",
        WorktreeState::Removing { .. } => "Removing",
        WorktreeState::Archived => "Archived",
        WorktreeState::Failed { .. } => "Failed",
    }
}

fn count_fact(label: &'static str, n: u32) -> Fact {
    Fact::new(label, format::int(u64::from(n)))
}

fn sessions_section(counts: &crate::model::Counts) -> FactsSection {
    FactsSection::new("Sessions")
        .fact(count_fact("Total", counts.total))
        .fact(count_fact("Live", counts.live))
        .fact(count_fact("Running", counts.running))
        .fact(count_fact("Needs you", counts.attention))
}

fn open(
    state: &Entity<AppState>,
    request: OverlayRequest,
) -> impl Fn(&ClickEvent, &mut Window, &mut gpui::App) + 'static {
    let state = state.clone();
    move |_, _, cx| {
        state.update(cx, |s, cx| {
            s.overlay = Some(request);
            cx.notify();
        });
    }
}

fn goto(
    state: &Entity<AppState>,
    key: NodeKey,
) -> impl Fn(&ClickEvent, &mut Window, &mut gpui::App) + 'static {
    let state = state.clone();
    move |_, _, cx| {
        state.update(cx, |s, cx| {
            s.model.select_key(key);
            s.reveal = true;
            cx.notify();
        });
    }
}

/// Most worktrees a project page lists; the sidebar has the rest.
const LISTED_WORKTREES: usize = 50;

/// Most existing worktrees a project page lists.
const LISTED_CANDIDATES: usize = 50;

fn candidate_label(c: &WorktreeCandidate) -> String {
    match (&c.branch, &c.head) {
        (Some(branch), _) => branch.to_string(),
        (None, Some(head)) => format!("detached {}", head.chars().take(7).collect::<String>()),
        (None, None) => "detached".to_owned(),
    }
}

/// The button that asks for a scan. The only thing on this page that does.
fn scan_button(
    project: ProjectId,
    state: &Entity<AppState>,
    label: &'static str,
    scanning: bool,
) -> Button {
    let state = state.clone();
    Button::new(("scan-worktrees", 0usize), label)
        .size(ButtonSize::Compact)
        .variant(ButtonVariant::Secondary)
        .disabled(scanning)
        .on_click(move |_: &ClickEvent, _: &mut Window, cx: &mut gpui::App| {
            state.update(cx, |s, cx| s.scan_project(project, cx));
        })
}

/// One scan result: its branch, its path, and either a box to pick it with
/// or the reason it cannot be attached.
fn scan_row(
    ix: usize,
    c: &WorktreeCandidate,
    picked: bool,
    state: &Entity<AppState>,
    t: &Theme,
) -> Fact {
    let marker: AnyElement = if c.tracked.is_some() {
        Badge::new("Attached").muted(true).into_any_element()
    } else if c.unverified {
        Badge::new("Can't be checked").into_any_element()
    } else if c.prunable {
        Badge::new("Missing")
            .tone(BadgeTone::Warning)
            .into_any_element()
    } else {
        CheckMark::new(picked).into_any_element()
    };
    let value = div()
        .min_w_0()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(space::GROUP))
        .child(
            div()
                .min_w_0()
                .truncate()
                .type_xs()
                .mono()
                .text_color(t.fg_tertiary)
                .child(c.path.display().to_string()),
        )
        .child(div().flex_none().child(marker));
    let fact = Fact::element(candidate_label(c), value).mono_label();
    if !attachable(c) {
        return fact;
    }
    let state = state.clone();
    let path = c.path.clone();
    fact.on_click(
        ("scan-row", ix),
        move |_: &ClickEvent, _: &mut Window, cx: &mut gpui::App| {
            state.update(cx, |s, cx| s.toggle_scan_result(&path, cx));
        },
    )
}

/// The "Existing worktrees" section. Nothing is looked up until the user
/// presses the scan button; the results then list what the project's own
/// repository has, flag what fleet already tracks, and let the user attach
/// the picked rows or all of them.
fn existing_section(
    p: &Project,
    phase: &ScanPhase,
    state: &Entity<AppState>,
    t: &Theme,
) -> FactsSection {
    let id = p.id;
    let mut section = FactsSection::new("Existing worktrees");
    if p.local_repo.is_none() {
        section = section.fact(Fact::new(
            "Your repository",
            "Not set (`fleet project set-repo`)",
        ));
    } else {
        match phase {
            ScanPhase::Idle | ScanPhase::Failed(_) => {
                section = section.fact(Fact::element(
                    "Your repository",
                    scan_button(id, state, "Scan for existing worktrees", false),
                ));
            }
            ScanPhase::Scanning => {
                section = section.fact(Fact::element(
                    "Scanning your repository",
                    scan_button(id, state, "Scan for existing worktrees", true),
                ));
            }
            ScanPhase::Found(found) => {
                for (ix, c) in found
                    .candidates()
                    .iter()
                    .take(LISTED_CANDIDATES)
                    .enumerate()
                {
                    section = section.fact(scan_row(ix, c, found.is_picked(&c.path), state, t));
                }
                if found.candidates().len() > LISTED_CANDIDATES {
                    section = section.fact(Fact::new(
                        format!("{} more", found.candidates().len() - LISTED_CANDIDATES),
                        "Attach all takes them too",
                    ));
                }
                let attachable_count = found.attachable_count();
                section = if found.candidates().is_empty() {
                    section.fact(Fact::new("Your repository", "No worktrees found"))
                } else if attachable_count == 0 {
                    section.fact(Fact::new(
                        "Nothing to attach",
                        "No worktrees are available to attach.",
                    ))
                } else {
                    let picked = found.picked_count();
                    let (selected, all) = (state.clone(), state.clone());
                    section.fact(Fact::element(
                        format!("{attachable_count} not attached"),
                        div()
                            .flex()
                            .flex_row()
                            .items_center()
                            .gap(px(space::GROUP))
                            .child(
                                Button::new(
                                    "attach-selected",
                                    format!("Attach selected ({picked})"),
                                )
                                .size(ButtonSize::Compact)
                                .variant(ButtonVariant::Secondary)
                                .disabled(picked == 0)
                                .on_click(
                                    move |_: &ClickEvent, _: &mut Window, cx: &mut gpui::App| {
                                        selected.update(cx, |s, cx| {
                                            let paths = s
                                                .scan
                                                .found()
                                                .map(Found::picked_paths)
                                                .unwrap_or_default();
                                            s.attach_scanned(id, paths, cx);
                                        });
                                    },
                                ),
                            )
                            .child(
                                Button::new(
                                    "attach-all",
                                    format!("Attach all ({attachable_count})"),
                                )
                                .size(ButtonSize::Compact)
                                .variant(ButtonVariant::Secondary)
                                .on_click(
                                    move |_: &ClickEvent, _: &mut Window, cx: &mut gpui::App| {
                                        all.update(cx, |s, cx| {
                                            let paths = s
                                                .scan
                                                .found()
                                                .map(Found::attachable_paths)
                                                .unwrap_or_default();
                                            s.attach_scanned(id, paths, cx);
                                        });
                                    },
                                ),
                            ),
                    ))
                };
                section = section.fact(Fact::element(
                    "Your repository",
                    scan_button(id, state, "Scan again", false),
                ));
            }
        }
    }
    section.fact(Fact::element(
        "A worktree somewhere else",
        Button::new("open-existing-worktree", "Open existing worktree\u{2026}")
            .size(ButtonSize::Compact)
            .variant(ButtonVariant::Secondary)
            .on_click(open(state, OverlayRequest::AttachWorktree(id))),
    ))
}

/// Longest label a list row shows before it is cut (a fact's label does not
/// shrink, so a long one would push the branch and state out of the row).
const LISTED_LABEL_CHARS: usize = 40;

/// `text`, cut to `max` characters with an ellipsis.
fn shorten(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let head: String = text.chars().take(max.saturating_sub(1)).collect();
    format!("{}\u{2026}", head.trim_end())
}

/// One row of a project page's worktree list: the branch (an identifier, so
/// mono) with the state beside it; a worktree with a label is listed by that
/// label, its branch following in mono before the state.
fn worktree_fact(node: &crate::model::WorktreeNode, summary: &str, t: &Theme) -> Fact {
    match node.secondary_branch() {
        None => Fact::new(node.title().to_owned(), summary.to_owned()).mono_label(),
        Some(branch) => Fact::element(
            shorten(node.title(), LISTED_LABEL_CHARS),
            div()
                .min_w_0()
                .flex()
                .flex_row()
                .items_center()
                .gap(px(space::INLINE))
                .child(
                    div()
                        .min_w_0()
                        .truncate()
                        .type_xs()
                        .mono()
                        .text_color(t.fg_tertiary)
                        .child(branch.to_owned()),
                )
                .child(
                    div()
                        .flex_none()
                        .type_xs()
                        .text_color(t.fg_secondary)
                        .child(summary.to_owned()),
                ),
        ),
    }
}

fn project_page(
    model: &Model,
    id: fleet_core::ProjectId,
    state: &Entity<AppState>,
    scan: &ScanPhase,
    error: Option<String>,
    t: &Theme,
) -> Option<Page> {
    let p = model.project(id)?;
    let counts = model.project_counts(id);
    let (kind, location) = match &p.source {
        ProjectSource::Local { path } => ("Local", path.display().to_string()),
        ProjectSource::Remote { url } => ("Remote", url.clone()),
    };
    if !p.is_ready() {
        return Some(unready_project_page(p, &location, state, error));
    }
    let mut worktrees = FactsSection::new("Worktrees");
    let total = model.project_worktree_count(id);
    for (ix, node) in model
        .project_worktrees(id)
        .take(LISTED_WORKTREES)
        .enumerate()
    {
        let w = &node.worktree;
        let sessions = model.worktree_counts(w.id);
        let mut summary = vec![worktree_state_text(&w.state).to_owned()];
        if w.origin.is_attached() {
            summary.push("Attached".to_owned());
        }
        if node
            .status
            .as_ref()
            .is_some_and(|s| s.staged + s.unstaged + s.untracked + s.conflicted > 0)
        {
            summary.push("Changes".to_owned());
        }
        summary.push(format!("{} sessions", sessions.total));
        worktrees = worktrees.fact(
            worktree_fact(node, &summary.join(" · "), t)
                .on_click(("worktree", ix), goto(state, NodeKey::Worktree(w.id))),
        );
    }
    if total > LISTED_WORKTREES {
        worktrees = worktrees.fact(Fact::new(
            format!("{} more", total - LISTED_WORKTREES),
            "Find them in the sidebar",
        ));
    }
    let mut page = vec![
        PageHeader::new(p.name.to_string())
            .leading(Icon::new(IconName::Repo).size(IconSize::Xl))
            .state(kind)
            .action(
                Button::new("project-plugins", "Plugins")
                    .icon(IconName::Puzzle)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Secondary)
                    .on_click(open(state, OverlayRequest::ProjectPlugins(id))),
            )
            .action(
                Button::new("new-worktree", "New worktree")
                    .icon(IconName::GitBranch)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Secondary)
                    .on_click(open(state, OverlayRequest::NewWorktree(id))),
            )
            .into_any_element(),
    ];
    if let Some(error) = error {
        page.push(super::action_error::notice(error, state).into_any_element());
    }
    if total > 0 {
        page.push(worktrees.into_any_element());
    }
    if let ScanPhase::Failed(message) = scan {
        page.push(
            Notice::new(NoticeIntent::Destructive, "Scan failed")
                .body(message.clone())
                .trailing({
                    let state = state.clone();
                    Button::icon_only("dismiss-scan-error", IconName::X)
                        .variant(ButtonVariant::GhostQuiet)
                        .tooltip(Some("Dismiss"))
                        .on_click(move |_, _, cx| {
                            state.update(cx, |s, cx| {
                                s.scan.leave();
                                cx.notify();
                            });
                        })
                })
                .into_any_element(),
        );
    }
    page.push(existing_section(p, scan, state, t).into_any_element());
    let mut repository = FactsSection::new("Repository");
    if let Some(repo) = &p.local_repo {
        repository = repository.fact(
            Fact::new("Your checkout", repo.display().to_string())
                .mono()
                .stacked(),
        );
    }
    page.push(
        repository
            .fact(Fact::new("Source", location).mono().stacked())
            .fact(
                Fact::new("Mirror", p.mirror_path.display().to_string())
                    .mono()
                    .stacked(),
            )
            .fact(Fact::new("Default branch", p.default_branch.to_string()).mono())
            .fact(Fact::new("Created", format::utc(p.created_at)))
            .into_any_element(),
    );
    page.push(sessions_section(&counts).into_any_element());
    page.push(
        FactsSection::new("Identity")
            .fact(Fact::new("Id", p.id.to_string()).mono())
            .fact(Fact::new("Slug", p.slug.as_str().to_owned()).mono())
            .into_any_element(),
    );
    Some(page)
}

/// What a preparing project's notice says under its title: what to expect,
/// after the note the daemon attached (a seed it could not use, say).
fn preparing_body(note: Option<&str>) -> String {
    const EXPECT: &str = "Worktrees and sessions are available when it is done.";
    match note {
        Some(note) => format!("{note} {EXPECT}"),
        None => EXPECT.to_owned(),
    }
}

/// The page of a project whose mirror is being made, or could not be: the
/// state and what can be done about it, and the little that is known.
fn unready_project_page(
    p: &Project,
    location: &str,
    state: &Entity<AppState>,
    error: Option<String>,
) -> Page {
    let (label, notice) = match &p.state {
        ProjectState::Failed { reason } => {
            let id = p.id;
            let retry = state.clone();
            (
                "Failed",
                Notice::new(NoticeIntent::Destructive, "Could not prepare the project")
                    .body(reason.clone())
                    .trailing(
                        div()
                            .flex_none()
                            .flex()
                            .flex_row()
                            .gap(px(space::INLINE))
                            .child(
                                Button::new("remove-project", "Remove")
                                    .size(ButtonSize::Compact)
                                    .variant(ButtonVariant::GhostDestructive)
                                    .on_click(open(state, OverlayRequest::RemoveProject(id))),
                            )
                            .child(
                                Button::new("retry-project", "Retry")
                                    .icon(IconName::RotateCcw)
                                    .size(ButtonSize::Compact)
                                    .variant(ButtonVariant::Secondary)
                                    .on_click(move |_: &ClickEvent, _: &mut Window, cx: &mut gpui::App| {
                                        retry.update(cx, |s, cx| s.act(Action::RetryProject(id), cx));
                                    }),
                            ),
                    ),
            )
        }
        ProjectState::Preparing { step, note } => (
            "Preparing",
            Notice::new(
                NoticeIntent::Neutral,
                match step {
                    PrepareStep::Queued => "Waiting to start",
                    PrepareStep::Seeding => "Copying from your local clone",
                    PrepareStep::Cloning | PrepareStep::Other => "Making fleet's copy",
                },
            )
            .body(preparing_body(note.as_deref()))
            .trailing(Icon::new(IconName::LoaderCircle).spin()),
        ),
        ProjectState::Ready => ("Ready", Notice::new(NoticeIntent::Positive, "Ready")),
        ProjectState::Unknown => (
            "Unknown",
            Notice::new(
                NoticeIntent::Neutral,
                "This project is in a state this version of fleet does not know",
            ),
        ),
    };
    let mut page: Page = vec![
        PageHeader::new(p.name.to_string())
            .leading(Icon::new(IconName::Repo).size(IconSize::Xl))
            .state(label)
            .into_any_element(),
    ];
    if let Some(error) = error {
        page.push(super::action_error::notice(error, state).into_any_element());
    }
    page.push(notice.into_any_element());
    page.push(
        FactsSection::new("Repository")
            .fact(Fact::new("Source", location.to_owned()).mono().stacked())
            .into_any_element(),
    );
    page.push(
        FactsSection::new("Identity")
            .fact(Fact::new("Id", p.id.to_string()).mono())
            .fact(Fact::new("Slug", p.slug.as_str().to_owned()).mono())
            .into_any_element(),
    );
    page
}

fn worktree_page(
    model: &Model,
    id: fleet_core::WorktreeId,
    state: &Entity<AppState>,
    error: Option<String>,
    editor: Option<AnyElement>,
    theme: &Theme,
    cx: &App,
) -> Option<Page> {
    let node = model.worktree(id)?;
    let w = &node.worktree;
    let counts = model.worktree_counts(id);
    let project = model
        .project(w.project_id)
        .map_or_else(|| w.project_id.to_string(), |p| p.name.to_string());
    let refresh = {
        let state = state.clone();
        move |_: &ClickEvent, _: &mut Window, cx: &mut gpui::App| {
            state.update(cx, |s, cx| s.act(Action::RefreshWorktree(id), cx));
        }
    };
    let rename = {
        let state = state.clone();
        move |_: &ClickEvent, _: &mut Window, cx: &mut gpui::App| {
            state.update(cx, |s, cx| {
                s.labelling = Some(id);
                cx.notify();
            });
        }
    };
    // The label is the title and the branch the line under it; without one the
    // branch is the title. While the field is open the branch stays in view
    // either way, so it is clear what is being named.
    let mut header = PageHeader::new(node.title().to_owned())
        .leading(Icon::new(IconName::GitBranch).size(IconSize::Xl))
        .actions_above()
        .state(worktree_state_text(&w.state))
        .description(project);
    if let Some(field) = editor {
        header = header.title_slot(field).secondary(node.branch().to_owned());
    } else if let Some(branch) = node.secondary_branch() {
        header = header.secondary(branch.to_owned());
    }
    let mut page: Page = vec![
        header
            .title_action(
                Button::icon_only("label-worktree", IconName::Pencil)
                    .variant(ButtonVariant::Ghost)
                    .on_click(rename),
            )
            .action(
                Button::icon_only("refresh-status", IconName::RefreshCw)
                    .variant(ButtonVariant::Ghost)
                    .on_click(refresh),
            )
            .action(super::open_in::button(state, id, cx))
            .action(if w.origin.is_attached() {
                // The checkout is the user's: nothing here deletes it.
                Button::new("detach-worktree", "Detach")
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Secondary)
                    .on_click(open(state, OverlayRequest::DetachWorktree(id)))
            } else {
                Button::new("remove-worktree", "Remove")
                    .icon(IconName::Trash2)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::GhostDestructive)
                    .on_click(open(state, OverlayRequest::RemoveWorktree(id)))
            })
            .action(
                Button::new("new-session", "New session")
                    .disabled(node.session_disabled_reason().is_some())
                    .tooltip(node.session_disabled_reason().map(str::to_owned))
                    .icon(IconName::Plus)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Secondary)
                    // Not a dispatched action: that follows the keyboard focus,
                    // which may be nowhere, and the click would do nothing.
                    .on_click({
                        let state = state.clone();
                        move |_: &ClickEvent, _: &mut Window, cx: &mut gpui::App| {
                            state.update(cx, AppState::request_new_session);
                        }
                    }),
            )
            .into_any_element(),
    ];
    if let Some(feedback) = node.lifecycle_notice() {
        let notice = match feedback {
            crate::model::WorktreeNotice::Working { title, body } => {
                let mut notice = Notice::new(NoticeIntent::Neutral, title)
                    .trailing(StatusGlyph::new(GlyphState::Running));
                if let Some(body) = body {
                    notice = notice.body(body);
                }
                notice
            }
            crate::model::WorktreeNotice::Failed(reason) if !w.origin.is_attached() => {
                Notice::new(NoticeIntent::Destructive, "Worktree failed").body(format!(
                    "{reason}. To remove it, run fleet wt rm {id}, with --force if files are left at the path."
                ))
            }
            crate::model::WorktreeNotice::Failed(reason) => {
                Notice::new(NoticeIntent::Destructive, "Worktree failed").body(reason.to_owned())
            }
        };
        page.push(notice.into_any_element());
    }
    let refused = error.is_some() && state.read(cx).start_refused_missing();
    if let Some(error) = error {
        page.push(super::action_error::notice(error, state).into_any_element());
    }
    if !refused && node.status.as_ref().is_some_and(|s| s.missing) {
        page.push(
            Notice::new(NoticeIntent::Attention, "Checkout not available")
                .body(
                    "Fleet can't use this folder. Check that it is there, that it is still a worktree of this project and that Fleet may open it, then refresh. Fleet does not touch your repository.",
                )
                .into_any_element(),
        );
    }
    let mut git = FactsSection::new("Git");
    // Mid-rebase HEAD is detached: lead with the branch it returns to.
    if let Some(branch) = node.status.as_ref().and_then(|s| s.rebasing.as_ref()) {
        git = git.fact(Fact::new("Rebasing", branch.to_string()).mono());
    }
    let effective = node
        .status
        .as_ref()
        .and_then(|s| s.diff.as_ref())
        .map(|diff| diff.base.as_str())
        .filter(|base| !base.is_empty());
    let base_text = match w.base_branch.as_deref() {
        Some(branch) => format!("{branch} (tracked)"),
        None => effective.map_or_else(
            || "Not observed yet".to_owned(),
            |base| format!("{base} (default)"),
        ),
    };
    let long_base = base_text.len() > 64;
    let mut base = Fact::new("Base", base_text).mono();
    if long_base {
        base = base.stacked();
    }
    git = git.fact(base);
    if let (Some(tracked), Some(actual)) = (w.base_branch.as_deref(), effective)
        && actual != tracked
        && actual.strip_prefix("origin/") != Some(tracked)
    {
        git = git.fact(Fact::new("Diff base", actual.to_owned()).mono());
    }
    if let Some(s) = &node.status {
        git = git
            .fact(Fact::new("Head", s.head.as_deref().unwrap_or("-").to_owned()).mono())
            .fact(Fact::new("Upstream", s.upstream.as_deref().unwrap_or("-").to_owned()).mono())
            .fact(Fact::new("Ahead and behind", divergence_text(s)))
            .fact(Fact::new("Changes", changes_text(s)));
        if let Some(diff) = &s.diff {
            if diff.base.is_empty() {
                git = git.fact(
                    Fact::new("Committed", "No base branch")
                        .note("No base branch was found, so nothing is measured as committed."),
                );
            } else {
                git = git.fact(
                    diff_fact("Committed", diff.committed, theme)
                        .note(format!("Since {}", diff.base)),
                );
            }

            let uncommitted = if diff.untracked_capped && diff.uncommitted == LineDelta::default() {
                Fact::new("Uncommitted", "Incomplete")
            } else {
                let fact = diff_fact("Uncommitted", diff.uncommitted, theme);
                if diff.untracked_capped {
                    fact.note("At least: the count is incomplete")
                } else {
                    fact
                }
            };
            git = git.fact(uncommitted);
        }
    }
    page.push(git.into_any_element());
    if let Some(section) = pull_request_section(node, cx) {
        page.push(section.into_any_element());
    }
    page.push(creation_origin_section(node, model, state, cx).into_any_element());
    if node.status.is_none() {
        page.push(
            Notice::new(NoticeIntent::Neutral, "Git status not observed yet").into_any_element(),
        );
    }
    page.push(sessions_section(&counts).into_any_element());
    let mut details = FactsSection::new("Details").fact(
        Fact::new("Path", w.path.display().to_string())
            .mono()
            .stacked(),
    );
    details = if w.origin.is_attached() {
        details.fact(Fact::new("Origin", "Attached from your repository"))
    } else {
        details.fact(Fact::new("Base ref", w.base_ref.to_string()).mono())
    };
    page.push(
        details
            .fact(Fact::new("Id", w.id.to_string()).mono())
            .fact(Fact::new("Slug", w.slug.as_str().to_owned()).mono())
            .into_any_element(),
    );
    Some(page)
}

/// How this worktree came to be tracked, including its creating session (a
/// link that opens it, reopening it first when its tab is closed).
fn creation_origin_section(
    node: &crate::model::WorktreeNode,
    model: &Model,
    state: &Entity<AppState>,
    cx: &App,
) -> FactsSection {
    let w = &node.worktree;
    let theme = *cx.global::<Theme>();
    let creation = w.created_by.as_ref();
    // Without the feature the daemon records nothing, so a missing origin
    // says nothing about the worktree's age.
    let missing = if state.read(cx).records_origins() {
        "Unknown"
    } else {
        "Not recorded by this fleetd"
    };
    let attributes = state.read(cx).attributes_creators();
    let mut section = FactsSection::new("Creation Origin").fact(Fact::new(
        "Created by",
        creation.map_or(missing, |creation| created_by_text(creation, attributes)),
    ));

    if let Some(creation) = creation {
        section = section.fact(Fact::new("How", creation_kind_text(creation.kind)));
        if let Some(client) = &creation.client {
            section = section.fact(Fact::new("Client", client.to_string()).mono());
        }
    }

    section = section.fact(Fact::new("Created", format::utc(w.created_at)));
    if let Some(id) = creation.and_then(|creation| creation.session) {
        let (mark, title) = match model.session(id) {
            Some(session) => (
                Some(HarnessMark::new(&session.harness)),
                session.title.to_string(),
            ),
            None => (None, "Closed or not loaded".to_owned()),
        };
        // A link either way: a closed or unlisted session is reopened first.
        let link = div()
            .id("worktree-parent-session")
            .debug_selector(|| "worktree-parent-session".into())
            .flex()
            .items_center()
            .gap(px(space::INLINE))
            .min_w_0()
            .max_w_full()
            .text_color(theme.fg_info)
            .cursor_pointer()
            .children(mark)
            .child(div().min_w_0().truncate().type_xs().child(title))
            .on_click({
                let state = state.clone();
                move |_, _, cx| {
                    state.update(cx, |s, cx| {
                        s.go_to_session(id, cx);
                        cx.notify();
                    });
                }
            });
        let parent = Fact::element("Parent session", link);
        section = section.fact(parent);
    }

    section
}

/// Who created it: the client's kind, and for a CLI or MCP caller the
/// daemon's own attribution (`attributes`: it serves
/// `worktree.created_by.session`): a session (named in "Parent session"
/// below), or an agent whose session it could not tell.
fn created_by_text(creation: &WorktreeCreation, attributes: bool) -> &'static str {
    let by_session = creation.session.is_some();
    match creation.via {
        CreatedVia::Cli if attributes && by_session => "CLI, from an agent session",
        CreatedVia::Cli if attributes && creation.agent => "CLI, from an agent (session unknown)",
        CreatedVia::Mcp if attributes && by_session => "Management MCP, from an agent session",
        CreatedVia::Mcp if attributes && creation.agent => {
            "Management MCP, from an agent (session unknown)"
        }
        via => created_via_text(via),
    }
}

fn created_via_text(via: CreatedVia) -> &'static str {
    match via {
        // The client names its own kind; only fleet_delegate is the daemon's
        // own knowledge.
        CreatedVia::Gui => "GUI (as the client reported)",
        CreatedVia::Cli => "CLI (as the client reported)",
        CreatedVia::Mcp => "Management MCP (as the client reported)",
        CreatedVia::Delegate => "Agent (fleet_delegate)",
        CreatedVia::Daemon => "Fleet daemon",
        CreatedVia::Unknown => "Unknown",
    }
}

fn creation_kind_text(kind: CreationKind) -> &'static str {
    match kind {
        CreationKind::Create => "New worktree",
        CreationKind::Attach => "Attached checkout",
        CreationKind::Import => "Imported",
        CreationKind::Reuse => "Reused checkout",
        CreationKind::Unknown => "Unknown",
    }
}

/// A view of the daemon's existing PR projection; no extra reads or polling.
fn pull_request_section(node: &crate::model::WorktreeNode, cx: &App) -> Option<FactsSection> {
    let pr = node.pull_request.as_deref()?;
    let theme = *cx.global::<Theme>();
    let link = |id: &'static str, label: String| {
        let url = pr.url.clone();

        div()
            .id(id)
            .mono()
            .text_color(theme.fg_info)
            .cursor_pointer()
            .child(label)
            .on_click(move |_, _, cx| {
                crate::opener::open_url(&url, cx);
            })
    };
    let state = div()
        .flex()
        .items_center()
        .gap(px(space::INLINE))
        .children(
            node.pr_mark
                .as_ref()
                .map(|mark| Icon::new(mark.icon).color(super::sidebar::pr_ink(mark.ink, &theme))),
        )
        .child(pull_request_state_text(pr));
    let mut section = FactsSection::new("Pull request")
        .fact(
            Fact::element(
                "Number",
                link("worktree-pr-number", format!("#{}", pr.number)),
            )
            .mono(),
        )
        .fact(Fact::new("Title", pr.title.clone()))
        .fact(Fact::element("State", state));
    if let Some(checks) = pr.checks {
        section = section.fact(Fact::new("Checks", checks_text(checks)));
    }
    if let Some(author) = &pr.author {
        section = section.fact(Fact::new("Author", format!("@{author}")).mono());
    }
    Some(
        section
            .fact(Fact::new(
                "Updated",
                format::ago(pr.updated_at, clock::now(cx)),
            ))
            .fact(
                Fact::element("URL", link("worktree-pr-url", pr.url.clone()))
                    .mono()
                    .stacked(),
            ),
    )
}

/// The status line follows the same precedence as the worktree PR glyph.
fn pull_request_state_text(pr: &PullRequest) -> String {
    match pr.glyph() {
        PrGlyph::MergeQueue => {
            let Some(queue) = pr.merge_queue else {
                return "In merge queue".to_owned();
            };
            let mut state = String::from("In merge queue");
            if let Some(position) = queue.position {
                let _ = write!(state, " · position {position}");
            }
            let phase = match queue.phase {
                MergeQueuePhase::Queued => Some("Waiting in queue"),
                MergeQueuePhase::AwaitingChecks => Some("Awaiting queue checks"),
                MergeQueuePhase::Mergeable => Some("Queue checks passed"),
                MergeQueuePhase::Locked => Some("Locked for merge"),
                MergeQueuePhase::Unmergeable => Some("Can't merge from queue"),
                MergeQueuePhase::Unknown => None,
            };
            if let Some(phase) = phase {
                state.push_str(" · ");
                state.push_str(phase);
            }
            state
        }
        PrGlyph::Merged => "Merged".to_owned(),
        PrGlyph::Closed => "Closed".to_owned(),
        PrGlyph::Draft => "Draft".to_owned(),
        PrGlyph::Open => "Open".to_owned(),
    }
}

fn checks_text(checks: ChecksState) -> &'static str {
    match checks {
        ChecksState::Passing => "Passing",
        ChecksState::Failing => "Failing",
        ChecksState::Pending => "Pending",
    }
}

/// The facts of a session: harness and permissions, location, activity. The
/// session view shows them when its details are open.
pub(super) fn session_facts(model: &Model, id: fleet_core::SessionId, cx: &App) -> Vec<AnyElement> {
    let Some(s) = model.session(id) else {
        return Vec::new();
    };
    let now = clock::now(cx);
    // "Last active … ago" reads the clock: draw again when it next changes.
    clock::redraw_in(cx, format::ago_changes_in(s.last_active_at, now));
    let place = s
        .worktree
        .and_then(|w| model.worktree(w))
        .map(|n| n.worktree.branch.to_string())
        .or_else(|| {
            s.project
                .and_then(|p| model.project(p))
                .map(|p| p.name.to_string())
        })
        .unwrap_or_else(|| "-".to_owned());
    vec![
        FactsSection::new("Session")
            .fact(Fact::new("Harness", harness_text(&s.harness)))
            .fact(Fact::new("Model", s.model.as_deref().unwrap_or("default").to_owned()).mono())
            .fact(Fact::new("Permissions", permission_text(s.permission_mode)))
            .fact(Fact::new(
                "Delegation",
                match s.parent {
                    Some(parent) => format!("Subagent, depth {} (of {parent})", s.depth),
                    None => "Top level".to_owned(),
                },
            ))
            .into_any_element(),
        FactsSection::new("Location")
            .fact(Fact::new("Worktree", place).mono())
            .fact(
                Fact::new("Working directory", s.cwd.display().to_string())
                    .mono()
                    .stacked(),
            )
            .into_any_element(),
        FactsSection::new("Activity")
            .fact(Fact::new("Created", format::utc(s.created_at)))
            .fact(Fact::new(
                "Last active",
                format!(
                    "{} ({})",
                    format::ago(s.last_active_at, now),
                    format::utc(s.last_active_at)
                ),
            ))
            .fact(Fact::new("Id", s.id.to_string()).mono())
            .into_any_element(),
    ]
}

impl Render for Detail {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let theme = *cx.global::<Theme>();
        self.sync_label_field(window, cx);
        self.sync_limit_field(window, cx);
        self.sync_proxy_card(cx);
        let proxy_card = self.proxy.clone().map(IntoElement::into_any_element);
        let limit_editor = self.limit_editor(window, cx);
        let editor = self.label.as_ref().map(|edit| {
            let focused = gpui::Focusable::focus_handle(edit.input.read(cx), cx).is_focused(window);
            div()
                .max_w(px(420.))
                .child(Field::new(edit.input.clone()).focused(focused))
                .into_any_element()
        });
        let state = self.state.clone();
        let error = self.state.read(cx).page_error().map(str::to_owned);
        let app = self.state.read(cx);
        let model = &app.model;
        let selection = model.selection();
        // The plugin manager covers whatever is selected, until the user
        // selects something again.
        let manager = app.plugins_page_open();
        let settings = app.settings_page_open();
        // The Interrupted Sessions and Scheduled pages cover the selection the
        // same way.
        let interrupted = app.interrupted_page_open();
        let scheduled = app.scheduled_page_open();
        let manager = manager || interrupted || scheduled;
        let page = if interrupted || scheduled {
            None
        } else if settings {
            Some(super::settings::page(
                app,
                &state,
                &theme,
                limit_editor,
                proxy_card,
                cx,
            ))
        } else if manager {
            Some(super::plugin_manager::page(app, &state, &theme, cx))
        } else {
            match selection {
                Some(NodeKey::Project(id)) => {
                    project_page(model, id, &state, app.scan.phase(id), error, &theme)
                }
                Some(NodeKey::Worktree(id)) => {
                    worktree_page(model, id, &state, error, editor, &theme, cx)
                }
                // A queued delegate has no session yet: like a group row,
                // nothing to show or do until it starts.
                Some(
                    NodeKey::Session(_)
                    | NodeKey::IdleGroup(_)
                    | NodeKey::Queued(_)
                    | NodeKey::Unassigned
                    | NodeKey::Directory(_)
                    | NodeKey::Group(_)
                    | NodeKey::GroupEmpty(_)
                    | NodeKey::Pinned(_)
                    | NodeKey::PinnedOthers(_)
                    | NodeKey::PinDivider,
                )
                | None => None,
            }
        };
        let tabs = if settings {
            Some(super::settings::tabs(app, &state))
        } else if manager {
            None
        } else {
            model
                .selected_worktree()
                .map(|w| tab_bar(model, w, &state, cx))
        };

        let idle = match selection {
            _ if interrupted => Some(super::interrupted::page(self, cx)),
            _ if scheduled => Some(super::scheduled::page(self, cx)),
            Some(NodeKey::IdleGroup(parent)) if !manager && !settings => {
                super::idle_agents::page(self, parent, cx)
            }
            _ => None,
        };
        let body = if let Some(idle) = idle {
            idle
        } else {
            match (selection, page) {
                (Some(NodeKey::Session(_)), _) if !manager && !settings => div()
                    .flex_1()
                    .min_h_0()
                    .child(self.session.clone())
                    .into_any_element(),
                (_, Some(sections)) => div()
                    .id("detail-scroll")
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scroll()
                    .child(
                        div()
                            .w_full()
                            .max_w(px(720.))
                            .mx_auto()
                            .px(px(space::PAGE))
                            .py(px(space::PAGE))
                            .flex()
                            .flex_col()
                            .gap(px(space::SECTION))
                            .children(sections),
                    )
                    .into_any_element(),
                (_, None) => div()
                    .flex_1()
                    .min_h_0()
                    .child(
                        EmptyState::new(IconName::PanelLeft, "Nothing selected")
                            .description("Select a project, worktree or session in the sidebar.")
                            .action(
                                div()
                                    .flex()
                                    .flex_row()
                                    .gap(px(space::INLINE))
                                    .child(
                                        Button::new("add-first-project", "Add project")
                                            .icon(IconName::Plus)
                                            .size(ButtonSize::Compact)
                                            .variant(ButtonVariant::Secondary)
                                            .on_click(open(&state, OverlayRequest::AddProject)),
                                    )
                                    .child(
                                        Button::new(
                                            "import-from-canopy",
                                            "Import from Canopy\u{2026}",
                                        )
                                        .size(ButtonSize::Compact)
                                        .variant(ButtonVariant::Secondary)
                                        .on_click(open(&state, OverlayRequest::ImportFromCanopy)),
                                    ),
                            ),
                    )
                    .into_any_element(),
            }
        };

        div()
            .size_full()
            .flex()
            .flex_col()
            .bg(theme.bg_base)
            .children(tabs)
            .child(body)
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Timestamp;
    use fleet_core::model::{LineDelta, WorktreeStatus};
    use fleet_core::pull_request::{
        MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState,
    };

    use super::{
        DiffParts, diff_delta_parts, divergence_text, preparing_body, pull_request_state_text,
        shorten,
    };

    fn pull_request(state: PullRequestState, merge_queue: Option<MergeQueueEntry>) -> PullRequest {
        PullRequest {
            number: 7,
            url: "https://github.com/acme/widgets/pull/7".to_owned(),
            title: "Improve widgets".to_owned(),
            state,
            merge_queue,
            checks: None,
            body_preview: String::new(),
            author: None,
            updated_at: Timestamp(0),
            base_ref: "main".into(),
        }
    }

    fn delta(added: u32, removed: u32, files: u32) -> LineDelta {
        LineDelta {
            added,
            removed,
            files,
        }
    }

    #[test]
    fn ahead_and_behind_needs_an_upstream_to_be_in_sync_with() {
        let mut s = WorktreeStatus::default();
        assert_eq!(divergence_text(&s), "-", "no upstream: not \"In sync\"");
        s.upstream = Some("origin/main".into());
        assert_eq!(divergence_text(&s), "In sync");
        s.ahead = 2;
        assert_eq!(divergence_text(&s), "2 ahead");
        s.missing = true;
        assert_eq!(divergence_text(&s), "-", "the count is not current");
        assert_eq!(super::changes_text(&s), "-", "not \"Clean\"");
    }

    #[test]
    fn a_long_label_is_cut_for_a_list_row_and_a_short_one_is_not() {
        assert_eq!(shorten("Fix login", 40), "Fix login");
        let cut = shorten(&"word ".repeat(20), 40);
        assert!(
            cut.chars().count() <= 40 && cut.ends_with('\u{2026}'),
            "{cut}"
        );
        assert!(!cut.contains(" \u{2026}"), "{cut}");
    }

    #[test]
    fn a_note_leads_what_a_preparing_project_says() {
        assert_eq!(
            preparing_body(None),
            "Worktrees and sessions are available when it is done."
        );
        let body = preparing_body(Some(
            "The local clone could not be used (shallow); cloning instead.",
        ));
        assert!(
            body.starts_with("The local clone could not be used"),
            "{body}"
        );
        assert!(body.ends_with("when it is done."), "{body}");
    }

    #[test]
    fn pull_request_detail_state_follows_glyph_precedence() {
        let queue = Some(MergeQueueEntry {
            position: Some(2),
            phase: MergeQueuePhase::AwaitingChecks,
            eta_secs: None,
            enqueued_at: None,
        });
        assert_eq!(
            pull_request_state_text(&pull_request(PullRequestState::Open, queue)),
            "In merge queue · position 2 · Awaiting queue checks"
        );
        assert_eq!(
            pull_request_state_text(&pull_request(PullRequestState::Draft, queue)),
            "In merge queue · position 2 · Awaiting queue checks"
        );
        assert_eq!(
            pull_request_state_text(&pull_request(PullRequestState::Merged, queue)),
            "Merged"
        );
    }

    #[test]
    fn diff_parts_group_line_and_file_counts() {
        assert_eq!(
            diff_delta_parts(delta(1_234, 87, 9)),
            Some(DiffParts {
                added: Some("+1,234".to_owned()),
                removed: Some("\u{2212}87".to_owned()),
                files: Some("· 9 files".to_owned()),
            })
        );
    }

    #[test]
    fn diff_parts_count_binary_files_without_lines() {
        assert_eq!(
            diff_delta_parts(delta(0, 0, 2)),
            Some(DiffParts {
                added: None,
                removed: None,
                files: Some("2 files".to_owned()),
            })
        );
    }

    #[test]
    fn empty_diff_parts_are_absent() {
        assert_eq!(diff_delta_parts(delta(0, 0, 0)), None);
    }

    #[test]
    fn diff_parts_use_singular_file_count() {
        assert_eq!(
            diff_delta_parts(delta(0, 0, 1)),
            Some(DiffParts {
                added: None,
                removed: None,
                files: Some("1 file".to_owned()),
            })
        );
    }
}
