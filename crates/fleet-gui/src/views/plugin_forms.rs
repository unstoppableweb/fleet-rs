//! The plugin manager's dialogs: add a plugin, add a marketplace (read it,
//! tick the plugins to keep, add them) and confirm a removal.
//!
//! Each is an entity that emits [`DismissEvent`] when it is done; the
//! workspace places it and drops it (see `overlay.rs`). What the user types is
//! held by [`SourceForm`] (pure, tested in the model); what the daemon answers
//! arrives through [`AppState::manager`], which this view only watches.
//!
//! A dialog may be closed while its request runs: the daemon cannot cancel a
//! clone, and the page keeps the status and shows the outcome. A dialog that
//! is still open when the answer arrives shows it itself: an error stays in
//! the dialog so the user can fix the source and try again, a marketplace
//! preview turns the dialog into its tick list, and a success closes it.

use compact_str::CompactString;
use fleet_core::plugins::{ApprovalAction, MarketplacePreview, PluginPreview, PluginSource};
use gpui::{
    AnyElement, AppContext as _, Context, DismissEvent, Entity, EventEmitter, FocusHandle,
    Focusable, InteractiveElement as _, IntoElement, ParentElement as _, Render, SharedString,
    StatefulInteractiveElement as _, Styled as _, Subscription, Window, div, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::model::{
    Outcome, PluginRequest, Review, SourceForm, SourceKind, effect_label, provides_summary,
    saved_lists, source_summary, usage_summary,
};
use crate::picker::pick_folder;
use crate::state::AppState;
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, CheckMark, Checkbox, Choice, Dialog, Field, Icon, IconName,
    ListRow, Notice, NoticeIntent, TextInput, TextInputEvent, space, trailing,
};

/// Width of the add dialogs.
const WIDTH: f32 = 520.0;
/// Tallest the tick list grows before it scrolls.
const LIST_MAX_HEIGHT: f32 = 280.0;
/// Sessions the removal dialog names before "and n more".
const SESSIONS_NAMED: usize = 3;

fn single_line(placeholder: &str, cx: &mut gpui::App) -> Entity<TextInput> {
    cx.new(|cx| {
        let mut input = TextInput::single_line(cx);
        input.set_placeholder(placeholder.to_owned(), cx);
        input
    })
}

fn home() -> Option<std::path::PathBuf> {
    std::env::home_dir()
}

/// What the marketplace dialog is showing after the preview.
struct ReviewStep {
    source: PluginSource,
    preview: MarketplacePreview,
    ticks: Review,
}

/// The dialog behind **Add plugin** and **Add marketplace**.
pub(super) struct SourceDialog {
    state: Entity<AppState>,
    marketplace: bool,
    form: SourceForm,
    folder: Entity<TextInput>,
    url: Entity<TextInput>,
    rev: Entity<TextInput>,
    subdir: Entity<TextInput>,
    review: Option<ReviewStep>,
    /// The operation this dialog started and still waits for.
    waiting: Option<u64>,
    error: Option<String>,
    focus: FocusHandle,
    _subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for SourceDialog {}

impl Focusable for SourceDialog {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl SourceDialog {
    /// A dialog that adds one plugin (`marketplace: false`) or a marketplace's
    /// plugins (`true`).
    pub(super) fn new(
        state: Entity<AppState>,
        marketplace: bool,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let folder = single_line("/path/to/the/folder", cx);
        let url = single_line("https://github.com/owner/repository.git", cx);
        let rev = single_line("Default branch", cx);
        let subdir = single_line("Repository root", cx);
        // Repaints with the state too: another operation ending frees the
        // buttons.
        let mut subs = vec![cx.observe(&state, |this, _, cx| {
            this.settle(cx);
            cx.notify();
        })];
        for input in [&folder, &url, &rev, &subdir] {
            subs.push(
                cx.subscribe(input, |this, _, event: &TextInputEvent, cx| match event {
                    TextInputEvent::Submit => this.submit(cx),
                    TextInputEvent::Cancel => cx.emit(DismissEvent),
                    TextInputEvent::Changed => {
                        this.read_fields(cx);
                        cx.notify();
                    }
                }),
            );
        }
        Self {
            state,
            marketplace,
            form: SourceForm::default(),
            folder,
            url,
            rev,
            subdir,
            review: None,
            waiting: None,
            error: None,
            focus: cx.focus_handle(),
            _subs: subs,
        }
    }

    /// The field to focus when the dialog opens.
    #[must_use]
    pub(super) fn first_focus(&self, cx: &gpui::App) -> FocusHandle {
        self.folder.focus_handle(cx)
    }

    /// Picks which kind of source the form takes, and (for a test or a
    /// screenshot) fills the fields.
    #[cfg(feature = "headless")]
    pub(super) fn fill(&mut self, form: &SourceForm, cx: &mut Context<'_, Self>) {
        self.form = form.clone();
        for (input, text) in [
            (&self.folder, &form.folder),
            (&self.url, &form.url),
            (&self.rev, &form.rev),
            (&self.subdir, &form.subdir),
        ] {
            input.update(cx, |i, cx| i.set_text(text, cx));
        }
        cx.notify();
    }

    /// Submits the form, as the primary button does (headless checks).
    #[cfg(feature = "headless")]
    pub(super) fn press_primary(&mut self, cx: &mut Context<'_, Self>) {
        self.submit(cx);
    }

    /// The tick list, once the preview arrived (headless checks).
    #[cfg(feature = "headless")]
    pub(super) fn ticked(&self) -> Option<Vec<CompactString>> {
        self.review.as_ref().map(|r| r.ticks.ticked())
    }

    /// Unticks a plugin of the preview (headless checks).
    #[cfg(feature = "headless")]
    pub(super) fn untick(&mut self, plugin: &str, cx: &mut Context<'_, Self>) {
        if let Some(review) = &mut self.review {
            review.ticks.toggle(plugin);
        }
        cx.notify();
    }

    /// The Browse button, with the picker already answered (headless checks).
    #[cfg(feature = "headless")]
    pub(super) fn browse_now(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.browse(window, cx);
    }

    fn read_fields(&mut self, cx: &Context<'_, Self>) {
        self.form.folder = self.folder.read(cx).text().to_owned();
        self.form.url = self.url.read(cx).text().to_owned();
        self.form.rev = self.rev.read(cx).text().to_owned();
        self.form.subdir = self.subdir.read(cx).text().to_owned();
        self.error = None;
    }

    fn set_kind(&mut self, kind: SourceKind, cx: &mut Context<'_, Self>) {
        self.form.kind = kind;
        self.error = None;
        cx.notify();
    }

    /// Opens the folder picker; the chosen folder fills the field.
    fn browse(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        let picked = pick_folder(
            if self.marketplace {
                "Choose marketplace"
            } else {
                "Choose plugin"
            },
            cx,
        );
        cx.spawn_in(window, async move |this, cx| {
            let Some(path) = picked.await else { return };
            this.update(cx, |this, cx| {
                this.form.set_folder(&path);
                let text = path.display().to_string();
                this.folder
                    .update(cx, |input, cx| input.set_text(&text, cx));
                this.error = None;
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    fn busy(&self, cx: &Context<'_, Self>) -> bool {
        self.waiting.is_some() || self.state.read(cx).manager.is_busy()
    }

    fn ready(&self, cx: &Context<'_, Self>) -> bool {
        if self.busy(cx) {
            return false;
        }
        match &self.review {
            Some(review) => review.ticks.ticked_count() > 0,
            None => self.form.source(home().as_deref()).is_ok(),
        }
    }

    fn submit(&mut self, cx: &mut Context<'_, Self>) {
        self.read_fields(cx);
        if !self.ready(cx) {
            return;
        }
        let request = match &self.review {
            Some(review) => PluginRequest::AddMarketplace {
                source: review.source.clone(),
                only: review.ticks.ticked(),
            },
            None => match self.form.source(home().as_deref()) {
                Ok(source) if self.marketplace => PluginRequest::Preview { source },
                Ok(source) => PluginRequest::Add { source },
                Err(error) => {
                    self.error = Some(error.to_string());
                    cx.notify();
                    return;
                }
            },
        };
        self.waiting = self.state.update(cx, |s, cx| s.run_plugin(request, cx));
        cx.notify();
    }

    /// Takes the daemon's answer to what this dialog asked, if it came.
    fn settle(&mut self, cx: &mut Context<'_, Self>) {
        let Some(id) = self.waiting else { return };
        let outcome = self.state.read(cx).manager.outcome_of(id).cloned();
        let Some(outcome) = outcome else {
            cx.notify();
            return;
        };
        self.waiting = None;
        // What this dialog shows itself is not shown again on the page behind
        // it: an error stays here, where the source can be fixed, and a
        // preview is only ever this dialog's.
        if matches!(outcome, Outcome::Failed(_) | Outcome::Previewed(_)) {
            self.state.update(cx, |s, cx| {
                s.manager.dismiss();
                cx.notify();
            });
        }
        match outcome {
            Outcome::Failed(message) => self.error = Some(message),
            Outcome::Previewed(preview) => {
                if let Ok(source) = self.form.source(home().as_deref()) {
                    let ticks = Review::of(&preview);
                    self.review = Some(ReviewStep {
                        source,
                        preview,
                        ticks,
                    });
                }
            }
            _ => cx.emit(DismissEvent),
        }
        cx.notify();
    }

    fn back(&mut self, cx: &mut Context<'_, Self>) {
        self.review = None;
        self.error = None;
        cx.notify();
    }

    // -- pieces --

    fn source_fields(&self, window: &Window, cx: &mut Context<'_, Self>) -> Vec<AnyElement> {
        let kind = self.form.kind;
        let locked = self.busy(cx) || self.review.is_some();
        let chip =
            |id: &'static str, label: &'static str, k: SourceKind, cx: &mut Context<'_, Self>| {
                Choice::new(id, label, kind == k).on_click(cx.listener(move |this, _, _, cx| {
                    if !locked {
                        this.set_kind(k, cx);
                    }
                }))
            };
        let chips = div()
            .flex()
            .flex_row()
            .gap(px(6.))
            .child(chip("source-folder", "Folder", SourceKind::Folder, cx))
            .child(chip(
                "source-repository",
                "Git repository",
                SourceKind::Repository,
                cx,
            ));
        let focused = |input: &Entity<TextInput>| input.focus_handle(cx).is_focused(window);
        let mut out: Vec<AnyElement> = vec![chips.into_any_element()];
        match kind {
            SourceKind::Folder => {
                let browse = Button::new("browse-folder", "Browse\u{2026}")
                    .icon(IconName::Folder)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Secondary)
                    .disabled(locked)
                    .on_click(cx.listener(|this, _, window, cx| this.browse(window, cx)));
                out.push(
                    div()
                        .w_full()
                        .flex()
                        .flex_row()
                        .items_end()
                        .gap(px(space::INLINE))
                        .child(
                            div().min_w_0().flex_1().child(
                                Field::new(self.folder.clone())
                                    .label("Folder")
                                    .description(if self.marketplace {
                                        "A folder that holds several plugins, one per directory."
                                    } else {
                                        "A folder with one plugin in it."
                                    })
                                    .mono()
                                    .focused(focused(&self.folder)),
                            ),
                        )
                        .child(div().pb(px(space::GROUP)).child(browse))
                        .into_any_element(),
                );
            }
            SourceKind::Repository => {
                out.push(
                    Field::new(self.url.clone())
                        .label("Repository URL")
                        .description("Cloned by fleetd. Private repositories need credentials it already has.")
                        .mono()
                        .focused(focused(&self.url))
                        .into_any_element(),
                );
                out.push(
                    div()
                        .w_full()
                        .flex()
                        .flex_row()
                        .gap(px(space::INLINE))
                        .child(
                            div().min_w_0().flex_1().child(
                                Field::new(self.rev.clone())
                                    .label("Revision")
                                    .description("A branch or tag.")
                                    .mono()
                                    .focused(focused(&self.rev)),
                            ),
                        )
                        .child(
                            div().min_w_0().flex_1().child(
                                Field::new(self.subdir.clone())
                                    .label("Subdirectory")
                                    .description("Where the plugins are inside it.")
                                    .mono()
                                    .focused(focused(&self.subdir)),
                            ),
                        )
                        .into_any_element(),
                );
            }
        }
        out
    }

    /// The marketplace's tick list.
    fn review_list(review: &ReviewStep, t: &Theme, cx: &mut Context<'_, Self>) -> Vec<AnyElement> {
        let mut out: Vec<AnyElement> = Vec::new();
        let found = review.preview.plugins.len();
        out.push(
            div()
                .flex()
                .flex_row()
                .items_center()
                .gap(px(space::INLINE))
                .child(
                    div()
                        .min_w_0()
                        .flex_1()
                        .truncate()
                        .text_color(t.fg_secondary)
                        .child(SharedString::from(format!(
                            "{} found in {}",
                            if found == 1 {
                                "1 plugin".to_owned()
                            } else {
                                format!("{found} plugins")
                            },
                            source_summary(&review.source)
                        ))),
                )
                .child(
                    Button::new("select-all", "Select all")
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::GhostQuiet)
                        .on_click(cx.listener(|this, _, _, cx| {
                            if let Some(r) = &mut this.review {
                                r.ticks.set_all(true);
                            }
                            cx.notify();
                        })),
                )
                .child(
                    Button::new("select-none", "Select none")
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::GhostQuiet)
                        .on_click(cx.listener(|this, _, _, cx| {
                            if let Some(r) = &mut this.review {
                                r.ticks.set_all(false);
                            }
                            cx.notify();
                        })),
                )
                .into_any_element(),
        );
        let rows: Vec<AnyElement> = review
            .preview
            .plugins
            .iter()
            .zip(review.ticks.rows())
            .enumerate()
            .map(|(ix, (plugin, (_, ticked)))| review_row(ix, plugin, ticked, t, cx))
            .collect();
        out.push(
            div()
                .id("review-rows")
                .w_full()
                .flex()
                .flex_col()
                .max_h(px(LIST_MAX_HEIGHT))
                .overflow_y_scroll()
                .mx(px(-6.))
                .children(rows)
                .into_any_element(),
        );
        if !review.preview.skipped.is_empty() {
            let n = review.preview.skipped.len();
            let first = &review.preview.skipped[0];
            out.push(
                Notice::new(
                    NoticeIntent::Attention,
                    if n == 1 {
                        "1 directory is not a plugin".to_owned()
                    } else {
                        format!("{n} directories are not plugins")
                    },
                )
                .body(format!(
                    "{}: {}",
                    first.path,
                    first
                        .reason
                        .strip_prefix(&format!("{} is not a plugin: ", first.path))
                        .unwrap_or(&first.reason)
                ))
                .into_any_element(),
            );
        }
        if review.preview.truncated {
            out.push(
                Notice::new(NoticeIntent::Attention, "Only the first plugins are listed")
                    .body("A marketplace adds at most 256 plugins at once.")
                    .into_any_element(),
            );
        }
        out
    }
}

/// One plugin of the preview: its box, name, description and what adding it
/// would do.
fn review_row(
    ix: usize,
    plugin: &PluginPreview,
    ticked: bool,
    t: &Theme,
    cx: &mut Context<'_, SourceDialog>,
) -> AnyElement {
    let name: CompactString = plugin.name.clone();
    let description = plugin
        .description
        .as_deref()
        .and_then(|d| d.lines().next())
        .map_or_else(|| provides_summary(&plugin.inventory), str::to_owned);
    ListRow::new(("review", ix))
        .on_click(cx.listener(move |this, _, _, cx| {
            if let Some(r) = &mut this.review {
                r.ticks.toggle(&name);
            }
            cx.notify();
        }))
        .child(CheckMark::new(ticked))
        .child(
            div()
                .flex_none()
                .max_w(px(180.))
                .truncate()
                .mono()
                .medium()
                .child(SharedString::from(plugin.name.to_string())),
        )
        .child(
            div()
                .min_w_0()
                .flex_1()
                .truncate()
                .text_color(t.fg_tertiary)
                .child(SharedString::from(description)),
        )
        .child(trailing(effect_label(plugin.effect), cx))
        .into_any_element()
}

impl Render for SourceDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let (title, subtitle) = if self.marketplace {
            (
                "Add marketplace",
                "A folder or repository that holds several plugins. You choose which to add.",
            )
        } else {
            (
                "Add plugin",
                "A folder or repository with one plugin in it, in the Claude, Codex or agent-plugins layout.",
            )
        };
        let subtitle = format!("{subtitle} {}", fleet_core::plugins::ADD_NOTICE);
        let mut dialog = Dialog::new(title).subtitle(subtitle).width(WIDTH);
        let busy = self.busy(cx);
        if let Some(review) = &self.review {
            for element in Self::review_list(review, &t, cx) {
                dialog = dialog.body(element);
            }
        } else {
            for element in self.source_fields(window, cx) {
                dialog = dialog.body(element);
            }
            if let Some(hint) = self.form.hint(home().as_deref()) {
                dialog = dialog.body(
                    div()
                        .type_xs()
                        .text_color(t.fg_destructive_strong)
                        .child(SharedString::from(hint.to_string())),
                );
            }
        }
        if busy {
            dialog = dialog.body(self.progress(&t, cx));
        }
        if let Some(error) = &self.error {
            dialog = dialog.body(
                Notice::new(NoticeIntent::Destructive, self.failure_title()).body(error.clone()),
            );
        }
        let primary = match (&self.review, self.marketplace) {
            (Some(r), _) => match r.ticks.ticked_count() {
                1 => "Add 1 plugin".to_owned(),
                n => format!("Add {n} plugins"),
            },
            (None, true) => "Read marketplace".to_owned(),
            (None, false) => "Add plugin".to_owned(),
        };
        let ready = self.ready(cx);
        dialog = dialog.action(
            Button::new("cancel-source", "Cancel")
                .size(ButtonSize::Compact)
                .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
        );
        if self.review.is_some() {
            dialog = dialog.action(
                Button::new("back-source", "Back")
                    .size(ButtonSize::Compact)
                    .disabled(busy)
                    .on_click(cx.listener(|this, _, _, cx| this.back(cx))),
            );
        }
        dialog = dialog.action(
            Button::new("submit-source", primary)
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Primary)
                .disabled(!ready)
                .on_click(cx.listener(|this, _, _, cx| this.submit(cx))),
        );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(dialog)
    }
}

impl SourceDialog {
    fn failure_title(&self) -> String {
        match (&self.review, self.marketplace) {
            (Some(_), _) => "Could not add the marketplace's plugins".to_owned(),
            (None, true) => "Could not read the marketplace".to_owned(),
            (None, false) => "Could not add the plugin".to_owned(),
        }
    }

    /// What is happening, with the control it belongs to: a spinner and the
    /// operation's own words.
    fn progress(&self, t: &Theme, cx: &Context<'_, Self>) -> AnyElement {
        let state = self.state.read(cx);
        let (text, source) = match state.manager.running() {
            Some(running) if self.waiting == Some(running.id) => (
                running.request.progress(),
                running.request.source().map(source_summary),
            ),
            Some(running) => (
                format!(
                    "Waiting for a change in progress: {}",
                    running.request.progress()
                ),
                None,
            ),
            None => (String::new(), None),
        };
        div()
            .w_full()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::INLINE))
            .type_xs()
            .text_color(t.fg_secondary)
            .child(
                Icon::new(IconName::LoaderCircle)
                    .spin()
                    .color(t.fg_tertiary),
            )
            .child(div().flex_none().child(SharedString::from(text)))
            .children(source.map(|s| {
                div()
                    .min_w_0()
                    .truncate()
                    .mono()
                    .text_color(t.fg_tertiary)
                    .child(SharedString::from(s))
            }))
            .into_any_element()
    }
}

// -- remove ---------------------------------------------------------------------

/// The confirmation behind a catalog plugin's trash button. It says who uses
/// the plugin before anything is lost. When the daemon refuses because the
/// plugin has saved lists, it names their number and asks for a tick.
pub(super) struct ConfirmRemovePlugin {
    state: Entity<AppState>,
    approval: Option<fleet_core::plugins::ApprovalKey>,
    _watch: Subscription,
    plugin: CompactString,
    /// The removal this dialog started and still waits for.
    waiting: Option<u64>,
    /// The saved lists that stopped the removal.
    lists: Option<u64>,
    /// The person ticked that those lists are deleted.
    delete_lists: bool,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ConfirmRemovePlugin {}

impl Focusable for ConfirmRemovePlugin {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmRemovePlugin {
    /// A confirmation for the plugin staged in the state.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let plugin = state
            .read(cx)
            .manager
            .staged_removal()
            .cloned()
            .unwrap_or_default();
        let staged = state.read(cx).manager.disable.as_ref();
        Self {
            approval: staged.map(|row| row.key.clone()),
            _watch: cx.observe(&state, |this, state, cx| {
                let staged = state.read(cx).manager.disable.as_ref().map(|row| &row.key);
                if this.approval.is_some() && this.approval.as_ref() != staged {
                    cx.emit(DismissEvent);
                }
                this.settle(cx);
            }),
            state,
            plugin,
            waiting: None,
            lists: None,
            delete_lists: false,
            focus: cx.focus_handle(),
        }
    }

    fn confirm(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(key) = self.approval.clone() {
            self.state.update(cx, |s, cx| {
                s.edit_approval(key, ApprovalAction::Disable, cx);
            });
            cx.emit(DismissEvent);
            return;
        }
        let request = PluginRequest::Remove {
            name: self.plugin.clone(),
            delete_lists: self.delete_lists,
        };
        self.waiting = self.state.update(cx, |s, cx| s.run_plugin(request, cx));
        cx.notify();
    }

    /// Takes the answer to the removal. Saved lists are asked about here; the
    /// page behind shows every other outcome.
    fn settle(&mut self, cx: &mut Context<'_, Self>) {
        let Some(id) = self.waiting else { return };
        self.lists = match self.state.read(cx).manager.outcome_of(id) {
            None => return,
            Some(Outcome::Failed(message)) => saved_lists(message, &self.plugin),
            Some(_) => None,
        };
        self.waiting = None;
        if self.lists.is_none() {
            cx.emit(DismissEvent);
            return;
        }
        self.state.update(cx, |s, cx| {
            s.manager.dismiss();
            cx.notify();
        });
        cx.notify();
    }
}

impl Render for ConfirmRemovePlugin {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let name = self.plugin.clone();
        let (usage, project_names, session_titles, busy) = {
            let s = self.state.read(cx);
            let usage = s.manager.usage(&name);
            let names: Vec<String> = usage
                .as_ref()
                .map(|u| {
                    u.projects
                        .iter()
                        .map(|id| {
                            s.model
                                .project(*id)
                                .map_or_else(|| id.to_string(), |p| p.name.to_string())
                        })
                        .collect()
                })
                .unwrap_or_default();
            // The newest few sessions, by the titles the user knows them by.
            let titles: Vec<String> = usage
                .as_ref()
                .map(|u| {
                    u.sessions
                        .iter()
                        .filter_map(|id| s.model.session(*id))
                        .take(SESSIONS_NAMED)
                        .map(|row| row.title.to_string())
                        .collect()
                })
                .unwrap_or_default();
            (usage, names, titles, s.manager.is_busy())
        };
        // Only an unreadable entry has no root.
        let mut catalog = self.state.read(cx).plugins.catalog().into_iter().flatten();
        let files = if catalog.any(|p| p.name == name && p.root.is_empty()) {
            "Fleet cannot read its entry, so its files stay. They can be the only copy."
        } else {
            "Its files are deleted once nothing runs with them."
        };
        let mut dialog = Dialog::new(format!("Remove {name}?")).subtitle(format!(
            "It leaves the catalog and every selection that has it on. {files}"
        ));
        let mut label = "Remove plugin";
        let mut disabled = busy;
        if let Some(key) = &self.approval {
            label = "Remove approval";
            let message = self.state.read(cx).manager.confirmation(key);
            disabled |= message.is_none();
            dialog = Dialog::new(format!("Remove approval for {}?", key.id)).subtitle(
                message.unwrap_or_else(|| "Approval unavailable. Check the list again.".into()),
            );
        } else if let Some(usage) = &usage
            && usage.is_used()
        {
            let mut impact = vec![format!("{}.", usage_summary(usage))];
            if !project_names.is_empty() {
                impact.push(format!(
                    "It is on by default for new sessions in {}.",
                    project_names.join(", ")
                ));
            }
            if !session_titles.is_empty() {
                let total = usize::try_from(usage.sessions_total).unwrap_or(usize::MAX);
                let more = total.saturating_sub(session_titles.len());
                impact.push(if more == 0 {
                    format!("Sessions: {}.", session_titles.join(", "))
                } else {
                    format!(
                        "Sessions include {} and {more} more.",
                        session_titles.join(", ")
                    )
                });
            }
            if usage.sessions_live > 0 {
                impact.push("Running sessions keep it until their next turn.".to_owned());
            }
            dialog = dialog
                .body(Notice::new(NoticeIntent::Attention, "It is in use").body(impact.join(" ")));
        } else if usage.is_some() {
            dialog = dialog.body(
                div()
                    .type_xs()
                    .text_color(t.fg_secondary)
                    .child("No project default or session has it on."),
            );
        }
        // Consent that was sent cannot be taken back, so no tick stays then.
        if let Some(count) = self.lists.filter(|_| self.waiting.is_none()) {
            disabled |= !self.delete_lists;
            let label = format!("Delete all saved lists of this plugin ({count} now)");
            dialog = dialog.body(
                Checkbox::new("delete-saved-lists", label, self.delete_lists)
                    .description(
                        "Nothing was removed yet. The lists of every session are deleted. \
                     You cannot undo this.",
                    )
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.delete_lists = !this.delete_lists;
                        cx.notify();
                    })),
            );
        }
        // A removal that runs cannot be cancelled.
        let mut cancel = "Cancel";
        if self.waiting.is_some() {
            (cancel, label) = ("Close", "Removing…");
        }
        dialog = dialog
            .action(
                Button::new("cancel-remove-plugin", cancel)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("confirm-remove-plugin", label)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Destructive)
                    .disabled(disabled)
                    .on_click(cx.listener(|this, _, _, cx| this.confirm(cx))),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(dialog)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use gpui::{Modifiers, TestAppContext, VisualTestContext, WindowAppearance};

    use super::*;
    use crate::model::{ExpandDefaults, PluginDone};
    use crate::{bridge::Mailbox, theme::ThemeMode};

    /// Saved lists are a person's data: only a tick and a second click send
    /// the request that deletes them. Cancel sends nothing.
    #[gpui::test]
    fn saved_lists_are_deleted_only_after_the_tick(cx: &mut TestAppContext) {
        const REFUSAL: &str = "Removing notes deletes 3 saved lists. Nothing was removed.";
        for accept in [false, true] {
            let state = cx.update(|cx| {
                cx.set_global(Theme::resolve(ThemeMode::Dark, WindowAppearance::Dark));
                cx.new(|cx| AppState::new(cx, Mailbox::new(8), ExpandDefaults::default(), true))
            });
            state.update(cx, |s, cx| s.request_remove_plugin("notes".into(), cx));
            let window = cx.add_window(|_, cx| ConfirmRemovePlugin::new(state.clone(), cx));
            let dialog = window.root(cx).unwrap();
            let closed: &'static Cell<bool> = Box::leak(Box::default());
            let seen = |_, _: &DismissEvent, _: &mut gpui::App| closed.set(true);
            cx.update(|cx| cx.subscribe(&dialog, seen).detach());
            let mut cx = VisualTestContext::from_window(window.into(), cx);
            let click = |cx: &mut VisualTestContext, id: &'static str| {
                let at = cx.debug_bounds(id).expect(id).center();
                cx.simulate_click(at, Modifiers::default());
            };
            let sent = |cx: &mut VisualTestContext| {
                let run = state.read_with(cx, |s, _| s.manager.running().cloned())?;
                let all = format!("{:?}", run.request).contains("delete_lists: true");
                Some((run.id, all))
            };
            let answer = |cx: &mut VisualTestContext, id, result| {
                state.update(cx, |s, cx| {
                    assert!(s.manager.finish(id, result));
                    cx.notify();
                });
                cx.run_until_parked();
            };

            click(&mut cx, "confirm-remove-plugin");
            let (id, delete_lists) = sent(&mut cx).expect("a removal");
            assert!(!delete_lists, "nobody confirmed the lists yet");
            answer(&mut cx, id, Err(REFUSAL.to_owned()));
            click(&mut cx, "confirm-remove-plugin");
            assert_eq!(sent(&mut cx), None, "no tick, no request");
            assert!(!closed.get(), "the dialog asks");
            click(&mut cx, "delete-saved-lists");
            if accept {
                click(&mut cx, "confirm-remove-plugin");
                let (id, delete_lists) = sent(&mut cx).expect("a second removal");
                assert!(delete_lists);
                assert_eq!(cx.debug_bounds("delete-saved-lists"), None, "no live tick");
                answer(&mut cx, id, Ok(PluginDone::Removed("notes".into())));
            } else {
                click(&mut cx, "cancel-remove-plugin");
                assert_eq!(sent(&mut cx), None, "Cancel keeps everything");
            }
            assert!(closed.get(), "the dialog closed");
        }
    }
}
