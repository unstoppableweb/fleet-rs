//! The add-project dialog: one field for a local path or a git URL, and a
//! "Browse…" button that opens the platform's folder chooser.
//!
//! Adding is quick to answer and slow to finish: the daemon registers the
//! project at once and makes its mirror afterwards. The dialog therefore
//! stays open only until the daemon has accepted the request (the project
//! appears in the sidebar, preparing, and is selected), or says why not, which
//! shows here, inline, next to the field that caused it.

use std::path::PathBuf;

use fleet_core::ProjectId;
use gpui::{
    AppContext as _, Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable,
    InteractiveElement as _, IntoElement, ParentElement as _, Render, Subscription, Window, div,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::bridge::Action;
use crate::model::{NodeKey, PROJECT_INPUT_PLACEHOLDER, ProjectInput};
use crate::picker::pick_folder;
use crate::state::{AddedProject, AppState};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, Dialog, Field, IconName, Notice, NoticeIntent, TextInput,
    TextInputEvent,
};

/// What the folder chooser's answer means for the field: the first folder
/// picked, as the text to show. `None` for a cancelled prompt.
#[must_use]
pub(super) fn chosen_text(picked: &[PathBuf]) -> Option<String> {
    picked.first().map(|p| p.display().to_string())
}

/// The reason alone: the bridge words a failure as "Could not add the
/// project: <reason>" for the page notice, and the client names the error
/// class ("invalid request: ..."); the dialog's own title says what failed,
/// and the class is not the user's business.
#[must_use]
pub(super) fn reason_of(error: &str) -> String {
    let error = error
        .strip_prefix("Could not add the project: ")
        .unwrap_or(error);
    error
        .strip_prefix("invalid request: ")
        .unwrap_or(error)
        .to_owned()
}

/// Where the dialog is in adding.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Phase {
    /// Waiting for the user.
    Editing,
    /// The request is with the daemon; `source` is what was sent, which the
    /// daemon's answer carries back.
    Adding { source: String },
}

/// What the daemon's answer to the dialog's request means for it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Next {
    /// Not answered yet (or the answer is not this request's, or the project
    /// has not reached the model).
    Wait,
    /// Refused: show the reason, let the user fix the field.
    Failed(String),
    /// Accepted: select this project and close.
    Added(ProjectId),
}

/// Decides from the state's recorded answer, for the request that sent
/// `source`. `known` says whether a project is in the model yet: the answer
/// and the project's event arrive separately, and selecting needs the row.
fn next_step(
    source: &str,
    answer: Option<&AddedProject>,
    known: impl Fn(ProjectId) -> bool,
) -> Next {
    match answer {
        Some(a) if a.source == source => match &a.result {
            Err(error) => Next::Failed(reason_of(error)),
            Ok(id) if known(*id) => Next::Added(*id),
            Ok(_) => Next::Wait,
        },
        _ => Next::Wait,
    }
}

/// The dialog.
pub(super) struct AddProjectDialog {
    state: Entity<AppState>,
    input: Entity<TextInput>,
    phase: Phase,
    /// The daemon's reason the last attempt failed.
    error: Option<String>,
    focus: FocusHandle,
    _subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for AddProjectDialog {}

impl Focusable for AddProjectDialog {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl AddProjectDialog {
    /// A dialog with an empty field.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let input = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_placeholder(PROJECT_INPUT_PLACEHOLDER.to_owned(), cx);
            input
        });
        let subs = vec![
            cx.subscribe(&input, |this, _, event: &TextInputEvent, cx| match event {
                TextInputEvent::Submit => this.submit(cx),
                TextInputEvent::Cancel => cx.emit(DismissEvent),
                TextInputEvent::Changed => {
                    // Typing again is a new attempt.
                    this.error = None;
                    cx.notify();
                }
            }),
            cx.observe(&state, |this, _, cx| this.follow_request(cx)),
            // Closed in any way (Escape, a click away, added): nobody is
            // waiting for an answer any more.
            cx.on_release(|this, cx| {
                this.state.update(cx, |s, _| {
                    s.adding_project = None;
                    s.added_project = None;
                });
            }),
        ];
        Self {
            state,
            input,
            phase: Phase::Editing,
            error: None,
            focus: cx.focus_handle(),
            _subs: subs,
        }
    }

    /// The field's focus handle, for the workspace to focus on open.
    #[must_use]
    pub(super) fn first_focus(&self, cx: &gpui::App) -> FocusHandle {
        self.input.focus_handle(cx)
    }

    /// Types `text` into the field (the headless harness).
    #[cfg(feature = "headless")]
    pub(super) fn type_text(&mut self, text: &str, cx: &mut Context<'_, Self>) {
        self.input.update(cx, |input, cx| input.set_text(text, cx));
    }

    /// The reason shown under the field (the headless harness checks).
    #[cfg(feature = "headless")]
    pub(super) fn shown_error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Presses "Add project" (the headless harness).
    #[cfg(feature = "headless")]
    pub(super) fn press_submit(&mut self, cx: &mut Context<'_, Self>) {
        self.submit(cx);
    }

    fn typed(&self, cx: &gpui::App) -> Option<ProjectInput> {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        ProjectInput::parse(self.input.read(cx).text(), home.as_deref())
    }

    /// Opens the folder chooser (the app-wide [`crate::picker`], native in
    /// the app and scripted in tests); the answer fills the field.
    ///
    /// What the answer does is [`Self::picked`].
    fn browse(cx: &mut Context<'_, Self>) {
        let answer = pick_folder("Choose repository", cx);
        cx.spawn(async move |this, cx| {
            // A cancelled prompt, or a platform that could not show one,
            // changes nothing.
            if let Some(path) = answer.await {
                this.update(cx, |this, cx| this.picked(&[path], cx)).ok();
            }
        })
        .detach();
    }

    /// The folders the chooser returned: the first fills the field, the way
    /// typing it would.
    pub(super) fn picked(&mut self, paths: &[PathBuf], cx: &mut Context<'_, Self>) {
        if let Some(text) = chosen_text(paths) {
            self.input.update(cx, |input, cx| input.set_text(&text, cx));
            self.error = None;
            cx.notify();
        }
    }

    fn submit(&mut self, cx: &mut Context<'_, Self>) {
        if self.phase != Phase::Editing {
            return;
        }
        let Some(source) = self.typed(cx) else {
            return;
        };
        let path = match source {
            ProjectInput::Local(path) => path.display().to_string(),
            ProjectInput::Remote(url) => url,
        };
        self.error = None;
        self.phase = Phase::Adding {
            source: path.clone(),
        };
        // The answer to exactly this request comes back through the state,
        // keyed by what was sent: another project landing meanwhile (an
        // import) or an unrelated failure is not this dialog's business.
        self.state.update(cx, |s, cx| {
            s.adding_project = Some(path.clone());
            s.added_project = None;
            s.act(Action::AddProject { path }, cx);
        });
        cx.notify();
    }

    /// While adding: the daemon accepted this request (select the project and
    /// close), or refused it (show the reason, let the user fix the field).
    fn follow_request(&mut self, cx: &mut Context<'_, Self>) {
        let Phase::Adding { source } = &self.phase else {
            return;
        };
        let next = self.state.update(cx, |s, _| {
            let next = next_step(source, s.added_project.as_ref(), |id| {
                s.model.project(id).is_some()
            });
            if next != Next::Wait {
                s.added_project = None;
            }
            next
        });
        match next {
            Next::Wait => {}
            Next::Failed(reason) => {
                self.phase = Phase::Editing;
                self.error = Some(reason);
                cx.notify();
            }
            Next::Added(id) => {
                self.state.update(cx, |s, cx| {
                    s.model.select_key(NodeKey::Project(id));
                    s.reveal = true;
                    cx.notify();
                });
                cx.emit(DismissEvent);
            }
        }
    }
}

impl Render for AddProjectDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let adding = matches!(self.phase, Phase::Adding { .. });
        let typed = self.typed(cx);
        let description = typed.as_ref().map_or(
            "A local git repository or a git URL. Fleet keeps its own mirror and never changes your checkout.",
            ProjectInput::describe,
        );
        let focused = self.input.focus_handle(cx).is_focused(window);
        let browse = Button::new("browse-folder", "Browse\u{2026}")
            .icon(IconName::Folder)
            .variant(ButtonVariant::Secondary)
            .size(ButtonSize::Compact)
            .disabled(adding)
            .on_click(cx.listener(|_, _, _, cx| Self::browse(cx)));
        let mut dialog = Dialog::new("Add project")
            .subtitle("Register a repository fleet should manage.")
            .body(
                Field::new(self.input.clone())
                    .label("Repository")
                    .description(description)
                    .mono()
                    .focused(focused)
                    .trailing(browse),
            );
        if let Some(error) = &self.error {
            dialog = dialog.body(
                Notice::new(NoticeIntent::Destructive, "Could not add the project")
                    .body(error.clone()),
            );
        }
        dialog = dialog
            .action(
                Button::new("cancel-form", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new(
                    "submit-form",
                    if adding {
                        "Adding\u{2026}"
                    } else {
                        "Add project"
                    },
                )
                .variant(ButtonVariant::Primary)
                .size(ButtonSize::Compact)
                .disabled(typed.is_none() || adding)
                .on_click(cx.listener(|this, _, _, cx| this.submit(cx))),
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
    use super::*;

    #[test]
    fn the_first_folder_of_the_answer_fills_the_field() {
        let picked = vec![PathBuf::from("/work/repo"), PathBuf::from("/work/other")];
        assert_eq!(chosen_text(&picked).as_deref(), Some("/work/repo"));
        assert_eq!(chosen_text(&[]), None, "a cancelled prompt picks nothing");
    }

    fn answer(source: &str, result: Result<ProjectId, String>) -> AddedProject {
        AddedProject {
            source: source.to_owned(),
            result,
        }
    }

    #[test]
    fn only_the_answer_to_this_dialogs_request_counts() {
        let mine = ProjectId::new();
        let theirs = ProjectId::new();
        let known = |id: ProjectId| id == mine || id == theirs;
        // Nothing yet.
        assert_eq!(next_step("/work/repo", None, known), Next::Wait);
        // Another request's answer (a concurrent add) is not ours.
        assert_eq!(
            next_step(
                "/work/repo",
                Some(&answer("/work/other", Ok(theirs))),
                known
            ),
            Next::Wait
        );
        assert_eq!(
            next_step(
                "/work/repo",
                Some(&answer("/work/other", Err("nope".to_owned()))),
                known
            ),
            Next::Wait
        );
        // Ours: the project it made, not whichever is newest.
        assert_eq!(
            next_step("/work/repo", Some(&answer("/work/repo", Ok(mine))), known),
            Next::Added(mine)
        );
        // Ours, but the project has not reached the model yet: keep waiting.
        assert_eq!(
            next_step("/work/repo", Some(&answer("/work/repo", Ok(mine))), |_| {
                false
            }),
            Next::Wait
        );
        // Refused: the reason, without the bridge's framing.
        assert_eq!(
            next_step(
                "/work/repo",
                Some(&answer(
                    "/work/repo",
                    Err(
                        "Could not add the project: invalid request: not a git repository"
                            .to_owned()
                    )
                )),
                known
            ),
            Next::Failed("not a git repository".to_owned())
        );
    }

    #[test]
    fn the_dialog_shows_the_reason_without_the_bridges_framing() {
        assert_eq!(
            reason_of("Could not add the project: invalid request: /x is not a git repository"),
            "/x is not a git repository"
        );
        assert_eq!(
            reason_of("Not connected to fleetd"),
            "Not connected to fleetd"
        );
    }
}
