//! Asking the user for a folder or files, behind a seam.
//!
//! A form that wants a folder (the plugin forms' Browse button) calls
//! [`pick_folder`]; the composer's attach button calls [`pick_files`]. The app
//! answers with the platform's native dialog ([`NativePicker`], GPUI's
//! `prompt_for_paths`); the headless harness and the tests install a
//! [`FixedPicker`] with [`set_picker`], so no dialog ever opens where nobody
//! can answer it.

use std::path::PathBuf;
use std::rc::Rc;

use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use gpui::{App, Global, PathPromptOptions, SharedString};

/// What a folder picker answers: the chosen folder, or `None` when the user
/// cancelled (or the platform could not show the dialog).
pub type Picked = LocalBoxFuture<'static, Option<PathBuf>>;

/// What a files picker answers: the chosen files (none when the user
/// cancelled).
pub type PickedFiles = LocalBoxFuture<'static, Vec<PathBuf>>;

/// Something that can ask the user for a folder or files.
pub trait FolderPicker: 'static {
    /// Starts the dialog. `prompt` is the confirm button's label. The future
    /// resolves when the dialog closes; the UI thread keeps running meanwhile.
    fn pick_folder(&self, prompt: &str, cx: &App) -> Picked;

    /// Starts a dialog for one or more files (no folders), as
    /// [`FolderPicker::pick_folder`].
    fn pick_files(&self, prompt: &str, cx: &App) -> PickedFiles;
}

/// The platform's folder dialog.
#[derive(Debug, Default, Clone, Copy)]
pub struct NativePicker;

impl FolderPicker for NativePicker {
    fn pick_folder(&self, prompt: &str, cx: &App) -> Picked {
        let answer = cx.prompt_for_paths(PathPromptOptions {
            files: false,
            directories: true,
            multiple: false,
            prompt: Some(SharedString::from(prompt.to_owned())),
        });
        async move {
            // A dropped sender (no dialog could be shown) and a cancelled
            // dialog both mean "nothing chosen".
            answer.await.ok()?.ok()??.into_iter().next()
        }
        .boxed_local()
    }

    fn pick_files(&self, prompt: &str, cx: &App) -> PickedFiles {
        let answer = cx.prompt_for_paths(PathPromptOptions {
            files: true,
            directories: false,
            multiple: true,
            prompt: Some(SharedString::from(prompt.to_owned())),
        });
        async move {
            answer
                .await
                .ok()
                .and_then(Result::ok)
                .flatten()
                .unwrap_or_default()
        }
        .boxed_local()
    }
}

/// A picker that always answers the same, without showing anything: for the
/// headless harness and tests.
#[derive(Debug, Clone)]
pub struct FixedPicker(pub Option<PathBuf>);

impl FolderPicker for FixedPicker {
    fn pick_folder(&self, _prompt: &str, _cx: &App) -> Picked {
        let answer = self.0.clone();
        async move { answer }.boxed_local()
    }

    fn pick_files(&self, _prompt: &str, _cx: &App) -> PickedFiles {
        let answer: Vec<PathBuf> = self.0.iter().cloned().collect();
        async move { answer }.boxed_local()
    }
}

struct PickerGlobal(Rc<dyn FolderPicker>);

impl Global for PickerGlobal {}

/// Installs `picker` for the whole app, replacing the native one.
pub fn set_picker(cx: &mut App, picker: impl FolderPicker) {
    cx.set_global(PickerGlobal(Rc::new(picker)));
}

/// Asks the user for a folder with the installed picker (the native one
/// unless [`set_picker`] replaced it).
pub fn pick_folder(prompt: &str, cx: &App) -> Picked {
    match cx.try_global::<PickerGlobal>() {
        Some(PickerGlobal(picker)) => picker.pick_folder(prompt, cx),
        None => NativePicker.pick_folder(prompt, cx),
    }
}

/// Asks the user for files with the installed picker.
pub fn pick_files(prompt: &str, cx: &App) -> PickedFiles {
    match cx.try_global::<PickerGlobal>() {
        Some(PickerGlobal(picker)) => picker.pick_files(prompt, cx),
        None => NativePicker.pick_files(prompt, cx),
    }
}
