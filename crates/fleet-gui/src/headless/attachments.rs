//! Headless screenshots and checks of attachments: the composer's tray, the
//! drop target, and a sent message that carries files.
//!
//! Every file gets there the way it would in the app: dropped through GPUI's
//! file-drop events at the composer's position, pasted with `Cmd-V` from a
//! clipboard holding image data, and looked at on the background executor.
//! A sent message arrives as the daemon delivers it (an item upsert whose
//! attached blocks point at the session's copies).

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow, bail};
use fleet_core::attachment::{Attachment, AttachmentKind};
use fleet_core::event::{ContentBlock, Item, ItemBody, Role};
use fleet_core::model::SessionState;
use fleet_core::{ItemId, SessionId, TurnId};
use gpui::{
    ClipboardItem, ExternalPaths, FileDropEvent, Image, ImageFormat, InputEvent as _, Pixels, Point,
};
use smallvec::SmallVec;

use super::HeadlessApp;
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::views::Workspace;

/// A small screenshot-like PNG (a terminal with red error lines).
const SCREENSHOT: &[u8] = include_bytes!("../../tests/data/attachment-screenshot.png");

impl HeadlessApp {
    /// The composer's attachment tray, as the composer holds it: each file's
    /// name, and why the last addition left something out.
    pub fn composer_tray(&mut self) -> (Vec<String>, Option<String>) {
        let window = self.window;
        window
            .read_with(&self.cx, Workspace::composer_tray)
            .unwrap_or_default()
    }

    /// Drags `paths` from the platform over the window to `at` and, when
    /// `drop` is set, drops them there; otherwise they stay hovering (the
    /// drop target shows).
    pub fn drag_files(&mut self, paths: &[PathBuf], at: Point<Pixels>, drop: bool) {
        let paths = ExternalPaths(paths.iter().cloned().collect::<SmallVec<_>>());
        self.file_drop(&[
            FileDropEvent::Entered {
                position: at,
                paths,
            },
            FileDropEvent::Pending { position: at },
        ]);
        if drop {
            // What the platform sends for a drop: the drop, then the drag
            // leaving the window and its session ending.
            self.file_drop(&[
                FileDropEvent::Submit { position: at },
                FileDropEvent::Exited,
                FileDropEvent::Ended,
            ]);
        }
    }

    /// Dispatches `events` as the platform would, then lets a frame draw.
    fn file_drop(&mut self, events: &[FileDropEvent]) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                for event in events {
                    window.dispatch_event(event.clone().to_platform_input(), cx);
                }
            })
            .ok();
        self.settle();
    }

    /// Ends a drag left hovering by [`Self::drag_files`] without a drop.
    pub fn cancel_drag(&mut self) {
        self.file_drop(&[FileDropEvent::Exited, FileDropEvent::Ended]);
    }

    /// Puts `item` on the (in-memory) clipboard.
    pub fn set_clipboard(&mut self, item: ClipboardItem) {
        self.cx.update(|cx| cx.write_to_clipboard(item));
    }

    /// Where a drop lands on the composer: the middle of its input.
    fn composer_point(&mut self) -> Result<Point<Pixels>> {
        let probe = self
            .composer_probe()
            .ok_or_else(|| anyhow!("the composer has not painted"))?;
        Ok(probe.bounds.center())
    }
}

/// The files the shots attach, written to a scratch folder that is removed
/// when it drops.
struct Scratch {
    dir: PathBuf,
}

impl Scratch {
    fn new() -> Result<Self> {
        let dir = std::env::temp_dir().join(format!("fleet-attach-shots-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("Design notes"))
            .with_context(|| format!("creating {}", dir.display()))?;
        std::fs::write(
            dir.join("Screenshot 2026-11-04 at 10.42.17.png"),
            SCREENSHOT,
        )?;
        std::fs::write(
            dir.join("build-output.log"),
            "error[E0425]: cannot find value `config` in this scope\n".repeat(40),
        )?;
        std::fs::write(dir.join("SPEC.md"), "# Attachments\n\nPaste, drop, pick.\n")?;
        Ok(Self { dir })
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A user message as the daemon delivers it once sent: the text, then the
/// attached copies.
fn sent_message(scratch: &Scratch) -> Item {
    let attached = |name: &str, shown: &str, kind, mime: &str| {
        let path = scratch.path(name);
        let size = std::fs::metadata(&path).map_or(0, |m| m.len());
        ContentBlock::attached(
            &path.to_string_lossy(),
            Attachment {
                name: shown.into(),
                kind,
                mime: mime.into(),
                size,
            },
        )
    };
    Item {
        id: ItemId::new(),
        turn: Some(TurnId::new()),
        body: ItemBody::Message {
            role: Role::User,
            content: vec![
                ContentBlock::Text {
                    text:
                        "The build fails after the config change. Here is the screen and the log."
                            .into(),
                },
                attached(
                    "Screenshot 2026-11-04 at 10.42.17.png",
                    "Screenshot 2026-11-04 at 10.42.17.png",
                    AttachmentKind::Image,
                    "image/png",
                ),
                attached(
                    "build-output.log",
                    "build-output.log",
                    AttachmentKind::File,
                    "text/plain",
                ),
            ],
        },
        native_id: None,
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

/// Renders the attachment shots into `dir` and returns the written paths:
/// `attachments-composer-{dark,light}` (a tray with a dropped screenshot, a
/// pasted image and a log, and a folder refused), `attachments-drop-target-{dark,light}`
/// (files hovering over the composer) and `attachments-sent-{dark,light}` (a sent
/// message with its files). Checks the tray on the way.
///
/// # Errors
///
/// Fails when rendering fails or the composer does not behave.
pub fn render_attachment_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let scratch = Scratch::new()?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();

    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(id, SessionState::Idle);
    app.open_transcript(
        vec![
            sample::user("Can you look at the failing build?"),
            sample::assistant("Sure. Send me what you see and the build output."),
        ],
        None,
    )?;
    app.type_in_composer("Why does the build fail after the config change?");
    let at = app.composer_point()?;

    // Files dragged over the composer: the drop target.
    let screenshot = scratch.path("Screenshot 2026-11-04 at 10.42.17.png");
    let log = scratch.path("build-output.log");
    let folder = scratch.path("Design notes");
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        app.drag_files(std::slice::from_ref(&screenshot), at, false);
        let path = dir.join(format!("attachments-drop-target-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
        app.cancel_drag();
    }
    app.toggle_theme();
    if !app.composer_tray().0.is_empty() {
        bail!("a drag that was not dropped attached something");
    }

    // Dropped: a screenshot, a log and a folder (refused, said inline).
    app.drag_files(&[screenshot.clone(), log.clone(), folder], at, true);
    let (names, error) = app.composer_tray();
    if names != ["Screenshot 2026-11-04 at 10.42.17.png", "build-output.log"] {
        bail!("dropped files: {names:?}");
    }
    if error.as_deref() != Some("Design notes is a folder; attach the files in it") {
        bail!("the folder was not refused: {error:?}");
    }
    // Pasted image data (a screenshot on the clipboard), through Cmd-V.
    app.set_clipboard(ClipboardItem::new_image(&Image::from_bytes(
        ImageFormat::Png,
        SCREENSHOT.to_vec(),
    )));
    app.press(crate::primary_key!("v"))?;
    let (names, _) = app.composer_tray();
    if names.last().map(String::as_str) != Some("Pasted image 1.png") {
        bail!("the pasted image is missing: {names:?}");
    }
    // Text on the clipboard stays text.
    app.set_clipboard(ClipboardItem::new_string(" (since Tuesday)".into()));
    app.press(crate::primary_key!("v"))?;
    if app.composer_tray().0.len() != 3 {
        bail!("pasted text became an attachment");
    }
    // A drop after typing (GPUI counts nothing as hovered after a key press
    // until the mouse moves, and a drag from Finder moves no mouse): it still
    // lands, and a file already attached is not added twice.
    app.drag_files(&[log, scratch.path("SPEC.md")], at, true);
    let (names, _) = app.composer_tray();
    if names.len() != 4 || names[3] != "SPEC.md" {
        bail!("a second drop: {names:?}");
    }
    // A folder again, so the shot shows the refusal.
    app.drag_files(&[scratch.path("Design notes")], at, true);
    let (names, error) = app.composer_tray();
    if names.len() != 4 || error.is_none() {
        bail!("the second folder drop: {names:?} {error:?}");
    }
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        let path = dir.join(format!("attachments-composer-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    app.toggle_theme();

    // Backspace in an empty box removes the last attachment.
    app.type_in_composer("");
    app.press("backspace")?;
    if app.composer_tray().0.len() != 3 {
        bail!("Backspace in an empty box did not remove the last attachment");
    }

    // A sent message with its files, as the daemon delivers it (the tray
    // emptied first, the way an accepted message leaves it).
    app.press("backspace backspace backspace")?;
    if !app.composer_tray().0.is_empty() {
        bail!("the tray did not empty");
    }
    deliver(&mut app, id, sent_message(&scratch));
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        let path = dir.join(format!("attachments-sent-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    Ok(written)
}

fn deliver(app: &mut HeadlessApp, id: SessionId, item: Item) {
    app.deliver(id, vec![sample::upsert(id, 10, item)]);
    app.settle();
}
