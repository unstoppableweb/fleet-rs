//! The composer's attachments: the tray above the input and the three ways
//! files get into it (as in Canopy):
//!
//! - **drop** files from Finder onto the composer (`ExternalPaths`); the box
//!   shows the drop target while they are over it;
//! - **paste**: file URLs copied in Finder, or image data (a screenshot) put
//!   on the clipboard. Text on the clipboard stays text: only a clipboard
//!   that carries files or an image is taken here, before the input sees the
//!   paste;
//! - **pick** with the paperclip button or `Cmd-U` (`Ctrl-U` elsewhere),
//!   which opens the platform's file chooser while the composer has focus.
//!
//! A dropped or picked path is looked at on the background executor
//! ([`probe`]); nothing here reads a file on the UI thread. Backspace in an
//! empty box removes the last attachment; each pill's `X` removes that one.
//! The files go with the message (`Action::SendTurn.attachments`), are held
//! with its text while the daemon decides, and are cleared only when it
//! accepts the message.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use fleet_core::SessionId;
use fleet_core::attachment::AttachmentKind;
use gpui::{
    AnyElement, App, ClipboardEntry, Context, DispatchPhase, DragMoveEvent, ExternalPaths, Image,
    ImageSource, InteractiveElement, IntoElement as _, KeyBinding, MouseUpEvent,
    ParentElement as _, StatefulInteractiveElement as _, Styled, actions, canvas, div, px,
};

use super::{Composer, Mode};
use crate::model::attachments::{Source, Tray, probe};
use crate::picker::pick_files;
use crate::theme::{Theme, radius};
use crate::ui::text_input::{Backspace, Paste};
use crate::ui::{
    AttachmentPill, Button, ButtonSize, ButtonVariant, Icon, IconName, InlineNote, NoteTone, space,
};

actions!(composer, [AttachFiles]);

/// Registers `Cmd-U` (`Ctrl-U` off macOS): attach files to the message in
/// the focused composer. It does nothing when no composer has focus.
pub fn bind_keys(cx: &mut App) {
    #[cfg(target_os = "macos")]
    cx.bind_keys([KeyBinding::new("cmd-u", AttachFiles, None)]);
    #[cfg(not(target_os = "macos"))]
    cx.bind_keys([KeyBinding::new("ctrl-u", AttachFiles, None)]);
}

/// Most trays kept for sessions the user switched away from (as drafts).
const MAX_TRAYS: usize = 32;

/// The tray of every session but the open one, and the decoded thumbnails
/// of pasted images.
#[derive(Debug, Default)]
pub(super) struct Trays {
    /// The open session's.
    pub(super) current: Tray,
    others: HashMap<SessionId, Tray>,
    /// Pasted images, decoded once, by the tray's key for them.
    thumbs: HashMap<u64, Arc<Image>>,
    /// The files being dragged over the composer, while they are over it.
    dragging: Option<Vec<PathBuf>>,
}

impl Trays {
    /// Puts the open session's tray away under `prev` and takes out `now`'s.
    pub(super) fn switch(&mut self, prev: Option<SessionId>, now: Option<SessionId>) {
        let tray = std::mem::take(&mut self.current);
        if let Some(prev) = prev
            && !tray.is_empty()
        {
            if self.others.len() >= MAX_TRAYS {
                self.others.clear();
            }
            self.others.insert(prev, tray);
        }
        self.current = now
            .and_then(|id| self.others.remove(&id))
            .unwrap_or_default();
        self.prune();
    }

    /// The tray of `session`, open or put away.
    fn of(&mut self, open: Option<SessionId>, session: SessionId) -> &mut Tray {
        if open == Some(session) {
            &mut self.current
        } else {
            self.others.entry(session).or_default()
        }
    }

    /// The message was accepted: its files are gone from the tray.
    pub(super) fn sent(&mut self, open: Option<SessionId>, session: SessionId) {
        if open == Some(session) {
            self.current.clear();
        } else {
            self.others.remove(&session);
        }
        self.prune();
    }

    /// Drops the thumbnails no tray needs any more.
    fn prune(&mut self) {
        let Self {
            current,
            others,
            thumbs,
            ..
        } = self;
        if thumbs.is_empty() {
            return;
        }
        thumbs.retain(|key, _| {
            current.pasted_keys().any(|k| k == *key)
                || others.values().any(|t| t.pasted_keys().any(|k| k == *key))
        });
    }
}

/// Whether the open session's agent takes attachments, and images as images.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AttachCaps {
    /// Why files cannot be attached now, if they cannot.
    pub(super) blocked: Option<&'static str>,
    /// Images reach the model as images (else as files it reads).
    pub(super) images: bool,
}

impl Composer {
    /// What the open session can take. Unknown capabilities (the catalog has
    /// not loaded) count as yes: the daemon decides.
    pub(super) fn attach_caps(&self, mode: Mode, cx: &App) -> AttachCaps {
        let s = self.state.read(cx);
        let caps = s
            .session
            .as_ref()
            .and_then(|slot| s.model.session(slot.id()))
            .and_then(|row| s.harnesses.entry(&row.harness))
            .map(|e| &e.caps);
        let blocked = if let Mode::Blocked(why) = mode {
            Some(why)
        } else if caps.is_some_and(|c| !c.attachments) {
            Some("This agent can't take attached files")
        } else {
            None
        };
        AttachCaps {
            blocked,
            images: caps.is_none_or(|c| c.image_input),
        }
    }

    fn can_attach(&self, cx: &App) -> Result<(), &'static str> {
        let mode = self.mode(cx);
        if self.sending.is_some() && self.sending == self.session {
            return Err("Wait until the message is sent");
        }
        self.attach_caps(mode, cx).blocked.map_or(Ok(()), Err)
    }

    /// Adds files at `paths` to the open session's tray, once they have been
    /// looked at off the UI thread.
    pub(super) fn add_paths(&mut self, paths: Vec<PathBuf>, cx: &mut Context<'_, Self>) {
        let Some(session) = self.session else {
            return;
        };
        if let Err(why) = self.can_attach(cx) {
            self.trays.current.note(why);
            cx.notify();
            return;
        }
        if paths.is_empty() {
            return;
        }
        let looked = cx.background_executor().spawn(async move { probe(paths) });
        cx.spawn(async move |this, cx| {
            let found = looked.await;
            this.update(cx, |this, cx| {
                // The user may have switched sessions meanwhile: the files go
                // to the session they were dropped on.
                this.trays.of(this.session, session).add_probed(found);
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    /// Takes the clipboard's files or image as attachments; anything else is
    /// left for the input to paste as text.
    fn paste(&mut self, cx: &mut Context<'_, Self>) {
        let Some(item) = cx.read_from_clipboard() else {
            return;
        };
        let mut paths = Vec::new();
        let mut images = Vec::new();
        for entry in item.into_entries() {
            match entry {
                ClipboardEntry::ExternalPaths(p) => paths.extend(p.paths().iter().cloned()),
                ClipboardEntry::Image(image) => images.push(image),
                ClipboardEntry::String(_) => {}
            }
        }
        if paths.is_empty() && images.is_empty() {
            return;
        }
        cx.stop_propagation();
        if !paths.is_empty() {
            // A file copied in Finder: its path, not the icon image beside it.
            self.add_paths(paths, cx);
            return;
        }
        if let Err(why) = self.can_attach(cx) {
            self.trays.current.note(why);
            cx.notify();
            return;
        }
        for image in images {
            let key = image.id;
            let bytes: Arc<[u8]> = image.bytes.as_slice().into();
            if self
                .trays
                .current
                .add_pasted(bytes, image.format.extension(), key)
            {
                self.trays.thumbs.insert(key, Arc::new(image));
            }
        }
        cx.notify();
    }

    /// Opens the file chooser; the chosen files join the tray.
    pub(super) fn pick(&mut self, cx: &mut Context<'_, Self>) {
        if let Err(why) = self.can_attach(cx) {
            self.trays.current.note(why);
            cx.notify();
            return;
        }
        let chosen = pick_files("Attach", cx);
        cx.spawn(async move |this, cx| {
            let paths = chosen.await;
            this.update(cx, |this, cx| this.add_paths(paths, cx)).ok();
        })
        .detach();
    }

    fn remove(&mut self, id: u64, cx: &mut Context<'_, Self>) {
        self.trays.current.remove(id);
        self.trays.prune();
        cx.notify();
    }

    /// Backspace in an empty box removes the last attachment.
    fn backspace(&mut self, cx: &mut Context<'_, Self>) {
        let held = self.sending.is_some() && self.sending == self.session;
        if held || !self.input.read(cx).is_empty() || !self.trays.current.remove_last() {
            return;
        }
        cx.stop_propagation();
        self.trays.prune();
        cx.notify();
    }

    /// Hooks the file drag, paste, Backspace and `Cmd-U` onto the composer
    /// box (the drop itself is [`Composer::drop_layer`]'s).
    ///
    /// The drag is followed with `on_drag_move`, not GPUI's `drag_over` and
    /// `on_drop`: those ask whether the box is hovered, and GPUI counts nothing
    /// as hovered after a key press until the mouse moves, while a drag from
    /// Finder sends the window no mouse moves. Someone who types and then drops
    /// a file would see nothing happen.
    pub(super) fn wire_attachments<E: InteractiveElement + Styled>(
        element: E,
        cx: &mut Context<'_, Self>,
    ) -> E {
        element
            .relative()
            .on_drag_move(
                cx.listener(|this, e: &DragMoveEvent<ExternalPaths>, _, cx| {
                    let over = e.bounds.contains(&e.event.position);
                    let was = this.trays.dragging.is_some();
                    this.trays.dragging = over.then(|| e.drag(cx).paths().to_vec());
                    if over != was {
                        cx.notify();
                    }
                }),
            )
            .capture_action(cx.listener(|this, _: &Paste, _, cx| this.paste(cx)))
            .capture_action(cx.listener(|this, _: &Backspace, _, cx| this.backspace(cx)))
            .on_action(cx.listener(|this, _: &AttachFiles, _, cx| this.pick(cx)))
    }

    /// Takes a drop on the composer, and while files are over it, covers the
    /// box with the drop target. The drop is a mouse-up inside the box while
    /// a drag of files is active (see [`Composer::wire_attachments`] for why
    /// it is not `on_drop`).
    pub(super) fn drop_layer(&mut self, cx: &mut Context<'_, Self>) -> Vec<AnyElement> {
        if !cx.has_active_drag() {
            self.trays.dragging = None;
        }
        let this = cx.entity().downgrade();
        let catcher = canvas(
            |_, _, _| (),
            move |bounds, (), window, _| {
                let this = this.clone();
                window.on_mouse_event(move |e: &MouseUpEvent, phase, window, cx| {
                    if phase != DispatchPhase::Bubble
                        || !bounds.contains(&e.position)
                        || !cx.has_active_drag()
                    {
                        return;
                    }
                    let Some(this) = this.upgrade() else {
                        return;
                    };
                    let Some(paths) = this.update(cx, |this, _| this.trays.dragging.take()) else {
                        return;
                    };
                    cx.stop_active_drag(window);
                    cx.stop_propagation();
                    this.update(cx, |this, cx| this.add_paths(paths, cx));
                });
            },
        )
        .absolute()
        .top_0()
        .left_0()
        .size_full()
        .into_any_element();
        let mut layers = vec![catcher];
        if self.trays.dragging.is_some() {
            let t = *cx.global::<Theme>();
            layers.push(
                div()
                    .absolute()
                    .top_0()
                    .left_0()
                    .size_full()
                    .flex()
                    .items_center()
                    .justify_center()
                    .gap(px(space::INLINE))
                    .rounded(px(radius::LG))
                    .border_2()
                    .border_color(t.line_focus)
                    .bg(t.bg_tertiary)
                    .text_color(t.fg_secondary)
                    .child(Icon::new(IconName::Paperclip).color(t.fg_secondary))
                    .child("Drop files to attach")
                    .into_any_element(),
            );
        }
        layers
    }

    /// The paperclip button of the footer.
    pub(super) fn attach_button(caps: AttachCaps, cx: &mut Context<'_, Self>) -> AnyElement {
        let tip = caps.blocked.unwrap_or(if cfg!(target_os = "macos") {
            "Attach files (\u{2318}U)"
        } else {
            "Attach files (Ctrl+U)"
        });
        div()
            .id("attach-tip")
            .tooltip(crate::ui::Tooltip::text(tip))
            .child(
                Button::icon_only("attach", IconName::Paperclip)
                    .variant(ButtonVariant::Ghost)
                    .size(ButtonSize::Compact)
                    .disabled(caps.blocked.is_some())
                    .on_click(cx.listener(|this, _, _, cx| this.pick(cx))),
            )
            .into_any_element()
    }

    /// The tray: one pill per file, then why something was left out, or that
    /// images go as files to an agent that takes none. `None` when empty.
    pub(super) fn tray_view(
        &self,
        caps: AttachCaps,
        held: bool,
        cx: &mut Context<'_, Self>,
    ) -> Option<AnyElement> {
        let tray = &self.trays.current;
        if tray.is_empty() && tray.error().is_none() {
            return None;
        }
        let pills = tray.items().iter().map(|item| {
            let mut pill = AttachmentPill::new(
                ("attachment", item.id),
                item.name.to_string(),
                item.kind,
                item.size,
            );
            if item.kind == AttachmentKind::Image {
                let thumb: Option<ImageSource> = match &item.source {
                    Source::Path(path) => Some(path.clone().into()),
                    Source::Pasted { key, .. } => {
                        self.trays.thumbs.get(key).cloned().map(Into::into)
                    }
                };
                if let Some(thumb) = thumb {
                    pill = pill.thumbnail(thumb);
                }
            }
            if !held {
                let id = item.id;
                pill = pill.on_remove(cx.listener(move |this, _, _, cx| this.remove(id, cx)));
            }
            pill
        });
        let note = tray
            .error()
            .map(|why| InlineNote::new(NoteTone::Destructive, why.to_owned()))
            .or_else(|| {
                (tray.has_image() && !caps.images).then(|| {
                    InlineNote::new(
                        NoteTone::Info,
                        "This agent gets images as files it can read, not as pictures",
                    )
                })
            });
        Some(
            div()
                .w_full()
                .flex()
                .flex_col()
                .gap(px(space::TIGHT))
                .child(
                    div()
                        .w_full()
                        .flex()
                        .flex_row()
                        .flex_wrap()
                        .gap(px(space::TIGHT))
                        .children(pills),
                )
                .children(note)
                .into_any_element(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trays_follow_their_session_and_drop_unused_thumbnails() {
        let (a, b) = (SessionId::new(), SessionId::new());
        let mut trays = Trays::default();
        trays.switch(None, Some(a));
        trays.current.add_pasted(Arc::from(&[1u8][..]), "png", 7);
        trays.thumbs.insert(
            7,
            Arc::new(Image::from_bytes(gpui::ImageFormat::Png, vec![1])),
        );
        // To b and back: a's tray (and its thumbnail) waited.
        trays.switch(Some(a), Some(b));
        assert!(trays.current.is_empty());
        assert!(trays.thumbs.contains_key(&7));
        trays.switch(Some(b), Some(a));
        assert_eq!(trays.current.items().len(), 1);
        // A message accepted for a: gone, thumbnail too.
        trays.sent(Some(a), a);
        assert!(trays.current.is_empty() && trays.thumbs.is_empty());
        // Files that arrive for a session that is not open wait for it.
        trays.of(Some(a), b).note("x");
        trays.switch(Some(a), Some(b));
        assert_eq!(trays.current.error(), Some("x"));
    }
}
