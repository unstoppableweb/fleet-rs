//! `AttachmentPill`: one attached file, in the composer's tray and under a
//! sent message.
//!
//! A 28px capsule on `bg_primary` with a hairline (`radius::MD`): a 20px
//! thumbnail for an image whose pixels are at hand (else the kind's icon in
//! tertiary ink), the name in primary ink (truncated), the size in tertiary
//! tabular figures, and in the tray a remove `X`. Under a sent message the
//! whole pill opens the file with the system's default app. Canopy's tiles
//! are larger cards; fleet keeps the composer's height for the text (see
//! `docs/design/chat.md`, "Attachments").

use fleet_core::attachment::{AttachmentKind, Size};
use gpui::{
    AnyElement, App, ClickEvent, ElementId, ImageSource, InteractiveElement as _, IntoElement,
    ObjectFit, ParentElement as _, RenderOnce, SharedString, StatefulInteractiveElement as _,
    Styled as _, StyledImage as _, Window, div, img, px,
};

use super::icon::{Icon, IconName, IconSize};
use super::tooltip::Tooltip;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

/// Height of a pill.
pub const ATTACHMENT_PILL_HEIGHT: f32 = 28.0;
/// Widest a pill grows before its name truncates.
pub const ATTACHMENT_PILL_MAX_WIDTH: f32 = 240.0;
/// Side of the thumbnail.
const THUMB: f32 = 20.0;

type Handler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App)>;

/// One attached file.
#[derive(IntoElement)]
pub struct AttachmentPill {
    id: ElementId,
    name: SharedString,
    kind: AttachmentKind,
    size: u64,
    thumbnail: Option<ImageSource>,
    on_remove: Option<Handler>,
    on_open: Option<Handler>,
}

impl AttachmentPill {
    /// A pill for the file `name` of `kind`; a `size` of 0 (unknown) is not
    /// shown.
    #[must_use]
    pub fn new(
        id: impl Into<ElementId>,
        name: impl Into<SharedString>,
        kind: AttachmentKind,
        size: u64,
    ) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            kind,
            size,
            thumbnail: None,
            on_remove: None,
            on_open: None,
        }
    }

    /// Shows the image's pixels (decoded off the UI thread and cached by
    /// GPUI) in place of the kind's icon; the icon stays if it cannot load.
    #[must_use]
    pub fn thumbnail(mut self, source: impl Into<ImageSource>) -> Self {
        self.thumbnail = Some(source.into());
        self
    }

    /// Adds the remove `X` (the tray).
    #[must_use]
    pub fn on_remove(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_remove = Some(Box::new(handler));
        self
    }

    /// Makes the pill open the file (a sent message).
    #[must_use]
    pub fn on_open(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_open = Some(Box::new(handler));
        self
    }
}

fn kind_icon(kind: AttachmentKind, color: gpui::Hsla) -> AnyElement {
    let icon = match kind {
        AttachmentKind::Image => IconName::Image,
        AttachmentKind::File | AttachmentKind::Other => IconName::Paperclip,
    };
    Icon::new(icon)
        .size(IconSize::Sm)
        .color(color)
        .into_any_element()
}

impl RenderOnce for AttachmentPill {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let ink = t.fg_tertiary;
        let lead = match self.thumbnail {
            Some(source) => img(source)
                .size(px(THUMB))
                .rounded(px(radius::SM))
                .object_fit(ObjectFit::Cover)
                .with_fallback(move || kind_icon(self.kind, ink))
                .with_loading(move || kind_icon(self.kind, ink))
                .into_any_element(),
            None => kind_icon(self.kind, ink),
        };
        let lead = div()
            .flex_none()
            .size(px(THUMB))
            .flex()
            .items_center()
            .justify_center()
            .child(lead);
        let size = (self.size > 0).then(|| {
            div()
                .flex_none()
                .tabular()
                .text_color(t.fg_tertiary)
                .child(Size(self.size).to_string())
        });
        let tip = self.name.clone();
        let remove = self.on_remove.map(|handler| {
            let label = SharedString::from(format!("Remove {}", self.name));
            div()
                .id("remove")
                .flex_none()
                .size(px(20.))
                .flex()
                .items_center()
                .justify_center()
                .rounded(px(radius::SM))
                .text_color(t.fg_tertiary)
                .hover(move |s| s.bg(t.bg_muted).text_color(t.fg_primary))
                .tooltip(Tooltip::text(label))
                .on_click(move |e, w, cx| {
                    cx.stop_propagation();
                    handler(e, w, cx);
                })
                .child(Icon::new(IconName::X).size(IconSize::Xs))
        });
        let mut pill = div()
            .id(self.id)
            .flex_none()
            .max_w(px(ATTACHMENT_PILL_MAX_WIDTH))
            .h(px(ATTACHMENT_PILL_HEIGHT))
            .flex()
            .flex_row()
            .items_center()
            .gap(px(6.))
            .pl(px(4.))
            .pr(px(if remove.is_some() { 4. } else { 10. }))
            .rounded(px(radius::MD))
            .hairline(hw)
            .border_color(t.line_base)
            .bg(t.bg_primary)
            .type_xs()
            .child(lead)
            .child(
                div()
                    .min_w_0()
                    .truncate()
                    .text_color(t.fg_primary)
                    .child(self.name),
            )
            .children(size)
            .children(remove)
            .tooltip(Tooltip::text(tip));
        if let Some(open) = self.on_open {
            pill = pill
                .hover(move |s| s.bg(t.bg_subtle))
                .on_click(move |e, w, cx| open(e, w, cx));
        }
        pill
    }
}
