//! Floating surfaces: the menu panel and its rows, and the dialog card.
//!
//! Placement, dismissal and focus belong to the workspace's overlay layer
//! (`views::overlay`); these are only what is drawn. Overlays float above the
//! content, so unlike every in-flow surface they carry a shadow.

use gpui::{
    AnyElement, App, ClickEvent, ElementId, InteractiveElement as _, IntoElement, KeyBinding,
    ParentElement as _, Pixels, RenderOnce, SharedString, StatefulInteractiveElement as _,
    Styled as _, Window, actions, div, prelude::FluentBuilder as _, px,
};
use smallvec::SmallVec;

use super::icon::{Icon, IconName};
use super::page_header::space;
use super::tooltip::{RICH_MAX_HEIGHT, RICH_WIDTH, Tooltip};
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;
type HoverHandler = Box<dyn Fn(&bool, &mut Window, &mut App) + 'static>;

/// Height of a menu row.
pub const MENU_ROW_HEIGHT: f32 = 28.0;

/// Inset of a menu's rows from its edges.
pub const MENU_PADDING: f32 = 4.0;

/// Room a [`menu_divider`] takes between two groups, hairline excluded.
pub const MENU_DIVIDER_MARGIN: f32 = 4.0;

actions!(menu, [MenuUp, MenuDown, MenuChoose]);

/// Key context of a focused action menu that walks its rows with the keyboard
/// (the session header's actions menu). Up and Down move the highlight over
/// the rows that can be chosen, Enter chooses; Escape is the overlay's.
pub const MENU_CONTEXT: &str = "Menu";

/// Registers the action menu's key bindings: the same keys as a
/// [`Dropdown`](super::Dropdown)'s menu.
pub fn bind_keys(cx: &mut App) {
    cx.bind_keys([
        KeyBinding::new("up", MenuUp, Some(MENU_CONTEXT)),
        KeyBinding::new("down", MenuDown, Some(MENU_CONTEXT)),
        KeyBinding::new("enter", MenuChoose, Some(MENU_CONTEXT)),
    ]);
}

/// The row the keyboard lands on after moving `delta` from `current` over
/// rows whose availability is `enabled`: unavailable rows are skipped, and the
/// highlight stops at the ends (no wrap-around, as in a dropdown). From no
/// highlight, Down lands on the first available row and Up on the last.
#[must_use]
pub fn menu_step(current: Option<usize>, delta: isize, enabled: &[bool]) -> Option<usize> {
    let available = |ix: &usize| enabled.get(*ix).copied().unwrap_or(false);
    let next = match current {
        None if delta >= 0 => (0..enabled.len()).find(available),
        None => (0..enabled.len()).rev().find(available),
        Some(at) if delta >= 0 => (at + 1..enabled.len()).find(available),
        Some(at) => (0..at).rev().find(available),
    };
    next.or(current)
}

/// Gap between a menu and the explanation beside it.
pub const ASIDE_GAP: f32 = 6.0;

/// Room kept between a floating surface and the window's edge.
const OVERLAY_EDGE_MARGIN: f32 = 8.0;

/// Where a menu's explanation card sits ([`MenuSurface::aside`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AsideSide {
    /// Off the menu's left edge, `top` px below the menu's top (level with
    /// its row).
    Left {
        /// Offset from the menu's top.
        top: f32,
    },
    /// Off the menu's right edge, level with its row.
    Right {
        /// Offset from the menu's top.
        top: f32,
    },
    /// Under the menu, against its right edge: when neither side has room.
    Below,
    /// Over the menu, against its right edge: when neither side has room and
    /// the window is too short under it.
    Above,
    /// Below the menu at an explicit offset, used when clamping is needed.
    BelowAt {
        /// Offset from the menu's top.
        top: f32,
    },
    /// Over the menu at an explicit offset, used when clamping is needed.
    AboveAt {
        /// Offset from the menu's top.
        top: f32,
    },
}

/// Where a menu sits in its window, for [`AsideSide::fit`] (window pixels).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AsideRoom {
    /// The menu's left edge.
    pub menu_left: f32,
    /// The menu's right edge.
    pub menu_right: f32,
    /// The menu's top edge.
    pub menu_top: f32,
    /// The menu's bottom edge.
    pub menu_bottom: f32,
    /// The window's width.
    pub viewport_width: f32,
    /// The window's height.
    pub viewport_height: f32,
}

impl AsideRoom {
    /// Keeps a panel top inside the viewport with [`OVERLAY_EDGE_MARGIN`] px
    /// left above and below it.
    #[must_use]
    pub fn top_inside_viewport(self, top: f32, height: f32) -> f32 {
        let last_top =
            (self.viewport_height - height - OVERLAY_EDGE_MARGIN).max(OVERLAY_EDGE_MARGIN);
        top.clamp(OVERLAY_EDGE_MARGIN, last_top)
    }
}

impl AsideSide {
    /// Where a rich tooltip card ([`RICH_WIDTH`] wide, at most
    /// [`RICH_MAX_HEIGHT`] tall) fits around a menu at `room`: the left side
    /// first (a menu opened at the right of the page), then the right, then
    /// under the menu, then over it; under it when nothing has room. `top` is
    /// the row's offset in the menu.
    #[must_use]
    pub fn fit(room: AsideRoom, top: f32) -> Self {
        Self::fit_for(room, RICH_WIDTH, RICH_MAX_HEIGHT, top)
    }

    /// Where an aside of `width` by `height` fits around a menu at `room`.
    /// `top` is the row's offset in the menu and is used when the aside sits
    /// beside it.
    #[must_use]
    pub fn fit_for(room: AsideRoom, width: f32, height: f32, top: f32) -> Self {
        if room.menu_left - ASIDE_GAP - width >= OVERLAY_EDGE_MARGIN {
            Self::Left { top }
        } else if room.menu_right + ASIDE_GAP + width <= room.viewport_width - OVERLAY_EDGE_MARGIN {
            Self::Right { top }
        } else if room.menu_bottom + ASIDE_GAP + height
            <= room.viewport_height - OVERLAY_EDGE_MARGIN
        {
            Self::Below
        } else if room.menu_top - ASIDE_GAP - height >= OVERLAY_EDGE_MARGIN {
            Self::Above
        } else {
            Self::Below
        }
    }

    /// Where a submenu fits, preferring the menu's right side and flipping
    /// left only when the right side has no room.
    #[must_use]
    pub fn fit_right_first_for(room: AsideRoom, width: f32, height: f32, top: f32) -> Self {
        let aligned_top = room.top_inside_viewport(room.menu_top + top, height) - room.menu_top;
        if room.menu_right + ASIDE_GAP + width <= room.viewport_width - OVERLAY_EDGE_MARGIN {
            Self::Right { top: aligned_top }
        } else if room.menu_left - ASIDE_GAP - width >= OVERLAY_EDGE_MARGIN {
            Self::Left { top: aligned_top }
        } else if room.menu_bottom + ASIDE_GAP + height
            <= room.viewport_height - OVERLAY_EDGE_MARGIN
        {
            Self::Below
        } else if room.menu_top - ASIDE_GAP - height >= OVERLAY_EDGE_MARGIN {
            Self::Above
        } else {
            let below = room.menu_bottom + ASIDE_GAP;
            let above = room.menu_top - ASIDE_GAP - height;
            let below_top = room.top_inside_viewport(below, height);
            let above_top = room.top_inside_viewport(above, height);
            if (below_top - below).abs() <= (above_top - above).abs() {
                Self::BelowAt {
                    top: below_top - room.menu_top,
                }
            } else {
                Self::AboveAt {
                    top: above_top - room.menu_top,
                }
            }
        }
    }
}

/// The panel menus and popovers sit on: the raised fill, a hairline, a shadow.
#[derive(IntoElement)]
pub struct MenuSurface {
    width: f32,
    max_height: Option<Pixels>,
    children: SmallVec<[AnyElement; 6]>,
    aside: Option<(AnyElement, AsideSide)>,
}

impl MenuSurface {
    /// A panel `width` px wide.
    #[must_use]
    pub fn new(width: f32) -> Self {
        Self {
            width,
            max_height: None,
            children: SmallVec::new(),
            aside: None,
        }
    }

    /// Bounds the panel so a scrollable child can yield space to fixed actions.
    #[must_use]
    pub fn max_height(mut self, height: Pixels) -> Self {
        self.max_height = Some(height);
        self
    }

    /// An element beside the panel, where [`AsideSide::fit`] found room: the
    /// explanation of the row being pointed at or walked to (a
    /// [`TooltipCard`](super::TooltipCard)). Unlike a tooltip it never covers
    /// the rows, and it follows the keyboard too.
    #[must_use]
    pub fn aside(mut self, element: impl IntoElement, side: AsideSide) -> Self {
        self.aside = Some((element.into_any_element(), side));
        self
    }
}

impl gpui::ParentElement for MenuSurface {
    fn extend(&mut self, elements: impl IntoIterator<Item = AnyElement>) {
        self.children.extend(elements);
    }
}

impl RenderOnce for MenuSurface {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        div()
            .w(px(self.width))
            .when_some(self.max_height, gpui::Styled::max_h)
            .flex()
            .flex_col()
            .p(px(MENU_PADDING))
            .rounded(px(radius::MD))
            .hairline(hw)
            .border_color(t.line_secondary)
            .bg(t.bg_secondary)
            .shadow_lg()
            .type_xs()
            .text_color(t.fg_primary)
            // Nothing behind a menu reacts to the pointer.
            .occlude()
            .children(self.children)
            .when_some(self.aside, |d, (aside, side)| {
                let place = div().absolute();
                let place = match side {
                    AsideSide::Left { top } => place.top(px(top)).right(px(self.width + ASIDE_GAP)),
                    AsideSide::Right { top } => place.top(px(top)).left(px(self.width + ASIDE_GAP)),
                    AsideSide::Below => place.top_full().mt(px(ASIDE_GAP)).right_0(),
                    AsideSide::Above => place.bottom_full().mb(px(ASIDE_GAP)).right_0(),
                    AsideSide::BelowAt { top } | AsideSide::AboveAt { top } => {
                        place.top(px(top)).right_0()
                    }
                };
                d.relative().child(place.child(aside))
            })
    }
}

/// One row of a menu: a leading icon, a label, a trailing hint or check.
#[derive(IntoElement)]
pub struct MenuItem {
    id: ElementId,
    icon: Option<IconName>,
    leading: Option<gpui::AnyElement>,
    label: SharedString,
    hint: Option<SharedString>,
    submenu: bool,
    selected: bool,
    highlighted: bool,
    destructive: bool,
    disabled: bool,
    tooltip: Option<SharedString>,
    on_click: Option<ClickHandler>,
    on_hover: Option<HoverHandler>,
    pointer_highlight: bool,
}

impl MenuItem {
    /// A row with a stable id.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            icon: None,
            leading: None,
            label: label.into(),
            hint: None,
            submenu: false,
            selected: false,
            highlighted: false,
            destructive: false,
            disabled: false,
            tooltip: None,
            on_click: None,
            on_hover: None,
            pointer_highlight: true,
        }
    }

    /// A glyph before the label.
    #[must_use]
    pub const fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }

    /// An installed application's actual icon, in place of a manifest glyph.
    #[must_use]
    pub fn leading(mut self, element: impl IntoElement) -> Self {
        self.leading = Some(element.into_any_element());
        self
    }

    /// Quiet text at the end (a shortcut, a value).
    #[must_use]
    pub fn hint(mut self, hint: impl Into<SharedString>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// This row opens a submenu; its click and hover handlers own that action.
    #[must_use]
    pub const fn submenu(mut self) -> Self {
        self.submenu = true;
        self
    }

    /// Marks the current value of a picker with a check.
    #[must_use]
    pub const fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// The row the keyboard is on: drawn like a hovered one.
    #[must_use]
    pub const fn highlighted(mut self, highlighted: bool) -> Self {
        self.highlighted = highlighted;
        self
    }

    /// Longer text shown when the pointer rests on the row.
    #[must_use]
    pub fn tooltip(mut self, tooltip: impl Into<SharedString>) -> Self {
        self.tooltip = Some(tooltip.into());
        self
    }

    /// The menu draws the one highlight itself ([`Self::highlighted`]), for
    /// the pointer and the keyboard alike: the row does not also light up
    /// under the pointer, so two rows are never lit at once.
    #[must_use]
    pub const fn host_highlight(mut self) -> Self {
        self.pointer_highlight = false;
        self
    }

    /// Runs when the pointer enters (`true`) or leaves (`false`) the row,
    /// disabled or not: the menu shows the row's explanation beside it.
    #[must_use]
    pub fn on_hover(mut self, handler: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.on_hover = Some(Box::new(handler));
        self
    }

    /// A removal row: destructive ink.
    #[must_use]
    pub const fn destructive(mut self) -> Self {
        self.destructive = true;
        self
    }

    /// Not available now.
    #[must_use]
    pub const fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    /// Runs when the row is chosen.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for MenuItem {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hover = t.bg_subtle;
        let ink = if self.disabled {
            t.fg_disabled
        } else if self.destructive {
            t.fg_destructive
        } else {
            t.fg_primary
        };
        let row = div()
            .id(self.id)
            .w_full()
            .h(px(MENU_ROW_HEIGHT))
            .flex_none()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::INLINE))
            .px(px(space::INLINE))
            .rounded(px(radius::SM))
            .text_color(ink)
            .children(self.leading)
            .children(self.icon.map(|i| {
                // A disabled row dims as a whole, icon included.
                let icon_ink = if self.destructive || self.disabled {
                    ink
                } else {
                    t.fg_tertiary
                };
                Icon::new(i).color(icon_ink)
            }))
            .child(div().min_w_0().flex_1().truncate().child(self.label))
            .children(
                self.hint
                    .map(|h| div().flex_none().text_color(t.fg_quaternary).child(h)),
            )
            .when(self.submenu, |d| {
                d.child(Icon::new(IconName::ChevronRight).color(t.fg_tertiary))
            })
            .when(self.selected, |d| {
                d.child(Icon::new(IconName::Check).color(t.fg_secondary))
            })
            .when(self.highlighted && !self.disabled, |d| d.bg(hover))
            .when_some(self.tooltip, |d, text| d.tooltip(Tooltip::text(text)))
            .when_some(self.on_hover, |d, handler| d.on_hover(handler));
        if self.disabled {
            return row.cursor_not_allowed().into_any_element();
        }
        let row = if self.pointer_highlight {
            row.hover(move |s| s.bg(hover))
        } else {
            row
        };
        match self.on_click {
            Some(handler) => row.on_click(handler).into_any_element(),
            None => row.into_any_element(),
        }
    }
}

/// A small heading over a group of menu rows.
#[must_use]
pub fn menu_label(text: impl Into<SharedString>, cx: &App) -> gpui::Div {
    div()
        .px(px(space::INLINE))
        .pt(px(space::INLINE))
        .pb(px(space::TIGHT))
        .type_2xs()
        .text_color(cx.global::<Theme>().fg_tertiary)
        .child(text.into())
}

/// A hairline between groups of rows.
#[must_use]
pub fn menu_divider(window: &Window, cx: &App) -> gpui::Div {
    div()
        .w_full()
        .my(px(MENU_DIVIDER_MARGIN))
        .h(hairline(window))
        .bg(cx.global::<Theme>().line_base)
}

/// The dialog card: title, body, and a footer with Cancel first and the
/// completing action last.
#[derive(IntoElement)]
pub struct Dialog {
    title: SharedString,
    subtitle: Option<SharedString>,
    width: f32,
    body: SmallVec<[AnyElement; 3]>,
    footer: SmallVec<[AnyElement; 2]>,
}

impl Dialog {
    /// A dialog titled `title`.
    #[must_use]
    pub fn new(title: impl Into<SharedString>) -> Self {
        Self {
            title: title.into(),
            subtitle: None,
            width: 420.,
            body: SmallVec::new(),
            footer: SmallVec::new(),
        }
    }

    /// A card `width` px wide instead of the default 420.
    #[must_use]
    pub const fn width(mut self, width: f32) -> Self {
        self.width = width;
        self
    }

    /// One line under the title.
    #[must_use]
    pub fn subtitle(mut self, subtitle: impl Into<SharedString>) -> Self {
        self.subtitle = Some(subtitle.into());
        self
    }

    /// Adds body content.
    #[must_use]
    pub fn body(mut self, element: impl IntoElement) -> Self {
        self.body.push(element.into_any_element());
        self
    }

    /// Adds a footer action (Cancel first, the completing action last).
    #[must_use]
    pub fn action(mut self, element: impl IntoElement) -> Self {
        self.footer.push(element.into_any_element());
        self
    }
}

impl RenderOnce for Dialog {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        div()
            .w(px(self.width))
            .max_w_full()
            .flex()
            .flex_col()
            .gap(px(space::GROUP))
            .p(px(space::BLOCK))
            .rounded(px(radius::LG))
            .hairline(hw)
            .border_color(t.line_secondary)
            .bg(t.bg_secondary)
            .shadow_lg()
            .text_color(t.fg_primary)
            .occlude()
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(px(space::TIGHT))
                    .child(div().type_s().medium().child(self.title))
                    .children(
                        self.subtitle
                            .map(|s| div().type_xs().text_color(t.fg_tertiary).child(s)),
                    ),
            )
            .children(self.body)
            .child(
                div()
                    .flex()
                    .flex_row()
                    .justify_end()
                    .gap(px(space::INLINE))
                    .children(self.footer),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::{AsideRoom, AsideSide, menu_step};

    fn room(left: f32, width: f32, top: f32, height: f32) -> AsideRoom {
        AsideRoom {
            menu_left: left,
            menu_right: left + 200.,
            menu_top: top,
            menu_bottom: top + 170.,
            viewport_width: width,
            viewport_height: height,
        }
    }

    #[test]
    fn the_explanation_goes_left_then_right_then_below_then_above() {
        // A menu at the right of a wide page: room on the left.
        assert_eq!(
            AsideSide::fit(room(1060., 1360., 100., 860.), 40.),
            AsideSide::Left { top: 40. }
        );
        // A menu near the left edge with room on the right.
        assert_eq!(
            AsideSide::fit(room(100., 1000., 100., 860.), 40.),
            AsideSide::Right { top: 40. }
        );
        // A narrow window: neither side has 300px, the room is under it.
        assert_eq!(
            AsideSide::fit(room(300., 520., 100., 860.), 40.),
            AsideSide::Below
        );
        // Narrow and short, with the menu low: over it.
        assert_eq!(
            AsideSide::fit(room(300., 520., 400., 640.), 40.),
            AsideSide::Above
        );
        // No room anywhere: under it, the window clips the least there.
        assert_eq!(
            AsideSide::fit(room(300., 520., 100., 300.), 40.),
            AsideSide::Below
        );
    }

    #[test]
    fn the_first_step_lands_on_an_end() {
        let rows = [true, false, true];
        assert_eq!(menu_step(None, 1, &rows), Some(0));
        assert_eq!(menu_step(None, -1, &rows), Some(2));
    }

    #[test]
    fn steps_skip_unavailable_rows() {
        let rows = [true, false, true, true];
        assert_eq!(menu_step(Some(0), 1, &rows), Some(2));
        assert_eq!(menu_step(Some(2), -1, &rows), Some(0));
    }

    #[test]
    fn steps_stop_at_the_ends() {
        let rows = [true, true, false];
        assert_eq!(menu_step(Some(1), 1, &rows), Some(1));
        assert_eq!(menu_step(Some(0), -1, &rows), Some(0));
    }

    #[test]
    fn a_menu_with_nothing_available_has_no_highlight() {
        assert_eq!(menu_step(None, 1, &[false, false]), None);
        assert_eq!(menu_step(None, 1, &[]), None);
    }
}
