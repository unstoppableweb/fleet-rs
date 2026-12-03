use gpui::{InteractiveElement as _, Pixels, Stateful, Styled as _, div, px};

use crate::theme::{Hairline as _, Theme};

/// Width of the draggable divider's hit area.
pub const HANDLE_WIDTH: Pixels = px(5.);
const MIN_SIDEBAR: f32 = 220.0;
const MIN_DETAIL: f32 = 320.0;

/// The draggable divider between the sidebar and the detail panel: a hairline
/// that darkens to the selected edge on hover and while dragging.
#[must_use]
pub fn handle(theme: &Theme, dragging: bool, width: Pixels) -> Stateful<gpui::Div> {
    let engaged = theme.line_selected;
    let hairline = if dragging { engaged } else { theme.line_base };
    div()
        .id("split-handle")
        .flex_none()
        .w(HANDLE_WIDTH)
        .h_full()
        .cursor_col_resize()
        .hairline_l(width)
        .border_color(hairline)
        .hover(move |s| s.border_color(engaged))
}

/// Clamps a dragged sidebar width to leave room for both panes.
#[must_use]
pub fn sidebar_width_for(x: Pixels, window_width: Pixels) -> Pixels {
    let max = (f32::from(window_width) - MIN_DETAIL).max(MIN_SIDEBAR);
    px(f32::from(x).clamp(MIN_SIDEBAR, max))
}
