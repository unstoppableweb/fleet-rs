//! Actions and key bindings.

use gpui::{App, KeyBinding, actions};

actions!(
    fleet,
    [
        Quit,
        ToggleTheme,
        FocusSidebar,
        Refresh,
        SelectNext,
        SelectPrev,
        SelectFirst,
        SelectLast,
        MoveRowUp,
        MoveRowDown,
        PageDown,
        PageUp,
        CollapseOrParent,
        ExpandOrChild,
        Activate,
        ExpandAll,
        CollapseAll,
        NewTab,
        CloseTab,
        AddProject,
        ImportFromCanopy,
        FocusComposer,
        ShowPlugins,
        OpenSettings,
        NextSettingsSection,
        PrevSettingsSection,
        FocusNavFilter,
        OpenNavFilter,
    ]
);

/// Key context of an open overlay (menu, popover, dialog).
pub const OVERLAY_CONTEXT: &str = "Overlay";

/// Key context of the sidebar list.
pub const SIDEBAR_CONTEXT: &str = "Sidebar";

/// Key context of the sidebar's search row (the field and its Filter button).
pub const NAV_SEARCH_CONTEXT: &str = "NavSearch";

/// Key context of the sidebar's Filter button while it has the keyboard.
pub const NAV_FILTER_CONTEXT: &str = "NavFilter";

/// Builds a static keystroke with the platform's primary shortcut modifier
/// (`"cmd-..."` on macOS, `"ctrl-..."` elsewhere).
#[macro_export]
macro_rules! primary_key {
    ($suffix:literal) => {{
        #[cfg(target_os = "macos")]
        {
            concat!("cmd-", $suffix)
        }
        #[cfg(not(target_os = "macos"))]
        {
            concat!("ctrl-", $suffix)
        }
    }};
}

/// Formats a keystroke using the platform's primary shortcut modifier
/// (`cmd-<suffix>` on macOS, `ctrl-<suffix>` elsewhere).
#[must_use]
pub fn primary_keystroke(suffix: &str) -> String {
    primary_keystroke_for(suffix, cfg!(target_os = "macos"))
}

fn primary_keystroke_for(suffix: &str, macos: bool) -> String {
    if macos {
        format!("cmd-{suffix}")
    } else {
        format!("ctrl-{suffix}")
    }
}

/// Registers every key binding.
pub fn bind_keys(cx: &mut App) {
    crate::ui::text_input::bind_keys(cx);
    crate::ui::dropdown::bind_keys(cx);
    crate::ui::bind_menu_keys(cx);
    // After the input's own: at equal depth the later binding wins.
    crate::views::bind_typeahead_keys(cx);
    crate::views::bind_attachment_keys(cx);
    crate::views::bind_question_keys(cx);
    crate::views::bind_transcript_keys(cx);
    #[cfg(target_os = "macos")]
    cx.bind_keys([
        KeyBinding::new("cmd-q", Quit, None),
        KeyBinding::new("cmd-r", Refresh, None),
        KeyBinding::new("cmd-shift-t", ToggleTheme, None),
        KeyBinding::new("cmd-1", FocusSidebar, None),
        KeyBinding::new("cmd-t", NewTab, None),
        KeyBinding::new("cmd-w", CloseTab, None),
        KeyBinding::new("cmd-shift-o", AddProject, None),
        KeyBinding::new("cmd-shift-i", ImportFromCanopy, None),
        KeyBinding::new("cmd-l", FocusComposer, None),
        KeyBinding::new("cmd-shift-p", ShowPlugins, None),
        KeyBinding::new("cmd-,", OpenSettings, None),
        KeyBinding::new("cmd-shift-e", ExpandAll, None),
        KeyBinding::new("cmd-shift-c", CollapseAll, None),
    ]);
    #[cfg(not(target_os = "macos"))]
    cx.bind_keys([
        KeyBinding::new("ctrl-q", Quit, None),
        KeyBinding::new("ctrl-r", Refresh, None),
        KeyBinding::new("ctrl-shift-t", ToggleTheme, None),
        KeyBinding::new("ctrl-1", FocusSidebar, None),
        KeyBinding::new("ctrl-t", NewTab, None),
        KeyBinding::new("ctrl-w", CloseTab, None),
        KeyBinding::new("ctrl-shift-o", AddProject, None),
        KeyBinding::new("ctrl-shift-i", ImportFromCanopy, None),
        KeyBinding::new("ctrl-l", FocusComposer, None),
        KeyBinding::new("ctrl-shift-p", ShowPlugins, None),
        KeyBinding::new("ctrl-,", OpenSettings, None),
        KeyBinding::new("ctrl-shift-e", ExpandAll, None),
        KeyBinding::new("ctrl-shift-c", CollapseAll, None),
    ]);
    cx.bind_keys([
        KeyBinding::new("ctrl-tab", NextSettingsSection, None),
        KeyBinding::new("ctrl-shift-tab", PrevSettingsSection, None),
        KeyBinding::new(
            "escape",
            crate::ui::text_input::Cancel,
            Some(OVERLAY_CONTEXT),
        ),
        KeyBinding::new("down", SelectNext, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("up", SelectPrev, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("alt-up", MoveRowUp, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("alt-down", MoveRowDown, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("j", SelectNext, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("k", SelectPrev, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("home", SelectFirst, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("end", SelectLast, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("pagedown", PageDown, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("pageup", PageUp, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("left", CollapseOrParent, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("h", CollapseOrParent, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("right", ExpandOrChild, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("l", ExpandOrChild, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("enter", Activate, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("space", Activate, Some(SIDEBAR_CONTEXT)),
        KeyBinding::new("tab", FocusNavFilter, Some(NAV_SEARCH_CONTEXT)),
        KeyBinding::new("enter", OpenNavFilter, Some(NAV_FILTER_CONTEXT)),
        KeyBinding::new("space", OpenNavFilter, Some(NAV_FILTER_CONTEXT)),
        KeyBinding::new("down", OpenNavFilter, Some(NAV_FILTER_CONTEXT)),
    ]);
}

#[cfg(test)]
mod tests {
    use super::{primary_keystroke, primary_keystroke_for};

    #[test]
    fn primary_keystroke_uses_platform_modifier() {
        assert_eq!(primary_keystroke_for("1", true), "cmd-1");
        assert_eq!(primary_keystroke_for("shift-o", true), "cmd-shift-o");
        assert_eq!(primary_keystroke_for("1", false), "ctrl-1");
        assert_eq!(primary_keystroke_for("shift-o", false), "ctrl-shift-o");
        let expected = if cfg!(target_os = "macos") {
            "cmd-t"
        } else {
            "ctrl-t"
        };
        assert_eq!(primary_keystroke("t"), expected);
        assert_eq!(crate::primary_key!("t"), expected);
    }
}
