//! GPUI views.

mod action_error;
mod add_project;
mod composer;
mod daemon_notice;
mod detail;
mod endpoint_form;
mod idle_agents;
mod import;
mod interrupted;
mod mcp_form;
mod nav_filter;
mod new_session;
mod overlay;
mod plugin_forms;
mod plugin_manager;
mod plugins;
mod question;
mod scheduled;
mod session;
mod session_controls;
pub(crate) mod session_menu;
#[cfg(test)]
mod session_menu_tests;
mod settings;
mod settings_canopy;
mod settings_endpoints;
mod settings_mcp;
pub(crate) mod settings_proxy;
mod sidebar;
mod status_bar;
mod tabs;
mod toasts;
mod transcript;
mod workspace;

pub use composer::{
    AttachFiles, Composer, Mode as ComposerMode, bind_attachment_keys, bind_typeahead_keys,
    mode_for,
};
pub use detail::Detail;
pub use question::{
    QUESTION_CONTEXT, QuestionView, bind_keys as bind_question_keys, blocks as approval_blocks,
    pending_question,
};
pub use session::{SessionView, bind_keys as bind_transcript_keys};
pub use session_controls::SessionControls;
#[cfg(feature = "headless")]
pub(crate) use sidebar::LIST_TOP as SIDEBAR_LIST_TOP;
pub use sidebar::Sidebar;
pub use status_bar::StatusBar;
pub use tabs::tab_bar;
#[cfg(feature = "headless")]
pub(crate) use transcript::LINK_TEXTS;
pub use transcript::{Caches, RowEnv, render_row};
#[cfg(feature = "headless")]
pub use workspace::AddProjectStep;
pub use workspace::Workspace;

mod open_in;

#[cfg(test)]
mod worktree_page_tests;
