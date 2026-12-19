//! The shared component kit. Stateless building blocks over GPUI's `div`
//! (no GPL `ui` crate), styled only through [`theme`](crate::theme) roles.
//!
//! A view builds UI from these and never hand-rolls a pill, dot, row, tab,
//! button or key/value grid. See `DESIGN.md`.

mod attachment;
mod badge;
mod button;
mod chat;
mod dot;
pub mod dropdown;
mod empty_state;
mod entry;
mod form;
mod harness_mark;
mod icon;
mod list_row;
mod note;
mod notice;
mod overlay;
mod page_header;
mod progress;
mod prose_table;
mod question;
mod search_field;
mod selectable_text;
mod split;
mod status_glyph;
mod tabs;
pub mod text_input;
mod toast;
mod tooltip;
mod typeahead;
mod work_drawer;

pub use attachment::{ATTACHMENT_PILL_HEIGHT, ATTACHMENT_PILL_MAX_WIDTH, AttachmentPill};
pub use badge::{Badge, BadgeTone, COUNT_CAP, Count, CountTone};
pub use button::{Button, ButtonSize, ButtonVariant, SplitButton};
pub(crate) use chat::first_line;
pub use chat::{ApprovalCard, ApprovalChoice, Bubble, CodeBlock, STEP_ROW_HEIGHT, StepRow};
pub use dot::{Dot, DotTone};
pub use dropdown::{
    Dropdown, DropdownEvent, DropdownHeader, DropdownOption, DropdownSide, DropdownStyle,
};
pub use empty_state::EmptyState;
pub use entry::{
    Entry, EntryList, entry_fact, entry_fact_wrapped, entry_group, entry_link, entry_member,
};
pub use form::{CheckMark, Checkbox, Choice, ColorSwatch, Field};
pub use harness_mark::HarnessMark;
pub use icon::{Icon, IconName, IconSize};
pub use list_row::{ListHeader, ListRow, ROW_HEIGHT, trailing};
pub use note::{InlineNote, NoteTone};
pub use notice::{Notice, NoticeIntent};
pub use overlay::{
    ASIDE_GAP, AsideRoom, AsideSide, Dialog, MENU_CONTEXT, MENU_DIVIDER_MARGIN, MENU_PADDING,
    MENU_ROW_HEIGHT, MenuChoose, MenuDown, MenuItem, MenuSurface, MenuUp,
    bind_keys as bind_menu_keys, menu_divider, menu_label, menu_step,
};
pub use page_header::{Fact, FactsSection, PageHeader, space};
pub use progress::{PROGRESS_HEIGHT, ProgressBar};
pub use prose_table::{ColumnAlign, ColumnSpec, ProseTable};
pub use question::{
    OPTION_MARK, OPTIONS_MAX_HEIGHT, PREVIEW_MAX_HEIGHT, QuestionCard, QuestionField,
    QuestionOptionRow, question_options, question_preview,
};
pub use search_field::{SEARCH_FIELD_HEIGHT, SearchField, SearchFieldButton};
pub use selectable_text::{Hit, Hits, Selectable, SelectableText};
pub use split::{HANDLE_WIDTH, handle, sidebar_width_for};
pub use status_glyph::{GlyphSize, GlyphState, StatusGlyph};
pub use tabs::{TAB_BAR_HEIGHT, Tab, TabBar};
#[cfg(feature = "headless")]
pub use text_input::Probe;
pub use text_input::{EditBuffer, TextInput, TextInputEvent};
pub use toast::{TOAST_GAP, TOAST_WIDTH, ToastCard, ToastStack};
#[cfg(feature = "headless")]
pub use tooltip::ShownTooltip;
pub use tooltip::{RICH_MAX_HEIGHT, RICH_WIDTH, Tooltip, TooltipCard};
pub use typeahead::{
    TYPEAHEAD_HEADING_HEIGHT, TYPEAHEAD_MAX_HEIGHT, TYPEAHEAD_VISIBLE_ROWS, TypeaheadMore,
    TypeaheadPanel, TypeaheadRow, typeahead_note,
};
pub use work_drawer::{
    DRAWER_LIST_MAX, DRAWER_ROW_HEIGHT, DrawerGroup, DrawerRow, WorkDrawer, elapsed_changes_in,
    elapsed_text,
};

mod lifecycle;
pub use lifecycle::{HistoryPoint, LifecycleRow, StateChange};
