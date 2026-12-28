//! The session view: the body of a session's tab.
//!
//! ```text
//! header        status glyph, title (rename in place), the info toggle and
//!               the `…` menu of actions (`session_menu`)
//! subagents     a one-line summary of delegated sessions (opens to a list)
//! transcript    a virtualized `list`, tail-following, older pages on scroll-up
//! banners       session notices and scheduled messages, in a capped scroll area
//! approvals     the card for the request the agent is waiting on (a plan
//!               the agent proposes is one: implement it, or keep planning)
//! background    a summary of background work, outside the banner scroll area
//! composer      multi-line input with send, steer and interrupt
//! ```
//!
//! The transcript follows Zed's agent panel: the state ([`SessionSlot`]) tells
//! this view which rows changed (`splice` for appends, `remeasure_items` for
//! updates), once per frame, and each row is rendered from the model when the
//! list asks for it. List indices are display rows: an ended turn hides its
//! steps behind a summary row, and those rows are not in the list at all.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::Path;
use std::rc::Rc;
use std::time::{Duration, Instant};

use fleet_core::background::BackgroundKind;
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, Decision, DecisionEffect, ItemBody,
    Notice as EventNotice, ToolKind,
};
use fleet_core::model::SessionState;
use fleet_core::{ItemId, RequestId, SessionId};
use fleet_protocol::StopScope;
use gpui::{
    AnyElement, App, AppContext as _, AvailableSpace, Bounds, ClickEvent, ClipboardItem, Context,
    DispatchPhase, ElementInputHandler, Entity, FocusHandle, FollowMode, HitboxBehavior,
    InteractiveElement as _, IntoElement, KeyBinding, ListAlignment, ListOffset, ListState,
    MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent, ParentElement as _, Pixels, Point,
    Render, ScrollEvent, SharedString, StatefulInteractiveElement as _, Styled as _, Subscription,
    Task, Window, actions, canvas, div, linear_color_stop, linear_gradient, list, point, px, size,
};

use super::composer::{Composer, ComposerEvent};
use super::detail::session_facts;
use super::question::{QuestionView, pending_question};
use super::transcript::{COLUMN, Caches, Ink, RowEnv, markdown_view, notice_intent, render_row};
use crate::bridge::Action;
use crate::clock;
use crate::model::StateKind;
use crate::state::{AppState, OverlayRequest};
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline};
use crate::transcript::markdown::Document;
use crate::transcript::selection::{self, Collected, Ends, RunKey, Selection, Spot};
use crate::transcript::sticky::{self, Pinned};
use crate::transcript::text::{clamp_lines, hash_of, message_text};
use crate::transcript::{ListOp, Phase, SessionSlot};
use crate::ui::{
    ApprovalCard, ApprovalChoice, Bubble, Button, ButtonSize, ButtonVariant, CodeBlock,
    DrawerGroup, DrawerRow, EmptyState, Fact, Field, GlyphSize, GlyphState, Hits, Icon, IconName,
    IconSize, Notice, NoticeIntent, PageHeader, StatusGlyph, StepRow, TextInput, TextInputEvent,
    Tooltip, WorkDrawer, elapsed_changes_in, elapsed_text, space,
};

/// Rows rendered beyond the viewport on each side, in px.
const OVERDRAW: f32 = 1200.0;
/// Match the list's one-pixel tolerance for reaching the end.
const BOTTOM_EPSILON: f32 = 1.0;
/// Rows from the top at which older history is requested.
const NEAR_TOP: usize = 3;
/// A load shorter than this shows nothing (no flash).
const SKELETON_AFTER: Duration = Duration::from_millis(200);
/// Subagents listed before the summary starts closed.
const OPEN_SUBAGENTS: usize = 3;
const BANNER_MAX_HEIGHT: f32 = 144.0;
/// The tallest the plan grows on the plan card before it scrolls in place,
/// so a long plan cannot push the transcript off the page.
const PLAN_MAX_HEIGHT: f32 = 240.0;
/// The tool Claude asks permission for to leave plan mode with a plan.
const CLAUDE_EXIT_PLAN: &str = "ExitPlanMode";

/// The requests the approval card answers, in the order it shows them: what
/// blocks the turn first (a pending plan waits behind a tool approval), and
/// nothing that is not blocking while a blocking question has its own card.
fn card_requests(approvals: &[ApprovalRequest]) -> impl Iterator<Item = &ApprovalRequest> {
    let question_blocks = pending_question(approvals).is_some_and(super::question::blocks);
    let permissions = move || {
        approvals
            .iter()
            .filter(|r| r.subject.questions().is_none())
            .filter(move |r| !question_blocks || r.subject.blocks_turn())
    };
    permissions()
        .filter(|r| r.subject.blocks_turn())
        .chain(permissions().filter(|r| !r.subject.blocks_turn()))
}

/// The plan an approval proposes: a Codex proposal (`ApprovalSubject::Plan`),
/// or Claude's `ExitPlanMode` asking to leave plan mode with one (its input's
/// `plan`). Both get the plan card.
fn proposed_plan(request: &ApprovalRequest) -> Option<&str> {
    match &request.subject {
        ApprovalSubject::Plan { plan } => Some(plan),
        ApprovalSubject::Tool { name, input, .. } if name == CLAUDE_EXIT_PLAN => {
            input.get("plan").and_then(serde_json::Value::as_str)
        }
        _ => None,
    }
}

/// The text of a file or a prompt, by the exact names of each tool of our adapters: the closed
/// card may cut it and keep Allow. Every other field is shown, or named without Allow.
fn long_text(tool: &str, key: &str) -> bool {
    "MultiEdit.edits MultiEdit.old_string MultiEdit.new_string NotebookEdit.new_source Task.prompt \
     Write.content Edit.old_string Edit.new_string Agent.prompt apply_patch.diff write_file.Content"
        .split(' ')
        .any(|name| name.split_once('.') == Some((tool, key)))
}

#[derive(Default)]
struct ApprovalText {
    name: String,
    detail: String,
    plan: Option<String>,
    options: Vec<ApprovalOption>,
    targets: String,
    limited: bool,
    more: bool,
    main: String,
    warnings: String,
    fields: String,
    unseen: Vec<(String, String)>,
    hidden: Option<String>,
}

fn approval_text(request: &ApprovalRequest, cwd: &Path, open: bool, codex: bool) -> ApprovalText {
    use DecisionEffect::{AllowAlways, AllowOnce, DenyAlways, DenyOnce};
    use serde_json::Value;
    use std::fmt::Write as _;
    const FILE_LIST: usize = 0;
    const PLAN: usize = usize::MAX - 1;
    const SHORT_FIELD: usize = 200;
    const LINE: &str = "\"'\\";
    const COMMAND: &str = "\"'\\\n\t";
    const PROSE: &str = "\"'\\\n\t\u{fe0f}";
    let escape = |raw: &str, keep: &str| {
        let keep = |ch: char| keep.contains(ch);
        let mut out = String::with_capacity(raw.len());
        for piece in raw.split_inclusive(keep) {
            let body = piece.strip_suffix(keep).unwrap_or(piece);
            out.extend(body.escape_debug());
            out.push_str(&piece[body.len()..]);
        }
        out
    };
    let (mut omitted, mut warnings, mut files) = (Vec::new(), Vec::new(), Vec::new());
    let (mut fields, mut unseen, mut sizes) = (Vec::new(), Vec::new(), String::new());
    let (mut text, mut patch) = (ApprovalText::default(), false);
    let (name, input, title, keep) = match &request.subject {
        ApprovalSubject::Tool {
            name,
            input,
            title,
            tool_kind,
        } => {
            let verb = match tool_kind {
                ToolKind::Execute => "run a command",
                ToolKind::Edit => "edit files",
                ToolKind::Read => "read files",
                ToolKind::Search => "search",
                ToolKind::Fetch => "fetch a URL",
                ToolKind::Fleet => "use a fleet tool",
                ToolKind::Other => "use this tool",
            };
            text.detail = format!("wants permission to {verb}");
            (name.as_str(), input, title.as_str(), LINE)
        }
        ApprovalSubject::Question { prompt } => (prompt.as_str(), &Value::Null, "", PROSE),
        _ => ("", &Value::Null, "", LINE),
    };
    let plan = proposed_plan(request);
    let heading = plan.and_then(fleet_core::plan::title).unwrap_or("");
    let heading = if heading.len() <= 80 { heading } else { "" };
    text.name = plan.map_or_else(|| escape(name, keep), |_| escape(heading, PROSE));
    text.plan = plan.map(|body| escape(body, PROSE));
    text.options.clone_from(&request.options);
    // What the closed card only names comes first in the open one: a short value must fit there.
    let named = |key: &str, value: &Value| {
        let raw = value.as_str().map_or(value.to_string(), str::to_owned);
        let size = crate::format::int(raw.chars().count() as u64);
        let start = format!("{key}, {size} characters: {raw:.24}…");
        let all = format!("{key}: {value}");
        let short = all.len() <= SHORT_FIELD;
        (key.to_owned(), if short { all } else { start })
    };
    let closed = open.then(|| approval_text(request, cwd, false, codex).unseen);
    for (_, line) in closed.into_iter().flatten() {
        warnings.push(("Not shown before", escape(&format!(": {line}"), LINE)));
    }
    // The parts of a list entry in a few words. The name of a part that is not shown is kept.
    let entry = |part: &Value, names: &mut Vec<(String, String)>| {
        let mut line = String::new();
        names.extend((!part.is_object()).then(|| named("an entry", part)));
        for (key, value) in part.as_object().into_iter().flatten() {
            let said = value.as_str().is_some_and(|raw| !raw.trim().is_empty());
            let words = match (key.as_str(), value) {
                ("path" | "kind" | "movePath", _) if said && name != "MultiEdit" => continue,
                (_, Value::String(raw)) if long_text(name, key) => {
                    let n = raw.lines().count();
                    format!(" ({key}, {n} {})", ["lines", "line"][usize::from(n == 1)])
                }
                (_, Value::String(_) | Value::Array(_) | Value::Object(_)) => {
                    names.push(named(key, value));
                    format!(" ({key})")
                }
                _ => format!(" ({key}: {value})"),
            };
            line += &words;
        }
        line
    };
    match input {
        Value::Object(map) if !map.is_empty() => {
            // Keep even null, false and empty fields: only the tool knows if absence means the same.
            for (key, value) in map {
                let mut names = Vec::new();
                if codex && name == "request_permissions" && key != "reason" {
                    let raw = value.to_string();
                    let field = escape(&format!("{key}: {raw}"), LINE);
                    let warn = |label| (label, format!(": {field}"));
                    match raw.as_str() {
                        "null" | "false" | "\"\"" | "[]" | "{}" => {
                            fields.push((field, vec![named(key, value)]));
                        }
                        _ if key == "network" => warnings.push(warn("Network access")),
                        _ if key == "fileSystem" => warnings.push(warn("File access")),
                        _ => warnings.push(warn("Extra access")),
                    }
                    continue;
                }
                let raw = value.as_str().filter(|s| !s.trim().is_empty());
                let mut listed = false;
                if let Some(items) = value.as_array()
                    && (key == "changes" || items.iter().any(|file| file["path"].is_string()))
                {
                    listed = !items.is_empty() && items.iter().all(|file| file["path"].is_string());
                    for file in items {
                        let kind = file["kind"].as_str().unwrap_or("File");
                        let line = match (file["path"].as_str(), file["movePath"].as_str()) {
                            (Some(path), Some(to)) => format!("{kind} {path} -> {to}"),
                            (Some(path), None) => format!("{kind} {path}"),
                            _ => file.to_string(),
                        };
                        files.push(escape(&(line + &entry(file, &mut names)), LINE));
                    }
                }
                let other = || raw.is_some_and(|dir| Path::new(dir) != cwd);
                let warning = match key.as_str() {
                    "file_path" | "path" | "notebook_path" | "Path" | "TargetFile"
                        if raw.is_some() =>
                    {
                        let path = escape(raw.unwrap_or_default(), LINE);
                        let _ = writeln!(text.targets, "{key}: {path}");
                        continue;
                    }
                    "plan" if plan.is_some() => continue,
                    "command" | "CommandLine" if text.main.is_empty() && raw.is_some() => {
                        text.main.push_str(raw.unwrap_or_default());
                        continue;
                    }
                    "dangerouslyDisableSandbox" if value == true => "Sandbox off",
                    "cwd" | "Cwd" | "workdir" if other() => "Different working folder",
                    "networkApprovalContext" if value.is_object() => "Network access",
                    "network" if value == true || value["enabled"] == true => "Network access",
                    "sandbox_permissions" if value == "require_escalated" => "Elevated rights",
                    "elevated" if value == true => "Elevated rights",
                    "grantRoot" if raw.is_some() => "Write access",
                    "! Not shown" => "Not shown",
                    _ if key.ends_with("ermissions") && value.is_object() => "Extra access",
                    _ => {
                        let long = long_text(name, key);
                        let whole = codex && listed;
                        let listed = listed && name == "apply_patch";
                        if let (true, "edits", Some(it)) = (long, key.as_str(), value.as_array()) {
                            sizes.extend(it.iter().map(|edit| entry(edit, &mut names)));
                        } else if long {
                            sizes += &entry(&serde_json::json!({ (key): value }), &mut names);
                        } else if !listed {
                            names.push(named(key, value));
                        }
                        patch |= whole && names.is_empty();
                        let fold = !open && (listed || long && !names.is_empty());
                        let dest = if fold { &mut omitted } else { &mut fields };
                        dest.push((escape(&format!("{key}: {value}"), LINE), names));
                        continue;
                    }
                };
                let detail = (!value.is_boolean()).then(|| escape(&format!(": {value}"), LINE));
                warnings.push((warning, detail.unwrap_or_default()));
            }
        }
        Value::String(raw) if !raw.trim().is_empty() => text.main.clone_from(raw),
        Value::Null | Value::Object(_) => text.main.push_str(title),
        other => text.main = other.to_string(),
    }
    // The title stays unless a field says the same. A long text that may be cut is no such field.
    let told = title.trim_end_matches('…');
    let says = |(key, value): (&String, &Value)| {
        !long_text(name, key) && value.as_str().is_some_and(|raw| raw.contains(told))
    };
    let same = told.is_empty() || told == name || text.main.contains(told);
    let known = same || input.as_object().into_iter().flatten().any(says);
    let line = format!("title: {}\n", escape(title, LINE));
    let mut head = if known { String::new() } else { line };
    // Only a patch of Codex that is shown completely says more than its title.
    if !patch || !input["! Not shown"].is_null() {
        text.targets += &std::mem::take(&mut head);
    }
    text.targets += &escape(sizes.trim_start(), LINE);
    // Unknown fields first: the end of a long text is what the closed card cuts.
    fields.sort_by_key(|(_, names)| names.is_empty());
    let lines: Vec<_> = fields.iter().map(|field| field.0.as_str()).collect();
    text.fields = lines.join("\n");
    text.main = escape(&text.main, COMMAND);
    let labels: usize = warnings.iter().map(|(name, _)| name.len() + 1).sum();
    let mut left = 65536usize.saturating_sub(labels);
    // The command and the named fields get their room before the file list and the plan.
    let short = fields.iter().filter(|(_, names)| !names.is_empty());
    let short: usize = short.map(|(line, _)| line.len() + 1).sum();
    let first = text.main.len() + short.saturating_sub(1);
    let newlines = omitted.len().saturating_sub(text.fields.is_empty().into());
    let mut hidden = newlines + omitted.iter().map(|it| it.0.chars().count()).sum::<usize>();
    let bytes = |part: &str, chars| part.chars().take(chars).map(char::len_utf8).sum();
    if keep == LINE {
        let end = bytes(&text.name, 200);
        text.limited = end < text.name.len();
        hidden += text.name[end..].chars().count();
        text.name.truncate(end);
    }
    let mut cut = |preview: usize, part: &mut String| {
        let yields = first <= left && [FILE_LIST, PLAN].contains(&preview);
        let keep = if yields { first } else { 0 };
        let room = left - keep;
        let limit = part.len() > room;
        let mut end = part.floor_char_boundary(room);
        if limit && preview == FILE_LIST {
            let note = "4,294,967,295 files are not shown.\n";
            let room = room.saturating_sub(head.len() + note.len());
            end = part.floor_char_boundary(room);
            end = part[..end].rfind('\n').unwrap_or(0);
        } else if !open && preview != FILE_LIST {
            text.more |= preview < end;
            end = end.min(part.floor_char_boundary(preview));
        }
        text.limited |= limit;
        left = left.saturating_sub(part.len()).max(keep);
        hidden += part[end..].chars().count();
        part.truncate(end);
        limit
    };
    cut(usize::MAX, &mut text.name);
    for option in &mut text.options {
        let mut label = escape(&option.label, LINE);
        if cut(usize::MAX, &mut label) {
            let allow = option.effect.allows();
            (if allow { "Allow" } else { "Deny" }).clone_into(&mut label);
        }
        option.label = label.into();
    }
    let mut deny = false;
    for (label, mut value) in warnings {
        deny |= cut(usize::MAX, &mut value);
        let _ = writeln!(text.warnings, "{label}{value}");
    }
    deny |= cut(usize::MAX, &mut text.targets);
    if let Some(plan) = &mut text.plan {
        cut(PLAN, plan);
    }
    if !files.is_empty() {
        let count = |no| super::idle_agents::plural(u32::try_from(no).unwrap_or(u32::MAX), "file");
        files.insert(0, count(files.len()));
        let mut list = files.join("\n");
        if cut(FILE_LIST, &mut list) {
            text.targets.insert_str(0, &head);
            let missing = files.len() - list.lines().count().max(1);
            let verb = if missing == 1 { "is" } else { "are" };
            let _ = writeln!(text.warnings, "{} {verb} not shown.", count(missing));
        }
        text.targets.push_str(&list);
    }
    let prefix = bytes(&text.main, 384);
    let shown = clamp_lines(&text.main[..prefix], 4, prefix).0.len();
    let all = open || shown == text.main.len() || input.as_object().is_some_and(|m| !m.is_empty());
    unseen.extend((!all).then(|| named("input", input)));
    deny |= cut(shown, &mut text.main);
    cut(384, &mut text.fields);
    text.more |= !omitted.is_empty() && left > 0;
    text.limited |= omitted.iter().map(|raw| raw.0.len()).sum::<usize>() + newlines > left;
    let mut end = 0;
    fields.retain(|(line, _)| {
        end += line.len() + 1;
        end > text.fields.len() + 1
    });
    unseen.extend(omitted.into_iter().chain(fields).flat_map(|raw| raw.1));
    unseen.sort();
    unseen.dedup();
    if !unseen.is_empty() {
        let mut names: Vec<_> = unseen.iter().map(|field| field.0.as_str()).collect();
        names.dedup();
        let names = escape(&names.join(", "), LINE);
        text.warnings = format!("Not shown: {names}\n") + &text.warnings;
        text.options.retain(|opt| !opt.effect.allows());
    }
    text.unseen = unseen;
    let once = request.options.iter().any(|opt| opt.effect == DenyOnce);
    text.options.retain(|opt| match opt.effect {
        AllowAlways => !text.limited,
        DenyAlways => !text.limited || !once,
        AllowOnce => !deny,
        DenyOnce => true,
    });
    if request.options.iter().all(|opt| opt.effect.allows()) {
        let (id, label, effect) = ("".into(), "Deny".into(), DenyOnce);
        text.options.push(ApprovalOption { id, label, effect });
    }
    if hidden > 0 {
        let count = crate::format::int(hidden as u64);
        let suffix = if hidden == 1 { "" } else { "s" };
        let limit = ". The complete text cannot be shown here.";
        let more = if text.limited { limit } else { "" };
        text.hidden = Some(format!("Not shown: {count} character{suffix}{more}"));
    }
    text
}

/// Line height of a user message (`type_s`).
const USER_LINE: f32 = 20.0;
/// Hard lines kept for the pinned copy: three shown, the fourth fades.
const PINNED_LINES: usize = 4;
/// Bytes kept for the pinned copy: well over four wrapped lines.
const PINNED_BYTES: usize = 1024;
/// Vertical room around the pinned bubble (a message row's, see `shell`).
const PINNED_PAD: f32 = 6.0;
/// The room a pinned copy may take before one was laid out: its tallest
/// (three lines and the fading fourth, the bubble and the pad around it).
const PINNED_ROOM_GUESS: f32 = USER_LINE * 4. + 4. * PINNED_PAD;

/// Pointer travel from the press at which it becomes a drag (selecting, not clicking).
const DRAG_THRESHOLD: f32 = 3.0;
/// The band at the transcript's top and bottom edges where a selecting drag scrolls it.
const AUTOSCROLL_EDGE: f32 = 24.0;
/// How often a selecting drag in the edge band scrolls the transcript.
const AUTOSCROLL_TICK: Duration = Duration::from_millis(16);

/// Key context of the transcript while it has the keyboard.
const TRANSCRIPT_CONTEXT: &str = "Transcript";

actions!(
    transcript,
    [
        /// Copies the selected transcript text.
        CopySelection,
        /// Selects the whole loaded transcript.
        SelectAllTranscript,
        /// Clears the transcript selection.
        ClearSelection,
        /// Pastes into the composer.
        PasteToComposer,
    ]
);

/// Binds the transcript's selection keys.
pub fn bind_keys(cx: &mut App) {
    let c = Some(TRANSCRIPT_CONTEXT);
    cx.bind_keys([KeyBinding::new("escape", ClearSelection, c)]);
    #[cfg(target_os = "macos")]
    cx.bind_keys([
        KeyBinding::new("cmd-c", CopySelection, c),
        KeyBinding::new("cmd-a", SelectAllTranscript, c),
        KeyBinding::new("cmd-v", PasteToComposer, c),
    ]);
    #[cfg(not(target_os = "macos"))]
    cx.bind_keys([
        KeyBinding::new("ctrl-c", CopySelection, c),
        KeyBinding::new("ctrl-a", SelectAllTranscript, c),
        KeyBinding::new("ctrl-v", PasteToComposer, c),
    ]);
}

type Handler = Box<dyn Fn(&ClickEvent, &mut Window, &mut gpui::App)>;

/// What a frame needs from the open session, copied out of the state so the
/// builders can use the context for listeners while they read it.
struct Snap {
    id: SessionId,
    title: SharedString,
    /// The glyph of the header: the state's, or `Waiting` for an idle session
    /// with background work.
    glyph: GlyphState,
    /// The state in words (`idle · 2 background tasks`).
    state_text: String,
    state: SessionState,
    rows: usize,
    phase: Phase,
    approvals: Vec<ApprovalRequest>,
    /// The approval whose answer is on its way.
    answering: Option<RequestId>,
    notices: Vec<EventNotice>,
    /// The account plan, shown on the usage banners.
    plan: Option<SharedString>,
    /// `(tool, title)` of a call awaiting an approval whose request is unknown.
    awaiting: Option<(String, String)>,
}

/// The session view.
pub struct SessionView {
    state: Entity<AppState>,
    list: ListState,
    /// The slot this view last synced with.
    serial: u64,
    following: bool,
    caches: Caches,
    toggled: HashSet<ItemId>,
    expanded: HashSet<ItemId>,
    /// Measured clamped rows, retained only while their messages are expanded.
    clamped_sizes: HashMap<ItemId, gpui::Size<Pixels>>,
    composer: Entity<Composer>,
    /// The card of the questions the agent asked.
    question: Entity<QuestionView>,
    deny: Entity<TextInput>,
    expanded_approval: Option<RequestId>,
    /// A hash of the last warnings and the window size, and if they fit.
    warnings_fit: Option<(u64, bool)>,
    /// What to change in a proposed plan (sent with "keep planning").
    feedback: Entity<TextInput>,
    /// The plan card's parsed plan, for the request it shows.
    plan_doc: Option<(RequestId, Document)>,
    rename: Option<Entity<TextInput>>,
    show_details: bool,
    /// The `…` button's window bounds as last painted: its menu opens under
    /// it. Written in prepaint, read only on a click.
    menu_anchor: Rc<Cell<Bounds<Pixels>>>,
    show_subagents: Option<bool>,
    /// The background drawer is open, for the session `background_for`.
    show_background: bool,
    background_for: Option<SessionId>,
    loading_since: Option<Instant>,
    timer: Option<Task<()>>,
    sticky: Sticky,
    /// The transcript's painted text runs (hit-testing) and its drag latch.
    hits: Hits,
    /// The transcript text selection, anchored on the model.
    selection: Option<Selection>,
    /// Whether the history showed the focus view at the last sync.
    focus_seen: bool,
    /// This frame's `selection` in model order, resolved once per render.
    ends: Option<Ends>,
    /// The primary button is down after a press in the transcript.
    drag: Option<Drag>,
    /// Scrolls the transcript while a selecting drag is in an edge band; exists only then.
    auto_scroll: Option<Task<()>>,
    /// The transcript's keyboard focus (copy, select all, typing goes to the composer).
    transcript_focus: FocusHandle,
    subs: Vec<Subscription>,
}

/// A press in the transcript, while the primary button is down.
#[derive(Clone, Copy)]
struct Drag {
    origin: Point<Pixels>,
    pointer: Point<Pixels>,
}

/// What the pinned copy of a user message shows, and what it was built from.
struct PinnedText {
    id: ItemId,
    rev: u32,
    /// [`crate::views::transcript::sender_key`] and the view it was built in.
    sender: (u64, bool),
    text: SharedString,
    /// The same "Sent from" line as the row: an agent's message must not
    /// read as the person's own when it is pinned.
    header: Option<(IconName, SharedString)>,
}

/// The user message pinned over the transcript's top (`docs/design/chat.md`,
/// "Sticky user message").
#[derive(Default)]
struct Sticky {
    /// What the last prepaint pinned.
    pin: Option<Pinned>,
    /// The pinned head's clamped text and "Sent from" line, kept until
    /// another head pins (or its revision, sender title or view changes).
    text: Option<PinnedText>,
    /// One clamped document, separate from the real row so neither reparses
    /// when both the preview and the message are visible.
    markdown: Document,
    /// The pinned copy's height as last laid out, for the push-up. Written in
    /// prepaint; a change only matters while the next head is under the copy.
    height: f32,
}

impl std::fmt::Debug for SessionView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionView").finish_non_exhaustive()
    }
}

impl SessionView {
    /// A view over `state`.
    pub fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let list = ListState::new(0, ListAlignment::Top, px(OVERDRAW));
        list.set_follow_mode(FollowMode::Tail);
        let composer = cx.new(|cx| Composer::new(state.clone(), cx));
        let input = composer.read(cx).input().clone();
        let question = cx.new(|cx| QuestionView::new(state.clone(), input, cx));
        let deny = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_placeholder("Tell the agent why (sent with Deny)", cx);
            input
        });
        let feedback = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_placeholder("What should change? (sent if you do not implement it)", cx);
            input
        });
        let subs = vec![
            cx.observe(&state, |_, _, cx| cx.notify()),
            cx.subscribe(&composer, |this, _, _: &ComposerEvent, cx| {
                this.list.set_follow_mode(FollowMode::Tail);
                cx.notify();
            }),
        ];
        Self {
            state,
            list,
            serial: 0,
            following: true,
            caches: Caches::new(),
            toggled: HashSet::new(),
            expanded: HashSet::new(),
            clamped_sizes: HashMap::new(),
            composer,
            question,
            deny,
            expanded_approval: None,
            warnings_fit: None,
            feedback,
            plan_doc: None,
            rename: None,
            show_details: false,
            menu_anchor: Rc::new(Cell::new(Bounds::default())),
            show_subagents: None,
            show_background: false,
            background_for: None,
            loading_since: None,
            timer: None,
            sticky: Sticky::default(),
            hits: Hits::default(),
            selection: None,
            focus_seen: false,
            ends: None,
            drag: None,
            auto_scroll: None,
            transcript_focus: cx.focus_handle(),
            subs,
        }
    }

    /// Whether the inline rename field is open and has the keyboard
    /// (headless checks and GUI tests).
    #[cfg(any(test, feature = "headless"))]
    pub fn rename_focused(&self, window: &Window, cx: &gpui::App) -> bool {
        self.rename
            .as_ref()
            .is_some_and(|i| gpui::Focusable::focus_handle(i.read(cx), cx).is_focused(window))
    }

    /// The `…` button's window bounds as last painted (the headless harness
    /// and GUI tests click it).
    #[cfg(any(test, feature = "headless"))]
    pub fn menu_anchor(&self) -> Bounds<Pixels> {
        self.menu_anchor.get()
    }

    /// Opens or closes the Subagents box (the headless harness; a click on
    /// its summary row does the same).
    #[cfg(feature = "headless")]
    pub fn set_subagents_open(&mut self, open: bool, cx: &mut Context<'_, Self>) {
        self.show_subagents = Some(open);
        cx.notify();
    }

    /// Opens or closes the background drawer (the headless harness; a click
    /// on its summary does the same).
    #[cfg(feature = "headless")]
    pub fn set_background_open(&mut self, open: bool, cx: &mut Context<'_, Self>) {
        self.show_background = open;
        cx.notify();
    }

    /// Opens the existing session info drawer for headless captures.
    #[cfg(feature = "headless")]
    pub fn set_details_open(&mut self, open: bool, cx: &mut Context<'_, Self>) {
        self.show_details = open;
        if let Some(id) = self.state.read(cx).session.as_ref().map(SessionSlot::id) {
            self.state
                .update(cx, |state, cx| state.session_details_open(id, open, cx));
        }
        cx.notify();
    }

    /// Flips the disclosure of the row showing `item`, as a click on it does
    /// (the headless harness).
    #[cfg(feature = "headless")]
    pub fn toggle_item(&mut self, item: ItemId, cx: &mut Context<'_, Self>) {
        let ix = self
            .state
            .read(cx)
            .session
            .as_ref()
            .and_then(|slot| slot.model())
            .and_then(|m| m.index_of(item));
        if let Some(ix) = ix {
            self.toggle(item, ix, false, cx);
        }
    }

    /// The list state (the headless bench reads follow state from it).
    #[must_use]
    pub fn list(&self) -> &ListState {
        &self.list
    }

    /// The composer's attachment tray: names, and why something was left
    /// out (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn composer_tray(&self, cx: &gpui::App) -> (Vec<String>, Option<String>) {
        self.composer.read(cx).tray_summary()
    }

    /// The plan card's message field (the headless harness types into it).
    #[cfg(feature = "headless")]
    #[must_use]
    pub const fn plan_feedback(&self) -> &Entity<TextInput> {
        &self.feedback
    }

    /// Picks `option` of the plan card's request, as its button does (the
    /// headless harness). `false` when no plan is waiting.
    #[cfg(feature = "headless")]
    pub fn answer_plan(&mut self, option: &str, cx: &mut Context<'_, Self>) -> bool {
        let found = self.state.read(cx).session.as_ref().and_then(|slot| {
            let request = slot
                .approvals()
                .iter()
                .find(|r| proposed_plan(r).is_some())?;
            let option = request.options.iter().find(|o| o.id == option)?.clone();
            Some((slot.id(), request.id, option))
        });
        let Some((session, request, option)) = found else {
            return false;
        };
        self.respond_plan(session, request, &option, cx);
        true
    }

    /// The question card (the headless harness answers through it).
    #[cfg(feature = "headless")]
    #[must_use]
    pub const fn question_view(&self) -> &Entity<QuestionView> {
        &self.question
    }

    /// The composer's text input.
    #[must_use]
    pub fn composer_input(&self, cx: &gpui::App) -> Entity<TextInput> {
        self.composer.read(cx).input().clone()
    }

    /// The composer footer's controls.
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn composer_controls(&self, cx: &gpui::App) -> Entity<super::SessionControls> {
        self.composer.read(cx).controls().clone()
    }

    /// Focuses the composer's input.
    pub fn focus_composer(&self, window: &mut Window, cx: &mut Context<'_, Self>) {
        let focus = self.composer.read(cx).focus_handle(cx);
        window.focus(&focus, cx);
    }

    /// Whether the composer shows `session` with an input that takes typing
    /// (`Composer::takes_text`).
    #[must_use]
    pub fn composer_takes_text(&self, session: SessionId, cx: &gpui::App) -> bool {
        self.composer.read(cx).takes_text(session, cx)
    }

    // -- list sync --------------------------------------------------------------

    /// Applies what the slot says changed to the list state, once per frame.
    fn sync(&mut self, cx: &mut Context<'_, Self>) {
        let taken = self.state.update(cx, |s, _| {
            s.session
                .as_mut()
                .map(|slot| (slot.serial(), slot.len(), slot.take_ops(), slot.focus()))
        });
        let Some((serial, len, ops, focus)) = taken else {
            if self.serial != 0 {
                self.start_over(0, 0);
            }
            return;
        };
        if serial != self.serial {
            self.start_over(serial, 0);
        }
        if focus != self.focus_seen {
            self.focus_seen = focus;
            // The header lines come or go with the view, which shifts the
            // text runs a selection names: it would copy the wrong text.
            self.selection = None;
            self.ends = None;
        }
        for op in ops {
            match op {
                ListOp::Splice { old, new } if old.end <= self.list.item_count() => {
                    if !self.list.is_following_tail() {
                        // A turn collapsing above the reader must not move them.
                        self.list.scroll_to(self.list.logical_scroll_top());
                    }
                    self.list.splice(old, new);
                }
                ListOp::Splice { .. } => self.list.reset(len),
                ListOp::Remeasure(r) => {
                    let end = r.end.min(self.list.item_count());
                    if r.start < end {
                        self.list.remeasure_items(r.start..end);
                    }
                }
                ListOp::Prepend(n) => {
                    if !self.list.is_following_tail() {
                        // Pin the anchor so the rows the user reads stay put.
                        self.list.scroll_to(self.list.logical_scroll_top());
                    }
                    self.list.splice(0..0, n);
                }
                ListOp::Reset(n) => {
                    self.list.reset(n);
                    self.list.set_follow_mode(FollowMode::Tail);
                }
            }
        }
        // While the user reads history, live appends must not evict it.
        let following = self.list.is_following_tail();
        if following != self.following {
            self.following = following;
            self.state.update(cx, |s, _| {
                if let Some(slot) = s.session.as_mut() {
                    slot.set_following(following);
                }
            });
        }
    }

    fn start_over(&mut self, serial: u64, rows: usize) {
        self.serial = serial;
        self.list.reset(rows);
        self.list.set_follow_mode(FollowMode::Tail);
        self.following = true;
        self.caches.clear();
        self.toggled.clear();
        self.expanded.clear();
        self.expanded_approval = None;
        self.clamped_sizes.clear();
        self.show_details = false;
        self.show_subagents = None;
        self.rename = None;
        self.sticky.pin = None;
        self.sticky.text = None;
        self.selection = None;
        self.ends = None;
        self.drag = None;
        self.auto_scroll = None;
    }

    /// The "Sent from" line of the pinned copy, as the last frame built it
    /// (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn pinned_header(&self) -> Option<SharedString> {
        let pinned = self.sticky.text.as_ref()?;
        pinned.header.as_ref().map(|(_, words)| words.clone())
    }

    /// The pinned user message, as the last frame drew it (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub const fn pinned(&self) -> Option<Pinned> {
        self.sticky.pin
    }

    /// Scrolls the list to the user message `id` and stops following the
    /// tail: a click on the pinned copy.
    pub fn scroll_to_message(&mut self, id: ItemId, cx: &mut Context<'_, Self>) {
        let row = self.state.read(cx).session.as_ref().and_then(|slot| {
            let ix = slot.model()?.index_of(id)?;
            slot.display_row(ix)
        });
        if let Some(row) = row {
            self.list.scroll_to(ListOffset {
                item_ix: row,
                offset_in_item: px(0.),
            });
            cx.notify();
        }
    }

    /// The pinned copy of `pin`'s user message over the list's top: the
    /// message's bubble on the transcript background, three lines and a fading
    /// fourth, a click away from the real one.
    fn sticky_overlay(
        &mut self,
        pin: Pinned,
        hairline: Pixels,
        cx: &mut Context<'_, Self>,
    ) -> Option<AnyElement> {
        let t = *cx.global::<Theme>();
        let (id, text, header) = {
            let app = self.state.read(cx);
            let slot = app.session.as_ref()?;
            let item = slot.display_item(pin.head)?;
            let sender = (
                super::transcript::sender_key(item, &app.model),
                slot.focus(),
            );
            match &self.sticky.text {
                Some(pinned)
                    if pinned.id == item.id
                        && pinned.rev == slot.rev(item.id)
                        && pinned.sender == sender =>
                {
                    (pinned.id, pinned.text.clone(), pinned.header.clone())
                }
                _ => {
                    let ItemBody::Message { content, .. } = &item.body else {
                        return None;
                    };
                    let full = message_text(content, "");
                    let text = SharedString::from(
                        clamp_lines(&full, PINNED_LINES, PINNED_BYTES).0.to_owned(),
                    );
                    // The whole history marks who sent it, as the row does.
                    let header = (!slot.focus())
                        .then(|| super::transcript::sender_line(item, &app.model))
                        .flatten();
                    self.sticky.markdown = Document::new();
                    self.sticky.markdown.update(&text, false);
                    self.sticky.text = Some(PinnedText {
                        id: item.id,
                        rev: slot.rev(item.id),
                        sender,
                        text: text.clone(),
                        header: header.clone(),
                    });
                    (item.id, text, header)
                }
            }
        };
        if text.is_empty() {
            return None;
        }
        let fade = linear_gradient(
            180.,
            linear_color_stop(t.bg_tertiary.opacity(0.), 0.),
            linear_color_stop(t.bg_tertiary, 1.),
        );
        let text = div()
            .relative()
            .max_h(px(USER_LINE * 3.6))
            .overflow_hidden()
            .child(markdown_view(
                self.sticky.markdown.blocks().iter(),
                Ink {
                    theme: &t,
                    hairline,
                },
                hash_of(&(id, "pinned")),
            ))
            // Below three lines: clipped away unless a fourth line shows.
            .child(
                div()
                    .absolute()
                    .top(px(USER_LINE * 3.))
                    .left_0()
                    .right_0()
                    .h(px(USER_LINE * 0.6))
                    .bg(fade),
            );
        Some(
            div()
                .w_full()
                .bg(t.bg_base)
                .block_mouse_except_scroll()
                .flex()
                .justify_center()
                .px(px(space::GROUP))
                .child(
                    div()
                        .relative()
                        .w_full()
                        .max_w(px(COLUMN))
                        .py(px(PINNED_PAD))
                        .children(header.map(|(icon, words)| {
                            div()
                                .flex()
                                .flex_row()
                                .items_center()
                                .gap(px(space::INLINE))
                                .px(px(space::ITEM))
                                .pb(px(space::TIGHT))
                                .type_xs()
                                .text_color(t.fg_tertiary)
                                .child(Icon::new(icon).size(IconSize::Sm).color(t.fg_tertiary))
                                .child(div().min_w_0().truncate().child(words))
                        }))
                        .child(Bubble::new().child(text))
                        // The preview's one action is to reveal the real row.
                        // Cover nested links/tables without blocking wheel input.
                        .child(
                            div()
                                .id("pinned-message")
                                .absolute()
                                .inset_0()
                                .block_mouse_except_scroll()
                                .cursor_pointer()
                                .on_click(cx.listener(move |this, _, _, cx| {
                                    this.scroll_to_message(id, cx);
                                })),
                        ),
                )
                .into_any_element(),
        )
    }

    fn maybe_load_older(&self, cx: &mut Context<'_, Self>) {
        let focus = self
            .state
            .read(cx)
            .session
            .as_ref()
            .is_some_and(SessionSlot::focus);
        if !focus && self.list.logical_scroll_top().item_ix <= NEAR_TOP {
            self.state.update(cx, AppState::load_older);
        }
    }

    fn toggle(&mut self, id: ItemId, ix: usize, with_children: bool, cx: &mut Context<'_, Self>) {
        if !self.toggled.remove(&id) {
            self.toggled.insert(id);
        }
        if with_children {
            // Sub-items are rows elsewhere in the list.
            self.list.remeasure();
        } else {
            self.list.remeasure_items(ix..ix + 1);
        }
        cx.notify();
    }

    fn expand(&mut self, id: ItemId, ix: usize, cx: &mut Context<'_, Self>) {
        let collapsing = self.expanded.remove(&id);
        let clamped = if collapsing {
            self.clamped_sizes.remove(&id)
        } else {
            self.expanded.insert(id);
            if let Some(bounds) = self.list.bounds_for_item(ix) {
                self.clamped_sizes.insert(id, bounds.size);
            }
            None
        };
        // Freeze the reader's anchor. An offset past the shortened message
        // returns to its head; a surviving offset stays exactly where it was.
        let top = self.list.logical_scroll_top();
        let past_message = collapsing
            && (top.item_ix > ix
                || (top.item_ix == ix && {
                    // shortcut: after a pane resize the clamped height was measured at the
                    // old width and wrapping may differ a little; upgrade by re-measuring.
                    top.offset_in_item >= clamped.map_or(px(0.), |size| size.height)
                }));
        self.list.scroll_to(if past_message {
            ListOffset {
                item_ix: ix,
                offset_in_item: px(0.),
            }
        } else {
            top
        });
        self.list.remeasure_items(ix..ix + 1);
        cx.notify();
    }

    /// Toggles a long user message as its Show more/less control does (headless checks).
    #[cfg(feature = "headless")]
    pub fn toggle_user_message(&mut self, id: ItemId, cx: &mut Context<'_, Self>) {
        if let Some(row) = self.display_row_of(id, cx) {
            self.expand(id, row, cx);
        }
    }

    /// Whether the jump button is visible at the last layout (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn jump_visible(&self) -> bool {
        self.list.item_count() > 0 && !at_bottom(&self.list)
    }

    /// Expands or collapses the ended turn headed by `head`, as a click on its
    /// summary row does (the headless harness).
    #[cfg(feature = "headless")]
    pub fn toggle_turn(&mut self, head: ItemId, cx: &mut Context<'_, Self>) {
        self.toggle_section(head, cx);
    }

    /// Expands or collapses the ended turn headed by `head`; the slot's ops
    /// reach the list at the next [`sync`](Self::sync).
    fn toggle_section(&mut self, head: ItemId, cx: &mut Context<'_, Self>) {
        // Hold the clicked row where it is: following the tail would push it
        // up by everything the expanded turn reveals.
        self.list.pause_following_tail();
        self.state.update(cx, |s, cx| {
            if let Some(slot) = s.session.as_mut() {
                slot.toggle_section(head);
                cx.notify();
            }
        });
    }

    fn row(&mut self, ix: usize, window: &mut Window, cx: &mut Context<'_, Self>) -> AnyElement {
        let hairline = hairline(window);
        let view = cx.entity();
        // A press that became a drag selected text: its release is not a click.
        let toggle = {
            let view = view.clone();
            move |id, ix, kids| -> Handler {
                let view = view.clone();
                Box::new(move |_, _, cx| {
                    view.update(cx, |this, cx| {
                        if !this.hits.dragged() {
                            this.toggle(id, ix, kids, cx);
                        }
                    });
                })
            }
        };
        let expand = {
            let view = view.clone();
            move |id, ix| -> Handler {
                let view = view.clone();
                Box::new(move |_, _, cx| {
                    view.update(cx, |this, cx| {
                        if !this.hits.dragged() {
                            this.expand(id, ix, cx);
                        }
                    });
                })
            }
        };
        let section = move |head| -> Handler {
            let view = view.clone();
            Box::new(move |_, _, cx| {
                view.update(cx, |this, cx| {
                    if !this.hits.dragged() {
                        this.toggle_section(head, cx);
                    }
                });
            })
        };
        let ends = self.ends.clone();
        let Self {
            state,
            caches,
            toggled,
            expanded,
            list,
            hits,
            ..
        } = self;
        let rows = Rows {
            state,
            list,
            toggled,
            expanded,
            hits,
            hairline,
            toggle: &toggle,
            expand: &expand,
            section: &section,
        };
        rows.env(caches, ends.as_ref(), None, cx, |env| render_row(ix, env))
            .unwrap_or_else(|| div().h(px(0.)).into_any_element())
    }

    // -- selection --------------------------------------------------------------

    /// The selection's ends against the loaded model; `None` when either end's
    /// item is not loaded.
    fn resolve(&self, cx: &App) -> Option<Ends> {
        let model = self.state.read(cx).session.as_ref()?.model()?;
        self.selection.as_ref()?.ends(|id| model.index_of(id))
    }

    /// The rows' env for copying: no-op handlers (nothing is clicked).
    fn copy_rows(&self) -> Rows<'_> {
        Rows {
            state: &self.state,
            list: &self.list,
            toggled: &self.toggled,
            expanded: &self.expanded,
            hits: &self.hits,
            hairline: px(1.),
            toggle: &|_, _, _| no_click(),
            expand: &|_, _| no_click(),
            section: &|_| no_click(),
        }
    }

    /// Display rows `rows` rendered with `selection`, as (model index, the runs each drew).
    /// One-off (a copy, select all), never per frame: rows render with fresh caches so a
    /// long copy does not evict what is on screen.
    fn collect_rows(
        &self,
        selection: Option<&Ends>,
        rows: impl Iterator<Item = usize>,
        cx: &App,
    ) -> Vec<(usize, Vec<Collected>)> {
        let mut caches = Caches::new();
        let cell = RefCell::new(Vec::new());
        self.copy_rows()
            .env(&mut caches, selection, Some(&cell), cx, |env| {
                rows.filter_map(|row| {
                    let ix = env.slot.model_index(row)?;
                    drop(render_row(row, env));
                    Some((ix, cell.take()))
                })
                .collect()
            })
            .unwrap_or_default()
    }

    /// The text `ends` selects: the displayed rows between its ends (a hidden end's row
    /// is replaced by the nearest displayed row inside the range).
    fn copy_of(&self, ends: &Ends, cx: &App) -> String {
        let rows = self.state.read(cx).session.as_ref().map_or(0..0, |slot| {
            first_row_from(slot, ends.start.ix)..first_row_from(slot, ends.end.ix + 1)
        });
        selection::copy_text(ends, &self.collect_rows(Some(ends), rows, cx))
    }

    /// What Cmd+C copies; `None` without a non-empty selection (headless checks and
    /// GUI tests).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub fn selected_text(&self, cx: &App) -> Option<String> {
        let ends = self.resolve(cx).filter(|ends| !ends.is_empty())?;
        Some(self.copy_of(&ends, cx))
    }

    /// The transcript's painted runs and drag latch (headless checks).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub const fn transcript_hits(&self) -> &Hits {
        &self.hits
    }

    /// Whether the transcript has the keyboard (headless checks).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub fn transcript_focused(&self, window: &Window) -> bool {
        self.transcript_focus.is_focused(window)
    }

    /// The selection's ends as the last render resolved them (headless checks).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub fn selection_ends(&self) -> Option<Ends> {
        self.ends.clone()
    }

    /// A primary press anywhere in the window. In the transcript (`hovered`: not under
    /// an overlay) it takes the keyboard and starts, or with Shift extends, a selection;
    /// outside the transcript's `bounds` it clears one.
    fn press(
        &mut self,
        event: &MouseDownEvent,
        hovered: bool,
        bounds: Bounds<Pixels>,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        // The latch belongs to this press now.
        self.hits.set_dragged(false);
        if !hovered {
            if !bounds.contains(&event.position) && self.selection.take().is_some() {
                self.ends = None;
                cx.notify();
            }
            return;
        }
        window.focus(&self.transcript_focus, cx);
        match self.hits.hit(event.position) {
            None => self.selection = None,
            Some(hit) => {
                match self.selection.as_mut() {
                    Some(selection) if event.modifiers.shift => {
                        selection.extend(head_at(selection, &hit), &hit.text, hit.flow);
                    }
                    _ => {
                        // A word or a line is the one under the pointer, not the
                        // one past the edge the press snapped to.
                        let at = if event.click_count > 1 {
                            Spot {
                                offset: hit.glyph,
                                ..hit.spot
                            }
                        } else {
                            hit.spot
                        };
                        self.selection =
                            Some(Selection::press(at, &hit.text, hit.flow, event.click_count));
                    }
                }
                if event.click_count > 1 {
                    self.list.pause_following_tail();
                }
                self.drag = Some(Drag {
                    origin: event.position,
                    pointer: event.position,
                });
            }
        }
        self.ends = self.resolve(cx);
        cx.notify();
    }

    /// The pointer moved while a press in the transcript is held.
    fn drag_to(&mut self, event: &MouseMoveEvent, cx: &mut Context<'_, Self>) {
        let Some(drag) = self.drag.as_mut() else {
            return;
        };
        if event.pressed_button != Some(MouseButton::Left) {
            // The release happened where the window could not see it.
            self.drag = None;
            self.auto_scroll = None;
            return;
        }
        drag.pointer = event.position;
        let origin = drag.origin;
        if !self.hits.dragged() {
            if !moved(origin, event.position) {
                return;
            }
            self.start_dragging();
        }
        self.extend_to(event.position, cx);
        self.sync_auto_scroll(cx);
    }

    /// The press in the transcript was released.
    fn release(&mut self, event: &MouseUpEvent, cx: &mut Context<'_, Self>) {
        let Some(drag) = self.drag.take() else {
            return;
        };
        self.auto_scroll = None;
        if moved(drag.origin, event.position) {
            if !self.hits.dragged() {
                self.start_dragging();
            }
            self.extend_to(event.position, cx);
        }
    }

    /// The press became a drag: its release is not a click, and the tail stops
    /// following so the text under the pointer stays put.
    fn start_dragging(&self) {
        self.hits.set_dragged(true);
        self.list.pause_following_tail();
    }

    /// Moves the selection's head to the run nearest `at`.
    fn extend_to(&mut self, at: Point<Pixels>, cx: &mut Context<'_, Self>) {
        let (Some(selection), Some(hit)) = (self.selection.as_mut(), self.hits.hit(at)) else {
            return;
        };
        selection.extend(head_at(selection, &hit), &hit.text, hit.flow);
        let ends = self.resolve(cx);
        if ends != self.ends {
            self.ends = ends;
            cx.notify();
        }
    }

    /// How far the list scrolls per tick for the drag's pointer, if it is in an edge
    /// band and the list can still move that way.
    fn auto_scroll_step(&self) -> Option<Pixels> {
        let pointer = self.drag?.pointer;
        if !self.hits.dragged() {
            return None;
        }
        let viewport = self.list.viewport_bounds();
        let step = edge_step(pointer.y, viewport.top(), viewport.bottom())?;
        let offset = -self.list.scroll_px_offset_for_scrollbar().y;
        let can_move = if step < px(0.) {
            offset > px(0.)
        } else {
            offset < self.list.max_offset_for_scrollbar().y
        };
        can_move.then_some(step)
    }

    /// Starts or stops scrolling for the drag's pointer.
    fn sync_auto_scroll(&mut self, cx: &mut Context<'_, Self>) {
        if self.auto_scroll_step().is_none() {
            self.auto_scroll = None;
        } else if self.auto_scroll.is_none() {
            self.auto_scroll = Some(cx.spawn(async move |this, cx| {
                loop {
                    cx.background_executor().timer(AUTOSCROLL_TICK).await;
                    if !this.update(cx, Self::auto_scroll_tick).unwrap_or(false) {
                        break;
                    }
                }
            }));
        }
    }

    fn auto_scroll_tick(&mut self, cx: &mut Context<'_, Self>) -> bool {
        let (Some(step), Some(drag)) = (self.auto_scroll_step(), self.drag) else {
            self.auto_scroll = None;
            return false;
        };
        self.list.scroll_by(step);
        // The runs are where the last frame painted them: the head lags one tick.
        self.extend_to(drag.pointer, cx);
        cx.notify();
        true
    }

    fn copy_selection(&mut self, _: &CopySelection, _: &mut Window, cx: &mut Context<'_, Self>) {
        match self.resolve(cx).filter(|ends| !ends.is_empty()) {
            Some(ends) => {
                let text = self.copy_of(&ends, cx);
                cx.write_to_clipboard(ClipboardItem::new_string(text));
            }
            None => cx.propagate(),
        }
    }

    /// Selects the loaded transcript between concrete ends, so text streaming in
    /// afterwards is not selected.
    fn select_all(&mut self, _: &SelectAllTranscript, _: &mut Window, cx: &mut Context<'_, Self>) {
        let Some((first, len)) = self
            .state
            .read(cx)
            .session
            .as_ref()
            .and_then(|slot| Some((slot.display_item(0)?.id, slot.len())))
        else {
            return;
        };
        // The last turn's rows can still grow (streamed text, a running tool's
        // output): each is held to its runs' lengths now, so nothing streamed in
        // later is selected. Earlier turns have ended. One turn's rows, rendered
        // once on the key press.
        let turn = self
            .state
            .read(cx)
            .session
            .as_ref()
            .and_then(|slot| slot.heads().last().copied())
            .unwrap_or(0);
        let rows = self.collect_rows(None, turn..len, cx);
        // At the end of the last run that draws text (a turn's end draws none).
        let Some(last) = rows
            .iter()
            .rev()
            .find_map(|(_, runs)| runs.last())
            .map(|run| Spot {
                key: run.key,
                offset: run.text.len(),
            })
        else {
            return;
        };
        let frozen = rows
            .iter()
            .filter_map(|(_, runs)| {
                let item = runs.first()?.key.item;
                Some((item, runs.iter().map(|run| run.text.len()).collect()))
            })
            .collect();
        let first = Spot {
            key: RunKey {
                item: first,
                run: 0,
            },
            offset: 0,
        };
        self.selection = Some(Selection::all(first, last).with_rows(frozen));
        self.ends = self.resolve(cx);
        cx.notify();
    }

    fn clear_selection(&mut self, _: &ClearSelection, _: &mut Window, cx: &mut Context<'_, Self>) {
        let shown = self.resolve(cx).is_some_and(|ends| !ends.is_empty());
        self.selection = None;
        self.ends = None;
        if shown {
            cx.notify();
        } else {
            cx.propagate();
        }
    }

    fn paste_to_composer(
        &mut self,
        _: &PasteToComposer,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        self.focus_composer(window, cx);
        window.dispatch_action(Box::new(crate::ui::text_input::Paste), cx);
    }

    // -- actions ----------------------------------------------------------------

    fn act(&mut self, action: Action, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |s, cx| s.act(action, cx));
    }

    fn respond(
        &mut self,
        session: SessionId,
        request: RequestId,
        option: &ApprovalOption,
        cx: &mut Context<'_, Self>,
    ) {
        // The Deny that `approval_text` adds when the agent offered none.
        if option.id.is_empty() && !option.effect.allows() {
            return self.send_decision(session, request, Decision::Cancelled, cx);
        }
        let message = (!option.effect.allows())
            .then(|| self.deny.read(cx).text().trim().to_owned())
            .filter(|m| !m.is_empty());
        let decision = Decision::Selected {
            option: option.id.clone(),
            effect: option.effect,
            message,
        };
        self.send_decision(session, request, decision, cx);
    }

    /// Sends the decision. The card stays (marked as sending) until the
    /// daemon confirms with `ApprovalResolved`; if the request fails the card
    /// is restored with an error, so nothing is removed without a rollback.
    fn send_decision(
        &mut self,
        session: SessionId,
        request: RequestId,
        decision: Decision,
        cx: &mut Context<'_, Self>,
    ) {
        let accepted = self.state.update(cx, |s, cx| {
            let accepted = s
                .session
                .as_mut()
                .is_some_and(|slot| slot.begin_answer(request));
            if accepted {
                s.act(
                    Action::RespondApproval {
                        session,
                        request,
                        decision,
                    },
                    cx,
                );
                cx.notify();
            }
            accepted
        });
        if accepted {
            self.deny.update(cx, TextInput::clear);
        }
    }

    /// Answers a proposed plan: implementing sends nothing else, keeping
    /// planning sends what the field says (nothing, when it is empty).
    fn respond_plan(
        &mut self,
        session: SessionId,
        request: RequestId,
        option: &ApprovalOption,
        cx: &mut Context<'_, Self>,
    ) {
        if option.id.is_empty() && !option.effect.allows() {
            return self.send_decision(session, request, Decision::Cancelled, cx);
        }
        let message = (!option.effect.allows())
            .then(|| self.feedback.read(cx).text().trim().to_owned())
            .filter(|m| !m.is_empty());
        let decision = Decision::Selected {
            option: option.id.clone(),
            effect: option.effect,
            message,
        };
        let sent = self.state.update(cx, |s, cx| {
            let accepted = s
                .session
                .as_mut()
                .is_some_and(|slot| slot.begin_answer(request));
            if accepted {
                s.act(
                    Action::RespondApproval {
                        session,
                        request,
                        decision,
                    },
                    cx,
                );
                cx.notify();
            }
            accepted
        });
        if sent {
            self.feedback.update(cx, TextInput::clear);
        }
    }

    /// The plan card: what the agent proposes, as markdown that scrolls in
    /// place, a field for what to change, and the offered options
    /// (implementing is the one `Primary`; keeping planning is not a
    /// denial, so it is `Secondary`).
    fn plan_card(
        &mut self,
        snap: &Snap,
        request: &ApprovalRequest,
        text: ApprovalText,
        detail: Option<String>,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let session = snap.id;
        let id = request.id;
        let t = *cx.global::<Theme>();
        let ink = Ink {
            theme: &t,
            hairline: hairline(window),
        };
        // The plan's row on screen in the loaded transcript, for a Codex
        // proposal.
        let shown = request.subject.plan().and(request.item).filter(|item| {
            self.state
                .read(cx)
                .session
                .as_ref()
                .and_then(|slot| slot.display_row(slot.model()?.index_of(*item)?))
                .is_some()
        });
        // The card shows the plan only when the transcript cannot: Claude's
        // `ExitPlanMode` (its row is JSON), or a Codex plan whose row is not
        // loaded (an older page), is folded into an ended turn, or that names
        // none.
        let body = shown.is_none();
        if body && self.plan_doc.as_ref().is_none_or(|(r, _)| *r != id) {
            let mut doc = Document::new();
            doc.update(text.plan.as_deref().unwrap_or_default(), false);
            self.plan_doc = Some((id, doc));
        }
        let mut card = ApprovalCard::new(fleet_core::plan::QUESTION);
        // A Codex proposal is in the transcript (its "Proposed plan" row):
        // one home for it, and a way there.
        if body {
            let blocks = self
                .plan_doc
                .as_ref()
                .map(|(_, doc)| doc.blocks())
                .unwrap_or_default();
            card = card.preview(
                div()
                    .id("plan-card-plan")
                    .w_full()
                    .flex_shrink(3.)
                    .min_h(px(20.))
                    .max_h(px(PLAN_MAX_HEIGHT))
                    .overflow_y_scroll()
                    .type_s()
                    .text_color(t.fg_primary)
                    .child(markdown_view(blocks.iter(), ink, hash_of(&id))),
            );
        }
        if let Some(detail) = detail {
            card = card.detail(detail);
        }
        let (mut card, options) = self.card_fields(card, id, text, &self.feedback, window, cx);
        for option in options {
            let variant = if option.effect.allows() {
                ButtonVariant::Primary
            } else {
                ButtonVariant::Secondary
            };
            card = card.choice(
                ApprovalChoice {
                    id: option.id.to_string().into(),
                    label: option.label.to_string().into(),
                    variant,
                },
                cx.listener(move |this, _, _, cx| this.respond_plan(session, id, &option, cx)),
            );
        }
        if let Some(item) = shown {
            card = card.choice(
                ApprovalChoice {
                    id: "show-plan".into(),
                    label: "Show plan".into(),
                    variant: ButtonVariant::Ghost,
                },
                cx.listener(move |this, _, _, cx| {
                    this.reveal_item(item, cx);
                }),
            );
        }
        if let Some(plan) = self
            .state
            .read(cx)
            .plan_dismissal(session)
            .filter(|p| p.listed && p.request == id)
        {
            card = card.choice(
                ApprovalChoice {
                    id: "dismiss-plan".into(),
                    label: "Dismiss plan".into(),
                    variant: ButtonVariant::Ghost,
                },
                cx.listener(move |this, _, _, cx| {
                    this.state
                        .update(cx, |state, cx| state.request_plan_dismissal(plan, cx));
                }),
            );
        }
        Self::approval_column(card)
    }

    /// The list row showing `item`: the list counts the rows on screen, not
    /// the model's (ended turns fold some away).
    fn display_row_of(&self, item: ItemId, cx: &gpui::App) -> Option<usize> {
        self.state.read(cx).session.as_ref().and_then(|slot| {
            let ix = slot.model()?.index_of(item)?;
            slot.display_row(ix)
        })
    }

    /// The room the pinned user message takes over the list's top: its height
    /// as last laid out, or its tallest before it ever was.
    fn pinned_room(&self) -> f32 {
        let laid_out = self.sticky.height;
        if laid_out > 0. {
            laid_out
        } else {
            PINNED_ROOM_GUESS
        }
    }

    /// Scrolls the transcript to `item` and opens its row (the plan card's
    /// "Show plan"), stopping the tail-follow there. The row lands under the
    /// pinned user message, not beneath it; a row already wholly in view is
    /// not moved. `false` when the item is not in the loaded transcript.
    pub fn reveal_item(&mut self, item: ItemId, cx: &mut Context<'_, Self>) -> bool {
        let Some(row) = self.display_row_of(item, cx) else {
            return false;
        };
        // A row the person closed opens again (its default is open).
        let reopened = self.toggled.remove(&item);
        if reopened {
            self.list.remeasure_items(row..row + 1);
        }
        let room = px(self.pinned_room());
        let viewport = self.list.viewport_bounds();
        let in_view = !reopened
            && self.list.bounds_for_item(row).is_some_and(|b| {
                b.top() >= viewport.top() + room && b.bottom() <= viewport.bottom()
            });
        if in_view {
            self.list.pause_following_tail();
        } else {
            self.list.scroll_to(ListOffset {
                item_ix: row,
                offset_in_item: px(0.),
            });
            // Back by the pinned copy's height, so it does not cover the
            // row's first lines.
            self.list.scroll_by(-room);
        }
        cx.notify();
        true
    }

    /// Whether `item`'s row starts below the pinned user message (or nothing
    /// is pinned): `None` when the row is not laid out (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn row_clear_of_pin(&self, item: ItemId, cx: &gpui::App) -> Option<bool> {
        let row = self.display_row_of(item, cx)?;
        let top = self.list.bounds_for_item(row)?.top() - self.list.viewport_bounds().top();
        let pinned = self.sticky.pin.map_or(0., |_| self.sticky.height);
        Some(f32::from(top) + 0.5 >= pinned)
    }

    fn answer(&mut self, session: SessionId, request: RequestId, cx: &mut Context<'_, Self>) {
        let text = self.deny.read(cx).text().trim().to_owned();
        if text.is_empty() {
            return;
        }
        self.send_decision(session, request, Decision::Answered { text }, cx);
    }

    fn commit_rename(&mut self, session: SessionId, cx: &mut Context<'_, Self>) {
        let title = self
            .rename
            .as_ref()
            .map(|i| i.read(cx).text().trim().to_owned())
            .unwrap_or_default();
        self.state.update(cx, |s, cx| {
            s.renaming = None;
            if !title.is_empty() {
                s.act(
                    Action::Rename {
                        session,
                        title: title.into(),
                    },
                    cx,
                );
            }
            cx.notify();
        });
        self.rename = None;
    }

    fn cancel_rename(&mut self, cx: &mut Context<'_, Self>) {
        self.rename = None;
        self.state.update(cx, |s, cx| {
            s.renaming = None;
            cx.notify();
        });
    }

    /// Creates the inline rename field when the state asks for one.
    fn ensure_rename(
        &mut self,
        id: SessionId,
        title: &str,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        let wanted = self.state.read(cx).renaming == Some(id);
        if !wanted {
            self.rename = None;
            return;
        }
        if self.rename.is_some() {
            return;
        }
        let input = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_text(title, cx);
            input.select_all_text(cx);
            input
        });
        let sub = cx.subscribe(
            &input,
            move |this, _, event: &TextInputEvent, cx| match event {
                TextInputEvent::Submit => this.commit_rename(id, cx),
                TextInputEvent::Cancel => this.cancel_rename(cx),
                TextInputEvent::Changed => {}
            },
        );
        self.subs.push(sub);
        let focus = gpui::Focusable::focus_handle(input.read(cx), cx);
        window.focus(&focus, cx);
        self.rename = Some(input);
    }

    // -- pieces -----------------------------------------------------------------

    fn column(el: impl IntoElement) -> AnyElement {
        div()
            .w_full()
            .flex_none()
            .flex()
            .justify_center()
            .px(px(space::GROUP))
            .child(div().w_full().max_w(px(COLUMN)).child(el))
            .into_any_element()
    }

    fn header(&self, snap: &Snap, window: &Window, cx: &mut Context<'_, Self>) -> AnyElement {
        let id = snap.id;
        let mut header = PageHeader::new(snap.title.clone())
            .leading(StatusGlyph::new(snap.glyph).size(GlyphSize::Regular))
            .state(super::detail::sentence(&snap.state_text));
        if let Some(input) = &self.rename {
            let focused = gpui::Focusable::focus_handle(input.read(cx), cx).is_focused(window);
            header = header.title_slot(
                div()
                    .max_w(px(420.))
                    .child(Field::new(input.clone()).focused(focused)),
            );
        }
        let details_open = self.show_details;
        let anchor = Rc::clone(&self.menu_anchor);
        if let Some(toggle) = self.focus_toggle(id, cx) {
            header = header.action(toggle);
        }
        header = header
            .action(
                div()
                    .id("details-tip")
                    .flex_none()
                    .tooltip(Tooltip::text(if details_open {
                        "Hide session details"
                    } else {
                        "Show session details"
                    }))
                    .child(
                        Button::icon_only("details", IconName::Info)
                            .variant(ButtonVariant::Ghost)
                            .aria_label("Session details")
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.show_details = !this.show_details;
                                let open = this.show_details;
                                this.state
                                    .update(cx, |s, cx| s.session_details_open(id, open, cx));
                                cx.notify();
                            })),
                    ),
            )
            .action(
                div()
                    .id("session-menu-tip")
                    .relative()
                    .flex_none()
                    .tooltip(Tooltip::text("More actions"))
                    .child(
                        Button::icon_only("session-menu", IconName::Ellipsis)
                            .variant(ButtonVariant::Ghost)
                            .aria_label("More actions")
                            .on_click(cx.listener(move |this, _, _, cx| {
                                let anchor = this.menu_anchor.get();
                                this.state.update(cx, |s, cx| {
                                    s.overlay = Some(OverlayRequest::SessionMenu {
                                        session: id,
                                        anchor,
                                    });
                                    cx.notify();
                                });
                            })),
                    )
                    // The button's bounds, for the menu to open under it.
                    .child(
                        canvas(move |b, _, _| anchor.set(b), |_, (), _, _| {})
                            .absolute()
                            .top_0()
                            .left_0()
                            .size_full(),
                    ),
            );
        div()
            .w_full()
            .flex_none()
            .pt(px(space::ITEM))
            .pb(px(space::INLINE))
            .child(Self::column(header))
            .into_any_element()
    }

    /// The Focus Mode toggle, from the daemon's session row; `None` on a
    /// daemon without `session.focus`. Off and refused, it is disabled and
    /// says why (turning it off always works).
    fn focus_toggle(&self, id: SessionId, cx: &mut Context<'_, Self>) -> Option<AnyElement> {
        let (on, refused) = {
            let app = self.state.read(cx);
            if !app.can_focus() {
                return None;
            }
            let on = app.model.session(id).is_some_and(|row| row.focus);
            let refused = app
                .focus_refused(id)
                .filter(|_| !on)
                .map(|reason| format!("Focus Mode is not available: {reason}"));
            (on, refused)
        };
        let disabled = refused.is_some();
        let tip = refused.map_or_else(
            || SharedString::from("Focus Mode: show only your messages and focused responses"),
            SharedString::from,
        );
        Some(
            Button::icon_only("focus-mode", IconName::Focus)
                .variant(ButtonVariant::Ghost)
                .selected(on)
                .disabled(disabled)
                .aria_label("Focus Mode")
                .tooltip(Some(tip))
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.state.update(cx, |s, cx| s.set_focus_mode(id, !on, cx));
                }))
                .into_any_element(),
        )
    }

    /// The current route and safe between-turn actions, inside the existing
    /// info drawer above the transcript. Listing is driven by its disclosure.
    fn authentication(&self, id: SessionId, cx: &mut Context<'_, Self>) -> AnyElement {
        use crate::state::session_auth::proxy_compatible;
        use crate::ui::{FactsSection, InlineNote, NoteTone};

        let app = self.state.read(cx);
        let Some(row) = app.model.session(id) else {
            return div().into_any_element();
        };
        let endpoints = &app.settings.endpoints;
        let current = match row.endpoint {
            None => "Native".to_owned(),
            Some(id) => match endpoints.get(id) {
                Some(info) => format!(
                    "{} · {}",
                    if info.connection.is_some() {
                        "Proxy"
                    } else {
                        "Endpoint"
                    },
                    info.profile.name
                ),
                None => format!("Endpoint · {id}"),
            },
        };
        let reason = app.session_auth_disabled_reason(id);
        let pending = app.session_endpoint_pending == Some(id);
        let mut section = FactsSection::new("Authentication").fact(Fact::new("Current", current));
        let mut controls = div().w_full().flex().flex_wrap().gap(px(space::INLINE));
        let mut choices = 0;
        if row.endpoint.is_some() {
            choices += 1;
            controls = controls.child(
                Button::new("session-auth-native", "Use native")
                    .size(ButtonSize::Compact)
                    .disabled(reason.is_some())
                    .tooltip(reason)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.state
                            .update(cx, |s, cx| s.switch_session_auth(id, None, cx));
                    })),
            );
        }
        for info in endpoints
            .list()
            .into_iter()
            .flatten()
            .filter(|info| proxy_compatible(row, info))
        {
            let endpoint = info.profile.id;
            if row.endpoint == Some(endpoint) {
                continue;
            }
            choices += 1;
            controls = controls.child(
                Button::new(
                    gpui::ElementId::Name(format!("session-auth-proxy-{endpoint}").into()),
                    format!("Use proxy · {}", info.profile.name),
                )
                .size(ButtonSize::Compact)
                .disabled(reason.is_some())
                .tooltip(reason)
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.state
                        .update(cx, |s, cx| s.switch_session_auth(id, Some(endpoint), cx));
                })),
            );
        }
        if choices > 0 {
            section = section.fact(Fact::element("Change authentication", controls).stacked());
        }
        let error = endpoints.list_error().map(str::to_owned);
        let loading = endpoints.list().is_none() && error.is_none();
        let mut out = div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::INLINE))
            .child(section);
        if loading {
            out = out.child(InlineNote::new(
                NoteTone::Info,
                "Loading authentication profiles...",
            ));
        }
        if let Some(error) = error {
            out = out
                .child(InlineNote::new(
                    NoteTone::Destructive,
                    format!("Could not read authentication profiles: {error}"),
                ))
                .child(
                    Button::new("session-auth-retry", "Try again")
                        .size(ButtonSize::Compact)
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.state.update(cx, AppState::list_endpoints);
                        })),
                );
        }
        if let Some(reason) = reason {
            out = out.child(InlineNote::new(
                if pending {
                    NoteTone::Working
                } else {
                    NoteTone::Info
                },
                reason,
            ));
        } else if choices > 0 {
            out = out.child(InlineNote::new(
                NoteTone::Info,
                "Your next message resumes this conversation using the selected authentication.",
            ));
        }
        out.into_any_element()
    }

    fn subagents(&self, id: SessionId, cx: &mut Context<'_, Self>) -> Option<AnyElement> {
        let state = self.state.read(cx);
        let children: Vec<_> = state
            .model
            .children(id)
            .map(|c| {
                (
                    c.id,
                    SharedString::from(c.title.to_string()),
                    c.kind(),
                    GlyphState::for_session(&state.model, c),
                    state.model.state_text(c),
                )
            })
            .collect();
        if children.is_empty() {
            return None;
        }
        let running = children
            .iter()
            .filter(|c| c.2 == StateKind::Running)
            .count();
        let default_open = children.len() <= OPEN_SUBAGENTS;
        let open = self.show_subagents.unwrap_or(default_open);
        let detail = if running > 0 {
            format!("{} · {running} running", children.len())
        } else {
            children.len().to_string()
        };
        let summary = StepRow::new("subagents", "Subagents")
            .icon(IconName::Network)
            .detail(detail)
            .open(open)
            .on_click(cx.listener(move |this, _, _, cx| {
                this.show_subagents = Some(!this.show_subagents.unwrap_or(default_open));
                cx.notify();
            }));
        let list = open.then(|| {
            let mut section = crate::ui::FactsSection::untitled();
            for (ix, (child, title, _, glyph, text)) in children.iter().enumerate() {
                let child = *child;
                section = section.fact(
                    Fact::element(
                        title.clone(),
                        div()
                            .flex()
                            .flex_row()
                            .items_center()
                            .gap(px(space::INLINE))
                            .type_xs()
                            .text_color(cx.global::<Theme>().fg_tertiary)
                            .child(text.clone())
                            .child(StatusGlyph::new(*glyph)),
                    )
                    .on_click(
                        ("subagent", ix),
                        cx.listener(move |this, _, _, cx| {
                            this.state.update(cx, |s, cx| {
                                s.select_session(child);
                                cx.notify();
                            });
                        }),
                    ),
                );
            }
            section
        });
        Some(Self::column(
            div()
                .w_full()
                .flex()
                .flex_col()
                .gap(px(space::INLINE))
                .child(summary)
                .children(list),
        ))
    }

    /// The background drawer, docked above the composer: what the agent has
    /// running that a turn is not (shell jobs, background subagents) and the
    /// delegates that are working, so an idle-looking session shows what it
    /// waits on. `None` when there is nothing.
    fn background(&mut self, id: SessionId, cx: &mut Context<'_, Self>) -> Option<AnyElement> {
        if self.background_for != Some(id) {
            self.background_for = Some(id);
            self.show_background = false;
        }
        let now = clock::now(cx);
        let (work, tasks, delegates) = {
            let model = &self.state.read(cx).model;
            let row = model.session(id)?;
            let work = model.background_work(row);
            if work.total() == 0 {
                return None;
            }
            let tasks: Vec<_> = row
                .background
                .iter()
                .take(if self.show_background { usize::MAX } else { 0 })
                .map(|t| {
                    (
                        t.kind,
                        SharedString::from(t.description.clone()),
                        t.agent_type
                            .as_deref()
                            .map(|a| SharedString::from(a.to_owned())),
                        u64::try_from(now.since(t.started_at).as_millis()).unwrap_or(u64::MAX),
                    )
                })
                .collect();
            // Delegates still working or blocked; finished ones are in the
            // Subagents row above the transcript.
            let delegates: Vec<_> = model
                .working_delegates(row)
                .take(if self.show_background { usize::MAX } else { 0 })
                .map(|c| {
                    (
                        c.id,
                        SharedString::from(c.title.to_string()),
                        GlyphState::for_session(model, c),
                        c.kind() == StateKind::AwaitingApproval,
                        model.state_text(c),
                    )
                })
                .collect();
            (work, tasks, delegates)
        };
        let open = self.show_background;
        // The open list shows each task's elapsed time: draw again when the
        // first of them next reads differently (a second while one is under a
        // minute old, then a minute). Closed, the summary has no times.
        if let Some(next) = tasks
            .iter()
            .map(|(.., ms)| elapsed_changes_in(*ms))
            .min()
            .filter(|_| open)
        {
            clock::redraw_in(cx, next);
        }

        let needs = work.needs;
        let running = work.running();
        let summary = match (running, needs) {
            (0, n) => format!("{n} {} input", if n == 1 { "needs" } else { "need" }),
            (r, 0) => format!("{r} running in the background"),
            (r, n) => format!(
                "{r} running in the background · {n} {} input",
                if n == 1 { "needs" } else { "need" }
            ),
        };
        let mut drawer = WorkDrawer::new(
            "background-drawer",
            GlyphState::for_background(work),
            summary,
        )
        .open(open)
        .on_toggle(cx.listener(|this, _, _, cx| {
            this.show_background = !this.show_background;
            cx.notify();
        }));

        let delegate_row = |ix: usize, d: &(SessionId, SharedString, GlyphState, bool, String)| {
            let child = d.0;
            DrawerRow::new(("bg-delegate", ix), IconName::Network, d.1.clone())
                .state(d.2)
                .detail(d.4.clone())
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.state.update(cx, |s, cx| {
                        s.select_session(child);
                        cx.notify();
                    });
                }))
        };
        let blocked: Vec<_> = delegates
            .iter()
            .enumerate()
            .filter(|(_, d)| d.3)
            .map(|(ix, d)| delegate_row(ix, d))
            .collect();
        let mut working: Vec<_> = tasks
            .iter()
            .enumerate()
            .map(|(ix, (kind, text, agent, ms))| {
                let (icon, mono) = match kind {
                    BackgroundKind::Shell => (IconName::Terminal, true),
                    BackgroundKind::Agent => (IconName::Bot, false),
                    BackgroundKind::Workflow => (IconName::Network, false),
                    BackgroundKind::Other => (IconName::Wrench, false),
                };
                let row = DrawerRow::new(("bg-task", ix), icon, text.clone())
                    .trailing(elapsed_text(*ms / 1000));
                let row = match agent {
                    Some(agent) => row.detail(agent.clone()),
                    None => row,
                };
                if mono { row.mono() } else { row }
            })
            .collect();
        working.extend(
            delegates
                .iter()
                .enumerate()
                .filter(|(_, d)| !d.3)
                .map(|(ix, d)| delegate_row(ix, d)),
        );
        drawer = drawer
            .group(DrawerGroup::new("Needs you", blocked))
            .group(DrawerGroup::new("Running", working));
        Some(Self::column(drawer))
    }

    fn banners(&self, snap: &Snap, cx: &mut Context<'_, Self>) -> Vec<AnyElement> {
        let mut out = Vec::new();
        if let Some(error) = self
            .state
            .read(cx)
            .session_error(snap.id)
            .map(str::to_owned)
        {
            out.push(Self::column(
                Notice::new(NoticeIntent::Destructive, "Action failed")
                    .body(error)
                    .trailing(
                        Button::icon_only("dismiss-error", IconName::X)
                            .variant(ButtonVariant::GhostQuiet)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.state.update(cx, |s, cx| {
                                    s.action_error = None;
                                    cx.notify();
                                });
                            })),
                    ),
            ));
        }
        if let SessionState::Failed { reason } = &snap.state {
            out.push(Self::column(
                Notice::new(NoticeIntent::Destructive, "Session failed").body(reason.clone()),
            ));
        }
        match &snap.phase {
            Phase::Failed(error) => out.push(Self::column(
                Notice::new(NoticeIntent::Destructive, "Could not open this session")
                    .body(error.clone())
                    .trailing(
                        Button::new("retry-open", "Retry")
                            .size(ButtonSize::Compact)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.state.update(cx, AppState::retry_session);
                            })),
                    ),
            )),
            Phase::Stale => out.push(Self::column(
                Notice::new(NoticeIntent::Attention, "Connection lost")
                    .body("Showing what was loaded. It reloads when fleetd is back."),
            )),
            Phase::Loading | Phase::Ready => {}
        }
        out
    }

    pub(crate) fn toggle_all(&mut self, id: RequestId, cx: &mut Context<'_, Self>) {
        self.expanded_approval = (self.expanded_approval != Some(id)).then_some(id);
        cx.notify();
    }

    fn card_fields(
        &self,
        mut card: ApprovalCard,
        id: RequestId,
        mut text: ApprovalText,
        field: &Entity<TextInput>,
        window: &Window,
        cx: &Context<'_, Self>,
    ) -> (ApprovalCard, Vec<ApprovalOption>) {
        let expanded = self.expanded_approval == Some(id);
        let warning = cx.global::<Theme>().fg_warning;
        let mut body = div().flex_none().flex().flex_col().gap(px(space::TIGHT));
        let reason = div().flex_none().debug_selector(|| "reason".into());
        body = body.child(reason.child(Field::new(field.clone())));
        if expanded || text.hidden.is_some() {
            let note = div().min_w_0().debug_selector(|| "omission".into());
            let label = text.hidden.map(|msg| note.text_color(warning).child(msg));
            let more = ["Show all", "Show more"][usize::from(text.limited)];
            let word = if expanded { "Show less" } else { more };
            let show = Button::new("approval-show-all", word)
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .on_click(cx.listener(move |this, _, _, cx| this.toggle_all(id, cx)));
            let line = div().flex().flex_none().flex_wrap().items_center();
            let show = (expanded || text.more).then_some(show);
            body = body.child(line.gap(px(space::INLINE)).children(label).children(show));
        }
        if !text.warnings.is_empty() {
            let size = window.viewport_size();
            let extra = size.height - px(crate::window_state::MIN_HEIGHT);
            let room = px(36.) + extra.max(px(0.));
            let allow = text.options.iter().any(|option| option.effect.allows());
            let key = hash_of(&(id, &text.warnings, size.width, size.height));
            let fit = self.warnings_fit.filter(|fit| fit.0 == key);
            card.measuring = allow && fit.is_none();
            if allow && fit == Some((key, false)) {
                let once = |it: &ApprovalOption| it.effect == DecisionEffect::DenyOnce;
                let any = text.options.iter().any(once);
                let keep = |it: &ApprovalOption| once(it) || !any && !it.effect.allows();
                text.options.retain(keep);
                let note = "Some warnings do not fit here. Make the window larger to allow this.";
                let line = div().type_xs().debug_selector(|| note.into());
                body = body.child(line.text_color(warning).child(note));
            }
            let view = cx.entity();
            let block = div().on_children_prepainted(move |rows, _, cx| {
                let height: Pixels = rows.iter().map(|row| row.size.height).sum();
                let fit = Some((key, height < room + px(1.)));
                if view.read(cx).warnings_fit != fit {
                    view.update(cx, |this, _| this.warnings_fit = fit);
                    let view = view.entity_id();
                    cx.defer(move |cx| cx.notify(view));
                }
            });
            let block = block.type_xs().flex_none().text_color(warning).max_h(room);
            let block = block.id(("warnings", hash_of(&id))).overflow_y_scroll();
            let rows = text.warnings.lines().map(|line| {
                let (label, value) = line.split_once(": ").unwrap_or((line, ""));
                let head = line[..line.len().min(label.len() + 1)].to_string();
                let value = div().flex_1().min_w_0().child(value.to_string());
                let name = div().flex_none().debug_selector(|| label.to_string());
                let row = div().flex().flex_none().items_start().gap(px(space::TIGHT));
                row.child(name.child(head)).child(value)
            });
            card.warning = Some(block.children(rows).into_any_element());
        }
        if !text.targets.is_empty() || !text.main.is_empty() || !text.fields.is_empty() {
            let height = (window.viewport_size().height * 0.3).min(px(480.));
            let input = div().id(("approval-input", hash_of(&id))).mono();
            let input = input.overflow_y_scroll().min_h(px(36.)).max_h(height);
            let input = input
                .children((!text.targets.is_empty()).then_some(text.targets))
                .children((!text.main.is_empty()).then(|| CodeBlock::new(text.main)))
                .children((!text.fields.is_empty()).then_some(text.fields));
            // A soft lower edge while text continues below it.
            let soft = cx.global::<Theme>().bg_primary.opacity(0.7);
            let more = canvas(
                |_, window, _| window.content_mask().bounds,
                move |end, mut edge, window, _| {
                    let below = end.bottom() - edge.bottom();
                    edge.origin.y = edge.bottom() - below.clamp(px(0.), px(12.));
                    window.paint_quad(gpui::fill(edge, soft));
                },
            );
            card.input = Some(input.child(more).into_any_element());
        }
        (card.field(body), text.options)
    }

    /// The approval card, or a notice when the request itself is unknown.
    /// Questions have their own card ([`QuestionView`]); a proposed plan has
    /// the plan card.
    fn approval(
        &mut self,
        snap: &Snap,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) -> Option<AnyElement> {
        let session = snap.id;
        let question_blocks =
            pending_question(&snap.approvals).is_some_and(super::question::blocks);
        let mut ordered = card_requests(&snap.approvals);
        self.expanded_approval = self
            .expanded_approval
            .filter(|id| snap.approvals.iter().any(|req| req.id == *id));
        let Some(request) = ordered.next() else {
            if question_blocks {
                return None;
            }
            if let (SessionState::AwaitingApproval { .. }, Some((name, title))) =
                (&snap.state, &snap.awaiting)
            {
                // The daemon listed no request for a session that says it is
                // waiting on one (it lost it, or an older daemon does not
                // say): there is nothing to answer, so offer what ends the
                // wait.
                return Some(Self::column(
                    Notice::new(NoticeIntent::Attention, "Waiting for an approval")
                        .body(format!(
                            "{name}: {title}. fleet has no request it can answer for this. \
                         Interrupt the turn, or stop the session."
                        ))
                        .trailing(
                            Button::new("interrupt-unanswerable", "Interrupt")
                                .icon(IconName::Square)
                                .size(ButtonSize::Compact)
                                .variant(ButtonVariant::Secondary)
                                .on_click(cx.listener(move |this, _, _, cx| {
                                    this.act(
                                        Action::Interrupt {
                                            session,
                                            scope: StopScope::Session,
                                        },
                                        cx,
                                    );
                                })),
                        ),
                ));
            }
            return None;
        };
        let waiting = 1 + ordered.count();
        let id = request.id;
        let row = self.state.read(cx).model.session(snap.id);
        let cwd = row.map_or(Path::new(""), |row| row.cwd.as_path());
        let codex = row.is_some_and(|it| it.harness.kind == fleet_core::model::HarnessKind::Codex);
        let text = approval_text(request, cwd, self.expanded_approval == Some(id), codex);
        if text.plan.is_some() {
            let mut detail = (!text.name.is_empty()).then(|| text.name.clone());
            if waiting > 1 {
                let more = format!("{} more waiting", waiting - 1);
                detail = Some(detail.map_or(more.clone(), |d| format!("{d} ({more})")));
            }
            if snap.answering == Some(id) {
                detail = Some(detail.map_or_else(
                    || "Sending your answer...".to_owned(),
                    |d| format!("{d}. Sending your answer..."),
                ));
            }
            return Some(self.plan_card(snap, request, text, detail, window, cx));
        }
        let (title, detail) = match &request.subject {
            ApprovalSubject::Tool { .. } => (text.name.clone(), text.detail.clone()),
            ApprovalSubject::Question { .. } => {
                ("Question from the agent".to_owned(), text.name.clone())
            }
            // Shown by the question card (filtered out above) and by the
            // plan card (above).
            ApprovalSubject::Questions { .. } | ApprovalSubject::Plan { .. } => return None,
        };
        let detail = if waiting > 1 {
            format!("{detail} ({} more waiting)", waiting - 1)
        } else {
            detail
        };
        let detail = if snap.answering == Some(id) {
            format!("{detail}. Sending your answer...")
        } else {
            detail
        };
        let card = ApprovalCard::new(title).detail(detail);
        let free_form = matches!(request.subject, ApprovalSubject::Question { .. })
            && request.options.is_empty();
        let (mut card, options) = self.card_fields(card, id, text, &self.deny, window, cx);
        if free_form {
            card = card.choice(
                ApprovalChoice {
                    id: "answer".into(),
                    label: "Answer".into(),
                    variant: ButtonVariant::Primary,
                },
                cx.listener(move |this, _, _, cx| this.answer(session, id, cx)),
            );
        }
        for option in options {
            let variant = match option.effect {
                DecisionEffect::AllowOnce => ButtonVariant::Primary,
                DecisionEffect::AllowAlways => ButtonVariant::Secondary,
                DecisionEffect::DenyOnce | DecisionEffect::DenyAlways => {
                    ButtonVariant::GhostDestructive
                }
            };
            card = card.choice(
                ApprovalChoice {
                    id: option.id.to_string().into(),
                    label: option.label.to_string().into(),
                    variant,
                },
                cx.listener(move |this, _, _, cx| this.respond(session, id, &option, cx)),
            );
        }
        Some(Self::approval_column(card))
    }

    fn approval_column(card: ApprovalCard) -> AnyElement {
        let column = div().min_h_0().flex().flex_col().mx_auto().w_full();
        let width = px(COLUMN + 2. * space::GROUP);
        let column = column.max_w(width).px(px(space::GROUP));
        column.child(card).into_any_element()
    }

    fn live_notices(snap: &Snap, cx: &mut Context<'_, Self>) -> Vec<AnyElement> {
        snap.notices
            .iter()
            .enumerate()
            .map(|(ix, n)| {
                let mut notice = Notice::new(notice_intent(n.severity), n.message.clone());
                // A usage banner is about the account: name its plan.
                if let Some(plan) = snap.plan.clone().filter(|_| n.limit.is_some()) {
                    notice = notice.body(plan);
                }
                Self::column(
                    notice.trailing(
                        Button::icon_only(("dismiss-notice", ix), IconName::X)
                            .variant(ButtonVariant::GhostQuiet)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.state.update(cx, |s, cx| {
                                    if let Some(slot) = s.session.as_mut() {
                                        slot.dismiss_notice(ix);
                                    }
                                    cx.notify();
                                });
                            })),
                    ),
                )
            })
            .collect()
    }

    /// The transcript area: the list, or what stands in for it.
    fn transcript(
        &mut self,
        slot_phase: &Phase,
        rows: usize,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let t = *cx.global::<Theme>();
        // Rows register their runs again as they paint.
        self.hits.clear();
        self.ends = self.resolve(cx);
        let loading = matches!(slot_phase, Phase::Loading);
        if !loading {
            self.loading_since = None;
        }
        let (loading_older, older_error, focus_view, has_older, older_fits) = {
            let s = self.state.read(cx);
            s.session
                .as_ref()
                .map_or((false, None, false, false, false), |slot| {
                    (
                        slot.loading_older(),
                        slot.older_error().map(str::to_owned),
                        slot.focus(),
                        slot.model().is_some_and(|m| m.before().is_some()),
                        slot.older_fits(),
                    )
                })
        };
        let body: AnyElement = if loading {
            let since = *self.loading_since.get_or_insert_with(Instant::now);
            if since.elapsed() < SKELETON_AFTER {
                if self.timer.is_none() {
                    self.timer = Some(cx.spawn(async move |this, cx| {
                        cx.background_executor().timer(SKELETON_AFTER).await;
                        this.update(cx, |this, cx| {
                            this.timer = None;
                            cx.notify();
                        })
                        .ok();
                    }));
                }
                div().size_full().into_any_element()
            } else {
                skeleton(&t)
            }
        } else if rows == 0 && focus_view && matches!(slot_phase, Phase::Ready) {
            EmptyState::new(IconName::Focus, "No focused messages yet")
                .description("Your messages and the agent's focused responses show here.")
                .into_any_element()
        } else if rows == 0 && matches!(slot_phase, Phase::Ready) {
            EmptyState::new(IconName::Bot, "No messages yet")
                .description("Send a message to start the conversation.")
                .into_any_element()
        } else {
            list(self.list.clone(), cx.processor(Self::row))
                .size_full()
                .into_any_element()
        };
        let _ = window;
        // The list resolves tail following and remeasurement during prepaint.
        // Build the overlays afterwards so the hand-off uses this frame's pixels.
        let view = cx.entity();
        let paint_view = view.clone();
        let list_state = self.list.clone();
        let focus = self.transcript_focus.clone();
        let input = self.composer_input(cx);
        let overlays = canvas(
            move |bounds, window, cx| {
                // Before the overlays, so the pinned copy and the jump button occlude it.
                let hitbox = window.insert_hitbox(bounds, HitboxBehavior::Normal);
                let (pinned, jump) = view.update(cx, |this, cx| {
                    let pin =
                        if rows > 0 && !loading {
                            this.state.read(cx).session.as_ref().and_then(|slot| {
                                pin_of(&this.list, slot.heads(), this.sticky.height)
                            })
                        } else {
                            None
                        };
                    let mut pinned =
                        pin.and_then(|pin| this.sticky_overlay(pin, hairline(window), cx));
                    this.sticky.pin = None;
                    if let (Some(mut pin), Some(element)) = (pin, pinned.as_mut()) {
                        let measured = element.layout_as_root(
                            size(
                                AvailableSpace::Definite(bounds.size.width),
                                AvailableSpace::MinContent,
                            ),
                            window,
                            cx,
                        );
                        this.sticky.height = f32::from(measured.height);
                        pin = this
                            .state
                            .read(cx)
                            .session
                            .as_ref()
                            .and_then(|slot| pin_of(&this.list, slot.heads(), this.sticky.height))
                            .unwrap_or(pin);
                        this.sticky.pin = Some(pin);
                        element.prepaint_at(
                            bounds.origin + point(px(0.), px(pin.shift)),
                            window,
                            cx,
                        );
                    }
                    let mut jump = (rows > 0 && !at_bottom(&this.list)).then(|| {
                        div()
                            .relative()
                            .size_full()
                            .child(
                                div()
                                    .absolute()
                                    .bottom(px(space::ITEM))
                                    .left_0()
                                    .right_0()
                                    .flex()
                                    .justify_center()
                                    .child(
                                        // A press on the button is not a press in the
                                        // transcript under it.
                                        div().block_mouse_except_scroll().child(
                                            Button::new("jump-latest", "Jump to latest")
                                                .icon(IconName::ArrowDown)
                                                .size(ButtonSize::Compact)
                                                .variant(ButtonVariant::Secondary)
                                                .on_click(cx.listener(|this, _, _, cx| {
                                                    this.list.set_follow_mode(FollowMode::Tail);
                                                    cx.notify();
                                                })),
                                        ),
                                    ),
                            )
                            .into_any_element()
                    });
                    if let Some(jump) = jump.as_mut() {
                        jump.prepaint_as_root(
                            bounds.origin,
                            bounds.size.map(AvailableSpace::Definite),
                            window,
                            cx,
                        );
                    }
                    (pinned, jump)
                });
                (hitbox, pinned, jump)
            },
            move |bounds, (hitbox, pinned, jump), window, cx| {
                // ListState otherwise stops following and notifies on an upward
                // wheel even when its clamped pixel offset cannot change.
                window.on_mouse_event(move |event: &ScrollEvent, phase, _, cx| {
                    if phase == DispatchPhase::Bubble && bounds.contains(&event.position) {
                        // Rows stop no-op scrolling after their nested scroll
                        // containers. This handles only the blank space below.
                        let over_rows = list_state
                            .item_count()
                            .checked_sub(1)
                            .and_then(|last| list_state.bounds_for_item(last))
                            .is_none_or(|last| event.position.y < last.bottom());
                        if !over_rows && !scroll_would_move(&list_state, event) {
                            cx.stop_propagation();
                        }
                    }
                });
                // Selection: window-wide in the capture phase, so a drag follows the
                // pointer anywhere and rows' own handlers still run. Moves and releases
                // do nothing unless a press in the transcript is held.
                window.on_mouse_event({
                    let view = paint_view.clone();
                    move |event: &MouseDownEvent, phase, window, cx| {
                        if phase == DispatchPhase::Capture && event.button == MouseButton::Left {
                            let hovered = hitbox.is_hovered(window);
                            view.update(cx, |this, cx| {
                                this.press(event, hovered, bounds, window, cx);
                            });
                        }
                    }
                });
                window.on_mouse_event({
                    let view = paint_view.clone();
                    move |event: &MouseMoveEvent, phase, _, cx| {
                        if phase == DispatchPhase::Capture && view.read(cx).drag.is_some() {
                            view.update(cx, |this, cx| this.drag_to(event, cx));
                        }
                    }
                });
                window.on_mouse_event(move |event: &MouseUpEvent, phase, _, cx| {
                    if phase == DispatchPhase::Capture
                        && event.button == MouseButton::Left
                        && paint_view.read(cx).drag.is_some()
                    {
                        paint_view.update(cx, |this, cx| this.release(event, cx));
                    }
                });
                // Typing while the transcript has the keyboard lands in the composer,
                // IME included: GPUI installs only the focused handle's input handler.
                if focus.is_focused(window)
                    && let Some(proxy) = ComposerProxy::for_input(&input, cx)
                {
                    window.handle_input(&focus, proxy, cx);
                }
                for mut element in pinned.into_iter().chain(jump) {
                    element.paint(window, cx);
                }
            },
        )
        .absolute()
        .top_0()
        .left_0()
        .size_full();
        let shown = older_row(OlderState {
            focus_view,
            has_older,
            older_fits,
            ready: matches!(slot_phase, Phase::Ready),
            loading_older,
            failed: older_error.is_some(),
        });
        let pill = shown.map(|shown| match shown {
            OlderRow::Retry => Button::new("retry-older", "Could not load earlier messages. Retry")
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.state.update(cx, AppState::load_older);
                }))
                .into_any_element(),
            // The loaded history is as long as the app keeps: the whole
            // history pages further back.
            OlderRow::AtCap => div()
                .type_xs()
                .text_color(t.fg_tertiary)
                .child("Turn off Focus Mode to load earlier messages")
                .into_any_element(),
            OlderRow::Load => Button::new("load-older", "Load earlier messages")
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.state.update(cx, AppState::load_older);
                }))
                .into_any_element(),
            OlderRow::Loading => div()
                .px(px(space::ITEM))
                .py(px(space::TIGHT))
                .rounded_full()
                .bg(t.bg_secondary)
                .type_xs()
                .text_color(t.fg_tertiary)
                .child("Loading earlier messages")
                .into_any_element(),
        });
        // The whole history pages back on scroll, so the pill floats over
        // it. The focus view's button is what pages it: it takes its own
        // row above the list, so it never covers a message.
        let row = |pill| div().w_full().flex().justify_center().child(pill);
        let (older_row, older) = if focus_view {
            (pill.map(|pill| row(pill).pt(px(space::INLINE))), None)
        } else {
            (
                None,
                pill.map(|pill| {
                    row(pill)
                        .absolute()
                        .top(px(space::INLINE))
                        .left_0()
                        .right_0()
                }),
            )
        };
        let transcript = div()
            .track_focus(&self.transcript_focus)
            .key_context(TRANSCRIPT_CONTEXT)
            .on_action(cx.listener(Self::copy_selection))
            .on_action(cx.listener(Self::select_all))
            .on_action(cx.listener(Self::clear_selection))
            .on_action(cx.listener(Self::paste_to_composer))
            .flex_1()
            .min_h_0()
            .w_full()
            // A message row keeps 6px above itself; 2px more puts the first
            // bubble (and the pinned copy) 8px under the header block's
            // hairline, the room the block keeps above it.
            .mt(px(space::INLINE - PINNED_PAD))
            .relative()
            // The pinned copy, pushed up, must not draw over what is above.
            .overflow_hidden()
            .child(body)
            .child(overlays)
            .children(older)
            .into_any_element();
        match older_row {
            Some(older_row) => div()
                .flex_1()
                .min_h_0()
                .w_full()
                .flex()
                .flex_col()
                .child(older_row)
                .child(transcript)
                .into_any_element(),
            None => transcript,
        }
    }
}

/// What the row of older history shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OlderRow {
    /// A page is on its way.
    Loading,
    /// The last page failed: a button asks again.
    Retry,
    /// The focus view holds as much history as the app keeps.
    AtCap,
    /// The focus view's button for one more page.
    Load,
}

/// What the row of older history depends on.
#[derive(Debug, Clone, Copy)]
struct OlderState {
    focus_view: bool,
    has_older: bool,
    older_fits: bool,
    /// The transcript is live: only then is a page asked for at all.
    ready: bool,
    loading_older: bool,
    failed: bool,
}

/// The row of older history, if one shows. The whole history pages back on
/// scroll, so it shows only a load in flight or a failure. The focus view
/// never pages back by itself (few rows of a long history would load all of
/// it): it offers a button, and at the window cap the cap text. A page that
/// does not fit is never asked for, so the cap text wins over an old failure:
/// a Retry there would do nothing. Nor is one asked for while the transcript
/// is not live (loading, or stale after a lost connection until it reopens):
/// no button shows then.
fn older_row(s: OlderState) -> Option<OlderRow> {
    if s.loading_older {
        return Some(OlderRow::Loading);
    }
    let offer = s.focus_view && s.has_older && s.ready;
    if offer && !s.older_fits {
        return Some(OlderRow::AtCap);
    }
    if s.failed && s.ready {
        return Some(OlderRow::Retry);
    }
    offer.then_some(OlderRow::Load)
}

/// The composer's input handler, installed while the transcript has the keyboard:
/// text the platform delivers without a plain key down (an IME's committed or
/// marked text, a dictation) lands in the composer and moves the keyboard there,
/// so its caret, key context and shortcuts follow the text.
struct ComposerProxy {
    input: ElementInputHandler<TextInput>,
    focus: FocusHandle,
}

impl ComposerProxy {
    /// The proxy for the composer's `input`; `None` while it is disabled (it takes
    /// no text, and the keyboard stays where it is).
    fn for_input(input: &Entity<TextInput>, cx: &App) -> Option<Self> {
        let composer = input.read(cx);
        (!composer.is_disabled()).then(|| Self {
            input: ElementInputHandler::new(
                composer.painted_bounds().unwrap_or_default(),
                input.clone(),
            ),
            focus: gpui::Focusable::focus_handle(composer, cx),
        })
    }
}

impl gpui::InputHandler for ComposerProxy {
    fn selected_text_range(
        &mut self,
        ignore_disabled_input: bool,
        window: &mut Window,
        cx: &mut App,
    ) -> Option<gpui::UTF16Selection> {
        self.input
            .selected_text_range(ignore_disabled_input, window, cx)
    }

    fn marked_text_range(&mut self, window: &mut Window, cx: &mut App) -> Option<Range<usize>> {
        self.input.marked_text_range(window, cx)
    }

    fn text_for_range(
        &mut self,
        range_utf16: Range<usize>,
        adjusted_range: &mut Option<Range<usize>>,
        window: &mut Window,
        cx: &mut App,
    ) -> Option<String> {
        self.input
            .text_for_range(range_utf16, adjusted_range, window, cx)
    }

    fn replace_text_in_range(
        &mut self,
        replacement_range: Option<Range<usize>>,
        text: &str,
        window: &mut Window,
        cx: &mut App,
    ) {
        self.input
            .replace_text_in_range(replacement_range, text, window, cx);
        window.focus(&self.focus, cx);
    }

    fn replace_and_mark_text_in_range(
        &mut self,
        range_utf16: Option<Range<usize>>,
        new_text: &str,
        new_selected_range: Option<Range<usize>>,
        window: &mut Window,
        cx: &mut App,
    ) {
        self.input.replace_and_mark_text_in_range(
            range_utf16,
            new_text,
            new_selected_range,
            window,
            cx,
        );
        window.focus(&self.focus, cx);
    }

    fn unmark_text(&mut self, window: &mut Window, cx: &mut App) {
        self.input.unmark_text(window, cx);
    }

    fn paste(&mut self, item: ClipboardItem, window: &mut Window, cx: &mut App) {
        self.input.paste(item, window, cx);
        window.focus(&self.focus, cx);
    }

    fn bounds_for_range(
        &mut self,
        range_utf16: Range<usize>,
        window: &mut Window,
        cx: &mut App,
    ) -> Option<Bounds<Pixels>> {
        self.input.bounds_for_range(range_utf16, window, cx)
    }

    fn selection_bounds_for_range(
        &mut self,
        range_utf16: Range<usize>,
        window: &mut Window,
        cx: &mut App,
    ) -> Vec<Bounds<Pixels>> {
        self.input
            .selection_bounds_for_range(range_utf16, window, cx)
    }

    fn character_index_for_point(
        &mut self,
        point: Point<Pixels>,
        window: &mut Window,
        cx: &mut App,
    ) -> Option<usize> {
        self.input.character_index_for_point(point, window, cx)
    }

    fn set_selected_text_range(
        &mut self,
        range_utf16: Range<usize>,
        window: &mut Window,
        cx: &mut App,
    ) {
        self.input.set_selected_text_range(range_utf16, window, cx);
    }

    fn element_bounds(&mut self, window: &mut Window, cx: &mut App) -> Option<Bounds<Pixels>> {
        self.input.element_bounds(window, cx)
    }

    fn text_length_utf16(&mut self, window: &mut Window, cx: &mut App) -> Option<usize> {
        self.input.text_length_utf16(window, cx)
    }
}

/// What a row's env borrows from the view, apart from the caches: `row()` renders
/// with the view's caches, copying with its own.
#[derive(Clone, Copy)]
struct Rows<'a> {
    state: &'a Entity<AppState>,
    list: &'a ListState,
    toggled: &'a HashSet<ItemId>,
    expanded: &'a HashSet<ItemId>,
    hits: &'a Hits,
    hairline: Pixels,
    toggle: &'a dyn Fn(ItemId, usize, bool) -> Handler,
    expand: &'a dyn Fn(ItemId, usize) -> Handler,
    section: &'a dyn Fn(ItemId) -> Handler,
}

impl Rows<'_> {
    /// Calls `f` with the env rows render in; `None` without an open session.
    fn env<R>(
        self,
        caches: &mut Caches,
        selection: Option<&Ends>,
        collect: Option<&RefCell<Vec<Collected>>>,
        cx: &App,
        f: impl FnOnce(&mut RowEnv<'_>) -> R,
    ) -> Option<R> {
        let app = self.state.read(cx);
        let slot = app.session.as_ref()?;
        let root = app.model.session(slot.id()).map(|row| row.cwd.as_path());
        let mut env = RowEnv {
            theme: *cx.global::<Theme>(),
            hairline: self.hairline,
            slot,
            list: self.list,
            root,
            harnesses: (&app.harnesses, app.harnesses_rev),
            fleet: &app.model,
            toggled: self.toggled,
            expanded: self.expanded,
            caches,
            toggle: self.toggle,
            expand: self.expand,
            section: self.section,
            hits: self.hits,
            selection,
            collect,
        };
        Some(f(&mut env))
    }
}

/// A click handler that does nothing (rows rendered only to copy their text).
fn no_click() -> Handler {
    Box::new(|_, _, _| {})
}

/// The first display row whose model index is at least `ix` (the row count when
/// there is none). Display rows ascend in model order: a binary search.
fn first_row_from(slot: &SessionSlot, ix: usize) -> usize {
    let (mut lo, mut hi) = (0, slot.len());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if slot.model_index(mid).is_some_and(|m| m < ix) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Where a drag or Shift-click puts `selection`'s head for `hit`: the nearer glyph
/// edge when it grows by characters, the glyph under the pointer when it grows by
/// words or lines (the word or line around that glyph, not past the snapped edge).
fn head_at(selection: &Selection, hit: &crate::ui::Hit) -> Spot {
    match selection.unit() {
        selection::Unit::Char => hit.spot,
        selection::Unit::Word | selection::Unit::Line => Spot {
            offset: hit.glyph,
            ..hit.spot
        },
    }
}

/// Whether the pointer went far enough from `origin` for a press to be a drag.
fn moved(origin: Point<Pixels>, at: Point<Pixels>) -> bool {
    let d = at - origin;
    f32::from(d.x).hypot(f32::from(d.y)) >= DRAG_THRESHOLD
}

/// The auto-scroll step for a selecting drag at `y`: within `AUTOSCROLL_EDGE` of the
/// transcript's `top` or `bottom`, or beyond it, faster the further out (negative is up).
fn edge_step(y: Pixels, top: Pixels, bottom: Pixels) -> Option<Pixels> {
    let speed = |over: Pixels| (px(2.) + over * 0.25).min(px(40.));
    let up = top + px(AUTOSCROLL_EDGE) - y;
    let down = y - (bottom - px(AUTOSCROLL_EDGE));
    if up > px(0.) {
        Some(-speed(up))
    } else if down > px(0.) {
        Some(speed(down))
    } else {
        None
    }
}

/// What to pin given the list's scroll position: a binary search over `heads`
/// and one lookup of the next head's bounds.
fn pin_of(list: &ListState, heads: &[usize], height: f32) -> Option<Pinned> {
    if list.max_offset_for_scrollbar().y <= px(0.) {
        return None;
    }
    let top = list.logical_scroll_top();
    let (_, next) = sticky::section(heads, top.item_ix)?;
    let viewport = list.viewport_bounds().top();
    let next_top = next
        .and_then(|n| list.bounds_for_item(n))
        .map(|b| f32::from(b.top() - viewport));
    sticky::pinned(
        heads,
        top.item_ix,
        f32::from(top.offset_in_item),
        next_top,
        height,
    )
}

/// Whether this wheel event can change the list's clamped pixel offset.
/// Row handlers call this after inner tables have had their scroll event.
pub(super) fn scroll_would_move(list: &ListState, event: &ScrollEvent) -> bool {
    let delta = event.delta.pixel_delta(px(USER_LINE)).y;
    let offset = -list.scroll_px_offset_for_scrollbar().y;
    let max = list.max_offset_for_scrollbar().y;
    (delta > px(0.) && offset > px(0.)) || (delta < px(0.) && offset < max)
}

/// Only a real distance from the end warrants a jump button.
fn at_bottom(list: &ListState) -> bool {
    list.max_offset_for_scrollbar().y + list.scroll_px_offset_for_scrollbar().y
        <= px(BOTTOM_EPSILON)
}

/// Quiet placeholders in the transcript's final layout.
fn skeleton(t: &Theme) -> AnyElement {
    let bar = |width: f32, height: f32| {
        div()
            .h(px(height))
            .w(px(width))
            .max_w_full()
            .rounded(px(4.))
            .bg(t.bg_subtle)
    };
    let row = |lines: &[f32]| {
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::INLINE))
            .children(lines.iter().map(|w| bar(*w, 14.)))
    };
    div()
        .size_full()
        .flex()
        .justify_center()
        .px(px(space::GROUP))
        .child(
            div()
                .w_full()
                .max_w(px(COLUMN))
                .pt(px(space::SECTION))
                .flex()
                .flex_col()
                .gap(px(space::SECTION))
                .child(row(&[320., 220.]))
                .child(row(&[640., 560., 380.]))
                .child(bar(260., 20.))
                .child(row(&[600., 480.])),
        )
        .into_any_element()
}

impl SessionView {
    fn snapshot(&self, cx: &Context<'_, Self>) -> Option<Snap> {
        let s = self.state.read(cx);
        let slot = s.session.as_ref()?;
        let row = s.model.session(slot.id())?;
        let awaiting = slot.awaiting_tool().and_then(|item| match &item.body {
            ItemBody::ToolCall(call) => Some((call.name.to_string(), call.title.clone())),
            _ => None,
        });
        Some(Snap {
            id: slot.id(),
            title: SharedString::from(row.title.to_string()),
            glyph: GlyphState::for_session(&s.model, row),
            state_text: if s.stopping.contains(&slot.id()) {
                "Stopping".into()
            } else {
                s.model.state_text(row)
            },
            state: row.state.clone(),
            rows: slot.len(),
            phase: slot.phase().clone(),
            approvals: slot.approvals().to_vec(),
            answering: slot.answering(),
            notices: slot.notices().iter().cloned().collect(),
            plan: slot
                .plan()
                .map(|p| SharedString::from(format!("Plan: {}", p.name))),
            awaiting,
        })
    }
}

impl Render for SessionView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        self.sync(cx);
        self.maybe_load_older(cx);

        let Some(snap) = self.snapshot(cx) else {
            return div()
                .size_full()
                .child(
                    EmptyState::new(IconName::Bot, "Session not available")
                        .description("It was removed or is not loaded yet."),
                )
                .into_any_element();
        };
        self.ensure_rename(snap.id, &snap.title, window, cx);

        let header = self.header(&snap, window, cx);
        let details = self.show_details.then(|| {
            let facts = session_facts(&self.state.read(cx).model, snap.id, cx);
            let auth = self.authentication(snap.id, cx);
            Self::column(
                div()
                    .id("session-details")
                    .w_full()
                    .max_h(px(280.))
                    .overflow_y_scroll()
                    .flex()
                    .flex_col()
                    .gap(px(space::SECTION))
                    .pb(px(space::ITEM))
                    .child(auth)
                    .children(facts),
            )
        });
        let banners = self.banners(&snap, cx);
        let approval = self.approval(&snap, window, cx);
        let question = pending_question(&snap.approvals)
            .is_some()
            .then(|| Self::column(self.question.clone()));
        let notices = Self::live_notices(&snap, cx);
        let scheduled: Vec<AnyElement> = super::scheduled::chips(&self.state, snap.id, cx)
            .into_iter()
            .map(Self::column)
            .collect();
        let banners =
            (!banners.is_empty() || !scheduled.is_empty() || !notices.is_empty()).then(|| {
                div()
                    .id(("session-banners", hash_of(&snap.id)))
                    .w_full()
                    .max_h(px(BANNER_MAX_HEIGHT))
                    .overflow_y_scroll()
                    .flex()
                    .flex_col()
                    .gap(px(space::INLINE))
                    .children(scheduled)
                    .children(banners)
                    .children(notices)
            });
        let subagents = self.subagents(snap.id, cx);
        let background = self.background(snap.id, cx);
        let transcript = self.transcript(&snap.phase, snap.rows, window, cx);
        let composer = Self::column(
            div()
                .w_full()
                .pb(px(space::GROUP))
                .child(self.composer.clone()),
        );
        let mut tail = div().flex_none().flex().flex_col().gap(px(space::INLINE));
        if approval.is_some() {
            tail = tail.flex_1().overflow_hidden();
        }

        div()
            .size_full()
            .flex()
            .flex_col()
            .bg(t.bg_base)
            // The header block: the title row and everything that stays put
            // above the conversation (details and the Subagents box),
            // closed off from the scrolling history by one hairline.
            .child(
                div()
                    .w_full()
                    .flex_none()
                    .flex()
                    .flex_col()
                    .pb(px(space::INLINE))
                    .hairline_b(hairline(window))
                    .border_color(t.line_base)
                    .child(header)
                    .children(details)
                    .children(subagents),
            )
            .child(transcript)
            .child(
                div()
                    .w_full()
                    .flex_shrink(f32::from(approval.is_some()))
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .gap(px(space::INLINE))
                    .pt(px(space::INLINE))
                    .children(banners)
                    .children(approval)
                    .child(tail.children(background).children(question).child(composer)),
            )
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::TurnId;
    use fleet_core::question::{QuestionDelivery, QuestionInput};
    use gpui::{InputEvent as _, Modifiers, TestAppContext};

    use crate::model::{HarnessCatalog, SessionRow};
    use crate::transcript::sample;

    use super::*;

    fn message_window(
        cx: &mut TestAppContext,
        items: Vec<fleet_core::event::Item>,
    ) -> gpui::WindowHandle<SessionView> {
        let row = SessionRow::from(sample::session(SessionId::new()));
        session_window(cx, items, row, HarnessCatalog::default())
    }

    fn session_window(
        cx: &mut gpui::TestAppContext,
        items: Vec<fleet_core::event::Item>,
        row: SessionRow,
        catalog: HarnessCatalog,
    ) -> gpui::WindowHandle<SessionView> {
        use crate::bridge::{MAILBOX_CAPACITY, Mailbox};
        use crate::model::ExpandDefaults;
        use crate::perf::Perf;
        use crate::theme::ThemeMode;
        let id = row.id;
        let state = cx.update(|cx| {
            cx.set_global(Theme::resolve(
                ThemeMode::Dark,
                gpui::WindowAppearance::Dark,
            ));
            cx.set_global(Perf::new());
            cx.set_global(clock::Clock::new(cx));
            cx.new(|cx| {
                let mut state = AppState::new(
                    cx,
                    Mailbox::new(MAILBOX_CAPACITY),
                    ExpandDefaults::default(),
                    true,
                );
                state.harnesses = catalog;
                state.model.upsert_session(row);
                let model = sample::model_for(id, items, None);
                state.session = Some(SessionSlot::with_model(model));
                state
            })
        });
        let window = cx.open_window(size(px(1000.), px(860.)), |_, cx| {
            SessionView::new(state, cx)
        });
        for _ in 0..3 {
            draw_messages(window, cx);
        }
        window
    }

    fn draw_messages(window: gpui::WindowHandle<SessionView>, cx: &mut gpui::TestAppContext) {
        cx.run_until_parked();
        cx.update_window(window.into(), |_, window, cx| window.draw(cx).clear(cx))
            .expect("offscreen window");
    }

    #[cfg(debug_assertions)]
    #[gpui::test]
    fn hides_mode_control_for_single_mode_acp(cx: &mut TestAppContext) {
        use std::mem;

        use fleet_core::model::HarnessKind::{Acp, Claude};
        use fleet_core::model::HarnessRef;
        use fleet_core::model::PermissionMode::{Ask, FullAccess};
        use fleet_protocol::{HarnessAgentInfo, HarnessInfo};
        use gpui::VisualTestContext;

        for (kind, modes, visible) in [
            (Acp, vec![Ask, FullAccess], true),
            (Acp, vec![], true),
            (Claude, vec![FullAccess], true),
            (Acp, vec![FullAccess], false),
        ] {
            let mut row = sample::session(SessionId::new());
            row.harness = HarnessRef::new(kind);
            row.permission_mode = FullAccess;
            let mut info = HarnessInfo {
                kind,
                agents: Vec::new(),
                default_agent: None,
                capabilities: fleet_core::Capabilities {
                    permission_modes: modes,
                    ..Default::default()
                },
                models: Vec::new(),
                effort_levels: Vec::new(),
            };
            if kind == Acp {
                row.harness.agent = Some("admiral".into());
                let capabilities = mem::take(&mut info.capabilities);
                info.agents.push(HarnessAgentInfo {
                    id: "admiral".into(),
                    display_name: "Admiral".into(),
                    capabilities,
                    select_options: Vec::new(),
                    unavailable_reason: None,
                    antigravity_preset: None,
                    models: Vec::new(),
                    effort_levels: Vec::new(),
                    routed_catalogs: None,
                });
            }
            let catalog = HarnessCatalog::from_list(vec![info], true);
            let catalog = catalog.with_mode_switching(true);
            let row = row.into();
            let win = session_window(cx, vec![], row, catalog).into();
            let mut visual = VisualTestContext::from_window(win, cx);
            assert!(visual.debug_bounds("session-harness").is_some());
            assert_eq!(
                visual.debug_bounds("session-mode").is_some(),
                visible,
                "Permission mode control visibility for {kind:?}"
            );
        }
    }

    fn message_window_with_keys(
        cx: &mut gpui::TestAppContext,
        items: Vec<fleet_core::event::Item>,
    ) -> gpui::WindowHandle<SessionView> {
        cx.update(crate::actions::bind_keys);
        message_window(cx, items)
    }

    fn dispatch_mouse_down(
        window: gpui::WindowHandle<SessionView>,
        cx: &mut gpui::TestAppContext,
        position: Point<Pixels>,
    ) {
        cx.update_window(window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseDownEvent {
                    button: MouseButton::Left,
                    position,
                    modifiers: Modifiers::default(),
                    click_count: 1,
                    first_mouse: false,
                }
                .to_platform_input(),
                cx,
            );
        })
        .expect("offscreen window");
    }

    fn dispatch_mouse_move(
        window: gpui::WindowHandle<SessionView>,
        cx: &mut gpui::TestAppContext,
        position: Point<Pixels>,
    ) {
        cx.update_window(window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseMoveEvent {
                    position,
                    pressed_button: Some(MouseButton::Left),
                    modifiers: Modifiers::default(),
                }
                .to_platform_input(),
                cx,
            );
        })
        .expect("offscreen window");
    }

    fn dispatch_mouse_up(
        window: gpui::WindowHandle<SessionView>,
        cx: &mut gpui::TestAppContext,
        position: Point<Pixels>,
    ) {
        cx.update_window(window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseUpEvent {
                    button: MouseButton::Left,
                    position,
                    modifiers: Modifiers::default(),
                    click_count: 1,
                }
                .to_platform_input(),
                cx,
            );
        })
        .expect("offscreen window");
    }

    #[test]
    fn edge_step_scrolls_only_near_or_past_an_edge_and_faster_further_out() {
        let (top, bottom) = (px(100.), px(500.));
        assert_eq!(edge_step(px(300.), top, bottom), None);
        assert!(edge_step(px(110.), top, bottom).is_some_and(|s| s < px(0.)));
        assert!(edge_step(px(490.), top, bottom).is_some_and(|s| s > px(0.)));
        let near = edge_step(px(495.), top, bottom).unwrap();
        let far = edge_step(px(560.), top, bottom).unwrap();
        assert!(far > near);
        assert_eq!(edge_step(px(5000.), top, bottom), Some(px(40.)));
    }

    #[gpui::test]
    fn dragging_selects_text_across_message_rows(cx: &mut gpui::TestAppContext) {
        use crate::transcript::sample;

        let window = message_window(
            cx,
            vec![
                sample::user("hello world"),
                sample::assistant("goodbye moon"),
            ],
        );
        let (first, second) = window
            .read_with(cx, |v, _| {
                (
                    v.list.bounds_for_item(0).unwrap(),
                    v.list.bounds_for_item(1).unwrap(),
                )
            })
            .unwrap();
        let start = point(first.left() + px(2.), first.top() + px(2.));
        let end = point(second.right() - px(2.), second.bottom() - px(2.));

        dispatch_mouse_down(window, cx, start);
        draw_messages(window, cx);
        dispatch_mouse_move(window, cx, end);
        draw_messages(window, cx);
        dispatch_mouse_up(window, cx, end);
        draw_messages(window, cx);

        let selected = window
            .read_with(cx, SessionView::selected_text)
            .unwrap()
            .expect("dragging across text selects it");
        assert!(selected.contains("hello world"), "{selected:?}");
        assert!(selected.contains("goodbye moon"), "{selected:?}");
        assert!(
            window
                .read_with(cx, |v, _| v.transcript_hits().dragged())
                .unwrap()
        );
    }

    #[gpui::test]
    fn dragging_from_a_tool_step_does_not_toggle_until_clicked(cx: &mut gpui::TestAppContext) {
        use crate::transcript::sample;

        let tool = sample::tool(
            fleet_core::event::ToolKind::Execute,
            "Bash",
            "echo hello",
            fleet_core::event::ToolStatus::Completed,
            Some("hello\n"),
        );
        let tool_id = tool.id;
        let window = message_window(cx, vec![tool, sample::assistant("after the tool")]);
        let (tool_row, next_row, before) = window
            .read_with(cx, |v, _| {
                (
                    v.list.bounds_for_item(0).unwrap(),
                    v.list.bounds_for_item(1).unwrap(),
                    v.toggled.clone(),
                )
            })
            .unwrap();
        let header = tool_row.center();
        let end = next_row.center();

        dispatch_mouse_down(window, cx, header);
        draw_messages(window, cx);
        dispatch_mouse_move(window, cx, end);
        draw_messages(window, cx);
        dispatch_mouse_up(window, cx, end);
        draw_messages(window, cx);
        assert_eq!(
            window.read_with(cx, |v, _| v.toggled.clone()).unwrap(),
            before,
            "a drag starting on the tool header must not invoke its click handler"
        );

        // The StepRow header fills this row's width; this stationary click at its
        // center proves the row's real on_click handler toggles the tool.
        dispatch_mouse_down(window, cx, header);
        draw_messages(window, cx);
        dispatch_mouse_up(window, cx, header);
        draw_messages(window, cx);
        assert!(
            window
                .read_with(cx, |v, _| v.toggled.contains(&tool_id))
                .unwrap()
        );
    }

    #[gpui::test]
    fn escape_clears_transcript_selection(cx: &mut gpui::TestAppContext) {
        use crate::transcript::sample;

        let window = message_window_with_keys(
            cx,
            vec![
                sample::user("hello world"),
                sample::assistant("goodbye moon"),
            ],
        );
        let (first, second) = window
            .read_with(cx, |v, _| {
                (
                    v.list.bounds_for_item(0).unwrap(),
                    v.list.bounds_for_item(1).unwrap(),
                )
            })
            .unwrap();
        let start = point(first.left() + px(2.), first.top() + px(2.));
        let end = point(second.right() - px(2.), second.bottom() - px(2.));
        dispatch_mouse_down(window, cx, start);
        draw_messages(window, cx);
        dispatch_mouse_move(window, cx, end);
        draw_messages(window, cx);
        dispatch_mouse_up(window, cx, end);
        draw_messages(window, cx);
        assert!(
            window
                .read_with(cx, |v, cx| v.selected_text(cx).is_some())
                .unwrap()
        );

        cx.simulate_keystrokes(window.into(), "escape");
        draw_messages(window, cx);
        assert!(
            window
                .read_with(cx, |v, cx| v.selected_text(cx).is_none())
                .unwrap()
        );
        assert!(
            window
                .read_with(cx, |v, _| v.selection_ends().is_none())
                .unwrap()
        );
    }

    #[gpui::test]
    fn select_all_covers_the_transcript_after_it_takes_focus(cx: &mut gpui::TestAppContext) {
        use crate::transcript::sample;

        let window = message_window_with_keys(
            cx,
            vec![
                sample::user("first message"),
                sample::assistant("middle message"),
                sample::user("last message"),
            ],
        );
        let first = window
            .read_with(cx, |v, _| v.list.bounds_for_item(0).unwrap())
            .unwrap();
        dispatch_mouse_down(window, cx, first.center());
        draw_messages(window, cx);
        dispatch_mouse_up(window, cx, first.center());
        draw_messages(window, cx);
        assert!(
            window
                .update(cx, |v, window, _| v.transcript_focused(window))
                .unwrap()
        );

        #[cfg(target_os = "macos")]
        cx.simulate_keystrokes(window.into(), "cmd-a");
        #[cfg(not(target_os = "macos"))]
        cx.simulate_keystrokes(window.into(), "ctrl-a");
        draw_messages(window, cx);

        let selected = window
            .read_with(cx, SessionView::selected_text)
            .unwrap()
            .expect("select all selects the loaded transcript");
        assert!(selected.starts_with("first message"), "{selected:?}");
        assert!(selected.contains("first message"), "{selected:?}");
        assert!(selected.contains("middle message"), "{selected:?}");
        assert!(selected.contains("last message"), "{selected:?}");
        assert!(selected.ends_with("last message"), "{selected:?}");
    }

    #[gpui::test]
    fn typing_with_transcript_focus_enters_composer_once_and_moves_focus(
        cx: &mut gpui::TestAppContext,
    ) {
        use crate::transcript::sample;

        let window = message_window_with_keys(
            cx,
            vec![
                sample::user("hello world"),
                sample::assistant("goodbye moon"),
            ],
        );
        let first = window
            .read_with(cx, |v, _| v.list.bounds_for_item(0).unwrap())
            .unwrap();
        dispatch_mouse_down(window, cx, first.center());
        draw_messages(window, cx);
        dispatch_mouse_up(window, cx, first.center());
        draw_messages(window, cx);
        assert!(
            window
                .update(cx, |v, window, _| v.transcript_focused(window))
                .unwrap()
        );

        cx.simulate_input(window.into(), "x");
        draw_messages(window, cx);

        let draft = window
            .read_with(cx, |v, cx| v.composer_input(cx).read(cx).text().to_owned())
            .unwrap();
        assert_eq!(draft, "x");
        let (transcript_focused, composer_focused) = window
            .update(cx, |v, window, cx| {
                let input = v.composer_input(cx);
                (
                    v.transcript_focused(window),
                    gpui::Focusable::focus_handle(input.read(cx), cx).is_focused(window),
                )
            })
            .unwrap();
        assert!(!transcript_focused);
        assert!(composer_focused);
    }

    #[gpui::test]
    fn ime_text_with_transcript_focus_moves_the_keyboard_to_the_composer(
        cx: &mut gpui::TestAppContext,
    ) {
        use gpui::InputHandler as _;

        use crate::transcript::sample;

        let window = message_window_with_keys(cx, vec![sample::user("hello world")]);
        let first = window
            .read_with(cx, |v, _| v.list.bounds_for_item(0).unwrap())
            .unwrap();
        dispatch_mouse_down(window, cx, first.center());
        dispatch_mouse_up(window, cx, first.center());
        draw_messages(window, cx);
        // An IME composes with marked text and no plain key down: the proxy the
        // transcript installs is what receives it.
        let (draft, transcript_focused, composer_focused) = window
            .update(cx, |v, window, cx| {
                assert!(v.transcript_focused(window));
                let input = v.composer_input(cx);
                let focus = gpui::Focusable::focus_handle(input.read(cx), cx);
                // The proxy the transcript installs in paint (plain typing, which
                // has no other path to the composer, proves it is installed).
                let mut proxy = ComposerProxy::for_input(&input, cx).unwrap();
                proxy.replace_and_mark_text_in_range(None, "に", None, window, cx);
                (
                    input.read(cx).text().to_owned(),
                    v.transcript_focused(window),
                    focus.is_focused(window),
                )
            })
            .unwrap();
        assert_eq!(draft, "に");
        assert!(!transcript_focused);
        assert!(composer_focused);
    }

    #[gpui::test]
    fn clicking_outside_transcript_clears_selection(cx: &mut gpui::TestAppContext) {
        use crate::transcript::sample;

        let window = message_window(
            cx,
            vec![
                sample::user("hello world"),
                sample::assistant("goodbye moon"),
            ],
        );
        let (first, second, viewport) = window
            .read_with(cx, |v, _| {
                (
                    v.list.bounds_for_item(0).unwrap(),
                    v.list.bounds_for_item(1).unwrap(),
                    v.list.viewport_bounds(),
                )
            })
            .unwrap();
        let start = point(first.left() + px(2.), first.top() + px(2.));
        let end = point(second.right() - px(2.), second.bottom() - px(2.));
        dispatch_mouse_down(window, cx, start);
        draw_messages(window, cx);
        dispatch_mouse_move(window, cx, end);
        draw_messages(window, cx);
        dispatch_mouse_up(window, cx, end);
        draw_messages(window, cx);
        assert!(
            window
                .read_with(cx, |v, cx| v.selected_text(cx).is_some())
                .unwrap()
        );

        let outside = point(viewport.center().x, viewport.bottom() + px(12.));
        assert!(
            outside.y < px(860.),
            "click point must be inside the window"
        );
        dispatch_mouse_down(window, cx, outside);
        draw_messages(window, cx);
        dispatch_mouse_up(window, cx, outside);
        draw_messages(window, cx);

        assert!(
            window
                .read_with(cx, |v, cx| v.selected_text(cx).is_none())
                .unwrap()
        );
        assert!(
            window
                .read_with(cx, |v, _| v.selection_ends().is_none())
                .unwrap()
        );
    }

    #[gpui::test]
    fn user_message_expands_collapses_and_keeps_a_surviving_scroll_anchor(
        cx: &mut gpui::TestAppContext,
    ) {
        use crate::transcript::sample;
        let user = sample::user(&"request line  \n".repeat(70));
        let id = user.id;
        let window = message_window(
            cx,
            vec![user, sample::assistant(&"response\n\n".repeat(80))],
        );
        window
            .update(cx, |v, _, cx| {
                v.list.scroll_to(ListOffset::default());
                cx.notify();
            })
            .unwrap();
        draw_messages(window, cx);
        let height = window
            .read_with(cx, |v, _| v.list.bounds_for_item(0).unwrap().size.height)
            .unwrap();
        window.update(cx, |v, _, cx| v.expand(id, 0, cx)).unwrap();
        draw_messages(window, cx);
        let expanded = window
            .read_with(cx, |v, _| v.list.bounds_for_item(0).unwrap().size.height)
            .unwrap();
        assert!(expanded > height, "Show more must expand the row");
        window
            .update(cx, |v, _, cx| {
                v.list.scroll_to(ListOffset {
                    item_ix: 0,
                    offset_in_item: px(40.),
                });
                cx.notify();
            })
            .unwrap();
        draw_messages(window, cx);
        window.update(cx, |v, _, cx| v.expand(id, 0, cx)).unwrap();
        draw_messages(window, cx);
        assert_eq!(
            window
                .read_with(cx, |v, _| (
                    v.expanded.contains(&id),
                    v.list.logical_scroll_top()
                ))
                .unwrap(),
            (
                false,
                ListOffset {
                    item_ix: 0,
                    offset_in_item: px(40.)
                }
            )
        );
        window.update(cx, |v, _, cx| v.expand(id, 0, cx)).unwrap();
        draw_messages(window, cx);
        assert_eq!(
            window
                .read_with(cx, |v, _| v.list.bounds_for_item(0).unwrap().size.height)
                .unwrap(),
            expanded
        );
        window
            .update(cx, |v, _, cx| {
                v.list.scroll_to(ListOffset {
                    item_ix: 0,
                    offset_in_item: expanded - px(200.),
                });
                cx.notify();
            })
            .unwrap();
        draw_messages(window, cx);
        window.update(cx, |v, _, cx| v.expand(id, 0, cx)).unwrap();
        draw_messages(window, cx);
        assert_eq!(
            window
                .read_with(cx, |v, _| v.list.logical_scroll_top())
                .unwrap(),
            ListOffset::default(),
            "collapsing past the new end must reveal the head"
        );
    }

    #[gpui::test]
    fn show_less_after_a_pane_resize_keeps_a_surviving_anchor(cx: &mut gpui::TestAppContext) {
        use crate::transcript::sample;
        let user = sample::user(&"request line  \n".repeat(70));
        let id = user.id;
        let window = message_window(
            cx,
            vec![user, sample::assistant(&"response\n\n".repeat(80))],
        );
        window
            .update(cx, |v, _, cx| {
                v.list.scroll_to(ListOffset::default());
                cx.notify();
            })
            .unwrap();
        draw_messages(window, cx);
        window.update(cx, |v, _, cx| v.expand(id, 0, cx)).unwrap();
        draw_messages(window, cx);
        window
            .update(cx, |v, _, cx| {
                v.list.scroll_to(ListOffset {
                    item_ix: 0,
                    offset_in_item: px(40.),
                });
                cx.notify();
            })
            .unwrap();
        draw_messages(window, cx);
        let before = window
            .read_with(cx, |v, _| v.list.viewport_bounds().size.width)
            .unwrap();
        cx.simulate_window_resize(window.into(), size(px(900.), px(860.)));
        draw_messages(window, cx);
        assert_ne!(
            window
                .read_with(cx, |v, _| v.list.viewport_bounds().size.width)
                .unwrap(),
            before,
            "the resize must change the transcript width"
        );
        window.update(cx, |v, _, cx| v.expand(id, 0, cx)).unwrap();
        draw_messages(window, cx);
        assert_eq!(
            window
                .read_with(cx, |v, _| v.list.logical_scroll_top())
                .unwrap(),
            ListOffset {
                item_ix: 0,
                offset_in_item: px(40.)
            },
            "an offset inside the clamped message must survive Show less after a resize"
        );
    }

    #[gpui::test]
    fn expanding_a_fitting_message_pauses_tail_without_moving_its_head(
        cx: &mut gpui::TestAppContext,
    ) {
        let user = crate::transcript::sample::user(&"request line  \n".repeat(70));
        let id = user.id;
        let window = message_window(cx, vec![user]);
        let before = window
            .read_with(cx, |v, _| {
                assert!(v.list.is_following_tail());
                v.list.bounds_for_item(0).unwrap().top()
            })
            .unwrap();
        window.update(cx, |v, _, cx| v.expand(id, 0, cx)).unwrap();
        draw_messages(window, cx);
        assert_eq!(
            window
                .read_with(cx, |v, _| v.list.bounds_for_item(0).unwrap().top())
                .unwrap(),
            before
        );
        assert!(
            !window
                .read_with(cx, |v, _| v.list.is_following_tail())
                .unwrap()
        );
    }

    #[gpui::test]
    fn wheel_on_fitting_history_does_not_unfollow_show_jump_or_notify(
        cx: &mut gpui::TestAppContext,
    ) {
        use crate::transcript::sample;
        use gpui::{InputEvent as _, ScrollDelta};
        let window = message_window(cx, vec![sample::user("hello"), sample::assistant("done")]);
        let (view, bounds) = window
            .update(cx, |v, _, cx| (cx.entity(), v.list.viewport_bounds()))
            .unwrap();
        assert_eq!(
            window
                .read_with(cx, |v, _| v.list.max_offset_for_scrollbar().y)
                .unwrap(),
            px(0.),
            "short transcript must fit: {bounds:?}"
        );
        let notifies = Rc::new(Cell::new(0));
        let count = Rc::clone(&notifies);
        let _watch = cx.update(|cx| cx.observe(&view, move |_, _| count.set(count.get() + 1)));
        cx.update_window(window.into(), |_, window, cx| {
            for position in [
                bounds.center(),
                view.read(cx).list.bounds_for_item(0).unwrap().center(),
            ] {
                for dx in [0., 2.] {
                    window.dispatch_event(
                        ScrollEvent {
                            position,
                            delta: ScrollDelta::Pixels(point(px(dx), px(120.))),
                            ..Default::default()
                        }
                        .to_platform_input(),
                        cx,
                    );
                }
            }
        })
        .unwrap();
        cx.run_until_parked();
        assert_eq!(
            notifies.get(),
            0,
            "a wheel that moves nothing must not notify"
        );
        assert!(
            window
                .read_with(cx, |v, _| v.list.is_following_tail() && at_bottom(&v.list))
                .unwrap()
        );
        draw_messages(window, cx);
        assert!(window.read_with(cx, |v, _| v.sticky.pin.is_none()).unwrap());
    }

    fn plan() -> ApprovalRequest {
        ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: Some(ItemId::new()),
            subject: ApprovalSubject::Plan { plan: "# P".into() },
            options: fleet_core::plan::options(),
        }
    }

    fn tool() -> ApprovalRequest {
        crate::transcript::sample::approval_for("cargo build")
    }

    use sample::approval_with;
    use serde_json::json;
    #[test]
    fn approval_marks_wider_access_after_the_command() {
        let cwd = Path::new("/work");
        let request = approval_with(json!({"command":"make","dangerouslyDisableSandbox":true,
            "cwd":"/tmp","networkApprovalContext":{"host":"test"},"permissions":{"a":"/out"}}));
        let show = |req: &ApprovalRequest, open| approval_text(req, cwd, open, false);
        let text = show(&request, false);
        assert_eq!(text.main, "make");
        let words = ["folder: \"/tmp\"", "/out", "test", "Sandbox off\n"];
        assert!(words.into_iter().all(|word| text.warnings.contains(word)));
        let same = approval_text(&request, Path::new("/tmp"), false, false);
        assert!(!same.warnings.contains("/tmp") && same.fields.contains("/tmp"));
        let changes = vec![json!({"path":"src/main.rs"}); 5000];
        let input = json!({"changes":changes,"grantRoot":"/out"});
        let text = show(&approval_with(input), false);
        assert!(text.limited && text.warnings.contains("Write access: \"/out\""));
        assert!(text.targets.starts_with("title: ") && text.warnings.contains("1,153 files are"));
        assert!(text.options.len() == 2 && text.options[0].effect == DecisionEffect::AllowOnce);
        let notice = json!({"filesNotShown":123,"linesNotShown":456});
        let input = json!({"! Not shown":notice,"changes":changes});
        let text = approval_text(&approval_with(input), cwd, false, false);
        assert!(text.warnings.contains("123") && text.warnings.contains("456"));
        let long = "o".repeat(300);
        let text = show(&approval_with(json!({"cwd":long})), false);
        assert!(text.warnings.contains(&long) && text.hidden.is_none() && !text.more);
        let huge = "x".repeat(70_000);
        let mut req = approval_with(json!({"grantRoot":huge}));
        assert_eq!(show(&req, true).name, "Bash");
        req.options[1].effect = DecisionEffect::DenyAlways;
        assert_eq!(show(&req, false).options, req.options[2..]);
        req.options.pop();
        assert_eq!(show(&req, true).options, req.options[1..]);
        if let ApprovalSubject::Tool { name, .. } = &mut req.subject {
            *name = "界".repeat(201).into();
        }
        assert_eq!(show(&req, true).name, "界".repeat(200));
        req.subject = ApprovalSubject::Plan { plan: huge };
        let text = show(&req, false);
        assert!(text.hidden.is_some() && !text.more);
        req = approval_with(json!({"fileSystem":{"write":["/out"]},"network":true,
            "future":true,"none":null,"empty":{},"paths":[],"blank":""}));
        if let ApprovalSubject::Tool { name, .. } = &mut req.subject {
            *name = "request_permissions".into();
        }
        assert_eq!(show(&req, false).warnings.lines().count(), 1);
        let warnings = approval_text(&req, cwd, false, true).warnings;
        assert_eq!(warnings.lines().count(), 3);
        assert!(warnings.contains("/out") && warnings.contains("future: true"));
    }

    #[test]
    fn approval_keeps_unknown_fields_and_nested_values() {
        let show = |input| approval_text(&approval_with(input), Path::new(""), false, true);
        let text = show(json!({"path":"a","future":{"targets":[false,null,"",42]}}));
        assert_eq!(text.fields, r#"future: {"targets":[false,null,"",42]}"#);
        assert_eq!(text.targets, "path: a\ntitle: Run the build\n");
        let text = show(sample::changes(30));
        assert!((0..30).all(|index| text.targets.contains(&format!("src/file{index}.rs"))));
        assert!(text.targets.starts_with("30 files\n"));
        let bad = "é試e\u{301}\u{26a0}\u{fe0f}\n\t\r\u{202e}\u{2028}\u{2029}\u{200b}";
        let input = json!({"command":bad,"file_path":bad,"cwd":bad,(bad):[bad],
            "changes":[{"kind":bad,"path":bad,"movePath":bad}]});
        let text = approval_text(&approval_with(input), Path::new(""), true, false);
        let mut request = plan();
        request.subject = ApprovalSubject::Plan { plan: bad.into() };
        let plan = approval_text(&request, Path::new(""), true, false).plan;
        assert!(text.targets.contains(" -> "));
        let prose = "é試e\u{301}\u{26a0}\u{fe0f}\n\t\\r\\u{202e}\\u{2028}\\u{2029}\\u{200b}";
        let multi = prose.replace('\u{fe0f}', r"\u{fe0f}");
        assert!(text.main == multi && plan.as_deref() == Some(prose));
        let single = multi.replace('\n', r"\n").replace('\t', r"\t");
        for (part, count) in [(text.targets, 4), (text.fields, 5), (text.warnings, 1)] {
            assert_eq!(part.matches(&single).count(), count);
        }
    }

    #[test]
    fn approval_shows_or_names_every_field() {
        let long = "x\n".repeat(600);
        let show = |name: &str, input: &serde_json::Value, open| {
            let mut req = approval_with(input.clone());
            if let ApprovalSubject::Tool { name: tool, .. } = &mut req.subject {
                *tool = name.into();
            }
            req.options.truncate(1);
            let text = approval_text(&req, Path::new(""), open, true);
            assert!(!text.options.last().unwrap().effect.allows());
            let all = text.targets + &text.main + &text.warnings + &text.fields;
            let all = all + &text.hidden.unwrap_or_default();
            (text.options.len() == 2, all)
        };
        let kinds = json!({"Edit":{"file_path":"a","old_string":long,"new_string":"b"},
            "MultiEdit":{"file_path":"a","edits":[{"old_string":long,"replace_all":true}]},
            "Write":{"file_path":"a","content":long}, "Agent":{"model":"opus","prompt":long},
            "NotebookEdit":{"notebook_path":"a","new_source":long}, "Bash":{"command":"make"},
            "apply_patch":{"changes":[{"path":"a","kind":"add","diff":long}],"grantRoot":null,
                "reason":"why"},
            "request_permissions":{"permissions":{"network":null},"cwd":"/w","reason":"why"},
            "mcp__demo":{"messageFromAgent":"Read?","server":"demo","tool":"read",
                "arguments":{"path":"a"},"argumentsInRequest":{"path":"b"}},
            "other":{"text":"a"},
            "write_file":{"Content":long,"Path":"/out"}});
        let keys = "grant edits content old_string new_string new_source prompt diff Content";
        let mut odd = vec![json!(vec!["z"; 20_000])];
        odd.extend(["", " \n", &"x".repeat(70_000), &long].map(|raw| json!(raw)));
        for (name, input) in kinds.as_object().unwrap() {
            let (allow, all) = show(name, input, false);
            assert!(allow && all.contains(", 600 lines)") == input.to_string().contains("\\n"));
            assert!(!all.contains("access: reason"), "{name}");
            assert!(name != "write_file" || all.starts_with("Path: /out\ntitle: Run the build\n"));
            for place in ["", "/edits/0", "/changes/0", "/permissions"] {
                let part = input.pointer(place).and_then(serde_json::Value::as_object);
                let texts = part.into_iter().flatten().filter(|it| it.1.is_string());
                for (key, value) in texts.flat_map(|it| odd.iter().map(move |odd| (it.0, odd))) {
                    let mut input = input.clone();
                    input.pointer_mut(place).unwrap()[key] = value.clone();
                    let (allow, all) = show(name, &input, false);
                    let raw = value.as_str().unwrap_or_default();
                    let cut = key == "command" || all.contains("1 file is not shown.");
                    let seen = cut || all.contains(&raw.replace('\n', "\\n"));
                    let seen = seen && !raw.trim().is_empty() || all.contains(&**key);
                    assert!(seen || !allow, "{name}{place} {key}");
                    let (allow, all) = show(name, &input, true);
                    assert!(allow || all.contains("cannot be shown here"), "{key}");
                }
                for key in keys.split(' ') {
                    let mut input = input.clone();
                    if let Some(part) = input.pointer_mut(place) {
                        let value = json!({"a": if key == "grant" { &*long } else { "1" }});
                        let odd = !std::mem::replace(&mut part[key], value.clone()).is_null();
                        let (allow, all) = show(name, &input, false);
                        let seen = !odd && all.contains(&value.to_string());
                        assert!(all.contains(key) && (seen || !allow), "{name}{place} {key}");
                        let (allow, all) = show(name, &input, true);
                        assert!(allow && all.contains(&value.to_string()));
                    }
                }
            }
        }
        let plan = json!({"plan":"x".repeat(70_000),"reason":"why"});
        let files = json!({"changes":vec![json!({"path":"a"}); 20_000],"reason":"why"});
        for (name, input) in [(CLAUDE_EXIT_PLAN, plan), ("apply_patch", files)] {
            for (allow, all) in [false, true].map(|open| show(name, &input, open)) {
                assert!(allow && all.starts_with("title: ") && all.contains("reason: \"why\""));
            }
        }
        assert!(show("other", &json!(" \n"), false).1.contains(r#"" \n""#));
        assert!(!show("other", &json!({"content":long}), false).0);
        let (allow, all) = show("other", &json!({"content":long}), true);
        assert!(allow && all.contains("Not shown before: content, 1,200 characters: x\\n"));
        let (_, all) = show("write_file", &json!({"Content":long}), false);
        assert!(all.starts_with("title: Run the build\n(Content, 600 lines)"));
        let (_, all) = show("other", &json!({"grantRoot":"/out","text":long}), false);
        assert!(all.contains("Not shown: text\nWrite access: "));
        // The name of a tool alone hides no title: only a patch from Codex does.
        let (_, all) = show("apply_patch", &json!({"text":"a"}), false);
        assert!(all.starts_with("title: Run the build\n"), "{all}");
    }

    #[test]
    fn approval_counts_and_restores_long_text() {
        let cwd = Path::new("/work");
        let show = |cmd: &str, open| approval_text(&sample::approval_for(cmd), cwd, open, false);
        let command = "界".repeat(10_000);
        let closed = show(&command, false);
        assert_eq!(closed.options[0].effect, DecisionEffect::AllowOnce);
        assert_eq!(closed.hidden.unwrap(), "Not shown: 9,616 characters");
        assert_eq!(show("a\nb\nc\nd\ne", false).main, "a\nb\nc\nd");
        let open = show(&command, true);
        assert!(open.main == command && open.hidden.is_none());
        let text = show(&"界".repeat(350_000), true);
        assert_eq!(text.options, tool().options[2..]);
        assert!(show(&"界".repeat(350_000), false).more);
        assert!(text.main.len() + text.fields.len() + text.warnings.len() <= 65_536);
        let note = "Not shown: 328,209 characters. The complete text cannot be shown here.";
        assert_eq!(text.hidden.as_deref(), Some(note));
        let files = approval_with(json!({"changes":[{"path":"界"}]}));
        let short = approval_text(&files, cwd, false, false);
        assert_eq!(short.fields, "");
        assert_eq!(short.hidden.unwrap(), "Not shown: 23 characters");
        let raw = r#"changes: [{"path":"界"}]"#;
        assert_eq!(approval_text(&files, cwd, true, false).fields, raw);
        let mixed = approval_with(json!({"changes":[{"path":"a"},{}]}));
        assert_ne!(approval_text(&mixed, cwd, false, false).fields, "");
    }

    #[cfg(debug_assertions)]
    #[gpui::test]
    fn approval_shows_the_count_until_show_all(cx: &mut TestAppContext) {
        use crate::views::{Workspace, session_menu_tests};
        let long = "make ".repeat(1000);
        let mut input = json!({"cwd":"/other","network":true,"command":long});
        let mut plan = approval_with(input.clone());
        if let ApprovalSubject::Tool { name, input, .. } = &mut plan.subject {
            *name = CLAUDE_EXIT_PLAN.into();
            input["plan"] = "# Build\n\n- Check \u{202e}\n\n".repeat(100).into();
        }
        let cmd = approval_with(input.clone());
        input["changes"] = vec![json!({"path":"src/main.rs"}); 200].into();
        let files = approval_with(input);
        let mut wide = json!({"cwd":"/other","command":"make",
            "networkApprovalContext":{"host":"o".repeat(300)}});
        let mut wraps = approval_with(wide.clone());
        wraps.options[1].label = "Always allow this folder ".repeat(5).into();
        let mut never = wraps.options[2].clone();
        (never.id, never.effect) = ("never".into(), DecisionEffect::DenyAlways);
        wraps.options.push(never);
        wide["command"] = "x".repeat(70_000).into();
        let cases = [cmd, files, plan, wraps.clone(), wraps, approval_with(wide)];
        let named = [2, 30, 1000].map(|count| {
            let mut input = sample::changes(1);
            input["changes"][0]["grant"] = "word ".repeat(count).into();
            approval_with(input)
        });
        for (index, request) in cases.into_iter().chain(named).enumerate() {
            let id = request.id;
            let width = if index < 3 { 1000. } else { 800. };
            let height = if index == 4 { 700. } else { 500. };
            let window = session_menu_tests::approval_window(cx);
            cx.simulate_window_resize(window.into(), size(px(width), px(height)));
            let view = window.read_with(cx, Workspace::session_view).unwrap();
            let state = view.read_with(cx, |view, _| view.state.clone());
            let mut visual = gpui::VisualTestContext::from_window(window.into(), cx);
            let update = crate::transcript::TranscriptUpdate::Approvals(vec![request]);
            state.update(cx, |state, cx| {
                state.session.as_mut().unwrap().apply(update);
                cx.notify();
            });
            visual.update(|window, cx| window.draw(cx).clear(cx));
            if index == 2 {
                let blocks = view.read_with(cx, |ui, _| ui.plan_doc.as_ref().unwrap().1.blocks());
                let expected = "# Build\n\n- Check \\u{202e}\n\n".repeat(100);
                let parsed = crate::transcript::markdown::parse(&expected);
                assert!(parsed.len() > 1 && blocks.iter().eq(&parsed));
            }
            if index > 5 {
                view.update(cx, |view, cx| view.toggle_all(id, cx));
                visual.update(|window, cx| window.draw(cx).clear(cx));
                let card = visual.debug_bounds("approval-card").unwrap();
                let first = visual.debug_bounds("Not shown before").unwrap();
                assert!(first.is_contained_within(&card));
                // The text that scrolls stands between: it is at least 36 px high.
                assert!(first.bottom() + px(36.) < visual.debug_bounds("reason").unwrap().top());
                assert_eq!(visual.debug_bounds("allow_once-0").is_some(), index != 7);
                continue;
            }
            for step in 0..=2 {
                let note = "Some warnings do not fit here. Make the window larger to allow this.";
                let allow = index < 3 || index == 4;
                let omitted = index < 3 && step != 1 || index == 5;
                let mut check = |id| visual.debug_bounds(id).unwrap();
                let card = check("approval-card");
                assert!(check("facts-untitled").bottom() <= card.top());
                assert!(card.bottom() <= check("background-drawer").top().min(px(height - 28.)));
                let labels = ["reason", "Different working folder", "Network access"];
                let mut seen = labels.map(check).to_vec();
                let choices = ["allow_once-0", "allow_always-1", "deny-2"].map(|id| (id, allow));
                let notes = [(note, index == 3), ("omission", omitted)];
                for (id, visible) in choices.into_iter().chain(notes).chain([("deny-0", !allow)]) {
                    let bounds = visual.debug_bounds(id);
                    assert_eq!(bounds.is_some(), visible, "{id}");
                    seen.extend(bounds);
                }
                assert!(visual.debug_bounds("never-1").is_none());
                let toggle = visual.debug_bounds("approval-show-all");
                seen.extend(toggle);
                while let Some(bounds) = seen.pop() {
                    assert!(bounds.is_contained_within(&card));
                    assert!(seen.iter().all(|other| !bounds.intersects(other)));
                }
                let mut top = |id| visual.debug_bounds(id).map(|it| it.top());
                assert!(index != 4 || top("allow_always-1") > top("deny-2"));
                if index >= 3 || step == 2 {
                    visual.simulate_resize(size(px(width), px(500.)));
                    visual.update(|window, cx| window.draw(cx).clear(cx));
                    let shown = visual.debug_bounds("allow_once-0").is_some();
                    assert_eq!(shown, index < 3);
                    break;
                }
                visual.simulate_click(toggle.unwrap().center(), Modifiers::default());
                visual.update(|window, cx| window.draw(cx).clear(cx));
            }
        }
    }

    fn question(delivery: QuestionDelivery) -> ApprovalRequest {
        ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: None,
            subject: ApprovalSubject::Questions {
                delivery,
                questions: vec![fleet_core::question::Question {
                    id: "q".into(),
                    header: String::new().into(),
                    prompt: "Which?".into(),
                    input: QuestionInput::Text { multiline: false },
                    required: false,
                    secret: false,
                    placeholder: None,
                }],
            },
            options: Vec::new(),
        }
    }

    fn ids(approvals: &[ApprovalRequest]) -> Vec<RequestId> {
        card_requests(approvals).map(|r| r.id).collect()
    }

    #[test]
    fn what_blocks_the_turn_is_answered_before_a_pending_plan() {
        let (p, t) = (plan(), tool());
        assert_eq!(ids(&[p.clone(), t.clone()]), [t.id, p.id]);
        assert_eq!(ids(std::slice::from_ref(&p)), [p.id]);
        // A blocking question has its own card; the plan waits behind it.
        let q = question(QuestionDelivery::Blocking);
        assert_eq!(ids(&[p.clone(), q]), Vec::<RequestId>::new());
        // An async question does not hold it back.
        let a = question(QuestionDelivery::Async);
        assert_eq!(ids(&[p.clone(), a]), [p.id]);
    }
}
