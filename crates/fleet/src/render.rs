//! Human-readable renderings of daemon types.

use std::borrow::Cow;
use std::fmt::Write as _;

use fleet_core::approval::{CLAUDE_EXIT_PLAN, approval_text, escape, plural};
use fleet_core::background::BackgroundTask;
use fleet_core::event::{
    ApprovalRequest, ApprovalSubject, ContentBlock, Decision, Delta, EventKind, Item, ItemBody,
    Role, ToolCall, ToolStatus, TurnOutcome,
};
use fleet_core::model::{
    LastTurn, LineDelta, ProjectSource, Session, SessionState, WorktreeCandidate, WorktreeState,
    WorktreeStatus, abbreviate_count,
};
use fleet_core::pull_request::{ChecksState, MergeQueuePhase, PullRequest, PullRequestState};
use fleet_core::question;
use fleet_protocol::{Catalog, DeltaBatch, EventBody, EventEnvelope, SnapshotReason};

use crate::out::{Table, clip, clock, elapsed};

pub(crate) fn source(source: &ProjectSource) -> String {
    match source {
        ProjectSource::Remote { url } => url.clone(),
        ProjectSource::Local { path } => path.display().to_string(),
    }
}

pub(crate) fn session_state(state: &SessionState) -> String {
    match state {
        SessionState::Starting => "starting".into(),
        SessionState::Idle => "idle".into(),
        SessionState::Running { .. } => "running".into(),
        SessionState::AwaitingApproval { .. } => "awaiting-approval".into(),
        SessionState::Parked => "parked".into(),
        SessionState::Stopped => "stopped".into(),
        SessionState::Failed { reason } => format!("failed: {}", clip(reason, 60)),
    }
}

/// The state of `session`, with `+bg` when its agent has background work
/// running (`idle+bg`: not working on a turn, but waiting on something), and
/// `+plan` when a plan it proposed waits for the person (`idle+plan`,
/// `parked+plan`: it needs them though nothing is blocked).
pub(crate) fn session_state_bg(session: &Session) -> String {
    let mut state = session_state(&session.state);
    if !session.background.is_empty() {
        state.push_str("+bg");
    }
    if session.needs_plan_answer() {
        state.push_str("+plan");
    }
    state
}

/// One line per background task: `shell    3m  npm run gate`.
pub(crate) fn background_lines(tasks: &[BackgroundTask]) -> Vec<String> {
    tasks
        .iter()
        .map(|t| {
            format!(
                "{:<8} {:>5}  {}",
                t.kind.as_str(),
                elapsed(t.started_at),
                t.description
            )
        })
        .collect()
}

pub(crate) fn worktree_state(state: &WorktreeState) -> String {
    match state {
        WorktreeState::Creating { .. } => "creating".into(),
        WorktreeState::Ready => "ready".into(),
        WorktreeState::Removing { .. } => "removing".into(),
        WorktreeState::Archived => "archived".into(),
        WorktreeState::Failed { reason } => format!("failed: {}", clip(reason, 60)),
    }
}

/// One compact pull-request cell for `fleet wt list`. A missing PR stays
/// blank so the table does not imply that a lookup failed.
pub(crate) fn pull_request_cell(pull_request: Option<&PullRequest>) -> String {
    let Some(pull_request) = pull_request else {
        return String::new();
    };
    let state = match (pull_request.state, pull_request.merge_queue) {
        (PullRequestState::Merged, _) => "merged".to_owned(),
        (PullRequestState::Closed, _) => "closed".to_owned(),
        (PullRequestState::Open | PullRequestState::Draft, Some(queue)) => {
            queue.position.map_or_else(
                || "queued".to_owned(),
                |position| format!("queued {position}"),
            )
        }
        (state, None) => pull_request_state(state).to_owned(),
    };
    format!("#{} {state}", pull_request.number)
}

/// Human-readable PR section for `fleet wt show`.
pub(crate) fn pull_request_details(pull_request: Option<&PullRequest>) -> Vec<String> {
    let Some(pull_request) = pull_request else {
        return vec!["pull request: none".to_owned()];
    };

    let title = terminal_safe(&pull_request.title);
    let mut lines = vec![
        format!("pull request: #{} {title}", pull_request.number),
        format!("state: {}", pull_request_state(pull_request.state)),
    ];
    if matches!(
        pull_request.state,
        PullRequestState::Open | PullRequestState::Draft
    ) && let Some(queue) = pull_request.merge_queue
    {
        let position = queue.position.map_or_else(
            || "position unknown".to_owned(),
            |n| format!("position {n}"),
        );
        lines.push(format!(
            "merge queue: {position} · {}",
            merge_queue_phase(queue.phase)
        ));
    }
    lines.push(format!(
        "checks: {}",
        pull_request.checks.map_or("none reported", checks_state)
    ));
    let author = pull_request.author.as_deref().unwrap_or("unknown");
    lines.push(format!("author: {}", terminal_safe(author)));
    lines.push(format!(
        "updated: {}",
        crate::out::ago(pull_request.updated_at)
    ));
    lines.push(format!("url: {}", terminal_safe(&pull_request.url)));
    if let Some(first_line) = pull_request
        .body_preview
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
    {
        lines.push(format!("body: {}", terminal_safe(first_line)));
    }
    lines
}

/// `text` as one line, with a `?` for each character that a terminal acts on.
pub(crate) fn terminal_safe(text: &str) -> Cow<'_, str> {
    crate::out::safe(text, "")
}

fn pull_request_state(state: PullRequestState) -> &'static str {
    match state {
        PullRequestState::Open => "open",
        PullRequestState::Draft => "draft",
        PullRequestState::Merged => "merged",
        PullRequestState::Closed => "closed",
    }
}

fn merge_queue_phase(phase: MergeQueuePhase) -> &'static str {
    match phase {
        MergeQueuePhase::Queued => "queued",
        MergeQueuePhase::AwaitingChecks => "awaiting checks",
        MergeQueuePhase::Mergeable => "mergeable",
        MergeQueuePhase::Locked => "locked",
        MergeQueuePhase::Unmergeable => "unmergeable",
        MergeQueuePhase::Unknown => "unknown",
    }
}

fn checks_state(state: ChecksState) -> &'static str {
    match state {
        ChecksState::Passing => "passing",
        ChecksState::Failing => "failing",
        ChecksState::Pending => "pending",
    }
}

/// The table of `fleet wt scan`: one row per worktree of the user's
/// repository, `tracked` marking those fleet already knows.
pub(crate) fn candidates(list: &[WorktreeCandidate]) -> Table {
    let mut table = Table::new(&["TRACKED", "PATH", "BRANCH", "HEAD", "NOTES"]);
    for c in list {
        let notes: Vec<&str> = [
            (c.is_main_checkout, "main checkout"),
            (c.detached, "detached"),
            (c.locked, "locked"),
            (c.unverified, "can't be checked"),
            (!c.unverified && c.prunable, "prunable (checkout missing)"),
        ]
        .into_iter()
        .filter_map(|(on, text)| on.then_some(text))
        .collect();
        table.row(vec![
            if c.tracked.is_some() { "yes" } else { "-" }.to_owned(),
            c.path.display().to_string(),
            c.branch.as_deref().unwrap_or("-").to_owned(),
            c.head
                .as_deref()
                .map_or_else(|| "-".to_owned(), |h| h.chars().take(8).collect()),
            notes.join(", "),
        ]);
    }
    table
}

/// The branch a status names: the one checked out, else the one a rebase in
/// progress rewrites (`name (rebasing)`; HEAD is detached until it ends).
/// `None` for a detached HEAD outside a rebase.
pub(crate) fn status_branch(status: &WorktreeStatus) -> Option<Cow<'_, str>> {
    match (&status.branch, &status.rebasing) {
        (Some(branch), _) => Some(Cow::Borrowed(branch.as_str())),
        (None, Some(rebasing)) => Some(Cow::Owned(format!("{rebasing} (rebasing)"))),
        (None, None) => None,
    }
}

/// `+2/-1`, `=` (in sync), or `-` (unknown / no upstream).
pub(crate) fn sync(status: Option<&WorktreeStatus>) -> String {
    match status {
        None => "-".into(),
        Some(s) if s.upstream.is_none() => "-".into(),
        Some(s) if s.ahead == 0 && s.behind == 0 => "=".into(),
        Some(s) => format!("+{}/-{}", s.ahead, s.behind),
    }
}

/// Total added and removed lines, abbreviated for the worktree list. Empty
/// means no known line changes or a missing checkout.
pub(crate) fn diff_total(status: Option<&WorktreeStatus>) -> String {
    let Some(diff) = status
        .filter(|status| !status.missing)
        .and_then(|status| status.diff.as_ref())
    else {
        return String::new();
    };
    let total = diff.total();
    if total.added == 0 && total.removed == 0 {
        return String::new();
    }
    let mut sides = Vec::with_capacity(2);
    if total.added > 0 {
        sides.push(format!("+{}", abbreviate_count(total.added)));
    }
    if total.removed > 0 {
        sides.push(format!("-{}", abbreviate_count(total.removed)));
    }
    let lower_bound = if diff.untracked_capped { ">=" } else { "" };
    format!("{lower_bound}{}", sides.join(" "))
}

/// Full line and file counts, grouped around the worktree's base. `None`
/// means this daemon has not computed diff stats yet or the checkout is missing.
pub(crate) fn diff_detail(status: Option<&WorktreeStatus>) -> Option<String> {
    let diff = status.filter(|status| !status.missing)?.diff.as_ref()?;
    let base = if diff.base.is_empty() {
        "no base found"
    } else {
        diff.base.as_str()
    };
    let committed = line_delta(diff.committed);
    let uncommitted = line_delta(diff.uncommitted);
    let uncommitted_at_least = if diff.untracked_capped {
        " at least"
    } else {
        ""
    };
    Some(format!(
        "committed {committed} since {base}; uncommitted{uncommitted_at_least} {uncommitted}"
    ))
}

fn line_delta(delta: LineDelta) -> String {
    let files = if delta.files == 1 { "file" } else { "files" };
    let file_count = grouped_count(delta.files);
    let file_count = if delta.files == 1 {
        format!("1 {files}")
    } else {
        format!("{file_count} {files}")
    };
    if delta.added == 0 && delta.removed == 0 {
        return format!("0 lines ({file_count})");
    }
    let mut sides = Vec::with_capacity(2);
    if delta.added > 0 {
        sides.push(format!("+{}", grouped_count(delta.added)));
    }
    if delta.removed > 0 {
        sides.push(format!("-{}", grouped_count(delta.removed)));
    }
    format!("{} ({file_count})", sides.join(" "))
}

pub(crate) fn grouped_count(count: u32) -> String {
    let digits = count.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.bytes().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(char::from(digit));
    }
    grouped
}

/// `clean`, or counts like `2 staged, 1 modified, 3 untracked`.
pub(crate) fn dirty(status: Option<&WorktreeStatus>) -> String {
    let Some(s) = status else {
        return "-".into();
    };
    if s.missing {
        return "checkout missing".into();
    }
    let parts: Vec<String> = [
        (s.staged, "staged"),
        (s.unstaged, "modified"),
        (s.untracked, "untracked"),
        (s.conflicted, "conflicted"),
    ]
    .into_iter()
    .filter(|(n, _)| *n > 0)
    .map(|(n, label)| format!("{n} {label}"))
    .collect();
    if parts.is_empty() {
        "clean".into()
    } else {
        parts.join(", ")
    }
}

pub(crate) fn outcome(outcome: &TurnOutcome) -> String {
    outcome.describe()
}

/// Last turn label, including the provider reset for inferred quota stops.
pub(crate) fn last_turn_word(last: Option<&LastTurn>) -> &str {
    match last.map(|l| &l.outcome) {
        None => "-",
        Some(TurnOutcome::Failed { message, .. })
            if message == TurnOutcome::ASSISTANT_TEXT_LIMIT
                || message
                    .strip_prefix(TurnOutcome::ASSISTANT_TEXT_LIMIT)
                    .and_then(|suffix| suffix.strip_prefix("; provider reset at "))
                    .is_some_and(|time| time.parse::<jiff::Timestamp>().is_ok()) =>
        {
            message
        }
        Some(outcome) => outcome_word(outcome),
    }
}

/// How a turn ended, in one word.
pub(crate) const fn outcome_word(outcome: &TurnOutcome) -> &'static str {
    match outcome {
        TurnOutcome::Completed => "completed",
        TurnOutcome::Interrupted => "interrupted",
        TurnOutcome::LimitReached { .. } => "limit",
        TurnOutcome::Failed { .. } => "failed",
    }
}

pub(crate) fn snapshot_reason(reason: SnapshotReason) -> &'static str {
    match reason {
        SnapshotReason::CursorExpired => "cursor expired",
        SnapshotReason::EpochChanged => "daemon restarted",
        SnapshotReason::Lagged => "events were missed",
        SnapshotReason::HistoryReconciled => "transcript history reconciled",
        SnapshotReason::Unknown => "unknown reason",
    }
}

/// Text blocks of a message, concatenated.
pub(crate) fn text_of(content: &[ContentBlock]) -> String {
    let mut text = String::new();
    for block in content {
        match block {
            ContentBlock::Text { text: t } => text.push_str(t),
            ContentBlock::Image { mime, .. } => {
                let _ = write!(text, "[image {mime}]");
            }
            ContentBlock::Resource {
                uri,
                attachment: Some(meta),
            } => {
                let path = fleet_core::file_uri::strip_literal_uri(uri);
                let path = path.as_deref().unwrap_or(uri);
                let _ = write!(
                    text,
                    "[attachment {} ({}, {}) {path}]",
                    meta.name,
                    meta.kind.label(),
                    fleet_core::attachment::Size(meta.size)
                );
            }
            ContentBlock::Resource {
                uri,
                attachment: None,
            } => {
                let _ = write!(text, "[resource {uri}]");
            }
        }
    }
    text
}

/// `Bash: echo hi (running)`.
pub(crate) fn tool(call: &ToolCall) -> String {
    let status = match call.status {
        ToolStatus::Pending => "pending",
        ToolStatus::AwaitingApproval => "awaiting approval",
        ToolStatus::Running => "running",
        ToolStatus::Completed => "completed",
        ToolStatus::Failed => "failed",
        ToolStatus::Denied => "denied",
    };
    let line = format!("{}: {} ({status})", call.name, clip(&call.title, 100));
    terminal_safe(&line).into_owned()
}

/// Rows of 80 columns for the text of a request in a live view. With the
/// choices it fits a terminal of 24 rows, so the warnings stay in view.
const ROWS: usize = 12;

/// The columns of the narrowest terminal on stdout and stderr, if one of them is a terminal.
pub(crate) fn columns() -> Option<usize> {
    #[cfg(unix)]
    let sizes = [rustix::stdio::stdout(), rustix::stdio::stderr()]
        .map(|fd| rustix::termios::tcgetwinsize(fd).map_or(0, |size| size.ws_col));
    #[cfg(not(unix))]
    let sizes = [0_u16];
    let known = sizes.into_iter().filter(|size| *size > 0);
    known.min().map(usize::from)
}

/// `part` in rows of `width` columns at most, each with a mark: `mark`, then `|`.
fn marked(mark: char, part: &str, width: usize) -> String {
    let (mut text, mut used) = (format!("  {mark} "), 4);
    for ch in part.chars() {
        // The most that it can take in a terminal: a tab 8 columns, ASCII 1, all others 2.
        let size = [ch.len_utf8().min(2), 8][usize::from(ch == '\t')];
        if ch == '\n' || used > 4 && used + size > width {
            text.push_str("\n  | ");
            used = 4;
        }
        if ch != '\n' {
            text.push(ch);
            used += size;
        }
    }
    text + "\n"
}

/// The approval a user must act on, with the commands that answer it. Each row of the agent's
/// text has a mark. A live view (not `open`) cuts a long text, and no command allows what is not
/// complete. Without a `row`, more fields are warnings.
pub(crate) fn approval(
    session: impl std::fmt::Display,
    row: Option<&Session>,
    request: &ApprovalRequest,
    open: bool,
    width: Option<usize>,
) -> String {
    use fleet_core::event::DecisionEffect::{AllowAlways, AllowOnce, DenyAlways, DenyOnce};
    use fleet_core::model::HarnessKind::{Claude, Codex};
    // A wider terminal can get narrower, and a file has no width.
    let width = width.map_or(80, |width| width.min(80));
    // Only Codex has this tool. Its rights stay until the end of the turn.
    let rights = matches!(&request.subject, ApprovalSubject::Tool { name, .. }
        if name == "request_permissions");
    let harness = row.map(|row| row.harness.kind);
    let rights = rights && harness.is_none_or(|kind| kind == Codex);
    let cwd = row.map_or(std::path::Path::new(""), |row| row.cwd.as_path());
    let shown = approval_text(request, cwd, true, rights || harness == Some(Codex));
    let (mut tool, mut part) = (String::new(), false);
    let mut text = String::new();
    match &request.subject {
        ApprovalSubject::Tool { input, .. } => {
            let plan = shown.plan.as_ref().map(|_| CLAUDE_EXIT_PLAN);
            tool = format!("tool: {}", plan.unwrap_or(&shown.name));
            part = !input["! Not shown"].is_null();
            let _ = writeln!(
                text,
                "approval requested [{}]: the agent {}",
                request.id, shown.detail
            );
        }
        ApprovalSubject::Question { .. } => {
            let _ = writeln!(text, "question [{}]:", request.id);
            text.push_str(&marked('|', &shown.name, width));
        }
        ApprovalSubject::Plan { .. } => {
            let _ = writeln!(
                text,
                "proposed plan [{}] (the agent's turn is over; implementing leaves plan mode):",
                request.id
            );
        }
        ApprovalSubject::Questions {
            delivery,
            questions,
        } => {
            let how = if delivery.is_blocking() {
                "the agent is waiting"
            } else {
                "asked while the agent works; the answer is sent as your message"
            };
            let count = questions.len();
            let noun = if count == 1 { "question" } else { "questions" };
            let _ = writeln!(text, "{count} {noun} [{}] ({how}):", request.id);
            let asked = question::render_questions(questions);
            let asked = escape(&asked, "\"'\\\n\t\u{fe0f}");
            text.push_str(&marked('|', &asked, width));
            let example = if count == 1 {
                "--choice 1"
            } else {
                "--choice 1=1 --text 2=\"...\""
            };
            let _ = writeln!(
                text,
                "  answer with: fleet session answer {session} {} {example}  (--skip N, --dismiss)",
                request.id
            );
        }
    }
    let is_plan = matches!(request.subject, ApprovalSubject::Plan { .. })
        || shown.plan.is_some() && harness == Some(Claude);
    // The words of Fleet for a choice, and the rows of the agent's label if it says more.
    let ours = matches!(harness, Some(Claude | Codex));
    let says = |option: &fleet_core::event::ApprovalOption| {
        let label = option.label.as_str();
        let (words, same) = match option.effect {
            AllowOnce if is_plan => ("Implement", label),
            DenyOnce if is_plan => ("Keep planning", label),
            AllowOnce if rights => ("Allow for this turn", "Allow"),
            AllowOnce => ("Allow once", "Allow"),
            AllowAlways if ours => ("Allow for this session", ""),
            AllowAlways => ("Allow always", ""),
            DenyOnce => ("Deny", "Deny"),
            DenyAlways => ("Deny always", ""),
        };
        let label = label.lines().filter(|label| ![same, words].contains(label));
        let label = label.map(|label| marked('|', label, width));
        (words, label.collect::<String>())
    };
    let warnings = shown.warnings.lines();
    let warnings = warnings.filter(|line| !line.starts_with("Not shown before: "));
    let warnings: String = warnings.map(|line| marked('!', line, width)).collect();
    // Fields with a short, plain value share a row. All others have their own.
    let short = |line: &&str| {
        let word = |ch: char| ch.is_ascii_alphanumeric() || "_-.".contains(ch);
        let field = line.split_once(": ").filter(|_| line.len() <= 40);
        field.is_some_and(|(key, value)| {
            (key.to_owned() + value.trim_matches('"')).chars().all(word)
        })
    };
    let (short, long): (Vec<_>, Vec<_>) = shown.fields.lines().partition(short);
    let (short, long) = (short.join(", "), long.join("\n"));
    let agent = std::iter::once(&tool).chain(&shown.plan);
    let agent = agent.chain([&shown.targets, &shown.main, &short, &long]);
    let agent = agent.flat_map(|text| text.lines());
    let agent: String = agent.map(|line| marked('|', line, width)).collect();
    // The warnings stand where a person sees them: first if rows can be cut, else at the choices.
    let whole = open || tool.is_empty() || shown.plan.is_some();
    let mut first = agent;
    let mut room = usize::MAX;
    if !whole {
        first.insert_str(0, &warnings);
        let labels = shown.options.iter().map(|option| says(option).1);
        room = ROWS.saturating_sub(labels.collect::<String>().lines().count());
    }
    for row in first.lines().take(room) {
        let _ = writeln!(text, "{row}");
    }
    let cut = first.lines().count().saturating_sub(room);
    if cut > 0 {
        let rows = plural(u32::try_from(cut).unwrap_or(u32::MAX), "row");
        let _ = writeln!(text, "  Not shown: {rows}");
    }
    if let Some(hidden) = &shown.hidden {
        let _ = writeln!(text, "  {hidden}");
    }
    let refused = part || cut > 0 || shown.hidden.is_some();
    if refused {
        let json = ["", "--json "][usize::from(shown.hidden.is_some())];
        text.push_str("  No approve command: ");
        let _ = if part {
            let what = "Look at the files, or deny and ask the agent for smaller steps.";
            writeln!(text, "Fleet has only a part of this request. {what}")
        } else {
            let all = format!("fleet {json}session show {session}");
            writeln!(text, "this text is not complete. All of it: {all}")
        };
    }
    if whole {
        text.push_str(&warnings);
    }
    for option in &shown.options {
        let verb = if option.effect.allows() {
            "approve"
        } else {
            "deny"
        };
        // Without an id, `session deny` takes this choice, or cancels if the agent offers none.
        let denies = request.options.iter().filter(|it| !it.effect.allows());
        let first = denies.min_by_key(|it| it.effect == DenyAlways);
        let bare = !option.effect.allows() && first.is_none_or(|it| it.id == option.id);
        if refused && option.effect.allows() || bare && first.is_none() && tool.is_empty() {
            continue;
        }
        let (words, label) = says(option);
        let plain = |ch: char| ch.is_ascii_alphanumeric() || "_-.:".contains(ch);
        let good = (1..=64).contains(&option.id.len()) && !option.id.starts_with('-');
        let good = good && option.id.chars().all(plain);
        let id = if good { &*option.id } else { "" };
        if !(good || bare) {
            let _ = writeln!(text, "{label}  {words:<22} answer this in the app");
            continue;
        }
        let _ = writeln!(
            text,
            "{label}  {words:<22} fleet session {verb} {session} {} {id}",
            request.id
        );
    }
    if matches!(request.subject, ApprovalSubject::Question { .. }) && !refused {
        let _ = writeln!(
            text,
            "  answer with: fleet session approve {session} {} --message \"...\"",
            request.id
        );
    }
    if matches!(request.subject, ApprovalSubject::Plan { .. }) {
        let _ = writeln!(
            text,
            "  or say what to change: fleet session deny {session} {} -m \"...\"",
            request.id
        );
    }
    text.trim_end().to_owned()
}

/// A transcript item, possibly several lines.
pub(crate) fn item(item: &Item) -> String {
    match &item.body {
        ItemBody::Message { role, content } => {
            let who = match role {
                Role::User => "user",
                Role::Assistant => "assistant",
                Role::System => "system",
            };
            format!("{who}: {}", text_of(content))
        }
        ItemBody::Reasoning { text } => format!("thinking: {}", clip(text, 200)),
        ItemBody::FocusedResponse { text } => format!("focused response: {text}"),
        ItemBody::ToolCall(call) => {
            let mut text = format!("tool {}", tool(call));
            if let Some(output) = &call.output {
                let first = output.lines().next().unwrap_or_default();
                let _ = write!(text, "\n  -> {}", clip(first, 160));
            }
            text
        }
        ItemBody::Plan {
            markdown: Some(plan),
            ..
        } => {
            let mut text = String::from("proposed plan:");
            for line in plan.lines() {
                let _ = write!(text, "\n  | {line}");
            }
            text
        }
        ItemBody::Plan {
            entries,
            explanation,
            ..
        } => {
            let mut text = String::from("plan:");
            if let Some(explanation) = explanation {
                let _ = write!(text, "\n  {explanation}");
            }
            for entry in entries {
                let _ = write!(text, "\n  [{:?}] {}", entry.status, entry.text);
            }
            text
        }
        ItemBody::TurnEnd(o) => format!("turn {}", outcome(o)),
        ItemBody::Notice(notice) => notice.describe(),
        ItemBody::AccountTransition(c) => format!(
            "Switched to {} · {}",
            c.to.get(..8).unwrap_or(&c.to),
            c.at.as_millis()
        ),
        ItemBody::HarnessTransition(t) => format!("{} · {}", t.describe(), t.at.as_millis()),
        ItemBody::SessionCreated { at } => format!("session created · {}", at.as_millis()),
        ItemBody::SessionLabels { at, .. } => {
            format!("session labels changed · {}", at.as_millis())
        }
        ItemBody::SessionState { at, state, .. } => {
            format!("session is now {} · {}", state.label(), at.as_millis())
        }
    }
}

/// One line for an event (watch output).
pub(crate) fn event(envelope: &EventEnvelope) -> String {
    let cursor = envelope.cursor.seq;
    match &envelope.body {
        EventBody::Session { event, .. } => {
            let at = clock(event.at);
            let what = match &event.kind {
                EventKind::State { state } => format!("state {}", session_state(state)),
                EventKind::TurnStarted { turn, .. } => format!("turn started {turn}"),
                EventKind::TurnEnded {
                    turn, outcome: o, ..
                } => {
                    format!("turn ended {turn}: {}", outcome(o))
                }
                EventKind::ItemUpserted { item: i } => format!("item {}", one_line(&item(i))),
                EventKind::ItemDelta { item: i, delta } => {
                    format!("delta {i} {}", delta_text(delta))
                }
                EventKind::ApprovalRequested { request } => match request.subject.questions() {
                    Some((_, questions)) => format!(
                        "questions asked {} ({}): {}",
                        request.id,
                        questions.len(),
                        clip(
                            &questions
                                .iter()
                                .map(|q| q.prompt.as_str())
                                .collect::<Vec<_>>()
                                .join(" / "),
                            160
                        )
                    ),
                    None => format!(
                        "approval requested {} ({} options)",
                        request.id,
                        request.options.len()
                    ),
                },
                EventKind::ApprovalResolved {
                    request,
                    decision: Decision::Answers { answers },
                } => format!(
                    "questions answered {request}: {}",
                    clip(&question::answers_line(answers).replace('\n', "; "), 160)
                ),
                EventKind::ApprovalResolved { request, .. } => {
                    format!("approval resolved {request}")
                }
                EventKind::Usage { usage } => format!(
                    "usage in={} out={}",
                    usage.input_tokens, usage.output_tokens
                ),
                EventKind::Notice { notice } => {
                    format!("notice [{:?}] {}", notice.severity, notice.message)
                }
                EventKind::ChildLinked { child } => format!("child linked {child}"),
            };
            format!("{at} #{cursor} {} {what}", event.session)
        }
        EventBody::SessionUpserted(s) => format!(
            "#{cursor} session {} {} \"{}\"",
            s.id,
            session_state_bg(s),
            clip(&s.title, 60)
        ),
        EventBody::ProjectUpserted(p) => {
            format!("#{cursor} project {} {} ({})", p.id, p.slug, p.name)
        }
        EventBody::ProjectRemoved { id } => format!("#{cursor} project removed {id}"),
        EventBody::WorktreeUpserted(w) => format!(
            "#{cursor} worktree {} {} {}",
            w.id,
            w.slug,
            worktree_state(&w.state)
        ),
        EventBody::WorktreeStatus { id, status, .. } => format!(
            "#{cursor} worktree {id} status {} {} {}",
            status_branch(status).unwrap_or(Cow::Borrowed("(detached)")),
            sync(Some(status)),
            dirty(Some(status))
        ),
        EventBody::WorktreePullRequest {
            id, pull_request, ..
        } => match pull_request {
            Some(pr) => format!(
                "#{cursor} worktree {id} pull request #{} {:?}",
                pr.number, pr.state
            ),
            None => format!("#{cursor} worktree {id} pull request none"),
        },
        EventBody::WorktreeRemoved { id, .. } => format!("#{cursor} worktree removed {id}"),
        EventBody::DelegationUpserted(d) => format!(
            "#{cursor} delegate {} of {} {}/{} gen {}{} \"{}\"",
            d.child,
            d.parent,
            d.status.as_str(),
            d.phase.as_str(),
            d.generation,
            if d.status.is_terminal() && !d.notified {
                " (parent not yet told)"
            } else {
                ""
            },
            clip(&d.description, 60)
        ),
        EventBody::SessionPanelChanged { session, .. } => {
            format!("#{cursor} panel of {session} changed")
        }
        EventBody::SessionPlugins(info) => format!(
            "#{cursor} plugins of {} gen {}: {} enabled, {} skill(s) off{}",
            info.session,
            info.generation,
            info.selection.enabled.len(),
            info.selection.disabled_skills.len(),
            if info.pending {
                " (applies at the next turn)"
            } else {
                ""
            }
        ),
        EventBody::SessionCommands(set) => format!(
            "#{cursor} commands of {} rev {}: {} skill(s) and command(s){}",
            set.session,
            set.rev,
            set.commands.len(),
            if set.loaded {
                ""
            } else {
                " (still discovering)"
            }
        ),
        EventBody::CatalogChanged(catalog) => catalog_changed(cursor, *catalog),
        EventBody::BackgroundJobFinished {
            session,
            id,
            status,
            ..
        } => {
            format!("#{cursor} background job {id} of {session}: {status:?}")
        }
        EventBody::ScheduledSendUpserted(send) => format!(
            "#{cursor} scheduled send {} to {} {} (due {})",
            send.id,
            send.session,
            send.state.as_str(),
            fleet_client::when::local(send.due_at)
        ),
        EventBody::WorktreeGroupUpserted(group) => format!(
            "#{cursor} group {} \"{}\" of {} ({}{})",
            group.id,
            group.label,
            group.project_id,
            group.color,
            if group.retain { ", retained" } else { "" }
        ),
        EventBody::WorktreeGroupRemoved { id, project } => {
            format!("#{cursor} group {id} of {project} removed")
        }
        EventBody::SnapshotRequired { reason } => {
            format!("#{cursor} snapshot required ({})", snapshot_reason(*reason))
        }
    }
}

/// The watch line of a `catalog_changed` event: which list to read again,
/// and the command that reads it.
fn catalog_changed(cursor: u64, catalog: Catalog) -> String {
    let read = match catalog {
        Catalog::Plugins => Cow::Borrowed("fleet plugin list"),
        Catalog::Endpoints => Cow::Borrowed("fleet endpoint list"),
        Catalog::ClaudeSettingSources => Cow::Borrowed("fleet harnesses show claude"),
        Catalog::Harnesses => Cow::Borrowed("fleet harnesses"),
        Catalog::Limits => Cow::Borrowed("fleet daemon limits"),
        Catalog::McpServers => Cow::Borrowed("fleet mcp-server list"),
        Catalog::OnRestart | Catalog::UsageResume => Cow::Borrowed("fleet daemon settings"),
        Catalog::Canopy => Cow::Borrowed("fleet canopy status"),
        Catalog::RemoteControl => Cow::Borrowed("fleet remote status"),
        Catalog::ProjectPlugins { project } => {
            Cow::Owned(format!("fleet project plugins {project}"))
        }
        Catalog::Unknown => {
            return format!("#{cursor} catalog changed (a kind this fleet does not know)");
        }
    };
    let what = match catalog.project() {
        Some(project) => format!("{} of {project}", catalog.kind()),
        None => catalog.kind().to_owned(),
    };
    format!("#{cursor} catalog changed: {what} (read it again: {read})")
}

/// One line for a delta batch.
pub(crate) fn deltas(batch: &DeltaBatch) -> String {
    let mut line = format!("delta batch after #{}:", batch.after.seq);
    for entry in &batch.items {
        let _ = write!(
            line,
            " {} {} {}",
            entry.session,
            entry.item,
            delta_text(&entry.delta)
        );
    }
    line
}

fn delta_text(delta: &Delta) -> String {
    match delta {
        Delta::Text { text } => format!("text {:?}", clip(text, 80)),
        Delta::ToolOutput { text } => format!("tool-output {:?}", clip(text, 80)),
    }
}

fn one_line(text: &str) -> String {
    clip(&text.replace('\n', " ⏎ "), 140)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::model::DiffStats;
    use serde_json::json;

    #[test]
    fn quota_label_shows_the_provider_reset() {
        let label =
            "Usage-limit stop detected from assistant text; provider reset at 2026-01-01T00:00:00Z";
        let last = LastTurn::new(
            fleet_core::TurnId::new(),
            fleet_core::Timestamp::now(),
            &TurnOutcome::Failed {
                message: label.into(),
                retryable: false,
            },
        );
        assert_eq!(last_turn_word(Some(&last)), label);
    }

    fn pull_request(state: PullRequestState) -> PullRequest {
        PullRequest {
            number: 123,
            url: "https://github.com/acme/widgets/pull/123".into(),
            title: "Improve the widget".into(),
            state,
            merge_queue: None,
            checks: None,
            body_preview: String::new(),
            author: None,
            updated_at: fleet_core::Timestamp::now(),
            base_ref: "main".into(),
        }
    }

    #[test]
    fn pull_request_cells_cover_states_queue_position_and_missing() {
        assert_eq!(pull_request_cell(None), "");
        assert_eq!(
            pull_request_cell(Some(&pull_request(PullRequestState::Open))),
            "#123 open"
        );
        assert_eq!(
            pull_request_cell(Some(&pull_request(PullRequestState::Draft))),
            "#123 draft"
        );
        assert_eq!(
            pull_request_cell(Some(&pull_request(PullRequestState::Merged))),
            "#123 merged"
        );
        assert_eq!(
            pull_request_cell(Some(&pull_request(PullRequestState::Closed))),
            "#123 closed"
        );

        let mut queued = pull_request(PullRequestState::Open);
        queued.merge_queue = Some(fleet_core::pull_request::MergeQueueEntry {
            position: Some(2),
            phase: MergeQueuePhase::AwaitingChecks,
            eta_secs: None,
            enqueued_at: None,
        });
        assert_eq!(pull_request_cell(Some(&queued)), "#123 queued 2");

        queued.state = PullRequestState::Merged;
        assert_eq!(pull_request_cell(Some(&queued)), "#123 merged");
        queued.state = PullRequestState::Closed;
        assert_eq!(pull_request_cell(Some(&queued)), "#123 closed");
    }

    #[test]
    fn pull_request_details_show_queue_checks_author_time_url_and_first_body_line() {
        let mut pull_request = pull_request(PullRequestState::Open);
        pull_request.merge_queue = Some(fleet_core::pull_request::MergeQueueEntry {
            position: Some(2),
            phase: MergeQueuePhase::AwaitingChecks,
            eta_secs: Some(300),
            enqueued_at: None,
        });
        pull_request.checks = Some(ChecksState::Pending);
        pull_request.author = Some("octocat".into());
        pull_request.body_preview = "\n  First body line  \nSecond body line".to_owned();

        let lines = pull_request_details(Some(&pull_request));
        assert_eq!(lines[0], "pull request: #123 Improve the widget");
        assert_eq!(lines[1], "state: open");
        assert!(lines.contains(&"merge queue: position 2 · awaiting checks".to_owned()));
        assert!(lines.contains(&"checks: pending".to_owned()));
        assert!(lines.contains(&"author: octocat".to_owned()));
        assert!(lines.iter().any(|line| line.starts_with("updated: ")));
        assert!(lines.contains(&"url: https://github.com/acme/widgets/pull/123".to_owned()));
        assert!(lines.contains(&"body: First body line".to_owned()));
        assert!(!lines.iter().any(|line| line.contains("Second body line")));
    }

    #[test]
    fn pull_request_terminal_output_replaces_control_characters() {
        let mut pull_request = pull_request(PullRequestState::Open);
        pull_request.title = "Bad \u{001b}]0;evil\u{0007} \u{001b}[2J".to_owned();
        pull_request.author = Some("octo\u{0085}cat\u{007f}".into());
        pull_request.url = "https://github.com/acme/widgets/\u{009b}2J".to_owned();
        pull_request.body_preview =
            "\n  First\u{0085} body\u{007f}  \nSecond \u{001b}[2J".to_owned();
        pull_request.base_ref = "main\u{001b}[2J".into();

        let lines = pull_request_details(Some(&pull_request));

        assert_eq!(lines[0], "pull request: #123 Bad ?]0;evil? ?[2J");
        assert!(lines.contains(&"author: octo?cat?".to_owned()));
        assert!(lines.contains(&"url: https://github.com/acme/widgets/?2J".to_owned()));
        assert!(lines.contains(&"body: First? body?".to_owned()));
        assert!(!lines.iter().any(|line| line.contains("Second")));
        assert!(!lines.iter().any(|line| line.contains("main")));
        assert!(
            lines.iter().all(|line| !line.chars().any(char::is_control)),
            "terminal output contained a control character: {lines:?}"
        );
    }

    #[test]
    fn pull_request_cell_does_not_print_untrusted_pr_fields() {
        let mut pull_request = pull_request(PullRequestState::Open);
        pull_request.title = "\u{001b}]0;evil\u{0007}".to_owned();
        pull_request.url = "\u{009b}2J".to_owned();
        pull_request.body_preview = "\u{007f}".to_owned();
        pull_request.author = Some("\u{0085}".into());
        pull_request.base_ref = "\u{001b}[2J".into();

        let cell = pull_request_cell(Some(&pull_request));

        assert_eq!(cell, "#123 open");
        assert!(!cell.chars().any(char::is_control));
    }

    #[test]
    fn pull_request_json_preserves_raw_github_strings() {
        let mut pull_request = pull_request(PullRequestState::Open);
        let title = "\u{001b}]0;evil\u{0007}";
        let url = "https://github.com/\u{009b}2J";
        let body_preview = "first\u{007f}\nsecond";
        let author = "octo\u{0085}cat";
        let base_ref = "main\u{001b}[2J";
        pull_request.title = title.to_owned();
        pull_request.url = url.to_owned();
        pull_request.body_preview = body_preview.to_owned();
        pull_request.author = Some(author.into());
        pull_request.base_ref = base_ref.into();

        let serialized = serde_json::to_value(&pull_request).expect("pull request serializes");

        assert_eq!(serialized["title"].as_str(), Some(title));
        assert_eq!(serialized["url"].as_str(), Some(url));
        assert_eq!(serialized["body_preview"].as_str(), Some(body_preview));
        assert_eq!(serialized["author"].as_str(), Some(author));
        assert_eq!(serialized["base_ref"].as_str(), Some(base_ref));
    }

    #[test]
    fn terminal_pull_request_state_suppresses_stale_queue_details() {
        let mut pull_request = pull_request(PullRequestState::Merged);
        pull_request.merge_queue = Some(fleet_core::pull_request::MergeQueueEntry {
            position: Some(2),
            phase: MergeQueuePhase::AwaitingChecks,
            eta_secs: None,
            enqueued_at: None,
        });
        let lines = pull_request_details(Some(&pull_request));
        assert_eq!(lines[1], "state: merged");
        assert!(!lines.iter().any(|line| line.starts_with("merge queue:")));
    }

    fn session() -> Session {
        let id = fleet_core::SessionId::new();
        serde_json::from_value(json!({"id": id, "root": id, "depth": 0, "cwd": "/w",
            "harness": {"kind": "codex"}, "permission_mode": "ask", "title": "T",
            "state": {"state": "idle"}, "created_at": 0, "last_active_at": 0}))
        .unwrap()
    }

    fn ask(name: &serde_json::Value, input: &serde_json::Value) -> ApprovalRequest {
        let title = input["command"].as_str().or(name.as_str());
        serde_json::from_value(json!({"id": fleet_core::RequestId::new(),
            "turn": fleet_core::TurnId::new(), "subject": {"kind": "tool", "name": name,
                "tool_kind": "execute", "title": title, "input": input},
            "options": [{"id": "yes", "label": "Allow", "effect": "allow_once"},
                {"id": "no", "label": "Deny", "effect": "deny_once"}]}))
        .unwrap()
    }

    #[test]
    fn a_request_shows_or_names_each_field_above_its_choices() {
        let session = session();
        let (ses, row) = (session.id, Some(&session));
        let files = |no| vec![json!({"path": "src/a.rs", "kind": "update", "diff": "+a"}); no];
        // Tool, input, words in a live view, approve command there, and in the complete text.
        let cases = json!([
            ["Bash", {"command": "make", "cwd": "/tmp", "dangerouslyDisableSandbox": true},
                "command\n  ! Different working folder: \"/tmp\"\n  ! Sandbox off\n  | tool: Bash\n  | make\n  Allow once ", true, true],
            ["Bash", {"command": "x".repeat(2000), "cwd": "/w"},
                "x\n  Not shown: 17 rows\n  No approve command: this text is not complete. All of it: fleet session show ", false, true],
            ["future", {"text": "x".repeat(500)}, "x\"\n  Allow once ", true, true],
            ["shell", {"command": "ls", "id": "a".repeat(50), "kind": "command", "networkApprovalContext": null, "reason": "a b"},
                "\n  | kind: \"command\", networkApprovalContext: null\n  | id: \"aaa", true, true],
            ["apply_patch", {"changes": files(1)}, "\"diff\":\"+a\"", true, true],
            ["apply_patch", {"changes": files(2000)}, "fleet --json ", false, false],
            ["acp", {"! Not shown": "a", "preview": "b"}, "only a part of this request. Look at the files", false, false],
            ["request_permissions", {"fileSystem": {"write": ["/out"]}}, "\n  ! File access: fileSystem: {\"write\":[\"/out\"]}\n  | tool: request_permissions\n  Allow for this turn ", true, true],
            [CLAUDE_EXIT_PLAN, {"plan": "a\n".repeat(40)}, "  | tool: ExitPlanMode\n  | a\n", true, true],
            [CLAUDE_EXIT_PLAN, {"plan": "x".repeat(70_000)}, "fleet --json ", false, false],
            ["Bash", {"command": "界".repeat(60), "cwd": "/w"}, format!("  | {}\n  | {}\n  | cwd: ", "界".repeat(38), "界".repeat(22)), true, true],
        ]);
        for case in cases.as_array().unwrap() {
            let mut request = ask(&case[0], &case[1]);
            let [text, open] = [false, true].map(|open| approval(ses, row, &request, open, None));
            assert!(text.contains(case[2].as_str().unwrap()), "{text}");
            assert_eq!(text.contains(" approve ses_"), case[3] == true, "{text}");
            assert_eq!(open.contains(" approve ses_"), case[4] == true, "{open}");
            assert!(open.contains("  Deny ") && text.contains("  Deny "));
            assert!(text.lines().all(|line| !line.contains(char::is_control)));
            let warnings = open.find("\n  ! ").map_or("", |at| &open[at..]);
            assert!(!warnings.contains("\n  | "), "above the choices: {open}");
            let unknown = approval(ses, None, &request, false, None);
            assert!(unknown.matches("  ! ").count() >= text.matches("  ! ").count());
            assert_eq!(unknown.contains("folder: "), !case[1]["cwd"].is_null());
            for id in ["", "-m", "a b", "a;b", "\u{1b}", &"a".repeat(65)[..]] {
                request.options[0].id = id.into();
                request.options[1].id = id.into();
                let text = approval(ses, row, &request, true, None);
                let deny = format!("fleet session deny {ses} {}", request.id);
                assert!(!text.contains(" approve ses_"), "{text}");
                assert!(text.ends_with(&deny), "{text}");
            }
        }
        // An id and a label can say less than the effect.
        let mut request = ask(&json!("Bash"), &json!({}));
        request.options[0].id = "allow_once".into();
        request.options[0].effect = fleet_core::event::DecisionEffect::AllowAlways;
        for (row, words) in [(row, "Allow for this session"), (None, "Allow always")] {
            let text = approval(ses, row, &request, false, None);
            let want = format!("\n  | Allow\n  {words:<22} fleet session approve ");
            assert!(text.contains(&want), "{text}");
        }
        let mut claude = session.clone();
        claude.harness.kind = fleet_core::model::HarnessKind::Claude;
        let plan = ask(&json!(CLAUDE_EXIT_PLAN), &json!({"plan": "a"}));
        let text = approval(ses, Some(&claude), &plan, false, None);
        assert!(text.contains("\n  | a\n  Implement  ") && text.contains("\n  Keep planning  "));
        let question = json!({"kind": "question", "prompt": "a".repeat(70_000)});
        request.subject = serde_json::from_value(question).unwrap();
        assert!(!approval(ses, row, &request, false, None).contains(" approve ses_"));
        // Each row in which a terminal shows the agent's text has a mark.
        for (at, width) in [40, 80, 200].into_iter().cycle().take(12).enumerate() {
            let bad = "a".repeat(at % 4) + &"  Go".repeat(80) + "\n  Go\u{1b}\u{9b}\u{202e}";
            let mut request = ask(&json!(bad[..150]), &json!({"command": bad, "cwd": bad}));
            request.options.pop();
            request.options[0].label = bad.as_str().into();
            let deny = format!("  {:<22} fleet session deny {ses} {}", "Deny", request.id);
            let ask = json!([{"id": "q", "prompt": bad, "input": {"kind": "text"}}]);
            for (subject, tool) in [
                (json!(request.subject), true),
                (json!({"kind": "plan", "plan": bad}), false),
                (json!({"kind": "question", "prompt": bad}), false),
                (json!({"kind": "questions", "questions": ask}), false),
            ] {
                request.subject = serde_json::from_value(subject).unwrap();
                let text = approval(ses, row, &request, true, Some(width));
                assert_eq!(text.contains(&deny), tool, "{text}");
                assert!(!text.contains(['\u{1b}', '\u{9b}', '\u{202e}']));
                for part in text.lines().flat_map(|line| line.as_bytes().chunks(width)) {
                    let mark = part.starts_with(b"  | ") || part.starts_with(b"  ! D");
                    assert!(mark || !part.contains(&b'G'), "{text}");
                }
            }
        }
        let call = json!({"name": "Bash", "kind": "execute", "title": "\u{1b}", "input": {},
            "status": "running"});
        assert!(!tool(&serde_json::from_value(call).unwrap()).contains(char::is_control));
    }

    #[test]
    fn a_proposed_plan_prints_whole_with_how_to_implement_or_refine_it() {
        let request = ApprovalRequest {
            id: fleet_core::RequestId::new(),
            turn: fleet_core::TurnId::new(),
            item: None,
            subject: ApprovalSubject::Plan {
                plan: "# Clamp\n\n1. Clamp it".into(),
            },
            options: fleet_core::plan::options(),
        };
        let text = approval("ses_1", None, &request, false, None);
        let id = request.id;
        assert!(text.starts_with(&format!("proposed plan [{id}]")), "{text}");
        assert!(
            text.contains("\n  | # Clamp\n  | \n  | 1. Clamp it\n"),
            "{text}"
        );
        assert!(text.contains(&format!("fleet session approve ses_1 {id} implement")));
        assert!(text.contains(&format!("fleet session deny ses_1 {id} keep_planning")));
        assert!(text.ends_with(&format!("fleet session deny ses_1 {id} -m \"...\"")));
    }

    #[test]
    fn a_status_names_its_branch_or_the_one_being_rebased() {
        let on = WorktreeStatus {
            branch: Some("fix/x".into()),
            ..WorktreeStatus::default()
        };
        assert_eq!(status_branch(&on).as_deref(), Some("fix/x"));
        let rebasing = WorktreeStatus {
            rebasing: Some("fix/x".into()),
            ..WorktreeStatus::default()
        };
        assert_eq!(
            status_branch(&rebasing).as_deref(),
            Some("fix/x (rebasing)")
        );
        assert_eq!(status_branch(&WorktreeStatus::default()), None, "detached");
    }

    #[test]
    fn diff_total_is_blank_when_absent_or_without_line_changes() {
        assert_eq!(diff_total(None), "");
        let status = WorktreeStatus {
            diff: Some(DiffStats::default()),
            ..WorktreeStatus::default()
        };
        assert_eq!(diff_total(Some(&status)), "");
    }

    #[test]
    fn diff_renderers_ignore_stale_stats_for_a_missing_checkout() {
        let missing = WorktreeStatus {
            missing: true,
            diff: Some(DiffStats {
                committed: LineDelta {
                    added: 80,
                    removed: 3,
                    files: 2,
                },
                ..DiffStats::default()
            }),
            ..WorktreeStatus::default()
        };
        assert_eq!(diff_total(Some(&missing)), "");
        assert_eq!(diff_detail(Some(&missing)), None);
    }

    #[test]
    fn diff_total_abbreviates_added_and_removed_lines_and_marks_a_lower_bound() {
        let status = WorktreeStatus {
            diff: Some(DiffStats {
                committed: LineDelta {
                    added: 1_234,
                    removed: 31,
                    files: 2,
                },
                uncommitted: LineDelta {
                    added: 1,
                    removed: 2,
                    files: 1,
                },
                ..DiffStats::default()
            }),
            ..WorktreeStatus::default()
        };
        assert_eq!(diff_total(Some(&status)), "+1.2k -33");
        let status = WorktreeStatus {
            diff: Some(DiffStats {
                untracked_capped: true,
                ..status.diff.unwrap()
            }),
            ..WorktreeStatus::default()
        };
        assert_eq!(diff_total(Some(&status)), ">=+1.2k -33");

        let large = WorktreeStatus {
            diff: Some(DiffStats {
                committed: LineDelta {
                    added: u32::MAX,
                    ..LineDelta::default()
                },
                ..DiffStats::default()
            }),
            ..WorktreeStatus::default()
        };
        assert_eq!(diff_total(Some(&large)), "+4.2B");
    }

    #[test]
    fn diff_total_omits_a_zero_side() {
        let added_only = WorktreeStatus {
            diff: Some(DiffStats {
                committed: LineDelta {
                    added: 1_234,
                    files: 1,
                    ..LineDelta::default()
                },
                ..DiffStats::default()
            }),
            ..WorktreeStatus::default()
        };
        assert_eq!(diff_total(Some(&added_only)), "+1.2k");

        let removed_only = WorktreeStatus {
            diff: Some(DiffStats {
                committed: LineDelta {
                    removed: 87,
                    files: 1,
                    ..LineDelta::default()
                },
                ..DiffStats::default()
            }),
            ..WorktreeStatus::default()
        };
        assert_eq!(diff_total(Some(&removed_only)), "-87");
    }

    #[test]
    fn diff_detail_shows_base_split_file_counts_and_capped_untracked_lines() {
        let diff = DiffStats {
            base: "origin/main".into(),
            committed: LineDelta {
                added: 1_234,
                removed: 87,
                files: 9,
            },
            uncommitted: LineDelta {
                added: 12,
                files: 1,
                ..LineDelta::default()
            },
            untracked_capped: true,
        };
        let uncapped = DiffStats {
            untracked_capped: false,
            ..diff.clone()
        };
        let status = |diff| WorktreeStatus {
            diff: Some(diff),
            ..WorktreeStatus::default()
        };
        assert_eq!(
            diff_detail(Some(&status(uncapped))).as_deref(),
            Some("committed +1,234 -87 (9 files) since origin/main; uncommitted +12 (1 file)")
        );
        assert_eq!(
            diff_detail(Some(&status(diff))).as_deref(),
            Some(
                "committed +1,234 -87 (9 files) since origin/main; \
                 uncommitted at least +12 (1 file)"
            )
        );
        let singular = DiffStats {
            committed: LineDelta {
                files: 1,
                ..LineDelta::default()
            },
            uncommitted: LineDelta {
                files: 1,
                ..LineDelta::default()
            },
            ..DiffStats::default()
        };
        assert_eq!(
            diff_detail(Some(&status(singular))).as_deref(),
            Some(
                "committed 0 lines (1 file) since no base found; \
                 uncommitted 0 lines (1 file)"
            )
        );
        assert_eq!(diff_detail(None), None);
    }

    #[test]
    fn detail_counts_group_thousands_and_preserves_zero_file_counts() {
        assert_eq!(grouped_count(1_234), "1,234");
        assert_eq!(grouped_count(12_345), "12,345");
        assert_eq!(grouped_count(999_999), "999,999");
        assert_eq!(grouped_count(1_234_567), "1,234,567");
        let diff = WorktreeStatus {
            diff: Some(DiffStats::default()),
            ..WorktreeStatus::default()
        };
        assert_eq!(
            diff_detail(Some(&diff)).as_deref(),
            Some(
                "committed 0 lines (0 files) since no base found; \
                 uncommitted 0 lines (0 files)"
            )
        );
    }

    #[test]
    fn a_catalog_change_names_the_list_and_how_to_read_it() {
        use fleet_core::ProjectId;
        use fleet_protocol::{Cursor, Epoch, SubscriptionId};

        let line = |catalog| {
            event(&EventEnvelope {
                sub: SubscriptionId(1),
                cursor: Cursor {
                    epoch: Epoch(1),
                    seq: 42,
                },
                body: EventBody::CatalogChanged(catalog),
            })
        };
        assert_eq!(
            line(Catalog::Plugins),
            "#42 catalog changed: plugins (read it again: fleet plugin list)"
        );
        assert_eq!(
            line(Catalog::Endpoints),
            "#42 catalog changed: endpoints (read it again: fleet endpoint list)"
        );
        assert_eq!(
            line(Catalog::ClaudeSettingSources),
            "#42 catalog changed: claude_setting_sources (read it again: fleet harnesses show claude)"
        );
        assert_eq!(
            line(Catalog::Harnesses),
            "#42 catalog changed: harnesses (read it again: fleet harnesses)"
        );
        assert_eq!(
            line(Catalog::Limits),
            "#42 catalog changed: limits (read it again: fleet daemon limits)"
        );
        let project = ProjectId::new();
        assert_eq!(
            line(Catalog::ProjectPlugins { project }),
            format!(
                "#42 catalog changed: project_plugins of {project} \
                 (read it again: fleet project plugins {project})"
            )
        );
        assert_eq!(
            line(Catalog::Unknown),
            "#42 catalog changed (a kind this fleet does not know)"
        );
    }

    #[test]
    fn unverified_candidate_notes() {
        let j = r#"[{"path":"u","prunable":true,"unverified":true},{"path":"p","prunable":true}]"#;
        let rows = candidates(&serde_json::from_str::<Vec<_>>(j).unwrap()).rows;
        assert!(rows[0][4] == "can't be checked" && rows[1][4] == "prunable (checkout missing)");
    }
}
