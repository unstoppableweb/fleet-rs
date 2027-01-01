//! The text of an approval request, for each program that shows one.
//!
//! A person must see what they allow. [`approval_text`] shows each field of a
//! request or names it as not shown, and removes the choices that allow what
//! the text does not tell.

use std::path::Path;

use crate::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, Decision, DecisionEffect, ToolKind,
};
use crate::plan::{self, PlanAnswer};
use crate::question::{self, Reply};

/// The tool Claude asks permission for to leave plan mode with a plan.
pub const CLAUDE_EXIT_PLAN: &str = "ExitPlanMode";

/// The plan an approval proposes: a Codex proposal (`ApprovalSubject::Plan`),
/// or Claude's `ExitPlanMode` asking to leave plan mode with one (its input's
/// `plan`). Both get the plan card.
#[must_use]
pub fn proposed_plan(request: &ApprovalRequest) -> Option<&str> {
    match &request.subject {
        ApprovalSubject::Plan { plan } => Some(plan),
        ApprovalSubject::Tool { name, input, .. } if name == CLAUDE_EXIT_PLAN => {
            input.get("plan").and_then(serde_json::Value::as_str)
        }
        _ => None,
    }
}

/// The code of the notice item that keeps what the person answered in the app.
pub const PERSON_ANSWER: &str = "person_answer";

/// What the person answered, for the history: the question or the plan on the first line, then
/// the answer. A secret answer reads as [`question::HIDDEN`]. `None` for a permission, and when
/// nothing was said (closed, cancelled).
#[must_use]
pub fn answer_text(request: &ApprovalRequest, decision: &Decision) -> Option<String> {
    let (asked, said) = if let (Some((_, questions)), Decision::Answers { answers }) =
        (request.subject.questions(), decision)
    {
        answers
            .iter()
            .find(|a| matches!(a.reply, Reply::Given { .. }))?;
        // The app draws it as Markdown: two spaces before a line break keep the break.
        let all = question::pairs(questions, answers, false, "  \n");
        match questions {
            [one] => {
                let said = all.strip_prefix(one.prompt.trim())?.trim_start();
                (one.prompt.clone(), said.to_owned())
            }
            many => (format!("{} questions", many.len()), all),
        }
    } else {
        let title = plan::title(proposed_plan(request)?).unwrap_or_default();
        let said = match plan::read(decision) {
            PlanAnswer::Implement => "Yes, implement this plan".to_owned(),
            PlanAnswer::KeepPlanning { feedback } => {
                feedback.unwrap_or_else(|| "No, keep planning".to_owned())
            }
            PlanAnswer::Withdrawn => return None,
        };
        (format!("{} {title}", plan::QUESTION), said)
    };
    let asked: Vec<&str> = asked.split_whitespace().collect();
    Some(format!("{}\n{said}", asked.join(" ")))
}

/// The text of a file or a prompt, by the exact names of each tool of our adapters: the closed
/// card may cut it and keep Allow. Every other field is shown, or named without Allow.
fn long_text(tool: &str, key: &str) -> bool {
    "MultiEdit.edits MultiEdit.old_string MultiEdit.new_string NotebookEdit.new_source Task.prompt \
     Write.content Edit.old_string Edit.new_string Agent.prompt apply_patch.diff write_file.Content"
        .split(' ')
        .any(|name| name.split_once('.') == Some((tool, key)))
}

/// What a person reads before they answer a request.
#[derive(Debug, Default)]
pub struct ApprovalText {
    /// The tool, the title of a plan, or the prompt of a question.
    pub name: String,
    /// What the tool wants to do.
    pub detail: String,
    /// The plan, if the request proposes one.
    pub plan: Option<String>,
    /// The choices that this text permits.
    pub options: Vec<ApprovalOption>,
    /// The title, the paths and the files.
    pub targets: String,
    /// Whether the size limit cut the text.
    pub limited: bool,
    /// Whether the open text shows more.
    pub more: bool,
    /// The command, or the input if it is one text.
    pub main: String,
    /// Wider access and names of fields that are not shown, one on each line.
    pub warnings: String,
    /// The other fields, one on each line.
    pub fields: String,
    unseen: Vec<(String, String)>,
    /// How much is not shown.
    pub hidden: Option<String>,
}

/// `raw` with its control characters and hidden marks as visible text, but the
/// characters of `keep` as they are.
#[must_use]
pub fn escape(raw: &str, keep: &str) -> String {
    let keep = |ch: char| keep.contains(ch);
    let mut out = String::with_capacity(raw.len());
    for piece in raw.split_inclusive(keep) {
        let body = piece.strip_suffix(keep).unwrap_or(piece);
        out.extend(body.escape_debug());
        out.push_str(&piece[body.len()..]);
    }
    out
}

/// The text of `request` for a session that works in `cwd`. `open` asks for the complete text,
/// up to a limit; the closed text is short and names what it leaves out.
#[must_use]
pub fn approval_text(
    request: &ApprovalRequest,
    cwd: &Path,
    open: bool,
    codex: bool,
) -> ApprovalText {
    use DecisionEffect::{AllowAlways, AllowOnce, DenyAlways, DenyOnce};
    use serde_json::Value;
    use std::fmt::Write as _;
    const FILE_LIST: usize = 0;
    const PLAN: usize = usize::MAX - 1;
    const SHORT_FIELD: usize = 200;
    const LINE: &str = "\"'\\";
    const COMMAND: &str = "\"'\\\n\t";
    const PROSE: &str = "\"'\\\n\t\u{fe0f}";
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
    let heading = plan.and_then(crate::plan::title).unwrap_or("");
    let heading = if heading.len() <= 80 { heading } else { "" };
    text.name = plan.map_or_else(|| escape(name, keep), |_| escape(heading, PROSE));
    text.plan = plan.map(|body| escape(body, PROSE));
    text.options.clone_from(&request.options);
    // What the closed card only names comes first in the open one: a short value must fit there.
    let named = |key: &str, value: &Value| {
        let raw = value.as_str().map_or(value.to_string(), str::to_owned);
        let size = int(raw.chars().count() as u64);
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
            let file = ["oldText", "newText"].contains(&key.as_str());
            let words = match (key.as_str(), value) {
                ("type", Value::String(_)) => continue,
                ("path" | "kind" | "movePath", _) if said && name != "MultiEdit" => continue,
                (_, Value::String(raw)) if file || long_text(name, key) => {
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
                        let listed = listed && (name == "apply_patch" || key == "contentInRequest");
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
        let count = |no| plural(u32::try_from(no).unwrap_or(u32::MAX), "file");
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
        let count = int(hidden as u64);
        let suffix = if hidden == 1 { "" } else { "s" };
        let limit = ". The complete text cannot be shown here.";
        let more = if text.limited { limit } else { "" };
        text.hidden = Some(format!("Not shown: {count} character{suffix}{more}"));
    }
    text
}

/// `1234567` -> `"1,234,567"`.
#[must_use]
pub fn int(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// The first `max_lines` lines of `text` (and at most `max_bytes`, cut on a
/// character boundary), with how many lines were left out.
#[must_use]
pub fn clamp_lines(text: &str, max_lines: usize, max_bytes: usize) -> (&str, usize) {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut seen = 0;
    for (ix, byte) in text.as_bytes()[..end].iter().enumerate() {
        if *byte == b'\n' {
            seen += 1;
            if seen == max_lines {
                end = ix;
                break;
            }
        }
    }
    let kept = &text[..end];
    let hidden = if end < text.len() {
        text[end..].lines().filter(|l| !l.is_empty()).count().max(1)
    } else {
        0
    };
    (kept, hidden)
}

/// `"1 delegate"`, `"3 delegates"`.
#[must_use]
pub fn plural(n: u32, noun: &str) -> String {
    let s = if n == 1 { "" } else { "s" };
    format!("{} {noun}{s}", int(u64::from(n)))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{ItemId, RequestId, TurnId};
    use sample::approval_with;

    mod sample {
        use super::{ApprovalOption, ApprovalRequest, ApprovalSubject};
        use super::{DecisionEffect, RequestId, ToolKind, TurnId};

        /// A pending approval to run `command`, with the usual four choices.
        pub(super) fn approval_for(command: &str) -> ApprovalRequest {
            approval_with(serde_json::json!({ "command": command, "description": "Run the build" }))
        }

        pub(super) fn changes(count: usize) -> serde_json::Value {
            let files: Vec<_> = (0..count).map(|index| serde_json::json!({
                "kind": "edit", "path": format!("src/file{index}.rs"), "diff": "+    build();\n".repeat(90)
            })).collect();
            serde_json::json!({"changes": files})
        }

        pub(super) fn approval_with(input: serde_json::Value) -> ApprovalRequest {
            use ToolKind::{Edit, Execute};
            let command = input["command"].as_str().unwrap_or("Run the build");
            let edit = ["Write", "apply_patch"][usize::from(input["changes"].is_array())];
            let files = input["changes"].is_array() || input["file_path"].is_string();
            ApprovalRequest {
                id: RequestId::new(),
                turn: TurnId::new(),
                item: None,
                subject: ApprovalSubject::Tool {
                    name: if files { edit } else { "Bash" }.into(),
                    tool_kind: if files { Edit } else { Execute },
                    title: command.into(),
                    input,
                },
                options: vec![
                    ApprovalOption {
                        id: "allow_once".into(),
                        label: "Allow once".into(),
                        effect: DecisionEffect::AllowOnce,
                    },
                    ApprovalOption {
                        id: "allow_always".into(),
                        label: "Always allow".into(),
                        effect: DecisionEffect::AllowAlways,
                    },
                    ApprovalOption {
                        id: "deny".into(),
                        label: "Deny".into(),
                        effect: DecisionEffect::DenyOnce,
                    },
                ],
            }
        }
    }

    fn plan() -> ApprovalRequest {
        ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: Some(ItemId::new()),
            subject: ApprovalSubject::Plan { plan: "# P".into() },
            options: crate::plan::options(),
        }
    }

    fn tool() -> ApprovalRequest {
        sample::approval_for("cargo build")
    }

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
        let edit = json!([{"type":"diff","path":"a","newText":"b\n".repeat(600)}]);
        let text = show(&approval_with(json!({"contentInRequest":edit})), false);
        assert!(text.targets.contains("File a (newText, 600 lines)"));
        assert!(text.warnings.is_empty() && text.options.len() == 3);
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
}
