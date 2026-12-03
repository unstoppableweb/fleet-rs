//! Text helpers for transcript rows. Pure Rust.

use std::hash::{BuildHasher as _, Hash};
use std::path::Path;

use fleet_core::event::{ContentBlock, PlanEntry, PlanStatus};

/// A fixed-seed hash of `value`, for cache keys (stable within a run).
#[must_use]
pub fn hash_of(value: &(impl Hash + ?Sized)) -> u64 {
    std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default()
        .hash_one(value)
}

/// All text blocks of a message joined with blank lines, plus `live` (text
/// streamed since the item's last upsert), plus a note per non-text block.
#[must_use]
pub fn message_text<'a>(content: &'a [ContentBlock], live: &str) -> std::borrow::Cow<'a, str> {
    // The common case, one text block with nothing streaming, borrows.
    if live.is_empty()
        && let [ContentBlock::Text { text }] = content
    {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = String::new();
    for block in content {
        let piece: &str = match block {
            ContentBlock::Text { text } => text,
            ContentBlock::Image { mime, .. } => {
                push_para(&mut out, &format!("[{mime} image]"));
                continue;
            }
            ContentBlock::Resource {
                uri,
                attachment: None,
            } => {
                push_para(&mut out, uri);
                continue;
            }
            // Attached files are drawn as pills under the text, not as text.
            ContentBlock::Resource {
                attachment: Some(_),
                ..
            } => continue,
        };
        if !piece.is_empty() {
            push_para(&mut out, piece);
        }
    }
    // Deltas append to the last text block, so they continue it directly.
    out.push_str(live);
    out.into()
}

fn push_para(out: &mut String, piece: &str) {
    if !out.is_empty() {
        out.push_str("\n\n");
    }
    out.push_str(piece);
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

/// Pretty JSON of a tool input, with a lone string field shown bare (a
/// command line reads better than `{"command": "..."}`), cut to `max_bytes`.
#[must_use]
pub fn input_preview(input: &serde_json::Value, max_bytes: usize) -> String {
    let mut out = match input {
        serde_json::Value::Null => String::new(),
        serde_json::Value::String(s) => s.clone(),
        // A command line reads better bare, whatever else the call carries.
        serde_json::Value::Object(map)
            if matches!(map.get("command"), Some(serde_json::Value::String(_))) =>
        {
            map.get("command")
                .and_then(|c| c.as_str())
                .unwrap_or_default()
                .to_owned()
        }
        serde_json::Value::Object(map) if map.len() == 1 => match map.values().next() {
            Some(serde_json::Value::String(s)) => s.clone(),
            _ => serde_json::to_string_pretty(input).unwrap_or_default(),
        },
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    };
    if out.len() > max_bytes {
        let mut end = max_bytes;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
        out.push('…');
    }
    out
}

/// Most characters of a tool summary kept; the row ellipsizes to its width, so
/// this only bounds what is shaped.
const SUMMARY_CHARS: usize = 400;

/// What a collapsed tool row shows: one line, and how much it left out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolSummary {
    /// The first meaningful line, whitespace runs collapsed to one space and
    /// cut to a bounded length with a trailing `…`. Never contains a newline.
    pub text: String,
    /// Non-empty lines after the one shown ("+N lines").
    pub more_lines: usize,
}

/// The one-line summary of a tool call's `title` for its collapsed row.
///
/// A shell command line is unwrapped from the `<shell> -c "<script>"` wrapper
/// Codex reports (`bash -lc`, `zsh -c`, quoting undone), so the row shows the
/// command itself; for every tool the first non-empty line wins and the rest
/// is counted, not drawn. The full text stays available in the open row.
#[must_use]
pub fn tool_summary(title: &str, shell: bool) -> ToolSummary {
    let script = if shell { unwrap_shell(title) } else { None };
    let script = script.as_deref().unwrap_or(title);
    let mut lines = script.lines().map(str::trim).filter(|l| !l.is_empty());
    let first = lines.next().unwrap_or("");
    let more_lines = lines.count();
    ToolSummary {
        text: collapse_line(first),
        more_lines,
    }
}

/// An MCP tool name `mcp__<server>__<tool>` split at its separators.
fn mcp_parts(name: &str) -> Option<(&str, &str)> {
    let (server, tool) = name.strip_prefix("mcp__")?.split_once("__")?;
    (!server.is_empty() && !tool.is_empty()).then_some((server, tool))
}

/// `tool` without a leading `<server>_` (or `<last word of server>_`), which
/// only restates the server the label already names: `fleet_delegate_output`
/// on server `fleet` is `delegate_output`. Never strips the whole name.
fn strip_server_prefix<'a>(server: &str, tool: &'a str) -> &'a str {
    let last = server.rsplit(['_', '-']).next().unwrap_or(server);
    [server, last]
        .into_iter()
        .filter(|prefix| !prefix.is_empty())
        .find_map(|prefix| {
            let head = tool.get(..prefix.len())?;
            let rest = tool[prefix.len()..].strip_prefix(['_', '-'])?;
            (head.eq_ignore_ascii_case(prefix) && !rest.is_empty()).then_some(rest)
        })
        .unwrap_or(tool)
}

/// The words of an identifier: underscores and hyphens become spaces.
fn words(ident: &str) -> String {
    ident.replace(['_', '-'], " ")
}

/// What a tool row calls the tool: an MCP name `mcp__<server>__<tool>` reads
/// `server · tool words` (a redundant server prefix on the tool dropped,
/// underscores as spaces); any other name is shown as the provider sent it.
#[must_use]
pub fn tool_label(name: &str) -> String {
    match mcp_parts(name) {
        Some((server, tool)) => format!(
            "{} \u{b7} {}",
            words(server),
            words(strip_server_prefix(server, tool))
        ),
        None => name.to_owned(),
    }
}

/// Keys whose string value says the most about an MCP call, best first. A
/// value under one of these is shown bare.
const SALIENT_ARGS: [&str; 12] = [
    "title",
    "name",
    "description",
    "query",
    "prompt",
    "message",
    "text",
    "command",
    "path",
    "file_path",
    "url",
    "pattern",
];

/// A one-line summary of a tool's arguments, empty when it has none worth a
/// line. The most salient string argument is shown bare; otherwise the first
/// scalar one as `key: value` (so an id reads `delegate: 0194…`).
#[must_use]
pub fn args_summary(input: &serde_json::Value) -> String {
    use serde_json::Value;
    let Value::Object(map) = input else {
        return String::new();
    };
    let text = |v: &Value| match v {
        Value::String(s) => collapse_line(s.trim()),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => String::new(),
    };
    for key in SALIENT_ARGS {
        if let Some(value) = map.get(key) {
            let shown = text(value);
            if value.is_string() && !shown.is_empty() {
                return shown;
            }
        }
    }
    map.iter()
        .find_map(|(key, value)| {
            let shown = text(value);
            (!shown.is_empty()).then(|| format!("{key}: {shown}"))
        })
        .unwrap_or_default()
}

/// `detail` with each path under `root` written relative to it: `<root>/`
/// is dropped and a bare `<root>` reads `.`. A file tool's detail is mostly
/// an absolute path inside the session's worktree, whose long prefix says
/// nothing. A `root` of `/` (or empty) leaves `detail` as it is.
#[must_use]
pub fn relative_to(detail: &str, root: &Path) -> String {
    let Some(root) = root.to_str().map(|r| r.trim_end_matches('/')) else {
        return detail.to_owned();
    };
    if root.is_empty() {
        return detail.to_owned();
    }
    if detail == root {
        return ".".to_owned();
    }
    detail.replace(&format!("{root}/"), "")
}

/// A tool row's words: the label, the detail after it, and the raw name when
/// the label is not it (the open row shows it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolWords {
    /// What the row calls the tool.
    pub label: String,
    /// One line after the label; empty when there is nothing to add (the input
    /// has not streamed yet). Never just the label or the raw name again.
    pub detail: ToolSummary,
    /// The provider's name, when `label` differs from it.
    pub raw_name: Option<String>,
}

/// The words of a tool row from the provider's `name`, the call's `title` and
/// its `input`.
///
/// Providers fall back to the tool name as the title while the input has not
/// arrived (or has nothing to summarize); that is not a detail. A detail that
/// only repeats the label or the name is dropped, and an MCP call with no
/// title of its own is summarized from its arguments.
#[must_use]
pub fn tool_words(name: &str, title: &str, input: &serde_json::Value, shell: bool) -> ToolWords {
    if let Some(words) = question_words(name, title, input) {
        return words;
    }
    let label = tool_label(name);
    let mut detail = tool_summary(title, shell);
    if repeats_name(&detail.text, name, &label) {
        detail = ToolSummary {
            text: if mcp_parts(name).is_some() {
                args_summary(input)
            } else if name == "Skill" {
                skill_detail(input)
            } else {
                String::new()
            },
            more_lines: 0,
        };
    }
    let raw_name = (label != name).then(|| name.to_owned());
    ToolWords {
        label,
        detail,
        raw_name,
    }
}

/// A Skill call's `skill` and `args` on one line, for a row whose stored title
/// is still the bare tool name (made before the harness titled these calls).
/// Empty until the input has streamed.
fn skill_detail(input: &serde_json::Value) -> String {
    let Some(skill) = input.get("skill").and_then(serde_json::Value::as_str) else {
        return String::new();
    };
    let args = input
        .get("args")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    collapse_line(&format!("{skill} {args}"))
}

/// The tool names that carry an agent's questions to the person: Claude's
/// `AskUserQuestion` and the record fleet keeps of Codex's
/// `requestUserInput`.
const QUESTION_TOOLS: [&str; 2] = ["AskUserQuestion", "request_user_input"];

/// The words of a question's tool row: `Question` and the first question
/// (with how many more there are), so the transcript keeps a compact record
/// of what was asked; the open row shows the exact name, the input and the
/// answer. `None` for any other tool.
fn question_words(name: &str, title: &str, input: &serde_json::Value) -> Option<ToolWords> {
    if !QUESTION_TOOLS.contains(&name) {
        return None;
    }
    // Claude: `{"questions": [{"question": ...}, ...]}`. Codex's record: the
    // questions as text (`1. ...` per question when several), titled with
    // the first.
    let (first, count) = match input.get("questions") {
        Some(serde_json::Value::Array(list)) => (
            list.first()
                .and_then(|q| q.get("question"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or(title)
                .to_owned(),
            list.len(),
        ),
        Some(serde_json::Value::String(text)) => (
            title.to_owned(),
            text.lines()
                .filter(|l| {
                    l.split_once(". ").is_some_and(|(n, _)| {
                        !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())
                    })
                })
                .count()
                .max(1),
        ),
        _ => (title.to_owned(), 1),
    };
    let mut text = collapse_line(first.trim());
    if count > 1 {
        text = format!("{text} (+{} more)", count - 1);
    }
    Some(ToolWords {
        label: "Question".to_owned(),
        detail: ToolSummary {
            text,
            more_lines: 0,
        },
        raw_name: Some(name.to_owned()),
    })
}

/// Whether `detail` says nothing the row's `name` and `label` do not (an empty
/// detail counts: there is nothing to show).
fn repeats_name(detail: &str, name: &str, label: &str) -> bool {
    let detail = detail.trim();
    detail.is_empty()
        || detail.eq_ignore_ascii_case(name.trim())
        || detail.eq_ignore_ascii_case(label.trim())
}

/// `line` with each whitespace run turned into one space, cut to
/// [`SUMMARY_CHARS`] characters (marked with `…`).
fn collapse_line(line: &str) -> String {
    let mut out = String::with_capacity(line.len().min(SUMMARY_CHARS * 2));
    let mut chars = 0;
    for word in line.split_whitespace() {
        if !out.is_empty() {
            out.push(' ');
            chars += 1;
        }
        for c in word.chars() {
            if chars == SUMMARY_CHARS {
                out.push('…');
                return out;
            }
            out.push(c);
            chars += 1;
        }
    }
    out
}

/// The script of `<shell> <flags>c <script>`, unquoted, when `command` is one.
fn unwrap_shell(command: &str) -> Option<String> {
    let command = command.trim_start();
    let (program, rest) = command.split_once(char::is_whitespace)?;
    let name = program.rsplit('/').next().unwrap_or(program);
    if !matches!(name, "sh" | "bash" | "zsh" | "dash" | "ksh" | "fish") {
        return None;
    }
    // Flags up to and including the one carrying `c` (`-c`, `-lc`, `-ilc`).
    let mut rest = rest.trim_start();
    loop {
        let (flag, after) = rest.split_once(char::is_whitespace)?;
        let letters = flag.strip_prefix('-')?;
        if letters.is_empty() || !letters.bytes().all(|b| b.is_ascii_lowercase()) {
            return None;
        }
        rest = after.trim_start();
        if letters.contains('c') {
            break;
        }
    }
    (!rest.is_empty()).then(|| unquote(rest))
}

/// `arg` without one level of shell quoting, as far as it is quoted.
fn unquote(arg: &str) -> String {
    let arg = arg.trim_end();
    let quoted = |q: char| arg.strip_prefix(q).and_then(|a| a.strip_suffix(q));
    if let Some(inner) = quoted('"') {
        // Inside double quotes only these four are escaped.
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\\'
                && let Some(&next) = chars.peek()
                && matches!(next, '"' | '\\' | '$' | '`')
            {
                out.push(next);
                chars.next();
            } else {
                out.push(c);
            }
        }
        out
    } else if let Some(inner) = quoted('\'') {
        // `'\''` is a quote written between two quoted runs.
        inner.replace("'\\''", "'")
    } else {
        arg.to_owned()
    }
}

/// The one-line preview of reasoning text: its first non-empty line with
/// whitespace runs collapsed, bounded like a tool summary. A line that is one
/// bold run (`**Checking the tests**`, the heading Codex starts each summary
/// part with) loses the markers. Empty when the text has no visible line.
#[must_use]
pub fn reasoning_preview(text: &str) -> String {
    let Some(line) = text.lines().map(str::trim).find(|l| !l.is_empty()) else {
        return String::new();
    };
    let line = line
        .strip_prefix("**")
        .and_then(|l| l.strip_suffix("**"))
        .filter(|inner| !inner.trim().is_empty() && !inner.contains("**"))
        .unwrap_or(line);
    collapse_line(line)
}

/// `(done, total)` of a plan.
#[must_use]
pub fn plan_progress(entries: &[PlanEntry]) -> (usize, usize) {
    let done = entries
        .iter()
        .filter(|e| e.status == PlanStatus::Completed)
        .count();
    (done, entries.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_under_the_root_read_relative_to_it() {
        let root = Path::new("/Users/me/.fleet/worktrees/app/fix-x");
        assert_eq!(
            relative_to("/Users/me/.fleet/worktrees/app/fix-x/src/main.rs", root),
            "src/main.rs"
        );
        assert_eq!(
            relative_to("/Users/me/.fleet/worktrees/app/fix-x", root),
            "."
        );
        assert_eq!(
            relative_to(
                "needle in /Users/me/.fleet/worktrees/app/fix-x/crates",
                Path::new("/Users/me/.fleet/worktrees/app/fix-x/")
            ),
            "needle in crates"
        );
        // A sibling that merely shares the prefix, and paths elsewhere, stay.
        assert_eq!(
            relative_to("/Users/me/.fleet/worktrees/app/fix-x2/a.rs", root),
            "/Users/me/.fleet/worktrees/app/fix-x2/a.rs"
        );
        assert_eq!(relative_to("/etc/hosts", root), "/etc/hosts");
        assert_eq!(relative_to("/etc/hosts", Path::new("/")), "/etc/hosts");
    }

    #[test]
    fn clamps_by_lines_and_reports_the_rest() {
        let text = "a\nb\nc\nd\ne";
        assert_eq!(clamp_lines(text, 3, 1000), ("a\nb\nc", 2));
        assert_eq!(clamp_lines(text, 10, 1000), (text, 0));
        assert_eq!(clamp_lines("", 3, 10), ("", 0));
    }

    #[test]
    fn clamps_by_bytes_on_a_char_boundary() {
        let text = "ééééé";
        let (kept, hidden) = clamp_lines(text, 10, 5);
        assert_eq!(kept, "éé");
        assert_eq!(hidden, 1);
    }

    #[test]
    fn message_text_joins_blocks_and_appends_live_text() {
        let blocks = [
            ContentBlock::Text { text: "one".into() },
            ContentBlock::Text { text: "two".into() },
        ];
        assert_eq!(message_text(&blocks, " more"), "one\n\ntwo more");
        assert_eq!(message_text(&[], "x"), "x");
        let one = [ContentBlock::Text {
            text: "solo".into(),
        }];
        assert!(matches!(
            message_text(&one, ""),
            std::borrow::Cow::Borrowed("solo")
        ));
    }

    #[test]
    fn single_string_inputs_are_shown_bare() {
        let v = serde_json::json!({"command": "ls -la"});
        assert_eq!(input_preview(&v, 100), "ls -la");
        let v = serde_json::json!({"a": 1, "b": 2});
        assert!(input_preview(&v, 100).contains("\"a\": 1"));
        let v = serde_json::json!({"command": "make", "description": "build"});
        assert_eq!(input_preview(&v, 100), "make");
        let long = serde_json::json!({"command": "x".repeat(50)});
        assert!(input_preview(&long, 10).ends_with('…'));
    }

    #[test]
    fn a_plain_command_is_its_own_summary() {
        let s = tool_summary("cargo test -p fleet-gui", true);
        assert_eq!(s.text, "cargo test -p fleet-gui");
        assert_eq!(s.more_lines, 0);
    }

    #[test]
    fn a_zsh_wrapper_is_unwrapped_to_the_first_script_line() {
        let cmd = "/bin/zsh -c \"python3 - <<'PY_04R_REPORT'\nfrom pathlib import Path\ncontent = 1\nPY_04R_REPORT\"";
        let s = tool_summary(cmd, true);
        assert_eq!(s.text, "python3 - <<'PY_04R_REPORT'");
        assert_eq!(s.more_lines, 3);
    }

    #[test]
    fn bash_login_flags_and_single_quotes_are_unwrapped() {
        assert_eq!(
            tool_summary("bash -lc 'git status --short'", true).text,
            "git status --short"
        );
        assert_eq!(
            tool_summary("/usr/bin/bash -ilc \"ls -la\"", true).text,
            "ls -la"
        );
        // A quote written as `'\''` inside single quotes.
        assert_eq!(
            tool_summary(r"sh -c 'echo '\''hi'\'''", true).text,
            "echo 'hi'"
        );
    }

    #[test]
    fn double_quote_escapes_are_undone() {
        let s = tool_summary(r#"zsh -c "echo \"a b\" \$HOME \\ \n""#, true);
        assert_eq!(s.text, r#"echo "a b" $HOME \ \n"#);
    }

    #[test]
    fn only_shells_with_a_command_flag_are_unwrapped() {
        for cmd in [
            "python3 -c \"print(1)\"",
            "bash script.sh",
            "bash -x \"ls\"",
            "/bin/zsh -c",
            "zsh",
        ] {
            assert_eq!(tool_summary(cmd, true).text, cmd, "{cmd}");
        }
        // Not a shell tool: left alone.
        assert_eq!(tool_summary("bash -c \"ls\"", false).text, "bash -c \"ls\"");
    }

    #[test]
    fn crlf_blank_leading_lines_and_runs_of_space_collapse() {
        let s = tool_summary("\r\n\n  echo   a\t\tb \r\n\r\nnext\r\nlast\r\n", true);
        assert_eq!(s.text, "echo a b");
        assert_eq!(s.more_lines, 2);
        let s = tool_summary("zsh -lc \"\n\n  ls \r\n pwd\"", true);
        assert_eq!(s.text, "ls");
        assert_eq!(s.more_lines, 1);
    }

    #[test]
    fn other_tools_are_one_line_too() {
        let s = tool_summary("src/a.rs\nsrc/b.rs", false);
        assert_eq!(s.text, "src/a.rs");
        assert_eq!(s.more_lines, 1);
        assert_eq!(tool_summary("", true).text, "");
    }

    #[test]
    fn a_very_long_line_is_bounded() {
        let s = tool_summary(&"x".repeat(100_000), true);
        assert_eq!(s.text.chars().count(), SUMMARY_CHARS + 1);
        assert!(s.text.ends_with('…'));
        let s = tool_summary(&"word ".repeat(10_000), true);
        assert!(s.text.ends_with('…'));
        assert!(s.text.chars().count() <= SUMMARY_CHARS + 1);
    }

    #[test]
    fn non_ascii_is_cut_on_character_boundaries() {
        let s = tool_summary(&"é".repeat(1_000), true);
        assert_eq!(s.text.chars().count(), SUMMARY_CHARS + 1);
        let s = tool_summary("bash -lc \"echo 日本語 ✓\nnext\"", true);
        assert_eq!(s.text, "echo 日本語 ✓");
        assert_eq!(s.more_lines, 1);
    }

    #[test]
    fn mcp_names_read_as_server_and_words() {
        assert_eq!(
            tool_label("mcp__fleet__fleet_delegate_output"),
            "fleet \u{b7} delegate output"
        );
        assert_eq!(
            tool_label("mcp__github__list_issues"),
            "github \u{b7} list issues"
        );
        // The last word of the server restates it too.
        assert_eq!(
            tool_label("mcp__claude_ai_Slack__slack_send_message"),
            "claude ai Slack \u{b7} send message"
        );
        // A tool that is only the prefix is not emptied.
        assert_eq!(tool_label("mcp__fleet__fleet"), "fleet \u{b7} fleet");
        assert_eq!(
            tool_label("mcp__my-server__do-thing"),
            "my server \u{b7} do thing"
        );
    }

    #[test]
    fn other_names_and_malformed_mcp_names_are_left_alone() {
        for name in [
            "Bash",
            "Read",
            "mcp__",
            "mcp__fleet",
            "mcp____x",
            "mcp__x__",
        ] {
            assert_eq!(tool_label(name), name);
        }
    }

    #[test]
    fn args_summary_prefers_the_salient_string() {
        let v = serde_json::json!({"delegate": "0194-aa", "title": "Review the diff"});
        assert_eq!(args_summary(&v), "Review the diff");
        let v = serde_json::json!({"delegate": "0194-aa"});
        assert_eq!(args_summary(&v), "delegate: 0194-aa");
        let v = serde_json::json!({"limit": 5, "nested": {"a": 1}});
        assert_eq!(args_summary(&v), "limit: 5");
        let v = serde_json::json!({"prompt": "line one\nline two"});
        assert_eq!(args_summary(&v), "line one line two");
        assert_eq!(args_summary(&serde_json::Value::Null), "");
        assert_eq!(args_summary(&serde_json::json!({})), "");
        assert_eq!(args_summary(&serde_json::json!({"title": "  "})), "");
    }

    #[test]
    fn an_mcp_row_shows_arguments_never_its_name_twice() {
        let name = "mcp__fleet__fleet_delegate_output";
        let input = serde_json::json!({"delegate": "0194-aa"});
        let w = tool_words(name, name, &input, false);
        assert_eq!(w.label, "fleet \u{b7} delegate output");
        assert_eq!(w.detail.text, "delegate: 0194-aa");
        assert_eq!(w.raw_name.as_deref(), Some(name));
        // No input yet: nothing to say, still not the name.
        let w = tool_words(name, name, &serde_json::Value::Null, false);
        assert_eq!(w.detail.text, "");
    }

    #[test]
    fn a_detail_never_repeats_the_label() {
        let null = serde_json::Value::Null;
        // Input not streamed: the harness titles the call with its name.
        let w = tool_words("Bash", "Bash", &null, true);
        assert_eq!((w.label.as_str(), w.detail.text.as_str()), ("Bash", ""));
        assert_eq!(w.raw_name, None);
        // Case and padding do not make it new information.
        assert_eq!(tool_words("Grep", " grep ", &null, false).detail.text, "");
        // A real title is kept.
        let input = serde_json::json!({"command": "cargo test"});
        let w = tool_words("Bash", "cargo test", &input, true);
        assert_eq!(w.detail.text, "cargo test");
        // A title that restates the label of an MCP call is dropped too.
        let w = tool_words(
            "mcp__fleet__fleet_status",
            "fleet \u{b7} status",
            &null,
            false,
        );
        assert_eq!(w.detail.text, "");
        // An MCP call whose harness gave a real title keeps it.
        let w = tool_words("mcp__x__y", "Look it up", &null, false);
        assert_eq!(w.detail.text, "Look it up");
    }

    #[test]
    fn a_skill_row_names_its_skill_even_when_stored_as_the_tool_name() {
        // An item stored before the harness titled Skill calls: its input names the skill.
        let input = serde_json::json!({"skill": "ud-git:open-pr", "args": "--draft"});
        let w = tool_words("Skill", "Skill", &input, false);
        assert_eq!(
            (w.label.as_str(), w.detail.text.as_str()),
            ("Skill", "ud-git:open-pr --draft")
        );
        assert_eq!(w.raw_name, None);
        let null = serde_json::Value::Null;
        assert_eq!(tool_words("Skill", "Skill", &null, false).detail.text, "");
        // A title the harness gave is kept as it is.
        let w = tool_words("Skill", "commit-messages", &input, false);
        assert_eq!(w.detail.text, "commit-messages");
    }

    #[test]
    fn reasoning_preview_is_the_first_visible_line() {
        assert_eq!(reasoning_preview(""), "");
        assert_eq!(reasoning_preview("\n  \n"), "");
        assert_eq!(
            reasoning_preview("\n\nI'm counting   multiples.\nThen more."),
            "I'm counting multiples."
        );
        // Codex's summary heading loses its bold markers; other emphasis stays.
        assert_eq!(
            reasoning_preview("**Calculating the overlap**\n\nbody"),
            "Calculating the overlap"
        );
        assert_eq!(reasoning_preview("**a** and **b**"), "**a** and **b**");
        assert_eq!(reasoning_preview("****"), "****");
        let long = "x".repeat(10_000);
        assert!(reasoning_preview(&long).chars().count() <= SUMMARY_CHARS + 1);
    }

    #[test]
    fn question_tools_read_as_the_question_asked() {
        let claude = serde_json::json!({"questions": [
            {"question": "Which planet is closest to the Sun?"},
            {"question": "Which colors?"}
        ]});
        let w = tool_words("AskUserQuestion", "AskUserQuestion", &claude, false);
        assert_eq!(w.label, "Question");
        assert_eq!(
            w.detail.text,
            "Which planet is closest to the Sun? (+1 more)"
        );
        assert_eq!(w.raw_name.as_deref(), Some("AskUserQuestion"));
        let codex =
            serde_json::json!({"questions": "1. [Planet] Which planet?\n   1) Venus\n2. Name?"});
        let w = tool_words("request_user_input", "Which planet?", &codex, false);
        assert_eq!(w.detail.text, "Which planet? (+1 more)");
        let one = serde_json::json!({"questions": "[Planet] Which planet?\n   1) Venus"});
        let w = tool_words("request_user_input", "Which planet?", &one, false);
        assert_eq!(w.detail.text, "Which planet?");
    }
}
