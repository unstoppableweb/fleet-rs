//! Synthetic transcripts: what the demo daemon serves, what the headless
//! screenshots show and what the benchmark scrolls. Also the builders the unit
//! tests share.
//!
//! Content is generic (no real paths, names or secrets).

use fleet_client::{SubscriptionItem, TranscriptModel};
use fleet_core::commands::{
    CommandInfo, CommandKind, CommandReport, CommandSyntax, SessionCommands,
};
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, ContentBlock, DecisionEffect, Delta,
    EventKind, Item, ItemBody, PlanEntry, PlanStatus, Role, SessionEvent, ToolCall, ToolKind,
    ToolStatus,
};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Session, SessionState,
};
use fleet_core::scheduled::ScheduledClient;
use fleet_core::source::{MessageSource, SentSource};
use fleet_core::{ItemId, RequestId, SessionId, Timestamp, TurnId};
use fleet_protocol::{
    Cursor, DeltaBatch, DeltaEntry, Epoch, EventBody, EventEnvelope, SubscriptionId,
};

/// A bare session row for `id` (tests and the headless harness).
#[must_use]
pub fn session(id: SessionId) -> Session {
    Session {
        pinned: false,
        background: Vec::new(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        id,
        parent: None,
        root: id,
        depth: 0,
        project_id: None,
        worktree_id: None,
        cwd: "/work/demo".into(),
        harness: HarnessRef::new(HarnessKind::Fake),
        model: None,
        reasoning_effort: None,
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "sample".into(),
        state: SessionState::Idle,
        native: NativeRef::default(),
        created_at: Timestamp(1),
        last_active_at: Timestamp(1),
        tab_order: 1,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

/// A model over `items` (oldest first) with `before` as the older-history
/// cursor, for a fresh session id.
#[must_use]
pub fn model(items: Vec<Item>, before: Option<String>) -> TranscriptModel {
    model_for(SessionId::new(), items, before)
}

/// As [`model`], for session `id`.
#[must_use]
pub fn model_for(id: SessionId, items: Vec<Item>, before: Option<String>) -> TranscriptModel {
    model_in(id, SessionState::Idle, items, before)
}

/// As [`model_for`], with the session in `state` (a running session's last
/// turn is live, so it does not collapse).
#[must_use]
pub fn model_in(
    id: SessionId,
    state: SessionState,
    items: Vec<Item>,
    before: Option<String>,
) -> TranscriptModel {
    let mut session = session(id);
    session.state = state;
    TranscriptModel::new(session, items, before, 0).with_window(usize::MAX)
}

fn item(body: ItemBody) -> Item {
    Item {
        id: ItemId::new(),
        turn: None,
        body,
        native_id: None,
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

/// A user message.
#[must_use]
pub fn user(text: &str) -> Item {
    message(Role::User, text)
}

/// A user message of several text blocks.
#[must_use]
pub fn user_blocks(texts: &[&str]) -> Item {
    let block = |&text: &&str| ContentBlock::Text { text: text.into() };
    item(ItemBody::Message {
        role: Role::User,
        content: texts.iter().map(block).collect(),
    })
}

/// A user message the daemon says came from `source` (with `label`).
#[must_use]
pub fn user_from(text: &str, source: MessageSource, label: Option<&str>) -> Item {
    let mut item = user(text);
    item.source = Some(SentSource {
        source,
        label: label.map(Into::into),
    });
    item
}

/// A reply the agent sent with `fleet_send_focused_response`.
#[must_use]
pub fn focused(text: &str) -> Item {
    item(ItemBody::FocusedResponse { text: text.into() })
}

/// A Focus Mode conversation: the person's own messages, one message from
/// each other kind of sender (`peer` is the session named as the sender),
/// the agent's working rows, its focused responses and their raw tool calls
/// (which no view shows).
#[must_use]
pub fn focus_mode(peer: Option<SessionId>) -> Vec<Item> {
    let call = || {
        tool(
            ToolKind::Fleet,
            "mcp__fleet__fleet_send_focused_response",
            "fleet_send_focused_response",
            ToolStatus::Completed,
            Some("{\"ok\":true}"),
        )
    };
    vec![
        user_from(
            "Check why the nightly build fails and tell me what you find.",
            MessageSource::Gui,
            None,
        ),
        tool(
            ToolKind::Execute,
            "Bash",
            "cargo build --release",
            ToolStatus::Failed,
            Some("error[E0432]: unresolved import `crate::cache`"),
        ),
        assistant("The import moved in the last refactor. I will fix the path."),
        call(),
        focused(
            "The nightly build fails because `crate::cache` moved to `crate::store::cache`.\n\n\
             - I fixed the import in `src/sync.rs`.\n- The release build passes now.",
        ),
        user_from(
            "Status of the release branch?",
            MessageSource::Cli { session: None },
            None,
        ),
        user_from(
            "Task 41 moved to In Review.",
            MessageSource::Cli { session: None },
            Some("fleet board"),
        ),
        user_from(
            "Run the lint step too.",
            MessageSource::Cli { session: peer },
            None,
        ),
        user_from(
            "Rebase when main is green.",
            MessageSource::Mcp { session: None },
            None,
        ),
        user_from("Any news?", MessageSource::Remote, None),
        user_from(
            "Daily check: is CI green?",
            MessageSource::Scheduled {
                by_person: true,
                client: Some(ScheduledClient::Cli),
            },
            None,
        ),
        user_from(
            "Remind me to review the release notes.",
            MessageSource::Scheduled {
                by_person: true,
                client: Some(ScheduledClient::Gui),
            },
            None,
        ),
        user_from(
            "I changed the shared schema.",
            MessageSource::Agent { from: peer },
            None,
        ),
        user_from(
            "Port the retry fix.",
            MessageSource::Parent { from: peer },
            None,
        ),
        user_from(
            "Done: 3 files changed.",
            MessageSource::Delegate { child: peer },
            None,
        ),
        user_from("Continue where you stopped.", MessageSource::Fleet, None),
        assistant("CI is green and the lint step passes."),
        user_from(
            "Thanks. Open the PR when it is ready.",
            MessageSource::Gui,
            None,
        ),
        call(),
        focused("PR opened. **CI is green.**"),
    ]
}

/// The item that keeps an answer the person gave in the app.
#[must_use]
pub fn person_answer(asked: &str, said: &str) -> Item {
    let text = format!("{asked}\n{said}");
    let code = fleet_core::approval::PERSON_ANSWER;
    let mut item = notice(fleet_core::event::Severity::Info, code, &text);
    item.source = Some(SentSource::of(MessageSource::Gui));
    item
}

/// An assistant message (markdown).
#[must_use]
pub fn assistant(text: &str) -> Item {
    message(Role::Assistant, text)
}

/// A system message.
#[must_use]
pub fn system(text: &str) -> Item {
    message(Role::System, text)
}

fn message(role: Role, text: &str) -> Item {
    item(ItemBody::Message {
        role,
        content: vec![ContentBlock::Text { text: text.into() }],
    })
}

/// The row a turn that did not complete leaves in the transcript.
#[must_use]
pub fn turn_end(outcome: fleet_core::event::TurnOutcome) -> Item {
    item(ItemBody::TurnEnd(outcome))
}

/// The row an error or warning notice leaves in the transcript.
#[must_use]
pub fn notice(severity: fleet_core::event::Severity, code: &str, message: &str) -> Item {
    item(ItemBody::Notice(fleet_core::event::Notice {
        severity,
        code: code.into(),
        message: message.into(),
        limit: None,
        compaction: None,
    }))
}

/// A reasoning item.
#[must_use]
pub fn reasoning(text: &str) -> Item {
    item(ItemBody::Reasoning { text: text.into() })
}

/// Thinking rows as the harnesses leave them: Claude's summarized thinking,
/// Codex's summary with its bold heading, two in a row that the provider did
/// not share (stores hold many from before fleet asked for summaries), and
/// last an empty one that is still streaming. Oldest first.
#[must_use]
pub fn thinking() -> Vec<Item> {
    vec![
        user("How many positive integers below 200 are divisible by 3 or 5 but not by 15?"),
        reasoning(
            "I'm counting multiples of 3, 5 and 15 below 200, then removing the overlap. \
             There are 66 multiples of 3 and 39 of 5, with 13 of both, so 92 are divisible \
             by either.\n\nSubtracting the 13 that are divisible by 15 leaves 79.",
        ),
        assistant("79"),
        user("And below 300?"),
        reasoning("**Calculating the overlap**\n\nThe same count with 299 as the bound."),
        reasoning(""),
        tool(
            ToolKind::Execute,
            "Bash",
            "python3 -c 'print(sum(1 for n in range(1, 300) if (n % 3 == 0) != (n % 5 == 0)))'",
            ToolStatus::Completed,
            Some("120\n"),
        ),
        reasoning(""),
        reasoning(""),
        assistant("120"),
        user("Below 1000?"),
        reasoning(""),
    ]
}

/// A plan.
#[must_use]
pub fn plan(entries: &[(&str, PlanStatus)]) -> Item {
    item(ItemBody::Plan {
        entries: entries
            .iter()
            .map(|(text, status)| PlanEntry {
                text: (*text).into(),
                status: *status,
            })
            .collect(),
        markdown: None,
        explanation: None,
    })
}

/// A plan the agent proposed (Codex plan mode), written as `markdown`.
#[must_use]
pub fn proposed_plan(markdown: &str) -> Item {
    item(ItemBody::Plan {
        entries: Vec::new(),
        markdown: Some(markdown.to_owned()),
        explanation: None,
    })
}

/// A tool call whose input is derived from its title.
#[must_use]
pub fn tool(
    kind: ToolKind,
    name: &str,
    title: &str,
    status: ToolStatus,
    output: Option<&str>,
) -> Item {
    let input = match kind {
        ToolKind::Execute => serde_json::json!({ "command": title }),
        ToolKind::Read => serde_json::json!({ "file_path": title }),
        ToolKind::Search => serde_json::json!({ "pattern": title, "path": "src" }),
        ToolKind::Edit => serde_json::json!({
            "file_path": title,
            "old_string": "let retries = 3;",
            "new_string": "let retries = config.retries.unwrap_or(3);",
        }),
        _ => serde_json::json!({ "description": title }),
    };
    item(ItemBody::ToolCall(ToolCall {
        name: name.into(),
        kind,
        title: title.into(),
        input,
        status,
        output: output.map(str::to_owned),
        output_blob: None,
    }))
}

/// `child` nested under the tool call `parent`.
#[must_use]
pub fn nested(mut child: Item, parent: &Item) -> Item {
    child.parent = Some(parent.id);
    child
}

/// An envelope carrying `kind` as a durable event of `session`.
#[must_use]
pub fn event(session: SessionId, seq: u64, kind: EventKind) -> SubscriptionItem {
    SubscriptionItem::Event(EventEnvelope {
        sub: SubscriptionId(1),
        cursor: Cursor {
            epoch: Epoch(1),
            seq,
        },
        body: EventBody::Session {
            project: None,
            event: SessionEvent {
                session,
                seq,
                at: Timestamp(0),
                kind,
            },
        },
    })
}

/// An item upsert of `session`.
#[must_use]
pub fn upsert(session: SessionId, seq: u64, item: Item) -> SubscriptionItem {
    event(session, seq, EventKind::ItemUpserted { item })
}

/// A streamed text delta for `item`.
#[must_use]
pub fn delta(session: SessionId, item: ItemId, text: &str) -> SubscriptionItem {
    SubscriptionItem::Deltas(DeltaBatch {
        sub: SubscriptionId(1),
        after: Cursor {
            epoch: Epoch(1),
            seq: 0,
        },
        items: vec![DeltaEntry {
            session,
            project: None,
            item,
            delta: Delta::Text { text: text.into() },
        }],
    })
}

/// What Codex's `item/commandExecution/requestApproval` for `pwd` becomes in
/// an `ask` session: the `shell` tool, the three options the adapter offers
/// for a command (its own ids, not Claude's), tied to the tool row by `item`.
#[must_use]
pub fn codex_command_approval(item: Option<ItemId>) -> ApprovalRequest {
    ApprovalRequest {
        id: RequestId::new(),
        turn: TurnId::new(),
        item,
        subject: ApprovalSubject::Tool {
            name: "shell".into(),
            tool_kind: ToolKind::Execute,
            title: "/bin/zsh -lc pwd".into(),
            input: serde_json::json!({
                "command": "/bin/zsh -lc pwd",
                "cwd": "/work/tree",
                "reason": null,
                "kind": "command",
            }),
        },
        options: vec![
            ApprovalOption {
                id: "allow".into(),
                label: "Allow".into(),
                effect: DecisionEffect::AllowOnce,
            },
            ApprovalOption {
                id: "allow_session".into(),
                label: "Allow for this session".into(),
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

/// A pending approval to run `command`, with the usual four choices.
#[must_use]
pub fn approval_for(command: &str) -> ApprovalRequest {
    approval_with(serde_json::json!({ "command": command, "description": "Run the build" }))
}

#[cfg(any(test, feature = "headless"))]
pub(crate) fn changes(count: usize) -> serde_json::Value {
    let files: Vec<_> = (0..count).map(|index| serde_json::json!({
        "kind": "edit", "path": format!("src/file{index}.rs"), "diff": "+    build();\n".repeat(90)
    })).collect();
    serde_json::json!({"changes": files})
}

pub(crate) fn approval_with(input: serde_json::Value) -> ApprovalRequest {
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

/// A markdown reply with a code block and a list.
pub const ASSISTANT_REPLY: &str = "I looked at the retry path. The delay is computed in `Backoff::next`, \
and it **overflows** after the 30th attempt, so the loop never backs off.\n\n\
```rust\npub fn next(&mut self) -> Duration {\n    self.attempt += 1;\n    let exp = 2u32.saturating_pow(self.attempt.min(16));\n    Duration::from_millis(u64::from(exp) * self.base_ms)\n}\n```\n\n\
Two things changed:\n\n- the exponent is clamped, so the delay tops out at about 65 seconds\n- `attempt` resets when a request succeeds\n\n\
See the [retry notes](https://example.com/retry) for the design.";

/// A reply with the shape of the owner's report: a GFM table of three columns and
/// seven rows whose cells hold inline code and commas.
pub const OWNER_TABLE: &str = "Here is how I would split the work:\n\n\
| Group | Steps | Plan |\n\
|---|---|---|\n\
| A | 1, 2, 3 | Add the `Table` block and the `ProseTable` component |\n\
| B | 4, 5 | Enable `Options::ENABLE_TABLES`, keep strikethrough and task lists |\n\
| C | 6 | Column widths from the content: `preferred` and `min` per column |\n\
| D | 7, 8, 9 | Stream partial tables without flicker, re-parse only the last block |\n\
| E | 10 | Cache the laid-out table per block revision |\n\
| F | 11, 12 | Headless shots in dark and light, then the **bench** |\n\
| G | 13 | Docs: `docs/design/chat.md` and the audit list |\n\n\
Group A lands first; the rest can follow in any order.";

/// The GFM audit, part one: headings and inline formatting.
pub const GFM_AUDIT_TEXT: &str = "# Heading 1\n\
## Heading 2\n\
### Heading 3\n\
#### Heading 4\n\
##### Heading 5\n\
###### Heading 6\n\n\
Inline: **bold**, *italic*, ***both***, ~~struck~~, `code`, and a [link](https://example.com/docs). \
A bare address https://example.com/a_b_c, and an autolink <https://auto.example.com>.\n\n\
A hard break ends this line  \nand continues on the next. A tag break:<br>after the tag.\n\n\
A claim with a note[^1] and another[^long].\n\n\
![architecture diagram](https://example.com/diagram.png) and ![](https://example.com/bare.png)\n\n\
[^1]: The first note, with `code`.\n\
[^long]: The second note.";

/// Part two: lists.
pub const GFM_AUDIT_LISTS: &str = "1. First, with a nested list\n\
\x20\x20\x20- nested bullet one\n\
\x20\x20\x20- nested bullet two\n\
\x20\x20\x20\x20\x20\x201. and an ordered one inside\n\
2. Second\n\
3. Third\n\n\
- [x] a finished task\n\
- [ ] an open task\n\n\
- a loose list\n\n\
- whose items hold paragraphs\n\n\
\x20\x20and a second paragraph";

/// Part three: quotes, rules, code and raw HTML.
pub const GFM_AUDIT_BLOCKS: &str = "> A quote with *emphasis*.\n\
>\n\
> > A quote inside it.\n\n\
---\n\n\
```rust\nfn main() {\n    println!(\"fenced, with a language\");\n}\n```\n\n\
<div class=\"raw\" onclick=\"alert(1)\">\n<b>Raw HTML</b> is shown, never interpreted.\n</div>\n\n\
Text after the rule and the blocks.";

/// Part four: tables.
pub const GFM_AUDIT_TABLES: &str = "| Left | Centre | Right |\n\
|:-----|:------:|------:|\n\
| `code` | **bold** | 1 |\n\
| a \\| b | ~~gone~~ | 22 |\n\
| short row |\n\
| [link](https://example.com) | https://example.com/x. | 333 |\n\n\
| Crate | What it does | Notes |\n\
|---|---|---|\n\
| `fleet-core` | The shared types: ids, events, models, and the harness-neutral transcript items every client renders | pure Rust, no I/O |\n\
| `fleet-gui` | The desktop app, and the headless renderer that agents use for screenshots and benches | the only crate that depends on GPUI |\n\n\
Text after the tables.";

/// A table wide enough that its columns reach their floors and it scrolls.
pub const WIDE_TABLE: &str = "A table with many columns:\n\n\
| Identifier | Description | `fleet_session_state_machine` | `fleet_transcript_row_cache` | `fleet_worktree_status_poller` | `fleet_harness_protocol_adapter` | Owner |\n\
|---|---|---|---|---|---|---|\n\
| `ABCDEFGHIJKLMNOPQRSTUVWXYZ` | one | `idle` | `warm` | `polling` | `acp` | someone |\n\
| `abcdefghijklmnopqrstuvwxyz0123456789` | two | `running` | `cold` | `stopped` | `codex` | someone else |\n\n\
After the wide table.";

/// A table of `rows` rows for the benches: three columns with inline code,
/// bold and long cells that wrap.
#[must_use]
pub fn table_markdown(rows: usize) -> String {
    use std::fmt::Write as _;
    let mut out =
        String::from("The matrix for this change:\n\n| Group | Steps | Plan |\n|:--|--:|---|\n");
    for r in 0..rows {
        let _ = writeln!(
            out,
            "| G{r} | {a}, {b} | Rework `module_{r}::run` and **keep** the callers, which are many, in step with it |",
            a = r * 2 + 1,
            b = r * 2 + 2,
        );
    }
    out.push_str("\nThat is the whole matrix.");
    out
}

/// `n` items of a table-heavy session: a user prompt, then a reply holding a
/// 20-row table, alternating. Deterministic.
#[must_use]
pub fn bulk_tables(n: usize) -> Vec<Item> {
    let table = table_markdown(20);
    (0..n)
        .map(|i| {
            if i % 2 == 0 {
                user(&format!("Step {i}: lay out the next group."))
            } else {
                assistant(&table)
            }
        })
        .collect()
}

/// A realistic conversation for the screenshots: a user request, thinking, a
/// finished tool call with output, a running one, markdown with a code block, a
/// plan and a delegated subagent block. Oldest first.
#[must_use]
pub fn showcase() -> Vec<Item> {
    let mut items = vec![
        user(
            "The retry loop in the sync client never backs off under load. Can you find out why and fix it?",
        ),
        reasoning(
            "The user reports a missing backoff. Start with where the delay is computed, then check how the attempt counter is reset.",
        ),
        tool(
            ToolKind::Search,
            "Grep",
            "Backoff::next",
            ToolStatus::Completed,
            Some(
                "src/retry.rs:42:    pub fn next(&mut self) -> Duration {\nsrc/client.rs:118:        let delay = self.backoff.next();\n",
            ),
        ),
        tool(
            ToolKind::Read,
            "Read",
            "src/retry.rs",
            ToolStatus::Completed,
            Some(
                "    40  impl Backoff {\n    41      pub fn next(&mut self) -> Duration {\n    42          self.attempt += 1;\n    43          Duration::from_millis(1 << self.attempt)\n    44      }\n    45  }\n",
            ),
        ),
        assistant(ASSISTANT_REPLY),
        plan(&[
            ("Clamp the exponent in Backoff::next", PlanStatus::Completed),
            (
                "Reset the attempt counter on success",
                PlanStatus::InProgress,
            ),
            ("Add a regression test for attempt 40", PlanStatus::Pending),
        ]),
    ];
    let delegate = tool(
        ToolKind::Fleet,
        "Task",
        "Write the regression test in tests/retry.rs",
        ToolStatus::Running,
        None,
    );
    let child_read = nested(
        tool(
            ToolKind::Read,
            "Read",
            "tests/retry.rs",
            ToolStatus::Completed,
            Some("// no tests yet\n"),
        ),
        &delegate,
    );
    let child_text = nested(
        assistant("Adding a table-driven test over attempts 1, 16, 30 and 40."),
        &delegate,
    );
    items.push(delegate);
    items.push(child_read);
    items.push(child_text);
    items.push(tool(
        ToolKind::Execute,
        "Bash",
        "cargo test -p sync-client retry",
        ToolStatus::Running,
        None,
    ));
    items
}

/// Codex-style shell calls whose commands span several lines, between Thinking
/// rows: the shapes that once spilled out of their rows.
#[must_use]
pub fn shell_commands() -> Vec<Item> {
    let shell = |command: &str, output: &str| {
        tool(
            ToolKind::Execute,
            "shell",
            command,
            ToolStatus::Completed,
            Some(output),
        )
    };
    vec![
        user("Write the retry report and show me the git state."),
        reasoning("Generate the report with a small script, then check the tree."),
        shell(
            "/bin/zsh -c \"python3 - <<'PY_04R_REPORT'\nfrom pathlib import Path\ncontent = 'retry report'\nPath('report.md').write_text(content)\nPY_04R_REPORT\"",
            "",
        ),
        reasoning("Check that the file landed and the tree is clean."),
        shell(
            "bash -lc 'git status --short\ngit diff --stat\n\ncargo fmt --all --check'",
            " M src/retry.rs\n",
        ),
        shell(
            "\r\n/bin/zsh -lc \"sed -n '125,160p' crates/fleet-gui/src/views/transcript.rs | rg --line-number 'tool_call|step_body|StepRow' --context 3 --with-filename\"",
            "",
        ),
        reasoning("The report is written."),
        shell("cargo test -p sync-client retry", "test result: ok.\n"),
        shell("printf 'a\\nb\\n'\n  | tr a-z A-Z", "A\nB\n"),
        assistant("Done: the report is in report.md."),
    ]
}

/// Tool rows as the Claude harness reports them: an MCP call that finished,
/// one still running with its input, one whose input has not streamed yet
/// (the harness titles it with the bare name), a pending `Bash`, and Skill calls
/// titled by their skill.
#[must_use]
pub fn tool_names() -> Vec<Item> {
    let call = |name: &str, kind, title: &str, input, status, output: Option<&str>| {
        item(ItemBody::ToolCall(ToolCall {
            name: name.into(),
            kind,
            title: title.into(),
            input,
            status,
            output: output.map(str::to_owned),
            output_blob: None,
        }))
    };
    let delegate = "mcp__fleet__fleet_delegate_output";
    vec![
        user("Collect what the reviewer delegate found."),
        call(
            delegate,
            ToolKind::Fleet,
            delegate,
            serde_json::json!({ "delegate": "0194f3c2-7a1e-7d52-9b0a-31c4e8d1a6f0" }),
            ToolStatus::Completed,
            Some("The review found two issues in the retry path."),
        ),
        call(
            "mcp__claude_ai_Slack__slack_search_public",
            ToolKind::Other,
            "mcp__claude_ai_Slack__slack_search_public",
            serde_json::json!({ "query": "retry backoff", "limit": 5 }),
            ToolStatus::Running,
            None,
        ),
        call(
            delegate,
            ToolKind::Fleet,
            delegate,
            serde_json::Value::Null,
            ToolStatus::Running,
            None,
        ),
        call(
            "Bash",
            ToolKind::Execute,
            "Bash",
            serde_json::Value::Null,
            ToolStatus::Running,
            None,
        ),
        call(
            "Read",
            ToolKind::Read,
            "Read",
            serde_json::Value::Null,
            ToolStatus::Pending,
            None,
        ),
        // Skill calls: titled by the skill (with its args), then one whose input has not
        // streamed, then one stored under the bare name, as before the harness titled them.
        call(
            "Skill",
            ToolKind::Other,
            "commit-messages",
            serde_json::json!({ "skill": "commit-messages" }),
            ToolStatus::Completed,
            Some("Commit message written."),
        ),
        call(
            "Skill",
            ToolKind::Other,
            "fleet-skills:fleet-speed-run --no-merge",
            serde_json::json!({ "skill": "fleet-skills:fleet-speed-run", "args": "--no-merge" }),
            ToolStatus::Running,
            None,
        ),
        call(
            "Skill",
            ToolKind::Other,
            "Skill",
            serde_json::Value::Null,
            ToolStatus::Pending,
            None,
        ),
        call(
            "Skill",
            ToolKind::Other,
            "Skill",
            serde_json::json!({ "skill": "ud-git:open-pr" }),
            ToolStatus::Completed,
            Some("Opened the pull request."),
        ),
    ]
}

/// `n` items of a long working session: user prompts, markdown replies with
/// code, and runs of tool calls. Deterministic.
#[must_use]
pub fn bulk(n: usize) -> Vec<Item> {
    let mut items = Vec::with_capacity(n);
    let mut i = 0usize;
    while items.len() < n {
        match i % 6 {
            0 => items.push(user(&format!(
                "Step {i}: make the next change to the parser and run the tests."
            ))),
            1 => items.push(tool(
                ToolKind::Read,
                "Read",
                &format!("src/module_{}.rs", i % 40),
                ToolStatus::Completed,
                Some("pub fn run() {\n    // ...\n}\n"),
            )),
            2 => items.push(tool(
                ToolKind::Execute,
                "Bash",
                "cargo test --lib",
                ToolStatus::Completed,
                Some("running 12 tests\ntest result: ok. 12 passed; 0 failed\n"),
            )),
            3 => items.push(reasoning(
                "Checking whether the failure is in the parser or the lexer before editing.",
            )),
            4 => items.push(assistant(ASSISTANT_REPLY)),
            _ => items.push(tool(
                ToolKind::Edit,
                "Edit",
                &format!("src/module_{}.rs", i % 40),
                ToolStatus::Completed,
                Some("The file has been updated."),
            )),
        }
        i += 1;
    }
    items
}

/// A long user message: wraps to more lines than the pinned copy shows.
pub const LONG_REQUEST: &str = "The retry path in the sync client gives up too early on a flaky \
network: when the server answers 503 three times in a row we stop, even though the backoff \
would have waited long enough by the fourth attempt. Find where the delay is computed, make the \
retry count come from the config with the current value as the default, keep the jitter as it \
is, add a test that drives four failures and a success through a fake clock, and run the whole \
suite before you tell me it works. Also note anything in the scheduler that uses the same helper, \
because I suspect it has the same problem and I would rather fix both in one change.";

/// Four ended turns for the collapsed-turn shots. The second uses Bash, Read
/// and Edit (one Bash inside its final messages), keeps a failed call in
/// view, and has a long request to pin.
#[must_use]
pub fn turns() -> Vec<Item> {
    let read = |path: &str| {
        tool(
            ToolKind::Read,
            "Read",
            path,
            ToolStatus::Completed,
            Some("pub fn next(&mut self) -> Duration {\n"),
        )
    };
    let bash = |command: &str, status: ToolStatus, output: &str| {
        tool(ToolKind::Execute, "Bash", command, status, Some(output))
    };
    let edit = |path: &str| {
        tool(
            ToolKind::Edit,
            "Edit",
            path,
            ToolStatus::Completed,
            Some("The file has been updated."),
        )
    };
    vec![
        user("Where is the retry delay computed?"),
        read("src/retry.rs"),
        tool(
            ToolKind::Search,
            "Grep",
            "Backoff::next",
            ToolStatus::Completed,
            Some("src/retry.rs:42\nsrc/client.rs:118\n"),
        ),
        assistant(ASSISTANT_REPLY),
        user(LONG_REQUEST),
        reasoning("Read the retry path and its config first."),
        read("src/retry.rs"),
        read("src/config.rs"),
        read("src/client.rs"),
        read("src/scheduler.rs"),
        bash(
            "cargo test -p sync-client retry",
            ToolStatus::Failed,
            "error[E0425]: cannot find value `retries` in this scope\n",
        ),
        edit("src/retry.rs"),
        edit("src/config.rs"),
        assistant("The retry count now comes from the config; running the tests."),
        bash(
            "cargo test -p sync-client",
            ToolStatus::Completed,
            "test result: ok. 48 passed; 0 failed\n",
        ),
        bash(
            "cargo clippy -p sync-client",
            ToolStatus::Completed,
            "Finished `dev` profile\n",
        ),
        assistant("Both checks pass. One more run of the whole suite."),
        bash(
            "cargo test --workspace",
            ToolStatus::Completed,
            "test result: ok. 214 passed; 0 failed\n",
        ),
        assistant(
            "Done. `Backoff::next` now reads `config.retries` (default 3), and a new test drives \
             four failures and a success through a fake clock. The scheduler calls the same \
             helper with a fixed count of 3; I left it alone and can change it the same way.",
        ),
        user("Change the scheduler the same way."),
        read("src/scheduler.rs"),
        edit("src/scheduler.rs"),
        bash(
            "cargo test -p scheduler",
            ToolStatus::Completed,
            "test result: ok. 31 passed; 0 failed\n",
        ),
        assistant("Done: the scheduler reads `config.retries` too, and its tests pass."),
        user("Thanks. Write a changelog line."),
        edit("CHANGELOG.md"),
        assistant("Added under Unreleased: \"Retries come from the config.\""),
    ]
}

/// `turns` ended turns of `tools` tool calls each, between a user message and
/// a final answer: a long session whose steps hide behind summary rows.
#[must_use]
pub fn turns_bulk(turns: usize, tools: usize) -> Vec<Item> {
    let mut items = Vec::with_capacity(turns * (tools + 2));
    for t in 0..turns {
        items.push(user(&format!(
            "Turn {t}: make the next change to the parser and run the tests."
        )));
        items.extend((0..tools).map(|i| {
            tool(
                ToolKind::Read,
                "Read",
                &format!("src/module_{}.rs", i % 40),
                ToolStatus::Completed,
                Some("pub fn run() {}\n"),
            )
        }));
        items.push(assistant(ASSISTANT_REPLY));
    }
    items
}

/// A tool call that finishes: the upsert pair a live session produces.
#[must_use]
pub fn finished(mut running: Item, output: &str) -> Item {
    if let ItemBody::ToolCall(call) = &mut running.body {
        call.status = ToolStatus::Completed;
        call.output = Some(output.to_owned());
    }
    running
}

/// The skills and commands of a session, like a harness reports them: a few
/// built-ins, some skills and two plugins' members. `syntax` is `Slash` for a
/// Claude-style set and `Dollar` for Codex's (whose entries are all skills).
/// `loaded: false` gives the empty set a session has before its harness
/// reports.
#[must_use]
pub fn commands(session: SessionId, syntax: CommandSyntax, loaded: bool) -> SessionCommands {
    const ENTRIES: [(&str, &str, bool); 26] = [
        (
            "compact",
            "Summarize the conversation to free up context",
            false,
        ),
        (
            "clear",
            "Start a new conversation with empty context",
            false,
        ),
        (
            "context",
            "Show how much of the context window is used",
            false,
        ),
        (
            "init",
            "Create a project instructions file from the codebase",
            false,
        ),
        ("model", "Choose the model for this session", false),
        (
            "review",
            "Review the current diff for bugs and unclear code",
            true,
        ),
        (
            "security-review",
            "Review the pending changes for security issues",
            true,
        ),
        (
            "simplify",
            "Review changed code for reuse, quality and efficiency",
            true,
        ),
        (
            "debug",
            "Turn on debug logging and help diagnose a problem",
            true,
        ),
        (
            "batch",
            "Plan a large change, then run it as parallel tasks",
            true,
        ),
        ("loop", "Run a prompt or command again on an interval", true),
        ("schedule", "Create, update or run scheduled agents", true),
        (
            "claude-api",
            "Reference for the Anthropic API and SDKs",
            true,
        ),
        (
            "update-config",
            "Change settings for this agent from a prompt",
            true,
        ),
        (
            "ud-perf:memory-audit",
            "Find leaks and retention in a React component",
            true,
        ),
        (
            "ud-perf:react-memory-patterns",
            "Common memory patterns and how to avoid them",
            true,
        ),
        (
            "ud-canopy-data:query-builder",
            "Build and explain a query against the data catalog",
            true,
        ),
        (
            "ud-canopy-data:schema-notes",
            "Read the notes for a table before using it",
            true,
        ),
        (
            "ecom-debugger",
            "Trace an order from checkout to fulfilment",
            true,
        ),
        (
            "release-notes",
            "Draft release notes from merged pull requests",
            true,
        ),
        ("migrate-tests", "Move tests to the new fixtures API", true),
        (
            "pr-description",
            "Write a pull request description from the diff",
            true,
        ),
        (
            "review-pr",
            "Review a pull request by number or branch",
            true,
        ),
        (
            "review-tests",
            "Check that the tests cover the change",
            true,
        ),
        ("review-docs", "Check that the docs match the code", true),
        (
            "review-perf",
            "Look for allocations and slow paths in a change",
            true,
        ),
    ];
    // Codex lists skills only.
    let commands = ENTRIES.iter().map(|&(name, description, skill)| {
        let kind = if skill || syntax == CommandSyntax::Dollar {
            CommandKind::Skill
        } else {
            CommandKind::Command
        };
        CommandInfo::new(name, kind).described(description)
    });
    let report = CommandReport::new(syntax, commands.filter(|_| loaded));
    SessionCommands {
        session,
        project: None,
        rev: 1,
        loaded,
        syntax,
        commands: report.commands,
        truncated: report.truncated,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_showcase_has_every_row_kind() {
        let items = showcase();
        let has = |f: fn(&ItemBody) -> bool| items.iter().any(|i| f(&i.body));
        assert!(has(|b| matches!(
            b,
            ItemBody::Message {
                role: Role::User,
                ..
            }
        )));
        assert!(has(|b| matches!(
            b,
            ItemBody::Message {
                role: Role::Assistant,
                ..
            }
        )));
        assert!(has(|b| matches!(b, ItemBody::Reasoning { .. })));
        assert!(has(|b| matches!(b, ItemBody::Plan { .. })));
        assert!(has(
            |b| matches!(b, ItemBody::ToolCall(t) if t.status == ToolStatus::Running)
        ));
        assert!(items.iter().any(|i| i.parent.is_some()));
    }

    #[test]
    fn bulk_makes_exactly_n_items_with_unique_ids() {
        let items = bulk(1_000);
        assert_eq!(items.len(), 1_000);
        let ids: std::collections::HashSet<_> = items.iter().map(|i| i.id).collect();
        assert_eq!(ids.len(), 1_000);
    }
}
