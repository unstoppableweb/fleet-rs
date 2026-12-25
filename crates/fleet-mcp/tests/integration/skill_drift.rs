//! Keeps the agent-facing skill `skills/fleet-mcp` in step with the real tools.
//!
//! The tool list is what a client gets from `tools/list` on a live
//! [`fleet_mcp::FleetMcp`]. Checks, on names only:
//!
//! - every tool is mentioned somewhere under `skills/fleet-mcp`, and has a row
//!   in `references/tools.md` that names each of its parameters;
//! - every `fleet_*` name the skill mentions is a real tool (management or
//!   session tool).
//!
//! The session tools (delegation, messaging and worktree base) are injected by the
//! daemon, not served by this crate: [`SESSION_TOOLS`] lists them, and a unit
//! test beside their catalog (`fleet-daemon`, `broker/catalog.rs`) fails when
//! that list and the catalog differ. A failure names the file to update.

#![expect(
    clippy::unwrap_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use crate::common::{Env, Mcp};

const SKILL_DIR: &str = "skills/fleet-mcp";
const TOOLS_FILE: &str = "skills/fleet-mcp/references/tools.md";

/// The session tools the daemon injects into every session (the broker's
/// catalog, `crates/fleet-daemon/src/broker/catalog.rs`). Keep in step with it.
const SESSION_TOOLS: &[&str] = &[
    "fleet_delegate",
    "fleet_delegate_output",
    "fleet_delegates",
    "fleet_delegate_message",
    "fleet_delegate_stop",
    "fleet_send_message",
    "fleet_sessions",
    "fleet_session_usage",
    "fleet_get_base_branch",
    "fleet_set_base_branch",
    "fleet_send_focused_response",
];

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Every `.md` file under `dir`, sorted, with its text.
fn markdown_files(dir: &Path) -> Vec<(PathBuf, String)> {
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(next) = stack.pop() {
        let entries = std::fs::read_dir(&next)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", next.display()));
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|e| e == "md") {
                let text = std::fs::read_to_string(&path)
                    .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
                files.push((path, text));
            }
        }
    }
    files.sort();
    files
}

/// Maximal runs of letters, digits and underscores (`fleet_session_send`,
/// `idempotency_key`). `mcp__fleet__fleet_delegate` is one token, so
/// namespaced spellings are not mistaken for tool names.
fn tokens(text: &str) -> BTreeSet<&str> {
    text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|t| !t.is_empty())
        .collect()
}

/// The property names of a tool's input schema.
fn params(tool: &rmcp::model::Tool) -> Vec<String> {
    tool.input_schema
        .get("properties")
        .and_then(|p| p.as_object())
        .map(|p| p.keys().cloned().collect())
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn skill_and_tools_agree() {
    let env = Env::new();
    let mcp = Mcp::connect(env.options()).await;
    let tools = mcp.tools().await;
    assert!(
        tools.len() >= 20,
        "tools/list returned only {} tools",
        tools.len()
    );

    let files = markdown_files(&repo_root().join(SKILL_DIR));
    let all_text = files
        .iter()
        .map(|(_, text)| text.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let mentioned = tokens(&all_text);
    let real: BTreeSet<&str> = tools
        .iter()
        .map(|t| t.name.as_ref())
        .chain(SESSION_TOOLS.iter().copied())
        .collect();

    let reference = std::fs::read_to_string(repo_root().join(TOOLS_FILE))
        .unwrap_or_else(|e| panic!("{TOOLS_FILE} is missing: {e}"));

    let mut problems = Vec::new();
    for tool in &tools {
        let name: &str = tool.name.as_ref();
        if !mentioned.contains(name) {
            problems.push(format!(
                "tool `{name}` exists but is not mentioned anywhere under {SKILL_DIR}"
            ));
        }
        // Its row in the reference: `| `fleet_x` | arguments | notes |`.
        let marker = format!("| `{name}` |");
        match reference.lines().find(|l| l.starts_with(&marker)) {
            None => problems.push(format!(
                "tool `{name}` has no row in {TOOLS_FILE} (a table line starting with {marker})"
            )),
            Some(row) => {
                if name == "fleet_session_create" {
                    let policy = &tool.input_schema["properties"]["disable_native_subagents"];
                    assert!(
                        policy["description"]
                            .as_str()
                            .unwrap()
                            .contains("fleet_delegate")
                    );
                    let rule = "Do not combine `select` and `prompt`.";
                    let arg = &tool.input_schema["properties"]["select"]["description"];
                    assert!(row.contains(rule));
                    assert!(tool.description.as_deref().unwrap().contains(rule));
                    assert!(arg.as_str().unwrap().contains(rule));
                }
                let in_row = tokens(row);
                for param in params(tool) {
                    if !in_row.contains(param.as_str()) {
                        problems.push(format!(
                            "parameter `{param}` of `{name}` is missing from its row in {TOOLS_FILE}"
                        ));
                    }
                }
            }
        }
    }
    for name in SESSION_TOOLS {
        if !mentioned.contains(name) {
            problems.push(format!(
                "session tool `{name}` is not mentioned anywhere under {SKILL_DIR} \
                 (see {SKILL_DIR}/references/delegation.md)"
            ));
        }
    }
    for token in &mentioned {
        if token.starts_with("fleet_") && !real.contains(token) {
            problems.push(format!(
                "{SKILL_DIR} mentions `{token}`, which is not a fleet tool (renamed or removed? \
                 for a session tool, also update SESSION_TOOLS in \
                 crates/fleet-mcp/tests/integration/skill_drift.rs)"
            ));
        }
    }

    if problems.is_empty() {
        return;
    }
    let mut message = format!("\n{SKILL_DIR} is out of step with the MCP tools:\n\n");
    for problem in &problems {
        let _ = writeln!(message, "  - {problem}");
    }
    let _ = write!(
        message,
        "\nUpdate {SKILL_DIR}/SKILL.md (tool catalogue), {TOOLS_FILE} (one row per management \
         tool, naming every parameter) and, for delegation tools, \
         {SKILL_DIR}/references/delegation.md, in the same change as the tool change. This test \
         checks names only; also re-read the text about any tool whose behavior or limits you \
         changed (see AGENTS.md, \"Rules for every change\").\n"
    );
    panic!("{message}");
}

#[test]
fn skill_files_are_well_formed() {
    let dir = repo_root().join(SKILL_DIR);
    let skill = std::fs::read_to_string(dir.join("SKILL.md"))
        .unwrap_or_else(|e| panic!("{SKILL_DIR}/SKILL.md is missing: {e}"));
    let mut lines = skill.lines();
    assert_eq!(
        lines.next(),
        Some("---"),
        "{SKILL_DIR}/SKILL.md needs frontmatter"
    );
    let front: Vec<&str> = lines.by_ref().take_while(|l| *l != "---").collect();
    assert!(
        front.contains(&"name: fleet-mcp"),
        "frontmatter must say `name: fleet-mcp` (the directory name)"
    );
    assert!(
        front.iter().any(|l| l.starts_with("description:")),
        "frontmatter needs a `description:` that says when to load the skill"
    );

    // Relative links must land on a file.
    for (path, text) in markdown_files(&dir) {
        for target in text.split("](").skip(1).filter_map(|t| t.split(')').next()) {
            if target.contains("://") || target.starts_with('#') {
                continue;
            }
            let file = target.split('#').next().unwrap_or(target);
            let resolved = path.parent().unwrap().join(file);
            assert!(
                resolved.is_file(),
                "{} links to `{target}`, which does not exist",
                path.display()
            );
        }
    }
}

#[test]
fn tokens_keep_namespaced_names_whole() {
    let found = tokens("`mcp__fleet__fleet_delegate` and fleet_session_send, `limit`.");
    assert!(found.contains("fleet_session_send"));
    assert!(found.contains("limit"));
    assert!(found.contains("mcp__fleet__fleet_delegate"));
    assert!(!found.contains("fleet_delegate"));
}
