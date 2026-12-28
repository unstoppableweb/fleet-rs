//! Keeps the agent-facing skill `skills/fleet-cli` in step with the real CLI.
//!
//! The command tree is read from the built `fleet` binary itself (`--help` at
//! every level), so it is exactly what clap serves, aliases and all. Two
//! checks, both on names only:
//!
//! - every subcommand path (`fleet session approve`, ...) is mentioned in some
//!   file under `skills/fleet-cli`;
//! - every `fleet ...` command and `--flag` the skill shows in code exists.
//!
//! A failure names the skill file to update. Behavior changes (what a flag
//! does, what a command prints) cannot be checked here: AGENTS.md makes
//! updating the skill part of every CLI change.

#![expect(
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The skill directory, relative to the repository root.
const SKILL_DIR: &str = "skills/fleet-cli";

/// Long flags the skill may show that belong to other programs (for example
/// `claude mcp add --transport http ...`), so they are not fleet's to check.
const EXTERNAL_FLAGS: &[&str] = &[
    "codex-run-as-apply-patch",
    "ignored",
    "porcelain",
    "transport",
];

#[derive(Debug)]
struct Cmd {
    /// Names from the root: `["session", "approve"]`. Empty for `fleet`.
    path: Vec<String>,
    /// Subcommand names and aliases, except `help`.
    subs: Vec<Sub>,
    /// Whether the command also takes positional arguments next to its
    /// subcommands (`fleet tabs <WORKTREE>`).
    takes_args: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Sub {
    name: String,
    aliases: Vec<String>,
}

/// What `--help` of one command says.
#[derive(Debug, Default, PartialEq, Eq)]
struct Help {
    subs: Vec<Sub>,
    takes_args: bool,
    flags: BTreeSet<String>,
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn help_text(path: &[String]) -> String {
    let home = fleet_test_tempdir::tempdir().expect("temp dir");
    let out = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(path)
        .arg("--help")
        .env("FLEET_HOME", home.path())
        .env_remove("FLEETD_BIN")
        .output()
        .expect("run fleet --help");
    assert!(
        out.status.success(),
        "`fleet {} --help` failed: {}",
        path.join(" "),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("help is UTF-8")
}

/// Reads the `Commands:` list, the `Usage:` lines and every `--flag` out of
/// clap's help text.
fn parse_help(text: &str) -> Help {
    let mut help = Help::default();
    let mut entries: Vec<String> = Vec::new();
    let mut in_commands = false;
    let mut usage_lines = Vec::new();
    let mut in_usage = false;
    for line in text.lines() {
        if line.trim().is_empty() {
            in_commands = false;
            in_usage = false;
            continue;
        }
        if line.starts_with("Commands:") {
            in_commands = true;
            in_usage = false;
        } else if let Some(rest) = line.strip_prefix("Usage:") {
            in_usage = true;
            in_commands = false;
            usage_lines.push(rest.trim().to_owned());
        } else if in_usage {
            usage_lines.push(line.trim().to_owned());
        } else if in_commands {
            // `  name   description`; wrapped descriptions are indented deeper.
            let indent = line.len() - line.trim_start().len();
            if indent <= 2 {
                entries.push(line.trim().to_owned());
            } else if let Some(last) = entries.last_mut() {
                last.push(' ');
                last.push_str(line.trim());
            }
        }
    }
    for entry in entries {
        let name = entry.split_whitespace().next().unwrap_or_default();
        if name.is_empty() || name == "help" {
            continue;
        }
        help.subs.push(Sub {
            name: name.to_owned(),
            aliases: aliases_of(&entry),
        });
    }
    help.takes_args = !help.subs.is_empty() && usage_lines.iter().any(|u| !u.contains("<COMMAND>"));
    help.flags = flags_in(text);
    help
}

/// `[alias: ls]` or `[aliases: a, b]` at the end of a description.
fn aliases_of(entry: &str) -> Vec<String> {
    let Some(start) = entry.rfind("[alias") else {
        return Vec::new();
    };
    let tail = &entry[start..];
    let Some(colon) = tail.find(':') else {
        return Vec::new();
    };
    tail[colon + 1..]
        .trim_end_matches(']')
        .split(',')
        .map(|a| a.trim().to_owned())
        .filter(|a| !a.is_empty())
        .collect()
}

/// Every long flag (`--name`) written in `text`, without the dashes.
fn flags_in(text: &str) -> BTreeSet<String> {
    let mut flags = BTreeSet::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while i + 2 < bytes.len() {
        let starts_here = bytes[i] == b'-'
            && bytes[i + 1] == b'-'
            && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'-'))
            && bytes[i + 2].is_ascii_lowercase();
        if starts_here {
            let name: String = text[i + 2..]
                .chars()
                .take_while(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '-')
                .collect();
            let name = name.trim_end_matches('-').to_owned();
            i += 2 + name.len();
            flags.insert(name);
        } else {
            i += 1;
        }
    }
    flags
}

/// Walks the whole command tree through `--help`; returns every command
/// (the root first) and the union of all long flags.
fn walk() -> (Vec<Cmd>, BTreeSet<String>) {
    let mut commands = Vec::new();
    let mut flags = BTreeSet::new();
    let mut pending: Vec<Vec<String>> = vec![Vec::new()];
    while let Some(path) = pending.pop() {
        let help = parse_help(&help_text(&path));
        flags.extend(help.flags);
        for sub in &help.subs {
            let mut child = path.clone();
            child.push(sub.name.clone());
            pending.push(child);
        }
        commands.push(Cmd {
            path,
            subs: help.subs,
            takes_args: help.takes_args,
        });
    }
    commands.sort_by(|a, b| a.path.cmp(&b.path));
    (commands, flags)
}

/// Every `.md` file under `dir`, sorted, with its text.
fn markdown_files(dir: &Path) -> Vec<(PathBuf, String)> {
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(next) = stack.pop() {
        let entries = std::fs::read_dir(&next)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", next.display()));
        for entry in entries {
            let path = entry.expect("directory entry").path();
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

/// The text of `text` that is code: fenced blocks (comments cut off; fences
/// tagged `text` are skipped) and inline `code` spans, one string per line or
/// span.
fn code_snippets(text: &str) -> Vec<String> {
    let mut snippets = Vec::new();
    let mut fenced = false;
    let mut prose = false;
    for line in text.lines() {
        if let Some(info) = line.trim_start().strip_prefix("```") {
            fenced = !fenced;
            // A ```text fence is a diagram or output, not commands.
            prose = fenced && info.trim() == "text";
        } else if fenced {
            let code = line.split(" #").next().unwrap_or(line);
            if !prose && !code.trim_start().starts_with('#') {
                snippets.push(code.to_owned());
            }
        } else {
            snippets.extend(line.split('`').skip(1).step_by(2).map(str::to_owned));
        }
    }
    snippets
}

/// Collapses runs of whitespace so a command wrapped across lines still
/// matches.
fn squash(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Whether `text` holds `phrase` as whole words (`fleet session park` is not
/// a mention of `fleet session parked`).
fn mentions(text: &str, phrase: &str) -> bool {
    text.match_indices(phrase).any(|(at, _)| {
        text[at + phrase.len()..]
            .chars()
            .next()
            .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
    })
}

fn looks_like_a_command(word: &str) -> bool {
    word.starts_with(|c: char| c.is_ascii_lowercase())
        && word
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// Follows the words after a `fleet` token down the tree. Returns the
/// offending path when a word that reads like a subcommand is not one.
fn unknown_command(commands: &[Cmd], words: &[&str]) -> Option<String> {
    let mut path: Vec<String> = Vec::new();
    let mut words = words.iter();
    while let Some(word) = words.next() {
        let word = word.trim_end_matches([',', '.', ';', ')']);
        if word == "fleet" || word == "#" {
            return None;
        }
        if word == "--home" {
            words.next();
        }
        if word.starts_with('-') {
            continue;
        }
        let node = commands.iter().find(|c| c.path == path)?;
        if node.subs.is_empty() || word == "help" {
            return None;
        }
        let hit = node
            .subs
            .iter()
            .find(|s| s.name == word || s.aliases.iter().any(|a| a == word));
        match hit {
            Some(sub) => path.push(sub.name.clone()),
            None if node.takes_args || !looks_like_a_command(word) => return None,
            None => {
                path.push(word.to_owned());
                return Some(format!("fleet {}", path.join(" ")));
            }
        }
    }
    None
}

fn problems(
    commands: &[Cmd],
    known_flags: &BTreeSet<String>,
    skill_root: &Path,
    files: &[(PathBuf, String)],
) -> Vec<String> {
    let mut problems = Vec::new();
    let all_text = squash(
        &files
            .iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>()
            .join("\n"),
    );

    // 1. Every command is mentioned.
    for cmd in commands.iter().filter(|c| !c.path.is_empty()) {
        let spelled = format!("fleet {}", cmd.path.join(" "));
        if !mentions(&all_text, &spelled) {
            problems.push(format!(
                "`{spelled}` exists but is not mentioned anywhere under {SKILL_DIR}"
            ));
        }
    }

    // 2. Everything the skill shows in code exists.
    let mut seen = BTreeSet::new();
    for (path, text) in files {
        let relative = path.strip_prefix(skill_root).unwrap_or(path);
        let file = format!("{SKILL_DIR}/{}", relative.display());
        for snippet in code_snippets(text) {
            let words: Vec<&str> = snippet.split_whitespace().collect();
            for (at, word) in words.iter().enumerate() {
                if *word == "fleet"
                    && let Some(bad) = unknown_command(commands, &words[at + 1..])
                    && seen.insert((file.clone(), bad.clone()))
                {
                    problems.push(format!(
                        "{file} shows `{bad}`, which is not a fleet command (renamed or removed?)"
                    ));
                }
            }
            for flag in flags_in(&snippet) {
                if !known_flags.contains(&flag)
                    && !EXTERNAL_FLAGS.contains(&flag.as_str())
                    && seen.insert((file.clone(), format!("--{flag}")))
                {
                    problems.push(format!(
                        "{file} shows `--{flag}`, which no fleet command has (renamed or removed?)"
                    ));
                }
            }
        }
    }
    problems
}

#[test]
fn skill_and_cli_agree() {
    let mcp_skill = include_str!("../../../../skills/fleet-mcp/SKILL.md");
    assert!(mcp_skill.contains("`fleet --home DIR serve mcp`"));
    let (commands, flags) = walk();
    assert!(
        commands.len() > 30 && commands.iter().any(|c| c.path == ["session", "approve"]),
        "could not read the command tree from `fleet --help` (found {} commands); \
         the help parser in crates/fleet/tests/cli/skill_drift.rs needs updating",
        commands.len()
    );
    let skill_root = repo_root().join(SKILL_DIR);
    let files = markdown_files(&skill_root);
    for (path, text) in &files {
        assert!(
            !text.contains("fleet build-slots"),
            "{} names the removed slot command. Use `ferric slots` instead.",
            path.display()
        );
    }
    let problems = problems(&commands, &flags, &skill_root, &files);
    if problems.is_empty() {
        return;
    }
    let mut message = format!("\n{SKILL_DIR} is out of step with the `fleet` command line:\n\n");
    for problem in &problems {
        let _ = writeln!(message, "  - {problem}");
    }
    let _ = write!(
        message,
        "\nUpdate {SKILL_DIR}/SKILL.md (or a file under {SKILL_DIR}/references/) in the same \
         change as the CLI change: add the command with a line on when to use it, or fix the \
         renamed or removed command/flag. This test checks names only; also re-read the text \
         about any command whose behavior or flags you changed (see AGENTS.md, \"Rules for \
         every change\").\n"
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
        front.contains(&"name: fleet-cli"),
        "frontmatter must say `name: fleet-cli` (the directory name)"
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
            let resolved = path.parent().expect("parent").join(file);
            assert!(
                resolved.is_file(),
                "{} links to `{target}`, which does not exist",
                path.display()
            );
        }
    }
}

#[test]
fn the_help_parser_reads_clap_output() {
    let sample = "\
Manage git worktrees

Usage: fleet wt [OPTIONS] <COMMAND>

Commands:
  new      Create a worktree and wait for the checkout to finish
  list     List worktrees with git status [alias: ls]
  show     Show a worktree's identity, path, status and split diff
  scan     Scan a project's own repository for existing worktrees (`git worktree
           list`) [aliases: discover, find]
  help     Print this message or the help of the given subcommand(s)

Options:
      --home <DIR>  Data root
      --json        Machine-readable output
";
    let help = parse_help(sample);
    let names: Vec<&str> = help.subs.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["new", "list", "show", "scan"]);
    assert_eq!(help.subs[1].aliases, ["ls"]);
    assert_eq!(help.subs[3].aliases, ["discover", "find"]);
    assert!(!help.takes_args);
    assert_eq!(
        help.flags.iter().map(String::as_str).collect::<Vec<_>>(),
        ["home", "json"]
    );

    let with_args = parse_help(
        "Usage: fleet tabs [OPTIONS] <WORKTREE>\n       fleet tabs <COMMAND>\n\nCommands:\n  move  Move\n",
    );
    assert!(with_args.takes_args);
}

#[test]
fn the_code_scanner_flags_unknown_commands() {
    let sub = |name: &str, aliases: &[&str]| Sub {
        name: name.to_owned(),
        aliases: aliases.iter().map(|a| (*a).to_owned()).collect(),
    };
    let cmd = |path: &[&str], subs: Vec<Sub>, takes_args: bool| Cmd {
        path: path.iter().map(|p| (*p).to_owned()).collect(),
        subs,
        takes_args,
    };
    let tree = vec![
        cmd(
            &[],
            vec![sub("session", &[]), sub("tabs", &[]), sub("serve", &[])],
            false,
        ),
        cmd(
            &["session"],
            vec![sub("list", &["ls"]), sub("new", &[])],
            false,
        ),
        cmd(&["session", "list"], vec![], false),
        cmd(&["session", "new"], vec![], false),
        cmd(&["tabs"], vec![sub("move", &[])], true),
        cmd(&["tabs", "move"], vec![], false),
        cmd(&["serve"], vec![sub("mcp", &[])], false),
        cmd(&["serve", "mcp"], vec![], false),
    ];
    let check = |line: &str| {
        let words: Vec<&str> = line.split_whitespace().collect();
        unknown_command(&tree, &words)
    };
    assert_eq!(check("session list --json"), None);
    assert_eq!(check("session ls"), None);
    assert_eq!(
        check("tabs demo/s1"),
        None,
        "positional after a group that takes them"
    );
    assert_eq!(check("serve mcp --http"), None);
    assert_eq!(check("--home DIR serve mcp"), None);
    assert_eq!(check("--home DIR mcp").as_deref(), Some("fleet mcp"));
    assert_eq!(check("mcp --http"), Some("fleet mcp".to_owned()));
    assert_eq!(
        check("session stop <ses>"),
        Some("fleet session stop".to_owned())
    );
    assert_eq!(check("sessions"), Some("fleet sessions".to_owned()));
    assert_eq!(check("session list | head"), None);

    assert!(mentions("run fleet session park now", "fleet session park"));
    assert!(!mentions("fleet session parked", "fleet session park"));
    assert!(!mentions("fleet session park-x", "fleet session park"));

    let text = "Use `fleet session new` here.\n```bash\nfleet session list   # not fleet nothing\n# fleet bogus\n```\n";
    let snippets = code_snippets(text);
    assert_eq!(snippets, ["fleet session new", "fleet session list  "]);
}

#[test]
fn schedule_skill_documents_every_flag() {
    let skill = std::fs::read_to_string(repo_root().join(SKILL_DIR).join("SKILL.md"))
        .expect("read the fleet CLI skill");
    assert!(
        flags_in(&skill).contains("every"),
        "{SKILL_DIR}/SKILL.md must document `fleet session schedule --every`"
    );
}

#[test]
fn attach_skill_documents_until_settled_in_both_places() {
    let skill = std::fs::read_to_string(repo_root().join(SKILL_DIR).join("SKILL.md"))
        .expect("read the fleet CLI skill");
    for prefix in ["| Read what happened |", "- `fleet session attach <ses>"] {
        assert!(
            skill.lines().any(|line| line.starts_with(prefix)
                && line.contains("`fleet session attach <ses>")
                && flags_in(line).contains("until-settled")),
            "{SKILL_DIR}/SKILL.md must document attach --until-settled at {prefix}"
        );
    }
}

#[test]
fn mcp_login_skill_documents_recoverable_invalid_callback() {
    let skill = std::fs::read_to_string(repo_root().join(SKILL_DIR).join("SKILL.md"))
        .expect("read fleet CLI skill");
    let login = skill
        .split("For an OAuth server,")
        .nth(1)
        .expect("OAuth login instructions")
        .split("`fleet mcp-server logout")
        .next()
        .expect("login paragraph");
    let login = squash(login);
    for required in [
        "InvalidRequest",
        "keeps the sign-in attempt open",
        "another callback URL",
    ] {
        assert!(
            login.contains(required),
            "OAuth login instructions must explain retrying an invalid pasted callback: missing {required:?}"
        );
    }
}

#[test]
fn session_skills_document_native_subagent_defaults() {
    for skill in ["skills/fleet-cli/SKILL.md", "skills/fleet-mcp/SKILL.md"] {
        let text = std::fs::read_to_string(repo_root().join(skill)).expect("read skill");
        let text = squash(&text);
        for required in [
            "disable_native_subagents",
            "`Workflow`",
            "`[codex]` defaults to `true`",
            "`[claude]` defaults to `false`",
            "`fleet_delegate`",
        ] {
            assert!(text.contains(required), "{skill} is missing {required:?}");
        }
    }
}

#[test]
fn acp_skills_document_automatic_approval_limits() {
    for skill in ["skills/fleet-cli/SKILL.md", "skills/fleet-mcp/SKILL.md"] {
        let text = std::fs::read_to_string(repo_root().join(skill)).expect("read skill");
        let text = squash(&text);
        for required in [
            "first permission request for each tool in the turn",
            "complete target in that same request",
            "32 permission requests in the turn, including refused requests",
            "ACP requests with only reject options go to the person",
            "Claude and Codex cancel requests that have no allow option",
        ] {
            assert!(text.contains(required), "{skill} is missing {required:?}");
        }
    }
}
