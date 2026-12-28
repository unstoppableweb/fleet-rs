//! Background work: what an agent has started that keeps running after its
//! turn ends (a shell job, a background subagent, a workflow).
//!
//! A session that shows `Idle` may still be waiting on this work, and Claude
//! Code wakes the agent with a new turn when it finishes. The harness reports
//! the *live* set whenever it changes ([`BackgroundTask`], replace
//! semantics); the daemon keeps it on the session row
//! ([`Session::background`](crate::model::Session::background)) so a list, an
//! open and every upsert carry it. It is volatile: never persisted, empty
//! once the agent process is gone.
//!
//! The set is bounded ([`MAX_BACKGROUND_TASKS`]) and each description is one
//! short, scrubbed line ([`BackgroundTask::new`]): a task's description is
//! usually the shell command the agent wrote, and commands carry tokens.

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::Timestamp;
use crate::commands::one_line;
use crate::session_credential::display_text;

/// Most tasks one session reports; the rest are dropped (the oldest are kept).
pub const MAX_BACKGROUND_TASKS: usize = 16;

/// Longest description kept, in characters (the rest is cut with an ellipsis).
pub const MAX_BACKGROUND_DESCRIPTION: usize = 120;

/// Longest task id kept, in bytes. A longer id is a harness bug.
const MAX_ID_BYTES: usize = 96;

/// How much of a description is read before scrubbing it.
const SCRUB_WINDOW: usize = 512;

/// What kind of work a task is, for its glyph.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundKind {
    /// A shell command or a monitor watching one.
    Shell,
    /// A background subagent run by the harness itself.
    Agent,
    /// A scripted multi-agent workflow.
    Workflow,
    /// Anything else, including a kind newer than this build.
    #[default]
    #[serde(other)]
    Other,
}

impl BackgroundKind {
    /// The wire name (`shell`, `agent`, ...).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Shell => "shell",
            Self::Agent => "agent",
            Self::Workflow => "workflow",
            Self::Other => "other",
        }
    }
}

/// One live background task of a session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundTask {
    /// The harness's id for the task (stable while it runs).
    pub id: CompactString,
    /// What kind of work it is.
    #[serde(default)]
    pub kind: BackgroundKind,
    /// One scrubbed line: the command, or the agent's description (at most
    /// [`MAX_BACKGROUND_DESCRIPTION`] characters). Never empty.
    pub description: String,
    /// When fleet first saw the task running. The harness does not say when it
    /// started, so this is the time its first report reached the daemon.
    pub started_at: Timestamp,
    /// The task that launched this one (a subagent that started a shell), when
    /// the harness says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<CompactString>,
    /// A background agent's type (`general-purpose`, a custom agent's name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_type: Option<CompactString>,
    /// Fleet's identity for the task while it runs: issued by the daemon
    /// when it first sees the task and never reused (a harness can reuse
    /// its own id, and two tasks can share a start time). A forced
    /// handoff's consent names tasks by it. `None` until the daemon issues
    /// one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<crate::ids::ItemId>,
    /// The harness's own identity of this run of the task, when it reports
    /// one (Claude's `run_id`): a task the harness clears and starts again
    /// under the same id gets another, so fleet sees new work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<CompactString>,
    /// The harness's id was longer than fleet keeps and was cut: two such
    /// tasks can share `id` though their raw ids differ, so a repeated cut
    /// id marks the set truncated and a cut id never carries a token. Not
    /// on the wire.
    #[serde(skip)]
    pub cut: bool,
}

impl BackgroundTask {
    /// The task as a handoff's forced result lists it: its kind, a short id
    /// and when fleet first saw it. Never the description, which can hold a
    /// command line with credentials the scrubber does not catch.
    #[must_use]
    pub fn stop_label(&self) -> String {
        // The harness's id, made safe for a terminal: a control character
        // (an escape sequence) shows as `?`.
        let id: String = self
            .id
            .chars()
            .take(12)
            .map(|c| if c.is_control() { '?' } else { c })
            .collect();
        format!(
            "{} {id}, started {}",
            self.kind.as_str(),
            self.started_at.utc()
        )
    }

    /// A task first seen now, with its description scrubbed and cut to one
    /// line. An empty description reads as the kind's name.
    #[must_use]
    pub fn new(id: impl Into<CompactString>, kind: BackgroundKind, description: &str) -> Self {
        let mut id: CompactString = id.into();
        let cut = id.len() > MAX_ID_BYTES;
        if cut {
            id = id.chars().take(MAX_ID_BYTES / 4).collect();
        }
        let mut description = one_line(
            &scrub(&display_text(&one_line(description, SCRUB_WINDOW))),
            MAX_BACKGROUND_DESCRIPTION,
        );
        if description.is_empty() {
            kind.as_str().clone_into(&mut description);
        }
        Self {
            id,
            kind,
            description,
            started_at: Timestamp::now(),
            parent: None,
            agent_type: None,
            token: None,
            run: None,
            cut,
        }
    }

    /// Sets the launching task.
    #[must_use]
    pub fn with_parent(mut self, parent: impl Into<CompactString>) -> Self {
        self.parent = Some(parent.into());
        self
    }

    /// Sets the agent type.
    #[must_use]
    pub fn with_agent_type(mut self, agent_type: impl Into<CompactString>) -> Self {
        self.agent_type = Some(agent_type.into());
        self
    }

    /// Sets the start time.
    #[must_use]
    pub const fn started(mut self, at: Timestamp) -> Self {
        self.started_at = at;
        self
    }
}

/// Bounds a reported set: de-duplicated by id (the first wins) and at most
/// [`MAX_BACKGROUND_TASKS`] long.
#[must_use]
pub fn bounded(tasks: Vec<BackgroundTask>) -> Vec<BackgroundTask> {
    bound(tasks).0
}

/// [`bounded`], and whether it dropped work the set then does not list: a
/// task past the cap, or a second task under a listed id that is not the
/// same run (another run, no run to tell them apart, or two long ids cut to
/// the same prefix). More work runs than the set lists, and a forced
/// handoff, which stops all of it, is refused (it would stop work nobody
/// was shown). Only the same run listed twice is one task.
#[must_use]
pub fn bound(tasks: Vec<BackgroundTask>) -> (Vec<BackgroundTask>, bool) {
    let mut out: Vec<BackgroundTask> = Vec::with_capacity(tasks.len().min(MAX_BACKGROUND_TASKS));
    let mut truncated = false;
    for task in tasks {
        if let Some(seen) = out.iter().find(|t| t.id == task.id) {
            // Raw ids compare only when neither was cut.
            truncated |= seen.cut || task.cut || seen.run.is_none() || seen.run != task.run;
            continue;
        }
        if out.len() == MAX_BACKGROUND_TASKS {
            truncated = true;
            break;
        }
        out.push(task);
    }
    (out, truncated)
}

/// Gives each task in `tasks` the start time and the token of the same run
/// in `previous` (the same id and the same harness run), so a replaced set
/// keeps the clock and identity of work that was already running (a harness
/// reports a task's existence, not its age). Any other task, also one that
/// reuses an id under a new run, keeps neither: the daemon issues it a new
/// token, and no earlier consent covers it.
///
/// A task without a run identity has no reliable identity across reports:
/// it keeps its start time (display) but never its token, so a consent
/// given for it covers only the report it was shown in (fail closed).
pub fn carry_started(tasks: &mut [BackgroundTask], previous: &[BackgroundTask]) {
    for task in tasks {
        if let Some(old) = previous
            .iter()
            .find(|t| t.id == task.id && t.run == task.run)
        {
            task.started_at = old.started_at;
            // The same raw id (neither side cut) and the same run only.
            if task.run.is_some() && !task.cut && !old.cut {
                task.token = old.token;
            }
        }
    }
}

/// Words in a name that mark its value as a credential.
const SECRET_WORDS: [&str; 8] = [
    "token",
    "secret",
    "password",
    "passwd",
    "apikey",
    "api_key",
    "api-key",
    "credential",
];

/// Prefixes of well-known credential formats.
const SECRET_PREFIXES: [&str; 8] = [
    "sk-",
    "ghp_",
    "gho_",
    "ghs_",
    "github_pat_",
    "xoxb-",
    "xoxp-",
    "AKIA",
];

const REDACTED: &str = "<redacted>";

fn is_secret_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SECRET_WORDS.iter().any(|w| lower.contains(w))
        || lower.ends_with("_key")
        || lower.ends_with("-key")
        || lower == "key"
        || lower == "auth"
}

fn is_secret_shaped(word: &str) -> bool {
    SECRET_PREFIXES.iter().any(|p| word.starts_with(p)) && word.len() >= 12
}

/// Masks the credentials a command line usually carries: the value of a
/// `NAME=value` or `--name=value` whose name says secret, the word after
/// `--token`-style flags and `Bearer`/`Authorization:`, the user info of a URL
/// and tokens in well-known formats. Best effort for display, not a security
/// boundary: the tool call that started the task is in the transcript.
fn scrub(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut mask_next = false;
    for (i, word) in line.split(' ').enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let bare = word.trim_matches(|c| c == '"' || c == '\'');
        let scheme = bare.eq_ignore_ascii_case("bearer") || bare.eq_ignore_ascii_case("basic");
        if mask_next && !scheme {
            mask_next = false;
            out.push_str(REDACTED);
        } else if bare.eq_ignore_ascii_case("bearer") || bare.eq_ignore_ascii_case("authorization:")
        {
            mask_next = true;
            out.push_str(word);
        } else if let Some((name, _)) = word.split_once('=')
            && is_secret_name(name.trim_start_matches('-'))
        {
            out.push_str(name);
            out.push('=');
            out.push_str(REDACTED);
        } else if let Some(flag) = word.strip_prefix("--")
            && !flag.contains('=')
            && is_secret_name(flag)
        {
            mask_next = true;
            out.push_str(word);
        } else if is_secret_shaped(bare) {
            out.push_str(REDACTED);
        } else {
            out.push_str(&redact_userinfo(word));
        }
    }
    out
}

/// `scheme://user:pass@host` with the user info hidden.
fn redact_userinfo(word: &str) -> std::borrow::Cow<'_, str> {
    let Some(scheme_end) = word.find("://").map(|i| i + 3) else {
        return word.into();
    };
    let rest = &word[scheme_end..];
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    match rest[..authority_end].rfind('@') {
        Some(at) => format!("{}{REDACTED}@{}", &word[..scheme_end], &rest[at + 1..]).into(),
        None => word.into(),
    }
}

#[cfg(test)]
mod tests {

    /// A handoff's forced result names a task by kind, short id and start
    /// time: its description (a command line, maybe with a signed URL) never
    /// appears.
    #[test]
    fn a_stop_label_never_carries_the_description() {
        let mut task = BackgroundTask::new("bg-0123456789abcdef", BackgroundKind::Shell, "fetch");
        task.description = "curl https://example.invalid/x?X-Amz-Signature=fixture".into();
        task.started_at = crate::Timestamp(1_794_330_065_123);
        let label = task.stop_label();
        assert_eq!(label, "shell bg-012345678, started 2026-11-10 17:01:05 UTC");
        assert!(!label.contains("curl") && !label.contains("X-Amz-Signature"));
        // A control character in the harness's id never reaches a terminal.
        let mut odd = BackgroundTask::new("\u{1b}[31mbg", BackgroundKind::Agent, "x");
        odd.started_at = crate::Timestamp(0);
        assert_eq!(
            odd.stop_label(),
            "agent ?[31mbg, started 1970-01-01 00:00:00 UTC"
        );
    }
    use super::*;

    /// Two tasks under one listed id are hidden work unless they are the
    /// same run: the set is marked truncated (a force is then refused).
    #[test]
    fn a_repeated_id_marks_the_set_truncated_unless_it_is_the_same_run() {
        let with_run = |id: &str, run: Option<&str>| {
            let mut task = BackgroundTask::new(id, BackgroundKind::Shell, "x");
            task.run = run.map(Into::into);
            task
        };
        // Two long ids cut to the same prefix: distinct work, one listed id,
        // whatever their runs (equal runs too).
        let long = |tail: &str| format!("{}{tail}", "a".repeat(MAX_ID_BYTES));
        for runs in [("r1", "r2"), ("r1", "r1")] {
            let (listed, cut) = bound(vec![
                with_run(&long("1"), Some(runs.0)),
                with_run(&long("2"), Some(runs.1)),
            ]);
            assert_eq!((listed.len(), cut), (1, true), "{runs:?}");
        }
        // A cut id never carries a token: its raw id cannot be compared.
        let mut previous = with_run(&long("1"), Some("r1"));
        previous.token = Some(crate::ids::ItemId::new());
        let mut next = [with_run(&long("2"), Some("r1"))];
        carry_started(&mut next, std::slice::from_ref(&previous));
        assert_eq!(next[0].token, None);
        // Nor to a task whose raw id equals the held task's cut id.
        let mut plain = [with_run(&previous.id, Some("r1"))];
        assert!(!plain[0].cut);
        carry_started(&mut plain, std::slice::from_ref(&previous));
        assert_eq!(plain[0].token, None);
        // The same id under another run, or with no run to tell them apart.
        assert!(bound(vec![with_run("t", Some("r1")), with_run("t", Some("r2"))]).1);
        assert!(bound(vec![with_run("t", None), with_run("t", None)]).1);
        // The same run listed twice is one task.
        let (once, cut) = bound(vec![with_run("t", Some("r1")), with_run("t", Some("r1"))]);
        assert_eq!((once.len(), cut), (1, false));
    }

    fn described(text: &str) -> String {
        BackgroundTask::new("t", BackgroundKind::Shell, text).description
    }

    #[test]
    fn a_description_is_one_bounded_line() {
        let long = format!("while true; do\n  sleep 60;\ndone {}", "x".repeat(400));
        let d = described(&long);
        assert!(!d.contains('\n'));
        assert!(d.starts_with("while true; do sleep 60; done"));
        assert_eq!(d.chars().count(), MAX_BACKGROUND_DESCRIPTION);
        assert!(d.ends_with('…'));
    }

    #[test]
    fn an_empty_description_reads_as_the_kind() {
        assert_eq!(described("  \n "), "shell");
    }

    #[test]
    fn credentials_in_a_command_are_masked() {
        assert_eq!(
            described("GITHUB_TOKEN=abc123 npm run gate"),
            "GITHUB_TOKEN=<redacted> npm run gate"
        );
        assert_eq!(
            described("curl --header 'Authorization: Bearer abc.def' https://x.test"),
            "curl --header 'Authorization: Bearer <redacted> https://x.test"
        );
        assert_eq!(
            described("deploy --api-key=hunter2 --region eu"),
            "deploy --api-key=<redacted> --region eu"
        );
        assert_eq!(
            described("login --password hunter2 --user me"),
            "login --password <redacted> --user me"
        );
        assert_eq!(
            described("git clone https://me:pw@host.test/repo.git"),
            "git clone https://<redacted>@host.test/repo.git"
        );
        assert_eq!(
            described("echo ghp_0123456789abcdef0123"),
            "echo <redacted>"
        );
    }

    #[test]
    fn ordinary_words_are_not_masked() {
        let text = "cargo test --workspace -- --nocapture KEYBOARD=us monkey=1";
        assert_eq!(described(text), text);
    }

    #[test]
    fn a_reported_set_is_deduplicated_and_capped() {
        let mut tasks: Vec<BackgroundTask> = (0..40)
            .map(|i| BackgroundTask::new(format!("t{i}"), BackgroundKind::Agent, "work"))
            .collect();
        tasks.insert(1, BackgroundTask::new("t0", BackgroundKind::Shell, "dup"));
        let tasks = bounded(tasks);
        assert_eq!(tasks.len(), MAX_BACKGROUND_TASKS);
        assert_eq!(tasks[0].kind, BackgroundKind::Agent);
        assert_eq!(tasks[1].id, "t1");
    }

    #[test]
    fn an_unknown_kind_decodes_as_other() {
        let json = r#"{"id":"a","kind":"hologram","description":"d","started_at":5}"#;
        let task: BackgroundTask = serde_json::from_str(json).expect("decodes");
        assert_eq!(task.kind, BackgroundKind::Other);
        assert_eq!(task.parent, None);
    }
}
