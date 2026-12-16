//! Opt-in live tests: toggling plugins and individual skills on real Claude
//! and Codex sessions, through the daemon, between turns.
//!
//! The fixture plugin (`crates/fleet-plugins/tests/fixtures/codeword`) has
//! skills whose bodies tell the model to answer with a fixed codeword that
//! appears nowhere else (not in the skill descriptions, not in the prompt), so
//! an answer containing it proves the skill was available and loaded. A skill
//! is only ever checked "off" while its codeword has not appeared in the
//! conversation yet: Codex carries the history over a capability transition,
//! and a model that has already seen a codeword can repeat it from memory.
//!
//! Costs a few cents, so each test is `#[ignore]`d and also gated on
//! `FLEET_LIVE_TESTS=1`:
//!
//! ```text
//! FLEET_LIVE_TESTS=1 cargo test -p fleet-daemon --features live --test live_plugins -- --ignored --nocapture
//! ```
//!
//! Nothing here can edit files: Claude runs with only its `Skill` tool, Codex
//! with an approval policy of `never` and a read-only sandbox, both in a
//! scratch directory. (Claude keeps its transcripts: switching a plugin that
//! has an MCP server restarts the process with `--resume`.) Codex also loads the user's own `~/.codex` plugins for
//! these threads (`features.plugins=true`); `FLEET_LIVE_CODEX_MODEL` overrides
//! the model (default: the cheapest one on the author's account).

#![expect(clippy::print_stderr, reason = "live test: report what happened")]
#![expect(
    clippy::unwrap_used,
    reason = "live test: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::SessionId;
use fleet_core::event::{ContentBlock, ItemBody, Role, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, SessionState};
use fleet_core::plugins::{PluginPatch, PluginSource, SkillRef};
use fleet_daemon::bus::Delivery;
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::plugins::SelectionChange;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
use fleet_harness_codex::{CodexConfig, CodexDriver, ModePolicies, ModePolicy};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::CreateSession;
use parking_lot::Mutex;

const WAIT: Duration = Duration::from_secs(240);
const PLUGIN: &str = "fleet-codeword";
const ALPHA: &str = "ALPHA-7731";
const BETA: &str = "BETA-4242";
const GAMMA: &str = "GAMMA-9090";

fn live() -> bool {
    std::env::var("FLEET_LIVE_TESTS").as_deref() == Ok("1")
}

fn codex_model() -> Option<String> {
    match std::env::var("FLEET_LIVE_CODEX_MODEL") {
        Ok(m) if m.is_empty() => None,
        Ok(m) => Some(m),
        Err(_) => Some("gpt-6-luna".to_owned()),
    }
}

fn fixture(layout: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../fleet-plugins/tests/fixtures/codeword")
        .join(layout)
}

struct Live {
    kernel: Arc<Kernel>,
    session: SessionId,
    events: Arc<Mutex<Vec<EventBody>>>,
    _home: tempfile::TempDir,
    _work: tempfile::TempDir,
}

async fn start(
    drivers: DriverRegistry,
    supervisor: Supervisor,
    harness: HarnessRef,
    model: Option<&str>,
    layout: &str,
) -> Live {
    let home = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path().join("fleet")),
        DaemonConfig {
            limits: Limits {
                idle_park_after: Duration::from_hours(1),
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        drivers,
        supervisor,
    )
    .await
    .unwrap();
    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&events);
    tokio::spawn(async move {
        while let Some(d) = sub.next().await {
            if let Delivery::Event(e) = d {
                sink.lock().push((*e.body).clone());
            }
        }
    });
    let (entry, _) = kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: fixture(layout),
            root: None,
        })
        .await
        .unwrap();
    eprintln!(
        "catalog: {} {:?} ({} skills)",
        entry.name,
        entry.layouts,
        entry.inventory.skills.len()
    );
    // Everything on.
    let session = kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                speed: None,
                mcp_servers: Some(Vec::new()),
                harness,
                worktree: None,
                cwd: Some(work.path().to_owned()),
                model: model.map(Into::into),
                permission_mode: Some(PermissionMode::FullAccess),
                endpoint: None,
                title: Some("live plugins".into()),
                no_endpoint: false,
                reasoning_effort: None,
                plugins: Some(vec![PLUGIN.into()]),
                disabled_skills: Vec::new(),
                initial_prompt: None,
            },
        )
        .await
        .unwrap();
    eprintln!("session {}", session.id);
    Live {
        kernel,
        session: session.id,
        events,
        _home: home,
        _work: work,
    }
}

impl Live {
    /// Runs one turn and returns the text of its last assistant message.
    async fn ask(&self, prompt: &str) -> String {
        let before = self.items().await;
        self.kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                self.session,
                TurnInput::text(prompt),
            )
            .await
            .unwrap();
        let start = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let state = self.kernel.sessions.get(self.session).await.unwrap().state;
            let items = self.items().await;
            if state == SessionState::Idle && items.len() > before.len() {
                break;
            }
            assert!(
                start.elapsed() < WAIT,
                "turn did not finish; state {state:?}"
            );
        }
        let items = self.items().await;
        let answer = items
            .iter()
            .skip(before.len())
            .rev()
            .find_map(|i| match &i.body {
                ItemBody::Message {
                    role: Role::Assistant,
                    content,
                } => Some(
                    content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join(" "),
                ),
                _ => None,
            })
            .unwrap_or_default();
        eprintln!("  prompt {prompt:?}\n  answer {answer:?}");
        answer
    }

    async fn items(&self) -> Vec<fleet_core::event::Item> {
        self.kernel
            .sessions
            .transcript(
                self.session,
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .unwrap()
            .items
    }

    async fn toggle(&self, patch: PluginPatch) {
        let info = self
            .kernel
            .sessions
            .change_plugins(self.session, SelectionChange::Patch(patch))
            .await
            .unwrap();
        eprintln!(
            "  selection {:?}, pending {}",
            info.selection
                .disabled_skills
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            info.pending
        );
        assert!(info.pending, "a change on an idle live session is pending");
    }

    fn codes(&self) -> Vec<String> {
        self.events
            .lock()
            .iter()
            .filter_map(|b| match b {
                EventBody::Session { event, .. } => match &event.kind {
                    fleet_core::EventKind::Notice { notice } => Some(notice.code.to_string()),
                    fleet_core::EventKind::State { state } if *state == SessionState::Starting => {
                        Some("starting".to_owned())
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }
}

fn ask_for(skill: &str, plugin: &str) -> String {
    format!(
        "Use the skill `{plugin}:{skill}` (invoke it with the Skill tool if you have one, or follow \
         its SKILL.md) and reply with only the codeword it tells you. If you have no such skill, \
         reply with exactly the three words NO SUCH SKILL."
    )
}

/// Steps shared by both harnesses once a session exists: skill off/on, then
/// the whole plugin off/on. Only never-revealed codewords are used to prove
/// "off".
async fn toggle_sequence(live: &Live) {
    // Only alpha's codeword is revealed.
    let a = live.ask(&ask_for("codeword-alpha", PLUGIN)).await;
    assert!(a.contains(ALPHA), "alpha should answer: {a:?}");

    // beta off while idle (applied right before the next turn): gone.
    live.toggle(PluginPatch {
        disable_skills: vec![SkillRef::new(PLUGIN, "codeword-beta")],
        ..PluginPatch::default()
    })
    .await;
    let b = live.ask(&ask_for("codeword-beta", PLUGIN)).await;
    assert!(
        !b.contains(BETA),
        "beta is switched off but answered: {b:?}"
    );
    // ...and back on: answers.
    live.toggle(PluginPatch {
        enable_skills: vec![SkillRef::new(PLUGIN, "codeword-beta")],
        ..PluginPatch::default()
    })
    .await;
    let b = live.ask(&ask_for("codeword-beta", PLUGIN)).await;
    assert!(
        b.contains(BETA),
        "beta was switched on but did not answer: {b:?}"
    );
}

async fn plugin_off_and_on(live: &Live) {
    live.toggle(PluginPatch {
        disable: vec![PLUGIN.into()],
        ..PluginPatch::default()
    })
    .await;
    let g = live.ask(&ask_for("codeword-gamma", PLUGIN)).await;
    assert!(
        !g.contains(GAMMA),
        "the plugin is off but gamma answered: {g:?}"
    );
    live.toggle(PluginPatch {
        enable: vec![PLUGIN.into()],
        ..PluginPatch::default()
    })
    .await;
    let g = live.ask(&ask_for("codeword-gamma", PLUGIN)).await;
    assert!(
        g.contains(GAMMA),
        "the plugin is back on but gamma did not answer: {g:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn claude_skills_toggle_between_turns_in_place_and_plugins_with_a_resume() {
    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let supervisor = Supervisor::new();
    let claude = ClaudeDriver::new(
        ClaudeConfig {
            // Only the Skill tool.
            extra_args: vec!["--tools".into(), "Skill".into()],
            ..ClaudeConfig::default()
        },
        supervisor.clone(),
    );
    let live = start(
        DriverRegistry::new().with(Arc::new(claude)),
        supervisor,
        HarnessRef::new(HarnessKind::Claude),
        Some("haiku"),
        "claude",
    )
    .await;

    toggle_sequence(&live).await;
    let codes = live.codes();
    assert_eq!(
        codes.iter().filter(|c| *c == "starting").count(),
        1,
        "skill toggles switched in place: the process was never restarted ({codes:?})"
    );
    assert!(
        codes.iter().filter(|c| *c == "plugins_applied").count() >= 2,
        "{codes:?}"
    );

    // The plugin declares an MCP server, which Claude only takes at launch:
    // switching the whole plugin is a restart + --resume.
    plugin_off_and_on(&live).await;
    let codes = live.codes();
    eprintln!("notices and starts: {codes:?}");
    assert_eq!(
        codes.iter().filter(|c| *c == "starting").count(),
        3,
        "off and on each restarted the process once: {codes:?}"
    );
    live.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs the real codex CLI; set FLEET_LIVE_TESTS=1"]
async fn codex_skills_toggle_between_turns_through_a_capability_transition() {
    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let supervisor = Supervisor::new();
    let read_only = ModePolicy {
        approval: fleet_harness_codex::protocol::ApprovalPolicy::Never,
        sandbox: fleet_harness_codex::protocol::SandboxMode::ReadOnly,
        network_access: false,
    };
    let codex = CodexDriver::with_supervisor(
        CodexConfig {
            mode_policies: ModePolicies {
                ask: read_only,
                accept_edits: read_only,
                plan: read_only,
                full_access: read_only,
            },
            ..CodexConfig::default()
        },
        supervisor.clone(),
    );
    // A Claude-layout plugin on a Codex session: projected to Codex roots.
    let model = codex_model();
    let live = start(
        DriverRegistry::new().with(Arc::new(codex)),
        supervisor,
        HarnessRef::new(HarnessKind::Codex),
        model.as_deref(),
        "claude",
    )
    .await;

    toggle_sequence(&live).await;
    plugin_off_and_on(&live).await;
    // The conversation carried over every transition.
    let recall = live
        .ask("Without using any skill: what was the very first codeword you answered with in this conversation? Reply with just that word, or NONE.")
        .await;
    assert!(
        recall.contains(ALPHA),
        "history was lost across the transitions: {recall:?}"
    );
    eprintln!("notices and starts: {:?}", live.codes());
    live.kernel.shutdown().await;
}

use ::tempfile as test_tempdir;
