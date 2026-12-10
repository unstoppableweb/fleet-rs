//! Demo mode's stand-ins for what the daemon knows about harnesses, and the
//! pace of adding a project: no daemon, so the same shapes are made up here.

use std::sync::atomic::Ordering;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::Capabilities;
use fleet_core::capabilities::ModelInfo;
use fleet_core::model::{HarnessKind, PrepareStep, Project, ProjectState};
use fleet_protocol::{HarnessAgentInfo, HarnessInfo};

use crate::model::HarnessCatalog;

/// How long a demo project stays in each preparing step.
pub(super) const QUEUED_FOR: Duration = Duration::from_millis(400);
/// How long a demo project's mirror takes.
pub(super) const CLONES_FOR: Duration = Duration::from_millis(3_000);
/// A demo path or URL containing this fails to prepare, so the failed state
/// and its retry can be tried.
pub(super) const FAILING_MARKER: &str = "fail";

/// What a demo daemon says of Claude's setting sources, given the choice it
/// stored (`None`: none stored). Its pretend `config.toml` does not set the
/// key, so a reset loads none, as on a fresh install.
#[must_use]
pub fn demo_setting_sources(
    stored: Option<fleet_core::setting_sources::SettingSources>,
) -> fleet_protocol::ClaudeSettingSources {
    use fleet_protocol::SettingSourcesOrigin;
    fleet_protocol::ClaudeSettingSources {
        sources: stored.unwrap_or_default(),
        origin: if stored.is_some() {
            SettingSourcesOrigin::Stored
        } else {
            SettingSourcesOrigin::Default
        },
        config: None,
    }
}

/// What a demo daemon says of its agent limits, given the values it stored.
/// Its pretend `config.toml` sets none, and it never restarts, so a stored
/// session cap is shown as waiting for a restart. It notes a concurrency above
/// a quarter of the live-session budget, as fleetd does.
#[must_use]
pub fn demo_limits(
    stored: &std::collections::BTreeMap<fleet_core::limits::LimitKey, u64>,
) -> fleet_protocol::LimitsInfo {
    use fleet_core::limits::{LimitApplies, LimitKey};
    use fleet_protocol::{LimitInfo, LimitOrigin};
    let limits = LimitKey::ALL
        .into_iter()
        .map(|key| {
            let spec = key.spec();
            let chosen = stored.get(&key).copied();
            let value = chosen.unwrap_or(spec.default);
            LimitInfo {
                key: key.as_str().into(),
                value,
                origin: if chosen.is_some() {
                    LimitOrigin::Stored
                } else {
                    LimitOrigin::Default
                },
                config: None,
                default: spec.default,
                min: spec.min,
                max: spec.max,
                unit: spec.unit,
                applies: spec.applies,
                running: (spec.applies == LimitApplies::Restart && value != spec.default)
                    .then_some(spec.default),
            }
        })
        .collect::<Vec<_>>();
    let chosen = |key: LimitKey| {
        stored
            .get(&key)
            .copied()
            .unwrap_or_else(|| key.spec().default)
    };
    let (concurrency, live) = (
        chosen(LimitKey::MaxTreeConcurrency),
        chosen(LimitKey::MaxLiveSessions),
    );
    let notes = if concurrency.saturating_mul(4) > live {
        vec![format!(
            "max_tree_concurrency ({concurrency}) is more than a quarter of max_live_sessions \
             ({live}): a few busy trees can use every live session; other trees' delegations \
             then wait queued until one frees, and people's new sessions wait for an idle one \
             to park"
        )]
    } else {
        Vec::new()
    };
    fleet_protocol::LimitsInfo { limits, notes }
}

/// The harnesses a demo daemon lists: the real ones with a few models each,
/// one ACP agent, and the scripted fake (shown only with the launch option).
#[must_use]
pub fn demo_harnesses() -> HarnessCatalog {
    let levels = ["low", "medium", "high", "xhigh", "max"];
    // What the real adapters report: every one resumes and takes attached
    // files; Claude and Codex take input into a running turn and fork a
    // conversation, an ACP agent cannot, and the ACP agent has not said it
    // takes images.
    let caps = |effort: bool| Capabilities {
        model_select: true,
        reasoning_effort: effort,
        resume: true,
        attachments: true,
        image_input: true,
        ..Capabilities::default()
    };
    let steerable = |effort: bool| Capabilities {
        steer_mid_turn: true,
        fork: true,
        ..caps(effort)
    };
    let claude = HarnessInfo {
        kind: HarnessKind::Claude,
        agents: Vec::new(),
        effort_levels: levels.iter().map(|l| (*l).into()).collect(),
        default_agent: None,
        capabilities: Capabilities {
            endpoint_routing: true,
            ..steerable(true)
        },
        models: vec![
            ModelInfo::new("opus", "Opus")
                .describe("Opus 5.5 \u{b7} Best for everyday, complex tasks")
                .with_efforts(levels)
                .default_model(),
            ModelInfo::new("sonnet", "Sonnet")
                .describe("Sonnet 5.5 \u{b7} Efficient for routine tasks")
                .with_efforts(levels),
            ModelInfo::new("haiku", "Haiku").describe("Haiku 5.5 \u{b7} Fastest for quick answers"),
        ],
    };
    let codex_levels = ["low", "medium", "high"];
    let codex = HarnessInfo {
        kind: HarnessKind::Codex,
        agents: Vec::new(),
        effort_levels: Vec::new(),
        default_agent: None,
        capabilities: Capabilities {
            endpoint_routing: true,
            speed: true,
            ..steerable(true)
        },
        models: vec![
            ModelInfo::new("gpt-5-codex", "GPT-5 Codex")
                .describe("Tuned for coding")
                .with_efforts(codex_levels)
                .default_model(),
            ModelInfo::new("gpt-5", "GPT-5")
                .describe("General purpose")
                .with_efforts(codex_levels),
        ],
    };
    let acp = HarnessInfo {
        kind: HarnessKind::Acp,
        agents: vec![
            HarnessAgentInfo {
                select_options: Vec::new(),
                unavailable_reason: None,
                antigravity_preset: None,
                id: "gemini".into(),
                display_name: "Gemini".into(),
                effort_levels: Vec::new(),
                capabilities: Capabilities {
                    image_input: false,
                    ..caps(false)
                },
                models: vec![ModelInfo::new("flash", "Flash").default_model()],
                routed_catalogs: None,
            },
            HarnessAgentInfo {
                select_options: Vec::new(),
                unavailable_reason: None,
                antigravity_preset: Some(fleet_core::endpoint::AntigravityPreset::AutoRegistered),
                id: "antigravity".into(),
                display_name: "Antigravity".into(),
                effort_levels: Vec::new(),
                capabilities: caps(false),
                // agy lists its models once a session has opened.
                models: Vec::new(),
                routed_catalogs: None,
            },
        ],
        effort_levels: Vec::new(),
        default_agent: None,
        capabilities: caps(false),
        models: Vec::new(),
    };
    let fake = HarnessInfo {
        kind: HarnessKind::Fake,
        agents: Vec::new(),
        effort_levels: Vec::new(),
        default_agent: None,
        capabilities: steerable(true),
        models: vec![
            ModelInfo::new("fake-fast", "Fake fast").default_model(),
            ModelInfo::new("fake-deep", "Fake deep").with_efforts(codex_levels),
        ],
    };
    HarnessCatalog::from_list(vec![claude, codex, acp, fake], true)
        .with_mode_switching(true)
        .with_speed_selection(true)
}

/// A demo project that was just added: registered, mirror not made.
pub(super) fn preparing(mut project: Project) -> Project {
    project.default_branch = CompactString::default();
    project.state = ProjectState::Preparing {
        step: PrepareStep::Queued,
        note: None,
    };
    project
}

/// The same project one step on.
pub(super) fn cloning(mut project: Project) -> Project {
    project.state = ProjectState::Preparing {
        step: PrepareStep::Cloning,
        note: None,
    };
    project
}

/// How a demo preparation ends.
pub(super) fn settled(mut project: Project, ok: bool) -> Project {
    project.state = if ok {
        project.default_branch = "main".into();
        ProjectState::Ready
    } else {
        ProjectState::Failed {
            reason: "could not clone the repository: repository not found".to_owned(),
        }
    };
    project
}

/// Whether a demo source is one that fails.
pub(super) fn fails(source: &str) -> bool {
    source.contains(FAILING_MARKER)
}

/// The name Canopy web lists the demo's key under.
pub const DEMO_CANOPY_KEY_NAME: &str = "Fleet (workstation.local)";

/// The origin a demo Canopy account belongs to.
pub const DEMO_CANOPY_ORIGIN: &str = "https://canopy.example.com";

/// A made-up signed-in Canopy account; `expired` when Canopy rejected its
/// key. No real person, organization or key.
#[must_use]
pub fn demo_canopy_signed_in(expired: bool) -> fleet_core::canopy::CanopySignedIn {
    use fleet_core::canopy::{
        CanopyOrganization, CanopyRole, CanopySignedIn, CanopyTelemetry, CanopyUser,
    };
    let org = |id: &str, name: &str| CanopyOrganization {
        id: id.to_owned(),
        name: name.to_owned(),
    };
    CanopySignedIn {
        account: CanopyUser {
            id: "acct_demo".to_owned(),
            name: "Example User".to_owned(),
            email: "user@example.com".to_owned(),
            role: CanopyRole::Developer,
        },
        key_id: "key_demo".to_owned(),
        key_name: Some(DEMO_CANOPY_KEY_NAME.to_owned()),
        organizations: vec![org("org_1", "Example Org"), org("org_2", "Side Project")],
        personal_organization: None,
        teams: Vec::new(),
        capabilities: Vec::new(),
        entitlements: None,
        telemetry: CanopyTelemetry::default(),
        signed_in_at: fleet_core::Timestamp(fleet_core::Timestamp::now().0 - 2 * 86_400_000),
        expired,
    }
}

/// A demo Canopy account at [`DEMO_CANOPY_ORIGIN`] in `state`.
#[must_use]
pub fn demo_canopy_account(
    state: fleet_core::canopy::CanopyAccountState,
) -> fleet_core::canopy::CanopyAccount {
    fleet_core::canopy::CanopyAccount {
        origin: DEMO_CANOPY_ORIGIN.to_owned(),
        state,
        last_change: None,
    }
}

/// The demo daemon's Canopy account: signed in at first; a sign-in "finishes"
/// after a pause unless cancelled first. Nothing leaves the process.
#[derive(Debug, Default)]
pub(super) struct DemoCanopy {
    signed_out: std::sync::atomic::AtomicBool,
    /// The number of the sign-in waiting, 0 for none.
    waiting: std::sync::atomic::AtomicU64,
    /// The turn-signal choice: 0 never set (Canopy's default), 1 off, 2 on.
    turn_signal: std::sync::atomic::AtomicU8,
    /// The telemetry-ingest choice: off until set (the default).
    ingest: std::sync::atomic::AtomicBool,
    /// The last committed sign-in, replace or sign-out (fleetd's
    /// `last_change`): never a pending or cancelled attempt.
    last_change: std::sync::Mutex<Option<fleet_core::canopy::CanopyAccountChange>>,
}

/// How long a demo sign-in waits for its pretend browser.
const DEMO_SIGN_IN_FOR: Duration = Duration::from_secs(3);

impl DemoCanopy {
    /// Records a committed change as fleetd does (`seq` counts up from 1)
    /// and announces it, so the app re-reads the account on any page.
    fn commit(
        &self,
        kind: fleet_core::canopy::CanopyChangeKind,
        signed_in_after: bool,
        signed_in_before: bool,
        mailbox: &super::Mailbox,
    ) {
        let demo = demo_canopy_signed_in(false);
        let identity = || fleet_core::canopy::CanopyIdentity {
            email: demo.account.email.clone(),
            organization: demo.organizations.first().map(|org| org.name.clone()),
        };
        let mut last = self
            .last_change
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *last = Some(fleet_core::canopy::CanopyAccountChange {
            seq: last.as_ref().map_or(1, |c| c.seq + 1),
            kind,
            account: signed_in_after.then(identity),
            previous: signed_in_before.then(identity),
            at: fleet_core::Timestamp::now(),
        });
        drop(last);
        mailbox.push(super::Update::Event(
            fleet_protocol::EventBody::CatalogChanged(fleet_protocol::Catalog::Canopy),
        ));
    }

    fn account(&self) -> fleet_core::canopy::CanopyAccount {
        use fleet_core::canopy::CanopyAccountState;
        let mut account = demo_canopy_account(if self.signed_out.load(Ordering::Relaxed) {
            CanopyAccountState::SignedOut { reason: None }
        } else {
            let mut signed = demo_canopy_signed_in(false);
            signed.telemetry.turn_signal = match self.turn_signal.load(Ordering::Relaxed) {
                0 => None,
                choice => Some(choice == 2),
            };
            signed.telemetry.ingest = self.ingest.load(Ordering::Relaxed).then_some(true);
            CanopyAccountState::SignedIn(Box::new(signed))
        });
        account.last_change.clone_from(
            &self
                .last_change
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        account
    }

    /// Answers one Canopy command.
    pub(super) fn handle(
        self: &std::sync::Arc<Self>,
        command: &super::Command,
        mailbox: &std::sync::Arc<super::Mailbox>,
    ) {
        use fleet_core::canopy::{
            CanopyKeyCleanup, CanopySignInResult, CanopySignInStarted, CanopySignedOut,
        };

        use super::{Command, Update};
        use crate::model::CanopySignInUpdate;
        match command {
            Command::ReadCanopy { seq } | Command::RefreshCanopy { seq } => {
                let demo = super::demo_daemon_summary();
                mailbox.push(Update::CanopyAccount {
                    seq: *seq,
                    result: Ok(self.account()),
                    daemon: Some((demo.pid, demo.started_at)),
                });
            }
            &Command::CanopySignIn { id } => {
                self.waiting.store(id, Ordering::Relaxed);
                let started = CanopySignInStarted {
                    attempt: fleet_core::CanopySignInId::new(),
                    authorize_url: format!("{DEMO_CANOPY_ORIGIN}/authorize"),
                    redirect_uri: "http://127.0.0.1:0/callback".to_owned(),
                    expires_at: fleet_core::Timestamp(fleet_core::Timestamp::now().0 + 600_000),
                };
                mailbox.push(Update::CanopySignIn {
                    id,
                    update: CanopySignInUpdate::Started(Box::new(started)),
                });
                let (this, mailbox) = (std::sync::Arc::clone(self), std::sync::Arc::clone(mailbox));
                tokio::spawn(async move {
                    tokio::time::sleep(DEMO_SIGN_IN_FOR).await;
                    if this
                        .waiting
                        .compare_exchange(id, 0, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                    {
                        // Signing in again replaces the key the demo held, and
                        // the demo's revoke of it always works.
                        let replaced = !this.signed_out.swap(false, Ordering::Relaxed);
                        this.commit(
                            if replaced {
                                fleet_core::canopy::CanopyChangeKind::Replaced
                            } else {
                                fleet_core::canopy::CanopyChangeKind::SignedIn
                            },
                            true,
                            replaced,
                            &mailbox,
                        );
                        let cleanup = replaced.then(|| CanopyKeyCleanup {
                            revoked: true,
                            error: None,
                            key_name: DEMO_CANOPY_KEY_NAME.to_owned(),
                            unrevoked_key_ids: Vec::new(),
                        });
                        let account = Box::new(this.account());
                        mailbox.push(Update::CanopySignIn {
                            id,
                            update: CanopySignInUpdate::Finished(CanopySignInResult::SignedIn {
                                account,
                                cleanup,
                            }),
                        });
                    }
                });
            }
            &Command::CancelCanopySignIn { id, .. } => {
                let waiting = self.waiting.swap(0, Ordering::Relaxed);
                mailbox.push(Update::CanopyCancelled { id, result: Ok(()) });
                if waiting != 0 {
                    mailbox.push(Update::CanopySignIn {
                        id: waiting,
                        update: CanopySignInUpdate::Finished(CanopySignInResult::Cancelled),
                    });
                }
            }
            &Command::CanopySignOut { id } => {
                if !self.signed_out.swap(true, Ordering::Relaxed) {
                    self.commit(
                        fleet_core::canopy::CanopyChangeKind::SignedOut,
                        false,
                        true,
                        mailbox,
                    );
                }
                mailbox.push(Update::CanopySignedOut {
                    id,
                    result: Ok(CanopySignedOut {
                        revoked: true,
                        error: None,
                    }),
                });
            }
            // A made-up link: the demo app opens nothing.
            &Command::OpenCanopyWeb { id } => mailbox.push(Update::CanopyWebOpened {
                id,
                result: Ok(fleet_core::canopy::CanopyWebLink {
                    url: format!("{DEMO_CANOPY_ORIGIN}/"),
                }),
            }),
            &Command::SetCanopyTurnSignal { id, on } => {
                self.turn_signal
                    .store(if on { 2 } else { 1 }, Ordering::Relaxed);
                mailbox.push(Update::CanopyTurnSignal {
                    id,
                    result: Ok(self.account()),
                });
            }
            &Command::SetCanopyIngest { id, on } => {
                self.ingest.store(on, Ordering::Relaxed);
                mailbox.push(Update::CanopyIngest {
                    id,
                    result: Ok(self.account()),
                });
            }
            _ => {}
        }
    }
}
