//! The Interrupted Sessions screenshots and their end-to-end checks,
//! headlessly: the sidebar row, the page with rows ticked, its empty state,
//! and the Settings choice. The demo fleet stands in for the daemon, with a
//! few of its sessions marked interrupted by mixed causes;
//! the daemon's answers are pushed through the mailbox as the bridge would.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use fleet_core::Timestamp;
use fleet_core::model::{
    Interruption, InterruptionCause, OnRestart, UsageLimitKind, UsageLimitStop,
};
use fleet_protocol::{EventBody, OnRestartInfo};
use gpui::{px, size};

use super::{HeadlessApp, SHOT_SIZE, expect};
use crate::bridge::{Command, DemoWorld, Update};
use crate::model::{ExpandDefaults, InterruptedFilter, Model, SettingsSection, Snapshot};
use crate::theme::ThemeMode;

/// Where the Interrupted Sessions row sits: the sidebar's footer rows are
/// 32px, 4px up from the 28px status bar, this one above Plugins and Settings.
const ROW: (f32, f32) = (100.0, SHOT_SIZE.1 - 112.0);

/// The demo fleet with its first top-level sessions and two trees' delegates
/// interrupted: mixed causes, some mid-turn, one failed resume.
fn fleet() -> Model {
    let mut snapshot = DemoWorld::new(80).snapshot();
    let now = Timestamp::now().0;
    let shutdown_tree = snapshot
        .sessions
        .iter()
        .filter(|row| row.parent.is_none())
        .nth(9)
        .map(|row| row.id);
    if let Some(root) = shutdown_tree
        && let Some(extra_delegate) = snapshot
            .sessions
            .iter_mut()
            .filter(|row| row.parent.is_none())
            .nth(10)
    {
        extra_delegate.parent = Some(root);
        extra_delegate.root = root;
        extra_delegate.depth = 1;
    }
    let mut roots = 0;
    let mut tree = None;
    let mut usage_child = false;
    let mut crash_delegate = false;
    let mut usage_delegate = false;
    for row in &mut snapshot.sessions {
        let top = row.parent.is_none();
        let under_crash_tree = tree.is_some_and(|t| row.root == t);
        let under_shutdown_tree = shutdown_tree.is_some_and(|t| row.root == t);
        if !(under_crash_tree
            || under_shutdown_tree
            || top && roots < 5
            || top && shutdown_tree == Some(row.id))
        {
            continue;
        }
        let n = if top {
            roots += 1;
            roots
        } else {
            0
        };
        let (cause, limit) = if top && n == 1 {
            (InterruptionCause::Crash, None)
        } else if !top && under_crash_tree && !usage_child {
            usage_child = true;
            (
                InterruptionCause::UsageLimit,
                Some(UsageLimitStop {
                    resets_at: Some(now / 1_000 + 30 * 60),
                    kind: UsageLimitKind::Account,
                    endpoint: None,
                    short_retry: false,
                }),
            )
        } else if !top && under_shutdown_tree && !crash_delegate {
            crash_delegate = true;
            (InterruptionCause::Crash, None)
        } else if !top && under_shutdown_tree && !usage_delegate {
            usage_delegate = true;
            (
                InterruptionCause::UsageLimit,
                Some(UsageLimitStop {
                    resets_at: None,
                    kind: UsageLimitKind::Unknown,
                    endpoint: None,
                    short_retry: false,
                }),
            )
        } else if top && n == 2 {
            (
                InterruptionCause::UsageLimit,
                Some(UsageLimitStop {
                    resets_at: None,
                    kind: UsageLimitKind::Unknown,
                    endpoint: None,
                    short_retry: false,
                }),
            )
        } else {
            (InterruptionCause::Shutdown, None)
        };
        row.interrupted = Some(Box::new(Interruption {
            at: Timestamp(now - 4 * 60_000 - i64::from(n) * 1_000),
            cause,
            mid_turn: n % 2 == 1,
            cancelled_approvals: 0,
            continued: false,
            resume_error: (n == 3)
                .then(|| "the harness exited before it was ready (exit code 1)".to_owned()),
            limit,
        }));
        if top && tree.is_none() {
            tree = Some(row.id);
        }
    }
    Model::from_snapshot(snapshot, ExpandDefaults::default())
}

impl HeadlessApp {
    fn daemon_chooses(&mut self, on_restart: OnRestart) {
        self.push(&mut vec![Update::OnRestart(Ok(Some(OnRestartInfo {
            on_restart,
            stored: true,
        })))]);
        self.settle();
    }
}

/// Writes `name-{theme}.png` for the current theme and records it.
fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, out: &mut Vec<PathBuf>) -> Result<()> {
    let theme = if app.is_light() { "light" } else { "dark" };
    let path = dir.join(format!("{name}-{theme}.png"));
    app.screenshot(&path)?;
    out.push(path);
    Ok(())
}

/// The shots: `interrupted-nav-`, `interrupted-page-` (two rows ticked),
/// the Usage limit and Restart filters, `settings-on-restart-` in dark and
/// light, `interrupted-empty-filter-dark` and `interrupted-empty-dark`.
/// Checks the filters, action scopes, sidebar visibility and rows clearing.
/// Returns the files written.
///
/// # Errors
///
/// When a shot cannot be written or a check fails.
pub fn render_interrupted_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut written = Vec::new();
    let mut app = HeadlessApp::new(
        size(px(SHOT_SIZE.0), px(SHOT_SIZE.1)),
        ThemeMode::Dark,
        fleet(),
    )?;
    app.settle();
    let rows = app.with_state(|s, _| s.model.interrupted().len());
    expect(rows == 6, &format!("six top-level rows, got {rows}"))?;
    let (usage_child, usage_root, crash_root) = app.with_state(|s, _| {
        let has_cause = |row: &crate::model::SessionRow, cause| {
            row.interrupted
                .as_ref()
                .is_some_and(|record| record.cause == cause)
        };
        let crash_root = s
            .model
            .sessions()
            .find(|row| row.parent.is_none() && has_cause(row, InterruptionCause::Crash))
            .map(|row| row.id);
        // The fixture has a usage-limit delegate under the crash root and
        // another under the shutdown root; pick the crash root's by its root,
        // since session iteration order is not fixed.
        let usage_child = s
            .model
            .sessions()
            .find(|row| {
                row.parent.is_some()
                    && Some(row.root) == crash_root
                    && has_cause(row, InterruptionCause::UsageLimit)
            })
            .map(|row| row.id);
        let usage_root = s
            .model
            .sessions()
            .find(|row| row.parent.is_none() && has_cause(row, InterruptionCause::UsageLimit))
            .map(|row| row.id);
        (usage_child, usage_root, crash_root)
    });
    let Some(usage_child) = usage_child else {
        anyhow::bail!("fixture has no usage-limit delegate");
    };
    let Some(usage_root) = usage_root else {
        anyhow::bail!("fixture has no usage-limit root");
    };
    let Some(crash_root) = crash_root else {
        anyhow::bail!("fixture has no crash root");
    };
    let (shutdown_root, crash_delegate, usage_delegate) = app.with_state(|s, _| {
        let shutdown_root = s
            .model
            .sessions()
            .find(|row| {
                row.parent.is_none()
                    && row
                        .interrupted
                        .as_ref()
                        .is_some_and(|record| record.cause == InterruptionCause::Shutdown)
                    && [InterruptionCause::Crash, InterruptionCause::UsageLimit]
                        .into_iter()
                        .all(|cause| {
                            s.model.sessions().any(|delegate| {
                                delegate.parent.is_some()
                                    && delegate.root == row.id
                                    && delegate
                                        .interrupted
                                        .as_ref()
                                        .is_some_and(|record| record.cause == cause)
                            })
                        })
            })
            .map(|row| row.id);
        let has_cause_under = |id, cause| {
            s.model
                .sessions()
                .find(|row| {
                    row.parent.is_some()
                        && row.root == id
                        && row
                            .interrupted
                            .as_ref()
                            .is_some_and(|record| record.cause == cause)
                })
                .map(|row| row.id)
        };
        (
            shutdown_root,
            shutdown_root.and_then(|id| has_cause_under(id, InterruptionCause::Crash)),
            shutdown_root.and_then(|id| has_cause_under(id, InterruptionCause::UsageLimit)),
        )
    });
    let Some(shutdown_root) = shutdown_root else {
        anyhow::bail!("fixture has no shutdown root");
    };
    let Some(crash_delegate) = crash_delegate else {
        anyhow::bail!("fixture has no crash delegate under the shutdown root");
    };
    let Some(usage_delegate) = usage_delegate else {
        anyhow::bail!("fixture has no usage-limit delegate under the shutdown root");
    };
    let (usage_child_root, child_has_reset, root_has_unknown_reset) = app.with_state(|s, _| {
        let child = s.model.session(usage_child);
        let usage_root = s.model.session(usage_root);
        (
            child.map(|row| row.root),
            child
                .and_then(|row| row.interrupted.as_ref())
                .and_then(|record| record.limit.as_ref())
                .is_some_and(|limit| limit.resets_at.is_some()),
            usage_root
                .and_then(|row| row.interrupted.as_ref())
                .and_then(|record| record.limit.as_ref())
                .is_some_and(|limit| {
                    limit.resets_at.is_none() && limit.kind == UsageLimitKind::Unknown
                }),
        )
    });
    expect(
        usage_child_root == Some(crash_root) && child_has_reset && root_has_unknown_reset,
        &format!(
            "fixture has a reset time under a crash root and an unknown usage-limit root (child root: {usage_child_root:?}, crash root: {crash_root:?}, child reset: {child_has_reset}, root reset unknown: {root_has_unknown_reset})"
        ),
    )?;
    expect(
        app.with_state(|s, _| s.shows_interrupted()),
        "a usage limit shows the sidebar row before manual mode",
    )?;
    app.daemon_chooses(OnRestart::AutoResume);
    expect(
        app.with_state(|s, _| s.shows_interrupted()),
        "a usage limit shows the sidebar row in auto mode",
    )?;
    app.daemon_chooses(OnRestart::Manual);
    expect(
        app.with_state(|s, _| s.shows_interrupted()),
        "the row shows in manual mode",
    )?;

    for _ in 0..2 {
        shot(&mut app, dir, "interrupted-nav", &mut written)?;
        app.toggle_theme();
    }

    app.click_at(ROW.0, ROW.1);
    expect(
        app.with_state(|s, _| s.interrupted_page_open()),
        "clicking the row opens the page",
    )?;
    app.with_state(|s, cx| {
        s.commands.clear();
        s.resume_interrupted(false, cx);
        s.dismiss_interrupted(cx);
    });
    expect(
        app.with_state(|s, _| s.commands.is_empty()),
        "nothing ticked: the selection buttons send nothing",
    )?;
    let ids: Vec<_> = app.with_state(|s, _| {
        let mut ids: Vec<_> = s.model.interrupted().rows().collect();
        ids.sort_by_key(|id| {
            std::cmp::Reverse(
                s.model
                    .session(*id)
                    .and_then(|r| r.interrupted.as_ref())
                    .map(|i| i.at),
            )
        });
        ids
    });
    let (first, third) = (ids[0], ids[2]);
    app.with_state(|s, cx| {
        s.toggle_interrupted(first, cx);
        s.toggle_interrupted(third, cx);
    });
    for _ in 0..2 {
        shot(&mut app, dir, "interrupted-page", &mut written)?;
        app.toggle_theme();
    }
    app.with_state(|s, cx| s.resume_interrupted(false, cx));
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(
            sent.as_slice(),
            [Command::ResumeInterrupted { sessions: Some(picked), cause: None }]
                if picked.len() == 2
        ),
        &format!("Resume selected sends the two ticked rows, sent {sent:?}"),
    )?;
    app.with_state(|s, cx| {
        s.commands.clear();
        s.dismiss_interrupted(cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(
            sent.as_slice(),
            [Command::DismissInterrupted {
                sessions: Some(picked),
                cause: None
            }] if picked.len() == 2
        ),
        &format!("Dismiss selected sends the two ticked rows without a cause, sent {sent:?}"),
    )?;

    app.with_state(|s, cx| {
        s.set_interrupted_filter(InterruptedFilter::UsageLimit, cx);
    });
    expect(
        app.with_state(|s, _| s.model.interrupted().picked().is_none()),
        "changing the filter clears the old selection",
    )?;
    let usage_rows = app.with_state(|s, _| {
        s.model
            .interrupted()
            .rows_for(InterruptedFilter::UsageLimit)
            .collect::<Vec<_>>()
    });
    expect(
        usage_rows.len() == 3
            && usage_rows.contains(&usage_child)
            && usage_rows.contains(&usage_root)
            && usage_rows.contains(&usage_delegate)
            && !usage_rows.contains(&crash_root),
        "usage-limit filter shows matching delegates and roots as rows",
    )?;
    let (root, cleared_root) = app
        .with_state(|s, _| {
            s.model.session(shutdown_root).map(|row| {
                let root = demo_session(row);
                let mut cleared_root = root.clone();
                cleared_root.interrupted = None;
                (root, cleared_root)
            })
        })
        .context("fixture has no shutdown root session")?;
    app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
        cleared_root,
    ))]);
    app.settle();
    app.with_state(|s, cx| s.toggle_interrupted(usage_delegate, cx));
    app.push(&mut vec![Update::Event(EventBody::SessionUpserted(root))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.model.interrupted().is_picked(usage_delegate)),
        "a live root update keeps a tick on a visible usage-limit delegate",
    )?;
    let relisted = app.with_state(|s, _| {
        Model::from_snapshot(
            Snapshot {
                sessions: s.model.sessions().cloned().collect(),
                ..Snapshot::default()
            },
            ExpandDefaults::default(),
        )
    });
    app.push(&mut vec![Update::Model(Box::new(relisted))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.model.interrupted().is_picked(usage_delegate)),
        "relist keeps a tick on a usage-limit delegate visible under its filter",
    )?;
    let restart_rows = app.with_state(|s, _| {
        s.model
            .interrupted()
            .rows_for(InterruptedFilter::Restart)
            .collect::<Vec<_>>()
    });
    expect(
        restart_rows.len() == 5
            && !restart_rows.contains(&usage_child)
            && !restart_rows.contains(&usage_root),
        "restart filter excludes usage-limit records",
    )?;
    let all_rows = app.with_state(|s, _| s.model.interrupted().rows().collect::<Vec<_>>());
    expect(
        all_rows.len() == 6 && all_rows.contains(&crash_root) && !all_rows.contains(&usage_child),
        "All still groups the usage-limit child under the crash root",
    )?;
    shot(&mut app, dir, "interrupted-usage-filter", &mut written)?;

    app.with_state(|s, cx| {
        s.commands.clear();
        s.resume_interrupted(true, cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(
            sent.as_slice(),
            [Command::ResumeInterrupted {
                sessions: None,
                cause: Some(InterruptionCause::UsageLimit)
            }]
        ),
        &format!("usage-limit Resume all sends all with its cause, sent {sent:?}"),
    )?;

    app.with_state(|s, cx| s.set_interrupted_filter(InterruptedFilter::Restart, cx));
    shot(&mut app, dir, "interrupted-restart-filter", &mut written)?;
    app.with_state(|s, cx| {
        s.commands.clear();
        s.toggle_interrupted(shutdown_root, cx);
        s.resume_interrupted(false, cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    let has_exact_cause = |cause, member| {
        sent.iter().any(|command| {
            matches!(
                command,
                Command::ResumeInterrupted {
                    sessions: Some(sessions),
                    cause: Some(actual),
                } if *actual == cause && sessions.as_slice() == [member]
            )
        })
    };
    expect(
        sent.len() == 2
            && has_exact_cause(InterruptionCause::Shutdown, shutdown_root)
            && has_exact_cause(InterruptionCause::Crash, crash_delegate),
        &format!(
            "Restart selected names the shutdown root and crash delegate under their own causes, sent {sent:?}"
        ),
    )?;

    app.with_state(|s, cx| {
        s.commands.clear();
        s.dismiss_interrupted(cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(
            sent.as_slice(),
            [Command::DismissInterrupted {
                sessions: Some(sessions),
                cause: Some(InterruptionCause::Shutdown),
            }] if sessions.as_slice() == [shutdown_root]
        ),
        &format!(
            "Restart Dismiss selected names only the ticked shutdown root, not its crash or usage-limit delegates, sent {sent:?}"
        ),
    )?;

    app.with_state(|s, cx| {
        s.commands.clear();
        s.resume_interrupted(true, cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(
            sent.as_slice(),
            [
                Command::ResumeInterrupted {
                    sessions: None,
                    cause: Some(InterruptionCause::Shutdown)
                },
                Command::ResumeInterrupted {
                    sessions: None,
                    cause: Some(InterruptionCause::Crash)
                },
            ]
        ),
        &format!("restart Resume all sends all once per restart cause, sent {sent:?}"),
    )?;

    app.with_state(|s, cx| {
        s.set_interrupted_filter(InterruptedFilter::UsageLimit, cx);
        s.toggle_interrupted(usage_delegate, cx);
        s.commands.clear();
        s.resume_interrupted(false, cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(
            sent.as_slice(),
            [Command::ResumeInterrupted {
                sessions: Some(sessions),
                cause: Some(InterruptionCause::UsageLimit),
            }] if sessions.as_slice() == [usage_delegate]
        ),
        &format!(
            "Usage limit selected names only the usage delegate under its cause, sent {sent:?}"
        ),
    )?;

    let mut events: Vec<Update> = app.with_state(|s, _| {
        s.model
            .sessions()
            .filter(|row| {
                row.interrupted.as_ref().is_some_and(|record| {
                    matches!(
                        record.cause,
                        InterruptionCause::Shutdown | InterruptionCause::Crash
                    )
                })
            })
            .map(|row| {
                let mut session = demo_session(row);
                session.interrupted = None;
                Update::Event(EventBody::SessionUpserted(session))
            })
            .collect()
    });
    app.push(&mut events);
    app.settle();
    app.with_state(|s, cx| s.set_interrupted_filter(InterruptedFilter::Restart, cx));
    expect(
        app.with_state(|s, _| {
            !s.model.interrupted().is_empty()
                && s.model
                    .interrupted()
                    .rows_for(InterruptedFilter::Restart)
                    .next()
                    .is_none()
        }),
        "a filter with no matches keeps the empty state while interrupted sessions remain",
    )?;
    shot(&mut app, dir, "interrupted-empty-filter", &mut written)?;
    app.with_state(|s, cx| s.set_interrupted_filter(InterruptedFilter::All, cx));

    // The daemon resumes them: each record clears (the roots first, then
    // the delegates they brought back), and the rows and ticks go with them.
    for _ in 0..3 {
        let mut events: Vec<Update> = app.with_state(|s, _| {
            let set = s.model.interrupted();
            set.rows()
                .filter_map(|id| s.model.session(id))
                .map(|row| {
                    let mut session = demo_session(row);
                    session.interrupted = None;
                    Update::Event(EventBody::SessionUpserted(session))
                })
                .collect()
        });
        app.push(&mut events);
        app.settle();
    }
    let (left, picked) = app.with_state(|s, _| {
        let set = s.model.interrupted();
        (set.len(), set.picked())
    });
    expect(
        left == 0 && picked.is_none(),
        &format!("every row resumed, {left} left, ticks {picked:?}"),
    )?;
    expect(
        !app.with_state(|s, _| s.shows_interrupted()),
        "the sidebar row goes with the last record",
    )?;
    shot(&mut app, dir, "interrupted-empty", &mut written)?;

    app.with_state(|s, cx| s.open_settings_page(Some(SettingsSection::General), cx));
    for _ in 0..2 {
        shot(&mut app, dir, "settings-on-restart", &mut written)?;
        app.toggle_theme();
    }
    app.with_state(|s, cx| {
        s.commands.clear();
        s.choose_on_restart(OnRestart::AutoResume, cx);
    });
    let sent = app.with_state(|s, _| s.commands.clone());
    expect(
        matches!(
            sent.as_slice(),
            [Command::SetOnRestart(OnRestart::AutoResume)]
        ),
        &format!("the choice is stored in the daemon, sent {sent:?}"),
    )?;
    Ok(written)
}

/// A daemon `Session` carrying what the model's row holds, to send back as
/// an upsert.
fn demo_session(row: &crate::model::SessionRow) -> fleet_core::model::Session {
    fleet_core::model::Session {
        pinned: false,
        id: row.id,
        parent: row.parent,
        root: row.root,
        depth: row.depth,
        project_id: row.project,
        worktree_id: row.worktree,
        cwd: row.cwd.clone(),
        harness: row.harness.clone(),
        model: row.model.clone(),
        reasoning_effort: row.reasoning_effort.clone(),
        speed: row.speed,
        permission_mode: row.permission_mode,
        endpoint: row.endpoint,
        title: row.title.clone(),
        state: fleet_core::model::SessionState::Idle,
        native: fleet_core::model::NativeRef::default(),
        created_at: row.created_at,
        last_active_at: row.last_active_at,
        tab_order: row.tab_order,
        hidden: row.hidden,
        background: row.background.clone(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        disable_native_subagents: None,
        last_turn: None,
        interrupted: row.interrupted.clone(),
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}
