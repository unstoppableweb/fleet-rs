//! Screenshots of a usage banner over a session, walked through the thresholds:
//! opened where the weekly window crosses 81 percent, updated in place at 85,
//! kept hidden after a dismissal until 90 crosses, and taken down by the reset;
//! then an `agy` account-quota banner under the agent's plan.
//! Asserts the banner count at each step and that the settled window asks for no
//! frame. Rendered headlessly like [`crate::headless`]'s; no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_usage_banner
//! ```
//!
//! Writes `usage-banner-{opened,updated,crossed,reset,agy-quota}-{dark,light}.png` into
//! `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`).

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use fleet_core::event::{EventKind, LimitChange, LimitNotice, Notice, Severity};
use fleet_core::{AccountPlan, SessionId};

use crate::headless::{HeadlessApp, expect};
use crate::model::{NodeKey, StateKind};
use crate::theme::ThemeMode;
use crate::transcript::sample;

/// A weekly-window notice as the daemon marks it: the text the Claude harness
/// makes, and the change the daemon set.
fn usage(percent: u8, change: LimitChange) -> EventKind {
    EventKind::Notice {
        notice: Notice {
            severity: Severity::Warning,
            code: "rate_limited".into(),
            message: format!(
                "Approaching your weekly usage limit ({percent}% used). Resets in 4 days"
            ),
            limit: Some(LimitNotice {
                window: "seven_day".into(),
                percent: Some(percent),
                resets_at: None,
                change: Some(change),
                kind: None,
            }),
            compaction: None,
        },
    }
}

/// The window's reset, as the daemon marks it (an info line for the log).
fn reset() -> EventKind {
    EventKind::Notice {
        notice: Notice {
            severity: Severity::Info,
            code: "rate_limited".into(),
            message: "usage limit reset (seven_day)".into(),
            limit: Some(LimitNotice {
                window: "seven_day".into(),
                percent: None,
                resets_at: None,
                change: Some(LimitChange::Reset),
                kind: None,
            }),
            compaction: None,
        },
    }
}

/// An `agy` quota window that is used up, as the daemon marks it
/// (`endpoints::quota`).
fn quota() -> EventKind {
    EventKind::Notice {
        notice: Notice {
            severity: Severity::Warning,
            code: "rate_limited".into(),
            message: "Claude and GPT models weekly quota: 100% used. Resets in 2 days".into(),
            limit: Some(LimitNotice {
                window: "3p-weekly".into(),
                percent: Some(100),
                resets_at: None,
                change: Some(LimitChange::Crossed),
                kind: None,
            }),
            compaction: None,
        },
    }
}

/// The banners the open session shows, and the text of the first one.
fn banners(app: &mut HeadlessApp) -> (usize, Option<String>) {
    app.with_state(|s, _| {
        s.session.as_ref().map_or((0, None), |slot| {
            (
                slot.notices().len(),
                slot.notices().front().map(|n| n.message.clone()),
            )
        })
    })
}

/// Sends `kind` as the session's next event and lets the window settle.
fn deliver(app: &mut HeadlessApp, id: SessionId, seq: &mut u64, kind: EventKind) {
    *seq += 1;
    app.deliver(id, vec![sample::event(id, *seq, kind)]);
    app.settle();
}

/// Renders the usage-banner screenshots into `dir`; returns the paths.
///
/// # Errors
///
/// When a banner is not where the thresholds put it, or a settled window asks
/// for a frame; and see [`HeadlessApp::new`] and [`HeadlessApp::screenshot`].
pub fn render_usage_banner_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
    app.with_state(|_, cx| cx.set_reduce_motion(false));
    let mut written = Vec::new();
    let mut shoot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        for theme in ["dark", "light"] {
            if (theme == "light") != app.is_light() {
                app.toggle_theme();
            }
            let path = dir.join(format!("usage-banner-{name}-{theme}.png"));
            app.screenshot(&path)?;
            written.push(path);
        }
        Ok(())
    };

    // An idle session with nothing waiting on the user, opened in its page.
    expect(
        app.select_first(|model, key| {
            matches!(key, NodeKey::Session(id)
                if model.session(id).is_some_and(|row|
                    row.kind() == StateKind::Idle && !model.is_waiting(row)))
        }),
        "the demo fleet has an idle session to open",
    )?;
    let items = vec![
        sample::user("Refactor the parser into three modules."),
        sample::assistant("Done: lexer, grammar and tree each have a file now."),
    ];
    let id = app.open_transcript(items, None)?;
    let mut seq = 0;

    // 79 → 81: the first crossing opens the banner.
    deliver(&mut app, id, &mut seq, usage(81, LimitChange::Crossed));
    let (count, text) = banners(&mut app);
    expect(count == 1, "the crossing into 80 opens one banner")?;
    expect(
        text.is_some_and(|t| t.contains("81% used")),
        "it says what the window is at",
    )?;
    shoot(&mut app, "opened")?;

    // 81 → 85: the same banner, its text replaced in place.
    deliver(&mut app, id, &mut seq, usage(85, LimitChange::Held));
    let (count, text) = banners(&mut app);
    expect(
        count == 1,
        "more usage replaces the banner, it does not add one",
    )?;
    expect(
        text.is_some_and(|t| t.contains("85% used")),
        "and the banner says 85",
    )?;
    shoot(&mut app, "updated")?;

    // Dismissed at 85: between thresholds the banner stays hidden.
    app.with_state(|s, cx| {
        if let Some(slot) = s.session.as_mut() {
            slot.dismiss_notice(0);
        }
        cx.notify();
    });
    deliver(&mut app, id, &mut seq, usage(88, LimitChange::Held));
    let (count, _) = banners(&mut app);
    expect(count == 0, "a dismissed banner stays hidden until 90")?;

    // 88 → 90: the next threshold opens it again.
    deliver(&mut app, id, &mut seq, usage(90, LimitChange::Crossed));
    let (count, text) = banners(&mut app);
    expect(count == 1, "the 90 crossing opens the banner again")?;
    expect(
        text.is_some_and(|t| t.contains("90% used")),
        "and it says 90",
    )?;
    shoot(&mut app, "crossed")?;

    // The window resets: the banner goes.
    deliver(&mut app, id, &mut seq, reset());
    let (count, _) = banners(&mut app);
    expect(count == 0, "a reset takes the banner down")?;
    shoot(&mut app, "reset")?;

    // An `agy` session's account quota, as the daemon turns a used-up window
    // into a usage notice, under the plan the agent reported.
    app.deliver_plan(
        id,
        Some(AccountPlan {
            name: "Synthetic Plan".into(),
            id: "synthetic-tier".into(),
        }),
    );
    deliver(&mut app, id, &mut seq, quota());
    let (count, text) = banners(&mut app);
    expect(count == 1, "the used-up quota window opens one banner")?;
    expect(
        text.is_some_and(|t| t.contains("100% used")),
        "it says the window is used up",
    )?;
    let plan = app.with_state(|s, _| {
        s.session
            .as_ref()
            .and_then(|slot| slot.plan().map(|p| p.name.to_string()))
    });
    expect(
        plan.as_deref() == Some("Synthetic Plan"),
        "the slot keeps the plan",
    )?;
    shoot(&mut app, "agy-quota")?;

    // The settled window asks for no frame: nothing animates, nothing polls.
    app.settle();
    let waiting = app.pending_frames();
    expect(
        waiting == 0,
        &format!("a settled session with a usage banner asked for {waiting} frames"),
    )?;
    Ok(written)
}
