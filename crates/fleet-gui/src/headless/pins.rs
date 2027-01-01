//! The pinned section: rows, gutter marks, the combined tooltip and the row
//! menu, through the real views, in both themes.

use std::path::{Path, PathBuf};

use anyhow::{Result, anyhow};
use fleet_core::{SessionId, Timestamp};
use gpui::{MouseButton, point, px, size};

use super::origin::{fixture, hover_tooltip, point_at};
use super::{HeadlessApp, SHOT_SIZE, expect};
use crate::bridge::{Action, ConnState, DaemonSummary, Update};
use crate::model::{ExpandDefaults, Model, NodeKey};
use crate::state::OverlayRequest;
use crate::theme::ThemeMode;
use fleet_client::BuildMatch;

/// The row menu's geometry: its padding, a row, a divider (its margins and
/// a hairline of half a point on the 2x headless display).
const MENU_PAD: f32 = crate::ui::MENU_PADDING;
const ROW: f32 = crate::ui::MENU_ROW_HEIGHT;
const DIVIDER: f32 = 2.0 * crate::ui::MENU_DIVIDER_MARGIN + 0.5;

/// Where the pointer rests away from every mark.
const AWAY: (f32, f32) = (760.0, 320.0);

fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, written: &mut Vec<PathBuf>) -> Result<()> {
    let path = dir.join(format!("{name}.png"));
    app.screenshot(&path)?;
    written.push(path);
    Ok(())
}

fn tip_has(app: &mut HeadlessApp, key: NodeKey, needles: &[&str], what: &str) -> Result<()> {
    let y = app.mark_row_y(key)?;
    let tip = hover_tooltip(app, 9.0, y).ok_or_else(|| anyhow!("no tooltip: {what}"))?;
    let text = format!("{} {}", tip.title().map_or("", |t| t.as_ref()), tip.body());
    expect(needles.iter().all(|n| text.contains(n)), what)
}

/// A daemon without the `pins` feature.
fn connect_without_pins(app: &mut HeadlessApp) {
    app.push(&mut vec![Update::Conn(ConnState::Connected(
        DaemonSummary {
            pid: 41_234,
            version: "0.1.0".into(),
            started_at: Timestamp(1_700_000_000_000),
            build: BuildMatch::Same,
            reorder: true,
            pins: false,
            fork: false,
            dismiss_plan: false,
            created_by: true,
            created_by_session: true,
            focus: false,
            panel: false,
            connection: 0,
            session_endpoint: false,
            usage_limited: false,
            canopy_telemetry: false,
            canopy_ingest: false,
            canopy_web: false,
            mcp: crate::model::McpFeatures::default(),
        },
    ))]);
    app.settle();
}

/// Renders the pinned-section screenshots (wide and narrow, both themes)
/// and checks what they show: the section and its divider, the pin marks
/// and their combined tooltip, the menu's Pin and Unpin.
///
/// # Errors
/// Returns model, renderer, assertion or screenshot write failures.
pub fn render_pin_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut written = Vec::new();
    for (appearance, theme) in [("dark", ThemeMode::Dark), ("light", ThemeMode::Light)] {
        for (width, name) in [(SHOT_SIZE.0, "wide"), (900.0, "narrow")] {
            let mut fixture = fixture()?;
            // B (made by A's session) and the delegate working in B (A's) are
            // pinned: both carry an origin, so their pin explains both.
            for entry in &mut fixture.snapshot.worktrees {
                entry.worktree.pinned = entry.worktree.id == fixture.b;
            }
            for row in &mut fixture.snapshot.sessions {
                row.pinned = row.id == fixture.s_b;
            }
            // Two sessions in no project, in two directories, one pinned: the
            // pinned no-project row counts one directory, the tree's two.
            let template = fixture
                .snapshot
                .sessions
                .first()
                .cloned()
                .ok_or_else(|| anyhow!("the fixture has no session"))?;
            for (dir, title, pinned) in [
                ("/work/notes", "Draft the release notes", true),
                ("/work/scratch", "Try the parser", false),
            ] {
                let mut row = template.clone();
                row.id = SessionId::new();
                row.root = row.id;
                row.parent = None;
                row.depth = 0;
                row.project = None;
                row.worktree = None;
                row.cwd = dir.into();
                row.title = title.into();
                row.pinned = pinned;
                fixture.snapshot.sessions.push(row);
            }
            let (b, s_b) = (fixture.b, fixture.s_b);
            let mut app = HeadlessApp::new(
                size(px(width), px(SHOT_SIZE.1)),
                theme,
                Model::from_snapshot(fixture.snapshot, ExpandDefaults::default()),
            )?;
            let rows: Vec<NodeKey> =
                app.with_state(|s, _| s.model.rows().iter().map(|r| r.key).collect());
            let divider = rows.iter().position(|&k| k == NodeKey::PinDivider);
            expect(
                divider.is_some_and(|d| rows[..d].contains(&NodeKey::Session(s_b).pinned_copy())),
                "the pinned section lists the pinned delegate above the divider",
            )?;
            expect(
                rows.iter().any(|k| matches!(k, NodeKey::PinnedOthers(_))),
                "B's unpinned tab sits under the pinned Other Sessions row",
            )?;
            expect(
                app.with_state(|s, _| {
                    (
                        s.model.child_count(NodeKey::Unassigned.pinned_copy()),
                        s.model.child_count(NodeKey::Unassigned),
                    )
                }) == (1, 2),
                "the pinned no-project row counts its own directory",
            )?;
            shot(
                &mut app,
                dir,
                &format!("pins-sidebar-{name}-{appearance}"),
                &mut written,
            )?;
            if name == "narrow" {
                continue;
            }
            // Normal section: B is pinned and made by a session.
            tip_has(
                &mut app,
                NodeKey::Worktree(b),
                &["Pinned", "Created by"],
                "the pinned worktree's tooltip names both marks",
            )?;
            shot(
                &mut app,
                dir,
                &format!("pins-tooltip-worktree-{appearance}"),
                &mut written,
            )?;
            // Pinned section: the pinned delegate's copy carries both too.
            tip_has(
                &mut app,
                NodeKey::Session(s_b).pinned_copy(),
                &["Pinned", "Created by"],
                "the pinned session copy's tooltip names both marks",
            )?;
            shot(
                &mut app,
                dir,
                &format!("pins-tooltip-session-{appearance}"),
                &mut written,
            )?;
            point_at(&mut app, AWAY.0, AWAY.1);

            // The pinned copy's menu: Unpin and Remove, no moves.
            let y = app.mark_row_y(NodeKey::Session(s_b).pinned_copy())?;
            app.open_overlay(OverlayRequest::RowMenu {
                key: NodeKey::Session(s_b).pinned_copy(),
                at: point(px(120.0), px(y)),
            });
            shot(
                &mut app,
                dir,
                &format!("pins-menu-copy-{appearance}"),
                &mut written,
            )?;
            // Its first row is Unpin.
            app.click_row(
                point(px(180.0), px(y + MENU_PAD + ROW / 2.0)),
                MouseButton::Left,
            );
            // The tree row's menu: moves, then Unpin.
            let y = app.mark_row_y(NodeKey::Worktree(b))?;
            app.open_overlay(OverlayRequest::RowMenu {
                key: NodeKey::Worktree(b),
                at: point(px(120.0), px(y)),
            });
            shot(
                &mut app,
                dir,
                &format!("pins-menu-tree-{appearance}"),
                &mut written,
            )?;
            // Move up, Move down, the divider, the Group row when groups are
            // offered, then Unpin.
            let group = app.with_state(|s, _| s.can_group_worktree(b));
            let unpin = y + MENU_PAD + 2.0 * ROW + DIVIDER + ROW * f32::from(u8::from(group));
            app.click_row(point(px(180.0), px(unpin + ROW / 2.0)), MouseButton::Left);

            // The clicks sent Unpin for the copy and for the tree row.
            let sent = app.with_state(|s, _| s.sent.clone());
            expect(
                sent.contains(&Action::SetSessionPinned {
                    session: s_b,
                    pinned: false,
                }) && sent.contains(&Action::SetWorktreePinned {
                    worktree: b,
                    pinned: false,
                }),
                "Unpin from either copy sends the daemon its request",
            )?;

            // A daemon without pins: one disabled Pin.
            connect_without_pins(&mut app);
            app.open_overlay(OverlayRequest::RowMenu {
                key: NodeKey::Worktree(b),
                at: point(px(120.0), px(y)),
            });
            shot(
                &mut app,
                dir,
                &format!("pins-menu-unsupported-{appearance}"),
                &mut written,
            )?;
            app.dismiss_overlay();
        }
    }
    Ok(written)
}
