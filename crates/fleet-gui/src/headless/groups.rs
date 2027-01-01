//! Worktree groups in the sidebar, headlessly: the header, rail and count, the
//! empty state, collapse, the row menu's group items, the configure popover,
//! drops onto, into and out of groups, and the gate (a daemon without
//! `worktree.groups` shows no group anywhere). All input goes through GPUI;
//! the fixture is deterministic and no window is opened.

use std::path::{Path, PathBuf};

use anyhow::{Result, anyhow};
use fleet_client::BuildMatch;
use fleet_core::group::{GroupColor, GroupLabel, GroupPosition, TopBlock, WorktreeGroup};
use fleet_core::model::{Project, Worktree};
use fleet_core::order::Place;
use fleet_core::{ProjectId, Timestamp, WorktreeGroupId, WorktreeId, WorktreeLabel};
use fleet_protocol::WorktreeEntry;
use gpui::{MouseButton, Point, point, px, size};
use uuid::Uuid;

use super::reorder::{project, save_shot, worktree};
use super::{HeadlessApp, expect};
use crate::bridge::{Action, ConnState, DaemonSummary, Update};
use crate::model::{ExpandDefaults, Model, NodeKey, Snapshot};
use crate::state::OverlayRequest;
use crate::theme::ThemeMode;
use crate::ui::ROW_HEIGHT;

const SIZE: (f32, f32) = (1100.0, 760.0);

/// The fixture's ids, by role.
struct Ids {
    fleet: ProjectId,
    canopy: ProjectId,
    /// Ungrouped, before the first group.
    main: WorktreeId,
    /// The two members of `review`, in order.
    review_members: [WorktreeId; 2],
    /// Ungrouped, between the groups.
    docs: WorktreeId,
    /// The one member of `parked`.
    parked_member: WorktreeId,
    /// A worktree of `canopy`, a project without groups.
    plain: WorktreeId,
    review: WorktreeGroupId,
    parked: WorktreeGroupId,
    later: WorktreeGroupId,
}

fn wid(n: u128) -> WorktreeId {
    WorktreeId::from_uuid(Uuid::from_u128(0x6000 + n))
}

fn gid(n: u128) -> WorktreeGroupId {
    WorktreeGroupId::from_uuid(Uuid::from_u128(0x7000 + n))
}

fn labelled(mut w: Worktree, label: &str, group: Option<WorktreeGroupId>) -> Result<Worktree> {
    w.label = WorktreeLabel::parse(label).map_err(|e| anyhow!("{e}"))?;
    w.group = group;
    Ok(w)
}

fn group(
    id: WorktreeGroupId,
    project: ProjectId,
    label: &str,
    color: GroupColor,
    retain: bool,
    at: i64,
) -> Result<WorktreeGroup> {
    Ok(WorktreeGroup {
        id,
        project_id: project,
        label: GroupLabel::parse(label)?,
        color,
        retain,
        rank: None,
        created_at: Timestamp(at),
    })
}

/// Two projects: `fleet-rs` with groups (an open one of two worktrees, a
/// collapsed one, a retained empty one) between ungrouped worktrees, and
/// `canopy` with none. `with_groups` false is a daemon without groups.
fn fixture(with_groups: bool) -> Result<(Model, Ids)> {
    let ids = Ids {
        fleet: ProjectId::from_uuid(Uuid::from_u128(0x5001)),
        canopy: ProjectId::from_uuid(Uuid::from_u128(0x5002)),
        main: wid(1),
        review_members: [wid(2), wid(3)],
        docs: wid(4),
        parked_member: wid(5),
        plain: wid(6),
        review: gid(1),
        parked: gid(2),
        later: gid(3),
    };
    let projects: Vec<Project> = vec![
        project(ids.fleet, "fleet-rs", 1_000, None)?,
        project(ids.canopy, "canopy", 2_000, None)?,
    ];
    let worktrees = vec![
        labelled(
            worktree(ids.main, ids.fleet, "main-fixes", 10)?,
            "Release fixes",
            None,
        )?,
        labelled(
            worktree(ids.review_members[0], ids.fleet, "groups-sidebar", 30)?,
            "Sidebar groups",
            Some(ids.review),
        )?,
        labelled(
            worktree(ids.review_members[1], ids.fleet, "groups-menu", 40)?,
            "Group menu",
            Some(ids.review),
        )?,
        labelled(
            worktree(ids.docs, ids.fleet, "docs-pass", 50)?,
            "Docs pass",
            None,
        )?,
        labelled(
            worktree(ids.parked_member, ids.fleet, "old-spike", 70)?,
            "Old spike",
            Some(ids.parked),
        )?,
        labelled(
            worktree(ids.plain, ids.canopy, "canopy-sync", 10)?,
            "Canopy sync",
            None,
        )?,
    ];
    let mut model = Model::from_snapshot(
        Snapshot {
            projects,
            worktrees: worktrees
                .into_iter()
                .map(|worktree| WorktreeEntry {
                    worktree,
                    status: None,
                    pull_request: None,
                    diff_provenance: None,
                })
                .collect(),
            sessions: Vec::new(),
        },
        ExpandDefaults::default(),
    );
    if with_groups {
        model.set_groups([
            group(
                ids.review,
                ids.fleet,
                "In review",
                GroupColor::Categorical1,
                false,
                20,
            )?,
            group(
                ids.parked,
                ids.fleet,
                "Parked",
                GroupColor::Categorical4,
                false,
                60,
            )?,
            group(ids.later, ids.fleet, "Later", GroupColor::Neutral, true, 80)?,
        ]);
    }
    Ok((model, ids))
}

fn connect(app: &mut HeadlessApp) {
    let mut updates = vec![Update::Conn(ConnState::Connected(DaemonSummary {
        pid: 41_234,
        version: "0.1.0".into(),
        started_at: Timestamp(1_700_000_000_000),
        build: BuildMatch::Same,
        reorder: true,
        pins: false,
        fork: false,
        dismiss_plan: false,
        created_by: false,
        created_by_session: false,
        focus: false,
        panel: false,
        connection: 0,
        session_endpoint: false,
        usage_limited: false,
        canopy_telemetry: false,
        canopy_ingest: false,
        canopy_web: false,
        mcp: crate::model::McpFeatures::default(),
    }))];
    app.push(&mut updates);
    app.settle();
}

impl HeadlessApp {
    /// A point inside row `key`, `dy` pixels below its top edge.
    fn row_at(&mut self, key: NodeKey, dy: f32) -> Result<Point<gpui::Pixels>> {
        let center = self.row_center(key)?;
        Ok(point(
            center.x,
            px(center.y.as_f32() - ROW_HEIGHT / 2.0 + dy),
        ))
    }

    /// A press and release at `at` (a click with `button`).
    pub(super) fn click_row(&mut self, at: Point<gpui::Pixels>, button: MouseButton) {
        self.reorder_mouse_move(at, None);
        self.reorder_mouse_down(at, button);
        self.reorder_mouse_up(at, button);
    }

    fn overlay(&mut self) -> Option<OverlayRequest> {
        self.with_state(|state, _| state.overlay)
    }

    /// Drags row `from` to `to`, releases, and returns what it sent.
    fn drop_row(&mut self, from: NodeKey, to: Point<gpui::Pixels>) -> Result<Vec<Action>> {
        self.clear_reorder_sent_actions();
        let start = self.row_center(from)?;
        self.drag_to(start, to);
        expect(self.active_drag(), "a sidebar drag did not start")?;
        self.finish_drag(to);
        Ok(self.reorder_sent_actions())
    }
}

/// The rows' keys, with whether each is in a group block.
fn rows(app: &mut HeadlessApp) -> Vec<(NodeKey, Option<WorktreeGroupId>)> {
    app.with_state(|state, _| {
        state
            .model
            .rows()
            .iter()
            .map(|r| (r.key, r.group))
            .collect()
    })
}

/// Without `worktree.groups`: no group row, no rail, no group action, and a
/// worktree's menu is what it was (it exists only while the row can move).
fn check_gate(theme: ThemeMode) -> Result<()> {
    let (model, ids) = fixture(false)?;
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), theme, model)?;
    connect(&mut app);
    let listed = rows(&mut app);
    expect(
        listed.iter().all(|(key, group)| {
            group.is_none() && !matches!(key, NodeKey::Group(_) | NodeKey::GroupEmpty(_))
        }),
        "a daemon without worktree.groups showed a group row or rail",
    )?;
    expect(
        listed
            .iter()
            .any(|(key, _)| *key == NodeKey::Worktree(ids.review_members[0])),
        "a worktree that names a group vanished without groups",
    )?;
    let (can_group, menu_as_before) = app.with_state(|state, _| {
        let key = NodeKey::Worktree(ids.main);
        (
            state.can_group(),
            // Its menu holds Pin, and no group action.
            state.row_menu_available(key) && !state.can_group_worktree(ids.main),
        )
    });
    expect(!can_group, "groups were offered without worktree.groups")?;
    expect(menu_as_before, "the worktree menu changed without groups")?;
    Ok(())
}

/// Renders the group shots in `theme` and runs the interaction checks.
fn render_theme(
    dir: &Path,
    name: &str,
    theme: ThemeMode,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    check_gate(theme)?;
    let (model, ids) = fixture(true)?;
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), theme, model)?;
    connect(&mut app);

    // Header, rail and count; the empty state.
    let listed = rows(&mut app);
    let review = NodeKey::Group(ids.review);
    let at = |key| listed.iter().position(|(k, _)| *k == key);
    expect(
        at(review).is_some_and(|ix| {
            listed.get(ix + 1)
                == Some(&(NodeKey::Worktree(ids.review_members[0]), Some(ids.review)))
                && listed.get(ix + 2)
                    == Some(&(NodeKey::Worktree(ids.review_members[1]), Some(ids.review)))
        }),
        "the open group's header is not followed by its two members in its block",
    )?;
    expect(
        at(NodeKey::Worktree(ids.main)) < at(review)
            && at(review) < at(NodeKey::Worktree(ids.docs))
            && at(NodeKey::Worktree(ids.docs)) < at(NodeKey::Group(ids.parked)),
        "top-level blocks are not interleaved by key",
    )?;
    expect(
        at(NodeKey::GroupEmpty(ids.later)) == at(NodeKey::Group(ids.later)).map(|ix| ix + 1),
        "the retained empty group shows no empty state",
    )?;
    let count = app.with_state(|state, _| state.model.child_count(review));
    expect(count == 2, "the open group's count is not 2")?;

    // Collapse with the chevron: the member goes, gui.json keeps the choice.
    let chevron = app.row_at(NodeKey::Group(ids.parked), ROW_HEIGHT / 2.0)?;
    let chevron = point(px(CHEVRON_X), chevron.y);
    app.click_row(chevron, MouseButton::Left);
    let (hidden, saved) = app.with_state(|state, _| {
        (
            !state
                .model
                .rows()
                .iter()
                .any(|r| r.key == NodeKey::Worktree(ids.parked_member)),
            state.settings.prefs.prefs().collapsed_groups.clone(),
        )
    });
    expect(hidden, "the chevron did not collapse the group")?;
    expect(
        saved == vec![ids.parked],
        "the collapsed group was not saved for gui.json",
    )?;
    expect(app.overlay().is_none(), "the chevron opened the popover")?;
    save_shot(
        &mut app,
        dir,
        &format!("groups-sidebar-{name}.png"),
        written,
    )?;

    // Drops: onto a header joins after its last member; onto an empty
    // group joins with no position; between members joins there; among
    // ungrouped rows leaves the group; a header drag moves the group.
    let header = app.row_center(review)?;
    let sent = app.drop_row(NodeKey::Worktree(ids.docs), header)?;
    expect(
        sent == vec![Action::SetWorktreeGroup {
            worktree: ids.docs,
            group: Some(ids.review.to_string()),
            position: Some(GroupPosition {
                anchor: TopBlock::Worktree(ids.review_members[1]),
                place: Place::After,
            }),
        }],
        "a drop on a group header did not join after its last member",
    )?;
    let empty = app.row_center(NodeKey::GroupEmpty(ids.later))?;
    let sent = app.drop_row(NodeKey::Worktree(ids.main), empty)?;
    expect(
        sent == vec![Action::SetWorktreeGroup {
            worktree: ids.main,
            group: Some(ids.later.to_string()),
            position: None,
        }],
        "a drop on an empty group did not join it without a position",
    )?;
    let between = app.row_at(NodeKey::Worktree(ids.review_members[1]), 2.0)?;
    let sent = app.drop_row(NodeKey::Worktree(ids.main), between)?;
    expect(
        sent == vec![Action::SetWorktreeGroup {
            worktree: ids.main,
            group: Some(ids.review.to_string()),
            position: Some(GroupPosition {
                anchor: TopBlock::Worktree(ids.review_members[1]),
                place: Place::Before,
            }),
        }],
        "a drop between members did not join before the member",
    )?;
    let out = app.row_at(NodeKey::Worktree(ids.docs), 2.0)?;
    // The row above `docs` is the group's last member: start from the first.
    let sent = app.drop_row(NodeKey::Worktree(ids.review_members[0]), out)?;
    expect(
        sent == vec![Action::SetWorktreeGroup {
            worktree: ids.review_members[0],
            group: None,
            position: Some(GroupPosition {
                anchor: TopBlock::Worktree(ids.docs),
                place: Place::Before,
            }),
        }],
        "a drop among ungrouped rows did not leave the group",
    )?;
    let top = app.row_at(NodeKey::Worktree(ids.main), 2.0)?;
    let sent = app.drop_row(NodeKey::Group(ids.later), top)?;
    expect(
        sent == vec![Action::MoveWorktreeGroup {
            group: ids.later,
            anchor: TopBlock::Worktree(ids.main),
            place: Place::Before,
        }],
        "a header drag did not move the group",
    )?;
    // The only member of a group not kept when empty, dropped just before its
    // own header: the group goes in the same step, so the position anchors on
    // the block before it.
    app.with_state(|state, cx| state.toggle_group(ids.parked, cx));
    let above_own = app.row_at(NodeKey::Group(ids.parked), 2.0)?;
    let sent = app.drop_row(NodeKey::Worktree(ids.parked_member), above_own)?;
    expect(
        sent == vec![Action::SetWorktreeGroup {
            worktree: ids.parked_member,
            group: None,
            position: Some(GroupPosition {
                anchor: TopBlock::Worktree(ids.docs),
                place: Place::After,
            }),
        }],
        "ungrouping beside a group it empties anchored on that group",
    )?;
    app.with_state(|state, cx| state.toggle_group(ids.parked, cx));
    // The join's lit header, mid-drag (released elsewhere afterwards).
    let start = app.row_center(NodeKey::Worktree(ids.docs))?;
    app.drag_to(start, header);
    save_shot(&mut app, dir, &format!("groups-drag-{name}.png"), written)?;
    app.finish_drag(point(px(SIZE.0 - 10.0), px(SIZE.1 - 10.0)));
    app.clear_reorder_sent_actions();

    // The rail: the group's color at the cell's left edge on the header and
    // its members, not on an ungrouped row.
    let rail = theme_color(&mut app, GroupColor::Categorical1);
    for (key, on) in [
        (review, true),
        (NodeKey::Worktree(ids.review_members[1]), true),
        (NodeKey::Worktree(ids.main), false),
    ] {
        let y = app.row_center(key)?.y;
        let pixel = app.pixel(point(px(1.0), y))?;
        expect(
            near(pixel, rail) == on,
            &format!("the rail at {key:?} is {pixel:?}, wanted {on} for {rail:?}"),
        )?;
    }

    // A header click opens the configure popover: a swatch recolors, the
    // checkbox flips "remove when empty", Ungroup removes the group.
    app.click_row(header, MouseButton::Left);
    expect(
        app.group_editor_open() == Some(ids.review),
        "a header click did not open the group's popover",
    )?;
    save_shot(
        &mut app,
        dir,
        &format!("groups-popover-{name}.png"),
        written,
    )?;
    // Escape cancels a name edit: nothing is sent. Enter commits it.
    let rename = |label: &str| Action::UpdateWorktreeGroup {
        project: ids.fleet,
        group: ids.review,
        label: Some(label.to_owned()),
        color: None,
        retain: None,
    };
    app.clear_reorder_sent_actions();
    app.press("backspace escape")?;
    expect(
        app.reorder_sent_actions().is_empty() && app.group_editor_open().is_none(),
        "Escape in the popover sent the edited name or left it open",
    )?;
    app.click_row(header, MouseButton::Left);
    app.press("backspace enter")?;
    expect(
        app.reorder_sent_actions() == vec![rename("In revie")],
        "Enter in the popover did not commit the name",
    )?;
    // A refused rename shows under the name field, in the open popover.
    let refusal = "a group named \"In revie\" already exists";
    app.push(&mut vec![Update::GroupRenameFailed {
        project: ids.fleet,
        group: ids.review,
        message: refusal.to_owned(),
    }]);
    app.settle();
    let destructive = app.cx.update(|cx| {
        let c = cx.global::<crate::theme::Theme>().fg_destructive.to_rgb();
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "channels are in 0..=1"
        )]
        [c.r, c.g, c.b].map(|v| (v * 255.0).round() as u8)
    });
    let shown = app
        .find(
            destructive,
            point(px(0.0), px(header.y.as_f32())),
            point(px(320.0), px(header.y.as_f32() + 200.0)),
        )?
        .is_some();
    expect(
        app.group_editor_open() == Some(ids.review)
            && app.with_state(|state, _| state.group_rename_error(ids.review) == Some(refusal))
            && shown,
        "a refused rename was not shown under the name field",
    )?;
    save_shot(
        &mut app,
        dir,
        &format!("groups-rename-refused-{name}.png"),
        written,
    )?;
    // The popover opens under the header, clear of its count.
    let below = app.row_center(review)?.y.as_f32() + ROW_HEIGHT / 2.0;
    let last = theme_color(&mut app, GroupColor::Categorical6);
    let swatch = app
        .find(
            last,
            point(px(0.0), px(below)),
            point(px(320.0), px(below + 320.0)),
        )?
        .ok_or_else(|| anyhow!("the popover shows no Color 6 swatch"))?;
    app.clear_reorder_sent_actions();
    app.click_row(swatch, MouseButton::Left);
    let update = |color, retain| Action::UpdateWorktreeGroup {
        project: ids.fleet,
        group: ids.review,
        label: None,
        color,
        retain,
    };
    expect(
        app.reorder_sent_actions() == vec![update(Some(GroupColor::Categorical6), None)],
        "the Color 6 swatch did not recolor the group",
    )?;
    let first = theme_color(&mut app, GroupColor::Categorical1);
    let first = app
        .find(
            first,
            point(px(0.0), px(swatch.y.as_f32() - 6.0)),
            point(px(320.0), px(swatch.y.as_f32() + 6.0)),
        )?
        .ok_or_else(|| anyhow!("the popover shows no Color 1 swatch"))?;
    let left = first.x.as_f32();
    app.clear_reorder_sent_actions();
    app.click_row(
        point(px(left), px(swatch.y.as_f32() + 35.0)),
        MouseButton::Left,
    );
    expect(
        app.reorder_sent_actions() == vec![update(None, Some(true))],
        "the checkbox did not turn \"Remove group when empty\" off",
    )?;
    app.clear_reorder_sent_actions();
    app.click_row(
        point(px(left + 20.0), px(swatch.y.as_f32() + 72.0)),
        MouseButton::Left,
    );
    expect(
        app.reorder_sent_actions()
            == vec![Action::RemoveWorktreeGroup {
                project: ids.fleet,
                group: ids.review,
            }],
        "Ungroup did not remove the group",
    )?;
    expect(
        app.group_editor_open().is_none(),
        "Ungroup left the popover open",
    )?;

    // The row menu. A grouped row: "Group ›" opens the submenu; its items
    // edit, collapse, leave, move and create.
    let member = NodeKey::Worktree(ids.review_members[0]);
    let at = app.open_group_submenu(member)?;
    save_shot(&mut app, dir, &format!("groups-menu-{name}.png"), written)?;
    let sub = |dy: f32| point(px(at.x.as_f32() + 306.0), px(at.y.as_f32() + 69.0 + dy));
    let leave = Action::SetWorktreeGroup {
        worktree: ids.review_members[0],
        group: None,
        position: None,
    };
    app.clear_reorder_sent_actions();
    app.click_row(sub(98.0), MouseButton::Left);
    expect(
        app.reorder_sent_actions() == vec![leave],
        "\"Remove from group\" did not ungroup the worktree",
    )?;
    expect(app.row_menu_open().is_none(), "the menu stayed open")?;
    app.open_group_submenu(member)?;
    app.click_row(sub(42.0), MouseButton::Left);
    expect(
        app.group_editor_open() == Some(ids.review),
        "\"Edit group…\" did not open the popover",
    )?;
    app.dismiss_overlay();
    app.open_group_submenu(member)?;
    app.click_row(sub(70.0), MouseButton::Left);
    expect(
        app.with_state(|state, _| !state.model.is_expanded(review)),
        "\"Collapse group\" did not collapse it",
    )?;
    app.with_state(|state, cx| state.toggle_group(ids.review, cx));
    app.open_group_submenu(member)?;
    app.clear_reorder_sent_actions();
    app.click_row(sub(154.0), MouseButton::Left);
    expect(
        app.reorder_sent_actions()
            == vec![Action::SetWorktreeGroup {
                worktree: ids.review_members[0],
                group: Some(ids.parked.to_string()),
                position: None,
            }],
        "\"Move to\" Parked did not move the worktree",
    )?;
    app.open_group_submenu(member)?;
    app.clear_reorder_sent_actions();
    app.click_row(sub(210.0), MouseButton::Left);
    expect(
        app.reorder_sent_actions()
            == vec![Action::SetWorktreeGroup {
                worktree: ids.review_members[0],
                group: Some("Group 1".to_owned()),
                position: None,
            }],
        "\"New group\" did not create Group 1 for the worktree",
    )?;

    // Escape closes one level: the submenu, then the menu.
    app.open_group_submenu(member)?;
    app.press("escape")?;
    expect(
        app.row_menu_open() == Some((member, false)),
        "the first Escape did not close only the submenu",
    )?;
    app.press("escape")?;
    expect(
        app.row_menu_open().is_none(),
        "the second Escape left the menu open",
    )?;

    // With an 80-character group name (one truncated heading line), opened
    // at the window's bottom edge, the menu and its submenu move up inside
    // it: the trigger and the submenu's last row ("New group") stay
    // reachable.
    let long = "A".repeat(fleet_core::group::MAX_GROUP_LABEL_CHARS);
    let renamed = group(
        ids.review,
        ids.fleet,
        &long,
        GroupColor::Categorical1,
        false,
        20,
    )?;
    app.push(&mut vec![Update::Event(
        fleet_protocol::EventBody::WorktreeGroupUpserted(renamed),
    )]);
    app.settle();
    let bottom = point(px(160.0), px(SIZE.1 - 20.0));
    app.open_overlay(OverlayRequest::RowMenu {
        key: member,
        at: bottom,
    });
    // Move up, Move down, a divider, the Group row and Pin, in padding,
    // clamped 8 px above the bottom.
    let menu_top = SIZE.1 - 8.0 - (2.0 * 4.0 + 4.0 * 28.0 + 8.5);
    app.click_row(
        point(px(260.0), px(menu_top + 4.0 + 56.0 + 8.5 + 14.0)),
        MouseButton::Left,
    );
    expect(
        app.row_menu_open() == Some((member, true)),
        "the Group row of a menu at the bottom edge did not open its submenu",
    )?;
    save_shot(
        &mut app,
        dir,
        &format!("groups-menu-edge-{name}.png"),
        written,
    )?;
    app.clear_reorder_sent_actions();
    app.click_row(
        point(px(160.0 + 306.0), px(SIZE.1 - 8.0 - 4.0 - 14.0)),
        MouseButton::Left,
    );
    expect(
        app.reorder_sent_actions()
            == vec![Action::SetWorktreeGroup {
                worktree: ids.review_members[0],
                group: Some("Group 1".to_owned()),
                position: None,
            }],
        "\"New group\" of a submenu at the bottom edge was not reachable",
    )?;
    let restored = group(
        ids.review,
        ids.fleet,
        "In review",
        GroupColor::Categorical1,
        false,
        20,
    )?;
    app.push(&mut vec![Update::Event(
        fleet_protocol::EventBody::WorktreeGroupUpserted(restored),
    )]);
    app.settle();

    // An ungrouped row while groups exist: "Add to group ›" lists them.
    let at = app.open_group_submenu(NodeKey::Worktree(ids.docs))?;
    app.clear_reorder_sent_actions();
    app.click_row(
        point(px(at.x.as_f32() + 306.0), px(at.y.as_f32() + 69.0 + 42.0)),
        MouseButton::Left,
    );
    expect(
        app.reorder_sent_actions()
            == vec![Action::SetWorktreeGroup {
                worktree: ids.docs,
                group: Some(ids.review.to_string()),
                position: None,
            }],
        "\"Add to group\" did not offer the first group",
    )?;

    // No group in the project: "Add to new group" creates one, and its editor
    // opens when the daemon announces it.
    let plain = NodeKey::Worktree(ids.plain);
    let at = app.row_center(plain)?;
    app.click_row(at, MouseButton::Right);
    app.clear_reorder_sent_actions();
    app.click_row(
        point(px(at.x.as_f32() + 100.0), px(at.y.as_f32() + 83.0)),
        MouseButton::Left,
    );
    expect(
        app.reorder_sent_actions()
            == vec![Action::SetWorktreeGroup {
                worktree: ids.plain,
                group: Some("Group 1".to_owned()),
                position: None,
            }],
        "\"Add to new group\" did not create Group 1",
    )?;
    let created = group(
        gid(9),
        ids.canopy,
        "Group 1",
        GroupColor::Categorical1,
        false,
        3,
    )?;
    app.push(&mut vec![Update::Event(
        fleet_protocol::EventBody::WorktreeGroupUpserted(created),
    )]);
    app.settle();
    expect(
        app.group_editor_open() == Some(gid(9)),
        "the new group's editor did not open when it arrived",
    )?;
    app.dismiss_overlay();

    // A project whose groups could not be read offers no group action (it
    // may hold groups a new label would silently join), and no drop targets
    // a group; a re-list that reads them brings them back.
    let joinable = app.with_state(|state, _| {
        let at = state.model.rows().iter().position(|r| r.key == review)?;
        state.model.set_unread_groups(vec![ids.fleet, ids.canopy]);
        let join = state.model.join_target(NodeKey::Worktree(ids.docs), at);
        Some((state.can_group_worktree(ids.plain), join))
    });
    expect(
        joinable == Some((false, None)),
        "a project with unread groups still offered group actions or drops",
    )?;
    let at = app.row_center(plain)?;
    app.click_row(at, MouseButton::Right);
    app.clear_reorder_sent_actions();
    app.click_row(
        point(px(at.x.as_f32() + 100.0), px(at.y.as_f32() + 83.0)),
        MouseButton::Left,
    );
    expect(
        app.reorder_sent_actions().is_empty(),
        "the menu of a project with unread groups sent a group action",
    )?;
    app.dismiss_overlay();
    let (mut relisted, _) = fixture(true)?;
    let read = group(
        gid(10),
        ids.canopy,
        "Sync",
        GroupColor::Categorical2,
        false,
        5,
    )?;
    relisted.apply_all([fleet_protocol::EventBody::WorktreeGroupUpserted(read)]);
    app.push(&mut vec![Update::Model(Box::new(relisted))]);
    app.settle();
    let back = app.with_state(|state, _| {
        state.can_group_worktree(ids.plain)
            && state
                .model
                .rows()
                .iter()
                .any(|r| r.key == NodeKey::Group(gid(10)))
    });
    expect(
        back,
        "the re-listed groups did not bring the group actions back",
    )?;

    // Removing a project drops its groups and their saved collapsed state.
    let saved = |app: &mut HeadlessApp| {
        app.with_state(|state, _| state.settings.prefs.prefs().collapsed_groups.clone())
    };
    expect(
        saved(&mut app).contains(&ids.parked),
        "the collapsed group was not saved before the removal",
    )?;
    app.push(&mut vec![Update::Event(
        fleet_protocol::EventBody::ProjectRemoved { id: ids.fleet },
    )]);
    app.settle();
    let gone = app.with_state(|state, _| state.model.group(ids.parked).is_none());
    expect(
        gone && !saved(&mut app).contains(&ids.parked),
        "removing the project left its groups or saved collapsed state",
    )?;
    Ok(())
}

/// Whether `pixel` shows `want` (allowing for blending at edges).
fn near(pixel: [u8; 4], want: [u8; 3]) -> bool {
    pixel[..3]
        .iter()
        .zip(want)
        .all(|(&got, want)| got.abs_diff(want) <= 8)
}

/// The RGB the theme draws `color` in.
fn theme_color(app: &mut HeadlessApp, color: GroupColor) -> [u8; 3] {
    let c = app.cx.update(|cx| {
        cx.global::<crate::theme::Theme>()
            .group_color(color)
            .to_rgb()
    });
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "channels are in 0..=1"
    )]
    [c.r, c.g, c.b].map(|v| (v * 255.0).round() as u8)
}

impl HeadlessApp {
    /// The window pixel at `at` (logical points; the frame is drawn scaled).
    #[expect(
        clippy::cast_precision_loss,
        reason = "frame sizes and pixel coordinates are far below f32's exact-integer limit"
    )]
    fn pixel(&mut self, at: Point<gpui::Pixels>) -> Result<[u8; 4]> {
        let image = self.cx.capture_screenshot(self.window.into())?;
        let scale = image.width() as f32 / SIZE.0;
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "points are inside the window"
        )]
        let (x, y) = (
            (at.x.as_f32() * scale) as u32,
            (at.y.as_f32() * scale) as u32,
        );
        image
            .get_pixel_checked(x, y)
            .map(|p| p.0)
            .ok_or_else(|| anyhow!("pixel {at:?} is outside the frame"))
    }

    /// The first point between `from` and `to` (logical) drawn in `want`.
    #[expect(
        clippy::cast_precision_loss,
        reason = "frame sizes and pixel coordinates are far below f32's exact-integer limit"
    )]
    fn find(
        &mut self,
        want: [u8; 3],
        from: Point<gpui::Pixels>,
        to: Point<gpui::Pixels>,
    ) -> Result<Option<Point<gpui::Pixels>>> {
        let image = self.cx.capture_screenshot(self.window.into())?;
        let scale = image.width() as f32 / SIZE.0;
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "points are inside the window"
        )]
        let at = |v: f32| (v * scale) as u32;
        for y in at(from.y.as_f32())..at(to.y.as_f32()).min(image.height()) {
            for x in at(from.x.as_f32())..at(to.x.as_f32()).min(image.width()) {
                if near(image.get_pixel(x, y).0, want) {
                    // A few pixels in, so the click lands on the dot's middle.
                    return Ok(Some(point(
                        px(x as f32 / scale + 2.0),
                        px(y as f32 / scale + 2.0),
                    )));
                }
            }
        }
        Ok(None)
    }

    /// Right-clicks `key` and opens its group submenu ("Group ›" or
    /// "Add to group ›"); returns where the menu opened.
    fn open_group_submenu(&mut self, key: NodeKey) -> Result<Point<gpui::Pixels>> {
        let at = self.row_center(key)?;
        self.click_row(at, MouseButton::Right);
        self.click_row(
            point(px(at.x.as_f32() + 100.0), px(at.y.as_f32() + 83.0)),
            MouseButton::Left,
        );
        expect(
            self.row_menu_open() == Some((key, true)),
            &format!("the group submenu of {key:?} did not open"),
        )?;
        Ok(at)
    }
}

/// The x of a group header's chevron (the row's leading slot).
const CHEVRON_X: f32 = 28.0;

/// Renders the worktree-group shots, dark then light, into `dir`, running
/// the interaction checks on the way; returns the written paths.
///
/// # Errors
///
/// Fails when a check fails, the headless app cannot be created, or a shot
/// cannot be written.
pub fn render_group_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut written = Vec::new();
    render_theme(dir, "dark", ThemeMode::Dark, &mut written)?;
    render_theme(dir, "light", ThemeMode::Light, &mut written)?;
    Ok(written)
}
