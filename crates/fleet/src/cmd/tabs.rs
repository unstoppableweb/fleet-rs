//! `fleet tabs ...`: the top-level agents of a worktree.

use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_core::SessionId;
use fleet_core::model::Session;
use fleet_protocol::SessionFilter;
use serde::Serialize;

use crate::cli::TabsCommand;
use crate::cmd::session::harness_name;
use crate::ctx::Ctx;
use crate::out::{Table, clip, json};
use crate::{render, resolve};

pub(crate) async fn run(
    ctx: &Ctx,
    worktree: Option<String>,
    closed: bool,
    command: Option<TabsCommand>,
) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        Some(TabsCommand::Move {
            worktree,
            session,
            index,
        }) => {
            let worktree = resolve::worktree(&client, &worktree).await?;
            let id: SessionId = resolve::parse_id(&session, "session")?;
            let order = moved(&client.list_tabs(worktree).await?, id, index)?;
            client
                .reorder_tabs(worktree, order)
                .await
                .context("reorder tabs")?;
            let tabs = client.list_tabs(worktree).await?;
            print_tabs(ctx, &tabs)?;
        }
        None => {
            let Some(worktree) = worktree else {
                bail!("a worktree is required (see `fleet tabs --help`)");
            };
            let worktree = resolve::worktree(&client, &worktree).await?;
            let tabs = if closed {
                client
                    .all_sessions(SessionFilter {
                        worktree: Some(worktree),
                        top_level: true,
                        include_hidden: true,
                        ..SessionFilter::default()
                    })
                    .await?
            } else {
                client.list_tabs(worktree).await?
            };
            print_tabs(ctx, &tabs)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// The session ids in their new order after moving `id` to the 1-based
/// position `index` (clamped to the last tab).
fn moved(tabs: &[Session], id: SessionId, index: usize) -> Result<Vec<SessionId>> {
    let mut order: Vec<SessionId> = tabs.iter().map(|t| t.id).collect();
    let Some(from) = order.iter().position(|t| *t == id) else {
        bail!("session {id} is not an open tab of this worktree (see `fleet tabs`)");
    };
    if index == 0 {
        bail!("positions count from 1");
    }
    order.remove(from);
    order.insert((index - 1).min(order.len()), id);
    Ok(order)
}

#[derive(Serialize)]
struct Tab<'a> {
    position: usize,
    #[serde(flatten)]
    session: &'a Session,
}

fn print_tabs(ctx: &Ctx, tabs: &[Session]) -> Result<()> {
    if ctx.json {
        let tabs: Vec<Tab<'_>> = tabs
            .iter()
            .enumerate()
            .map(|(i, session)| Tab {
                position: i + 1,
                session,
            })
            .collect();
        return Ok(json(&tabs)?);
    }
    let mut table = Table::new(&["#", "ID", "TITLE", "HARNESS", "STATE"]);
    for (i, s) in tabs.iter().enumerate() {
        let state = if s.hidden {
            format!("{} (closed)", render::session_state_bg(s))
        } else {
            render::session_state_bg(s)
        };
        table.row(vec![
            (i + 1).to_string(),
            s.id.to_string(),
            clip(&s.title, 40),
            harness_name(&s.harness),
            state,
        ]);
    }
    table.print("no tabs (open one with `fleet session new --worktree <worktree>`)")?;
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use fleet_core::Timestamp;
    use fleet_core::model::{HarnessKind, HarnessRef, NativeRef, PermissionMode, SessionState};

    use super::*;

    pub(crate) fn tab() -> Session {
        let id = SessionId::new();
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
            disable_native_subagents: None,
            id,
            parent: None,
            root: id,
            depth: 0,
            project_id: None,
            worktree_id: None,
            cwd: "/".into(),
            harness: HarnessRef::new(HarnessKind::Fake),
            model: None,
            reasoning_effort: None,
            speed: fleet_core::SessionSpeed::Normal,
            permission_mode: PermissionMode::Ask,
            endpoint: None,
            title: "t".into(),
            state: SessionState::Idle,
            native: NativeRef::default(),
            created_at: Timestamp(0),
            last_active_at: Timestamp(0),
            tab_order: 0,
            hidden: false,
            last_turn: None,
            interrupted: None,
            checkout: None,
            open_questions: 0,
            focus: false,
        }
    }

    #[test]
    fn moving_reinserts_at_a_one_based_position() {
        let tabs = [tab(), tab(), tab()];
        let [a, b, c] = [tabs[0].id, tabs[1].id, tabs[2].id];
        assert_eq!(moved(&tabs, c, 1).unwrap(), [c, a, b]);
        assert_eq!(moved(&tabs, a, 2).unwrap(), [b, a, c]);
        assert_eq!(moved(&tabs, a, 3).unwrap(), [b, c, a]);
        // Past the end clamps to the last position.
        assert_eq!(moved(&tabs, a, 99).unwrap(), [b, c, a]);
        assert!(moved(&tabs, a, 0).is_err());
        assert!(moved(&tabs, SessionId::new(), 1).is_err());
    }
}
