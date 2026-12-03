//! `fleet pin`, `fleet unpin`, `fleet pin list`: pins on sessions and
//! worktrees (daemon state shown at the top of the GUI sidebar).

use std::process::ExitCode;

use anyhow::{Context as _, Result};
use fleet_client::Client;
use fleet_core::SessionId;
use fleet_core::model::Session;
use fleet_protocol::SessionFilter;
use fleet_protocol::response::WorktreeEntry;
use serde::Serialize;

use crate::ctx::Ctx;
use crate::out::{self, Table, clip, json};
use crate::{render, resolve};

/// What one target came to: the row it named, or why it failed.
#[derive(Serialize)]
struct Outcome<'a> {
    /// The target as given.
    target: &'a str,
    /// `session` or `worktree`, once resolved.
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<&'static str>,
    /// The resolved id.
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    /// The pin afterwards (absent when the target failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pinned: Option<bool>,
    /// Why the target failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// `fleet pin <target>...`. After a global flag (`fleet pin --json list`)
/// clap reads `list` as a target, so a bare `list` never pins: alone it
/// lists, and next to other targets it is a usage error (exit 2).
pub(crate) async fn pin(ctx: &Ctx, targets: &[String]) -> Result<ExitCode> {
    if targets.iter().any(|t| t == "list") {
        if targets.len() == 1 {
            return list(ctx).await;
        }
        return Ok(bare_list());
    }
    set(ctx, targets, true).await
}

/// `fleet unpin <target>...`: a bare `list` is a usage error here too, so it
/// never unpins a worktree whose slug merely starts with `list`.
pub(crate) async fn unpin(ctx: &Ctx, targets: &[String]) -> Result<ExitCode> {
    if targets.iter().any(|t| t == "list") {
        return Ok(bare_list());
    }
    set(ctx, targets, false).await
}

fn bare_list() -> ExitCode {
    out::note(
        "fleet: a bare `list` is not a target; \
         give a worktree named `list` as `<project>/list`",
    );
    ExitCode::from(2)
}

/// Pins (`pinned`) or unpins every target, one request each. Exits 1 when
/// any target failed; the others still apply.
pub(crate) async fn set(ctx: &Ctx, targets: &[String], pinned: bool) -> Result<ExitCode> {
    let client = ctx.client().await?;
    // Once, before anything is sent: an older daemon ignores the field.
    client.require_pins()?;
    let mut outcomes = Vec::with_capacity(targets.len());
    for target in targets {
        let outcome = match apply(&client, target, pinned).await {
            Ok((kind, id, title)) => {
                if !ctx.json {
                    let verb = if pinned { "pinned" } else { "unpinned" };
                    out::line(&format!(
                        "{verb} {kind} {id} ({})",
                        render::terminal_safe(&clip(&title, 60))
                    ))?;
                }
                Outcome {
                    target,
                    kind: Some(kind),
                    id: Some(id),
                    pinned: Some(pinned),
                    error: None,
                }
            }
            Err(error) => {
                if !ctx.json {
                    out::note(&render::terminal_safe(&format!(
                        "fleet: {target}: {error:#}"
                    )));
                }
                Outcome {
                    target,
                    kind: None,
                    id: None,
                    pinned: None,
                    error: Some(format!("{error:#}")),
                }
            }
        };
        outcomes.push(outcome);
    }
    if ctx.json {
        json(&outcomes)?;
    }
    Ok(if outcomes.iter().any(|o| o.error.is_some()) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

/// A target that parses as a session id is a session; anything else is a
/// worktree reference. Answers the kind, the id and a title.
async fn apply(
    client: &Client,
    target: &str,
    pinned: bool,
) -> Result<(&'static str, String, String)> {
    if let Ok(id) = target.parse::<SessionId>() {
        let session = client
            .set_session_pinned(id, pinned)
            .await
            .context("pin session")?;
        return Ok(("session", session.id.to_string(), session.title.to_string()));
    }
    let id = resolve::worktree(client, target).await?;
    let entry = client
        .set_worktree_pinned(id, pinned)
        .await
        .context("pin worktree")?;
    Ok((
        "worktree",
        entry.worktree.id.to_string(),
        entry.worktree.title().to_owned(),
    ))
}

#[derive(Serialize)]
struct Pins<'a> {
    worktrees: &'a [WorktreeEntry],
    sessions: &'a [Session],
}

/// The pinned worktrees, then the pinned sessions (closed ones included).
pub(crate) async fn list(ctx: &Ctx) -> Result<ExitCode> {
    let client = ctx.client().await?;
    client.require_pins()?;
    let worktrees = client
        .pinned_worktrees(None)
        .await
        .context("list pinned worktrees")?;
    let sessions = client
        .all_sessions(SessionFilter {
            pinned: true,
            include_hidden: true,
            ..SessionFilter::default()
        })
        .await
        .context("list pinned sessions")?;
    if ctx.json {
        json(&Pins {
            worktrees: &worktrees,
            sessions: &sessions,
        })?;
        return Ok(ExitCode::SUCCESS);
    }
    let mut table = Table::new(&["KIND", "ID", "NAME", "STATE"]);
    for entry in &worktrees {
        let w = &entry.worktree;
        table.row(vec![
            "worktree".into(),
            w.id.to_string(),
            render::terminal_safe(&clip(w.title(), 40)).into_owned(),
            render::terminal_safe(&render::worktree_state(&w.state)).into_owned(),
        ]);
    }
    for s in &sessions {
        let state = render::terminal_safe(&render::session_state_bg(s)).into_owned();
        table.row(vec![
            "session".into(),
            s.id.to_string(),
            render::terminal_safe(&clip(&s.title, 40)).into_owned(),
            if s.hidden {
                format!("{state} (closed)")
            } else {
                state
            },
        ]);
    }
    table.print("nothing is pinned (pin with `fleet pin <session or worktree>`)")?;
    Ok(ExitCode::SUCCESS)
}
