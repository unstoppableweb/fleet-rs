//! `fleet session interrupted`: list, resume and dismiss interrupted sessions.

use std::collections::{HashMap, HashSet};
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_client::Client;
use fleet_core::model::{InterruptionCause, Session, UsageLimitKind};
use fleet_protocol::{InterruptedOutcome, SessionFilter};
use serde::Serialize;

use crate::cli::{InterruptedArgs, InterruptedListArgs, SessionInterruptedCommand};
use crate::ctx::Ctx;
use crate::out::{Table, ago, clip, json, line};
use crate::resolve;

const UNSUPPORTED: &str = "this older fleetd does not track interrupted sessions; it works after the person restarts Fleet";

pub(crate) fn require_feature(client: &Client) -> Result<()> {
    if !client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::SESSIONS_INTERRUPTED)
    {
        bail!(UNSUPPORTED);
    }
    Ok(())
}

fn require_cause_feature(client: &Client, cause: Option<InterruptionCause>) -> Result<()> {
    if cause.is_some()
        && !client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSIONS_USAGE_LIMITED)
    {
        bail!(
            "this fleetd is too old to filter interrupted sessions by cause; nothing was changed"
        );
    }
    Ok(())
}

pub(crate) async fn run(ctx: &Ctx, client: &Client, args: InterruptedArgs) -> Result<ExitCode> {
    let InterruptedArgs {
        cause: default_list_cause,
        command,
    } = args;
    let cause = match command.as_ref() {
        None => default_list_cause,
        Some(SessionInterruptedCommand::List(args)) => args.cause.or(default_list_cause),
        Some(SessionInterruptedCommand::Resume(args)) => args.cause,
        Some(SessionInterruptedCommand::Dismiss(args)) => args.cause,
    }
    .map(InterruptionCause::from);
    require_feature(client)?;
    require_cause_feature(client, cause)?;
    match command.unwrap_or(SessionInterruptedCommand::List(InterruptedListArgs {
        cause: default_list_cause,
    })) {
        SessionInterruptedCommand::List(args) => {
            list(
                ctx,
                client,
                args.cause.or(default_list_cause).map(Into::into),
            )
            .await?;
        }
        SessionInterruptedCommand::Resume(args) => {
            let sessions = selected_sessions(&args.sessions, args.all)?;
            let cause = args.cause.map(Into::into);
            let outcome = client
                .with_timeout(Some(Ctx::LONG_REQUEST))
                .resume_interrupted(sessions, !args.no_continue, cause)
                .await
                .context("resume interrupted sessions")?;
            print_resume(ctx, &outcome)?;
            if !outcome.failed.is_empty() {
                return Ok(ExitCode::FAILURE);
            }
        }
        SessionInterruptedCommand::Dismiss(args) => {
            let sessions = selected_sessions(&args.sessions, args.all)?;
            let cause = args.cause.map(Into::into);
            let outcome = client
                .dismiss_interrupted(sessions, cause)
                .await
                .context("dismiss interrupted sessions")?;
            print_dismiss(ctx, &outcome)?;
            if !outcome.failed.is_empty() {
                return Ok(ExitCode::FAILURE);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn selected_sessions(ids: &[String], all: bool) -> Result<Option<Vec<fleet_core::SessionId>>> {
    if all {
        if !ids.is_empty() {
            bail!("give session ids or --all, not both");
        }
        return Ok(None);
    }
    if ids.is_empty() {
        bail!("give one or more session ids or --all");
    }
    ids.iter()
        .map(|id| resolve::parse_id(id, "session"))
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

#[derive(Serialize)]
struct InterruptedRow<'a> {
    #[serde(flatten)]
    session: &'a Session,
    interrupted_delegates: usize,
}

/// The rows `list` shows: each root, and each session whose root is not
/// interrupted itself. Only a root row counts delegates, because only a root
/// brings its interrupted delegates back when it is resumed (as in the app).
fn top_level_rows(sessions: &[Session]) -> Vec<InterruptedRow<'_>> {
    let interrupted: HashSet<_> = sessions.iter().map(|session| session.id).collect();
    let mut by_root = HashMap::<_, usize>::new();
    for session in sessions {
        if session.id != session.root {
            *by_root.entry(session.root).or_default() += 1;
        }
    }
    sessions
        .iter()
        .filter(|session| session.root == session.id || !interrupted.contains(&session.root))
        .map(|session| InterruptedRow {
            session,
            interrupted_delegates: if session.root == session.id {
                by_root.get(&session.id).copied().unwrap_or_default()
            } else {
                0
            },
        })
        .collect()
}

async fn list(ctx: &Ctx, client: &Client, cause: Option<InterruptionCause>) -> Result<()> {
    let sessions = client
        .all_sessions(SessionFilter {
            interrupted: true,
            interrupted_cause: cause,
            ..SessionFilter::default()
        })
        .await
        .context("list interrupted sessions")?;
    let rows = top_level_rows(&sessions);
    if ctx.json {
        json(&rows)?;
        return Ok(());
    }

    let mut table = Table::new(&[
        "ID",
        "TITLE",
        "WORKTREE / CWD",
        "HARNESS",
        "MODEL",
        "WHEN",
        "TURN",
        "CAUSE",
        "DELEGATES",
        "RESUME ERROR",
    ]);
    for row in &rows {
        let session = row.session;
        let Some(interruption) = session.interrupted.as_deref() else {
            continue;
        };
        let location = session.worktree_id.map_or_else(
            || session.cwd.display().to_string(),
            |worktree| format!("{worktree} ({})", session.cwd.display()),
        );
        table.row(vec![
            session.id.to_string(),
            clip(&session.title, 40),
            clip(&location, 64),
            harness_name(&session.harness),
            session.model.as_deref().unwrap_or("-").to_owned(),
            ago(interruption.at),
            if interruption.mid_turn {
                "mid-turn"
            } else {
                "idle"
            }
            .to_owned(),
            cause_text(interruption),
            row.interrupted_delegates.to_string(),
            interruption
                .resume_error
                .as_deref()
                .unwrap_or("-")
                .to_owned(),
        ]);
    }
    table.print("no interrupted sessions")?;
    Ok(())
}

fn harness_name(harness: &fleet_core::model::HarnessRef) -> String {
    let family = harness_kind_name(harness.kind);
    match &harness.agent {
        Some(agent) => format!("{family}:{agent}"),
        None => family.to_owned(),
    }
}

const fn cause(cause: InterruptionCause) -> &'static str {
    match cause {
        InterruptionCause::Shutdown => "shutdown",
        InterruptionCause::Crash => "crash",
        InterruptionCause::UsageLimit => "usage-limit",
        InterruptionCause::Unknown => "unknown",
    }
}

fn cause_text(interruption: &fleet_core::model::Interruption) -> String {
    match (interruption.cause, interruption.limit.as_ref()) {
        (InterruptionCause::UsageLimit, Some(limit)) => {
            let reset = limit.resets_at.map_or_else(
                || "reset unknown".to_owned(),
                |seconds| {
                    format!(
                        "resets {}",
                        fleet_client::when::local(fleet_core::Timestamp(
                            seconds.saturating_mul(1_000),
                        ))
                    )
                },
            );
            format!(
                "{} ({}, {reset})",
                cause(interruption.cause),
                usage_limit_kind(limit.kind)
            )
        }
        (InterruptionCause::UsageLimit, None) => {
            format!("{} (reset unknown)", cause(interruption.cause))
        }
        (other_cause, _) => cause(other_cause).to_owned(),
    }
}

const fn usage_limit_kind(kind: UsageLimitKind) -> &'static str {
    match kind {
        UsageLimitKind::Account => "account",
        UsageLimitKind::Rate => "rate",
        UsageLimitKind::Unknown => "unknown",
    }
}

fn print_resume(ctx: &Ctx, outcome: &InterruptedOutcome) -> std::io::Result<()> {
    if ctx.json {
        return json(outcome);
    }
    print_ids("resumed", &outcome.resumed)?;
    print_ids("continued", &outcome.continued)?;
    print_ids("queued", &outcome.queued)?;
    if !outcome.queued.is_empty() {
        line("continuation queued; sent one at a time")?;
    }
    print_failures(outcome)
}

fn print_dismiss(ctx: &Ctx, outcome: &InterruptedOutcome) -> std::io::Result<()> {
    if ctx.json {
        return json(outcome);
    }
    print_ids("dismissed", &outcome.dismissed)?;
    print_failures(outcome)
}

fn print_ids(label: &str, ids: &[fleet_core::SessionId]) -> std::io::Result<()> {
    let shown = if ids.is_empty() {
        "none".to_owned()
    } else {
        ids.iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    };
    line(&format!("{label}: {shown}"))
}

fn print_failures(outcome: &InterruptedOutcome) -> std::io::Result<()> {
    if outcome.failed.is_empty() {
        return line("failed: none");
    }
    for failure in &outcome.failed {
        line(&format!("failed: {}: {}", failure.session, failure.reason))?;
    }
    Ok(())
}

fn harness_kind_name(kind: fleet_core::model::HarnessKind) -> &'static str {
    match kind {
        fleet_core::model::HarnessKind::Claude => "claude",
        fleet_core::model::HarnessKind::Codex => "codex",
        fleet_core::model::HarnessKind::Acp => "acp",
        fleet_core::model::HarnessKind::Fake => "fake",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cmd::tabs::tests::tab;

    fn child_of(parent: &Session) -> Session {
        Session {
            parent: Some(parent.id),
            root: parent.root,
            depth: parent.depth + 1,
            ..tab()
        }
    }

    #[test]
    fn only_a_root_row_counts_its_interrupted_delegates() {
        // R -> P -> C, all interrupted: one row, R, counting P and C.
        let r = tab();
        let p = child_of(&r);
        let c = child_of(&p);
        let all = [r.clone(), p.clone(), c.clone()];
        let rows = top_level_rows(&all);
        assert_eq!(rows.len(), 1);
        assert_eq!(
            (rows[0].session.id, rows[0].interrupted_delegates),
            (r.id, 2)
        );

        // R dismissed: P and C are each their own row and count nothing, since
        // resuming P does not bring C back.
        let rest = [p.clone(), c.clone()];
        let rows = top_level_rows(&rest);
        let ids: Vec<_> = rows
            .iter()
            .map(|row| (row.session.id, row.interrupted_delegates))
            .collect();
        assert_eq!(ids, [(p.id, 0), (c.id, 0)]);
    }
}
