//! `fleet session ...`.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io::{IsTerminal as _, Read as _};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use fleet_client::{Client, SubscriptionItem, TurnSubmission};
use fleet_core::attachment::AttachmentRequest;
use fleet_core::background::{BackgroundKind, BackgroundTask};
use fleet_core::commands::{CommandKind, SessionCommands};
use fleet_core::event::{
    ApprovalRequest, ApprovalSubject, Decision, DecisionEffect, EventKind, TurnInput,
};
use fleet_core::model::{
    Delegation, DelegationStatus, HarnessRef, ModelChoiceCandidate, Project, Session,
};
use fleet_core::order::Place;
use fleet_core::question::{self, Answer, Question, Reply, Unanswered};
use fleet_core::session_credential::display_text;
use fleet_core::{Change, ProjectId, RequestId, SessionId, Timestamp, WorktreeId};
use fleet_protocol::request::RequestBody;
use fleet_protocol::response::{DispatchRepairOutcome, DispatchRepairResult};
use fleet_protocol::{
    CreateSession, Cursor, DelegationRow, EventBody, RequestMeta, ResponseBody, ResumeOutcome,
    SessionFilter, StopScope, SubscriptionFilter, Topics, WorktreeEntry,
};
use serde::Serialize;

use crate::cli::{AnswerArgs, EffectArg, Respond, SessionCommand, SessionNew};
use crate::ctx::Ctx;
use crate::out::{Table, ago, clip, json, line, note};
use crate::{follow, render, resolve};

/// How long the approval lookup waits for journal replay to go quiet.
const REPLAY_QUIET: Duration = Duration::from_millis(300);
const TITLE_CHARS: usize = 60;
const BACKGROUND_COMMAND: &str = "background-cmd";

pub(crate) async fn run(ctx: &Ctx, command: SessionCommand) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        SessionCommand::New(args) => return new(ctx, &client, args).await,
        SessionCommand::RepairCompactionMarker { session, apply } => {
            let session = session
                .parse::<SessionId>()
                .context("an exact session UUID is required")?;
            let response = client
                .request(
                    fleet_protocol::request::RequestBody::RepairCompactionMarker { session, apply },
                )
                .await?;
            match response {
                ResponseBody::CompactionMarkerRepair {
                    session,
                    confirmation,
                } => {
                    if ctx.json {
                        json(
                            &serde_json::json!({"session": session, "confirmation": confirmation}),
                        )?;
                    } else {
                        line(
                            "Dry run: no change. Applying the confirmation trusts the native history and marks Fleet's transcript incomplete.",
                        )?;
                        line(&format!(
                            "fleet session repair-compaction-marker {session} --apply {confirmation}"
                        ))?;
                    }
                }
                ResponseBody::Ok if ctx.json => {
                    json(&serde_json::json!({"session": session, "repaired": true}))?;
                }
                ResponseBody::Ok => line(
                    "Compaction marker repaired; the transcript remains flagged as incomplete.",
                )?,
                _ => anyhow::bail!("unexpected response to repair-compaction-marker"),
            }
        }
        SessionCommand::List {
            project,
            worktree,
            state,
            hidden,
            page,
        } => list(ctx, &client, project, worktree, state, hidden, page).await?,
        SessionCommand::Interrupted { command } => {
            return super::interrupted::run(ctx, &client, command).await;
        }
        SessionCommand::Schedule(args) => {
            return super::scheduled::schedule(ctx, &client, args).await;
        }
        SessionCommand::Move {
            session,
            before,
            after,
        } => move_session(ctx, &client, &session, before, after).await?,
        SessionCommand::Show { session } => {
            let (mut detail, real) = client
                .get_session_detail_or_row(session_id(&session)?)
                .await
                .context("get session")?;
            if !real
                && matches!(
                    detail.session.state,
                    fleet_core::model::SessionState::AwaitingApproval { .. }
                )
            {
                detail.pending_approvals = replay_approvals(&client, detail.session.id).await?;
            }
            let usage = optional_usage(&client, detail.session.id).await?;
            if ctx.json {
                #[derive(Serialize)]
                struct Shown<'a> {
                    #[serde(flatten)]
                    session: &'a Session,
                    usage: Option<&'a fleet_protocol::SessionUsage>,
                    pending_approvals: &'a [ApprovalRequest],
                    #[serde(skip_serializing_if = "std::ops::Not::not")]
                    stale_legacy_owner: bool,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    dispatch_blocked: Option<&'a str>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    dispatch_unconfirmed: Option<fleet_core::TurnId>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    dispatch_repair: Option<&'a DispatchRepairResult>,
                }
                if detail.background_command {
                    // Keep the task shape for clients that deserialize the array.
                    detail.session.background.push(
                        BackgroundTask::new("", BackgroundKind::Other, BACKGROUND_COMMAND)
                            .started(Timestamp(0)),
                    );
                }
                json(&Shown {
                    session: &detail.session,
                    usage: usage.as_ref(),
                    pending_approvals: &detail.pending_approvals,
                    stale_legacy_owner: detail.stale_legacy_owner,
                    dispatch_blocked: detail.dispatch_blocked.as_deref(),
                    dispatch_unconfirmed: detail.dispatch_unconfirmed,
                    dispatch_repair: detail.dispatch_repair.as_ref(),
                })?;
            } else {
                show(&detail.session, detail.background_command)?;
                if detail.stale_legacy_owner {
                    line("stale legacy owner: only a person can release it with session stop")?;
                }
                if let Some(reason) = detail.dispatch_blocked {
                    line(&format!("dispatch blocked: {reason}"))?;
                }
                if let Some(turn) = detail.dispatch_unconfirmed {
                    line(&format!("dispatch unconfirmed: {turn}"))?;
                }
                if let Some(repair) = detail.dispatch_repair {
                    show_repair(&repair)?;
                }
                print_usage(usage.as_ref())?;
                for request in &detail.pending_approvals {
                    line("")?;
                    let (id, row) = (detail.session.id, Some(&detail.session));
                    line(&render::approval(id, row, request, true, render::columns()))?;
                }
            }
        }
        SessionCommand::Usage {
            session,
            cursor,
            limit,
        } => {
            let usage = client
                .session_usage(
                    session_id(&session)?,
                    fleet_protocol::PageRequest {
                        after: cursor,
                        limit,
                    },
                )
                .await
                .context("get session usage")?;
            if ctx.json {
                json(&usage)?;
            } else {
                print_usage(Some(&usage))?;
            }
        }
        SessionCommand::Set {
            session,
            model,
            effort,
            speed,
            mode,
            endpoint,
            no_endpoint,
            harness,
            agent,
            force,
            stop,
            cancel_handoff,
            reaffirm_model_choice,
        } => {
            if let Some(revision) = reaffirm_model_choice {
                let id = session_id(&session)?;
                let row = client
                    .reaffirm_model_choice(id, revision)
                    .await
                    .context("reaffirm the model choice")?;
                if ctx.json {
                    json(&row)?;
                } else {
                    line(&format!(
                        "session {id}: model choice saved; resume to confirm it"
                    ))?;
                }
            } else if endpoint.is_some() || no_endpoint {
                set_endpoint(ctx, &client, &session, endpoint.as_deref()).await?;
            } else if let Some(kind) = harness {
                let kind: fleet_core::model::HarnessKind = kind.into();
                // An agent names an ACP agent; on another family it would
                // make a different harness than the one named.
                if agent.is_some()
                    && !matches!(
                        kind,
                        fleet_core::model::HarnessKind::Acp | fleet_core::model::HarnessKind::Fake
                    )
                {
                    bail!("`--agent` goes only with `--harness acp`");
                }
                let harness = fleet_core::model::HarnessRef {
                    kind,
                    agent: agent.map(Into::into),
                };
                let change = fleet_protocol::HandoffChange::Queue {
                    harness,
                    force,
                    // Only the tasks the person named (the wire's `covers`).
                    // A force always sends its list, empty without `--stop`:
                    // a daemon from before this rule takes the running
                    // tasks for a missing list.
                    covers: force.then_some(stop),
                };
                set_handoff(ctx, &client, &session, change, model, effort).await?;
            } else if cancel_handoff {
                let change = fleet_protocol::HandoffChange::Cancel;
                set_handoff(ctx, &client, &session, change, None, None).await?;
            } else {
                set(
                    ctx,
                    &client,
                    &session,
                    model,
                    effort,
                    mode.map(Into::into),
                    speed.map(Into::into),
                )
                .await?;
            }
        }
        SessionCommand::RepairAcpBinding { session } => {
            let id = session_id(&session)?;
            let row = client
                .repair_acp_binding(id)
                .await
                .context("repair ACP binding")?;
            if ctx.json {
                json(&row)?;
            } else {
                line(&format!("session {id}: ACP binding confirmed"))?;
            }
        }
        SessionCommand::AcpFences { after, retry } => {
            use fleet_core::acp_lifecycle::FenceAction;

            if let Some(attempt) = retry {
                client
                    .retry_acp_fence(attempt)
                    .await
                    .context("recheck ACP fence")?;
                if ctx.json {
                    json(&serde_json::json!({"attempt": attempt, "reconciled": true}))?;
                } else {
                    line(&format!("ACP attempt {attempt}: reconciled"))?;
                }
            } else {
                let page = client
                    .acp_fences(after)
                    .await
                    .context("list ACP lifecycle fences")?;
                if ctx.json {
                    json(&page)?;
                } else {
                    for fence in &page.entries {
                        let action = match fence.next_action {
                            FenceAction::AwaitProof => "wait for settlement proof".to_owned(),
                            FenceAction::RecheckClose if fence.row_retained => format!(
                                "recheck the saved session with `fleet session stop {}`",
                                fence.session
                            ),
                            FenceAction::RecheckClose => format!(
                                "recheck with `fleet session acp-fences --retry {}`",
                                fence.attempt
                            ),
                            FenceAction::RetryForkDiscard => format!(
                                "retry with `fleet session acp-fences --retry {}`",
                                fence.attempt
                            ),
                            FenceAction::FreshConversation => {
                                "start a fresh conversation without copied history".to_owned()
                            }
                        };
                        line(&format!(
                            "{} ({}): {}; {action}",
                            fence.attempt, fence.session, fence.reason
                        ))?;
                    }
                    if let Some(next) = page.next {
                        line(&format!(
                            "Next page: fleet session acp-fences --after {next}"
                        ))?;
                    }
                }
            }
        }
        SessionCommand::Plugins { session, toggles } => {
            super::plugin::session(ctx, &client, &session, toggles).await?;
        }
        SessionCommand::Commands { session } => {
            let set = client
                .session_commands(session_id(&session)?)
                .await
                .context("get session commands")?;
            if ctx.json {
                json(&set)?;
            } else {
                print_commands(&set)?;
            }
        }
        SessionCommand::Route { session } => {
            let id = session_id(&session)?;
            let route = client
                .session_route(id)
                .await
                .context("get session route")?;
            super::endpoint::print_route(ctx, id, route.as_ref())?;
        }
        SessionCommand::Send {
            session,
            text,
            attach,
            if_state,
            steer,
            next_turn,
            idempotency_key,
            if_busy,
            wait,
            source,
        } => {
            let id = session_id(&session)?;
            let source_label = source.map(Into::into);
            let input = TurnInput::text(prompt_text(text)?).with_attachments(
                attach
                    .into_iter()
                    .map(|path| super::cli_abs(&path).map(AttachmentRequest::new))
                    .collect::<std::io::Result<Vec<_>>>()
                    .context("resolve --attach paths")?,
            );
            let options = fleet_protocol::request::SendOptions {
                if_state: if_state.map(|states| states.into_iter().map(Into::into).collect()),
                steer,
            };
            let mut meta =
                idempotency_key.map_or_else(RequestMeta::default, RequestMeta::idempotent);
            meta.next_turn = next_turn;
            let if_busy = if_busy.into();
            if wait {
                return follow::run_turn(
                    &client,
                    id,
                    input,
                    ctx.json,
                    options,
                    if_busy,
                    meta,
                    source_label,
                )
                .await;
            }
            meta.hold_if_busy = !next_turn && meta.idempotency_key.is_none();
            let submission = client
                .submit_turn(id, input, options, if_busy, meta, source_label)
                .await
                .context("send turn")?;
            let turn = match submission {
                TurnSubmission::Started(turn) => turn,
                TurnSubmission::Replayed(turn, state) => {
                    use fleet_protocol::response::TurnReplay;
                    let status = match state {
                        TurnReplay::Running => "already running".into(),
                        TurnReplay::Ended { outcome } => {
                            format!("already ended: {}", outcome.describe())
                        }
                        TurnReplay::EndUnknown => fleet_protocol::response::HANDOFF_NOTE.into(),
                    };
                    if ctx.json {
                        json(&serde_json::json!({"session": id, "turn": turn, "status": status}))?;
                    } else {
                        line(&render::terminal_safe(&format!("turn {turn} {status}")))?;
                    }
                    return Ok(ExitCode::SUCCESS);
                }
                TurnSubmission::Held(turn) => {
                    follow::held(id, turn, ctx.json)?;
                    return Ok(ExitCode::SUCCESS);
                }
                TurnSubmission::Queued {
                    turn,
                    queue_position,
                } => {
                    follow::queued(id, turn, queue_position, ctx.json)?;
                    return Ok(ExitCode::SUCCESS);
                }
            };
            if ctx.json {
                json(&Sent {
                    session: id,
                    turn: turn.to_string(),
                })?;
            } else {
                line(&if steer {
                    format!("message accepted for turn {turn}")
                } else {
                    format!("turn {turn} started")
                })?;
            }
        }
        SessionCommand::Steer {
            session,
            text,
            attach,
        } => {
            let id = session_id(&session)?;
            let input = TurnInput::text(prompt_text(text)?).with_attachments(
                attach
                    .into_iter()
                    .map(|path| super::cli_abs(&path).map(AttachmentRequest::new))
                    .collect::<std::io::Result<Vec<_>>>()
                    .context("resolve --attach paths")?,
            );
            client.steer(id, input).await.context("steer turn")?;
            done(ctx, id, "steered")?;
        }
        SessionCommand::Interrupt { session, tree } => {
            let id = session_id(&session)?;
            client
                .interrupt_scoped(id, scope_of(tree))
                .await
                .context("interrupt")?;
            done(
                ctx,
                id,
                if tree {
                    "tree interrupted"
                } else {
                    "interrupted"
                },
            )?;
        }
        SessionCommand::Approve(args) => respond(ctx, &client, args, true).await?,
        SessionCommand::Deny(args) => respond(ctx, &client, args, false).await?,
        SessionCommand::Answer(args) => answer(ctx, &client, &args).await?,
        SessionCommand::Park { session } => {
            let id = session_id(&session)?;
            client.park_session(id).await.context("park")?;
            done(ctx, id, "parked")?;
        }
        SessionCommand::Resume { session, tree } => {
            let id = session_id(&session)?;
            let outcome = client
                .resume_session_scoped(id, scope_of(tree))
                .await
                .context("resume")?;
            if ctx.json {
                json(&outcome)?;
            } else {
                print_resumed(id, &outcome)?;
            }
        }
        SessionCommand::Fork {
            session,
            fresh_history,
        } => {
            let id = session_id(&session)?;
            let fork = if fresh_history {
                let ResponseBody::Session(fork) = client
                    .request(RequestBody::ForkFreshHistory { id })
                    .await
                    .context("fresh-history fork")?
                else {
                    bail!("unexpected fresh-history fork response");
                };
                fork
            } else {
                client.fork_session(id).await.context("fork")?
            };
            if ctx.json {
                json(&fork)?;
            } else {
                line(&format!(
                    "session {} forked from {id}: `{}`",
                    fork.id, fork.title
                ))?;
            }
        }
        SessionCommand::RepairDispatchBlocked { session } => {
            let requested = session_id(&session)?;
            let ResponseBody::DispatchRepairPreview {
                session,
                turn,
                challenge,
                attempt,
            } = client
                .request(RequestBody::PreviewDispatchRepair { session: requested })
                .await
                .context("preview dispatch repair")?
            else {
                bail!("unexpected dispatch repair preview response");
            };
            note(&format!("Dispatch blocked: session {session}, turn {turn}"));
            note(&format!(
                "If the reply is lost: fleet session dispatch-repair-outcome {session} {turn} {attempt}"
            ));
            if !std::io::stdin().is_terminal() {
                bail!("confirmation requires a local terminal; no repair applied");
            }
            note("Verify that the previous process and native work have stopped.");
            let session = typed_repair_id("Type the full session ID:")?;
            let turn = typed_repair_id("Type the full turn ID:")?;
            let ResponseBody::DispatchRepaired(repaired) = client
                .request(RequestBody::RepairDispatch {
                    challenge,
                    session,
                    turn,
                })
                .await
                .context("dispatch repair")?
            else {
                bail!("unexpected dispatch repair response");
            };
            if ctx.json {
                json(&repaired)?;
            } else {
                show_repair(&repaired)?;
                write_repair_guidance(&repaired, line)?;
            }
        }
        SessionCommand::DispatchRepairOutcome {
            session,
            turn,
            attempt,
        } => {
            let session = session_id(&session)?;
            let ResponseBody::DispatchRepairOutcome(outcome) = client
                .request(RequestBody::GetDispatchRepairOutcome {
                    session,
                    turn,
                    attempt,
                })
                .await?
            else {
                bail!("unexpected dispatch repair outcome response");
            };
            if ctx.json {
                json(&outcome)?;
            } else {
                match outcome {
                    DispatchRepairOutcome::Committed(repair) => show_repair(&repair)?,
                    DispatchRepairOutcome::Pending => line("Repair attempt pending.")?,
                    DispatchRepairOutcome::NotCommitted => line("Repair attempt did not commit.")?,
                }
            }
        }
        SessionCommand::Compact {
            session,
            instructions,
            confirm,
            wait,
        } => {
            let id = session_id(&session)?;
            if client.get_session(id).await?.harness.kind == fleet_core::model::HarnessKind::Codex {
                if !client
                    .manifest()
                    .has_feature(fleet_protocol::handshake::feature::SESSION_COMPACT_THREAD)
                {
                    anyhow::bail!(
                        "This older daemon does not support Codex thread compaction; it works after the person restarts Fleet"
                    );
                }
                return match client
                    .compact_session(id, instructions, confirm, wait)
                    .await
                    .context("compact")?
                {
                    fleet_client::CompactResult::Thread(result) => {
                        report_thread_compaction(ctx.json, &result, wait)
                    }
                    fleet_client::CompactResult::Turn(_) => anyhow::bail!(
                        "The daemon returned a turn instead of a Codex thread operation"
                    ),
                };
            }
            if wait {
                let start = async {
                    let started = client
                        .compact_session(id, instructions, confirm, true)
                        .await
                        .context("compact")?;
                    let started = match started {
                        fleet_client::CompactResult::Turn(started) => started,
                        fleet_client::CompactResult::Thread(_) => {
                            anyhow::bail!("Expected a compaction turn")
                        }
                    };
                    if started.queued && started.own_session {
                        // Not followed: it starts only once the caller's own
                        // turn ends, so the wait would hold that turn forever.
                        return Err(anyhow::Error::new(OwnQueued(started)));
                    }
                    if started.queued {
                        note(&format!(
                            "compaction turn {} is queued; it starts when the running turn ends",
                            started.turn
                        ));
                    }
                    Ok(started.turn)
                };
                return match follow::follow_turn(&client, id, start, ctx.json, false).await {
                    Err(error) => match error.downcast_ref::<OwnQueued>() {
                        Some(OwnQueued(started)) => {
                            compacting(ctx.json, id, started)?;
                            note(OWN_QUEUED_WARNING);
                            Ok(ExitCode::SUCCESS)
                        }
                        None => Err(error),
                    },
                    done => done,
                };
            }
            let started = client
                .compact_session(id, instructions, confirm, false)
                .await
                .context("compact")?;
            let started = match started {
                fleet_client::CompactResult::Turn(started) => started,
                fleet_client::CompactResult::Thread(result) => {
                    return report_thread_compaction(ctx.json, &result, false);
                }
            };
            compacting(ctx.json, id, &started)?;
            if started.queued && started.own_session {
                note(OWN_QUEUED_WARNING);
            }
        }
        SessionCommand::Stop { session, tree } => {
            let id = session_id(&session)?;
            if !ctx.json {
                note("Stopping");
            }
            client
                .stop_session_scoped(id, scope_of(tree))
                .await
                .context("stop")?;
            done(ctx, id, if tree { "tree stopped" } else { "stopped" })?;
        }
        SessionCommand::DiscardStagedUploads { session } => {
            let session = session_id(&session)?;
            let request = RequestBody::DiscardStagedUploads { session };
            client.request(request).await?;
            done(ctx, session, "discarded staged uploads")?;
        }
        SessionCommand::Rename { session, title } => {
            let id = session_id(&session)?;
            let updated = client
                .update_session(id, Some(title.into()), None, None)
                .await
                .context("rename")?;
            if ctx.json {
                json(&updated)?;
            } else {
                line(&format!("session {id} renamed to `{}`", updated.title))?;
            }
        }
        SessionCommand::Focus { session, state } => {
            let id = session_id(&session)?;
            let on = state == crate::cli::FocusState::On;
            let updated = client.set_session_focus(id, on).await.context("focus")?;
            if ctx.json {
                json(&updated)?;
            } else {
                line(&format!(
                    "session {id}: Focus Mode {}",
                    if updated.focus { "on" } else { "off" }
                ))?;
            }
        }
        SessionCommand::Close { session } => {
            let id = session_id(&session)?;
            client
                .update_session(id, None, Some(true), None)
                .await
                .context("close")?;
            done(ctx, id, "closed")?;
        }
        SessionCommand::Reopen { session } => {
            let id = session_id(&session)?;
            client
                .update_session(id, None, Some(false), None)
                .await
                .context("reopen")?;
            done(ctx, id, "reopened")?;
        }
        SessionCommand::Transcript { session, all } => {
            transcript(ctx, &client, session_id(&session)?, all).await?;
        }
        SessionCommand::Delegates {
            session,
            tree,
            delivery,
        } => {
            let id = session_id(&session)?;
            if tree {
                delegation_tree(ctx, &client, id).await?;
            } else if delivery {
                delegation_delivery(ctx, &client, id).await?;
            } else {
                delegates(ctx, &client, id).await?;
            }
        }
        SessionCommand::Tree { session } => {
            delegation_tree(ctx, &client, session_id(&session)?).await?;
        }
        SessionCommand::Attach {
            session,
            tail,
            until_settled,
        } => {
            return follow::attach(
                &client,
                session_id(&session)?,
                tail,
                ctx.json,
                until_settled,
            )
            .await;
        }
    }
    Ok(ExitCode::SUCCESS)
}

const fn scope_of(tree: bool) -> StopScope {
    if tree {
        StopScope::Tree
    } else {
        StopScope::Session
    }
}

fn session_id(text: &str) -> Result<SessionId> {
    resolve::parse_id(text, "session")
}

fn typed_repair_id(prompt: &str) -> Result<String> {
    note(prompt);
    let mut typed = String::new();
    if std::io::stdin().read_line(&mut typed)? == 0 {
        bail!("confirmation cancelled; no repair applied");
    }
    if typed.ends_with('\n') {
        typed.pop();
        if typed.ends_with('\r') {
            typed.pop();
        }
    }
    Ok(typed)
}

fn show_repair(repair: &DispatchRepairResult) -> std::io::Result<()> {
    let history = if repair.fenced {
        "ordinary forks remain blocked"
    } else {
        "repair history fence cleared"
    };
    line(&format!(
        "dispatch repaired: session {}, turn {} ({}, {}; {history})",
        repair.session,
        repair.turn,
        repair.at.as_millis(),
        repair.state
    ))
}

fn write_repair_guidance(
    repair: &DispatchRepairResult,
    mut emit: impl FnMut(&str) -> std::io::Result<()>,
) -> std::io::Result<()> {
    if repair.parked {
        emit("Sends can resume under normal session rules.")?;
    }
    if repair.fenced {
        emit(&format!(
            "Once other checkpoints are settled, use `fleet session fork {} --fresh-history`. A fresh-history fork copies no history.",
            repair.session
        ))?;
    }
    Ok(())
}

/// `-` reads the prompt from stdin.
pub(super) fn prompt_text(text: String) -> Result<String> {
    if text != "-" {
        return Ok(text);
    }
    let mut prompt = String::new();
    std::io::stdin()
        .read_to_string(&mut prompt)
        .context("read the prompt from stdin")?;
    Ok(prompt)
}

#[derive(Serialize)]
struct Sent {
    session: SessionId,
    turn: String,
}

#[derive(Serialize)]
struct Compacting {
    session: SessionId,
    turn: String,
    queued: bool,
    /// Only when true: the caller is the session's own agent.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    own_session: bool,
}

/// Said when an agent compacts its own session from inside its turn
///.
const OWN_QUEUED_WARNING: &str = "warning: this is your own session's compaction: it starts only when your current turn ends; do not wait for it from this turn (no `--wait`, no `fleet session attach`)";

/// `compact --wait` from the compacted session's own turn: not followed
/// (see [`OWN_QUEUED_WARNING`]).
#[derive(Debug)]
struct OwnQueued(fleet_client::CompactStarted);

fn report_thread_compaction(
    as_json: bool,
    result: &fleet_protocol::response::CompactThreadResult,
    wait: bool,
) -> Result<ExitCode> {
    let submitted = result.status == fleet_protocol::response::CompactThreadStatus::Submitted;
    if as_json {
        json(result)?;
    } else {
        line(if result.observed && (wait || !submitted) {
            "Compaction observed; trigger unknown"
        } else if submitted {
            "Compaction submitted"
        } else {
            "Compaction outcome unknown"
        })?;
    }
    note(&result.warning);
    Ok(if (wait && result.observed) || (!wait && submitted) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

impl std::fmt::Display for OwnQueued {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "compaction turn {} is queued behind the caller's own turn",
            self.0.turn
        )
    }
}

impl std::error::Error for OwnQueued {}

/// Reports an accepted compaction.
fn compacting(
    as_json: bool,
    session: SessionId,
    started: &fleet_client::CompactStarted,
) -> Result<()> {
    let turn = started.turn;
    if as_json {
        json(&Compacting {
            session,
            turn: turn.to_string(),
            queued: started.queued,
            own_session: started.own_session,
        })?;
    } else if started.queued {
        line(&format!(
            "compaction turn {turn} queued; it starts when the running turn ends"
        ))?;
    } else {
        line(&format!("compaction turn {turn} started"))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct Done<'a> {
    session: SessionId,
    #[serde(rename = "status")]
    outcome: &'a str,
}

fn done(ctx: &Ctx, id: SessionId, what: &str) -> std::io::Result<()> {
    if ctx.json {
        json(&Done {
            session: id,
            outcome: what,
        })
    } else {
        line(&format!("session {id} {what}"))
    }
}

/// `fleet session resume`: what was reopened, and what could not be.
fn print_resumed(id: SessionId, outcome: &ResumeOutcome) -> std::io::Result<()> {
    write_resume_summary(id, outcome, line)?;
    for refusal in &outcome.refused {
        note(&format!(
            "session {} not resumed: {}",
            refusal.session, refusal.reason
        ));
    }
    Ok(())
}

fn write_resume_summary(
    id: SessionId,
    outcome: &ResumeOutcome,
    mut line: impl FnMut(&str) -> std::io::Result<()>,
) -> std::io::Result<()> {
    use fleet_protocol::response::ModelChoiceState;
    const CHOOSE_MODEL: &str = "model held: choose a model or reasoning effort with 'fleet session set' before sending a message";
    let state = outcome.effective_model_choice_state();
    let root_next = match state {
        ModelChoiceState::ChoiceRequired => CHOOSE_MODEL,
        ModelChoiceState::Confirmed => "its agent is on the conversation, waiting for a message",
        other => other.guidance(),
    };
    let held_descendants: HashSet<_> = outcome
        .model_held
        .iter()
        .copied()
        .chain(outcome.model_reaffirm.iter().map(|entry| entry.session))
        .collect();
    if outcome.resumed.is_empty() {
        line(&format!(
            "session {id} is {}; nothing to resume",
            render::session_state(&outcome.session.state)
        ))?;
    }
    if state != ModelChoiceState::Confirmed && !outcome.resumed.contains(&id) {
        line(&format!("session {id}: {root_next}"))?;
    }
    if let Some(candidate) = &outcome.model_choice_candidate {
        line(&resume_reaffirmation(id, candidate))?;
    }
    for session in &outcome.resumed {
        if *session == id {
            let state = render::session_state(&outcome.session.state);
            line(&format!("session {session} resumed ({state}; {root_next})"))?;
        } else if held_descendants.contains(session) {
            line(&format!("session {session} reopened (parked)"))?;
        } else {
            line(&format!(
                "session {session} reopened (parked; its agent starts on its first message)"
            ))?;
        }
    }
    for descendant in &outcome.model_held {
        line(&format!("session {descendant}: {CHOOSE_MODEL}"))?;
    }
    for entry in &outcome.model_reaffirm {
        line(&resume_reaffirmation(entry.session, &entry.candidate))?;
    }
    Ok(())
}

fn resume_reaffirmation(id: SessionId, candidate: &ModelChoiceCandidate) -> String {
    format!(
        "session {id}: saved model {}, effort {}. Reaffirm with 'fleet session set {id} --reaffirm-model-choice {}'",
        candidate.model.as_deref().unwrap_or("default"),
        candidate.reasoning_effort.as_deref().unwrap_or("default"),
        candidate.revision
    )
}

/// `fleet session commands`: a header with the count, then one row per entry,
/// spelled the way the agent takes it (`/name`, or `$name` for Codex skills).
fn print_commands(set: &SessionCommands) -> std::io::Result<()> {
    let mut head = format!(
        "{} skill(s) and command(s) of session {}",
        set.commands.len(),
        set.session
    );
    if !set.loaded {
        head.push_str(" (still discovering)");
    }
    if set.truncated {
        head.push_str(" (list cut)");
    }
    line(&head)?;
    let sigil = set.syntax.sigil();
    let mut table = Table::new(&["NAME", "KIND", "DESCRIPTION"]);
    for c in &set.commands {
        let name = if c.argument_hint.is_empty() {
            format!("{sigil}{}", c.name)
        } else {
            format!("{sigil}{} {}", c.name, c.argument_hint)
        };
        let kind = match c.kind {
            CommandKind::Skill => "skill",
            CommandKind::Command => "command",
        };
        table.row(vec![name, kind.to_owned(), clip(&c.description, 90)]);
    }
    table.print("no skills or commands yet")
}

async fn create_with_route_notice<T>(
    request: CreateSession,
    warning: Option<&str>,
    stderr: impl FnOnce(&str),
    dispatch: impl AsyncFnOnce(CreateSession) -> T,
) -> T {
    if let Some(warning) = warning {
        stderr(warning);
    }
    dispatch(request).await
}

/// The session exists without a known first turn: a second one could run the prompt twice.
fn first_prompt_failed(id: SessionId, error: &fleet_protocol::ProtoError) -> anyhow::Error {
    let words = anyhow::anyhow!(
        "start the initial prompt: {error}. Session {id} exists: do not start a second one. Its commands: `fleet session transcript {id} --all` shows the whole chat, `fleet session park {id}` parks it, `fleet session send {id} \"<prompt>\"` sends the prompt."
    );
    crate::coded(Some(error.code), words)
}

async fn new(ctx: &Ctx, client: &Client, args: SessionNew) -> Result<ExitCode> {
    let worktree = match &args.worktree {
        Some(text) => Some(resolve::worktree(client, text).await?),
        None => None,
    };
    let cwd = args
        .cwd
        .as_deref()
        .map(super::cli_abs)
        .transpose()
        .context("resolve --cwd")?;
    let prompt = args.prompt.map(TurnInput::text);
    let mut harness = HarnessRef::new(args.harness.into());
    harness.agent = args.agent.map(Into::into);
    let (endpoint, warning) = match &args.endpoint {
        Some(text) => {
            let (id, warning) = super::endpoint::resolve_route(client, text).await?;
            (Some(id), warning)
        }
        None if args.no_endpoint => (None, None),
        None => (
            None,
            super::endpoint::default_route_notice(client, &harness)
                .await
                .map(Cow::Borrowed),
        ),
    };

    // `--plugin`s replace the project default; `--no-plugins` empties it;
    // neither inherits it.
    let plugins = if args.no_plugins {
        Some(Vec::new())
    } else if args.plugin.is_empty() {
        None
    } else {
        Some(args.plugin.iter().map(Into::into).collect())
    };
    let mcp_servers =
        (!args.mcp_server.is_empty()).then(|| args.mcp_server.iter().map(Into::into).collect());
    let mut request = CreateSession {
        harness,
        select: fleet_core::capabilities::HarnessSelection::from_parts(
            args.select.map(|choice| *choice),
            args.disable_native_subagents,
        )
        .map_err(anyhow::Error::msg)?,
        labels: fleet_core::session_labels::SessionLabels::default(),
        worktree,
        cwd,
        model: args.model.map(Into::into),
        reasoning_effort: args.effort.map(Into::into),
        speed: args.speed.map(Into::into),
        permission_mode: args.mode.map(Into::into),
        endpoint,
        no_endpoint: args.no_endpoint,
        plugins,
        mcp_servers,
        disabled_skills: args.disable_skill,
        title: args.title.map(Into::into),
        initial_prompt: prompt,
    };
    if args.wait
        && request.initial_prompt.is_some()
        && client
            .manifest()
            .serves_method("create_session_with_turn_and_subscribe")
    {
        let (session, events, receipt) =
            create_with_route_notice(request, warning.as_deref(), note, async |request| {
                client.create_session_with_turn_and_subscribe(request).await
            })
            .await
            .context("create session")?;
        let turn = async {
            let receipt = receipt.await.context("create session")?;
            if !ctx.json {
                note(&format!("session {session}"));
            }
            receipt
                .initial_turn
                .context("create did not acknowledge an initial prompt")?
                .map_err(|error| first_prompt_failed(session, &error))
        };
        return follow::follow_created_turn(client, session, turn, events, ctx.json).await;
    }
    let followed = if args.wait {
        request.initial_prompt.take()
    } else {
        None
    };
    if request.title.is_none()
        && let Some(input) = &followed
    {
        request.title = render::text_of(&input.content)
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .map(|line| display_text(line).chars().take(TITLE_CHARS).collect());
    }
    // The daemon answers when the first turn is accepted or refused.
    let with_turn = request.initial_prompt.is_some()
        && client.manifest().serves_method("create_session_with_turn");
    let (session, first_turn) =
        create_with_route_notice(request, warning.as_deref(), note, async |request| {
            if with_turn {
                let created = client.create_session_with_turn(request).await;
                created.map(|receipt| (receipt.session, receipt.initial_turn))
            } else {
                let created = client.create_session(request).await;
                created.map(|session| (session, None))
            }
        })
        .await
        .context("create session")?;

    let Some(input) = followed else {
        if ctx.json {
            json(&session)?;
        } else {
            line(&format!(
                "session {} ({}) {}",
                session.id,
                render::session_state(&session.state),
                session.cwd.display()
            ))?;
        }
        if let Some(Err(error)) = first_turn {
            return Err(first_prompt_failed(session.id, &error));
        }
        return Ok(ExitCode::SUCCESS);
    };
    if !ctx.json {
        note(&format!("session {}", session.id));
    }
    follow::run_turn(
        client,
        session.id,
        input,
        ctx.json,
        fleet_protocol::request::SendOptions::default(),
        fleet_protocol::request::SendTurnIfBusy::Queue,
        RequestMeta::default(),
        None,
    )
    .await
}

/// What `--model` / `--effort` ask for: nothing, the default (`default`), or a
/// value.
fn setting(arg: Option<String>) -> Change<compact_str::CompactString> {
    arg.map_or(Change::Keep, |v| {
        let v = v.trim();
        if v.is_empty() || v.eq_ignore_ascii_case("default") {
            Change::Reset
        } else {
            Change::Set(v.into())
        }
    })
}

async fn set(
    ctx: &Ctx,
    client: &Client,
    session: &str,
    model: Option<String>,
    effort: Option<String>,
    mode: Option<fleet_core::model::PermissionMode>,
    speed: Option<fleet_core::SessionSpeed>,
) -> Result<()> {
    let id = session_id(session)?;
    let (model, effort) = (setting(model), setting(effort));
    let settings_changed = !model.is_keep() || !effort.is_keep();
    let updated = client
        .update_session_settings(id, model, effort, mode, speed)
        .await
        .context("change the session's settings")?;
    if ctx.json {
        return Ok(json(&updated)?);
    }
    if settings_changed {
        line(&format!(
            "session {id}: model {}, effort {} (applies before the next turn; if the agent must restart and has background work or helpers, it waits and the chat says so)",
            updated.model.as_deref().unwrap_or("default"),
            updated.reasoning_effort.as_deref().unwrap_or("default"),
        ))?;
    }
    if speed.is_some() {
        line(&format!(
            "session {id}: speed {} (applies before the next turn)",
            updated.speed.as_str(),
        ))?;
    }
    if mode.is_some() {
        line(&format!(
            "session {id}: permission mode {} (applied now when the agent can switch in place, else it restarts before the next turn)",
            mode_label(updated.permission_mode),
        ))?;
    }
    Ok(())
}

/// `session set --harness` / `--cancel-handoff`.
async fn set_handoff(
    ctx: &Ctx,
    client: &Client,
    session: &str,
    change: fleet_protocol::HandoffChange,
    model: Option<String>,
    effort: Option<String>,
) -> Result<()> {
    let id = session_id(session)?;
    let updated = client
        .queue_handoff(id, change, setting(model), setting(effort))
        .await
        .context("change the session's harness")?;
    if ctx.json {
        // Never a task's description (it can hold a command line with
        // credentials): the session without it.
        let mut value = serde_json::to_value(&updated)?;
        if let Some(tasks) = value.get_mut("background").and_then(|v| v.as_array_mut()) {
            for task in tasks {
                if let Some(task) = task.as_object_mut() {
                    task.remove("description");
                }
            }
        }
        return Ok(json(&value)?);
    }
    for text in handoff_lines(&updated) {
        line(&text)?;
    }
    Ok(())
}

/// The text confirmation of `session set --harness` / `--cancel-handoff`,
/// from what the daemon returned (a pick of the current harness cancels:
/// no pending record, and nothing stops). Labels and models come from
/// requests: never raw to a terminal.
fn handoff_lines(updated: &Session) -> Vec<String> {
    let id = updated.id;
    let safe = |text: String| crate::render::terminal_safe(&text).into_owned();
    let Some(pending) = updated.handoff.as_ref().and_then(|h| h.pending.as_ref()) else {
        return vec![safe(format!(
            "session {id}: no handoff pending (cancelled); it stays on {}",
            fleet_core::handoff::harness_name(&updated.harness)
        ))];
    };
    let named = |h: &fleet_core::model::HarnessRef, m: Option<&str>| match m {
        Some(m) => format!("{} ({m})", fleet_core::handoff::harness_name(h)),
        None => fleet_core::handoff::harness_name(h).to_owned(),
    };
    let mut lines = vec![safe(format!(
        "session {id}: handoff queued: {} → {}. It applies with {APPLIES}.",
        named(&updated.harness, updated.model.as_deref()),
        named(&pending.harness, pending.model.as_deref()),
    ))];
    lines.extend(fleet_core::handoff::stopped_by(updated).map(|task| {
        safe(format!(
            "session {id}: stops background work: {}",
            task.stop_label()
        ))
    }));
    lines
}

async fn set_endpoint(
    ctx: &Ctx,
    client: &Client,
    session: &str,
    endpoint: Option<&str>,
) -> Result<()> {
    let id = session_id(session)?;
    let endpoint = match endpoint {
        Some(text) => Some(super::endpoint::pick_route(client, text).await?),
        None => None,
    };
    let updated = client
        .update_session_endpoint(id, endpoint)
        .await
        .context("change the session's auth")?;
    if ctx.json {
        json(&updated)?;
    } else {
        line(&format!(
            "session {id}: auth {} (state {}; the next message uses this auth on the same conversation)",
            updated
                .endpoint
                .map_or_else(|| "native sign-in".into(), |id| id.to_string()),
            render::session_state_bg(&updated),
        ))?;
    }
    Ok(())
}

/// A permission mode as `--mode` spells it.
const fn mode_label(mode: fleet_core::model::PermissionMode) -> &'static str {
    use fleet_core::model::PermissionMode;
    match mode {
        PermissionMode::Ask => "ask",
        PermissionMode::AcceptEdits => "accept-edits",
        PermissionMode::Plan => "plan",
        PermissionMode::FullAccess => "full-access",
    }
}

async fn list(
    ctx: &Ctx,
    client: &Client,
    project: Option<String>,
    worktree: Option<String>,
    states: Vec<crate::cli::StateArg>,
    hidden: bool,
    page: crate::cli::SessionPage,
) -> Result<()> {
    let filter = SessionFilter {
        project: match project {
            Some(text) => Some(resolve::project(client, &text).await?),
            None => None,
        },
        worktree: match worktree {
            Some(text) => Some(resolve::worktree(client, &text).await?),
            None => None,
        },
        states: states.into_iter().map(Into::into).collect(),
        include_hidden: hidden,
        ..SessionFilter::default()
    };
    let project_scope = filter.project;
    let worktree_scope = filter.worktree;
    if let Some(limit) = page.limit {
        let request = fleet_protocol::PageRequest {
            limit,
            after: page.cursor,
        };
        let result = client.list_sessions(filter, request).await?;
        if ctx.json {
            return Ok(json(&result)?);
        }
        if !result.items.is_empty() || result.next.is_none() {
            print_sessions(&result.items)?;
        }
        if let Some(next) = result.next {
            line(&format!(
                "More sessions: run the same command with --cursor {next}"
            ))?;
        }
        return Ok(());
    }
    let sessions = client.all_sessions(filter).await?;
    let projects = if project_scope.is_none() && worktree_scope.is_none() {
        client.all_projects().await?
    } else {
        Vec::new()
    };
    let worktrees = if worktree_scope.is_none() {
        client.all_worktrees(project_scope).await?
    } else {
        Vec::new()
    };
    let sessions = order_session_list(sessions, &projects, &worktrees);
    if ctx.json {
        return Ok(json(&sessions)?);
    }
    print_sessions(&sessions)
}

fn print_sessions(sessions: &[Session]) -> Result<()> {
    let mut table = Table::new(&[
        "ID",
        "TITLE",
        "HARNESS",
        "STATE",
        "LAST TURN",
        "WHERE",
        "MODEL",
        "ACTIVE",
    ]);
    for s in sessions {
        table.row(vec![
            s.id.to_string(),
            clip(&s.title, 40),
            harness_name(&s.harness),
            render::session_state_bg(s),
            render::last_turn_word(s.last_turn.as_ref()).to_owned(),
            s.worktree_id
                .map_or_else(|| s.cwd.display().to_string(), |w| w.to_string()),
            s.model.as_deref().unwrap_or("-").to_owned(),
            ago(s.last_active_at),
        ]);
    }
    table.print("no sessions (start one with `fleet session new`)")?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct SessionScope {
    project: Option<ProjectId>,
    worktree: Option<WorktreeId>,
}

/// Orders session list groups by project and worktree, then each delegation
/// tree in sibling tab order. Sessions whose parent was filtered out retain
/// their group's encounter order.
fn order_session_list(
    sessions: Vec<Session>,
    projects: &[Project],
    worktrees: &[WorktreeEntry],
) -> Vec<Session> {
    let project_order: HashMap<ProjectId, (i64, ProjectId)> = projects
        .iter()
        .map(|project| (project.id, project.order_key()))
        .collect();
    let worktree_order: HashMap<WorktreeId, (i64, WorktreeId)> = worktrees
        .iter()
        .map(|entry| (entry.worktree.id, entry.worktree.order_key()))
        .collect();

    let mut grouped: HashMap<SessionScope, Vec<Session>> = HashMap::new();
    for session in sessions {
        grouped
            .entry(SessionScope {
                project: session.project_id,
                worktree: session.worktree_id,
            })
            .or_default()
            .push(session);
    }
    let mut groups: Vec<_> = grouped.into_iter().collect();
    groups.sort_by_key(|(scope, _)| {
        (
            scope
                .project
                .map(|id| project_order.get(&id).copied().unwrap_or((i64::MAX, id))),
            scope
                .worktree
                .map(|id| worktree_order.get(&id).copied().unwrap_or((i64::MAX, id))),
        )
    });

    groups
        .into_iter()
        .flat_map(|(_, group)| order_session_group(group))
        .collect()
}

/// Orders one project/worktree's sessions in tree order, sorting every
/// sibling set by `(tab_order, id)`.
fn order_session_group(sessions: Vec<Session>) -> Vec<Session> {
    let count = sessions.len();
    let ids: HashSet<SessionId> = sessions.iter().map(|session| session.id).collect();
    let mut children: HashMap<SessionId, Vec<Session>> = HashMap::new();
    let mut roots = Vec::new();
    let mut orphan_groups: Vec<(SessionId, Vec<Session>)> = Vec::new();
    let mut orphan_indices: HashMap<SessionId, usize> = HashMap::new();

    for session in sessions {
        match session.parent {
            Some(parent) if ids.contains(&parent) => {
                children.entry(parent).or_default().push(session);
            }
            Some(parent) => {
                let index = if let Some(index) = orphan_indices.get(&parent) {
                    *index
                } else {
                    let index = orphan_groups.len();
                    orphan_groups.push((parent, Vec::new()));
                    orphan_indices.insert(parent, index);
                    index
                };
                orphan_groups[index].1.push(session);
            }
            None => roots.push(session),
        }
    }

    roots.sort_by_key(session_order_key);
    for siblings in children.values_mut() {
        siblings.sort_by_key(session_order_key);
    }
    for (_, siblings) in &mut orphan_groups {
        siblings.sort_by_key(session_order_key);
    }

    let mut ordered = Vec::with_capacity(count);
    let mut seen = HashSet::with_capacity(count);
    append_session_tree(roots, &mut children, &mut seen, &mut ordered);
    for (_, siblings) in orphan_groups {
        append_session_tree(siblings, &mut children, &mut seen, &mut ordered);
    }
    if ordered.len() < count {
        let mut remaining = Vec::new();
        for siblings in children.values_mut() {
            remaining.append(siblings);
        }
        remaining.retain(|session| !seen.contains(&session.id));
        remaining.sort_by_key(session_order_key);
        append_session_tree(remaining, &mut children, &mut seen, &mut ordered);
    }
    ordered
}

fn session_order_key(session: &Session) -> (i64, SessionId) {
    (session.tab_order, session.id)
}

fn append_session_tree(
    roots: Vec<Session>,
    children: &mut HashMap<SessionId, Vec<Session>>,
    seen: &mut HashSet<SessionId>,
    ordered: &mut Vec<Session>,
) {
    let mut pending: Vec<Session> = roots.into_iter().rev().collect();
    while let Some(session) = pending.pop() {
        if !seen.insert(session.id) {
            continue;
        }
        let descendants = children.remove(&session.id).unwrap_or_default();
        ordered.push(session);
        pending.extend(descendants.into_iter().rev());
    }
}

async fn move_session(
    ctx: &Ctx,
    client: &Client,
    session: &str,
    before: Option<String>,
    after: Option<String>,
) -> Result<()> {
    let id = session_id(session)?;
    let (anchor, place) = match (before, after) {
        (Some(anchor), None) => (session_id(&anchor)?, Place::Before),
        (None, Some(anchor)) => (session_id(&anchor)?, Place::After),
        _ => bail!("choose exactly one of --before or --after"),
    };
    client
        .move_session(id, anchor, place)
        .await
        .context("move session")?;
    if ctx.json {
        json(&MoveResult {
            moved: id,
            anchor,
            place,
        })?;
    } else {
        let relation = match place {
            Place::Before => "before",
            Place::After => "after",
        };
        line(&format!("moved session {id} {relation} {anchor}"))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct MoveResult {
    moved: SessionId,
    anchor: SessionId,
    place: Place,
}

/// `fleet session delegates <id> --delivery`.
async fn delegation_delivery(ctx: &Ctx, client: &Client, parent: SessionId) -> Result<()> {
    let outcomes = client
        .all_delegation_delivery(parent)
        .await
        .context("list delegation delivery outcomes")?;
    if ctx.json {
        return Ok(json(&outcomes)?);
    }
    let mut table = Table::new(&["CHILD", "GEN", "DELIVERY"]);
    for row in outcomes {
        table.row(vec![
            row.child.to_string(),
            row.generation.to_string(),
            row.outcome.label().to_owned(),
        ]);
    }
    table.print("no recorded delivery outcomes")?;
    Ok(())
}

/// `fleet session delegates <id>`.
async fn delegates(ctx: &Ctx, client: &Client, parent: SessionId) -> Result<()> {
    let mut delegations = client
        .all_delegation_rows(parent)
        .await
        .context("list delegations")?;
    let order: HashMap<_, _> = client
        .all_sessions(SessionFilter {
            parent: Some(parent),
            include_hidden: true,
            ..SessionFilter::default()
        })
        .await
        .context("list delegate sessions")?
        .iter()
        .map(|session| (session.id, session_order_key(session)))
        .collect();
    delegations.sort_by_key(|row| {
        order
            .get(&row.delegation.child)
            .copied()
            .unwrap_or((i64::MAX, row.delegation.child))
    });
    if ctx.json {
        return Ok(json(&delegations)?);
    }
    let mut table = Table::new(&[
        "ID", "TITLE", "STATUS", "PHASE", "GEN", "REPORTED", "UPDATED", "REASON",
    ]);
    for row in &delegations {
        table.row(delegation_cells(&row.delegation));
    }
    table.print("no delegates (an agent starts them with the fleet_delegate tool)")?;
    for row in &delegations {
        for diagnostic in row.notice_overdue.iter().chain(&row.no_sign_of_work) {
            line(&format!("{} {diagnostic}", row.delegation.child))?;
        }
    }
    Ok(())
}

fn delegation_cells(d: &Delegation) -> Vec<String> {
    vec![
        d.child.to_string(),
        clip(&d.description, 40),
        d.status.as_str().to_owned(),
        phase_text(d),
        d.generation.to_string(),
        reported(d).to_owned(),
        ago(d.updated_at),
        d.reason.as_deref().unwrap_or("-").to_owned(),
    ]
}

/// The phase, and the limit a waiting delegation waits on: `queued on
/// max_live_sessions` (the daemon's live sessions are all in use) or `queued
/// on max_tree_concurrency` (its tree's slots are).
fn phase_text(d: &Delegation) -> String {
    match d.waiting_on {
        Some(wait) => format!("{} on {}", d.phase.as_str(), wait.limit()),
        None => d.phase.as_str().to_owned(),
    }
}

/// Whether the parent was told: `yes`, `pending` (settled, notice not
/// delivered) or `-` (nothing to report yet).
fn reported(d: &Delegation) -> &'static str {
    match d.reason.as_deref() {
        Some("delivery_unknown") => return "unknown",
        Some("requires_new_request") => return "-",
        _ => {}
    }
    match (d.status.is_terminal(), d.notified) {
        (true, true) => "yes",
        (true, false) => "pending",
        (false, _) => "-",
    }
}

/// Nodes shown by one `session tree`.
const MAX_TREE_NODES: usize = 2_000;

#[derive(Clone, Copy, Serialize)]
struct TreeSummary {
    truncated: bool,
    count: usize,
    limit: usize,
}

/// One node of the printed tree.
#[derive(Serialize)]
struct TreeNode {
    #[serde(flatten)]
    row: DelegationRow,
    /// The delegate's live background work (absent when it has none).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    background: Vec<BackgroundTask>,
    children: Vec<TreeNode>,
    #[serde(flatten)]
    summary: Option<TreeSummary>,
}

/// `fleet session tree <id>` (also `session delegates --tree`).
async fn delegation_tree(ctx: &Ctx, client: &Client, root: SessionId) -> Result<()> {
    let sessions = client
        .all_sessions(SessionFilter {
            root: Some(root),
            include_hidden: true,
            ..SessionFilter::default()
        })
        .await
        .context("list the tree's sessions")?;
    let session_order: HashMap<SessionId, (i64, SessionId)> = sessions
        .iter()
        .map(|session| (session.id, session_order_key(session)))
        .collect();
    let mut summary = TreeSummary {
        truncated: false,
        count: 0,
        limit: MAX_TREE_NODES,
    };
    let mut children = tree_level(client, root, &mut summary, &session_order).await?;
    let mut background: HashMap<SessionId, Vec<BackgroundTask>> = sessions
        .into_iter()
        .filter(|s| !s.background.is_empty())
        .map(|s| (s.id, s.background))
        .collect();
    attach_background(&mut children, &mut background);
    if ctx.json {
        for child in &mut children {
            child.summary = Some(summary);
        }
        return Ok(json(&children)?);
    }
    let session = client.get_session(root).await.context("get session")?;
    line(&format!(
        "{} {} [{}] {}",
        session.id,
        clip(&session.title, 40),
        harness_name(&session.harness),
        render::session_state_bg(&session)
    ))?;
    for task in render::background_lines(&session.background) {
        line(&format!("   bg {task}"))?;
    }
    print_tree(&children, "")?;
    if summary.truncated {
        note(&format!("(showing the first {MAX_TREE_NODES} delegates)"));
    }
    Ok(())
}

/// The delegates of `parent`, recursively, depth first. Boxed: it recurses
/// through `await`.
fn tree_level<'a>(
    client: &'a Client,
    parent: SessionId,
    summary: &'a mut TreeSummary,
    session_order: &'a HashMap<SessionId, (i64, SessionId)>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<TreeNode>>> + 'a>> {
    Box::pin(async move {
        let mut delegations = client
            .all_delegation_rows(parent)
            .await
            .context("list delegations")?;
        delegations.sort_by_key(|row| {
            session_order
                .get(&row.delegation.child)
                .copied()
                .unwrap_or((i64::MAX, row.delegation.child))
        });
        let mut nodes = Vec::with_capacity(delegations.len().min(summary.limit - summary.count));
        for row in delegations {
            if summary.count == summary.limit {
                summary.truncated = true;
                break;
            }
            summary.count += 1;
            let delegation = &row.delegation;
            // A delegation queued for its first run has no session yet, so
            // no delegates. (A later run, or a notice turn, can wait queued
            // too: that delegate has a session and may have delegates.)
            let children =
                if delegation.status == DelegationStatus::Queued && delegation.generation == 1 {
                    Vec::new()
                } else {
                    tree_level(client, delegation.child, summary, session_order).await?
                };
            nodes.push(TreeNode {
                row,
                background: Vec::new(),
                children,
                summary: None,
            });
        }
        Ok(nodes)
    })
}

/// Moves each delegate's tasks from `background` onto its node.
fn attach_background(
    nodes: &mut [TreeNode],
    background: &mut std::collections::HashMap<SessionId, Vec<BackgroundTask>>,
) {
    for node in nodes {
        if let Some(tasks) = background.remove(&node.row.delegation.child) {
            node.background = tasks;
        }
        attach_background(&mut node.children, background);
    }
}

fn print_tree(nodes: &[TreeNode], prefix: &str) -> std::io::Result<()> {
    for (i, node) in nodes.iter().enumerate() {
        let last = i + 1 == nodes.len();
        let d = &node.row.delegation;
        line(&format!(
            "{prefix}{} {} {} {}/{} gen {} reported {}{}",
            if last { "└─" } else { "├─" },
            d.child,
            clip(&d.description, 40),
            d.status.as_str(),
            phase_text(d),
            d.generation,
            reported(d),
            d.reason
                .as_deref()
                .map_or_else(String::new, |r| format!(" ({r})")),
        ))?;
        let next = format!("{prefix}{}", if last { "   " } else { "│  " });
        for diagnostic in (node.row.notice_overdue.iter()).chain(&node.row.no_sign_of_work) {
            line(&format!("{next}{diagnostic}"))?;
        }
        for task in render::background_lines(&node.background) {
            line(&format!("{next}bg {task}"))?;
        }
        print_tree(&node.children, &next)?;
    }
    Ok(())
}

pub(crate) fn harness_name(harness: &HarnessRef) -> String {
    let kind = serde_json::to_value(harness.kind)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default();
    match &harness.agent {
        Some(agent) => format!("{kind}:{agent}"),
        None => kind,
    }
}

/// The turn that applies a pending handoff (`sessions::handoff::may_hand_off`).
const APPLIES: &str = "the next message (not a scheduled message, a report, or a message from a phone or Slack). A conditional message applies the change when nothing stands in its way; otherwise it runs on the present agent and the change waits";

/// The `pending handoff:` line of `session show`. The agent and model come
/// from a request: never raw to a terminal.
fn pending_line(pending: &fleet_core::handoff::PendingHandoff) -> String {
    let model = pending
        .model
        .as_deref()
        .map_or_else(String::new, |m| format!(" ({m})"));
    let force = if pending.force { ", forced" } else { "" };
    crate::render::terminal_safe(&format!(
        "to {}{model}{force}; applies with {APPLIES}",
        harness_name(&pending.harness)
    ))
    .into_owned()
}

fn show(s: &Session, background_command: bool) -> std::io::Result<()> {
    let mut rows = Vec::from([
        ("id", s.id.to_string()),
        ("title", s.title.to_string()),
        ("state", render::session_state_bg(s)),
        ("harness", harness_name(&s.harness)),
        ("model", s.model.as_deref().unwrap_or("-").to_owned()),
        (
            "effort",
            s.reasoning_effort.as_deref().unwrap_or("-").to_owned(),
        ),
        ("speed", s.speed.as_str().to_owned()),
        ("mode", format!("{:?}", s.permission_mode)),
        (
            "auth",
            s.endpoint
                .map_or_else(|| "native sign-in".into(), |id| id.to_string()),
        ),
        ("cwd", s.cwd.display().to_string()),
        (
            "worktree",
            s.worktree_id.map_or_else(|| "-".into(), |w| w.to_string()),
        ),
        (
            "project",
            s.project_id.map_or_else(|| "-".into(), |p| p.to_string()),
        ),
        (
            "parent",
            s.parent.map_or_else(|| "-".into(), |p| p.to_string()),
        ),
        ("created", ago(s.created_at)),
        ("active", ago(s.last_active_at)),
    ]);
    // Right under the state: an idle session that failed is not just idle.
    if let Some(last) = &s.last_turn {
        let what = format!(
            "{} ({})",
            render::outcome(&last.outcome),
            ago(last.ended_at)
        );
        rows.insert(3, ("last turn", what));
    }
    if let Some(pending) = s.handoff.as_ref().and_then(|h| h.pending.as_ref()) {
        rows.push(("pending handoff", pending_line(pending)));
    }
    let width = rows.iter().map(|(k, _)| k.len()).max().unwrap_or(0);
    for (key, value) in rows {
        // The next lines of a value stand under it, so that no text makes a row of its own.
        let value = value.replace('\n', &format!("\n{:width$}  ", ""));
        line(&format!("{key:<width$}  {value}"))?;
    }

    if !s.background.is_empty() {
        line(&format!(
            "{:<width$}  {} running in the background",
            "background",
            s.background.len()
        ))?;
        // Each task's token: a forced handoff names the tasks it stops by it
        // (`session set --harness … --force --stop <token>`).
        for (task, text) in s
            .background
            .iter()
            .zip(render::background_lines(&s.background))
        {
            let token = task
                .token
                .map_or_else(|| "no token yet".to_owned(), |t| format!("token {t}"));
            line(&format!("{:<width$}  {text}  ({token})", ""))?;
        }
    }
    if background_command {
        let key = if s.background.is_empty() {
            "background"
        } else {
            ""
        };
        line(&format!("{key:<width$}  {BACKGROUND_COMMAND}"))?;
    }
    Ok(())
}

/// Items printed by `transcript` without `--all`.
const TRANSCRIPT_TAIL: u32 = 100;
/// Page size when paging backward through everything.
const TRANSCRIPT_PAGE: u32 = 500;

async fn transcript(ctx: &Ctx, client: &Client, id: SessionId, all: bool) -> Result<()> {
    // Newest page first; each page is ascending, so reversing the pages
    // restores transcript order.
    let mut pages = Vec::new();
    let mut before = None;
    let mut more = false;
    loop {
        let limit = if all {
            TRANSCRIPT_PAGE
        } else {
            TRANSCRIPT_TAIL
        };
        let page = client.transcript_before(id, before, limit).await?;
        pages.push(page.items);
        match page.next {
            Some(next) if all => before = Some(next),
            Some(_) => {
                more = true;
                break;
            }
            None => break,
        }
    }
    let items: Vec<_> = pages.into_iter().rev().flatten().collect();
    if ctx.json {
        return Ok(json(&items)?);
    }
    if items.is_empty() {
        line("(empty transcript)")?;
    }
    for item in &items {
        line(&render::item(item))?;
    }
    if more {
        note(&format!(
            "showing the newest {} items; use --all to print everything",
            items.len()
        ));
    }
    Ok(())
}

/// Answers a pending approval, using the live snapshot (journal on older daemons).
async fn respond(ctx: &Ctx, client: &Client, args: Respond, allow: bool) -> Result<()> {
    let session = session_id(&args.session)?;
    let request: RequestId = resolve::parse_id(&args.request, "request")?;
    let found = find_approval(client, session, request).await?;
    let decision = decide(allow, found.as_ref(), &args, request)?;
    client
        .respond_approval(session, request, decision)
        .await
        .context("respond to the approval")?;
    done(ctx, session, if allow { "approved" } else { "denied" })?;
    Ok(())
}

/// `session answer`: answers a pending request's questions.
async fn answer(ctx: &Ctx, client: &Client, args: &AnswerArgs) -> Result<()> {
    let session = session_id(&args.session)?;
    let request: RequestId = resolve::parse_id(&args.request, "request")?;
    if !client.can_answer_questions() {
        bail!(
            "this older fleetd cannot take answers to questions; it works after the person \
             restarts Fleet. Until then, answer in words with \
             `fleet session approve {session} {request} --message \"...\"`"
        );
    }
    let (detail, _) = client
        .get_session_detail_or_row(session)
        .await
        .context("get session")?;
    let found = match detail
        .pending_approvals
        .into_iter()
        .find(|r| r.id == request)
    {
        Some(found) => Some(found),
        None => find_approval(client, session, request).await?,
    };
    let Some(found) = found else {
        bail!("request {request} is not pending for session {session} (already answered?)");
    };
    let Some((_, questions)) = found.subject.questions() else {
        bail!(
            "request {request} asks for a permission, not answers; use \
             `fleet session approve` or `fleet session deny`"
        );
    };
    let answers = answers_of(questions, args, &mut read_stdin_answer)?;
    client
        .respond_approval(session, request, Decision::Answers { answers })
        .await
        .context("answer the questions")?;
    done(
        ctx,
        session,
        if args.dismiss {
            "dismissed"
        } else {
            "answered"
        },
    )?;
    Ok(())
}

/// What the flags say about one question.
#[derive(Debug, Clone, Default)]
struct Draft {
    chosen: Vec<String>,
    text: Option<String>,
    notes: Option<String>,
    skip: bool,
}

/// `--text N=-`: the answer read from standard input (all of it, without
/// the trailing newline), so a secret never sits in argv, `ps` or the shell
/// history.
fn read_stdin_answer() -> Result<String> {
    let mut text = String::new();
    std::io::stdin()
        .read_to_string(&mut text)
        .context("read the answer from standard input")?;
    let trimmed = text.strip_suffix('\n').unwrap_or(&text);
    Ok(trimmed.strip_suffix('\r').unwrap_or(trimmed).to_owned())
}

/// The answers `args` give to `questions` (see `fleet session answer`);
/// `stdin` reads the one `--text N=-` answer.
fn answers_of(
    questions: &[Question],
    args: &AnswerArgs,
    stdin: &mut dyn FnMut() -> Result<String>,
) -> Result<Vec<Answer>> {
    if args.dismiss {
        return Ok(question::unanswered(questions, Unanswered::Dismissed));
    }
    let mut replies = vec![Draft::default(); questions.len()];
    let at = |q: &Question| questions.iter().position(|p| p.id == q.id).unwrap_or(0);
    for raw in &args.choices {
        let (q, value) = keyed(questions, raw, "--choice")?;
        let Some(label) = q.option_label(value) else {
            if q.options().is_empty() {
                bail!(
                    "question {} has no options; answer it with --text",
                    at(q) + 1
                );
            }
            bail!(
                "question {} has no option `{value}`; see `fleet session show {}`",
                at(q) + 1,
                args.session
            );
        };
        let slot = &mut replies[at(q)].chosen;
        if !slot.iter().any(|c| c == label) {
            slot.push(label.to_owned());
        }
    }
    let mut read = false;
    for raw in &args.texts {
        let (q, value) = keyed(questions, raw, "--text")?;
        let value = if value == "-" {
            if std::mem::replace(&mut read, true) {
                bail!("only one --text can read its answer from standard input (`-`)");
            }
            stdin()?
        } else {
            value.to_owned()
        };
        replies[at(q)].text = Some(value);
    }
    for raw in &args.notes {
        let (q, value) = keyed(questions, raw, "--notes")?;
        replies[at(q)].notes = Some(value.to_owned());
    }
    for key in &args.skip {
        let Some(q) = question::find(questions, key) else {
            bail!(
                "no question `{key}`; name one by number (1-{}) or id",
                questions.len()
            );
        };
        replies[at(q)].skip = true;
    }
    Ok(questions
        .iter()
        .zip(replies)
        .map(
            |(
                q,
                Draft {
                    chosen,
                    text,
                    notes,
                    skip,
                },
            )| Answer {
                question: q.id.clone(),
                reply: if skip || (chosen.is_empty() && text.is_none()) {
                    Reply::skipped()
                } else {
                    Reply::Given {
                        chosen,
                        text,
                        notes,
                    }
                },
            },
        )
        .collect())
}

/// Splits `[QUESTION=]VALUE`: a leading key that names a question (by
/// number or id) picks it; without one, the value is for the only question.
fn keyed<'a, 'q>(
    questions: &'q [Question],
    raw: &'a str,
    flag: &str,
) -> Result<(&'q Question, &'a str)> {
    if let Some((key, value)) = raw.split_once('=')
        && let Some(q) = question::find(questions, key)
    {
        return Ok((q, value));
    }
    match questions {
        [only] => Ok((only, raw)),
        _ => bail!(
            "{flag} `{raw}`: name the question, e.g. {flag} 1=... (there are {})",
            questions.len()
        ),
    }
}

/// Replays the session's journal from the start of the daemon's epoch for
/// the `ApprovalRequested` event of `request`. `None` if it is not retained
/// (the daemon's journal is bounded).
async fn find_approval(
    client: &Client,
    session: SessionId,
    request: RequestId,
) -> Result<Option<ApprovalRequest>> {
    let (detail, real) = client.get_session_detail_or_row(session).await?;
    let pending = if real {
        detail.pending_approvals
    } else {
        replay_approvals(client, session).await?
    };
    Ok(pending.into_iter().find(|r| r.id == request))
}

/// Best effort for daemons without a live approval snapshot.
async fn replay_approvals(client: &Client, session: SessionId) -> Result<Vec<ApprovalRequest>> {
    let mut pending = Vec::new();
    let mut events = client
        .subscribe(
            SubscriptionFilter {
                sessions: vec![session],
                topics: Topics {
                    sessions: true,
                    projects: false,
                    worktrees: false,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            Some(Cursor {
                epoch: client.epoch(),
                seq: 0,
            }),
        )
        .await?;
    let head = events.head();
    while events.last_cursor() < head {
        let Ok(Some(item)) = tokio::time::timeout(REPLAY_QUIET, events.next()).await else {
            break;
        };
        match item {
            SubscriptionItem::Event(envelope) => {
                if let EventBody::Session { event, .. } = envelope.body {
                    match event.kind {
                        EventKind::ApprovalRequested { request } => pending.push(request),
                        EventKind::ApprovalResolved { request, .. } => {
                            pending.retain(|r| r.id != request);
                        }
                        EventKind::TurnEnded { turn, .. } => {
                            pending.retain(|r| r.turn != turn || !r.subject.blocks_turn());
                        }
                        _ => {}
                    }
                }
            }
            SubscriptionItem::SnapshotRequired(_) => break,
            SubscriptionItem::Deltas(_) => {}
        }
    }
    Ok(pending)
}

fn decide(
    allow: bool,
    found: Option<&ApprovalRequest>,
    args: &Respond,
    request: RequestId,
) -> Result<Decision> {
    let verb = if allow { "approve" } else { "deny" };
    let message = args.message.clone();
    let Some(found) = found else {
        // Journal no longer has it: the caller must say what the option does.
        let Some(option) = &args.option else {
            if allow {
                bail!(
                    "could not find request {request} in the daemon's journal; \
                     pass the option id and --effect"
                );
            }
            note("request not found in the journal; cancelling it");
            return Ok(Decision::Cancelled);
        };
        let Some(effect) = args.effect.map(effect_of) else {
            bail!("could not find request {request} to look up option `{option}`; pass --effect");
        };
        check_direction(effect, allow, option)?;
        return Ok(Decision::Selected {
            option: option.as_str().into(),
            effect,
            message,
        });
    };

    if let ApprovalSubject::Question { .. } = &found.subject
        && args.option.is_none()
    {
        let Some(text) = message else {
            bail!("request {request} is a question; answer it with --message \"...\"");
        };
        return Ok(Decision::Answered { text });
    }
    let fits = found.options.iter().filter(|o| o.effect.allows() == allow);
    let option = match &args.option {
        Some(id) => found.options.iter().find(|o| o.id == id.as_str()),
        // Not a lasting denial if the agent offers one for this time.
        None => fits.min_by_key(|o| o.effect == DecisionEffect::DenyAlways),
    };
    let Some(option) = option else {
        if !allow && args.option.is_none() && found.subject.questions().is_none() {
            note("the agent offers no choice to deny; cancelling the request");
            return Ok(Decision::Cancelled);
        }
        bail!(
            "request {request} has no such option to {verb}; see `fleet session show {}`",
            args.session
        );
    };
    check_direction(option.effect, allow, &option.id)?;
    Ok(Decision::Selected {
        option: option.id.clone(),
        effect: option.effect,
        message,
    })
}

fn check_direction(effect: DecisionEffect, allow: bool, option: &str) -> Result<()> {
    if effect.allows() == allow {
        return Ok(());
    }
    let (used, other) = if allow {
        ("approve", "deny")
    } else {
        ("deny", "approve")
    };
    bail!("option `{option}` does the opposite of `{used}`; use `fleet session {other}`")
}

const fn effect_of(effect: EffectArg) -> DecisionEffect {
    match effect {
        EffectArg::AllowOnce => DecisionEffect::AllowOnce,
        EffectArg::AllowAlways => DecisionEffect::AllowAlways,
        EffectArg::DenyOnce => DecisionEffect::DenyOnce,
        EffectArg::DenyAlways => DecisionEffect::DenyAlways,
    }
}

async fn optional_usage(
    client: &Client,
    session: SessionId,
) -> Result<Option<fleet_protocol::SessionUsage>> {
    match client
        .session_usage(session, fleet_protocol::PageRequest::default())
        .await
    {
        Ok(usage) => Ok(Some(usage)),
        Err(fleet_client::ClientError::Unsupported { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn print_usage(usage: Option<&fleet_protocol::SessionUsage>) -> Result<()> {
    fn count(value: Option<u64>) -> String {
        value.map_or_else(|| "unknown".to_owned(), |n| n.to_string())
    }
    fn counters(u: &fleet_core::usage::TokenUsage) -> String {
        fn flag(value: Option<bool>) -> &'static str {
            match value {
                Some(true) => "true",
                Some(false) => "false",
                None => "unknown",
            }
        }
        render::terminal_safe(&format!(
            "input={} cache_read={} cache_write={} output={} reasoning={} model={} effort={} context={} window={} input_includes_cache={} output_includes_reasoning={}",
            count(u.input_tokens),
            count(u.cache_read_tokens),
            count(u.cache_write_tokens),
            count(u.output_tokens),
            count(u.reasoning_tokens),
            u.model.as_deref().unwrap_or("unknown"),
            u.effort.as_deref().unwrap_or("unknown"),
            count(u.context_tokens),
            count(u.context_window),
            flag(u.input_includes_cache),
            flag(u.output_includes_reasoning)
        ))
        .into_owned()
    }
    let Some(usage) = usage else {
        return Ok(line("Tokens: unavailable (daemon has no usage method)")?);
    };
    line(&format!(
        "Tokens: {} (reported turns {}/{})",
        counters(&usage.total),
        usage.reported_turns,
        usage.recorded_turns
    ))?;
    for turn in &usage.turns.items {
        let text = turn
            .usage
            .as_deref()
            .map_or_else(|| "unknown".to_owned(), counters);
        let outcome = turn
            .outcome
            .as_ref()
            .map_or("unknown", render::outcome_word);
        line(&format!("  {} outcome={outcome} {text}", turn.turn))?;
        for part in turn.usage.iter().flat_map(|usage| &usage.models) {
            line(&format!("    {}", counters(part)))?;
        }
    }
    if let Some(next) = &usage.turns.next {
        line(&format!(
            "More turns: session usage <session> --cursor {next}"
        ))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    /// The `set --harness` confirmation never prints a requested model raw,
    /// and lists only the work the force covers (newer work refuses the
    /// next message; it does not stop).
    #[test]
    fn the_handoff_confirmation_is_terminal_safe_and_lists_covered_work() {
        use fleet_core::background::{BackgroundKind, BackgroundTask};
        let mut row = crate::cmd::tabs::tests::tab();
        let token = fleet_core::ItemId::new();
        let mut shown = BackgroundTask::new("shown", BackgroundKind::Shell, "x");
        shown.token = Some(token);
        let mut later = BackgroundTask::new("later", BackgroundKind::Shell, "y");
        later.token = Some(fleet_core::ItemId::new());
        row.background = vec![shown, later];
        row.handoff = Some(Box::new(fleet_core::handoff::Handoff {
            pending: Some(fleet_core::handoff::PendingHandoff {
                id: fleet_core::ItemId::new(),
                harness: fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Codex),
                model: Some("m\u{1b}[31m".into()),
                reasoning_effort: None,
                force: true,
                covers: vec![token],
                requested_at: fleet_core::Timestamp(0),
            }),
            ..fleet_core::handoff::Handoff::default()
        }));
        let lines = super::handoff_lines(&row);
        assert!(lines.iter().all(|l| !l.contains('\u{1b}')), "{lines:?}");
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[1].contains("shell shown,"), "{lines:?}");
    }

    /// A daemon without `session.handoff` (it would apply `--model` to the
    /// current harness): `set --harness` is refused before anything is sent,
    /// and the refusal names the missing feature (plan test L3).
    #[tokio::test(start_paused = true)]
    async fn local_handoff_refusal_precedes_a_silent_approval_read_that_times_out() {
        use fleet_protocol::{
            ClientMessage, Codec, DaemonInfo, Epoch, Manifest, ProtocolRange, RequestBody,
            ServerCodec, ServerMessage, Welcome,
        };
        use futures::{SinkExt as _, StreamExt as _};

        let (a, b) = tokio::io::duplex(64 * 1024);
        let silent = |b: tokio::io::DuplexStream| async move {
            let mut io =
                tokio_util::codec::Framed::new(b, ServerCodec::pre_auth(Codec::MessagePack));
            let Some(Ok(Ok(ClientMessage::Hello(hello)))) = io.next().await else {
                panic!("expected Hello");
            };
            io.codec_mut().set_codec(hello.codec);
            let nonce = fleet_protocol::Nonce::random();
            let instance_id = fleet_protocol::Nonce::random();
            io.send(ServerMessage::Challenge(fleet_protocol::Challenge {
                nonce,
                server_protocol: ProtocolRange::CURRENT,
                daemon_pid: Some(4242),
                instance_id: Some(instance_id),
                server_proof: hello.client_nonce.map(|cn| {
                    fleet_protocol::server_token_proof(b"token", &cn, &nonce, 4242, &instance_id)
                }),
                session_server_proof: None,
                remote_server_proof: None,
            }))
            .await
            .unwrap();
            let Some(Ok(Ok(ClientMessage::Auth(_)))) = io.next().await else {
                panic!("expected Auth");
            };
            let mut manifest = Manifest::current();
            manifest
                .features
                .retain(|f| f != fleet_protocol::handshake::feature::SESSION_HANDOFF);
            io.send(ServerMessage::Welcome(Welcome {
                protocol: 1,
                epoch: Epoch(1),
                daemon: DaemonInfo {
                    pid: 4242,
                    version: "older".into(),
                    started_at: fleet_core::Timestamp(0),
                    build: None,
                },
                manifest,
            }))
            .await
            .unwrap();
            loop {
                match io.next().await {
                    Some(Ok(Ok(ClientMessage::Request(request)))) => return (request.body, io),
                    Some(Ok(Ok(_))) => {}
                    other => panic!("connection ended: {other:?}"),
                }
            }
        };
        let daemon = tokio::spawn(silent(b));
        let options = fleet_client::ConnectOptions {
            session_credential: None,
            ..crate::ctx::Ctx::connect_options()
        };
        let client = fleet_client::Client::handshake_over(a, b"token", &options)
            .await
            .expect("handshake");
        let home = tempfile::tempdir().unwrap();
        let ctx = crate::ctx::Ctx {
            paths: fleet_client::Paths::resolve(Some(home.path())),
            json: false,
            spawn: fleet_client::SpawnOptions::default(),
        };
        // Refused locally: no wait for a daemon answer (none comes).
        let id = fleet_core::SessionId::new().to_string();
        let sending = super::set_handoff(
            &ctx,
            &client,
            &id,
            fleet_protocol::HandoffChange::Queue {
                harness: fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Codex),
                force: false,
                covers: None,
            },
            Some("gpt-6.2-sol".into()),
            None,
        );
        let refused = tokio::time::timeout(std::time::Duration::from_secs(5), sending)
            .await
            .expect("refused without sending")
            .expect_err("an older daemon");
        // What `fleet session set --harness` prints and exits with.
        let (code, text) = crate::report(&refused, false, false);
        assert_eq!(code, 1, "non-zero exit");
        let text = text.unwrap_or_default();
        assert!(
            text.starts_with("fleet: ") && text.contains("session.handoff"),
            "{text}"
        );
        let session = fleet_core::SessionId::new();
        let read = tokio::spawn({
            let client = client.clone();
            async move { client.get_session_detail(session).await }
        });
        let (first, _open_socket) = tokio::time::timeout(std::time::Duration::from_secs(5), daemon)
            .await
            .expect("the daemon saw a request")
            .unwrap();
        assert!(
            matches!(first, RequestBody::GetSessionDetail { id } if id == session),
            "nothing else was sent: {first:?}"
        );
        tokio::time::advance(std::time::Duration::from_secs(599)).await;
        assert!(!read.is_finished());
        let error = tokio::time::timeout(std::time::Duration::from_secs(2), read)
            .await
            .expect("the CLI must stop waiting even if the daemon keeps the socket open")
            .unwrap()
            .unwrap_err();
        let (code, text) = crate::report(&error.into(), true, false);
        assert_eq!(code, 1);
        let text = text.unwrap();
        assert!(text.contains("get_session_detail") && text.contains("timed out"));
        assert!(text.contains("unknown") && text.contains("may still run"));
        // The start of a background command. The clock is real until its request arrived.
        #[cfg(unix)]
        {
            tokio::time::resume();
            std::fs::create_dir_all(&ctx.paths.run_dir).unwrap();
            std::fs::write(&ctx.paths.token, "token").unwrap();
            let found = serde_json::json!({"pid": 4242, "started_at": 0, "version": "older", "protocol": ProtocolRange::CURRENT, "socket": ctx.paths.socket});
            std::fs::write(&ctx.paths.discovery, found.to_string()).unwrap();
            let listener = tokio::net::UnixListener::bind(&ctx.paths.socket).unwrap();
            tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (mut a, b) = tokio::io::duplex(64 * 1024);
                let bridge = tokio::io::copy_bidirectional(&mut socket, &mut a);
                let hold = futures::FutureExt::inspect(silent(b), |_| tokio::time::pause());
                let _ended = tokio::join!(bridge, hold);
            });
            let home = home.path().to_str().unwrap();
            let args = format!("fleet --home {home} run background-cmd -- true");
            let run = Box::pin(crate::cmd::run(clap::Parser::parse_from(args.split(' '))));
            let (code, text) = crate::report(&run.await.unwrap_err(), true, false);
            let line = r#"{"code":"timeout","message":"Result unknown. The job may have started. Do not retry. Inspect the worktree."}"#;
            assert_eq!((code, text.as_deref()), (1, Some(line)));
        }
    }

    /// A control character in a requested agent or model never reaches the
    /// terminal through `session show`.
    #[test]
    fn the_pending_handoff_line_is_terminal_safe() {
        let pending = fleet_core::handoff::PendingHandoff {
            id: fleet_core::ItemId::new(),
            harness: fleet_core::model::HarnessRef {
                kind: fleet_core::model::HarnessKind::Acp,
                agent: Some("evil\u{1b}[2J".into()),
            },
            model: Some("m\u{7}".into()),
            reasoning_effort: None,
            force: false,
            covers: Vec::new(),
            requested_at: fleet_core::Timestamp(0),
        };
        let line = super::pending_line(&pending);
        assert!(!line.chars().any(char::is_control), "{line:?}");
        assert!(
            line.contains("evil?[2J") && line.contains("(m?)"),
            "{line:?}"
        );
    }

    use fleet_core::TurnId;
    use fleet_core::event::ApprovalOption;

    use super::*;

    #[tokio::test]
    async fn route_notice_precedes_the_create_request_at_the_client_boundary() {
        use fleet_core::endpoint::GOOGLE_ACCOUNT_RISK_NOTICE;
        use std::cell::RefCell;

        #[derive(Debug, PartialEq)]
        enum Event {
            Stderr,
            Create,
        }

        let request: CreateSession = serde_json::from_value(serde_json::json!({
            "harness": {"kind": "acp"},
            "cwd": ".",
            "endpoint": fleet_core::EndpointId::new(),
        }))
        .unwrap();
        let events = RefCell::new(Vec::new());
        create_with_route_notice(
            request.clone(),
            Some(GOOGLE_ACCOUNT_RISK_NOTICE),
            |warning| {
                assert_eq!(warning, GOOGLE_ACCOUNT_RISK_NOTICE);
                events.borrow_mut().push(Event::Stderr);
            },
            async |sent| {
                assert_eq!(sent, request);
                events.borrow_mut().push(Event::Create);
            },
        )
        .await;
        assert_eq!(events.into_inner(), [Event::Stderr, Event::Create]);
    }

    #[test]
    fn resume_reports_hold_guidance_when_only_children_reopen() {
        let root = SessionId::new();
        let child = SessionId::new();
        let held_child = SessionId::new();
        let now = fleet_core::Timestamp::now();
        let mut outcome: ResumeOutcome = serde_json::from_value(serde_json::json!({
            "session": {
                "id": root, "root": root, "depth": 0, "cwd": ".", "harness": {"kind": "acp"},
                "permission_mode": "ask", "title": "Root", "state": {"state": "idle"},
                "created_at": now, "last_active_at": now
            },
            "resumed": [child, held_child],
            "model_held": [held_child]
        }))
        .unwrap();
        outcome.session.model_hold = Some(Box::new(fleet_core::model::ModelHold::new(
            "choose a model",
            None,
            None,
        )));
        let render = |outcome: &ResumeOutcome| {
            let mut output = Vec::new();
            write_resume_summary(root, outcome, |line| {
                output.push(line.to_owned());
                Ok(())
            })
            .unwrap();
            output
        };
        let held = render(&outcome);
        assert!(
            held.iter()
                .any(|line| line.contains(&root.to_string()) && line.contains("fleet session set")),
            "{held:?}"
        );
        assert!(
            held.iter()
                .any(|line| line.contains(&child.to_string()) && line.contains("reopened")),
            "{held:?}"
        );
        assert!(
            held.iter()
                .any(|line| line.contains(&held_child.to_string())
                    && line.contains("fleet session set")),
            "{held:?}"
        );
        assert!(
            !held.iter().any(
                |line| line.contains(&held_child.to_string()) && line.contains("first message")
            ),
            "{held:?}"
        );
        outcome.session.model_hold = None;
        outcome.model_held.clear();
        let clear = render(&outcome);
        assert!(
            !clear.iter().any(|line| line.contains("fleet session set")),
            "{clear:?}"
        );
    }

    fn request() -> ApprovalRequest {
        ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: None,
            subject: ApprovalSubject::Tool {
                name: "Bash".into(),
                tool_kind: fleet_core::event::ToolKind::Execute,
                title: "ls".into(),
                input: serde_json::Value::Null,
            },
            options: vec![
                ApprovalOption {
                    id: "allow".into(),
                    label: "Allow".into(),
                    effect: DecisionEffect::AllowOnce,
                },
                ApprovalOption {
                    id: "deny".into(),
                    label: "Deny".into(),
                    effect: DecisionEffect::DenyOnce,
                },
            ],
        }
    }

    fn args(option: Option<&str>) -> Respond {
        Respond {
            session: String::new(),
            request: String::new(),
            option: option.map(Into::into),
            message: None,
            effect: None,
        }
    }

    #[test]
    fn approve_picks_the_first_allowing_option() {
        let req = request();
        let decision = decide(true, Some(&req), &args(None), req.id).unwrap();
        assert!(
            matches!(decision, Decision::Selected { option, effect: DecisionEffect::AllowOnce, .. } if option == "allow")
        );
    }

    #[test]
    fn deny_picks_the_first_denying_option() {
        let req = request();
        let decision = decide(false, Some(&req), &args(None), req.id).unwrap();
        assert!(
            matches!(decision, Decision::Selected { option, effect: DecisionEffect::DenyOnce, .. } if option == "deny")
        );
    }

    #[test]
    fn deny_without_a_denying_option_cancels() {
        let mut req = request();
        req.options.pop();
        let decision = decide(false, Some(&req), &args(None), req.id).unwrap();
        assert_eq!(decision, Decision::Cancelled);
        let mut req = request();
        req.options[0].effect = DecisionEffect::DenyAlways;
        let decision = decide(false, Some(&req), &args(None), req.id).unwrap();
        assert!(matches!(decision, Decision::Selected { option, .. } if option == "deny"));
    }

    #[test]
    fn an_explicit_option_must_match_the_direction() {
        let req = request();
        let error = decide(true, Some(&req), &args(Some("deny")), req.id).unwrap_err();
        assert!(error.to_string().contains("fleet session deny"), "{error}");
    }

    #[test]
    fn an_unknown_option_names_the_command_that_lists_them() {
        let req = request();
        let error = decide(true, Some(&req), &args(Some("maybe")), req.id).unwrap_err();
        let text = error.to_string();
        assert!(
            text.contains("session show") && !text.contains("allow"),
            "{text}"
        );
    }

    #[test]
    fn without_the_request_the_effect_must_be_given() {
        let id = RequestId::new();
        assert!(decide(true, None, &args(Some("allow")), id).is_err());
        let mut with_effect = args(Some("allow"));
        with_effect.effect = Some(EffectArg::AllowOnce);
        assert!(decide(true, None, &with_effect, id).is_ok());
        // A bare deny degrades to cancelling.
        assert_eq!(
            decide(false, None, &args(None), id).unwrap(),
            Decision::Cancelled
        );
    }

    #[test]
    fn questions_are_answered_with_a_message() {
        let mut req = request();
        req.subject = ApprovalSubject::Question {
            prompt: "which?".into(),
        };
        assert!(decide(true, Some(&req), &args(None), req.id).is_err());
        let mut answer = args(None);
        answer.message = Some("blue".into());
        assert_eq!(
            decide(true, Some(&req), &answer, req.id).unwrap(),
            Decision::Answered {
                text: "blue".into()
            }
        );
    }

    fn questions() -> Vec<Question> {
        serde_json::from_value(serde_json::json!([
            {"id": "planet", "prompt": "Which planet?", "input": {"kind": "choice",
             "options": [{"label": "Venus"}, {"label": "Mercury"}]}},
            {"id": "colors", "prompt": "Colors?", "input": {"kind": "choice",
             "options": [{"label": "Red"}, {"label": "Blue"}], "multi_select": true, "other": true}},
            {"id": "name", "prompt": "Name?", "input": {"kind": "text"}}
        ]))
        .unwrap()
    }

    fn answer_args(choices: &[&str], texts: &[&str], skip: &[&str], dismiss: bool) -> AnswerArgs {
        let own = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect();
        AnswerArgs {
            session: String::new(),
            request: String::new(),
            choices: own(choices),
            texts: own(texts),
            notes: own(&[]),
            skip: own(skip),
            dismiss,
        }
    }

    fn no_stdin() -> Result<String> {
        panic!("no answer was meant to be read from stdin")
    }

    #[test]
    fn a_text_answer_can_come_from_stdin_once() {
        let qs = questions();
        let mut read = || Ok("s3cr3t".to_owned());
        let out = answers_of(&qs, &answer_args(&[], &["3=-"], &[], false), &mut read).unwrap();
        assert_eq!(out[2].reply, Reply::text("s3cr3t"));
        let err = answers_of(
            &qs,
            &answer_args(&[], &["2=-", "3=-"], &[], false),
            &mut read,
        )
        .unwrap_err();
        assert!(err.to_string().contains("only one"), "{err}");
    }

    #[test]
    fn answers_name_questions_by_number_or_id_and_options_by_label_or_number() {
        let qs = questions();
        let out = answers_of(
            &qs,
            &answer_args(&["1=2", "colors=red", "2=Blue"], &["name=Sam"], &[], false),
            &mut no_stdin,
        )
        .unwrap();
        assert_eq!(out[0].reply, Reply::chosen(vec!["Mercury".into()]));
        assert_eq!(
            out[1].reply,
            Reply::chosen(vec!["Red".into(), "Blue".into()])
        );
        assert_eq!(out[2].reply, Reply::text("Sam"));
        // Unanswered and skipped questions are skips.
        let out = answers_of(
            &qs,
            &answer_args(&["1=Venus"], &[], &["2"], false),
            &mut no_stdin,
        )
        .unwrap();
        assert_eq!(out[1].reply, Reply::skipped());
        assert_eq!(out[2].reply, Reply::skipped());
        // Several questions need the question named; a wrong option does not repeat the agent's text.
        let err = answers_of(
            &qs,
            &answer_args(&["Venus"], &[], &[], false),
            &mut no_stdin,
        )
        .unwrap_err();
        assert!(err.to_string().contains("name the question"), "{err}");
        let err = answers_of(
            &qs,
            &answer_args(&["1=Pluto"], &[], &[], false),
            &mut no_stdin,
        )
        .unwrap_err();
        assert!(!err.to_string().contains("Mercury"), "{err}");
        // A lone question needs no name; `=` in the text is kept.
        let one = &qs[2..];
        let out = answers_of(one, &answer_args(&[], &["a=b"], &[], false), &mut no_stdin).unwrap();
        assert_eq!(out[0].reply, Reply::text("a=b"));
        let all = answers_of(&qs, &answer_args(&[], &[], &[], true), &mut no_stdin).unwrap();
        assert!(all.iter().all(|a| matches!(
            a.reply,
            Reply::Unanswered {
                reason: Unanswered::Dismissed
            }
        )));
    }
}
