//! `fleet session schedule` and `fleet scheduled list|show|cancel|update`.

use std::collections::{HashMap, hash_map::Entry};
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_client::{Client, when};
use fleet_core::ScheduledSendId;
use fleet_core::attachment::AttachmentRequest;
use fleet_core::event::TurnInput;
use fleet_core::scheduled::{ScheduledBy, ScheduledSend, ScheduledState};
use fleet_protocol::PageRequest;
use fleet_protocol::handshake::feature;

use crate::cli::{ScheduleArgs, ScheduledCommand};
use crate::ctx::Ctx;
use crate::out::{Table, clip, json, line};
use crate::resolve;

const UNSUPPORTED: &str =
    "this older fleetd cannot schedule sends; it works after the person restarts Fleet";

fn require_feature(client: &Client) -> Result<()> {
    if !client.manifest().has_feature(feature::SCHEDULED_SENDS) {
        bail!(UNSUPPORTED);
    }
    Ok(())
}

/// `--at` or `--in` as a due time (clap makes sure there is at most one).
fn due(at: Option<&str>, in_: Option<&str>) -> Result<Option<fleet_core::Timestamp>> {
    let due = match (at, in_) {
        (Some(at), _) => when::at_local(at),
        (None, Some(after)) => when::after(after, fleet_core::Timestamp::now()),
        (None, None) => return Ok(None),
    };
    due.map(Some).map_err(anyhow::Error::msg)
}

pub(crate) async fn schedule(ctx: &Ctx, client: &Client, args: ScheduleArgs) -> Result<ExitCode> {
    require_feature(client)?;
    let session = resolve::parse_id(&args.session, "session")?;
    let Some(due_at) = due(args.at.as_deref(), args.in_.as_deref())? else {
        bail!("give --at or --in");
    };
    let every_s = args
        .every
        .as_deref()
        .map(|value| {
            when::after(value, fleet_core::Timestamp(0))
                .map(|time| time.as_millis().unsigned_abs() / 1000)
        })
        .transpose()
        .map_err(anyhow::Error::msg)?;
    let input = TurnInput::text(super::session::prompt_text(args.text)?).with_attachments(
        args.attach
            .into_iter()
            .map(|path| std::path::absolute(&path).map(AttachmentRequest::new))
            .collect::<std::io::Result<Vec<_>>>()
            .context("resolve --attach paths")?,
    );
    let options = fleet_protocol::request::SendOptions {
        if_state: args
            .if_state
            .map(|states| states.into_iter().map(Into::into).collect()),
        steer: args.steer,
    };
    let send = client
        .schedule_send(session, input, options, due_at, every_s)
        .await
        .context("schedule the send")?;
    print_one(ctx, &send, "scheduled")?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn run(ctx: &Ctx, command: Option<ScheduledCommand>) -> Result<ExitCode> {
    let client = ctx.client().await?;
    require_feature(&client)?;
    match command.unwrap_or(ScheduledCommand::List {
        session: None,
        all: false,
    }) {
        ScheduledCommand::List { session, all } => {
            let session = session
                .map(|s| resolve::parse_id(&s, "session"))
                .transpose()?;
            let states = if all {
                Vec::new()
            } else {
                vec![ScheduledState::Pending, ScheduledState::Sending]
            };
            list(ctx, &client, session, states).await?;
        }
        ScheduledCommand::Show { id } => {
            let send = client
                .get_scheduled_send(scheduled_id(&id)?)
                .await
                .context("read the scheduled send")?;
            if ctx.json {
                json(&send)?;
            } else {
                show(&send)?;
            }
        }
        ScheduledCommand::Cancel { id } => {
            let send = client
                .cancel_scheduled_send(scheduled_id(&id)?)
                .await
                .context("cancel the scheduled send")?;
            print_one(ctx, &send, "cancelled")?;
        }
        ScheduledCommand::Update { id, at, in_, text } => {
            let due_at = due(at.as_deref(), in_.as_deref())?;
            let text = text.map(super::session::prompt_text).transpose()?;
            let send = client
                .update_scheduled_send(scheduled_id(&id)?, due_at, text, None)
                .await
                .context("update the scheduled send")?;
            print_one(ctx, &send, "updated")?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn scheduled_id(text: &str) -> Result<ScheduledSendId> {
    resolve::parse_id(text, "scheduled send")
}

async fn list(
    ctx: &Ctx,
    client: &Client,
    session: Option<fleet_core::SessionId>,
    states: Vec<ScheduledState>,
) -> Result<()> {
    let mut sends = HashMap::<_, ScheduledSend>::new();
    let mut page = PageRequest::default();
    loop {
        let got = client
            .list_scheduled_sends(session, states.clone(), page.clone())
            .await
            .context("list scheduled sends")?;
        for send in got.items {
            match sends.entry(send.id) {
                Entry::Occupied(mut entry) if entry.get().revision < send.revision => {
                    entry.insert(send);
                }
                Entry::Vacant(entry) => {
                    entry.insert(send);
                }
                Entry::Occupied(_) => {}
            }
        }
        match got.next {
            Some(next) => page.after = Some(next),
            None => break,
        }
    }
    let mut sends: Vec<_> = sends.into_values().collect();
    sends.sort_unstable_by_key(|send| (send.due_at, send.id));
    if ctx.json {
        json(&sends)?;
        return Ok(());
    }
    let mut table = Table::new(&[
        "ID", "SESSION", "STATE", "DUE", "EVERY", "LAST", "BY", "TEXT",
    ]);
    for send in &sends {
        table.row(vec![
            send.id.to_string(),
            send.session.to_string(),
            send.state.as_str().to_owned(),
            when::local(send.due_at),
            send.every_s
                .map_or_else(|| "-".to_owned(), |seconds| format!("{seconds}s")),
            send.last_occurrence
                .as_ref()
                .map_or_else(|| "-".to_owned(), |last| last.state.as_str().to_owned()),
            by(&send.created_by).to_owned(),
            clip(&send.text().replace('\n', " "), 48),
        ]);
    }
    table.print("no scheduled sends")?;
    Ok(())
}

fn by(created_by: &ScheduledBy) -> &str {
    match created_by {
        ScheduledBy::Client { client } => client,
        ScheduledBy::UsageLimit { .. } => "usage limit",
        ScheduledBy::Unknown => "-",
    }
}

fn print_one(ctx: &Ctx, send: &ScheduledSend, what: &str) -> std::io::Result<()> {
    if ctx.json {
        return json(send);
    }
    line(&format!(
        "scheduled send {} {what}: {} to {} at {}",
        send.id,
        send.state.as_str(),
        send.session,
        when::local(send.due_at)
    ))
}

fn show(send: &ScheduledSend) -> std::io::Result<()> {
    line(&format!("id:       {}", send.id))?;
    line(&format!("session:  {}", send.session))?;
    line(&format!("state:    {}", send.state.as_str()))?;
    line(&format!("due:      {}", when::local(send.due_at)))?;
    if let Some(seconds) = send.every_s {
        line(&format!("every:    {seconds}s"))?;
    }
    if let Some(last) = &send.last_occurrence {
        line(&format!(
            "last:     {} (due {})",
            last.state.as_str(),
            when::local(last.due_at)
        ))?;
        if let Some(error) = &last.error {
            let message = crate::render::terminal_safe(&error.message);
            line(&format!("last error: {message} ({})", error.code))?;
        }
    }
    line(&format!("by:       {}", by(&send.created_by)))?;
    if let Some(states) = &send.options.if_state {
        let names: Vec<_> = states
            .iter()
            .map(|s| format!("{s:?}").to_lowercase())
            .collect();
        line(&format!("if-state: {}", names.join(",")))?;
    }
    if send.options.steer {
        line("steer:    yes")?;
    }
    for attachment in &send.input.attachments {
        line(&format!("attach:   {}", attachment.path.display()))?;
    }
    if let Some(turn) = send.turn {
        line(&format!("turn:     {turn}"))?;
    }
    if let Some(error) = &send.error {
        line(&format!("error:    {} ({})", error.message, error.code))?;
    }
    line(&format!("revision: {}", send.revision))?;
    line("")?;
    line(&send.text())
}
