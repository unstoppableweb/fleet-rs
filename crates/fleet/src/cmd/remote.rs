//! Remote Control commands.

use std::collections::HashSet;
use std::io::{self, BufRead as _, IsTerminal as _, Write as _};
use std::process::ExitCode;

#[cfg(unix)]
use anyhow::Context as _;
use anyhow::{Result, bail};
use fleet_client::{Client, ClientError};
use fleet_core::Change;
use fleet_core::remote::MessagingMode::{self, Ask};
use fleet_core::remote::{
    MessagingChange, MessagingChannel, PermissionChannel, RemoteControl, RemoteDevice, RemoteKind,
    RemoteState,
};
use fleet_protocol::{ErrorCode, SubscriptionFilter, Topics};

use crate::cli::{MESSAGING_NOTE, MessagingCommand, MessagingSwitch, RemoteCommand};
use crate::ctx::Ctx;
use crate::out::{Table, json, line, note};
use crate::render::terminal_safe;

pub(super) const LOWER: &str =
    "Work that already runs goes on. Stop it by hand if you do not want that.";
const RAISE: &str = "After you raise this level, Fleet continues interrupted work by itself on this computer only while the Slack level is Full Access. Else you send a message to go on. An old Slack link of an earlier account can stop automatic continues on this computer, and today there is no way to remove it.";

pub(crate) async fn run(ctx: &Ctx, command: RemoteCommand) -> Result<ExitCode> {
    match execute(ctx, command).await {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(error) => {
            if error.chain().any(|cause| {
                cause
                    .downcast_ref::<io::Error>()
                    .is_some_and(|error| error.kind() == io::ErrorKind::BrokenPipe)
            }) {
                return Err(error);
            }
            // Keep the daemon's refusal text unchanged.
            let daemon = match error
                .chain()
                .find_map(|cause| cause.downcast_ref::<ClientError>())
            {
                Some(ClientError::StartDisabled(_)) => return Err(error),
                Some(ClientError::Daemon(error)) => Some(error),
                _ => None,
            };
            let message =
                daemon.map_or_else(|| format!("{error:#}"), |error| error.message.clone());
            if ctx.json {
                // The daemon's typed code (`not_found`, `unauthorized`, ...)
                // rides next to its text, when the daemon refused.
                let mut body = serde_json::json!({"error": message});
                if let Some(error) = daemon {
                    body["code"] = serde_json::to_value(error.code)?;
                }
                json(&body)?;
            } else {
                note(&message);
            }
            Ok(ExitCode::FAILURE)
        }
    }
}

pub(super) async fn slack_above(client: &Client, mode: MessagingMode) -> bool {
    let settings = client.get_remote_messaging().await.unwrap_or_default();
    let saved = settings.channels["slack"].mode();
    !saved.session_mode().within(mode.session_mode())
}

async fn execute(ctx: &Ctx, command: RemoteCommand) -> Result<()> {
    let client = ctx.client().await?;
    let warn = matches!(command, RemoteCommand::Disable) && slack_above(&client, Ask).await;
    let remote = match command {
        RemoteCommand::Status => client.get_remote_control().await?,
        RemoteCommand::Messaging { command } => {
            return messaging(ctx, &client, command.unwrap_or(MessagingCommand::Show)).await;
        }
        RemoteCommand::Enable { name } => client.set_remote_control(Some(true), name).await?,
        RemoteCommand::Disable => client.set_remote_control(Some(false), None).await?,
        RemoteCommand::Remove { device } => client.remove_remote_device(device).await?,
        RemoteCommand::Disconnect { session } => client.disconnect_remote_session(session).await?,
        RemoteCommand::Devices => {
            let remote = client.get_remote_control().await?;
            return if ctx.json {
                json(&remote.devices).map_err(Into::into)
            } else {
                print_devices(&remote.devices)
            };
        }
        RemoteCommand::Pair => return pair(ctx, &client).await,
    };
    if warn {
        note(LOWER);
    }
    if ctx.json {
        json(&remote)?;
    } else {
        print_status(&remote)?;
    }
    Ok(())
}

fn setting<T>(value: Option<T>, clear: bool) -> Change<T> {
    if clear {
        Change::Reset
    } else {
        value.map_or(Change::Keep, Change::Set)
    }
}

async fn messaging(ctx: &Ctx, client: &Client, command: MessagingCommand) -> Result<()> {
    use MessagingChange::{Channel, Master, PermissionMode};
    use MessagingChannel::{Discord, Slack, Telegram};

    let mut raise = false;
    let change = match command {
        MessagingCommand::Show => None,
        MessagingCommand::Master { enabled } => Some(MessagingChange::Master {
            enabled: enabled == MessagingSwitch::On,
        }),
        MessagingCommand::Channel {
            channel,
            permission_mode: Some(permission_mode),
            ..
        } => {
            if channel != Slack {
                bail!("Only Slack accepts --permission-mode.");
            }
            raise = permission_mode != Ask;
            Some(MessagingChange::PermissionMode {
                channel: PermissionChannel::Slack,
                permission_mode,
            })
        }
        MessagingCommand::Channel {
            channel,
            permission_mode: None,
            enabled,
            worktree,
            clear_worktree,
            model,
            clear_model,
        } => Some(MessagingChange::Channel {
            channel,
            enabled: enabled.map(|value| value == MessagingSwitch::On),
            worktree: setting(worktree, clear_worktree),
            model: setting(model, clear_model),
        }),
    };
    let lower = match &change {
        Some(PermissionMode {
            permission_mode, ..
        }) => slack_above(client, *permission_mode).await,
        Some(Master { enabled: false }) => slack_above(client, Ask).await,
        Some(Channel {
            channel: Slack,
            enabled,
            worktree,
            ..
        }) => {
            (*enabled == Some(false) || matches!(worktree, Change::Reset))
                && slack_above(client, Ask).await
        }
        _ => false,
    };
    if raise {
        if ctx.json {
            note(RAISE);
        } else {
            line(RAISE)?;
        }
    }
    let show = change.is_none();
    let settings = match change {
        Some(change) => client.set_remote_messaging(change).await?,
        None => client.get_remote_messaging().await?,
    };
    let advice = lower.then_some(LOWER);
    if ctx.json {
        if raise {
            let warning = "Everyone who can start a turn from your Slack channel gets this level. After a restart of Fleet, a message that was being sent can run a second time.";
            note(warning);
        }
        if let Some(text) = advice {
            note(text);
        }
        return json(&settings).map_err(Into::into);
    }
    if show {
        let saved = settings.channels["slack"].mode();
        let mut level = Ask;
        if saved != Ask && settings.active(Slack) {
            let remote = client.get_remote_control().await?;
            if remote.enabled && !matches!(remote.state, RemoteState::SignedOut | RemoteState::Off)
            {
                let current = client.get_remote_messaging().await?;
                if !current.active(Slack) || current.channels["slack"].mode() != saved {
                    bail!("The Slack settings changed. Run fleet remote messaging again.");
                }
                level = saved;
            }
        }
        line(&format!("Slack level in force: {}", level.as_str()))?;
    }
    let switch = |enabled| if enabled { "on" } else { "off" };
    line(&format!("master: {}", switch(settings.master)))?;
    let mut table = Table::new(&["CHANNEL", "ENABLED", "WORKTREE", "MODEL", "SAVED_MODE"]);
    for channel in [Slack, Telegram, Discord] {
        let name = channel.as_str();
        let Some(target) = settings.channels.get(name) else {
            continue;
        };
        table.row(vec![
            name.to_owned(),
            switch(target.enabled).to_owned(),
            target
                .worktree
                .map_or_else(|| "-".into(), |id| id.to_string()),
            printable(target.model.as_deref().unwrap_or("-")),
            match channel {
                Slack => target.mode().as_str().to_owned(),
                Telegram | Discord => "-".into(),
            },
        ]);
    }
    table.print("No messaging channels.")?;
    line(MESSAGING_NOTE)?;
    advice.map_or(Ok(()), line)?;
    Ok(())
}

fn print_status(remote: &RemoteControl) -> Result<()> {
    line(&format!("Remote Control: {}", remote.name))?;
    line(&format!("enabled: {}", remote.enabled))?;
    let state = serde_json::to_value(&remote.state)?;
    line(&format!(
        "state: {}",
        state["kind"].as_str().unwrap_or("unknown")
    ))?;
    if let RemoteState::Error { reason, detail } = &remote.state {
        let reason = serde_json::to_value(reason)?;
        line(&format!("reason: {}", reason.as_str().unwrap_or("unknown")))?;
        if let Some(detail) = detail {
            line(&format!("detail: {detail}"))?;
            if detail == "removal_not_saved" {
                line(
                    "A device removal is in effect but not saved yet; fleetd retries it every 30 s. \
                     If fleetd restarts before it is saved, the device's pairing comes back.",
                )?;
            }
        }
    }
    line(&format!("paired devices: {}", remote.devices.len()))?;
    print_devices(&remote.devices)?;

    line(&format!("live sessions: {}", remote.sessions.len()))?;
    let mut sessions = Table::new(&["SESSION", "DEVICE", "NAME", "KIND", "STARTED (UNIX MS)"]);
    for session in &remote.sessions {
        sessions.row(vec![
            session.session.clone(),
            printable(&session.device),
            printable(&session.name),
            session.kind.to_string(),
            session.started_at.as_millis().to_string(),
        ]);
    }
    sessions.print("No live sessions.")?;

    if let Some(expires_at) = remote.pairing.link_expires_at {
        line(&format!("link open until {}", expires_at.as_millis()))?;
    }
    line(&format!(
        "pending code requests: {}",
        remote.pairing.pending.len()
    ))?;
    // The code shows only in `fleet remote pair`'s prompt, where the person
    // compares it with the controller's screen.
    let mut pending = Table::new(&["REQUEST", "NAME", "KIND", "EXPIRES (UNIX MS)"]);
    for request in &remote.pairing.pending {
        pending.row(vec![
            request.request.clone(),
            printable(&request.controller_name),
            request.kind.to_string(),
            request.expires_at.as_millis().to_string(),
        ]);
    }
    pending.print("No pending code requests.")?;
    Ok(())
}

fn print_devices(devices: &[RemoteDevice]) -> Result<()> {
    let mut table = Table::new(&["DEVICE", "NAME", "KIND", "PLATFORM"]);
    for device in devices {
        table.row(vec![
            printable(&device.device),
            printable(&device.name),
            device.kind.to_string(),
            printable(&device.platform),
        ]);
    }
    table.print("No paired devices.")?;
    Ok(())
}

async fn pair(ctx: &Ctx, client: &Client) -> Result<()> {
    // An empty ID cannot name a request. Let the daemon check person-only
    // authority before waiting, even when no code request exists.
    match client.decide_remote_pairing(String::new(), false).await {
        Err(error) if error.is_not_found() => {}
        Err(error) => return Err(error.into()),
        Ok(_) => bail!("The daemon accepted an empty pairing request ID."),
    }
    if !ctx.json && !io::stdin().is_terminal() {
        bail!("stdin must be a terminal. Use --json to read answers from a pipe.");
    }
    // Install the handler before opening the window or printing its link.
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .context("listen for Ctrl-C")?;
    let link = client.open_remote_pairing().await?;
    let result = tokio::select! {
        result = async {
            if ctx.json {
                json(&link)?;
            } else {
                line(&link.link)?;
                line(&format!("expires at {} (Unix ms)", link.expires_at.as_millis()))?;
            }
            io::stdout().flush()?;
            pair_codes(ctx, client).await
        } => result,
        () = async {
            #[cfg(unix)]
            {
                interrupt.recv().await;
            }
            #[cfg(not(unix))]
            {
                let _ = tokio::signal::ctrl_c().await;
            }
        } => Ok(()),
    };
    // The select can drop the code loop. Close its window outside that future.
    let closed = client.close_remote_pairing().await;
    result.and(closed.map_err(Into::into))
}

async fn pair_codes(ctx: &Ctx, client: &Client) -> Result<()> {
    let mut events = client
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                topics: Topics::NONE,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await?;
    let mut input = read_answers()?;
    let mut shown = HashSet::new();
    loop {
        let remote = client.get_remote_control().await?;
        // Request IDs never repeat. Retain only live IDs to bound memory.
        shown.retain(|id| {
            remote
                .pairing
                .pending
                .iter()
                .any(|request| &request.request == id)
        });
        if let Some(request) = remote
            .pairing
            .pending
            .into_iter()
            .find(|request| !shown.contains(&request.request))
        {
            shown.insert(request.request.clone());
            {
                let mut err = io::stderr().lock();
                if request.kind == RemoteKind::Hosted {
                    write!(
                        err,
                        "Approve {} (agents) showing {}? Any agent you connect on Canopy web can then start and follow chats on this computer, up to full access. [y/N] ",
                        printable(&request.controller_name),
                        printable(&request.code)
                    )?;
                } else {
                    write!(
                        err,
                        "Approve {} ({}) showing {}? [y/N] ",
                        printable(&request.controller_name),
                        request.kind,
                        printable(&request.code)
                    )?;
                }
                err.flush()?;
            }
            let Some(answer) = input.recv().await.transpose()? else {
                return Ok(());
            };
            let approved = matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes");
            let result = match client
                .decide_remote_pairing(request.request.clone(), approved)
                .await
            {
                Ok(_) => "ok",
                Err(error) if error.is_not_found() => "expired",
                // The request ended (expired, removed, disabled or withdrawn)
                // before the pin was saved: nothing was paired.
                Err(error) if approved && error.code() == Some(ErrorCode::Conflict) => "cancelled",
                Err(error) => return Err(error.into()),
            };
            if ctx.json {
                json(&serde_json::json!({
                    "request": request.request,
                    "approved": approved,
                    "result": result,
                }))?;
                io::stdout().flush()?;
                if result == "expired" {
                    note("That request expired.");
                } else if result == "cancelled" {
                    note("That request ended before approval. The device is not paired.");
                }
            } else if result == "expired" {
                line("That request expired.")?;
            } else if result == "cancelled" {
                line("That request ended before approval. The device is not paired.")?;
            } else {
                line(if approved { "Approved." } else { "Declined." })?;
            }
            continue;
        }
        tokio::select! {
            answer = input.recv() => {
                if answer.transpose()?.is_none() {
                    return Ok(());
                }
            }
            // Any item (a `remote_control` catalog change, a snapshot request)
            // wakes the loop, which reads the pending requests again.
            item = events.next() => if item.is_none() {
                bail!("The Remote Control event stream ended.");
            }
        }
    }
}

fn read_answers() -> io::Result<tokio::sync::mpsc::Receiver<io::Result<String>>> {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    // A detached input thread lets Ctrl-C exit without waiting for stdin.
    std::thread::Builder::new()
        .name("fleet-remote-input".to_owned())
        .spawn(move || {
            for answer in io::stdin().lock().lines() {
                let failed = answer.is_err();
                if tx.blocking_send(answer).is_err() || failed {
                    break;
                }
            }
        })?;
    Ok(rx)
}

/// A controller-supplied string as one terminal line: controls (also line
/// breaks and escape sequences) and bidirectional overrides become `?`, so a
/// name cannot redraw or reorder the approval prompt.
fn printable(text: &str) -> String {
    terminal_safe(text)
        .chars()
        .map(|c| {
            if matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' | '\u{200e}' | '\u{200f}' | '\u{061c}') {
                '?'
            } else {
                c
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::printable;

    #[test]
    fn a_controller_name_cannot_redraw_or_reorder_the_prompt() {
        let name = "Laptop\x1b[2K\rApprove Trusted (browser)\n\u{202e}txet\u{2066}\u{9b}";
        let safe = printable(name);
        assert!(
            !safe.chars().any(|c| c.is_control()
                || matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')),
            "{safe:?}"
        );
        assert!(safe.starts_with("Laptop?[2K?Approve"), "{safe:?}");
        assert_eq!(
            printable("Pixel 9 \u{2014} Chrome"),
            "Pixel 9 \u{2014} Chrome"
        );
    }
}
