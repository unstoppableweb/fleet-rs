//! Canopy cloud account commands.

use std::io::{self, BufRead as _, IsTerminal as _, Write as _};
use std::process::ExitCode;
#[cfg(not(windows))]
use std::process::Stdio;

use anyhow::{Context as _, Result};
use fleet_client::Client;
use fleet_core::Timestamp;
use fleet_core::canopy::{
    CanopyAccount, CanopyAccountState, CanopyKeyCleanup, CanopyRole, CanopySignInResult,
    CanopySignOutReason, CanopySignedIn, PRODUCTION_ORIGIN,
};
#[cfg(not(windows))]
use tokio::process::Command as ProcessCommand;

use crate::cli::{CanopyCommand, CanopyIngestCommand, CanopyTelemetryCommand};
use crate::ctx::Ctx;
use crate::out::{json, line, raw};

pub(crate) async fn run(ctx: &Ctx, command: CanopyCommand) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        CanopyCommand::Status { refresh } => status(ctx, &client, refresh).await?,
        CanopyCommand::Open { path } => return open_web(ctx, &client, path).await,
        CanopyCommand::Login {
            no_browser,
            replace,
        } => return login(ctx, &client, no_browser, replace).await,
        CanopyCommand::Logout { force } => logout(ctx, &client, force).await?,
        CanopyCommand::Telemetry { command } => {
            telemetry(
                ctx,
                &client,
                command.unwrap_or(CanopyTelemetryCommand::Show),
            )
            .await?;
        }
        CanopyCommand::Ingest { command } => {
            ingest(ctx, &client, command.unwrap_or(CanopyIngestCommand::Show)).await?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn open_web(ctx: &Ctx, client: &Client, path: String) -> Result<ExitCode> {
    let link = match client.open_canopy_web(path).await {
        Ok(link) => link,
        Err(error) => {
            report_login_error(ctx, &format!("{error:#}"))?;
            return Ok(ExitCode::FAILURE);
        }
    };

    // Keep every child stream closed and never include the URL or process
    // error in CLI output.
    let opened = if super::sign_in::validate_browser_url(&link.url) {
        #[cfg(windows)]
        {
            let url = link.url.clone();
            tokio::task::spawn_blocking(move || super::sign_in::shell_execute_open(&url))
                .await
                .unwrap_or(false)
        }
        #[cfg(not(windows))]
        {
            if let Some(opener) = browser_opener() {
                matches!(
                    ProcessCommand::new(opener)
                        .arg(&link.url)
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .status()
                        .await,
                    Ok(status) if status.success()
                )
            } else {
                false
            }
        }
    } else {
        false
    };

    if opened {
        if ctx.json {
            json(&serde_json::json!({ "opened": true }))?;
        } else {
            line("opened Canopy web in the browser")?;
        }
        Ok(ExitCode::SUCCESS)
    } else {
        report_login_error(ctx, "could not open Canopy web in a browser")?;
        Ok(ExitCode::FAILURE)
    }
}

#[cfg(not(windows))]
fn browser_opener() -> Option<&'static str> {
    if cfg!(target_os = "macos") {
        Some("open")
    } else if cfg!(target_os = "linux") {
        Some("xdg-open")
    } else {
        None
    }
}

async fn status(ctx: &Ctx, client: &Client, refresh: bool) -> Result<()> {
    let account = if refresh {
        client
            .refresh_canopy_account()
            .await
            .context("refresh Canopy account")?
    } else {
        client
            .get_canopy_account()
            .await
            .context("read Canopy account")?
    };
    if ctx.json {
        json(&account)?;
    } else {
        print_status(&account)?;
    }
    Ok(())
}

async fn telemetry(ctx: &Ctx, client: &Client, command: CanopyTelemetryCommand) -> Result<()> {
    let account = match command {
        CanopyTelemetryCommand::Show => client
            .get_canopy_account()
            .await
            .context("read Canopy telemetry preference")?,
        CanopyTelemetryCommand::On => client
            .set_canopy_telemetry(true)
            .await
            .context("turn on the Canopy turn signal")?,
        CanopyTelemetryCommand::Off => client
            .set_canopy_telemetry(false)
            .await
            .context("turn off the Canopy turn signal")?,
    };
    if ctx.json {
        json(&account)?;
    } else {
        print_telemetry(&account)?;
    }
    Ok(())
}

fn print_telemetry(account: &CanopyAccount) -> Result<()> {
    const D5_COPY: &str = "a one-way hash of each turn you start; no prompt, code, path, project, model or token count";

    line(&format!("Canopy ({})", account.origin))?;
    match &account.state {
        CanopyAccountState::SignedIn(signed_in) => {
            let preference = signed_in.telemetry.turn_signal;
            let enabled = preference.unwrap_or(true);
            let preference_text = match preference {
                None => "on (Canopy default)",
                Some(true) => "on",
                Some(false) => "off",
            };
            line(&format!("turn signal preference: {preference_text}"))?;
            line(D5_COPY)?;
            if signed_in.expired {
                line("sending is stopped until you sign in to Canopy again")?;
            } else if signed_in.telemetry.turn_signal_prohibited() {
                line("sending is blocked by an organization policy or an unreadable policy")?;
            } else if enabled {
                line("sending is on for person-started turns")?;
            } else {
                line("sending is off by your saved preference")?;
            }
        }
        CanopyAccountState::SignedOut { .. } => {
            line("turn signal is not sent while signed out")?;
            line(D5_COPY)?;
        }
        CanopyAccountState::SigningIn { .. } => {
            line("turn signal is not sent until Canopy sign-in completes")?;
            line(D5_COPY)?;
        }
        CanopyAccountState::Unknown => {
            line("Canopy account state is unknown; the turn signal is not sent")?;
            line(D5_COPY)?;
        }
    }
    Ok(())
}

async fn ingest(ctx: &Ctx, client: &Client, command: CanopyIngestCommand) -> Result<()> {
    let account = match command {
        CanopyIngestCommand::Show => client
            .get_canopy_account()
            .await
            .context("read Canopy telemetry ingest preference")?,
        CanopyIngestCommand::On => client
            .set_canopy_ingest(true)
            .await
            .context("turn on Canopy telemetry ingest")?,
        CanopyIngestCommand::Off => client
            .set_canopy_ingest(false)
            .await
            .context("turn off Canopy telemetry ingest")?,
    };
    if ctx.json {
        json(&account)?;
    } else {
        print_ingest(&account)?;
    }
    Ok(())
}

fn print_ingest(account: &CanopyAccount) -> Result<()> {
    const DATA: &str = "per-turn metadata of turns you start in Claude or Codex: harness, model, outcome, start and end times, token counts, cost and delegation count, sent privately to your Canopy account under the project's name; no prompt, reply, code, path, summary, plan, pull request or branch name";

    line(&format!("Canopy ({})", account.origin))?;
    match &account.state {
        CanopyAccountState::SignedIn(signed_in) => {
            let enabled = signed_in.telemetry.ingest == Some(true);
            let preference = match signed_in.telemetry.ingest {
                None => "off (default)",
                Some(true) => "on",
                Some(false) => "off",
            };
            line(&format!("telemetry ingest preference: {preference}"))?;
            line(DATA)?;
            if signed_in.expired {
                line("sending is stopped until you sign in to Canopy again")?;
            } else if signed_in.telemetry.ingest_prohibited() {
                line(
                    "off and locked: an organization of this account prohibits sharing metadata, or its policy could not be read",
                )?;
            } else if enabled {
                line("sending is on for person-started Claude and Codex turns")?;
            } else {
                line("sending is off")?;
            }
            if signed_in.telemetry.ingest_required() && !enabled {
                line(
                    "an organization of this account requires metadata sharing; fleet does not turn it on for you",
                )?;
            }
        }
        CanopyAccountState::SignedOut { .. } => {
            line("Canopy telemetry ingest is not sent while signed out")?;
            line(DATA)?;
        }
        CanopyAccountState::SigningIn { .. } => {
            line("Canopy telemetry ingest is not sent while signing in")?;
            line(DATA)?;
        }
        CanopyAccountState::Unknown => {
            line("Canopy account state is unknown; telemetry ingest is not sent")?;
            line(DATA)?;
        }
    }
    Ok(())
}

async fn login(ctx: &Ctx, client: &Client, no_browser: bool, replace: bool) -> Result<ExitCode> {
    let account = match client.get_canopy_account().await {
        Ok(account) => account,
        Err(error) => {
            report_login_error(ctx, &format!("{error:#}"))?;
            return Ok(ExitCode::FAILURE);
        }
    };
    // Signing in again binds this host to whichever account approves it, so
    // replacing an account needs the person's say-so. An attempt in flight,
    // or a keychain that hides the stored sign-in, may hide the account it
    // would replace, so both count as signed in.
    // shortcut: a CLI-side check that a direct caller of fleetd's socket
    // skips; upgrade to a scoped socket credential (owner decision).
    let current = match &account.state {
        CanopyAccountState::SignedIn(current) => Some(format!(
            "fleet is signed in to Canopy as {}",
            account_label(current)
        )),
        CanopyAccountState::SigningIn { attempt, .. } => Some(format!(
            "a Canopy sign-in is already in progress (attempt {attempt}) and may replace a signed-in account"
        )),
        CanopyAccountState::SignedOut {
            reason: Some(CanopySignOutReason::StorageUnavailable),
        } => Some(
            "the OS keychain is unavailable, so fleet cannot tell whether a stored Canopy sign-in would be replaced"
                .to_owned(),
        ),
        _ => None,
    };
    if let Some(current) = current
        && !replace
        && !confirm_replace(ctx, &current)?
    {
        report_login_error(
            ctx,
            &format!("{current}; run `fleet canopy login --replace` to replace that account"),
        )?;
        return Ok(ExitCode::FAILURE);
    }
    let production = account.origin == PRODUCTION_ORIGIN;
    let started = match client.start_canopy_sign_in().await {
        Ok(started) => started,
        Err(error) => {
            report_login_error(ctx, &format!("{error:#}"))?;
            return Ok(ExitCode::FAILURE);
        }
    };
    if !started
        .authorize_url
        .starts_with(&format!("{}/desktop-auth?", account.origin))
    {
        let _ = client.cancel_canopy_sign_in(started.attempt).await;
        report_login_error(
            ctx,
            &format!(
                "fleetd answered a sign-in page outside the configured Canopy origin {}; not opening it",
                account.origin
            ),
        )?;
        return Ok(ExitCode::FAILURE);
    }

    if ctx.json {
        json(&started)?;
        io::stdout().flush()?;
    } else {
        let brand = if production {
            "Unstoppable Code".to_owned()
        } else {
            crate::out::note(&format!(
                "warning: {} is not Canopy's production origin ({PRODUCTION_ORIGIN}); continue only if you configured it",
                account.origin
            ));
            "Canopy".to_owned()
        };
        raw(&format!(
            "Your browser will ask you to connect {brand} Desktop; the app it names is Fleet.\nOnly approve a request you started from this terminal just now.\n{}\n\nAfter approval, paste the callback URL here and press Enter if the browser cannot reach fleet.\nCtrl-C to cancel.\n",
            started.authorize_url
        ))?;
    }

    if !no_browser {
        super::sign_in::open_authorization_url(&started.authorize_url).await;
    }

    let result = super::sign_in::wait_or_finish_sign_in(
        client.wait_canopy_sign_in(started.attempt),
        |callback_url| client.finish_canopy_sign_in(started.attempt, callback_url),
        || async {
            // fleetd may have committed before the cancel arrived: report what it settled on.
            let _ = client.cancel_canopy_sign_in(started.attempt).await;
            client
                .wait_canopy_sign_in(started.attempt)
                .await
                .unwrap_or(CanopySignInResult::Cancelled)
        },
        "wait for Canopy sign-in",
        "finish Canopy sign-in from the pasted callback URL",
    )
    .await?;

    let cleanup = cleanup_instructions(&result);
    if ctx.json {
        let mut value = serde_json::to_value(&result)?;
        if let Some(instructions) = cleanup {
            value["cleanup"]["instructions"] = instructions.into();
        }
        json(&value)?;
    } else {
        print_sign_in_result(&result)?;
        if let Some(instructions) = cleanup {
            line(&instructions)?;
        }
    }
    Ok(if matches!(result, CanopySignInResult::SignedIn { .. }) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

// Asks on a terminal only; anything else (an agent, a pipe, --json) must pass --replace.
fn confirm_replace(ctx: &Ctx, current: &str) -> Result<bool> {
    if ctx.json || !io::stdin().is_terminal() || !io::stderr().is_terminal() {
        return Ok(false);
    }
    eprint!("{current}. Replace that account? [y/N] ");
    io::stderr().flush()?;
    let mut answer = String::new();
    io::stdin().lock().read_line(&mut answer)?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes" | "Yes"))
}

fn account_label(signed_in: &CanopySignedIn) -> String {
    format!(
        "{} <{}> (key {})",
        signed_in.account.name, signed_in.account.email, signed_in.key_id
    )
}

fn organization_names(signed_in: &CanopySignedIn) -> String {
    let names = signed_in
        .organizations
        .iter()
        .map(|organization| organization.name.as_str())
        .collect::<Vec<_>>();
    if names.is_empty() {
        "(none)".to_owned()
    } else {
        names.join(", ")
    }
}

// What the person does by hand when a discarded key may still be live.
fn cleanup_instructions(result: &CanopySignInResult) -> Option<String> {
    let (cleanup, replaced): (&CanopyKeyCleanup, bool) = match result {
        CanopySignInResult::SignedIn {
            cleanup: Some(cleanup),
            ..
        } => (cleanup, true),
        CanopySignInResult::ExchangeFailed {
            cleanup: Some(cleanup),
            ..
        }
        | CanopySignInResult::StorageUnavailable {
            cleanup: Some(cleanup),
        }
        | CanopySignInResult::StorageFailed {
            cleanup: Some(cleanup),
        } => (cleanup, false),
        _ => return None,
    };
    if cleanup.revoked {
        return None;
    }
    let what = if replaced {
        "the key this sign-in replaced"
    } else {
        "the key fleet could not keep"
    };
    let ids = if cleanup.unrevoked_key_ids.is_empty() {
        String::new()
    } else {
        format!(" with id {}", cleanup.unrevoked_key_ids.join(", "))
    };
    Some(format!(
        "Canopy did not revoke {what} ({}). Revoke \"{}\"{ids} in Canopy web's API keys.",
        cleanup.error.as_deref().unwrap_or("unknown error"),
        cleanup.key_name
    ))
}

fn report_login_error(ctx: &Ctx, error: &str) -> Result<()> {
    if ctx.json {
        json(&serde_json::json!({ "error": error }))?;
    } else {
        crate::out::note(error);
    }
    Ok(())
}

async fn logout(ctx: &Ctx, client: &Client, force: bool) -> Result<()> {
    // The key's name as the web lists it, read before it is gone.
    let key_name = if ctx.json {
        None
    } else {
        match client
            .get_canopy_account()
            .await
            .context("read Canopy account")?
            .state
        {
            CanopyAccountState::SignedIn(signed_in) => signed_in.key_name,
            _ => None,
        }
    };
    let result = client
        .canopy_sign_out(force)
        .await
        .context("sign out of Canopy")?;
    if ctx.json {
        json(&result)?;
    } else if result.revoked {
        line("signed out of Canopy; the key was revoked")?;
    } else if let Some(error) = result.error.as_deref() {
        let key_name = key_name.as_deref().unwrap_or("Fleet (<this computer>)");
        line(&format!(
            "signed out of Canopy; Canopy did not revoke the key ({error}). Revoke \"{key_name}\" in Canopy web's API keys if needed."
        ))?;
    } else {
        line("not signed in to Canopy")?;
    }
    Ok(())
}

fn print_status(account: &CanopyAccount) -> Result<()> {
    line(&format!("Canopy ({})", account.origin))?;
    match &account.state {
        CanopyAccountState::SignedIn(signed_in) if signed_in.expired => {
            line("Canopy no longer accepts this sign-in; sign in again with `fleet canopy login`")?;
        }
        CanopyAccountState::SignedIn(signed_in) => {
            line(&format!(
                "signed in as {} <{}> ({})",
                signed_in.account.name,
                signed_in.account.email,
                role_name(signed_in.account.role)
            ))?;
            line(&format!(
                "key name: {}",
                signed_in.key_name.as_deref().unwrap_or("unknown")
            ))?;
            line(&format!("key id: {}", signed_in.key_id))?;
            line(&format!(
                "signed_in_at: {}",
                timestamp_text(signed_in.signed_in_at)
            ))?;
            line(&format!("organizations: {}", organization_names(signed_in)))?;
        }
        CanopyAccountState::SigningIn {
            attempt,
            expires_at,
        } => {
            line(&format!(
                "signing in (attempt {attempt}, expires at {})",
                timestamp_text(*expires_at)
            ))?;
        }
        CanopyAccountState::SignedOut { reason } => {
            if matches!(reason, Some(CanopySignOutReason::StorageUnavailable)) {
                line("signed out (the OS keychain is unavailable or locked)")?;
            } else {
                line("signed out")?;
            }
        }
        CanopyAccountState::Unknown => {
            line("state unknown to this fleet; upgrade fleet")?;
        }
    }
    Ok(())
}

fn print_sign_in_result(result: &CanopySignInResult) -> Result<()> {
    match result {
        CanopySignInResult::SignedIn { account, .. } => match &account.state {
            CanopyAccountState::SignedIn(signed_in) => {
                line(&format!(
                    "signed in to {} as {}",
                    account.origin,
                    account_label(signed_in)
                ))?;
                line(&format!("organizations: {}", organization_names(signed_in)))?;
                line("If this is not your account, run `fleet canopy logout` now.")?;
            }
            _ => line(&format!("signed in to {}", account.origin))?,
        },
        CanopySignInResult::StorageUnavailable { .. } => line(
            "the OS keychain is unavailable or locked, so fleet cannot store the Canopy key. See \"Secure storage and the OS keychain\" in fleet's README.",
        )?,
        CanopySignInResult::StorageFailed { .. } => {
            line("fleet could not store the Canopy key; sign-in did not complete")?;
        }
        CanopySignInResult::ExchangeFailed {
            status: Some(status),
            ..
        } => {
            line(&format!("the Canopy code exchange failed (HTTP {status})"))?;
        }
        CanopySignInResult::ExchangeFailed { status: None, .. } => {
            line("the Canopy code exchange failed")?;
        }
        CanopySignInResult::Expired => {
            line("Canopy sign-in expired; start again with `fleet canopy login`")?;
        }
        CanopySignInResult::Cancelled => line("Canopy sign-in was cancelled")?,
        CanopySignInResult::Replaced => {
            line("Canopy sign-in was replaced by a newer attempt; start again")?;
        }
        CanopySignInResult::Denied => line("Canopy sign-in was denied")?,
        CanopySignInResult::StateMismatch => {
            line("Canopy sign-in callback was rejected because its state did not match")?;
        }
        CanopySignInResult::Unknown => {
            line(
                "Canopy sign-in ended with a result this fleet does not recognize; upgrade fleet",
            )?;
        }
    }
    Ok(())
}

fn role_name(role: CanopyRole) -> &'static str {
    match role {
        CanopyRole::Viewer => "viewer",
        CanopyRole::Developer => "developer",
        CanopyRole::Admin => "admin",
        CanopyRole::Unknown => "unknown",
    }
}

fn timestamp_text(timestamp: Timestamp) -> String {
    format!(
        "{} UTC (Unix milliseconds {})",
        crate::out::clock(timestamp),
        timestamp.as_millis()
    )
}
