//! Manage fleet-owned MCP server configurations and secret slots.

use std::io::{self, BufRead as _, Read as _, Write as _};
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_client::Client;
use fleet_core::endpoint::SecretRef;
use fleet_core::mcp_servers::{
    CallbackHost, McpAuth, McpAuthState, McpCallback, McpServerConfig, McpServerEntry,
    McpServerName, McpServerSource, McpServerStatus, McpServerTransport, McpServerUsage,
    McpSignInResult, SecretSlot, SignOutReason,
};
use fleet_core::{McpSignInId, Timestamp};
use fleet_protocol::McpSecretSlotId;
use serde::Serialize;

use crate::cli::{
    McpServerAddArgs, McpServerCommand, McpServerEditArgs, McpServerOptions, McpServerSecretArgs,
    McpServerSecretCommand,
};
use crate::ctx::Ctx;
use crate::out::{Table, json, line};

const MAX_MCP_SECRET_BYTES: usize = 16 * 1024;

#[derive(Debug, Serialize)]
struct PluginMcpServerListing {
    /// The owning plugin.
    plugin: String,
    /// The server's name inside the plugin (the daemon derives the harness
    /// key; it is not re-derived here).
    server: String,
    transport: String,
    /// `from plugin <name>`; plugin servers are owned by that plugin.
    source: String,
    editable: bool,
}

#[derive(Debug, Serialize)]
struct McpServerListOutput {
    managed: Vec<McpServerEntry>,
    plugins: Vec<PluginMcpServerListing>,
}

#[derive(Debug, Serialize)]
struct McpServerEditOutput<'a> {
    entry: &'a McpServerEntry,
    stored_values_cleared: bool,
}

#[derive(Debug, Serialize)]
struct McpServerRemoveOutput {
    removed: String,
    usage: McpServerUsage,
}

#[derive(Debug, Serialize)]
struct McpLoginStartedOutput<'a> {
    attempt: McpSignInId,
    authorize_url: &'a str,
    redirect_uri: &'a str,
    expires_at: Timestamp,
}

#[derive(Debug, Serialize)]
struct McpLoginStartErrorOutput {
    error: String,
}

#[derive(Debug, Serialize)]
struct McpServerStatusOutput<'a> {
    servers: &'a [McpServerEntry],
}

pub(crate) async fn run(ctx: &Ctx, command: McpServerCommand) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        McpServerCommand::Login { name, no_browser } => {
            return login(ctx, &client, &name, no_browser).await;
        }
        McpServerCommand::Logout { name } => {
            logout(ctx, &client, &name).await?;
        }
        McpServerCommand::Status { name } => {
            auth_status(ctx, &client, name.as_deref()).await?;
        }
        McpServerCommand::List => list(ctx, &client).await?,
        McpServerCommand::Show { name } => show(ctx, &client, &name).await?,
        McpServerCommand::Add(args) => add(ctx, &client, args).await?,
        McpServerCommand::Edit(args) => edit(ctx, &client, args).await?,
        McpServerCommand::Rm { name } => remove(ctx, &client, &name).await?,
        McpServerCommand::Secret { command } => secret(ctx, &client, command).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn list(ctx: &Ctx, client: &Client) -> Result<()> {
    let managed = client
        .list_mcp_servers()
        .await
        .context("list managed MCP servers")?;
    let plugins = client
        .list_plugins()
        .await
        .context("list plugin MCP servers")?;
    let mut plugin_servers: Vec<_> = plugins
        .into_iter()
        .flat_map(|plugin| {
            let plugin_name = plugin.name.to_string();
            plugin
                .inventory
                .mcp_servers
                .into_iter()
                .map(move |server| PluginMcpServerListing {
                    plugin: plugin_name.clone(),
                    server: server.name.to_string(),
                    transport: server.transport.to_string(),
                    source: format!("from plugin {plugin_name}"),
                    editable: false,
                })
        })
        .collect();
    plugin_servers.sort_by(|a, b| (&a.plugin, &a.server).cmp(&(&b.plugin, &b.server)));

    if ctx.json {
        json(&McpServerListOutput {
            managed,
            plugins: plugin_servers,
        })?;
    } else {
        let mut table = Table::new(&[
            "NAME",
            "TRANSPORT",
            "AUTH",
            "AUTH STATE",
            "READINESS / SOURCE",
            "REVISION",
        ]);
        for entry in &managed {
            table.row(vec![
                entry.config.name.to_string(),
                transport_name(&entry.config.transport).to_owned(),
                auth_name(&entry.config.auth).to_owned(),
                auth_state_summary(&entry.auth_state),
                status_name(&entry.status),
                entry.revision.to_string(),
            ]);
        }
        for server in &plugin_servers {
            table.row(vec![
                server.server.clone(),
                server.transport.clone(),
                "—".to_owned(),
                "—".to_owned(),
                server.source.clone(),
                "—".to_owned(),
            ]);
        }
        table.print("no MCP servers (add one with `fleet mcp-server add <name> ...`)")?;
    }
    Ok(())
}

async fn show(ctx: &Ctx, client: &Client, raw_name: &str) -> Result<()> {
    let name = parse_managed_name(raw_name)?;
    let entry = client
        .get_mcp_server(name.clone())
        .await
        .with_context(|| format!("read MCP server `{name}`"))?;
    if ctx.json {
        json(&entry)?;
    } else {
        show_human(&entry)?;
    }
    Ok(())
}

async fn login(ctx: &Ctx, client: &Client, raw_name: &str, no_browser: bool) -> Result<ExitCode> {
    let name = parse_managed_name(raw_name)?;
    let started = match client.start_mcp_sign_in(name.clone()).await {
        Ok(started) => started,
        Err(error) => {
            if ctx.json {
                json(&McpLoginStartErrorOutput {
                    error: format!("{error:#}"),
                })?;
            } else {
                crate::out::note(&format!("{error:#}"));
            }
            return Ok(ExitCode::FAILURE);
        }
    };

    if ctx.json {
        json(&McpLoginStartedOutput {
            attempt: started.attempt,
            authorize_url: &started.authorize_url,
            redirect_uri: &started.redirect_uri,
            expires_at: started.expires_at,
        })?;
        io::stdout().flush()?;
    } else {
        crate::out::raw(&format!(
            "Open this URL to sign in to MCP server `{name}`:\n{}\n\nAfter approval, paste the callback URL here and press Enter if the browser cannot reach fleet.\n",
            started.authorize_url
        ))?;
    }

    if !no_browser {
        super::sign_in::open_authorization_url(&started.authorize_url);
    }

    let result = super::sign_in::wait_or_finish_sign_in(
        client.wait_mcp_sign_in(started.attempt),
        |callback_url| client.finish_mcp_sign_in(started.attempt, callback_url),
        || async {
            let _ = client.cancel_mcp_sign_in(started.attempt).await;
            McpSignInResult::Cancelled
        },
        "wait for MCP OAuth sign-in",
        "finish MCP OAuth sign-in from the pasted callback URL",
    )
    .await?;
    if ctx.json {
        json(&result)?;
    } else {
        print_sign_in_result(&name, &result)?;
    }
    Ok(if matches!(result, McpSignInResult::SignedIn { .. }) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

async fn logout(ctx: &Ctx, client: &Client, raw_name: &str) -> Result<()> {
    let name = parse_managed_name(raw_name)?;
    let result = client
        .mcp_sign_out(name.clone())
        .await
        .with_context(|| format!("sign out of MCP server `{name}`"))?;
    if ctx.json {
        json(&result)?;
    } else if result.revoked {
        line(&format!(
            "signed out of MCP server `{name}`; the provider revoked the token"
        ))?;
    } else {
        line(&format!(
            "signed out of MCP server `{name}`; the provider did not revoke the token. Revoke it in the provider's settings if needed."
        ))?;
    }
    Ok(())
}

async fn auth_status(ctx: &Ctx, client: &Client, raw_name: Option<&str>) -> Result<()> {
    let entries = if let Some(raw_name) = raw_name {
        let name = parse_managed_name(raw_name)?;
        vec![
            client
                .get_mcp_server(name.clone())
                .await
                .with_context(|| format!("read auth status for MCP server `{name}`"))?,
        ]
    } else {
        client
            .list_mcp_servers()
            .await
            .context("list MCP server auth status")?
    };

    if ctx.json {
        json(&McpServerStatusOutput { servers: &entries })?;
    } else {
        let mut table = Table::new(&["NAME", "AUTH STATE", "READINESS"]);
        for entry in &entries {
            table.row(vec![
                entry.config.name.to_string(),
                auth_state_summary(&entry.auth_state),
                status_name(&entry.status),
            ]);
        }
        table.print("no managed MCP servers")?;
    }
    Ok(())
}

fn print_sign_in_result(name: &McpServerName, result: &McpSignInResult) -> Result<()> {
    match result {
        McpSignInResult::SignedIn { entry } => {
            line(&format!("signed in to MCP server `{name}`"))?;
            if let McpAuthState::SignedIn { expires_at, .. } = &entry.auth_state {
                match expires_at {
                    Some(expires_at) => line(&format!(
                        "access token expires at {}",
                        timestamp_text(*expires_at)
                    ))?,
                    None => line("provider did not report an access-token expiry")?,
                }
            }
        }
        McpSignInResult::Denied => line("MCP sign-in was denied by the provider")?,
        McpSignInResult::StateMismatch => {
            line("MCP sign-in callback was rejected because its state or issuer did not match")?;
        }
        McpSignInResult::Expired => {
            line("MCP sign-in expired; start again with `fleet mcp-server login`")?;
        }
        McpSignInResult::Cancelled => line("MCP sign-in was cancelled")?,
        McpSignInResult::Replaced => {
            line("MCP sign-in was replaced by a newer attempt; start again")?;
        }
        McpSignInResult::ServerChanged => {
            line("MCP server configuration changed during sign-in; start again")?;
        }
        McpSignInResult::DiscoveryFailed { reason } => line(&format!(
            "OAuth discovery failed ({reason}); check the server configuration"
        ))?,
        McpSignInResult::RegistrationFailed { reason } => {
            line(&format!("OAuth client registration failed ({reason})"))?;
        }
        McpSignInResult::ExchangeFailed { status } => match status {
            Some(status) => line(&format!("OAuth token exchange failed (HTTP {status})"))?,
            None => line("OAuth token exchange failed")?,
        },
        McpSignInResult::Storage => {
            line("fleet could not securely store the OAuth tokens; sign-in did not complete")?;
        }
    }
    Ok(())
}

fn timestamp_text(timestamp: Timestamp) -> String {
    format!(
        "{} UTC (Unix milliseconds {})",
        crate::out::clock(timestamp),
        timestamp.as_millis()
    )
}

fn auth_state_summary(state: &McpAuthState) -> String {
    match state {
        McpAuthState::Unknown => "unknown; sign-in required".to_owned(),
        McpAuthState::None => "not applicable".to_owned(),
        McpAuthState::SignedOut { reason } => match reason {
            Some(reason) => format!("signed out ({})", sign_out_reason(*reason)),
            None => "signed out".to_owned(),
        },
        McpAuthState::SigningIn => "signing in".to_owned(),
        McpAuthState::SignedIn { expires_at, .. } => expires_at.map_or_else(
            || "signed in (expiry unknown)".to_owned(),
            |expires_at| format!("signed in until {}", timestamp_text(expires_at)),
        ),
        McpAuthState::RefreshFailing { retry_at, .. } => {
            format!("refresh failing; retry at {}", timestamp_text(*retry_at))
        }
    }
}

fn auth_state_description(state: &McpAuthState) -> String {
    match state {
        McpAuthState::Unknown => "unknown; sign-in required".to_owned(),
        McpAuthState::None => "not an OAuth server".to_owned(),
        McpAuthState::SignedOut { reason } => match reason {
            Some(reason) => format!("signed out ({})", sign_out_reason(*reason)),
            None => "signed out; sign-in required".to_owned(),
        },
        McpAuthState::SigningIn => "sign-in pending".to_owned(),
        McpAuthState::SignedIn { expires_at, scopes } => {
            let expiry = expires_at.map_or_else(
                || "expiry unknown".to_owned(),
                |at| format!("expires at {}", timestamp_text(at)),
            );
            let scopes = if scopes.is_empty() {
                "(none)".to_owned()
            } else {
                let mut escaped = String::new();
                for ch in scopes.join(" ").chars() {
                    if ch.is_control() {
                        escaped.extend(ch.escape_default());
                    } else {
                        escaped.push(ch);
                    }
                }
                escaped
            };
            format!("signed in; {expiry}; scopes: {scopes}")
        }
        McpAuthState::RefreshFailing { since, retry_at } => format!(
            "refresh failing since {}; retry at {}",
            timestamp_text(*since),
            timestamp_text(*retry_at)
        ),
    }
}

fn sign_out_reason(reason: SignOutReason) -> &'static str {
    match reason {
        SignOutReason::Unknown => "unknown reason",
        SignOutReason::Expired => "token expired",
        SignOutReason::RefreshRefused => "provider refused refresh",
        SignOutReason::Revoked => "revoked",
        SignOutReason::ServerChanged => "server configuration changed",
        SignOutReason::StorageUnavailable => {
            "the OS keychain is unavailable or locked, so fleet cannot store the sign-in securely"
        }
    }
}

async fn add(ctx: &Ctx, client: &Client, mut args: McpServerAddArgs) -> Result<()> {
    let name = parse_new_name(&args.name)?;
    // Read before adding, so a bad stdin leaves nothing half-made.
    let bearer = if args.bearer_stdin {
        args.options.bearer = true;
        Some(read_secret_line().with_context(|| format!("read bearer for MCP server `{name}`"))?)
    } else {
        None
    };
    let config = config_from_add(&name, args.options)?;
    let mut entry = client
        .put_mcp_server(config, None)
        .await
        .with_context(|| format!("add MCP server `{name}`"))?;
    if let Some(value) = bearer {
        entry = client
            .set_mcp_server_secret(name.clone(), McpSecretSlotId::Bearer, value, entry.revision)
            .await
            .with_context(|| format!("store bearer for MCP server `{name}`"))?;
    }
    if ctx.json {
        json(&entry)?;
    } else {
        line(&format!(
            "added MCP server `{name}` ({}; revision {})",
            status_name(&entry.status),
            entry.revision
        ))?;
    }
    Ok(())
}

async fn edit(ctx: &Ctx, client: &Client, args: McpServerEditArgs) -> Result<()> {
    let name = parse_managed_name(&args.name)?;
    let old = client
        .get_mcp_server(name.clone())
        .await
        .with_context(|| format!("read MCP server `{name}` before editing"))?;
    let config = patch_config(&old, args)?;
    let entry = client
        .put_mcp_server(config, Some(old.revision))
        .await
        .with_context(|| format!("edit MCP server `{name}` at revision {}", old.revision))?;
    // A slot Stored before that is gone or no longer Stored now: the daemon's
    // answer, not a copy of its rule (covers transport switches and removals).
    let now = entry.config.slots();
    let stored_values_cleared = old.config.slots().into_iter().any(|(id, slot)| {
        matches!(slot, SecretSlot::Stored)
            && !now
                .iter()
                .any(|(i, s)| *i == id && matches!(s, SecretSlot::Stored))
    });

    if ctx.json {
        json(&McpServerEditOutput {
            entry: &entry,
            stored_values_cleared,
        })?;
    } else {
        line(&format!(
            "updated MCP server `{name}` ({}; revision {})",
            status_name(&entry.status),
            entry.revision
        ))?;
        if stored_values_cleared {
            line(
                "fleet-stored secret values were cleared (target changed or slot removed). Set them again with `fleet mcp-server secret set`",
            )?;
        }
    }
    Ok(())
}

async fn remove(ctx: &Ctx, client: &Client, raw_name: &str) -> Result<()> {
    let name = parse_managed_name(raw_name)?;
    let usage = client
        .list_mcp_server_usage(name.clone())
        .await
        .with_context(|| format!("read usage of MCP server `{name}`"))?;
    if !ctx.json {
        print_usage(&name, &usage)?;
    }
    client
        .remove_mcp_server(name.clone())
        .await
        .with_context(|| format!("remove MCP server `{name}`"))?;
    if ctx.json {
        json(&McpServerRemoveOutput {
            removed: name.to_string(),
            usage,
        })?;
    } else {
        super::project::removed(ctx, "MCP server", name.as_str())?;
    }
    Ok(())
}

fn print_usage(name: &McpServerName, usage: &McpServerUsage) -> Result<()> {
    line(&format!("usage of MCP server `{name}`:"))?;
    if usage.project_defaults.is_empty() {
        line("  project defaults: (none)")?;
    } else {
        let projects: Vec<String> = usage
            .project_defaults
            .iter()
            .map(ToString::to_string)
            .collect();
        line(&format!("  project defaults: {}", projects.join(", ")))?;
    }
    line(&format!(
        "  sessions: {} total, {} live",
        usage.session_total, usage.live_sessions
    ))?;
    if !usage.sessions.is_empty() {
        let sessions: Vec<String> = usage.sessions.iter().map(ToString::to_string).collect();
        let sampled = if usage.session_total > usage.sessions.len() as u64 {
            format!(" (showing {} most recent)", usage.sessions.len())
        } else {
            String::new()
        };
        line(&format!("  session ids{sampled}: {}", sessions.join(", ")))?;
    }
    Ok(())
}

async fn secret(ctx: &Ctx, client: &Client, command: McpServerSecretCommand) -> Result<()> {
    match command {
        McpServerSecretCommand::Set(args) => set_secret(ctx, client, args).await,
        McpServerSecretCommand::Rm(args) => clear_secret(ctx, client, args).await,
    }
}

async fn set_secret(ctx: &Ctx, client: &Client, args: McpServerSecretArgs) -> Result<()> {
    let name = parse_managed_name(&args.name)?;
    let slot = selected_slot(&args);
    let entry = get_secret_entry(client, &name, &slot).await?;
    ensure_slot_exists(&entry, &slot)?;
    let value = read_secret_line().with_context(|| {
        format!(
            "read secret for MCP server `{name}` slot `{}`",
            slot_label(&slot)
        )
    })?;
    let updated = client
        .set_mcp_server_secret(name.clone(), slot.clone(), value, entry.revision)
        .await
        .with_context(|| {
            format!(
                "set secret for MCP server `{name}` slot `{}`",
                slot_label(&slot)
            )
        })?;
    if ctx.json {
        json(&updated)?;
    } else {
        line(&format!(
            "stored secret for MCP server `{name}` slot `{}` (revision {})",
            slot_label(&slot),
            updated.revision
        ))?;
    }
    Ok(())
}

async fn clear_secret(ctx: &Ctx, client: &Client, args: McpServerSecretArgs) -> Result<()> {
    let name = parse_managed_name(&args.name)?;
    let slot = selected_slot(&args);
    let entry = get_secret_entry(client, &name, &slot).await?;
    ensure_slot_exists(&entry, &slot)?;
    let updated = client
        .clear_mcp_server_secret(name.clone(), slot.clone(), entry.revision)
        .await
        .with_context(|| {
            format!(
                "clear secret for MCP server `{name}` slot `{}`",
                slot_label(&slot)
            )
        })?;
    if ctx.json {
        json(&updated)?;
    } else {
        line(&format!(
            "cleared MCP server `{name}` slot `{}` (revision {})",
            slot_label(&slot),
            updated.revision
        ))?;
    }
    Ok(())
}

async fn get_secret_entry(
    client: &Client,
    name: &McpServerName,
    slot: &McpSecretSlotId,
) -> Result<McpServerEntry> {
    client.get_mcp_server(name.clone()).await.with_context(|| {
        format!(
            "read MCP server `{name}` before accessing slot `{}`",
            slot_label(slot)
        )
    })
}

fn ensure_slot_exists(entry: &McpServerEntry, slot: &McpSecretSlotId) -> Result<()> {
    if has_slot(&entry.config, slot) {
        return Ok(());
    }
    bail!(
        "MCP server `{}` has no `{}` slot",
        entry.config.name,
        slot_label(slot)
    )
}

fn selected_slot(args: &McpServerSecretArgs) -> McpSecretSlotId {
    if let Some(key) = &args.env {
        McpSecretSlotId::Env { key: key.clone() }
    } else if let Some(name) = &args.header {
        McpSecretSlotId::Header { name: name.clone() }
    } else if args.bearer {
        McpSecretSlotId::Bearer
    } else {
        McpSecretSlotId::ClientSecret
    }
}

fn has_slot(config: &McpServerConfig, id: &McpSecretSlotId) -> bool {
    match (id, &config.transport, &config.auth) {
        (McpSecretSlotId::Env { key }, McpServerTransport::Stdio { env, .. }, _) => {
            env.iter().any(|(name, _)| name == key)
        }
        (McpSecretSlotId::Header { name }, McpServerTransport::Http { headers, .. }, _) => headers
            .iter()
            .any(|(header, _)| header.eq_ignore_ascii_case(name)),
        (McpSecretSlotId::Bearer, _, McpAuth::Bearer { .. })
        | (McpSecretSlotId::ClientSecret, _, McpAuth::OAuth { .. }) => true,
        _ => false,
    }
}

fn read_secret_line() -> Result<String> {
    let mut value = String::new();
    let mut input = io::stdin().lock().take((MAX_MCP_SECRET_BYTES + 2) as u64);
    input
        .read_line(&mut value)
        .context("read one secret line from stdin")?;
    if value.ends_with('\n') {
        value.pop();
        if value.ends_with('\r') {
            value.pop();
        }
    }
    if value.len() > MAX_MCP_SECRET_BYTES {
        bail!("secret value from stdin exceeds {MAX_MCP_SECRET_BYTES} bytes");
    }
    if value.is_empty() {
        bail!("secret value from stdin is empty");
    }
    Ok(value)
}

fn config_from_add(name: &McpServerName, options: McpServerOptions) -> Result<McpServerConfig> {
    let transport = match (options.command.clone(), options.url.clone()) {
        (Some(command), None) => {
            if !options.headers.is_empty() {
                bail!("MCP server `{name}` uses stdio; `--header` requires `--url`");
            }
            if options.bearer || options.bearer_ref.is_some() || options.oauth {
                bail!("MCP server `{name}` uses stdio; bearer and OAuth auth require `--url`");
            }
            McpServerTransport::Stdio {
                command,
                args: options.args.clone(),
                env: parse_slots(&options.env, name, "--env")?,
            }
        }
        (None, Some(url)) => {
            if !options.env.is_empty() || !options.args.is_empty() {
                bail!("MCP server `{name}` uses HTTP; `--arg` and `--env` require `--command`");
            }
            McpServerTransport::Http {
                url,
                headers: parse_slots(&options.headers, name, "--header")?,
            }
        }
        _ => bail!("MCP server `{name}` needs exactly one of `--command` or `--url`"),
    };
    let auth = auth_from_add(name, &options, &transport)?;
    let config = McpServerConfig {
        name: name.clone(),
        description: options.description,
        transport,
        auth,
        source: McpServerSource::User,
    };
    config
        .validate()
        .with_context(|| format!("invalid configuration for MCP server `{name}`"))?;
    Ok(config)
}

fn auth_from_add(
    name: &McpServerName,
    options: &McpServerOptions,
    transport: &McpServerTransport,
) -> Result<McpAuth> {
    match (&options.bearer_ref, options.bearer, options.oauth) {
        (Some(reference), false, false) => {
            require_http(name, transport, "--bearer-ref")?;
            Ok(McpAuth::Bearer {
                secret: SecretSlot::Ref(parse_reference(reference, name, "bearer")?),
            })
        }
        (None, true, false) => {
            require_http(name, transport, "--bearer")?;
            Ok(McpAuth::Bearer {
                secret: SecretSlot::Unset,
            })
        }
        (None, false, true) => {
            require_http(name, transport, "--oauth")?;
            Ok(McpAuth::OAuth {
                scopes: options.scopes.clone(),
                client_id: options.client_id.clone(),
                client_secret: SecretSlot::Unset,
                callback: options
                    .callback
                    .as_deref()
                    .map(|raw| {
                        parse_callback(raw).with_context(|| {
                            format!("invalid OAuth callback for MCP server `{name}`")
                        })
                    })
                    .transpose()?,
            })
        }
        (None, false, false) => Ok(McpAuth::None),
        _ => {
            bail!("MCP server `{name}`: choose only one of `--bearer-ref`, `--bearer` or `--oauth`")
        }
    }
}

fn patch_config(old: &McpServerEntry, args: McpServerEditArgs) -> Result<McpServerConfig> {
    let name = &old.config.name;
    let original_auth = old.config.auth.clone();
    let mut config = old.config.clone();
    let McpServerEditArgs {
        options,
        clear_env,
        clear_header,
        no_auth,
        ..
    } = args;

    if let Some(command) = options.command {
        config.transport = match config.transport {
            McpServerTransport::Stdio { args, env, .. } => {
                McpServerTransport::Stdio { command, args, env }
            }
            McpServerTransport::Http { .. } => McpServerTransport::Stdio {
                command,
                args: Vec::new(),
                env: Vec::new(),
            },
        };
        if matches!(old.config.transport, McpServerTransport::Http { .. }) {
            config.auth = McpAuth::None;
        }
    }
    if let Some(url) = options.url {
        config.transport = match config.transport {
            McpServerTransport::Http { headers, .. } => McpServerTransport::Http { url, headers },
            McpServerTransport::Stdio { .. } => McpServerTransport::Http {
                url,
                headers: Vec::new(),
            },
        };
        if matches!(old.config.transport, McpServerTransport::Stdio { .. }) {
            config.auth = McpAuth::None;
        }
    }

    if !options.args.is_empty() {
        match &mut config.transport {
            McpServerTransport::Stdio { args, .. } => *args = options.args,
            McpServerTransport::Http { .. } => {
                bail!("MCP server `{name}` uses HTTP; `--arg` requires a stdio server")
            }
        }
    }

    for key in clear_env {
        match &mut config.transport {
            McpServerTransport::Stdio { env, .. } => {
                if !valid_env_key(&key) {
                    bail!("MCP server `{name}` has an invalid environment slot name `{key}`");
                }
                env.retain(|(name, _)| name != &key);
            }
            McpServerTransport::Http { .. } => {
                bail!("MCP server `{name}` uses HTTP; `--clear-env` requires a stdio server")
            }
        }
    }
    for (key, slot) in parse_slots(&options.env, name, "--env")? {
        match &mut config.transport {
            McpServerTransport::Stdio { env, .. } => {
                env.retain(|(name, _)| name != &key);
                env.push((key, slot));
            }
            McpServerTransport::Http { .. } => {
                bail!("MCP server `{name}` uses HTTP; `--env` requires a stdio server")
            }
        }
    }

    for header in clear_header {
        match &mut config.transport {
            McpServerTransport::Http { headers, .. } => {
                if !valid_header_name(&header) {
                    bail!("MCP server `{name}` has an invalid header slot name `{header}`");
                }
                headers.retain(|(name, _)| !name.eq_ignore_ascii_case(&header));
            }
            McpServerTransport::Stdio { .. } => {
                bail!("MCP server `{name}` uses stdio; `--clear-header` requires HTTP")
            }
        }
    }
    for (header, slot) in parse_slots(&options.headers, name, "--header")? {
        match &mut config.transport {
            McpServerTransport::Http { headers, .. } => {
                headers.retain(|(name, _)| !name.eq_ignore_ascii_case(&header));
                headers.push((header, slot));
            }
            McpServerTransport::Stdio { .. } => {
                bail!("MCP server `{name}` uses stdio; `--header` requires HTTP")
            }
        }
    }

    if let Some(description) = options.description {
        config.description = Some(description);
    }
    if no_auth {
        config.auth = McpAuth::None;
    } else if let Some(reference) = options.bearer_ref {
        require_http(name, &config.transport, "--bearer-ref")?;
        config.auth = McpAuth::Bearer {
            secret: SecretSlot::Ref(parse_reference(&reference, name, "bearer")?),
        };
    } else if options.bearer {
        require_http(name, &config.transport, "--bearer")?;
        config.auth = McpAuth::Bearer {
            secret: SecretSlot::Unset,
        };
    } else if options.oauth {
        require_http(name, &config.transport, "--oauth")?;
        let (old_scopes, old_client_id, client_secret, old_callback) = match original_auth {
            McpAuth::OAuth {
                scopes,
                client_id,
                client_secret,
                callback,
            } => (scopes, client_id, client_secret, callback),
            _ => (Vec::new(), None, SecretSlot::Unset, None),
        };
        config.auth = McpAuth::OAuth {
            scopes: if options.scopes.is_empty() {
                old_scopes
            } else {
                options.scopes
            },
            client_id: options.client_id.or(old_client_id),
            client_secret,
            callback: options
                .callback
                .as_deref()
                .map(|raw| {
                    parse_callback(raw)
                        .with_context(|| format!("invalid OAuth callback for MCP server `{name}`"))
                })
                .transpose()?
                .or(old_callback),
        };
    }

    config
        .validate()
        .with_context(|| format!("invalid configuration for MCP server `{name}`"))?;
    Ok(config)
}

fn parse_slots(
    specs: &[String],
    server: &McpServerName,
    flag: &str,
) -> Result<Vec<(String, SecretSlot)>> {
    specs
        .iter()
        .map(|spec| {
            let (key, reference) = spec
                .split_once('=')
                .map_or((spec.as_str(), None), |(key, reference)| {
                    (key, Some(reference))
                });
            if key.is_empty() {
                bail!("MCP server `{server}`: `{flag}` needs a slot name");
            }
            let valid_name = match flag {
                "--env" => valid_env_key(key),
                "--header" => valid_header_name(key),
                _ => true,
            };
            if !valid_name {
                bail!("MCP server `{server}` slot `{key}` has an invalid name for `{flag}`");
            }
            let slot = reference.map_or(Ok(SecretSlot::Unset), |reference| {
                parse_reference(reference, server, key).map(SecretSlot::Ref)
            })?;
            Ok((key.to_owned(), slot))
        })
        .collect()
}

fn parse_reference(reference: &str, server: &McpServerName, slot: &str) -> Result<SecretRef> {
    let valid = if let Some(key) = reference.strip_prefix("env:") {
        valid_env_key(key)
    } else if let Some(path) = reference.strip_prefix("file:") {
        fleet_core::file_uri::is_host_secret_file_path(path)
    } else if let Some(rest) = reference.strip_prefix("keychain:") {
        rest.split_once('/')
            .is_some_and(|(service, account)| !service.is_empty() && !account.is_empty())
            && !rest.contains('\n')
    } else {
        false
    };
    if !valid {
        bail!("MCP server `{server}` slot `{slot}` needs an env:, file: or keychain: reference");
    }
    Ok(SecretRef(reference.into()))
}

fn valid_env_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 256
        && !key.starts_with(|c: char| c.is_ascii_digit())
        && key.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

fn valid_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c))
}

fn parse_callback(raw: &str) -> Result<McpCallback> {
    let invalid = || {
        anyhow::anyhow!("OAuth callback must be HOST:PORT/PATH with host localhost or 127.0.0.1")
    };
    let (host, rest) = raw.split_once(':').ok_or_else(invalid)?;
    let host = match host {
        "127.0.0.1" => CallbackHost::Loopback127,
        "localhost" => CallbackHost::Localhost,
        _ => return Err(invalid()),
    };
    let (port, path) = rest.split_once('/').ok_or_else(invalid)?;
    let port = port.parse::<u16>().map_err(|_| invalid())?;
    Ok(McpCallback {
        host,
        port,
        path: format!("/{path}"),
    })
}

fn require_http(name: &McpServerName, transport: &McpServerTransport, flag: &str) -> Result<()> {
    if matches!(transport, McpServerTransport::Http { .. }) {
        Ok(())
    } else {
        bail!("MCP server `{name}` uses stdio; `{flag}` requires `--url`");
    }
}

fn parse_new_name(raw: &str) -> Result<McpServerName> {
    McpServerName::new(raw.to_owned())
        .with_context(|| format!("invalid managed MCP server name `{raw}`"))
}

fn parse_managed_name(raw: &str) -> Result<McpServerName> {
    if raw.starts_with("plugin-") {
        bail!("MCP server `{raw}` is declared by a plugin and is read-only here");
    }
    parse_new_name(raw)
}

fn transport_name(transport: &McpServerTransport) -> &'static str {
    match transport {
        McpServerTransport::Stdio { .. } => "stdio",
        McpServerTransport::Http { .. } => "http",
    }
}

fn auth_name(auth: &McpAuth) -> &'static str {
    match auth {
        McpAuth::None => "none",
        McpAuth::Bearer { .. } => "bearer",
        McpAuth::OAuth { .. } => "oauth",
    }
}

fn status_name(status: &McpServerStatus) -> String {
    match status {
        McpServerStatus::Ready => "ready".to_owned(),
        McpServerStatus::NeedsSignIn => "needs sign-in".to_owned(),
        McpServerStatus::NeedsValue { keys } => {
            format!("needs value ({})", keys.join(", "))
        }
    }
}

fn show_human(entry: &McpServerEntry) -> Result<()> {
    let config = &entry.config;
    line(&format!("name: {}", config.name))?;
    if let Some(description) = &config.description {
        line(&format!("description: {description}"))?;
    }
    match &config.transport {
        McpServerTransport::Stdio { command, args, env } => {
            line("transport: stdio")?;
            line(&format!("command: {command}"))?;
            line(&format!("args: {args:?}"))?;
            if env.is_empty() {
                line("env: (none)")?;
            } else {
                line("env slots:")?;
                for (key, slot) in env {
                    line(&format!("  {key}: {}", slot_name(slot)))?;
                }
            }
        }
        McpServerTransport::Http { url, headers } => {
            line("transport: http")?;
            line(&format!("url: {url}"))?;
            if headers.is_empty() {
                line("headers: (none)")?;
            } else {
                line("header slots:")?;
                for (name, slot) in headers {
                    line(&format!("  {name}: {}", slot_name(slot)))?;
                }
            }
        }
    }
    match &config.auth {
        McpAuth::None => line("auth: none")?,
        McpAuth::Bearer { secret } => {
            line(&format!("auth: bearer ({})", slot_name(secret)))?;
        }
        McpAuth::OAuth {
            scopes,
            client_id,
            client_secret,
            callback,
        } => {
            line("auth: oauth")?;
            line(&format!("  scopes: {scopes:?}"))?;
            line(&format!(
                "  client id: {}",
                client_id.as_deref().unwrap_or("(none)")
            ))?;
            line(&format!("  client secret: {}", slot_name(client_secret)))?;
            if let Some(callback) = callback {
                line(&format!(
                    "  callback: {}:{}/{}",
                    callback_host(callback.host),
                    callback.port,
                    callback.path.trim_start_matches('/')
                ))?;
            }
        }
    }
    match &config.source {
        McpServerSource::User => line("source: user")?,
        McpServerSource::Import { tool, item } => {
            line(&format!("source: import from {tool} ({item})"))?;
        }
    }
    line(&format!(
        "OAuth auth state: {}",
        auth_state_description(&entry.auth_state)
    ))?;
    line(&format!("status: {}", status_name(&entry.status)))?;
    line(&format!("revision: {}", entry.revision))?;
    Ok(())
}

fn slot_name(slot: &SecretSlot) -> String {
    match slot {
        SecretSlot::Unset => "unset".to_owned(),
        SecretSlot::Ref(reference) => format!("ref {}", reference.0),
        SecretSlot::Stored => "stored".to_owned(),
    }
}

fn slot_label(slot: &McpSecretSlotId) -> String {
    match slot {
        McpSecretSlotId::Env { key } => format!("env {key}"),
        McpSecretSlotId::Header { name } => format!("header {name}"),
        McpSecretSlotId::Bearer => "bearer".to_owned(),
        McpSecretSlotId::ClientSecret => "client-secret".to_owned(),
    }
}

fn callback_host(host: CallbackHost) -> &'static str {
    match host {
        CallbackHost::Loopback127 => "127.0.0.1",
        CallbackHost::Localhost => "localhost",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{Cli, Command};
    use clap::Parser as _;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("fleet").chain(args.iter().copied()))
            .expect("parse MCP server command")
    }

    #[test]
    fn provider_scopes_are_terminal_safe_including_restored_states() {
        let state: McpAuthState = serde_json::from_value(serde_json::json!({
            "kind": "signed_in", "expires_at": null,
            "scopes": ["read", "\u{1b}]52;c;payload\u{7}", "line\nfeed", "delete\u{7f}", "next\u{85}line"]
        })).unwrap();
        for rendered in [auth_state_description(&state), auth_state_summary(&state)] {
            assert!(
                !rendered.chars().any(char::is_control),
                "unsafe terminal output: {rendered:?}"
            );
        }
        assert!(auth_state_description(&state).contains(r"\u{1b}]52;c;payload\u{7}"));
    }

    #[test]
    fn parses_add_transports_auth_and_secret_commands() {
        assert!(matches!(
            parse(&["mcp-server", "add", "local", "--command", "node"]).command,
            Command::McpServer {
                command: McpServerCommand::Add(_)
            }
        ));
        assert!(matches!(
            parse(&[
                "mcp-server",
                "add",
                "remote",
                "--url",
                "https://example.com/mcp",
                "--oauth",
                "--scope",
                "read",
                "--callback",
                "localhost:3118/callback"
            ])
            .command,
            Command::McpServer {
                command: McpServerCommand::Add(_)
            }
        ));
        assert!(matches!(
            parse(&[
                "mcp-server",
                "secret",
                "set",
                "remote",
                "--client-secret",
                "--json"
            ])
            .command,
            Command::McpServer {
                command: McpServerCommand::Secret { .. }
            }
        ));
        assert!(matches!(
            parse(&["mcp-server", "login", "remote", "--no-browser"]).command,
            Command::McpServer {
                command: McpServerCommand::Login {
                    no_browser: true,
                    ..
                }
            }
        ));
        assert!(matches!(
            parse(&["mcp-server", "logout", "remote"]).command,
            Command::McpServer {
                command: McpServerCommand::Logout { .. }
            }
        ));
        assert!(matches!(
            parse(&["mcp-server", "status", "remote", "--json"]).command,
            Command::McpServer {
                command: McpServerCommand::Status { name: Some(_) }
            }
        ));
    }

    #[test]
    fn auth_state_summary_includes_expiry_and_retry_time() {
        let expiry = Timestamp(60_000);
        assert!(
            auth_state_summary(&McpAuthState::SignedIn {
                expires_at: Some(expiry),
                scopes: vec!["read".to_owned()],
            })
            .contains("signed in until 00:01:00 UTC")
        );
        let retry = Timestamp(120_000);
        assert!(
            auth_state_summary(&McpAuthState::RefreshFailing {
                since: Timestamp(30_000),
                retry_at: retry,
            })
            .contains("retry at 00:02:00 UTC")
        );
    }

    #[test]
    fn slot_specs_accept_only_references_and_keep_unset_slots() {
        let name = McpServerName::new("local").expect("valid name");
        let slots = parse_slots(
            &["API_KEY".to_owned(), "TOKEN=env:TOKEN".to_owned()],
            &name,
            "--env",
        )
        .expect("valid slots");
        assert!(matches!(slots[0].1, SecretSlot::Unset));
        assert!(matches!(slots[1].1, SecretSlot::Ref(_)));
        assert!(parse_slots(&["TOKEN=plain-value".to_owned()], &name, "--env").is_err());
        assert!(parse_reference("file:~/sub/tok", &name, "TOKEN").is_ok());
        #[cfg(windows)]
        {
            assert!(parse_reference(r"file:C:\secrets\tok", &name, "TOKEN").is_ok());
            assert!(parse_reference(r"file:C:\a\..\b", &name, "TOKEN").is_ok());
            assert!(parse_reference(r"file:~\sub\tok", &name, "TOKEN").is_ok());
            for bad in ["file:/etc/tok", "file:~/", "file:~/../x", "file:~/C:token"] {
                assert!(parse_reference(bad, &name, "TOKEN").is_err(), "{bad}");
            }
        }
        #[cfg(not(windows))]
        {
            for ok in [
                "file:/etc/tok",
                "file:/a/../b",
                "file:~/",
                "file:~/../shared/token",
                "file:~/C:token",
            ] {
                assert!(parse_reference(ok, &name, "TOKEN").is_ok(), "{ok}");
            }
            assert!(parse_reference(r"file:C:\secrets\tok", &name, "TOKEN").is_err());
        }
        for bad in [r"file:~\..\x", "file:C:rel"] {
            assert!(parse_reference(bad, &name, "TOKEN").is_err(), "{bad}");
        }
    }
}
