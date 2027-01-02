//! `fleet plugin ...`, and the plugin views of `fleet session plugins` and
//! `fleet project plugins`.

use std::collections::HashMap;
use std::path::Path;
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use compact_str::CompactString;
use fleet_client::Client;
use fleet_core::plugins::{
    CatalogEffect, EXTENSION_WARNING_PREFIX, ExtensionChange, MarketplacePreview, PluginEntry,
    PluginLayoutKind, PluginPatch, PluginSelection, PluginSource, PluginUsage,
    STALE_APPROVAL_REASON, STALE_APPROVAL_STEPS, SessionPluginsInfo,
};
use fleet_core::{ProjectId, SessionId};
use serde::Serialize;

use crate::cli::{
    MarketplaceArgs, PluginCommand, PluginSourceArgs, PluginToggles, PluginUpdateArgs,
};
use crate::ctx::Ctx;
use crate::out::{Table, clip, json, line};
use crate::resolve;

pub(crate) async fn run(ctx: &Ctx, command: PluginCommand) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        PluginCommand::Add(args) => {
            let source = plugin_source(&args)?;
            let entry = client.add_plugin(source).await.context("add plugin")?;
            if ctx.json {
                json(&entry)?;
            } else {
                line(&format!("added plugin {}", summary(&entry)))?;
                for warning in &entry.warnings {
                    line(&format!("  warning: {warning}"))?;
                }
                line(fleet_core::plugins::ADD_NOTICE)?;
            }
        }
        PluginCommand::AddMarketplace(args) => return add_marketplace(ctx, &client, args).await,
        PluginCommand::Update(args) => return update(ctx, &client, args).await,
        PluginCommand::Usage { name } => usage(ctx, &client, name.as_deref()).await?,
        PluginCommand::Approvals => {
            #[derive(Serialize)]
            struct Approvals {
                rows: Vec<fleet_core::plugins::ApprovalRow>,
                #[serde(skip_serializing_if = "Option::is_none")]
                session_totals: Option<(usize, usize)>,
                #[serde(skip_serializing_if = "Option::is_none")]
                unseen: Option<usize>,
            }
            let mut after = None;
            let mut rows = Vec::new();
            let totals;
            let unseen;
            let stale;
            loop {
                let mut page = client.extension_approvals(after).await?;
                rows.append(&mut page.rows);
                after = page.next.take();
                if after.is_none() {
                    totals = page.session_totals;
                    unseen = page.unseen;
                    stale = page.stale_notice();
                    break;
                }
            }
            let notice = client.approval_copy_notice();
            if ctx.json {
                json(&Approvals {
                    rows,
                    session_totals: totals,
                    unseen: notice.is_none().then_some(unseen),
                })?;
            } else if rows.is_empty() && totals == Some((0, 0)) && stale.is_none() {
                line("No current extension approvals")?;
            } else {
                for row in rows {
                    let mut text = row.to_string();
                    if let Some(copies) = row.session_copies {
                        text.push_str(" · Session copies: ");
                        text.push_str(&copies);
                    }
                    line(&crate::render::terminal_safe(&text))?;
                }
                if let Some(notice) = stale {
                    line(&notice)?;
                    line(STALE_APPROVAL_STEPS)?;
                }
            }
            if let Some(notice) = notice {
                crate::out::note(notice);
            } else if !ctx.json
                && let Some((on, off)) = totals
            {
                line(&format!("Session approvals: {on} on, {off} off"))?;
            }
        }
        PluginCommand::List => {
            let entries = client.list_plugins().await.context("list plugins")?;
            if ctx.json {
                json(&entries)?;
            } else {
                table(&entries)
                    .print("no plugins (add one with `fleet plugin add <dir-or-git-url>`)")?;
            }
        }
        PluginCommand::Rm { name, delete_lists } => {
            // Only an unreadable entry has no root.
            let unreadable = client.list_plugins().await.is_ok_and(|entries| {
                let same = |e: &PluginEntry| e.name == name && e.root.is_empty();
                entries.iter().any(same)
            });
            client
                .remove_plugin_with_lists(name.as_str().into(), delete_lists)
                .await
                .context("remove plugin")?;
            super::project::removed(ctx, "plugin", &name)?;
            if unreadable {
                crate::out::note(&format!(
                    "Fleet could not read the entry of `{name}`, so the plugin's files stay in the Fleet home. \
                     If the folder `imports/canopy/{name}` exists, it can hold the only copy of the source. Keep it."
                ));
            }
        }
        PluginCommand::Skills { plugin } => {
            let entries = client.list_plugins().await.context("list plugins")?;
            let Some(entry) = entries.iter().find(|e| e.name == plugin) else {
                bail!("no plugin named `{plugin}` (see `fleet plugin list`)");
            };
            if ctx.json {
                json(entry)?;
            } else {
                inventory(entry)?;
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// `fleet plugin add-marketplace`: add the whole marketplace, only the
/// plugins named with `--only`, or (`--preview`) add nothing and list what
/// would be.
async fn add_marketplace(ctx: &Ctx, client: &Client, args: MarketplaceArgs) -> Result<ExitCode> {
    let source = plugin_source(&args.source)?;
    if args.preview {
        let preview = client
            .preview_marketplace(source)
            .await
            .context("preview marketplace")?;
        if ctx.json {
            json(&preview)?;
        } else {
            print_preview(&preview)?;
        }
        return Ok(ExitCode::SUCCESS);
    }
    let only: Vec<CompactString> = args.only.iter().map(CompactString::from).collect();
    let entries = client
        .with_timeout(Some(Ctx::LONG_REQUEST))
        .add_marketplace_only(source, only)
        .await
        .context("add marketplace")?;
    if ctx.json {
        json(&entries)?;
    } else {
        line(&format!("added {} plugin(s):", entries.len()))?;
        for entry in &entries {
            line(&format!("  {}", summary(entry)))?;
            extension_warnings(&entry.name, &entry.warnings)?;
        }
        line(fleet_core::plugins::ADD_NOTICE)?;
    }
    Ok(ExitCode::SUCCESS)
}

/// What `fleet plugin update` did to one plugin.
#[derive(Debug, Serialize)]
struct Updated {
    name: String,
    /// `updated`, `unchanged` or `failed`.
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    plugin: Option<PluginEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// `fleet plugin update NAME...` / `--all`: every plugin is tried; the exit
/// status says whether all of them worked.
async fn update(ctx: &Ctx, client: &Client, args: PluginUpdateArgs) -> Result<ExitCode> {
    let names = if args.all {
        let catalog = client.list_plugins().await.context("list plugins")?;
        catalog.into_iter().map(|p| p.name.to_string()).collect()
    } else {
        args.names
    };
    if names.is_empty() {
        line("no plugins to update (add one with `fleet plugin add <dir-or-git-url>`)")?;
        return Ok(ExitCode::SUCCESS);
    }
    let mut results = Vec::with_capacity(names.len());
    for name in names {
        results.push(match client.update_plugin(name.as_str()).await {
            Ok(done) => Updated {
                status: if done.changed { "updated" } else { "unchanged" },
                name,
                plugin: Some(done.plugin),
                error: None,
            },
            Err(error) => Updated {
                name,
                status: "failed",
                plugin: None,
                error: Some(match error {
                    fleet_client::ClientError::Timeout { .. } => {
                        format!("{error}. {}", crate::UNKNOWN_RESULT)
                    }
                    _ => error.to_string(),
                }),
            },
        });
    }
    if ctx.json {
        json(&results)?;
    } else {
        for result in &results {
            line(&update_line(result))?;
            if let Some(entry) = &result.plugin {
                extension_warnings(&entry.name, &entry.warnings)?;
            }
        }
        line("An update can add programs that run with your rights.")?;
    }
    Ok(if results.iter().any(|r| r.status == "failed") {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

fn update_line(result: &Updated) -> String {
    match (&result.plugin, &result.error) {
        (Some(plugin), _) => format!("{} {}", result.status, summary(plugin)),
        (None, error) => format!(
            "failed {}: {}",
            result.name,
            error.as_deref().unwrap_or("unknown error")
        ),
    }
}

/// `fleet plugin usage [NAME]`.
async fn usage(ctx: &Ctx, client: &Client, name: Option<&str>) -> Result<()> {
    let mut all = client.plugin_usage().await.context("plugin usage")?;
    let Some(name) = name else {
        if ctx.json {
            json(&all)?;
        } else {
            usage_table(&all).print("no plugin is selected by any project or session")?;
        }
        return Ok(());
    };
    let catalog = client.list_plugins().await.context("list plugins")?;
    if catalog.iter().all(|e| e.name != name) {
        bail!("no plugin named `{name}` (see `fleet plugin list`)");
    }
    let one = match all.iter().position(|u| u.plugin == name) {
        Some(at) => all.swap_remove(at),
        None => PluginUsage {
            plugin: name.into(),
            projects: Vec::new(),
            sessions: Vec::new(),
            sessions_total: 0,
            sessions_live: 0,
        },
    };
    if ctx.json {
        json(&one)?;
        return Ok(());
    }
    let projects: HashMap<ProjectId, String> = client
        .all_projects()
        .await
        .context("list projects")?
        .into_iter()
        .map(|p| (p.id, p.name.to_string()))
        .collect();
    for text in usage_lines(&one, &projects) {
        line(&text)?;
    }
    Ok(())
}

fn usage_table(usage: &[PluginUsage]) -> Table {
    let mut table = Table::new(&["PLUGIN", "PROJECTS", "SESSIONS", "LIVE"]);
    for u in usage {
        table.row(vec![
            u.plugin.to_string(),
            u.projects.len().to_string(),
            u.sessions_total.to_string(),
            u.sessions_live.to_string(),
        ]);
    }
    table
}

/// The detail view of one plugin's usage: the projects whose defaults enable
/// it (by name when known) and the newest sessions that do.
fn usage_lines(usage: &PluginUsage, projects: &HashMap<ProjectId, String>) -> Vec<String> {
    if !usage.is_used() {
        return vec![format!(
            "{} is not selected by any project default or session",
            usage.plugin
        )];
    }
    let mut lines = vec![format!(
        "{}: {} project default(s), {} session(s), {} live",
        usage.plugin,
        usage.projects.len(),
        usage.sessions_total,
        usage.sessions_live
    )];
    if !usage.projects.is_empty() {
        lines.push("projects:".to_owned());
        for id in &usage.projects {
            lines.push(match projects.get(id) {
                Some(name) => format!("  {id}  {name}"),
                None => format!("  {id}"),
            });
        }
    }
    if !usage.sessions.is_empty() {
        lines.push("sessions (newest first):".to_owned());
        lines.extend(usage.sessions.iter().map(|id| format!("  {id}")));
        let hidden = usize::try_from(usage.sessions_total)
            .unwrap_or(usize::MAX)
            .saturating_sub(usage.sessions.len());
        if hidden > 0 {
            lines.push(format!("  ... and {hidden} more"));
        }
    }
    lines
}

const fn effect_label(effect: CatalogEffect) -> &'static str {
    match effect {
        CatalogEffect::New => "new",
        CatalogEffect::Unchanged => "unchanged",
        CatalogEffect::Replaces => "replaces",
        CatalogEffect::Unknown => "?",
    }
}

/// The `--preview` view: what adding the marketplace would do, plugin by
/// plugin, and what could not be read.
fn print_preview(preview: &MarketplacePreview) -> std::io::Result<()> {
    let mut table = Table::new(&[
        "NAME", "VERSION", "EFFECT", "LAYOUTS", "SKILLS", "CMDS", "AGENTS", "MCP",
    ]);
    for p in &preview.plugins {
        let inv = &p.inventory;
        table.row(vec![
            p.name.to_string(),
            p.version.clone().unwrap_or_else(|| "-".into()),
            effect_label(p.effect).to_owned(),
            layouts(&p.layouts, p.agy_layout),
            inv.skills.len().to_string(),
            inv.commands.len().to_string(),
            inv.agents.len().to_string(),
            inv.mcp_servers.len().to_string(),
        ]);
    }
    table.print("no readable plugins")?;
    for plugin in &preview.plugins {
        extension_warnings(&plugin.name, &plugin.warnings)?;
    }
    for skipped in &preview.skipped {
        line(&format!("skipped {}: {}", skipped.path, skipped.reason))?;
    }
    if preview.truncated {
        line(&format!(
            "only the first {} plugins are listed (and would be added)",
            fleet_core::plugins::MAX_MARKETPLACE_PLUGINS
        ))?;
    }
    line("nothing was added; run without --preview to add them (or pick with --only NAME)")
}

/// `fleet session plugins <id> [toggles]`.
pub(crate) async fn session(
    ctx: &Ctx,
    client: &Client,
    session: &str,
    toggles: PluginToggles,
) -> Result<()> {
    let id: SessionId = resolve::parse_id(session, "session")?;
    if !toggles.enable_extension.is_empty() {
        let saved = client.session_plugins(id).await?.selection;
        check_approvals(client, &toggles, &saved, &format!("session plugins {id}")).await?;
    }
    let info = match change_of(toggles) {
        Change::None => client
            .session_plugins(id)
            .await
            .context("get session plugins")?,
        Change::Replace(selection) => client
            .set_session_plugins_with_mcp(id, selection.enabled, selection.disabled_skills, None)
            .await
            .context("set session plugins")?,
        Change::Patch(patch) => client
            .update_session_plugins(id, patch)
            .await
            .context("update session plugins")?,
    };
    if ctx.json {
        json(&info)?;
    } else {
        print_session(&info)?;
    }
    Ok(())
}

/// `fleet project plugins <project> [toggles]`.
pub(crate) async fn project(
    ctx: &Ctx,
    client: &Client,
    project: &str,
    toggles: PluginToggles,
) -> Result<()> {
    let id = resolve::project(client, project).await?;
    if !toggles.enable_extension.is_empty() {
        let saved = client.project_plugins(id).await?;
        check_approvals(client, &toggles, &saved, &format!("project plugins {id}")).await?;
    }
    let selection = match change_of(toggles) {
        Change::None => client
            .project_plugins(id)
            .await
            .context("get project plugins")?
            .into(),
        Change::Replace(selection) => client
            .set_project_plugins_with_mcp(id, selection, None)
            .await
            .context("set project plugins")?
            .into(),
        Change::Patch(patch) => client
            .patch_project_plugins(id, patch)
            .await
            .context("update project plugins")?,
    };
    if ctx.json {
        json(&selection)?;
    } else {
        line(&format!(
            "default plugins of project {project} (new sessions start with these):"
        ))?;
        for text in selection_lines(&selection.selection) {
            line(&format!("  {text}"))?;
        }
        selection.copies.lines().try_for_each(line)?;
    }
    Ok(())
}

async fn check_approvals(
    client: &Client,
    toggles: &PluginToggles,
    saved: &PluginSelection,
    cmd: &str,
) -> Result<()> {
    use fleet_core::plugins::ExtensionOperation::{Panel, Tool};

    for new in &toggles.enable_extension {
        let (id, digest) = (&new.id, &new.digest);
        let Some(old) = saved.consent(id).filter(|old| old.stale) else {
            continue;
        };
        let adds = |op| new.allows(op) && !old.allows(op);
        if !adds(Tool) && !adds(Panel) {
            continue;
        }
        let mut review = new.clone();
        review.grants.sort_unstable();
        let catalog = client.list_plugins().await?;
        if !catalog.iter().any(|entry| review.matches(entry)) {
            return Ok(());
        }
        let grants = grant_list(&review.grants);
        let enable = format!("fleet {cmd} --enable-extension {id}:{digest}:{grants}");
        let disable = format!("fleet {cmd} --disable-extension {id}");
        let off = format!("Allow neither operation:\n{disable}");
        let both = "tools and the panel";
        let (keep, allow) = match grants.as_str() {
            "tools" => (off, "tools"),
            "ui.session_panel" => (off, "the panel"),
            _ if old.allows(Tool) => (format!("Keep tools only:\n{enable}:tools_only"), both),
            _ if old.allows(Panel) => (format!("Keep the panel only:\n{enable}:panel_only"), both),
            _ => (off, both),
        };
        bail!(fleet_protocol::ProtoError::invalid_request(format!(
            "The stale approval for {id} did not allow this access. Fleet made no change.\n\
             {keep}\nAllow {allow}:\n{disable} && {enable}:declared"
        )));
    }
    Ok(())
}

/// What the toggle flags ask for.
enum Change {
    /// Nothing: show the selection.
    None,
    /// Replace the whole selection.
    Replace(PluginSelection),
    /// An atomic patch.
    Patch(PluginPatch),
}

fn change_of(toggles: PluginToggles) -> Change {
    let PluginToggles {
        enable_extension,
        extension_mode,
        disable_extension,
        enable,
        disable,
        enable_mcp,
        disable_mcp,
        enable_skill,
        disable_skill,
        none,
        only,
    } = toggles;
    if none {
        return Change::Replace(PluginSelection::none());
    }
    if !only.is_empty() {
        return Change::Replace(PluginSelection::of(only));
    }
    if enable_extension.iter().any(|item| item.id == "checklist") {
        crate::out::note(
            "Even with approval, this version cannot run the checklist or read saved lists.",
        );
    }
    let patch = PluginPatch {
        extensions: enable_extension
            .into_iter()
            .map(ExtensionChange::Enable)
            .chain(extension_mode.into_iter().map(ExtensionChange::SetMode))
            .chain(
                disable_extension
                    .into_iter()
                    .map(|id| ExtensionChange::Disable { id: id.into() }),
            )
            .collect(),
        enable: enable.into_iter().map(Into::into).collect(),
        disable: disable.into_iter().map(Into::into).collect(),
        enable_mcp: enable_mcp.into_iter().map(Into::into).collect(),
        disable_mcp: disable_mcp.into_iter().map(Into::into).collect(),
        enable_skills: enable_skill,
        disable_skills: disable_skill,
    };
    if patch.is_empty() {
        Change::None
    } else {
        Change::Patch(patch)
    }
}

/// A directory, or a git URL.
fn plugin_source(args: &PluginSourceArgs) -> Result<PluginSource> {
    let text = args.source.as_str();
    let is_git = text.contains("://")
        || text.starts_with("git@")
        || Path::new(text)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("git"));
    if is_git {
        return Ok(PluginSource::Git {
            url: text.to_owned(),
            rev: args.rev.clone(),
            subdir: args.subdir.clone(),
        });
    }
    if args.rev.is_some() || args.subdir.is_some() {
        bail!("--rev and --subdir only apply to git sources; `{text}` is a directory");
    }
    // The daemon resolves relative paths against its own directory.
    #[cfg(windows)]
    super::check_cli_path(Path::new(text))?;
    let path = std::path::absolute(Path::new(text)).with_context(|| format!("resolve {text}"))?;
    Ok(PluginSource::Path { path, root: None })
}

/// `name version (layouts): 2 skills, 1 command ...`
fn summary(entry: &PluginEntry) -> String {
    let inv = &entry.inventory;
    format!(
        "{} {} [{}]: {} skill(s), {} command(s), {} agent(s), {} MCP server(s)",
        entry.name,
        entry.version.as_deref().unwrap_or("-"),
        layouts(&entry.layouts, entry.agy_layout),
        inv.skills.len(),
        inv.commands.len(),
        inv.agents.len(),
        inv.mcp_servers.len()
    )
}

fn extension_warnings(name: &str, warnings: &[String]) -> std::io::Result<()> {
    for warning in warnings {
        if warning.starts_with(EXTENSION_WARNING_PREFIX) {
            line(&format!("  {name}: {warning}"))?;
        }
    }
    Ok(())
}

fn layouts(layouts: &[PluginLayoutKind], agy_layout: bool) -> String {
    layouts
        .iter()
        .map(ToString::to_string)
        .chain(agy_layout.then(|| "agy".to_owned()))
        .collect::<Vec<_>>()
        .join(",")
}

fn table(entries: &[PluginEntry]) -> Table {
    let mut table = Table::new(&[
        "NAME", "VERSION", "LAYOUTS", "SKILLS", "CMDS", "AGENTS", "MCP", "SOURCE",
    ]);
    for e in entries {
        let inv = &e.inventory;
        table.row(vec![
            e.name.to_string(),
            e.version.clone().unwrap_or_else(|| "-".into()),
            layouts(&e.layouts, e.agy_layout),
            inv.skills.len().to_string(),
            inv.commands.len().to_string(),
            inv.agents.len().to_string(),
            inv.mcp_servers.len().to_string(),
            if e.builtin {
                "built-in (fleetd; opt-in): CLI + MCP skills".to_owned()
            } else {
                e.source.to_string()
            },
        ]);
    }
    table
}

/// The `fleet plugin skills` view.
fn inventory(entry: &PluginEntry) -> std::io::Result<()> {
    line(&format!(
        "{} {} [{}]{}",
        entry.name,
        entry.version.as_deref().unwrap_or("-"),
        layouts(&entry.layouts, entry.agy_layout),
        entry
            .description
            .as_deref()
            .map_or_else(String::new, |d| format!(" - {}", clip(d, 100)))
    ))?;
    line(&format!("source: {}", entry.source))?;
    let inv = &entry.inventory;
    let mut table = Table::new(&["KIND", "NAME", "DESCRIPTION"]);
    for (kind, members) in [
        ("skill", &inv.skills),
        ("command", &inv.commands),
        ("agent", &inv.agents),
    ] {
        for m in members {
            table.row(vec![
                kind.to_owned(),
                m.name.to_string(),
                clip(m.description.lines().next().unwrap_or(""), 90),
            ]);
        }
    }
    for server in &inv.mcp_servers {
        table.row(vec![
            "mcp".to_owned(),
            server.name.to_string(),
            server.transport.to_string(),
        ]);
    }
    if let Some(extension) = &inv.extension {
        let description = if extension.executable {
            "executable"
        } else {
            ""
        };
        table.row(vec![
            "extension".to_owned(),
            extension.id.to_string(),
            description.to_owned(),
        ]);
    }
    table.print("provides no skills, commands, agents, MCP servers or extension")?;
    if let Some(extension) = &inv.extension {
        if let Some(grants) = &extension.grants {
            line(&format!(
                "  extension review: {}:{}:{}:declared",
                extension.id,
                entry.root,
                grant_list(grants)
            ))?;
        } else {
            line("  grants unknown: run fleet plugin update before approval")?;
        }
    }
    if inv.hooks > 0 {
        line(&format!(
            "{} hook(s). Claude can run them with your rights. Codex and sessions of the built-in claude-acp preset get the files, but Fleet does not know if they run them. Other agents get no hooks.",
            inv.hooks
        ))?;
    }
    for warning in &entry.warnings {
        line(&format!("warning: {warning}"))?;
    }
    line(&format!(
        "switch one off for a session: fleet session plugins <id> --disable-skill {}:<name>",
        entry.name
    ))
}

fn grant_list(grants: &[String]) -> String {
    if grants.is_empty() {
        "-".into()
    } else {
        grants.join("+")
    }
}

/// The selection as short lines: enabled plugins and managed MCP servers,
/// then any switched-off skills.
fn selection_lines(selection: &PluginSelection) -> Vec<String> {
    let mut lines = Vec::new();
    if selection.enabled.is_empty() {
        lines.push("enabled: (none)".to_owned());
    } else {
        let names: Vec<String> = selection.enabled.iter().map(ToString::to_string).collect();
        lines.push(format!("enabled: {}", names.join(", ")));
    }
    if !selection.disabled_skills.is_empty() {
        let skills: Vec<String> = selection
            .disabled_skills
            .iter()
            .map(ToString::to_string)
            .collect();
        lines.push(format!("skills off: {}", skills.join(", ")));
    }
    for approval in &selection.extensions {
        let state = if approval.stale {
            "stale, review again"
        } else if !approval.is_supported() {
            "inactive, unsupported approval"
        } else if !selection.is_enabled(&approval.id) {
            "inactive, plugin off"
        } else {
            "approved"
        };
        lines.push(format!(
            "extension ({state}): {}:{}:{}:{}",
            approval.id,
            approval.digest,
            grant_list(&approval.grants),
            approval.mode.as_str()
        ));
        if approval.stale {
            lines.push(format!("  reason: {STALE_APPROVAL_REASON}"));
        }
    }
    let servers: Vec<String> = selection
        .mcp_servers
        .iter()
        .map(ToString::to_string)
        .collect();
    lines.push(if servers.is_empty() {
        "managed MCP servers: (none)".to_owned()
    } else {
        format!("managed MCP servers: {}", servers.join(", "))
    });
    lines
}

fn print_session(info: &SessionPluginsInfo) -> std::io::Result<()> {
    line(&format!(
        "plugins of session {} (generation {}):",
        info.session, info.generation
    ))?;
    for text in selection_lines(&info.selection) {
        line(&format!("  {text}"))?;
    }
    if info.pending {
        line("  pending: applies at the next turn")?;
    }
    if !info.supported {
        line("  note: this agent cannot load plugins; the selection is kept but has no effect")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(source: &str, rev: Option<&str>, subdir: Option<&str>) -> PluginSourceArgs {
        PluginSourceArgs {
            source: source.into(),
            rev: rev.map(Into::into),
            subdir: subdir.map(Into::into),
        }
    }

    #[test]
    fn urls_are_git_and_paths_are_absolute() {
        for url in [
            "https://example.com/a/b",
            "git@example.com:a/b",
            "file:///x/y",
            "somewhere/repo.git",
        ] {
            assert!(
                matches!(
                    plugin_source(&args(url, Some("main"), Some("p"))).unwrap(),
                    PluginSource::Git {
                        rev: Some(_),
                        subdir: Some(_),
                        ..
                    }
                ),
                "{url}"
            );
        }
        let PluginSource::Path { path, .. } =
            plugin_source(&args("plugins/x", None, None)).unwrap()
        else {
            panic!("expected a path");
        };
        assert!(path.is_absolute() && path.ends_with("plugins/x"));
    }

    #[test]
    fn git_options_on_a_directory_are_rejected() {
        assert!(plugin_source(&args("plugins/x", Some("main"), None)).is_err());
        assert!(plugin_source(&args("plugins/x", None, Some("p"))).is_err());
    }

    fn toggles() -> PluginToggles {
        PluginToggles {
            enable_extension: vec![],
            extension_mode: vec![],
            disable_extension: vec![],
            enable: vec![],
            disable: vec![],
            enable_mcp: vec![],
            disable_mcp: vec![],
            enable_skill: vec![],
            disable_skill: vec![],
            none: false,
            only: vec![],
        }
    }

    #[test]
    fn toggle_flags_become_one_change() {
        assert!(matches!(change_of(toggles()), Change::None));
        assert!(matches!(
            change_of(PluginToggles { none: true, ..toggles() }),
            Change::Replace(s) if s == PluginSelection::none()
        ));
        let Change::Replace(only) = change_of(PluginToggles {
            only: vec!["b".into(), "a".into()],
            ..toggles()
        }) else {
            panic!("expected a replacement");
        };
        assert_eq!(only.enabled, ["a", "b"]);
        let Change::Patch(patch) = change_of(PluginToggles {
            enable: vec!["a".into()],
            enable_mcp: vec!["server-a".into()],
            disable_mcp: vec!["server-b".into()],
            disable_skill: vec!["a:x".parse().unwrap()],
            ..toggles()
        }) else {
            panic!("expected a patch");
        };
        assert_eq!(patch.enable, ["a"]);
        assert_eq!(patch.enable_mcp, ["server-a"]);
        assert_eq!(patch.disable_mcp, ["server-b"]);
        assert_eq!(patch.disable_skills.len(), 1);
    }

    fn parse(args: &[&str]) -> Result<crate::cli::Cli, clap::Error> {
        use clap::Parser as _;
        crate::cli::Cli::try_parse_from(std::iter::once("fleet").chain(args.iter().copied()))
    }

    fn plugin_command(args: &[&str]) -> PluginCommand {
        match parse(args).unwrap().command {
            crate::cli::Command::Plugin { command } => command,
            other => panic!("expected a plugin command, got {other:?}"),
        }
    }

    #[test]
    fn a_marketplace_is_added_whole_picked_from_or_previewed() {
        let PluginCommand::AddMarketplace(args) = plugin_command(&[
            "plugin",
            "add-marketplace",
            "https://example.com/a.git",
            "--only",
            "ud-perf",
            "--only",
            "ud-git",
            "--subdir",
            "catalog",
        ]) else {
            panic!("expected add-marketplace");
        };
        assert_eq!(args.only, ["ud-perf", "ud-git"]);
        assert!(!args.preview);
        assert_eq!(args.source.subdir.as_deref(), Some("catalog"));

        let PluginCommand::AddMarketplace(args) =
            plugin_command(&["plugin", "add-marketplace", "/src/market", "--preview"])
        else {
            panic!("expected add-marketplace");
        };
        assert!(args.preview && args.only.is_empty());

        // Previewing is not adding a subset.
        assert!(
            parse(&[
                "plugin",
                "add-marketplace",
                "/src/market",
                "--preview",
                "--only",
                "x"
            ])
            .is_err()
        );
    }

    #[test]
    fn update_takes_names_or_all_but_not_both_and_not_neither() {
        let PluginCommand::Update(args) = plugin_command(&["plugin", "update", "a", "b"]) else {
            panic!("expected update");
        };
        assert_eq!(args.names, ["a", "b"]);
        assert!(!args.all);
        let PluginCommand::Update(args) = plugin_command(&["plugin", "update", "--all"]) else {
            panic!("expected update");
        };
        assert!(args.all && args.names.is_empty());
        assert!(parse(&["plugin", "update"]).is_err());
        assert!(parse(&["plugin", "update", "a", "--all"]).is_err());
    }

    fn usage(
        plugin: &str,
        projects: &[ProjectId],
        sessions: &[SessionId],
        total: u32,
    ) -> PluginUsage {
        PluginUsage {
            plugin: plugin.into(),
            projects: projects.to_vec(),
            sessions: sessions.to_vec(),
            sessions_total: total,
            sessions_live: 1,
        }
    }

    #[test]
    fn usage_names_projects_and_says_how_many_sessions_are_not_listed() {
        let project = ProjectId::new();
        let (a, b) = (SessionId::new(), SessionId::new());
        let names = HashMap::from([(project, "my-app".to_owned())]);

        let lines = usage_lines(&usage("ud-perf", &[project], &[a, b], 5), &names);
        assert_eq!(
            lines[0],
            "ud-perf: 1 project default(s), 5 session(s), 1 live"
        );
        assert_eq!(lines[1], "projects:");
        assert_eq!(lines[2], format!("  {project}  my-app"));
        assert_eq!(lines[3], "sessions (newest first):");
        assert_eq!(lines[4], format!("  {a}"));
        assert_eq!(lines.last().map(String::as_str), Some("  ... and 3 more"));

        // A project the client does not know is still shown by id.
        let lines = usage_lines(&usage("p", &[project], &[], 0), &HashMap::new());
        assert_eq!(lines[2], format!("  {project}"));

        let unused = usage("p", &[], &[], 0);
        assert_eq!(
            usage_lines(&unused, &names),
            ["p is not selected by any project default or session"]
        );
    }

    #[test]
    fn a_failed_update_says_which_plugin_and_why() {
        let failed = Updated {
            name: "ud-perf".into(),
            status: "failed",
            plugin: None,
            error: Some("the daemon rejected it".into()),
        };
        assert_eq!(
            update_line(&failed),
            "failed ud-perf: the daemon rejected it"
        );
        let json = serde_json::to_value(&failed).unwrap();
        assert_eq!(json["status"], "failed");
        assert!(json.get("plugin").is_none());
    }

    #[cfg(windows)]
    #[test]
    fn windows_plugin_source_refuses_dotted_dir_and_keeps_git_urls() {
        let mk = |s: &str| PluginSourceArgs {
            source: s.into(),
            rev: None,
            subdir: None,
        };
        assert!(plugin_source(&mk(r"C:\plugins\p.")).is_err());
        for bad in [r"\\server\share", r"C:\w\repo."] {
            let e = plugin_source(&mk(bad)).unwrap_err().to_string();
            assert!(["server", "repo"].iter().all(|s| !e.contains(s)), "{e}");
        }
        let g = plugin_source(&mk("https://host./p.git")).unwrap();
        assert!(matches!(g, PluginSource::Git { .. }));
    }
}
