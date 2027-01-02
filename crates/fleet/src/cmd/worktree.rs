//! `fleet wt ...`.

use std::borrow::Cow;
use std::collections::HashMap;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail};
use fleet_client::SubscriptionItem;
use fleet_client::{Client, CreateWorktree, ReuseWorktree};
use fleet_core::model::{CreationKind, WorktreeCandidate, WorktreeState};
use fleet_core::order::Place;
use fleet_core::{Change, ProjectId, Slug, WorktreeId};
use fleet_protocol::{
    AttachOutcome, AttachResult, EventBody, SubscriptionFilter, Topics, WorktreeEntry,
};
use serde::Serialize;

use super::project::removed;
use crate::cli::WorktreeCommand;
use crate::ctx::Ctx;
use crate::out::{Table, ago, json, line, note};
use crate::{render, resolve};

/// How long `wt new` waits for the checkout.
const CHECKOUT_TIMEOUT: Duration = Duration::from_secs(300);

pub(crate) async fn run(ctx: &Ctx, command: WorktreeCommand) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        WorktreeCommand::New {
            project,
            slug,
            base,
            branch,
            reuse,
            force,
            no_wait,
            group,
        } => {
            new(
                ctx, &client, &project, slug, base, branch, reuse, force, no_wait, group,
            )
            .await?;
        }
        WorktreeCommand::List { project, group } => {
            list(ctx, &client, project.as_deref(), group.as_deref()).await?;
        }
        WorktreeCommand::Show { worktree } => show(ctx, &client, &worktree).await?,
        WorktreeCommand::Move {
            worktree,
            before,
            after,
        } => move_worktree(ctx, &client, &worktree, before, after).await?,
        WorktreeCommand::Rm { worktree, force } => {
            let id = resolve::worktree(&client, &worktree).await?;
            let warning = client
                .remove_worktree(id, force)
                .await
                .context("remove worktree")?;
            if let Some(text) = warning {
                if ctx.json {
                    json(&serde_json::json!({"removed": id, "kind": "worktree", "warning": text}))?;
                } else {
                    line(&text)?;
                }
            } else {
                removed(ctx, "worktree", &id.to_string())?;
            }
        }
        WorktreeCommand::Recycle {
            worktree,
            undo,
            force,
        } => recycle(ctx, &client, &worktree, undo, force).await?,
        WorktreeCommand::Hints { project } => {
            hints(ctx, &client, project.as_deref()).await?;
        }
        WorktreeCommand::Scan { project } => scan(ctx, &client, &project).await?,
        WorktreeCommand::Attach {
            project,
            paths,
            slug,
            all,
        } => attach(ctx, &client, &project, paths, slug, all).await?,
        WorktreeCommand::Detach { worktree, force } => {
            let id = resolve::worktree(&client, &worktree).await?;
            client
                .detach_worktree(id, force)
                .await
                .context("detach worktree")?;
            if ctx.json {
                json(&Detached { detached: id })?;
            } else {
                line(&format!("detached worktree {id} (files left untouched)"))?;
            }
        }
        WorktreeCommand::Label {
            worktree,
            text,
            clear,
        } => label(ctx, &client, &worktree, &text, clear).await?,
        WorktreeCommand::Group {
            worktree,
            text,
            clear,
        } => set_group(ctx, &client, &worktree, &text, clear).await?,
        WorktreeCommand::Base {
            worktree,
            branch,
            clear,
        } => {
            let id = resolve::worktree(&client, &worktree).await?;
            let base = if clear || branch.is_some() {
                client.set_worktree_base(id, branch.map(Into::into)).await
            } else {
                client.get_worktree_base(id).await
            }
            .context("worktree base")?;
            if ctx.json {
                json(&base)?;
            } else {
                line(&format!("worktree {}", base.worktree))?;
                line(&format!(
                    "tracked base: {}",
                    base.base_branch.as_deref().unwrap_or("(project default)")
                ))?;
                line(&format!(
                    "effective base: {}",
                    base.effective_base.as_deref().unwrap_or("(unavailable)")
                ))?;
            }
        }
        WorktreeCommand::Refresh { worktrees } => {
            let mut ids = Vec::new();
            for text in &worktrees {
                ids.push(resolve::worktree(&client, text).await?);
            }
            client.refresh_worktree_status(ids.clone()).await?;
            if ctx.json {
                json(&Refreshed { refreshed: &ids })?;
            } else {
                line(&format!("refreshing {} worktree(s)", ids.len()))?;
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// `fleet wt label`: sets the label to the words given, or clears it.
async fn label(
    ctx: &Ctx,
    client: &Client,
    worktree: &str,
    text: &[String],
    clear: bool,
) -> Result<()> {
    let id = resolve::worktree(client, worktree).await?;
    // The daemon judges the text (trim, length, characters); an empty one
    // clears, same as `--clear`.
    let change = if clear {
        Change::Reset
    } else {
        Change::Set(text.join(" "))
    };
    let entry = client
        .update_worktree(id, change)
        .await
        .context("label worktree")?;
    if ctx.json {
        return Ok(json(&entry)?);
    }
    let w = &entry.worktree;
    match &w.label {
        Some(label) => line(&format!(
            "worktree {} ({}) is now \"{label}\" (branch {})",
            w.id, w.slug, w.branch
        ))?,
        None => line(&format!(
            "worktree {} ({}) has no label; its title is the branch {}",
            w.id, w.slug, w.branch
        ))?,
    }
    if let Some(diff) = render::diff_detail(entry.status.as_ref()) {
        line(&format!("diff: {diff}"))?;
    }
    Ok(())
}

async fn set_group(
    ctx: &Ctx,
    client: &Client,
    worktree: &str,
    text: &[String],
    clear: bool,
) -> Result<()> {
    let id = resolve::worktree(client, worktree).await?;
    let group = (!clear).then(|| text.join(" "));
    let entry = client
        .set_worktree_group(id, group.clone(), None)
        .await
        .map_err(super::group::unsupported_group_error)
        .context("set worktree group")?;
    if ctx.json {
        return Ok(json(&entry)?);
    }
    let w = &entry.worktree;
    match group {
        Some(label) => line(&format!(
            "worktree {} ({}) is now in group \"{label}\"",
            w.id, w.slug
        ))?,
        None => line(&format!("worktree {} ({}) has no group", w.id, w.slug))?,
    }
    Ok(())
}

async fn recycle(
    ctx: &Ctx,
    client: &Client,
    worktree: &str,
    undo: bool,
    force: bool,
) -> Result<()> {
    let id = resolve::worktree(client, worktree).await?;
    let entry = client
        .recycle_worktree(id, !undo, force)
        .await
        .context("recycle worktree")?;
    if ctx.json {
        json(&entry)?;
    } else if undo {
        line(&format!(
            "worktree {} is no longer recyclable",
            entry.worktree.id
        ))?;
    } else {
        let since = entry
            .worktree
            .recyclable_since
            .map_or_else(String::new, |since| format!(" ({})", ago(since)));
        line(&format!(
            "worktree {} is recyclable{since}",
            entry.worktree.id
        ))?;
    }
    Ok(())
}

async fn hints(ctx: &Ctx, client: &Client, project: Option<&str>) -> Result<()> {
    let project = if let Some(text) = project {
        Some(resolve::project(client, text).await?)
    } else {
        None
    };
    let hints = client
        .worktree_hints(project)
        .await
        .context("worktree hints")?;
    if ctx.json {
        return Ok(json(&hints)?);
    }
    line(&format!("root: {}", hints.root.display()))?;
    line(&format!(
        "complete: {} (observed {})",
        hints.complete,
        crate::out::clock(hints.observed_at)
    ))?;
    let mut table = Table::new(&["PATH", "STATE", "RECYCLED SINCE"]);
    for hint in &hints.worktrees {
        table.row(vec![
            hint.path.display().to_string(),
            hint_state(hint.state).to_owned(),
            hint.recyclable_since.map_or_else(|| "-".to_owned(), ago),
        ]);
    }
    table.print("no fleet-owned worktrees")?;
    Ok(())
}

fn hint_state(state: fleet_protocol::response::WorktreeHintState) -> &'static str {
    use fleet_protocol::response::WorktreeHintState;
    match state {
        WorktreeHintState::Live => "live",
        WorktreeHintState::Recyclable => "recyclable",
        WorktreeHintState::Surplus => "surplus",
        WorktreeHintState::Busy => "busy",
        WorktreeHintState::Failed => "failed",
        WorktreeHintState::Unknown => "unknown",
    }
}

fn creation_kind(kind: CreationKind) -> &'static str {
    match kind {
        CreationKind::Create => "create",
        CreationKind::Attach => "attach",
        CreationKind::Import => "import",
        CreationKind::Reuse => "reuse",
        CreationKind::Unknown => "unknown",
    }
}

#[derive(Serialize)]
struct Detached {
    detached: WorktreeId,
}

#[derive(Serialize)]
struct AttachReport {
    /// Newly tracked.
    attached: Vec<WorktreeEntry>,
    /// Already tracked before this call.
    already_tracked: Vec<WorktreeEntry>,
    failed: Vec<AttachFailure>,
}

#[derive(Serialize)]
struct AttachFailure {
    path: std::path::PathBuf,
    error: String,
}

/// `fleet wt scan`: the explicit, on-demand scan of the project's repository.
async fn scan(ctx: &Ctx, client: &Client, project: &str) -> Result<()> {
    let project = resolve::project(client, project).await?;
    let found = client
        .discover_worktrees(project)
        .await
        .context("scan for worktrees")?;
    if ctx.json {
        return Ok(json(&found)?);
    }
    render::candidates(&found).print(
        "no worktrees found (is the project's local repository set? see `fleet project set-repo`)",
    )?;
    let ok = |c: &WorktreeCandidate| c.tracked.is_none() && !c.prunable && !c.unverified;
    if found.iter().any(ok) {
        note("attach some with `fleet wt attach <project> <path>...`, or all of them with `--all`");
    }
    Ok(())
}

async fn attach(
    ctx: &Ctx,
    client: &Client,
    project: &str,
    paths: Vec<std::path::PathBuf>,
    slug: Option<String>,
    all: bool,
) -> Result<()> {
    let project = resolve::project(client, project).await?;
    let slug = slug
        .map(|slug| parse_attach_worktree_slug(&slug))
        .transpose()?;
    if slug.is_some() && (paths.len() != 1 || all) {
        bail!("--slug names one worktree: give exactly one path (and no --all)");
    }
    // Made absolute here, against this shell's directory: the daemon refuses
    // relative paths. Whether each one exists and is a worktree of the
    // project is the daemon's call, path by path: one bad path is reported
    // beside the others, it does not stop them.
    let mut wanted = Vec::with_capacity(paths.len());
    for path in &paths {
        #[cfg(windows)]
        wanted.push(path.clone());
        #[cfg(not(windows))]
        wanted.push(
            std::path::absolute(path).with_context(|| format!("resolve {}", path.display()))?,
        );
    }
    if all {
        // A fresh scan, now: what the user sees is what gets attached.
        let found = client
            .discover_worktrees(project)
            .await
            .context("scan for worktrees")?;
        wanted.extend(
            found
                .into_iter()
                .filter(|c| c.tracked.is_none() && !c.prunable && !c.unverified)
                .map(|c| c.path),
        );
    }
    let mut seen = std::collections::HashSet::new();
    wanted.retain(|p| seen.insert(p.clone()));

    let results = match (slug, wanted.as_slice()) {
        (Some(slug), [path]) => {
            let outcome = match client.attach_worktree(project, path, Some(slug)).await {
                Ok(entry) => AttachOutcome::Attached(entry),
                Err(fleet_client::ClientError::Daemon(error)) => AttachOutcome::Failed(error),
                Err(other) => return Err(other).context("attach worktree"),
            };
            vec![AttachResult {
                path: path.clone(),
                outcome,
            }]
        }
        _ => client
            .attach_worktrees(project, wanted)
            .await
            .context("attach worktrees")?,
    };

    let mut out = AttachReport {
        attached: Vec::new(),
        already_tracked: Vec::new(),
        failed: Vec::new(),
    };
    for AttachResult { path, outcome } in results {
        match outcome {
            AttachOutcome::Attached(entry) => out.attached.push(entry),
            AttachOutcome::AlreadyAttached(entry) => out.already_tracked.push(entry),
            AttachOutcome::Failed(error) => out.failed.push(AttachFailure {
                path,
                error: error.message,
            }),
        }
    }
    if ctx.json {
        json(&out)?;
    } else {
        for entry in &out.attached {
            let w = &entry.worktree;
            line(&format!(
                "attached worktree {} ({}) on branch {} at {}",
                w.id,
                w.slug,
                w.branch,
                w.path.display()
            ))?;
        }
        for entry in &out.already_tracked {
            let w = &entry.worktree;
            line(&format!(
                "already attached: worktree {} ({}) at {}",
                w.id,
                w.slug,
                w.path.display()
            ))?;
        }
        for f in &out.failed {
            note(&format!(
                "could not attach {}: {}",
                f.path.display(),
                f.error
            ));
        }
        if all && out.attached.is_empty() && out.already_tracked.is_empty() && out.failed.is_empty()
        {
            line("nothing to attach: every worktree the scan found is already tracked")?;
        }
    }
    if !out.failed.is_empty() {
        bail!("{} worktree(s) could not be attached", out.failed.len());
    }
    Ok(())
}

#[derive(Serialize)]
struct Refreshed<'a> {
    refreshed: &'a [WorktreeId],
}

#[expect(
    clippy::too_many_arguments,
    clippy::option_option,
    reason = "mirrors CLI flags, including absent, bare, or named --reuse"
)]
async fn new(
    ctx: &Ctx,
    client: &Client,
    project: &str,
    slug: Option<String>,
    base: Option<String>,
    branch: Option<String>,
    reuse: Option<Option<String>>,
    force: bool,
    no_wait: bool,
    group: Option<String>,
) -> Result<()> {
    if slug.is_some() && reuse.is_some() {
        bail!("--slug cannot be used with --reuse; a reused worktree keeps its slug");
    }
    if no_wait && reuse.is_some() {
        bail!("--no-wait cannot be used with --reuse; reuse waits for the checkout reset");
    }
    if force && !reuse.as_ref().is_some_and(Option::is_some) {
        bail!("--force requires a named worktree with --reuse <WORKTREE>");
    }
    if group.is_some() {
        super::group::require_groups_supported(client)?;
    }
    let project = resolve::project(client, project).await?;

    if let Some(reuse_target) = reuse {
        let create_if_none = reuse_target.is_none();
        let worktree = match reuse_target {
            Some(text) => Some(resolve::worktree(client, &text).await?),
            None => None,
        };
        let entry = client
            .with_timeout(Some(Ctx::LONG_REQUEST))
            .reuse_worktree(ReuseWorktree {
                project,
                worktree,
                base_ref: base.map(Into::into),
                branch: branch.map(Into::into),
                label: None,
                create_if_none,
                force,
            })
            .await
            .context("reuse worktree")?;
        if let WorktreeState::Failed { reason } = &entry.worktree.state {
            bail!("reusing worktree {} failed: {reason}", entry.worktree.id);
        }
        if let Some(group) = group {
            let id = entry.worktree.id;
            let grouped = client
                .set_worktree_group(id, Some(group), None)
                .await
                .map_err(super::group::unsupported_group_error);
            return match grouped {
                Ok(grouped) => report_new(ctx, &grouped),
                Err(error) => bail!("worktree {id} was reused but not grouped: {error:#}"),
            };
        }
        return report_new(ctx, &entry);
    }

    let mut params = CreateWorktree::new(project);
    if let Some(slug) = slug {
        params.slug = Some(parse_worktree_slug(&slug)?);
    }
    params.base_ref = base.map(Into::into);
    params.branch = branch.map(Into::into);
    params.group = group;

    // Subscribe first: the checkout can finish before `create` returns.
    let mut events = if no_wait {
        None
    } else {
        Some(
            client
                .subscribe(
                    SubscriptionFilter {
                        projects: vec![project],
                        topics: Topics {
                            sessions: false,
                            projects: false,
                            worktrees: true,
                            session_rows: false,
                        },
                        ..SubscriptionFilter::default()
                    },
                    None,
                )
                .await?,
        )
    };
    let mut entry = client
        .with_timeout(Some(Ctx::LONG_REQUEST))
        .create_worktree(params)
        .await
        .map_err(super::group::unsupported_group_error)
        .context("create worktree")?;

    if let Some(events) = &mut events {
        let id = entry.worktree.id;
        if matches!(entry.worktree.state, WorktreeState::Creating { .. }) {
            note(&format!("creating worktree {id} ..."));
            entry.worktree = tokio::time::timeout(CHECKOUT_TIMEOUT, async {
                loop {
                    match events.next().await {
                        Some(SubscriptionItem::Event(envelope)) => {
                            if let EventBody::WorktreeUpserted(w) = envelope.body
                                && w.id == id
                                && !matches!(w.state, WorktreeState::Creating { .. })
                            {
                                return Ok(w);
                            }
                        }
                        Some(SubscriptionItem::SnapshotRequired(_)) => {
                            // Missed something: look directly.
                            if let Some(found) = find(client, project, id).await?
                                && !matches!(found.worktree.state, WorktreeState::Creating { .. })
                            {
                                return Ok(found.worktree);
                            }
                        }
                        Some(SubscriptionItem::Deltas(_)) => {}
                        None => bail!("lost the daemon while the worktree was being created"),
                    }
                }
            })
            .await
            .map_err(|_| {
                anyhow!("worktree {id} is still being created after {CHECKOUT_TIMEOUT:?}")
            })??;
        }
    }
    if let WorktreeState::Failed { reason } = &entry.worktree.state {
        let id = entry.worktree.id;
        bail!("creating worktree {id} failed: {reason}. Remove: `fleet wt rm {id}`");
    }
    report_new(ctx, &entry)
}

fn report_new(ctx: &Ctx, entry: &WorktreeEntry) -> Result<()> {
    if ctx.json {
        json(entry)?;
    } else {
        let w = &entry.worktree;
        let reused = w.created_by.as_ref().is_some_and(|created_by| {
            created_by.kind == CreationKind::Reuse && created_by.reused_from.is_some()
        });
        line(&format!(
            "{}worktree {} ({}) {} on branch {} at {}",
            if reused { "reused " } else { "created " },
            w.id,
            w.slug,
            render::worktree_state(&w.state),
            w.branch,
            w.path.display()
        ))?;
        if let Some(diff) = render::diff_detail(entry.status.as_ref()) {
            line(&format!("diff: {diff}"))?;
        }
    }
    Ok(())
}

async fn find(
    client: &Client,
    project: ProjectId,
    id: WorktreeId,
) -> Result<Option<WorktreeEntry>> {
    Ok(client
        .all_worktrees(Some(project))
        .await?
        .into_iter()
        .find(|e| e.worktree.id == id))
}

async fn list(
    ctx: &Ctx,
    client: &Client,
    project: Option<&str>,
    group: Option<&str>,
) -> Result<()> {
    if group.is_some() {
        super::group::require_groups_supported(client)?;
    }
    let project = match project {
        Some(text) => Some(resolve::project(client, text).await?),
        None => None,
    };
    let mut entries = client.all_worktrees(project).await?;
    let projects = client.all_projects().await?;

    let group_ids = group.and_then(|text| text.parse::<fleet_core::WorktreeGroupId>().ok());
    let needs_group_labels = !ctx.json || group.is_some() && group_ids.is_none();
    let mut groups_by_project = if needs_group_labels {
        let project_ids = entries
            .iter()
            .filter(|entry| entry.worktree.group.is_some())
            .map(|entry| entry.worktree.project_id)
            .collect::<std::collections::HashSet<_>>();
        super::group::groups_by_project(client, project_ids.into_iter().collect()).await?
    } else {
        Some(HashMap::new())
    };
    if group.is_some() && groups_by_project.is_none() {
        bail!("{}", super::group::UNSUPPORTED_GROUPS_MESSAGE);
    }
    if let Some(group_text) = group.filter(|_| group_ids.is_none()) {
        let wanted = fleet_core::group::label_key(group_text);
        let matching: std::collections::HashSet<_> = groups_by_project
            .as_ref()
            .into_iter()
            .flat_map(|groups| groups.values())
            .flatten()
            .filter(|entry| fleet_core::group::label_key(entry.group.label.as_str()) == wanted)
            .map(|entry| entry.group.id)
            .collect();
        entries.retain(|entry| {
            entry
                .worktree
                .group
                .is_some_and(|group_id| matching.contains(&group_id))
        });
    } else if let Some(group_id) = group_ids {
        entries.retain(|entry| entry.worktree.group == Some(group_id));
    }
    let project_order: HashMap<ProjectId, (i64, ProjectId)> =
        projects.iter().map(|p| (p.id, p.order_key())).collect();
    entries.sort_by_key(|entry| {
        let worktree = &entry.worktree;
        (
            project_order
                .get(&worktree.project_id)
                .copied()
                .unwrap_or((i64::MAX, worktree.project_id)),
            worktree.order_key(),
        )
    });
    if ctx.json {
        return Ok(json(&entries)?);
    }
    let slugs: HashMap<ProjectId, String> = projects
        .into_iter()
        .map(|p| (p.id, p.slug.to_string()))
        .collect();
    let group_labels: HashMap<_, _> = groups_by_project
        .take()
        .into_iter()
        .flat_map(|groups| groups.into_values().flatten())
        .map(|entry| (entry.group.id, entry.group.label.to_string()))
        .collect();
    let mut table = Table::new(&[
        "ID",
        "SLUG",
        "LABEL",
        "PROJECT",
        "GROUP",
        "BRANCH",
        "BASE",
        "PR",
        "STATE",
        "RECYCLED SINCE",
        "ORIGIN",
        "AHEAD/BEHIND",
        "CHANGES",
        "DIFF",
    ]);
    for WorktreeEntry {
        worktree: w,
        status,
        pull_request,
        ..
    } in &entries
    {
        let branch = status
            .as_ref()
            .and_then(render::status_branch)
            .map_or_else(|| w.branch.to_string(), Cow::into_owned);
        table.row(vec![
            w.id.to_string(),
            w.slug.to_string(),
            w.label
                .as_ref()
                .map_or_else(|| "-".to_owned(), ToString::to_string),
            slugs
                .get(&w.project_id)
                .cloned()
                .unwrap_or_else(|| w.project_id.to_string()),
            w.group
                .and_then(|group| group_labels.get(&group).cloned())
                .unwrap_or_default(),
            branch,
            w.base_branch.as_deref().unwrap_or("(default)").to_owned(),
            render::pull_request_cell(pull_request.as_deref()),
            render::worktree_state(&w.state),
            w.recyclable_since.map_or_else(|| "-".to_owned(), ago),
            if w.origin.is_attached() {
                "attached"
            } else {
                "owned"
            }
            .to_owned(),
            render::sync(status.as_ref()),
            render::dirty(status.as_ref()),
            render::diff_total(status.as_ref()),
        ]);
    }
    table.print("no worktrees (create one with `fleet wt new <project>`)")?;
    Ok(())
}

async fn show(ctx: &Ctx, client: &Client, text: &str) -> Result<()> {
    let (project, selector) = match text.split_once('/') {
        Some((project_text, selector))
            if !text.starts_with(&format!("{}_", WorktreeId::PREFIX)) =>
        {
            match resolve::project(client, project_text).await {
                Ok(project) => (Some(project), selector),
                Err(_) => (None, text),
            }
        }
        _ => (None, text),
    };
    let entries = client
        .all_worktrees(project)
        .await
        .context("list worktrees")?;
    let entry = worktree_from(&entries, selector)?;
    if ctx.json {
        json(entry)?;
        return Ok(());
    }

    let worktree = &entry.worktree;
    let status = entry.status.as_ref();
    line(&format!("worktree {} ({})", worktree.id, worktree.slug))?;
    if let Some(label) = &worktree.label {
        line(&format!("label: {label}"))?;
    }
    line(&format!("project: {}", worktree.project_id))?;
    let branch = status
        .and_then(render::status_branch)
        .map_or_else(|| worktree.branch.to_string(), Cow::into_owned);
    line(&format!("branch: {branch}"))?;
    line(&format!(
        "base: {}",
        worktree
            .base_branch
            .as_deref()
            .unwrap_or("(project default)")
    ))?;
    line(&format!("path: {}", worktree.path.display()))?;
    line(&format!(
        "state: {}; origin: {}",
        render::worktree_state(&worktree.state),
        if worktree.origin.is_attached() {
            "attached"
        } else {
            "owned"
        }
    ))?;
    if let Some(since) = worktree.recyclable_since {
        line(&format!("recyclable since: {}", ago(since)))?;
    }
    if let Some(created_by) = &worktree.created_by {
        line(&format!("creation: {}", creation_kind(created_by.kind)))?;
        if let Some(reused_from) = created_by.reused_from {
            line(&format!("reused from: {reused_from}"))?;
        }
    }
    line(&format!(
        "git status: {}; ahead/behind: {}",
        render::dirty(status),
        render::sync(status)
    ))?;
    match render::diff_detail(status) {
        Some(diff) => line(&format!("diff: {diff}"))?,
        None => line("diff: not available")?,
    }
    for detail in render::pull_request_details(entry.pull_request.as_deref()) {
        line(&detail)?;
    }
    Ok(())
}

/// Resolves a worktree from one already-loaded listing, using the same exact
/// slug, exact label, then unique slug-prefix precedence as `resolve`.
fn worktree_from<'a>(entries: &'a [WorktreeEntry], text: &str) -> Result<&'a WorktreeEntry> {
    if text.starts_with(&format!("{}_", WorktreeId::PREFIX)) {
        let id = resolve::parse_id::<WorktreeId>(text, "worktree")?;
        return entries
            .iter()
            .find(|entry| entry.worktree.id == id)
            .ok_or_else(|| anyhow!("no worktree matches `{text}` (see `fleet wt list`)"));
    }

    for matches in [
        entries
            .iter()
            .filter(|entry| entry.worktree.slug.as_str() == text)
            .collect::<Vec<_>>(),
        entries
            .iter()
            .filter(|entry| {
                entry
                    .worktree
                    .label
                    .as_ref()
                    .is_some_and(|label| label.as_str() == text)
            })
            .collect(),
        entries
            .iter()
            .filter(|entry| entry.worktree.slug.as_str().starts_with(text))
            .collect(),
    ] {
        match matches.as_slice() {
            [] => {}
            [one] => return Ok(one),
            many => {
                let names: Vec<&str> = many
                    .iter()
                    .map(|entry| entry.worktree.slug.as_str())
                    .collect();
                bail!(
                    "`{text}` matches {} worktrees ({}); use a full id or a longer name",
                    many.len(),
                    names.join(", ")
                );
            }
        }
    }
    bail!("no worktree matches `{text}` (see `fleet wt list`)")
}

async fn move_worktree(
    ctx: &Ctx,
    client: &Client,
    worktree: &str,
    before: Option<String>,
    after: Option<String>,
) -> Result<()> {
    let id = resolve::worktree(client, worktree).await?;
    let (anchor, place) = match (before, after) {
        (Some(anchor), None) => (resolve::worktree(client, &anchor).await?, Place::Before),
        (None, Some(anchor)) => (resolve::worktree(client, &anchor).await?, Place::After),
        _ => bail!("choose exactly one of --before or --after"),
    };
    client
        .move_worktree(id, anchor, place)
        .await
        .context("move worktree")?;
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
        line(&format!("moved worktree {id} {relation} {anchor}"))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct MoveResult {
    moved: WorktreeId,
    anchor: WorktreeId,
    place: Place,
}

fn parse_worktree_slug(slug: &str) -> Result<Slug> {
    Slug::parse_reason(slug).map_err(|reason| anyhow!("invalid slug `{slug}`: {reason}"))
}

fn parse_attach_worktree_slug(slug: &str) -> Result<Slug> {
    Slug::try_from(compact_str::CompactString::from(slug))
        .map_err(|err| anyhow!("invalid slug `{slug}`: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_worktree_slug_reports_reason() {
        let syntax_err = parse_worktree_slug("BAD").unwrap_err().to_string();
        assert!(syntax_err.contains("1-64 chars"), "{syntax_err}");

        #[cfg(windows)]
        {
            let err = parse_worktree_slug("con").unwrap_err().to_string();
            assert!(err.contains("Windows reserved device name"), "{err}");
        }
        #[cfg(not(windows))]
        {
            assert_eq!(parse_worktree_slug("con").unwrap().as_str(), "con");
        }

        let attach_syntax_err = parse_attach_worktree_slug("BAD").unwrap_err().to_string();
        assert!(
            attach_syntax_err.contains("1-64 chars"),
            "{attach_syntax_err}"
        );
        assert_eq!(parse_attach_worktree_slug("aux").unwrap().as_str(), "aux");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_attach_tracks_relative_path_beside_refused_unc() {
        use fleet_client::{AddProject as Ap, Paths as Cp, SpawnOptions as Sp};
        use fleet_daemon::server::{Server, ServerOptions as So};
        use fleet_daemon::{DaemonConfig as Dc, DriverRegistry as Dr, config::Paths as Dp};
        use std::{os::windows::process::CommandExt as _, path::PathBuf};
        let tmp = fleet_test_tempdir::tempdir().unwrap();
        let (hm, pg) = (tmp.path(), fleet_protocol::PageRequest::default());
        let (dp, sup) = (Dp::new(hm.join("f")), fleet_proc::Supervisor::new());
        let ci = "init -b main r|-C r -c user.name=a -c user.email=a@b commit --allow-empty -m x";
        for a in ci.split('|').chain(["-C r worktree add -q -b b ../w"]) {
            let mut cm = std::process::Command::new("git");
            cm.args(a.split(' ')).current_dir(hm);
            assert!(cm.creation_flags(0x0800_0000).status().unwrap().success());
        }
        let open = fleet_daemon::test_support::open(dp, Dc::default(), Dr::new(), sup);
        let kn = open.await.unwrap();
        let srv = Server::bind(kn.clone(), So::default()).await.unwrap();
        let (stop, task) = (srv.stop_token(), tokio::spawn(srv.run()));
        let (paths, json, spawn) = (Cp::new(hm.join("f")), true, Sp::default());
        let cl = Client::connect(&paths).await.unwrap();
        let src = fleet_core::model::ProjectSource::Local { path: hm.join("r") };
        let pid = cl.add_project(Ap::new(src)).await.unwrap().id;
        let cwd = std::env::current_dir().unwrap();
        let mut rel: PathBuf = cwd.components().skip(2).map(|_| "..").collect();
        rel.extend(hm.join("w").components().skip(2));
        let same = cwd.components().next() == hm.components().next();
        let ok = if same { rel } else { hm.join("w") };
        let ctx = Ctx { paths, json, spawn };
        let req = vec![ok, r"\\192.0.2.1\s\sec".into(), r"C:\w\sec.".into()];
        let res = attach(&ctx, &cl, &pid.to_string(), req, None, false).await;
        let s = res.unwrap_err().to_string();
        let wts = cl.list_worktrees(Some(pid), pg).await.unwrap();
        assert!(s.contains("2 worktree(s)") && !s.contains("sec") && wts.items.len() == 1);
        let _ = (drop(cl), stop.cancel(), task.await, kn.shutdown().await);
    }
}
