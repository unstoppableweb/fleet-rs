//! `fleet group ...`.

use std::collections::HashMap;
use std::path::Path;
use std::process::ExitCode;
use std::str::FromStr as _;

use anyhow::{Context as _, Result, anyhow, bail};
use fleet_client::{Client, ClientError, UpdateWorktreeGroup};
use fleet_core::group::{GroupColor, TopBlock, WorktreeGroup, label_key};
use fleet_core::model::Project;
use fleet_core::order::Place;
use fleet_core::{ProjectId, WorktreeGroupId, WorktreeId};
use fleet_protocol::response::WorktreeGroupEntry;
use futures::StreamExt as _;
use serde::Serialize;

use crate::cli::GroupCommand;
use crate::ctx::Ctx;
use crate::out::{Table, json, line};
use crate::resolve;

pub(super) const UNSUPPORTED_GROUPS_MESSAGE: &str =
    "this older daemon does not support worktree groups; they work after the person restarts Fleet";

pub(crate) async fn run(ctx: &Ctx, command: GroupCommand) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        GroupCommand::List { project } => list(ctx, &client, project.as_deref()).await?,
        GroupCommand::Set {
            label,
            project,
            color,
            retain,
            no_retain,
            rename,
        } => {
            set(
                ctx,
                &client,
                &label,
                project.as_deref(),
                color.as_deref(),
                retain,
                no_retain,
                rename,
            )
            .await?;
        }
        GroupCommand::Rm {
            label,
            project,
            ungroup,
        } => remove(ctx, &client, &label, project.as_deref(), ungroup).await?,
        GroupCommand::Move {
            label,
            before,
            after,
            project,
        } => {
            move_group(
                ctx,
                &client,
                &label,
                before.as_deref(),
                after.as_deref(),
                project.as_deref(),
            )
            .await?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Resolves an explicit project, then the project containing the current
/// directory, then the only project. `None` means the caller may use all
/// projects (the group list command) or should ask for `--project`.
async fn project_scope(
    client: &Client,
    explicit: Option<&str>,
) -> Result<(Vec<Project>, Option<ProjectId>)> {
    let projects = client.all_projects().await.context("list projects")?;
    if let Some(text) = explicit {
        return Ok((projects, Some(resolve::project(client, text).await?)));
    }

    let current_project = if projects.is_empty() {
        None
    } else if let Ok(current_dir) = std::env::current_dir() {
        client
            .all_worktrees(None)
            .await
            .context("list worktrees")?
            .iter()
            .filter(|entry| current_dir.starts_with(&entry.worktree.path))
            .max_by_key(|entry| path_depth(&entry.worktree.path))
            .map(|entry| entry.worktree.project_id)
    } else {
        None
    };
    let project = current_project.or(match projects.as_slice() {
        [only] => Some(only.id),
        _ => None,
    });
    Ok((projects, project))
}

fn path_depth(path: &Path) -> usize {
    path.components().count()
}

fn required_project(project: Option<ProjectId>) -> Result<ProjectId> {
    project.ok_or_else(|| anyhow!("could not determine the project; pass --project <PROJECT>"))
}

async fn list(ctx: &Ctx, client: &Client, project: Option<&str>) -> Result<()> {
    let (mut all_projects, selected) = project_scope(client, project).await?;
    all_projects.sort_by_key(Project::order_key);
    let list_all = selected.is_none();
    let projects: Vec<_> = if let Some(project) = selected {
        all_projects
            .iter()
            .find(|candidate| candidate.id == project)
            .cloned()
            .into_iter()
            .collect()
    } else {
        all_projects.clone()
    };
    let groups = groups_by_project(client, projects.iter().map(|project| project.id).collect())
        .await?
        .ok_or_else(|| anyhow!(UNSUPPORTED_GROUPS_MESSAGE))?;

    let rows: Vec<_> = projects
        .iter()
        .flat_map(|project| {
            groups
                .get(&project.id)
                .into_iter()
                .flatten()
                .map(|entry| GroupListRow {
                    project: project.id,
                    group: entry.group.clone(),
                    worktrees: entry.worktrees,
                })
        })
        .collect();
    if ctx.json {
        return Ok(json(&rows)?);
    }

    let slugs: HashMap<_, _> = projects
        .iter()
        .map(|project| (project.id, project.slug.to_string()))
        .collect();
    if list_all {
        let mut table = Table::new(&["PROJECT", "LABEL", "COLOR", "RETAIN", "WORKTREES", "ID"]);
        for row in &rows {
            table.row(vec![
                slugs
                    .get(&row.project)
                    .cloned()
                    .unwrap_or_else(|| row.project.to_string()),
                row.group.label.to_string(),
                row.group.color.name().to_owned(),
                row.group.retain.to_string(),
                row.worktrees.to_string(),
                row.group.id.to_string(),
            ]);
        }
        table.print("no worktree groups")?;
    } else {
        let mut table = Table::new(&["LABEL", "COLOR", "RETAIN", "WORKTREES", "ID"]);
        for row in &rows {
            table.row(vec![
                row.group.label.to_string(),
                row.group.color.name().to_owned(),
                row.group.retain.to_string(),
                row.worktrees.to_string(),
                row.group.id.to_string(),
            ]);
        }
        table.print("no worktree groups")?;
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct GroupListRow {
    project: ProjectId,
    group: WorktreeGroup,
    worktrees: u32,
}

/// Looks up groups for a set of projects with no more than eight requests in
/// flight. `None` means the daemon does not advertise or serve the feature.
pub(super) async fn groups_by_project(
    client: &Client,
    projects: Vec<ProjectId>,
) -> Result<Option<HashMap<ProjectId, Vec<WorktreeGroupEntry>>>> {
    if projects.is_empty() {
        return Ok(Some(HashMap::new()));
    }
    let results = futures::stream::iter(projects)
        .map(|project| async move { (project, client.list_worktree_groups(project).await) })
        .buffer_unordered(8)
        .collect::<Vec<_>>()
        .await;
    let mut groups = HashMap::with_capacity(results.len());
    let mut unsupported = false;
    for (project, result) in results {
        match result {
            Ok(entries) => {
                groups.insert(project, entries);
            }
            Err(ClientError::Unsupported { .. }) => unsupported = true,
            Err(error) => return Err(error).context("list worktree groups"),
        }
    }
    if unsupported {
        Ok(None)
    } else {
        Ok(Some(groups))
    }
}

pub(super) fn require_groups_supported(client: &Client) -> Result<()> {
    if !client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::WORKTREE_GROUPS)
    {
        bail!(UNSUPPORTED_GROUPS_MESSAGE);
    }
    Ok(())
}

pub(super) fn unsupported_group_error(error: ClientError) -> anyhow::Error {
    match error {
        ClientError::Unsupported { .. } => anyhow!(UNSUPPORTED_GROUPS_MESSAGE),
        error => anyhow::Error::new(error),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "keeps the group set command fields explicit at its call site"
)]
async fn set(
    ctx: &Ctx,
    client: &Client,
    label: &str,
    project: Option<&str>,
    color: Option<&str>,
    retain: bool,
    no_retain: bool,
    rename: Option<String>,
) -> Result<()> {
    let (_, project) = project_scope(client, project).await?;
    let project = required_project(project)?;
    let color = color.map(parse_color).transpose()?;
    let retain = if retain {
        Some(true)
    } else if no_retain {
        Some(false)
    } else {
        None
    };
    let group = client
        .update_worktree_group(UpdateWorktreeGroup {
            project,
            group: label.to_owned(),
            label: rename,
            color,
            retain,
        })
        .await
        .map_err(unsupported_group_error)
        .context("update worktree group")?;
    if ctx.json {
        json(&group)?;
    } else {
        line(&format!(
            "worktree group \"{}\" is {} ({}, {})",
            group.label,
            group.id,
            group.color.name(),
            if group.retain {
                "retained"
            } else {
                "not retained"
            }
        ))?;
    }
    Ok(())
}

fn parse_color(text: &str) -> Result<GroupColor> {
    GroupColor::from_str(text).map_err(|_| {
        let palette = GroupColor::PALETTE
            .iter()
            .map(|color| color.name())
            .collect::<Vec<_>>()
            .join(", ");
        anyhow!("unknown group color `{text}`; choose one of: {palette}")
    })
}

async fn remove(
    ctx: &Ctx,
    client: &Client,
    label: &str,
    project: Option<&str>,
    ungroup: bool,
) -> Result<()> {
    let (_, project) = project_scope(client, project).await?;
    let project = required_project(project)?;
    client
        .remove_worktree_group(project, label.to_owned(), ungroup)
        .await
        .map_err(unsupported_group_error)
        .context("remove worktree group")?;
    let result = GroupRemoved {
        project,
        removed: label,
        ungroup,
    };
    if ctx.json {
        json(&result)?;
    } else {
        line(&format!("removed worktree group \"{label}\""))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct GroupRemoved<'a> {
    project: ProjectId,
    removed: &'a str,
    ungroup: bool,
}

async fn move_group(
    ctx: &Ctx,
    client: &Client,
    label: &str,
    before: Option<&str>,
    after: Option<&str>,
    project: Option<&str>,
) -> Result<()> {
    let (_, project) = project_scope(client, project).await?;
    let project = required_project(project)?;
    let groups = group_entries(client, project).await?;
    let id = resolve_group(&groups, label)?;
    let (anchor_text, place) = match (before, after) {
        (Some(anchor), None) => (anchor, Place::Before),
        (None, Some(anchor)) => (anchor, Place::After),
        _ => bail!("choose exactly one of --before or --after"),
    };
    let anchor = resolve_anchor(client, project, &groups, anchor_text).await?;
    client
        .move_worktree_group(id, anchor, place)
        .await
        .map_err(unsupported_group_error)
        .context("move worktree group")?;
    let result = GroupMoveResult {
        moved: id,
        anchor,
        place,
    };
    if ctx.json {
        json(&result)?;
    } else {
        let relation = match place {
            Place::Before => "before",
            Place::After => "after",
        };
        let anchor = match anchor {
            TopBlock::Group(id) => format!("group {id}"),
            TopBlock::Worktree(id) => format!("worktree {id}"),
        };
        line(&format!("moved group {id} {relation} {anchor}"))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct GroupMoveResult {
    moved: WorktreeGroupId,
    anchor: TopBlock,
    place: Place,
}

async fn group_entries(client: &Client, project: ProjectId) -> Result<Vec<WorktreeGroupEntry>> {
    client
        .list_worktree_groups(project)
        .await
        .map_err(unsupported_group_error)
        .context("list worktree groups")
}

fn resolve_group(groups: &[WorktreeGroupEntry], text: &str) -> Result<WorktreeGroupId> {
    if let Ok(id) = text.parse::<WorktreeGroupId>() {
        return groups
            .iter()
            .find(|entry| entry.group.id == id)
            .map(|entry| entry.group.id)
            .ok_or_else(|| anyhow!("no worktree group matches `{text}`"));
    }
    let key = label_key(text);
    groups
        .iter()
        .find(|entry| label_key(entry.group.label.as_str()) == key)
        .map(|entry| entry.group.id)
        .ok_or_else(|| anyhow!("no worktree group matches `{text}`"))
}

async fn resolve_anchor(
    client: &Client,
    project: ProjectId,
    groups: &[WorktreeGroupEntry],
    text: &str,
) -> Result<TopBlock> {
    if let Ok(id) = text.parse::<WorktreeId>() {
        let worktrees = client
            .all_worktrees(Some(project))
            .await
            .context("list worktrees")?;
        let entry = worktrees
            .iter()
            .find(|entry| entry.worktree.id == id)
            .ok_or_else(|| anyhow!("no worktree `{id}` in this project"))?;
        if entry.worktree.group.is_some() {
            bail!("worktree `{id}` is grouped and cannot anchor a group move");
        }
        return Ok(TopBlock::Worktree(id));
    }
    if let Ok(id) = text.parse::<WorktreeGroupId>() {
        return groups
            .iter()
            .find(|entry| entry.group.id == id)
            .map(|_| TopBlock::Group(id))
            .ok_or_else(|| anyhow!("no worktree group `{id}` in this project"));
    }

    let group = groups
        .iter()
        .find(|entry| label_key(entry.group.label.as_str()) == label_key(text))
        .map(|entry| entry.group.id);
    let worktrees = client
        .all_worktrees(Some(project))
        .await
        .context("list worktrees")?;
    let matching_worktrees: Vec<_> = worktrees
        .iter()
        .filter(|entry| {
            entry.worktree.slug.as_str() == text
                || entry
                    .worktree
                    .label
                    .as_ref()
                    .is_some_and(|label| label.as_str() == text)
        })
        .collect();

    if group.is_some() && !matching_worktrees.is_empty() {
        bail!("`{text}` matches both a group and a worktree in this project; use an id");
    }
    if let Some(id) = group {
        return Ok(TopBlock::Group(id));
    }
    match matching_worktrees.as_slice() {
        [entry] if entry.worktree.group.is_none() => Ok(TopBlock::Worktree(entry.worktree.id)),
        [entry] => bail!(
            "worktree `{}` is grouped and cannot anchor a group move",
            entry.worktree.id
        ),
        [] => bail!("no group or worktree matches `{text}` in this project"),
        many => {
            let ids = many
                .iter()
                .map(|entry| entry.worktree.id.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            bail!("`{text}` matches multiple worktrees ({ids}); use a full id")
        }
    }
}
