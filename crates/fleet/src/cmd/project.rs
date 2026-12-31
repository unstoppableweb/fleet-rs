//! `fleet project ...`.

use std::path::Path;
use std::process::ExitCode;

use anyhow::{Context as _, Result, anyhow, bail};
use fleet_client::AddProject;
use fleet_core::model::{PrepareStep, ProjectSource, ProjectState};
use fleet_core::order::Place;
use serde::Serialize;

use crate::cli::ProjectCommand;
use crate::ctx::Ctx;
use crate::out::{Table, ago, json, line, note};
use crate::{render, resolve};

pub(crate) async fn run(ctx: &Ctx, command: ProjectCommand) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        ProjectCommand::Add {
            source,
            name,
            branch,
            background,
            seed_from,
        } => {
            let source = project_source(&source)?;
            if seed_from.is_some() {
                if !matches!(source, ProjectSource::Remote { .. }) {
                    bail!(
                        "--seed-from only applies to a URL; a local repository is mirrored directly"
                    );
                }
                if !client.can_seed_projects() {
                    note(
                        "this daemon predates --seed-from; the mirror will be cloned from the URL",
                    );
                }
            }
            let mut params = AddProject::new(source);
            params.name = name.map(Into::into);
            params.default_branch = branch.map(Into::into);
            params.background = background;
            params.seed_from.clone_from(&seed_from);
            let client = if background {
                client
            } else {
                client.with_timeout(Some(Ctx::LONG_REQUEST))
            };
            let project = client.add_project(params).await.context("add project")?;
            if ctx.json {
                json(&project)?;
            } else if !project.is_ready() {
                line(&format!(
                    "added project {} ({}) from {}; its mirror is being prepared ({})",
                    project.id,
                    project.slug,
                    render::source(&project.source),
                    state(&project.state)
                ))?;
                if let ProjectState::Preparing {
                    note: Some(why), ..
                } = &project.state
                {
                    note(why);
                }
            } else {
                if seed_from.is_some() && project.local_repo.is_none() {
                    note("the local clone could not be used; the mirror was cloned from the URL");
                }
                line(&format!(
                    "added project {} ({}) from {}",
                    project.id,
                    project.slug,
                    render::source(&project.source)
                ))?;
                // Nothing was scanned: the user's own worktrees are only
                // looked for when asked.
                if project.local_repo.is_some() {
                    line(&format!(
                        "to track worktrees you already have, run `fleet wt scan {}`",
                        project.slug
                    ))?;
                }
            }
        }
        ProjectCommand::Retry { project, branch } => {
            let id = resolve::project(&client, &project).await?;
            if branch.is_some() && !client.can_retry_with_branch() {
                anyhow::bail!(
                    "this older daemon cannot change the branch of a retry; it works after the \
                     person restarts Fleet"
                );
            }
            let retried = client
                .retry_project_with(id, branch.map(Into::into))
                .await
                .context("retry project")?;
            if ctx.json {
                json(&retried)?;
            } else {
                line(&format!(
                    "project {} ({}) is being prepared again; watch it with `fleet project list`",
                    retried.id, retried.slug
                ))?;
            }
        }
        ProjectCommand::List => {
            let mut projects = client.all_projects().await?;
            projects.sort_by_key(fleet_core::model::Project::order_key);
            if ctx.json {
                json(&projects)?;
            } else {
                let mut table =
                    Table::new(&["ID", "SLUG", "NAME", "BRANCH", "SOURCE", "STATE", "ADDED"]);
                for p in &projects {
                    table.row(vec![
                        p.id.to_string(),
                        p.slug.to_string(),
                        p.name.to_string(),
                        if p.default_branch.is_empty() {
                            "-".to_owned()
                        } else {
                            p.default_branch.to_string()
                        },
                        render::source(&p.source),
                        state(&p.state),
                        ago(p.created_at),
                    ]);
                }
                table.print("no projects (add one with `fleet project add <path-or-url>`)")?;
            }
        }
        ProjectCommand::Set {
            project,
            source,
            allow_unrelated_history,
            warm_pool,
            reuse_keep,
            reuse_keep_clear,
        } => {
            let policy_update = warm_pool.is_some() || !reuse_keep.is_empty() || reuse_keep_clear;
            let id = resolve::project(&client, &project).await?;
            let current = if policy_update {
                Some(
                    client
                        .all_projects()
                        .await?
                        .into_iter()
                        .find(|candidate| candidate.id == id)
                        .ok_or_else(|| anyhow!("project {project:?} is no longer available"))?,
                )
            } else {
                None
            };
            let reuse = current
                .as_ref()
                .map(|project| {
                    let mut reuse = project.reuse.clone();
                    if let Some(warm_pool) = &warm_pool {
                        reuse.warm_pool = parse_warm_pool(warm_pool)?;
                    }
                    if reuse_keep_clear {
                        reuse.keep.clear();
                    } else if !reuse_keep.is_empty() {
                        reuse.keep = reuse_keep.iter().cloned().map(Into::into).collect();
                    }
                    Ok::<_, anyhow::Error>(reuse)
                })
                .transpose()?;
            let has_source = source.is_some();
            let updated = match (source, reuse) {
                (Some(source), Some(reuse)) => client
                    .with_timeout(Some(Ctx::LONG_REQUEST))
                    .set_project_source_with_options(
                        id,
                        source,
                        Some(reuse),
                        allow_unrelated_history,
                    )
                    .await
                    .context("set project source and reuse policy")?,
                (Some(source), None) => client
                    .with_timeout(Some(Ctx::LONG_REQUEST))
                    .set_project_source_with_options(id, source, None, allow_unrelated_history)
                    .await
                    .context("set project source")?,
                (None, Some(reuse)) => client
                    .update_project(id, None, Some(reuse))
                    .await
                    .context("set project reuse policy")?,
                (None, None) => bail!("provide at least one of --source or a reuse policy flag"),
            };
            if allow_unrelated_history {
                note(
                    "Fleet did not rebase or merge existing worktrees. Do not push old worktree \
                     branches to the new source. Fleet reports zero \
                     committed changes when the diff base has no shared history. Reapply your \
                     commits as patches on a new worktree.",
                );
            }
            if ctx.json {
                json(&updated)?;
            } else {
                if has_source {
                    line(&format!(
                        "project {} source: {}",
                        updated.slug,
                        render::source(&updated.source)
                    ))?;
                }
                if policy_update {
                    let warm_pool = updated
                        .reuse
                        .warm_pool
                        .map_or_else(|| "unlimited".to_owned(), |size| size.to_string());
                    let keep = if updated.reuse.keep.is_empty() {
                        "none".to_owned()
                    } else {
                        updated
                            .reuse
                            .keep
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    line(&format!(
                        "project {} reuse policy: warm pool {warm_pool}; keep {keep}",
                        updated.slug
                    ))?;
                }
            }
        }
        ProjectCommand::Move {
            project,
            before,
            after,
        } => move_project(ctx, &client, &project, before, after).await?,
        ProjectCommand::SetRepo { project, path } => {
            let id = resolve::project(&client, &project).await?;
            // Resolved here, against this shell's directory: the daemon refuses
            // relative paths (and `canonicalize` also checks the path exists).
            #[cfg(windows)]
            super::check_cli_path(&path)?;
            let path = std::fs::canonicalize(&path)
                .with_context(|| format!("resolve {}", path.display()))?;
            let updated = client
                .update_project(id, Some(path), None)
                .await
                .context("set project repository")?;
            if ctx.json {
                json(&updated)?;
            } else {
                line(&format!(
                    "project {} now uses {} for existing worktrees (see `fleet wt scan {}`)",
                    updated.slug,
                    updated
                        .local_repo
                        .as_deref()
                        .map_or_else(String::new, |p| p.display().to_string()),
                    updated.slug
                ))?;
            }
        }
        ProjectCommand::Plugins { project, toggles } => {
            super::plugin::project(ctx, &client, &project, toggles).await?;
        }
        ProjectCommand::Rm { project, force } => {
            let id = resolve::project(&client, &project).await?;
            client
                .remove_project(id, force)
                .await
                .context("remove project")?;
            removed(ctx, "project", &id.to_string())?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn move_project(
    ctx: &Ctx,
    client: &fleet_client::Client,
    project: &str,
    before: Option<String>,
    after: Option<String>,
) -> Result<()> {
    let id = resolve::project(client, project).await?;
    let (anchor, place) = match (before, after) {
        (Some(anchor), None) => (resolve::project(client, &anchor).await?, Place::Before),
        (None, Some(anchor)) => (resolve::project(client, &anchor).await?, Place::After),
        _ => bail!("choose exactly one of --before or --after"),
    };
    client
        .move_project(id, anchor, place)
        .await
        .context("move project")?;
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
        line(&format!("moved project {id} {relation} {anchor}"))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct MoveResult {
    moved: fleet_core::ProjectId,
    anchor: fleet_core::ProjectId,
    place: Place,
}

/// `ready`, `preparing (queued)` or `failed: <reason>`.
fn state(state: &ProjectState) -> String {
    match state {
        ProjectState::Ready => "ready".to_owned(),
        ProjectState::Preparing { step, .. } => match step {
            PrepareStep::Queued => "preparing (queued)".to_owned(),
            PrepareStep::Cloning => "preparing (cloning)".to_owned(),
            PrepareStep::Seeding => "preparing (seeding from a local clone)".to_owned(),
            PrepareStep::Other => "preparing".to_owned(),
        },
        ProjectState::Failed { reason } => format!("failed: {}", reason.trim()),
        ProjectState::Unknown => "unknown".to_owned(),
    }
}

fn parse_warm_pool(value: &str) -> Result<Option<u32>> {
    if value == "none" {
        return Ok(None);
    }
    value.parse::<u32>().map(Some).map_err(|_| {
        anyhow!("invalid --warm-pool value {value:?}; use a nonnegative integer or `none`")
    })
}

#[derive(Serialize)]
struct Removed<'a> {
    removed: &'a str,
    kind: &'a str,
}

/// Reports a removal in the requested format.
pub(super) fn removed(ctx: &Ctx, kind: &str, id: &str) -> std::io::Result<()> {
    if ctx.json {
        json(&Removed { removed: id, kind })
    } else {
        line(&format!("removed {kind} {id}"))
    }
}

/// An existing local path is mirrored in place; anything URL-shaped is
/// cloned.
fn project_source(arg: &str) -> Result<ProjectSource> {
    let path = Path::new(arg);
    #[cfg(windows)]
    {
        let b = arg.as_bytes();
        let loc = (b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':')
            || arg.starts_with(r"\\")
            || arg.starts_with("//");
        if loc || !(arg.contains("://") || arg.contains('@') && arg.contains(':')) {
            super::check_cli_path(path)?;
        }
    }
    if path.exists() {
        let path = std::fs::canonicalize(path).with_context(|| format!("resolve {arg}"))?;
        return Ok(ProjectSource::Local { path });
    }
    let scp_like = arg.contains('@') && arg.contains(':');
    if arg.contains("://") || scp_like {
        return Ok(ProjectSource::Remote {
            url: arg.to_owned(),
        });
    }
    // The text does not repeat the argument: it can hold a key.
    bail!("the source is neither an existing path nor a git URL")
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    use super::super::cli_abs;
    use super::*;

    #[test]
    fn existing_paths_are_local_and_canonical() {
        let dir = tempfile::tempdir().unwrap();
        let source = project_source(dir.path().to_str().unwrap()).unwrap();
        let ProjectSource::Local { path } = source else {
            panic!("expected a local source");
        };
        assert_eq!(path, std::fs::canonicalize(dir.path()).unwrap());
    }

    #[test]
    fn urls_are_remote() {
        for url in [
            "https://example.com/a/b.git",
            "git@example.com:a/b.git",
            "file:///x/y",
        ] {
            assert!(matches!(
                project_source(url).unwrap(),
                ProjectSource::Remote { .. }
            ));
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_project_source_refuses_dotted_local_path_and_keeps_urls() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        assert!(project_source(&format!("{}.", repo.display())).is_err());
        for bad in [r"\\server\share", "C://foo", r"C:\w\CON"] {
            let e = project_source(bad).unwrap_err().to_string();
            assert!(["server", "foo", "CON"].iter().all(|s| !e.contains(s)));
        }
        for raw in [r"\\s\sh", "https://tok@h/r", r"C:\w\r.", r"C:\w\r "] {
            let s = cli_abs(raw.as_ref()).unwrap_err().to_string();
            assert!(["tok", r"\s\", r"\r"].iter().all(|k| !s.contains(k)), "{s}");
        }
        for u in ["https://host./r.git", "git@host.:org/r.git"] {
            let r = project_source(u).unwrap();
            assert!(matches!(r, ProjectSource::Remote { .. }));
        }
    }

    #[test]
    fn anything_else_is_an_error() {
        assert!(project_source("definitely/not/here").is_err());
        #[cfg(not(windows))]
        assert!(cli_abs("/tmp/a@b:1.".as_ref()).is_ok_and(|p| p.as_os_str() == "/tmp/a@b:1."));
        let error = project_source("made-up-key@h/r").unwrap_err();
        assert!(!error.to_string().contains("made-up-key"));
    }
}
