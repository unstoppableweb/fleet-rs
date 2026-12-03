//! Turning what the user typed into ids: full ids pass through, and projects
//! and worktrees may also be named by slug.

use std::fmt::Display;
use std::str::FromStr;

use anyhow::{Context as _, Result, bail};
use fleet_client::Client;
use fleet_core::{ProjectId, WorktreeId, WorktreeLabel};

/// Parses a full id, with a friendly error.
pub(crate) fn parse_id<T>(text: &str, what: &str) -> Result<T>
where
    T: FromStr,
    T::Err: Display,
{
    text.parse::<T>()
        .map_err(|e| anyhow::anyhow!("invalid {what} id `{text}`: {e}"))
}

/// A project by id, slug, name, or unique slug prefix.
pub(crate) async fn project(client: &Client, text: &str) -> Result<ProjectId> {
    if text.starts_with(&format!("{}_", ProjectId::PREFIX)) {
        return parse_id(text, "project");
    }
    let projects = client.all_projects().await.context("list projects")?;
    pick(
        text,
        "project",
        "fleet project list",
        &projects,
        |p| p.slug.as_str(),
        |p| Some(p.name.as_str()),
        |p| p.id,
    )
}

/// A worktree by id, slug, exact label, `<project>/<slug or label>`, or
/// unique slug prefix. Listing the worktrees is the cost either way, so a
/// label is free to accept; an exact one that two worktrees share is
/// refused as ambiguous, like a shared name.
pub(crate) async fn worktree(client: &Client, text: &str) -> Result<WorktreeId> {
    if text.starts_with(&format!("{}_", WorktreeId::PREFIX)) {
        return parse_id(text, "worktree");
    }
    // A label may hold a `/`, so a leading part that names no project is
    // part of the label, not a scope.
    let (scope, slug) = match text.split_once('/') {
        Some((project_text, slug)) => match project(client, project_text).await {
            Ok(id) => (Some(id), slug),
            Err(_) => (None, text),
        },
        None => (None, text),
    };
    let worktrees = client
        .all_worktrees(scope)
        .await
        .context("list worktrees")?;
    pick(
        slug,
        "worktree",
        "fleet wt list",
        &worktrees,
        |w| w.worktree.slug.as_str(),
        |w| w.worktree.label.as_ref().map(WorktreeLabel::as_str),
        |w| w.worktree.id,
    )
}

/// Exact slug, else exact name, else unique slug prefix.
fn pick<T, Id: Copy>(
    text: &str,
    what: &str,
    list_cmd: &str,
    items: &[T],
    slug: impl Fn(&T) -> &str,
    name: impl Fn(&T) -> Option<&str>,
    id: impl Fn(&T) -> Id,
) -> Result<Id> {
    // An empty name is a prefix of every slug: without this, `<project>/`
    // would pick a project's only worktree.
    if text.is_empty() {
        bail!("no {what} named (see `{list_cmd}`)");
    }
    for matches in [
        items.iter().filter(|i| slug(i) == text).collect::<Vec<_>>(),
        items
            .iter()
            .filter(|i| name(i) == Some(text))
            .collect::<Vec<_>>(),
        items
            .iter()
            .filter(|i| slug(i).starts_with(text))
            .collect::<Vec<_>>(),
    ] {
        match matches.as_slice() {
            [] => {}
            [one] => return Ok(id(one)),
            many => {
                let names: Vec<&str> = many.iter().map(|i| slug(i)).collect();
                bail!(
                    "`{text}` matches {} {what}s ({}); use a full id or a longer name",
                    many.len(),
                    names.join(", ")
                );
            }
        }
    }
    bail!("no {what} matches `{text}` (see `{list_cmd}`)")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn items() -> Vec<(&'static str, &'static str, u32)> {
        vec![
            ("alpha-1111", "Alpha", 1),
            ("alpha-2222", "Alpha two", 2),
            ("beta-3333", "Beta", 3),
        ]
    }

    fn resolve(text: &str) -> Result<u32> {
        pick(
            text,
            "project",
            "list",
            &items(),
            |i| i.0,
            |i| Some(i.1),
            |i| i.2,
        )
    }

    #[test]
    fn exact_slug_wins() {
        assert_eq!(resolve("beta-3333").unwrap(), 3);
    }

    #[test]
    fn name_matches_when_no_slug_does() {
        assert_eq!(resolve("Beta").unwrap(), 3);
    }

    #[test]
    fn unique_prefix_matches() {
        assert_eq!(resolve("be").unwrap(), 3);
    }

    #[test]
    fn ambiguous_prefix_lists_candidates() {
        let error = resolve("alpha").unwrap_err().to_string();
        assert!(
            error.contains("alpha-1111") && error.contains("alpha-2222"),
            "{error}"
        );
    }

    #[test]
    fn unknown_names_point_at_the_list_command() {
        let error = resolve("zeta").unwrap_err().to_string();
        assert!(
            error.contains("no project matches `zeta`") && error.contains("list"),
            "{error}"
        );
    }

    #[test]
    fn ids_parse_with_a_friendly_error() {
        assert!(parse_id::<ProjectId>(&ProjectId::new().to_string(), "project").is_ok());
        let error = parse_id::<ProjectId>("wt_nope", "project")
            .unwrap_err()
            .to_string();
        assert!(error.contains("invalid project id `wt_nope`"), "{error}");
    }
}
