//! Read-only views exposed as MCP resources (`fleet://…`).
//!
//! The same data as the query tools, for hosts that attach resources to a
//! conversation instead of calling tools. Every resource is bounded exactly
//! like its tool counterpart.

use rmcp::model::{Resource, ResourceTemplate};

use crate::error::ToolError;

const PROJECTS: &str = "fleet://projects";
const STATUS: &str = "fleet://status";
const SESSIONS: &str = "fleet://sessions";

/// A parsed `fleet://` resource URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResourceUri {
    Status,
    Projects,
    /// Worktrees of a project (`fleet://projects/{project}/worktrees`).
    Worktrees(String),
    Sessions,
    Session(String),
    /// Latest transcript page (`fleet://sessions/{session}/transcript`).
    Transcript(String),
}

impl ResourceUri {
    pub(crate) fn parse(uri: &str) -> Result<Self, ToolError> {
        let unknown = || {
            ToolError::invalid(format!(
                "unknown resource `{uri}`; see resources/list and resources/templates/list"
            ))
        };
        let rest = uri.strip_prefix("fleet://").ok_or_else(unknown)?;
        let parts: Vec<&str> = rest.split('/').collect();
        match parts.as_slice() {
            ["status"] => Ok(Self::Status),
            ["projects"] => Ok(Self::Projects),
            ["projects", id, "worktrees"] if !id.is_empty() => {
                Ok(Self::Worktrees((*id).to_owned()))
            }
            ["sessions"] => Ok(Self::Sessions),
            ["sessions", id] if !id.is_empty() => Ok(Self::Session((*id).to_owned())),
            ["sessions", id, "transcript"] if !id.is_empty() => {
                Ok(Self::Transcript((*id).to_owned()))
            }
            _ => Err(unknown()),
        }
    }
}

fn json(resource: Resource, description: &str) -> Resource {
    resource
        .with_description(description)
        .with_mime_type("application/json")
}

/// The fixed resources.
pub(crate) fn resources() -> Vec<Resource> {
    vec![
        json(
            Resource::new(STATUS, "status"),
            "Daemon health and counters.",
        ),
        json(
            Resource::new(PROJECTS, "projects"),
            "Registered projects (first page).",
        ),
        json(
            Resource::new(SESSIONS, "sessions"),
            "Sessions, most recently created first (first page).",
        ),
    ]
}

/// The parameterized resources.
pub(crate) fn templates() -> Vec<ResourceTemplate> {
    let t = |uri: &str, name: &str, description: &str| {
        ResourceTemplate::new(uri, name)
            .with_description(description)
            .with_mime_type("application/json")
    };
    vec![
        t(
            "fleet://projects/{project}/worktrees",
            "project-worktrees",
            "Worktrees of a project with git status (first page).",
        ),
        t(
            "fleet://sessions/{session}",
            "session",
            "One session: state, harness, model, cwd, pending approvals.",
        ),
        t(
            "fleet://sessions/{session}/transcript",
            "session-transcript",
            "The latest transcript items of a session, newest last, truncated.",
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_uris_parse() {
        assert_eq!(
            ResourceUri::parse("fleet://status").unwrap(),
            ResourceUri::Status
        );
        assert_eq!(
            ResourceUri::parse("fleet://projects").unwrap(),
            ResourceUri::Projects
        );
        assert_eq!(
            ResourceUri::parse("fleet://sessions").unwrap(),
            ResourceUri::Sessions
        );
        assert_eq!(
            ResourceUri::parse("fleet://sessions/ses_x").unwrap(),
            ResourceUri::Session("ses_x".into())
        );
        assert_eq!(
            ResourceUri::parse("fleet://sessions/ses_x/transcript").unwrap(),
            ResourceUri::Transcript("ses_x".into())
        );
        assert_eq!(
            ResourceUri::parse("fleet://projects/prj_x/worktrees").unwrap(),
            ResourceUri::Worktrees("prj_x".into())
        );
    }

    #[test]
    fn unknown_uris_are_rejected() {
        for bad in [
            "http://projects",
            "fleet://",
            "fleet://sessions//transcript",
            "fleet://sessions/ses_x/other",
            "fleet://sessions/ses_x/transcript/more",
            "fleet://nope",
        ] {
            assert!(ResourceUri::parse(bad).is_err(), "{bad}");
        }
    }
}
