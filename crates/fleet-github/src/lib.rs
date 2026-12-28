//! One shared, inert GitHub read broker and a clock-driven poll planner.
//! Constructing a handle starts no tasks and performs no I/O.
mod auth;
mod broker;
mod error;
mod etag;
mod graphql;
pub mod poller;
mod quota;
mod remote;
mod rest;
mod timestamp;
mod view;

use compact_str::CompactString;
use fleet_core::{
    Timestamp,
    pull_request::{PullRequest, PullRequestState},
};
use std::time::Duration;

pub use auth::{AuthError, AuthState, GhCli, StaticToken, Token, TokenSource};
pub use broker::Github;
#[cfg(feature = "record")]
#[doc(hidden)]
pub use broker::RecordedResponse;
pub use error::GithubError;
pub use quota::{Pace, QuotaView, Resource, ResourceQuota};
pub use remote::{RepoId, parse_github_remote};

/// Interactive requests take precedence over background polling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lane {
    Interactive,
    Background,
}

/// Broker endpoints and bounded conditional-cache capacity.
#[derive(Debug, Clone)]
pub struct Config {
    pub api_base: String,
    pub graphql_url: String,
    pub user_agent: String,
    pub token_cache: Duration,
    pub etag_capacity: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            api_base: "https://api.github.com".into(),
            graphql_url: "https://api.github.com/graphql".into(),
            user_agent: "fleet-github/0.1".into(),
            token_cache: Duration::from_secs(300),
            etag_capacity: 1024,
        }
    }
}

/// Cheap repository gate response, including cached data after a 304.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatePage {
    pub not_modified: bool,
    pub prs: Vec<PrHead>,
    pub has_next: bool,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrHead {
    pub number: u32,
    pub head_ref: CompactString,
    pub head_owner: Option<CompactString>,
    pub updated_at: Timestamp,
    pub state: PullRequestState,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepItem {
    pub repo: RepoId,
    pub branch: CompactString,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lookup {
    Found(PullRequest),
    NoPr,
    ForeignOnly,
}
